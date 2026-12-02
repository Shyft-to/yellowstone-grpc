# 07 — Transaction, account, slot and block processing

Main file: `yellowstone-grpc-geyser/src/block_reconstruction_v2.rs` (2223 lines). Driver:
`GrpcService::block_reconstruction_loop` and `GrpcService::take_in` in `grpc.rs:1641-1925`.
Facts **[VERIFIED]** unless tagged.

## Two delivery modes for the same data

| Data | At **processed** | At **confirmed / finalized** |
|---|---|---|
| Account, Transaction, Entry, CreatedBank, FirstShred/Completed/Dead | Broadcast **raw, as they arrive**, by `geyser_loop` (`grpc.rs:1613-1626`). No waiting for the bank. | Lifecycle statuses (no bank id): broadcast by the callback itself (`entry.rs:459-463`). Bank content: **held until the bank reaches the commitment**, then the whole bank is broadcast at once by `take_in` (`grpc.rs:1858-1864`). |
| Block (reconstructed), BlockFooter, BlockMeta | Broadcast by `take_in` when the bank has **sealed AND its own Processed status has arrived** (`grpc.rs:1871-1877`, `block_reconstruction_v2.rs:651-735`, `908-912`). | Same, when the bank reaches that commitment. |
| Processed / Confirmed / Finalized status | Built fresh in `take_in` (`grpc.rs:1883-1917`), **new `created_at`**. | Same. A channel gets every status up to its level, in order. |

**Latency consequence [VERIFIED by reading, size not measured]:**

- Processed-commitment subscribers get accounts/transactions/entries **without** waiting for block assembly.
  Their latency is purely pipeline latency.
- Processed subscribers get **BlockMeta and the Block message only after** (1) every transaction and entry of
  the bank has arrived, (2) the 4 must-have sysvars were seen, (3) the footer arrived on Alpenglow banks, and
  (4) **Agave's own Processed notification arrived**. Agave produces Processed on `solBankNotif` after two
  queues ([ordering ref](../../.claude/rules/geyser-ordering.md)). So BlockMeta reaches the client later than the
  `notify_block_metadata_for_bank` callback by at least that gap. Its `created_at` is still the callback time.
- Confirmed/finalized subscribers receive content seconds after it was produced (consensus time). The
  messages keep their original `created_at`, so `client_now − created_at` on a confirmed stream is
  **mostly consensus wait, not Yellowstone latency.**

## Block reconstruction pipeline

```mermaid
sequenceDiagram
    participant GL as geyser_loop
    participant Q as C4 (unbounded mpsc)
    participant BR as block_reconstruction_loop
    participant BMS as BlockMachineStorage
    participant B as broadcast C2/C3

    GL->>B: raw batch Arc<Vec<Message>> (processed)
    GL->>Q: BroadcastBatch(same Arc)
    GL->>Q: SealGated(BlockMeta | Footer | Processed/Confirmed/Finalized)
    BR->>Q: next_batch (drain ≤1024, biased select)
    BR->>BMS: add(message.clone()) for each message
    BMS->>BMS: BankBuffer::add_event → pre-encode tx, dedup map
    BMS->>BMS: try_seal_bank → seal() → FrozenBank (MessageBlock built)
    BMS->>BMS: commitment arrives → ready_queue.push
    BR->>BMS: pop_ready_block()
    BR->>B: [CreatedBank, content] (confirmed/finalized only)
    BR->>B: [Block, Footer?, BlockMeta]
    BR->>B: [statuses…]
```

### `BlockMachineStorage::add` (`block_reconstruction_v2.rs:497-515`)

Routes each message:

| Message | Handler | Work |
|---|---|---|
| `Slot` CreatedBank | `handle_created_bank` (589) | register bank for slot, create `BankBuffer` if missing, store CreatedBank, `try_seal_bank` |
| `Slot` Processed/Confirmed/Finalized | `handle_commitment_update` (651) | resolve winner bank for slot (Confirmed/Finalized only), discard losers, bump commitment (walks ancestors), at Processed: `deliver_own_processed` |
| `Slot` Dead | `handle_dead_slot` (630) | discard every bank of that slot |
| Account / Transaction / Entry | `handle_block_data` (977) | look up/create `BankBuffer` by `bank_id`, `add_event`, `try_seal_bank` |
| BlockMeta | `handle_block_meta` (1010) | store, `try_seal_bank` |
| BlockFooter | `handle_block_footer` (1031) | store, `try_seal_bank` |
| EntryUpdateParent | `handle_cleared_bank` (616) | drop the cleared bank |

Every call starts with `observe_slot`, which runs `sweep_stale_slots` every 50 slots of progress
(`STALE_GC_INTERVAL`, line 96) and drops unresolved state older than 300 slots (`STALE_SLOT_THRESHOLD`).

### `BankBuffer` (`block_reconstruction_v2.rs:108-290`)

Per `bank_id`. Allocated with capacity **4096** for `original_messages`, `transactions`, `accounts` and a
4096-entry `FoldHashMap` for account write versions (`BankBuffer::new`, 132-149).

`add_event` (151-192):

- **Account:** update `account_write_version_map` (keep max `write_version`), mark must-have sysvar bit
  (linear scan of 4 pubkeys), detect Alpenglow clock (footer then required), push `Arc`.
- **Transaction:** `if get_pre_encoded().is_none() { TransactionEncoder::pre_encode(..) }` (175-177).
  **This is the only eager pre-encode in production code.** It runs on the single block-reconstruction task.
- **Entry:** push `Arc`.
- Every kept event is also pushed to `original_messages` (arrival order, used for confirmed/finalized and replay).

`try_seal` (194-222): requires CreatedBank, all 4 must-have sysvars (Clock, SlotHashes, SlotHistory,
RecentBlockhashes — see comment 1-30), BlockMeta, `transactions.len() ≥ executed_transaction_count`,
`entries.len() ≥ entries_count`, and the footer if the Alpenglow clock was written. Called after **every**
data event; each call is a handful of comparisons.

`seal` (224-289): one pass to keep only the latest write of each account (`account_info_vec`), one pass
over `original_messages` to build `dedup_messages` (dropping superseded account writes and the CreatedBank),
then `MessageBlock::new` (stamps a **new `created_at`**, `message.rs:615`). Cost O(messages in bank).
**[HYPOTHESIS]** a few hundred µs to a few ms for a busy mainnet bank (tens of thousands of account writes).

### `take_in` (`grpc.rs:1806-1925`)

1. For each `BroadcastBatch`, for each message: `update_slot_plugin_status` (Prometheus, Slot only) and
   `block_machine.add(message.clone())` (an `Arc` clone per message). Then wake processed replays waiting for
   `next_taken_in` and remember `last_taken_in` (replay cut).
2. For each `SealGated`: `block_machine.add(message)`.
3. Drain `pop_ready_block()` and broadcast as described above, through `BroadcastPosition::send` (it must,
   see `AGENTS.md`, so `last_sent` stays correct).

### `block_reconstruction_loop` (`grpc.rs:1641-1796`)

`tokio::select! { biased; queue; build-replay arm (consume_budget, only while a replay is pending);
replay-request arm }`. The queue arm drains ≤1024 `BlockReconstructionMessage`s per poll
(`BUFFERED_MESSAGES_CAPACITY`, 1656) — note each item can itself be a 1024-message batch.

## Single-task serialization **[HYPOTHESIS]**

All of the following run **serially on one Tokio task**: hash-map updates for every account write of every
bank, `TransactionEncoder::pre_encode` for every transaction (a full protobuf encode, including meta and logs),
`seal()`, `MessageBlock` construction, replay construction, and all confirmed/finalized broadcasts. If this
task falls behind:

- processed **Block/BlockMeta/status** messages are delayed (raw data is not — `geyser_loop` broadcasts first);
- **all confirmed/finalized content** is delayed;
- `metrics::block_reconstruction_queue_size` (gauge, [13](13-existing-metrics-and-instrumentation.md)) grows —
  this is the only existing signal.

Proposed: histograms for `take_in` duration and queue wait (P5/P6 in [15](15-instrumentation-proposal.md)).

## Accounts

- Callback copies `data` once into `Bytes` (`message.rs:201`). All later stages share it by `Arc`.
- Processed subscribers receive **every write** (no dedup). Confirmed/finalized subscribers receive the bank's
  content after `seal`'s dedup (latest `write_version` per pubkey).
- `AccountEncoder::pre_encode` is **never called eagerly** in production; it runs lazily from the first
  subscriber's encode (`plugin/filter/message.rs:600-607`). See [11](11-protobuf-and-client-architecture.md).

## Transactions

- Callback converts to `confirmed_block::Transaction` + `TransactionStatusMeta` (protobuf structs) and an
  account-key set (`message.rs:273-305`).
- Wire encoding into `pre_encoded` happens **either** in block reconstruction (`add_event`) **or** lazily in
  the first subscriber's tonic encode, whichever comes first. The two race: `OnceLock::set` keeps the first,
  the loser's work is thrown away and counted in `pre_encoded_cache_miss{type="txn"}` (`encoder.rs:22-24`).

## Slots

- `FirstShredReceived`, `Completed`, `Dead`, `CreatedBank`: raw, immediate at processed.
- Commitment statuses are synthesized by block reconstruction. If Finalized arrives before Confirmed, the
  missing levels are synthesized; ancestors are raised to a descendant's commitment
  (`grpc.rs:1533-1546`, `bump_slot_commitment` at `block_reconstruction_v2.rs:776`).

## Block messages

`Message::Block(Arc<MessageBlock>)` is built **once per bank** at seal time (`pre_computed_message_block`).
Every `blocks` subscriber filters it (include transactions/accounts/entries flags, account include list) in its
own `client_loop` — see [09](09-filtering-engine.md).
