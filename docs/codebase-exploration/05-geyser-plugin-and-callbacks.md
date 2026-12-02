# 05 — Geyser plugin and callbacks

File: `yellowstone-grpc-geyser/src/plugin/entry.rs` (686 lines). Conversions: `plugin/message.rs`,
`plugin/convert_to.rs`. Facts **[VERIFIED]** unless tagged.

## How the plugin is loaded

1. Agave `dlopen`s the `cdylib` and calls `_create_plugin()` (`entry.rs:682`), which boxes a default
   `Plugin { inner: None }`.
2. Agave calls `on_load(config_file, is_reload)` (`entry.rs:122-220`):
   - `Config::load_from_file` → `solana_logger::setup_with_default` → `metrics::reset_metrics()`.
   - Builds a **multi-thread Tokio runtime** (`worker_threads`, optional `affinity` via
     `on_thread_start`, names `solGeyserGrpcNN`).
   - Creates **C1**, `mpsc::unbounded_channel()` (`entry.rs:163`), wraps the receiver in
     `BatchStreamUnboundedReceiver`.
   - `runtime.block_on(...)`: installs the rustls aws-lc provider, spawns Prometheus
     (`PrometheusService::spawn`), then `GrpcService::create(...)` which binds listeners and spawns all
     long-lived tasks ([03](03-overall-architecture.md)).
   - Stores `PluginInner` with all senders (`entry.rs:204-217`).
3. The notification switches (`entry.rs:644-674`) enable accounts, transactions, entries, deshred
   transactions (+ ALT resolution), block footers and contact info. **Snapshot account notifications are
   disabled** (`account_data_snapshot_notifications_enabled` → `false`).

`on_unload` cancels the token, drops senders and calls `runtime.shutdown_timeout(30s)` (`entry.rs:222-242`).

## What every callback does

The pattern is identical: **match the versioned struct → build an `Arc<Message…>` with
`from_geyser` (which stamps `created_at = SystemTime::now()`) → send on a channel → return `Ok(())`.**
Nothing waits; all sends are unbounded or broadcast (non-blocking).

| Callback | Agave thread (see ordering ref) | Work in callback | Destination(s) |
|---|---|---|---|
| `update_account_for_bank` (`entry.rs:286-320`) | replay / `solScHandle*` / banking / rewards pool | `owner_reject` `HashSet` check; `MessageAccountInfo::from_geyser` **copies account data** (`info.data.to_vec()` → `Bytes`, `message.rs:201-202`); 2× `Pubkey::try_from` | C1 |
| `update_account_from_snapshot` (`entry.rs:244-284`) | startup | same, plus `Mutex::lock` on the snapshot sender | C8 (crossbeam bounded — **can block startup** when full, by design) |
| `notify_transaction_for_bank` (`entry.rs:486-507`) | `solTxStatusWrtr` (single consumer of Agave's TSS queue) | `MessageTransactionInfo::from_geyser` (`message.rs:273-305`): builds a `FoldHashSet<Pubkey>` of all account keys; **deep conversion** `convert_to::create_transaction` + `create_transaction_meta` | C1 |
| `notify_entry_for_bank` (`entry.rs:536-555`) | `solEntryNotif` | small `Copy` struct (`MessageEntry`) | C1 |
| `notify_block_footer` (`entry.rs:598-615`) | `solEntryNotif` | builds `SubscribeUpdateBlockFooter`, converts BLS certs (`convert_to.rs:290-353`) | C1 |
| `notify_entry_update_parent` (`entry.rs:509-520`) | `solEntryNotif` / `solBlkCreatLoop` | small | C1 |
| `update_bank_status` (`entry.rs:335-442`) — CreatedBank, Processed, Confirmed, Rooted | replay thread (CreatedBank), `solBankNotif` (statuses) | `MessageSlot::from_geyser`; Prometheus gauge `SLOT_STATUS` `with_label_values` | C1, **C7** (deshred broadcast), C9 |
| `update_slot_status` (`entry.rs:444-484`) — FirstShredReceived, Completed, Dead | shred/replay threads | same | C1, **C3 confirmed + finalized broadcast directly** (`entry.rs:459-463`), C7, C9 |
| `notify_block_metadata_for_bank` (`entry.rs:557-581`) | replay thread | `MessageBlockMeta::from_geyser`: **two base58 `to_string()`** (blockhash, parent blockhash) + rewards conversion | C1, C9 |
| `notify_deshred_transaction` (`entry.rs:583-596`) | shred/deshred thread | `MessageDeshredTransactionInfo::from_geyser*`: key set + `create_transaction` | **C7 only** (bypasses `geyser_loop`) |
| `notify_deshred_update_parent` | | small | C7 |
| `notify_contact_info*` (`entry.rs:617-642`) | gossip | converts node info | contact-info mpsc |

### Why statuses and BlockMeta go through C1 and not straight to block reconstruction

Comments at `entry.rs:352-413` and `entry.rs:571-576` explain it: block reconstruction must see a bank's
data, CreatedBank and Dead **in the same order** they were produced. A direct channel let Processed/Confirmed
overtake data still queued in `geyser_loop`, which caused lost slots and wrong replays. **Do not "optimize"
this into a shortcut** — it is a correctness fix, not an accident.

## Cost inside callbacks (what delays Agave)

These are reasoned costs. **[HYPOTHESIS]** until measured with the proposed callback histogram
([15](15-instrumentation-proposal.md), point P1).

| Callback | Allocation profile | Expected cost class |
|---|---|---|
| Account | 1 `Arc`, 1 `Vec<u8>` copy of `data` (size = account size, up to 10 MiB), channel node | O(data size) memcpy; tiny for most accounts, large for programs/big PDAs |
| Transaction | 1 `Arc`; `FoldHashSet` of K keys; per account key **one `Vec<u8>` (32 B)** (`create_pubkeys`, `convert_to.rs:85`); per instruction a struct + data `Vec`; per log line a `String`; token balances with several `String`s each; pre/post balance `Vec`s | **Tens to hundreds of small allocations per transaction.** Likely the most expensive callback per event. Runs on `solTxStatusWrtr`, the single consumer of Agave's transaction-status queue, so its time adds directly to transaction notification delay. |
| BlockMeta | 2 base58 encodings + rewards `Vec` | Small, once per bank |
| Entry / Slot | 1 small `Arc` | Negligible |
| Every callback | `SystemTime::now()` (vDSO, typically tens of ns) | Negligible |

Other callback-side costs:

- **Prometheus label lookups.** `metrics::update_slot_status` → `SLOT_STATUS.with_label_values(&[..]).set(..)`
  (`metrics.rs:478-482`) on every bank/slot status: hashes the label, takes the `MetricVec` read lock. Low
  frequency (per slot), negligible.
- `metrics::message_queue_size_inc()` (`entry.rs:65`) on every send: an atomic add on a global `IntGauge`.
  Every Agave thread hits the **same cache line**. **[HYPOTHESIS]** small contention cost under heavy account
  write bursts from many scheduler threads.
- **Unbounded mpsc send.** Tokio's unbounded channel uses a lock-free block list plus a semaphore atomic;
  send is cheap, but it wakes `geyser_loop`'s task if it is parked (cross-thread wake → futex/unpark of a Tokio
  worker if idle).
- **Broadcast send from a callback.** `update_slot_status` broadcasts on C3 and every bank/slot status
  broadcasts on C7. `tokio::broadcast::send` takes the channel's tail `Mutex` and **wakes every waiting
  receiver** — so the Agave thread pays O(#confirmed + #finalized subscribers) wakeups for lifecycle statuses,
  and O(#deshred subscribers) per deshred transaction. **[HYPOTHESIS]** — only matters with many such
  subscribers.

## Ordering properties the plugin relies on

From `.claude/rules/geyser-ordering.md` and the comments in `entry.rs`:

- C1 has several producers; **only each producer's own order is preserved**.
- Account writes of a bank all arrive before its BlockMeta (Agave freeze asserts this).
- Entries, transactions and the footer can arrive **after** BlockMeta (different Agave queues), which is
  why block reconstruction waits for counts before sealing ([07](07-transaction-account-slot-block-processing.md)).

## Latency-relevant takeaways

1. The callback does **all protobuf structural conversion** for transactions (not the wire encoding — that
   happens later). This is the right place for correctness (borrowed data dies after the callback), but every
   nanosecond here is on Agave's critical notifier thread. [OPTIMIZATION] ideas are in
   [19](19-optimization-opportunities.md) (O3).
2. Every message gets exactly **one wall-clock stamp** here (`created_at`). It is the only cross-stage timestamp
   in the system today.
3. Callback duration is **not measured** anywhere. Proposed: P1 in [15](15-instrumentation-proposal.md).
