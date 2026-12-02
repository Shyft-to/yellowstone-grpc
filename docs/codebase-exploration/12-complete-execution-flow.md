# 12 — Complete execution flow: validator → client

One transaction, processed commitment, plain TCP, no compression. Each step names the thread/task, the file and
function, what goes in and out, and the measurement point (T-label, defined in [14](14-end-to-end-latency-model.md)).
**[VERIFIED]** by reading at `4c95bb8`; durations are not known.

```mermaid
sequenceDiagram
    autonumber
    participant AG as Agave solTxStatusWrtr
    participant GL as geyser_loop task
    participant BR as block_reconstruction task
    participant CL as client_loop task (subscriber i)
    participant CN as hyper conn task (subscriber i)
    participant NET as network
    participant CU as client user task
    Note over AG: T1 callback entry
    AG->>AG: MessageTransaction::from_geyser (convert_to, key set)
    Note over AG: created_at = SystemTime::now()  (≈T2)
    AG->>GL: C1 unbounded send (T3) + wake
    Note over GL: T4 dequeue (next_batch drains ≤1024)
    GL->>CL: C2 broadcast Arc<Vec<Message>> (T5) + wake all subscribers
    GL->>BR: C4 BroadcastBatch(same Arc)
    Note over CL: T6 batch received
    CL->>CL: Filter::get_updates (T6→T7 filter time)
    CL->>CN: C5 try_send (T7) + wake
    Note over CN: T8 polled from C5
    CN->>CN: FilteredUpdate encode (pre_encoded memcpy or full encode) (T9)
    CN->>NET: h2 DATA frame → socket write (T9w)
    NET->>CU: bytes arrive (T10a), h2 task wakes user task
    Note over CU: tonic decode done (T10b), app sees update (T10c)
    BR->>BR: add → pre_encode tx (may race CN) … seal … Processed → Block/Meta/Status broadcast
```

## Step by step

| # | Stage | Thread / task | Code | Input → output | Boundary after it | Allocations / copies |
|---|---|---|---|---|---|---|
| 1 | Agave produces the event | Agave (`solTxStatusWrtr` for tx) | Agave TSS | executed tx → `ReplicaTransactionInfoV4` (borrowed) | sync call into plugin | — |
| 2 | Callback entry **(T1)** | same | `Plugin::notify_transaction_for_bank` `entry.rs:486` | borrowed info | — | — |
| 3 | Conversion | same | `MessageTransactionInfo::from_geyser` `message.rs:273-305`; `convert_to::create_transaction` `convert_to.rs:29`, `create_transaction_meta` `:118` | → `Arc<MessageTransaction>` with proto structs + `FoldHashSet<Pubkey>` | — | many small `Vec`/`String` allocs (keys, ix data, logs, token balances) |
| 4 | Stamp `created_at` (**≈T2**) | same | struct literal `message.rs:357` (evaluated **after** the conversion fields) | wall clock | — | — |
| 5 | Enqueue **(T3)** | same | `PluginInner::send_message` `entry.rs:63-67` | `Message` → C1 | **thread → task** (wake `geyser_loop`) | channel node; gauge atomic |
| 6 | Dequeue **(T4)** | `geyser_loop` | `next_batch` `grpc.rs:1607`, `stream.rs:204-242` | ≤1024 `Message`s | — | — |
| 7 | Broadcast **(T5)** | `geyser_loop` | `broadcast.send(Processed, Arc)` `grpc.rs:1616` | `Arc<Vec<Message>>` → C2 | **task → S tasks** | 1 `Arc`, new 1024-slot `Vec` |
| 8 | Hand-over to block reconstruction | `geyser_loop` | `grpc.rs:1618-1625` | same `Arc` → C4 | task → task | — |
| 9 | Batch received **(T6)** | `client_loop` (subscriber i) | `messages_rx.recv()` `grpc.rs:2088` | `Arc` clone | — | — |
| 10 | Filter | `client_loop` | `Filter::get_updates` `grpc.rs:2106` → `FilterTransactions::get_updates` `filter.rs:1677-1787` | → `SmallVec<FilteredUpdate>` | — | name `Arc` clones |
| 11 | Enqueue to subscriber **(T7)** | `client_loop` | `LoadAwareSender::try_send` `util/stream.rs:334-344`; metric `grpc.rs:2109` | → C5 | **task → conn task** | mpsc node; label lookup |
| 12 | Polled by tonic **(T8)** | hyper connection task | `LoadAwareReceiver::poll_next` `util/stream.rs:391-400` inside tonic `EncodedBytes::poll_next` | `FilteredUpdate` | — | — |
| 13 | Encode **(T9)** | same | `FilteredUpdate::encode_raw` `filter/message.rs:219-228` → `tx_encode_raw` `:814-847` (pre-encode on miss `encoder.rs:18-25`) | → bytes in tonic `BytesMut` (+compress) | — | memcpy of payload; full encode if first |
| 14 | Frame & write **(T9w)** | same | tonic yields chunk (≥32 KiB or queue empty); `MeteredBody` counts; h2 → socket | DATA frame | **process → kernel → network** | TLS record encryption if TLS |
| 15 | Network transit | — | — | — | — | — |
| 16 | Client bytes arrive **(T10a)** | client hyper conn task | [external] | DATA → h2 stream buffer | **task → user task** | — |
| 17 | Decode **(T10b)** | client user task | tonic `Streaming::poll_next` via `GeyserStream::poll_next` `client/src/lib.rs:319-329` | → `SubscribeUpdate` | — | decode allocs (Bytes slice for account data with feature) |
| 18 | Application receives **(T10c)** | client user task | user code | — | — | — |

### Parallel branch: block reconstruction (affects Block/BlockMeta/status and confirmed/finalized)

| # | Stage | Code |
|---|---|---|
| B1 | `block_reconstruction_loop` takes the `BroadcastBatch` from C4 | `grpc.rs:1679-1686` |
| B2 | `take_in` → `BlockMachineStorage::add` → `handle_block_data` → `BankBuffer::add_event` → `TransactionEncoder::pre_encode` | `grpc.rs:1806-1847`, `block_reconstruction_v2.rs:151-192` |
| B3 | When BlockMeta (C1 → `geyser_loop` → C4 `SealGated`) and all txs/entries/sysvars/footer are in: `seal()` → `FrozenBank` + `MessageBlock` (new `created_at`) | `:194-289` |
| B4 | When Agave's Processed status arrives (also via C1 → `geyser_loop` → C4): `ready_queue` → `pop_ready_block` | `:651-735`, `:1080` |
| B5 | Broadcast `[Block, Footer?, BlockMeta]`, then `[Processed status]` (new `created_at`) on C2 → step 9 onward | `grpc.rs:1871-1917` |
| B6 | Later Confirmed / Finalized → broadcast `[CreatedBank]`, `[bank content]`, `[Block, Footer?, Meta]`, `[statuses]` on C3 | `grpc.rs:1858-1917` |

## What is on the same thread / task

| Same execution context | Steps |
|---|---|
| Agave thread | 1–5 |
| `geyser_loop` task | 6–8 |
| `client_loop` task (per subscriber) | 9–11 |
| hyper connection task (per connection; multiple streams on one connection share it) | 12–14 |
| client hyper task | 16 |
| client user task | 17–18 |

Async boundaries (wake + schedule): 5→6, 7→9, 11→12, 14→16 (network), 16→17.
