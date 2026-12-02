# 06 — Internal event processing: channels, queues, tasks

Facts **[VERIFIED]** at `4c95bb8` unless tagged. Capacity defaults from `config.rs`.

## The three hops of the live processed path

```mermaid
flowchart LR
    CB["Agave thread<br/>callback"] -- "C1 unbounded mpsc<br/>(hop 1)" --> GL["geyser_loop task"]
    GL -- "C2 tokio::broadcast<br/>Arc&lt;Vec&lt;Message&gt;&gt; (hop 2)" --> CL["client_loop task<br/>(1 per subscriber)"]
    CL -- "C5 LoadAware weighted queue<br/>(hop 3)" --> TB["tonic EncodedBytes<br/>on hyper connection task"]
    TB -- "h2 send buffer<br/>+ flow control" --> SOCK["socket write"]
```

Each hop is a **task boundary**: the consumer runs only after the Tokio scheduler polls it. When a consumer
is parked, the producer's send performs a **wake** (unpark a worker if it is idle, futex syscall). No hop has a
timer: each consumer drains whatever is ready.

## Channel inventory

| # | Channel / code | Type | Capacity (default) | Producers | Consumers | Full / lag behaviour | Order |
|---|---|---|---|---|---|---|---|
| C1 | `grpc_channel` — `entry.rs:163`, read via `BatchStreamUnboundedReceiver` (`stream.rs:204-242`) | `tokio::mpsc::unbounded_channel<Message>` | **unbounded** | every Agave callback thread (many) | `geyser_loop` (1) | never full; memory grows; depth in gauge `message_queue_size` | FIFO per producer only |
| C2 | `SubscriberChannels.processed` — `grpc.rs:360-373` | `tokio::sync::broadcast<Arc<Vec<Message>>>` | `channel_capacity` = **250 000 batches** (sample config 100 000); each batch ≤1024 msgs | `geyser_loop`, `block_reconstruction_loop` | each processed `client_loop` | sender never blocks (`let _ = send`, `grpc.rs:386`); a receiver more than *capacity* behind gets `Lagged` → **client disconnected** (`client_broadcast_lag`, `grpc.rs:2095-2101`) | single ring = total order of sends |
| C3 | `.confirmed`, `.finalized` | same | same | block reconstruction + lifecycle statuses from callbacks (`entry.rs:461-462`) | confirmed/finalized `client_loop`s | same | same |
| C4 | `block_reconstruction_tx` — `grpc.rs:1377` | `tokio::mpsc::unbounded<BlockReconstructionMessage>` | **unbounded** | `geyser_loop` (1) | `block_reconstruction_loop` (1) | never full; gauge `block_reconstruction_queue_size` | FIFO |
| C5 | per-subscriber queue — `load_aware_channel`, `util/stream.rs:242-400`; created `grpc.rs:2694` | unbounded mpsc **gated by a `Semaphore` of weight permits** | `geyser_subscriber_weight_capacity` → `channel_capacity` = **250 000 weight units** | `client_loop` (`try_send`), ping task, request reader (`send().await`) | tonic response body (1) | live: `try_send` Full → **disconnect** (`client_channel_full`, `grpc.rs:2111-2117`); replay: `send().await` with 60 s timeout | FIFO; `try_send` never jumps queued senders |
| C6 | `client_tx` — `grpc.rs:2695` | unbounded mpsc of filter updates | unbounded | request reader | `client_loop` | — | FIFO; `client_loop` keeps only the latest (`grpc.rs:2050-2066`) |
| C7 | deshred broadcast — `grpc.rs:1310` | `tokio::broadcast<Message>` (single messages, not batches) | `channel_capacity` | deshred and slot-status callbacks **directly** | `deshred_client_loop`s | lag → disconnect | ring order |
| C8 | snapshot — `grpc.rs:1283-1289` | `crossbeam_channel::bounded` | `snapshot_plugin_channel_capacity` (default off) | startup snapshot callback | first `x-request-snapshot` client (polls `try_recv` + 1 ms sleep, `grpc.rs:2338-2346`) | **blocks validator startup** when full (intended) | FIFO |
| C9 | `blocks_meta_tx` — `grpc.rs:149` | unbounded mpsc | unbounded | slot/bank status + block meta callbacks | `solGrpcBlockMetaStorage` thread | — | FIFO |
| C10 | `replay_stored_slots_tx` — `grpc.rs:1315` | bounded mpsc | 1 | `client_loop_replay` | block reconstruction | `send().await` | — |
| C11 | billing — `grpc.rs:2445` | unbounded mpsc | unbounded | metered body hook (~every 32 KiB) | billing sink task | — | — |

### C5 weights (`plugin/filter/message.rs:83-208`)

| Update | Weight |
|---|---|
| Account | `scale × (1 + data_len / 4096)` — full data length even when sliced |
| Transaction | `scale × max(1, pre_encoded_len / 4096)`; **1 if not yet pre-encoded** at send time |
| Block | `(tx units + account units + 1) × scale` |
| Entry, Slot, Footer, UpdateParent | their scale (default 1) |
| TransactionStatus, BlockMeta, Ping, Pong | 1 |
| + filter names | `total_name_bytes / 1024` |

## `geyser_loop` (`grpc.rs:1562-1639`) step by step

1. `messages_rx.next_batch(&mut buffer).await` — polls C1 once (registers waker), then `try_recv` drains until
   the buffer is full (1024) **or** a seal-gated message (BlockMeta, BlockFooter, Processed/Confirmed/Finalized
   status) is taken (`PartitionedBuffer`, `grpc.rs:1573-1601`).
2. If the batch has data: gauge dec, `Arc::new(mem::take(batch))`, **broadcast on C2**, allocate a new
   `Vec::with_capacity(1024)`, then hand the same `Arc` to C4 as `BroadcastBatch`.
3. If a seal-gated message was taken: hand it to C4 as `SealGated` (never broadcast here).

Invariant (AGENTS.md): broadcast then hand-over **with no `.await` in between** — the replay join depends on it.
Do not insert awaits or a second producer here.

Per-batch cost: one `Arc` alloc, one 1024-slot `Vec` alloc (~16 KiB; `Message` is an enum of `Arc`s), one
broadcast send (mutex + wake all waiting receivers), one mpsc send. **No per-message work** except the moves.

## `client_loop` (`grpc.rs:1928-2130`) step by step

Per subscriber task. After the first request (and optional snapshot/replay):

```text
loop {
  observe_subscriber_queue_size(subscriber_id, current_weight, "normal")   // Prometheus histogram, labelled
  select! {
    cancelled            => send Unavailable, break
    client_rx.recv()     => apply newest filter; resubscribe if commitment changed
    messages_rx.recv()   => for msg in batch:                                   // Arc<Vec<Message>>
                              for upd in filter.get_updates(msg, commitment):   // SmallVec<[FilteredUpdate;2]>
                                 stream_tx.try_send(Ok(upd))                    // weigh + semaphore + mpsc
                                 incr_grpc_message_sent_counter(subscriber_id)  // Prometheus label lookup
  }
}
```

- `select!` here is **not biased**: Tokio picks a random ready branch first.
- The whole batch (up to 1024 messages) is filtered and queued **inside one poll**, without yielding:
  `try_send` is a `Semaphore::try_acquire_many` plus an unbounded-mpsc push, and neither yields. The
  broadcast `recv` at the top of the next iteration does consume Tokio's cooperative budget, so after many
  consecutive ready batches the task yields to the scheduler. Consequence **[HYPOTHESIS]**: a subscriber with
  an expensive filter occupies one worker thread for the whole batch, which can delay other tasks (including
  connection tasks that encode and write) scheduled on that worker.
- Work per message: one `match` + kind-specific filter (see [09](09-filtering-engine.md)). Work per **sent**
  update: weight computation, `Semaphore::try_acquire_many`, mpsc push, a Prometheus
  `with_label_values(&[subscriber_id])` (hash + `RwLock` read + `Arc` clone of the child counter).

## Where time can accumulate (per hop)

| Hop | Wait component | Work component | Existing signal |
|---|---|---|---|
| Callback (Agave thread) | — | conversion + send | none |
| C1 → `geyser_loop` | scheduler wake of `geyser_loop`; backlog if `geyser_loop` busy | batch building, broadcast send | `message_queue_size` gauge |
| C2 → `client_loop` | scheduler wake of N tasks (one per subscriber, woken by one send) | filtering whole batch, `try_send`, metrics | `subscriber_queue_size` histogram (weight, not time) |
| C5 → tonic | wake of the connection task; **h2 flow-control window**; socket writability | encode (+ compress), copy into `BytesMut` | none |
| C4 → block reconstruction | backlog while single task is busy | map updates, tx pre-encode, seal, broadcasts | `block_reconstruction_queue_size` gauge |

**No hop has a duration metric.** See [13](13-existing-metrics-and-instrumentation.md) and the proposal in
[15](15-instrumentation-proposal.md).

## Trade-offs of the current queue design

- **Unbounded C1/C4** protect Agave (never block a validator thread) at the cost of unbounded memory and
  unbounded queueing latency when the plugin falls behind. Bounding them would move backpressure into Agave
  (since 4.4 Agave's own entry channel is bounded — `AGENTS.md`), which is explicitly forbidden.
- **Large broadcast capacity (250 000 batches)** lets slow subscribers fall very far behind before being cut.
  It does not add latency for fast subscribers (ring capacity is not a delay), but a lagging subscriber can see
  huge end-to-end delay before it is disconnected. The ring keeps up to *capacity* `Arc`s alive → memory.
- **Weighted C5 with disconnect-on-full** isolates subscribers: one slow client cannot stall the broadcast or
  others. Raising the capacity only lets a slow client accumulate more delay; it never makes a fast client
  faster. Lowering it disconnects slow clients sooner (bounded delay, more reconnects).
