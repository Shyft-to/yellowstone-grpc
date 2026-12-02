# 15 — Low-overhead latency instrumentation proposal

**Everything in this document is [PROPOSED]. No application code was changed. Awaiting approval before
implementation.**

## Design principles

1. **Monotonic clock for durations:** `std::time::Instant` (vDSO `clock_gettime(CLOCK_MONOTONIC)`, typically
   ~20–30 ns on x86-64 with TSC) **[external, typical]**.
2. **One `Instant` carried with each message** from the callback (`ingest_at`). Every later point records
   *cumulative* latency `now − ingest_at` into a histogram. Stage durations come from adjacent cumulative histograms,
   and from direct per-batch timers where a stage is inside one task.
3. **Low cardinality:** labels only `stage` and `kind` (account / transaction / entry / slot / block_meta / block /
   other). **Never `subscriber_id`** on new latency metrics.
4. **No label lookup in the hot path:** resolve every `(stage, kind)` child once at startup into a static table of
   `Histogram` handles (`HistogramVec::with_label_values` at init, store the returned `Histogram`). In per-subscriber
   loops use `prometheus::local::LocalHistogram` and flush once per batch.
5. **Sampling** where per-message × per-subscriber cost would be material: observe 1 in `2^k` messages using a cheap
   deterministic key (e.g. low bits of `write_version` / signature byte / entry index), so every stage samples **the
   same messages** and their distributions are comparable.
6. **Feature-gated:** `--features latency-metrics` (or a config flag checked once at startup) so production builds
   can compare on/off overhead.
7. **Buckets:** latency buckets in seconds, e.g. `[5e-6, 1e-5, 2.5e-5, 5e-5, 1e-4, 2.5e-4, 5e-4, 1e-3, 2.5e-3, 5e-3,
   1e-2, 2.5e-2, 5e-2, 0.1, 0.25, 0.5, 1, 2.5]`.

Proposed metric family:

```text
yellowstone_grpc_geyser_stage_latency_seconds{stage, kind}      Histogram (cumulative since ingest_at, or stage-local)
yellowstone_grpc_geyser_stage_batch_size{stage}                  Histogram (messages per batch)
```

## Data-structure change needed (minimal)

Add `pub ingest_at: Instant` to the internal message structs that need it (`MessageAccount`, `MessageTransaction`,
`MessageEntry`, `MessageSlot`, `MessageBlockMeta`, `MessageBlockFooter`, `MessageDeshredTransaction`), set as the
**first statement of each callback** (T1) and passed into `from_geyser`. Cost: 16 bytes per message, no allocation.
`FilteredUpdate` holds the same `Arc`, so the encoder can reach `ingest_at` without new fields. Internal only —
**no protobuf / wire change.**

## Instrumentation points

| ID | File · function | Location in flow | Records | Sync/async | Expected overhead **[HYPOTHESIS]** | Sampling |
|---|---|---|---|---|---|---|
| **P1** | `plugin/entry.rs` · every `GeyserPlugin` callback | `let t1 = Instant::now()` first line; observe `t1.elapsed()` just before `Ok(())` | `stage="callback"` duration, `kind` | sync, Agave thread | 2× `Instant::now` + 1 histogram observe ≈ 60–120 ns per event | none needed for tx/entry/slot; accounts: sample 1/16 if account rate is very high |
| **P2** | `grpc.rs` · `geyser_loop` after `next_batch` (`:1607`) | T4 | cumulative `now − ingest_at` for the **first** message of the batch (`stage="geyser_loop_dequeue"`) + `stage_batch_size{stage="geyser_loop"}` | async (task) | 1 `Instant::now` per batch | per batch |
| **P3** | `grpc.rs` · `geyser_loop` after broadcast + hand-over (`:1616-1625`) | T5 | direct duration T5−T4 (`stage="geyser_loop_work"`) | per batch | negligible | per batch |
| **P4** | `grpc.rs` · `client_loop` after `messages_rx.recv()` (`:2088`) | T6 | cumulative for the batch's first message (`stage="client_recv"`) via `LocalHistogram` | per subscriber per batch | negligible | per batch |
| **P5** | `grpc.rs` · `block_reconstruction_loop` after `next_batch` (`:1679`) | C4 dequeue | cumulative (`stage="block_recon_dequeue"`) | per batch | negligible | per batch |
| **P6** | `grpc.rs` · `take_in` (`:1806-1925`) | whole call | direct duration (`stage="block_recon_take_in"`), plus count of banks sealed | per batch | negligible | per batch |
| **P7** | `grpc.rs` · `client_loop` filter loop (`:2105-2126`) | T6→T7 | direct duration of the whole batch filter+enqueue (`stage="client_filter_batch"`) and per-message cumulative at `try_send` (`stage="client_enqueue"`) | per subscriber | per batch: 1 `Instant::now`; per message: only if sampled | per-message part sampled 1/64 |
| **P8** | `util/stream.rs` · `LoadAwareReceiver::poll_next` (`:391-400`) | T8 | cumulative `now − ingest_at` (`stage="tonic_poll"`). Needs the weigher-like accessor to reach the message's `ingest_at` (generic over `T`; add a small trait `HasIngestAt` implemented for `TonicResult<FilteredUpdate>`) | conn task | 1 `Instant::now` per sampled item | sampled 1/64 |
| **P9** | `plugin/filter/message.rs` · `impl prost::Message for FilteredUpdate::encode_raw` (`:219-228`) | T8→T9 | direct encode duration (`stage="encode"`, `kind`), and pre-encode duration inside `TransactionEncoder::pre_encode` / `AccountEncoder::pre_encode` (`stage="pre_encode"`) | conn task / block recon task | 2 `Instant::now` per sampled encode | sampled 1/64 (pre_encode: always, it is already expensive) |
| **P10** | `yellowstone-grpc-tools/src/server/tonic/metered.rs` · `MeteredBody::poll_frame` (`:240-265`) | T9w (per DATA chunk) | time between consecutive chunks and chunk size; the hook already receives `Instant` and `SystemTime` (`:251-255`) — implement it in `metered.rs:70-75` | conn task | per chunk (≥32 KiB or flush) | none |
| **P11** | client · new example `examples/rust/src/bin/latency.rs` (non-invasive, outside the plugin) | T10b | `SystemTime::now() − created_at` per message kind into an HDR histogram; also `Instant` around decode by polling `Streaming` directly | client | client side only | none |
| **P12** | `grpc.rs` · new optional debug endpoint (or the Prometheus server) | T9w wall clock for sampled messages | ring buffer of `(kind, key (signature/pubkey+write_version/slot), created_at, t9w_wall)` for 1/1024 messages, exposed at `/debug/latency_samples` | conn task writes, HTTP reads | lock-free ring or `Mutex` held ns | 1/1024 |

**P11 + P12 together** give per-message `T10b − T9w` (network + client receive), joined by key, with the clock-sync
error stated. **P1 → P10** give the full server-side breakdown with no clock-sync dependency.

## What each component maps to

| Component ([14](14-end-to-end-latency-model.md)) | From |
|---|---|
| Callback processing | P1 |
| C1 queue wait | P2 (cumulative) − P1 |
| `geyser_loop` work | P3 |
| Broadcast → subscriber | P4 − P2 − P3 |
| Filter + enqueue | P7 |
| Subscriber queue wait (incl. h2 backpressure) | P8 − P7 |
| Encode | P9 |
| Write cadence | P10 |
| Server total | P8 + P9 (or P10 joined via P12) |
| Block reconstruction health | P5, P6 |
| Network + client | P11 − (P12 server stamp) |

## Overhead budget and validation

- Expected added cost per processed message (unsampled points only): P1 (~100 ns, Agave thread) + per-batch
  points (amortised to ~0). Per subscriber: per-batch `LocalHistogram` observes + 1/64 sampled per-message points.
- **Validation:** run benchmark B1 ([16](16-benchmarking-strategy.md)) with the feature off and on, compare P50/P99
  client-observed latency (same-host) and CPU usage. Accept if the difference is within run-to-run noise.
- Do **not** add per-event `log!` calls; do not add `subscriber_id` labels; do not call `with_label_values` per event.

## Also fix while instrumenting (cheap, existing hot-path costs)

These are optimisation candidates rather than instrumentation, listed in [19](19-optimization-opportunities.md):
cache the `message_sent_count` child per `ClientSession` (O1), cache `pre_encoded_cache_hit` children (O2).
They should be done **after** baseline measurements so their effect can be seen.
