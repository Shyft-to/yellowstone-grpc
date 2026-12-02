# 19 — Optimization opportunities

**All entries are [OPTIMIZATION] candidates — untested. None is a proven improvement.** Each must be benchmarked
against the B0 baseline ([16](16-benchmarking-strategy.md)) and must keep the invariants in `AGENTS.md`
(per-bank order, replay join, callbacks never block, single producer to block reconstruction).

Legend — **Potential:** High / Medium / Low / Measure-first. **Risk:** Low / Medium / High.

## Overview

| ID | Opportunity | Stage | Potential | Risk | Architectural? |
|---|---|---|---|---|---|
| O1 | Cache Prometheus children per session; count per batch | T6→T7 | Medium | Low | no |
| O2 | Static handles for `pre_encoded_cache_*` counters | T8→T9 | Low–Medium | Low | no |
| O3 | HTTP/2 adaptive window / larger windows (server + client config) | T7→T9w | High for remote high-bandwidth clients | Low | no (config) |
| O4 | Compression policy: off for low-latency/LAN clients; prefer zstd | T8→T9 | Measure-first (High for large payloads) | Low | no (config/client) |
| O5 | Runtime isolation: worker count and CPU affinity away from Agave hot cores; optional dedicated runtime/thread for `geyser_loop` + block reconstruction | T3→T6 | Measure-first | Medium | partly |
| O6 | Eliminate wasted duplicate tx pre-encode race | block recon / T8→T9 | Low–Medium | Low | no |
| O7 | Eager parallel pre-encode before broadcast | T5→T9 | Measure-first | Medium | yes (new stage) |
| O8 | Share filter evaluation across subscribers (dedupe identical filters / inverted index) | T6→T7 | High at large S | High | yes |
| O9 | Share block-filter results; merge names for identical block filters | T6→T9 (blocks) | Medium for `blocks` users | Medium | no |
| O10 | Split large batches / yield inside `client_loop` | T6→T7 tail | Measure-first | Low–Medium | no |
| O11 | Reduce callback allocations for transactions | T1→T3 | Medium (Agave-side) | High | partly |
| O12 | Deshred: move broadcast off Agave thread / batch | deshred callback | Medium for deshred users | Medium | partly |
| O13 | Reuse batch `Vec`s in `geyser_loop` | T4→T5 | Low | Low | no |
| O14 | Client-side best practices | T10a→T10c | Medium | Low | no |
| O15 | Lower per-subscriber queue capacities to bound worst-case delay | T7→T8 tail | Low (latency for laggards only) | Low | no (config) |
| ✗ | Broadcast directly from callbacks (skip `geyser_loop`) | T3→T6 | — | **Rejected** | — |
| ✗ | Bound C1/C4 | — | — | **Rejected** | — |

## Details

### O1 — Prometheus children per session
1. **Stage:** `client_loop` enqueue. 2. **Code:** `grpc.rs:2037` (`observe_subscriber_queue_size`), `grpc.rs:2109`
(`incr_grpc_message_sent_counter`), `metrics.rs:472-476, 563-571`. 3. **Now:** `with_label_values(&[subscriber_id])`
per sent update and per batch → label hash + `RwLock` read + child `Arc` clone. 4. **Latency source:** CPU per update
× S, shared lock word. 5. **Change:** resolve the child `IntCounter`/`Histogram` once in `ClientSession::new`; count
locally and `inc_by(n)` once per batch. 6. **Benefit:** removes S × updates label lookups. 7. **Risk:** low.
8. **Correctness:** none (metrics only); remove children on session drop as today. 9. **Benchmark:** B2 with S=100,
compare P7 and CPU. 10. **Architectural:** no.

### O2 — Static cache-hit counters
`filter/message.rs:597,817` → `metrics.rs:597-603`. Two static `IntCounter` handles (`type=account`, `type=txn`)
resolved at init; or count per chunk. Low risk; measure in B2/B4 flamegraph.

### O3 — HTTP/2 windows
1. **Stage:** subscriber queue wait / write. 2. **Code:** `serve_listener` `grpc.rs:2498-2534`; config
`server_http2_adaptive_window`, `server_initial_*_window_size` (`config.rs:383-392`); client
`GeyserGrpcClient::build_from_shared` lacks adaptive window (`client/src/lib.rs:145-153`). 3. **Now:** all `None` →
h2 defaults (64 KiB windows). 4. **Source:** throughput capped at ≈ window/RTT; backlog in C5. 5. **Change:** enable
adaptive window and/or raise initial windows (server config and client builder). 6. **Benefit:** large for remote
high-bandwidth subscribers; none on loopback. 7. **Risk:** low (more memory per stream). 8. **Correctness:** none.
9. **Benchmark:** B7 netem 10/50 ms × window sizes. 10. **Architectural:** no.

### O4 — Compression policy
Server enables gzip+zstd by default (`config.rs:790-836`); client chooses via `accept_compressed`. Compression runs
per message per subscriber on the connection task. For co-located or LAN consumers, no compression is likely
faster; for WAN with large payloads, compression may *reduce* latency by reducing bytes under flow control. Prefer zstd.
**Measure-first** (B7). Risk low.

### O5 — Runtime and CPU isolation
`entry.rs:135-156`, config `tokio.worker_threads`/`affinity`. Ensure plugin workers don't share cores with Agave's
replay / `solTxStatusWrtr` / `solEntryNotif`; size workers to subscriber load. Optionally run `geyser_loop` and block
reconstruction on a dedicated current-thread runtime or pinned thread (Shyft branch
`geyser-lat/pinned-dispatch-thread` explores this — review it). **Correctness:** must keep the "broadcast then hand over,
no await between" rule and single producer. Measure with B2/B5 + `runqlat`.

### O6 — No wasted duplicate pre-encode
`block_reconstruction_v2.rs:175-177` checks `get_pre_encoded().is_none()` then encodes; a subscriber may do the same
concurrently (`filter/message.rs:821-822`); the loser's encode is discarded (`encoder.rs:22-24`). Option: make
block reconstruction skip pre-encode entirely (subscribers do it lazily) **or** use `OnceLock::get_or_init` so
concurrent callers wait instead of duplicating. Trade-off: `get_or_init` makes a subscriber wait for another thread's
encode (latency) vs duplicate CPU. Measure the `pre_encoded_cache_miss{type="txn"}` rate first.

### O7 — Eager parallel pre-encode before broadcast
The stale doc comment at `grpc.rs:1549-1552` describes an `encode_messages` step that no longer exists. Re-adding it
on `geyser_loop` would serialize encoding before *every* subscriber's first byte (bad for latency). A parallel
encoder stage (e.g. rayon, already a dependency) between C1 and broadcast moves encode off connection tasks, makes
weights accurate and removes cold-encode races, but adds a hop and must keep batch order and the replay invariants.
**Measure-first**; only worth it if P9 cold-encode dominates.

### O8 — Shared filter evaluation
`client_loop` filters every message per subscriber (`grpc.rs:2105`). Options: (a) group subscribers whose `Filter`
is identical (hash the normalized request) and evaluate once per group; (b) a global inverted index pubkey →
(subscriber, filter) evaluated once per message by a matcher stage that sends per-subscriber results.
Benefit grows with S; **high risk**: filter updates, commitment switches, replay join (`ReplayPhase`) and per-subscriber
isolation all need redesign. Only pursue if B2/B3 show filter CPU dominating.

### O9 — Block filters
`filter.rs:2224-2294`: one walk + one update + one encode per block filter. Merge identical block filters within a
subscription into one update with several names; reuse computed tx/account vectors when include lists are equal.
Medium risk (must keep the wire semantics: one update per filter today).

### O10 — Smaller work units in `client_loop`
A message at the end of a 1024-message batch waits for the whole batch to be filtered in one poll. Yielding
(`tokio::task::yield_now` / `consume_budget`) every k messages lets the connection task send earlier items sooner
and reduces worker monopolization. Trade-off: more polls, possible throughput cost. Measure P8 tail vs P50.
Must not reorder messages (it would not).

### O11 — Callback allocations
`convert_to::create_transaction_meta` etc. allocate per key/instruction/log. Options: arena/pooled buffers;
encoding directly to wire bytes in the callback and keeping only the few fields filters need (is_vote, err, keys,
token owners). This moves *encode* work onto Agave's thread (bad) unless the intermediate conversion is removed
(good). **High risk**, measure P1 and Agave TSS backlog first.

### O12 — Deshred off the Agave thread
`send_deshred_message` broadcasts on the callback thread (`entry.rs:70-74`). Route through an unbounded mpsc + a
dispatcher task (adds a hop but removes K wakeups from Agave) or batch. Measure P1 with K deshred subscribers.

### O13 — Reuse batch buffers
`geyser_loop` allocates a fresh `Vec::with_capacity(1024)` per batch (`grpc.rs:1617`). A small pool would save an
allocation per batch. Low potential; low risk; the `Arc<Vec>` identity used for replay cuts is unaffected.

### O14 — Client best practices (no server change)
Enable `account-data-as-bytes` in the client's proto build; enable adaptive window
(`GeyserGrpcBuilder::from_shared` path or set it explicitly); avoid compression on LAN; keep decode on a dedicated task
and hand off to application workers; do not use the Node.js client for latency-critical paths; measure with P11.

### O15 — Queue capacities
Default `channel_capacity` 250 000 (weight units for C5, batches for broadcast). Lower values only bound the
worst-case delay of slow clients (they get disconnected sooner); they do not help healthy clients.
Do not raise capacities to "reduce latency" — it cannot.

### Rejected: broadcast from callbacks directly
Would remove hop C1 but break: single-producer ordering of the processed channel, the replay cut invariants
(`AGENTS.md`: "geyser_loop broadcasts a raw batch, then hands it over, with nothing in between"), and the ordering fix
that routes statuses/BlockMeta through `geyser_loop` (`entry.rs:352-413`). It would also put S wakeups on Agave threads.

### Rejected: bounding C1/C4
Would apply backpressure to Agave threads (forbidden — "callbacks never block").

## Suggested order of work (after baseline)

1. Land instrumentation (P1–P12) behind a feature; run B0, B1.
2. Low-risk, config-only: O3, O4, O5-affinity, O14 → re-measure.
3. Low-risk code: O1, O2, O6, O13 → re-measure.
4. Decide on O7/O10 from P8/P9 data.
5. Only if filtering dominates at the target S: design O8/O9.
