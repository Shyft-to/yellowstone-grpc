# Yellowstone gRPC — codebase exploration & latency investigation

Repository: Shyft fork of Yellowstone gRPC (`Shyft-to/yellowstone-grpc`). Analysed commit **`4c95bb8`** on `master`
(2026-11-27). At this commit the Shyft fork's `master` is identical to upstream `rpcpool/yellowstone-grpc` `master`.

**No application source code was modified.** Only this `docs/codebase-exploration/` folder was added.

Open **[index.html](index.html)** in a browser for the interactive explorer (self-contained, works offline).

## Documents

| # | Document | Content |
|---|---|---|
| 01 | [Project overview](01-project-overview.md) | scope, commit, fork vs upstream, status legend |
| 02 | [Repository & workspace](02-repository-and-workspace-structure.md) | crates, every important file |
| 03 | [Architecture](03-overall-architecture.md) | threads, tasks, channels, diagram |
| 04 | [Crate & module dependencies](04-crate-and-module-dependencies.md) | dependency and call graphs |
| 05 | [Geyser plugin & callbacks](05-geyser-plugin-and-callbacks.md) | each callback, its thread, its cost |
| 06 | [Internal event processing](06-internal-event-processing.md) | channel inventory, `geyser_loop`, `client_loop` |
| 07 | [Tx/account/slot/block processing](07-transaction-account-slot-block-processing.md) | block reconstruction, commitment gating |
| 08 | [Deshred processing](08-deshred-processing.md) | `SubscribeDeshred` path |
| 09 | [Filtering engine](09-filtering-engine.md) | strategies, complexity, hot spots |
| 10 | [Subscriber & gRPC streaming](10-subscriber-and-grpc-streaming.md) | lifecycle, isolation, tonic/h2 path |
| 11 | [Protobuf & client](11-protobuf-and-client-architecture.md) | `created_at` semantics, encoding, client |
| 12 | [Complete execution flow](12-complete-execution-flow.md) | step-by-step validator → client |
| 13 | [Existing metrics](13-existing-metrics-and-instrumentation.md) | inventory, coverage, gaps |
| 14 | [Latency model](14-end-to-end-latency-model.md) | T-points, components, separation method |
| 15 | [Instrumentation proposal](15-instrumentation-proposal.md) | P1–P12 (awaiting approval) |
| 16 | [Benchmarking strategy](16-benchmarking-strategy.md) | harnesses H1–H4, experiments B0–B8 |
| 17 | [Profiling](17-performance-profiling.md) | tools and procedures |
| 18 | [Bottleneck analysis](18-latency-bottleneck-analysis.md) | ranked hypotheses |
| 19 | [Optimization opportunities](19-optimization-opportunities.md) | O1–O15 ranked by potential and risk |
| 20 | [Reading roadmap](20-performance-reading-roadmap.md) | file-by-file reading order |
| 21 | [Glossary](21-glossary.md) | terms |
| 22 | [Latency metrics how-to](22-latency-metrics-howto.md) | **implemented**: plugin + client latency histograms, Prometheus config, PromQL |

Status tags used throughout: **[VERIFIED]** read in code · **[EXISTING-METRIC]** · **[PROPOSED]** ·
**[HYPOTHESIS]** not measured · **[MEASURED]** (none yet) · **[OPTIMIZATION]** untested.

## Key findings so far

1. **No latency is measured anywhere in the plugin.** No duration histograms, no tracing. `created_at` (wall clock,
   stamped in the callback after conversion) is the only timestamp, and only clients can use it.
2. Processed path = **callback → C1 (unbounded mpsc) → `geyser_loop` → C2 (broadcast of `Arc<Vec<Message>>`) →
   `client_loop` per subscriber (filter) → C5 (weighted queue) → tonic encode on the HTTP/2 connection task → socket.**
   No timers: every hop drains what is ready.
3. **Filtering is per subscriber, per message**, in each subscriber's task (S × messages). Encoding (+ compression) is per
   subscriber on the connection task, with a shared pre-encoded cache for accounts/txs filled lazily.
4. Processed **BlockMeta/Block/status** wait for bank seal **and** Agave's Processed notification; confirmed/finalized
   content waits for consensus. Their `client_now − created_at` is not Yellowstone latency.
5. Ranked suspects (unmeasured): per-subscriber filtering, h2 flow control, per-subscriber encode/compression,
   Tokio scheduling across 3 hops, transaction conversion on `solTxStatusWrtr`.
6. Code observations: stale `encode_messages` doc in `geyser_loop`; `AccountEncoder::pre_encode` only lazy;
   tx pre-encode races between block reconstruction and subscribers; `deshred_queue_size` never registered; 5 dead
   metrics; per-message Prometheus label lookups; client `build_from_shared` lacks adaptive window.

## Progress

| Stage | Status | Output |
|---|---|---|
| 1 Repository & architecture exploration | ✅ done | 01–04 |
| 2 Validator → client tracing | ✅ done | 05, 12 |
| 3 Channels, workers, sync boundaries | ✅ done | 06 |
| 4 Filtering & subscriber delivery | ✅ done | 09, 10 |
| 5 Serialization & gRPC streaming | ✅ done | 10, 11 |
| 6 Metrics audit | ✅ done | 13 |
| 7 Latency model | ✅ done | 14 |
| 8 Instrumentation design | ✅ done — **awaiting approval to implement** | 15 |
| 9 Benchmark design | ✅ done — **no runs yet** | 16 |
| 10 Bottlenecks & optimizations | ✅ done (hypotheses) | 18, 19 |
| 11 Markdown docs | ✅ done | 01–21 |
| 12 HTML explorer | ✅ done | index.html |
| 13 Verification | ✅ references spot-checked against source; Mermaid syntax kept simple | — |

## Files analysed

`plugin/entry.rs`, `plugin/message.rs`, `plugin/convert_to.rs`, `stream.rs`, `util/stream.rs`, `grpc.rs` (service,
loops, subscribe, build/serve), `block_reconstruction_v2.rs`, `plugin/filter/{filter,message,encoder,limits,name}.rs`,
`metrics.rs`, `metered.rs`, `config.rs`, `config.json`, `geyser_subscriber.rs` (outline), `benches/{filter,encode}.rs`;
`yellowstone-grpc-proto/{proto/*.proto,build.rs,src/lib.rs,src/cuckoo}`; `yellowstone-grpc-client/src/*`;
`yellowstone-grpc-tools/src/server/*`; `examples/rust/src/bin/*`; napi client (summary); tonic 0.14.9
`codec/encode.rs` (external).

## Unresolved questions

1. Actual numbers for every stage — requires P1–P12 and B0–B8.
2. h2 0.4.20 / hyper 1.12 exact default window sizes and write-buffer behaviour in the deployed build.
3. Tokio broadcast wake cost at large S (hundreds of subscribers) on the target hardware.
4. Production values of `tokio.worker_threads`, `affinity`, compression usage by clients, typical subscriber count and
   filter shapes — needed to weight the ranking.
5. What the Shyft side branches (`geyser-lat/pinned-dispatch-thread`, `impl/T2-geyser-dispatch-is-a-cpu-pinned-spin-l…`,
   `experimental-perf`, `filters-queues`) change, and whether they were measured.
6. Agave-side delay T0→T1 (e.g. TSS queue) — out of the plugin's reach; needs Agave-side instrumentation.

## Next step (needs your approval)

Implement the instrumentation in [15](15-instrumentation-proposal.md) behind a feature flag, build harness H3, and run
B0/B1 to get the first **[MEASURED]** baseline.
