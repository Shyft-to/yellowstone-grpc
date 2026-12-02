# 17 — Performance profiling

**[PROPOSED]** procedures. The plugin runs inside `agave-validator`, so most tools profile the whole validator and are
filtered by **thread name**: plugin runtime threads are `solGeyserGrpcNN` (`lib.rs:get_thread_name`), the block-meta
thread is `solGrpcBlockMetaStorage`; callbacks run on Agave threads (`solTxStatusWrtr`, `solEntryNotif`, replay,
`solScHandle*`, `solBankNotif`).

## Build for profiling

Release build with symbols and frame pointers, without changing code:

```bash
RUSTFLAGS="-C force-frame-pointers=yes" CARGO_PROFILE_RELEASE_DEBUG=line-tables-only \
  cargo build --release -p yellowstone-grpc-geyser
```

## Tools, what they answer, and cost

| Tool | Answers | Overhead / caveats | How |
|---|---|---|---|
| **`perf record` + flamegraph** | Where CPU goes per thread (filter, encode, compress, conversion, TLS, allocator) | sampling at 99–999 Hz: low | `perf record -F 499 -g --call-graph fp -p $(pidof agave-validator) -- sleep 60`; `perf script \| inferno-collapse-perf \| grep solGeyserGrpc \| inferno-flamegraph > plugin.svg`. Separate flamegraphs for `solTxStatusWrtr` (callback cost) |
| `cargo flamegraph` | same, for H3 harness binaries and Criterion benches | — | `cargo flamegraph --bench filter --features bench -- --bench` |
| **`perf stat`** | IPC, cache misses, branch misses, context switches, CPU migrations | ~0 | `perf stat -e task-clock,context-switches,cpu-migrations,cycles,instructions,cache-misses,LLC-load-misses -t <tid>` per plugin thread |
| **`perf sched`** / `offcputime` (bcc/bpftrace) | Off-CPU time: are tasks waiting for the scheduler, futex, socket? | moderate; short windows | `offcputime-bpfcc -p PID -t <tid> 30` → off-CPU flamegraph |
| **eBPF `runqlat`, `runqlen`** | Run-queue latency of plugin threads (CPU contention with Agave) | low | `runqlat-bpfcc -p PID 10` |
| **Tokio runtime metrics** (`tokio::runtime::RuntimeMetrics`, stable subset) | worker busy ratio, global queue depth, per-worker park count | ~0 | export a few gauges every second (`worker_total_busy_duration`, `global_queue_depth`, `num_alive_tasks`) — **[PROPOSED]** small code addition |
| Tokio Console | per-task poll times, wakers, scheduled time | **needs `tokio_unstable` + `console-subscriber`**, adds instrumentation overhead; use only in H3, never on a production validator | `RUSTFLAGS="--cfg tokio_unstable"`; spawn `console_subscriber::init()` in the harness |
| Heap profiling: `heaptrack`, `bytehound`, jemalloc `prof` | allocation rate and hot allocation sites (callback conversion, per-batch `Vec`s, `FilteredUpdate`s, encode buffers) | heaptrack: high; use H3 | `heaptrack ./harness` |
| Allocation counting (`dhat` in H3) | allocations per message per stage | high, harness only | — |
| **Lock contention**: `perf lock`, `bpftrace` on futex | contention on broadcast tail mutex, Prometheus `RwLock`s, `SubscriptionTracker` | low–moderate | `perf lock record -p PID`; `futex` wait time per thread with bpftrace |
| **TCP / HTTP/2**: `ss -tin`, `tcpdump`/`wireshark` (h2 dissector with TLS keys off), `nstat` | send-queue occupancy, cwnd, RTT, retransmits, h2 WINDOW_UPDATE cadence, frame sizes | ~0 (`ss`); capture: moderate | `watch -n1 'ss -tin sport = :10000'`; `tcpdump -i any port 10000 -w cap.pcap` with kernel timestamps → T9w/T10a |
| Prometheus | queue depths, disconnect reasons, (proposed) stage histograms | ~0 | dashboards per [13](13-existing-metrics-and-instrumentation.md) and [15](15-instrumentation-proposal.md) |
| Hardware counters on hot functions | cache misses in filter maps / bitsets, memcpy bandwidth | ~0 | `perf record -e LLC-load-misses -g` |

## Profiling plan per question

| Question | Method |
|---|---|
| Is the callback expensive for Agave? | flamegraph filtered to `solTxStatusWrtr` / `solEntryNotif`; P1 histogram |
| Is `geyser_loop` or block reconstruction a serial bottleneck? | per-thread `perf top -t`; Tokio busy ratio; queue gauges; P5/P6 |
| Is filtering the cost? | flamegraph share of `Filter::get_updates` and children vs S (B2/B3) |
| Is encoding/compression the cost? | flamegraph share of `encode_raw`, `pre_encode`, `flate2`/`zstd` frames; B7 compression on/off |
| Are tasks waiting rather than working? | off-CPU flamegraph, `runqlat`, Tokio scheduled-vs-poll time (Console in H3) |
| Is the network/flow control the limit? | `ss -ti` send-q and cwnd; h2 window updates in pcap; B7 window/RTT matrix |
| Is the allocator a tail source? | heaptrack in H3; `perf` share of `malloc`/`free`; compare system allocator vs jemalloc/mimalloc in H3 only |

## Avoid

- Tokio Console, `dhat`, heaptrack on a production validator (overhead and memory).
- Per-message logging as a measurement method.
- Comparing wall-clock stamps from two hosts without a stated clock offset bound.
