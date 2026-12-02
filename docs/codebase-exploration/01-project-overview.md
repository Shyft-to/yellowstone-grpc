# 01 — Project overview

> **Status legend used in every document**
>
> | Tag | Meaning |
> |---|---|
> | **[VERIFIED]** | Read directly in the source at the commit below. File:line references given. |
> | **[EXISTING-METRIC]** | Something the code already measures today. |
> | **[PROPOSED]** | Instrumentation or experiment we suggest. Not implemented. |
> | **[HYPOTHESIS]** | Expected bottleneck or cost, reasoned from code. **Not measured.** |
> | **[MEASURED]** | A number from an experiment that was actually run. (None yet — see [16](16-benchmarking-strategy.md).) |
> | **[OPTIMIZATION]** | Possible change. Untested; never presented as a proven win. |

## What we looked at

| Item | Value |
|---|---|
| Repository on disk | `/Users/rex/Documents/research/yellowstone-grpc` |
| Branch | `master` |
| Commit | `4c95bb8e1863667670162ec6eb59435e95a0e663` — "chore: bump agave crates to 4.4.2, plugin to 17.0.3 (#950)", 2026-11-27 |
| Plugin crate version | `yellowstone-grpc-geyser` 17.0.3 (`yellowstone-grpc-geyser/Cargo.toml:3`) |
| Agave interface | 4.4.2 crates (`agave-geyser-plugin-interface`) |
| Key deps (Cargo.lock) | tonic 0.14.9, hyper 1.12.0, h2 0.4.20, prost 0.14.4, tokio 1.54.1 |

### Shyft fork vs upstream **[VERIFIED]**

The local clone's `origin` is `https://github.com/rpcpool/yellowstone-grpc.git` (upstream, Triton One).
`git ls-remote` on both remotes on 2026-12-02 gives:

| Remote | `HEAD` / `master` |
|---|---|
| `Shyft-to/yellowstone-grpc` | `4c95bb8e…` |
| `rpcpool/yellowstone-grpc` | `4c95bb8e…` |

So **the Shyft fork's default branch is byte-identical to upstream at this commit.** Everything in these
documents applies to both. Shyft-specific work lives only in side branches of the fork. Some of them are
clearly about latency and are worth reviewing later (not analysed here):
`geyser-lat/pinned-dispatch-thread`, `impl/T2-geyser-dispatch-is-a-cpu-pinned-spin-l…`,
`experimental-perf`, `fix-performance-issue`, `filters-queues`, `consistent_producer_assignment`,
`agentic_optimization`, `perf/direct-delivery-slim` (that last one is on upstream too).

## What Yellowstone gRPC is

A **Solana Geyser plugin**: a shared library (`cdylib`) that the Agave validator loads with
`--geyser-plugin-config`. Agave calls the plugin's callbacks (account written, transaction executed,
entry produced, bank created/frozen, slot status, …). The plugin turns every callback into an internal
`Message`, and an embedded **tonic gRPC server** running on the plugin's own Tokio runtime streams those
messages, filtered per subscriber, to remote clients.

```mermaid
flowchart LR
    subgraph Validator["Agave validator process"]
      A[Agave threads<br/>replay, solTxStatusWrtr,<br/>solEntryNotif, …] -->|"GeyserPlugin callbacks<br/>(sync, on Agave's thread)"| P[plugin/entry.rs]
      subgraph RT["Plugin Tokio runtime (solGeyserGrpcNN threads)"]
        P -->|unbounded mpsc| GL[geyser_loop]
        GL -->|broadcast processed| CL[client_loop × N]
        GL -->|unbounded mpsc| BR[block_reconstruction_loop]
        BR -->|broadcast processed/confirmed/finalized| CL
        CL -->|LoadAware queue| T[tonic/hyper/h2<br/>encode + write]
      end
    end
    T -->|HTTP/2 over TCP/TLS| C[Client<br/>yellowstone-grpc-client]
```

## The question this investigation answers

> How much latency does Yellowstone add between "Agave calls the plugin" and "a client has the decoded
> update", where exactly is it spent, and how can it be reduced without breaking ordering or delivery
> guarantees?

Short answer at this stage (details in [14](14-end-to-end-latency-model.md) and [18](18-latency-bottleneck-analysis.md)):

- **There is no in-process latency measurement today.** The only timestamp is `created_at`, a wall-clock
  value stamped at callback time and forwarded to the client. No histogram measures queue wait, filter time,
  encode time or write time. **[VERIFIED]** (see [13](13-existing-metrics-and-instrumentation.md))
- The live, processed-commitment path has **3 asynchronous hops** inside the plugin
  (callback → `geyser_loop` → `client_loop` → tonic body poll), and **no timer-based batching**: every hop
  drains what is ready and moves on. **[VERIFIED]**
- The **most likely latency contributors** are per-subscriber serial filter + encode work, per-message
  Prometheus label lookups in `client_loop`, deep protobuf conversion on Agave's notifier threads, and
  Tokio scheduling across the hops. All of these are **[HYPOTHESIS]** until the instrumentation in
  [15](15-instrumentation-proposal.md) is added and the benchmarks in [16](16-benchmarking-strategy.md) are run.

## Scope note from `AGENTS.md`

The project states the plugin is supported **only on non-leader, unstaked RPC nodes with RPC enabled**
(`AGENTS.md`, "Scope"). Every bank it sees is a replayed bank. Leader-only orderings are out of scope, and
this investigation follows the same scope.

## Where to go next

- Repo layout: [02](02-repository-and-workspace-structure.md)
- Architecture: [03](03-overall-architecture.md)
- The full path, step by step: [12](12-complete-execution-flow.md)
- The latency model: [14](14-end-to-end-latency-model.md)
