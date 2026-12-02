# 16 — Benchmarking strategy

**Everything below is [PROPOSED]. No benchmark has been run. There are no [MEASURED] results yet.**

## What exists today **[VERIFIED]**

| Tool | What it measures | Run |
|---|---|---|
| `yellowstone-grpc-geyser/benches/filter.rs` (Criterion, warm-up 1 s, 3 s) | `Filter::get_updates` CPU for account scans (N ∈ {1,2,8,64,65,256} filters × P ∈ {1,100,10k} keys, hit/miss/near-miss), cuckoo-only filters, `Filter::new`, slots-only dispatch, tx `account_include` (|I| up to 10k) | `cargo bench -p yellowstone-grpc-geyser --features bench --bench filter` |
| `yellowstone-grpc-geyser/benches/encode.rs` (warm-up 3 s, 5 s) | `FilteredUpdate::encode_to_vec` ("ref", custom encoder) vs building a prost `SubscribeUpdate` ("prost") for accounts, txs, blocks | `cargo bench -p yellowstone-grpc-geyser --features bench --bench encode` |
| e2e (`yellowstone-e2e`) | correctness scenarios; times whole scenarios only | see `AGENTS.md` |

Caveat on `encode.rs`: fixtures reuse the same `Arc`s, so after the first iteration the "ref" numbers measure the
**warm-cache** path (memcpy of pre-encoded bytes + a Prometheus counter). Cold pre-encode cost is not isolated.

**There is no `geyserbench` in this repository** and no end-to-end latency tool. (geyserbench is an external
project that compares *arrival order/time* of the same events across several gRPC endpoints from one client; it
measures relative client-observed latency between providers, not internal stages. It is useful for B0 below but
cannot attribute latency to stages.)

## Test harnesses to build (non-invasive)

| Harness | Description | Why |
|---|---|---|
| **H1 – live node** | Agave RPC node (non-voting, RPC on, as in `AGENTS.md` scope) on mainnet or a private cluster, plugin built with the `latency-metrics` feature ([15](15-instrumentation-proposal.md)) | realistic event mix and burstiness |
| **H2 – private cluster with load** | `solana-test-validator` or a small local cluster + `bench-tps`-style transaction load with controllable TPS and account sizes | controllable throughput; repeatable |
| **H3 – synthetic pipeline driver** | A benchmark binary that links the plugin as an `rlib`, calls `GrpcService::create(config, …, messages_rx)` (`grpc.rs:1120`, public) with an mpsc it feeds with synthetic `Message`s at a controlled rate (fixtures in `plugin/filter/fixtures.rs` under `feature = "bench"`), then attaches N real tonic clients over loopback/UDS | isolates **Yellowstone only** — no Agave, no network; exact control of rate, size, burst, subscribers |
| **H4 – record & replay** | Record a real stream (subscribe with broad filters), store `SubscribeUpdate`s, rebuild internal `Message`s (struct fields are public; `MessageTransactionInfo::fill_account_keys` exists for this) and replay them through H3 at 1×/2×/5× speed | realistic content with H3's control |
| **C – latency client** | `examples/rust/src/bin/latency.rs` (P11): N subscriptions on M connections, records `now − created_at` (wall) and decode time (`Instant`) per kind in HDR histograms; prints min/P50/P90/P95/P99/P99.9/max, count, msgs/s, bytes/s | client-observed distributions |

Host setup for every run: fixed CPU frequency governor (`performance`), record kernel, CPU model, core count, Tokio
`worker_threads`/`affinity`, chrony/PTP status and estimated offset, NIC, MTU; client on the same host (no skew) or on
a PTP-synced host (state the bound).

## Experiments

Each experiment lists **workload → variables → measurements → expected output → how to compare**. Primary metric:
server-side `T9w − T1` (P1–P10) and same-host client-observed `T10b − T2`, as distributions.

### B0 — Baseline sanity (H1)
- **Workload:** one client, `transactions` filter with `vote=false, failed=false`, processed commitment.
- **Measure:** P1–P10 histograms; client `now − created_at`; CPU of the validator process; plugin thread CPU.
- **Expected output:** table of percentiles per stage + per kind; this is the reference for all others.
- **Compare:** run 3× ≥30 min; variability of P50/P99 across runs defines the noise floor.

### B1 — Instrumentation overhead (H3)
- **Variables:** `latency-metrics` off / on; sampling 1/1, 1/64.
- **Measure:** client-observed latency, CPU per 1 M messages.
- **Accept:** difference within B0 noise.

### B2 — Subscriber scaling (H3, then H1)
- **Variables:** S = 1, 10, 50, 100, 200, 500 identical subscribers; then S with **different** filters.
- **Measure:** P4 (broadcast → subscriber), P7 (filter batch time), P8 (queue wait), per-subscriber latency spread,
  total CPU, Tokio worker utilisation, context switches (`perf stat -e context-switches`).
- **Expected:** latency vs S curve; slope tells whether fan-out wakeups or filter CPU dominates.

### B3 — Filter complexity (H3 with H4 data)
- **Variables:** none; 1 simple account filter; 10/100 account filters; owner + memcmp + datasize; tx include of
  1/100/10 000 keys; with/without cuckoo; `required`/`exclude`; token-owner expansion; blocks filters ×1/×5.
- **Measure:** P7 per batch and per message, CPU; plus the Criterion `filter` bench extended to the uncovered cases.
- **Expected:** cost per message per filter shape; confirms or refutes [09](09-filtering-engine.md) rankings.

### B4 — Message size (H3)
- **Variables:** accounts 0 B / 165 B / 10 KiB / 1 MiB / 10 MiB; txs small / typical / large (many ixs, logs);
  block messages with/without accounts/entries.
- **Measure:** P1 (callback copy/convert), P9 (encode), P8 (queue wait behind large items), bytes/s.
- **Expected:** head-of-line effect of large items on small items sharing a connection.

### B5 — Throughput & bursts (H2/H3)
- **Variables:** steady 1k / 10k / 50k / 100k msgs/s; bursts (e.g. 10× for 200 ms every 2 s); slot-boundary bursts
  (account write storms at freeze).
- **Measure:** all stages + `message_queue_size`, `block_reconstruction_queue_size`; batch size histograms (P2).
- **Expected:** knee point where queues start to grow; tail amplification during bursts.

### B6 — Slow and stalled consumers (H3)
- **Variables:** one client reading at 50% of the rate; one that stops reading for 1/5/30 s; one with a tiny h2
  window; vs. healthy clients on the same server.
- **Measure:** healthy clients' P99 (isolation), slow client's queue weight and disconnect reason/time.
- **Expected:** healthy clients unaffected except via CPU; slow client disconnected at capacity.

### B7 — Configuration comparisons (H3, then H1)
| Knob | Values |
|---|---|
| compression | none / gzip / zstd (client `accept_compressed`) |
| transport | TCP plaintext / TLS / UDS |
| `server_http2_adaptive_window` | off / on; initial windows 64 KiB / 1 MiB / 8 MiB; same on client |
| `channel_capacity` / broadcast capacities | 10k / 100k / 250k (memory + disconnect timing; latency should not change for fast clients) |
| `geyser_subscriber_weight_capacity` | 1k / 10k / 250k |
| `tokio.worker_threads` | 2 / 4 / 8 / 16; with and without `affinity` isolation from Agave cores |
| network RTT (tc netem) | 0 / 1 / 10 / 50 ms — shows flow-control limits |

### B8 — Block reconstruction load (H1/H4)
- **Measure:** P5, P6, time from BlockMeta callback to Block/BlockMeta broadcast at processed, and to Processed status.
- **Expected:** how much of the processed BlockMeta delay is Agave's Processed gating vs plugin work.

## Comparing results

- Always compare distributions (P50/P90/P99/P99.9 + max) with sample counts; plot CDFs and latency-vs-load curves.
- Use the same message keys for sampled stages (deterministic sampling) so stage distributions are joinable.
- A change "improves latency" only if the client-observed and server-side P50 **and** P99 move beyond the B0 noise
  floor in ≥3 repeated runs, and throughput/CPU did not regress.
- Keep raw histogram exports (Prometheus snapshots, HDR logs) under `docs/codebase-exploration/results/<date>-<experiment>/`.
