# 22 — Measuring per-message latency with Prometheus

`created_at` is stamped on the **first line of every geyser callback** (`Plugin::with_inner` in
`plugin/entry.rs`), before any conversion or send. Everything below starts there.

```text
Agave ─► callback entry = created_at ─► convert ─► send ─► callback returns
                 │                                              │
                 ├──────── callback_seconds (on Agave's thread) ┘
                 │
                 ├── … geyser_loop ─► client_loop ─► queue ─► encode ┐  message_latency_seconds (plugin)
                 │                                                    │
                 └── … ─► compress ─► socket ─► network ─► decode ────┘  client_message_latency_seconds = TOTAL
```

| Metric | Where | From → to | Clock |
|---|---|---|---|
| **`yellowstone_client_message_latency_seconds{kind}` — TOTAL** | `latency` client (`--metrics-listen`) | callback entry → **decoded by the client**. Everything: callback, plugin queues, filter, encode, compression, socket write, network, client decode | two hosts: includes clock offset (run the client on the validator host for zero offset) |
| `yellowstone_grpc_geyser_message_latency_seconds{kind}` | plugin (`prometheus.address`) | callback entry → **encoded for a subscriber** (just before compression and the socket write) | one host: no skew |
| `yellowstone_grpc_geyser_callback_seconds{callback}` | plugin | callback entry → callback return, on Agave's thread (conversion + channel send) | monotonic (`Instant`) |
| `yellowstone_client_negative_latency_total{kind}` | client | updates that looked like they came from the future (clock offset) | — |

**Sampling (1 in N), like richat-edge's `latency_sample_rate`.** Only sampled messages are timed. Every other
message pays a hash of `created_at` and nothing more, with no extra clock read and no histogram update.

- **Plugin:** `"prometheus": { "address": "0.0.0.0:8999", "latency_sample_rate": 64 }`. Default 64; `1` times
  every message. Read at plugin load.
- **Client:** `--latency-sample-rate 64`, same default.
- **Same messages everywhere.** The decision is a hash of `created_at` (`metrics::latency_sampled`), stamped
  once at callback entry. The callback timer, the encode timer and a client using the same rate therefore all time
  the *same* messages, so their percentiles compare directly. (richat carries the decision along with the
  message; deriving it from `created_at` needs no new field.)
- **Counts are a sample:** `_count` ≈ real count / N. Percentiles and means are unaffected. At N = 64, P99.9 needs
  ≥ 640 000 messages in the window.

Not measurable from the plugin: Agave's own time **before** it calls the callback (Agave passes no timestamp),
and your application's work **after** it receives the update.

`kind` = `account`, `transaction`, `transaction_status`, `entry`, `slot`, `block_meta`, `block`, `block_footer`,
`entry_update_parent`.

**Scope of the plugin metric:** only live subscribers at **processed** commitment. Replays and confirmed/finalized
streams are excluded, because their `created_at` is older by the replay or consensus wait. Each update is counted
once per subscriber that receives it.

**How to read the kinds:**

- `account`, `transaction`, `entry` are pure pipeline latency.
- `block_meta` at processed also waits for the bank to complete and for Agave's own Processed notification.
- `block` and the `slot` commitment statuses are stamped later, when block reconstruction builds them. See
  [07](07-transaction-account-slot-block-processing.md).

## 1. Build and load the plugin

The code is in `yellowstone-grpc-geyser` (`metrics.rs`, `plugin/entry.rs`, `plugin/message.rs`, `plugin/filter/message.rs`, `grpc.rs`).

```bash
cargo build --release -p yellowstone-grpc-geyser
```

Make sure the plugin config has `"prometheus": { "address": "0.0.0.0:8999" }`, then restart the validator with
the new `.so`. Check that the metric exists:

```bash
curl -s localhost:8999/metrics | grep yellowstone_grpc_geyser_message_latency_seconds_count
```

The series appear once a processed subscriber is receiving updates.

## 2. Run the latency client

Run it on the RPC host itself (no clock offset), or on a chrony- or PTP-synced host:

```bash
cargo run --release --bin latency -- \
  --endpoint http://127.0.0.1:10000 \
  --metrics-listen 0.0.0.0:9101
# options: --x-token <TOKEN>  --vote  --account-owner <PROGRAM_ID> (repeatable)
curl -s localhost:9101/metrics | grep yellowstone_client_message_latency_seconds_count
```

By default it subscribes to non-vote transactions, slots and block meta at processed. Add `--account-owner` to
include accounts. The client itself is a processed subscriber, so it also feeds the plugin metric.

## 3. Prometheus

```bash
prometheus --config.file=docs/codebase-exploration/latency/prometheus.yml
# or
docker run --rm --network host -v "$PWD/docs/codebase-exploration/latency/prometheus.yml:/etc/prometheus/prometheus.yml" prom/prometheus
```

Open `http://localhost:9090/graph`, paste a query, and pick the **Graph** tab.

## 4. Queries to plot

Inside the plugin, P50/P99 per kind:

```promql
histogram_quantile(0.5,  sum by (le, kind) (rate(yellowstone_grpc_geyser_message_latency_seconds_bucket[1m])))
histogram_quantile(0.99, sum by (le, kind) (rate(yellowstone_grpc_geyser_message_latency_seconds_bucket[1m])))
```

End to end at the client, P50/P99 per kind:

```promql
histogram_quantile(0.5,  sum by (le, kind) (rate(yellowstone_client_message_latency_seconds_bucket[1m])))
histogram_quantile(0.99, sum by (le, kind) (rate(yellowstone_client_message_latency_seconds_bucket[1m])))
```

Average plugin time vs. average end to end (transactions):

```promql
sum(rate(yellowstone_grpc_geyser_message_latency_seconds_sum{kind="transaction"}[1m]))
  / sum(rate(yellowstone_grpc_geyser_message_latency_seconds_count{kind="transaction"}[1m]))

sum(rate(yellowstone_client_message_latency_seconds_sum{kind="transaction"}[1m]))
  / sum(rate(yellowstone_client_message_latency_seconds_count{kind="transaction"}[1m]))
```

Network + client decode, as a difference of means. Means subtract exactly; quantiles don't. This counts only
messages the latency client received, though the plugin metric covers every processed subscriber:

```promql
  sum(rate(yellowstone_client_message_latency_seconds_sum{kind="transaction"}[1m]))
/ sum(rate(yellowstone_client_message_latency_seconds_count{kind="transaction"}[1m]))
-
  sum(rate(yellowstone_grpc_geyser_message_latency_seconds_sum{kind="transaction"}[1m]))
/ sum(rate(yellowstone_grpc_geyser_message_latency_seconds_count{kind="transaction"}[1m]))
```

Time Agave's thread spends inside each callback, P99:

```promql
histogram_quantile(0.99, sum by (le, callback) (rate(yellowstone_grpc_geyser_callback_seconds_bucket[1m])))
```

Throughput per kind, and the clock-offset alarm (should stay at 0):

```promql
sum by (kind) (rate(yellowstone_grpc_geyser_message_latency_seconds_count[1m]))
sum by (kind) (rate(yellowstone_client_negative_latency_total[5m]))
```

## 5. Reading the numbers

- The plugin histogram is **Yellowstone's own latency**, up to encoding. It does not include compression or the
  socket write, and the validator's own delay before the callback is not covered either.
- The client histogram minus the plugin histogram is **network + client decode (+ clock offset)**.
- Bucket resolution is 50 µs to 5 s on the server and 100 µs to 10 s on the client. Quantiles interpolate inside
  a bucket, so treat them as ±1 bucket.
- Look at P99 and max as well as P50; tails come from bursts, slow subscribers and scheduling
  ([18](18-latency-bottleneck-analysis.md)).
