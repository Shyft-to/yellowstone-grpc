# 22 — Measuring per-message latency with Prometheus

Two histograms. Both start at the same instant: `created_at`, which the plugin stamps inside the Agave geyser
callback (after converting the event).

| Metric | Where | Measures | Clock |
|---|---|---|---|
| `yellowstone_grpc_geyser_message_latency_seconds{kind}` | plugin (`/metrics` on `prometheus.address`) | callback → update **encoded for a subscriber** (just before compression and the socket write). Every hop inside the plugin. | one host: no skew |
| `yellowstone_client_message_latency_seconds{kind}` | `latency` example client (`/metrics` on `--metrics-listen`) | callback → update **decoded by the client**: plugin + network + client decode | two hosts: includes clock offset |
| `yellowstone_client_negative_latency_total{kind}` | client | updates that looked like they came from the future (clock offset) | — |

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

The code is in `yellowstone-grpc-geyser` (`metrics.rs`, `plugin/filter/message.rs`, `grpc.rs`).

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
