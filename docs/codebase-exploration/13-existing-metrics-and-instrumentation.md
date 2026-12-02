# 13 — Existing metrics and instrumentation

**[EXISTING-METRIC]** inventory, **[VERIFIED]** at `4c95bb8`. Prometheus registry in `metrics.rs:31-289`,
served by hyper at `GET /metrics` on `prometheus.address` (`metrics.rs:291-353`; sample config `0.0.0.0:8999`).
`reset_metrics()` runs on every `on_load` (`metrics.rs:647-688`).

## Bottom line

- **No metric measures time.** There is no duration histogram anywhere in the plugin. Nothing computes
  `now − created_at`. There is no `tracing` crate and no spans; logging is `log` via `solana_logger`.
- The only stage-lag signals are **queue-depth gauges** (#5, #7), a **per-subscriber queue-weight histogram** (#12)
  and **slot-number gauges** (#2 vs #3), which give slot lag, not milliseconds.
- `MeteredBandwidthLayer` hooks receive an `Instant` and a `SystemTime` (~every 32 KiB) but both implementations
  ignore them (`metered.rs:70-75`, `billing.rs:70-75`).

## Inventory

| # | Metric | Type {labels} | Defined | Updated at | Measures | Time? | Limitations |
|---|---|---|---|---|---|---|---|
| 1 | `yellowstone_grpc_geyser_version` | IntCounterVec {build info} | :34-37 | once | build info | no | — |
| 2 | `…_slot_status` | IntGaugeVec {status} | :39-42 | `entry.rs:439,481` | last slot per Agave status, at callback | no | slot #, not time |
| 3 | `…_slot_status_plugin` | IntGaugeVec {status} | :44-47 | `grpc.rs:1823,1841` | last slot taken in by block reconstruction | no | #2 − #3 = slot lag |
| 4 | `…_invalid_full_blocks_total` | IntGaugeVec | :49-52 | **no call site** | — | — | dead |
| 5 | `…_message_queue_size` | IntGauge | :54-56 | inc `entry.rs:65,273`; dec `grpc.rs:1614,1629,2340` | depth of C1 (+ snapshot queue) | indirect | items, mixes two queues |
| 6 | `…_deshred_queue_size` | IntGauge | :58-60 | `entry.rs:72`, `grpc.rs:2605` | deshred backlog | indirect | **never registered → not exported** |
| 7 | `…_block_reconstruction_queue_size` | IntGauge | :62-64 | `grpc.rs:1624,1635,1685` | depth of C4 | indirect | items are batches *or* single msgs |
| 8 | `…_subscriptions_total` | IntGaugeVec {endpoint, subscription} | :66-69 | `grpc.rs:820,834,843` | active subscriptions | no | `endpoint` from client header → unbounded cardinality |
| 9 | `…_missed_status_message_total` | IntCounterVec | :71-74 | **no call site** | — | — | dead |
| 10 | `…_message_sent_count` | IntCounterVec {subscriber_id} | :76-82 | `grpc.rs:2109,2300,2610`, `contact_info.rs` | updates **enqueued** to C5 | no | **per-message label lookup on hot path**; counts enqueue, not socket write |
| 11 | `…_subscriber_send_bandwidth_load` | IntGaugeVec | :84-90 | **no call site** | — | — | dead |
| 12 | `…_subscriber_queue_size` | HistogramVec {subscriber_id, kind}, buckets 1..1e6 | :92-99 | `grpc.rs:2037` (per batch), `:2546`, `:841,:883` (0 on drop) | C5 occupancy in **weight units** | indirect | sampled per loop iteration (biased to busy times); drop-time 0 pollutes; high cardinality |
| 13 | `…_client_disconnects_total` | IntCounterVec {subscriber_id, reason} | :101-107 | `grpc.rs:842,884` | disconnect reasons (`client_channel_full`, `client_broadcast_lag`, …) | no | the best overload signal today |
| 14 | `…_account_update_data_size_kib` | Histogram | :109-115 | **never observed** | — | — | dead |
| 15 | `…_pre_encoded_cache_hit` | IntCounterVec {type} | :117-120 | `filter/message.rs:597,817` | reuse of pre-encoded bytes | no | label lookup per encode per subscriber (hot) |
| 16 | `…_pre_encoded_cache_miss` | IntCounterVec {type} | :122-125 | `encoder.rs:23,100`; `filter/message.rs:830` | lost `OnceLock` race (wasted encode) | no | mixed semantics |
| 17 | `…_concurrent_subscribe_per_subscriber_id` | IntGaugeVec | :127-133 | `grpc.rs:653-688` | streams per id | no | — |
| 18 | `…_total_traffic_sent_bytes` | IntCounter | :135-138 | `metered.rs:79` | DATA bytes after encode/compress, ≥32 KiB granularity | no | throughput only |
| 19 | `…_method_call_count` | IntCounterVec {method} | :140-143 | `grpc.rs:2648…3147` | RPC calls | no | help text wrong |
| 20 | `…_subscription_limit_exceeded_total` | IntCounterVec | :145-151 | `grpc.rs:677` | — | no | — |
| 21 | `…_service_outbound_bytes` | IntGaugeVec {subscriber_id, uri_path} | :153-156 | `metered.rs:43,80` | bytes per active stream | no | gauge used as counter, resets → `rate()` wrong |
| 22 | `…_event_dropped_total` | IntCounterVec {event} | :158-164 | `entry.rs:263,306` | `owner_reject` drops | no | — |
| 23 | `…_block_mismatch_transaction` | IntCounter | :166-168 | `block_reconstruction_v2.rs:263` | meta tx count ≠ received | no | — |
| 24 | `…_untrack_slot_event_dropped_total` | IntCounter | :170-172 | **no call site** | — | — | dead |
| 25 | `…_ip_concurrent_rate_limit_exceeded_total` | IntCounterVec {remote_peer_ip} | :175-181 | `ratelimit.rs:28` | — | no | IP label cardinality |
| 26–27 | `…_unauthorized_count_total`, `…_authorized_count_total` | IntCounter | :183-191 | `auth.rs` | — | no | — |
| 28 | `…_method_ratelimited_count_total` | IntCounterVec | :193-199 | `ratelimit.rs:193` | — | no | — |
| 29 | `…_filter_stats` | HistogramVec {subscriber_id, type, prop} | :201-227 | `grpc.rs:2780` | filter shape sizes | no | very high cardinality |

## Logging on hot paths

- Callbacks, `geyser_loop`: no per-event logs.
- Block reconstruction: `warn!`/`error!` only on anomalies (per bank).
- `info!` "sending ping" **every 10 s per subscriber** (`grpc.rs:2711`) — noisiest steady-state log.
- Per-update logging: none. Good — and logs must not become the measurement method.

## Coverage of the pipeline

| Stage (see [14](14-end-to-end-latency-model.md)) | What exists | Measurable today? |
|---|---|---|
| T0 Agave produces event | — | **no** |
| T1→T2 callback duration | — | **no** |
| T3→T4 C1 queue wait | depth gauge #5 | depth only |
| T4→T5 `geyser_loop` batch work | — | no |
| T5→T6 broadcast → subscriber wake | — | no |
| T6→T7 filtering + enqueue | `message_sent_count` (#10) count only | no |
| T7→T8 C5 queue wait | queue weight histogram #12 | depth only |
| T8→T9 encode / compress | cache hit/miss counts | no |
| T9→T9w h2 / socket | bytes #18, #21 | throughput only |
| Block reconstruction take-in, seal, gating | depth #7, slot gauges #2/#3, mismatch #23 | depth / slot lag only |
| Network transit, client decode | `created_at` on the wire | only client-side wall-clock diff (includes skew) |
| Overload outcome | disconnect reasons #13 | yes (counts) |

## Defects worth fixing anyway (not latency)

Dead metrics #4, #9, #11, #14, #24; #6 not registered; #19 help text; config comment says traffic threshold
64 KiB but code uses 32 KiB (`config.rs:395-396` vs tools `metered.rs:18`); #21 gauge-as-counter.
