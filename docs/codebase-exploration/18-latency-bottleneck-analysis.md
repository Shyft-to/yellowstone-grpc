# 18 — Latency bottleneck analysis

**Every bottleneck below is a [HYPOTHESIS] derived from reading the code at `4c95bb8`. None is [MEASURED].**
Rank = expected contribution to *processed-commitment, client-observed* latency for a typical RPC-node deployment,
before measurement. The ranking must be revised after B0–B8 ([16](16-benchmarking-strategy.md)).

## Summary ranking

| Rank | Suspected bottleneck | Stage | Evidence | Grows with | How to confirm |
|---|---|---|---|---|---|
| 1 | **Per-subscriber serial filter + enqueue of whole batches** | T6→T7 | `client_loop` filters up to 1024 msgs in one poll (`grpc.rs:2105-2126`); no shared matching | S × msg rate × filter cost | P7; B2/B3; flamegraph share of `get_updates` |
| 2 | **Subscriber queue wait incl. HTTP/2 flow control** | T7→T8 | encode/write only when h2 has window (`10`); default 64 KiB windows, adaptive window off (`config.rs:383-392`) | bandwidth × RTT; large messages | P8 vs client RTT; B7 window × netem matrix; `ss -ti` |
| 3 | **Per-subscriber encode + compression** | T8→T9 | encode in tonic per subscriber; compression per message per subscriber (gzip/zstd enabled by default if client asks) | S × bytes | P9; B7 compression on/off |
| 4 | **Tokio scheduling across 3 async hops on a runtime shared with filters, encoding, TLS** | T3→T4, T5→T6, T7→T8 | single multi-thread runtime for everything (`entry.rs:135-156`); sample config pins 8 workers to 4 cores | CPU load, worker count, affinity overlap with Agave | P2/P4/P8 tails vs CPU; `runqlat`; off-CPU flamegraph |
| 5 | **Callback conversion on Agave notifier threads** (transactions) | T1→T3 | deep `convert_to` with tens–hundreds of allocations per tx on `solTxStatusWrtr` (`message.rs:273-305`, `convert_to.rs:118-177`) | TPS, tx size | P1; flamegraph of `solTxStatusWrtr` |
| 6 | **Cold pre-encode & wasted races** | T8→T9 (first subscriber), block recon | lazy account pre-encode by first subscriber (copies data twice); tx encoded by block recon *and* first subscriber concurrently, loser discarded (`encoder.rs:18-25`, `block_reconstruction_v2.rs:175`) | msg size | P9 `pre_encode`; `pre_encoded_cache_miss` rate |
| 7 | **Prometheus label lookups per message** | T6→T7, T8→T9 | `with_label_values(&[subscriber_id])` per sent update (`grpc.rs:2109`); per encode `pre_encoded_cache_hit` (`filter/message.rs:597,817`) | S × updates | flamegraph share of `prometheus::vec`; B1-style A/B |
| 8 | **Single block-reconstruction task** | Block/BlockMeta/status, all confirmed/finalized content | serial map updates + tx pre-encode + seal + broadcasts (`grpc.rs:1641-1925`) | accounts & txs per slot | P5/P6; `block_reconstruction_queue_size` |
| 9 | **Head-of-line behind large items** | T7→T9 | one connection task encodes items in FIFO; blocks / 10 MiB accounts ahead of small updates (`10`) | message size mix | B4 |
| 10 | **Broadcast wake fan-out** | T5→T6 | one `broadcast::send` wakes all S receivers | S | P4 − P3 vs S |
| 11 | **Deshred broadcast on Agave thread, unbatched** | deshred | `entry.rs:70-74`, one send per tx | K deshred subscribers × TPS | P1 (`kind=deshred`) |
| 12 | Block filters re-walk/re-encode per filter | T6→T9 for `blocks` subscribers | `filter.rs:2224-2294` | N block filters × block size | B3 blocks case |

## Structural facts that bound the analysis **[VERIFIED]**

- **No timers anywhere on the live path** (batching drains what's ready; tonic flushes when the queue is empty).
  Latency is therefore *work + waiting for CPU + waiting for flow control*, never "waiting for a batch to fill".
- **3 in-process async hops** on the processed path (C1, C2, C5) + the network + 1 client hop.
- **BlockMeta/Block/statuses at processed are gated** on seal and Agave's Processed notification
  ([07](07-transaction-account-slot-block-processing.md)) — client-observed delay on those includes validator-side
  gating that is not pipeline cost.
- **Confirmed/finalized latency is dominated by consensus**, not by Yellowstone.

## Tail-latency sources to watch

| Source | Mechanism in this code |
|---|---|
| Batch position | message k in a 1024-message batch waits for filtering of messages 1..k-1 in the same `client_loop` poll |
| Scheduler | `geyser_loop` / block reconstruction preempted or queued behind CPU-heavy `client_loop` polls on the same workers |
| Queue buildup | C1 / C4 unbounded: during bursts (slot-boundary account storms) queue wait grows without bound until drained |
| Flow control | h2 window exhaustion on high-RTT clients; recovers per RTT |
| Large messages | encode/compress of blocks and big accounts on the connection task |
| Allocator | bursts of small allocations in callbacks (tx conversion) and per-batch `Vec`s across many threads |
| Lock contention | broadcast tail mutex (send) and per-slot read locks (recv) under many subscribers; Prometheus `RwLock` read lock word |
| Slow consumers | they don't slow others directly, but their encode/backlog consumes shared workers |
| Client | decode + app on the same task; Node client's double decode |

## What is probably *not* a bottleneck (verify cheaply)

- `geyser_loop` per-batch work (no per-message work besides moves) — confirm with P3.
- Service layers (auth, x-token, rate limit): per request, not per message — confirm by flamegraph share ≈ 0.
- `metered` body: counter add per frame, hook every 32 KiB.
- TCP Nagle: disabled (`TCP_NODELAY` hard-coded).
- `SystemTime::now()` per message for `created_at`.

## Expected order of magnitude **[HYPOTHESIS, to be replaced by measurements]**

On an unloaded node with a handful of simple subscribers, the plugin's own processing per message should be in the
low microseconds to tens of microseconds per stage, with total server-side latency dominated by scheduling wakeups
(each a few µs to tens of µs) — i.e. far below network RTT. Under load (many subscribers, large filters, compression,
bursts) the tail is expected to be dominated by ranks 1–4. **These are expectations only; do not quote them as results.**
