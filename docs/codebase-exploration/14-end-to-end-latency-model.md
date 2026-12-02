# 14 — End-to-end latency model

Goal: separate **(1) validator-side delay**, **(2) Yellowstone processing delay**, **(3) network delay**,
**(4) client-side delay** — and never report a sum as "Yellowstone latency".

## 1. Clocks and timestamps — definitions

| Term | Meaning | Rust | Use for |
|---|---|---|---|
| **Wall-clock time** | Calendar time; can jump (NTP step), slew, differs between machines | `SystemTime::now()` | correlating events *across* machines, only with known sync error |
| **Monotonic time** | Never goes backwards; meaningless across processes/machines | `Instant::now()` (CLOCK_MONOTONIC on Linux) | **all in-process durations** |
| **Event timestamp** | A wall-clock value carried with the data (`created_at`, `block_time`, footer `block_producer_time_nanos`) | `prost_types::Timestamp` | cross-machine latency estimates, with skew error |
| **In-process elapsed** | `Instant` difference measured inside one process | `Instant::elapsed()` | stage durations, histograms |

Rules adopted here:

- In-process stage durations use `Instant` only. **Never subtract two `SystemTime`s to get an in-process duration.**
- A server wall-clock timestamp minus a client wall-clock timestamp is only valid **± (clock offset error)**.
  With NTP over the internet expect ~1–10 ms error; NTP on a LAN ~0.1–1 ms; PTP with hardware timestamping
  ~1–10 µs. **[external, typical values]** Report the error bound with every cross-machine number.
- A server can carry a monotonic stamp across tasks (store `Instant` in the message), but it can never be sent to
  a client meaningfully.

## 2. Measurement points adapted to the real code

The prompt's T0–T10 mapped onto the actual implementation ([12](12-complete-execution-flow.md) has the code refs).

| Point | Definition in this code | Exists today? | Where it would be taken |
|---|---|---|---|
| **T0** | Agave produced the event | **No.** Agave passes no timestamp to `notify_transaction_for_bank` etc. Only weak proxies: `block_time` (1 s resolution), Alpenglow footer `block_producer_time_nanos` (**leader's** clock, per block) | cannot be taken inside the plugin |
| **T1** | Callback entry | No | first line of each `Plugin::*` callback (`entry.rs`) |
| **T2** | Conversion done (`created_at` stamped here, wall clock) | **Partly**: `created_at` ≈ T2 in wall clock. For accounts and transactions the struct literal evaluates `created_at` **after** the conversion field (`message.rs:244-250`, `354-359`) | — |
| **T3** | Enqueued on C1 (callback returns right after) | No | `send_message` (`entry.rs:63`) |
| **T4** | `geyser_loop` dequeued the batch | No | after `next_batch` (`grpc.rs:1607`) |
| **T5** | Batch broadcast on C2 | No | `grpc.rs:1616` |
| **T6** | `client_loop` received the batch | No | after `messages_rx.recv()` (`grpc.rs:2088`) |
| **T7** | Update enqueued on C5 (filtering done) | No | after `try_send` (`grpc.rs:2107`) |
| **T8** | tonic polled the update from C5 | No | `LoadAwareReceiver::poll_next` (`util/stream.rs:391-400`) |
| **T9** | Encode (+compress) done | No — inside tonic `encode_item` | wrap `prost::Message::encode_raw` of `FilteredUpdate` or measure per-chunk in `MeteredBody` |
| **T9w** | Bytes handed to h2/socket | No (only byte counts in `MeteredBody`) | `MeteredBody::poll_frame` (tools `metered.rs:240-265`) |
| **T10a** | Bytes arrived at client host | No | packet capture (kernel timestamp) or client h2 task |
| **T10b** | Client decoded the message | No | after `stream.next()` returns (`GeyserStream::poll_next`) |
| **T10c** | Application handled it | No | user code |

### Which points can be separately observed

- T1, T2, T3: same Agave thread, sequential, cheap to time with `Instant`.
- T4/T5: same task. T3→T4 is an **async boundary** (queue + wake + schedule).
- T6/T7: same task. T5→T6 is an async boundary (broadcast + wake, per subscriber).
- T8/T9/T9w: same task (hyper connection task), but inside tonic/hyper — T9 and T9w need a wrapper; **T7→T8 is an async
  boundary** that also includes h2 flow-control stalls.
- T9w→T10a: network (kernel send buffer, NIC, wire, receiver kernel).
- T10a→T10b: client async boundary + decode.

## 3. Latency components

Each row is a duration. "Yellowstone" = inside the plugin process, measurable with monotonic clocks on the server.

| Component | Formula | Owner | Clock |
|---|---|---|---|
| Validator production delay | T1 − T0 | **validator** (Agave queues, e.g. TSS, entry notifier) | not measurable in plugin |
| Callback processing | T3 − T1 (≈ T2 − T1 + tiny) | **Yellowstone** (but executed on Agave's thread — also slows Agave) | `Instant` |
| C1 queue wait | T4 − T3 | Yellowstone | `Instant` carried in message or per-batch |
| `geyser_loop` processing | T5 − T4 | Yellowstone | `Instant` |
| Broadcast fan-out wait | T6 − T5 | Yellowstone (scheduler) | `Instant` (carried batch stamp) |
| Filtering + enqueue | T7 − T6 | Yellowstone | `Instant` |
| Subscriber queue wait | T8 − T7 | Yellowstone **+ transport backpressure** (h2 window) | `Instant` carried in `FilteredUpdate` |
| Serialization (+compression) | T9 − T8 | Yellowstone (tonic) | `Instant` |
| Write | T9w − T9 | Yellowstone/tonic/hyper + kernel | `Instant` |
| **Server-side Yellowstone latency** | **T9w − T1** | Yellowstone | `Instant`, all on server |
| Network transit | T10a − T9w | **network** | needs synced clocks or RTT/2 estimate |
| Client receive + decode | T10b − T10a | **client** | client `Instant` |
| Client application | T10c − T10b | **client** | client `Instant` |
| **Client-observed latency** | T10b − T2 ≈ `client_now − created_at` | everything after T2 + clock skew | wall clocks of two machines |

**Today only the last row is observable**, and only if the client computes it — no tool in the repo does.

## 4. Separating the four parts — measurement design **[PROPOSED]**

```mermaid
flowchart LR
    subgraph V["(1) Validator"]
      T0 --> T1
    end
    subgraph Y["(2) Yellowstone — server Instant histograms"]
      T1 --> T3 --> T4 --> T5 --> T6 --> T7 --> T8 --> T9 --> T9w
    end
    subgraph N["(3) Network"]
      T9w --> T10a
    end
    subgraph C["(4) Client — client Instant"]
      T10a --> T10b --> T10c
    end
```

1. **Yellowstone (2):** server-side `Instant` histograms per stage (P1–P9 in [15](15-instrumentation-proposal.md)),
   plus one end-to-end server histogram `T9w − T1` (carry an `Instant` from the callback in the `Message`). No clock
   sync needed. This is the number to report as "Yellowstone latency".
2. **Client (4):** client measures `T10b − T10a` around decode, and `T10c − T10b` in the app, with `Instant`.
3. **Network (3):** three independent methods, cross-checked:
   - a) Same-host client (loopback or UDS): network ≈ 0, so `client_now − created_at` ≈ Yellowstone + client, no skew.
   - b) Remote client with PTP/chrony-synced clocks: `T10a − T9w` where T9w is exported per sample by the server
     (sampling, see P12) and T10a from client packet capture or h2 receive; error = sync bound.
   - c) RTT/2 from the in-band `SubscribeRequestPing` / Pong on the same connection (goes through the same h2
     connection, so it includes queueing in both directions — use the **minimum** RTT as the path estimate).
   - Network = client-observed − server-side − client-side, reported **with its error bound**.
4. **Validator (1):** not measurable inside the plugin. Options: compare `created_at` (≈T2) of a transaction with
   the time it was submitted (client-side send time of your own test transactions, same synced clock); compare
   footer `block_producer_time_nanos` vs BlockMeta `created_at` (leader clock vs RPC node clock, includes shred
   propagation + replay). Report as "validator + propagation", never as Yellowstone.

## 5. Caveats that change the interpretation of `created_at`

| Message | Caveat |
|---|---|
| Account / Transaction | `created_at` is taken **after** conversion → callback conversion time is **not** in `client_now − created_at`. |
| Block | stamped at **seal** time (block reconstruction), not at any callback. |
| Processed/Confirmed/Finalized status | stamped when block reconstruction broadcasts it — gated on seal + Agave status. |
| BlockMeta at processed | `created_at` = callback time, but delivery waits for seal **and** Agave's Processed status → client-observed delta includes that wait (validator-side gating, not pipeline delay). |
| Any data at confirmed/finalized | delivered when the bank reaches the commitment; delta is dominated by **consensus time**. Never use these streams for pipeline latency. |
| Replay (`from_slot`) | data keeps old `created_at` (looks very stale); statuses share one replay timestamp. Exclude replays from statistics. |
| Clock skew | any cross-machine delta. Negative values are a skew signal, not a bug. |

## 6. Recommended headline numbers

Report each as a distribution (min, P50, P90, P95, P99, P99.9, max, sample count, throughput):

1. **Yellowstone server latency** `T9w − T1` (processed, per message kind).
2. Breakdown: callback, C1 wait, broadcast→subscriber, filter, C5 wait, encode.
3. Same-host client-observed latency `T10b − T2` (no skew).
4. Remote client-observed latency with stated clock error.
5. Network estimate (min RTT/2 and method b).

### Why distributions, not averages

Averages hide tails: a 1 ms P50 with a 200 ms P99.9 is a very different system from a 2 ms constant. Tail sources
here: batch boundaries (a message behind 1023 others in the same batch waits for all their filtering in one
`client_loop` poll), scheduler preemption of the single `geyser_loop` / block-reconstruction tasks, h2 window stalls,
large messages (blocks, 10 MiB accounts) encoded on the same connection task ahead of small ones, compression of large
payloads, slow subscribers sharing workers, allocator contention under bursts. P99.9 needs ≥ ~10⁴ samples per series
(≥10 tail samples); P99.99 needs ≥ 10⁵. Use HDR-style histograms on the client and Prometheus histograms with
latency-appropriate buckets on the server.
