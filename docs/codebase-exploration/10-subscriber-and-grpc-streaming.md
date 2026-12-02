# 10 — Subscriber management and gRPC streaming

**[VERIFIED]** at `4c95bb8` unless tagged. tonic 0.14.9 / hyper 1.12 / h2 0.4.20 behaviour is marked [external].

## Subscriber lifecycle

```mermaid
sequenceDiagram
    participant C as Client
    participant L as Server layers (auth, x-token, ratelimit, metered)
    participant S as GrpcService::subscribe
    participant R as request-reader task
    participant P as ping task
    participant CL as client_loop
    participant T as tonic body / h2
    C->>L: HTTP/2 POST /geyser.Geyser/Subscribe
    L->>S: per-request checks (once)
    S->>S: subscriber_id, subscription permit, load_aware_channel(capacity)
    S->>R: spawn
    S->>P: spawn (every 10 s Ping)
    S->>CL: spawn
    S-->>T: Response(LoadAwareReceiver) — returned immediately
    C->>R: SubscribeRequest (empty ones skipped until the first real one)
    R->>R: Filter::new, limits, observe_filter_complexity
    R->>CL: (from_slot, filter) via unbounded mpsc
    CL->>CL: subscribe broadcast(commitment) [+ replay/snapshot]
    loop live
        CL->>CL: broadcast recv → filter → try_send
        T->>T: poll receiver → encode → DATA frames
    end
```

Code: `subscribe` (`grpc.rs:2644-2835`), `client_loop` (`grpc.rs:1928-2130`), `ClientSession` (`grpc.rs:799-850`,
`Drop` records disconnect reason and metrics).

- **Registration:** no global subscriber registry is consulted on the hot path. A subscriber "exists" because its
  `client_loop` holds a `broadcast::Receiver`. The only shared structure is `SubscriptionTracker`
  (`Arc<Mutex<HashMap<String,usize>>>`, `grpc.rs:620-697`) — touched at subscribe and drop only.
- **Routing:** `tokio::broadcast` delivers every batch of the subscriber's commitment to every subscriber of that
  commitment. **Every event is seen by every subscriber of that commitment** — there is no routing index.
- **Independent queues:** yes. Each subscriber has its own `load_aware_channel` (C5).
- **Commitment change:** `client_loop` resubscribes to a different broadcast channel (`grpc.rs:2076-2080`).
- **Disconnects:** client closes → request reader sends `Disconnect` → `client_loop` ends; dead TCP detected by the
  ping task (a failed send cancels the client, `grpc.rs:2712-2723`).

## Isolation between subscribers

| Mechanism | Effect |
|---|---|
| Broadcast sender never blocks | A slow subscriber cannot slow `geyser_loop` or others. |
| Lag beyond ring capacity → `Lagged` → disconnect (`client_broadcast_lag`) | Bounded memory per laggard. |
| C5 full → `try_send` Full → disconnect (`client_channel_full`) | Nothing is silently dropped; slow client is cut. |
| Each subscriber filters in its own task | CPU-heavy filters of one subscriber consume worker time **shared** with all tasks on the runtime **[HYPOTHESIS: indirect interference via scheduler]**. |
| Shared `OnceLock`s (pre-encode, token owners) | First touch does the work; `token_owners` `get_or_init` blocks concurrent first-touchers. |
| Shared Prometheus `MetricVec` `RwLock`s and atomics | Read locks only; contention on the lock word cache line **[HYPOTHESIS]**. |
| One Tokio runtime for everything | Encoding, compression, TLS, filtering, block reconstruction and accept loops all share `worker_threads`. |

## Fan-out cost model **[HYPOTHESIS]**

Per processed batch of B messages with S subscribers:

- 1 broadcast send → up to S task wakeups (tokio broadcast notifies all waiters).
- S × B filter dispatches (+ predicate work).
- For each matched update: weight + semaphore + mpsc push + Prometheus label lookup; later, encode + memcpy
  (+compress) on the connection task.

To measure: run the subscriber-scaling benchmark (S = 1, 10, 50, 100, 200) with P4/P7/P8 histograms
([15](15-instrumentation-proposal.md), [16](16-benchmarking-strategy.md)).

## The tonic / HTTP/2 path

### Server construction

- Listeners: TCP via `TritonTcpIncoming` with **`TCP_NODELAY = true` and keepalive 20 s hard-coded**
  (`grpc.rs:1182-1186`, `1230-1234`); TLS via `TlsIncoming` (rustls, aws-lc-rs; handshake per connection in a
  `JoinSet`); Unix domain sockets. All wrapped in `RateLimitedIncoming` (per-IP concurrent connection cap,
  default unlimited) (`grpc.rs:1446-1451`).
- `serve_listener` (`grpc.rs:2498-2534`) sets only: adaptive window, keepalive interval/timeout, initial
  connection/stream window — **all `None` by default** (h2 defaults: 64 KiB windows, no adaptive window)
  [external]. `max_concurrent_streams`, frame size, header list size are not exposed.
- `GeyserServer` codec: `max_decoding_message_size` (4 MiB), `accept_compressed` / `send_compressed` for every
  encoding in `compression.accept` / `compression.send` (default **gzip and zstd both**, `grpc.rs:1370-1375`).
  The server compresses only if the client advertises `grpc-accept-encoding` [external].

### Service layers (outer → inner, as built in `build_service`, `grpc.rs:2367-2495`)

1. `AuthLayer` (optional; HTTP auth has **no resolution cache by default** → one HTTP call per new request)
2. `InterceptorLayer(XTokenInterceptor)`
3. `HttpInterceptorLayer(MethodRatelimiter)` — default 1000 hits / 10 s when an `auth` block exists; per request
4. `MeteredBandwidthLayer` — wraps the response body; counts DATA bytes **after** encoding/compression; fires
   Prometheus (and optional billing) hooks every 32 KiB (`yellowstone-grpc-tools/src/server/tonic/metered.rs:240-265`)
5. `GeyserServer<GrpcService>`

(The comments at `grpc.rs:2439` and `2484` list a different order than the code builds.)

Per-message cost of the layers: only `metered` does work per frame (a counter add; hook every 32 KiB); auth adds one
boxed `poll_frame` dispatch. Everything else is per request or per connection.

### How a queued update becomes bytes [external, tonic 0.14.9 `codec/encode.rs:43-157`]

```mermaid
flowchart TD
    A["hyper connection task polls response body"] --> B["MeteredBody.poll_frame"]
    B --> C["tonic EncodeBody / EncodedBytes.poll_next"]
    C --> D{"LoadAwareReceiver.poll_next"}
    D -- "Ready(item)" --> E["encode_item: 5-byte header + prost encode<br/>(compress if negotiated)"]
    E --> F{"buf ≥ 32 KiB yield_threshold?"}
    F -- no --> D
    F -- yes --> G["yield DATA chunk"]
    D -- "Pending (queue empty)" --> H{"buf empty?"}
    H -- no --> G
    H -- yes --> I["Pending — wait for client_loop wake"]
    G --> J["h2: send if stream & connection window allow,<br/>else buffer until WINDOW_UPDATE"]
    J --> K["socket write (TLS encrypt if TLS), NODELAY"]
```

Implications:

- **No flush timer.** When the queue becomes empty the buffer is flushed immediately; under load messages are
  coalesced into ≥32 KiB chunks. Coalescing adds no waiting — it only happens when items are already queued.
- **Encoding/compression run on the connection task**, i.e. on whichever worker polls that connection, **after**
  the update was queued. Time spent queued in C5 includes waiting for this task to be scheduled and for h2 to
  have window.
- **HTTP/2 flow control:** with default 64 KiB stream/connection windows and adaptive window off, a high-bandwidth
  subscriber on a high-RTT link is limited to ≈ window / RTT (e.g. 64 KiB / 50 ms ≈ 1.3 MB/s) **[external
  arithmetic; actual h2 defaults to be confirmed in the deployed build]**. Excess waits in h2's send buffer and then
  in C5 — this is **transport-level** delay that appears server-side as queue growth, and eventually as
  `client_channel_full` disconnects.
- **TLS:** per-write record encryption (aws-lc-rs AES-GCM is typically several GB/s per core) — per-byte cost, not a
  per-message delay **[HYPOTHESIS]**.
- **Compression:** per message, per subscriber (the same message is compressed again for every subscriber). For
  large transactions/blocks gzip can cost far more than encoding **[HYPOTHESIS; measure with P9 / compression
  benchmark]**.

### Application-level vs transport-level delay

| Delay | Level | Where it shows up |
|---|---|---|
| Scheduling of `geyser_loop`, `client_loop`, connection task | application | proposed P2/P4/P8 |
| Filtering, weighing, metrics | application | P7 |
| Encode + compress | application (inside tonic) | P9 |
| h2 window exhaustion | transport | C5 depth grows while client is otherwise healthy; h2 has no metric here |
| TCP send buffer full / congestion / packet loss | transport | kernel (`ss -ti`), not visible in plugin |

## Slow client behaviour

1. Client stops reading → TCP receive window closes → h2 connection/stream window not replenished.
2. h2 stops polling the body → C5 stops draining → its weight grows (`subscriber_queue_size` histogram).
3. Weight reaches capacity → next `try_send` fails → disconnect (`client_channel_full`). Until then, every message
   for that client waits behind the backlog (latency grows without bound up to the capacity).
4. Other subscribers are unaffected except via shared CPU.
