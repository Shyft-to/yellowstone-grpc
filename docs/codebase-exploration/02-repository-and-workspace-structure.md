# 02 — Repository and workspace structure

Commit `4c95bb8`. Line counts from `wc -l` (Rust files, excluding `target/`). **[VERIFIED]**

## Cargo workspace

`Cargo.toml` (root) — `resolver = "2"`, members:

| Crate | Path | Kind | Role |
|---|---|---|---|
| `yellowstone-grpc-geyser` | `yellowstone-grpc-geyser/` | `cdylib` + `rlib` + bin `config-check` | **The plugin.** Geyser callbacks, internal pipeline, gRPC server. ~28k LOC. |
| `yellowstone-grpc-proto` | `yellowstone-grpc-proto/` | lib | `.proto` files, prost/tonic codegen, conversion helpers, a cuckoo filter. |
| `yellowstone-grpc-client` | `yellowstone-grpc-client/` | lib | Rust client: builder, `subscribe`, reconnect/replay wrapper. |
| `yellowstone-grpc-client-nodejs/napi` | | napi lib | Node bindings (Rust underneath). |
| `yellowstone-grpc-tools` | `yellowstone-grpc-tools/` | lib | Server building blocks: TCP/TLS incoming, auth service, rate limit, interceptors, bandwidth metering. |
| `yellowstone-grpc-e2e-test` | | bin `yellowstone-e2e` | End-to-end scenarios against a live cluster. |
| `yellowstone-grpc-e2e-macros` | | proc-macro | Scenario registration for e2e. |
| `examples/rust` | | bins | `client`, `subscribe-ping`, `tx-blocktime`, `client_with_reconnect`, `compressed_account_filter`. |

Other top-level items: `examples/{golang,python,typescript}`, `ci/` (build/test/tarball scripts),
`AGENTS.md` (invariants, read it), `.claude/rules/geyser-ordering.md` (Agave callback ordering reference).

## `yellowstone-grpc-geyser/src` — file responsibilities

Sorted by importance for the latency path.

| File | LOC | Responsibility | On live hot path? |
|---|---|---|---|
| `plugin/entry.rs` | 686 | `impl GeyserPlugin for Plugin`. `on_load` builds the Tokio runtime and starts `GrpcService`. Every callback converts its input to a `Message` and sends it on a channel. | **Yes** (Agave threads) |
| `plugin/message.rs` | 893 | Internal message types (`Message`, `MessageAccount`, `MessageTransaction`, `MessageSlot`, `MessageEntry`, `MessageBlockMeta`, `MessageBlockFooter`, `MessageBlock`, …) and their `from_geyser` constructors. Stamps `created_at`. | **Yes** (Agave threads) |
| `plugin/convert_to.rs` | 433 | Agave/SDK types → protobuf structs (`create_transaction`, `create_transaction_meta`, rewards, footer certs). | **Yes** (Agave threads, transactions & block meta) |
| `stream.rs` | 384 | `BatchStream` trait; `BatchStreamUnboundedReceiver` drains an mpsc into a batch buffer in one poll. | **Yes** (`geyser_loop`, block reconstruction) |
| `grpc.rs` | 5698 (≈3200 non-test) | `GrpcService`: `create`, `geyser_loop`, `block_reconstruction_loop`, `take_in`, `client_loop` (+ replay/snapshot), `subscribe`, `build_service`, `serve_listener`, unary RPCs, `SubscriberChannels`, `BroadcastPosition`. | **Yes** |
| `block_reconstruction_v2.rs` | 2223 | `BlockMachineStorage`, `BankBuffer`, `FrozenBank`: buffers per `bank_id`, seals banks, dedups accounts, tracks commitment, builds replays. Pre-encodes transactions. | **Yes** (Block/BlockMeta/statuses; confirmed & finalized content) |
| `plugin/filter/filter.rs` | 6779 (big test share) | `Filter` built from `SubscribeRequest`; per-kind filters; `get_updates` produces `FilteredUpdate`s; deshred filter. | **Yes** (per subscriber, per message) |
| `plugin/filter/message.rs` | 2128 | `FilteredUpdate` and its hand-written `prost::Message` impl (custom encoding, pre-encoded cache use), `WeightScales`. | **Yes** (tonic encode) |
| `plugin/filter/encoder.rs` | 218 | `TransactionEncoder` / `AccountEncoder`: encode once into a `OnceLock<Vec<u8>>` shared by all subscribers. | **Yes** |
| `plugin/filter/limits.rs` | 279 | `FilterLimits` from config (max filters, reject lists). | Subscribe time only |
| `plugin/filter/name.rs` | — | `FilterNames`: interning of filter names. | Subscribe time |
| `util/stream.rs` | 689 | `load_aware_channel`: per-subscriber bounded **weighted** queue (`LoadAwareSender`/`LoadAwareReceiver`); the receiver is the tonic response stream. | **Yes** |
| `geyser_subscriber.rs` | 1303 | `ReplayPhase`, `ReplayCut`, `BankSpan`: joins a `from_slot` replay with the live receiver without gaps or duplicates. | Replay only |
| `metrics.rs` | 688 | Prometheus registry, metric definitions, HTTP endpoint. | Called from hot path |
| `metered.rs` | — | Prometheus implementation of bandwidth metering callbacks. | Per write |
| `config.rs` | 1127 | `Config`, `ConfigGrpc`, capacities, weights, compression, HTTP/2 knobs, auth config. | Startup |
| `auth.rs`, `billing.rs`, `ratelimit.rs`, `cache_ext.rs` | | Auth repositories (HTTP/file/trusted header), billing sink, rate limit callbacks. | Per request / per connection |
| `contact_info.rs` | 676 | Gossip contact-info table and `SubscribeGossip`. | Separate path |
| `file_watcher.rs` | 389 | TLS cert hot reload. | No |
| `util/cpu_core_affinity.rs` | | Pins Tokio workers to cores from `tokio.affinity`. | Startup |
| `version.rs`, `bin/config-check.rs` | | Version info; config validator binary. | No |

`benches/filter.rs` and `benches/encode.rs` are Criterion benchmarks (`--features bench`), see [16](16-benchmarking-strategy.md).

## `yellowstone-grpc-proto`

| Path | Role |
|---|---|
| `proto/geyser.proto` (510 lines) | Service `Geyser`: `Subscribe`, `SubscribeDeshred`, `SubscribeGossip`, `SubscribeReplayInfo`/first-available-slot, `Ping`, `GetLatestBlockhash`, `GetBlockHeight`, `GetSlot`, `IsBlockhashValid`, `GetVersion`. `SubscribeUpdate` with `created_at` (field 11). |
| `proto/solana-storage.proto` (166) | `confirmed_block` types: `Transaction`, `Message`, `TransactionStatusMeta`, rewards… |
| `build.rs` | prost/tonic codegen. Feature `account-data-as-bytes` makes account `data` a `bytes::Bytes` (the plugin enables it). |
| `src/cuckoo/` | Cuckoo filter/set implementation (details in [11](11-protobuf-and-client-architecture.md)). |

## `yellowstone-grpc-client`

`src/lib.rs` (builder, `GeyserGrpcClient`, `subscribe*`), `tracked_stream.rs`, `reconnect.rs`,
`reconnect_stream.rs` (automatic reconnect with `from_slot` replay and partial-bank reporting). See [11](11-protobuf-and-client-architecture.md).

## `yellowstone-grpc-tools/src/server`

`tcp.rs` (TCP incoming, nodelay/keepalive), `tls.rs` (rustls incoming, SNI resolver hot reload),
`window.rs`, `tonic/interceptor.rs`, `tonic/auth/service.rs`, `tonic/ratelimit/transport.rs`,
`tonic/metered.rs` (wraps the response body to count bytes). See [10](10-subscriber-and-grpc-streaming.md).

## Diagram: crate dependencies

```mermaid
flowchart TD
    geyser[yellowstone-grpc-geyser] --> proto[yellowstone-grpc-proto]
    geyser --> tools[yellowstone-grpc-tools]
    geyser --> agave[agave-geyser-plugin-interface 4.4.2]
    geyser --> tonic[tonic 0.14 / hyper 1 / h2 0.4]
    client[yellowstone-grpc-client] --> proto
    client --> tonic
    napi[client-nodejs/napi] --> client
    e2e[yellowstone-grpc-e2e-test] --> client
    examples[examples/rust] --> client
```
