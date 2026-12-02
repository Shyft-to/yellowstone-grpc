# 11 — Protobuf, serialization and client architecture

Facts **[VERIFIED]** at `4c95bb8` unless tagged. "[external]" = behaviour of tonic/hyper/h2/prost, not repo code.

## 1. Protocol (`yellowstone-grpc-proto`)

### Service (`proto/geyser.proto:10-21`)

| RPC | Shape |
|---|---|
| `Subscribe` | bidi stream `SubscribeRequest` → `SubscribeUpdate` (main path) |
| `SubscribeDeshred` | bidi stream (pre-execution transactions) |
| `SubscribeGossip` | server stream |
| `SubscribeReplayInfo`, `Ping`, `GetLatestBlockhash`, `GetBlockHeight`, `GetSlot`, `IsBlockhashValid`, `GetVersion` | unary |

### `SubscribeRequest` (`:39-52`)

Named filter maps: `accounts` (1), `slots` (2), `transactions` (3), `transactions_status` (10), `blocks` (4),
`blocks_meta` (5), `entry` (8), `block_footer` (12); plus `commitment` (6), `accounts_data_slice` (7),
`ping` (9), `from_slot` (11). Filter message details: [09](09-filtering-engine.md).

### `SubscribeUpdate` (`:189-205`)

`repeated string filters = 1` (names of matching filters), `oneof update_oneof` (account 2, slot 3,
transaction 4, block 5, ping 6, block_meta 7, entry 8, pong 9, transaction_status 10, block_footer 12,
entry_update_parent 13), and **`google.protobuf.Timestamp created_at = 11`** (`:204`, no comment in the proto).

### `created_at` semantics — what the field really means

| Message | `created_at` = | Code |
|---|---|---|
| Account, Transaction, Entry, BlockFooter, BlockMeta, Slot lifecycle (FirstShred/Completed/Dead/CreatedBank), EntryUpdateParent, Deshred tx | `SystemTime::now()` **inside the Agave callback** | `plugin/message.rs:180,249,357,461,490,534,577,713,733` |
| `Block` (reconstructed) | when the bank **sealed** in block reconstruction | `message.rs:615` (`MessageBlock::new`), called from `block_reconstruction_v2.rs:272` |
| Processed / Confirmed / Finalized slot status (live) | when block reconstruction **broadcast** the status | `grpc.rs:1883` |
| Same statuses inside a `from_slot` replay | one timestamp for the **whole replay**, taken when it is built ("only an estimated timestamp") | `grpc.rs:1714-1715` |
| Replayed data, Block, Footer, BlockMeta | the original values (same `Arc`s) | `grpc.rs:1724-1748` |
| Ping (server keep-alive, every 10 s) | `SystemTime::now()` when the ping task builds it (`FilteredUpdate::new_empty`, `plugin/filter/message.rs:264-270`) | `grpc.rs:2710` |

Serialized by the custom encoder at `plugin/filter/message.rs:227` (`message::encode(11u32, &self.created_at, buf)`).

### Codegen (`build.rs`)

Vendored `protoc`; `tonic_prost_build`. Feature **`account-data-as-bytes`** maps
`.geyser.SubscribeUpdateAccountInfo.data` to `bytes::Bytes` (`build.rs:11-16`) → prost **slices** the receive
buffer instead of copying into `Vec<u8>` on decode. The plugin enables this feature
(`yellowstone-grpc-geyser/Cargo.toml`, `yellowstone-grpc-proto = { features = ["tonic","account-data-as-bytes"] }`).
Clients must enable it themselves to get the zero-copy decode.

### Cuckoo filter (`src/cuckoo/`)

A compact probabilistic set (~3 bytes/key at 95% load, `cuckoo/mod.rs:1-12`) a client can upload instead of a
huge pubkey list. Evaluated **server side** per account message (`plugin/filter/filter.rs:490-503`); limited by
`cuckoo_max_size` (`filter/limits.rs`). Not on the client receive path.

## 2. Server-side serialization (the important part for latency)

The server never builds a prost-generated `SubscribeUpdate` on the live path. Instead:

```mermaid
flowchart LR
    A["Arc&lt;MessageTransaction&gt;<br/>(proto structs built in callback)"] --> B{"pre_encoded<br/>OnceLock set?"}
    B -- yes --> C["memcpy pre-encoded bytes<br/>into tonic BytesMut"]
    B -- no --> D["TransactionEncoder::pre_encode<br/>(full prost encode into Vec)"] --> E["OnceLock::set<br/>(loser → cache_miss metric)"] --> C
    C --> F["FilteredUpdate::encode_raw<br/>filters + oneof + created_at"]
    F --> G{"compression?"}
    G -- none --> H["5-byte gRPC header + bytes<br/>in EncodedBytes buf"]
    G -- gzip/zstd --> I["encode into uncompression_buf,<br/>compress into buf"] --> H
```

1. **Structural conversion** (Agave types → prost structs: `confirmed_block::Transaction`,
   `TransactionStatusMeta`, `SubscribeUpdateBlockMeta`, footer) happens **in the callback** (`convert_to.rs`).
2. **Wire encoding** is done by hand-written `prost::Message` impls on `FilteredUpdate*` types
   (`plugin/filter/message.rs`):
   - `FilteredUpdate::encode_raw` (`:219-228`): filter names, the oneof, `created_at`.
   - Accounts: `FilteredUpdateAccount::account_encode_raw` (`:587-633`). No data slice → use
     `pre_encoded`, filling it lazily via `AccountEncoder::pre_encode` on first use (`:595-608`). With a data
     slice → encode field by field with the slice (no cache).
   - Transactions: `FilteredUpdateTransaction::tx_encode_raw` (`:814-847`), same lazy pattern with
     `TransactionEncoder::pre_encode`.
   - Slots, entries, block meta, footer: encoded field by field each time (small).
3. **Who pre-encodes, and when [VERIFIED]:**
   - Transactions: eagerly in block reconstruction (`block_reconstruction_v2.rs:175-177`) **and** lazily by the
     first subscriber to encode. These run concurrently; whichever `OnceLock::set` wins is kept.
   - Accounts: **only lazily**, by the first subscriber that encodes the account without a data slice.
     `AccountEncoder::pre_encode` has no eager caller in production code (grep: only `filter/message.rs:602`,
     tests and benches).
   - The doc comment on `geyser_loop` (`grpc.rs:1549-1552`) says `encode_messages` pre-encodes before the
     processed broadcast. **No such function exists at this commit.** The comment is stale.
4. **Where encoding runs:** inside tonic's `EncodedBytes::poll_next` [external, tonic 0.14.9
   `codec/encode.rs:104-157`], which runs when hyper polls the response body — i.e. on the **HTTP/2 connection
   task of that subscriber**, not in `client_loop`.
5. **Copies per delivered message, per subscriber:** at least one memcpy of the pre-encoded payload into tonic's
   `BytesMut` (`encode_item` → `EncodeBuf`), plus a second pass if compression is on (encode into
   `uncompression_buf`, then compress into `buf`). The pre-encoded bytes themselves are built once per message.
6. **Weighing uses the encoded size.** `WeightScales::message_weight` (`filter/message.rs:164-207`) uses
   `pre_encoded.len()` for transactions — if not yet encoded at `try_send` time, the transaction weighs `1` unit.

`benches/encode.rs` compares this custom encoder ("ref") against building a prost `SubscribeUpdate`
("prost") — see [16](16-benchmarking-strategy.md).

## 3. Rust client (`yellowstone-grpc-client`)

### Builder (`src/lib.rs:750-1025`)

Passes through tonic `Endpoint` knobs: `connect_timeout`, `buffer_size` (request-side tower Buffer),
`http2_adaptive_window`, `http2_keep_alive_interval`, `initial_connection_window_size`,
`initial_stream_window_size`, `keep_alive_timeout`, `keep_alive_while_idle`, `tcp_keepalive`, `tcp_nodelay`,
`timeout`, `tls_config`; codec knobs `send_compressed`, `accept_compressed`, `max_decoding_message_size`
(default `None` → tonic's 4 MiB [external]), `max_encoding_message_size`; plus `x_token`,
`set_x_request_snapshot`, `set_reconnect_config`.

**Inconsistency worth knowing:** `GeyserGrpcBuilder::from_shared/from_static` enable
`http2_adaptive_window(true)` (`lib.rs:776-784`), but `GeyserGrpcClient::build_from_shared/build_from_static`
— used by the examples — do **not** (`lib.rs:145-153`). `connect_uds` ignores endpoint settings entirely
(`lib.rs:870-889`).

### `subscribe()` (`lib.rs:495-537`)

- Opens the bidi call with a `futures::mpsc::channel(1000)` for requests and **always sends an empty
  `SubscribeRequest` first**; the user's request follows on the sink. The server skips empty requests until the
  first real one (`asks_for_nothing`, `grpc.rs:3168`; `AGENTS.md`).
- The receive side: `GeyserStream::poll_next` → tonic `Streaming::poll_next` (`lib.rs:319-329`). **No extra task,
  channel or buffer in this crate.**

### Receive path [external]

```mermaid
sequenceDiagram
    participant S as socket
    participant H as hyper/h2 connection task
    participant U as user task (stream.next())
    S->>H: TCP bytes (TLS decrypt if TLS)
    H->>H: parse HTTP/2 frames, buffer DATA per stream, WINDOW_UPDATE
    H-->>U: wake
    U->>U: tonic Streaming: 5-byte header, decompress?, prost decode
    U->>U: user code
```

One cross-task hop; decode and decompression are inline on the consumer task.

### Reconnect wrapper

`subscribe_with_reconnect` (`lib.rs:573-606`) → `ReconnectStream` → `TrackedStream`
(`reconnect_stream.rs:252-292`, `tracked_stream.rs:349-361`). **Inline poll composition, no task, no channel.**
Per message: a match, a scan of `filters` for the hidden `__reconn` filter, small `HashSet` updates. It adds a
hidden blocks-meta + all-slots filter (`reconnect.rs:293-305`), i.e. extra small messages per slot.

## 4. Node.js client (napi)

Decodes in Rust, **re-encodes** (`napi/src/lib.rs:300`), copies into a napi `Buffer`, and decodes again in JS
(`src/index.ts:727`); one read in flight at a time (`index.ts:600-634`). Large per-message overhead — **do not use
for latency benchmarking.**

## 5. Where the client adds latency

| # | Source | Notes |
|---|---|---|
| 1 | Wake of the consumer task by the h2 task | Tokio scheduling; worse if the consumer shares a worker with CPU-heavy code |
| 2 | Decompression + prost decode inline | Large Block messages, gzip/zstd |
| 3 | Consumer processing on the same task | Stops polling → h2 window fills → server queue grows → eventual `client_channel_full` disconnect |
| 4 | HTTP/2 flow-control windows | ~64 KiB defaults [external] when adaptive window is off |
| 5 | Reconnect | backoff + new connection + replay; replayed statuses carry a shared timestamp |
| 6 | Clock skew | whenever `created_at` is compared with local time |

How to measure client-side latency separately: [14](14-end-to-end-latency-model.md) §4 and P10–P11 in
[15](15-instrumentation-proposal.md).

## 6. Measurement tooling in the repo today

- **No `geyserbench`**, no end-to-end latency tool. `examples/rust/src/bin/client.rs` prints `created_at`
  (`:910-915`, `:1297-1307`) but never subtracts it from local time. The Go example logs `time.Now()` beside each
  message without subtracting. e2e only times whole scenarios.
- Only microbenchmarks: `benches/encode.rs`, `benches/filter.rs`.
