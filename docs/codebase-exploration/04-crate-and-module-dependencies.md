# 04 — Crate and module dependencies

**[VERIFIED]** from `use` statements and `Cargo.toml` at `4c95bb8`.

## Cross-crate

```mermaid
flowchart LR
    subgraph plugin["yellowstone-grpc-geyser (cdylib)"]
    end
    plugin --> proto["yellowstone-grpc-proto<br/>features: tonic, account-data-as-bytes"]
    plugin --> tools["yellowstone-grpc-tools<br/>tcp/tls incoming, auth, ratelimit, metered"]
    plugin --> agave["agave-geyser-plugin-interface 4.4.2<br/>agave-votor-messages, solana-*"]
    plugin --> net["tonic 0.14.9 · hyper 1.12 · h2 0.4.20<br/>tokio 1.54 · prost 0.14.4 · rustls (aws-lc-rs)"]
    plugin --> misc["prometheus 0.14 · foldhash · smallvec<br/>crossbeam-channel · arc-swap · dashmap · moka"]
    client["yellowstone-grpc-client"] --> proto
    client --> net
    napi["client-nodejs/napi"] --> client
    e2e["e2e-test"] --> client
    ex["examples/rust"] --> client
```

`yellowstone-grpc-proto` has `default = ["tonic", "tonic-compression"]`; `tonic-compression` enables
`tonic/gzip` and `tonic/zstd`. The plugin's own `tonic` dependency enables `gzip`, `zstd`, `tls-native-roots`.

## Module graph inside the plugin (live path only)

```mermaid
flowchart TD
    entry["plugin/entry.rs<br/>GeyserPlugin impl"] --> message["plugin/message.rs<br/>Message types, created_at"]
    message --> convert_to["plugin/convert_to.rs<br/>Agave → proto structs"]
    entry --> grpc["grpc.rs<br/>GrpcService, loops, subscribe"]
    entry --> stream_rs["stream.rs<br/>BatchStreamUnboundedReceiver"]
    entry --> metrics["metrics.rs"]
    grpc --> br["block_reconstruction_v2.rs<br/>BlockMachineStorage"]
    grpc --> gs["geyser_subscriber.rs<br/>ReplayPhase / ReplayCut"]
    grpc --> filter["plugin/filter/filter.rs<br/>Filter::new / get_updates"]
    grpc --> ustream["util/stream.rs<br/>load_aware_channel"]
    grpc --> fmsg["plugin/filter/message.rs<br/>FilteredUpdate + prost impl, WeightScales"]
    filter --> fmsg
    filter --> limits["filter/limits.rs"]
    filter --> names["filter/name.rs"]
    fmsg --> encoder["filter/encoder.rs<br/>Transaction/AccountEncoder"]
    br --> encoder
    grpc --> tools_dep["yellowstone-grpc-tools<br/>(server layers)"]
    grpc --> auth["auth.rs / ratelimit.rs / billing.rs / metered.rs"]
    filter --> cuckoo["proto::cuckoo"]
    message --> proto_dep["proto::geyser, confirmed_block"]
```

## Key types and who owns them

| Type | Defined | Created by | Consumed by |
|---|---|---|---|
| `Message` (enum of `Arc<Message*>`) | `plugin/message.rs:739-750` | callbacks (`entry.rs`) | `geyser_loop`, `BlockMachineStorage`, `Filter::get_updates` |
| `Arc<Vec<Message>>` (`BroadcastedMessage`) | `grpc.rs:337` | `geyser_loop`, `take_in` | `client_loop` via broadcast |
| `BlockReconstructionMessage` | `grpc.rs:327-335` | `geyser_loop` | `block_reconstruction_loop` |
| `BankBuffer` / `FrozenBank` | `block_reconstruction_v2.rs:108, 292` | `BlockMachineStorage` | `take_in`, replay |
| `Filter` | `plugin/filter/filter.rs:149-161` | request-reader task (`Filter::new`) | `client_loop` |
| `FilteredUpdate` | `plugin/filter/message.rs:212-217` | `Filter::get_updates` | C5 queue → tonic encoder |
| `LoadAwareSender/Receiver` | `util/stream.rs` | `subscribe` | `client_loop` / tonic |

## Function relationships on the hot path

```mermaid
flowchart LR
    A["Plugin::notify_transaction_for_bank"] --> B["MessageTransaction::from_geyser"]
    B --> B1["convert_to::create_transaction"]
    B --> B2["convert_to::create_transaction_meta"]
    A --> C["PluginInner::send_message"]
    C --> D["GrpcService::geyser_loop"]
    D --> E["SubscriberChannels::send(Processed)"]
    D --> F["GrpcService::block_reconstruction_loop"]
    F --> G["GrpcService::take_in"]
    G --> H["BlockMachineStorage::add / pop_ready_block"]
    H --> I["BankBuffer::add_event → TransactionEncoder::pre_encode"]
    E --> J["GrpcService::client_loop"]
    J --> K["Filter::get_updates"]
    K --> L["FilterTransactions::get_updates"]
    J --> M["LoadAwareSender::try_send"]
    M --> N["tonic EncodedBytes::poll_next"]
    N --> O["FilteredUpdate::encode_raw → tx_encode_raw (pre_encoded memcpy)"]
```
