# 20 — Performance reading roadmap

Read in this order. Each step: **why**, **what it does**, **functions to find**, **connects to**, **what to look for
(performance)**. Paths relative to the repo root. Check a box as you go (the HTML explorer tracks progress too).

- [ ] **1. Workspace** — `Cargo.toml`, `yellowstone-grpc-geyser/Cargo.toml`
  - *Why:* know which crates and features are in play (`cdylib`, `bench` feature, tonic features).
  - *Look for:* tonic `gzip`/`zstd`, `account-data-as-bytes`, `rayon`, `crossbeam-channel`, `prometheus`.
- [ ] **2. Rules first** — `AGENTS.md`, `.claude/rules/geyser-ordering.md`
  - *Why:* invariants you must not break when optimizing (ordering, replay join, callbacks never block).
  - *Look for:* which Agave thread produces each callback; what is and isn't ordered.
- [ ] **3. Plugin entry** — `yellowstone-grpc-geyser/src/plugin/entry.rs`
  - *What:* `on_load` (runtime + service start), every callback.
  - *Functions:* `Plugin::on_load`, `update_account_for_bank`, `notify_transaction_for_bank`, `update_bank_status`,
    `notify_block_metadata_for_bank`, `PluginInner::send_message`.
  - *Connects to:* `plugin/message.rs`, `grpc.rs::GrpcService::create`.
  - *Look for:* work on Agave threads, which channel each event uses, direct broadcasts from callbacks.
- [ ] **4. Internal messages** — `src/plugin/message.rs`, `src/plugin/convert_to.rs`
  - *Functions:* `MessageAccountInfo::from_geyser` (data copy), `MessageTransactionInfo::from_geyser`,
    `convert_to::create_transaction_meta`, `Message` enum (`:739`).
  - *Look for:* allocations per event, where `created_at` is stamped, `pre_encoded` / `token_owners_*` `OnceLock`s.
- [ ] **5. Channel helpers** — `src/stream.rs`, `src/util/stream.rs`
  - *Functions:* `BatchStreamUnboundedReceiver::poll_recv_batch_with_buffer`, `load_aware_channel`,
    `LoadAwareSender::try_send`, `LoadAwareReceiver::poll_next`.
  - *Look for:* no timers; weight semantics; full-queue behaviour.
- [ ] **6. Service wiring** — `src/grpc.rs` `GrpcService::create` (`:1120-1488`)
  - *Look for:* every channel creation and capacity, task spawns, listener/TCP settings, compression.
- [ ] **7. `geyser_loop`** — `src/grpc.rs:1490-1639`
  - *Look for:* `PartitionedBuffer`, broadcast-then-hand-over, per-batch allocations. Note the stale `encode_messages` doc.
- [ ] **8. Block reconstruction** — `src/grpc.rs` `block_reconstruction_loop`, `take_in` (`:1641-1925`);
  `src/block_reconstruction_v2.rs`
  - *Functions:* `BlockMachineStorage::add`, `BankBuffer::add_event`, `try_seal`, `seal`, `handle_commitment_update`,
    `pop_ready_block`.
  - *Look for:* serial work on one task, eager tx pre-encode, gating of BlockMeta/statuses.
- [ ] **9. Filtering** — `src/plugin/filter/filter.rs`
  - *Functions:* `Filter::new`, `Filter::get_updates`, `FilterAccountsStrategy::build`, `FilterAccountsIndex`,
    `FilterTransactions::get_updates`, `HybridSet::overlaps`, `FilterBlocks::get_updates`.
  - *Look for:* per-message complexity, cuckoo probes, allocations, name cloning. Read [09](09-filtering-engine.md) alongside.
- [ ] **10. Subscriber management** — `src/grpc.rs` `subscribe` (`:2644-2835`), `client_loop` (`:1928-2130`),
  `ClientSession`
  - *Look for:* task-per-subscriber, unbiased `select!`, whole-batch filtering, `try_send` → disconnect, metrics per update.
- [ ] **11. Replay join** — `src/geyser_subscriber.rs`, `client_loop_replay` (`grpc.rs:2194-2320`)
  - *Why:* any change to hops must keep it correct. *Look for:* `ReplayCut`, `Arc::ptr_eq`.
- [ ] **12. Encoding** — `src/plugin/filter/message.rs`, `src/plugin/filter/encoder.rs`
  - *Functions:* `FilteredUpdate::encode_raw`, `FilteredUpdateAccount::account_encode_raw`,
    `FilteredUpdateTransaction::tx_encode_raw`, `TransactionEncoder::pre_encode`, `WeightScales`.
  - *Look for:* lazy cache fill, copies, metrics per encode, data-slice fallback.
- [ ] **13. Transport** — `src/grpc.rs` `build_service`, `serve_listener`; `yellowstone-grpc-tools/src/server/`
  (`tcp.rs`, `tls.rs`, `tonic/metered.rs`); tonic `codec/encode.rs` (`EncodedBytes`) in `~/.cargo/registry`.
  - *Look for:* layer order, h2 knobs, 32 KiB yield threshold, flush on `Pending`, where bytes are counted.
- [ ] **14. Protobuf & client** — `yellowstone-grpc-proto/proto/geyser.proto`, `build.rs`;
  `yellowstone-grpc-client/src/lib.rs` (`subscribe`, builder), `tracked_stream.rs`, `reconnect_stream.rs`.
  - *Look for:* `created_at` (field 11), bytes config, client adaptive-window inconsistency, no extra client hops.
- [ ] **15. Metrics** — `src/metrics.rs`, `src/metered.rs`
  - *Look for:* the absence of duration metrics, hot-path `with_label_values`, dead/unregistered metrics.
- [ ] **16. Benchmarks** — `benches/filter.rs`, `benches/encode.rs`
  - *Look for:* what is and isn't covered; warm-cache caveat.
- [ ] **17. Performance-sensitive functions — quick list**
  `MessageTransactionInfo::from_geyser`, `GrpcService::geyser_loop`, `GrpcService::client_loop`,
  `Filter::get_updates`, `FilterAccountsIndex` lookup, `FilterTransactions::get_updates`, `LoadAwareSender::try_send`,
  `FilteredUpdate::encode_raw`, `TransactionEncoder::pre_encode`, `AccountEncoder::pre_encode`, `GrpcService::take_in`,
  `BankBuffer::seal`, `metrics::incr_grpc_message_sent_counter`.
