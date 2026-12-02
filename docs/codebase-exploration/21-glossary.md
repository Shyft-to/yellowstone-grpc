# 21 — Glossary

| Term | Meaning in this codebase |
|---|---|
| **Agave** | Solana validator client (Anza). Loads the plugin; calls its callbacks. Version 4.4.2 crates here. |
| **Geyser plugin** | Shared library implementing `GeyserPlugin`; receives validator events synchronously. |
| **Callback** | A `GeyserPlugin` method (`update_account_for_bank`, `notify_transaction_for_bank`, …) called on an Agave thread. |
| **Bank / `bank_id`** | One instance of a slot's state. A slot can have several banks (forks, repairs); `bank_id` identifies the instance. |
| **Seal** | Block reconstruction declares a bank complete (`BankBuffer::try_seal`): CreatedBank, sysvars, BlockMeta, all txs/entries, footer if Alpenglow. |
| **FrozenBank** | Immutable sealed bank: deduplicated content, `MessageBlock`, meta, footer. |
| **CreatedBank / Processed / Confirmed / Finalized (Rooted)** | Bank status notifications; the last three are commitment levels. |
| **FirstShredReceived / Completed / Dead** | Slot lifecycle statuses without a bank id. |
| **BlockMeta** | Block summary, emitted by Agave right after `bank.freeze()`. |
| **Block footer** | Alpenglow per-block footer (bank hash, producer time, certificates). |
| **Deshred transaction** | Transaction reassembled from shreds, before execution; separate RPC `SubscribeDeshred`. |
| **Commitment** | processed / confirmed / finalized; each has its own broadcast channel. |
| **`Message`** | Internal enum of `Arc<Message*>` (`plugin/message.rs:739`). |
| **Batch / `BroadcastedMessage`** | `Arc<Vec<Message>>` broadcast unit (≤1024 messages). |
| **Seal-gated message** | BlockMeta, footer, commitment status: not broadcast by `geyser_loop`; handed to block reconstruction. |
| **`geyser_loop`** | Task draining C1, broadcasting processed batches, feeding block reconstruction. |
| **`client_loop`** | Per-subscriber task: broadcast → filter → subscriber queue. |
| **`Filter`** | Per-subscription compiled filter (`plugin/filter/filter.rs`). |
| **`FilteredUpdate`** | Filter output; has a hand-written protobuf encoder; becomes a `SubscribeUpdate` on the wire. |
| **Pre-encoded cache** | `OnceLock<Vec<u8>>` on accounts/txs holding their protobuf bytes, shared by subscribers. |
| **LoadAware channel** | Per-subscriber outbound queue bounded by **weight** (`util/stream.rs`). |
| **Weight / `WeightScales`** | Size-aware cost of an update in the subscriber queue. |
| **Replay / `from_slot`** | Serving stored banks to a new subscriber before joining the live stream. |
| **ReplayCut / ReplayPhase** | Mechanism joining replay and live stream with no gap/duplicate (`geyser_subscriber.rs`). |
| **Cuckoo filter** | Compact probabilistic pubkey set uploaded by clients (`yellowstone-grpc-proto/src/cuckoo`). |
| **`created_at`** | Wall-clock `Timestamp` in every `SubscribeUpdate` (field 11); stamped at callback for most messages. |
| **T0…T10** | Measurement points defined in [14](14-end-to-end-latency-model.md). |
| **Wall clock** | `SystemTime`; comparable across machines only with known sync error. |
| **Monotonic clock** | `Instant`; for durations within one process. |
| **Tokio coop budget** | Per-task budget (128 units) after which Tokio resources return `Pending` to force a yield. |
| **HTTP/2 flow control** | Per-stream and per-connection windows; sender stops when the receiver hasn't granted space. |
| **Adaptive window** | h2 feature that grows windows using BDP estimation. |
| **Yield threshold** | tonic encodes ready messages into one buffer up to 32 KiB before yielding a DATA chunk. |
| **TSS** | Agave's TransactionStatusService; its writer thread (`solTxStatusWrtr`) calls the transaction callback. |
| **S, N, K, P** | Subscribers, named filters, tx account keys, keys per filter list (cost notation in [09](09-filtering-engine.md)). |
| **P50/P99/P99.9** | Percentiles of a latency distribution. |
