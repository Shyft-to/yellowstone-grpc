# 03 — Overall architecture

All facts **[VERIFIED]** at commit `4c95bb8` unless tagged otherwise.

## Two worlds inside one process

1. **Agave's threads.** Agave calls the plugin synchronously from whichever thread produced the event
   (see `.claude/rules/geyser-ordering.md`): the replay thread and scheduler workers for account writes,
   `solTxStatusWrtr` for transactions, `solEntryNotif` for entries and block footers, the replay thread for
   CreatedBank and BlockMeta, `solBankNotif` for Processed/Confirmed/Rooted. **Whatever the plugin does
   inside a callback delays that Agave thread.**
2. **The plugin's Tokio runtime.** Built in `Plugin::on_load` (`plugin/entry.rs:135-156`): multi-thread
   runtime, `tokio.worker_threads` (config sample: 8), optional CPU affinity (`tokio.affinity`), thread
   names `solGeyserGrpcNN` (`lib.rs:get_thread_name`). Every plugin task runs here, including tonic/hyper.

The bridge between the two is a set of channels written by callbacks.

## Long-lived tasks (spawned in `GrpcService::create`, `grpc.rs:1120-1488`)

| Task | Spawned at | Input | Output | Count |
|---|---|---|---|---|
| `geyser_loop` | `grpc.rs:1405` | unbounded mpsc of `Message` from callbacks | `broadcast` processed channel; unbounded mpsc to block reconstruction | 1 |
| `block_reconstruction_loop` | `grpc.rs:1390` | unbounded mpsc of `BlockReconstructionMessage` | `broadcast` processed/confirmed/finalized; replay responses | 1 |
| `contact_info_loop` | `grpc.rs:1324` | unbounded mpsc of gossip events | gossip state | 1 |
| `BlockMetaStorage` | `grpc.rs:143-175` (`BlockMetaStorage::new`): its **own OS thread** `solGrpcBlockMetaStorage` with a current-thread runtime | unbounded mpsc of Slot/BlockMeta | `RwLock` state for unary RPCs (`GetLatestBlockhash`, …) | 1 (unless `unary_disabled`) |
| Prometheus HTTP server | `entry.rs:171` | | `/metrics` | 1 |
| tonic server per listener | `grpc.rs:1444` | TCP / TLS / UDS incoming | hyper connections → one task per HTTP/2 connection | 1 per listener + 1 per connection |

## Per-`Subscribe` tasks (spawned in `subscribe`, `grpc.rs:2644-2835`)

| Task | Where | Job |
|---|---|---|
| ping task | `grpc.rs:2701` | Every 10 s pushes a Ping into the client queue; detects dead clients. |
| request reader | `grpc.rs:2749` | Reads `SubscribeRequest`s from the client, builds `Filter::new(...)`, forwards to `client_loop`. Answers pings itself. |
| `client_loop` | `grpc.rs:2823` → `grpc.rs:1928` | Receives broadcast batches, runs the subscriber's `Filter` on every message, `try_send`s results into the subscriber's weighted queue. |
| (tonic/hyper connection task) | inside tonic | Polls the subscriber queue as the response body stream, encodes protobuf, writes HTTP/2 DATA frames. |

`SubscribeDeshred` has its own `deshred_client_loop` (`grpc.rs:2537`); gossip has its own path.

## Channels at a glance

| # | Channel | Type | Bound | Producer(s) | Consumer(s) |
|---|---|---|---|---|---|
| C1 | `grpc_channel` (`entry.rs:51`, created `entry.rs:163`) | `tokio::mpsc::unbounded` of `Message` | **unbounded** | All Agave callback threads | `geyser_loop` |
| C2 | `SubscriberChannels.processed` (`grpc.rs:360-373`) | `tokio::broadcast` of `Arc<Vec<Message>>` | `processed_broadcast` capacity, **in batches** | `geyser_loop`, `block_reconstruction_loop` | every processed `client_loop` |
| C3 | `.confirmed` / `.finalized` | same | per config | `block_reconstruction_loop`, plus callbacks (`entry.rs:461-462`, lifecycle statuses) | confirmed / finalized `client_loop`s |
| C4 | `block_reconstruction_tx` (`grpc.rs:1377`) | `tokio::mpsc::unbounded` of `BlockReconstructionMessage` | **unbounded** | `geyser_loop` | `block_reconstruction_loop` |
| C5 | subscriber queue (`load_aware_channel`, `grpc.rs:2694`) | weighted bounded queue | `geyser_subscriber_weight_capacity` (weight units) | `client_loop`, ping task, request reader | tonic response stream |
| C6 | `client_tx` (`grpc.rs:2695`) | unbounded mpsc | unbounded | request reader | `client_loop` (filter updates) |
| C7 | `deshred_channel` (`grpc.rs:1310`) | `tokio::broadcast` of `Message` | `channel_capacity` | `notify_deshred_*` callbacks directly | `deshred_client_loop`s |
| C8 | `snapshot_channel` (`grpc.rs:1283`) | `crossbeam::bounded` | `snapshot_plugin_channel_capacity` | startup snapshot callback | first snapshot client |
| C9 | `blocks_meta_tx` | unbounded mpsc | unbounded | callbacks | `BlockMetaStorage` |
| C10 | `replay_stored_slots_tx` (`grpc.rs:1315`) | bounded mpsc(1) | 1 | `client_loop_replay` | block reconstruction |

Details, backpressure behaviour and capacities: [06](06-internal-event-processing.md) and [10](10-subscriber-and-grpc-streaming.md).

## Architecture diagram

```mermaid
flowchart TB
    subgraph AG["Agave threads (synchronous callbacks)"]
      acc[update_account_for_bank]
      tx[notify_transaction_for_bank]
      ent[notify_entry_for_bank / notify_block_footer]
      bank[update_bank_status / notify_block_metadata_for_bank]
      ss[update_slot_status]
      ds[notify_deshred_transaction]
    end

    acc & tx & ent & bank & ss -->|"from_geyser() + created_at<br/>send_message()"| C1[(C1 unbounded mpsc)]
    ss -->|lifecycle statuses| C3
    ds -->|broadcast send| C7[(C7 deshred broadcast)]

    C1 --> GL["geyser_loop<br/>batch ≤1024, split seal-gated"]
    GL -->|"Arc&lt;Vec&lt;Message&gt;&gt; raw batch"| C2[(C2 processed broadcast)]
    GL -->|"BroadcastBatch / SealGated"| C4[(C4 unbounded mpsc)]
    C4 --> BR["block_reconstruction_loop<br/>BlockMachineStorage"]
    BR -->|"Block, Footer, BlockMeta,<br/>Processed status"| C2
    BR -->|"CreatedBank + content,<br/>Block/Meta, statuses"| C3[(C3 confirmed / finalized broadcast)]

    C2 --> CLp["client_loop (processed) × N"]
    C3 --> CLc["client_loop (confirmed/finalized) × M"]
    CLp & CLc -->|"Filter::get_updates<br/>try_send"| C5[(C5 per-subscriber weighted queue)]
    C5 --> TON["tonic EncodedBytes<br/>prost encode (+gzip/zstd)"]
    TON --> H2["hyper/h2 connection task<br/>flow control, write"]
    H2 --> NET((TCP / TLS))
    C7 --> DCL["deshred_client_loop × K"] --> C5
```

## Design principles visible in the code

- **Fan-out by broadcast of shared `Arc`s.** A batch is allocated once and every subscriber receives an `Arc`
  clone. Payloads (`Arc<MessageTransaction>`, `Arc<MessageAccount>`) are never deep-copied per subscriber.
- **Filter per subscriber, in the subscriber's own task.** No central matcher/index; each `client_loop`
  evaluates its own `Filter` for every message it receives. Cost scales with *subscribers × messages*.
- **Encode once where possible.** Accounts and transactions have a `pre_encoded: OnceLock<Vec<u8>>`;
  the first encoder fills it and later subscribers copy the bytes.
- **Never block Agave.** C1 is unbounded; the callback only converts and sends (`AGENTS.md`,
  "Entry-channel callbacks never block").
- **Drop slow clients, don't slow everyone.** Subscriber queue full → that client is disconnected
  (`client_channel_full`); broadcast lagged → disconnected (`client_broadcast_lag`). (`grpc.rs:2095-2117`)
- **Order per bank is a hard invariant** (content → footer → block meta → statuses), enforced by block
  reconstruction (`AGENTS.md`, "Each bank arrives in the same order").
