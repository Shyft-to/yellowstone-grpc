# 08 — Deshred processing (`SubscribeDeshred`)

**[VERIFIED]** at `4c95bb8` unless tagged.

## What "deshred" is

Agave can notify transactions **as soon as they are reassembled from shreds, before execution**
(`notify_deshred_transaction`, enabled by `deshred_transaction_notifications_enabled()` → `true`, with
address-lookup-table resolution `deshred_transaction_alt_resolution_enabled()` → `true`, `entry.rs:664-670`).
There is no execution result (no meta, logs, balances) and no commitment level. It is the **earliest**
transaction signal the plugin exposes, so it matters for latency-sensitive users.

## Path — shorter than the main path

```mermaid
flowchart LR
    A["Agave deshred thread<br/>notify_deshred_transaction"] -->|"MessageDeshredTransaction::from_geyser_versioned<br/>(key set + create_transaction)"| B["send_deshred_message<br/>broadcast::send — ON THE AGAVE THREAD"]
    B --> C[("C7 tokio::broadcast&lt;Message&gt;<br/>capacity = channel_capacity")]
    C --> D["deshred_client_loop × K<br/>(grpc.rs:2537)"]
    D -->|"DeshredFilter::get_updates<br/>try_send"| E[("LoadAware queue<br/>UnitWeigher, items")]
    E --> F["tonic encode → h2"]
```

Differences from `Subscribe`:

| Aspect | `Subscribe` | `SubscribeDeshred` |
|---|---|---|
| Hops inside plugin | callback → C1 → `geyser_loop` → C2 → `client_loop` → C5 → tonic | callback → **C7 broadcast directly** → `deshred_client_loop` → queue → tonic |
| Broadcast item | `Arc<Vec<Message>>` batch | **one `Message` per broadcast slot** |
| Who pays broadcast wakeups | `geyser_loop` task | **the Agave callback thread** (`send_deshred_message`, `entry.rs:70-74`, called at `entry.rs:592`) |
| Block reconstruction | yes | no |
| Commitment | processed/confirmed/finalized | none |
| Queue weight | `WeightScales` | `UnitWeigher` (1 per update), capacity `deshred_channel_capacity` → `channel_capacity` |
| Also receives | — | every slot status (`entry.rs:434`, `476`) and `DeshredUpdateParent` |

Code: `subscribe_deshred` (`grpc.rs:2837-2992`: creates `load_aware_channel(deshred_subscriber_channel_capacity,
UnitWeigher)`, spawns ping + request reader + `deshred_client_loop` subscribed to `deshred_broadcast_tx`),
`deshred_client_loop` (`grpc.rs:2537-2631`), `DeshredFilter` (`plugin/filter/filter.rs:1874-2088`).

## Latency-relevant observations

1. **One fewer hop** than the main path (no `geyser_loop`) — good for latency **[VERIFIED]**.
2. **Broadcast send on the Agave thread.** `tokio::broadcast::Sender::send` locks the tail mutex and wakes every
   waiting receiver. With K deshred subscribers the Agave thread performs up to K wakeups per deshred
   transaction **[HYPOTHESIS: cost proportional to K; measure with P1]**.
3. **No batching:** one broadcast per transaction → per-message wake of every `deshred_client_loop`. Under high
   TPS this is many more wakeups than the batched main path **[HYPOTHESIS]**.
4. **Filter costs** (from filter notes, `filter.rs:1940-1993`): `account_include`/`account_exclude` iterate *all*
   keys of the transaction (no smaller-side trick); `account_required` **allocates a `FoldHashSet` per filter per
   transaction** **[VERIFIED code, cost HYPOTHESIS]**.
5. `metrics::deshred_queue_size` is updated (`entry.rs:72`, `grpc.rs:2605`) but **never registered**, so it is not
   exported (`metrics.rs:58` vs register list `:248-276`) **[VERIFIED]**.
6. No pre-encoded cache for deshred transactions: each subscriber encodes the transaction itself in its tonic
   encoder (`FilteredUpdateDeshred` impls in `plugin/filter/message.rs:950-1180`) **[VERIFIED — no `pre_encoded`
   field on `MessageDeshredTransactionInfo`, `message.rs:363-373`]**.

Proposed measurements specific to deshred: P1 (callback histogram, label `deshred`), P7-style filter timing in
`deshred_client_loop`. See [15](15-instrumentation-proposal.md).
