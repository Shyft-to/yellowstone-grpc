# 09 — Filtering engine

Files: `plugin/filter/filter.rs` (F), `plugin/filter/message.rs` (M), `plugin/filter/limits.rs` (L),
`plugin/filter/name.rs` (N), `grpc.rs` (G). **[VERIFIED]** at `4c95bb8`; all costs **[HYPOTHESIS]** — nothing here
was measured. Symbols: **N** = named filters of one kind in a subscription, **K** = account keys of a
transaction, **P** = pubkeys in a filter list, **S** = subscribers at a commitment.

## Where filtering runs, and the scaling law

```rust
// G:2105-2107 — inside each subscriber's client_loop
for message in messages.iter() {
    for message in session.filter.get_updates(message, Some(commitment)) {
        match stream_tx.try_send(Ok(message)) {
```

- **Every subscriber filters every message of its commitment, independently.** No shared index across
  subscribers, no cached match results.
- **Total CPU ≈ S × messages × per-message filter cost.** A slots-only subscriber still dispatches every account
  and transaction (`FilterAccountsStrategy::Empty` returns immediately, F:1210).
- Shared per-message work exists only in `OnceLock`s on the message: `pre_encoded` (accounts, transactions) and
  `token_owners_all` / `token_owners_changed` (transactions, PM:262-269).
- The filter is immutable per subscriber, lives in `ClientSession`, and needs **no lock**.

```mermaid
flowchart TD
    M["Message from broadcast batch"] --> GU["Filter::get_updates (F:420-440)"]
    GU -->|Account| FA["FilterAccounts::get_updates<br/>strategy.get_filters"]
    GU -->|Slot| FS["FilterSlots: O(N) commitment checks"]
    GU -->|Transaction| FT["transactions + transactions_status<br/>per-filter predicate O(N)"]
    GU -->|Entry / BlockMeta / Footer| FE["no predicate: clone all N names"]
    GU -->|Block| FB["per block filter: walk whole block,<br/>new Vecs, one update per filter"]
    FA & FS & FT & FE & FB --> FU["FilteredUpdates (SmallVec≤2)"]
    FU --> TS["LoadAwareSender::try_send<br/>(weight → semaphore → mpsc)"]
```

## Filter construction (per `SubscribeRequest`, request-reader task)

`Filter::new` (F:237-272), called at G:2762. One-off cost per request, never per message.

- Names interned to `FilterName(Arc<String>)` per stream (`FilterNames`, N:85-101); `try_clean` before every request.
- Pubkeys: base58 parse each, reject-list check, into `FoldHashSet<Pubkey>` (F:384-389).
- **All limits default to unbounded** (`usize::MAX`, `any = true`, L:87-145). Operators must set
  `filter_limits` (the sample `config.json` sets `max: 1` and 10-key caps).

### Account strategy, chosen once (`FilterAccountsStrategy::build`, F:1127-1206)

| Strategy | When | Per-account-message work |
|---|---|---|
| `Empty` | no account filters | nothing |
| `Indexed` (tried first) | N > 1, ≥1 explicit key, bitset ≤ 512 MiB | 1 hash lookup (pubkey); miss with no fallback → **return**. Then owner lookup. Hit/near-miss: OR/AND over **⌈N/64⌉ words**, then `match_filter` on candidate bits only (F:730-770) |
| `LinearScan` | N ≤ 4 (and Indexed not chosen) | N × `match_filter` |
| `AllUnconstrained` | no axis constrained | `match_filter` on every aggregate, O(N) |
| `SingleAxisMerge` / `DualAxisMerge` | one / both axes constrained | 1–2 lookups + merge walk |

`match_filter` order (F:538-561): `txn_signature` → explicit account set (or precomputed) → **cuckoo probe on
explicit miss** (2× SipHash-2-4) → owner → account state: datasize, SPL token validity, lamports compares,
**memcmp ≤ 4 × 128 bytes** (F:1426-1442).

Note: cuckoo aggregates are **always candidates** (in Indexed they sit in the fallback bitset), so every cuckoo
account filter costs a SipHash probe on **every** account update, per subscriber.

Output: **one** `FilteredUpdate` carrying all matching names (`SmallVec<[FilterName;4]>`, heap only if >4).

### Transactions (F:1597-1675 build, F:1677-1787 match)

Per filter, in order: `vote`, `failed` (O(1)); `signature` (64-byte compare); optional token-owner expansion
(`OnceLock::get_or_init` per tx, **base58-parses every token balance owner**, blocks concurrent subscribers on
first init, F:1708-1718); `account_required` (|R| lookups); `account_include` via `HybridSet::overlaps` (walks the
**smaller** of the list and the tx's keys, F:73-89); **cuckoo fallback on explicit miss hashes all K keys**
(F:1751-1755, not cached); `account_exclude` similarly.

Cost per tx per subscriber ≈ N × O(|R| + min(|I|,K) + min(|E|,K)) lookups (+ K SipHash pairs per cuckoo filter).
`transactions` and `transactions_status` are evaluated separately → up to 2 updates per tx.

### Slots (F:1515-1545)

O(N) checks; one update; `MessageSlot` cloned **by value** (incl. `dead_error: Option<String>`).

### Entries, block meta, footer (F:2136-2155, 2368-2375, 2398-2429)

No predicate: every filter matches → **clone all N names** per message (N atomic increments; heap if N>4).
Footer without certificates **allocates a new `Arc<MessageBlockFooter>` per message per subscriber** (F:2404-2421).

### Blocks (F:2224-2294)

**One update per block filter.** Each filter walks **every transaction** in the block (include-list check),
`Arc::clone`s matches into a new `Vec`, optionally walks every account, and `entries.to_vec()` (F:2271).
Cost ≈ N × (#tx × min(|I|,K) + #accounts) per block per subscriber, then **N separate encodes** of large messages.

### Deshred

See [08](08-deshred-processing.md): include/exclude scan all keys; `account_required` allocates a set per filter per tx.

## Data slices

`accounts_data_slice` (F:2443-2477): sorted, non-overlapping ranges. Sliced subscribers **never use the account
pre-encode cache**; they encode field by field and recompute `get_slice_len` at each `encoded_len` level
(M:611-652).

## Performance-sensitive operations, ranked **[HYPOTHESIS — measure first]**

| # | Operation | Evidence | Scales with |
|---|---|---|---|
| 1 | Re-filtering every message per subscriber | G:2105-2106 | S × msgs |
| 2 | Block filters re-walk & re-encode the block per filter | F:2230-2291, M:1194-1248 | S × N × block size |
| 3 | Tx cuckoo fallback hashes all keys per filter | F:1751-1755 | S × N × K |
| 4 | Account cuckoo filters probed on every account update | F:701-703, 870-892 | S × N_cuckoo × accounts |
| 5 | Prometheus `with_label_values` per sent update & per encode | G:2109, M:597, M:817 | S × updates |
| 6 | Name cloning for entry/meta/footer | F:139-141 | S × N × entries |
| 7 | Token-owner expansion (base58 parse) | F:1857-1859 | once per tx (shared), blocking first touch |
| 8 | Indexed bitset loop on hit/near-miss | F:742-767 | ⌈N/64⌉ |
| 9 | Sliced accounts never cached | M:611-632 | S_sliced × accounts |

Minor defects noticed (not latency): `get_slice` reserves with `>` but copies with `>=` (F:2492 vs F:2497, only
used by tests/bench); the fallback tail of `tx_encode_raw` (M:830-846) is effectively unreachable.

## How to measure filtering

- Existing microbench: `cargo bench -p yellowstone-grpc-geyser --features bench --bench filter` — covers account
  scans (N ∈ {1,2,8,64,65,256}, P ∈ {1,100,10k}, hit/miss/near-miss), cuckoo-only, `Filter::new`, slots-only
  dispatch, tx `account_include`. **Not covered:** memcmp/datasize, merge strategies, required/exclude, token
  owners, blocks, entries, deshred, multi-subscriber.
- In-situ: proposed P7 (per-batch filter time histogram in `client_loop`) in [15](15-instrumentation-proposal.md).
