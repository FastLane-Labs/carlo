# Onchain Venue Models & `VenueStore` Integration Guide

[← Back to README](../README.md) · [All Docs](./README.md) · [Customizing Carlo](./CUSTOM_MODULES_GUIDE.md) · [Chain Feeds](./CHAIN_FEED.md)

`carlo-venues` provides a deterministic, Copy-on-Write, fork-safe registry (`VenueStore`) and 18 built-in onchain DEX/CLOB pool models (`VenuePool`) that run either standalone or attached to `EngineCore` via `RuntimeBuilder::with_venue_store`.

### Quote model settings

- The V2 curve matches the spot rate and its slope at zero, and cumulative output at one third of the input reserve. Within that range its modeled output understates the continuous quote by at most 1/243 (41.16 bps, before raw-unit rounding). The largest difference occurs at two ninths of the reserve. The approximation range only applies to `curve()`. The exact `quote()` and pool `capacity()` are independent.
- Sampled order books support `with_cliff_ratio(None)` to retain the full book. Metric and LFJ bins default to no trimming.
- Concentrated liquidity requires tick data by default. `with_virtual_depth(true)` permits an approximation when ticks are missing. Check `uses_virtual_depth()` to identify it. Set the tick traversal budget with `with_max_ticks_walked`.
- Models expose gas estimates via `with_base_gas` or `with_gas_model`. For Balancer V3, `with_gas_model(base_gas, gas_per_wrap)` adjusts both the quote and curve estimates. StableSwap and CryptoSwap reject invalid fee inputs. `StableSwapPool::with_admin_fee_1e10` now returns a `Result`.
- The PropAMM adapter estimates capacity. Settlement checks run in the contract. `with_apply_auction_defense(false)` changes only the adapter's projection of auction defense.

---

## 1. Architecture Overview

- **Dense indexing & CoW fork isolation (`VenueStore`):** Registered pools receive a dense `PoolIdx(u32)` and live in `Arc<Vec<Arc<dyn VenuePool>>>` per speculative proposal. Applying a block clones **only** the pools touched by a matching log or storage write; untouched pools share their `Arc` across proposals. Rejecting a proposal or switching branches restores cached ancestor pool vectors via an O(1) `Arc` swap with zero RPC calls (pruning rejected descendants and syncing dynamic token metadata still scan the small bounded node/pool tables).
- **Single-authority branch selection:** When attached to `EngineCore`, `ProposalTree` remains the sole authority for active head selection (`apply_block_with_activation` + `activate_proposal`).
- **Dual query surfaces (`VenueStore` & `VenueBranchSnapshot`):** Both surfaces share a single zero-`Arc`-clone borrowed read path for `best_quote_for_pair`, `curves_for_pair`, `curves_for_pair_into`, and `moose_lanes_for_pair`. Concurrent background workers read immutable `Arc<VenueBranchSnapshot>`s through `VenueSnapshotReader` with lock-free atomic generation checks.
- **Zero cost when unused:** `WorldState.venues` is `None` unless attached, `VenueSnapshotReader` publishing is opt-in, and `HookRegistry` incurs zero work when empty.

---

## 2. Capability Matrix vs. Polling Schedule

**Model capability** (what data a model can decode and what proves its state complete after a gap) is independent of the **configured `UpdateMode` schedule** (`EventsOnly`, `RpcPoll { interval_blocks, min_interval_ms }`, or `Hybrid { reconcile_every_blocks, min_interval_ms }`):

- Setting `UpdateMode::RpcPoll` on a model whose `rpc_poll_specs()` is empty (e.g., `OrderBookPool`, V4 `ConcentratedLiquidityPool`) schedules zero RPC calls.
- Setting `UpdateMode::EventsOnly` on a model that does not implement `apply_log` (e.g., `HanjiPool`, `LfjPoePool`, or `CrystalPool` in legacy manual/sampled mode) means state only changes via `update_pool_snapshot` or `apply_rpc_responses`.
- **Storage reducers:** `VenuePool::apply_storage_update` and `VenueStore::apply_storage_update` are supported for custom pools, including pre-`Block` proposal buffering. **None of the 18 built-in models below override `apply_storage_update`**; all built-in incremental reducers operate on EVM logs (`apply_log`) or RPC reads (`rpc_poll_specs`).

### Concrete Built-In Models

| Model | Bootstrap / Seed State | `apply_log` Reducers | Declared `rpc_poll_specs()` Calls | What Clears Post-Gap Staleness |
| --- | --- | --- | --- | --- |
| **`ConstantProductV2Pool`** | `with_reserves(r0, r1, block)` | `Sync(uint112,uint112)` (emits `PoolEventTag::Sync`) | `getReserves()` | `Sync` log, `getReserves()` RPC, or `update_pool_snapshot` |
| **`ConcentratedLiquidityPool`** (V3 / V4) | `with_state(sqrt_p, tick, liq, block)` + `with_ticks(...)` | V3: `Initialize`, `Swap`, Pancake `Swap`, `Mint`, `Burn`; V4 (`Singleton`): `Initialize`, `Swap`, `ModifyLiquidity` | V3: `slot0()`, `liquidity()`; V4: none | **`update_pool_snapshot` only** (`slot0`/`liquidity` cannot certify tick bitmaps) |
| **`V4ConversionPool`** | `with_multiplier(multiplier_wad, block)` | None | `getCurrentMultiplier()`, `feePerPeriod()`, `previewRedeem(uint256)` | All 3 RPC responses or `update_pool_snapshot` |
| **`StableSwapPool`** | Pass `amplification` & `fee_1e10` to `new(...)`, then `with_balances(balances, block)` | `TokenExchange` (`int128` and `uint256` variants) | `A()`, `balances(i)` for each token `i` | Complete `balances(i)` RPC set or `update_pool_snapshot` |
| **`CryptoSwapPool`** | Pass curve & fee params to `new(...)`, then `with_state(balances, price_scales_wad, block)` | `TokenExchange` (5-arg and 7-arg variants) | `A()`, `gamma()`, `mid_fee()`, `out_fee()`, `fee_gamma()`, `balances(i)`, `price_scale()` / `price_scale(k)` | Complete `balances(i)` + `price_scale` RPC set or `update_pool_snapshot` |
| **`WeightedPool`** (Balancer V2 `Singleton`) | `with_balances(balances, block)` | `Swap`, `PoolBalanceChanged` (Vault `poolId`) | `getPoolTokens(bytes32)` | `getPoolTokens` RPC or `update_pool_snapshot` |
| **`BalancerV3Pool`** (Weighted / Stable / Gyro E-CLP) | `new_weighted` / `new_stable` / `new_gyro_eclp`, optional `with_erc4626_wrapper` / `with_token_rates`, then `with_balances(balances, block)` | `Swap`, `LiquidityAdded`, `LiquidityRemoved` | `getCurrentLiveBalances(address)`, `getStaticSwapFeePercentage(address)`, optional ERC-4626 `previewRedeem(uint256)` per wrapper | `getCurrentLiveBalances` + all configured wrapper `previewRedeem` RPC responses, or `update_pool_snapshot` |
| **`WoofiPool`** | Optional `with_oracle(oracle)`, then `set_token_state(WoofiTokenState, block)` per token | `WooSwap` | `tokenInfos(addr)` for quote & each base, plus oracle `state(addr)` / `woState(addr)` per base | Quote `tokenInfos` + every base's `tokenInfos` & oracle state RPC responses, or `update_pool_snapshot` |
| **`PendleMarketPool`** | `with_state(PendleMarketState, current_timestamp, block)` (optional `with_sy_token_rates`) | `Swap`, `Mint`, `Burn` | `readState(address)`, `isExpired()`, `exchangeRate()` | All 3 RPC responses or `update_pool_snapshot` |
| **`NativeLstMintPool`** | `with_shares_per_wad(shares_per_wad, block)` or `set_rate(num, den, block)` | None | `previewDeposit(uint256)` + optional `maxDeposit(address)`, or `totalAssets()` + `totalSupply()` | `previewDeposit` (or both `totalAssets` + `totalSupply`) RPC responses, or `update_pool_snapshot` |
| **`NadFunV2Pool`** | `with_curve_state(NadFunCurveState, block)` | `CurveBuy`, `CurveSell`, `CurveGraduate` (`NeedsRpcRefresh` / invalidates on graduation) | `getCurve(address)` | `getCurve` RPC (when ready/ungraduated) or `update_pool_snapshot` |
| **`LfjPoePool`** | `set_oracle_state(...)` or `with_quote_probe_ladders(...)` | None | `getQuote(bool,uint256)` per configured probe amount | Configured probe ladder RPC responses (`SampledCurveLadder`) or `update_pool_snapshot` |
| **`MetricPool`** (Legacy / V2) | `new_legacy` / `new_v2`, then `set_bin_state(oracle_price_x64, bins, block)` or `set_sampled_ladders(...)` | None | `getImmutables()` (static metadata only) | **`update_pool_snapshot` only** (`getImmutables()` never refreshes reserves or oracle price) |
| **`OrderBookPool`** | `replace_book(bids, asks, block)` / `apply_level_delta(...)` | None | None | **`update_pool_snapshot` only** |
| **`KuruV2Pool`** | Pass `KuruMarketParams` to `new(...)`, then `set_snapshot(orders, bands, market_state, last_trade_id, block)` | `MarketStateUpdated`, `BookUpdatesPacked`, `TradesPacked`, `PassiveBandUpdated`, fee/freeze/upgrade events | `getMarketParams()`, `marketState()`, `getL2Book(uint256)` | **`update_pool_snapshot` only** (aggregate L2 cannot reconstruct FIFO order IDs or passive bands) |
| **`HanjiPool`** | `set_book(bids, asks, asks_truncated, block)` | None | `getConfig()` + (when `FastQuoterHelper` is configured) bid & ask `assembleOrderbookFromOrders` | Both bid and ask `assembleOrderbookFromOrders` RPC responses (`getConfig()` alone does not clear staleness) or `update_pool_snapshot` |
| **`CrystalPool`** | Legacy: `replace_book(bids, asks, block)` or `with_quote_probe_ladders(...)`. Opt-in event book: `with_event_book_config(cfg)` + `seed_event_book(bids_quote_raw, asks_base_raw, block)` | Legacy: none. Event book: `OrdersUpdated`, `Fill`, `MarketParamsChanged` (`Trade` and AMM `Sync` ignored; resting CLOB only) | Legacy: `ICrystalExchange.getQuote(...)` per configured sell/buy probe amount. Event book: none | Legacy: configured sell/buy `getQuote` probe RPC responses or `update_pool_snapshot`. Event book: **`update_pool_snapshot` only** (`Sync`, partial fills, and sampled quote ladders never clear staleness) |
| **`PropAmmVenuePool`** | `PropAmmVenuePool::from_snapshot(addr, label, snap, mode)` | `apply_prop_amm_log` (Wire v9 lanes; structural mutations emit `NeedsRpcRefresh`) | `getPoolData(0, 20)` | `getPoolData` RPC (using default or custom `PoolStateDecoder`) or `update_pool_snapshot` |

> **Helper type:** `SampledCurveLadder` (`carlo_venues::SampledCurveLadder`) fits piecewise-monotonic quotes/curves from `(amount_in, amount_out)` probe samples and is used internally by `CrystalPool` and `LfjPoePool`.

---

## 3. Runtime Pool Registration & Two-Step Hydration

Because `VenueStore::register_pool` appends a new slot to every cached proposal node to keep `PoolIdx` aligned across rollbacks, attaching a **stateful** pool (`pool.has_branch_state()`, defaulting to `pool.is_ready() || pool.last_updated_block() != 0` and overridden for partial branch state such as V3 tick maps) while multiple proposals exist would leak child or sibling state into cached ancestors.

`VenueStore::register_pool` therefore enforces proposal isolation before mutating any index, hook binding, poll entry, generation counter, or snapshot reader:

| Store state | Stateful pool (`has_branch_state()`) | Uninitialized model (`!has_branch_state()`) |
| --- | --- | --- |
| Before first proposal (`node_seq == 0`, no nodes, no active tip) | Accepted (startup registration & seeding) | Accepted |
| Only the active proposal is cached (`proposal_count() == 1` and active) | Accepted iff `pool.last_updated_block() <= active_block_number`; future heights rejected | Accepted |
| Multiple cached proposals, inactive sole proposal, or no surviving tip after chain use | Rejected atomically (duplicate-key errors still take precedence) | Accepted |

### Supported Two-Step Runtime Hydration Sequence

When discovering or adding a pool after chain proposals are already cached:

1. **Register an empty, branch-neutral model once** (`!has_branch_state()`). This assigns a stable dense `PoolIdx` across all cached nodes and initializes the slot as stale (`!is_ready()`) so non-authoritative partial polls (such as V3 `slot0()` + `liquidity()` without tick maps) cannot quote unverified data.
2. **Hydrate a specific proposal via `update_pool_snapshot`** passing the full model and a `BlockContext` carrying the exact source `block_number` and `proposal_key: Some(exact_key)` (never substitute the current tip when an async bootstrap finishes late).
3. If that proposal is later rejected, the restored parent keeps the uninitialized stale slot (`last_updated_block() == 0`), allowing the parent branch to hydrate cleanly from its own snapshot while late replies from the rejected child are discarded.

**Single-call convenience (`register_and_hydrate_pool`):** All 18 built-in venue models implement `VenuePool::clone_uninitialized()` (returning a branch-neutral shell without cloning dynamic orderbooks or tick maps). Off-thread hydrators can therefore construct and pass a **single** hydrated `Box<dyn VenuePool>` to `VenueStore::register_and_hydrate_pool(pool, &block_ctx, now_ms) -> Result<(PoolIdx, bool)>`:
- If the pool is not yet registered, `VenueStore` derives the blank shell via `clone_uninitialized()`, registers it safely across all cached proposals, and immediately applies the hydrated snapshot to `block_ctx`'s lineage.
- If `block_ctx.proposal_key` shifted or was rejected while the RPC was in flight, it returns `Ok((idx, false))` — the newly registered slot remains safely marked stale so the caller can detect and re-hydrate it via `stale_pools()` / `pools_needing_snapshot_recovery()`.
- Custom stateful `VenuePool` implementations may override `clone_uninitialized()` to opt into `register_and_hydrate_pool`, or continue using explicit `register_pool(blank)` + `update_pool_snapshot(...)`.
- To retire a pool at runtime without shifting existing `PoolIdx` handles across cached proposals, hooks, or snapshots, call `VenueStore::unregister_pool(key)` (or emit `Action::UnregisterVenuePool(key)` inside `EngineCore`). Use `VenueStore::active_metadata()` to iterate only currently live pools.

### Runtime Registration & Unregistration Inside `EngineCore`

When `VenueStore` is attached via `RuntimeBuilder::with_venue_store`, `WorldState.venues` remains read-only inside `Strategy::on_event` to preserve single-owner determinism. Strategies can mutate `world.venues` synchronously through `ActionBuf`:
- `Action::RegisterAndHydrateVenuePool { pool, block }` — delegates to `VenueStore::register_and_hydrate_pool` (handling both dynamic discovery and snapshot-only recovery).
- `Action::UnregisterVenuePool(pool_key)` — delegates to `VenueStore::unregister_pool`.

---

## 4. Standalone V2 Example (Compiled & Tested)

See [`crates/carlo-bot/tests/venues_guide_examples.rs`](../crates/carlo-bot/tests/venues_guide_examples.rs) for the tested source of both examples below.

```rust
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::models::v2::TOPIC_V2_SYNC;
use carlo_venues::{
    ConstantProductV2Pool, PoolKey, QuoteContext, QuoteRequest, TokenInfo, U256, UpdateMode,
    VenueStore,
};

let usdc = [0x01; 20];
let wmon = [0x02; 20];
let pair_addr = [0x10; 20];
let pool_key = PoolKey::Address(pair_addr);

// 1. Register before seeding the canonical head (startup registration).
let mut store = VenueStore::default();
let pool = ConstantProductV2Pool::new(
    pair_addr,
    "v2-usdc-wmon",
    TokenInfo::new(usdc, 6),
    TokenInfo::new(wmon, 6),
    3_000, // 30 bps fee (3_000 ppm; or use ConstantProductV2Pool::uniswap_v2)
    UpdateMode::EventsOnly,
)
.with_reserves(1_000_000, 2_000_000, 100);
store.register_pool(Box::new(pool))?;

let mut head_100 = ChainBlockHead::new(100, [1; 32], None, 1);
head_100.proposal_id = Some([1; 32]);
store.seed_canonical(&head_100);

// 2. Apply speculative block 101 with a V2 Sync log updating reserves.
let mut head_101 = ChainBlockHead::new(101, [2; 32], Some([1; 32]), 1);
head_101.proposal_id = Some([2; 32]);
let sync_log = ChainLog {
    address: pair_addr,
    topics: vec![*TOPIC_V2_SYNC],
    data: [
        U256::from_u128(1_000_000).to_be_bytes(),
        U256::from_u128(4_000_000).to_be_bytes(),
    ]
    .concat(),
};
store.apply_block(&head_101, &[sync_log]);

// 3. Query via best_quote_for_pair and reusable-buffer curves_for_pair_into (zero Arc clones).
let ctx = QuoteContext::direct();
let mut curves = Vec::with_capacity(4);
store.curves_for_pair_into(usdc, wmon, &ctx, &mut curves);
let best_101 = store.best_quote_for_pair(usdc, wmon, 10_000, &ctx).unwrap();

// 4. Reject speculative block 101 -> O(1) rollback restores block 100 reserves.
store.reject_proposal(ProposalKey::from_head(&head_101));
let restored = store.quote(pool_key, &QuoteRequest::new(usdc, wmon, 10_000, ctx))?;
assert!(best_101.quote.amount_out_raw > restored.amount_out_raw);
```

---

## 5. Runtime Integration: Feed Filtering, Attachment, Quoting & Rollback

### Building a Pre-Allocation Feed Filter

Before moving `VenueStore` into `RuntimeBuilder::with_venue_store(store)`, inspect its borrowed subscription accessors (`all_metadata()`, `subscribed_addresses()`, `singleton_subscriptions()`) to construct an owned log filter with zero allocations inside `VenueStore`:

- **Address fallback:** Use `[meta.key.primary_address()]` when `meta.subscribed_addresses` is empty; otherwise include every address in `meta.subscribed_addresses` (including auxiliary contracts).
- **Per-address topic merging:** An empty `meta.subscribed_topics` is a wildcard for that pool's addresses. Preserve wildcards when merging multiple pools at the same address (do not flatten into one global topic set). For logs with zero topics, compare against `[0u8; 32]`.
- **Singleton managers & missing `topics[1]`:** For logs with `topics.len() >= 2`, keep exact `(manager, topics[1])` matches plus any standalone subscriptions sharing that address. For logs with fewer than two topics, preserve the store's address-based fallback — a missing `topics[1]` alone cannot rule a log out.
- **Unrelated streams:** Always retain required non-venue streams (`PropAMM` logs, tracked EOA receipts, xStock multiplier slots/logs, and storage updates).
- **Point-in-time snapshot:** The borrowed accessors describe the currently registered pools. If your application registers pools at runtime later, refresh the feed filter and reconcile missed blocks before relying on quotes.

### Attaching to `RuntimeBuilder` & Reading in a Strategy

```rust
use carlo_bot::chain_feed::ChannelChainFeed;
use carlo_bot::runtime::RuntimeBuilder;
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_venues::{PoolKey, PoolMetadata, QuoteContext, VenueStore};
use std::collections::{HashMap, HashSet};

// 1. Build an owned filter from `store.all_metadata()` before moving the store.
type TopicRule = Option<HashSet<[u8; 32]>>; // None = wildcard

struct VenueLogFilter {
    by_addr: HashMap<[u8; 20], TopicRule>,
    standalone: HashMap<[u8; 20], TopicRule>,
    singletons: HashMap<([u8; 20], [u8; 32]), TopicRule>,
}

impl VenueLogFilter {
    fn from_store(store: &VenueStore) -> Self {
        let mut by_addr = HashMap::new();
        let mut standalone = HashMap::new();
        let mut singletons = HashMap::new();
        let merge = |slot: &mut Option<HashSet<[u8; 32]>>, topics: &[[u8; 32]]| {
            if topics.is_empty() {
                *slot = None;
            } else if let Some(set) = slot {
                set.extend(topics.iter().copied());
            }
        };
        for meta in store.all_metadata() {
            let primary = [meta.key.primary_address()];
            let addrs: &[[u8; 20]] = if meta.subscribed_addresses.is_empty() {
                &primary
            } else {
                &meta.subscribed_addresses
            };
            for &addr in addrs {
                merge(by_addr.entry(addr).or_insert_with(|| Some(HashSet::new())), &meta.subscribed_topics);
            }
            match meta.key {
                PoolKey::Singleton { manager, pool_id } => {
                    merge(singletons.entry((manager, pool_id)).or_insert_with(|| Some(HashSet::new())), &meta.subscribed_topics);
                    for &addr in addrs {
                        if addr != manager {
                            merge(standalone.entry(addr).or_insert_with(|| Some(HashSet::new())), &meta.subscribed_topics);
                        }
                    }
                }
                PoolKey::Address(_) => {
                    for &addr in addrs {
                        merge(standalone.entry(addr).or_insert_with(|| Some(HashSet::new())), &meta.subscribed_topics);
                    }
                }
            }
        }
        Self { by_addr, standalone, singletons }
    }

    fn wants(&self, addr: [u8; 20], topics: &[[u8; 32]]) -> bool {
        let t0 = topics.first().copied().unwrap_or([0u8; 32]);
        let hit = |rule: &Option<HashSet<[u8; 32]>>| rule.as_ref().is_none_or(|s| s.contains(&t0));
        if topics.len() >= 2 {
            self.standalone.get(&addr).is_some_and(hit)
                || self.singletons.get(&(addr, topics[1])).is_some_and(hit)
        } else {
            self.by_addr.get(&addr).is_some_and(hit)
        }
    }
}

// 2. Optionally grab a concurrent snapshot reader before moving `store` into RuntimeBuilder.
let filter = VenueLogFilter::from_store(&store);
let reader = store.snapshot_reader(); // opt-in: omit if only Core reads `world.venues()`
let (_feed_tx, feed) = ChannelChainFeed::new(
    "filtered-exec-events",
    ChainFeedCapabilities::full_exec_events(),
    256,
);

let _builder = RuntimeBuilder::standard(cfg, Some(ShadowMode::Local))
    .without_prop_amm_bootstrap() // optional when running without PropAMM Page 0
    .with_chain_feed(Box::new(feed))
    .with_venue_store(store);
```

Inside a custom `Strategy::on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf)`:
- Read the active branch synchronously with zero locks via `world.venues()` (`best_quote_for_pair`, `curves_for_pair_into`, `moose_lanes_for_pair`).
- Inspect same-turn hook firings via `world.venue_triggers()` (drained automatically before `on_event` and cleared on the next step).
- On `Event::Chain { event: ChainEvent::ProposalRejected { .. }, .. }`, `EngineCore` has already rolled back `world.venues` in lockstep with `ProposalTree` before invoking `on_event` and `on_proposal_rejected`.

---

## 6. Operational Semantics & Known Limits

### Completed-Block Redelivery & `BlockStart` → `BlockEnd`

Each cached `VenueProposalNode` tracks `logs_applied`:
- Applying a provisional `BlockStart` (zero `block_hash`, empty `logs`) creates the node with `logs_applied = false`. Subsequent `StorageUpdated` writes and `VenueRpcUpdated` responses on that proposal persist when the completed `BlockEnd` arrives.
- Re-delivering an already completed block (`logs_applied == true`) preserves accumulated storage and RPC updates and **skips duplicate log replay**, preventing incremental reducers (`Mint`, `Burn`, `Swap`) from double-applying.

### Pre-`Block` Buffered Storage Updates & Opt-In Mid-Block `TxnEnd` Overlays

`VenueStore::apply_storage_update(block_number, proposal_id, update)`:
- When `proposal_id` is non-zero and not yet in `nodes` (nor rejected), the write is buffered under `buffered_storage` (bounded by `VenueStoreConfig::max_buffered_proposals` and `max_buffered_storage_per_proposal`) and replayed automatically before logs when that proposal's `Block` arrives.
- Buffered writes for a rejected proposal are dropped on `reject_proposal`.
- Unkeyed storage writes (`proposal_id: None`) with a non-zero `block_number != active_block_number` are ignored so they cannot corrupt the active branch.

**Opt-in sub-block `apply_tx_logs` overlays (Monad `TxnEnd` + `TxnLog`):**
- Completed-block `active_pools` always remain locked to `ProposalTree`'s completed-block head (`BlockEnd`).
- To quote venues mid-block before `BlockEnd` arrives, call `VenueStore::begin_mid_block(&block_start_head)` (optional parent anchor for competing forks/gaps) followed by `VenueStore::apply_tx_logs(&block_ctx, parent_key, tx_index, &tx_logs)`. Non-matching logs allocate nothing, monotonic `tx_index` ignores duplicate/out-of-order redeliveries, and `VenueStore::mid_block_view(proposal_key)` / `mid_block_view_or_active(proposal_key)` return a zero-allocation `VenueQueryView<'_>` exposing the full quote/curve/capacity/Moose-lane surface.
- When `BlockEnd` (`apply_block`), `reject_proposal`, `finalize_proposal`, or `seed_canonical` arrives, the overlay is evicted automatically and `BlockEnd`'s authoritative logs replay cleanly from the parent (zero double-application).
- Inside `EngineCore`, enable automatic mid-block tracking on `BlockStart` + succeeded `ChainEvent::TxIncluded` (`TxnEnd`) via `RuntimeBuilder::with_venue_mid_block_tx_logs(true)` (or `EngineCore::with_venue_mid_block_tx_logs(true)`); default is `false` (zero hot-path overhead).

### `VenueSnapshotReader` Publication Costs

- Calling `store.snapshot_reader()` enables snapshot publication on `bump_and_publish()`. While no reader has been requested, `snapshot_bus` is `None` and publication costs nothing.
- Once enabled, every `bump_and_publish()` (including unmatched blocks that advance the active tip and generation) builds one `Arc<VenueBranchSnapshot>` (cloning 5 `Arc` handles, taking a short `RwLock::write` swap, and releasing `generation`).
- Background readers check `reader.generation()` or `reader.load_if_changed(&mut last_gen)` with a lock-free atomic load and hold the read lock only for a single `Arc::clone`. Held `Arc<VenueBranchSnapshot>` handles remain immutable across subsequent branch switches and rollbacks.

### Staleness & Snapshot Recovery

Pools are marked stale fail-closed (returning errors from `quote`/`curve`/`capacity` and skipped by pair queries) on:
- unlinked block gaps (non-zero `parent_hash` not found in cached nodes, or non-contiguous height when `parent_hash` is absent/zero and no cached predecessor exists at `block_number - 1`),
- `seed_canonical` resetting to a different head after chain use,
- `NeedsRpcRefresh` returned by a log or storage reducer,
- `invalidate_all_pools()` or `apply_rpc_responses()` decoding errors, or
- `reject_proposal()` pruning the active branch with no surviving cached ancestor (`NoSurvivingAncestor`).

Recovery enforces contiguous active-lineage provenance (`is_contiguous_descendant`, refusing to cross an unlinked post-gap edge), monotonic `last_updated_block()`, and intervening-mutation detection (`Arc::ptr_eq(&origin.pools[idx], &prev_pool)`):
- Late `apply_rpc_responses` / `update_pool_snapshot` replies from rejected proposals, inactive siblings, pruned descendants, or pre-gap ancestors return `Ok(false)` without touching active state.
- For models whose `is_authoritative_rpc_refresh` returns `false` (`ConcentratedLiquidityPool`, `KuruV2Pool`, `MetricPool`, `OrderBookPool`, and `CrystalPool` in opt-in event-replay orderbook mode), recover stale pools via an out-of-band `VenueStore::update_pool_snapshot` keyed to the source proposal.
- Callers can inspect `store.stale_pools()` / `snapshot.stale_pools()` or `store.pools_needing_snapshot_recovery()` / `snapshot.pools_needing_snapshot_recovery()` (zero-allocation iterators backed by `VenuePool::supports_authoritative_rpc_recovery()`) to discover stale or unhydrated slots that `VenueRpcPoller` cannot self-recover — including slots where an in-flight `update_pool_snapshot` or `register_and_hydrate_pool` returned `Ok(false)` after a proposal shift.

### Crystal Opt-In Event-Replay Orderbook Mode & Rollback

By default, `CrystalPool::new(...)` preserves legacy manual WAD orderbook (`replace_book`) and sampled `ICrystalExchange.getQuote(...)` ladder (`with_quote_probe_ladders`) modes. To enable onchain event-replay orderbook mode:

1. Construct an unseeded pool with `CrystalPool::new(...).with_event_book_config(cfg)?` (validated against onchain `marketType`, `tickSize`, `maxPrice`, `scaleFactor`, `takerFee`, `makerRebate`, `minSize`, and `isAMMEnabled`). It starts uninitialized (`!has_branch_state()`) with `subscribed_addresses = [exchange]` and `subscribed_topics` narrowed to Crystal's orderbook events.
2. Obtain a complete, block-hash-pinned resting CLOB seed (bids in raw quote units, asks in raw base units) at a known proposal, populate a fresh pool via `seed_event_book(...)` / `with_seeded_event_book(...)`, and install it with `VenueStore::update_pool_snapshot(key, pool, &block_ctx, now_ms)`.
3. **Resting CLOB scope & fail-closed recovery:** Event-book mode tracks resting CLOB orders only (it does not model combined hybrid AMM + CLOB output). Malformed logs, impossible removals, crossed books, unresolved fill deficits, `isAMMEnabled` transitions, or block gaps withdraw quotes immediately until replaced via `update_pool_snapshot`. Empty sides never fall back to a sampled ladder, and `Sync`, partial `Fill`, or `apply_rpc_responses` calls cannot revive a stale event book.
4. **Switching back or reseeding:** To revert to legacy sampled `getQuote` ladder or manual mode in place, construct a new `CrystalPool::new(...)` **without** `with_event_book_config(...)`, populate it via `replace_book(...)` or `with_quote_probe_ladders(...)` + `apply_rpc_responses(...)` (with the desired `UpdateMode`, e.g. `RpcPoll`), and replace the registered slot via `VenueStore::update_pool_snapshot` keyed to the active proposal. `VenueStore::pools_due_for_rpc_poll` reads the active pool's `UpdateMode` immediately on that branch (and reverts cleanly on rollback); because global address/topic subscription indices remain fixed from registration, rebuild `VenueStore` and your feed filter on restart for permanent rollbacks so exchange logs are no longer dispatched to the legacy pool. To reseed event-book mode after a gap or invalidation, repeat step 2 with a fresh snapshot pinned to the active proposal.

### Limits of the Default HTTP RPC Feed (`RpcPollingChainFeed`)

**Attaching a `VenueStore` via `RuntimeBuilder::with_venue_store` does NOT subscribe the default `RpcPollingChainFeed` to arbitrary venue contract logs.**

- `RpcPollingChainFeed` only polls block heads, `PropAMM` state/receipts, and rebasing xStock multiplier logs (`MultiplierScheduled` / `MultiplierUpdated`).
- To drive `apply_log` or `apply_storage_update` reducers in `VenueStore`, supply a `ChainFeed` (in-process execution-events listener via `ChannelChainFeed` / `impl ChainFeed`, or NATS sidecar under `[chain.exec_events]`) that includes matching venue logs in `ChainEvent::Block { logs }`.
- When running on HTTP RPC alone, configure pools with `UpdateMode::RpcPoll` or `Hybrid` (for models that declare authoritative `rpc_poll_specs()`): `EngineCore` schedules `Command::PollVenues` and `VenueRpcPoller` executes those `eth_call`s pinned to EIP-1898 `blockHash` when non-zero (never silently falling back to an unverified numeric height tag when a hash was supplied).
