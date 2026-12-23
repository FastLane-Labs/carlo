//! Core pool abstractions, quoting/curve/capacity types, and update protocols for `carlo-venues`.

use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::taker::{MooseCurveRaw, MooseLaneDepth, extract_depth_lane_with_offset};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::time::Duration;

use crate::math::{WAD_F64, pow10_f64};

/// Unique identifier for a tracked venue pool.
///
/// Supports both standalone contract-per-pool venues (e.g. Uniswap V2, Uniswap V3, Curve,
/// `PropAMM`) and singleton-manager venues (e.g. Uniswap V4, Balancer vaults) keyed by a 32-byte
/// `pool_id`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PoolKey {
    /// Standalone pool contract address.
    Address([u8; 20]),
    /// Pool inside a singleton manager / vault contract identified by `pool_id`.
    Singleton {
        manager: [u8; 20],
        pool_id: [u8; 32],
    },
}

impl PoolKey {
    #[inline]
    pub const fn address(addr: [u8; 20]) -> Self {
        Self::Address(addr)
    }

    #[inline]
    pub const fn singleton(manager: [u8; 20], pool_id: [u8; 32]) -> Self {
        Self::Singleton { manager, pool_id }
    }

    /// Primary contract address associated with this pool (pool contract or singleton manager).
    #[inline]
    pub const fn primary_address(self) -> [u8; 20] {
        match self {
            Self::Address(a) => a,
            Self::Singleton { manager, .. } => manager,
        }
    }
}

/// Dense, O(1) slot index assigned to a pool registered inside [`crate::VenueStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PoolIdx(pub u32);

/// Built-in public venue archetypes plus `Custom` for user-supplied pool models.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum VenueKind {
    ConstantProductV2,
    ConcentratedLiquidity,
    V4Conversion,
    StableSwap,
    CryptoSwap,
    Weighted,
    BalancerV3,
    GyroEclp,
    OrderBook,
    KuruV2,
    Hanji,
    Crystal,
    Woofi,
    Pendle,
    NativeLstMint,
    NadFunV2,
    LfjPoe,
    MetricLegacy,
    MetricV2,
    PropAmm,
    Custom(String),
}

/// Token address and decimal metadata for a pool asset.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TokenInfo {
    pub address: [u8; 20],
    pub decimals: u8,
}

impl TokenInfo {
    #[inline]
    pub const fn new(address: [u8; 20], decimals: u8) -> Self {
        Self { address, decimals }
    }
}

/// How a pool refreshes its onchain state inside [`crate::VenueStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateMode {
    /// Update strictly from incoming `ChainLog` and `StorageUpdated` deltas (zero steady-state RPC).
    EventsOnly,
    /// Periodically poll the pool's declared `RpcCallSpec`s via `eth_call`.
    RpcPoll {
        /// Minimum block interval between polls (`0` = rely on `min_interval_ms` only).
        interval_blocks: u64,
        /// Minimum wall-clock interval between polls in milliseconds.
        min_interval_ms: u64,
    },
    /// Primary event-based delta updates with periodic or recovery `eth_call` reconciliation.
    Hybrid {
        /// Periodic reconciliation interval in blocks (`0` = RPC only on `NeedsRpcRefresh`).
        reconcile_every_blocks: u64,
        /// Minimum wall-clock guard in milliseconds between RPC refreshes.
        min_interval_ms: u64,
    },
}

impl Default for UpdateMode {
    fn default() -> Self {
        Self::Hybrid {
            reconcile_every_blocks: 0,
            min_interval_ms: 500,
        }
    }
}

impl UpdateMode {
    pub const fn rpc_every_blocks(interval_blocks: u64) -> Self {
        Self::RpcPoll {
            interval_blocks,
            min_interval_ms: 0,
        }
    }

    pub const fn rpc_every(interval: Duration) -> Self {
        Self::RpcPoll {
            interval_blocks: 0,
            min_interval_ms: interval.as_millis() as u64,
        }
    }
}

/// Static registration metadata describing a pool's identity, assets, and event subscriptions.
#[derive(Clone, Debug)]
pub struct PoolMetadata {
    pub key: PoolKey,
    pub kind: VenueKind,
    pub label: String,
    pub tokens: Vec<TokenInfo>,
    /// Contract addresses whose logs or storage writes should be routed to this pool.
    /// Defaults to `[key.primary_address()]` when empty.
    pub subscribed_addresses: Vec<[u8; 20]>,
    /// Optional `topics[0]` filter; when empty, all logs from `subscribed_addresses` are routed
    /// (including logs with zero topics, whose missing `topics[0]` is compared against `[0u8; 32]`).
    /// Feeds merging filters across pools must preserve per-address wildcards whenever any pool
    /// subscribed to that address leaves `subscribed_topics` empty.
    pub subscribed_topics: Vec<[u8; 32]>,
    pub update_mode: UpdateMode,
}

impl PoolMetadata {
    pub fn new(key: PoolKey, kind: VenueKind, label: impl Into<String>, tokens: Vec<TokenInfo>) -> Self {
        Self {
            key,
            kind,
            label: label.into(),
            tokens,
            subscribed_addresses: vec![key.primary_address()],
            subscribed_topics: Vec::new(),
            update_mode: UpdateMode::default(),
        }
    }

    pub fn with_update_mode(mut self, mode: UpdateMode) -> Self {
        self.update_mode = mode;
        self
    }

    pub fn with_subscribed_addresses(mut self, addrs: Vec<[u8; 20]>) -> Self {
        self.subscribed_addresses = addrs;
        self
    }

    pub fn with_subscribed_topics(mut self, topics: Vec<[u8; 32]>) -> Self {
        self.subscribed_topics = topics;
        self
    }

    #[inline]
    pub fn token_decimals(&self, addr: [u8; 20]) -> Option<u8> {
        self.tokens.iter().find(|t| t.address == addr).map(|t| t.decimals)
    }

    #[inline]
    pub fn token_index(&self, addr: [u8; 20]) -> Option<usize> {
        self.tokens.iter().position(|t| t.address == addr)
    }
}

/// Generic execution-route tag used by quote overrides and venue-specific fee adjustments.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ExecutionRoute {
    /// Ordinary direct onchain swap call.
    #[default]
    Direct,
    /// Block-auction / priority-bundle execution route (e.g., an onchain auction handler).
    Auction,
    /// Multi-hop aggregator router call.
    Aggregator,
    /// User-defined route tag for bespoke overrides.
    Custom(u16),
}

/// Stack-allocated context passed into `quote()`, `curve()`, and `capacity()`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct QuoteContext {
    pub route: ExecutionRoute,
    pub caller: Option<[u8; 20]>,
    pub block_number: u64,
    /// Block timestamp in Unix seconds (`0` = inherit the active branch timestamp inside `VenueStore`).
    pub timestamp: u64,
    /// User-defined bitflags inspected by quote overrides or custom pool implementations.
    pub flags: u64,
}

impl QuoteContext {
    #[inline]
    pub const fn direct() -> Self {
        Self {
            route: ExecutionRoute::Direct,
            caller: None,
            block_number: 0,
            timestamp: 0,
            flags: 0,
        }
    }

    #[inline]
    pub const fn with_route(mut self, route: ExecutionRoute) -> Self {
        self.route = route;
        self
    }

    #[inline]
    pub const fn with_caller(mut self, caller: [u8; 20]) -> Self {
        self.caller = Some(caller);
        self
    }

    #[inline]
    pub const fn with_block_number(mut self, block_number: u64) -> Self {
        self.block_number = block_number;
        self
    }

    #[inline]
    pub const fn with_timestamp(mut self, timestamp: u64) -> Self {
        self.timestamp = timestamp;
        self
    }

    #[inline]
    pub const fn with_flags(mut self, flags: u64) -> Self {
        self.flags = flags;
        self
    }
}

/// Exact-input quote request against a pool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct QuoteRequest {
    pub token_in: [u8; 20],
    pub token_out: [u8; 20],
    pub amount_in_raw: u128,
    pub context: QuoteContext,
}

impl QuoteRequest {
    #[inline]
    pub const fn new(
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        context: QuoteContext,
    ) -> Self {
        Self {
            token_in,
            token_out,
            amount_in_raw,
            context,
        }
    }
}

/// Exact output and execution metrics returned by [`VenuePool::quote`].
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct VenueQuote {
    /// Requested raw input amount.
    pub amount_in_raw: u128,
    /// Actual raw input consumed (may be `< amount_in_raw` for partial fills on bounded books).
    pub consumed_in_raw: u128,
    /// Simulated raw output amount (after venue fees and configured overrides).
    pub amount_out_raw: u128,
    /// Average realized exchange rate (`human_out / human_in_consumed`).
    pub effective_rate: f64,
    /// Post-swap instantaneous marginal exchange rate at `consumed_in_raw` (`dy/dx`), if available.
    pub marginal_rate: f64,
    /// Effective total fee in basis points applied to this quote (base venue fee + overrides).
    pub fee_bps: f64,
    /// Estimated EVM gas cost for executing this swap against this pool.
    pub gas_estimate: u64,
    /// Number of discrete liquidity steps crossed (e.g., ticks in V3/V4 or levels in a CLOB).
    pub steps_crossed: u32,
    /// `true` when `consumed_in_raw < amount_in_raw` because pool capacity was exhausted.
    pub partial_fill: bool,
}

/// Local exchange-rate Taylor expansion and capacity profile matching Moose's `SwapMath.Curve`
/// semantics:
///
/// For human input volume `x` (`token_in`), instantaneous marginal rate is:
/// `m(x) = dy/dx ≈ r0 + r1 * x + 0.5 * r2 * x^2`,
/// and cumulative output is:
/// `y(x) = ∫_0^x m(u) du ≈ r0 * x + 0.5 * r1 * x^2 + (1/6) * r2 * x^3`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PoolCurve {
    /// Spot marginal output rate at zero size (`dy/dx |_{x=0}`, human `token_out` per `token_in`).
    pub r0: f64,
    /// First-order volume-rate derivative (`d(rate)/d(volume_in) |_{x=0}`, typically `<= 0`).
    pub r1: f64,
    /// Second-order volume-rate derivative (`d^2(rate)/d(volume_in)^2 |_{x=0}`).
    pub r2: f64,
    /// Maximum fillable input volume in raw token atoms.
    pub max_input_raw: u128,
    /// Maximum fillable input volume in human token units.
    pub max_input_human: f64,
    /// Maximum available output volume in raw token atoms.
    pub max_output_raw: u128,
    pub input_decimals: u8,
    pub output_decimals: u8,
    /// Base execution gas estimate for swapping through this pool.
    pub gas_base: u64,
    /// Additional gas per crossed liquidity step (tick / price level), if applicable.
    pub gas_per_step: u64,
}

impl PoolCurve {
    /// Approximates marginal output rate `m(x) = dy/dx` at human input `x_human`.
    #[inline]
    pub fn marginal_rate_at(&self, x_human: f64) -> f64 {
        (self.r0 + self.r1 * x_human + 0.5 * self.r2 * x_human * x_human).max(0.0)
    }

    /// Approximates average exchange rate `y(x) / x` at human input `x_human`.
    #[inline]
    pub fn average_rate_at(&self, x_human: f64) -> f64 {
        (self.r0 + 0.5 * self.r1 * x_human + (1.0 / 6.0) * self.r2 * x_human * x_human).max(0.0)
    }

    /// Approximates cumulative output `y(x)` in human `token_out` for `x_human` input.
    #[inline]
    pub fn output_approx_human(&self, x_human: f64) -> f64 {
        if x_human <= 0.0 {
            return 0.0;
        }
        let clamped = x_human.min(self.max_input_human.max(0.0));
        clamped * self.average_rate_at(clamped)
    }

    /// Converts this curve into `carlo-core`'s [`MooseCurveRaw`] representation (normalized to 1
    /// human `token_in` and 1 human `token_out`).
    pub fn to_moose_curve_raw(&self) -> MooseCurveRaw {
        MooseCurveRaw {
            input_scale: pow10_f64(self.input_decimals),
            output_scale: Some(pow10_f64(self.output_decimals)),
            r0_wad: self.r0 * WAD_F64,
            r1_wad: self.r1 * WAD_F64,
            r2_wad: self.r2 * WAD_F64,
            max_input_raw: self.max_input_raw,
        }
    }

    /// Converts this curve into a depth-only [`MooseLaneDepth`] compatible with
    /// `carlo_core::taker::size_taker_swap` and `moose_modeled_output_human`.
    pub fn to_moose_lane_depth(&self, best_r0: f64) -> Option<MooseLaneDepth> {
        let raw = self.to_moose_curve_raw();
        extract_depth_lane_with_offset(&raw, self.input_decimals, best_r0 * WAD_F64)
    }
}

/// Directed fillable volume / reserve capacity summary for a pool.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct PoolCapacity {
    pub max_input_raw: u128,
    pub max_input_human: f64,
    pub max_output_raw: u128,
    pub max_output_human: f64,
    /// Effective local input virtual reserve (human units) at the current state.
    pub virtual_reserve_in: f64,
    /// Effective local output virtual reserve (human units) at the current state.
    pub virtual_reserve_out: f64,
    /// Spot marginal rate `r0` (net of fees and overrides).
    pub spot_rate: f64,
}

/// Block context accompanying log, storage, and RPC state transitions.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockContext {
    pub block_number: u64,
    pub proposal_key: Option<ProposalKey>,
    pub timestamp: u64,
    pub base_fee_wei: u128,
}

/// Single EVM storage slot write routed to subscribed pools.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageUpdate {
    pub address: [u8; 20],
    pub slot: [u8; 32],
    pub value: [u8; 32],
    pub tx_index: Option<u32>,
}

/// Declarative `eth_call` specification returned by [`VenuePool::rpc_poll_specs`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RpcCallSpec {
    /// Pool-local caller tag returned verbatim alongside the raw ABI return bytes.
    pub tag: u32,
    pub to: [u8; 20],
    pub calldata: Vec<u8>,
}

/// Decoded coarse event tag emitted by a pool after applying a log or storage delta.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum PoolEventTag {
    Swap,
    Sync,
    Mint,
    Burn,
    LiquidityChange,
    OrderBookUpdate,
    PriceUpdate,
    RiskUpdate,
    StorageChange,
    Custom(u32),
}

/// Outcome of applying one `ChainLog` or `StorageUpdate` to a [`VenuePool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VenueDeltaOutcome {
    /// Event was not relevant to this pool or did not mutate pool state.
    Ignored,
    /// Event mutated pool state deterministically in memory (zero RPC needed).
    Updated { event_tag: Option<PoolEventTag> },
    /// Event indicates state that cannot be reconstructed incrementally (e.g., unknown tick
    /// initialization, dynamic fee/hook change, or structural migration); schedule an RPC poll.
    NeedsRpcRefresh(&'static str),
}

/// Core pluggable trait for any onchain DEX / AMM / orderbook / custom venue modeled inside
/// [`crate::VenueStore`].
///
/// Implementors must be deterministic, `Send + Sync + 'static`, and cloneable via [`Self::clone_box`]
/// so [`crate::VenueStore`] can maintain Copy-on-Write per-proposal state across speculative forks
/// and roll back cleanly in O(1) on `ProposalRejected`.
pub trait VenuePool: Send + Sync + 'static {
    fn metadata(&self) -> &PoolMetadata;

    /// Returns `true` once the pool holds initialized, quotable state.
    fn is_ready(&self) -> bool;

    /// Block number of the most recent state update applied to this pool.
    fn last_updated_block(&self) -> u64;

    /// Deep-clones this pool instance on Copy-on-Write proposal mutation.
    fn clone_box(&self) -> Box<dyn VenuePool>;

    /// Returns a branch-neutral, uninitialized clone of this pool preserving its static metadata,
    /// subscriptions, and immutable configuration while clearing all dynamic branch state so that
    /// `!blank.has_branch_state() && !blank.is_ready() && blank.last_updated_block() == 0`.
    ///
    /// Used by [`crate::VenueStore::register_and_hydrate_pool`] (or manual two-step hydration) so
    /// off-thread hydrators only need to construct and pass a single hydrated `Box<dyn VenuePool>`.
    /// All built-in venue models implement this method; custom models return `None` by default.
    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        None
    }

    /// Downcast escape hatch for strategies that want concrete venue internals (e.g., tick maps
    /// or orderbook depth levels).
    fn as_any(&self) -> &dyn Any;

    /// Exact-input swap simulation for `req`.
    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote>;

    /// Returns spot marginal rate (`r0`), first-order (`r1`) and second-order (`r2`) volume-rate
    /// derivatives, and fillable capacity for `(token_in -> token_out)`.
    ///
    /// Built-in pools override this with closed-form analytical calculus; custom pools that only
    /// implement [`Self::quote`] automatically inherit a 3-point numerical derivative fallback.
    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        numerical_curve_from_quote(self, token_in, token_out, ctx)
    }

    /// Returns fillable input/output capacity and local virtual reserves for `(token_in -> token_out)`.
    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity>;

    /// Applies one EVM event log incrementally to in-memory pool state (zero RPC).
    fn apply_log(&mut self, _log: &ChainLog, _block: &BlockContext) -> VenueDeltaOutcome {
        VenueDeltaOutcome::Ignored
    }

    /// Applies one EVM storage slot write incrementally to in-memory pool state (zero RPC).
    fn apply_storage_update(
        &mut self,
        _update: &StorageUpdate,
        _block: &BlockContext,
    ) -> VenueDeltaOutcome {
        VenueDeltaOutcome::Ignored
    }

    /// Declares the `eth_call`s required to poll or recover this pool's state over RPC.
    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        Vec::new()
    }

    /// Applies raw ABI responses corresponding to [`Self::rpc_poll_specs`] (keyed by `tag`).
    /// Returns `Ok(true)` if pool state changed.
    fn apply_rpc_responses(
        &mut self,
        _responses: &[(u32, Vec<u8>)],
        _block: &BlockContext,
    ) -> Result<bool> {
        Ok(false)
    }

    /// Returns `true` if a log with decoded `event_tag` conveys complete authoritative pool state
    /// (e.g., a Uniswap V2 `Sync` setting full reserves) and therefore clears post-gap staleness
    /// without requiring an `eth_call` refresh. Incremental delta events (e.g., `Swap`, `Mint`,
    /// `Burn`) return `false` so stale pools remain non-quotable until refreshed.
    fn is_authoritative_log_event(&self, event_tag: Option<PoolEventTag>) -> bool {
        matches!(event_tag, Some(PoolEventTag::Sync))
    }

    /// Returns `true` if the `responses` batch just applied via [`Self::apply_rpc_responses`]
    /// refreshed complete, authoritative pricing/liquidity state sufficient to clear post-gap
    /// staleness (e.g., full reserves or complete orderbook depth — NOT static metadata or partial
    /// reads that leave unobserved liquidity/tick state behind).
    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready() && !responses.is_empty()
    }

    /// Returns `true` if this pool declares RPC calls capable of clearing post-gap or
    /// uninitialized staleness via `apply_rpc_responses` (as opposed to snapshot-only models such
    /// as `ConcentratedLiquidityPool`, `KuruV2Pool`, `MetricPool`, `OrderBookPool`, and event-book
    /// `CrystalPool`, which require an out-of-band `VenueStore::update_pool_snapshot`).
    ///
    /// Built-in models override this without allocating; defaults to `!self.rpc_poll_specs().is_empty()`.
    fn supports_authoritative_rpc_recovery(&self) -> bool {
        !self.rpc_poll_specs().is_empty()
    }

    /// Returns `true` if this pool holds branch-specific onchain state that must not be copied
    /// across unrelated cached proposals during [`crate::VenueStore::register_pool`].
    ///
    /// Defaults to `self.is_ready() || self.last_updated_block() != 0`. Models whose builders can
    /// populate branch-dependent state before `is_ready()` becomes `true` (such as
    /// `ConcentratedLiquidityPool` tick maps) override this to return `true`.
    fn has_branch_state(&self) -> bool {
        self.is_ready() || self.last_updated_block() != 0
    }
}

/// Numerical 3-point curve derivative fallback for custom pools that only implement `quote()` and
/// `capacity()`.
pub fn numerical_curve_from_quote<P: VenuePool + ?Sized>(
    pool: &P,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
) -> Result<PoolCurve> {
    if !pool.is_ready() {
        bail!("pool '{}' is not initialized", pool.metadata().label);
    }
    let meta = pool.metadata();
    let dec_in = meta
        .token_decimals(token_in)
        .ok_or_else(|| anyhow::anyhow!("unknown token_in for pool '{}'", meta.label))?;
    let dec_out = meta
        .token_decimals(token_out)
        .ok_or_else(|| anyhow::anyhow!("unknown token_out for pool '{}'", meta.label))?;
    let cap = pool.capacity(token_in, token_out, ctx)?;
    if cap.max_input_raw == 0 {
        return Ok(PoolCurve {
            r0: 0.0,
            r1: 0.0,
            r2: 0.0,
            max_input_raw: 0,
            max_input_human: 0.0,
            max_output_raw: cap.max_output_raw,
            input_decimals: dec_in,
            output_decimals: dec_out,
            gas_base: 100_000,
            gas_per_step: 0,
        });
    }

    let in_scale = pow10_f64(dec_in);
    let out_scale = pow10_f64(dec_out);
    // Probe at h, 2h, 3h where h is ~0.05% of capacity (at least 1000 raw atoms when possible).
    let step_raw = (cap.max_input_raw / 2_000).max(1_000).min(cap.max_input_raw / 4).max(1);
    let eval_avg_rate = |x_raw: u128| -> Result<(f64, f64, u64)> {
        let q = pool.quote(&QuoteRequest::new(token_in, token_out, x_raw, *ctx))?;
        let x_h = (q.consumed_in_raw as f64) / in_scale;
        let y_h = (q.amount_out_raw as f64) / out_scale;
        if x_h <= 0.0 {
            bail!("zero consumed input while sampling curve");
        }
        Ok((x_h, y_h / x_h, q.gas_estimate))
    };

    let (x1, a1, g1) = eval_avg_rate(step_raw)?;
    let (x2, a2, _) = eval_avg_rate(step_raw.saturating_mul(2).min(cap.max_input_raw))?;
    let (x3, a3, _) = eval_avg_rate(step_raw.saturating_mul(3).min(cap.max_input_raw))?;

    // Average rate is A(x) = y(x)/x ≈ r0 + (r1/2)*x + (r2/6)*x^2.
    // Fit exact quadratic through (x1, a1), (x2, a2), (x3, a3) when x1 < x2 < x3.
    let (r0, r1, r2) = if x2 > x1 && x3 > x2 {
        let d12 = (a2 - a1) / (x2 - x1);
        let d23 = (a3 - a2) / (x3 - x2);
        let c2 = (d23 - d12) / (x3 - x1); // = r2 / 6
        let c1 = d12 - c2 * (x1 + x2); // = r1 / 2
        let c0 = a1 - c1 * x1 - c2 * x1 * x1; // = r0
        (c0.max(0.0), 2.0 * c1, 6.0 * c2)
    } else {
        (a1.max(0.0), 0.0, 0.0)
    };

    Ok(PoolCurve {
        r0,
        r1,
        r2,
        max_input_raw: cap.max_input_raw,
        max_input_human: cap.max_input_human,
        max_output_raw: cap.max_output_raw,
        input_decimals: dec_in,
        output_decimals: dec_out,
        gas_base: g1,
        gas_per_step: 0,
    })
}
