//! Deterministic, Copy-on-Write, reorg-proof venue state modeling (`carlo-venues`).
//!
//! Provides an ultra-low-latency, modular in-memory venue registry and execution-curve engine:
//! - **Fork-safe Copy-on-Write DAG ([`VenueStore`]):** Tracks speculative proposals in lockstep
//!   with `ProposalTree`, cloning only pools touched by a block's logs or storage writes and
//!   restoring cached ancestors via an O(1) `Arc` swap on `ProposalRejected`.
//! - **Concurrent snapshot readers ([`VenueSnapshotReader`]):** Serves coherent immutable
//!   [`VenueBranchSnapshot`]s to async workers, signal threads, or telemetry tasks with lock-free
//!   atomic generation checks and zero locks held during quoting or curve calculations.
//! - **Dual update model:** Supports both zero-RPC event/storage deltas (`apply_block`,
//!   `apply_storage_update`) and declarative `eth_call` RPC polling (`rpc_poll_specs` /
//!   `apply_rpc_responses`), configurable per pool via [`UpdateMode`].
//! - **Quotes, derivatives & Moose depth bridge:** Every [`VenuePool`] exposes exact `quote()`,
//!   spot rate + 1st/2nd-order volume-rate derivatives (`r0`, `r1`, `r2` via [`PoolCurve`]),
//!   fillable [`PoolCapacity`], and direct conversion to `carlo_core::taker::MooseCurveRaw` and
//!   `MooseLaneDepth`.
//! - **Configurable quote overrides ([`QuoteOverrideRule`], [`QuoteModifier`]):** Apply route-,
//!   caller-, flag-, or pool-specific fee upcharges, multipliers, caps, or gas adjustments
//!   consistently across quotes, curves, and capacities.
//! - **Opt-in trigger & callback engine ([`HookConfig`], [`TriggerCondition`]):** Per-pool indexed
//!   hooks firing on specific events, absolute rate thresholds, crossings, rate deltas, capacity
//!   drops, or custom predicates — with zero overhead when unused.

pub mod hooks;
pub mod math;
pub mod models;
pub mod overrides;
pub mod store;
pub mod types;

pub use hooks::{
    CrossDirection, HookCallback, HookConfig, HookId, PoolTransition, TriggerCause,
    TriggerCondition, VenueTriggerEvent,
};
pub use math::U256;
pub use models::{
    BalancerV3Kind, BalancerV3Pool, CRYSTAL_FEE_SCALE, ConcentratedLiquidityPool,
    ConstantProductV2Pool, CryptoSwapPool, CrystalEventBookConfig, CrystalPool,
    Erc4626EndpointWrapper, GyroEclpParams, HANJI_FEE_SCALE,
    HANJI_MAX_BUY_PRICE, HanjiLevel, HanjiPool, KURU_FEE_DENOM, KuruFeeState, KuruMarketParams,
    KuruOrder, KuruPassiveBand, KuruV2Pool, LfjPoePool, LfjPoeTranche, MAX_SIGNED_DELTA_RAW,
    MAX_UINT96_RAW, MetricBin, MetricImmutables, MetricPool, MetricVersion, NadFunCurveState,
    NadFunV2Pool, NativeLstCallKind, NativeLstMintPool, OrderBookPool, PendleMarketPool,
    PendleMarketState, PoolStateDecoder, PropAmmVenuePool, SampledCurveLadder, StableSwapPool,
    V4ConversionPool, WeightedPool, WoofiPool, WoofiTokenState,
};
pub use overrides::{
    ContextMatcher, OverridePipeline, PoolMatcher, QuoteAdjustment, QuoteModifier,
    QuoteOverrideRule,
};
pub use store::{
    PoolPollRequest, ProposalViewUnavailable, RankedVenueQuote, VenueBlockApplyOutcome,
    VenueBranchSnapshot, VenueFinalizationOutcome, VenueQueryView, VenueRollbackOutcome,
    VenueRpcPoolUpdate, VenueSnapshotReader, VenueStore, VenueStoreConfig,
};
pub use types::{
    BlockContext, ExecutionRoute, PoolCapacity, PoolCurve, PoolEventTag, PoolIdx, PoolKey,
    PoolMetadata, QuoteContext, QuoteRequest, RpcCallSpec, StorageUpdate, TokenInfo, UpdateMode,
    VenueDeltaOutcome, VenueKind, VenuePool, VenueQuote, numerical_curve_from_quote,
};
