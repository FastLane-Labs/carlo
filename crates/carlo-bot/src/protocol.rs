//! Strongly-typed Event / Action / Command protocol connecting async I/O edges, the
//! single-threaded deterministic [`crate::core::EngineCore`], and pluggable [`crate::strategy::Strategy`]s.

use crate::leader::LeaderBlockInfo;
use crate::moose::MooseDepthSnapshot;
use crate::planning::PricePlan;
use crate::signals::SignalDelta;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainTxInclusion};
use carlo_core::execution::{SenderTier, TxFeeQuote, TxKind, TxRouteIntent};
pub use carlo_core::execution::{TxFailureKind, TxSubmitOutcome};
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::sender_pool::{SenderAccountSnapshot, SenderAssignment};
use carlo_core::signer::AccessListEntry;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::TakerFireDecision;
use carlo_core::xstock::XStockTokenSchedule;
use carlo_venues::{PoolKey, PoolPollRequest};
use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

/// Heap-boxed `Send` future alias used only by async edge adapters (zero proc-macro deps; NEVER
/// used on the synchronous deterministic Core hot path).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Compact in-place anchor refresh emitted by Moose `POST /v1/depth/stream` (`kind: "anchor"`)
/// when a pair's block advances without changing its route curves (`material_id`), refreshing the
/// signed `DirectPlan`'s `quoteId`, `deadline`, `blockNumber`, `blockHash`, and 97-byte signature.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MooseDepthAnchorUpdate {
    pub pair: ([u8; 20], [u8; 20]),
    /// Chain epoch fence (`0` for push-stream updates bound to Core's current epoch on arrival).
    pub epoch: u64,
    pub material_id: [u8; 32],
    pub quote_id: [u8; 32],
    pub deadline: u64,
    pub block_number: u64,
    pub block_hash: [u8; 32],
    pub head_time_unix_ms: u64,
    pub plan_signature: [u8; 97],
}

/// Completed `eth_call` response batch for one pool inside [`carlo_venues::VenueStore`].
#[derive(Clone, Debug)]
pub struct VenueRpcUpdate {
    pub pool_key: PoolKey,
    pub block_number: u64,
    pub block_timestamp: u64,
    pub proposal_key: Option<ProposalKey>,
    pub responses: Vec<(u32, Vec<u8>)>,
}

/// Completed `eth_call` response wave for multiple pools pinned to one block inside
/// [`carlo_venues::VenueStore`], enabling parallel pool decoding in one Copy-on-Write commit.
#[derive(Clone, Debug)]
pub struct VenueRpcBatchUpdate {
    pub block_number: u64,
    pub block_timestamp: u64,
    pub proposal_key: Option<ProposalKey>,
    pub updates: Vec<carlo_venues::VenueRpcPoolUpdate>,
}

/// Whether an onchain lending exposure provider was disabled in configuration, enabled without an
/// onchain registry address on the queried snapshot, or queried onchain successfully.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProviderReadStatus {
    /// Provider (or onchain borrows mode) is disabled in configuration.
    Disabled,
    /// Provider is enabled in configuration, but its onchain registry address is unset (`0x0`) on
    /// the queried pool snapshot.
    Unconfigured,
    /// Provider was queried onchain at `block_number` and succeeded (zero balances are omitted
    /// from the returned `debts` / `collaterals` maps).
    Loaded,
}

/// Compact per-provider coverage summary accompanying [`Event::LendingExposuresLoaded`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LendingExposureCoverage {
    pub neverland: ProviderReadStatus,
    pub euler: ProviderReadStatus,
}

impl LendingExposureCoverage {
    #[inline]
    pub const fn all_disabled() -> Self {
        Self {
            neverland: ProviderReadStatus::Disabled,
            euler: ProviderReadStatus::Disabled,
        }
    }
}

/// Inputs fed into [`crate::core::EngineCore::step`] from chain feeds, market-data / signal
/// producers, the parallel `TxBroadcaster` pool, background async workers, timers, or custom
/// downstream adapters.
pub enum Event {
    /// Chain event from execution-events or HTTP RPC polling.
    Chain {
        event: ChainEvent,
        from_fallback: bool,
    },
    /// Completed off-loop `getPoolData(0, 20)` recovery resnapshot (fence-verified via `epoch`).
    ResnapshotLoaded {
        epoch: u64,
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
        from_fallback: bool,
        refresh_senders: bool,
        allow_lower_height: bool,
    },
    /// Off-loop recovery resnapshot failed; Core clears its busy guard and retries on next tick.
    ResnapshotFailed { epoch: u64, reason: String },
    /// Signals updated directly in-place on `WorldState.signals` (e.g. inline Monte `SignalGraph`).
    SignalsUpdated { generation: u64, dirty_count: usize },
    /// Signal delta pushed from an out-of-process / async feed (e.g. Monte NATS subscriber).
    SignalDelta(SignalDelta),
    /// FastLane validator schedule refreshed by background poller.
    LeaderScheduleUpdated {
        entries: Vec<LeaderBlockInfo>,
        fetched_at: Instant,
    },
    /// Parallel `TxBroadcaster` finished signing and broadcasting a transaction, carrying the true
    /// pre-send `sent_at` timestamp captured immediately before the RPC/relay call and
    /// `returned_at` captured immediately after the transport call completes.
    TxBroadcast {
        dispatch_id: u64,
        client_tag: u64,
        sender: [u8; 20],
        nonce: u64,
        tx_hash: [u8; 32],
        sent_at: Instant,
        returned_at: Instant,
        effective_fee_cap: u128,
        effective_tip_cap: u128,
    },
    /// Parallel `TxBroadcaster` aborted a tx before send (epoch bumped / cancelled / claim lost) or
    /// RPC/relay send failed.
    TxBroadcastFailed {
        dispatch_id: u64,
        client_tag: u64,
        sender: [u8; 20],
        nonce: u64,
        aborted_by_epoch: bool,
        /// Typed delivery classification separating pre-send failures (`NotSent`), definitive
        /// node rejections (`Rejected`), mempool duplicates (`AlreadyKnown`), and uncertain
        /// deliveries (`DeliveryUnknown`) where the tx may still land onchain.
        failure_kind: TxFailureKind,
        error: String,
        fee_cap: u128,
        tip_cap: u128,
        /// Locally computed tx hash & send/return timestamps if signing succeeded before failure
        /// (needed so `AlreadyKnown` and `DeliveryUnknown` preserve hash & pending publication!).
        tx_hash: Option<[u8; 32]>,
        sent_at: Option<Instant>,
        returned_at: Option<Instant>,
    },
    /// RPC receipt fallback resolved (or timed out) for an overdue pending transaction.
    RpcReceiptResolved {
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
        inclusion: Option<ChainTxInclusion>,
        timed_out: bool,
    },
    /// Background RPC sender balance/nonce snapshots returned.
    SendersPolled {
        snapshots: Vec<(SenderAccountSnapshot, Option<u64>)>,
    },
    /// Background Lane 2 (`pushRiskParams`) payload ready (after optional Neverland/Euler RPC).
    RiskPayloadReady {
        epoch: u64,
        registry_generation: u32,
        risk_sequence: u32,
        payload: Vec<u8>,
        shorts_rev: Option<u64>,
        clears_capital_refresh: bool,
    },
    /// Background Lane 2 build failed.
    RiskBuildFailed { epoch: u64, error: String },
    /// Authoritative Backed xStock multiplier schedules seeded during recovery resnapshot.
    XStockSchedulesSeeded {
        epoch: u64,
        schedules: Vec<([u8; 20], XStockTokenSchedule)>,
    },
    /// Pinned Neverland/Euler lending exposures loaded off-loop for custom risk encoders.
    ///
    /// Zero balances are omitted from `debts` and `collaterals`; inspect `coverage` alongside
    /// `epoch`, `registry_generation`, and `block_number` to distinguish successfully queried zero
    /// balances ([`ProviderReadStatus::Loaded`]) from disabled ([`ProviderReadStatus::Disabled`])
    /// or unconfigured ([`ProviderReadStatus::Unconfigured`]) providers. Failed RPC reads are
    /// reported explicitly via [`Event::LendingExposuresFailed`].
    LendingExposuresLoaded {
        epoch: u64,
        registry_generation: u32,
        block_number: u64,
        coverage: LendingExposureCoverage,
        debts: HashMap<[u8; 20], f64>,
        collaterals: HashMap<[u8; 20], f64>,
    },
    /// Pinned Neverland/Euler lending exposure refresh failed off-loop.
    LendingExposuresFailed { epoch: u64, error: String },
    /// Background capital management (Neverland/Euler lending or custom CEX hedger) cycle finished.
    CapitalCycleDone {
        module: &'static str,
        actions_executed: usize,
        trigger_risk_republish: bool,
        ok: bool,
    },
    /// Background durable `gasRefiller` cycle finished.
    RefillCycleDone { ok: bool },
    /// Background Moose depth profile refreshed for a configured pair (`epoch == 0` for live
    /// `POST /v1/depth/stream` updates bound to Core's current chain epoch on arrival).
    MooseDepthUpdated {
        pair: ([u8; 20], [u8; 20]),
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    },
    /// Live Moose depth stream `kind: "anchor"` update refreshing block number, expiry, and signed
    /// `DirectPlan` credentials in place without cloning route vectors or firing a redundant full
    /// strategy pass (boxed to keep `size_of::<Event>()` compact).
    MooseDepthAnchorUpdated(Box<MooseDepthAnchorUpdate>),
    /// Live Moose depth stream `kind: "unavailable"` withdrawal removing one direction immediately.
    MooseDepthUnavailable { pair: ([u8; 20], [u8; 20]) },
    /// Live Moose depth stream `kind: "reset"` or disconnect clearing all cached depth fail-closed.
    MooseDepthReset,
    /// Background onchain shadow swap probes finished (clears in-flight guard).
    ShadowProbesDone,
    /// Background `eth_call` poll response batch for one pool in `WorldState.venues` (boxed to keep
    /// `size_of::<Event>()` unchanged).
    VenueRpcUpdated(Box<VenueRpcUpdate>),
    /// Background `eth_call` poll response wave for multiple pools pinned to one block so Core
    /// decodes all pools concurrently via `VenueStore::apply_rpc_responses_batch` in a single
    /// Copy-on-Write snapshot commit (boxed to keep `size_of::<Event>()` unchanged).
    VenueRpcBatchUpdated(Box<VenueRpcBatchUpdate>),
    /// Background venue RPC poll batch finished (clears in-flight guard even if calls failed).
    VenuePollDone,
    /// Periodic / strategy-requested timer wakeup.
    TimerTick,
    /// Irreversible graceful Maker shutdown barrier: halts all new trading/publication actions,
    /// bumps `TxBroadcaster`'s epoch to abort pre-signed queued txs, and pauses background
    /// maintenance while onchain disable confirmation runs.
    BeginMakerShutdown,
    /// Internal zero-payload wakeup used by direct lock-free inline rings to wake a sleeping Core
    /// thread without invoking `Strategy::on_event`.
    Wake,
    /// Arbitrary downstream custom event (custom DEX books, CEX fills, operator messages, etc.).
    Custom(Box<dyn Any + Send>),
}

/// High-level trading & operational intents emitted synchronously by [`crate::strategy::Strategy`].
///
/// [`crate::core::EngineCore`] validates every `Action` against canonical state, shadow-mode
/// safety gates, and atomic sequence/EOA allocation before translating it into [`Command`]s.
pub enum Action {
    /// Submit a Maker Lane 1 (`pushPrices`) update.
    PushPrices(MakerPriceAction),
    /// Submit a Maker Lane 2 (`pushRiskParams`) update with an already-encoded wire payload.
    PushRisk(RiskAction),
    /// Submit a Maker Lane 4 (`pushWrapperParams`) update with an already-encoded wire payload.
    PushWrappers(WrapperAction),
    /// Submit an updater-authenticated `syncMultipliers(tokens, expectedMultipliers)` transaction
    /// carrying the backend's expected live multiplier for each rebasing xStock.
    SyncXStocks {
        updates: Vec<([u8; 20], u128)>,
        fee: TxFeeQuote,
        gas_limit: u64,
    },
    /// Submit one Taker swap (standalone `executeTaker` or bundled `executeTakerWithPrices`).
    ExecuteTaker(Box<TakerAction>),
    /// Submit a parallel batch of Taker swaps (distinct EOAs allocated synchronously by Core;
    /// signed and released concurrently across `TxBroadcaster` worker threads).
    ExecuteTakerBatch(Vec<TakerAction>),
    /// Submit an arbitrary custom contract transaction using Carlo's `SenderPool`, parallel
    /// `TxBroadcaster`, and receipt reconciliation (for bespoke searchers/hedgers/relays).
    RawTx(RawTxAction),
    /// Sign two same-nonce alternatives (`primary` and `fallback`) on ONE shared `(sender, nonce)`
    /// gated by an atomic mutual-exclusion claim token so at most ONE broadcasts at `send_at`.
    /// Ideal for pre-signing a preferred combined payload alongside a guaranteed standalone
    /// fallback without holding two EOAs.
    SubmitExclusivePair {
        primary: Box<RawTxAction>,
        fallback: Box<RawTxAction>,
    },
    /// Cancel a previously dispatched `send_at`-held transaction without bumping the global chain
    /// epoch, selecting explicitly by [`CancelSelector::ByDispatchId`] or
    /// [`CancelSelector::ByClientTag`].
    CancelDispatch(CancelSelector),
    /// Ask the async maintenance worker to read Neverland/Euler lending exposures and build Lane 2.
    RequestLendingRiskBuild {
        token_prices_usd: Vec<Option<f64>>,
        risk_sequence: u32,
        shorts_rev: u64,
        clears_capital_refresh: bool,
    },
    /// Ask the async worker to read pinned Neverland/Euler lending exposures and return them via
    /// [`Event::LendingExposuresLoaded`] without encoding a static Lane 2 payload.
    RefreshLendingExposures,
    /// Synchronously register (if absent, via [`carlo_venues::VenuePool::clone_uninitialized`])
    /// and hydrate a venue pool in `WorldState.venues` pinned to `block`.
    ///
    /// Keeps `WorldState.venues` read-only inside `Strategy::on_event` while enabling runtime
    /// pool discovery and out-of-band snapshot recovery for snapshot-only models.
    RegisterAndHydrateVenuePool {
        pool: Box<dyn carlo_venues::VenuePool>,
        block: carlo_venues::BlockContext,
    },
    /// Synchronously unregister a venue pool from `WorldState.venues` (removing it from key,
    /// address, singleton, and pair indices and RPC polling without shifting existing `PoolIdx`s).
    UnregisterVenuePool(carlo_venues::PoolKey),
    /// Arbitrary downstream custom async effect routed to an optional custom `EffectHandler`.
    CustomEffect(Box<dyn Any + Send>),
}

/// Explicit target selector for [`Action::CancelDispatch`] (eliminates `dispatch_id` vs
/// `client_tag` collisions).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CancelSelector {
    /// Cancel the single in-flight dispatch with this exact `dispatch_id`.
    ByDispatchId(u64),
    /// Cancel all in-flight dispatches matching this non-zero caller `client_tag`.
    ByClientTag(u64),
}

/// Reusable buffer collecting synchronous [`Action`]s emitted during one `Strategy::on_event` call.
#[derive(Default)]
pub struct ActionBuf {
    actions: Vec<Action>,
}

impl ActionBuf {
    pub fn with_capacity(cap: usize) -> Self {
        Self {
            actions: Vec::with_capacity(cap),
        }
    }

    #[inline]
    pub fn push(&mut self, action: Action) {
        self.actions.push(action);
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.actions.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.actions.len()
    }

    #[inline]
    pub fn drain(&mut self) -> std::vec::Drain<'_, Action> {
        self.actions.drain(..)
    }

    #[inline]
    pub fn clear(&mut self) {
        self.actions.clear();
    }

    #[inline]
    pub fn as_slice(&self) -> &[Action] {
        &self.actions
    }
}

#[derive(Clone, Debug)]
pub struct MakerPriceAction {
    /// Skip only if this same-pass taker tag secured the identical price publication.
    pub fallback_for_bundle: Option<u64>,
    pub client_tag: u64,
    pub plan: PricePlan,
    pub lane_name: &'static str,
    pub reason_label: String,
    pub route: TxRouteIntent,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub gas_limit: u64,
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
    pub access_list: Vec<AccessListEntry>,
    pub send_at: Option<Instant>,
    pub sender_tier: SenderTier,
}

#[derive(Clone, Debug)]
pub struct RiskAction {
    pub risk_sequence: u32,
    pub registry_generation: u32,
    pub payload: Vec<u8>,
    pub gas_limit: u64,
    pub fee: TxFeeQuote,
    pub shorts_rev: Option<u64>,
    pub clears_capital_refresh: bool,
}

#[derive(Clone, Debug)]
pub struct WrapperAction {
    pub wrapper_sequence: u32,
    pub registry_generation: u32,
    pub payload: Vec<u8>,
    pub gas_limit: u64,
    pub fee: TxFeeQuote,
}

/// Complete alternative selected by the pricer when a price sequence is unavailable.
#[derive(Clone, Debug)]
pub struct UnbundledTakerQuote {
    pub decision: TakerFireDecision,
    pub gas_limit: u64,
    pub min_out: u128,
    pub valid_until_block: u64,
    pub bid_funded_by_contract: bool,
    pub sender_tier: SenderTier,
}
#[derive(Clone, Debug)]
pub struct TakerAction {
    pub client_tag: u64,
    pub pair_label: String,
    pub pair_key: ([u8; 20], [u8; 20]),
    pub tokens_touched: Vec<[u8; 20]>,
    pub amount_in_raw: u128,
    pub planned_min_amount_out_raw: u128,
    pub expected_gross_out_human: f64,
    pub expected_net_out_human: f64,
    pub protocol_fee_usd: f64,
    pub expected_surplus_usd: f64,
    pub decision: TakerFireDecision,
    pub outer_gas_limit: u64,
    pub unbundled: Option<UnbundledTakerQuote>,
    pub auction_options: carlo_core::execution::AuctionOptions,
    /// Optional inner gas forwarded to `takerContract` inside `executeTakerWithPrices` (`0` = all).
    pub taker_gas_limit: u64,
    pub access_list: Vec<AccessListEntry>,
    pub send_at: Option<Instant>,
    pub bid_funded_by_contract: bool,
    pub sender_tier: SenderTier,
    pub taker_calldata: Vec<u8>,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub min_pga_tip_wei: u128,
    pub bundled_price_plan: Option<PricePlan>,
    pub requires_bundled_prices: bool,
}

#[derive(Clone, Debug)]
pub struct RawTxAction {
    pub client_tag: u64,
    pub label: &'static str,
    pub to: [u8; 20],
    pub calldata: Vec<u8>,
    pub value_wei: u128,
    pub gas_limit: u64,
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
    pub route: TxRouteIntent,
    pub access_list: Vec<AccessListEntry>,
    pub target_block: u64,
    pub send_at: Option<Instant>,
    pub sender_tier: SenderTier,
    /// Optional caller-owned cancellation flag checked by `TxBroadcaster` before broadcast.
    pub cancel: Option<Arc<AtomicBool>>,
}

/// Pre-assigned, ready-to-sign transaction dispatched from [`crate::core::EngineCore`] to the
/// parallel `TxBroadcaster` worker pool.
#[derive(Clone, Debug)]
pub struct TxDispatch {
    pub dispatch_id: u64,
    pub client_tag: u64,
    pub epoch: u64,
    pub kind: TxKind,
    pub label: Cow<'static, str>,
    pub assignment: SenderAssignment,
    pub chain_id: u64,
    pub to: [u8; 20],
    pub calldata: Vec<u8>,
    pub value_wei: u128,
    pub gas_limit: u64,
    pub route: TxRouteIntent,
    pub access_list: Vec<AccessListEntry>,
    pub head_block: u64,
    pub target_block: u64,
    pub send_at: Option<Instant>,
    /// Optional per-dispatch cancellation flag (aborts before broadcast without bumping epoch).
    pub cancel: Option<Arc<AtomicBool>>,
    /// Optional shared mutual-exclusion claim (`compare_exchange(false, true)` right before send)
    /// ensuring at most one pre-signed alternative in a pair broadcasts on the shared nonce.
    pub exclusive_claim: Option<Arc<AtomicBool>>,
}

/// Signed transaction envelope handed to a pluggable `TxTransport` (default RPC or custom relay).
#[derive(Clone, Debug)]
pub struct SignedTxEnvelope {
    pub dispatch_id: u64,
    pub client_tag: u64,
    pub kind: TxKind,
    pub label: Cow<'static, str>,
    pub sender: [u8; 20],
    pub nonce: u64,
    pub tx_hash: [u8; 32],
    pub raw_tx: Vec<u8>,
    pub target_block: u64,
    pub effective_fee_cap: u128,
    pub effective_tip_cap: u128,
    pub is_fastlane: bool,
}

/// Concrete side-effect commands emitted by [`crate::core::EngineCore::step`] to async/parallel
/// I/O edges (and inspected directly during deterministic [`crate::replay::ReplayRunner`] runs!).
pub enum Command {
    /// Sign and broadcast one transaction on a `TxBroadcaster` worker thread.
    SubmitTx(Box<TxDispatch>),
    /// Sign and broadcast a multi-leg batch concurrently across `TxBroadcaster` worker threads.
    SubmitBatch(Vec<TxDispatch>),
    /// Immediately publish a new monotonic epoch so any spin-waiting `TxBroadcaster` workers abort
    /// stale pre-signed transactions before network release.
    BumpEpoch(u64),
    /// Fetch an atomic pinned `getPoolData(0, 20)` snapshot off-loop.
    Resnapshot {
        epoch: u64,
        target_head: Option<ChainBlockHead>,
        from_fallback: bool,
        refresh_senders: bool,
        allow_lower_height: bool,
        reason: &'static str,
    },
    /// Poll RPC nonce/balance snapshots for specific updater EOAs.
    PollSenders {
        targets: Vec<([u8; 20], Option<u64>)>,
        block_number: u64,
    },
    /// Poll RPC receipt for an overdue pending transaction.
    CheckReceipt {
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
        timed_out: bool,
    },
    /// Read Neverland/Euler lending exposures and build Lane 2 (`pushRiskParams`) off-loop.
    BuildRiskPayload {
        epoch: u64,
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
        risk_sequence: u32,
        shorts_rev: u64,
        clears_capital_refresh: bool,
        token_prices_usd: Vec<Option<f64>>,
        offchain_shorts: Vec<(usize, f64)>,
    },
    /// Read pinned Neverland/Euler lending exposures off-loop for custom risk strategies.
    RefreshLendingExposures {
        epoch: u64,
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
    },
    /// Execute one capital management cycle (Neverland/Euler lending or custom CEX hedger) off-loop.
    RunCapitalCycle {
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
        token_prices_usd: Vec<Option<f64>>,
        protective_only: bool,
    },
    /// Execute one durable `gasRefiller` EOA refill / native reserve maintenance cycle off-loop.
    RunRefillCycle {
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
    },
    /// Execute onchain shadow swap probes (`PropAMM.shadowSimulateSwap`) off-loop.
    RunShadowProbes {
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
    },
    /// Poll declarative `eth_call` specifications for pools inside `WorldState.venues`.
    PollVenues {
        block_number: u64,
        block_timestamp: u64,
        block_hash: [u8; 32],
        block_tag: String,
        proposal_key: Option<ProposalKey>,
        requests: Vec<PoolPollRequest>,
    },
    /// Custom downstream async effect handled by an optional `EffectHandler`.
    Custom(Box<dyn Any + Send>),
}
