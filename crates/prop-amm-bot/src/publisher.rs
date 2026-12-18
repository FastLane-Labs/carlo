//! Main PropAMM publisher service:
//! - Reads PropAMM Page 0 state atomically in ONE pinned `getPoolData(0, 20)` RPC call
//! - Consumes scoped, sequence-ordered valuations & offchain shorts from Monte
//! - Propagates missing-mark dependencies across shared categories & nonzero covariance (never fabricates $1!)
//! - Separates confirmed canonical onchain state from pending txs (verified via `MakerPageUpdated` logs)
//! - Bounds price payloads with `validUntilBlock` and monotonic `riskSequence` / `wrapperSequence`
//! - Remaps risk/wrapper/covariance policies cleanly across token/category retirement compaction
//! - Converts multi-token onchain borrows & Monte shorts into category anchor units (failing closed on RPC/stale errors)
//! - Runs write-ahead durable EOA refills and xStock multiplier syncs in non-blocking background workers

use crate::chain_feed::{ChainFeed, ChainFeedContext, NatsExecEventsFeed, RpcPollingChainFeed};
use crate::leader::FastLaneLeaderClient;
use crate::modules::{
    BotModules, CapitalCycleContext, CapitalManagementModule, MetricsPublisherModule, TakerContext,
    TakerModule, TakerPlanContext, TxExecutionContext, TxExecutionModule,
    spawn_metrics_http_server,
};
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::rpc::{BlockHead, RpcClient, TxReceipt};
use crate::state::{MarketRateStore, OffchainShortStore, ValuationStore};
use anyhow::{Context, Result, anyhow, bail};
use prop_amm_core::cadence::{CadenceSnapshot, UpdateRoute};
use prop_amm_core::chain_feed::{
    ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainLog, ChainTxInclusion, PoolDeltaOutcome,
    apply_prop_amm_log,
};
use prop_amm_core::config::{BorrowsMode, BotConfig, CategoryConfig, ShadowMode, TokenConfig};
use prop_amm_core::gas_scaler::GasScaler;
use prop_amm_core::modules::{
    DefaultExecutionPricingModule, ExecutionPricingModule, MaintenancePricingContext,
    MaintenanceTxKind, MakerPricingContext, MakerTimingContext, SendTimingModule,
    SenderStatusMetric, TxExecutionRequest, TxKind, TxRouteIntent, TxSubmissionReceipt,
};
use prop_amm_core::refill::{PendingRefillTx, RefillInputs, RefillPlan, build_refill_plan, mon_to_wei};
use prop_amm_core::sender_pool::SenderPool;
use prop_amm_core::signer::{AccessListEntry, Eip1559Tx, LocalSigner, base_fee_cap};
use prop_amm_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use prop_amm_core::taker::TakerPayment;
use prop_amm_core::wire::{
    EXPOSURE_SCALE, RiskParamsInput, SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word, WrapperParamsInput,
    bps_to_u16_units, encode_execute_taker_call, encode_execute_taker_with_prices_call,
    encode_maintain_native_reserve_call, encode_price_usd, encode_refill_updaters_call,
    encode_single_bytes_call, encode_sync_multipliers_call, format_address, next_price_sequence,
    pack_prices_payload, pack_risk_params_payload, pack_wrapper_params_payload, parse_address,
    price_push_access_list_keys, sequence_advances,
};
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tracing::{error, info, warn};

const LANE_PRICES: u8 = 1;
const LANE_RISK: u8 = 2;
const LANE_WRAPPERS: u8 = 4;

#[derive(Clone, Debug)]
struct PendingPriceTx {
    reservation_id: u64,
    submitted: bool,
    tx_hash: [u8; 32],
    sequence: u16,
    registry_generation: u32,
    valid_until_block: u64,
    submitted_block: u64,
    sides_mask: u64,
    prices_usd: Vec<f64>,
}

#[derive(Clone, Debug)]
struct PendingLaneTx {
    tx_hash: [u8; 32],
    sequence: u32,
    registry_generation: u32,
    submitted_at: Instant,
}

#[derive(Clone, Debug, Default)]
struct LaneBackoff {
    consecutive_failures: u32,
    next_retry_at: Option<Instant>,
}

impl LaneBackoff {
    fn is_active(&self) -> bool {
        self.next_retry_at.is_some_and(|t| Instant::now() < t)
    }

    fn record_failure(&mut self, base_ms: u64, max_ms: u64) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let shift = (self.consecutive_failures.saturating_sub(1)).min(6);
        let delay_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);
        self.next_retry_at = Some(Instant::now() + Duration::from_millis(delay_ms));
    }

    fn reset(&mut self) {
        self.consecutive_failures = 0;
        self.next_retry_at = None;
    }
}

#[derive(Default)]
struct PublicationTracker {
    pending_prices: Vec<PendingPriceTx>,
    next_reservation_id: u64,
    pending_risk: Option<PendingLaneTx>,
    pending_wrapper: Option<PendingLaneTx>,
    last_seen_gen: u32,
    price_backoff: LaneBackoff,
    risk_backoff: LaneBackoff,
    wrapper_backoff: LaneBackoff,
}

impl PublicationTracker {
    fn is_backed_off(&self, lane: u8) -> bool {
        match lane {
            LANE_PRICES => self.price_backoff.is_active(),
            LANE_RISK => self.risk_backoff.is_active(),
            LANE_WRAPPERS => self.wrapper_backoff.is_active(),
            _ => false,
        }
    }

    fn record_failure(&mut self, lane: u8) {
        match lane {
            LANE_PRICES => self.price_backoff.record_failure(500, 10_000),
            LANE_RISK => self.risk_backoff.record_failure(1_000, 15_000),
            LANE_WRAPPERS => self.wrapper_backoff.record_failure(1_000, 15_000),
            _ => {}
        }
    }

    fn reset_backoff(&mut self, lane: u8) {
        match lane {
            LANE_PRICES => self.price_backoff.reset(),
            LANE_RISK => self.risk_backoff.reset(),
            LANE_WRAPPERS => self.wrapper_backoff.reset(),
            _ => {}
        }
    }

    fn reconcile_canonical(&mut self, snap: &DecodedPoolSnapshot, head_block: u64) {
        let reg_gen = snap.registry_generation;
        if reg_gen != self.last_seen_gen {
            self.last_seen_gen = reg_gen;
            self.price_backoff.reset();
            self.risk_backoff.reset();
            self.wrapper_backoff.reset();
        }
        let canon_price_seq = snap.price_sequence;
        self.pending_prices.retain(|p| {
            // Keep active pre-broadcast reservations alive until explicitly committed or cancelled
            // unless the registry generation rolled underneath them.
            if !p.submitted {
                return p.registry_generation == reg_gen;
            }
            p.registry_generation == reg_gen
                && p.valid_until_block >= head_block
                && sequence_advances(canon_price_seq, p.sequence)
        });

        if let Some(pr) = &self.pending_risk {
            if snap.risk_sequence >= pr.sequence && pr.registry_generation == reg_gen {
                self.risk_backoff.reset();
                self.pending_risk = None;
            } else if pr.registry_generation != reg_gen
                || pr.submitted_at.elapsed() > Duration::from_secs(12)
            {
                self.pending_risk = None;
            }
        }
        if let Some(pw) = &self.pending_wrapper {
            if snap.wrapper_sequence >= pw.sequence && pw.registry_generation == reg_gen {
                self.wrapper_backoff.reset();
                self.pending_wrapper = None;
            } else if pw.registry_generation != reg_gen
                || pw.submitted_at.elapsed() > Duration::from_secs(12)
            {
                self.pending_wrapper = None;
            }
        }
    }

    fn on_tx_inclusion_with_backoff(
        &mut self,
        lane: u8,
        tx_hash: [u8; 32],
        prop_amm: &[u8; 20],
        inc: &ChainTxInclusion,
        apply_backoff_on_fail: bool,
    ) -> bool {
        let applied = inc.status
            && !inc.has_fastlane_call_failed(prop_amm)
            && inc.has_maker_page_updated(prop_amm, lane);
        if applied {
            self.reset_backoff(lane);
        } else {
            if apply_backoff_on_fail {
                self.record_failure(lane);
            }
            match lane {
                LANE_PRICES => self.pending_prices.retain(|p| p.tx_hash != tx_hash),
                LANE_RISK => {
                    if self.pending_risk.as_ref().is_some_and(|p| p.tx_hash == tx_hash) {
                        self.pending_risk = None;
                    }
                }
                LANE_WRAPPERS
                    if self.pending_wrapper.as_ref().is_some_and(|p| p.tx_hash == tx_hash) => {
                        self.pending_wrapper = None;
                    }
                _ => {}
            }
        }
        applied
    }

    #[cfg(test)]
    fn on_tx_receipt_with_backoff(
        &mut self,
        lane: u8,
        tx_hash: [u8; 32],
        prop_amm: &[u8; 20],
        rcpt: &TxReceipt,
        apply_backoff_on_fail: bool,
    ) -> bool {
        let inc = rpc_receipt_to_inclusion(tx_hash, [0u8; 20], 0, rcpt);
        self.on_tx_inclusion_with_backoff(lane, tx_hash, prop_amm, &inc, apply_backoff_on_fail)
    }

    fn on_tx_timeout(&mut self, lane: u8, tx_hash: [u8; 32]) {
        match lane {
            LANE_PRICES => self.pending_prices.retain(|p| p.tx_hash != tx_hash),
            LANE_RISK => {
                if self.pending_risk.as_ref().is_some_and(|p| p.tx_hash == tx_hash) {
                    self.pending_risk = None;
                }
            }
            LANE_WRAPPERS
                if self.pending_wrapper.as_ref().is_some_and(|p| p.tx_hash == tx_hash) => {
                    self.pending_wrapper = None;
                }
            _ => {}
        }
    }

    /// Atomically reserves the next admissible price sequence BEFORE any async broadcast so
    /// concurrent Maker and price-bundled Taker submissions can never claim the same sequence.
    #[allow(clippy::too_many_arguments)]
    fn reserve_price_sequence(
        &mut self,
        canonical_seq: u16,
        registry_generation: u32,
        valid_until_block: u64,
        submitted_block: u64,
        sides_mask: u64,
        prices_usd: Vec<f64>,
    ) -> Option<(u64, u16)> {
        let seq = self.next_admissible_price_sequence(canonical_seq)?;
        self.next_reservation_id = self.next_reservation_id.wrapping_add(1).max(1);
        let res_id = self.next_reservation_id;
        self.pending_prices.push(PendingPriceTx {
            reservation_id: res_id,
            submitted: false,
            tx_hash: [0u8; 32],
            sequence: seq,
            registry_generation,
            valid_until_block,
            submitted_block,
            sides_mask,
            prices_usd,
        });
        Some((res_id, seq))
    }

    fn commit_price_reservation(&mut self, reservation_id: u64, tx_hash: [u8; 32]) {
        if let Some(entry) = self
            .pending_prices
            .iter_mut()
            .find(|p| p.reservation_id == reservation_id)
        {
            entry.submitted = true;
            entry.tx_hash = tx_hash;
        }
    }

    fn cancel_price_reservation(&mut self, reservation_id: u64) {
        self.pending_prices
            .retain(|p| p.reservation_id != reservation_id);
    }

    /// Computes the next admissible price sequence strictly inside the contract's `[1..=15]` forward
    /// acceptance window relative to the confirmed canonical onchain `price_sequence`.
    fn next_admissible_price_sequence(&self, canonical_seq: u16) -> Option<u16> {
        let highest = self
            .pending_prices
            .last()
            .map(|p| p.sequence)
            .unwrap_or(canonical_seq);
        let candidate = next_price_sequence(highest);
        // Never allow candidate to exceed the contract's forward acceptance window relative to canonical state!
        if sequence_advances(canonical_seq, candidate) {
            Some(candidate)
        } else {
            None
        }
    }

    /// Returns `(baseline_block, baseline_prices, baseline_sides_mask)` using the latest viable
    /// pending tx if one is still in-flight, or falling back immediately to confirmed canonical state.
    fn cadence_baseline(&self, snap: &DecodedPoolSnapshot) -> (Option<u64>, Option<Vec<f64>>, Option<u64>) {
        if let Some(last) = self.pending_prices.last()
            && last.registry_generation == snap.registry_generation && last.prices_usd.len() == snap.token_count {
                return (
                    Some(last.submitted_block),
                    Some(last.prices_usd.clone()),
                    Some(last.sides_mask),
                );
            }
        if snap.posted_block > 0 {
            let canon_prices: Option<Vec<f64>> = snap.tokens.iter().map(|t| t.price_usd).collect();
            return (Some(u64::from(snap.posted_block)), canon_prices, Some(snap.sides_mask));
        }
        (None, None, Some(snap.sides_mask))
    }
}

#[derive(Clone, Debug)]
pub struct PricePlan {
    pub packed_prices: Vec<u64>,
    pub prices_usd: Vec<f64>,
    pub token_active: Vec<bool>,
    pub effective_spreads_bps: Vec<f64>,
    pub sides_mask: u64,
}

#[derive(Clone, Debug, Default)]
struct VirtualShadowState {
    posted_block: Option<u64>,
    prices_usd: Option<Vec<f64>>,
    sides_mask: Option<u64>,
    price_sequence: u16,
    sim_price_pushes: u64,
    sim_taker_fills: u64,
    sim_gas_mon_spent: f64,
    sim_fastlane_bids_mon: f64,
    sim_taker_net_surplus_usd: f64,
}

#[derive(Clone, Debug)]
struct TakerPairMeta {
    key: ([u8; 20], [u8; 20]),
    label: String,
}

#[derive(Clone, Debug)]
struct InFlightTxMeta {
    sender: [u8; 20],
    nonce: u64,
    nonce_released: bool,
    publication_lane: Option<u8>,
    is_fastlane: bool,
    taker_pair: Option<TakerPairMeta>,
}

#[derive(Clone)]
struct SharedRuntime {
    cfg: BotConfig,
    shadow_mode: ShadowMode,
    rpc: RpcClient,
    leader: FastLaneLeaderClient,
    valuations: ValuationStore,
    shorts: OffchainShortStore,
    market_rates: MarketRateStore,
    taker: Arc<dyn TakerModule>,
    pricing: Arc<dyn ExecutionPricingModule>,
    timing: Arc<dyn SendTimingModule>,
    capital: Arc<dyn CapitalManagementModule>,
    executor: Arc<dyn TxExecutionModule>,
    metrics: Arc<dyn MetricsPublisherModule>,
    latest_head: Arc<RwLock<BlockHead>>,
    latest_snap: Arc<RwLock<DecodedPoolSnapshot>>,
    sender_pool: Option<Arc<Mutex<SenderPool>>>,
    gas_refiller_signer: Option<LocalSigner>,
    gas_scaler: Arc<Mutex<GasScaler>>,
    tracker: Arc<Mutex<PublicationTracker>>,
    in_flight_txs: Arc<Mutex<HashMap<[u8; 32], InFlightTxMeta>>>,
    /// True while a healthy external execution-events feed is supplying `ChainEvent::TxIncluded`
    /// confirmations; lets the RPC receipt watcher defer polling so zero redundant receipt RPCs run.
    exec_events_receipts_active: Arc<AtomicBool>,
    virtual_shadow: Arc<Mutex<VirtualShadowState>>,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    fastlane_auction: [u8; 20],
    accept_nats_valuations: bool,
    refill_busy: Arc<AtomicBool>,
    capital_busy: Arc<AtomicBool>,
    pending_capital_risk_refresh: Arc<AtomicBool>,
    xstock_busy: Arc<AtomicBool>,
    price_busy: Arc<AtomicBool>,
    risk_busy: Arc<AtomicBool>,
    wrapper_busy: Arc<AtomicBool>,
    calibrate_busy: Arc<AtomicBool>,
    taker_busy: Arc<AtomicBool>,
    taker_depth_busy: Arc<AtomicBool>,
    shadow_probe_busy: Arc<AtomicBool>,
    last_calibrated_gen: Arc<AtomicU32>,
    last_risk_calibrated_gen: Arc<AtomicU32>,
}

pub struct PublisherService {
    rt: SharedRuntime,
    chain_feed: Option<Box<dyn ChainFeed>>,
}

impl PublisherService {
    pub fn new(
        cfg: BotConfig,
        valuations: ValuationStore,
        shorts: OffchainShortStore,
    ) -> Result<Self> {
        Self::new_with_options(cfg, valuations, shorts, true, None)
    }

    pub fn new_with_nats_options(
        cfg: BotConfig,
        valuations: ValuationStore,
        shorts: OffchainShortStore,
        accept_nats_valuations: bool,
    ) -> Result<Self> {
        Self::new_with_options(cfg, valuations, shorts, accept_nats_valuations, None)
    }

    pub fn new_with_options(
        cfg: BotConfig,
        valuations: ValuationStore,
        shorts: OffchainShortStore,
        accept_nats_valuations: bool,
        shadow_mode_override: Option<ShadowMode>,
    ) -> Result<Self> {
        let shadow_mode = shadow_mode_override.unwrap_or(cfg.shadow.mode);
        let modules = BotModules::defaults(&cfg, shadow_mode)?;
        Self::new_with_modules(
            cfg,
            valuations,
            shorts,
            accept_nats_valuations,
            shadow_mode_override,
            modules,
        )
    }

    /// Constructs `PublisherService` with a complete custom [`BotModules`] assembly.
    /// Downstream crates can start from `BotModules::defaults(&cfg, shadow_mode)?`, swap any subset
    /// of modules via `.with_*()`, and pass the result here without forking this repository.
    pub fn new_with_modules(
        cfg: BotConfig,
        valuations: ValuationStore,
        shorts: OffchainShortStore,
        accept_nats_valuations: bool,
        shadow_mode_override: Option<ShadowMode>,
        modules: BotModules,
    ) -> Result<Self> {
        let shadow_mode = shadow_mode_override.unwrap_or(cfg.shadow.mode);
        let allow_zero_prop_amm = shadow_mode == ShadowMode::Local;
        cfg.validate_with_options(allow_zero_prop_amm)?;
        let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
        let wmon = parse_address(&cfg.contract.wmon_address)?;
        let fastlane_auction = parse_address(&cfg.contract.fastlane_auction_address)?;

        // In Local shadow mode we intentionally load ZERO signing keys so no onchain tx is possible!
        let (sender_pool, gas_refiller_signer) = if shadow_mode == ShadowMode::Local {
            (None, None)
        } else {
            let updater_keys_raw = std::env::var(&cfg.senders.updater_keys_env).with_context(|| {
                format!(
                    "missing env var {} (comma-separated hex private keys for updater EOAs)",
                    cfg.senders.updater_keys_env
                )
            })?;
            let mut signers = Vec::new();
            for part in updater_keys_raw.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    signers.push(LocalSigner::from_hex(trimmed)?);
                }
            }
            let pool = SenderPool::new_with_idle_poll(
                signers,
                cfg.senders.reuse_after_blocks,
                cfg.senders.idle_poll_interval_blocks,
            )?;

            // Only require/parse least-privilege `gasRefiller` key when auto-refill is enabled.
            // The root `admin` / beacon-owner key should NEVER be placed on a hot bot server!
            let refiller = if cfg.senders.refill.enabled {
                let raw = std::env::var(&cfg.senders.gas_refiller_key_env).with_context(|| {
                    format!(
                        "senders.refill.enabled=true requires env var {} (least-privilege gasRefiller EOA key)",
                        cfg.senders.gas_refiller_key_env
                    )
                })?;
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    bail!(
                        "senders.refill.enabled=true but {} is empty",
                        cfg.senders.gas_refiller_key_env
                    );
                }
                Some(LocalSigner::from_hex(trimmed)?)
            } else {
                None
            };

            (Some(Arc::new(Mutex::new(pool))), refiller)
        };

        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
        let leader = FastLaneLeaderClient::new(cfg.cadence.fastlane.leader_api_url.clone())?;
        let gas_scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);

        Ok(Self {
            rt: SharedRuntime {
                cfg,
                shadow_mode,
                rpc,
                leader,
                valuations,
                shorts,
                market_rates: MarketRateStore::new(),
                taker: modules.taker,
                pricing: modules.pricing,
                timing: modules.timing,
                capital: modules.capital,
                executor: modules.executor,
                metrics: modules.metrics,
                latest_head: Arc::new(RwLock::new(BlockHead {
                    block_number: 0,
                    block_hash: [0u8; 32],
                    base_fee_wei: 0,
                })),
                latest_snap: Arc::new(RwLock::new(empty_placeholder_snapshot())),
                sender_pool,
                gas_refiller_signer,
                gas_scaler: Arc::new(Mutex::new(gas_scaler)),
                tracker: Arc::new(Mutex::new(PublicationTracker::default())),
                in_flight_txs: Arc::new(Mutex::new(HashMap::new())),
                exec_events_receipts_active: Arc::new(AtomicBool::new(false)),
                virtual_shadow: Arc::new(Mutex::new(VirtualShadowState::default())),
                prop_amm,
                wmon,
                fastlane_auction,
                accept_nats_valuations,
                refill_busy: Arc::new(AtomicBool::new(false)),
                capital_busy: Arc::new(AtomicBool::new(false)),
                pending_capital_risk_refresh: Arc::new(AtomicBool::new(false)),
                xstock_busy: Arc::new(AtomicBool::new(false)),
                price_busy: Arc::new(AtomicBool::new(false)),
                risk_busy: Arc::new(AtomicBool::new(false)),
                wrapper_busy: Arc::new(AtomicBool::new(false)),
                calibrate_busy: Arc::new(AtomicBool::new(false)),
                taker_busy: Arc::new(AtomicBool::new(false)),
                taker_depth_busy: Arc::new(AtomicBool::new(false)),
                shadow_probe_busy: Arc::new(AtomicBool::new(false)),
                last_calibrated_gen: Arc::new(AtomicU32::new(0)),
                last_risk_calibrated_gen: Arc::new(AtomicU32::new(0)),
            },
            chain_feed: modules.chain_feed,
        })
    }

    /// Replaces the complete module bundle on an already-constructed `PublisherService`.
    pub fn with_modules(mut self, modules: BotModules) -> Self {
        self.chain_feed = modules.chain_feed;
        self.rt.taker = modules.taker;
        self.rt.pricing = modules.pricing;
        self.rt.timing = modules.timing;
        self.rt.capital = modules.capital;
        self.rt.executor = modules.executor;
        self.rt.metrics = modules.metrics;
        self
    }

    /// Plug in any custom Rust [`ChainFeed`] (e.g. an in-process Monad execution-events listener
    /// wrapped in [`crate::chain_feed::ChannelChainFeed`] or a custom trait implementation).
    /// Any capability not declared by the feed — or any disconnect/silence — falls back seamlessly
    /// to HTTP JSON-RPC polling.
    pub fn with_chain_feed(mut self, feed: Box<dyn ChainFeed>) -> Self {
        self.chain_feed = Some(feed);
        self
    }

    /// Replace the default [`crate::modules::MooseTakerModule`] with your own [`TakerModule`].
    pub fn with_taker_module(mut self, taker: Arc<dyn TakerModule>) -> Self {
        self.rt.taker = taker;
        self
    }

    /// Replace the default basic MEV/PGA pricing module with your own [`ExecutionPricingModule`].
    pub fn with_pricing_module(mut self, pricing: Arc<dyn ExecutionPricingModule>) -> Self {
        self.rt.pricing = pricing;
        self
    }

    /// Replace the default block/bps/spread send-timing scheduler with your own [`SendTimingModule`].
    pub fn with_timing_module(mut self, timing: Arc<dyn SendTimingModule>) -> Self {
        self.rt.timing = timing;
        self
    }

    /// Replace the default Neverland/Euler lending module with your own [`CapitalManagementModule`].
    pub fn with_capital_module(mut self, capital: Arc<dyn CapitalManagementModule>) -> Self {
        self.rt.capital = capital;
        self
    }

    /// Replace the default FastLane/PGA RPC executor with your own [`TxExecutionModule`].
    pub fn with_execution_module(mut self, executor: Arc<dyn TxExecutionModule>) -> Self {
        self.rt.executor = executor;
        self
    }

    /// Replace the default Prometheus/Grafana exporter with your own [`MetricsPublisherModule`].
    pub fn with_metrics_module(mut self, metrics: Arc<dyn MetricsPublisherModule>) -> Self {
        self.rt.metrics = metrics;
        self
    }

    pub fn valuations(&self) -> ValuationStore {
        self.rt.valuations.clone()
    }

    pub fn shorts(&self) -> OffchainShortStore {
        self.rt.shorts.clone()
    }

    pub fn market_rates(&self) -> MarketRateStore {
        self.rt.market_rates.clone()
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let rt = self.rt;
        let custom_feed = self.chain_feed;

        // 1. Spawn Monte NATS subscriber (consumes strategy.*.status & direct subjects).
        let _nats_handle = spawn_monte_nats_listener(
            MonteNatsConfig {
                nats_addr: rt.cfg.monte.nats_addr.clone(),
                strategy_status_subjects: rt.cfg.monte.strategy_status_subjects.clone(),
                valuation_subjects: rt.cfg.monte.valuation_subjects.clone(),
                offchain_short_subjects: rt.cfg.monte.offchain_short_subjects.clone(),
                taker_rate_subjects: if rt.cfg.taker.enabled || rt.taker.is_enabled() {
                    rt.cfg.taker.rate_subjects.clone()
                } else {
                    Vec::new()
                },
                allowed_strategy_ids: rt.cfg.monte.allowed_strategy_ids.clone(),
                accept_valuations: rt.accept_nats_valuations,
            },
            rt.valuations.clone(),
            rt.shorts.clone(),
            rt.market_rates.clone(),
        );

        // 1b. Optional built-in Prometheus /metrics + /healthz HTTP scrape server (for Grafana).
        if rt.cfg.metrics.enabled {
            spawn_metrics_http_server(
                rt.cfg.metrics.bind_addr.clone(),
                rt.metrics.clone(),
                shutdown.clone(),
            );
        }

        // 2. Initial atomic RPC bootstrap: head + single-call pinned Page 0 snapshot + EOA nonces/balances.
        let synthetic_local = rt.shadow_mode == ShadowMode::Local && rt.prop_amm == [0u8; 20];
        let mut offline_clock = false;
        let mut head = match rt.rpc.latest_block_head().await {
            Ok(h) => h,
            Err(err) if synthetic_local => {
                offline_clock = true;
                warn!(
                    error = %err,
                    "[SHADOW-LOCAL] RPC unavailable; using synthetic 300ms local block clock (50 gwei baseFee)"
                );
                BlockHead {
                    block_number: 1,
                    block_hash: [0u8; 32],
                    base_fee_wei: 50_000_000_000,
                }
            }
            Err(err) => return Err(err),
        };
        *rt.latest_head.write().expect("latest_head lock") = head.clone();
        let mut snap = if synthetic_local {
            build_synthetic_local_snapshot(&rt.cfg, &head)?
        } else {
            rt.rpc.read_prop_amm_state_at(rt.prop_amm, &head.block_tag()).await?
        };
        validate_shadow_mode_snapshot(rt.shadow_mode, rt.prop_amm, &snap, &rt.cfg.chain.rpc_urls)?;
        *rt.latest_snap.write().expect("latest_snap lock") = snap.clone();

        match rt.shadow_mode {
            ShadowMode::Off => {
                info!(
                    prop_amm = %format_address(&rt.prop_amm),
                    block = head.block_number,
                    base_fee_gwei = (head.base_fee_wei as f64) / 1e9,
                    tokens = snap.token_count,
                    categories = snap.category_count,
                    generation = snap.registry_generation,
                    paused = snap.paused,
                    shadow_mode_onchain = snap.shadow_mode,
                    "PropAMM publisher initialized (atomic 1-RPC Page 0 snapshot)"
                );
                if snap.shadow_mode {
                    warn!(
                        prop_amm = %format_address(&rt.prop_amm),
                        "PropAMM has onchain shadowMode() == true while bot is running in LIVE mode (external swaps & taker trades will revert onchain until admin calls setShadowMode(false))"
                    );
                }
            }
            ShadowMode::Local => {
                info!(
                    mode = "local",
                    prop_amm = %format_address(&rt.prop_amm),
                    synthetic_pool = synthetic_local,
                    block = head.block_number,
                    base_fee_gwei = (head.base_fee_wei as f64) / 1e9,
                    tokens = snap.token_count,
                    categories = snap.category_count,
                    taker_enabled = rt.cfg.taker.enabled,
                    "[SHADOW-LOCAL] initialized in FULLY LOCAL shadow mode (ZERO onchain transactions will be sent)"
                );
            }
            ShadowMode::Onchain => {
                info!(
                    mode = "onchain",
                    prop_amm = %format_address(&rt.prop_amm),
                    block = head.block_number,
                    base_fee_gwei = (head.base_fee_wei as f64) / 1e9,
                    tokens = snap.token_count,
                    categories = snap.category_count,
                    generation = snap.registry_generation,
                    shadow_mode_onchain = snap.shadow_mode,
                    taker_simulation_enabled = rt.cfg.taker.enabled,
                    "[SHADOW-ONCHAIN] initialized in ONCHAIN shadow mode (real valuation/risk/wrapper updates ACTIVE; external swaps, live taker trades & lending mutations DISABLED)"
                );
            }
        }
        if rt.shadow_mode != ShadowMode::Local {
            let _ = rt.poll_senders_rpc(head.block_number, true).await;
        }
        rt.metrics.on_block(head.block_number, head.base_fee_wei, &snap, false);

        info!(
            taker = rt.taker.name(),
            taker_active = rt.taker.is_enabled(),
            pricing = rt.pricing.name(),
            timing = rt.timing.name(),
            capital = rt.capital.name(),
            capital_active = rt.capital.is_enabled(),
            executor = rt.executor.name(),
            metrics = rt.metrics.name(),
            metrics_http = rt.cfg.metrics.enabled,
            "loaded modular PropAMM runtime stack"
        );

        // 2b. Pluggable TakerModule startup hook (default: MooseTakerModule verifies `/v1/config` & policy).
        rt.taker
            .on_startup(&TakerContext {
                cfg: &rt.cfg,
                rpc: &rt.rpc,
                head: &head,
                snap: &snap,
                prop_amm: rt.prop_amm,
                valuations: &rt.valuations,
                shadow_mode: rt.shadow_mode,
            })
            .await?;

        // 3. Background FastLane leader schedule poller (NO validator timing/latency tracking!).
        if rt.cfg.cadence.fastlane.enabled {
            let leader_client = rt.leader.clone();
            let poll_ms = rt.cfg.cadence.fastlane.leader_poll_ms.max(50);
            let mut leader_shutdown = shutdown.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(poll_ms));
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(err) = leader_client.refresh().await {
                                warn!(error = %err, "FastLane leader API refresh failed");
                            }
                        }
                        _ = leader_shutdown.changed() => break,
                    }
                }
            });
        }

        // 4. Select & spawn pluggable ChainFeed (custom Rust listener, NATS exec-events sidecar, or default RPC poller).
        let tracked_senders = rt
            .sender_pool
            .as_ref()
            .map(|p| p.lock().expect("sender pool lock").addresses())
            .unwrap_or_default();
        let active_feed: Box<dyn ChainFeed> = if let Some(feed) = custom_feed {
            feed
        } else if rt.cfg.chain.exec_events.enabled && !synthetic_local {
            let nats_addr = rt
                .cfg
                .chain
                .exec_events
                .nats_addr
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| rt.cfg.monte.nats_addr.clone());
            Box::new(NatsExecEventsFeed::new(
                nats_addr,
                rt.cfg.chain.exec_events.subjects.clone(),
                ChainFeedCapabilities {
                    provides_heads: true,
                    provides_pool_events: rt.cfg.chain.exec_events.provides_pool_events,
                    provides_tx_receipts: rt.cfg.chain.exec_events.provides_tx_receipts,
                    provides_account_updates: false,
                },
            ))
        } else {
            Box::new(RpcPollingChainFeed::new(
                rt.rpc.clone(),
                rt.cfg.chain.head_poll_ms,
            ))
        };

        let feed_name = active_feed.name();
        let feed_caps = active_feed.capabilities();
        let is_external_feed = feed_name != "rpc-polling";
        rt.exec_events_receipts_active.store(
            is_external_feed && feed_caps.provides_tx_receipts,
            Ordering::Release,
        );
        info!(
            chain_feed = feed_name,
            provides_heads = feed_caps.provides_heads,
            provides_pool_events = feed_caps.provides_pool_events,
            provides_tx_receipts = feed_caps.provides_tx_receipts,
            provides_account_updates = feed_caps.provides_account_updates,
            rpc_fallback_timeout_ms = rt.cfg.chain.exec_events.fallback_timeout_ms,
            "started pluggable PropAMM chain ingestion backend"
        );
        let mut chain_rx = active_feed.spawn(
            ChainFeedContext {
                chain_id: rt.cfg.chain.chain_id,
                prop_amm: rt.prop_amm,
                tracked_senders,
                initial_head: ChainBlockHead {
                    block_number: head.block_number,
                    block_hash: head.block_hash,
                    parent_hash: None,
                    base_fee_wei: head.base_fee_wei,
                },
                synthetic_local,
                offline_clock,
                block_time_ms: rt.cfg.chain.block_time_ms,
            },
            shutdown.clone(),
        );
        let mut chain_rx_open = true;
        // Track head freshness independently from TxIncluded/AccountUpdated traffic so a receipt-only
        // feed (`provides_heads == false`) or stalled head stream immediately falls back to RPC heads!
        let mut last_head_event = Instant::now();
        let mut head_fallback_active = is_external_feed && !feed_caps.provides_heads;
        let fallback_timeout =
            Duration::from_millis(rt.cfg.chain.exec_events.fallback_timeout_ms.max(500));

        // Unified state-acceptance gate shared by `ChainEvent::Block`, `ResyncRequired`, and fallback RPC poll:
        // enforces monotonic block progression, Onchain shadow-mode fail-closed shutdown, tracker reconciliation,
        // `latest_head`/`latest_snap` publication, and metrics recording.
        let accept_snapshot = |rt: &SharedRuntime,
                               head: &mut BlockHead,
                               snap: &mut DecodedPoolSnapshot,
                               next_head: BlockHead,
                               next_snap: DecodedPoolSnapshot,
                               using_fallback: bool|
         -> bool {
            if rt.shadow_mode == ShadowMode::Onchain && !next_snap.shadow_mode {
                error!(
                    prop_amm = %format_address(&rt.prop_amm),
                    block = next_head.block_number,
                    "PropAMM.shadowMode() was disabled onchain while running in --shadow-mode onchain; stopping cleanly"
                );
                return false;
            }
            if next_snap.registry_generation != snap.registry_generation {
                info!(
                    old_gen = snap.registry_generation,
                    new_gen = next_snap.registry_generation,
                    tokens = next_snap.token_count,
                    "PropAMM registry generation changed; recalibrating gas & republishing policies"
                );
            }
            {
                let mut trk = rt.tracker.lock().expect("tracker lock");
                trk.reconcile_canonical(&next_snap, next_head.block_number);
            }
            *rt.latest_head.write().expect("latest_head lock") = next_head.clone();
            *rt.latest_snap.write().expect("latest_snap lock") = next_snap.clone();
            *head = next_head;
            *snap = next_snap;
            rt.metrics
                .on_block(head.block_number, head.base_fee_wei, snap, using_fallback);
            true
        };

        // 5. Main event loop (fast non-blocking ChainEvent / cadence loop; slow maintenance runs in background tasks!).
        let mut fallback_poll_tick =
            tokio::time::interval(Duration::from_millis(rt.cfg.chain.head_poll_ms.max(25)));
        let mut eval_tick = tokio::time::interval(Duration::from_millis(rt.cfg.cadence.eval_interval_ms.max(20)));
        let mut sender_tick = tokio::time::interval(Duration::from_millis(rt.cfg.senders.rpc_poll_interval_ms.max(100)));
        let mut risk_tick = tokio::time::interval(Duration::from_secs(rt.cfg.risk.risk_push_interval_secs.max(2)));
        let mut xstock_tick = tokio::time::interval(Duration::from_secs(rt.cfg.risk.xstock_sync_interval_secs.max(2)));
        let mut refill_tick = tokio::time::interval(Duration::from_secs(rt.cfg.senders.refill.check_interval_secs.max(5)));
        let mut capital_tick = tokio::time::interval(rt.capital.check_interval().max(Duration::from_secs(1)));
        let mut taker_depth_tick = tokio::time::interval(rt.taker.refresh_interval().max(Duration::from_secs(1)));
        let mut shadow_probe_tick = tokio::time::interval(Duration::from_secs(rt.cfg.shadow.probe_interval_secs.max(1)));

        let mut last_calibration_attempt = Instant::now() - Duration::from_secs(60);

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    info!("shutdown signal received; stopping PropAMM publisher");
                    break;
                }
                maybe_ev = chain_rx.recv(), if chain_rx_open => {
                    let Some(ev) = maybe_ev else {
                        chain_rx_open = false;
                        if is_external_feed {
                            warn!(
                                chain_feed = feed_name,
                                "external ChainFeed channel closed; switching permanently to HTTP JSON-RPC fallback polling"
                            );
                            head_fallback_active = true;
                            rt.exec_events_receipts_active.store(false, Ordering::Release);
                        }
                        continue;
                    };
                    match ev {
                        ChainEvent::Block { head: ev_head, logs, snapshot } => {
                            // Never let a delayed/buffered feed message rewind the accepted head backwards!
                            if ev_head.block_number < head.block_number
                                || (ev_head.block_number == head.block_number
                                    && ev_head.block_hash == head.block_hash
                                    && head.block_hash != [0u8; 32])
                            {
                                continue;
                            }

                            last_head_event = Instant::now();
                            let recovered_from_fallback = head_fallback_active;
                            if head_fallback_active && feed_caps.provides_heads {
                                info!(
                                    chain_feed = feed_name,
                                    block = ev_head.block_number,
                                    "external ChainFeed resumed; leaving HTTP RPC head fallback mode"
                                );
                                head_fallback_active = false;
                                rt.exec_events_receipts_active
                                    .store(feed_caps.provides_tx_receipts, Ordering::Release);
                            }

                            let next_head = BlockHead {
                                block_number: ev_head.block_number,
                                block_hash: ev_head.block_hash,
                                base_fee_wei: ev_head.base_fee_wei,
                            };
                            if synthetic_local {
                                *rt.latest_head.write().expect("latest_head lock") = next_head.clone();
                                head = next_head;
                                snap.block_number = head.block_number;
                                snap.base_fee_per_gas = head.base_fee_wei;
                                *rt.latest_snap.write().expect("latest_snap lock") = snap.clone();
                                rt.metrics.on_block(head.block_number, head.base_fee_wei, &snap, head_fallback_active);
                                continue;
                            }

                            let parent_mismatch = ev_head.block_number == head.block_number.saturating_add(1)
                                && ev_head.parent_hash.is_some_and(|p| {
                                    head.block_hash != [0u8; 32] && p != head.block_hash
                                });
                            let is_reorg_or_gap = ev_head.block_number != head.block_number.saturating_add(1)
                                || parent_mismatch;

                            // Adopt full snapshot if supplied, else apply incremental PropAMM logs in O(1),
                            // falling back to one pinned `getPoolData(0, 20)` on gaps/reorgs/structural events.
                            let next_snap_opt: Option<DecodedPoolSnapshot> = if let Some(s) = snapshot {
                                Some(*s)
                            } else if !feed_caps.provides_pool_events || recovered_from_fallback || is_reorg_or_gap {
                                match rt.rpc.read_prop_amm_state_at(rt.prop_amm, &next_head.block_tag()).await {
                                    Ok(s) => Some(s),
                                    Err(err) => {
                                        warn!(
                                            block = next_head.block_number,
                                            is_reorg_or_gap,
                                            error = %err,
                                            "atomic getPoolData resnapshot failed after ChainEvent::Block"
                                        );
                                        None
                                    }
                                }
                            } else {
                                let mut candidate = snap.clone();
                                candidate.block_number = next_head.block_number;
                                candidate.base_fee_per_gas = next_head.base_fee_wei;
                                let mut needs_resnap: Option<&'static str> = None;
                                for log in &logs {
                                    if let PoolDeltaOutcome::NeedsResnapshot(why) =
                                        apply_prop_amm_log(&mut candidate, rt.prop_amm, log)
                                    {
                                        needs_resnap = Some(why);
                                        break;
                                    }
                                }
                                if let Some(why) = needs_resnap {
                                    match rt.rpc.read_prop_amm_state_at(rt.prop_amm, &next_head.block_tag()).await {
                                        Ok(s) => Some(s),
                                        Err(err) => {
                                            warn!(
                                                block = next_head.block_number,
                                                reason = why,
                                                error = %err,
                                                "atomic getPoolData resnapshot failed on structural event"
                                            );
                                            None
                                        }
                                    }
                                } else {
                                    Some(candidate)
                                }
                            };

                            if let Some(next_snap) = next_snap_opt
                                && !accept_snapshot(&rt, &mut head, &mut snap, next_head, next_snap, head_fallback_active)
                            {
                                break;
                            }
                        }
                        ChainEvent::TxIncluded(inc) => {
                            // Deliberately do NOT reset `last_head_event` on receipt traffic!
                            rt.handle_tx_inclusion(&inc, true);
                        }
                        ChainEvent::AccountUpdated(acct) => {
                            if let Some(pool_arc) = rt.sender_pool.as_ref() {
                                let mut pool = pool_arc.lock().expect("sender pool lock");
                                pool.reconcile_rpc_snapshot(acct);
                            }
                        }
                        ChainEvent::ResyncRequired { reason } => {
                            warn!(chain_feed = feed_name, reason = %reason, "ChainFeed requested resync; fetching pinned RPC snapshot");
                            if let Ok(next_head) = rt.rpc.latest_block_head().await
                                && next_head.block_number >= head.block_number
                                && let Ok(next_snap) = rt.rpc.read_prop_amm_state_at(rt.prop_amm, &next_head.block_tag()).await
                            {
                                if !accept_snapshot(&rt, &mut head, &mut snap, next_head, next_snap, head_fallback_active) {
                                    break;
                                }
                                if rt.shadow_mode != ShadowMode::Local {
                                    let _ = rt.poll_senders_rpc(head.block_number, true).await;
                                }
                            }
                        }
                        ChainEvent::Disconnected { reason } => {
                            if is_external_feed {
                                warn!(
                                    chain_feed = feed_name,
                                    reason = %reason,
                                    "external ChainFeed disconnected; failing over immediately to HTTP JSON-RPC polling"
                                );
                                head_fallback_active = true;
                                rt.exec_events_receipts_active.store(false, Ordering::Release);
                            }
                        }
                    }
                }
                _ = fallback_poll_tick.tick(), if is_external_feed => {
                    if !head_fallback_active && last_head_event.elapsed() < fallback_timeout {
                        continue;
                    }
                    if !head_fallback_active {
                        warn!(
                            chain_feed = feed_name,
                            silent_ms = last_head_event.elapsed().as_millis() as u64,
                            "external ChainFeed head stream silent past fallback_timeout_ms; failing over to HTTP JSON-RPC head polling"
                        );
                        head_fallback_active = true;
                        rt.exec_events_receipts_active.store(false, Ordering::Release);
                    }
                    if let Ok(next_head) = rt.rpc.latest_block_head().await
                        && next_head.block_number > head.block_number
                        && let Ok(next_snap) = rt.rpc.read_prop_amm_state_at(rt.prop_amm, &next_head.block_tag()).await
                        && !accept_snapshot(&rt, &mut head, &mut snap, next_head, next_snap, true)
                    {
                        break;
                    }
                }
                _ = sender_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local {
                        let _ = rt.poll_senders_rpc(head.block_number, false).await;
                    }
                }
                _ = eval_tick.tick() => {
                    if snap.paused || snap.token_count == 0 {
                        continue;
                    }

                    if rt.shadow_mode == ShadowMode::Local {
                        rt.maybe_simulate_local_price_push(&head, &snap);
                        if rt.taker.is_enabled()
                            && snap.all_tokens_policy_ready()
                            && !rt.taker.is_backed_off()
                            && rt.taker_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                        {
                            let rt_bg = rt.clone();
                            let head_bg = head.clone();
                            let snap_bg = snap.clone();
                            tokio::spawn(async move {
                                rt_bg.maybe_run_taker(&head_bg, &snap_bg).await;
                                rt_bg.taker_busy.store(false, Ordering::Release);
                            });
                        }
                        continue;
                    }

                    {
                        let mut trk = rt.tracker.lock().expect("tracker lock");
                        trk.reconcile_canonical(&snap, head.block_number);
                    }

                    // Run gas calibration in a non-blocking single-flight background task until it succeeds for this generation.
                    if rt.last_calibrated_gen.load(Ordering::Acquire) != snap.registry_generation
                        && last_calibration_attempt.elapsed() >= Duration::from_secs(2)
                        && rt.calibrate_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        last_calibration_attempt = Instant::now();
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            if rt_bg.calibrate_gas_limits(&head_bg, &snap_bg).await {
                                rt_bg.last_calibrated_gen.store(snap_bg.registry_generation, Ordering::Release);
                            }
                            rt_bg.calibrate_busy.store(false, Ordering::Release);
                        });
                    }

                    // Publish wrappers on readiness gaps OR config drift (non-blocking background worker + backoff).
                    let needs_wrappers = match wrappers_need_publish(&rt.cfg, &snap) {
                        Ok(v) => v,
                        Err(err) => {
                            warn!(error = %err, "wrapper config diff check failed");
                            false
                        }
                    };
                    if needs_wrappers {
                        let can_send = {
                            let trk = rt.tracker.lock().expect("tracker lock");
                            trk.pending_wrapper.is_none() && !trk.is_backed_off(LANE_WRAPPERS)
                        };
                        if can_send
                            && rt.wrapper_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                        {
                            let rt_bg = rt.clone();
                            let head_bg = head.clone();
                            let snap_bg = snap.clone();
                            tokio::spawn(async move {
                                if let Err(err) = rt_bg.publish_wrappers(&head_bg, &snap_bg).await {
                                    warn!(error = %err, "wrapper parameter publication failed");
                                    let mut trk = rt_bg.tracker.lock().expect("tracker lock");
                                    trk.record_failure(LANE_WRAPPERS);
                                }
                                rt_bg.wrapper_busy.store(false, Ordering::Release);
                            });
                        }
                    }

                    if !snap.all_tokens_risk_ready() {
                        rt.spawn_risk_publish(&head, &snap, "initial/generation");
                    } else if rt.pending_capital_risk_refresh.load(Ordering::Acquire) {
                        rt.spawn_risk_publish(&head, &snap, "post_capital_retry");
                    }

                    // Non-blocking single-flight Maker price update so slow RPC broadcasts never stall block ingestion!
                    if rt
                        .price_busy
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            rt_bg.maybe_publish_prices(&head_bg, &snap_bg).await;
                            rt_bg.price_busy.store(false, Ordering::Release);
                        });
                    }

                    // Pluggable TakerModule evaluation (default: MooseTakerModule, non-blocking single-flight task).
                    // In Onchain shadow mode this simulates fills without ever broadcasting `executeTaker*`.
                    let taker_allowed = rt.taker.is_enabled()
                        && (rt.shadow_mode != ShadowMode::Off || snap.taker_contract != [0u8; 20])
                        && snap.all_tokens_policy_ready()
                        && !rt.taker.is_backed_off();
                    if taker_allowed
                        && rt.taker_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            rt_bg.maybe_run_taker(&head_bg, &snap_bg).await;
                            rt_bg.taker_busy.store(false, Ordering::Release);
                        });
                    }
                }
                _ = risk_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local && snap.token_count > 0 && !snap.paused {
                        rt.spawn_risk_publish(&head, &snap, "periodic");
                    }
                }
                _ = xstock_tick.tick() => {
                    // Run xStock multiplier check & sync on a non-blocking background worker!
                    if rt.shadow_mode != ShadowMode::Local
                        && rt.xstock_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            if let Err(err) = rt_bg.maybe_sync_xstock_multipliers(&head_bg, &snap_bg).await {
                                warn!(error = %err, "xStock multiplier sync check failed");
                            }
                            rt_bg.xstock_busy.store(false, Ordering::Release);
                        });
                    }
                }
                _ = refill_tick.tick() => {
                    // Run write-ahead durable gasRefiller refill on a non-blocking background worker!
                    if rt.shadow_mode != ShadowMode::Local
                        && rt.cfg.senders.refill.enabled
                        && rt.refill_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            if let Err(err) = rt_bg.maybe_run_refill(&head_bg, &snap_bg).await {
                                warn!(error = %err, "EOA refill / native reserve check failed");
                            }
                            rt_bg.refill_busy.store(false, Ordering::Release);
                        });
                    }
                }
                _ = capital_tick.tick() => {
                    // Pluggable CapitalManagementModule (default: Neverland/Euler lending) runs ONLY in live mode!
                    if rt.shadow_mode == ShadowMode::Off
                        && rt.capital.is_enabled()
                        && snap.token_count > 0
                        && !snap.paused
                        && rt.capital_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            let mod_name = rt_bg.capital.name();
                            match rt_bg
                                .capital
                                .run_cycle(&CapitalCycleContext {
                                    cfg: &rt_bg.cfg,
                                    rpc: &rt_bg.rpc,
                                    prop_amm: rt_bg.prop_amm,
                                    valuations: &rt_bg.valuations,
                                    shorts: &rt_bg.shorts,
                                    head: &head_bg,
                                    snap: &snap_bg,
                                    shadow_mode: rt_bg.shadow_mode,
                                    metrics: rt_bg.metrics.as_ref(),
                                })
                                .await
                            {
                                Ok(outcome) => {
                                    rt_bg.metrics.on_capital_cycle(mod_name, outcome.executed_actions, true);
                                    if outcome.trigger_risk_republish {
                                        // Latch pending flag so even if a periodic risk tx is currently in flight,
                                        // `eval_tick` immediately submits the post-capital refresh once clear!
                                        rt_bg
                                            .pending_capital_risk_refresh
                                            .store(true, Ordering::Release);
                                        rt_bg.spawn_risk_publish(
                                            &outcome.latest_head,
                                            &outcome.latest_snapshot,
                                            "post_capital",
                                        );
                                    }
                                }
                                Err(err) => {
                                    rt_bg.metrics.on_capital_cycle(mod_name, 0, false);
                                    warn!(module = mod_name, error = %err, "capital management cycle failed");
                                }
                            }
                            rt_bg.capital_busy.store(false, Ordering::Release);
                        });
                    }
                }
                _ = taker_depth_tick.tick() => {
                    if rt.taker.is_enabled()
                        && snap.token_count > 0
                        && !snap.paused
                        && rt.taker_depth_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            rt_bg
                                .taker
                                .refresh_liquidity(&TakerContext {
                                    cfg: &rt_bg.cfg,
                                    rpc: &rt_bg.rpc,
                                    head: &head_bg,
                                    snap: &snap_bg,
                                    prop_amm: rt_bg.prop_amm,
                                    valuations: &rt_bg.valuations,
                                    shadow_mode: rt_bg.shadow_mode,
                                })
                                .await;
                            rt_bg.taker_depth_busy.store(false, Ordering::Release);
                        });
                    }
                }
                _ = shadow_probe_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Off
                        && snap.token_count >= 2
                        && !snap.paused
                        && rt.shadow_probe_busy.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_ok()
                    {
                        let rt_bg = rt.clone();
                        let head_bg = head.clone();
                        let snap_bg = snap.clone();
                        tokio::spawn(async move {
                            rt_bg.run_shadow_probes(&head_bg, &snap_bg).await;
                            rt_bg.shadow_probe_busy.store(false, Ordering::Release);
                        });
                    }
                }
            }
        }

        Ok(())
    }
}

impl SharedRuntime {
    /// Launches a non-blocking single-flight background risk publication if not pending or backed off.
    fn spawn_risk_publish(&self, head: &BlockHead, snap: &DecodedPoolSnapshot, reason: &'static str) {
        let can_send = {
            let trk = self.tracker.lock().expect("tracker lock");
            trk.pending_risk.is_none() && !trk.is_backed_off(LANE_RISK)
        };
        if !can_send {
            return;
        }
        if self
            .risk_busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let rt_bg = self.clone();
        let head_bg = head.clone();
        let snap_bg = snap.clone();
        tokio::spawn(async move {
            if let Err(err) = rt_bg.publish_risk(&head_bg, &snap_bg).await {
                warn!(reason, error = %err, "risk parameter publication failed");
                let mut trk = rt_bg.tracker.lock().expect("tracker lock");
                trk.record_failure(LANE_RISK);
            }
            rt_bg.risk_busy.store(false, Ordering::Release);
        });
    }

    /// Polls senders needing RPC sync. Returns `true` only if EVERY requested sender snapshot succeeded.
    async fn poll_senders_rpc(&self, head_block: u64, force_all: bool) -> bool {
        let Some(pool_arc) = self.sender_pool.as_ref() else {
            return true;
        };
        let addrs = {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.addresses_needing_poll(head_block, force_all)
        };
        let mut all_ok = true;
        for addr in addrs {
            match self.rpc.get_account_snapshot(addr, head_block).await {
                Ok(snap) => {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.reconcile_rpc_snapshot(snap);
                }
                Err(err) => {
                    all_ok = false;
                    warn!(sender = %format_address(&addr), error = %err, "RPC account poll failed");
                }
            }
        }
        let metrics_statuses: Vec<SenderStatusMetric> = {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.statuses()
                .into_iter()
                .map(|s| SenderStatusMetric {
                    address: s.address,
                    balance_wei: s.balance_wei,
                    in_flight: s.in_use,
                    next_nonce: s.pending_nonce,
                })
                .collect()
        };
        self.metrics.on_sender_balances(&metrics_statuses);
        all_ok
    }

    async fn calibrate_gas_limits(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> bool {
        let Some(pool_arc) = self.sender_pool.as_ref() else {
            return false;
        };
        let sender = {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.addresses().into_iter().next()
        };
        let Some(from) = sender else { return false };
        let packed_prices: Vec<u64> = snap
            .tokens
            .iter()
            .map(|t| {
                if t.packed_price != 0 {
                    t.packed_price
                } else {
                    encode_price_usd(1.0).unwrap_or(2_000_000)
                }
            })
            .collect();
        let next_seq = next_price_sequence(snap.price_sequence);
        let valid_until = (head.block_number + u64::from(self.cfg.cadence.max_price_tx_age_blocks.max(2))) as u32;
        let Ok(payload) = pack_prices_payload(
            next_seq,
            true,
            snap.sides_mask,
            snap.registry_generation,
            valid_until,
            &packed_prices,
        ) else {
            return false;
        };
        let calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);
        let al = if self.cfg.gas.use_access_list {
            vec![AccessListEntry {
                address: self.prop_amm,
                storage_keys: price_push_access_list_keys(snap.token_count),
            }]
        } else {
            Vec::new()
        };
        match self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &al).await {
            Ok(est) => {
                let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                scaler.observe_price_gas(snap.registry_generation, est, self.cfg.gas.use_access_list);
                info!(
                    generation = snap.registry_generation,
                    tokens = snap.token_count,
                    use_access_list = self.cfg.gas.use_access_list,
                    estimated_price_gas = est,
                    "calibrated auto-scaled price push gas limit via eth_estimateGas"
                );
                true
            }
            Err(err) => {
                warn!(
                    generation = snap.registry_generation,
                    error = %err,
                    "price push eth_estimateGas calibration failed; will retry"
                );
                false
            }
        }
    }

    async fn maybe_publish_prices(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        if self.tracker.lock().expect("tracker lock").is_backed_off(LANE_PRICES) {
            return;
        }
        let plan = match build_price_plan(&self.cfg, snap, &self.valuations, &self.shorts) {
            Ok(p) => p,
            Err(err) => {
                warn!(error = %err, "cannot build valid price plan; skipping price update");
                return;
            }
        };

        let (last_sent_block, last_sent_prices, last_sides_mask) = {
            let trk = self.tracker.lock().expect("tracker lock");
            trk.cadence_baseline(snap)
        };

        let lookahead_target = head.block_number + self.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let leader_stale = Duration::from_millis(self.cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
        let target_fastlane = self.leader.is_fastlane_enabled(lookahead_target, leader_stale);

        let cadence_snap = CadenceSnapshot {
            current_block: head.block_number,
            last_sent_block,
            current_prices_usd: plan.prices_usd.clone(),
            last_sent_prices_usd: last_sent_prices,
            effective_spreads_bps: plan.effective_spreads_bps,
            token_active: plan.token_active,
            current_sides_mask: plan.sides_mask,
            last_sides_mask,
            target_validator_fastlane: target_fastlane,
        };

        let timing_decision = self.timing.decide_maker_send(&MakerTimingContext {
            cadence: &cadence_snap,
            is_shadow_local: false,
        });
        let mut route = timing_decision.route;
        if route == UpdateRoute::Skip {
            return;
        }
        let target_block = timing_decision.target_block;
        let valid_until_block = timing_decision.valid_until_block;
        let actual_target_fastlane = if target_block == lookahead_target {
            target_fastlane
        } else {
            self.leader.is_fastlane_enabled(target_block, leader_stale)
        };
        if let UpdateRoute::UrgentFastLane { reason } = &route
            && actual_target_fastlane != Some(true)
        {
            route = UpdateRoute::UrgentPgaFallback { reason: reason.clone() };
        }

        let Ok(valid_until_u32) = u32::try_from(valid_until_block) else {
            return;
        };

        // Atomically reserve the next admissible price sequence BEFORE any async broadcast
        // so concurrent Maker and price-bundled Taker submissions can never collide on sequence!
        let Some((reservation_id, seq)) = ({
            let mut trk = self.tracker.lock().expect("tracker lock");
            if trk.is_backed_off(LANE_PRICES) {
                None
            } else {
                trk.reserve_price_sequence(
                    snap.price_sequence,
                    snap.registry_generation,
                    valid_until_block,
                    head.block_number,
                    plan.sides_mask,
                    plan.prices_usd.clone(),
                )
            }
        }) else {
            warn!(
                canonical_seq = snap.price_sequence,
                "pending price updates filled contract sequence window; awaiting inclusion/expiry"
            );
            return;
        };

        let payload = match pack_prices_payload(
            seq,
            true,
            plan.sides_mask,
            snap.registry_generation,
            valid_until_u32,
            &plan.packed_prices,
        ) {
            Ok(p) => p,
            Err(err) => {
                self.tracker.lock().expect("tracker lock").cancel_price_reservation(reservation_id);
                warn!(error = %err, "failed to pack pushPrices payload");
                return;
            }
        };
        let push_calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);

        let scaled = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(snap.registry_generation, snap.token_count, snap.category_count)
        };
        let initial_gas_limit = match &route {
            UpdateRoute::UrgentFastLane { .. } => {
                if self.cfg.gas.use_access_list {
                    scaled.price_push_fastlane_access_list
                } else {
                    scaled.price_push_fastlane
                }
            }
            UpdateRoute::UrgentPgaFallback { .. } | UpdateRoute::RegularDirect { .. } => {
                if self.cfg.gas.use_access_list {
                    scaled.price_push_access_list
                } else {
                    scaled.price_push_direct
                }
            }
            UpdateRoute::Skip => {
                self.tracker.lock().expect("tracker lock").cancel_price_reservation(reservation_id);
                return;
            }
        };

        let priced = self.pricing.price_maker_update(&MakerPricingContext {
            route: &route,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            target_block,
            valid_until_block,
            gas_limit: initial_gas_limit,
            fastlane_available: actual_target_fastlane,
        });

        // Respect custom ExecutionPricingModule route overrides (FastLane vs Direct PGA) when selecting gas & route.
        let (access_list, gas_limit, tx_route, lane_name, bid_wei) = if priced.use_fastlane {
            let (al, gl) = if self.cfg.gas.use_access_list {
                (
                    vec![AccessListEntry {
                        address: self.prop_amm,
                        storage_keys: price_push_access_list_keys(snap.token_count),
                    }],
                    scaled.price_push_fastlane_access_list,
                )
            } else {
                (Vec::new(), scaled.price_push_fastlane)
            };
            // FastLane's auction treats `targetBlockNumber` as an expiry block (`block.number <= targetBlockNumber`);
            // align it with `valid_until_block` so a 1-block propagation delay never reverts urgent updates!
            let fl_expiry_block = valid_until_block.max(target_block);
            (
                al,
                gl,
                TxRouteIntent::FastLaneBid {
                    auction_address: self.fastlane_auction,
                    bid_wei: priced.fastlane_bid_wei,
                    expiry_block: fl_expiry_block,
                },
                "fastlane",
                priced.fastlane_bid_wei,
            )
        } else {
            let (al, gl) = if self.cfg.gas.use_access_list {
                (
                    vec![AccessListEntry {
                        address: self.prop_amm,
                        storage_keys: price_push_access_list_keys(snap.token_count),
                    }],
                    scaled.price_push_access_list,
                )
            } else {
                (Vec::new(), scaled.price_push_direct)
            };
            let name = match &route {
                UpdateRoute::UrgentPgaFallback { .. } | UpdateRoute::UrgentFastLane { .. } => "pga_fallback",
                _ => "regular",
            };
            (al, gl, TxRouteIntent::DirectPga, name, 0)
        };

        let exec_req = TxExecutionRequest {
            kind: TxKind::MakerPrices,
            route: tx_route,
            target_contract: self.prop_amm,
            calldata: push_calldata,
            value_wei: 0,
            gas_limit,
            priority_fee_wei: priced.priority_fee_wei,
            max_fee_per_gas_wei: priced.max_fee_per_gas_wei,
            max_effective_tip_cap: priced.max_effective_tip_cap,
            access_list,
            head_block: head.block_number,
            target_block,
        };

        match self.submit_updater_tx(exec_req, Some(LANE_PRICES), None).await {
            Ok(rcpt) => {
                {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.commit_price_reservation(reservation_id, rcpt.tx_hash);
                }
                self.metrics.on_maker_price_push(
                    lane_name,
                    gas_limit,
                    bid_wei,
                    rcpt.effective_priority_fee_wei,
                    plan.sides_mask,
                    false,
                );
                info!(
                    lane = lane_name,
                    reason = ?route,
                    seq,
                    valid_until = valid_until_block,
                    sides = format!("0x{:x}", plan.sides_mask),
                    block = head.block_number,
                    gas_limit,
                    tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
                    "submitted PropAMM price update"
                );
            }
            Err(err) => {
                {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.cancel_price_reservation(reservation_id);
                    trk.record_failure(LANE_PRICES);
                }
                warn!(lane = lane_name, error = %err, "price update submission failed");
            }
        }
    }

    /// Fully local Maker cadence & gas simulation (ZERO onchain transactions sent).
    fn maybe_simulate_local_price_push(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let plan = match build_price_plan(&self.cfg, snap, &self.valuations, &self.shorts) {
            Ok(p) => p,
            Err(_) => return,
        };
        let (last_sent_block, last_sent_prices, last_sides_mask) = {
            let vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
            (vs.posted_block, vs.prices_usd.clone(), vs.sides_mask)
        };
        let lookahead_target = head.block_number + self.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let leader_stale = Duration::from_millis(self.cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
        let target_fastlane = self.leader.is_fastlane_enabled(lookahead_target, leader_stale);

        let cadence_snap = CadenceSnapshot {
            current_block: head.block_number,
            last_sent_block,
            current_prices_usd: plan.prices_usd.clone(),
            last_sent_prices_usd: last_sent_prices,
            effective_spreads_bps: plan.effective_spreads_bps,
            token_active: plan.token_active,
            current_sides_mask: plan.sides_mask,
            last_sides_mask,
            target_validator_fastlane: target_fastlane,
        };
        let timing_decision = self.timing.decide_maker_send(&MakerTimingContext {
            cadence: &cadence_snap,
            is_shadow_local: true,
        });
        let route = timing_decision.route;
        if route == UpdateRoute::Skip {
            return;
        }
        let scaled = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(snap.registry_generation, snap.token_count, snap.category_count)
        };
        let initial_gas_limit = match &route {
            UpdateRoute::UrgentFastLane { .. } => {
                if self.cfg.gas.use_access_list {
                    scaled.price_push_fastlane_access_list
                } else {
                    scaled.price_push_fastlane
                }
            }
            UpdateRoute::UrgentPgaFallback { .. } | UpdateRoute::RegularDirect { .. } => {
                if self.cfg.gas.use_access_list {
                    scaled.price_push_access_list
                } else {
                    scaled.price_push_direct
                }
            }
            UpdateRoute::Skip => return,
        };
        let priced = self.pricing.price_maker_update(&MakerPricingContext {
            route: &route,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            target_block: timing_decision.target_block,
            valid_until_block: timing_decision.valid_until_block,
            gas_limit: initial_gas_limit,
            fastlane_available: target_fastlane,
        });
        let (lane_name, gas_limit, tip_wei, bid_wei) = if priced.use_fastlane {
            let gl = if self.cfg.gas.use_access_list {
                scaled.price_push_fastlane_access_list
            } else {
                scaled.price_push_fastlane
            };
            ("fastlane", gl, priced.priority_fee_wei, priced.fastlane_bid_wei)
        } else {
            let gl = if self.cfg.gas.use_access_list {
                scaled.price_push_access_list
            } else {
                scaled.price_push_direct
            };
            let name = match &route {
                UpdateRoute::UrgentPgaFallback { .. } | UpdateRoute::UrgentFastLane { .. } => "pga_fallback",
                _ => "regular",
            };
            (name, gl, priced.priority_fee_wei, 0)
        };
        let bid_mon = (bid_wei as f64) / 1e18;
        let gas_cost_mon = ((gas_limit as f64) * ((head.base_fee_wei.saturating_add(tip_wei)) as f64)) / 1e18;
        let (seq, total_pushes) = {
            let mut vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
            vs.price_sequence = next_price_sequence(vs.price_sequence);
            vs.posted_block = Some(head.block_number);
            vs.prices_usd = Some(plan.prices_usd.clone());
            vs.sides_mask = Some(plan.sides_mask);
            vs.sim_price_pushes = vs.sim_price_pushes.saturating_add(1);
            vs.sim_gas_mon_spent += gas_cost_mon;
            vs.sim_fastlane_bids_mon += bid_mon;
            (vs.price_sequence, vs.sim_price_pushes)
        };
        self.metrics.on_maker_price_push(
            lane_name,
            gas_limit,
            bid_wei,
            tip_wei,
            plan.sides_mask,
            true,
        );
        let summary: Vec<String> = snap
            .tokens
            .iter()
            .enumerate()
            .map(|(i, tok)| {
                let sym = token_symbol_for_addr(&self.cfg, tok.address);
                format!("{sym}=${:.4}", plan.prices_usd[i])
            })
            .collect();
        info!(
            mode = "local",
            lane = lane_name,
            reason = ?route,
            seq,
            total_sim_pushes = total_pushes,
            block = head.block_number,
            sides = format!("0x{:x}", plan.sides_mask),
            gas_limit,
            est_gas_mon = format!("{:.5}", gas_cost_mon),
            est_bid_mon = format!("{:.4}", bid_mon),
            marks = %summary.join(", "),
            "[SHADOW-LOCAL] simulated Maker price push (no tx sent)"
        );
    }

    /// Periodic simulated Maker swaps for BOTH shadow modes:
    /// - `ShadowMode::Onchain`: executes real onchain `PropAMM.shadowSimulateSwap` `eth_call`s
    ///   against the live updated onchain valuations, inventory, risk, wrappers, and caps.
    /// - `ShadowMode::Local`: computes local simulated two-way Maker quotes from virtual posted
    ///   Monte valuations + configured spreads and prints cumulative virtual cost/PnL telemetry.
    async fn run_shadow_probes(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let probe_usd = self.cfg.shadow.probe_usd;
        // Build up to 6 representative directed probe pairs (explicit taker pairs first, else anchor<->other).
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        for tp in &self.cfg.taker.pairs {
            let i_opt = self
                .cfg
                .find_token_config(&tp.token_in)
                .and_then(|t| parse_address(&t.address).ok())
                .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
            let o_opt = self
                .cfg
                .find_token_config(&tp.token_out)
                .and_then(|t| parse_address(&t.address).ok())
                .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
            if let (Some(i), Some(o)) = (i_opt, o_opt)
                && i != o
                && !pairs.contains(&(i, o))
            {
                pairs.push((i, o));
            }
        }
        if pairs.is_empty() && snap.token_count >= 2 {
            for j in 1..snap.token_count.min(4) {
                pairs.push((0, j));
                pairs.push((j, 0));
            }
        }
        pairs.truncate(6);

        match self.shadow_mode {
            ShadowMode::Onchain => {
                let block_tag = head.block_tag();
                for (in_idx, out_idx) in pairs {
                    let tok_in = &snap.tokens[in_idx];
                    let tok_out = &snap.tokens[out_idx];
                    let Some(px_in) = tok_in.price_usd.filter(|p| p.is_finite() && *p > 0.0) else {
                        continue;
                    };
                    let Some(px_out) = tok_out.price_usd.filter(|p| p.is_finite() && *p > 0.0) else {
                        continue;
                    };
                    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
                    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
                    let amount_in_raw = ((probe_usd / px_in) * in_scale)
                        .floor()
                        .clamp(1.0, u128::MAX as f64) as u128;
                    let sym_in = token_symbol_for_addr(&self.cfg, tok_in.address);
                    let sym_out = token_symbol_for_addr(&self.cfg, tok_out.address);
                    match self
                        .rpc
                        .read_shadow_simulate_swap_at(
                            self.prop_amm,
                            tok_in.address,
                            tok_out.address,
                            amount_in_raw,
                            &block_tag,
                        )
                        .await
                    {
                        Ok(res) => {
                            let amt_in_h = (amount_in_raw as f64) / in_scale;
                            let amt_out_h = (res.amount_out as f64) / out_scale;
                            let fair_out_h = amt_in_h * (px_in / px_out);
                            let eff_spread_bps = if fair_out_h > 0.0 {
                                ((fair_out_h - amt_out_h) / fair_out_h) * 10_000.0
                            } else {
                                0.0
                            };
                            let age_blocks = head.block_number.saturating_sub(res.last_posted_block);
                            let pair_label = format!("{sym_in}->{sym_out}");
                            self.metrics.on_shadow_swap_probe(
                                &pair_label,
                                (res.notional_usd_wad as f64) / 1e18,
                                eff_spread_bps,
                                res.passes_quote_caps && res.passes_settle_caps,
                            );
                            info!(
                                mode = "onchain",
                                pair = %pair_label,
                                block = head.block_number,
                                amount_in = format!("{:.4}", amt_in_h),
                                amount_out = format!("{:.6}", amt_out_h),
                                notional_usd = format!("{:.2}", (res.notional_usd_wad as f64) / 1e18),
                                eff_spread_bps = format!("{:.2}", eff_spread_bps),
                                base_spread_bps = format!("{:.2}", (res.spread_units as f64) / 100.0),
                                friction_bps = format!("{:.2}", (res.friction_units as f64) / 100.0),
                                penalty_usd = format!("{:.4}", (res.penalty_usd_wad as f64) / 1e18),
                                wrapper_usd = format!("{:.4}", (res.wrapper_cost_usd_wad as f64) / 1e18),
                                age_blocks,
                                pair_enabled = res.pair_enabled,
                                quote_caps_ok = res.passes_quote_caps,
                                settle_caps_ok = res.passes_settle_caps,
                                "[SHADOW-ONCHAIN] simulated Maker swap (real onchain shadowSimulateSwap)"
                            );
                        }
                        Err(err) => {
                            warn!(
                                mode = "onchain",
                                pair = %format!("{sym_in}->{sym_out}"),
                                block = head.block_number,
                                error = %err,
                                "[SHADOW-ONCHAIN] shadowSimulateSwap unavailable (awaiting initial risk/wrapper/price push?)"
                            );
                        }
                    }
                }
            }
            ShadowMode::Local => {
                let vs = self.virtual_shadow.lock().expect("virtual_shadow lock").clone();
                let Some(prices) = vs.prices_usd.as_ref() else {
                    info!(
                        mode = "local",
                        block = head.block_number,
                        "[SHADOW-LOCAL] waiting for live Monte valuations before simulating Maker quotes"
                    );
                    return;
                };
                for (in_idx, out_idx) in pairs {
                    let tok_in = &snap.tokens[in_idx];
                    let tok_out = &snap.tokens[out_idx];
                    let px_in = prices.get(in_idx).copied().unwrap_or(0.0);
                    let px_out = prices.get(out_idx).copied().unwrap_or(0.0);
                    if px_in <= 0.0 || px_out <= 0.0 {
                        continue;
                    }
                    let sym_in = token_symbol_for_addr(&self.cfg, tok_in.address);
                    let sym_out = token_symbol_for_addr(&self.cfg, tok_out.address);
                    let bid_bps = (tok_in.bid_spread_units as f64) / 100.0;
                    let ask_bps = (tok_out.ask_spread_units as f64) / 100.0;
                    let cat_in_bps = snap
                        .categories
                        .get(usize::from(tok_in.category))
                        .map(|c| (c.category_spread_units as f64) / 100.0)
                        .unwrap_or(0.0);
                    let cat_out_bps = if tok_out.category != tok_in.category {
                        snap.categories
                            .get(usize::from(tok_out.category))
                            .map(|c| (c.category_spread_units as f64) / 100.0)
                            .unwrap_or(0.0)
                    } else {
                        0.0
                    };
                    let pair_spread_bps = self
                        .cfg
                        .monte
                        .pair_spreads_bps
                        .get(&format!("{sym_in}/{sym_out}"))
                        .or_else(|| self.cfg.monte.pair_spreads_bps.get(&format!("{sym_out}/{sym_in}")))
                        .copied()
                        .unwrap_or(0.0);
                    let vol_bps = ((tok_in.volume_rate_units as f64) / 100.0) * (probe_usd / 1_000.0);
                    let age_blocks = vs
                        .posted_block
                        .map(|b| head.block_number.saturating_sub(b))
                        .unwrap_or(0);
                    let widen_bps = (age_blocks as f64) * self.cfg.risk.widen_per_block_bps;
                    let total_bps = bid_bps + ask_bps + cat_in_bps + cat_out_bps + pair_spread_bps + vol_bps + widen_bps;
                    let amt_in_h = probe_usd / px_in;
                    let sim_out_h = (probe_usd / px_out) * (1.0 - total_bps / 10_000.0).max(0.0);

                    // Evaluate actual token & category inventory caps from `snap` (synthetic pools have INFINITY caps;
                    // real deployed pools with cap=0 accurately report `caps_ok = false`!).
                    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
                    let add_in_raw = (amt_in_h * in_scale).round().clamp(0.0, u128::MAX as f64) as u128;
                    let tok_cap = snap.token_cap_raw(in_idx);
                    let tok_cap_ok = tok_cap == u128::MAX || tok_in.physical_balance.saturating_add(add_in_raw) <= tok_cap;
                    let cat_cap_wad = snap.category_cap_usd_wad(usize::from(tok_in.category));
                    let cat_cap_ok = if cat_cap_wad == u128::MAX {
                        true
                    } else if cat_cap_wad == 0 {
                        false
                    } else {
                        let cat_cap_usd = (cat_cap_wad as f64) / 1e18;
                        let cur_cat_usd: f64 = snap
                            .tokens
                            .iter()
                            .enumerate()
                            .filter(|(_, t)| t.category == tok_in.category)
                            .map(|(idx, t)| {
                                let p = prices.get(idx).copied().unwrap_or(0.0);
                                (t.physical_balance as f64 / 10f64.powi(i32::from(t.decimals))) * p
                            })
                            .sum();
                        let delta_usd = if tok_in.category == tok_out.category {
                            (probe_usd - sim_out_h * px_out).max(0.0)
                        } else {
                            probe_usd
                        };
                        cur_cat_usd + delta_usd <= cat_cap_usd
                    };
                    let caps_ok = tok_cap_ok && cat_cap_ok;
                    let pair_label = format!("{sym_in}->{sym_out}");
                    self.metrics
                        .on_shadow_swap_probe(&pair_label, probe_usd, total_bps, caps_ok);
                    info!(
                        mode = "local",
                        pair = %pair_label,
                        amount_in = format!("{:.4}", amt_in_h),
                        sim_amount_out = format!("{:.6}", sim_out_h),
                        notional_usd = format!("{:.2}", probe_usd),
                        est_spread_bps = format!("{:.2}", total_bps),
                        caps_ok,
                        age_blocks,
                        total_sim_pushes = vs.sim_price_pushes,
                        est_total_gas_mon = format!("{:.4}", vs.sim_gas_mon_spent),
                        est_total_bids_mon = format!("{:.4}", vs.sim_fastlane_bids_mon),
                        sim_taker_fills = vs.sim_taker_fills,
                        sim_taker_net_usd = format!("{:.4}", vs.sim_taker_net_surplus_usd),
                        "[SHADOW-LOCAL] simulated Maker quote"
                    );
                }
            }
            ShadowMode::Off => {}
        }
    }

    async fn maybe_run_taker(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        if !self.taker.is_enabled() {
            return;
        }

        let can_bundle_prices = self.shadow_mode == ShadowMode::Off
            && self.cfg.taker.bundle_fresh_prices
            && {
                let trk = self.tracker.lock().expect("tracker lock");
                !trk.is_backed_off(LANE_PRICES) && trk.next_admissible_price_sequence(snap.price_sequence).is_some()
            };
        let Some(plan) = self
            .taker
            .plan_execution(&TakerPlanContext {
                cfg: &self.cfg,
                rpc: &self.rpc,
                leader: &self.leader,
                latest_head: &self.latest_head,
                latest_snap: &self.latest_snap,
                head,
                snap,
                prop_amm: self.prop_amm,
                wmon: self.wmon,
                valuations: &self.valuations,
                market_rates: &self.market_rates,
                shorts: &self.shorts,
                can_bundle_prices,
                shadow_mode: self.shadow_mode,
                pricing: self.pricing.as_ref(),
                timing: self.timing.as_ref(),
            })
            .await
        else {
            return;
        };

        // Publisher-level authorization guard: protects against buggy custom `TakerModule`s
        // returning `should_fire == false`, empty calldata, zero gas, or expired validity windows!
        if !plan.decision.should_fire
            || plan.outer_gas_limit == 0
            || plan.taker_calldata.is_empty()
            || plan.tokens_touched.is_empty()
            || plan.valid_until_block < plan.fresh_head.block_number
        {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                should_fire = plan.decision.should_fire,
                reason = plan.decision.reason,
                gas_limit = plan.outer_gas_limit,
                valid_until = plan.valid_until_block,
                head_block = plan.fresh_head.block_number,
                "publisher rejected unauthorized or malformed TakerExecutionPlan"
            );
            return;
        }

        // In BOTH Local and Onchain shadow modes, NEVER submit any real taker transaction!
        if self.shadow_mode != ShadowMode::Off {
            self.taker.on_attempt_dispatched(plan.pair_key);
            let (sim_fills, sim_net_total) = {
                let mut vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
                vs.sim_taker_fills = vs.sim_taker_fills.saturating_add(1);
                vs.sim_taker_net_surplus_usd += plan.decision.net_surplus_usd;
                (vs.sim_taker_fills, vs.sim_taker_net_surplus_usd)
            };
            let tag = if self.shadow_mode == ShadowMode::Local {
                "[SHADOW-LOCAL]"
            } else {
                "[SHADOW-ONCHAIN]"
            };
            let (route_name, payment_desc, bid_or_tip_mon) = match plan.decision.payment {
                TakerPayment::FastLane { bid_wei } => (
                    "taker_fastlane",
                    format!("fastlane_bid={:.5} MON", (bid_wei as f64) / 1e18),
                    (bid_wei as f64) / 1e18,
                ),
                TakerPayment::DirectPga { priority_fee_wei } => (
                    "taker_pga",
                    format!("pga_tip={:.2} gwei", (priority_fee_wei as f64) / 1e9),
                    ((u128::from(plan.outer_gas_limit).saturating_mul(priority_fee_wei)) as f64) / 1e18,
                ),
            };
            self.metrics.on_taker_attempt(
                &plan.pair_label,
                route_name,
                plan.expected_surplus_usd,
                plan.decision.net_surplus_usd,
                bid_or_tip_mon,
                true,
            );
            info!(
                module = self.taker.name(),
                mode = %self.shadow_mode,
                route = route_name,
                pair = %plan.pair_label,
                amount_in_raw = plan.amount_in_raw,
                expected_gross_out = format!("{:.6}", plan.expected_gross_out_human),
                expected_net_out = format!("{:.6}", plan.expected_net_out_human),
                planned_min_out_raw = plan.planned_min_amount_out_raw,
                protocol_fee_usd = format!("{:.4}", plan.protocol_fee_usd),
                expected_surplus_usd = format!("{:.4}", plan.expected_surplus_usd),
                gas_hurdle_usd = format!("{:.4}", plan.decision.min_gas_hurdle_usd),
                net_surplus_usd = format!("{:.4}", plan.decision.net_surplus_usd),
                payment = %payment_desc,
                outer_gas_limit = plan.outer_gas_limit,
                onchain_sized = plan.used_onchain_sizing,
                total_sim_fills = sim_fills,
                cum_sim_net_usd = format!("{:.4}", sim_net_total),
                "{tag} simulated taker fill (trades disabled; no taker tx sent)"
            );
            return;
        }

        let valid_until_block = plan.valid_until_block;
        // Re-check latest pool state against generation/pause right before reserving & submitting.
        let latest_snap = self.latest_snap.read().expect("latest_snap lock").clone();
        if latest_snap.paused
            || latest_snap.taker_contract == [0u8; 20]
            || (latest_snap.registry_generation != 0
                && latest_snap.registry_generation != snap.registry_generation)
        {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                "aborting taker submission: pool paused, unset takerContract, or generation changed"
            );
            return;
        }
        let canon_price_seq = if latest_snap.registry_generation == snap.registry_generation {
            latest_snap.price_sequence
        } else {
            snap.price_sequence
        };

        // Optionally bundle the exact coherent post-HTTP PricePlan via `PropAMM.executeTakerWithPrices`,
        // using atomic sequence reservation so Maker & Taker never collide on the same sequence!
        // NEVER silently downgrade a price-dependent taker trade to plain `executeTaker`!
        let mut bundled_reservation_id: Option<u64> = None;
        let prop_amm_calldata = if let Some(price_plan) = plan.bundled_price_plan {
            let reserved = {
                let mut trk = self.tracker.lock().expect("tracker lock");
                if trk.is_backed_off(LANE_PRICES) {
                    None
                } else {
                    trk.reserve_price_sequence(
                        canon_price_seq,
                        snap.registry_generation,
                        valid_until_block,
                        plan.fresh_head.block_number,
                        price_plan.sides_mask,
                        price_plan.prices_usd.clone(),
                    )
                }
            };
            if let Some((res_id, seq)) = reserved {
                if let Ok(valid_until_u32) = u32::try_from(valid_until_block)
                    && let Ok(packed_prices) = pack_prices_payload(
                        seq,
                        true,
                        price_plan.sides_mask,
                        snap.registry_generation,
                        valid_until_u32,
                        &price_plan.packed_prices,
                    )
                {
                    bundled_reservation_id = Some(res_id);
                    encode_execute_taker_with_prices_call(
                        &plan.tokens_touched,
                        &plan.taker_calldata,
                        &packed_prices,
                        0,
                    )
                } else {
                    self.tracker.lock().expect("tracker lock").cancel_price_reservation(res_id);
                    if plan.requires_bundled_prices {
                        warn!(
                            module = self.taker.name(),
                            pair = %plan.pair_label,
                            "aborting price-dependent taker tx: failed packing bundled prices"
                        );
                        return;
                    }
                    encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
                }
            } else if plan.requires_bundled_prices {
                warn!(
                    module = self.taker.name(),
                    pair = %plan.pair_label,
                    "aborting price-dependent taker tx: bundled price sequence unavailable"
                );
                return;
            } else {
                encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
            }
        } else if plan.requires_bundled_prices {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                "aborting price-dependent taker tx: no bundled price plan"
            );
            return;
        } else {
            encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
        };

        let (tx_route, tip_wei, route_name, bid_or_tip_mon) = match plan.decision.payment {
            TakerPayment::FastLane { bid_wei } => {
                let fl_expiry_block = valid_until_block.max(plan.target_block);
                (
                    TxRouteIntent::FastLaneBid {
                        auction_address: self.fastlane_auction,
                        bid_wei,
                        expiry_block: fl_expiry_block,
                    },
                    plan.min_pga_tip_wei,
                    "taker_fastlane",
                    (bid_wei as f64) / 1e18,
                )
            }
            TakerPayment::DirectPga { priority_fee_wei } => (
                TxRouteIntent::DirectPga,
                priority_fee_wei,
                "taker_pga",
                ((u128::from(plan.outer_gas_limit).saturating_mul(priority_fee_wei)) as f64) / 1e18,
            ),
        };
        let fee_cap = base_fee_cap(
            plan.fresh_head.base_fee_wei,
            self.cfg.gas.base_fee_headroom_blocks,
        )
        .saturating_add(tip_wei)
        .max(tip_wei);

        let pub_lane = bundled_reservation_id.map(|_| LANE_PRICES);
        let exec_req = TxExecutionRequest {
            kind: TxKind::TakerSwap,
            route: tx_route,
            target_contract: self.prop_amm,
            calldata: prop_amm_calldata,
            value_wei: 0,
            gas_limit: plan.outer_gas_limit,
            priority_fee_wei: tip_wei,
            max_fee_per_gas_wei: fee_cap,
            max_effective_tip_cap: Some(plan.decision.max_allowed_tip_wei),
            access_list: Vec::new(),
            head_block: plan.fresh_head.block_number,
            target_block: plan.target_block,
        };
        match self
            .submit_updater_tx(
                exec_req,
                pub_lane,
                Some(TakerPairMeta {
                    key: plan.pair_key,
                    label: plan.pair_label.clone(),
                }),
            )
            .await
        {
            Ok(rcpt) => {
                if let Some(res_id) = bundled_reservation_id {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.commit_price_reservation(res_id, rcpt.tx_hash);
                }
                // Only set pair cooldown on broadcast; backoff reset waits for confirmed receipt!
                self.taker.on_attempt_dispatched(plan.pair_key);
                self.metrics.on_taker_attempt(
                    &plan.pair_label,
                    route_name,
                    plan.expected_surplus_usd,
                    plan.decision.net_surplus_usd,
                    bid_or_tip_mon,
                    false,
                );
                info!(
                    module = self.taker.name(),
                    route = route_name,
                    pair = %plan.pair_label,
                    amount_in = plan.amount_in_raw,
                    expected_surplus_usd = format!("{:.4}", plan.expected_surplus_usd),
                    net_surplus_usd = format!("{:.4}", plan.decision.net_surplus_usd),
                    gas_limit = plan.outer_gas_limit,
                    onchain_sized = plan.used_onchain_sizing,
                    tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
                    "submitted taker transaction"
                );
            }
            Err(err) => {
                if let Some(res_id) = bundled_reservation_id {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.cancel_price_reservation(res_id);
                }
                self.taker.on_dispatch_error(plan.pair_key);
                warn!(
                    module = self.taker.name(),
                    route = route_name,
                    pair = %plan.pair_label,
                    error = %err,
                    "taker submission failed"
                );
            }
        }
    }

    async fn publish_risk(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let block_tag = head.block_tag();

        // Read all configured onchain lending liabilities concurrently pinned to the EXACT same block_tag!
        // Unlisted Neverland tokens (e.g. xStocks) return 0 cleanly; any actual RPC/ABI error fails closed!
        let mut onchain_debt_by_addr: HashMap<[u8; 20], f64> = HashMap::new();
        if matches!(self.cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
            if self.cfg.risk.neverland_enabled && snap.neverland_provider != [0u8; 20] {
                let mut set: JoinSet<Result<([u8; 20], u8, u128)>> = JoinSet::new();
                for tok in &snap.tokens {
                    let rpc = self.rpc.clone();
                    let provider = snap.neverland_provider;
                    let asset = tok.address;
                    let decimals = tok.decimals;
                    let prop_amm = self.prop_amm;
                    let tag = block_tag.clone();
                    let blk = head.block_number;
                    set.spawn(async move {
                        let raw = rpc
                            .read_neverland_variable_debt_at(provider, asset, prop_amm, &tag)
                            .await
                            .with_context(|| {
                                format!(
                                    "Neverland debt RPC failed for token {} at block {}",
                                    format_address(&asset),
                                    blk
                                )
                            })?;
                        Ok((asset, decimals, raw))
                    });
                }
                while let Some(joined) = set.join_next().await {
                    let (asset, decimals, raw_debt) = joined.context("Neverland debt task panicked")??;
                    if raw_debt > 0 {
                        let units = (raw_debt as f64) / 10f64.powi(i32::from(decimals));
                        *onchain_debt_by_addr.entry(asset).or_default() += units;
                    }
                }
            }
            if self.cfg.risk.euler_enabled && snap.euler_evc != [0u8; 20] {
                let vaults = self
                    .rpc
                    .read_euler_vaults_at(self.prop_amm, &block_tag)
                    .await
                    .context("Euler getEulerVaults() RPC failed")?;
                type EulerDebtTask = Result<([u8; 20], [u8; 20], u128)>;
                let mut set: JoinSet<EulerDebtTask> = JoinSet::new();
                for vault in vaults {
                    let rpc = self.rpc.clone();
                    let prop_amm = self.prop_amm;
                    let tag = block_tag.clone();
                    set.spawn(async move {
                        let (asset, raw_debt) = rpc
                            .read_euler_vault_debt_at(vault, prop_amm, &tag)
                            .await
                            .with_context(|| {
                                format!("Euler debt RPC failed for vault {}", format_address(&vault))
                            })?;
                        Ok((vault, asset, raw_debt))
                    });
                }
                while let Some(joined) = set.join_next().await {
                    let (vault, asset, raw_debt) = joined.context("Euler debt task panicked")??;
                    let tok = snap.tokens.iter().find(|t| t.address == asset).ok_or_else(|| {
                        anyhow!(
                            "Euler vault {} debt asset {} is not in active registry",
                            format_address(&vault),
                            format_address(&asset)
                        )
                    })?;
                    if raw_debt > 0 {
                        let units = (raw_debt as f64) / 10f64.powi(i32::from(tok.decimals));
                        *onchain_debt_by_addr.entry(asset).or_default() += units;
                    }
                }
            }
        }

        let risk_seq = snap.risk_sequence.saturating_add(1);
        let risk_input = build_risk_input(
            &self.cfg,
            snap,
            &self.valuations,
            &self.shorts,
            &onchain_debt_by_addr,
            risk_seq,
        )?;
        let payload = pack_risk_params_payload(&risk_input)?;
        let calldata = encode_single_bytes_call("pushRiskParams(bytes)", &payload);

        // Calibrate risk gas ONCE per registry_generation instead of calling eth_estimateGas every 15s!
        if self.last_risk_calibrated_gen.load(Ordering::Acquire) != snap.registry_generation {
            let first_sender = self.sender_pool.as_ref().and_then(|pool_arc| {
                let pool = pool_arc.lock().expect("sender pool lock");
                pool.addresses().first().copied()
            });
            if let Some(from) = first_sender
                && let Ok(est) = self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await {
                    {
                        let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                        scaler.observe_risk_gas(snap.registry_generation, est);
                    }
                    self.last_risk_calibrated_gen
                        .store(snap.registry_generation, Ordering::Release);
                }
        }
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler
                .compute(snap.registry_generation, snap.token_count, snap.category_count)
                .risk_push
        };
        let fee = self.pricing.price_maintenance_tx(&MaintenancePricingContext {
            kind: MaintenanceTxKind::RiskParams,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            gas_limit,
        });
        let rcpt = self
            .submit_updater_tx(
                TxExecutionRequest {
                    kind: TxKind::MakerRisk,
                    route: TxRouteIntent::DirectPga,
                    target_contract: self.prop_amm,
                    calldata,
                    value_wei: 0,
                    gas_limit,
                    priority_fee_wei: fee.priority_fee_wei,
                    max_fee_per_gas_wei: fee.max_fee_per_gas_wei,
                    max_effective_tip_cap: None,
                    access_list: Vec::new(),
                    head_block: head.block_number,
                    target_block: head.block_number + 1,
                },
                Some(LANE_RISK),
                None,
            )
            .await?;
        {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.pending_risk = Some(PendingLaneTx {
                tx_hash: rcpt.tx_hash,
                sequence: risk_seq,
                registry_generation: snap.registry_generation,
                submitted_at: Instant::now(),
            });
        }
        self.pending_capital_risk_refresh
            .store(false, Ordering::Release);
        info!(
            tokens = snap.token_count,
            categories = snap.category_count,
            risk_seq,
            lending_seq = snap.lending_sequence,
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted PropAMM risk params"
        );
        Ok(())
    }

    async fn publish_wrappers(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let wrapper_seq = snap.wrapper_sequence.saturating_add(1);
        let wrapper_input = build_wrapper_input(&self.cfg, snap, wrapper_seq)?;
        let payload = pack_wrapper_params_payload(&wrapper_input)?;
        let calldata = encode_single_bytes_call("pushWrapperParams(bytes)", &payload);

        let first_sender = self.sender_pool.as_ref().and_then(|pool_arc| {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.addresses().first().copied()
        });
        if let Some(from) = first_sender
            && let Ok(est) = self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await {
                let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                scaler.observe_wrapper_gas(snap.registry_generation, est);
            }
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler
                .compute(snap.registry_generation, snap.token_count, snap.category_count)
                .wrapper_push
        };
        let fee = self.pricing.price_maintenance_tx(&MaintenancePricingContext {
            kind: MaintenanceTxKind::WrapperParams,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            gas_limit,
        });
        let rcpt = self
            .submit_updater_tx(
                TxExecutionRequest {
                    kind: TxKind::MakerWrappers,
                    route: TxRouteIntent::DirectPga,
                    target_contract: self.prop_amm,
                    calldata,
                    value_wei: 0,
                    gas_limit,
                    priority_fee_wei: fee.priority_fee_wei,
                    max_fee_per_gas_wei: fee.max_fee_per_gas_wei,
                    max_effective_tip_cap: None,
                    access_list: Vec::new(),
                    head_block: head.block_number,
                    target_block: head.block_number + 1,
                },
                Some(LANE_WRAPPERS),
                None,
            )
            .await?;
        {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.pending_wrapper = Some(PendingLaneTx {
                tx_hash: rcpt.tx_hash,
                sequence: wrapper_seq,
                registry_generation: snap.registry_generation,
                submitted_at: Instant::now(),
            });
        }
        info!(
            tokens = snap.token_count,
            wrapper_seq,
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted PropAMM wrapper params"
        );
        Ok(())
    }

    async fn maybe_sync_xstock_multipliers(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let block_tag = head.block_tag();
        let mut stale = Vec::new();
        for tok in &snap.tokens {
            if !tok.is_rebasing {
                continue;
            }
            // Isolate per-issuer read failures so one failing issuer never blocks syncing other xStocks!
            match self.rpc.read_xstock_issuer_multiplier_at(tok.address, &block_tag).await {
                Ok(issuer) => {
                    if issuer != 0 && issuer != tok.stored_multiplier {
                        stale.push(tok.address);
                    }
                }
                Err(err) => {
                    warn!(
                        token = %format_address(&tok.address),
                        error = %err,
                        "failed reading xStock issuer multiplier; skipping this token"
                    );
                }
            }
        }
        if stale.is_empty() {
            return Ok(());
        }
        let calldata = encode_sync_multipliers_call(&stale);
        let first_sender = self.sender_pool.as_ref().and_then(|pool_arc| {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.addresses().first().copied()
        });
        let live_est = if let Some(from) = first_sender {
            match self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await {
                Ok(est) => {
                    let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                    scaler.observe_xstock_sync_gas(snap.registry_generation, stale.len(), est);
                    Some(est)
                }
                Err(err) => {
                    warn!(error = %err, "xStock syncMultipliers eth_estimateGas failed; using scaled formula");
                    None
                }
            }
        } else {
            None
        };
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute_xstock_sync_limit(snap.registry_generation, stale.len(), live_est)
        };
        let fee = self.pricing.price_maintenance_tx(&MaintenancePricingContext {
            kind: MaintenanceTxKind::XStockMultiplierSync,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            gas_limit,
        });
        let rcpt = self
            .submit_updater_tx(
                TxExecutionRequest {
                    kind: TxKind::XStockMultiplierSync,
                    route: TxRouteIntent::DirectPga,
                    target_contract: self.prop_amm,
                    calldata,
                    value_wei: 0,
                    gas_limit,
                    priority_fee_wei: fee.priority_fee_wei,
                    max_fee_per_gas_wei: fee.max_fee_per_gas_wei,
                    max_effective_tip_cap: None,
                    access_list: Vec::new(),
                    head_block: head.block_number,
                    target_block: head.block_number + 1,
                },
                None,
                None,
            )
            .await?;
        info!(
            count = stale.len(),
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted xStock syncMultipliers"
        );
        Ok(())
    }

    /// Write-ahead durable least-privilege `gasRefiller` refill & native-reserve maintenance cycle.
    ///
    /// Executes updater top-ups in ONE atomic `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)`
    /// transaction signed by `gasRefiller` (keeping the root `admin` key off hot servers).
    /// Persists the exact signed tx + nonce to disk BEFORE broadcast, and if baseFee spikes or the
    /// tx stalls unmined at the same nonce, replaces that EXACT nonce with >=15% bumped fees so a
    /// pending refill can neither wedge nor double-fund updaters.
    async fn maybe_run_refill(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let Some(refiller) = self.gas_refiller_signer.as_ref() else {
            return Ok(());
        };
        let state_path = PathBuf::from(&self.cfg.senders.refill.state_file);
        let block_tag = head.block_tag();

        let refiller_native_wei = self.rpc.get_balance_at(refiller.address(), &block_tag).await?;
        if refiller_native_wei < 500_000_000_000_000_000 {
            warn!(
                gas_refiller = %format_address(&refiller.address()),
                balance_mon = (refiller_native_wei as f64) / 1e18,
                "gasRefiller EOA MON balance is low (< 0.5 MON); top up so refills and reserve maintenance can execute"
            );
        }

        let (native_floor_wei, native_target_wei) = self
            .rpc
            .read_native_reserve_config_at(self.prop_amm, &block_tag)
            .await?;
        let contract_wmon_wei = if self.wmon != [0u8; 20] {
            self.rpc
                .read_erc20_balance_at(self.wmon, self.prop_amm, &block_tag)
                .await?
        } else {
            0
        };

        let mut plan = match RefillPlan::load(&state_path)? {
            Some(existing) if !existing.completed => {
                if !existing.matches_scope(self.cfg.chain.chain_id, &self.prop_amm, &refiller.address()) {
                    bail!(
                        "refill state file {} belongs to another chain/pool/refiller (chain={}, pool={}, refiller={}); refusing to resume",
                        state_path.display(),
                        existing.chain_id,
                        existing.prop_amm_hex,
                        existing.refiller_hex
                    );
                }
                existing
            }
            _ => {
                // Require EVERY updater EOA snapshot to succeed before planning!
                if !self.poll_senders_rpc(head.block_number, true).await {
                    bail!("skipping refill planning: one or more updater EOA RPC snapshots failed");
                }
                let Some(pool_arc) = self.sender_pool.as_ref() else {
                    return Ok(());
                };
                let statuses = {
                    let pool = pool_arc.lock().expect("sender pool lock");
                    pool.statuses()
                };
                let updaters: Vec<([u8; 20], u128)> = statuses.iter().map(|s| (s.address, s.balance_wei)).collect();
                let attempt_id = format!("refill-{}-{}", head.block_number, chrono::Utc::now().timestamp());

                let Some(new_plan) = build_refill_plan(
                    attempt_id,
                    &RefillInputs {
                        chain_id: self.cfg.chain.chain_id,
                        prop_amm: self.prop_amm,
                        refiller: refiller.address(),
                        trigger_wei: mon_to_wei(self.cfg.senders.refill.trigger_mon),
                        target_wei: mon_to_wei(self.cfg.senders.refill.target_mon),
                        refiller_gas_reserve_wei: mon_to_wei(self.cfg.senders.refill.refiller_gas_reserve_mon),
                        refiller_native_wei,
                        contract_native_wei: snap.native_balance_wei,
                        contract_native_floor_wei: native_floor_wei,
                        contract_wmon_wei,
                        updaters,
                    },
                ) else {
                    // No updater needs a refill -> check if PropAMM native bid reserve needs topping up via WMON unwrap!
                    if self.cfg.senders.refill.maintain_native_reserve
                        && native_target_wei > 0
                        && snap.native_balance_wei < native_target_wei
                        && contract_wmon_wei > 0
                    {
                        self.maybe_maintain_native_reserve(refiller, head).await?;
                    }
                    return Ok(());
                };
                new_plan.save(&state_path)?;
                new_plan
            }
        };

        // Build exact atomic `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)` calldata
        let mut recipient_addrs = Vec::with_capacity(plan.recipients.len());
        let mut recipient_amts = Vec::with_capacity(plan.recipients.len());
        for r in &plan.recipients {
            recipient_addrs.push(parse_address(&r.to_hex)?);
            recipient_amts.push(r.amount_wei.parse::<u128>().unwrap_or(0));
        }
        let msg_value_wei: u128 = plan.msg_value_wei.parse().unwrap_or(0);
        let unwrap_wmon_wei: u128 = plan.unwrap_wmon_wei.parse().unwrap_or(0);
        let calldata = encode_refill_updaters_call(&recipient_addrs, &recipient_amts, unwrap_wmon_wei)?;

        // Dynamic gas limit from preflight estimate (fallback conservative formula scales with recipient count)
        let fallback_gas = 140_000u64.saturating_add((recipient_addrs.len() as u64).saturating_mul(35_000));
        let gas_limit = match self
            .rpc
            .estimate_gas(refiller.address(), self.prop_amm, &calldata, msg_value_wei, &[])
            .await
        {
            Ok(est) => (((est as f64) * 1.25).ceil() as u64).max(120_000),
            Err(err) => {
                if plan.pending_tx.is_none() {
                    // Fresh plan fails preflight -> abandon cleanly with ZERO gas spent!
                    abandon_refill_plan(
                        &mut plan,
                        &state_path,
                        &format!("refillUpdaters preflight estimateGas failed: {err}"),
                    )?;
                    bail!("refillUpdaters preflight failed (plan cleared): {err}");
                }
                fallback_gas
            }
        };

        let tx_hash = self
            .execute_durable_refill_tx(
                refiller,
                head,
                &state_path,
                &mut plan,
                calldata,
                msg_value_wei,
                gas_limit,
            )
            .await?;

        plan.pending_tx = None;
        plan.confirmed_tx_hash = Some(format!("0x{}", hex::encode(tx_hash)));
        plan.completed = true;
        plan.save(&state_path)?;

        // Refresh every funded updater EOA in SenderPool so newly funded updaters become usable immediately!
        if let Some(pool_arc) = self.sender_pool.as_ref() {
            for addr in &recipient_addrs {
                if let Ok(acct) = self.rpc.get_account_snapshot(*addr, head.block_number).await {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.reconcile_rpc_snapshot(acct);
                } else {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.mark_needs_balance_refresh(*addr);
                }
            }
        }
        info!(
            attempt = %plan.attempt_id,
            recipients = recipient_addrs.len(),
            unwrap_wmon_mon = (unwrap_wmon_wei as f64) / 1e18,
            tx = %format!("0x{}", hex::encode(tx_hash)),
            "completed atomic durable gasRefiller updater refill"
        );
        Ok(())
    }

    /// Calls `PropAMM.maintainNativeReserve()` via `gasRefiller` to unwrap WMON up to
    /// `nativeBidReserveTarget` inside `PropAMM` (zero funds leave the contract).
    async fn maybe_maintain_native_reserve(&self, refiller: &LocalSigner, head: &BlockHead) -> Result<()> {
        let calldata = encode_maintain_native_reserve_call();
        let est = match self
            .rpc
            .estimate_gas(refiller.address(), self.prop_amm, &calldata, 0, &[])
            .await
        {
            Ok(g) => g,
            Err(err) => {
                warn!(error = %err, "maintainNativeReserve preflight failed; skipping");
                return Ok(());
            }
        };
        let gas_limit = (((est as f64) * 1.25).ceil() as u64).max(100_000);
        let nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
        let tip = DefaultExecutionPricingModule::compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            1.0,
        );
        let fee_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks)
            .saturating_add(tip)
            .max(tip);
        let signed = refiller.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce,
            max_priority_fee_per_gas: tip,
            max_fee_per_gas: fee_cap,
            gas_limit,
            to: self.prop_amm,
            value: 0,
            data: calldata,
            access_list: Vec::new(),
        })?;
        let tx_hash = self.rpc.send_raw_transaction(&signed.raw_tx).await?;
        match self.wait_refill_receipt(tx_hash).await? {
            RefillReceiptOutcome::Confirmed => {
                info!(
                    tx = %format!("0x{}", hex::encode(tx_hash)),
                    "maintained PropAMM native bid reserve via maintainNativeReserve()"
                );
            }
            RefillReceiptOutcome::Reverted => {
                warn!(tx = %format!("0x{}", hex::encode(tx_hash)), "maintainNativeReserve() reverted");
            }
            RefillReceiptOutcome::TimedOut => {
                warn!(tx = %format!("0x{}", hex::encode(tx_hash)), "maintainNativeReserve() receipt timed out");
            }
        }
        Ok(())
    }

    /// Executes the atomic `refillUpdaters` transaction with write-ahead persistence BEFORE broadcast,
    /// exact receipt/nonce reconciliation on resume, AND same-nonce >=15% fee-bump replacement if
    /// baseFee spiked or the previous tx stalled unmined (preventing both double-sends and fee wedges).
    #[allow(clippy::too_many_arguments)]
    async fn execute_durable_refill_tx(
        &self,
        refiller: &LocalSigner,
        head: &BlockHead,
        state_path: &std::path::Path,
        plan: &mut RefillPlan,
        calldata: Vec<u8>,
        value_wei: u128,
        gas_limit: u64,
    ) -> Result<[u8; 32]> {
        let now_unix = chrono::Utc::now().timestamp();
        let desired_tip = DefaultExecutionPricingModule::compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            1.0,
        );
        let desired_fee_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks)
            .saturating_add(desired_tip)
            .max(desired_tip);

        // Case A: Reconcile an already-persisted pending refill tx from an earlier run/timeout!
        if let Some(existing) = plan.pending_tx.clone() {
            let hash_bytes = hex::decode(existing.tx_hash.trim_start_matches("0x"))?;
            if hash_bytes.len() == 32 {
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&hash_bytes);
                if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                    if rcpt.status {
                        return Ok(hash);
                    }
                    plan.pending_tx = None;
                    abandon_refill_plan(plan, state_path, &format!("pending refill tx reverted: {}", existing.tx_hash))?;
                    bail!("pending refill tx reverted (plan cleared for re-planning): {}", existing.tx_hash);
                }
                let latest_nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
                if latest_nonce > existing.nonce {
                    if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                        if rcpt.status {
                            return Ok(hash);
                        }
                        plan.pending_tx = None;
                        abandon_refill_plan(plan, state_path, &format!("refill tx reverted after nonce advance: {}", existing.tx_hash))?;
                        bail!("pending refill tx reverted (plan cleared): {}", existing.tx_hash);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Some(rcpt) = self.rpc.get_receipt(hash).await?
                        && rcpt.status {
                            return Ok(hash);
                        }
                    // Another tx consumed this refiller nonce so our signed tx can never mine -> abandon safely!
                    plan.pending_tx = None;
                    abandon_refill_plan(
                        plan,
                        state_path,
                        &format!(
                            "gasRefiller nonce {} consumed externally (latest={latest_nonce}) without receipt for {}",
                            existing.nonce, existing.tx_hash
                        ),
                    )?;
                    bail!(
                        "gasRefiller nonce {} consumed externally (latest={latest_nonce}); cleared stale refill plan",
                        existing.nonce
                    );
                }

                // Nonce still unmined (`latest_nonce <= existing.nonce`)!
                // If baseFee spiked above saved max_fee_per_gas OR the tx stalled > 20s unmined,
                // replace the EXACT SAME NONCE with >=15% bumped fees (persisted to disk BEFORE broadcast)!
                let saved_fee: u128 = existing.max_fee_per_gas.parse().unwrap_or(0);
                let saved_tip: u128 = existing.max_priority_fee_per_gas.parse().unwrap_or(0);
                let fee_stale = saved_fee < desired_fee_cap;
                let tx_stalled = now_unix.saturating_sub(existing.submitted_at_unix) >= 20;

                if fee_stale || tx_stalled {
                    let bump_15 = |v: u128| v.saturating_mul(115).div_ceil(100).max(v.saturating_add(1));
                    let new_tip = desired_tip.max(bump_15(saved_tip));
                    let new_fee = desired_fee_cap.max(bump_15(saved_fee)).max(new_tip);
                    let signed = refiller.sign_eip1559(&Eip1559Tx {
                        chain_id: self.cfg.chain.chain_id,
                        nonce: existing.nonce,
                        max_priority_fee_per_gas: new_tip,
                        max_fee_per_gas: new_fee,
                        gas_limit,
                        to: self.prop_amm,
                        value: value_wei,
                        data: calldata,
                        access_list: Vec::new(),
                    })?;
                    let new_tx_hex = format!("0x{}", hex::encode(signed.tx_hash));
                    plan.pending_tx = Some(PendingRefillTx {
                        nonce: existing.nonce,
                        tx_hash: new_tx_hex.clone(),
                        raw_tx_hex: format!("0x{}", hex::encode(&signed.raw_tx)),
                        max_fee_per_gas: new_fee.to_string(),
                        max_priority_fee_per_gas: new_tip.to_string(),
                        submitted_at_unix: now_unix,
                    });
                    plan.save(state_path)?;
                    warn!(
                        nonce = existing.nonce,
                        old_tx = %existing.tx_hash,
                        new_tx = %new_tx_hex,
                        fee_stale,
                        tx_stalled,
                        "replacing unmined refill tx at exact same nonce with bumped fees"
                    );
                    let rep_hash = match self.rpc.send_raw_transaction(&signed.raw_tx).await {
                        Ok(h) => h,
                        Err(err) => {
                            let lower = err.to_string().to_ascii_lowercase();
                            if lower.contains("already known") || lower.contains("known transaction") {
                                signed.tx_hash
                            } else {
                                return Err(err);
                            }
                        }
                    };
                    return self.await_refill_outcome(plan, state_path, rep_hash, &new_tx_hex).await;
                }

                // Saved fees are still competitive & fresh -> idempotently rebroadcast exact signed tx!
                let raw_tx = hex::decode(existing.raw_tx_hex.trim_start_matches("0x"))?;
                if let Err(err) = self.rpc.send_raw_transaction(&raw_tx).await {
                    let msg = err.to_string().to_ascii_lowercase();
                    if !msg.contains("already known") && !msg.contains("known transaction") {
                        warn!(error = %err, tx = %existing.tx_hash, "rebroadcast of pending refill tx returned error; polling receipt");
                    }
                }
                return self
                    .await_refill_outcome(plan, state_path, hash, &existing.tx_hash)
                    .await;
            }
        }

        // Case B: Fresh refill tx -> sign, PERSIST TO DISK FIRST, then broadcast!
        let nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
        let signed = refiller.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce,
            max_priority_fee_per_gas: desired_tip,
            max_fee_per_gas: desired_fee_cap,
            gas_limit,
            to: self.prop_amm,
            value: value_wei,
            data: calldata,
            access_list: Vec::new(),
        })?;
        let tx_hex = format!("0x{}", hex::encode(signed.tx_hash));
        plan.pending_tx = Some(PendingRefillTx {
            nonce,
            tx_hash: tx_hex.clone(),
            raw_tx_hex: format!("0x{}", hex::encode(&signed.raw_tx)),
            max_fee_per_gas: desired_fee_cap.to_string(),
            max_priority_fee_per_gas: desired_tip.to_string(),
            submitted_at_unix: now_unix,
        });
        plan.save(state_path)?;

        let hash = match self.rpc.send_raw_transaction(&signed.raw_tx).await {
            Ok(h) => h,
            Err(err) => {
                let lower = err.to_string().to_ascii_lowercase();
                if lower.contains("already known") || lower.contains("known transaction") {
                    signed.tx_hash
                } else {
                    return Err(err);
                }
            }
        };
        self.await_refill_outcome(plan, state_path, hash, &tx_hex).await
    }

    async fn await_refill_outcome(
        &self,
        plan: &mut RefillPlan,
        state_path: &std::path::Path,
        hash: [u8; 32],
        tx_hex: &str,
    ) -> Result<[u8; 32]> {
        match self.wait_refill_receipt(hash).await? {
            RefillReceiptOutcome::Confirmed => Ok(hash),
            RefillReceiptOutcome::Reverted => {
                plan.pending_tx = None;
                abandon_refill_plan(plan, state_path, &format!("refill tx reverted: {tx_hex}"))?;
                bail!("refill tx reverted (plan cleared for re-planning): {tx_hex}")
            }
            RefillReceiptOutcome::TimedOut => {
                bail!("refill tx confirmation timed out: {tx_hex}")
            }
        }
    }

    async fn wait_refill_receipt(&self, hash: [u8; 32]) -> Result<RefillReceiptOutcome> {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                return Ok(if rcpt.status {
                    RefillReceiptOutcome::Confirmed
                } else {
                    RefillReceiptOutcome::Reverted
                });
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(RefillReceiptOutcome::TimedOut)
    }

    async fn submit_updater_tx(
        &self,
        req: TxExecutionRequest,
        publication_lane: Option<u8>,
        taker_pair: Option<TakerPairMeta>,
    ) -> Result<TxSubmissionReceipt> {
        if self.shadow_mode == ShadowMode::Local {
            bail!("refusing to submit onchain transaction in local shadow mode");
        }
        if self.shadow_mode == ShadowMode::Onchain && taker_pair.is_some() {
            bail!("refusing to submit live taker transaction in onchain shadow mode");
        }
        let pool_arc = self
            .sender_pool
            .as_ref()
            .ok_or_else(|| anyhow!("no updater sender pool available"))?;

        let exec_ctx = TxExecutionContext {
            chain_id: self.cfg.chain.chain_id,
            rpc: self.rpc.clone(),
            sender_pool: pool_arc.clone(),
        };
        let receipt = self.executor.execute(&exec_ctx, req).await?;

        {
            let mut inflight = self.in_flight_txs.lock().expect("in_flight_txs lock");
            inflight.insert(
                receipt.tx_hash,
                InFlightTxMeta {
                    sender: receipt.sender,
                    nonce: receipt.nonce,
                    nonce_released: false,
                    publication_lane,
                    is_fastlane: receipt.used_fastlane,
                    taker_pair,
                },
            );
        }

        // Receipt watcher settles via RPC (or defers 1.5s while a healthy execution-events feed
        // is delivering `ChainEvent::TxIncluded` confirmations in sub-ms, acting purely as a safety net).
        let rt_watch = self.clone();
        let tx_hash = receipt.tx_hash;
        let addr = receipt.sender;
        let nonce = receipt.nonce;
        tokio::spawn(async move {
            let started = Instant::now();
            let deadline = started + Duration::from_secs(6);
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let still_pending = rt_watch
                    .in_flight_txs
                    .lock()
                    .expect("in_flight_txs lock")
                    .contains_key(&tx_hash);
                if !still_pending {
                    return;
                }
                // While exec-events receipts are active, avoid redundant RPC receipt calls during the first 1.5s.
                if rt_watch.exec_events_receipts_active.load(Ordering::Acquire)
                    && started.elapsed() < Duration::from_millis(1_500)
                {
                    continue;
                }
                if let Ok(Some(rcpt)) = rt_watch.rpc.get_receipt(tx_hash).await {
                    let inc = rpc_receipt_to_inclusion(tx_hash, addr, nonce, &rcpt);
                    rt_watch.handle_tx_inclusion(&inc, false);
                    return;
                }
            }
            let timed_out = rt_watch
                .in_flight_txs
                .lock()
                .expect("in_flight_txs lock")
                .remove(&tx_hash);
            if let Some(meta) = timed_out {
                if let Some(lane) = meta.publication_lane {
                    let mut trk = rt_watch.tracker.lock().expect("tracker lock");
                    trk.on_tx_timeout(lane, tx_hash);
                }
                if let Some(tp) = meta.taker_pair {
                    rt_watch.taker.on_tx_confirmed(tp.key, false);
                    rt_watch.metrics.on_taker_outcome(&tp.label, false, 0, 0);
                    warn!(
                        pair = %tp.label,
                        tx = %format!("0x{}", hex::encode(tx_hash)),
                        "taker receipt timed out; applying taker exponential backoff"
                    );
                }
            }
        });
        Ok(receipt)
    }

    /// Unified once-only transaction settlement handler shared by BOTH execution events
    /// (`ChainEvent::TxIncluded`) and the RPC receipt watcher (`eth_getTransactionReceipt`).
    fn handle_tx_inclusion(&self, inc: &ChainTxInclusion, from_exec_events: bool) -> bool {
        let meta = self
            .in_flight_txs
            .lock()
            .expect("in_flight_txs lock")
            .remove(&inc.tx_hash);

        let gas_spent = u128::from(inc.gas_used).saturating_mul(inc.effective_gas_price);
        let Some(mut meta) = meta else {
            // Even if this tx was submitted externally from one of our tracked updater EOAs,
            // keep SenderPool's nonce & balance strictly in sync!
            if from_exec_events
                && let Some(pool_arc) = self.sender_pool.as_ref()
            {
                let mut pool = pool_arc.lock().expect("sender pool lock");
                pool.mark_mined(inc.sender, inc.nonce, gas_spent, inc.block_number);
            }
            return false;
        };

        if !meta.nonce_released {
            if let Some(pool_arc) = self.sender_pool.as_ref() {
                let mut pool = pool_arc.lock().expect("sender pool lock");
                pool.mark_mined(meta.sender, meta.nonce, gas_spent, inc.block_number);
                if meta.is_fastlane {
                    pool.mark_needs_balance_refresh(meta.sender);
                }
            }
            meta.nonce_released = true;
        }

        // If an execution-events feed emitted a header-only receipt (status == true, logs empty)
        // for a Maker/Taker tx whose outcome requires verifying `MakerPageUpdated`/`TakerExecutionCompleted`,
        // we already released the EOA nonce immediately above — now keep the entry pending so the
        // RPC receipt watcher fetches the complete logs instead of falsely marking it reverted!
        if from_exec_events
            && inc.status
            && inc.logs.is_empty()
            && (meta.publication_lane.is_some() || meta.taker_pair.is_some())
        {
            self.in_flight_txs
                .lock()
                .expect("in_flight_txs lock")
                .insert(inc.tx_hash, meta);
            return false;
        }

        let is_taker_composite = meta.taker_pair.is_some();
        if let Some(lane) = meta.publication_lane {
            let apply_lane_backoff = !is_taker_composite;
            let applied = {
                let mut trk = self.tracker.lock().expect("tracker lock");
                trk.on_tx_inclusion_with_backoff(lane, inc.tx_hash, &self.prop_amm, inc, apply_lane_backoff)
            };
            // Avoid double-counting gas across Maker and Taker counters on composite `executeTakerWithPrices` txs!
            let (maker_gas_used, maker_gas_price) = if is_taker_composite {
                (0, 0)
            } else {
                (inc.gas_used, inc.effective_gas_price)
            };
            self.metrics
                .on_maker_tx_outcome(lane, applied, maker_gas_used, maker_gas_price);
            if !applied {
                warn!(
                    lane,
                    status = inc.status,
                    from_exec_events,
                    is_taker_composite,
                    tx = %format!("0x{}", hex::encode(inc.tx_hash)),
                    "publication tx did not apply MakerPageUpdated (reverted or FastLaneCallFailed)"
                );
            }
        }
        if let Some(tp) = meta.taker_pair {
            let taker_ok = inc.status
                && !inc.has_fastlane_call_failed(&self.prop_amm)
                && inc.has_taker_execution_completed(&self.prop_amm);
            self.taker.on_tx_confirmed(tp.key, taker_ok);
            self.metrics
                .on_taker_outcome(&tp.label, taker_ok, inc.gas_used, inc.effective_gas_price);
            if taker_ok {
                info!(
                    pair = %tp.label,
                    block = inc.block_number,
                    gas_used = inc.gas_used,
                    from_exec_events,
                    tx = %format!("0x{}", hex::encode(inc.tx_hash)),
                    "confirmed taker swap execution onchain"
                );
            } else {
                warn!(
                    pair = %tp.label,
                    status = inc.status,
                    fastlane_failed = inc.has_fastlane_call_failed(&self.prop_amm),
                    gas_used = inc.gas_used,
                    from_exec_events,
                    tx = %format!("0x{}", hex::encode(inc.tx_hash)),
                    "taker swap did not execute onchain; applying taker exponential backoff"
                );
            }
        }
        true
    }
}

fn rpc_receipt_to_inclusion(
    tx_hash: [u8; 32],
    sender: [u8; 20],
    nonce: u64,
    rcpt: &TxReceipt,
) -> ChainTxInclusion {
    ChainTxInclusion {
        tx_hash,
        sender,
        nonce,
        status: rcpt.status,
        block_number: rcpt.block_number,
        gas_used: rcpt.gas_used,
        effective_gas_price: rcpt.effective_gas_price,
        logs: rcpt
            .logs
            .iter()
            .map(|l| ChainLog {
                address: l.address,
                topics: l.topics.clone(),
                data: l.data.clone(),
            })
            .collect(),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefillReceiptOutcome {
    Confirmed,
    Reverted,
    TimedOut,
}

fn abandon_refill_plan(plan: &mut RefillPlan, state_path: &std::path::Path, reason: &str) -> Result<()> {
    warn!(attempt = %plan.attempt_id, reason = %reason, "abandoning stuck/reverted refill plan; next cycle will re-plan from live balances");
    plan.completed = true;
    plan.save(state_path)
}

fn resolve_token_config<'a>(cfg: &'a BotConfig, addr: &[u8; 20]) -> Option<&'a TokenConfig> {
    let hex_lower = format_address(addr);
    cfg.monte
        .tokens
        .iter()
        .find(|t| t.address.eq_ignore_ascii_case(&hex_lower))
}

fn resolve_explicit_valuation(
    ct: &TokenConfig,
    valuations: &ValuationStore,
    max_age: Duration,
) -> Option<f64> {
    if let Some(fixed) = ct.fixed_price_usd {
        return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
    }
    let key = ct.monte_valuation_key.as_deref()?;
    let px = valuations.get_fresh_scoped(ct.monte_strategy_id.as_deref(), key, max_age)?;
    (px.is_finite() && px > 0.0).then_some(px)
}

/// Computes which categories have compromised valuation or offchain-hedge dependencies
/// (propagated across nonzero Kelly covariance entries when `lambda > 0`).
/// Shared by both Maker `build_price_plan` and the optional Moose taker so neither trades
/// on stale hedge offsets or unpriced inventory-bearing category siblings.
pub fn compute_compromised_categories(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) -> Vec<bool> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let pos_max_age = Duration::from_millis(cfg.risk.stale_position_ms);
    let check_offchain_hedges = (snap.lambda_q > 0 || cfg.risk.lambda > 0.0)
        && matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both);
    let cats = snap.category_count;
    let mut compromised = vec![false; cats];

    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c >= cats {
            continue;
        }
        let cfg_tok = resolve_token_config(cfg, &tok.address);
        let fresh_px = cfg_tok.and_then(|ct| resolve_explicit_valuation(ct, valuations, max_age));

        if check_offchain_hedges
            && let Some(ct) = cfg_tok
            && let Some(inst) = ct.monte_position_instrument.as_deref()
            && shorts
                .get_fresh_scoped(ct.monte_strategy_id.as_deref(), inst, pos_max_age)
                .is_none()
        {
            compromised[c] = true;
        }

        if fresh_px.is_none() {
            let has_inventory = tok.physical_balance > 0 || tok.accounted_units > 0;
            let is_offset_anchor = snap
                .categories
                .get(c)
                .is_some_and(|cat| cat.anchor_token_index == tok.index && cat.external_offset_micro != 0);
            if has_inventory || is_offset_anchor {
                compromised[c] = true;
            }
        }
    }

    if snap.lambda_q > 0 && snap.covariance_ticks.len() == cats {
        let initial = compromised.clone();
        for (c, &comp) in initial.iter().enumerate() {
            if !comp {
                continue;
            }
            for (other, other_flag) in compromised.iter_mut().enumerate() {
                if snap.covariance_ticks[c].get(other).copied().unwrap_or(0) != 0 {
                    *other_flag = true;
                }
            }
        }
    }
    compromised
}

/// Builds a safe price update plan with explicit valuation & offchain-hedge dependency propagation:
/// - NEVER fabricates `$1` for an unpriced token (preserves existing valid onchain mark if present).
/// - If an unpriced token has nonzero inventory (or anchors a nonzero external offset), disables
///   trading sides for every token in that category AND every covariance-linked category when `lambda > 0`.
/// - When `lambda > 0` and offchain borrows/shorts are enabled, if any token's configured
///   `monte_position_instrument` is missing or stale, marks its category (and covariance-linked
///   categories) compromised so the pool stops quoting on a stale hedge offset!
pub fn build_price_plan(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) -> Result<PricePlan> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let n = snap.token_count;
    let cats = snap.category_count;
    if n == 0 {
        bail!("no active tokens in registry");
    }

    let compromised_cats = compute_compromised_categories(cfg, snap, valuations, shorts);
    let mut packed_prices = Vec::with_capacity(n);
    let mut prices_usd = Vec::with_capacity(n);
    let mut is_fresh = vec![false; n];
    let mut eff_spreads = Vec::with_capacity(n);

    for (i, tok) in snap.tokens.iter().enumerate() {
        let cfg_tok = resolve_token_config(cfg, &tok.address);
        let fresh_px = cfg_tok.and_then(|ct| resolve_explicit_valuation(ct, valuations, max_age));

        match fresh_px {
            Some(px) => {
                packed_prices.push(encode_price_usd(px)?);
                prices_usd.push(px);
                is_fresh[i] = true;
            }
            None => {
                // Never invent $1! Keep the existing valid onchain mark if available.
                if tok.packed_price != 0 {
                    if let Some(onchain_px) = tok.price_usd {
                        packed_prices.push(tok.packed_price);
                        prices_usd.push(onchain_px);
                    } else {
                        bail!("token index {i} ({}) has no fresh valuation and invalid onchain mark", format_address(&tok.address));
                    }
                } else {
                    bail!("token index {i} ({}) has no fresh valuation and no onchain mark", format_address(&tok.address));
                }
            }
        }

        let bid_bps = cfg_tok
            .map(|c| c.bid_spread_bps)
            .unwrap_or_else(|| f64::from(tok.bid_spread_units) / 100.0);
        let ask_bps = cfg_tok
            .map(|c| c.ask_spread_bps)
            .unwrap_or_else(|| f64::from(tok.ask_spread_units) / 100.0);
        eff_spreads.push((bid_bps + ask_bps).max(1.0));
    }

    let mut sides_mask = 0u64;
    let mut token_active = Vec::with_capacity(n);
    for (i, tok) in snap.tokens.iter().enumerate() {
        let c = usize::from(tok.category);
        let cat_ok = c < cats && !compromised_cats[c];
        let live = is_fresh[i] && cat_ok;
        if live {
            sides_mask |= 0b11u64 << (i * 2);
        }
        token_active.push(live && tok.enabled);
    }

    Ok(PricePlan {
        packed_prices,
        prices_usd,
        token_active,
        effective_spreads_bps: eff_spreads,
        sides_mask,
    })
}

/// Maps each live onchain category index `0..snap.category_count` to its stable configured
/// `CategoryConfig.category` ID by inspecting live onchain token addresses.
/// Prevents policy misassignment after token retirement compacts category indices!
pub fn map_onchain_to_config_categories(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
) -> Result<Vec<Option<u8>>> {
    let cats = snap.category_count;
    let mut mapping: Vec<Option<u8>> = vec![None; cats];
    for tok in &snap.tokens {
        let onchain_cat = usize::from(tok.category);
        if onchain_cat >= cats {
            bail!("onchain token {} has out-of-range category {onchain_cat}", format_address(&tok.address));
        }
        if let Some(ct) = resolve_token_config(cfg, &tok.address) {
            if let Some(prev) = mapping[onchain_cat] {
                if prev != ct.category {
                    bail!(
                        "onchain category {onchain_cat} mixes config categories {prev} and {} (token {})",
                        ct.category,
                        ct.symbol
                    );
                }
            } else {
                mapping[onchain_cat] = Some(ct.category);
            }
        }
    }
    Ok(mapping)
}

fn find_category_config(cfg: &BotConfig, cfg_cat: u8) -> Option<&CategoryConfig> {
    cfg.monte.categories.iter().find(|c| c.category == cfg_cat)
}

/// Builds a compaction-safe, anchor-unit-exact `RiskParamsInput` from live onchain state,
/// fresh valuations, verified onchain debts, and fresh Monte offchain shorts.
pub fn build_risk_input(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
    onchain_debt_by_addr: &HashMap<[u8; 20], f64>,
    risk_sequence: u32,
) -> Result<RiskParamsInput> {
    let toks = snap.token_count;
    let cats = snap.category_count;
    if toks == 0 || cats == 0 {
        bail!("registry has zero tokens/categories");
    }

    let val_max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let pos_max_age = Duration::from_millis(cfg.risk.stale_position_ms);

    // 1. Resolve stable onchain_cat -> config_cat mapping (survives retirement compaction!).
    let onchain_to_cfg_cat = map_onchain_to_config_categories(cfg, snap)?;
    let mut cfg_cat_to_onchain: HashMap<u8, usize> = HashMap::new();
    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        if let Some(cfg_c) = maybe_cfg_c {
            cfg_cat_to_onchain.insert(*cfg_c, onchain_c);
        }
    }

    // 2. Resolve category anchors, spreads, targets, and remapped symmetric covariance matrix FIRST.
    let mut category_anchors = vec![0u8; cats];
    let mut anchor_seen = vec![false; cats];
    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c < cats && !anchor_seen[c] {
            category_anchors[c] = tok.index;
            anchor_seen[c] = true;
        }
    }

    let mut category_spreads = vec![0.0f64; cats];
    let mut external_units_by_cat = vec![0.0f64; cats];
    let mut cov_matrix = vec![vec![0.0f64; cats]; cats];

    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        let Some(cfg_c) = *maybe_cfg_c else {
            continue;
        };
        let Some(cat_cfg) = find_category_config(cfg, cfg_c) else {
            continue;
        };
        category_spreads[onchain_c] = cat_cfg.category_spread_bps;
        external_units_by_cat[onchain_c] -= cat_cfg.target_anchor_units;

        // Match anchor symbol strictly inside this onchain category!
        if !cat_cfg.anchor_symbol.trim().is_empty() {
            let anchor_tok = snap
                .tokens
                .iter()
                .find(|t| {
                    usize::from(t.category) == onchain_c
                        && resolve_token_config(cfg, &t.address)
                            .is_some_and(|ct| ct.symbol.eq_ignore_ascii_case(&cat_cfg.anchor_symbol))
                })
                .ok_or_else(|| {
                    anyhow!(
                        "configured anchor '{}' for config category {} not found in onchain category {}",
                        cat_cfg.anchor_symbol,
                        cfg_c,
                        onchain_c
                    )
                })?;
            category_anchors[onchain_c] = anchor_tok.index;
        }

        // Remap covariance row on BOTH axes from config category IDs -> live onchain category indices!
        for (left_cfg_cat, &val) in cat_cfg.covariance_row.iter().enumerate() {
            if let Some(&left_onchain) = cfg_cat_to_onchain.get(&(left_cfg_cat as u8)) {
                cov_matrix[onchain_c][left_onchain] = val;
                cov_matrix[left_onchain][onchain_c] = val;
            }
        }
    }

    // 3. Resolve mark USD prices for all tokens (fresh valuation preferred, else verified onchain mark).
    let mut token_prices_usd: Vec<Option<f64>> = Vec::with_capacity(toks);
    for tok in &snap.tokens {
        let fresh = resolve_token_config(cfg, &tok.address)
            .and_then(|ct| resolve_explicit_valuation(ct, valuations, val_max_age));
        token_prices_usd.push(fresh.or(tok.price_usd));
    }

    // 4. Aggregate onchain borrows & Monte offchain shorts into CATEGORY ANCHOR UNITS:
    //    delta_anchor = delta_token * (asset_price_usd / anchor_price_usd)
    //    matching PropAMMLending.updateExposure!
    let mut seen_offchain_instruments: HashSet<(usize, String)> = HashSet::new();
    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c >= cats {
            continue;
        }
        let anchor_idx = usize::from(category_anchors[c]);
        let token_idx = usize::from(tok.index);

        let convert_to_anchor = |delta_token_units: f64| -> Result<f64> {
            if delta_token_units == 0.0 {
                return Ok(0.0);
            }
            if token_idx == anchor_idx {
                return Ok(delta_token_units);
            }
            let asset_px = token_prices_usd[token_idx].ok_or_else(|| {
                anyhow!(
                    "missing USD valuation for token {} needed to convert exposure to anchor units",
                    format_address(&tok.address)
                )
            })?;
            let anchor_px = token_prices_usd[anchor_idx].ok_or_else(|| {
                anyhow!("missing USD valuation for category {c} anchor token index {anchor_idx}")
            })?;
            if asset_px <= 0.0 || anchor_px <= 0.0 {
                bail!("non-positive valuation converting debt/short to anchor units in category {c}");
            }
            Ok(delta_token_units * (asset_px / anchor_px))
        };

        if let Some(&debt_units) = onchain_debt_by_addr.get(&tok.address) {
            external_units_by_cat[c] -= convert_to_anchor(debt_units)?;
        }

        if matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both)
            && let Some(ct) = resolve_token_config(cfg, &tok.address)
                && let Some(inst) = ct.monte_position_instrument.as_deref()
                    && seen_offchain_instruments.insert((c, inst.to_owned())) {
                        let pos = shorts
                            .get_fresh_scoped(ct.monte_strategy_id.as_deref(), inst, pos_max_age)
                            .ok_or_else(|| {
                                anyhow!(
                                    "missing or stale Monte offchain position for instrument '{inst}' (token {})",
                                    ct.symbol
                                )
                            })?;
                        let scaled_units = pos * ct.monte_position_unit_scale;
                        external_units_by_cat[c] += convert_to_anchor(scaled_units)?;
                    }
    }

    let mut category_offsets_micro = vec![0i64; cats];
    for c in 0..cats {
        let micro = (external_units_by_cat[c] * EXPOSURE_SCALE).round();
        if !micro.is_finite() {
            bail!("non-finite external offset in category {c}");
        }
        category_offsets_micro[c] = micro.clamp(i64::MIN as f64, i64::MAX as f64) as i64;
    }

    let mut bid_spreads = vec![0.0f64; toks];
    let mut ask_spreads = vec![0.0f64; toks];
    let mut volume_rates = vec![0.0f64; toks];
    for (i, tok) in snap.tokens.iter().enumerate() {
        if let Some(ct) = resolve_token_config(cfg, &tok.address) {
            bid_spreads[i] = ct.bid_spread_bps;
            ask_spreads[i] = ct.ask_spread_bps;
            volume_rates[i] = ct.volume_rate_bps_per_1000_usd;
        }
    }

    let mut pair_spreads = vec![0.0f64; toks * toks.saturating_sub(1) / 2];
    for right in 1..toks {
        for left in 0..right {
            let sym_l = resolve_token_config(cfg, &snap.tokens[left].address)
                .map(|c| c.symbol.as_str())
                .unwrap_or("");
            let sym_r = resolve_token_config(cfg, &snap.tokens[right].address)
                .map(|c| c.symbol.as_str())
                .unwrap_or("");
            let k1 = format!("{sym_l}/{sym_r}");
            let k2 = format!("{sym_r}/{sym_l}");
            let bps = cfg
                .monte
                .pair_spreads_bps
                .get(&k1)
                .or_else(|| cfg.monte.pair_spreads_bps.get(&k2))
                .copied()
                .unwrap_or(0.0);
            pair_spreads[right * (right - 1) / 2 + left] = bps;
        }
    }

    Ok(RiskParamsInput {
        token_count: toks,
        category_count: cats,
        lambda: cfg.risk.lambda,
        max_age_blocks: cfg.risk.max_age_blocks,
        widen_per_block_bps: cfg.risk.widen_per_block_bps,
        lending_sequence: snap.lending_sequence,
        registry_generation: snap.registry_generation,
        risk_sequence,
        category_offsets_micro,
        category_spreads_bps: category_spreads,
        category_anchors,
        covariance_matrix: cov_matrix,
        token_bid_spreads_bps: bid_spreads,
        token_ask_spreads_bps: ask_spreads,
        token_volume_rates_bps: volume_rates,
        pair_spreads_bps: pair_spreads,
    })
}

/// Returns true if wrappers must be published because either any token lacks wrapper readiness
/// for the current registry generation OR any configured token/category wrapper setting differs
/// from the live onchain Page 0 state.
pub fn wrappers_need_publish(cfg: &BotConfig, snap: &DecodedPoolSnapshot) -> Result<bool> {
    if snap.token_count == 0 {
        return Ok(false);
    }
    if !snap.all_tokens_wrapper_ready() {
        return Ok(true);
    }
    let desired = build_wrapper_input(cfg, snap, snap.wrapper_sequence.saturating_add(1))?;
    for (i, tok) in snap.tokens.iter().enumerate() {
        if tok.wrapper_kind != desired.kinds[i]
            || tok.wrapper_refund_permille != desired.refunds_permille[i]
            || tok.wrapper_coeff_wad != desired.coefficients_wad[i]
        {
            return Ok(true);
        }
    }
    for (c, cat) in snap.categories.iter().enumerate() {
        if cat.wrapper_target_micro_usd != desired.category_targets_micro_usd[c] {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Builds a compaction-safe `WrapperParamsInput` remapping category targets via live token identity.
pub fn build_wrapper_input(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    wrapper_sequence: u32,
) -> Result<WrapperParamsInput> {
    let toks = snap.token_count;
    let cats = snap.category_count;
    let onchain_to_cfg_cat = map_onchain_to_config_categories(cfg, snap)?;

    let mut coeffs = vec![0u64; toks];
    let mut kinds = vec![0u8; toks];
    let mut refunds = vec![0u16; toks];
    for (i, tok) in snap.tokens.iter().enumerate() {
        if let Some(ct) = resolve_token_config(cfg, &tok.address) {
            kinds[i] = ct.wrapper_kind;
            coeffs[i] = (ct.wrapper_coeff * 1e18).round().clamp(0.0, u64::MAX as f64) as u64;
            refunds[i] = ct.wrapper_refund_permille;
        }
    }

    let mut targets = vec![0u64; cats];
    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        if let Some(cfg_c) = *maybe_cfg_c
            && let Some(cat_cfg) = find_category_config(cfg, cfg_c) {
                targets[onchain_c] = (cat_cfg.wrapper_target_usd * 1e6)
                    .round()
                    .clamp(0.0, u64::MAX as f64) as u64;
            }
    }

    Ok(WrapperParamsInput {
        token_count: toks,
        category_count: cats,
        registry_generation: snap.registry_generation,
        wrapper_sequence,
        coefficients_wad: coeffs,
        kinds,
        refunds_permille: refunds,
        category_targets_micro_usd: targets,
    })
}

fn token_symbol_for_addr(cfg: &BotConfig, addr: [u8; 20]) -> String {
    let hex_lower = format_address(&addr);
    cfg.monte
        .tokens
        .iter()
        .find(|t| t.address.eq_ignore_ascii_case(&hex_lower))
        .map(|t| t.symbol.clone())
        .unwrap_or(hex_lower)
}

/// Fail-closed gate for `ShadowMode::Onchain`: refuses to run against a pool whose onchain
/// `shadowMode()` flag is false so live external swaps & taker trades can never be mixed with shadow mode.
pub fn validate_shadow_mode_snapshot(
    shadow_mode: ShadowMode,
    prop_amm: [u8; 20],
    snap: &DecodedPoolSnapshot,
    rpc_urls: &[String],
) -> Result<()> {
    if shadow_mode == ShadowMode::Onchain && !snap.shadow_mode {
        let addr_hex = format_address(&prop_amm);
        let rpc = rpc_urls.first().map(|s| s.as_str()).unwrap_or("<RPC_URL>");
        bail!(
            "onchain shadow mode refused to start: PropAMM {addr_hex} has shadowMode() == false (live trading is enabled!). \
             Enable onchain shadow mode first with:\n  cast send {addr_hex} \"setShadowMode(bool)\" true --rpc-url {rpc} --private-key $ADMIN_KEY"
        );
    }
    Ok(())
}

/// Builds a synthetic virtual Page 0 snapshot from `BotConfig` so `--shadow-mode local` works
/// out-of-the-box BEFORE deploying a `PropAMM` contract (`prop_amm_address = 0x000...000`).
pub fn build_synthetic_local_snapshot(cfg: &BotConfig, head: &BlockHead) -> Result<DecodedPoolSnapshot> {
    let n = cfg.monte.tokens.len();
    let max_cat = cfg
        .monte
        .tokens
        .iter()
        .map(|t| usize::from(t.category))
        .chain(cfg.monte.categories.iter().map(|c| usize::from(c.category)))
        .max()
        .unwrap_or(0);
    let cat_count = if n == 0 { 0 } else { max_cat + 1 };

    let mut page_words = [Word::zero(); 128];
    // Give virtual tokens/categories INFINITY caps (0xffffff) so local simulation isn't artifically cap-blocked.
    for i in 0..n {
        page_words[usize::from(SLOT_TOKEN_CAP) + i / 10].or_bits((i % 10) * 24, 24, 0x00ff_ffff)?;
    }
    for c in 0..cat_count {
        page_words[usize::from(SLOT_CATEGORY_CAP) + c / 10].or_bits((c % 10) * 24, 24, 0x00ff_ffff)?;
    }

    let mut tokens = Vec::with_capacity(n);
    for (i, t) in cfg.monte.tokens.iter().enumerate() {
        let addr = parse_address(&t.address)?;
        let init_px = t.fixed_price_usd.unwrap_or(1.0);
        let packed_price = encode_price_usd(init_px).unwrap_or(2_000_000);
        let scale = 10f64.powi(i32::from(t.decimals));
        let virtual_bal = ((100_000.0 / init_px) * scale).round().clamp(1.0, u128::MAX as f64) as u128;
        let coeff_wad = (t.wrapper_coeff * 1e18).round().clamp(0.0, u64::MAX as f64) as u64;
        tokens.push(DecodedTokenRecord {
            index: i as u8,
            address: addr,
            decimals: t.decimals,
            category: t.category,
            is_rebasing: t.is_rebasing,
            bid_spread_units: bps_to_u16_units(t.bid_spread_bps).unwrap_or(0),
            ask_spread_units: bps_to_u16_units(t.ask_spread_bps).unwrap_or(0),
            volume_rate_units: bps_to_u16_units(t.volume_rate_bps_per_1000_usd).unwrap_or(0),
            wrapper_kind: t.wrapper_kind,
            wrapper_refund_permille: t.wrapper_refund_permille,
            wrapper_coeff_wad: coeff_wad,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price,
            price_usd: Some(init_px),
            accounted_units: virtual_bal,
            physical_balance: virtual_bal,
            stored_multiplier: if t.is_rebasing { 1_000_000_000_000_000_000 } else { 0 },
        });
    }

    let mut categories = Vec::with_capacity(cat_count);
    for c in 0..cat_count {
        let cfg_cat = cfg.monte.categories.iter().find(|cc| usize::from(cc.category) == c);
        let anchor_idx = cfg_cat
            .and_then(|cc| {
                cfg.monte
                    .tokens
                    .iter()
                    .position(|t| t.symbol.eq_ignore_ascii_case(&cc.anchor_symbol))
            })
            .or_else(|| tokens.iter().position(|t| usize::from(t.category) == c))
            .unwrap_or(0) as u8;
        let spread_units = cfg_cat
            .and_then(|cc| bps_to_u16_units(cc.category_spread_bps).ok())
            .unwrap_or(0);
        let wrapper_target_micro = cfg_cat
            .map(|cc| (cc.wrapper_target_usd * EXPOSURE_SCALE).round().clamp(0.0, u64::MAX as f64) as u64)
            .unwrap_or(0);
        categories.push(DecodedCategoryRecord {
            category: c as u8,
            external_offset_micro: 0,
            category_spread_units: spread_units,
            anchor_token_index: anchor_idx,
            wrapper_target_micro_usd: wrapper_target_micro,
        });
    }

    let mask_n = if n == 0 { 0 } else { (1u64 << n) - 1 };
    let sides_mask = if n == 0 { 0 } else { (1u64 << (2 * n)) - 1 };
    let mut pair_mask_0 = Word::zero();
    let mut pair_mask_1 = Word::zero();
    for i in 0..n {
        for j in 0..n {
            if i == j {
                continue;
            }
            let p = i * 19 + if j > i { j - 1 } else { j };
            if p < 250 {
                pair_mask_0.or_bits(p, 1, 1)?;
            } else {
                pair_mask_1.or_bits(p - 250, 1, 1)?;
            }
        }
    }

    Ok(DecodedPoolSnapshot {
        schema_version: prop_amm_core::wire::WIRE_VERSION as u16,
        block_number: head.block_number,
        base_fee_per_gas: head.base_fee_wei,
        parent_block_hash: head.block_hash,
        layout_version: prop_amm_core::wire::LAYOUT_VERSION,
        token_count: n,
        category_count: cat_count,
        price_sequence: 0,
        posted_block: 0,
        sides_mask,
        paused: false,
        enabled: true,
        risk_ready: true,
        wrapper_ready: true,
        max_age: cfg.risk.max_age_blocks,
        widen_per_block_units: bps_to_u16_units(cfg.risk.widen_per_block_bps).unwrap_or(50),
        lambda_q: (cfg.risk.lambda * prop_amm_core::wire::LAMBDA_SCALE).round().max(0.0) as u32,
        registry_generation: 1,
        risk_sequence: 1,
        wrapper_sequence: 1,
        lending_sequence: 0,
        admin: [0u8; 20],
        taker_contract: [0u8; 20],
        shadow_mode: true,
        token_enabled_mask: mask_n,
        token_risk_ready_mask: mask_n,
        token_wrapper_ready_mask: mask_n,
        defense: prop_amm_core::wire::DefenseConfig {
            enabled: true,
            fastlane_enabled: true,
            priority_fee_enabled: true,
            same_block_discount_enabled: true,
            fastlane_friction_units: 1200,
            tier1_ratio_bps: 5000,
            tier1_friction_units: 600,
            tier2_ratio_bps: 10000,
            tier2_friction_units: 800,
            tier3_ratio_bps: 15000,
            tier3_friction_units: 1200,
            same_block_divisor: 4,
            same_block_subtract_units: 100,
            zero_base_fee_friction_units: 1200,
        },
        pair_mask_0,
        pair_mask_1,
        tokens,
        categories,
        covariance_ticks: vec![vec![0; cat_count]; cat_count],
        native_balance_wei: 0,
        neverland_pool: [0u8; 20],
        neverland_borrow_mask: 0,
        neverland_provider: [0u8; 20],
        neverland_oracle: [0u8; 20],
        neverland_collateral: [0u8; 20],
        euler_evc: [0u8; 20],
        wmon: parse_address(&cfg.contract.wmon_address)?,
        fastlane_auction: parse_address(&cfg.contract.fastlane_auction_address)?,
        page_words,
    })
}

fn empty_placeholder_snapshot() -> DecodedPoolSnapshot {
    DecodedPoolSnapshot {
        schema_version: prop_amm_core::wire::WIRE_VERSION as u16,
        block_number: 0,
        base_fee_per_gas: 0,
        parent_block_hash: [0u8; 32],
        layout_version: prop_amm_core::wire::LAYOUT_VERSION,
        token_count: 0,
        category_count: 0,
        price_sequence: 0,
        posted_block: 0,
        sides_mask: 0,
        paused: false,
        enabled: false,
        risk_ready: false,
        wrapper_ready: false,
        max_age: 20,
        widen_per_block_units: 50,
        lambda_q: 0,
        registry_generation: 0,
        risk_sequence: 0,
        wrapper_sequence: 0,
        lending_sequence: 0,
        admin: [0u8; 20],
        taker_contract: [0u8; 20],
        shadow_mode: false,
        token_enabled_mask: 0,
        token_risk_ready_mask: 0,
        token_wrapper_ready_mask: 0,
        defense: prop_amm_core::wire::DefenseConfig {
            enabled: true,
            fastlane_enabled: true,
            priority_fee_enabled: true,
            same_block_discount_enabled: true,
            fastlane_friction_units: 1200,
            tier1_ratio_bps: 5000,
            tier1_friction_units: 600,
            tier2_ratio_bps: 10000,
            tier2_friction_units: 800,
            tier3_ratio_bps: 15000,
            tier3_friction_units: 1200,
            same_block_divisor: 4,
            same_block_subtract_units: 100,
            zero_base_fee_friction_units: 1200,
        },
        pair_mask_0: Word::zero(),
        pair_mask_1: Word::zero(),
        tokens: Vec::new(),
        categories: Vec::new(),
        covariance_ticks: Vec::new(),
        native_balance_wei: 0,
        neverland_pool: [0u8; 20],
        neverland_borrow_mask: 0,
        neverland_provider: [0u8; 20],
        neverland_oracle: [0u8; 20],
        neverland_collateral: [0u8; 20],
        euler_evc: [0u8; 20],
        wmon: [0u8; 20],
        fastlane_auction: [0u8; 20],
        page_words: [Word::zero(); 128],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::moose::MooseClient;
    use crate::taker::{TakerRuntimeState, plan_best_taker_submission, refresh_taker_depths};
    use prop_amm_core::config::{
        CadenceConfig, ChainConfig, ContractConfig, GasConfig, LendingConfig, MetricsConfig,
        MonteConfig, RiskConfig, SendersConfig, ShadowConfig, TakerConfig,
    };
    use prop_amm_core::modules::DefaultSendTimingModule;
    use prop_amm_core::snapshot::{DecodedCategoryRecord, DecodedTokenRecord};
    use prop_amm_core::wire::{DefenseConfig, Word};

    fn dummy_snapshot(tokens: Vec<DecodedTokenRecord>, categories: Vec<DecodedCategoryRecord>) -> DecodedPoolSnapshot {
        let n = tokens.len();
        let c = categories.len();
        DecodedPoolSnapshot {
            schema_version: 9,
            block_number: 1000,
            base_fee_per_gas: 50_000_000_000,
            parent_block_hash: [0u8; 32],
            layout_version: 9,
            token_count: n,
            category_count: c,
            price_sequence: 1,
            posted_block: 999,
            sides_mask: (1u64 << (2 * n)) - 1,
            paused: false,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            max_age: 20,
            widen_per_block_units: 50,
            lambda_q: 0,
            registry_generation: 3,
            risk_sequence: 1,
            wrapper_sequence: 1,
            lending_sequence: 0,
            admin: [0x11; 20],
            taker_contract: [0u8; 20],
            shadow_mode: false,
            token_enabled_mask: (1u64 << n) - 1,
            token_risk_ready_mask: (1u64 << n) - 1,
            token_wrapper_ready_mask: (1u64 << n) - 1,
            defense: DefenseConfig {
                enabled: true,
                fastlane_enabled: true,
                priority_fee_enabled: true,
                same_block_discount_enabled: true,
                fastlane_friction_units: 1200,
                tier1_ratio_bps: 5000,
                tier1_friction_units: 600,
                tier2_ratio_bps: 10000,
                tier2_friction_units: 800,
                tier3_ratio_bps: 15000,
                tier3_friction_units: 1200,
                same_block_divisor: 4,
                same_block_subtract_units: 100,
                zero_base_fee_friction_units: 1200,
            },
            pair_mask_0: Word::zero(),
            pair_mask_1: Word::zero(),
            tokens,
            categories,
            covariance_ticks: vec![vec![0; c]; c],
            native_balance_wei: 0,
            neverland_pool: [0u8; 20],
            neverland_borrow_mask: 0,
            neverland_provider: [0u8; 20],
            neverland_oracle: [0u8; 20],
            neverland_collateral: [0u8; 20],
            euler_evc: [0u8; 20],
            wmon: [0u8; 20],
            fastlane_auction: [0u8; 20],
            page_words: [Word::zero(); 128],
        }
    }

    fn make_tok(index: u8, addr_byte: u8, decimals: u8, category: u8, price_usd: f64, balance: u128) -> DecodedTokenRecord {
        DecodedTokenRecord {
            index,
            address: [addr_byte; 20],
            decimals,
            category,
            is_rebasing: false,
            bid_spread_units: 100,
            ask_spread_units: 100,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(price_usd).unwrap(),
            price_usd: Some(price_usd),
            accounted_units: balance,
            physical_balance: balance,
            stored_multiplier: 0,
        }
    }

    fn base_cfg(tokens: Vec<TokenConfig>, categories: Vec<CategoryConfig>) -> BotConfig {
        BotConfig {
            chain: ChainConfig {
                chain_id: 143,
                rpc_urls: vec!["http://127.0.0.1:8545".to_owned()],
                block_time_ms: 300,
                head_poll_ms: 100,
                exec_events: Default::default(),
            },
            contract: ContractConfig {
                prop_amm_address: format_address(&[0xaa; 20]),
                factory_address: None,
                wmon_address: format_address(&[0xbb; 20]),
                fastlane_auction_address: format_address(&[0xcc; 20]),
            },
            monte: MonteConfig {
                nats_addr: "127.0.0.1:4222".to_owned(),
                strategy_status_subjects: vec![],
                valuation_subjects: vec![],
                offchain_short_subjects: vec![],
                allowed_strategy_ids: vec![],
                monte_strategy_json: None,
                tokens,
                categories,
                pair_spreads_bps: Default::default(),
            },
            risk: RiskConfig::default(),
            cadence: CadenceConfig::default(),
            gas: GasConfig::default(),
            senders: SendersConfig::default(),
            lending: LendingConfig::default(),
            taker: TakerConfig::default(),
            shadow: ShadowConfig::default(),
            metrics: MetricsConfig::default(),
        }
    }

    #[test]
    fn missing_mark_never_fabricates_dollar_and_disables_shared_category() {
        // Category 0 has USDC ($1, fresh) and STABLE2 ($2 onchain, 100k inventory, MISSING valuation!)
        // Category 1 has WETH ($2000, fresh).
        let snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
                make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
                make_tok(2, 0x03, 6, 0, 2.0, 100_000_000_000),
            ],
            vec![
                DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
                DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            ],
        );
        let cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                    is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("weth_fv".into()),
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "STABLE2".into(), address: format_address(&[0x03; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("stable2_fv".into()),
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
            ],
            vec![],
        );
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        vals.update("weth_fv", 2000.0, true, "test");
        // Intentionally DO NOT populate "stable2_fv"

        let plan = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
        // Token 2 retains its $2 onchain mark (NOT fabricated $1!)
        assert!((plan.prices_usd[2] - 2.0).abs() < 1e-6);
        // BOTH token 0 (USDC) and token 2 (STABLE2) in category 0 MUST have sides cleared!
        // Only token 1 (WETH, bits 2..3 = 0x0c) remains live!
        assert_eq!(plan.sides_mask, 0x0c);
    }

    #[test]
    fn compaction_remaps_category_targets_and_converts_debt_to_anchor_units() {
        // Config defines categories 0 (A, target=5), 1 (B, target=7, RETIRED), 2 (C, target=99, anchor=C_ANCHOR@$1, debt token C_ALT@$2).
        // Onchain after retiring B: A is onchain cat 0, C compacted into onchain cat 1!
        let snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 100_000_000),
                make_tok(1, 0x02, 6, 1, 1.0, 100_000_000), // C_ANCHOR ($1)
                make_tok(2, 0x03, 6, 1, 2.0, 100_000_000), // C_ALT ($2)
            ],
            vec![
                DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
                DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            ],
        );
        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "A".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "C_ANCHOR".into(), address: format_address(&[0x02; 20]), decimals: 6, category: 2,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "C_ALT".into(), address: format_address(&[0x03; 20]), decimals: 6, category: 2,
                    is_rebasing: false, fixed_price_usd: Some(2.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
            ],
            vec![
                CategoryConfig { category: 0, anchor_symbol: "A".into(), category_spread_bps: 0.0, target_anchor_units: 5.0, wrapper_target_usd: 1000.0, covariance_row: vec![0.0] },
                CategoryConfig { category: 1, anchor_symbol: "B_RETIRED".into(), category_spread_bps: 9.0, target_anchor_units: 7.0, wrapper_target_usd: 7777.0, covariance_row: vec![0.0, 5e-6] },
                CategoryConfig { category: 2, anchor_symbol: "C_ANCHOR".into(), category_spread_bps: 2.0, target_anchor_units: 99.0, wrapper_target_usd: 9999.0, covariance_row: vec![0.0, 0.0, 2e-6] },
            ],
        );
        cfg.risk.borrows_mode = BorrowsMode::Onchain;
        cfg.risk.neverland_enabled = true;

        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        // 10 units of C_ALT at $2 = $20 = 20 anchor units (NOT 10!)
        let mut debts = HashMap::new();
        debts.insert([0x03; 20], 10.0);

        let risk = build_risk_input(&cfg, &snap, &vals, &shorts, &debts, 2).unwrap();
        // Onchain category 1 MUST receive C's target (-99) minus 20 anchor units of debt = -119_000_000 micro units!
        assert_eq!(risk.category_offsets_micro[0], -5_000_000);
        assert_eq!(risk.category_offsets_micro[1], -119_000_000);
        assert!((risk.category_spreads_bps[1] - 2.0).abs() < 1e-9);
        assert!((risk.covariance_matrix[1][1] - 2e-6).abs() < 1e-12);

        let wrap = build_wrapper_input(&cfg, &snap, 2).unwrap();
        assert_eq!(wrap.category_targets_micro_usd[1], 9_999_000_000);
    }

    #[test]
    fn sequence_tracker_never_strands_outside_window_after_reverts() {
        let snap = dummy_snapshot(vec![make_tok(0, 0x01, 6, 0, 1.0, 100)], vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
        ]);
        let mut trk = PublicationTracker::default();
        let prop_amm = [0xaa; 20];
        // Simulate 20 consecutive reverted submissions -> tracker clears each revert and stays at seq 2!
        for i in 0..20u8 {
            let (res_id, seq) = trk
                .reserve_price_sequence(
                    snap.price_sequence,
                    snap.registry_generation,
                    1005,
                    1000,
                    0x03,
                    vec![1.0],
                )
                .unwrap();
            assert_eq!(seq, 2);
            let h = [i; 32];
            trk.commit_price_reservation(res_id, h);
            let reverted = TxReceipt { status: false, block_number: 1001, gas_used: 50_000, effective_gas_price: 50, logs: vec![] };
            assert!(!trk.on_tx_receipt_with_backoff(LANE_PRICES, h, &prop_amm, &reverted, true));
        }
        assert_eq!(trk.next_admissible_price_sequence(snap.price_sequence), Some(2));
        // Repeated reverts activate backoff; registry generation bump clears it immediately.
        assert!(trk.is_backed_off(LANE_PRICES));
        let mut next_gen_snap = snap.clone();
        next_gen_snap.registry_generation += 1;
        trk.reconcile_canonical(&next_gen_snap, 1002);
        assert!(!trk.is_backed_off(LANE_PRICES));
    }

    #[test]
    fn wrappers_need_publish_detects_config_drift_even_when_ready() {
        let snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 100),
                make_tok(1, 0x02, 18, 1, 2000.0, 100),
            ],
            vec![
                DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
                DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            ],
        );
        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                    is_rebasing: false, fixed_price_usd: Some(2000.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
            ],
            vec![
                CategoryConfig { category: 0, anchor_symbol: "USDC".into(), category_spread_bps: 0.0, target_anchor_units: 0.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0] },
                CategoryConfig { category: 1, anchor_symbol: "WETH".into(), category_spread_bps: 0.0, target_anchor_units: 0.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0, 0.0] },
            ],
        );
        // Onchain matches config -> no republish needed
        assert!(!wrappers_need_publish(&cfg, &snap).unwrap());

        // Operator changes wrapper_kind & coeff in config and restarts -> MUST detect drift!
        cfg.monte.tokens[1].wrapper_kind = 1;
        cfg.monte.tokens[1].wrapper_coeff = 0.002;
        assert!(wrappers_need_publish(&cfg, &snap).unwrap());

        // Revert token wrapper and change only category wrapper_target_usd -> MUST detect drift!
        cfg.monte.tokens[1].wrapper_kind = 0;
        cfg.monte.tokens[1].wrapper_coeff = 0.0;
        cfg.monte.categories[1].wrapper_target_usd = 50_000.0;
        assert!(wrappers_need_publish(&cfg, &snap).unwrap());
    }

    #[test]
    fn missing_offchain_hedge_pulls_category_sides_when_lambda_positive() {
        let mut snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 100_000_000_000),
                make_tok(1, 0x02, 18, 1, 2000.0, 50_000_000_000_000_000_000),
            ],
            vec![
                DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
                DecodedCategoryRecord { category: 1, external_offset_micro: -50_000_000, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            ],
        );
        snap.lambda_q = 100_000; // lambda = 0.1 > 0

        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                    is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("weth_fv".into()),
                    monte_position_instrument: Some("HL.ETHUSDCP".into()), monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
            ],
            vec![],
        );
        cfg.risk.borrows_mode = BorrowsMode::Offchain;
        cfg.risk.lambda = 0.1;

        let vals = ValuationStore::new();
        vals.update("weth_fv", 2000.0, true, "test");
        let shorts = OffchainShortStore::new();

        // Hedge position vanished/missing -> WETH sides MUST be pulled AND category 1 flagged compromised for taker!
        let comp_missing = compute_compromised_categories(&cfg, &snap, &vals, &shorts);
        assert_eq!(comp_missing, vec![false, true]);
        let plan_missing = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
        assert_eq!(plan_missing.sides_mask, 0x03);

        // Once fresh hedge position arrives -> BOTH USDC and WETH sides become live (0x0f) & uncompromised!
        shorts.update("HL.ETHUSDCP", -50.0, "test");
        let comp_fresh = compute_compromised_categories(&cfg, &snap, &vals, &shorts);
        assert_eq!(comp_fresh, vec![false, false]);
        let plan_fresh = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
        assert_eq!(plan_fresh.sides_mask, 0x0f);
    }

    #[test]
    fn failed_taker_composite_clears_pending_price_without_backing_off_maker_lane() {
        let prop_amm = [0xaa; 20];
        let mut trk = PublicationTracker::default();
        let tx_hash = [0x42; 32];
        let (res_id, seq) = trk
            .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2000.0])
            .unwrap();
        assert_eq!(seq, 2);
        trk.commit_price_reservation(res_id, tx_hash);
        let reverted = TxReceipt {
            status: false,
            block_number: 1001,
            gas_used: 300_000,
            effective_gas_price: 50_000_000_000,
            logs: vec![],
        };
        // Composite executeTakerWithPrices failure passes `apply_backoff_on_fail = false`
        assert!(!trk.on_tx_receipt_with_backoff(LANE_PRICES, tx_hash, &prop_amm, &reverted, false));
        assert!(trk.pending_prices.is_empty(), "pending price must be cleared so sequence window never strands");
        assert!(!trk.is_backed_off(LANE_PRICES), "taker composite revert must NOT back off Maker price lane");
    }

    #[tokio::test]
    async fn taker_aborts_on_inflight_monte_invalidation_insufficient_cap_and_moose_surplus_fee() {
        use prop_amm_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP};
        use serde_json::json;
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let mut snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
                make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
            ],
            vec![
                DecodedCategoryRecord {
                    category: 0,
                    external_offset_micro: 0,
                    category_spread_units: 0,
                    anchor_token_index: 0,
                    wrapper_target_micro_usd: 0,
                },
                DecodedCategoryRecord {
                    category: 1,
                    external_offset_micro: 0,
                    category_spread_units: 0,
                    anchor_token_index: 1,
                    wrapper_target_micro_usd: 0,
                },
            ],
        );
        let mut caps = Word::zero();
        caps.or_bits(0, 24, 0x00ff_ffff).unwrap();
        caps.or_bits(24, 24, 0x00ff_ffff).unwrap();
        snap.page_words[usize::from(SLOT_TOKEN_CAP)] = caps;
        snap.page_words[usize::from(SLOT_CATEGORY_CAP)] = caps;
        snap.taker_contract = [0x99; 20];

        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(),
                    address: format_address(&[0x01; 20]),
                    decimals: 6,
                    category: 0,
                    is_rebasing: false,
                    fixed_price_usd: Some(1.0),
                    monte_valuation_key: None,
                    monte_position_instrument: None,
                    monte_position_unit_scale: 1.0,
                    monte_strategy_id: None,
                    bid_spread_bps: 1.0,
                    ask_spread_bps: 1.0,
                    volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0,
                    wrapper_coeff: 0.0,
                    wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WETH".into(),
                    address: format_address(&[0x02; 20]),
                    decimals: 18,
                    category: 1,
                    is_rebasing: false,
                    fixed_price_usd: None,
                    monte_valuation_key: Some("weth_fv".into()),
                    monte_position_instrument: None,
                    monte_position_unit_scale: 1.0,
                    monte_strategy_id: None,
                    bid_spread_bps: 2.0,
                    ask_spread_bps: 2.0,
                    volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0,
                    wrapper_coeff: 0.0,
                    wrapper_refund_permille: 0,
                },
            ],
            vec![],
        );
        cfg.taker.enabled = true;
        cfg.taker.use_onchain_sizing_call = false;
        cfg.taker.max_trade_usd = 10_000.0;
        cfg.taker.taker_volume_buffer = 0.0;
        cfg.cadence.fastlane.enabled = false;
        cfg.taker.mon_valuation_key = Some("mon_usd".into());
        cfg.taker.pairs.push(
            serde_json::from_str(r#"{"token_in":"WETH","token_out":"USDC","monte_market_rate_key":"market"}"#)
                .unwrap(),
        );

        let head = BlockHead {
            block_number: 1000,
            block_hash: [0; 32],
            base_fee_wei: 100_000_000_000,
        };
        let live_head = Arc::new(RwLock::new(head.clone()));
        let live_snap = Arc::new(RwLock::new(snap.clone()));
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        let rates = MarketRateStore::new();

        // Local mock Moose server serving 3 scenarios (each: depth refresh + execution quote = 2 reqs):
        //   Scenario 1 (reqs 0..2): In-flight Monte invalidation during execution quote -> MUST abort!
        //   Scenario 2 (reqs 2..4): Execution quote has insufficient external capacity -> MUST abort!
        //   Scenario 3 (reqs 4..6): Stale signed Moose curve triggers 20 USDC surplus fee wiping 10 USDC arb -> MUST abort!
        let srv = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", srv.local_addr().unwrap());
        let moose = MooseClient::new(addr.clone(), [0x55; 20], 143).unwrap();
        moose.set_surplus_fee_params(5000, 100);
        let rpc = RpcClient::new(vec![addr.clone()]).unwrap();
        let leader = FastLaneLeaderClient::new(addr).unwrap();
        let v_bg = vals.clone();
        let r_bg = rates.clone();

        let handle = std::thread::spawn(move || {
            for i in 0..6 {
                let (mut s, _) = srv.accept().unwrap();
                let mut bytes = Vec::new();
                let req = loop {
                    let mut buf = [0u8; 1024];
                    let n = s.read(&mut buf).unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&buf[..n]);
                    if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n")
                        && let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes[pos + 4..])
                    {
                        break body;
                    }
                };
                if i == 1 {
                    // Scenario 1: invalidate WETH valuation + market rate while quote HTTP is in flight!
                    v_bg.invalidate("weth_fv", "test");
                    r_bg.invalidate("market", "test");
                }
                let agg = format_address(&[0x55; 20]);
                let (max_in, r0_wad) = match i {
                    3 => ("1000000000000000000", "2010000000000000000000"), // Scenario 2: only 1 WETH external cap vs 5 WETH requested!
                    5 => ("10000000000000000000", "1994000000000000000000"), // Scenario 3: stale signed baseline 1994 -> 20 USDC Moose fee > 10 USDC gross edge!
                    _ => ("10000000000000000000", "2002000000000000000000"),
                };
                let curve = json!({
                    "inputScale": "1000000000000000000",
                    "outputScale": "1000000",
                    "maxInput": max_in,
                    "r0Wad": r0_wad,
                    "r1Wad": "0",
                    "r2Wad": "0"
                });
                let body = json!({
                    "spender": agg,
                    "trade": {
                        "amountIn": req["amountIn"],
                        "minAmountOut": "9000000000",
                        "tokenIn": req["tokenIn"],
                        "tokenOut": req["tokenOut"],
                        "executionGas": 10_000_000,
                        "routes": [{
                            "curve": curve,
                            "hops": [{"pools": [{"pool": format_address(&[0x22; 20]), "curve": curve}]}]
                        }]
                    },
                    "transaction": {
                        "chainId": 143,
                        "to": agg,
                        "data": format!("0x6bfef1b7{}", "00".repeat(160))
                    }
                })
                .to_string();
                write!(
                    s,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });

        let state = TakerRuntimeState::new();
        let pricing = DefaultExecutionPricingModule::new(cfg.gas.clone(), cfg.cadence.fastlane.bid_mon);
        let timing = DefaultSendTimingModule::new(cfg.cadence.clone());

        // Scenario 1: In-flight Monte invalidation -> MUST return None!
        vals.update("weth_fv", 2200.0, true, "test");
        vals.update("mon_usd", 0.05, true, "test");
        rates.update("market", 2300.0, true, "test");
        refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
        let s1 = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await;
        assert!(s1.is_none(), "in-flight Monte invalidation must abort taker submission");

        // Scenario 2: Fresh external capacity (1 WETH) < chosen amount_in (5 WETH) -> MUST return None!
        vals.update("weth_fv", 2000.0, true, "test");
        rates.update("market", 2010.0, true, "test");
        refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
        let s2 = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await;
        assert!(s2.is_none(), "insufficient fresh external capacity must abort taker submission");

        // Scenario 3: Gross 10 USDC arb (5 WETH @ 2002 vs 2000) wiped out by 20 USDC Moose surplus fee -> MUST return None!
        vals.update("weth_fv", 2000.0, true, "test");
        rates.update("market", 2002.0, true, "test");
        refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
        let s3 = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await;
        assert!(s3.is_none(), "Moose surplus fee wiping out expected surplus must abort taker submission");

        handle.join().unwrap();
    }

    #[test]
    fn dual_shadow_modes_enforce_zero_key_local_sandbox_and_onchain_safety_gate() {
        // 1. Local shadow mode starts cleanly with ZERO env keys AND prop_amm_address = 0x000...000!
        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(),
                    address: format_address(&[0x01; 20]),
                    decimals: 6,
                    category: 0,
                    is_rebasing: false,
                    fixed_price_usd: Some(1.0),
                    monte_valuation_key: None,
                    monte_position_instrument: None,
                    monte_position_unit_scale: 1.0,
                    monte_strategy_id: None,
                    bid_spread_bps: 1.0,
                    ask_spread_bps: 1.0,
                    volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0,
                    wrapper_coeff: 0.0,
                    wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WMON".into(),
                    address: format_address(&[0x02; 20]),
                    decimals: 18,
                    category: 1,
                    is_rebasing: false,
                    fixed_price_usd: None,
                    monte_valuation_key: Some("mon_fair_usd".into()),
                    monte_position_instrument: None,
                    monte_position_unit_scale: 1.0,
                    monte_strategy_id: None,
                    bid_spread_bps: 2.0,
                    ask_spread_bps: 2.0,
                    volume_rate_bps_per_1000_usd: 0.1,
                    wrapper_kind: 0,
                    wrapper_coeff: 0.0,
                    wrapper_refund_permille: 0,
                },
            ],
            vec![],
        );
        cfg.contract.prop_amm_address = format_address(&[0u8; 20]);
        cfg.senders.updater_keys_env = "NON_EXISTENT_TEST_UPDATER_KEYS_ENV".into();
        cfg.senders.gas_refiller_key_env = "NON_EXISTENT_TEST_REFILLER_KEY_ENV".into();

        let svc = PublisherService::new_with_options(
            cfg.clone(),
            ValuationStore::new(),
            OffchainShortStore::new(),
            true,
            Some(ShadowMode::Local),
        )
        .expect("local shadow mode must start without keys or deployed PropAMM address");
        assert!(svc.rt.sender_pool.is_none());
        assert!(svc.rt.gas_refiller_signer.is_none());
        assert!(!svc.rt.capital.is_enabled());

        // Synthetic local snapshot exposes both tokens & directed pairs ready for local simulation
        let head = BlockHead {
            block_number: 500,
            block_hash: [0u8; 32],
            base_fee_wei: 50_000_000_000,
        };
        let syn = build_synthetic_local_snapshot(&cfg, &head).unwrap();
        assert_eq!(syn.token_count, 2);
        assert!(syn.shadow_mode);
        assert!(syn.is_directed_pair_enabled(0, 1));
        assert!(syn.is_directed_pair_enabled(1, 0));

        // 2. Onchain shadow mode MUST reject a pool with shadow_mode == false and accept shadow_mode == true!
        let mut live_snap = dummy_snapshot(vec![make_tok(0, 0x01, 6, 0, 1.0, 1_000_000)], vec![]);
        live_snap.shadow_mode = false;
        assert!(
            validate_shadow_mode_snapshot(ShadowMode::Onchain, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_err()
        );
        live_snap.shadow_mode = true;
        assert!(
            validate_shadow_mode_snapshot(ShadowMode::Onchain, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_ok()
        );
        // Live mode accepts either (warns if onchain shadow_mode == true)
        assert!(validate_shadow_mode_snapshot(ShadowMode::Off, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_ok());
    }

    #[test]
    fn custom_chain_feed_plugs_in_and_deduplicates_exec_event_vs_rpc_tx_settlement() {
        use crate::chain_feed::ChannelChainFeed;

        let mut cfg = base_cfg(
            vec![TokenConfig {
                symbol: "USDC".into(),
                address: format_address(&[0x01; 20]),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: Some(1.0),
                monte_valuation_key: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 1.0,
                ask_spread_bps: 1.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            }],
            vec![],
        );
        cfg.contract.prop_amm_address = format_address(&[0u8; 20]);

        let (_tx, feed) = ChannelChainFeed::new(
            "custom-exec-events",
            ChainFeedCapabilities::full_exec_events(),
            32,
        );
        let svc = PublisherService::new_with_options(
            cfg,
            ValuationStore::new(),
            OffchainShortStore::new(),
            true,
            Some(ShadowMode::Local),
        )
        .unwrap()
        .with_chain_feed(Box::new(feed));

        assert_eq!(svc.chain_feed.as_ref().unwrap().name(), "custom-exec-events");
        assert!(svc.chain_feed.as_ref().unwrap().capabilities().provides_tx_receipts);

        // Verify once-only deduplication when an execution event settles an in-flight tx before RPC!
        let tx_hash = [0x99; 32];
        svc.rt.in_flight_txs.lock().unwrap().insert(
            tx_hash,
            InFlightTxMeta {
                sender: [0x11; 20],
                nonce: 4,
                nonce_released: false,
                publication_lane: Some(LANE_PRICES),
                is_fastlane: false,
                taker_pair: None,
            },
        );
        let mut lane1 = [0u8; 32];
        lane1[31] = LANE_PRICES;
        let inc = ChainTxInclusion {
            tx_hash,
            sender: [0x11; 20],
            nonce: 4,
            status: true,
            block_number: 1005,
            gas_used: 90_000,
            effective_gas_price: 50_000_000_000,
            logs: vec![ChainLog {
                address: svc.rt.prop_amm,
                topics: vec![
                    prop_amm_core::wire::event_topic("MakerPageUpdated(uint8,bytes,uint256)"),
                    lane1,
                ],
                data: vec![],
            }],
        };
        assert!(svc.rt.handle_tx_inclusion(&inc, true), "first settlement from exec events must run");
        assert!(
            !svc.rt.handle_tx_inclusion(&inc, false),
            "second settlement from RPC fallback must be deduplicated cleanly"
        );
    }

    #[test]
    fn all_seven_pluggable_modules_wire_cleanly_through_bot_modules_and_record_metrics() {
        use crate::chain_feed::ChannelChainFeed;
        use crate::modules::{
            NoopCapitalManagementModule, NoopTakerModule, PrometheusMetricsModule,
        };
        use prop_amm_core::modules::{
            MakerExecutionPrice, MakerSendDecision, TakerPricingContext, TakerSendDecision,
            TakerTimingContext, TxFeeQuote,
        };
        use prop_amm_core::taker::TakerFireDecision;

        struct CustomPricing;
        impl ExecutionPricingModule for CustomPricing {
            fn name(&self) -> &'static str {
                "custom-mev-pricer"
            }
            fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
                MakerExecutionPrice {
                    use_fastlane: false,
                    fastlane_bid_wei: 0,
                    priority_fee_wei: 7_000_000_000,
                    max_fee_per_gas_wei: ctx.base_fee_wei + 7_000_000_000,
                    max_effective_tip_cap: None,
                }
            }
            fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
                TxFeeQuote {
                    priority_fee_wei: 2_000_000_000,
                    max_fee_per_gas_wei: ctx.base_fee_wei + 2_000_000_000,
                }
            }
            fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
                prop_amm_core::taker::evaluate_taker_fire(&ctx.inputs)
            }
        }

        struct CustomTiming;
        impl SendTimingModule for CustomTiming {
            fn name(&self) -> &'static str {
                "custom-slot-scheduler"
            }
            fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
                MakerSendDecision {
                    route: UpdateRoute::RegularDirect {
                        reason: prop_amm_core::cadence::TriggerReason::InitialBootstrap,
                    },
                    target_block: ctx.cadence.current_block + 1,
                    valid_until_block: ctx.cadence.current_block + 4,
                }
            }
            fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
                TakerSendDecision {
                    allow_send: !ctx.is_backed_off && !ctx.in_cooldown,
                    target_block: ctx.head_block + 1,
                    valid_until_block: ctx.head_block + 4,
                    reason: "custom_ok",
                }
            }
        }

        struct CustomRelayExecutor;
        impl TxExecutionModule for CustomRelayExecutor {
            fn name(&self) -> &'static str {
                "custom-private-relay"
            }
            fn execute<'a>(
                &'a self,
                _ctx: &'a TxExecutionContext,
                _req: TxExecutionRequest,
            ) -> crate::modules::BoxFuture<'a, Result<TxSubmissionReceipt>> {
                Box::pin(async { Err(anyhow!("dry test relay")) })
            }
        }

        let mut cfg = base_cfg(
            vec![TokenConfig {
                symbol: "USDC".into(),
                address: format_address(&[0x01; 20]),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: Some(1.0),
                monte_valuation_key: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 1.0,
                ask_spread_bps: 1.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            }],
            vec![],
        );
        cfg.contract.prop_amm_address = format_address(&[0u8; 20]);

        // Verify defaults have MooseTakerModule as the default taker module (enabled by default in config!)
        let default_mods = BotModules::defaults(&cfg, ShadowMode::Local).unwrap();
        assert_eq!(default_mods.taker.name(), "default-moose-taker");
        assert!(!default_mods.taker.is_enabled(), "empty pairs should idle cleanly");
        assert_eq!(default_mods.pricing.name(), "default-basic-pricing");
        assert_eq!(default_mods.timing.name(), "default-cadence-timing");
        assert_eq!(default_mods.capital.name(), "default-neverland-euler-lending");
        assert_eq!(default_mods.executor.name(), "default-fastlane-or-pga-rpc");
        assert_eq!(default_mods.metrics.name(), "prometheus-grafana");

        // Now override every module through BotModules builder and run local simulated Maker push!
        let (_tx, feed) = ChannelChainFeed::new(
            "custom-exec-feed",
            ChainFeedCapabilities::full_exec_events(),
            16,
        );
        let prom = Arc::new(PrometheusMetricsModule::new());
        let custom_mods = default_mods
            .with_chain_feed(Box::new(feed))
            .with_taker_module(Arc::new(NoopTakerModule))
            .with_pricing_module(Arc::new(CustomPricing))
            .with_timing_module(Arc::new(CustomTiming))
            .with_capital_module(Arc::new(NoopCapitalManagementModule))
            .with_execution_module(Arc::new(CustomRelayExecutor))
            .with_metrics_module(prom.clone());

        let svc = PublisherService::new_with_modules(
            cfg.clone(),
            ValuationStore::new(),
            OffchainShortStore::new(),
            true,
            Some(ShadowMode::Local),
            custom_mods,
        )
        .unwrap();

        assert_eq!(svc.chain_feed.as_ref().unwrap().name(), "custom-exec-feed");
        assert_eq!(svc.rt.taker.name(), "noop-taker");
        assert_eq!(svc.rt.pricing.name(), "custom-mev-pricer");
        assert_eq!(svc.rt.timing.name(), "custom-slot-scheduler");
        assert_eq!(svc.rt.capital.name(), "noop-capital");
        assert_eq!(svc.rt.executor.name(), "custom-private-relay");
        assert_eq!(svc.rt.metrics.name(), "prometheus-grafana");

        let head = BlockHead {
            block_number: 4242,
            block_hash: [0u8; 32],
            base_fee_wei: 50_000_000_000,
        };
        let snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
        svc.rt.metrics.on_block(head.block_number, head.base_fee_wei, &snap, false);
        svc.rt.maybe_simulate_local_price_push(&head, &snap);

        let rendered = prom.render_snapshot();
        assert!(rendered.contains("prop_amm_block_number 4242"));
        assert!(
            rendered.contains("prop_amm_maker_price_pushes_total{lane=\"regular\",simulated=\"true\"} 1"),
            "expected simulated regular push metric, got:\n{rendered}"
        );
    }

    #[tokio::test]
    async fn atomic_sequence_reservation_custom_taker_guard_and_receipt_completeness_hold() {
        use crate::modules::{PrometheusMetricsModule, TakerExecutionPlan};
        use prop_amm_core::taker::TakerFireDecision;

        // 1. Atomic price sequence reservation prevents Maker + Taker concurrent collision!
        let mut trk = PublicationTracker::default();
        let (r1, s1) = trk
            .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2000.0])
            .unwrap();
        let (r2, s2) = trk
            .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2001.0])
            .unwrap();
        assert_eq!((s1, s2), (2, 3), "concurrent reservations must receive distinct monotonic sequences");
        trk.cancel_price_reservation(r2);
        let (_, s3) = trk
            .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2002.0])
            .unwrap();
        assert_eq!(s3, 3, "cancelling an uncommitted reservation frees its sequence cleanly");
        trk.commit_price_reservation(r1, [0x77; 32]);

        // 2. Custom taker returning `should_fire = false` MUST be blocked before reaching TxExecutionModule!
        let exec_calls = Arc::new(AtomicU32::new(0));
        struct CountingExec(Arc<AtomicU32>);
        impl TxExecutionModule for CountingExec {
            fn name(&self) -> &'static str {
                "counting-exec"
            }
            fn execute<'a>(
                &'a self,
                _ctx: &'a TxExecutionContext,
                _req: TxExecutionRequest,
            ) -> crate::modules::BoxFuture<'a, Result<TxSubmissionReceipt>> {
                self.0.fetch_add(1, Ordering::AcqRel);
                Box::pin(async { Err(anyhow!("should never be called")) })
            }
        }
        struct UnauthorizedTaker;
        impl TakerModule for UnauthorizedTaker {
            fn name(&self) -> &'static str {
                "unauthorized-taker"
            }
            fn is_enabled(&self) -> bool {
                true
            }
            fn refresh_interval(&self) -> Duration {
                Duration::from_secs(30)
            }
            fn on_startup<'a>(&'a self, _: &'a TakerContext<'a>) -> crate::modules::BoxFuture<'a, Result<()>> {
                Box::pin(async { Ok(()) })
            }
            fn refresh_liquidity<'a>(&'a self, _: &'a TakerContext<'a>) -> crate::modules::BoxFuture<'a, ()> {
                Box::pin(async {})
            }
            fn plan_execution<'a>(
                &'a self,
                ctx: &'a TakerPlanContext<'a>,
            ) -> crate::modules::BoxFuture<'a, Option<TakerExecutionPlan>> {
                let h = ctx.head.clone();
                Box::pin(async move {
                    Some(TakerExecutionPlan {
                        pair_label: "USDC->WETH".into(),
                        pair_key: ([0x01; 20], [0x02; 20]),
                        tokens_touched: vec![[0x01; 20], [0x02; 20]],
                        amount_in_raw: 1_000_000,
                        planned_min_amount_out_raw: 1,
                        expected_gross_out_human: 1.0,
                        expected_net_out_human: 1.0,
                        protocol_fee_usd: 0.0,
                        expected_surplus_usd: 0.01,
                        decision: TakerFireDecision {
                            should_fire: false, // Deliberately unauthorized!
                            raw_gas_cost_usd: 0.50,
                            min_gas_hurdle_usd: 0.60,
                            net_surplus_usd: -0.59,
                            payment: TakerPayment::DirectPga { priority_fee_wei: 1_000_000_000 },
                            max_allowed_tip_wei: 0,
                            reason: "below_gas_surplus_hurdle",
                        },
                        outer_gas_limit: 500_000,
                        taker_calldata: vec![0xde, 0xad, 0xbe, 0xef],
                        used_onchain_sizing: false,
                        fresh_head: h.clone(),
                        target_block: h.block_number + 1,
                        valid_until_block: h.block_number + 6,
                        min_pga_tip_wei: 1_000_000_000,
                        bundled_price_plan: None,
                        requires_bundled_prices: false,
                    })
                })
            }
            fn is_backed_off(&self) -> bool {
                false
            }
            fn on_attempt_dispatched(&self, _: ([u8; 20], [u8; 20])) {}
            fn on_dispatch_error(&self, _: ([u8; 20], [u8; 20])) {}
            fn on_tx_confirmed(&self, _: ([u8; 20], [u8; 20]), _: bool) {}
        }

        let mut cfg = base_cfg(
            vec![TokenConfig {
                symbol: "USDC".into(),
                address: format_address(&[0x01; 20]),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: Some(1.0),
                monte_valuation_key: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 1.0,
                ask_spread_bps: 1.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            }],
            vec![],
        );
        cfg.contract.prop_amm_address = format_address(&[0u8; 20]);
        let prom = Arc::new(PrometheusMetricsModule::new());
        let mods = BotModules::defaults(&cfg, ShadowMode::Local)
            .unwrap()
            .with_taker_module(Arc::new(UnauthorizedTaker))
            .with_execution_module(Arc::new(CountingExec(exec_calls.clone())))
            .with_metrics_module(prom.clone());
        let svc = PublisherService::new_with_modules(
            cfg.clone(),
            ValuationStore::new(),
            OffchainShortStore::new(),
            true,
            Some(ShadowMode::Local),
            mods,
        )
        .unwrap();
        let head = BlockHead {
            block_number: 1000,
            block_hash: [0u8; 32],
            base_fee_wei: 50_000_000_000,
        };
        let mut snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
        snap.taker_contract = [0x99; 20];
        *svc.rt.latest_snap.write().unwrap() = snap.clone();

        svc.rt.maybe_run_taker(&head, &snap).await;
        assert_eq!(exec_calls.load(Ordering::Acquire), 0);
        assert_eq!(svc.rt.virtual_shadow.lock().unwrap().sim_taker_fills, 0);

        // 3. Header-only exec-event receipt (status=true, empty logs) must NOT clobber the subsequent
        //    complete RPC receipt, AND composite gas must NOT be double-counted across Maker + Taker!
        let tx_hash = [0x88; 32];
        svc.rt.in_flight_txs.lock().unwrap().insert(
            tx_hash,
            InFlightTxMeta {
                sender: [0x11; 20],
                nonce: 7,
                nonce_released: false,
                publication_lane: Some(LANE_PRICES),
                is_fastlane: false,
                taker_pair: Some(TakerPairMeta {
                    key: ([0x01; 20], [0x02; 20]),
                    label: "USDC->WETH".into(),
                }),
            },
        );
        let header_only = ChainTxInclusion {
            tx_hash,
            sender: [0x11; 20],
            nonce: 7,
            status: true,
            block_number: 1001,
            gas_used: 1_000_000,
            effective_gas_price: 100_000_000_000, // 0.10 MON
            logs: vec![],
        };
        assert!(
            !svc.rt.handle_tx_inclusion(&header_only, true),
            "header-only exec-event receipt with empty logs must defer final settlement to full receipt"
        );
        assert!(
            svc.rt.in_flight_txs.lock().unwrap().get(&tx_hash).is_some_and(|m| m.nonce_released),
            "EOA nonce must still be marked released immediately while awaiting full logs"
        );

        let mut lane1 = [0u8; 32];
        lane1[31] = LANE_PRICES;
        let full_rpc_receipt = ChainTxInclusion {
            logs: vec![
                ChainLog {
                    address: svc.rt.prop_amm,
                    topics: vec![
                        prop_amm_core::wire::event_topic("MakerPageUpdated(uint8,bytes,uint256)"),
                        lane1,
                    ],
                    data: vec![],
                },
                ChainLog {
                    address: svc.rt.prop_amm,
                    topics: vec![prop_amm_core::wire::event_topic(
                        "TakerExecutionCompleted(address,address,uint256)",
                    )],
                    data: vec![],
                },
            ],
            ..header_only
        };
        assert!(svc.rt.handle_tx_inclusion(&full_rpc_receipt, false));
        let rendered = prom.render_snapshot();
        assert!(rendered.contains("prop_amm_taker_outcomes_total{pair=\"USDC->WETH\",outcome=\"filled\"} 1"));
        assert!(rendered.contains("prop_amm_maker_tx_outcomes_total{lane=\"1\",outcome=\"applied\"} 1"));
        // 0.10 MON counted ONCE on taker counter and 0.0 on maker counter (no double-counting!)
        assert!(rendered.contains("prop_amm_taker_gas_spent_mon_total 0.100000"));
        assert!(rendered.contains("prop_amm_maker_gas_spent_mon_total 0.000000"));
    }

    #[tokio::test]
    async fn taker_enforces_post_http_max_notional_signed_min_out_and_direct_pga_gas() {
        use prop_amm_core::modules::{
            MakerSendDecision, TakerSendDecision, TakerTimingContext,
        };
        use prop_amm_core::taker::compute_taker_outer_gas_limit;
        use prop_amm_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP};
        use serde_json::json;
        use std::io::{Read, Write};
        use std::net::TcpListener;

        let mut snap = dummy_snapshot(
            vec![
                make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
                make_tok(1, 0x02, 18, 1, 0.05, 500_000_000_000_000_000_000_000), // WMON @ $0.05
            ],
            vec![
                DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
                DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            ],
        );
        let mut caps = Word::zero();
        caps.or_bits(0, 24, 0x00ff_ffff).unwrap();
        caps.or_bits(24, 24, 0x00ff_ffff).unwrap();
        snap.page_words[usize::from(SLOT_TOKEN_CAP)] = caps;
        snap.page_words[usize::from(SLOT_CATEGORY_CAP)] = caps;
        snap.taker_contract = [0x99; 20];

        let mut cfg = base_cfg(
            vec![
                TokenConfig {
                    symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                    is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
                TokenConfig {
                    symbol: "WMON".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                    is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("wmon_fv".into()),
                    monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                    bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                    wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
                },
            ],
            vec![],
        );
        cfg.taker.enabled = true;
        cfg.taker.use_onchain_sizing_call = false;
        cfg.taker.max_trade_usd = 1_000.0;
        cfg.taker.taker_volume_buffer = 0.0;
        cfg.taker.fastlane_bid_pct = 0.0; // Forces DirectPga even when FastLane leader is enabled!
        cfg.cadence.fastlane.enabled = true;
        cfg.taker.mon_valuation_key = Some("wmon_fv".into());
        cfg.taker.pairs.push(
            serde_json::from_str(r#"{"token_in":"WMON","token_out":"USDC","monte_market_rate_key":"market"}"#)
                .unwrap(),
        );

        let head = BlockHead { block_number: 1000, block_hash: [0; 32], base_fee_wei: 50_000_000_000 };
        let live_head = Arc::new(RwLock::new(head.clone()));
        let live_snap = Arc::new(RwLock::new(snap.clone()));
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        let rates = MarketRateStore::new();

        // Mock server handles:
        //   req 0: depth refresh
        //   req 1: Scenario A (in-flight WMON fair value jumps $0.050 -> $0.055 pushing 20k WMON to $1,100 > $1,000 max_trade_usd -> MUST abort!)
        //   req 2: Scenario B (Moose signed minAmountOut = 1,050 USDC > modeled 1,020 USDC -> MUST abort!)
        //   req 3: Scenario C (valid quote with fastlane_bid_pct = 0 -> MUST choose DirectPga with DirectPga outer gas limit, NOT FastLane gas!)
        let srv = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", srv.local_addr().unwrap());
        let moose = MooseClient::new(addr.clone(), [0x55; 20], 143).unwrap();
        moose.set_surplus_fee_params(0, 0);
        let rpc = RpcClient::new(vec![addr.clone()]).unwrap();
        let leader = FastLaneLeaderClient::new(addr).unwrap();
        let v_bg = vals.clone();

        let handle = std::thread::spawn(move || {
            for i in 0..4 {
                let (mut s, _) = srv.accept().unwrap();
                let mut bytes = Vec::new();
                let req = loop {
                    let mut buf = [0u8; 1024];
                    let n = s.read(&mut buf).unwrap();
                    assert!(n > 0);
                    bytes.extend_from_slice(&buf[..n]);
                    if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n")
                        && let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes[pos + 4..])
                    {
                        break body;
                    }
                };
                if i == 1 {
                    // Jump WMON fair value from $0.050 to $0.055 mid-flight ($1,000 -> $1,100 > max_trade_usd!)
                    v_bg.update("wmon_fv", 0.055, true, "test");
                }
                let agg = format_address(&[0x55; 20]);
                let min_out = if i == 2 { "1050000000" } else { "900000000" };
                let curve = json!({
                    "inputScale": "1000000000000000000",
                    "outputScale": "1000000",
                    "maxInput": "100000000000000000000000",
                    "r0Wad": "51000000000000000",
                    "r1Wad": "0",
                    "r2Wad": "0"
                });
                let body = json!({
                    "spender": agg,
                    "trade": {
                        "amountIn": req["amountIn"],
                        "minAmountOut": min_out,
                        "tokenIn": req["tokenIn"],
                        "tokenOut": req["tokenOut"],
                        "executionGas": 10_000_000,
                        "routes": [{
                            "curve": curve,
                            "hops": [{"pools": [{"pool": format_address(&[0x22; 20]), "curve": curve}]}]
                        }]
                    },
                    "transaction": {
                        "chainId": 143,
                        "to": agg,
                        "data": format!("0x6bfef1b7{}", "00".repeat(160)),
                        "gas": 10_500_000
                    }
                })
                .to_string();
                write!(
                    s,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                )
                .unwrap();
            }
        });

        let state = TakerRuntimeState::new();
        let pricing = DefaultExecutionPricingModule::new(cfg.gas.clone(), cfg.cadence.fastlane.bid_mon);
        struct ShiftTiming;
        impl SendTimingModule for ShiftTiming {
            fn name(&self) -> &'static str { "shift-timing" }
            fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
                MakerSendDecision { route: UpdateRoute::Skip, target_block: ctx.cadence.current_block + 2, valid_until_block: ctx.cadence.current_block + 6 }
            }
            fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
                TakerSendDecision { allow_send: true, target_block: ctx.head_block + 2, valid_until_block: ctx.head_block + 6, reason: "ok" }
            }
        }
        let timing = ShiftTiming;

        // Initial depth refresh
        vals.update("wmon_fv", 0.05, true, "test");
        rates.update("market", 0.056, true, "test");
        refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;

        // Scenario A: Repriced notional ($1,100) exceeds max_trade_usd ($1,000) -> MUST abort!
        let a = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await;
        assert!(a.is_none(), "post-HTTP repriced notional > max_trade_usd must abort");

        // Scenario B: Signed Moose minAmountOut (1,050 USDC) > modeled gross output (1,020 USDC) -> MUST abort!
        vals.update("wmon_fv", 0.05, true, "test");
        rates.update("market", 0.051, true, "test");
        let b = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await;
        assert!(b.is_none(), "signed Moose minAmountOut exceeding modeled gross output must abort");

        // Scenario C: Valid DirectPga submission uses exact DirectPga outer gas (NOT FastLane gas!) and respects timing target_block!
        let c = plan_best_taker_submission(
            &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
            &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
        )
        .await
        .expect("valid DirectPga submission must succeed");
        assert!(matches!(c.decision.payment, TakerPayment::DirectPga { .. }));
        assert_eq!(c.target_block, 1002);
        let expected_direct_gas = compute_taker_outer_gas_limit(
            10_500_000,
            10_000_000,
            cfg.taker.wrapper_gas_overhead,
            false,
            c.bundled_price_plan.is_some(),
        );
        assert_eq!(c.outer_gas_limit, expected_direct_gas, "DirectPga must never carry phantom FastLane gas overhead");

        handle.join().unwrap();
    }
}
