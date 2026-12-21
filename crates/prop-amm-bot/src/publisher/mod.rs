//! Main PropAMM publisher service:
//! - Reads PropAMM Page 0 state atomically in ONE pinned `getPoolData(0, 20)` RPC call
//! - Consumes scoped, sequence-ordered valuations & offchain shorts from Monte
//! - Propagates missing-mark dependencies across shared categories & nonzero covariance (never fabricates $1!)
//! - Separates confirmed canonical onchain state from pending txs (verified via `MakerPageUpdated` logs)
//! - Bounds price payloads with `validUntilBlock` and monotonic `riskSequence` / `wrapperSequence`
//! - Remaps risk/wrapper/covariance policies cleanly across token/category retirement compaction
//! - Converts multi-token onchain borrows & Monte shorts into category anchor units (failing closed on RPC/stale errors)
//! - Runs write-ahead durable EOA refills and xStock multiplier syncs in non-blocking background workers

mod lanes;
mod planning;
mod refill;
mod shadow;
mod tracker;

#[cfg(test)]
mod tests;

pub use planning::{
    PricePlan, allowed_side_bits, build_price_plan, build_price_plan_with_compromised,
    build_risk_input, build_synthetic_local_snapshot, build_wrapper_input,
    compute_compromised_categories, map_onchain_to_config_categories,
    validate_shadow_mode_snapshot, wrappers_need_publish,
};

use planning::empty_placeholder_snapshot;
use shadow::VirtualShadowState;
use tracker::{LANE_RISK, LANE_WRAPPERS, PublicationTracker};

use crate::chain_feed::{ChainFeed, ChainFeedContext, NatsExecEventsFeed, RpcPollingChainFeed};
use crate::leader::FastLaneLeaderClient;
use crate::modules::{
    BotModules, CapitalCycleContext, CapitalManagementModule, MetricsPublisherModule,
    PolicyContext, PolicyModule, RiskPolicyContext, RiskPushDecision, TakerContext, TakerModule,
    TxExecutionContext, TxExecutionModule, spawn_metrics_http_server,
};
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::rpc::{BlockHead, RpcClient, TxReceipt};
use crate::state::{MarketRateStore, OffchainShortStore, ValuationStore};
use anyhow::{Context, Result, anyhow, bail};
use prop_amm_core::chain_feed::{
    ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainLog, ChainTxInclusion,
    PoolDeltaOutcome, apply_prop_amm_log,
};
use prop_amm_core::config::{BotConfig, ShadowMode};
use prop_amm_core::gas_scaler::GasScaler;
use prop_amm_core::modules::{
    ExecutionPricingModule, SendTimingModule, SenderStatusMetric, TxExecutionRequest,
    TxSubmissionReceipt,
};
use prop_amm_core::sender_pool::SenderPool;
use prop_amm_core::signer::LocalSigner;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::{format_address, parse_address};
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};

const EARLY_INCLUSION_RING_CAPACITY: usize = 32;
const EARLY_INCLUSION_TTL: Duration = Duration::from_secs(5);
const SNAPSHOT_HISTORY_CAPACITY: usize = 8;
const RECEIPT_RPC_DEFER_MS: u64 = 1_500;
const RECEIPT_TIMEOUT_SECS: u64 = 6;

/// Panic-safe RAII single-flight concurrency guard releasing an `AtomicBool` on drop.
struct BusyGuard(Arc<AtomicBool>);

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

fn try_acquire_busy(flag: &Arc<AtomicBool>) -> Option<BusyGuard> {
    flag.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .ok()
        .map(|_| BusyGuard(flag.clone()))
}

#[derive(Clone, Debug)]
struct TakerPairMeta {
    key: ([u8; 20], [u8; 20]),
    label: String,
}

struct BatchTxSubmissionItem {
    req: TxExecutionRequest,
    publication_lane: Option<u8>,
    publication_seq: Option<u16>,
    price_reservation_id: Option<u64>,
    risk_meta: Option<tracker::ConfirmedRiskMeta>,
    taker_pair: Option<TakerPairMeta>,
}

#[derive(Clone, Debug)]
struct InFlightTxMeta {
    sender: [u8; 20],
    nonce: u64,
    nonce_released: bool,
    submitted_at: Instant,
    publication_lane: Option<u8>,
    publication_seq: Option<u16>,
    risk_meta: Option<tracker::ConfirmedRiskMeta>,
    is_fastlane: bool,
    taker_pair: Option<TakerPairMeta>,
}

struct AsyncResnapshotResult {
    head: BlockHead,
    ev_head: ChainBlockHead,
    snap: Arc<DecodedPoolSnapshot>,
    from_fallback: bool,
    refresh_senders: bool,
    requested_fence: u64,
    allow_lower_height: bool,
}

struct AsyncResnapshotDone {
    result: Option<AsyncResnapshotResult>,
}

struct PendingResnapRequest {
    target_head: Option<(BlockHead, ChainBlockHead)>,
    from_fallback: bool,
    refresh_senders: bool,
    requested_fence: u64,
    allow_lower_height: bool,
    reason: &'static str,
}

#[derive(Clone)]
struct HistoryEntry {
    head: BlockHead,
    parent_hash: [u8; 32],
    proposal_id: Option<[u8; 32]>,
    snap: Arc<DecodedPoolSnapshot>,
}

/// Outcome of pruning a rejected consensus proposal from [`SnapshotHistory`].
#[derive(Debug)]
enum RejectionOutcome {
    /// The rejected proposal was NOT on the active branch (e.g. a late rejection of an already-
    /// superseded sibling proposal or a pre-`BlockEnd` rejection); active `head` stays intact.
    InactiveBranchPruned,
    /// The rejected proposal lay on the active branch and was rolled back in O(1) to this
    /// surviving ancestor snapshot with zero RPC calls.
    RolledBack(BlockHead, Arc<DecodedPoolSnapshot>),
    /// The rejected proposal affected (or could not be proven disjoint from) the active branch,
    /// and no surviving ancestor exists in the ring; caller must fail closed and resnapshot.
    NeedsRecoveryResnapshot,
}

/// Bounded ring of recent canonical/optimistic snapshots with explicit `parent_hash` &
/// `proposal_id` lineage enabling O(1) zero-RPC rollback on Monad `ProposalRejected` without
/// disturbing valid sibling branches.
#[derive(Default)]
struct SnapshotHistory {
    entries: VecDeque<HistoryEntry>,
}

impl SnapshotHistory {
    fn push(
        &mut self,
        head: BlockHead,
        parent_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
        snap: Arc<DecodedPoolSnapshot>,
    ) {
        if let Some(last) = self.entries.back()
            && last.head.block_number == head.block_number
            && last.head.block_hash == head.block_hash
            && last.proposal_id == proposal_id
        {
            self.entries.pop_back();
        }
        self.entries.push_back(HistoryEntry {
            head,
            parent_hash,
            proposal_id,
            snap,
        });
        while self.entries.len() > SNAPSHOT_HISTORY_CAPACITY {
            self.entries.pop_front();
        }
    }

    fn find_by_hash(&self, hash: [u8; 32]) -> Option<(&BlockHead, &Arc<DecodedPoolSnapshot>)> {
        if hash == [0u8; 32] {
            return None;
        }
        self.entries
            .iter()
            .rev()
            .find(|e| e.head.block_hash == hash)
            .map(|e| (&e.head, &e.snap))
    }

    /// Prunes `(rejected_block, rejected_hash, rejected_proposal_id)` and ONLY its true
    /// descendants (via `parent_hash` lineage), leaving valid sibling branches and their children
    /// intact while failing closed if ancestry of `active_head` cannot be established.
    fn rollback_rejected(
        &mut self,
        active_head: &BlockHead,
        rejected_block: u64,
        rejected_hash: [u8; 32],
        rejected_proposal_id: Option<[u8; 32]>,
    ) -> RejectionOutcome {
        let len = self.entries.len();
        let mut is_rejected = vec![false; len];
        let mut rejected_hashes: HashSet<[u8; 32]> = HashSet::new();
        if rejected_hash != [0u8; 32] {
            rejected_hashes.insert(rejected_hash);
        }

        // 1. Mark direct matches for the rejected proposal.
        for (idx, entry) in self.entries.iter().enumerate() {
            if entry.head.block_number != rejected_block {
                continue;
            }
            let matched = match (rejected_proposal_id, entry.proposal_id) {
                (Some(rp), Some(ep)) => rp == ep,
                _ if rejected_hash != [0u8; 32] && entry.head.block_hash != [0u8; 32] => {
                    entry.head.block_hash == rejected_hash
                }
                _ => rejected_hash == [0u8; 32] && rejected_proposal_id.is_none(),
            };
            if matched {
                is_rejected[idx] = true;
                if entry.head.block_hash != [0u8; 32] {
                    rejected_hashes.insert(entry.head.block_hash);
                }
            }
        }

        // 2. Fixed-point propagate rejection ONLY to true descendants via `parent_hash`
        //    (wildcard rejections with zero hash and no proposal_id also reject higher heights).
        let is_wildcard = rejected_hash == [0u8; 32] && rejected_proposal_id.is_none();
        loop {
            let mut changed = false;
            for (idx, entry) in self.entries.iter().enumerate() {
                if is_rejected[idx] || entry.head.block_number <= rejected_block {
                    continue;
                }
                let child_of_rejected = is_wildcard
                    || (entry.parent_hash != [0u8; 32]
                        && rejected_hashes.contains(&entry.parent_hash));
                if child_of_rejected {
                    is_rejected[idx] = true;
                    if entry.head.block_hash != [0u8; 32] {
                        rejected_hashes.insert(entry.head.block_hash);
                    }
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        // 3. Determine whether `active_head` lies on (or cannot be proven disjoint from) the
        //    rejected branch before removing entries.
        let active_affected = if rejected_block > active_head.block_number {
            // Rejection of a higher/in-progress proposal (e.g. before BlockEnd) cannot invalidate
            // an already-accepted lower canonical head.
            false
        } else if is_wildcard {
            true
        } else {
            let active_idx = self.entries.iter().rposition(|e| {
                e.head.block_number == active_head.block_number
                    && e.head.block_hash == active_head.block_hash
            });
            if let Some(aidx) = active_idx {
                if is_rejected[aidx] {
                    true
                } else if rejected_block == active_head.block_number {
                    // Active head is a different sibling at the exact same height -> unaffected!
                    false
                } else {
                    // `rejected_block < active_head.block_number`: walk `parent_hash` lineage
                    // backward to prove `active_head` passes through a NON-rejected sibling at
                    // `rejected_block`. If the lineage chain breaks before `rejected_block`,
                    // fail closed and treat `active_head` as affected.
                    let mut cur_idx = aidx;
                    let mut proven_disjoint = false;
                    for _ in 0..=SNAPSHOT_HISTORY_CAPACITY {
                        let cur = &self.entries[cur_idx];
                        if cur.head.block_number == rejected_block {
                            proven_disjoint = !is_rejected[cur_idx];
                            break;
                        }
                        if cur.head.block_number < rejected_block {
                            break;
                        }
                        let p_hash = cur.parent_hash;
                        if p_hash == [0u8; 32] {
                            break;
                        }
                        if let Some(pidx) = self.entries.iter().rposition(|e| {
                            e.head.block_number < cur.head.block_number
                                && e.head.block_hash == p_hash
                        }) {
                            if is_rejected[pidx] {
                                break;
                            }
                            cur_idx = pidx;
                        } else {
                            break;
                        }
                    }
                    !proven_disjoint
                }
            } else {
                // Active head not found in ring: fail closed unless clearly a different hash at
                // the same height.
                !(rejected_block == active_head.block_number
                    && rejected_hash != [0u8; 32]
                    && active_head.block_hash != [0u8; 32]
                    && rejected_hash != active_head.block_hash)
            }
        };

        // 4. Capture the rejected proposal's parent hash (if known) before pruning, then retain
        //    only non-rejected entries.
        let rejected_parent_hash = self
            .entries
            .iter()
            .enumerate()
            .rev()
            .find(|(idx, e)| is_rejected[*idx] && e.head.block_number == rejected_block)
            .map(|(_, e)| e.parent_hash)
            .unwrap_or([0u8; 32]);

        let mut keep_iter = is_rejected.into_iter();
        self.entries.retain(|_| !keep_iter.next().unwrap_or(false));

        if !active_affected {
            return RejectionOutcome::InactiveBranchPruned;
        }

        // Prefer the exact parent snapshot of the rejected proposal; otherwise pick the highest
        // surviving entry strictly below `rejected_block`.
        if rejected_parent_hash != [0u8; 32]
            && let Some(parent) = self
                .entries
                .iter()
                .rev()
                .find(|e| e.head.block_hash == rejected_parent_hash)
        {
            return RejectionOutcome::RolledBack(parent.head.clone(), Arc::clone(&parent.snap));
        }
        if let Some(ancestor) = self
            .entries
            .iter()
            .rev()
            .find(|e| e.head.block_number < rejected_block)
        {
            return RejectionOutcome::RolledBack(
                ancestor.head.clone(),
                Arc::clone(&ancestor.snap),
            );
        }
        RejectionOutcome::NeedsRecoveryResnapshot
    }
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
    policy: Arc<dyn PolicyModule>,
    latest_head: Arc<RwLock<BlockHead>>,
    latest_snap: Arc<RwLock<Arc<DecodedPoolSnapshot>>>,
    sender_pool: Option<Arc<Mutex<SenderPool>>>,
    gas_refiller_signer: Option<LocalSigner>,
    gas_scaler: Arc<Mutex<GasScaler>>,
    tracker: Arc<Mutex<PublicationTracker>>,
    in_flight_txs: Arc<Mutex<HashMap<[u8; 32], InFlightTxMeta>>>,
    /// Bounded buffer of recent execution-event inclusions from our own tracked EOAs that arrived
    /// before `register_submitted_tx` inserted the hash (e.g. colocated shared-memory event ring
    /// beating the HTTP `sendRawTransaction` response).
    early_inclusions: Arc<Mutex<VecDeque<(Instant, ChainTxInclusion)>>>,
    /// True while a healthy external execution-events feed is supplying `ChainEvent::TxIncluded`
    /// confirmations; lets the RPC receipt watcher defer polling so zero redundant receipt RPCs run.
    exec_events_receipts_active: Arc<AtomicBool>,
    /// Monotonic reorg/invalidation fence shared with `TxExecutionContext` so in-flight scheduled
    /// broadcasts abort before hitting the wire if consensus rejects/reorgs the target proposal.
    reorg_fence: Arc<AtomicU64>,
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
    trading_busy: Arc<AtomicBool>,
    taker_depth_busy: Arc<AtomicBool>,
    shadow_probe_busy: Arc<AtomicBool>,
    sender_poll_busy: Arc<AtomicBool>,
    resnap_busy: Arc<AtomicBool>,
    receipt_sweep_busy: Arc<AtomicBool>,
    last_calibrated_gen: Arc<AtomicU32>,
    last_risk_calibrated_gen: Arc<AtomicU32>,
    last_wrapper_calibrated_gen: Arc<AtomicU32>,
    last_risk_shorts_rev: Arc<AtomicU64>,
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
            let mut high_balance_addrs = Vec::with_capacity(cfg.senders.high_balance_senders.len());
            for raw in &cfg.senders.high_balance_senders {
                high_balance_addrs.push(parse_address(raw)?);
            }
            let pool = SenderPool::new_with_idle_poll(
                signers,
                cfg.senders.reuse_after_blocks,
                cfg.senders.idle_poll_interval_blocks,
            )?
            .with_replacement_bump_pct(u128::from(cfg.senders.replacement_bump_pct))
            .with_high_balance_senders(&high_balance_addrs);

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
                policy: modules.policy,
                latest_head: Arc::new(RwLock::new(BlockHead {
                    block_number: 0,
                    block_hash: [0u8; 32],
                    base_fee_wei: 0,
                })),
                latest_snap: Arc::new(RwLock::new(Arc::new(empty_placeholder_snapshot()))),
                sender_pool,
                gas_refiller_signer,
                gas_scaler: Arc::new(Mutex::new(gas_scaler)),
                tracker: Arc::new(Mutex::new(PublicationTracker::default())),
                in_flight_txs: Arc::new(Mutex::new(HashMap::new())),
                early_inclusions: Arc::new(Mutex::new(VecDeque::with_capacity(
                    EARLY_INCLUSION_RING_CAPACITY,
                ))),
                exec_events_receipts_active: Arc::new(AtomicBool::new(false)),
                reorg_fence: Arc::new(AtomicU64::new(1)),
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
                trading_busy: Arc::new(AtomicBool::new(false)),
                taker_depth_busy: Arc::new(AtomicBool::new(false)),
                shadow_probe_busy: Arc::new(AtomicBool::new(false)),
                sender_poll_busy: Arc::new(AtomicBool::new(false)),
                resnap_busy: Arc::new(AtomicBool::new(false)),
                receipt_sweep_busy: Arc::new(AtomicBool::new(false)),
                last_calibrated_gen: Arc::new(AtomicU32::new(0)),
                last_risk_calibrated_gen: Arc::new(AtomicU32::new(0)),
                last_wrapper_calibrated_gen: Arc::new(AtomicU32::new(0)),
                last_risk_shorts_rev: Arc::new(AtomicU64::new(0)),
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
        self.rt.policy = modules.policy;
        self
    }

    /// Injects a shared [`MarketRateStore`] so external producers (e.g. `monte-inprocess` or custom
    /// modules) write to the exact same store that `PublisherService` and `TakerModule` read.
    pub fn with_market_rates(mut self, market_rates: MarketRateStore) -> Self {
        self.rt.market_rates = market_rates;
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

    /// Replace the default static config policy with your own unified Maker+Taker [`PolicyModule`].
    pub fn with_policy_module(mut self, policy: Arc<dyn PolicyModule>) -> Self {
        self.rt.policy = policy;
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
                side_control_subjects: rt.cfg.monte.side_control_subjects.clone(),
                taker_rate_subjects: if rt.cfg.taker.enabled || rt.taker.is_enabled() {
                    rt.cfg.taker.rate_subjects.clone()
                } else {
                    Vec::new()
                },
                allowed_strategy_ids: rt.cfg.monte.allowed_strategy_ids.clone(),
                known_valuation_keys: rt
                    .cfg
                    .monte
                    .tokens
                    .iter()
                    .filter_map(|t| t.monte_valuation_key.clone())
                    .collect::<HashSet<_>>(),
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
        let mut snap = Arc::new(if synthetic_local {
            build_synthetic_local_snapshot(&rt.cfg, &head)?
        } else {
            rt.rpc.read_prop_amm_state_at(rt.prop_amm, &head.block_tag()).await?
        });
        validate_shadow_mode_snapshot(rt.shadow_mode, rt.prop_amm, &snap, &rt.cfg.chain.rpc_urls)?;
        *rt.latest_snap.write().expect("latest_snap lock") = Arc::clone(&snap);
        let mut snap_history = SnapshotHistory::default();
        snap_history.push(
            head.clone(),
            snap.parent_block_hash,
            None,
            Arc::clone(&snap),
        );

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
            let _ = rt.poll_senders_rpc(head.block_number, true, true).await;
        }
        rt.policy.on_block_state(&head, &snap);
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
            policy = rt.policy.name(),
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
                initial_head: ChainBlockHead::new(
                    head.block_number,
                    head.block_hash,
                    None,
                    head.base_fee_wei,
                ),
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

        // Unified state-acceptance gate shared by `ChainEvent::Block`, async resnapshots, and fallback RPC poll:
        // enforces Onchain shadow-mode fail-closed shutdown, tracker reconciliation, zero-copy
        // `Arc<DecodedPoolSnapshot>` publication, parent-history retention, and metrics recording.
        let accept_snapshot = |rt: &SharedRuntime,
                               head: &mut BlockHead,
                               snap: &mut Arc<DecodedPoolSnapshot>,
                               history: &mut SnapshotHistory,
                               next_head: BlockHead,
                               parent_hash: [u8; 32],
                               proposal_id: Option<[u8; 32]>,
                               next_snap: Arc<DecodedPoolSnapshot>,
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
            let confirmed = {
                let mut trk = rt.tracker.lock().expect("tracker lock");
                trk.reconcile_canonical(&next_snap, next_head.block_number)
            };
            if let Some((risk_seq, maybe_meta)) = confirmed.risk {
                if let Some(rm) = maybe_meta {
                    rt.acknowledge_confirmed_risk(rm);
                }
                rt.policy.on_risk_confirmed(risk_seq, next_head.block_number);
            }
            if let Some(wrapper_seq) = confirmed.wrapper_seq {
                rt.policy
                    .on_wrappers_confirmed(wrapper_seq, next_head.block_number);
            }
            *rt.latest_head.write().expect("latest_head lock") = next_head.clone();
            *rt.latest_snap.write().expect("latest_snap lock") = Arc::clone(&next_snap);
            history.push(
                next_head.clone(),
                parent_hash,
                proposal_id,
                Arc::clone(&next_snap),
            );
            *head = next_head;
            *snap = next_snap;
            rt.policy.on_block_state(head, snap);
            rt.metrics
                .on_block(head.block_number, head.base_fee_wei, snap, using_fallback);
            true
        };

        let (resnap_tx, mut resnap_rx) = mpsc::channel::<AsyncResnapshotDone>(4);
        let mut pending_resnap: Option<PendingResnapRequest> = None;
        // Fail-closed trading authorization gate: while a known state gap (`ResyncRequired`,
        // uncached-ancestor rejection, or pending structural resnapshot) is recovering off-loop,
        // suspend evaluation/trading so stale snapshots cannot authorize new broadcasts.
        let mut state_synced = true;
        // Tracks a specific structural/gap block awaiting resnapshot while `head` itself remains
        // a valid clean ancestor; if that pending block is rejected, `head` stays valid!
        let mut unsynced_pending_block: Option<(u64, [u8; 32], Option<[u8; 32]>)> = None;

        let schedule_resnap = |rt: &SharedRuntime,
                               resnap_tx: &mpsc::Sender<AsyncResnapshotDone>,
                               pending: &mut Option<PendingResnapRequest>,
                               req: PendingResnapRequest| {
            if let Some(unstarted) = rt.spawn_async_resnapshot(resnap_tx.clone(), req) {
                // Keep the latest outstanding resnapshot request instead of dropping it while busy.
                *pending = Some(unstarted);
            }
        };

        // 5. Main event loop (event-driven wakeups on ChainEvent, lock-free signal updates, and
        // exact timing deadlines; ALL HTTP RPC resnapshots & maintenance run off-loop in background tasks!).
        let mut fallback_poll_tick =
            tokio::time::interval(Duration::from_millis(rt.cfg.chain.head_poll_ms.max(25)));
        let mut eval_tick =
            tokio::time::interval(Duration::from_millis(rt.cfg.cadence.eval_interval_ms.max(1)));
        let mut receipt_sweep_tick =
            tokio::time::interval(Duration::from_millis(250));
        let mut sender_tick =
            tokio::time::interval(Duration::from_millis(rt.cfg.senders.rpc_poll_interval_ms.max(100)));
        let mut risk_tick =
            tokio::time::interval(Duration::from_secs(rt.cfg.risk.risk_push_interval_secs.max(2)));
        let mut xstock_tick =
            tokio::time::interval(Duration::from_secs(rt.cfg.risk.xstock_sync_interval_secs.max(2)));
        let mut refill_tick =
            tokio::time::interval(Duration::from_secs(rt.cfg.senders.refill.check_interval_secs.max(5)));
        let mut capital_tick = tokio::time::interval(rt.capital.check_interval().max(Duration::from_secs(1)));
        let mut taker_depth_tick =
            tokio::time::interval(rt.taker.refresh_interval().max(Duration::from_secs(1)));
        let mut shadow_probe_tick =
            tokio::time::interval(Duration::from_secs(rt.cfg.shadow.probe_interval_secs.max(1)));

        let mut last_calibration_attempt = Instant::now() - Duration::from_secs(60);
        let mut last_hedge_risk_attempt = Instant::now() - Duration::from_secs(60);

        loop {
            let next_timing_wake = rt.timing.next_wake_at();
            let timing_wake_fut = async {
                match next_timing_wake {
                    Some(at) => {
                        let now = Instant::now();
                        if at > now {
                            tokio::time::sleep_until(tokio::time::Instant::from_std(at)).await;
                        } else {
                            tokio::time::sleep(Duration::from_micros(250)).await;
                        }
                    }
                    None => std::future::pending::<()>().await,
                }
            };
            tokio::select! {
                _ = shutdown.changed() => {
                    info!("shutdown signal received; stopping PropAMM publisher");
                    break;
                }
                Some(done) = resnap_rx.recv() => {
                    let current_fence = rt.reorg_fence.load(Ordering::Acquire);
                    if let Some(next_req) = pending_resnap.take()
                        && next_req.requested_fence == current_fence
                    {
                        schedule_resnap(&rt, &resnap_tx, &mut pending_resnap, next_req);
                    }
                    if let Some(res) = done.result {
                        // Discard delayed RPC results from a superseded/rejected branch!
                        if res.requested_fence != current_fence {
                            warn!(
                                block = res.head.block_number,
                                hash = %format!("0x{}", hex::encode(res.head.block_hash)),
                                requested_fence = res.requested_fence,
                                current_fence,
                                "discarded obsolete async resnapshot from superseded fence"
                            );
                            continue;
                        }
                        let height_ok = res.allow_lower_height
                            || res.head.block_number > head.block_number
                            || (res.head.block_number == head.block_number
                                && (!state_synced
                                    || res.head.block_hash == head.block_hash
                                    || head.block_hash == [0u8; 32]));
                        if height_ok {
                            let parent_hash = res
                                .ev_head
                                .parent_hash
                                .unwrap_or(res.snap.parent_block_hash);
                            if !accept_snapshot(
                                &rt,
                                &mut head,
                                &mut snap,
                                &mut snap_history,
                                res.head,
                                parent_hash,
                                res.ev_head.proposal_id,
                                res.snap,
                                res.from_fallback,
                            ) {
                                break;
                            }
                            state_synced = true;
                            unsynced_pending_block = None;
                            rt.timing.on_block_observed(&res.ev_head);
                            if res.refresh_senders && rt.shadow_mode != ShadowMode::Local {
                                rt.spawn_single_flight(&rt.sender_poll_busy, &head, &snap, |rt_bg, head_bg, _snap_bg| async move {
                                    let _ = rt_bg.poll_senders_rpc(head_bg.block_number, true, true).await;
                                });
                            }
                            rt.dispatch_eval_cycle(
                                &head,
                                &snap,
                                &mut last_calibration_attempt,
                                &mut last_hedge_risk_attempt,
                            );
                        }
                    }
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
                            rt.reorg_fence.fetch_add(1, Ordering::AcqRel);
                        }
                        continue;
                    };
                    match ev {
                        ChainEvent::Block { head: ev_head, logs, snapshot } => {
                            // Drop strictly older blocks and duplicate hashes at the current height.
                            // Same-height blocks with a DIFFERENT non-zero hash are accepted as
                            // replacement proposals (e.g. MonadBFT higher-round reproposal)!
                            if ev_head.block_number < head.block_number
                                || (ev_head.block_number == head.block_number
                                    && (ev_head.block_hash == head.block_hash
                                        || ev_head.block_hash == [0u8; 32])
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
                                let parent_hash = ev_head.parent_hash.unwrap_or(head.block_hash);
                                let mut next_snap = (*snap).clone();
                                next_snap.block_number = next_head.block_number;
                                next_snap.parent_block_hash = parent_hash;
                                next_snap.base_fee_per_gas = next_head.base_fee_wei;
                                let next_arc = Arc::new(next_snap);
                                *rt.latest_head.write().expect("latest_head lock") = next_head.clone();
                                *rt.latest_snap.write().expect("latest_snap lock") = Arc::clone(&next_arc);
                                snap_history.push(
                                    next_head.clone(),
                                    parent_hash,
                                    ev_head.proposal_id,
                                    Arc::clone(&next_arc),
                                );
                                head = next_head;
                                snap = next_arc;
                                state_synced = true;
                                unsynced_pending_block = None;
                                rt.timing.on_block_observed(&ev_head);
                                rt.policy.on_block_state(&head, &snap);
                                rt.metrics.on_block(head.block_number, head.base_fee_wei, &snap, head_fallback_active);
                                rt.dispatch_eval_cycle(
                                    &head,
                                    &snap,
                                    &mut last_calibration_attempt,
                                    &mut last_hedge_risk_attempt,
                                );
                                continue;
                            }

                            let is_same_height_replacement =
                                ev_head.block_number == head.block_number
                                    && ev_head.block_hash != head.block_hash;
                            let parent_mismatch = ev_head.block_number == head.block_number.saturating_add(1)
                                && ev_head.parent_hash.is_some_and(|p| {
                                    head.block_hash != [0u8; 32] && p != head.block_hash
                                });
                            if is_same_height_replacement || parent_mismatch {
                                rt.reorg_fence.fetch_add(1, Ordering::AcqRel);
                                if is_same_height_replacement
                                    && let Some(pool_arc) = rt.sender_pool.as_ref()
                                {
                                    let mut pool = pool_arc.lock().expect("sender pool lock");
                                    pool.mark_reorg_resync_for_proposal(ev_head.block_number, None);
                                }
                            }
                            let current_fence = rt.reorg_fence.load(Ordering::Acquire);

                            // Resolve parent base snapshot in O(1): direct `snap` for consecutive
                            // canonical blocks, or cached `parent_hash` from `snap_history` for
                            // same-height / round-replacement proposals!
                            let base_opt: Option<([u8; 32], &Arc<DecodedPoolSnapshot>)> =
                                if ev_head.block_number == head.block_number.saturating_add(1)
                                    && !parent_mismatch
                                {
                                    Some((head.block_hash, &snap))
                                } else if let Some(p_hash) = ev_head.parent_hash {
                                    snap_history
                                        .find_by_hash(p_hash)
                                        .map(|(ph, ps)| (ph.block_hash, ps))
                                } else {
                                    None
                                };

                            if let Some(s) = snapshot {
                                let parent_hash =
                                    ev_head.parent_hash.unwrap_or(s.parent_block_hash);
                                let next_arc = Arc::new(*s);
                                if !accept_snapshot(
                                    &rt,
                                    &mut head,
                                    &mut snap,
                                    &mut snap_history,
                                    next_head,
                                    parent_hash,
                                    ev_head.proposal_id,
                                    next_arc,
                                    head_fallback_active,
                                ) {
                                    break;
                                }
                                state_synced = true;
                                unsynced_pending_block = None;
                                rt.timing.on_block_observed(&ev_head);
                                rt.dispatch_eval_cycle(
                                    &head,
                                    &snap,
                                    &mut last_calibration_attempt,
                                    &mut last_hedge_risk_attempt,
                                );
                            } else if let Some((base_hash, base_snap)) = base_opt.filter(|_| {
                                state_synced
                                    && feed_caps.provides_pool_events
                                    && !recovered_from_fallback
                            }) {
                                let parent_hash = ev_head.parent_hash.unwrap_or(base_hash);
                                let mut candidate = (**base_snap).clone();
                                candidate.block_number = next_head.block_number;
                                candidate.parent_block_hash = parent_hash;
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
                                    state_synced = false;
                                    unsynced_pending_block = Some((
                                        next_head.block_number,
                                        next_head.block_hash,
                                        ev_head.proposal_id,
                                    ));
                                    schedule_resnap(
                                        &rt,
                                        &resnap_tx,
                                        &mut pending_resnap,
                                        PendingResnapRequest {
                                            target_head: Some((next_head, ev_head)),
                                            from_fallback: head_fallback_active,
                                            refresh_senders: false,
                                            requested_fence: current_fence,
                                            allow_lower_height: false,
                                            reason: why,
                                        },
                                    );
                                } else {
                                    let next_arc = Arc::new(candidate);
                                    if !accept_snapshot(
                                        &rt,
                                        &mut head,
                                        &mut snap,
                                        &mut snap_history,
                                        next_head,
                                        parent_hash,
                                        ev_head.proposal_id,
                                        next_arc,
                                        head_fallback_active,
                                    ) {
                                        break;
                                    }
                                    state_synced = true;
                                    unsynced_pending_block = None;
                                    rt.timing.on_block_observed(&ev_head);
                                    rt.dispatch_eval_cycle(
                                        &head,
                                        &snap,
                                        &mut last_calibration_attempt,
                                        &mut last_hedge_risk_attempt,
                                    );
                                }
                            } else {
                                // Never block the main event loop on HTTP RPC — suspend trading
                                // authorization until the off-loop resnapshot restores coherent state!
                                state_synced = false;
                                unsynced_pending_block = None;
                                schedule_resnap(
                                    &rt,
                                    &resnap_tx,
                                    &mut pending_resnap,
                                    PendingResnapRequest {
                                        target_head: Some((next_head, ev_head)),
                                        from_fallback: head_fallback_active,
                                        refresh_senders: false,
                                        requested_fence: current_fence,
                                        allow_lower_height: false,
                                        reason: "gap/reorg/no_pool_events",
                                    },
                                );
                            }
                        }
                        ChainEvent::ProposalRejected {
                            block_number,
                            block_hash,
                            proposal_id,
                            reason,
                        } => {
                            rt.timing
                                .on_proposal_rejected(block_number, block_hash, proposal_id);

                            // Always reconcile any senders whose speculative nonce may have
                            // advanced on the rejected proposal (including pre-BlockEnd rejects!).
                            let affected_senders = if let Some(pool_arc) = rt.sender_pool.as_ref() {
                                let mut pool = pool_arc.lock().expect("sender pool lock");
                                pool.mark_reorg_resync_for_proposal(block_number, proposal_id)
                            } else {
                                0
                            };

                            // If the rejected proposal was a pending structural resnapshot whose
                            // ancestor `head` is still intact, invalidate its in-flight RPC by
                            // bumping `reorg_fence` and restore `state_synced = true` cleanly!
                            let rejected_pending_resnap = unsynced_pending_block.is_some_and(
                                |(p_num, p_hash, p_id)| {
                                    p_num == block_number
                                        && (proposal_id.is_some() && p_id == proposal_id
                                            || (block_hash != [0u8; 32] && p_hash == block_hash)
                                            || (block_hash == [0u8; 32] && proposal_id.is_none()))
                                },
                            );
                            if rejected_pending_resnap {
                                let new_gen = rt.reorg_fence.fetch_add(1, Ordering::AcqRel) + 1;
                                unsynced_pending_block = None;
                                state_synced = true;
                                warn!(
                                    chain_feed = feed_name,
                                    block = block_number,
                                    hash = %format!("0x{}", hex::encode(block_hash)),
                                    reason = %reason,
                                    reorg_fence = new_gen,
                                    "rejected pending structural proposal; invalidated in-flight resnapshot and retained clean ancestor"
                                );
                            }

                            match snap_history.rollback_rejected(
                                &head,
                                block_number,
                                block_hash,
                                proposal_id,
                            ) {
                                RejectionOutcome::InactiveBranchPruned => {
                                    warn!(
                                        chain_feed = feed_name,
                                        block = block_number,
                                        hash = %format!("0x{}", hex::encode(block_hash)),
                                        active_block = head.block_number,
                                        affected_senders,
                                        reason = %reason,
                                        "pruned inactive/pre-BlockEnd rejected proposal without disrupting canonical branch"
                                    );
                                }
                                RejectionOutcome::RolledBack(prev_head, prev_snap) => {
                                    let new_gen = rt.reorg_fence.fetch_add(1, Ordering::AcqRel) + 1;
                                    warn!(
                                        chain_feed = feed_name,
                                        block = block_number,
                                        hash = %format!("0x{}", hex::encode(block_hash)),
                                        rolled_back_to = prev_head.block_number,
                                        affected_senders,
                                        reason = %reason,
                                        reorg_fence = new_gen,
                                        "optimistic proposal on active branch rejected; bumped reorg_fence and rolled back in O(1)"
                                    );
                                    *rt.latest_head.write().expect("latest_head lock") =
                                        prev_head.clone();
                                    *rt.latest_snap.write().expect("latest_snap lock") =
                                        Arc::clone(&prev_snap);
                                    head = prev_head;
                                    snap = prev_snap;
                                    state_synced = true;
                                    unsynced_pending_block = None;
                                    rt.tracker.lock().expect("tracker lock").on_rollback(&snap);
                                    rt.policy.on_block_state(&head, &snap);
                                }
                                RejectionOutcome::NeedsRecoveryResnapshot => {
                                    let new_gen = rt.reorg_fence.fetch_add(1, Ordering::AcqRel) + 1;
                                    state_synced = false;
                                    unsynced_pending_block = None;
                                    warn!(
                                        chain_feed = feed_name,
                                        block = block_number,
                                        hash = %format!("0x{}", hex::encode(block_hash)),
                                        affected_senders,
                                        reason = %reason,
                                        reorg_fence = new_gen,
                                        "active proposal rejected without cached ancestor; suspending trading until RPC resnapshot recovers"
                                    );
                                    if !synthetic_local {
                                        schedule_resnap(
                                            &rt,
                                            &resnap_tx,
                                            &mut pending_resnap,
                                            PendingResnapRequest {
                                                target_head: None,
                                                from_fallback: head_fallback_active,
                                                refresh_senders: true,
                                                requested_fence: new_gen,
                                                allow_lower_height: true,
                                                reason: "proposal_rejected_no_ancestor",
                                            },
                                        );
                                    }
                                }
                            }

                            if affected_senders > 0
                                && (!feed_caps.provides_account_updates || head_fallback_active)
                                && rt.shadow_mode != ShadowMode::Local
                            {
                                rt.spawn_single_flight(&rt.sender_poll_busy, &head, &snap, |rt_bg, head_bg, _snap_bg| async move {
                                    let _ = rt_bg.poll_senders_rpc(head_bg.block_number, false, false).await;
                                });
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
                            let new_gen = rt.reorg_fence.fetch_add(1, Ordering::AcqRel) + 1;
                            state_synced = false;
                            unsynced_pending_block = None;
                            warn!(
                                chain_feed = feed_name,
                                reason = %reason,
                                reorg_fence = new_gen,
                                "ChainFeed requested resync; suspending trading until non-blocking RPC snapshot completes"
                            );
                            if !synthetic_local {
                                schedule_resnap(
                                    &rt,
                                    &resnap_tx,
                                    &mut pending_resnap,
                                    PendingResnapRequest {
                                        target_head: None,
                                        from_fallback: head_fallback_active,
                                        refresh_senders: true,
                                        requested_fence: new_gen,
                                        allow_lower_height: true,
                                        reason: "resync_required",
                                    },
                                );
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
                                rt.reorg_fence.fetch_add(1, Ordering::AcqRel);
                            }
                        }
                    }
                }
                _ = rt.valuations.notified() => {
                    if state_synced {
                        rt.dispatch_eval_cycle(
                            &head,
                            &snap,
                            &mut last_calibration_attempt,
                            &mut last_hedge_risk_attempt,
                        );
                    }
                }
                _ = rt.market_rates.notified() => {
                    if state_synced {
                        rt.dispatch_eval_cycle(
                            &head,
                            &snap,
                            &mut last_calibration_attempt,
                            &mut last_hedge_risk_attempt,
                        );
                    }
                }
                _ = rt.shorts.notified() => {
                    if state_synced {
                        rt.dispatch_eval_cycle(
                            &head,
                            &snap,
                            &mut last_calibration_attempt,
                            &mut last_hedge_risk_attempt,
                        );
                    }
                }
                _ = timing_wake_fut => {
                    if state_synced {
                        rt.dispatch_eval_cycle(
                            &head,
                            &snap,
                            &mut last_calibration_attempt,
                            &mut last_hedge_risk_attempt,
                        );
                    }
                }
                _ = fallback_poll_tick.tick(), if is_external_feed => {
                    if state_synced && !head_fallback_active && last_head_event.elapsed() < fallback_timeout {
                        continue;
                    }
                    if !head_fallback_active && last_head_event.elapsed() >= fallback_timeout {
                        warn!(
                            chain_feed = feed_name,
                            silent_ms = last_head_event.elapsed().as_millis() as u64,
                            "external ChainFeed head stream silent past fallback_timeout_ms; failing over to HTTP JSON-RPC head polling"
                        );
                        head_fallback_active = true;
                        rt.exec_events_receipts_active.store(false, Ordering::Release);
                    }
                    if !synthetic_local {
                        let current_fence = rt.reorg_fence.load(Ordering::Acquire);
                        schedule_resnap(
                            &rt,
                            &resnap_tx,
                            &mut pending_resnap,
                            PendingResnapRequest {
                                target_head: None,
                                from_fallback: head_fallback_active,
                                refresh_senders: !state_synced,
                                requested_fence: current_fence,
                                allow_lower_height: !state_synced,
                                reason: if state_synced {
                                    "fallback_rpc_poll"
                                } else {
                                    "unsynced_recovery_retry"
                                },
                            },
                        );
                    }
                }
                _ = receipt_sweep_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local && rt.has_overdue_receipts() {
                        rt.spawn_single_flight(&rt.receipt_sweep_busy, &head, &snap, |rt_bg, _head_bg, _snap_bg| async move {
                            rt_bg.sweep_overdue_receipts().await;
                        });
                    }
                }
                _ = sender_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local && !rt.timing.is_quiet_window() {
                        let poll_idle = !feed_caps.provides_account_updates || head_fallback_active;
                        let needs_poll = rt.sender_pool.as_ref().is_some_and(|pool_arc| {
                            pool_arc
                                .lock()
                                .expect("sender pool lock")
                                .has_poll_targets(head.block_number, false, poll_idle)
                        });
                        if needs_poll {
                            // Never block the main event loop awaiting sequential RPC sender polls!
                            rt.spawn_single_flight(&rt.sender_poll_busy, &head, &snap, move |rt_bg, head_bg, _snap_bg| async move {
                                let _ = rt_bg.poll_senders_rpc(head_bg.block_number, false, poll_idle).await;
                            });
                        }
                    }
                }
                _ = eval_tick.tick() => {
                    if state_synced {
                        rt.dispatch_eval_cycle(
                            &head,
                            &snap,
                            &mut last_calibration_attempt,
                            &mut last_hedge_risk_attempt,
                        );
                    }
                }
                _ = risk_tick.tick() => {
                    if state_synced && rt.shadow_mode != ShadowMode::Local && snap.token_count > 0 && !snap.paused
                        && let RiskPushDecision::Push { reason } = rt.policy.should_push_risk(&RiskPolicyContext {
                            cfg: &rt.cfg,
                            head: &head,
                            snap: &snap,
                            valuations: &rt.valuations,
                            shorts: &rt.shorts,
                            pending_capital_risk_refresh: rt
                                .pending_capital_risk_refresh
                                .load(Ordering::Acquire),
                            last_risk_shorts_rev: rt.last_risk_shorts_rev.load(Ordering::Acquire),
                            last_hedge_risk_attempt,
                            periodic_due: true,
                        })
                    {
                        rt.spawn_risk_publish(&head, &snap, reason);
                    }
                }
                _ = xstock_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local {
                        rt.spawn_single_flight(&rt.xstock_busy, &head, &snap, |rt_bg, head_bg, snap_bg| async move {
                            if let Err(err) = rt_bg.maybe_sync_xstock_multipliers(&head_bg, &snap_bg).await {
                                warn!(error = %err, "xStock multiplier sync check failed");
                            }
                        });
                    }
                }
                _ = refill_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Local
                        && rt.cfg.senders.refill.enabled
                        && !rt.timing.is_quiet_window()
                    {
                        rt.spawn_single_flight(&rt.refill_busy, &head, &snap, |rt_bg, head_bg, snap_bg| async move {
                            if let Err(err) = rt_bg.maybe_run_refill(&head_bg, &snap_bg).await {
                                warn!(error = %err, "EOA refill / native reserve check failed");
                            }
                        });
                    }
                }
                _ = capital_tick.tick() => {
                    // Pluggable CapitalManagementModule runs ONLY in live mode (`ShadowMode::Off`).
                    // Custom modules halt automatically when `snap.paused == true` unless they
                    // explicitly opt in via `runs_when_paused()` (like `DefaultCapitalManagementModule`,
                    // which restricts itself to protective emergency repays & collateral top-ups).
                    if state_synced
                        && rt.shadow_mode == ShadowMode::Off
                        && rt.capital.is_enabled()
                        && snap.token_count > 0
                        && (!snap.paused || rt.capital.runs_when_paused())
                    {
                        rt.spawn_single_flight(&rt.capital_busy, &head, &snap, |rt_bg, head_bg, snap_bg| async move {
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
                                        // `eval_tick` retries once clear, while routing immediate dispatch through
                                        // `PolicyModule::should_push_risk` so custom risk gating is honored.
                                        rt_bg.pending_capital_risk_refresh.store(true, Ordering::Release);
                                        let post_snap = Arc::new(outcome.latest_snapshot);
                                        if let RiskPushDecision::Push { reason } =
                                            rt_bg.policy.should_push_risk(&RiskPolicyContext {
                                                cfg: &rt_bg.cfg,
                                                head: &outcome.latest_head,
                                                snap: &post_snap,
                                                valuations: &rt_bg.valuations,
                                                shorts: &rt_bg.shorts,
                                                pending_capital_risk_refresh: true,
                                                last_risk_shorts_rev: rt_bg
                                                    .last_risk_shorts_rev
                                                    .load(Ordering::Acquire),
                                                last_hedge_risk_attempt: Instant::now(),
                                                periodic_due: false,
                                            })
                                        {
                                            rt_bg.spawn_risk_publish(
                                                &outcome.latest_head,
                                                &post_snap,
                                                reason,
                                            );
                                        }
                                    }
                                }
                                Err(err) => {
                                    rt_bg.metrics.on_capital_cycle(mod_name, 0, false);
                                    warn!(module = mod_name, error = %err, "capital management cycle failed");
                                }
                            }
                        });
                    }
                }
                _ = taker_depth_tick.tick() => {
                    if rt.taker.is_enabled()
                        && snap.token_count > 0
                        && !snap.paused
                        && !rt.timing.is_quiet_window()
                    {
                        rt.spawn_single_flight(&rt.taker_depth_busy, &head, &snap, |rt_bg, head_bg, snap_bg| async move {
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
                        });
                    }
                }
                _ = shadow_probe_tick.tick() => {
                    if rt.shadow_mode != ShadowMode::Off
                        && snap.token_count >= 2
                        && !snap.paused
                        && !rt.timing.is_quiet_window()
                    {
                        rt.spawn_single_flight(&rt.shadow_probe_busy, &head, &snap, |rt_bg, head_bg, snap_bg| async move {
                            rt_bg.run_shadow_probes(&head_bg, &snap_bg).await;
                        });
                    }
                }
            }
        }

        Ok(())
    }
}

impl SharedRuntime {
    /// Unified event-driven evaluation pass invoked immediately on accepted blocks, lock-free
    /// valuation/rate/short wakeups, exact timing deadlines, and the fallback eval timer.
    fn dispatch_eval_cycle(
        &self,
        head: &BlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        last_calibration_attempt: &mut Instant,
        last_hedge_risk_attempt: &mut Instant,
    ) {
        if snap.paused || snap.token_count == 0 {
            return;
        }

        if self.shadow_mode == ShadowMode::Local {
            self.maybe_simulate_local_price_push(head, snap);
            if self.taker.is_enabled()
                && snap.all_tokens_policy_ready()
                && !self.taker.is_backed_off()
            {
                self.spawn_single_flight(&self.taker_busy, head, snap, |rt_bg, head_bg, snap_bg| async move {
                    let _ = rt_bg.maybe_run_taker(&head_bg, &snap_bg).await;
                });
            }
            return;
        }

        let confirmed = {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.reconcile_canonical(snap, head.block_number)
        };
        if let Some((risk_seq, maybe_meta)) = confirmed.risk {
            if let Some(rm) = maybe_meta {
                self.acknowledge_confirmed_risk(rm);
            }
            self.policy.on_risk_confirmed(risk_seq, head.block_number);
        }
        if let Some(wrapper_seq) = confirmed.wrapper_seq {
            self.policy
                .on_wrappers_confirmed(wrapper_seq, head.block_number);
        }

        // Run gas calibration in a non-blocking single-flight background task until it succeeds for this generation.
        if self.last_calibrated_gen.load(Ordering::Acquire) != snap.registry_generation
            && last_calibration_attempt.elapsed() >= Duration::from_secs(2)
            && !self.timing.is_quiet_window()
            && self.spawn_single_flight(&self.calibrate_busy, head, snap, |rt_bg, head_bg, snap_bg| async move {
                if rt_bg.calibrate_gas_limits(&head_bg, &snap_bg).await {
                    rt_bg
                        .last_calibrated_gen
                        .store(snap_bg.registry_generation, Ordering::Release);
                }
            })
        {
            *last_calibration_attempt = Instant::now();
        }

        // Publish wrappers when PolicyModule requests an update (DefaultPolicyModule uses
        // a lock-free atomic cache for zero hot-path allocations when unchanged).
        let needs_wrappers = match self.policy.should_push_wrappers(&PolicyContext {
            cfg: &self.cfg,
            head,
            snap,
            valuations: &self.valuations,
            shorts: &self.shorts,
        }) {
            Ok(v) => v,
            Err(err) => {
                warn!(error = %err, "wrapper policy check failed");
                false
            }
        };
        if needs_wrappers {
            let can_send = {
                let trk = self.tracker.lock().expect("tracker lock");
                trk.pending_wrapper.is_none() && !trk.is_backed_off(LANE_WRAPPERS)
            };
            if can_send {
                self.spawn_single_flight(&self.wrapper_busy, head, snap, |rt_bg, head_bg, snap_bg| async move {
                    if let Err(err) = rt_bg.publish_wrappers(&head_bg, &snap_bg).await {
                        warn!(error = %err, "wrapper parameter publication failed");
                        let mut trk = rt_bg.tracker.lock().expect("tracker lock");
                        trk.record_failure(LANE_WRAPPERS);
                    }
                });
            }
        }

        if let RiskPushDecision::Push { reason } = self.policy.should_push_risk(&RiskPolicyContext {
            cfg: &self.cfg,
            head,
            snap,
            valuations: &self.valuations,
            shorts: &self.shorts,
            pending_capital_risk_refresh: self
                .pending_capital_risk_refresh
                .load(Ordering::Acquire),
            last_risk_shorts_rev: self.last_risk_shorts_rev.load(Ordering::Acquire),
            last_hedge_risk_attempt: *last_hedge_risk_attempt,
            periodic_due: false,
        }) && self.spawn_risk_publish(head, snap, reason)
            && reason == "offchain_hedge_change"
        {
            *last_hedge_risk_attempt = Instant::now();
        }

        let claim_gen = self.reorg_fence.load(Ordering::Acquire);
        let taker_allowed = self.taker.is_enabled()
            && (self.shadow_mode != ShadowMode::Off || snap.taker_contract != [0u8; 20])
            && snap.all_tokens_policy_ready()
            && !self.taker.is_backed_off();

        // Coordinate Maker + Taker when price bundling is active in live mode so a composite
        // `executeTakerWithPrices` trade suppresses duplicate standalone Maker `pushPrices` on
        // the same cycle, while urgent stop-quoting side pulls bypass waiting on Taker immediately
        // AND `taker_busy` remains the single authoritative Taker concurrency gate across all paths!
        if taker_allowed && self.shadow_mode == ShadowMode::Off && self.cfg.taker.bundle_fresh_prices {
            let urgent_side_pull = self
                .policy
                .evaluate_maker_prices(&PolicyContext {
                    cfg: &self.cfg,
                    head,
                    snap,
                    valuations: &self.valuations,
                    shorts: &self.shorts,
                })
                .is_ok_and(|p| (snap.sides_mask & !p.sides_mask) != 0);
            if urgent_side_pull {
                self.spawn_single_flight(&self.price_busy, head, snap, move |rt_bg, head_bg, snap_bg| async move {
                    rt_bg
                        .maybe_publish_prices_with_fence(&head_bg, &snap_bg, claim_gen)
                        .await;
                });
                self.spawn_single_flight(&self.taker_busy, head, snap, move |rt_bg, head_bg, snap_bg| async move {
                    let _ = rt_bg
                        .maybe_run_taker_with_fence(&head_bg, &snap_bg, claim_gen)
                        .await;
                });
            } else if let Some(trading_guard) = try_acquire_busy(&self.trading_busy) {
                let taker_guard = try_acquire_busy(&self.taker_busy);
                let rt_bg = self.clone();
                let head_bg = head.clone();
                let snap_bg = Arc::clone(snap);
                tokio::spawn(async move {
                    let _trading_guard = trading_guard;
                    rt_bg
                        .run_coordinated_trading_pass_inner(&head_bg, &snap_bg, claim_gen, taker_guard)
                        .await;
                });
            }
        } else {
            self.spawn_single_flight(&self.price_busy, head, snap, move |rt_bg, head_bg, snap_bg| async move {
                rt_bg
                    .maybe_publish_prices_with_fence(&head_bg, &snap_bg, claim_gen)
                    .await;
            });
            if taker_allowed {
                self.spawn_single_flight(&self.taker_busy, head, snap, move |rt_bg, head_bg, snap_bg| async move {
                    let _ = rt_bg
                        .maybe_run_taker_with_fence(&head_bg, &snap_bg, claim_gen)
                        .await;
                });
            }
        }
    }

    /// Runs Taker planning/execution first; if at least one taker tx broadcast bundled fresh
    /// prices (`executeTakerWithPrices`), skips redundant standalone Maker `pushPrices` for this
    /// cycle. Otherwise immediately falls through to `maybe_publish_prices_with_fence` if the
    /// bound `claim_gen` is still current.
    #[cfg(test)]
    pub(super) async fn run_coordinated_trading_pass(
        &self,
        head: &BlockHead,
        snap: &DecodedPoolSnapshot,
    ) {
        let claim_gen = self.reorg_fence.load(Ordering::Acquire);
        let taker_guard = try_acquire_busy(&self.taker_busy);
        self.run_coordinated_trading_pass_inner(head, snap, claim_gen, taker_guard)
            .await;
    }

    async fn run_coordinated_trading_pass_inner(
        &self,
        head: &BlockHead,
        snap: &DecodedPoolSnapshot,
        claim_gen: u64,
        taker_guard: Option<BusyGuard>,
    ) {
        let bundled_sent = if let Some(tg) = taker_guard {
            let sent = self
                .maybe_run_taker_with_fence(head, snap, claim_gen)
                .await;
            drop(tg);
            sent
        } else {
            false
        };
        if !bundled_sent
            && (claim_gen == 0 || self.reorg_fence.load(Ordering::Acquire) == claim_gen)
            && let Some(_price_guard) = try_acquire_busy(&self.price_busy)
        {
            self.maybe_publish_prices_with_fence(head, snap, claim_gen)
                .await;
        }
    }

    /// Atomically acquires a single-flight `busy` flag and spawns an async background worker
    /// sharing `Arc<DecodedPoolSnapshot>` zero-copy and releasing the flag on completion or panic.
    fn spawn_single_flight<F, Fut>(
        &self,
        busy: &Arc<AtomicBool>,
        head: &BlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        task_fn: F,
    ) -> bool
    where
        F: FnOnce(SharedRuntime, BlockHead, Arc<DecodedPoolSnapshot>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let Some(guard) = try_acquire_busy(busy) else {
            return false;
        };
        let rt_bg = self.clone();
        let head_bg = head.clone();
        let snap_bg = Arc::clone(snap);
        tokio::spawn(async move {
            let _guard = guard;
            task_fn(rt_bg, head_bg, snap_bg).await;
        });
        true
    }

    /// Spawns a single-flight non-blocking HTTP RPC `getPoolData` resnapshot off the main `select!`
    /// loop so slow/stalled RPC nodes can never delay `ChainEvent`, `ProposalRejected`, or signals.
    /// Returns `Some(req)` if a resnapshot is already running so the caller can retain the latest
    /// outstanding request instead of dropping it.
    fn spawn_async_resnapshot(
        &self,
        resnap_tx: mpsc::Sender<AsyncResnapshotDone>,
        req: PendingResnapRequest,
    ) -> Option<PendingResnapRequest> {
        let Some(guard) = try_acquire_busy(&self.resnap_busy) else {
            return Some(req);
        };
        let rt_bg = self.clone();
        tokio::spawn(async move {
            let PendingResnapRequest {
                target_head,
                from_fallback,
                refresh_senders,
                requested_fence,
                allow_lower_height,
                reason,
            } = req;
            let fetched = match target_head {
                Some((bh, ev_h)) => match rt_bg
                    .rpc
                    .read_prop_amm_state_at(rt_bg.prop_amm, &bh.block_tag())
                    .await
                {
                    Ok(s) => Some((bh, ev_h, s)),
                    Err(err) => {
                        warn!(
                            block = bh.block_number,
                            reason,
                            error = %err,
                            "async getPoolData resnapshot failed"
                        );
                        None
                    }
                },
                None => match rt_bg.rpc.latest_block_head().await {
                    Ok(bh) => match rt_bg
                        .rpc
                        .read_prop_amm_state_at(rt_bg.prop_amm, &bh.block_tag())
                        .await
                    {
                        Ok(s) => {
                            let ev_h = ChainBlockHead::new(
                                bh.block_number,
                                bh.block_hash,
                                None,
                                bh.base_fee_wei,
                            );
                            Some((bh, ev_h, s))
                        }
                        Err(err) => {
                            warn!(
                                block = bh.block_number,
                                reason,
                                error = %err,
                                "async getPoolData resnapshot failed"
                            );
                            None
                        }
                    },
                    Err(err) => {
                        warn!(reason, error = %err, "async latest_block_head resnapshot failed");
                        None
                    }
                },
            };
            let result = fetched.map(|(bh, ev_h, s)| AsyncResnapshotResult {
                head: bh,
                ev_head: ev_h,
                snap: Arc::new(s),
                from_fallback,
                refresh_senders,
                requested_fence,
                allow_lower_height,
            });
            // Release single-flight busy flag BEFORE notifying the receiver so any queued
            // `pending_resnap` can immediately launch without racing `resnap_busy`.
            drop(guard);
            let _ = resnap_tx.send(AsyncResnapshotDone { result }).await;
        });
        None
    }

    fn acknowledge_confirmed_risk(&self, rm: tracker::ConfirmedRiskMeta) {
        if let Some(rev) = rm.shorts_rev {
            self.last_risk_shorts_rev.fetch_max(rev, Ordering::AcqRel);
        }
        if rm.clears_capital_refresh {
            self.pending_capital_risk_refresh.store(false, Ordering::Release);
        }
    }

    /// Launches a non-blocking single-flight background risk publication if not pending or backed off.
    /// Returns `true` if a background publication task was spawned.
    fn spawn_risk_publish(
        &self,
        head: &BlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        reason: &'static str,
    ) -> bool {
        let can_send = {
            let trk = self.tracker.lock().expect("tracker lock");
            trk.pending_risk.is_none() && !trk.is_backed_off(LANE_RISK)
        };
        if !can_send {
            return false;
        }
        self.spawn_single_flight(&self.risk_busy, head, snap, move |rt_bg, head_bg, snap_bg| async move {
            if let Err(err) = rt_bg.publish_risk(&head_bg, &snap_bg).await {
                warn!(reason, error = %err, "risk parameter publication failed");
                let mut trk = rt_bg.tracker.lock().expect("tracker lock");
                trk.record_failure(LANE_RISK);
            }
        })
    }

    /// Polls senders needing RPC sync. Returns `true` only if EVERY requested sender snapshot succeeded.
    pub(super) async fn poll_senders_rpc(
        &self,
        head_block: u64,
        force_all: bool,
        poll_idle: bool,
    ) -> bool {
        let Some(pool_arc) = self.sender_pool.as_ref() else {
            return true;
        };
        let targets = {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.poll_targets_with_options(head_block, force_all, poll_idle)
        };
        let mut all_ok = true;
        for (addr, observed_assignment_id) in targets {
            match self.rpc.get_account_snapshot(addr, head_block).await {
                Ok(snap) => {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.reconcile_rpc_snapshot_for_assignment(snap, Some(observed_assignment_id));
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


    #[allow(clippy::too_many_arguments)]
    fn register_submitted_tx_at(
        &self,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
        used_fastlane: bool,
        kind: prop_amm_core::modules::TxKind,
        target_block: u64,
        sent_at: Instant,
        publication_lane: Option<u8>,
        publication_seq: Option<u16>,
        price_reservation_id: Option<u64>,
        risk_meta: Option<tracker::ConfirmedRiskMeta>,
        taker_pair: Option<TakerPairMeta>,
    ) {
        if let Some(res_id) = price_reservation_id {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.commit_price_reservation(res_id, tx_hash);
        }
        self.timing
            .on_tx_submitted(kind, target_block, tx_hash, sent_at);

        // Reconcile immediately if a sub-ms colocated execution-event inclusion already arrived
        // before registration completed (avoiding waiting on the RPC receipt fallback!).
        let early_inc = {
            let mut ring = self
                .early_inclusions
                .lock()
                .expect("early_inclusions lock");
            let now = Instant::now();
            while let Some((ts, _)) = ring.front() {
                if now.duration_since(*ts) > EARLY_INCLUSION_TTL {
                    ring.pop_front();
                } else {
                    break;
                }
            }
            ring.iter()
                .position(|(_, inc)| inc.tx_hash == tx_hash)
                .and_then(|pos| ring.remove(pos))
                .map(|(_, inc)| inc)
        };

        {
            let mut inflight = self.in_flight_txs.lock().expect("in_flight_txs lock");
            inflight.insert(
                tx_hash,
                InFlightTxMeta {
                    sender,
                    nonce,
                    nonce_released: early_inc.is_some(),
                    submitted_at: sent_at,
                    publication_lane,
                    publication_seq,
                    risk_meta,
                    is_fastlane: used_fastlane,
                    taker_pair,
                },
            );
        }

        if let Some(inc) = early_inc {
            self.handle_tx_inclusion(&inc, true);
        }
    }

    /// Fast O(1) check determining whether the single periodic receipt sweeper has any overdue
    /// or timed-out in-flight transactions to inspect (returns `false` immediately on hot paths
    /// when execution events settle receipts within 1.5s).
    fn has_overdue_receipts(&self) -> bool {
        let inflight = self.in_flight_txs.lock().expect("in_flight_txs lock");
        if inflight.is_empty() {
            return false;
        }
        let exec_active = self.exec_events_receipts_active.load(Ordering::Acquire);
        let defer = Duration::from_millis(RECEIPT_RPC_DEFER_MS);
        let timeout = Duration::from_secs(RECEIPT_TIMEOUT_SECS);
        inflight.values().any(|m| {
            let age = m.submitted_at.elapsed();
            age >= timeout || !exec_active || age >= defer
        })
    }

    /// Single-flight periodic receipt safety-net sweeper replacing per-tx watcher task spawns:
    /// expires timed-out transactions (`>= 6s`) and polls RPC receipts ONLY for transactions that
    /// have not already settled via `ChainEvent::TxIncluded` past the deferral threshold.
    pub(super) async fn sweep_overdue_receipts(&self) {
        let exec_active = self.exec_events_receipts_active.load(Ordering::Acquire);
        let defer = Duration::from_millis(RECEIPT_RPC_DEFER_MS);
        let timeout = Duration::from_secs(RECEIPT_TIMEOUT_SECS);

        let mut to_poll: Vec<([u8; 32], [u8; 20], u64)> = Vec::new();
        let mut timed_out: Vec<([u8; 32], InFlightTxMeta)> = Vec::new();
        {
            let mut inflight = self.in_flight_txs.lock().expect("in_flight_txs lock");
            let mut expired_hashes = Vec::new();
            for (&tx_hash, meta) in inflight.iter() {
                let age = meta.submitted_at.elapsed();
                if age >= timeout {
                    expired_hashes.push(tx_hash);
                } else if !exec_active || age >= defer {
                    to_poll.push((tx_hash, meta.sender, meta.nonce));
                }
            }
            for h in expired_hashes {
                if let Some(meta) = inflight.remove(&h) {
                    timed_out.push((h, meta));
                }
            }
        }

        for (tx_hash, meta) in timed_out {
            if let Some(lane) = meta.publication_lane {
                let mut trk = self.tracker.lock().expect("tracker lock");
                trk.on_tx_timeout(lane, tx_hash);
            }
            if let Some(tp) = meta.taker_pair {
                self.taker.on_tx_confirmed(tp.key, false);
                self.metrics.on_taker_outcome(&tp.label, false, 0, 0);
                warn!(
                    pair = %tp.label,
                    tx = %format!("0x{}", hex::encode(tx_hash)),
                    "taker receipt timed out; applying taker exponential backoff"
                );
            }
        }

        for (tx_hash, addr, nonce) in to_poll {
            let still_pending = self
                .in_flight_txs
                .lock()
                .expect("in_flight_txs lock")
                .contains_key(&tx_hash);
            if !still_pending {
                continue;
            }
            if let Ok(Some(rcpt)) = self.rpc.get_receipt(tx_hash).await {
                let inc = rpc_receipt_to_inclusion(tx_hash, addr, nonce, &rcpt);
                self.handle_tx_inclusion(&inc, false);
            }
        }
    }

    async fn submit_updater_tx(
        &self,
        req: TxExecutionRequest,
        publication_lane: Option<u8>,
        publication_seq: Option<u16>,
        risk_meta: Option<tracker::ConfirmedRiskMeta>,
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

        let kind = req.kind;
        let target_block = req.target_block;
        let registered = Arc::new(AtomicBool::new(false));
        let pre_meta = Arc::new((
            kind,
            target_block,
            publication_lane,
            publication_seq,
            risk_meta,
            taker_pair,
        ));
        let rt_pre = self.clone();
        let reg_pre = registered.clone();
        let meta_pre = pre_meta.clone();
        let rt_sub = self.clone();
        let reg_sub = registered.clone();
        let meta_sub = pre_meta.clone();
        let rt_fail = self.clone();

        let exec_ctx = TxExecutionContext {
            chain_id: self.cfg.chain.chain_id,
            rpc: self.rpc.clone(),
            sender_pool: pool_arc.clone(),
            reorg_fence: self.reorg_fence.clone(),
            on_leg_pre_broadcast: Some(Arc::new(
                move |_idx, tx_hash, sender, nonce, used_fastlane, sent_at| {
                    if reg_pre
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        rt_pre.register_submitted_tx_at(
                            tx_hash,
                            sender,
                            nonce,
                            used_fastlane,
                            meta_pre.0,
                            meta_pre.1,
                            sent_at,
                            meta_pre.2,
                            meta_pre.3,
                            None,
                            meta_pre.4,
                            meta_pre.5.clone(),
                        );
                    }
                },
            )),
            on_leg_submitted: Some(Arc::new(move |_idx, rcpt, sent_at| {
                if reg_sub
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    rt_sub.register_submitted_tx_at(
                        rcpt.tx_hash,
                        rcpt.sender,
                        rcpt.nonce,
                        rcpt.used_fastlane,
                        meta_sub.0,
                        meta_sub.1,
                        sent_at,
                        meta_sub.2,
                        meta_sub.3,
                        None,
                        meta_sub.4,
                        meta_sub.5.clone(),
                    );
                }
            })),
            on_leg_broadcast_failed: Some(Arc::new(move |_idx, tx_hash| {
                rt_fail
                    .in_flight_txs
                    .lock()
                    .expect("in_flight_txs lock")
                    .remove(&tx_hash);
            })),
        };
        let receipt = self.executor.execute(&exec_ctx, req).await?;
        if registered
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            self.register_submitted_tx_at(
                receipt.tx_hash,
                receipt.sender,
                receipt.nonce,
                receipt.used_fastlane,
                pre_meta.0,
                pre_meta.1,
                Instant::now(),
                pre_meta.2,
                pre_meta.3,
                None,
                pre_meta.4,
                pre_meta.5.clone(),
            );
        }
        Ok(receipt)
    }

    /// Dispatches 1..=N transactions concurrently via `TxExecutionModule::execute_batch`, enforcing
    /// shadow-mode safety gates and registering every leg independently the moment it hits the wire
    /// or finishes broadcast (never waiting for slower sibling legs before tracking fast receipts).
    pub(super) async fn submit_updater_tx_batch(
        &self,
        mut items: Vec<BatchTxSubmissionItem>,
    ) -> Vec<Result<TxSubmissionReceipt>> {
        if items.is_empty() {
            return Vec::new();
        }
        if items.len() == 1 {
            let item = items.pop().unwrap();
            let res_id = item.price_reservation_id;
            let res = self
                .submit_updater_tx(
                    item.req,
                    item.publication_lane,
                    item.publication_seq,
                    item.risk_meta,
                    item.taker_pair,
                )
                .await;
            if let (Ok(rcpt), Some(id)) = (&res, res_id) {
                self.tracker
                    .lock()
                    .expect("tracker lock")
                    .commit_price_reservation(id, rcpt.tx_hash);
            }
            return vec![res];
        }
        if self.shadow_mode == ShadowMode::Local {
            return items
                .into_iter()
                .map(|_| Err(anyhow!("refusing to submit onchain transaction in local shadow mode")))
                .collect();
        }
        if self.shadow_mode == ShadowMode::Onchain
            && items.iter().any(|i| i.taker_pair.is_some())
        {
            return items
                .into_iter()
                .map(|_| Err(anyhow!("refusing to submit live taker transaction in onchain shadow mode")))
                .collect();
        }
        let Some(pool_arc) = self.sender_pool.as_ref() else {
            return items
                .into_iter()
                .map(|_| Err(anyhow!("no updater sender pool available")))
                .collect();
        };

        let mut reqs = Vec::with_capacity(items.len());
        let mut metas = Vec::with_capacity(items.len());
        for item in items {
            metas.push((
                item.req.kind,
                item.req.target_block,
                item.publication_lane,
                item.publication_seq,
                item.price_reservation_id,
                item.risk_meta,
                item.taker_pair,
            ));
            reqs.push(item.req);
        }
        let metas = Arc::new(metas);
        let registered: Arc<Vec<AtomicBool>> = Arc::new(
            (0..metas.len())
                .map(|_| AtomicBool::new(false))
                .collect(),
        );

        let rt_pre = self.clone();
        let metas_pre = metas.clone();
        let reg_pre = registered.clone();
        let rt_sub = self.clone();
        let metas_sub = metas.clone();
        let reg_sub = registered.clone();
        let rt_fail = self.clone();

        let exec_ctx = TxExecutionContext {
            chain_id: self.cfg.chain.chain_id,
            rpc: self.rpc.clone(),
            sender_pool: pool_arc.clone(),
            reorg_fence: self.reorg_fence.clone(),
            on_leg_pre_broadcast: Some(Arc::new(
                move |idx, tx_hash, sender, nonce, used_fastlane, sent_at| {
                    if let (Some(flag), Some(m)) = (reg_pre.get(idx), metas_pre.get(idx))
                        && flag
                            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                            .is_ok()
                    {
                        rt_pre.register_submitted_tx_at(
                            tx_hash,
                            sender,
                            nonce,
                            used_fastlane,
                            m.0,
                            m.1,
                            sent_at,
                            m.2,
                            m.3,
                            m.4,
                            m.5,
                            m.6.clone(),
                        );
                    }
                },
            )),
            on_leg_submitted: Some(Arc::new(move |idx, rcpt, sent_at| {
                if let (Some(flag), Some(m)) = (reg_sub.get(idx), metas_sub.get(idx))
                    && flag
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                {
                    rt_sub.register_submitted_tx_at(
                        rcpt.tx_hash,
                        rcpt.sender,
                        rcpt.nonce,
                        rcpt.used_fastlane,
                        m.0,
                        m.1,
                        sent_at,
                        m.2,
                        m.3,
                        m.4,
                        m.5,
                        m.6.clone(),
                    );
                }
            })),
            on_leg_broadcast_failed: Some(Arc::new(move |_idx, tx_hash| {
                rt_fail
                    .in_flight_txs
                    .lock()
                    .expect("in_flight_txs lock")
                    .remove(&tx_hash);
            })),
        };

        let results = self.executor.execute_batch(&exec_ctx, reqs).await;
        for (idx, res) in results.iter().enumerate() {
            if let Ok(rcpt) = res
                && let (Some(flag), Some(m)) = (registered.get(idx), metas.get(idx))
                && flag
                    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
            {
                self.register_submitted_tx_at(
                    rcpt.tx_hash,
                    rcpt.sender,
                    rcpt.nonce,
                    rcpt.used_fastlane,
                    m.0,
                    m.1,
                    Instant::now(),
                    m.2,
                    m.3,
                    m.4,
                    m.5,
                    m.6.clone(),
                );
            }
        }
        results
    }

    /// Unified once-only transaction settlement handler shared by BOTH execution events
    /// (`ChainEvent::TxIncluded`) and the RPC receipt watcher (`eth_getTransactionReceipt`).
    fn handle_tx_inclusion(&self, inc: &ChainTxInclusion, from_exec_events: bool) -> bool {
        self.timing.on_tx_included(inc);
        let meta = self
            .in_flight_txs
            .lock()
            .expect("in_flight_txs lock")
            .remove(&inc.tx_hash);

        let gas_spent = u128::from(inc.gas_used).saturating_mul(inc.effective_gas_price);
        let Some(mut meta) = meta else {
            // Even if this tx was submitted externally from one of our tracked updater EOAs
            // (or its exec-event inclusion outran `register_submitted_tx_at`!), keep SenderPool
            // strictly in sync and stash the inclusion for immediate reconciliation if it belongs
            // to one of our tracked EOAs.
            if from_exec_events
                && let Some(pool_arc) = self.sender_pool.as_ref()
            {
                let is_tracked_sender = {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    let tracked = pool.contains_address(&inc.sender);
                    if tracked {
                        pool.mark_mined_for_proposal(
                            inc.sender,
                            inc.nonce,
                            gas_spent,
                            inc.block_number,
                            inc.proposal_id,
                        );
                    }
                    tracked
                };
                if is_tracked_sender {
                    let mut ring = self
                        .early_inclusions
                        .lock()
                        .expect("early_inclusions lock");
                    if ring.len() >= EARLY_INCLUSION_RING_CAPACITY {
                        ring.pop_front();
                    }
                    ring.push_back((Instant::now(), inc.clone()));
                }
            }
            return false;
        };

        if !meta.nonce_released {
            if let Some(pool_arc) = self.sender_pool.as_ref() {
                let mut pool = pool_arc.lock().expect("sender pool lock");
                pool.mark_mined_for_proposal(
                    meta.sender,
                    meta.nonce,
                    gas_spent,
                    inc.block_number,
                    inc.proposal_id,
                );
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
            let canon_seq = self.latest_snap.read().expect("latest_snap lock").price_sequence;
            let (applied, confirmed_risk, confirmed_wrapper_seq) = {
                let mut trk = self.tracker.lock().expect("tracker lock");
                // Benign supersede check: when a newer urgent price tx lands ahead of an older regular tx
                // in the same block, check BOTH the canonical snapshot AND the highest applied price sequence
                // already confirmed in receipts (which arrive before the block snapshot on exec-event feeds!).
                let benign_price_supersede = lane == tracker::LANE_PRICES
                    && meta
                        .publication_seq
                        .is_some_and(|tx_seq| trk.is_price_seq_superseded(canon_seq, tx_seq));
                let apply_lane_backoff = !is_taker_composite && !benign_price_supersede;
                let applied = trk.on_tx_inclusion_with_backoff(
                    lane,
                    inc.tx_hash,
                    &self.prop_amm,
                    inc,
                    apply_lane_backoff,
                );
                if applied && lane == tracker::LANE_PRICES
                    && let Some(tx_seq) = meta.publication_seq
                {
                    trk.observe_applied_price_seq(tx_seq);
                }
                let confirmed_risk = if applied && lane == tracker::LANE_RISK {
                    trk.take_confirmed_risk(inc.tx_hash)
                        .or_else(|| meta.risk_meta.map(|rm| (0, Some(rm))))
                } else {
                    None
                };
                let confirmed_wrapper_seq = if applied && lane == tracker::LANE_WRAPPERS {
                    trk.take_confirmed_wrapper_seq(inc.tx_hash)
                } else {
                    None
                };
                (applied, confirmed_risk, confirmed_wrapper_seq)
            };
            if let Some((risk_seq, maybe_meta)) = confirmed_risk {
                if let Some(rm) = maybe_meta {
                    self.acknowledge_confirmed_risk(rm);
                }
                if risk_seq > 0 {
                    self.policy.on_risk_confirmed(risk_seq, inc.block_number);
                }
            }
            if let Some(wrapper_seq) = confirmed_wrapper_seq {
                self.policy
                    .on_wrappers_confirmed(wrapper_seq, inc.block_number);
            }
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

pub(super) fn rpc_receipt_to_inclusion(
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
        proposal_id: None,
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
