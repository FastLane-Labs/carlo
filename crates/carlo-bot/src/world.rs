//! Single-owner unified [`WorldState`] read directly by [`crate::strategy::Strategy`] and mutated
//! exclusively by [`crate::core::EngineCore`] on a single pinned OS thread (zero locks!).

use crate::leader::LeaderBlockInfo;
use crate::signals::SignalState;
use crate::telemetry::{NoopTelemetry, TelemetrySink};
use crate::tracker::{ConfirmedRiskMeta, PublicationTracker};
use carlo_core::chain_feed::{ChainBlockHead, ChainFeedCapabilities};
use carlo_core::config::{BotConfig, ShadowMode, TakerPairConfig};
use carlo_core::execution::TxKind;
use carlo_core::gas_scaler::GasScaler;
use carlo_core::proposal_tree::ProposalTree;
use carlo_core::sender_pool::SenderPool;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::MooseLaneDepth;
use carlo_core::wire::parse_address;
use std::any::{Any, TypeId};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::{Duration, Instant};

/// In-memory FastLane validator schedule owned by [`WorldState`] (zero `RwLock`!).
///
/// Retains all public leader metadata (`round`, `epoch`, `leader_id`, `leader_secp_pubkey`,
/// `leader_coinbase`, `fastlane_enabled`) plus monotonic `generation` and `last_refresh` provenance
/// for custom schedulers.
#[derive(Clone, Debug, Default)]
pub struct FastLaneSchedule {
    by_block: BTreeMap<u64, (LeaderBlockInfo, Instant)>,
    generation: u64,
    last_refresh: Option<Instant>,
}

impl FastLaneSchedule {
    pub fn update(&mut self, entries: &[LeaderBlockInfo], fetched_at: Instant) {
        for info in entries {
            self.by_block
                .insert(info.block_number, (info.clone(), fetched_at));
        }
        if let Some(&max_block) = self.by_block.keys().next_back() {
            let cutoff = max_block.saturating_sub(32);
            self.by_block.retain(|&b, _| b >= cutoff);
        }
        self.generation = self.generation.saturating_add(1);
        self.last_refresh = Some(fetched_at);
    }

    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    #[inline]
    pub fn last_refresh(&self) -> Option<Instant> {
        self.last_refresh
    }

    /// Returns the full [`LeaderBlockInfo`] for `target_block` if THAT block's entry was refreshed
    /// within `max_stale` (updating an unrelated block never revives an expired entry).
    #[inline]
    pub fn entry(
        &self,
        target_block: u64,
        now: Instant,
        max_stale: Duration,
    ) -> Option<&LeaderBlockInfo> {
        let (info, fetched_at) = self.by_block.get(&target_block)?;
        if now.saturating_duration_since(*fetched_at) > max_stale {
            return None;
        }
        Some(info)
    }

    /// Returns the full [`LeaderBlockInfo`] for `target_block` regardless of staleness (useful
    /// when a strategy implements its own staleness/provenance policy).
    #[inline]
    pub fn entry_unchecked(&self, target_block: u64) -> Option<&LeaderBlockInfo> {
        self.by_block.get(&target_block).map(|(info, _)| info)
    }

    #[inline]
    pub fn is_fastlane_enabled(
        &self,
        target_block: u64,
        now: Instant,
        max_stale: Duration,
    ) -> Option<bool> {
        self.entry(target_block, now, max_stale)
            .map(|e| e.fastlane_enabled)
    }
}

/// Cached Moose liquidity-depth profile for a directed pair.
#[derive(Clone, Debug)]
pub struct CachedPairDepth {
    pub lanes: Vec<MooseLaneDepth>,
    pub est_tx_gas: u64,
    pub est_execution_gas: u64,
    pub updated_at: Instant,
}

/// Virtual shadow-mode state tracked locally in `ShadowMode::Local` (zero onchain txs).
#[derive(Clone, Debug, Default)]
pub struct VirtualShadowState {
    pub posted_block: Option<u64>,
    pub prices_usd: Option<Vec<f64>>,
    pub sides_mask: Option<u64>,
    pub price_sequence: u16,
    pub sim_price_pushes: u64,
    pub sim_taker_fills: u64,
    pub sim_gas_mon_spent: f64,
    pub sim_fastlane_bids_mon: f64,
    pub sim_taker_net_surplus_usd: f64,
}

pub type PairKey = ([u8; 20], [u8; 20]);

/// Metadata for a single transaction assigned and dispatched synchronously by `EngineCore`.
///
/// Indexed by BOTH `dispatch_id`, `(sender, nonce)`, and `tx_hash` (once signed/broadcast) so an
/// ultra-fast `TxnEnd` receipt can NEVER race ahead of `Event::TxBroadcast`!
#[derive(Clone, Debug)]
pub struct InFlightTx {
    pub dispatch_id: u64,
    /// Caller-assigned correlation tag (`0` if unset), echoed back in broadcast/failure events.
    pub client_tag: u64,
    pub kind: TxKind,
    pub sender: [u8; 20],
    pub nonce: u64,
    pub tx_hash: Option<[u8; 32]>,
    pub created_at: Instant,
    pub broadcast_at: Option<Instant>,
    pub target_block: u64,
    /// Signed EIP-1559 fee cap (`maxFeePerGas`, wei) persisted so restart recovery enforces the
    /// exact replacement bump floor.
    pub effective_fee_cap: u128,
    /// Signed EIP-1559 priority fee (`maxPriorityFeePerGas`, wei) persisted for restart recovery.
    pub effective_tip_cap: u128,
    pub is_fastlane: bool,
    pub publication_lane: Option<u8>,
    pub publication_seq: Option<u16>,
    /// Lane sequence for `LANE_RISK` / `LANE_WRAPPERS` (`u32`) persisted for restart recovery.
    pub publication_lane_seq: Option<u32>,
    /// Pool `registry_generation` at dispatch time for Maker lane publications.
    pub publication_registry_generation: Option<u32>,
    /// Price update `valid_until_block` persisted for restart recovery.
    pub publication_valid_until_block: Option<u64>,
    /// Price update `sides_mask` persisted for restart recovery.
    pub publication_sides_mask: Option<u64>,
    pub risk_meta: Option<ConfirmedRiskMeta>,
    pub taker_pair: Option<(PairKey, String)>,
    pub receipt_poll_in_flight: bool,
    /// True after a header-only `TxIncluded` released the EOA nonce early while retaining this
    /// entry to fetch full log evidence via `Command::CheckReceipt` (prevents double-releasing).
    pub mined_nonce_recorded: bool,
    /// Optional per-dispatch cancellation flag shared with `TxBroadcaster`.
    pub cancel: Option<Arc<AtomicBool>>,
}

/// Direct per-`(sender, nonce)` dispatch index.
///
/// The common single-tx case keeps `others` empty (zero heap allocation). A newly inserted or
/// broadcast dispatch is preferred for lookup; removing it promotes the lowest remaining ID.
#[derive(Debug)]
struct NonceGroup {
    preferred: u64,
    others: Vec<u64>,
}

impl NonceGroup {
    fn prefer(&mut self, id: u64) {
        if id != self.preferred {
            self.others.retain(|&other| other != id);
            self.others.push(self.preferred);
            self.preferred = id;
        }
    }

    fn remove(&mut self, id: u64) -> bool {
        if id == self.preferred {
            let Some((idx, _)) = self.others.iter().enumerate().min_by_key(|(_, n)| **n) else {
                return true;
            };
            self.preferred = self.others.swap_remove(idx);
        } else {
            self.others.retain(|&other| other != id);
        }
        false
    }
}

/// Single-owner in-flight transaction table indexed deterministically by `dispatch_id`
/// (`BTreeMap`), `(sender, nonce)` (O(1) [`NonceGroup`]), and `tx_hash`.
#[derive(Default, Debug)]
pub struct InFlightTracker {
    by_id: BTreeMap<u64, InFlightTx>,
    by_sender_nonce: HashMap<([u8; 20], u64), NonceGroup>,
    by_hash: HashMap<[u8; 32], u64>,
}

impl InFlightTracker {
    pub fn insert(&mut self, tx: InFlightTx) {
        let id = tx.dispatch_id;
        // Clean up any stale index pointers if replacing an existing dispatch_id.
        self.remove_by_id(id);
        self.by_sender_nonce
            .entry((tx.sender, tx.nonce))
            .and_modify(|group| group.prefer(id))
            .or_insert_with(|| NonceGroup {
                preferred: id,
                others: Vec::new(),
            });
        if let Some(h) = tx.tx_hash {
            self.by_hash.insert(h, id);
        }
        self.by_id.insert(id, tx);
    }

    /// Highest `dispatch_id` currently tracked (`0` if empty).
    #[inline]
    pub fn max_dispatch_id(&self) -> u64 {
        self.by_id.keys().next_back().copied().unwrap_or(0)
    }

    /// Returns whether `tx_hash` is already indexed.
    #[inline]
    pub fn contains_hash(&self, tx_hash: &[u8; 32]) -> bool {
        self.by_hash.contains_key(tx_hash)
    }

    /// Removes and returns all tracked entries sharing `(sender, nonce)` in deterministic
    /// ascending `dispatch_id` order (O(k) in same-nonce group size).
    pub fn take_all_for_sender_nonce(&mut self, sender: [u8; 20], nonce: u64) -> Vec<InFlightTx> {
        let Some(group) = self.by_sender_nonce.remove(&(sender, nonce)) else {
            return Vec::new();
        };
        let mut ids = group.others;
        ids.push(group.preferred);
        ids.sort_unstable();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(tx) = self.remove_by_id(id) {
                out.push(tx);
            }
        }
        out
    }

    /// Removes and returns all tracked entries sharing `(sender, nonce)` EXCEPT `keep_dispatch_id`
    /// (used when a header-only receipt retains the matched dispatch for full log polling while
    /// immediately cancelling and retiring any same-nonce siblings or replacements).
    pub fn take_other_for_sender_nonce(
        &mut self,
        sender: [u8; 20],
        nonce: u64,
        keep_dispatch_id: u64,
    ) -> Vec<InFlightTx> {
        let Some(group) = self.by_sender_nonce.get(&(sender, nonce)) else {
            return Vec::new();
        };
        let mut ids = Vec::new();
        if group.preferred != keep_dispatch_id {
            ids.push(group.preferred);
        }
        for &other in &group.others {
            if other != keep_dispatch_id {
                ids.push(other);
            }
        }
        if ids.is_empty() {
            return Vec::new();
        }
        ids.sort_unstable();
        let mut out = Vec::with_capacity(ids.len());
        for id in ids {
            if let Some(tx) = self.remove_by_id(id) {
                out.push(tx);
            }
        }
        out
    }

    pub fn attach_broadcast(
        &mut self,
        dispatch_id: u64,
        tx_hash: [u8; 32],
        sent_at: Instant,
    ) -> Option<&InFlightTx> {
        let tx = self.by_id.get_mut(&dispatch_id)?;
        tx.tx_hash = Some(tx_hash);
        tx.broadcast_at = Some(sent_at);
        self.by_hash.insert(tx_hash, dispatch_id);
        if let Some(group) = self.by_sender_nonce.get_mut(&(tx.sender, tx.nonce)) {
            group.prefer(dispatch_id);
        }
        Some(tx)
    }

    pub fn remove_by_id(&mut self, dispatch_id: u64) -> Option<InFlightTx> {
        let tx = self.by_id.remove(&dispatch_id)?;
        if let std::collections::hash_map::Entry::Occupied(mut entry) =
            self.by_sender_nonce.entry((tx.sender, tx.nonce))
            && entry.get_mut().remove(dispatch_id)
        {
            entry.remove();
        }
        if let Some(h) = tx.tx_hash
            && self.by_hash.get(&h) == Some(&dispatch_id)
        {
            self.by_hash.remove(&h);
        }
        Some(tx)
    }

    /// Resolves and removes a pending tx strictly by exact `tx_hash` (used by RPC receipt
    /// resolutions and timeouts so a stale timeout for hash A can never evict replacement hash B!).
    pub fn take_by_hash(&mut self, tx_hash: [u8; 32]) -> Option<InFlightTx> {
        let id = self.by_hash.get(&tx_hash).copied()?;
        self.remove_by_id(id)
    }

    /// Resolves a pending tx by exact `tx_hash` first, falling back to `(sender, nonce)` ONLY
    /// when a tracked entry in the nonce group has no known `tx_hash` yet (genuinely early
    /// `TxnEnd` arriving before `Event::TxBroadcast`) or matches `tx_hash`.
    pub fn find_id_by_hash_or_unhashed_sender_nonce(
        &self,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
    ) -> Option<u64> {
        if let Some(&id) = self.by_hash.get(&tx_hash) {
            return Some(id);
        }
        let group = self.by_sender_nonce.get(&(sender, nonce))?;
        let matches = |id: u64| -> bool {
            self.by_id
                .get(&id)
                .is_some_and(|e| e.tx_hash.is_none() || e.tx_hash == Some(tx_hash))
        };
        if matches(group.preferred) {
            return Some(group.preferred);
        }
        group.others.iter().copied().find(|&id| matches(id))
    }

    /// Resolves and removes a pending tx by `tx_hash` or unhashed `(sender, nonce)` tuple.
    pub fn take_by_hash_or_sender_nonce(
        &mut self,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
    ) -> Option<InFlightTx> {
        let id = self.find_id_by_hash_or_unhashed_sender_nonce(tx_hash, sender, nonce)?;
        self.remove_by_id(id)
    }

    #[inline]
    pub fn get_mut_by_hash(&mut self, tx_hash: [u8; 32]) -> Option<&mut InFlightTx> {
        let id = self.by_hash.get(&tx_hash).copied()?;
        self.by_id.get_mut(&id)
    }

    #[inline]
    pub fn get_by_id(&self, dispatch_id: u64) -> Option<&InFlightTx> {
        self.by_id.get(&dispatch_id)
    }

    #[inline]
    pub fn get_mut_by_id(&mut self, dispatch_id: u64) -> Option<&mut InFlightTx> {
        self.by_id.get_mut(&dispatch_id)
    }

    #[inline]
    pub fn values(&self) -> impl Iterator<Item = &InFlightTx> {
        self.by_id.values()
    }

    #[inline]
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut InFlightTx> {
        self.by_id.values_mut()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.by_id.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.by_id.is_empty()
    }
}

/// Typed extension container allowing downstream strategies / custom event adapters to store
/// arbitrary domain state directly on [`WorldState`] with zero locks.
#[derive(Default)]
pub struct Extensions {
    map: HashMap<TypeId, Box<dyn Any>>,
}

impl Extensions {
    pub fn insert<T: 'static>(&mut self, val: T) -> Option<T> {
        self.map
            .insert(TypeId::of::<T>(), Box::new(val))
            .and_then(|old| old.downcast::<T>().ok())
            .map(|b| *b)
    }

    #[inline]
    pub fn get<T: 'static>(&self) -> Option<&T> {
        self.map
            .get(&TypeId::of::<T>())
            .and_then(|b| b.downcast_ref::<T>())
    }

    #[inline]
    pub fn get_mut<T: 'static>(&mut self) -> Option<&mut T> {
        self.map
            .get_mut(&TypeId::of::<T>())
            .and_then(|b| b.downcast_mut::<T>())
    }
}

/// Single-owner coherent world state owned by [`crate::core::EngineCore`].
pub struct WorldState {
    pub cfg: Arc<BotConfig>,
    pub shadow_mode: ShadowMode,
    pub prop_amm: [u8; 20],
    pub wmon: [u8; 20],
    pub now: Instant,
    pub now_unix_ns: u64,
    pub chain: ProposalTree,
    pub signals: SignalState,
    pub leader: FastLaneSchedule,
    pub senders: Option<SenderPool>,
    pub publications: PublicationTracker,
    pub gas_scaler: GasScaler,
    pub in_flight: InFlightTracker,
    pub moose_depths: HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    pub virtual_shadow: VirtualShadowState,
    pub feed_caps: ChainFeedCapabilities,
    pub using_fallback_rpc: bool,
    pub extensions: Extensions,
    pub telemetry: Arc<dyn TelemetrySink>,
}

impl WorldState {
    pub fn new(
        cfg: Arc<BotConfig>,
        shadow_mode: ShadowMode,
        senders: Option<SenderPool>,
        feed_caps: ChainFeedCapabilities,
        telemetry: Option<Arc<dyn TelemetrySink>>,
        now: Instant,
        now_unix_ns: u64,
    ) -> anyhow::Result<Self> {
        let prop_amm = parse_address(&cfg.contract.prop_amm_address).unwrap_or([0u8; 20]);
        let wmon = parse_address(&cfg.contract.wmon_address).unwrap_or([0u8; 20]);
        let gas_scaler = GasScaler::new(
            cfg.gas.auto_gas_headroom_pct,
            cfg.cadence.fastlane.gas_overhead,
        );
        let chain = ProposalTree::new(cfg.runtime.proposal_tree_capacity);
        let publications = PublicationTracker::from_tuning(&cfg.runtime);
        let mut signals = SignalState::new();
        signals.set_clock_unix_ns(now_unix_ns);
        Ok(Self {
            cfg,
            shadow_mode,
            prop_amm,
            wmon,
            now,
            now_unix_ns,
            chain,
            signals,
            leader: FastLaneSchedule::default(),
            senders,
            publications,
            gas_scaler,
            in_flight: InFlightTracker::default(),
            moose_depths: HashMap::new(),
            virtual_shadow: VirtualShadowState::default(),
            feed_caps,
            using_fallback_rpc: false,
            extensions: Extensions::default(),
            telemetry: telemetry.unwrap_or_else(|| Arc::new(NoopTelemetry)),
        })
    }

    #[inline]
    pub fn head(&self) -> Option<&ChainBlockHead> {
        self.chain.active_head()
    }

    #[inline]
    pub fn pool(&self) -> Option<&Arc<DecodedPoolSnapshot>> {
        self.chain.active_pool()
    }

    #[inline]
    pub fn is_chain_ready(&self) -> bool {
        self.chain.is_synced() && self.chain.active().is_some()
    }

    /// Resolves whether FastLane is enabled on `target_block` using `leader` freshness rules.
    #[inline]
    pub fn is_fastlane_enabled(&self, target_block: u64) -> Option<bool> {
        if !self.cfg.cadence.fastlane.enabled {
            return Some(false);
        }
        let max_stale = Duration::from_millis(
            self.cfg
                .cadence
                .fastlane
                .leader_poll_ms
                .saturating_mul(6)
                .max(2_000),
        );
        self.leader
            .is_fastlane_enabled(target_block, self.now, max_stale)
    }

    /// Resolves live USD valuation for every token in `snap` from `self.signals` (or fixed price).
    pub fn live_token_prices_usd(&self, snap: &DecodedPoolSnapshot) -> Vec<Option<f64>> {
        let max_age = Duration::from_millis(self.cfg.risk.stale_valuation_ms);
        snap.tokens
            .iter()
            .map(|t| {
                let ct = self.cfg.find_token_by_address(&t.address)?;
                if let Some(fixed) = ct.fixed_price_usd {
                    return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
                }
                let key = ct.monte_valuation_key.as_deref()?;
                self.signals
                    .get_valuation_scoped(ct.monte_strategy_id.as_deref(), key, self.now, max_age)
            })
            .collect()
    }

    /// Resolves a taker pair's external onchain market rate (`tokenOut` units per 1 `tokenIn` unit)
    /// from configured `monte_market_rate_key` (honoring `invert_rate` and `monte_strategy_id`) or
    /// `monte_onchain_price_in_key / out_key`.
    pub fn resolve_pair_market_rate(&self, pair: &TakerPairConfig) -> Option<f64> {
        let max_age = Duration::from_millis(self.cfg.taker.stale_market_rate_ms);
        let sid = pair.monte_strategy_id.as_deref();
        if let Some(direct_key) = pair
            .monte_market_rate_key
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            let raw = self
                .signals
                .get_market_rate_scoped(sid, direct_key, self.now, max_age)
                .filter(|r| r.is_finite() && *r > 0.0)?;
            let rate = if pair.invert_rate { 1.0 / raw } else { raw };
            return (rate.is_finite() && rate > 0.0).then_some(rate);
        }
        let px_in = match pair
            .monte_onchain_price_in_key
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            Some(k) => self.signals.get_market_rate_scoped(sid, k, self.now, max_age)?,
            None => self
                .cfg
                .find_token_config(&pair.token_in)
                .and_then(|t| t.fixed_price_usd)?,
        };
        let px_out = match pair
            .monte_onchain_price_out_key
            .as_deref()
            .filter(|s| !s.trim().is_empty())
        {
            Some(k) => self.signals.get_market_rate_scoped(sid, k, self.now, max_age)?,
            None => self
                .cfg
                .find_token_config(&pair.token_out)
                .and_then(|t| t.fixed_price_usd)?,
        };
        if !px_in.is_finite() || !px_out.is_finite() || px_in <= 0.0 || px_out <= 0.0 {
            return None;
        }
        let rate = px_in / px_out;
        (rate.is_finite() && rate > 0.0).then_some(rate)
    }

    /// Returns fresh cached Moose depth profile for `pair_key`, if within `depth_refresh_secs * 3`.
    pub fn fresh_moose_depth(&self, pair_key: ([u8; 20], [u8; 20])) -> Option<&CachedPairDepth> {
        let max_age = Duration::from_secs(self.cfg.taker.depth_refresh_secs.saturating_mul(3).max(15));
        let entry = self.moose_depths.get(&pair_key)?;
        (self.now.saturating_duration_since(entry.updated_at) <= max_age).then_some(entry)
    }
}
