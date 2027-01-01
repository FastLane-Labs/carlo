//! Single-owner unified [`WorldState`] read directly by [`crate::strategy::Strategy`] and mutated
//! exclusively by [`crate::core::EngineCore`] on a single pinned OS thread (zero locks!).

use crate::leader::LeaderBlockInfo;
use crate::moose::{MooseDepthSnapshot, MooseExecutablePlan};
use crate::signals::{RateSlot, SignalState, ValSlot};
use crate::telemetry::{NoopTelemetry, TelemetrySink};
use crate::tracker::{ConfirmedRiskMeta, PublicationTracker};
use carlo_core::chain_feed::{ChainBlockHead, ChainFeedCapabilities};
use carlo_core::compute::ComputePool;
use carlo_core::config::{BotConfig, ShadowMode, TakerPairConfig};
use carlo_core::execution::TxKind;
use carlo_core::gas_scaler::GasScaler;
use carlo_core::proposal_tree::ProposalTree;
use carlo_core::sender_pool::SenderPool;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::parse_address;
use carlo_core::xstock::XStockMultiplierTracker;
use carlo_venues::{VenueStore, VenueTriggerEvent};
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
    /// Chain epoch in which this snapshot was fetched (used to discard stale cross-fork updates).
    pub epoch: u64,
    /// Shared immutable depth snapshot (lanes + raw routes + `simulation_block` + gas estimates).
    pub depth: Arc<MooseDepthSnapshot>,
    pub updated_at: Instant,
}

impl CachedPairDepth {
    /// Zero-allocation iterator over every `[u8; 20]` pool address appearing across all raw routes
    /// and hops in this cached quote (may yield duplicates and includes pools excluded from sizing,
    /// such as the operator's own `PropAMM`).
    #[inline]
    pub fn pool_addresses(&self) -> impl Iterator<Item = [u8; 20]> + '_ {
        self.depth.pool_addresses()
    }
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

/// Early gas/nonce booking created when a header-only execution-event receipt releases an EOA
/// nonce before full RPC log evidence arrives.
///
/// Bound to its originating consensus proposal so branch switches invalidate bookings from
/// abandoned proposals while retaining bookings on the active lineage, and final RPC telemetry
/// always matches the exact sender balance deduction (even if RPC omits `effectiveGasPrice`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EarlyReceiptBooking {
    pub block_number: u64,
    pub proposal_id: Option<[u8; 32]>,
    pub billed_gas: u64,
    pub effective_gas_price: u128,
}

/// Result of a single-probe lookup of a chain inclusion against [`InFlightTracker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InclusionLookup {
    /// Exact `tx_hash` match or an unhashed early entry on `(sender, nonce)`.
    Matched(u64),
    /// Occupied `(sender, nonce)` group holding only different known `tx_hash`es.
    SameNonceConflict,
    /// Neither `tx_hash` nor `(sender, nonce)` is currently tracked.
    NotFound,
}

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
    /// Populated after a header-only `TxIncluded` released the EOA nonce early while retaining
    /// this entry to fetch full log evidence via `Command::CheckReceipt`.
    pub early_booking: Option<EarlyReceiptBooking>,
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
/// (`BTreeMap`), `(sender, nonce)` (O(1) nonce group), and `tx_hash`.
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

    /// Returns whether any tracked dispatch currently occupies `(sender, nonce)`.
    #[inline]
    pub fn has_sender_nonce(&self, sender: [u8; 20], nonce: u64) -> bool {
        self.by_sender_nonce.contains_key(&(sender, nonce))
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

    /// Single-probe lookup classifying an incoming execution-event inclusion as an exact/unhashed
    /// match, a same-nonce conflict (e.g. rotated-out sender replaced by another hash), or
    /// completely untracked.
    pub fn lookup_inclusion(
        &self,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
    ) -> InclusionLookup {
        if let Some(&id) = self.by_hash.get(&tx_hash) {
            return InclusionLookup::Matched(id);
        }
        let Some(group) = self.by_sender_nonce.get(&(sender, nonce)) else {
            return InclusionLookup::NotFound;
        };
        let matches = |id: u64| -> bool {
            self.by_id
                .get(&id)
                .is_some_and(|e| e.tx_hash.is_none() || e.tx_hash == Some(tx_hash))
        };
        if matches(group.preferred) {
            return InclusionLookup::Matched(group.preferred);
        }
        if let Some(id) = group.others.iter().copied().find(|&id| matches(id)) {
            return InclusionLookup::Matched(id);
        }
        InclusionLookup::SameNonceConflict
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
        match self.lookup_inclusion(tx_hash, sender, nonce) {
            InclusionLookup::Matched(id) => Some(id),
            InclusionLookup::SameNonceConflict | InclusionLookup::NotFound => None,
        }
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
    pub fn get_by_hash(&self, tx_hash: [u8; 32]) -> Option<&InFlightTx> {
        let id = self.by_hash.get(&tx_hash).copied()?;
        self.by_id.get(&id)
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

/// Thread-safe (`Send + Sync`) typed extension container stored on [`WorldState`] and exposed
/// through [`WorldReadView`] so parallel compute workers inside [`ComputePool`] can read custom
/// domain state (e.g. valuation models, custom DeFi caches) concurrently with zero locks.
#[derive(Default)]
pub struct SyncExtensions {
    map: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl SyncExtensions {
    pub fn insert<T: Send + Sync + 'static>(&mut self, val: T) -> Option<T> {
        self.map
            .insert(TypeId::of::<T>(), Box::new(val))
            .and_then(|old| old.downcast::<T>().ok())
            .map(|b| *b)
    }

    #[inline]
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<&T> {
        self.map
            .get(&TypeId::of::<T>())
            .and_then(|b| b.downcast_ref::<T>())
    }

    #[inline]
    pub fn get_mut<T: Send + Sync + 'static>(&mut self) -> Option<&mut T> {
        self.map
            .get_mut(&TypeId::of::<T>())
            .and_then(|b| b.downcast_mut::<T>())
    }
}

/// Zero-copy, `Copy + Sync` read-only view of [`WorldState`] safe to share across
/// [`ComputePool`] worker threads during parallel strategy evaluation, valuation adjustments, or
/// multi-venue routing queries (zero locks, zero `Arc` clones).
#[derive(Clone, Copy)]
pub struct WorldReadView<'a> {
    pub cfg: &'a BotConfig,
    pub shadow_mode: ShadowMode,
    pub prop_amm: [u8; 20],
    pub wmon: [u8; 20],
    pub now: Instant,
    pub now_unix_ns: u64,
    pub chain: &'a ProposalTree,
    pub signals: &'a SignalState,
    pub signal_bindings: &'a SignalBindings,
    pub leader: &'a FastLaneSchedule,
    pub publications: &'a PublicationTracker,
    pub gas_scaler: &'a GasScaler,
    pub in_flight: &'a InFlightTracker,
    pub moose_depths: &'a HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    pub virtual_shadow: &'a VirtualShadowState,
    pub feed_caps: ChainFeedCapabilities,
    pub using_fallback_rpc: bool,
    pub prop_amm_bootstrap: bool,
    pub venues: Option<&'a VenueStore>,
    pub venue_triggers: &'a [VenueTriggerEvent],
    pub xstock_multipliers: &'a XStockMultiplierTracker,
    pub sync_extensions: &'a SyncExtensions,
    pub telemetry: &'a dyn TelemetrySink,
    pub compute: &'a ComputePool,
}

impl<'a> WorldReadView<'a> {
    #[inline]
    pub fn head(&self) -> Option<&'a ChainBlockHead> {
        self.chain.active_head()
    }

    #[inline]
    pub fn pool(&self) -> Option<&'a Arc<DecodedPoolSnapshot>> {
        self.chain.active_pool()
    }

    #[inline]
    pub fn is_chain_ready(&self) -> bool {
        self.chain.is_synced() && self.chain.active().is_some()
    }

    #[inline]
    pub fn current_block_timestamp_secs(&self) -> u64 {
        self.head()
            .and_then(|h| h.timestamp)
            .unwrap_or(self.now_unix_ns / 1_000_000_000)
    }

    #[inline]
    pub fn is_xstock_held(&self, snap: &DecodedPoolSnapshot, idx: usize) -> bool {
        let Some(tok) = snap.tokens.get(idx) else {
            return false;
        };
        if !tok.is_rebasing {
            return false;
        }
        self.xstock_multipliers.is_held(
            &tok.address,
            tok.stored_multiplier,
            self.current_block_timestamp_secs(),
        )
    }

    #[inline]
    pub fn is_fastlane_enabled(&self, target_block: u64) -> Option<bool> {
        if !self.cfg.cadence.fastlane.enabled {
            return Some(false);
        }
        let max_stale = Duration::from_millis(self.cfg.runtime.leader_max_age_ms);
        self.leader
            .is_fastlane_enabled(target_block, self.now, max_stale)
    }

    #[inline]
    pub fn resolve_pair_market_rate_idx(&self, pair_idx: usize) -> Option<f64> {
        let max_age = Duration::from_millis(self.cfg.taker.stale_market_rate_ms);
        if self.signal_bindings.matches_store(self.signals)
            && let Some(binding) = self.signal_bindings.pair_binding(pair_idx)
        {
            return self
                .signal_bindings
                .resolve_pair_binding(binding, self.signals, self.now, max_age);
        }
        let pair = self.cfg.taker.pairs.get(pair_idx)?;
        resolve_pair_market_rate_slow_parts(self.cfg, self.signals, self.now, pair, max_age)
    }

    pub fn fresh_moose_depth(&self, pair_key: PairKey) -> Option<&'a CachedPairDepth> {
        fresh_moose_depth_parts(
            self.moose_depths,
            self.chain,
            self.now,
            self.now_unix_ns,
            pair_key,
        )
    }

    pub fn fresh_executable_moose_depth(
        &self,
        pair_key: PairKey,
        max_local_age: Duration,
    ) -> Option<(&'a CachedPairDepth, &'a MooseExecutablePlan)> {
        fresh_executable_moose_depth_parts(
            self.moose_depths,
            self.chain,
            self.now,
            self.now_unix_ns,
            pair_key,
            max_local_age,
        )
    }
}

const _: fn() = || {
    fn assert_sync<T: Sync>() {}
    assert_sync::<WorldReadView<'_>>();
};

/// Pre-resolved O(1) valuation slot handle for one configured token (`BotConfig.monte.tokens`).
///
/// Tagged with the owning [`SignalState::store_id`] so a cached handle copied before
/// `world.rebind_signals()` can never alias an unrelated slot in a replacement store.
#[derive(Clone, Copy, Debug)]
pub struct TokenSignalBinding {
    store_id: u64,
    address: [u8; 20],
    config_index: usize,
    fixed_price_usd: Option<f64>,
    val_slot: Option<ValSlot>,
}

impl TokenSignalBinding {
    #[inline]
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    #[inline]
    pub fn address(&self) -> [u8; 20] {
        self.address
    }

    #[inline]
    pub fn config_index(&self) -> usize {
        self.config_index
    }

    #[inline]
    pub fn fixed_price_usd(&self) -> Option<f64> {
        self.fixed_price_usd
    }

    #[inline]
    pub fn val_slot(&self) -> Option<ValSlot> {
        self.val_slot
    }
}

/// Pre-resolved O(1) market-rate slot handle for one configured taker pair (`BotConfig.taker.pairs`).
///
/// Tagged with the owning [`SignalState::store_id`] so a cached handle copied before
/// `world.rebind_signals()` can never alias an unrelated slot in a replacement store.
#[derive(Clone, Copy, Debug)]
pub struct PairRateBinding {
    store_id: u64,
    pair_key: Option<PairKey>,
    direct_scoped: Option<RateSlot>,
    direct_bare: Option<RateSlot>,
    in_scoped: Option<RateSlot>,
    in_bare: Option<RateSlot>,
    fixed_in: Option<f64>,
    out_scoped: Option<RateSlot>,
    out_bare: Option<RateSlot>,
    fixed_out: Option<f64>,
    invert_rate: bool,
}

impl PairRateBinding {
    #[inline]
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    #[inline]
    pub fn pair_key(&self) -> Option<PairKey> {
        self.pair_key
    }

    #[inline]
    pub fn invert_rate(&self) -> bool {
        self.invert_rate
    }
}

/// Pre-resolved signal slot table owned by [`WorldState`] and bound to a specific
/// [`SignalState::store_id`], eliminating per-tick string formatting and hash-map lookups on the
/// hot Maker and Taker pricing paths while preventing silent aliasing if `signals` is replaced.
#[derive(Clone, Debug)]
pub struct SignalBindings {
    store_id: u64,
    tokens: Vec<TokenSignalBinding>,
    pairs: Vec<PairRateBinding>,
    taker_mon_val_slot: Option<ValSlot>,
}

impl SignalBindings {
    /// Pre-registers and resolves every configured token valuation, taker pair market rate, and
    /// taker MON valuation key against `signals` ONCE at startup.
    pub fn build(cfg: &BotConfig, signals: &mut SignalState) -> Self {
        let store_id = signals.store_id();
        let mut tokens = Vec::with_capacity(cfg.monte.tokens.len());
        for (config_index, ct) in cfg.monte.tokens.iter().enumerate() {
            let Ok(address) = parse_address(&ct.address) else {
                continue;
            };
            let val_slot = if ct.fixed_price_usd.is_some() {
                None
            } else {
                ct.monte_valuation_key
                    .as_deref()
                    .filter(|k| !k.trim().is_empty())
                    .map(|k| signals.register_valuation_slot_scoped(ct.monte_strategy_id.as_deref(), k))
            };
            tokens.push(TokenSignalBinding {
                store_id,
                address,
                config_index,
                fixed_price_usd: ct.fixed_price_usd.filter(|p| p.is_finite() && *p > 0.0),
                val_slot,
            });
        }

        let reg_rate_pair = |signals: &mut SignalState,
                             sid: Option<&str>,
                             maybe_key: Option<&str>|
         -> (Option<RateSlot>, Option<RateSlot>) {
            let Some(k) = maybe_key.filter(|s| !s.trim().is_empty()) else {
                return (None, None);
            };
            let has_sid = sid.map(str::trim).filter(|s| !s.is_empty()).is_some();
            if has_sid {
                let scoped = signals.register_rate_slot_scoped(sid, k);
                let bare = signals.register_rate_slot(k);
                (Some(scoped), Some(bare))
            } else {
                let bare = signals.register_rate_slot(k);
                (Some(bare), None)
            }
        };

        let mut pairs = Vec::with_capacity(cfg.taker.pairs.len());
        for pair in &cfg.taker.pairs {
            let sid = pair.monte_strategy_id.as_deref();
            let pair_key = cfg
                .find_token_config(&pair.token_in)
                .and_then(|t| parse_address(&t.address).ok())
                .zip(
                    cfg.find_token_config(&pair.token_out)
                        .and_then(|t| parse_address(&t.address).ok()),
                );
            let (direct_scoped, direct_bare) =
                reg_rate_pair(signals, sid, pair.monte_market_rate_key.as_deref());
            let (in_scoped, in_bare) =
                reg_rate_pair(signals, sid, pair.monte_onchain_price_in_key.as_deref());
            let (out_scoped, out_bare) =
                reg_rate_pair(signals, sid, pair.monte_onchain_price_out_key.as_deref());
            let fixed_in = cfg
                .find_token_config(&pair.token_in)
                .and_then(|t| t.fixed_price_usd)
                .filter(|p| p.is_finite() && *p > 0.0);
            let fixed_out = cfg
                .find_token_config(&pair.token_out)
                .and_then(|t| t.fixed_price_usd)
                .filter(|p| p.is_finite() && *p > 0.0);
            pairs.push(PairRateBinding {
                store_id,
                pair_key,
                direct_scoped,
                direct_bare,
                in_scoped,
                in_bare,
                fixed_in,
                out_scoped,
                out_bare,
                fixed_out,
                invert_rate: pair.invert_rate,
            });
        }

        let taker_mon_val_slot = cfg
            .taker
            .mon_valuation_key
            .as_deref()
            .filter(|k| !k.trim().is_empty())
            .map(|k| signals.register_valuation_slot(k));

        Self {
            store_id,
            tokens,
            pairs,
            taker_mon_val_slot,
        }
    }

    #[inline]
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    #[inline]
    pub fn matches_store(&self, signals: &SignalState) -> bool {
        self.store_id == signals.store_id()
    }

    /// Binary 20-byte address match (zero hex parsing, zero hashing).
    #[inline]
    pub fn token_binding(&self, addr: &[u8; 20]) -> Option<&TokenSignalBinding> {
        self.tokens.iter().find(|b| b.address == *addr)
    }

    /// Reads the live USD price for `binding` directly from its pre-resolved [`ValSlot`] (~6 ns).
    /// Returns `None` if `binding` or `self` does not belong to `signals`.
    #[inline]
    pub fn resolve_token_binding(
        &self,
        binding: &TokenSignalBinding,
        signals: &SignalState,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        if binding.store_id != self.store_id || !self.matches_store(signals) {
            return None;
        }
        if let Some(fixed) = binding.fixed_price_usd {
            return Some(fixed);
        }
        let slot = binding.val_slot?;
        let px = signals.get_valuation_slot(slot, now, max_age)?;
        (px.is_finite() && px > 0.0).then_some(px)
    }

    /// Reads the live market rate for `binding` directly from its pre-resolved [`RateSlot`]s.
    /// Returns `None` if `binding` or `self` does not belong to `signals`.
    #[inline]
    pub fn resolve_pair_binding(
        &self,
        binding: &PairRateBinding,
        signals: &SignalState,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        if binding.store_id != self.store_id || !self.matches_store(signals) {
            return None;
        }
        if let Some(scoped) = binding.direct_scoped {
            let raw = signals
                .get_rate_slot_with_fallback(scoped, binding.direct_bare, now, max_age)
                .filter(|r| r.is_finite() && *r > 0.0)?;
            let rate = if binding.invert_rate { 1.0 / raw } else { raw };
            return (rate.is_finite() && rate > 0.0).then_some(rate);
        }
        let px_in = match binding.in_scoped {
            Some(scoped) => {
                signals.get_rate_slot_with_fallback(scoped, binding.in_bare, now, max_age)?
            }
            None => binding.fixed_in?,
        };
        let px_out = match binding.out_scoped {
            Some(scoped) => {
                signals.get_rate_slot_with_fallback(scoped, binding.out_bare, now, max_age)?
            }
            None => binding.fixed_out?,
        };
        if !px_in.is_finite() || !px_out.is_finite() || px_in <= 0.0 || px_out <= 0.0 {
            return None;
        }
        let rate = px_in / px_out;
        (rate.is_finite() && rate > 0.0).then_some(rate)
    }

    #[inline]
    pub fn pair_binding(&self, pair_idx: usize) -> Option<&PairRateBinding> {
        self.pairs.get(pair_idx)
    }

    #[inline]
    pub fn resolve_taker_mon_usd(
        &self,
        signals: &SignalState,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        if !self.matches_store(signals) {
            return None;
        }
        let slot = self.taker_mon_val_slot?;
        let px = signals.get_valuation_slot(slot, now, max_age)?;
        (px.is_finite() && px > 0.0).then_some(px)
    }

    /// Resolve the selected fee asset mark. Selecting a key disables automatic WMON lookup.
    pub fn native_fee_mark(
        &self,
        cfg: &BotConfig,
        signals: &SignalState,
        now: Instant,
        wmon_mark: impl FnOnce() -> Option<f64>,
    ) -> Option<f64> {
        let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
        let price = match cfg
            .taker
            .mon_valuation_key
            .as_deref()
            .filter(|k| !k.trim().is_empty())
        {
            Some(_) if self.matches_store(signals) => {
                self.resolve_taker_mon_usd(signals, now, max_age)
            }
            Some(key) => signals.get_valuation_scoped(None, key, now, max_age),
            None => wmon_mark(),
        };
        price.filter(|p| p.is_finite() && *p > 0.0)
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
    signal_bindings: SignalBindings,
    pub leader: FastLaneSchedule,
    pub senders: Option<SenderPool>,
    pub publications: PublicationTracker,
    pub gas_scaler: GasScaler,
    pub in_flight: InFlightTracker,
    pub moose_depths: HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    pub virtual_shadow: VirtualShadowState,
    pub feed_caps: ChainFeedCapabilities,
    pub using_fallback_rpc: bool,
    /// When `false` (configured via `RuntimeBuilder::without_prop_amm_bootstrap()`), Core skips
    /// `PropAMM` `getPoolData(0, 20)` resnapshot stalls and Maker-only maintenance while retaining
    /// fork-safe `ProposalTree`, `SenderPool`, and optional `VenueStore` synchronization.
    pub prop_amm_bootstrap: bool,
    /// Optional deterministic, Copy-on-Write, fork-safe multi-venue pool state store (zero cost
    /// when `None`).
    pub venues: Option<VenueStore>,
    /// Trigger events emitted by `venues` hooks during the current `EngineCore::step` turn
    /// (cleared automatically at the start of every step; zero allocations when no hooks fire).
    pub venue_triggers: Vec<VenueTriggerEvent>,
    pub xstock_multipliers: XStockMultiplierTracker,
    /// Per issuer and expected multiplier, scoped to the chain epoch.
    pub(crate) multiplier_syncs: HashMap<[u8; 20], (u64, u128, SyncProgress)>,
    pub extensions: Extensions,
    /// Thread-safe typed extension map readable concurrently across [`Self::compute`] workers via
    /// [`Self::read_view`].
    pub sync_extensions: SyncExtensions,
    /// Elastic scoped fork-join compute pool (`ComputePool::inline()` by default — zero extra
    /// threads or overhead until configured via `runtime.compute_workers > 1` or `0`).
    pub compute: ComputePool,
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
        signals.configure_freshness(&cfg.runtime);
        signals.set_clock_unix_ns(now_unix_ns);
        let signal_bindings = SignalBindings::build(&cfg, &mut signals);
        Ok(Self {
            cfg,
            shadow_mode,
            prop_amm,
            wmon,
            now,
            now_unix_ns,
            chain,
            signals,
            signal_bindings,
            leader: FastLaneSchedule::default(),
            senders,
            publications,
            gas_scaler,
            in_flight: InFlightTracker::default(),
            moose_depths: HashMap::new(),
            virtual_shadow: VirtualShadowState::default(),
            feed_caps,
            using_fallback_rpc: false,
            prop_amm_bootstrap: true,
            venues: None,
            venue_triggers: Vec::new(),
            xstock_multipliers: XStockMultiplierTracker::new(),
            multiplier_syncs: HashMap::new(),
            extensions: Extensions::default(),
            sync_extensions: SyncExtensions::default(),
            compute: ComputePool::inline(),
            telemetry: telemetry.unwrap_or_else(|| Arc::new(NoopTelemetry)),
        })
    }

    /// Attaches an elastic [`ComputePool`] to this [`WorldState`] (and propagates it to
    /// `self.venues` if already present).
    pub fn with_compute_pool(mut self, compute: ComputePool) -> Self {
        if let Some(venues) = self.venues.as_mut() {
            venues.set_compute_pool(compute.clone());
        }
        self.compute = compute;
        self
    }

    /// Returns a zero-copy `Copy + Sync` read-only view of all thread-safe world state suitable
    /// for parallel evaluation across [`Self::compute`] workers.
    #[inline]
    pub fn read_view(&self) -> WorldReadView<'_> {
        WorldReadView {
            cfg: &self.cfg,
            shadow_mode: self.shadow_mode,
            prop_amm: self.prop_amm,
            wmon: self.wmon,
            now: self.now,
            now_unix_ns: self.now_unix_ns,
            chain: &self.chain,
            signals: &self.signals,
            signal_bindings: &self.signal_bindings,
            leader: &self.leader,
            publications: &self.publications,
            gas_scaler: &self.gas_scaler,
            in_flight: &self.in_flight,
            moose_depths: &self.moose_depths,
            virtual_shadow: &self.virtual_shadow,
            feed_caps: self.feed_caps,
            using_fallback_rpc: self.using_fallback_rpc,
            prop_amm_bootstrap: self.prop_amm_bootstrap,
            venues: self.venues.as_ref(),
            venue_triggers: &self.venue_triggers,
            xstock_multipliers: &self.xstock_multipliers,
            sync_extensions: &self.sync_extensions,
            telemetry: self.telemetry.as_ref(),
            compute: &self.compute,
        }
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
    pub fn venues(&self) -> Option<&VenueStore> {
        self.venues.as_ref()
    }

    #[inline]
    pub fn venues_mut(&mut self) -> Option<&mut VenueStore> {
        self.venues.as_mut()
    }

    #[inline]
    pub fn venue_triggers(&self) -> &[VenueTriggerEvent] {
        &self.venue_triggers
    }

    #[inline]
    pub fn is_chain_ready(&self) -> bool {
        self.chain.is_synced() && self.chain.active().is_some()
    }

    /// Active block timestamp (UNIX seconds), falling back to wall-clock `now_unix_ns` when
    /// the feed head does not carry an explicit block timestamp.
    #[inline]
    pub fn current_block_timestamp_secs(&self) -> u64 {
        self.head()
            .and_then(|h| h.timestamp)
            .unwrap_or(self.now_unix_ns / 1_000_000_000)
    }

    /// Returns `true` if rebasing token `idx` is held out because an observed xStock issuer
    /// multiplier change is active and not yet synced, or a block update is incomplete.
    #[inline]
    pub fn is_xstock_held(&self, snap: &DecodedPoolSnapshot, idx: usize) -> bool {
        let Some(tok) = snap.tokens.get(idx) else {
            return false;
        };
        if !tok.is_rebasing {
            return false;
        }
        self.xstock_multipliers.is_held(
            &tok.address,
            tok.stored_multiplier,
            self.current_block_timestamp_secs(),
        )
    }

    /// Returns `(token, expected_multiplier)` pairs for rebasing xStocks whose observed active
    /// issuer multiplier differs from `PropAMM`'s stored `S.MULTIPLIER`.
    pub fn pending_xstock_syncs(&self) -> Vec<([u8; 20], u128)> {
        let Some(snap) = self.pool() else {
            return Vec::new();
        };
        let mut updates = self
            .xstock_multipliers
            .pending_syncs(snap, self.current_block_timestamp_secs());
        updates.retain(|(token, mult)| {
            !self
                .multiplier_syncs
                .get(token)
                .is_some_and(|&(epoch, value, progress)| {
                    epoch == self.chain.chain_epoch()
                        && value == *mult
                        && match progress {
                            SyncProgress::Pending(id) => self.in_flight.get_by_id(id).is_some(),
                            SyncProgress::Included(block) => block > snap.block_number,
                        }
                })
        });
        updates
    }

    /// Invalidates any pre-rebase valuation cached in `self.signals` for `token` after an
    /// onchain multiplier change so Maker quoting cannot immediately reopen on a stale pre-split
    /// price that happened to remain within `stale_valuation_ms`.
    pub fn invalidate_token_valuation(&mut self, token: [u8; 20]) {
        if self.signal_bindings.matches_store(&self.signals)
            && let Some(binding) = self.signal_bindings.token_binding(&token)
            && let Some(slot) = binding.val_slot()
        {
            self.signals
                .invalidate_valuation_slot_until_update(slot, self.now);
            return;
        }
        if let Some(ct) = self.cfg.find_token_by_address(&token)
            && ct.fixed_price_usd.is_none()
            && let Some(key) = ct
                .monte_valuation_key
                .as_deref()
                .filter(|k| !k.trim().is_empty())
        {
            let scoped = crate::signals::scoped_key(ct.monte_strategy_id.as_deref(), key);
            self.signals
                .invalidate_valuation_until_update(&scoped, self.now);
        }
    }

    /// Resolves whether FastLane is enabled on `target_block` using `leader` freshness rules.
    #[inline]
    pub fn is_fastlane_enabled(&self, target_block: u64) -> Option<bool> {
        if !self.cfg.cadence.fastlane.enabled {
            return Some(false);
        }
        let max_stale = Duration::from_millis(self.cfg.runtime.leader_max_age_ms);
        self.leader
            .is_fastlane_enabled(target_block, self.now, max_stale)
    }

    /// Returns the pre-resolved signal slot bindings for this world's config and `SignalState`.
    #[inline]
    pub fn signal_bindings(&self) -> &SignalBindings {
        &self.signal_bindings
    }

    /// Rebuilds cached slot bindings against the current `self.cfg` and `self.signals` (call only
    /// if a host manually replaces `self.signals` or `self.cfg` after construction).
    pub fn rebind_signals(&mut self) {
        self.signal_bindings = SignalBindings::build(&self.cfg, &mut self.signals);
    }

    /// Resolves live USD valuation for every token in `snap` using pre-resolved [`ValSlot`]s (~6 ns
    /// per token, zero string allocations and zero hash lookups).
    pub fn live_token_prices_usd(&self, snap: &DecodedPoolSnapshot) -> Vec<Option<f64>> {
        let max_age = Duration::from_millis(self.cfg.risk.stale_valuation_ms);
        let use_slots = self.signal_bindings.matches_store(&self.signals);
        snap.tokens
            .iter()
            .map(|t| {
                if use_slots {
                    let binding = self.signal_bindings.token_binding(&t.address)?;
                    return self.signal_bindings.resolve_token_binding(
                        binding,
                        &self.signals,
                        self.now,
                        max_age,
                    );
                }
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

    /// Resolves taker pair `pair_idx`'s external market rate via pre-resolved [`RateSlot`]s (~6 ns,
    /// zero string allocations and zero hash lookups).
    #[inline]
    pub fn resolve_pair_market_rate_idx(&self, pair_idx: usize) -> Option<f64> {
        let max_age = Duration::from_millis(self.cfg.taker.stale_market_rate_ms);
        if self.signal_bindings.matches_store(&self.signals)
            && let Some(binding) = self.signal_bindings.pair_binding(pair_idx)
        {
            return self.signal_bindings.resolve_pair_binding(
                binding,
                &self.signals,
                self.now,
                max_age,
            );
        }
        let pair = self.cfg.taker.pairs.get(pair_idx)?;
        self.resolve_pair_market_rate_slow(pair, max_age)
    }

    /// Resolves a taker pair's external onchain market rate (`tokenOut` units per 1 `tokenIn` unit)
    /// from configured `monte_market_rate_key` (honoring `invert_rate` and `monte_strategy_id`) or
    /// `monte_onchain_price_in_key / out_key`.
    pub fn resolve_pair_market_rate(&self, pair: &TakerPairConfig) -> Option<f64> {
        let max_age = Duration::from_millis(self.cfg.taker.stale_market_rate_ms);
        if self.signal_bindings.matches_store(&self.signals)
            && let Some(idx) = self
                .cfg
                .taker
                .pairs
                .iter()
                .position(|p| std::ptr::eq(p, pair))
            && let Some(binding) = self.signal_bindings.pair_binding(idx)
        {
            return self.signal_bindings.resolve_pair_binding(
                binding,
                &self.signals,
                self.now,
                max_age,
            );
        }
        self.resolve_pair_market_rate_slow(pair, max_age)
    }

    fn resolve_pair_market_rate_slow(
        &self,
        pair: &TakerPairConfig,
        max_age: Duration,
    ) -> Option<f64> {
        resolve_pair_market_rate_slow_parts(&self.cfg, &self.signals, self.now, pair, max_age)
    }

    /// Use the configured MON mark, or live WMON only if no key is selected.
    #[inline]
    pub fn resolve_taker_mon_usd(
        &self,
        snap: &DecodedPoolSnapshot,
        live_prices: &[Option<f64>],
    ) -> Option<f64> {
        self.signal_bindings
            .native_fee_mark(&self.cfg, &self.signals, self.now, || {
                snap.tokens
                    .iter()
                    .position(|t| t.address == self.wmon)
                    .and_then(|idx| live_prices.get(idx).copied().flatten())
            })
    }

    /// Returns fresh cached Moose depth & executable plan for `pair_key` matching the current
    /// chain epoch.
    ///
    /// Enforces:
    /// - a 12-second monotonic local age ceiling (`MOOSE_DEPTH_LIFETIME_MS`);
    /// - Moose's 12-second anchor freshness window (`anchor.headTimeUnixMs + 12_000`, allowing at
    ///   most 2s of positive clock skew); and
    /// - the signed `DirectPlan` execution `deadline` (`now_ms < deadline * 1000`, when present).
    pub fn fresh_moose_depth(&self, pair_key: ([u8; 20], [u8; 20])) -> Option<&CachedPairDepth> {
        fresh_moose_depth_parts(
            &self.moose_depths,
            &self.chain,
            self.now,
            self.now_unix_ns,
            pair_key,
        )
    }

    /// Returns a fresh, protocol-valid cached Moose depth and signed [`MooseExecutablePlan`] for
    /// `pair_key` ready for synchronous taker execution (zero allocations).
    ///
    /// Enforces every shared execution constraint before a caller spends CPU on sizing, quoting,
    /// or calldata encoding:
    /// - current chain epoch and Moose anchor timestamp freshness (via [`Self::fresh_moose_depth`]);
    /// - monotonic local age within `min(max_local_age, MOOSE_DEPTH_LIFETIME_MS)` (callers may
    ///   specify a stricter local limit without ever extending protocol validity);
    /// - presence of an executable plan matching exact `(token_in, token_out)` direction;
    /// - anchor block age within `MOOSE_MAX_ANCHOR_LAG_BLOCKS` for the next executable block;
    /// - non-contradiction with any known canonical block hash along the active branch;
    /// - non-zero, unexpired execution `deadline` against both active head timestamp and wall
    ///   clock (`now_unix_ns`); and
    /// - verified surplus fee metadata (`Some((fee, cap))` with both `<= 10_000` bps).
    ///
    /// Consumers that only need market depth without an executable plan should continue using
    /// [`Self::fresh_moose_depth`].
    pub fn fresh_executable_moose_depth(
        &self,
        pair_key: PairKey,
        max_local_age: Duration,
    ) -> Option<(&CachedPairDepth, &MooseExecutablePlan)> {
        fresh_executable_moose_depth_parts(
            &self.moose_depths,
            &self.chain,
            self.now,
            self.now_unix_ns,
            pair_key,
            max_local_age,
        )
    }
}

fn resolve_pair_market_rate_slow_parts(
    cfg: &BotConfig,
    signals: &SignalState,
    now: Instant,
    pair: &TakerPairConfig,
    max_age: Duration,
) -> Option<f64> {
    let sid = pair.monte_strategy_id.as_deref();
    if let Some(direct_key) = pair
        .monte_market_rate_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        let raw = signals
            .get_market_rate_scoped(sid, direct_key, now, max_age)
            .filter(|r| r.is_finite() && *r > 0.0)?;
        let rate = if pair.invert_rate { 1.0 / raw } else { raw };
        return (rate.is_finite() && rate > 0.0).then_some(rate);
    }
    let px_in = match pair
        .monte_onchain_price_in_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        Some(k) => signals.get_market_rate_scoped(sid, k, now, max_age)?,
        None => cfg
            .find_token_config(&pair.token_in)
            .and_then(|t| t.fixed_price_usd)?,
    };
    let px_out = match pair
        .monte_onchain_price_out_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        Some(k) => signals.get_market_rate_scoped(sid, k, now, max_age)?,
        None => cfg
            .find_token_config(&pair.token_out)
            .and_then(|t| t.fixed_price_usd)?,
    };
    if !px_in.is_finite() || !px_out.is_finite() || px_in <= 0.0 || px_out <= 0.0 {
        return None;
    }
    let rate = px_in / px_out;
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

fn fresh_moose_depth_parts<'a>(
    moose_depths: &'a HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    chain: &ProposalTree,
    now: Instant,
    now_unix_ns: u64,
    pair_key: ([u8; 20], [u8; 20]),
) -> Option<&'a CachedPairDepth> {
    let entry = moose_depths.get(&pair_key)?;
    if entry.epoch != chain.chain_epoch() {
        return None;
    }
    let max_local = Duration::from_millis(crate::moose_stream::MOOSE_DEPTH_LIFETIME_MS);
    if now.saturating_duration_since(entry.updated_at) > max_local {
        return None;
    }
    if let Some(stream) = entry.depth.stream.as_ref() {
        let now_ms = now_unix_ns / 1_000_000;
        if now_ms > 0 {
            if let Some(plan) = stream.executable_plan.as_ref()
                && plan.deadline > 0
                && now_ms >= plan.deadline.saturating_mul(1_000)
            {
                return None;
            }
            if stream.anchor_head_time_unix_ms > 0
                && !crate::moose_stream::is_anchor_fresh_unix_ms(
                    stream.anchor_head_time_unix_ms,
                    now_ms,
                )
            {
                return None;
            }
        }
    }
    Some(entry)
}

fn fresh_executable_moose_depth_parts<'a>(
    moose_depths: &'a HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    chain: &ProposalTree,
    now: Instant,
    now_unix_ns: u64,
    pair_key: PairKey,
    max_local_age: Duration,
) -> Option<(&'a CachedPairDepth, &'a MooseExecutablePlan)> {
    let entry = fresh_moose_depth_parts(moose_depths, chain, now, now_unix_ns, pair_key)?;
    let protocol_max_local = Duration::from_millis(crate::moose_stream::MOOSE_DEPTH_LIFETIME_MS);
    let effective_max_local = max_local_age.min(protocol_max_local);
    if now.saturating_duration_since(entry.updated_at) > effective_max_local {
        return None;
    }
    let plan = entry.depth.executable_plan()?;
    if plan.token_in != pair_key.0 || plan.token_out != pair_key.1 {
        return None;
    }
    let head = chain.active_head()?;
    let next = head.block_number.saturating_add(1);
    let anchor_end = plan
        .anchor_block_number
        .saturating_add(carlo_core::taker::MOOSE_MAX_ANCHOR_LAG_BLOCKS);
    if next > anchor_end {
        return None;
    }
    if chain
        .active_block_hash_at(plan.anchor_block_number)
        .is_some_and(|h| h != plan.anchor_block_hash)
    {
        return None;
    }
    if plan.deadline == 0
        || head.timestamp.is_some_and(|ts| ts >= plan.deadline)
        || (now_unix_ns > 0 && (now_unix_ns / 1_000_000_000) >= plan.deadline)
    {
        return None;
    }
    let (fee, cap) = plan.surplus_fees?;
    if fee > 10_000 || cap > 10_000 {
        return None;
    }
    Some((entry, plan))
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SyncProgress {
    Pending(u64),
    Included(u64),
}
