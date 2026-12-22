//! Deterministic, Copy-on-Write, fork-safe [`VenueStore`] and lock-free [`VenueSnapshotReader`].
//!
//! Architecture:
//! - Pools are stored in a dense `Vec<Arc<dyn VenuePool>>` indexed by [`PoolIdx`] for O(1) lookups.
//! - Every speculative consensus proposal holds an `Arc<Vec<Arc<dyn VenuePool>>>` overlay. Applying
//!   a block clones ONLY the pools that actually receive a matching log or storage update (CoW);
//!   untouched pools share their `Arc` with the parent proposal with zero deep copies.
//! - Rejecting a proposal or switching branches rolls back every pool atomically in O(1) without
//!   RPC calls, bounded in memory by `max_proposals`.
//! - Background threads / async workers can read coherent, immutable [`VenueBranchSnapshot`]s via
//!   [`VenueSnapshotReader`] without holding any lock during quoting or curve calculations.

use crate::hooks::{
    HookConfig, HookId, HookRegistry, PoolTransition, TriggerCause, VenueTriggerEvent,
};
use crate::overrides::{OverridePipeline, QuoteModifier, QuoteOverrideRule};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolIdx, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, StorageUpdate, UpdateMode, VenueDeltaOutcome, VenuePool, VenueQuote,
};
use anyhow::{Result, anyhow, bail};
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::taker::MooseLaneDepth;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

type PairPoolIndex = HashMap<([u8; 20], [u8; 20]), Vec<PoolIdx>>;

/// Configuration knobs for [`VenueStore`].
#[derive(Clone, Debug)]
pub struct VenueStoreConfig {
    /// Maximum speculative proposal snapshots retained in memory (default: 16).
    pub max_proposals: usize,
    /// Maximum number of pre-`Block` buffered storage updates per unseen proposal (default: 4096).
    pub max_buffered_storage_per_proposal: usize,
    /// Maximum unseen proposals permitted in the pre-`Block` storage buffer (default: 32).
    pub max_buffered_proposals: usize,
}

impl Default for VenueStoreConfig {
    fn default() -> Self {
        Self {
            max_proposals: 16,
            max_buffered_storage_per_proposal: 4096,
            max_buffered_proposals: 32,
        }
    }
}

/// Summary returned by [`VenueStore::apply_block`].
#[derive(Clone, Debug, Default)]
pub struct VenueBlockApplyOutcome {
    pub proposal_key: Option<ProposalKey>,
    pub updated_pools: Vec<PoolIdx>,
    pub rpc_refresh_needed: Vec<(PoolIdx, &'static str)>,
}

/// Summary returned by [`VenueStore::reject_proposal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VenueRollbackOutcome {
    /// Rejected proposal was not on the active branch; active pools unchanged.
    InactivePruned { pruned_count: usize },
    /// Active proposal was rejected and rolled back in O(1) to surviving ancestor `new_tip`.
    RolledBack {
        pruned_count: usize,
        new_tip: ProposalKey,
        new_block_number: u64,
    },
    /// Rejected proposal invalidated the active branch with no cached ancestor remaining.
    NoSurvivingAncestor { pruned_count: usize },
}

/// Summary returned by [`VenueStore::finalize_proposal`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VenueFinalizationOutcome {
    Unchanged,
    SwitchedBranch {
        new_tip: ProposalKey,
        new_block_number: u64,
    },
}

/// Pair of `(PoolIdx, PoolKey, VenueQuote)` returned by [`VenueBranchSnapshot::best_quote_for_pair`].
#[derive(Clone, Copy, Debug)]
pub struct RankedVenueQuote {
    pub pool_idx: PoolIdx,
    pub pool_key: PoolKey,
    pub quote: VenueQuote,
}

/// Immutable, thread-safe snapshot of all venue pools at one exact consensus proposal.
///
/// Readers obtain an `Arc<VenueBranchSnapshot>` via [`VenueSnapshotReader::load`] and run
/// arbitrary `quote()`, `curve()`, `capacity()`, or Moose lane extraction with zero locks.
#[derive(Clone)]
pub struct VenueBranchSnapshot {
    pub proposal_key: Option<ProposalKey>,
    pub block_number: u64,
    pub generation: u64,
    pools: Arc<Vec<Arc<dyn VenuePool>>>,
    key_to_idx: Arc<HashMap<PoolKey, PoolIdx>>,
    pair_to_pools: Arc<PairPoolIndex>,
    overrides: Arc<OverridePipeline>,
}

impl VenueBranchSnapshot {
    #[inline]
    pub fn len(&self) -> usize {
        self.pools.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pools.is_empty()
    }

    #[inline]
    pub fn index_of(&self, key: PoolKey) -> Option<PoolIdx> {
        self.key_to_idx.get(&key).copied()
    }

    #[inline]
    pub fn get_by_idx(&self, idx: PoolIdx) -> Option<&dyn VenuePool> {
        self.pools.get(idx.0 as usize).map(|p| p.as_ref())
    }

    #[inline]
    pub fn get(&self, key: PoolKey) -> Option<&dyn VenuePool> {
        self.index_of(key).and_then(|idx| self.get_by_idx(idx))
    }

    #[inline]
    pub fn get_as<T: 'static>(&self, key: PoolKey) -> Option<&T> {
        self.get(key)?.as_any().downcast_ref::<T>()
    }

    #[inline]
    pub fn pools_for_pair(&self, token_in: [u8; 20], token_out: [u8; 20]) -> &[PoolIdx] {
        self.pair_to_pools
            .get(&(token_in, token_out))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn quote_idx(&self, idx: PoolIdx, req: &QuoteRequest) -> Result<VenueQuote> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut q = pool.quote(req)?;
        self.overrides.apply_to_quote(pool.metadata(), req, &mut q)?;
        Ok(q)
    }

    pub fn quote(&self, key: PoolKey, req: &QuoteRequest) -> Result<VenueQuote> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.quote_idx(idx, req)
    }

    pub fn curve_idx(
        &self,
        idx: PoolIdx,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut c = pool.curve(token_in, token_out, ctx)?;
        self.overrides
            .apply_to_curve(pool.metadata(), token_in, token_out, ctx, &mut c)?;
        Ok(c)
    }

    pub fn curve(
        &self,
        key: PoolKey,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.curve_idx(idx, token_in, token_out, ctx)
    }

    pub fn capacity_idx(
        &self,
        idx: PoolIdx,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut cap = pool.capacity(token_in, token_out, ctx)?;
        self.overrides
            .apply_to_capacity(pool.metadata(), token_in, token_out, ctx, &mut cap);
        Ok(cap)
    }

    pub fn capacity(
        &self,
        key: PoolKey,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.capacity_idx(idx, token_in, token_out, ctx)
    }

    /// Evaluates every ready pool supporting `(token_in -> token_out)` and returns the highest
    /// output quote.
    pub fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        let req = QuoteRequest::new(token_in, token_out, amount_in_raw, *ctx);
        let mut best: Option<RankedVenueQuote> = None;
        for &idx in self.pools_for_pair(token_in, token_out) {
            let Some(pool) = self.get_by_idx(idx) else {
                continue;
            };
            if !pool.is_ready() {
                continue;
            }
            if let Ok(quote) = self.quote_idx(idx, &req)
                && quote.amount_out_raw > 0
                && best.is_none_or(|b| quote.amount_out_raw > b.quote.amount_out_raw)
            {
                best = Some(RankedVenueQuote {
                    pool_idx: idx,
                    pool_key: pool.metadata().key,
                    quote,
                });
            }
        }
        best
    }

    /// Returns all ready `(PoolKey, PoolCurve)` entries for `(token_in -> token_out)` sorted by
    /// descending spot rate `r0`.
    pub fn curves_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        for &idx in self.pools_for_pair(token_in, token_out) {
            let Some(pool) = self.get_by_idx(idx) else {
                continue;
            };
            if !pool.is_ready() {
                continue;
            }
            if let Ok(c) = self.curve_idx(idx, token_in, token_out, ctx)
                && c.r0 > 0.0
                && c.max_input_raw > 0
            {
                out.push((pool.metadata().key, c));
            }
        }
        out.sort_by(|a, b| b.1.r0.total_cmp(&a.1.r0));
        out
    }

    /// Converts all ready pools for `(token_in -> token_out)` (optionally excluding an address,
    /// such as an operator's own `PropAMM`) into Moose-compatible [`MooseLaneDepth`]s sorted best
    /// to worst.
    pub fn moose_lanes_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
    ) -> Vec<MooseLaneDepth> {
        let curves: Vec<(PoolKey, PoolCurve)> = self
            .curves_for_pair(token_in, token_out, ctx)
            .into_iter()
            .filter(|(k, _)| exclude_address.is_none_or(|ex| k.primary_address() != ex))
            .collect();
        let Some(best_r0) = curves.first().map(|(_, c)| c.r0) else {
            return Vec::new();
        };
        curves
            .iter()
            .filter_map(|(_, c)| c.to_moose_lane_depth(best_r0))
            .collect()
    }
}

struct SnapshotBus {
    generation: AtomicU64,
    latest: RwLock<Arc<VenueBranchSnapshot>>,
}

/// Lock-free / wait-minimal concurrent snapshot reader cloned to background workers, RPC pollers,
/// signal threads, or telemetry tasks.
#[derive(Clone)]
pub struct VenueSnapshotReader {
    bus: Arc<SnapshotBus>,
}

impl VenueSnapshotReader {
    /// Current monotonic snapshot generation (single relaxed atomic load — zero lock!).
    #[inline]
    pub fn generation(&self) -> u64 {
        self.bus.generation.load(Ordering::Acquire)
    }

    /// Loads the latest coherent [`VenueBranchSnapshot`] across all pools.
    /// The read lock is held only for a single `Arc::clone` (~10 ns); callers never block writers
    /// while computing quotes or curves.
    #[inline]
    pub fn load(&self) -> Arc<VenueBranchSnapshot> {
        let guard = self
            .bus
            .latest
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        Arc::clone(&guard)
    }

    /// Loads a fresh snapshot ONLY if `generation() != last_seen_gen` (zero lock when unchanged!).
    #[inline]
    pub fn load_if_changed(&self, last_seen_gen: &mut u64) -> Option<Arc<VenueBranchSnapshot>> {
        let cur = self.generation();
        if cur == *last_seen_gen {
            return None;
        }
        let snap = self.load();
        *last_seen_gen = snap.generation;
        Some(snap)
    }
}

#[derive(Clone)]
struct VenueProposalNode {
    key: ProposalKey,
    parent: Option<ProposalKey>,
    block_number: u64,
    block_hash: [u8; 32],
    pools: Arc<Vec<Arc<dyn VenuePool>>>,
    seq: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct PollState {
    last_polled_block: u64,
    last_polled_ms: u64,
    needs_refresh: bool,
}

/// Poll request emitted for one pool requiring an `eth_call` refresh.
#[derive(Clone, Debug)]
pub struct PoolPollRequest {
    pub pool_idx: PoolIdx,
    pub pool_key: PoolKey,
    pub calls: Vec<RpcCallSpec>,
}

/// Deterministic, single-owner, Copy-on-Write reorg-proof venue state store.
///
/// Designed to live either inside `EngineCore`'s `WorldState` (zero locks on the hot thread) or
/// standalone in custom bots/simulators, while optionally publishing coherent snapshots to
/// concurrent readers via [`Self::snapshot_reader`].
pub struct VenueStore {
    cfg: VenueStoreConfig,
    /// Immutable pool metadata table indexed by `PoolIdx`.
    metas: Vec<PoolMetadata>,
    key_to_idx: Arc<HashMap<PoolKey, PoolIdx>>,
    addr_to_pools: HashMap<[u8; 20], Vec<PoolIdx>>,
    pair_to_pools: Arc<PairPoolIndex>,
    poll_states: Vec<PollState>,

    /// Copy-on-Write proposal DAG.
    nodes: HashMap<ProposalKey, VenueProposalNode>,
    rejected_keys: HashSet<ProposalKey>,
    active_key: Option<ProposalKey>,
    finalized_block: u64,
    /// Active pool vector (always synchronized with `active_key` or standalone baseline before
    /// any block is seeded).
    active_pools: Arc<Vec<Arc<dyn VenuePool>>>,
    active_block_number: u64,
    node_seq: u64,
    generation: u64,

    /// Pre-`Block` buffered storage updates keyed by unseen `ProposalKey`.
    buffered_storage: BTreeMap<ProposalKey, Vec<(u64, StorageUpdate)>>,

    overrides: Arc<OverridePipeline>,
    hooks: HookRegistry,
    snapshot_bus: Option<Arc<SnapshotBus>>,
}

impl Default for VenueStore {
    fn default() -> Self {
        Self::new(VenueStoreConfig::default())
    }
}

impl VenueStore {
    pub fn new(cfg: VenueStoreConfig) -> Self {
        Self {
            cfg,
            metas: Vec::new(),
            key_to_idx: Arc::new(HashMap::new()),
            addr_to_pools: HashMap::new(),
            pair_to_pools: Arc::new(HashMap::new()),
            poll_states: Vec::new(),
            nodes: HashMap::new(),
            rejected_keys: HashSet::new(),
            active_key: None,
            finalized_block: 0,
            active_pools: Arc::new(Vec::new()),
            active_block_number: 0,
            node_seq: 0,
            generation: 0,
            buffered_storage: BTreeMap::new(),
            overrides: Arc::new(OverridePipeline::new()),
            hooks: HookRegistry::default(),
            snapshot_bus: None,
        }
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.metas.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.metas.is_empty()
    }

    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    #[inline]
    pub fn active_proposal(&self) -> Option<ProposalKey> {
        self.active_key
    }

    #[inline]
    pub fn active_block_number(&self) -> u64 {
        self.active_block_number
    }

    #[inline]
    pub fn proposal_count(&self) -> usize {
        self.nodes.len()
    }

    /// Registers a new pool (built-in or custom [`VenuePool`]) and returns its dense [`PoolIdx`].
    ///
    /// Rejects duplicate [`PoolKey`]s. Automatically indexes all subscribed contract addresses and
    /// directed token pairs `(token_i, token_j)` for O(1) routing and querying.
    pub fn register_pool(&mut self, pool: Box<dyn VenuePool>) -> Result<PoolIdx> {
        let meta = pool.metadata().clone();
        if self.key_to_idx.contains_key(&meta.key) {
            bail!("duplicate pool key {:?}", meta.key);
        }
        let idx = PoolIdx(self.metas.len() as u32);
        let pool_arc: Arc<dyn VenuePool> = Arc::from(pool);

        // Update registry metadata and lookup indices.
        Arc::make_mut(&mut self.key_to_idx).insert(meta.key, idx);
        let addrs = if meta.subscribed_addresses.is_empty() {
            vec![meta.key.primary_address()]
        } else {
            meta.subscribed_addresses.clone()
        };
        for addr in addrs {
            let list = self.addr_to_pools.entry(addr).or_default();
            if !list.contains(&idx) {
                list.push(idx);
            }
        }
        let pair_map = Arc::make_mut(&mut self.pair_to_pools);
        for (i, ti) in meta.tokens.iter().enumerate() {
            for (j, tj) in meta.tokens.iter().enumerate() {
                if i != j {
                    let list = pair_map.entry((ti.address, tj.address)).or_default();
                    if !list.contains(&idx) {
                        list.push(idx);
                    }
                }
            }
        }
        self.hooks.bind_pool(meta.key, idx);
        self.metas.push(meta);
        self.poll_states.push(PollState {
            last_polled_block: 0,
            last_polled_ms: 0,
            needs_refresh: !pool_arc.is_ready(),
        });

        // Append the new pool slot across active baseline and all cached proposals so dense
        // `PoolIdx` alignment holds across rollbacks.
        Arc::make_mut(&mut self.active_pools).push(Arc::clone(&pool_arc));
        for node in self.nodes.values_mut() {
            Arc::make_mut(&mut node.pools).push(Arc::clone(&pool_arc));
        }

        self.bump_and_publish();
        Ok(idx)
    }

    /// Registers a declarative [`QuoteOverrideRule`] applied to quotes, curves, and capacities.
    pub fn add_override_rule(&mut self, rule: QuoteOverrideRule) {
        Arc::make_mut(&mut self.overrides).add_rule(rule);
        self.bump_and_publish();
    }

    /// Removes all declarative override rules.
    pub fn clear_override_rules(&mut self) {
        Arc::make_mut(&mut self.overrides).clear_rules();
        self.bump_and_publish();
    }

    /// Registers a dynamic [`QuoteModifier`].
    pub fn add_quote_modifier(&mut self, modifier: Arc<dyn QuoteModifier>) {
        Arc::make_mut(&mut self.overrides).add_modifier(modifier);
        self.bump_and_publish();
    }

    #[inline]
    pub fn overrides(&self) -> &OverridePipeline {
        &self.overrides
    }

    /// Registers a trigger hook and returns its [`HookId`]. Zero cost when no hooks exist.
    pub fn register_hook(&mut self, config: HookConfig) -> HookId {
        let map = Arc::clone(&self.key_to_idx);
        self.hooks.register(config, |k| map.get(&k).copied())
    }

    pub fn remove_hook(&mut self, id: HookId) -> bool {
        self.hooks.remove(id)
    }

    #[inline]
    pub fn has_pending_triggers(&self) -> bool {
        self.hooks.pending_len() > 0
    }

    /// Drains all buffered [`VenueTriggerEvent`]s into `out`.
    pub fn drain_triggers_into(&mut self, out: &mut Vec<VenueTriggerEvent>) {
        self.hooks.drain_into(out);
    }

    /// Creates (or clones) a lock-free concurrent [`VenueSnapshotReader`] subscribing to coherent
    /// snapshots published whenever active state changes.
    ///
    /// Publishing overhead is opt-in: paid only once at least one reader has been requested.
    pub fn snapshot_reader(&mut self) -> VenueSnapshotReader {
        if let Some(bus) = &self.snapshot_bus {
            return VenueSnapshotReader {
                bus: Arc::clone(bus),
            };
        }
        let snap = Arc::new(self.snapshot());
        let bus = Arc::new(SnapshotBus {
            generation: AtomicU64::new(snap.generation),
            latest: RwLock::new(snap),
        });
        self.snapshot_bus = Some(Arc::clone(&bus));
        VenueSnapshotReader { bus }
    }

    /// Builds an immutable [`VenueBranchSnapshot`] of the active branch (O(1) `Arc` clones).
    #[inline]
    pub fn snapshot(&self) -> VenueBranchSnapshot {
        VenueBranchSnapshot {
            proposal_key: self.active_key,
            block_number: self.active_block_number,
            generation: self.generation,
            pools: Arc::clone(&self.active_pools),
            key_to_idx: Arc::clone(&self.key_to_idx),
            pair_to_pools: Arc::clone(&self.pair_to_pools),
            overrides: Arc::clone(&self.overrides),
        }
    }

    #[inline]
    pub fn index_of(&self, key: PoolKey) -> Option<PoolIdx> {
        self.key_to_idx.get(&key).copied()
    }

    #[inline]
    pub fn metadata(&self, idx: PoolIdx) -> Option<&PoolMetadata> {
        self.metas.get(idx.0 as usize)
    }

    #[inline]
    pub fn get_by_idx(&self, idx: PoolIdx) -> Option<&dyn VenuePool> {
        self.active_pools.get(idx.0 as usize).map(|p| p.as_ref())
    }

    #[inline]
    pub fn get(&self, key: PoolKey) -> Option<&dyn VenuePool> {
        self.index_of(key).and_then(|idx| self.get_by_idx(idx))
    }

    #[inline]
    pub fn get_as<T: 'static>(&self, key: PoolKey) -> Option<&T> {
        self.get(key)?.as_any().downcast_ref::<T>()
    }

    #[inline]
    pub fn pools_for_pair(&self, token_in: [u8; 20], token_out: [u8; 20]) -> &[PoolIdx] {
        self.pair_to_pools
            .get(&(token_in, token_out))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    // ── Direct zero-lock query methods (delegate identically to VenueBranchSnapshot) ─────────────

    pub fn quote_idx(&self, idx: PoolIdx, req: &QuoteRequest) -> Result<VenueQuote> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut q = pool.quote(req)?;
        self.overrides.apply_to_quote(pool.metadata(), req, &mut q)?;
        Ok(q)
    }

    pub fn quote(&self, key: PoolKey, req: &QuoteRequest) -> Result<VenueQuote> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.quote_idx(idx, req)
    }

    pub fn curve_idx(
        &self,
        idx: PoolIdx,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut c = pool.curve(token_in, token_out, ctx)?;
        self.overrides
            .apply_to_curve(pool.metadata(), token_in, token_out, ctx, &mut c)?;
        Ok(c)
    }

    pub fn curve(
        &self,
        key: PoolKey,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.curve_idx(idx, token_in, token_out, ctx)
    }

    pub fn capacity_idx(
        &self,
        idx: PoolIdx,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        let mut cap = pool.capacity(token_in, token_out, ctx)?;
        self.overrides
            .apply_to_capacity(pool.metadata(), token_in, token_out, ctx, &mut cap);
        Ok(cap)
    }

    pub fn capacity(
        &self,
        key: PoolKey,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let idx = self
            .index_of(key)
            .ok_or_else(|| anyhow!("unknown pool key {key:?}"))?;
        self.capacity_idx(idx, token_in, token_out, ctx)
    }

    pub fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        self.snapshot()
            .best_quote_for_pair(token_in, token_out, amount_in_raw, ctx)
    }

    pub fn curves_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        self.snapshot().curves_for_pair(token_in, token_out, ctx)
    }

    pub fn moose_lanes_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
    ) -> Vec<MooseLaneDepth> {
        self.snapshot()
            .moose_lanes_for_pair(token_in, token_out, ctx, exclude_address)
    }

    // ── Fork-safe ChainEvent & RPC Ingestion ─────────────────────────────────────────────────────

    /// Seeds (or resets) the canonical baseline proposal at `head`.
    pub fn seed_canonical(&mut self, head: &ChainBlockHead) {
        let key = ProposalKey::from_head(head);
        self.nodes.clear();
        self.rejected_keys.clear();
        self.buffered_storage.clear();
        self.node_seq = self.node_seq.saturating_add(1);
        self.nodes.insert(
            key,
            VenueProposalNode {
                key,
                parent: None,
                block_number: head.block_number,
                block_hash: head.block_hash,
                pools: Arc::clone(&self.active_pools),
                seq: self.node_seq,
            },
        );
        self.active_key = Some(key);
        self.active_block_number = head.block_number;
        self.bump_and_publish();
    }

    /// Applies one block's `logs` (plus any buffered pre-`Block` storage deltas for this proposal)
    /// into a new Copy-on-Write proposal node and activates it.
    ///
    /// Sibling proposals at the same height branch cleanly from their shared parent without
    /// contaminating each other's pool states.
    pub fn apply_block(&mut self, head: &ChainBlockHead, logs: &[ChainLog]) -> VenueBlockApplyOutcome {
        let key = ProposalKey::from_head(head);
        if self.rejected_keys.contains(&key) {
            return VenueBlockApplyOutcome::default();
        }
        // Resolve parent node from parent_hash or active tip (strictly lower height for siblings).
        let parent_key = self.resolve_parent_key(head);
        let base_pools = parent_key
            .and_then(|pk| self.nodes.get(&pk))
            .map(|n| Arc::clone(&n.pools))
            .unwrap_or_else(|| Arc::clone(&self.active_pools));

        let prev_active = Arc::clone(&self.active_pools);
        let mut next_pools = base_pools;
        let block_ctx = BlockContext {
            block_number: head.block_number,
            proposal_key: Some(key),
            timestamp: head.timestamp.unwrap_or(0),
            base_fee_wei: head.base_fee_wei,
        };

        let mut outcome = VenueBlockApplyOutcome {
            proposal_key: Some(key),
            updated_pools: Vec::new(),
            rpc_refresh_needed: Vec::new(),
        };
        // Clone each touched pool AT MOST ONCE per block (even across many logs/storage writes).
        let mut working: HashMap<PoolIdx, Box<dyn VenuePool>> = HashMap::new();
        let mut hook_events: Vec<(PoolIdx, TriggerCause)> = Vec::new();
        let check_hooks = !self.hooks.is_empty();

        // 1. Replay any pre-Block buffered storage updates scoped to this proposal.
        if let Some(buffered) = self.buffered_storage.remove(&key) {
            for (_, upd) in buffered {
                if let Some(candidates) = self.addr_to_pools.get(&upd.address) {
                    for &idx in candidates {
                        let pool = working
                            .entry(idx)
                            .or_insert_with(|| next_pools[idx.0 as usize].clone_box());
                        match pool.apply_storage_update(&upd, &block_ctx) {
                            VenueDeltaOutcome::Ignored => {}
                            VenueDeltaOutcome::Updated { .. } => {
                                if !outcome.updated_pools.contains(&idx) {
                                    outcome.updated_pools.push(idx);
                                }
                                if check_hooks && self.hooks.has_hooks_for(idx) {
                                    hook_events.push((
                                        idx,
                                        TriggerCause::StorageWrite { slot: upd.slot },
                                    ));
                                }
                            }
                            VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                                if let Some(ps) = self.poll_states.get_mut(idx.0 as usize) {
                                    ps.needs_refresh = true;
                                }
                                outcome.rpc_refresh_needed.push((idx, reason));
                            }
                        }
                    }
                }
            }
        }

        // 2. Apply matching block logs via single-clone Copy-on-Write (untouched pools share Arc!).
        for log in logs {
            let Some(candidates) = self.addr_to_pools.get(&log.address) else {
                continue;
            };
            let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
            for &idx in candidates {
                let meta = &self.metas[idx.0 as usize];
                if !meta.subscribed_topics.is_empty()
                    && !meta.subscribed_topics.contains(&topic0)
                {
                    continue;
                }
                let pool = working
                    .entry(idx)
                    .or_insert_with(|| next_pools[idx.0 as usize].clone_box());
                match pool.apply_log(log, &block_ctx) {
                    VenueDeltaOutcome::Ignored => {}
                    VenueDeltaOutcome::Updated { event_tag } => {
                        if !outcome.updated_pools.contains(&idx) {
                            outcome.updated_pools.push(idx);
                        }
                        if check_hooks && self.hooks.has_hooks_for(idx) {
                            hook_events.push((
                                idx,
                                TriggerCause::Log { topic0, event_tag },
                            ));
                        }
                    }
                    VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                        if let Some(ps) = self.poll_states.get_mut(idx.0 as usize) {
                            ps.needs_refresh = true;
                        }
                        outcome.rpc_refresh_needed.push((idx, reason));
                    }
                }
            }
        }

        // Commit only pools that actually mutated back into `next_pools`.
        if !outcome.updated_pools.is_empty() {
            let slice = Arc::make_mut(&mut next_pools);
            for &idx in &outcome.updated_pools {
                if let Some(boxed) = working.remove(&idx) {
                    slice[idx.0 as usize] = Arc::from(boxed);
                }
            }
        }

        // 3. Insert node and promote to active tip if height >= active_block_number (or reorg).
        self.node_seq = self.node_seq.saturating_add(1);
        self.nodes.insert(
            key,
            VenueProposalNode {
                key,
                parent: parent_key,
                block_number: head.block_number,
                block_hash: head.block_hash,
                pools: Arc::clone(&next_pools),
                seq: self.node_seq,
            },
        );
        let activate = head.block_number >= self.active_block_number || self.active_key.is_none();
        if activate {
            self.active_key = Some(key);
            self.active_block_number = head.block_number;
            self.active_pools = next_pools;
            self.bump_and_publish();

            if check_hooks {
                // 1. Fire per-event (`EventEmitted` / `Custom`) hooks for every individual log/storage cause.
                let mut last_cause_by_pool: HashMap<PoolIdx, TriggerCause> = HashMap::new();
                for (idx, cause) in hook_events {
                    last_cause_by_pool.insert(idx, cause);
                    let prev_ref = prev_active.get(idx.0 as usize).map(|p| p.as_ref());
                    let cur_ref = self.active_pools[idx.0 as usize].as_ref();
                    let transition = PoolTransition {
                        pool_idx: idx,
                        pool_key: self.metas[idx.0 as usize].key,
                        block_number: head.block_number,
                        proposal_key: Some(key),
                        cause,
                        prev: prev_ref,
                        current: cur_ref,
                        overrides: &self.overrides,
                    };
                    self.hooks.evaluate_cause(&transition);
                }
                // 2. Fire state/rate/delta/capacity hooks ONCE per mutated pool for this block.
                for &idx in &outcome.updated_pools {
                    let Some(&cause) = last_cause_by_pool.get(&idx) else {
                        continue;
                    };
                    let prev_ref = prev_active.get(idx.0 as usize).map(|p| p.as_ref());
                    let cur_ref = self.active_pools[idx.0 as usize].as_ref();
                    let transition = PoolTransition {
                        pool_idx: idx,
                        pool_key: self.metas[idx.0 as usize].key,
                        block_number: head.block_number,
                        proposal_key: Some(key),
                        cause,
                        prev: prev_ref,
                        current: cur_ref,
                        overrides: &self.overrides,
                    };
                    self.hooks.evaluate_state(&transition);
                }
            }
        }
        self.prune_excess_nodes();
        outcome
    }

    /// Applies a single EVM storage slot write (either immediately on an existing proposal /
    /// active tip, or buffered for an unseen speculative `proposal_id`).
    pub fn apply_storage_update(
        &mut self,
        block_number: u64,
        proposal_id: Option<[u8; 32]>,
        update: StorageUpdate,
    ) -> VenueBlockApplyOutcome {
        if !self.addr_to_pools.contains_key(&update.address) {
            return VenueBlockApplyOutcome::default();
        }
        let target_key = proposal_id
            .filter(|id| *id != [0u8; 32])
            .map(ProposalKey);

        if let Some(pk) = target_key {
            if self.rejected_keys.contains(&pk) {
                return VenueBlockApplyOutcome::default();
            }
            if !self.nodes.contains_key(&pk) {
                if self.buffered_storage.len() >= self.cfg.max_buffered_proposals
                    && !self.buffered_storage.contains_key(&pk)
                    && let Some(oldest) = self.buffered_storage.keys().next().copied()
                {
                    self.buffered_storage.remove(&oldest);
                }
                let buf = self.buffered_storage.entry(pk).or_default();
                if buf.len() < self.cfg.max_buffered_storage_per_proposal {
                    buf.push((block_number, update));
                }
                return VenueBlockApplyOutcome::default();
            }
        }

        let is_active = target_key.is_none() || target_key == self.active_key;
        let prev_active = Arc::clone(&self.active_pools);
        let mut pools = if let Some(pk) = target_key
            && let Some(node) = self.nodes.get(&pk)
        {
            Arc::clone(&node.pools)
        } else {
            Arc::clone(&self.active_pools)
        };
        let block_ctx = BlockContext {
            block_number,
            proposal_key: target_key.or(self.active_key),
            timestamp: 0,
            base_fee_wei: 0,
        };
        let mut outcome = VenueBlockApplyOutcome {
            proposal_key: block_ctx.proposal_key,
            updated_pools: Vec::new(),
            rpc_refresh_needed: Vec::new(),
        };
        let mut mutated_set = HashSet::new();
        let mut hook_events = Vec::new();
        let check_hooks = is_active && !self.hooks.is_empty();

        self.apply_storage_to_vec(
            &mut pools,
            &update,
            &block_ctx,
            &mut mutated_set,
            &mut outcome,
            check_hooks.then_some(&mut hook_events),
        );

        if outcome.updated_pools.is_empty() {
            return outcome;
        }
        if let Some(pk) = target_key
            && let Some(node) = self.nodes.get_mut(&pk)
        {
            node.pools = Arc::clone(&pools);
        }
        if is_active {
            self.active_pools = pools;
            self.bump_and_publish();
            for (idx, cause) in hook_events {
                let transition = PoolTransition {
                    pool_idx: idx,
                    pool_key: self.metas[idx.0 as usize].key,
                    block_number,
                    proposal_key: block_ctx.proposal_key,
                    cause,
                    prev: prev_active.get(idx.0 as usize).map(|p| p.as_ref()),
                    current: self.active_pools[idx.0 as usize].as_ref(),
                    overrides: &self.overrides,
                };
                self.hooks.evaluate_cause(&transition);
                self.hooks.evaluate_state(&transition);
            }
        }
        outcome
    }

    /// Applies an `eth_call` RPC polling response batch to a pool.
    ///
    /// Ignores responses tied to an already-rejected proposal or stale blocks older than the
    /// pool's last applied block unless the pool is not yet ready or explicitly flagged for refresh.
    pub fn apply_rpc_responses(
        &mut self,
        pool_key: PoolKey,
        block: &BlockContext,
        responses: &[(u32, Vec<u8>)],
        now_ms: u64,
    ) -> Result<bool> {
        if let Some(pk) = block.proposal_key
            && self.rejected_keys.contains(&pk)
        {
            return Ok(false);
        }
        let idx = self
            .index_of(pool_key)
            .ok_or_else(|| anyhow!("unknown pool key {pool_key:?}"))?;
        let prev_pool = Arc::clone(&self.active_pools[idx.0 as usize]);
        let needs_refresh = self.poll_states[idx.0 as usize].needs_refresh;
        if prev_pool.is_ready() && !needs_refresh && block.block_number < prev_pool.last_updated_block()
        {
            return Ok(false);
        }

        let mut cloned = prev_pool.clone_box();
        let changed = cloned.apply_rpc_responses(responses, block)?;
        let ps = &mut self.poll_states[idx.0 as usize];
        ps.last_polled_block = block.block_number;
        ps.last_polled_ms = now_ms;
        ps.needs_refresh = !cloned.is_ready();

        if !changed {
            return Ok(false);
        }
        let updated: Arc<dyn VenuePool> = Arc::from(cloned);
        Arc::make_mut(&mut self.active_pools)[idx.0 as usize] = Arc::clone(&updated);
        if let Some(active_k) = self.active_key
            && let Some(node) = self.nodes.get_mut(&active_k)
        {
            Arc::make_mut(&mut node.pools)[idx.0 as usize] = Arc::clone(&updated);
        }
        self.bump_and_publish();

        if self.hooks.has_hooks_for(idx) {
            let transition = PoolTransition {
                pool_idx: idx,
                pool_key,
                block_number: block.block_number,
                proposal_key: block.proposal_key.or(self.active_key),
                cause: TriggerCause::RpcSnapshot,
                prev: Some(prev_pool.as_ref()),
                current: updated.as_ref(),
                overrides: &self.overrides,
            };
            self.hooks.evaluate_state(&transition);
        }
        Ok(true)
    }

    /// Prunes a rejected speculative proposal (and all its descendants) in O(1), rolling back
    /// active pool state atomically to the nearest surviving ancestor if the active branch was
    /// affected while leaving valid sibling branches untouched.
    pub fn reject_proposal(&mut self, key: ProposalKey) -> VenueRollbackOutcome {
        self.rejected_keys.insert(key);
        self.buffered_storage.remove(&key);
        if self.rejected_keys.len() > self.cfg.max_proposals.saturating_mul(8).max(64) {
            self.rejected_keys.clear();
            self.rejected_keys.insert(key);
        }

        if !self.nodes.contains_key(&key) {
            return VenueRollbackOutcome::InactivePruned { pruned_count: 0 };
        }
        let surviving_parent = self.nodes.get(&key).and_then(|n| n.parent);

        // Collect `key` and every descendant pointing back to `key`.
        let mut to_prune = HashSet::new();
        to_prune.insert(key);
        loop {
            let mut added = false;
            for (&k, node) in &self.nodes {
                if !to_prune.contains(&k)
                    && node.parent.is_some_and(|p| to_prune.contains(&p))
                {
                    to_prune.insert(k);
                    added = true;
                }
            }
            if !added {
                break;
            }
        }

        let active_affected = self.active_key.is_some_and(|ak| to_prune.contains(&ak));
        let prev_active = Arc::clone(&self.active_pools);
        let pruned_count = to_prune.len();
        for k in &to_prune {
            self.nodes.remove(k);
            self.buffered_storage.remove(k);
        }

        if !active_affected {
            return VenueRollbackOutcome::InactivePruned { pruned_count };
        }

        if let Some(parent_k) = surviving_parent
            && let Some(parent_node) = self.nodes.get(&parent_k).cloned()
        {
            self.active_key = Some(parent_node.key);
            self.active_block_number = parent_node.block_number;
            self.active_pools = Arc::clone(&parent_node.pools);
            self.bump_and_publish();
            self.fire_branch_change_hooks(&prev_active, TriggerCause::Rollback);
            return VenueRollbackOutcome::RolledBack {
                pruned_count,
                new_tip: parent_node.key,
                new_block_number: parent_node.block_number,
            };
        }

        self.active_key = None;
        VenueRollbackOutcome::NoSurvivingAncestor { pruned_count }
    }

    /// Promotes a finalized proposal, switching active tip if it lay on a conflicting branch and
    /// pruning obsolete forks below the finalized height.
    pub fn finalize_proposal(
        &mut self,
        key: ProposalKey,
        block_number: u64,
    ) -> VenueFinalizationOutcome {
        if block_number > self.finalized_block {
            self.finalized_block = block_number;
        }
        let Some(fin_node) = self.nodes.get(&key).cloned() else {
            // Prune strictly older nodes below finalized height except active tip.
            let active = self.active_key;
            self.nodes
                .retain(|&k, n| Some(k) == active || n.block_number >= self.finalized_block);
            return VenueFinalizationOutcome::Unchanged;
        };

        let active_descends = self.active_key.is_some_and(|ak| self.is_descendant(ak, key));
        let outcome = if active_descends {
            VenueFinalizationOutcome::Unchanged
        } else {
            let prev_active = Arc::clone(&self.active_pools);
            self.active_key = Some(fin_node.key);
            self.active_block_number = fin_node.block_number;
            self.active_pools = Arc::clone(&fin_node.pools);
            self.bump_and_publish();
            self.fire_branch_change_hooks(&prev_active, TriggerCause::BranchSwitch);
            VenueFinalizationOutcome::SwitchedBranch {
                new_tip: fin_node.key,
                new_block_number: fin_node.block_number,
            }
        };

        // Keep finalized node and its descendants; prune conflicting forks at or below finalized height.
        let keep: HashSet<ProposalKey> = self
            .nodes
            .keys()
            .copied()
            .filter(|&k| self.is_descendant(k, key))
            .collect();
        self.nodes.retain(|k, _| keep.contains(k));
        if let Some(fin) = self.nodes.get_mut(&key) {
            fin.parent = None;
        }
        outcome
    }

    /// Returns all pools that currently require an `eth_call` poll (either due to `NeedsRpcRefresh`
    /// / uninitialized state, or because their configured [`UpdateMode`] interval elapsed).
    pub fn pools_due_for_rpc_poll(&self, current_block: u64, now_ms: u64) -> Vec<PoolPollRequest> {
        let mut out = Vec::new();
        for (i, meta) in self.metas.iter().enumerate() {
            let ps = self.poll_states[i];
            let pool = &self.active_pools[i];
            let due = if ps.needs_refresh || !pool.is_ready() {
                // Respect a tiny min_interval guard only if already polled recently.
                ps.last_polled_ms == 0 || now_ms.saturating_sub(ps.last_polled_ms) >= 150
            } else {
                match meta.update_mode {
                    UpdateMode::EventsOnly => false,
                    UpdateMode::RpcPoll {
                        interval_blocks,
                        min_interval_ms,
                    } => {
                        let block_ok = interval_blocks == 0
                            || current_block.saturating_sub(ps.last_polled_block)
                                >= interval_blocks;
                        let time_ok = min_interval_ms == 0
                            || now_ms.saturating_sub(ps.last_polled_ms) >= min_interval_ms;
                        (interval_blocks > 0 || min_interval_ms > 0) && block_ok && time_ok
                    }
                    UpdateMode::Hybrid {
                        reconcile_every_blocks,
                        min_interval_ms,
                    } => {
                        reconcile_every_blocks > 0
                            && current_block.saturating_sub(ps.last_polled_block)
                                >= reconcile_every_blocks
                            && now_ms.saturating_sub(ps.last_polled_ms) >= min_interval_ms
                    }
                }
            };
            if !due {
                continue;
            }
            let calls = pool.rpc_poll_specs();
            if !calls.is_empty() {
                out.push(PoolPollRequest {
                    pool_idx: PoolIdx(i as u32),
                    pool_key: meta.key,
                    calls,
                });
            }
        }
        out
    }

    /// Marks a pool as needing an RPC refresh on the next poll tick.
    pub fn mark_needs_rpc_refresh(&mut self, key: PoolKey) {
        if let Some(idx) = self.index_of(key)
            && let Some(ps) = self.poll_states.get_mut(idx.0 as usize)
        {
            ps.needs_refresh = true;
        }
    }

    /// Marks every registered pool as needing an RPC refresh on the next poll tick (pools without
    /// `rpc_poll_specs()` remain unaffected).
    pub fn mark_all_needs_rpc_refresh(&mut self) {
        for ps in &mut self.poll_states {
            ps.needs_refresh = true;
        }
    }

    // ── Internal Helpers ─────────────────────────────────────────────────────────────────────────

    fn apply_storage_to_vec(
        &mut self,
        pools: &mut Arc<Vec<Arc<dyn VenuePool>>>,
        update: &StorageUpdate,
        block: &BlockContext,
        mutated_set: &mut HashSet<PoolIdx>,
        outcome: &mut VenueBlockApplyOutcome,
        mut hook_events: Option<&mut Vec<(PoolIdx, TriggerCause)>>,
    ) {
        let Some(candidates) = self.addr_to_pools.get(&update.address) else {
            return;
        };
        for &idx in candidates {
            let mut cloned = pools[idx.0 as usize].clone_box();
            match cloned.apply_storage_update(update, block) {
                VenueDeltaOutcome::Ignored => {}
                VenueDeltaOutcome::Updated { .. } => {
                    Arc::make_mut(pools)[idx.0 as usize] = Arc::from(cloned);
                    if mutated_set.insert(idx) {
                        outcome.updated_pools.push(idx);
                    }
                    if let Some(ev) = hook_events.as_deref_mut()
                        && self.hooks.has_hooks_for(idx)
                    {
                        ev.push((idx, TriggerCause::StorageWrite { slot: update.slot }));
                    }
                }
                VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                    if let Some(ps) = self.poll_states.get_mut(idx.0 as usize) {
                        ps.needs_refresh = true;
                    }
                    outcome.rpc_refresh_needed.push((idx, reason));
                }
            }
        }
    }

    fn resolve_parent_key(&self, head: &ChainBlockHead) -> Option<ProposalKey> {
        if let Some(ph) = head.parent_hash
            && ph != [0u8; 32]
        {
            let pk = ProposalKey(ph);
            if self.nodes.contains_key(&pk) {
                return Some(pk);
            }
            // Also match by `block_hash` when nodes are keyed by consensus `proposal_id`.
            if let Some(found) = self
                .nodes
                .values()
                .filter(|n| n.block_hash == ph && n.block_number < head.block_number)
                .max_by_key(|n| n.seq)
            {
                return Some(found.key);
            }
        }
        // Check if active tip is strictly older (normal chain extension).
        if let Some(ak) = self.active_key
            && let Some(an) = self.nodes.get(&ak)
        {
            if an.block_number < head.block_number {
                return Some(ak);
            }
            // Competing sibling at same height: inherit active tip's parent!
            if an.block_number == head.block_number {
                return an.parent;
            }
        }
        // Fallback: highest cached node strictly below `head.block_number`.
        self.nodes
            .values()
            .filter(|n| n.block_number < head.block_number)
            .max_by_key(|n| (n.block_number, n.seq))
            .map(|n| n.key)
    }

    fn is_descendant(&self, mut cursor: ProposalKey, ancestor: ProposalKey) -> bool {
        let mut hops = 0usize;
        while hops <= self.nodes.len() {
            if cursor == ancestor {
                return true;
            }
            let Some(node) = self.nodes.get(&cursor) else {
                return false;
            };
            let Some(p) = node.parent else {
                return false;
            };
            cursor = p;
            hops += 1;
        }
        false
    }

    fn prune_excess_nodes(&mut self) {
        let cap = self.cfg.max_proposals.max(2);
        while self.nodes.len() > cap {
            let active = self.active_key;
            let victim = self
                .nodes
                .values()
                .filter(|n| Some(n.key) != active)
                .min_by_key(|n| (n.block_number, n.seq))
                .map(|n| n.key);
            let Some(vk) = victim else {
                break;
            };
            self.nodes.remove(&vk);
        }
    }

    fn fire_branch_change_hooks(
        &mut self,
        prev_pools: &Arc<Vec<Arc<dyn VenuePool>>>,
        cause: TriggerCause,
    ) {
        if self.hooks.is_empty() {
            return;
        }
        for i in 0..self.active_pools.len() {
            let idx = PoolIdx(i as u32);
            if !self.hooks.has_hooks_for(idx) {
                continue;
            }
            let prev = &prev_pools[i];
            let cur = &self.active_pools[i];
            // Pointer equality fast-path: if pool shared the exact same Arc across the fork, it
            // did not change at all!
            if Arc::ptr_eq(prev, cur) {
                continue;
            }
            let transition = PoolTransition {
                pool_idx: idx,
                pool_key: self.metas[i].key,
                block_number: self.active_block_number,
                proposal_key: self.active_key,
                cause,
                prev: Some(prev.as_ref()),
                current: cur.as_ref(),
                overrides: &self.overrides,
            };
            self.hooks.evaluate_state(&transition);
        }
    }

    fn bump_and_publish(&mut self) {
        self.generation = self.generation.saturating_add(1);
        if let Some(bus) = &self.snapshot_bus {
            let snap = Arc::new(self.snapshot());
            let mut guard = bus
                .latest
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            *guard = snap;
            bus.generation.store(self.generation, Ordering::Release);
        }
    }
}
