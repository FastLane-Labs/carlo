//! Deterministic, Copy-on-Write, fork-safe [`VenueStore`] and concurrent [`VenueSnapshotReader`].
//!
//! Architecture:
//! - Pools are stored in a dense `Vec<Arc<dyn VenuePool>>` indexed by [`PoolIdx`] for O(1) lookups.
//! - Every speculative consensus proposal holds an `Arc<Vec<Arc<dyn VenuePool>>>` overlay. Applying
//!   a block clones ONLY the pools that actually receive a matching log or storage update (CoW);
//!   untouched pools share their `Arc` with the parent proposal with zero deep copies.
//! - Rejecting a proposal or switching branches restores cached ancestor snapshots via an O(1)
//!   `Arc` swap without RPC calls, with bounded proposal retention (`max_proposals`).
//! - Background threads / async workers can read coherent, immutable [`VenueBranchSnapshot`]s via
//!   [`VenueSnapshotReader`] (lock-free atomic generation check + wait-free `ArcSwap` load;
//!   zero locks held during publication, snapshot loading, quoting, or curve calculations).

use crate::hooks::{
    HookConfig, HookId, HookRegistry, PoolTransition, TriggerCause, VenueTriggerEvent,
};
use crate::overrides::{OverridePipeline, QuoteModifier, QuoteOverrideRule};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolIdx, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, StorageUpdate, UpdateMode, VenueDeltaOutcome, VenuePool, VenueQuote,
};
use anyhow::{Result, anyhow, bail};
use arc_swap::ArcSwap;
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::compute::ComputePool;
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::taker::MooseLaneDepth;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

type PairPoolIndex = HashMap<([u8; 20], [u8; 20]), Vec<PoolIdx>>;

/// Tagged `(call_tag, return_data)` RPC responses bundled for a single pool in a batch update.
pub type VenueRpcPoolUpdate = (PoolKey, Vec<(u32, Vec<u8>)>);

type RpcHookCommit = (PoolIdx, PoolKey, Arc<dyn VenuePool>, Arc<dyn VenuePool>);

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
    pub block_timestamp: u64,
    pub generation: u64,
    pools: Arc<Vec<Arc<dyn VenuePool>>>,
    stale_flags: Arc<Vec<bool>>,
    retired: Arc<Vec<bool>>,
    key_to_idx: Arc<HashMap<PoolKey, PoolIdx>>,
    pair_to_pools: Arc<PairPoolIndex>,
    overrides: Arc<OverridePipeline>,
}

impl VenueBranchSnapshot {
    #[inline]
    pub fn len(&self) -> usize {
        self.key_to_idx.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.key_to_idx.is_empty()
    }

    #[inline]
    pub fn index_of(&self, key: PoolKey) -> Option<PoolIdx> {
        self.key_to_idx.get(&key).copied()
    }

    #[inline]
    pub fn is_pool_stale(&self, idx: PoolIdx) -> bool {
        let i = idx.0 as usize;
        self.retired.get(i).copied().unwrap_or(false)
            || self.stale_flags.get(i).copied().unwrap_or(true)
    }

    /// Iterates `(PoolIdx, PoolKey)` for every active (non-unregistered) pool in this snapshot
    /// that is currently stale or not yet ready (zero allocations).
    pub fn stale_pools(&self) -> impl Iterator<Item = (PoolIdx, PoolKey)> + '_ {
        self.pools.iter().enumerate().filter_map(|(i, p)| {
            if self.retired.get(i).copied().unwrap_or(false) {
                return None;
            }
            let idx = PoolIdx(i as u32);
            (self.is_pool_stale(idx) || !p.is_ready()).then(|| (idx, p.metadata().key))
        })
    }

    /// Iterates `(PoolIdx, PoolKey)` for every active stale/unready pool in this snapshot that
    /// cannot self-recover via `VenueRpcPoller` (`!pool.supports_authoritative_rpc_recovery()`) and
    /// therefore requires an out-of-band [`VenueStore::update_pool_snapshot`] (zero allocations).
    pub fn pools_needing_snapshot_recovery(&self) -> impl Iterator<Item = (PoolIdx, PoolKey)> + '_ {
        self.pools.iter().enumerate().filter_map(|(i, p)| {
            if self.retired.get(i).copied().unwrap_or(false) {
                return None;
            }
            let idx = PoolIdx(i as u32);
            ((self.is_pool_stale(idx) || !p.is_ready()) && !p.supports_authoritative_rpc_recovery())
                .then(|| (idx, p.metadata().key))
        })
    }

    #[inline]
    pub fn get_by_idx(&self, idx: PoolIdx) -> Option<&dyn VenuePool> {
        let i = idx.0 as usize;
        if self.retired.get(i).copied().unwrap_or(false) {
            return None;
        }
        self.pools.get(i).map(|p| p.as_ref())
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
        eval_quote_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            &self.overrides,
            req,
        )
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
        eval_curve_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            &self.overrides,
            token_in,
            token_out,
            ctx,
        )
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
        eval_capacity_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            &self.overrides,
            token_in,
            token_out,
            ctx,
        )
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

    #[inline]
    fn pair_view(&self) -> PairQueryView<'_> {
        PairQueryView {
            pools: &self.pools,
            stale_flags: &self.stale_flags,
            pair_to_pools: &self.pair_to_pools,
            overrides: &self.overrides,
            active_clock: (self.block_number, self.block_timestamp),
        }
    }

    /// Evaluates every ready, non-stale pool supporting `(token_in -> token_out)` and returns the
    /// highest output quote.
    pub fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        self.pair_view()
            .best_quote_for_pair(token_in, token_out, amount_in_raw, ctx)
    }

    /// Parallel variant of [`Self::best_quote_for_pair`] using `pool` (zero sorting overhead).
    pub fn best_quote_for_pair_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Option<RankedVenueQuote> {
        self.pair_view()
            .best_quote_for_pair_with_pool(token_in, token_out, amount_in_raw, ctx, pool)
    }

    /// Populates `out` with all ready, non-stale `(PoolKey, PoolCurve)` entries for
    /// `(token_in -> token_out)` sorted by descending spot rate `r0`.
    ///
    /// Clears `out` on entry (including when the result is empty), retains caller capacity, and
    /// grows only when needed.
    pub fn curves_for_pair_into(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.pair_view()
            .curves_for_pair_into(token_in, token_out, ctx, out);
    }

    /// Evaluates all ready, non-stale `(PoolKey, PoolCurve)` entries for `(token_in -> token_out)`
    /// in parallel across `pool` without sorting (avoids unnecessary sorting when callers only
    /// scan or aggregate curves).
    pub fn curves_for_pair_unordered_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.pair_view().curves_for_pair_unordered_into_with_pool(
            token_in, token_out, ctx, pool, &mut out,
        );
        out
    }

    /// Evaluates `best_quote_for_pair` across multiple `(token_in, token_out, amount_in_raw)`
    /// requests in parallel via `pool`.
    pub fn best_quotes_for_pairs_par(
        &self,
        requests: &[([u8; 20], [u8; 20], u128)],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<Option<RankedVenueQuote>> {
        let pv = self.pair_view();
        pool.par_map(requests, |&(ti, to, amt)| {
            pv.best_quote_for_pair(ti, to, amt, ctx)
        })
    }

    /// Evaluates unordered pool curves across multiple `(token_in, token_out)` pairs in parallel
    /// via `pool` (no cross-pool sorting).
    pub fn curves_for_pairs_par(
        &self,
        pairs: &[([u8; 20], [u8; 20])],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<Vec<(PoolKey, PoolCurve)>> {
        let pv = self.pair_view();
        pool.par_map(pairs, |&(ti, to)| {
            let mut out = Vec::new();
            pv.curves_for_pair_unordered_into_with_pool(ti, to, ctx, &ComputePool::inline(), &mut out);
            out
        })
    }

    /// Returns all ready, non-stale `(PoolKey, PoolCurve)` entries for `(token_in -> token_out)`
    /// sorted by descending spot rate `r0`.
    pub fn curves_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.curves_for_pair_into(token_in, token_out, ctx, &mut out);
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
        self.pair_view()
            .moose_lanes_for_pair(token_in, token_out, ctx, exclude_address)
    }
}

/// Reason a checked proposal-scoped venue view ([`VenueStore::proposal_view`]) is unavailable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProposalViewUnavailable {
    /// Proposal was explicitly rejected.
    Rejected,
    /// Mid-block transaction stream for this proposal regressed to an older `tx_index`;
    /// speculative preview is invalidated fail-closed until authoritative `BlockEnd` recovery.
    OutOfOrderTxIndex,
    /// Proposal has neither a completed block node nor an active mid-block anchor/overlay.
    UnknownProposal,
    /// Proposal's required parent could not be resolved safely (block gap or evicted parent).
    UnknownParent,
}

impl std::fmt::Display for ProposalViewUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Rejected => f.write_str("proposal was rejected"),
            Self::OutOfOrderTxIndex => {
                f.write_str("mid-block venue view invalidated by out-of-order tx_index regression")
            }
            Self::UnknownProposal => f.write_str("unknown proposal"),
            Self::UnknownParent => f.write_str("proposal parent cannot be resolved safely"),
        }
    }
}

impl std::error::Error for ProposalViewUnavailable {}

/// Zero-allocation borrowed query view over [`VenueStore`]'s active completed-block branch, a
/// specific cached proposal, or an in-progress mid-block proposal ([`VenueStore::mid_block_view`] /
/// [`VenueStore::proposal_view`]).
///
/// Shares the exact same quoting, curve, capacity, and Moose-lane evaluation path as
/// [`VenueStore`] and [`VenueBranchSnapshot`] without cloning any `Arc` handles.
#[derive(Clone, Copy)]
pub struct VenueQueryView<'a> {
    proposal_key: Option<ProposalKey>,
    parent_proposal_key: Option<ProposalKey>,
    block_number: u64,
    proposal_block_number: Option<u64>,
    base_block_number: u64,
    block_timestamp: u64,
    last_tx_index: Option<u32>,
    is_mid_block: bool,
    has_mid_block_writes: bool,
    pools: &'a [Arc<dyn VenuePool>],
    stale_flags: &'a [bool],
    retired: &'a [bool],
    key_to_idx: &'a HashMap<PoolKey, PoolIdx>,
    pair_to_pools: &'a PairPoolIndex,
    overrides: &'a OverridePipeline,
}

impl<'a> VenueQueryView<'a> {
    #[inline]
    pub fn proposal_key(&self) -> Option<ProposalKey> {
        self.proposal_key
    }

    /// Parent proposal key from which this proposal's state descends, when known.
    #[inline]
    pub fn parent_proposal_key(&self) -> Option<ProposalKey> {
        self.parent_proposal_key
    }

    #[inline]
    pub fn block_number(&self) -> u64 {
        self.block_number
    }

    /// Block height of the viewed proposal itself, independent of any individual pool's
    /// [`VenuePool::last_updated_block`] and independent of [`Self::base_block_number`].
    #[inline]
    pub fn proposal_block_number(&self) -> Option<u64> {
        self.proposal_block_number
    }

    /// Completed-block height of the underlying base branch state (for an in-progress proposal
    /// before its first watched write, this is the recorded parent's completed block height while
    /// [`Self::proposal_block_number`] reports the in-progress proposal height).
    #[inline]
    pub fn base_block_number(&self) -> u64 {
        self.base_block_number
    }

    #[inline]
    pub fn block_timestamp(&self) -> u64 {
        self.block_timestamp
    }

    /// Highest transaction index observed for this mid-block proposal (`None` for completed-block
    /// views or when no indexed transactions have arrived yet).
    #[inline]
    pub fn last_tx_index(&self) -> Option<u32> {
        self.last_tx_index
    }

    /// Returns `true` when this view represents an in-progress speculative proposal (either a
    /// materialized mid-block overlay or its resolved parent before the first watched write).
    #[inline]
    pub fn is_mid_block(&self) -> bool {
        self.is_mid_block
    }

    /// Returns `true` iff this view is backed by a materialized mid-block CoW overlay that has
    /// applied at least one matching pool log; `false` when borrowing a completed node or a
    /// proposal's recorded parent before the first watched write.
    #[inline]
    pub fn has_mid_block_writes(&self) -> bool {
        self.has_mid_block_writes
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.key_to_idx.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.key_to_idx.is_empty()
    }

    #[inline]
    pub fn index_of(&self, key: PoolKey) -> Option<PoolIdx> {
        self.key_to_idx.get(&key).copied()
    }

    #[inline]
    pub fn is_pool_stale(&self, idx: PoolIdx) -> bool {
        let i = idx.0 as usize;
        self.retired.get(i).copied().unwrap_or(false)
            || self.stale_flags.get(i).copied().unwrap_or(true)
    }

    #[inline]
    pub fn get_by_idx(&self, idx: PoolIdx) -> Option<&'a dyn VenuePool> {
        let i = idx.0 as usize;
        if self.retired.get(i).copied().unwrap_or(false) {
            return None;
        }
        self.pools.get(i).map(|p| p.as_ref())
    }

    #[inline]
    pub fn get(&self, key: PoolKey) -> Option<&'a dyn VenuePool> {
        self.index_of(key).and_then(|idx| self.get_by_idx(idx))
    }

    #[inline]
    pub fn get_as<T: 'static>(&self, key: PoolKey) -> Option<&'a T> {
        self.get(key)?.as_any().downcast_ref::<T>()
    }

    #[inline]
    pub fn pools_for_pair(&self, token_in: [u8; 20], token_out: [u8; 20]) -> &'a [PoolIdx] {
        self.pair_to_pools
            .get(&(token_in, token_out))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    pub fn quote_idx(&self, idx: PoolIdx, req: &QuoteRequest) -> Result<VenueQuote> {
        let pool = self
            .get_by_idx(idx)
            .ok_or_else(|| anyhow!("unknown pool idx {}", idx.0))?;
        eval_quote_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            self.overrides,
            req,
        )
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
        eval_curve_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            self.overrides,
            token_in,
            token_out,
            ctx,
        )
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
        eval_capacity_on(
            pool,
            self.is_pool_stale(idx),
            (self.block_number, self.block_timestamp),
            self.overrides,
            token_in,
            token_out,
            ctx,
        )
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

    #[inline]
    fn pair_view(&self) -> PairQueryView<'a> {
        PairQueryView {
            pools: self.pools,
            stale_flags: self.stale_flags,
            pair_to_pools: self.pair_to_pools,
            overrides: self.overrides,
            active_clock: (self.block_number, self.block_timestamp),
        }
    }

    pub fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        self.pair_view()
            .best_quote_for_pair(token_in, token_out, amount_in_raw, ctx)
    }

    pub fn curves_for_pair_into(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.pair_view()
            .curves_for_pair_into(token_in, token_out, ctx, out);
    }

    pub fn curves_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.curves_for_pair_into(token_in, token_out, ctx, &mut out);
        out
    }

    pub fn moose_lanes_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
    ) -> Vec<MooseLaneDepth> {
        self.pair_view()
            .moose_lanes_for_pair(token_in, token_out, ctx, exclude_address)
    }

    /// Parallel variant of [`Self::best_quote_for_pair`] using `pool` (zero sorting overhead).
    pub fn best_quote_for_pair_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Option<RankedVenueQuote> {
        self.pair_view()
            .best_quote_for_pair_with_pool(token_in, token_out, amount_in_raw, ctx, pool)
    }

    /// Evaluates all ready, non-stale `(PoolKey, PoolCurve)` entries for `(token_in -> token_out)`
    /// in parallel across `pool` without sorting.
    pub fn curves_for_pair_unordered_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.pair_view().curves_for_pair_unordered_into_with_pool(
            token_in, token_out, ctx, pool, &mut out,
        );
        out
    }

    /// Evaluates `best_quote_for_pair` across multiple `(token_in, token_out, amount_in_raw)`
    /// requests in parallel via `pool`.
    pub fn best_quotes_for_pairs_par(
        &self,
        requests: &[([u8; 20], [u8; 20], u128)],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<Option<RankedVenueQuote>> {
        let pv = self.pair_view();
        pool.par_map(requests, |&(ti, to, amt)| {
            pv.best_quote_for_pair(ti, to, amt, ctx)
        })
    }

    /// Evaluates unordered pool curves across multiple `(token_in, token_out)` pairs in parallel
    /// via `pool` (no cross-pool sorting).
    pub fn curves_for_pairs_par(
        &self,
        pairs: &[([u8; 20], [u8; 20])],
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Vec<Vec<(PoolKey, PoolCurve)>> {
        let pv = self.pair_view();
        pool.par_map(pairs, |&(ti, to)| {
            let mut out = Vec::new();
            pv.curves_for_pair_unordered_into_with_pool(ti, to, ctx, &ComputePool::inline(), &mut out);
            out
        })
    }
}

struct SnapshotBus {
    generation: AtomicU64,
    latest: ArcSwap<VenueBranchSnapshot>,
}

/// Concurrent snapshot reader cloned to background workers, RPC pollers, signal threads, or
/// telemetry tasks.
///
/// Both generation checks (`generation()` / `load_if_changed()`) and snapshot loads (`load()`) are
/// completely lock-free (`ArcSwap`), holding zero locks during publication, snapshot retrieval,
/// quoting, curve calculation, or capacity evaluation.
#[derive(Clone)]
pub struct VenueSnapshotReader {
    bus: Arc<SnapshotBus>,
}

impl VenueSnapshotReader {
    /// Current monotonic snapshot generation (single atomic load — zero lock!).
    #[inline]
    pub fn generation(&self) -> u64 {
        self.bus.generation.load(Ordering::Acquire)
    }

    /// Loads the latest coherent [`VenueBranchSnapshot`] across all pools (wait-free `ArcSwap`,
    /// zero locks; callers never block or contend with Core's publisher thread).
    #[inline]
    pub fn load(&self) -> Arc<VenueBranchSnapshot> {
        self.bus.latest.load_full()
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
    /// `true` iff `parent` is a verified contiguous predecessor (not an unlinked post-gap fallback).
    linked_to_parent: bool,
    block_number: u64,
    block_hash: [u8; 32],
    block_timestamp: u64,
    logs_applied: bool,
    pools: Arc<Vec<Arc<dyn VenuePool>>>,
    stale_flags: Arc<Vec<bool>>,
    seq: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct PollState {
    last_polled_block: u64,
    last_polled_ms: u64,
    needs_refresh: bool,
    /// Active block height & proposal key at the moment this slot was registered.
    /// Ancestor snapshots strictly predating registration cannot prove untouched lineage across
    /// intervening blocks that were applied before this pool existed in the store.
    registered_at_block: u64,
    registered_at_proposal: Option<ProposalKey>,
}

/// Poll request emitted for one pool requiring an `eth_call` refresh.
#[derive(Clone, Debug)]
pub struct PoolPollRequest {
    pub pool_idx: PoolIdx,
    pub pool_key: PoolKey,
    pub calls: Vec<RpcCallSpec>,
}

#[derive(Clone, Copy, Debug)]
struct ProposalTxAnchor {
    block_number: u64,
    parent_key: Option<ProposalKey>,
    gap_detected: bool,
    block_timestamp: u64,
    base_fee_wei: u128,
    last_tx_index: Option<u32>,
    invalidated: bool,
    seq: u64,
}

#[derive(Clone)]
struct ProposalTxOverlay {
    parent: Option<ProposalKey>,
    parent_unresolved: bool,
    base_block_number: u64,
    block_number: u64,
    block_timestamp: u64,
    base_fee_wei: u128,
    last_tx_index: Option<u32>,
    invalidated: bool,
    pools: Arc<Vec<Arc<dyn VenuePool>>>,
    stale_flags: Arc<Vec<bool>>,
    seq: u64,
}

/// Bounded FIFO set of proposal keys whose speculative mid-block state was invalidated or evicted
/// with partial writes. Empty on the normal hot path (single predictable `is_empty()` branch).
#[derive(Default)]
struct BoundedProposalSet {
    keys: HashSet<ProposalKey>,
    order: VecDeque<ProposalKey>,
}

impl BoundedProposalSet {
    #[inline]
    fn contains(&self, key: &ProposalKey) -> bool {
        !self.keys.is_empty() && self.keys.contains(key)
    }

    fn insert(&mut self, key: ProposalKey, cap: usize) {
        let limit = cap.max(32);
        if self.keys.insert(key) {
            self.order.push_back(key);
            while self.order.len() > limit {
                if let Some(old) = self.order.pop_front() {
                    self.keys.remove(&old);
                }
            }
        }
    }

    fn remove(&mut self, key: &ProposalKey) -> bool {
        if self.keys.remove(key) {
            if let Some(pos) = self.order.iter().position(|k| k == key) {
                self.order.remove(pos);
            }
            true
        } else {
            false
        }
    }

    fn clear(&mut self) {
        self.keys.clear();
        self.order.clear();
    }
}

/// Deterministic, single-owner, Copy-on-Write reorg-proof venue state store.
///
/// Designed to live either inside `EngineCore`'s `WorldState` (zero locks on the hot thread) or
/// standalone in custom bots/simulators, while optionally publishing coherent snapshots to
/// concurrent readers via [`Self::snapshot_reader`].
pub struct VenueStore {
    cfg: VenueStoreConfig,
    /// Pool metadata table indexed by `PoolIdx` (`tokens` kept synchronized on dynamic updates).
    metas: Vec<PoolMetadata>,
    /// Tombstone flags indexed by `PoolIdx` (`true` after [`Self::unregister_pool`]). Checked only
    /// on cold/maintenance paths so hot-path pair/log routing pays zero extra branches.
    retired: Arc<Vec<bool>>,
    key_to_idx: Arc<HashMap<PoolKey, PoolIdx>>,
    /// Full address -> pools index used for storage writes and logs without a `topics[1]` pool ID.
    addr_to_pools: HashMap<[u8; 20], Vec<PoolIdx>>,
    /// Standalone / non-manager address -> pools index checked alongside `singleton_to_pools` on
    /// logs with `topics.len() >= 2` so singleton swaps clone ONLY the matching pool ID.
    standalone_addr_to_pools: HashMap<[u8; 20], Vec<PoolIdx>>,
    /// Singleton `(manager_address, pool_id)` -> pools index for O(1) V4/vault log dispatch.
    singleton_to_pools: HashMap<([u8; 20], [u8; 32]), Vec<PoolIdx>>,
    pair_to_pools: Arc<PairPoolIndex>,
    poll_states: Vec<PollState>,

    /// Copy-on-Write proposal DAG.
    nodes: HashMap<ProposalKey, VenueProposalNode>,
    rejected_keys: carlo_core::proposal_tree::RecentProposals,
    active_key: Option<ProposalKey>,
    finalized_block: u64,
    /// Active pool vector (always synchronized with `active_key` or standalone baseline before
    /// any block is seeded).
    active_pools: Arc<Vec<Arc<dyn VenuePool>>>,
    /// Per-pool staleness flags on the active branch (pools become stale across unlinked gaps,
    /// resnapshot resets, or orphaned branches until refreshed via RPC or authoritative full-state logs).
    active_stale: Arc<Vec<bool>>,
    active_block_number: u64,
    active_timestamp: u64,
    node_seq: u64,
    generation: u64,

    /// Pre-`Block` buffered storage updates keyed by unseen `ProposalKey`.
    buffered_storage: carlo_core::proposal_tree::ProposalBuffer<Vec<(u64, StorageUpdate)>>,

    /// Optional `BlockStart` anchors and speculative mid-block `apply_tx_logs` overlays keyed by
    /// in-progress `ProposalKey`. Empty when unused (zero hot-path cost).
    mid_block_anchors: HashMap<ProposalKey, ProposalTxAnchor>,
    mid_block: HashMap<ProposalKey, ProposalTxOverlay>,
    mid_block_invalidated: BoundedProposalSet,
    mid_block_seq: u64,

    overrides: Arc<OverridePipeline>,
    hooks: HookRegistry,
    snapshot_bus: Option<Arc<SnapshotBus>>,
    compute: ComputePool,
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
            retired: Arc::new(Vec::new()),
            key_to_idx: Arc::new(HashMap::new()),
            addr_to_pools: HashMap::new(),
            standalone_addr_to_pools: HashMap::new(),
            singleton_to_pools: HashMap::new(),
            pair_to_pools: Arc::new(HashMap::new()),
            poll_states: Vec::new(),
            nodes: HashMap::new(),
            rejected_keys: Default::default(),
            active_key: None,
            finalized_block: 0,
            active_pools: Arc::new(Vec::new()),
            active_stale: Arc::new(Vec::new()),
            active_block_number: 0,
            active_timestamp: 0,
            node_seq: 0,
            generation: 0,
            buffered_storage: Default::default(),
            mid_block_anchors: HashMap::new(),
            mid_block: HashMap::new(),
            mid_block_invalidated: BoundedProposalSet::default(),
            mid_block_seq: 0,
            overrides: Arc::new(OverridePipeline::new()),
            hooks: HookRegistry::default(),
            snapshot_bus: None,
            compute: ComputePool::inline(),
        }
    }

    /// Attaches an elastic [`ComputePool`] used to parallelize multi-pool block/tx/RPC state
    /// ingestion and multi-pool/multi-pair quoting & curve evaluations.
    pub fn with_compute_pool(mut self, compute: ComputePool) -> Self {
        self.compute = compute;
        self
    }

    /// Replaces the [`ComputePool`] used by this store.
    pub fn set_compute_pool(&mut self, compute: ComputePool) {
        self.compute = compute;
    }

    /// Returns a reference to this store's configured [`ComputePool`].
    #[inline]
    pub fn compute_pool(&self) -> &ComputePool {
        &self.compute
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.key_to_idx.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.key_to_idx.is_empty()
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
    pub fn active_block_timestamp(&self) -> u64 {
        self.active_timestamp
    }

    #[inline]
    pub fn proposal_count(&self) -> usize {
        self.nodes.len()
    }

    /// Registers a new pool (built-in or custom [`VenuePool`]) and returns its dense [`PoolIdx`].
    ///
    /// Rejects duplicate [`PoolKey`]s. Automatically indexes all subscribed contract addresses and
    /// directed token pairs `(token_i, token_j)` for O(1) routing and querying.
    ///
    /// # Proposal isolation
    ///
    /// A pool is considered to carry state when [`VenuePool::has_branch_state`] returns `true`
    /// (by default `pool.is_ready() || pool.last_updated_block() != 0`, plus partial model state
    /// such as populated V3 tick maps).
    /// Because registration appends the new slot across all cached proposal nodes to preserve dense
    /// [`PoolIdx`] alignment, stateful pools are accepted only:
    /// - before the first proposal is seeded or applied (startup registration), or
    /// - when only the active proposal is cached and `pool.last_updated_block() <= active_block_number`.
    ///
    /// When multiple proposals are cached (e.g. speculative descendants or siblings) or when no
    /// surviving active tip remains after chain use, callers must register a branch-neutral,
    /// uninitialized model (`!has_branch_state()`) first and then hydrate it
    /// for a specific proposal via [`Self::update_pool_snapshot`] with an exact
    /// [`BlockContext::proposal_key`]. Newly registered uninitialized pools start marked stale so
    /// non-authoritative partial RPC polls cannot enable quoting before an authoritative refresh or
    /// complete keyed snapshot arrives. Rejecting an invalid registration leaves all indices, hooks,
    /// poll state, generation, and published snapshots unchanged.
    pub fn register_pool(&mut self, pool: Box<dyn VenuePool>) -> Result<PoolIdx> {
        let meta = pool.metadata().clone();
        if self.key_to_idx.contains_key(&meta.key) {
            bail!("duplicate pool key {:?}", meta.key);
        }
        let carries_state = pool.has_branch_state();
        if carries_state {
            let before_first_proposal =
                self.node_seq == 0 && self.nodes.is_empty() && self.active_key.is_none();
            if !before_first_proposal {
                if self.nodes.len() == 1
                    && let Some(active_key) = self.active_key
                    && let Some(active_node) = self.nodes.get(&active_key)
                {
                    let pool_block = pool.last_updated_block();
                    if pool_block > active_node.block_number {
                        bail!(
                            "cannot register stateful pool {:?} at block {} above active tip block {}; \
                             register an uninitialized model and apply a keyed snapshot via update_pool_snapshot",
                            meta.key,
                            pool_block,
                            active_node.block_number,
                        );
                    }
                } else {
                    bail!(
                        "cannot register stateful pool {:?} with {} cached proposals (active_proposal={:?}); \
                         register an uninitialized model and apply a keyed snapshot via update_pool_snapshot",
                        meta.key,
                        self.nodes.len(),
                        self.active_key,
                    );
                }
            }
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
        for &addr in &addrs {
            let list = self.addr_to_pools.entry(addr).or_default();
            if !list.contains(&idx) {
                list.push(idx);
            }
        }
        match meta.key {
            PoolKey::Singleton { manager, pool_id } => {
                let sl = self
                    .singleton_to_pools
                    .entry((manager, pool_id))
                    .or_default();
                if !sl.contains(&idx) {
                    sl.push(idx);
                }
                for addr in addrs {
                    if addr != manager {
                        let list = self.standalone_addr_to_pools.entry(addr).or_default();
                        if !list.contains(&idx) {
                            list.push(idx);
                        }
                    }
                }
            }
            PoolKey::Address(_) => {
                for addr in addrs {
                    let list = self.standalone_addr_to_pools.entry(addr).or_default();
                    if !list.contains(&idx) {
                        list.push(idx);
                    }
                }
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
        Arc::make_mut(&mut self.retired).push(false);
        self.poll_states.push(PollState {
            last_polled_block: 0,
            last_polled_ms: 0,
            needs_refresh: !pool_arc.is_ready(),
            registered_at_block: self.active_block_number,
            registered_at_proposal: self.active_key,
        });

        // Append the new pool slot across active baseline, cached proposals, and any active
        // mid-block overlays so dense `PoolIdx` alignment holds across rollbacks. Uninitialized
        // pools start marked stale so non-authoritative partial polls (e.g. V3 `slot0()` +
        // `liquidity()` without tick maps) cannot enable quoting before an authoritative refresh
        // or keyed snapshot arrives.
        let initial_stale = !pool_arc.is_ready();
        Arc::make_mut(&mut self.active_pools).push(Arc::clone(&pool_arc));
        Arc::make_mut(&mut self.active_stale).push(initial_stale);
        for node in self.nodes.values_mut() {
            Arc::make_mut(&mut node.pools).push(Arc::clone(&pool_arc));
            Arc::make_mut(&mut node.stale_flags).push(initial_stale);
        }
        if !self.mid_block.is_empty() {
            for overlay in self.mid_block.values_mut() {
                Arc::make_mut(&mut overlay.pools).push(Arc::clone(&pool_arc));
                Arc::make_mut(&mut overlay.stale_flags).push(initial_stale);
            }
        }

        self.bump_and_publish();
        Ok(idx)
    }

    /// Unregisters a previously registered pool by [`PoolKey`] without shifting existing
    /// [`PoolIdx`] handles across cached proposals, hooks, or concurrent snapshots.
    ///
    /// Removes the pool from key, address, singleton, and pair indices, unbinds key-scoped hooks
    /// (which automatically rebind if the same [`PoolKey`] is registered again later), disables RPC
    /// polling for the retired slot, and marks the slot stale fail-closed across cached proposals
    /// and mid-block overlays. Returns `true` if a live pool was removed.
    pub fn unregister_pool(&mut self, key: PoolKey) -> bool {
        let Some(idx) = self.key_to_idx.get(&key).copied() else {
            return false;
        };
        let i = idx.0 as usize;
        Arc::make_mut(&mut self.key_to_idx).remove(&key);

        let meta = &self.metas[i];
        let addrs: Vec<[u8; 20]> = if meta.subscribed_addresses.is_empty() {
            vec![meta.key.primary_address()]
        } else {
            meta.subscribed_addresses.clone()
        };
        for &addr in &addrs {
            if let Some(list) = self.addr_to_pools.get_mut(&addr) {
                list.retain(|&x| x != idx);
                if list.is_empty() {
                    self.addr_to_pools.remove(&addr);
                }
            }
            if let Some(list) = self.standalone_addr_to_pools.get_mut(&addr) {
                list.retain(|&x| x != idx);
                if list.is_empty() {
                    self.standalone_addr_to_pools.remove(&addr);
                }
            }
        }
        if let PoolKey::Singleton { manager, pool_id } = meta.key
            && let Some(list) = self.singleton_to_pools.get_mut(&(manager, pool_id))
        {
            list.retain(|&x| x != idx);
            if list.is_empty() {
                self.singleton_to_pools.remove(&(manager, pool_id));
            }
        }
        let pair_map = Arc::make_mut(&mut self.pair_to_pools);
        pair_map.retain(|_, list| {
            list.retain(|&x| x != idx);
            !list.is_empty()
        });

        self.hooks.unbind_pool(key, idx);
        Arc::make_mut(&mut self.retired)[i] = true;
        self.poll_states[i].needs_refresh = false;
        Arc::make_mut(&mut self.active_stale)[i] = true;
        for node in self.nodes.values_mut() {
            Arc::make_mut(&mut node.stale_flags)[i] = true;
        }
        if !self.mid_block.is_empty() {
            for overlay in self.mid_block.values_mut() {
                Arc::make_mut(&mut overlay.stale_flags)[i] = true;
            }
        }

        self.bump_and_publish();
        true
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
            latest: ArcSwap::new(snap),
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
            block_timestamp: self.active_timestamp,
            generation: self.generation,
            pools: Arc::clone(&self.active_pools),
            stale_flags: Arc::clone(&self.active_stale),
            retired: Arc::clone(&self.retired),
            key_to_idx: Arc::clone(&self.key_to_idx),
            pair_to_pools: Arc::clone(&self.pair_to_pools),
            overrides: Arc::clone(&self.overrides),
        }
    }

    /// Returns a zero-allocation borrowed [`VenueQueryView`] over the active completed-block branch.
    #[inline]
    pub fn active_view(&self) -> VenueQueryView<'_> {
        let parent_proposal_key = self
            .active_key
            .and_then(|k| self.nodes.get(&k))
            .and_then(|n| n.parent);
        VenueQueryView {
            proposal_key: self.active_key,
            parent_proposal_key,
            block_number: self.active_block_number,
            proposal_block_number: self.active_key.map(|_| self.active_block_number),
            base_block_number: self.active_block_number,
            block_timestamp: self.active_timestamp,
            last_tx_index: None,
            is_mid_block: false,
            has_mid_block_writes: false,
            pools: &self.active_pools,
            stale_flags: &self.active_stale,
            retired: &self.retired,
            key_to_idx: &self.key_to_idx,
            pair_to_pools: &self.pair_to_pools,
            overrides: &self.overrides,
        }
    }

    /// Returns a zero-allocation borrowed [`VenueQueryView`] over the speculative mid-block
    /// transaction-log overlay for `proposal_key`, if a valid materialized overlay exists.
    ///
    /// Returns `None` if no watched write has materialized an overlay yet OR if the proposal's
    /// speculative view was invalidated by an out-of-order `tx_index` regression. For a checked,
    /// parent-resolving view that also works before the first watched write, use
    /// [`Self::proposal_view`].
    #[inline]
    pub fn mid_block_view(&self, proposal_key: ProposalKey) -> Option<VenueQueryView<'_>> {
        let overlay = self.mid_block.get(&proposal_key)?;
        if overlay.invalidated {
            return None;
        }
        Some(VenueQueryView {
            proposal_key: Some(proposal_key),
            parent_proposal_key: overlay.parent,
            block_number: overlay.block_number,
            proposal_block_number: Some(overlay.block_number),
            base_block_number: overlay.base_block_number,
            block_timestamp: overlay.block_timestamp,
            last_tx_index: overlay.last_tx_index,
            is_mid_block: true,
            has_mid_block_writes: true,
            pools: &overlay.pools,
            stale_flags: &overlay.stale_flags,
            retired: &self.retired,
            key_to_idx: &self.key_to_idx,
            pair_to_pools: &self.pair_to_pools,
            overrides: &self.overrides,
        })
    }

    /// Returns a checked, zero-allocation borrowed [`VenueQueryView`] for `proposal_key`.
    ///
    /// Resolution order:
    /// 1. Rejected proposals fail closed with [`ProposalViewUnavailable::Rejected`].
    /// 2. Materialized mid-block overlays return the overlay (or fail closed with
    ///    [`ProposalViewUnavailable::OutOfOrderTxIndex`] / [`ProposalViewUnavailable::UnknownParent`]
    ///    if invalidated or anchored across an unresolved parent gap).
    /// 3. Completed proposal nodes in the DAG return the proposal's own completed state.
    /// 4. Unmaterialized `BlockStart` anchors (before the first watched pool write) resolve the
    ///    recorded parent proposal directly with zero overlay allocation, exposing the in-progress
    ///    proposal height via [`VenueQueryView::proposal_block_number`] separately from the parent's
    ///    [`VenueQueryView::base_block_number`] and each pool's `last_updated_block()`. Fails
    ///    closed with [`ProposalViewUnavailable::UnknownParent`] if the recorded parent cannot be
    ///    resolved safely.
    pub fn proposal_view(
        &self,
        proposal_key: ProposalKey,
    ) -> std::result::Result<VenueQueryView<'_>, ProposalViewUnavailable> {
        if self.rejected_keys.contains(&proposal_key) {
            return Err(ProposalViewUnavailable::Rejected);
        }
        if let Some(overlay) = self.mid_block.get(&proposal_key) {
            if overlay.invalidated {
                return Err(ProposalViewUnavailable::OutOfOrderTxIndex);
            }
            if overlay.parent_unresolved {
                return Err(ProposalViewUnavailable::UnknownParent);
            }
            return Ok(VenueQueryView {
                proposal_key: Some(proposal_key),
                parent_proposal_key: overlay.parent,
                block_number: overlay.block_number,
                proposal_block_number: Some(overlay.block_number),
                base_block_number: overlay.base_block_number,
                block_timestamp: overlay.block_timestamp,
                last_tx_index: overlay.last_tx_index,
                is_mid_block: true,
                has_mid_block_writes: true,
                pools: &overlay.pools,
                stale_flags: &overlay.stale_flags,
                retired: &self.retired,
                key_to_idx: &self.key_to_idx,
                pair_to_pools: &self.pair_to_pools,
                overrides: &self.overrides,
            });
        }
        if let Some(node) = self.nodes.get(&proposal_key) {
            return Ok(VenueQueryView {
                proposal_key: Some(proposal_key),
                parent_proposal_key: node.parent,
                block_number: node.block_number,
                proposal_block_number: Some(node.block_number),
                base_block_number: node.block_number,
                block_timestamp: node.block_timestamp,
                last_tx_index: None,
                is_mid_block: false,
                has_mid_block_writes: false,
                pools: &node.pools,
                stale_flags: &node.stale_flags,
                retired: &self.retired,
                key_to_idx: &self.key_to_idx,
                pair_to_pools: &self.pair_to_pools,
                overrides: &self.overrides,
            });
        }
        if let Some(anchor) = self.mid_block_anchors.get(&proposal_key) {
            if anchor.invalidated || self.mid_block_invalidated.contains(&proposal_key) {
                return Err(ProposalViewUnavailable::OutOfOrderTxIndex);
            }
            if anchor.gap_detected {
                return Err(ProposalViewUnavailable::UnknownParent);
            }
            let Some(parent_key) = anchor.parent_key else {
                return Err(ProposalViewUnavailable::UnknownParent);
            };
            let Some(parent_node) = self.nodes.get(&parent_key) else {
                return Err(ProposalViewUnavailable::UnknownParent);
            };
            let block_timestamp = if anchor.block_timestamp > 0 {
                anchor.block_timestamp
            } else {
                parent_node.block_timestamp
            };
            return Ok(VenueQueryView {
                proposal_key: Some(proposal_key),
                parent_proposal_key: Some(parent_key),
                block_number: anchor.block_number,
                proposal_block_number: Some(anchor.block_number),
                base_block_number: parent_node.block_number,
                block_timestamp,
                last_tx_index: anchor.last_tx_index,
                is_mid_block: true,
                has_mid_block_writes: false,
                pools: &parent_node.pools,
                stale_flags: &parent_node.stale_flags,
                retired: &self.retired,
                key_to_idx: &self.key_to_idx,
                pair_to_pools: &self.pair_to_pools,
                overrides: &self.overrides,
            });
        }
        if self.mid_block_invalidated.contains(&proposal_key) {
            return Err(ProposalViewUnavailable::OutOfOrderTxIndex);
        }
        Err(ProposalViewUnavailable::UnknownProposal)
    }

    /// Returns the speculative mid-block [`VenueQueryView`] for `proposal_key` if a valid
    /// materialized overlay exists, otherwise falling back to [`Self::active_view`] (zero
    /// allocations in both cases).
    ///
    /// Note: Because this method is infallible, it falls back to `active_view()` even before the
    /// first watched write on a competing sibling parent, when the parent is unknown, or when the
    /// overlay was invalidated by an out-of-order `tx_index`. Prefer [`Self::proposal_view`] for
    /// fork-safe, fail-closed mid-block reads.
    #[inline]
    pub fn mid_block_view_or_active(&self, proposal_key: ProposalKey) -> VenueQueryView<'_> {
        self.mid_block_view(proposal_key)
            .unwrap_or_else(|| self.active_view())
    }

    /// Builds an owned, immutable [`VenueBranchSnapshot`] from an active valid mid-block overlay
    /// (O(1) `Arc` clones), returning `None` if no valid overlay exists for `proposal_key`.
    #[inline]
    pub fn mid_block_snapshot(&self, proposal_key: ProposalKey) -> Option<VenueBranchSnapshot> {
        let overlay = self.mid_block.get(&proposal_key)?;
        if overlay.invalidated {
            return None;
        }
        Some(VenueBranchSnapshot {
            proposal_key: Some(proposal_key),
            block_number: overlay.block_number,
            block_timestamp: overlay.block_timestamp,
            generation: self.generation,
            pools: Arc::clone(&overlay.pools),
            stale_flags: Arc::clone(&overlay.stale_flags),
            retired: Arc::clone(&self.retired),
            key_to_idx: Arc::clone(&self.key_to_idx),
            pair_to_pools: Arc::clone(&self.pair_to_pools),
            overrides: Arc::clone(&self.overrides),
        })
    }

    #[inline]
    pub fn has_mid_block_overlay(&self, proposal_key: ProposalKey) -> bool {
        self.mid_block
            .get(&proposal_key)
            .is_some_and(|o| !o.invalidated)
    }

    /// Returns `true` if the speculative mid-block preview for `proposal_key` was invalidated
    /// (e.g. due to an out-of-order `tx_index` regression) and is awaiting authoritative recovery.
    #[inline]
    pub fn is_mid_block_invalidated(&self, proposal_key: ProposalKey) -> bool {
        self.mid_block_invalidated.contains(&proposal_key)
            || self
                .mid_block
                .get(&proposal_key)
                .is_some_and(|o| o.invalidated)
            || self
                .mid_block_anchors
                .get(&proposal_key)
                .is_some_and(|a| a.invalidated)
    }

    pub fn clear_mid_block_overlay(&mut self, proposal_key: ProposalKey) -> bool {
        let removed_anchor = self.mid_block_anchors.remove(&proposal_key).is_some();
        let removed_overlay = self.mid_block.remove(&proposal_key).is_some();
        let removed_inv = self.mid_block_invalidated.remove(&proposal_key);
        removed_anchor || removed_overlay || removed_inv
    }

    #[inline]
    pub fn index_of(&self, key: PoolKey) -> Option<PoolIdx> {
        self.key_to_idx.get(&key).copied()
    }

    #[inline]
    pub fn is_pool_stale(&self, idx: PoolIdx) -> bool {
        let i = idx.0 as usize;
        self.retired.get(i).copied().unwrap_or(false)
            || self.active_stale.get(i).copied().unwrap_or(true)
    }

    #[inline]
    pub fn metadata(&self, idx: PoolIdx) -> Option<&PoolMetadata> {
        let i = idx.0 as usize;
        if self.retired.get(i).copied().unwrap_or(false) {
            return None;
        }
        self.metas.get(i)
    }

    /// Returns metadata for every slot ever registered in dense [`PoolIdx`] order (`&self.metas`).
    ///
    /// Zero allocations, locks, or mutation. Feeds constructing an owned pre-allocation log filter
    /// during startup (before moving the store into `RuntimeBuilder::with_venue_store`) should
    /// inspect each entry's [`PoolMetadata::subscribed_addresses`] (defaulting to
    /// `[meta.key.primary_address()]` when empty), [`PoolMetadata::subscribed_topics`] (preserving
    /// per-address wildcards when empty), and [`PoolMetadata::key`]. If pools have been removed via
    /// [`Self::unregister_pool`], use [`Self::active_metadata`] to iterate only live pools.
    #[inline]
    pub fn all_metadata(&self) -> &[PoolMetadata] {
        &self.metas
    }

    /// Iterates metadata for every currently registered (non-unregistered) pool (zero allocations).
    #[inline]
    pub fn active_metadata(&self) -> impl Iterator<Item = &PoolMetadata> {
        self.metas.iter().enumerate().filter_map(|(i, m)| {
            (!self.retired.get(i).copied().unwrap_or(false)).then_some(m)
        })
    }

    /// Iterates every contract address subscribed by at least one registered pool (including
    /// auxiliary contracts and primary addresses when `subscribed_addresses` is empty).
    ///
    /// Iterates the store's address index keys directly with zero allocations, locks, or mutation;
    /// hash iteration order is unspecified.
    #[inline]
    pub fn subscribed_addresses(&self) -> impl Iterator<Item = &[u8; 20]> {
        self.addr_to_pools.keys()
    }

    /// Iterates every `(manager, pool_id)` pair registered for singleton-manager pools.
    ///
    /// Iterates the store's singleton index keys directly with zero allocations, locks, or
    /// mutation; hash iteration order is unspecified. Feeds filtering logs with fewer than two
    /// topics must preserve the store's address-based fallback (a missing `topics[1]` alone
    /// cannot rule a log out).
    #[inline]
    pub fn singleton_subscriptions(&self) -> impl Iterator<Item = &([u8; 20], [u8; 32])> {
        self.singleton_to_pools.keys()
    }

    /// Iterates `(PoolIdx, PoolKey)` for every active (non-unregistered) pool on the active branch
    /// that is currently stale or not yet ready (zero allocations).
    pub fn stale_pools(&self) -> impl Iterator<Item = (PoolIdx, PoolKey)> + '_ {
        self.active_pools.iter().enumerate().filter_map(|(i, p)| {
            if self.retired.get(i).copied().unwrap_or(false) {
                return None;
            }
            let idx = PoolIdx(i as u32);
            (self.is_pool_stale(idx) || !p.is_ready()).then(|| (idx, self.metas[i].key))
        })
    }

    /// Iterates `(PoolIdx, PoolKey)` for every active stale/unready pool on the active branch that
    /// cannot self-recover via `VenueRpcPoller` (`!pool.supports_authoritative_rpc_recovery()`) and
    /// therefore requires an out-of-band [`Self::update_pool_snapshot`] (zero allocations).
    pub fn pools_needing_snapshot_recovery(&self) -> impl Iterator<Item = (PoolIdx, PoolKey)> + '_ {
        self.active_pools.iter().enumerate().filter_map(|(i, p)| {
            if self.retired.get(i).copied().unwrap_or(false) {
                return None;
            }
            let idx = PoolIdx(i as u32);
            ((self.is_pool_stale(idx) || !p.is_ready()) && !p.supports_authoritative_rpc_recovery())
                .then(|| (idx, self.metas[i].key))
        })
    }

    #[inline]
    pub fn get_by_idx(&self, idx: PoolIdx) -> Option<&dyn VenuePool> {
        let i = idx.0 as usize;
        if self.retired.get(i).copied().unwrap_or(false) {
            return None;
        }
        self.active_pools.get(i).map(|p| p.as_ref())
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
        eval_quote_on(
            pool,
            self.is_pool_stale(idx),
            (self.active_block_number, self.active_timestamp),
            &self.overrides,
            req,
        )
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
        eval_curve_on(
            pool,
            self.is_pool_stale(idx),
            (self.active_block_number, self.active_timestamp),
            &self.overrides,
            token_in,
            token_out,
            ctx,
        )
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
        eval_capacity_on(
            pool,
            self.is_pool_stale(idx),
            (self.active_block_number, self.active_timestamp),
            &self.overrides,
            token_in,
            token_out,
            ctx,
        )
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

    #[inline]
    fn pair_view(&self) -> PairQueryView<'_> {
        PairQueryView {
            pools: &self.active_pools,
            stale_flags: &self.active_stale,
            pair_to_pools: &self.pair_to_pools,
            overrides: &self.overrides,
            active_clock: (self.active_block_number, self.active_timestamp),
        }
    }

    pub fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        self.pair_view().best_quote_for_pair_with_pool(
            token_in,
            token_out,
            amount_in_raw,
            ctx,
            &self.compute,
        )
    }

    /// Populates `out` with all ready, non-stale `(PoolKey, PoolCurve)` entries for
    /// `(token_in -> token_out)` without sorting (zero unnecessary ordering overhead).
    pub fn curves_for_pair_unordered_into(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.pair_view().curves_for_pair_unordered_into_with_pool(
            token_in,
            token_out,
            ctx,
            &self.compute,
            out,
        );
    }

    /// Returns all ready, non-stale `(PoolKey, PoolCurve)` entries for `(token_in -> token_out)`
    /// without sorting.
    pub fn curves_for_pair_unordered(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.curves_for_pair_unordered_into(token_in, token_out, ctx, &mut out);
        out
    }

    /// Populates `out` with all ready, non-stale `(PoolKey, PoolCurve)` entries for
    /// `(token_in -> token_out)` sorted by descending spot rate `r0`.
    ///
    /// Clears `out` on entry (including when the result is empty), retains caller capacity, and
    /// grows only when needed.
    pub fn curves_for_pair_into(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.pair_view().curves_for_pair_into_with_pool(
            token_in,
            token_out,
            ctx,
            &self.compute,
            out,
        );
    }

    pub fn curves_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Vec<(PoolKey, PoolCurve)> {
        let mut out = Vec::new();
        self.curves_for_pair_into(token_in, token_out, ctx, &mut out);
        out
    }

    pub fn moose_lanes_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
    ) -> Vec<MooseLaneDepth> {
        self.pair_view().moose_lanes_for_pair_with_pool(
            token_in,
            token_out,
            ctx,
            exclude_address,
            &self.compute,
        )
    }

    /// Evaluates `best_quote_for_pair` across multiple `(token_in, token_out, amount_in_raw)`
    /// requests in parallel using this store's [`ComputePool`].
    pub fn best_quotes_for_pairs_par(
        &self,
        requests: &[([u8; 20], [u8; 20], u128)],
        ctx: &QuoteContext,
    ) -> Vec<Option<RankedVenueQuote>> {
        let pv = self.pair_view();
        self.compute.par_map(requests, |&(ti, to, amt)| {
            pv.best_quote_for_pair(ti, to, amt, ctx)
        })
    }

    /// Evaluates unordered pool curves across multiple `(token_in, token_out)` pairs in parallel
    /// using this store's [`ComputePool`] (no cross-pool sorting).
    pub fn curves_for_pairs_par(
        &self,
        pairs: &[([u8; 20], [u8; 20])],
        ctx: &QuoteContext,
    ) -> Vec<Vec<(PoolKey, PoolCurve)>> {
        let pv = self.pair_view();
        self.compute.par_map(pairs, |&(ti, to)| {
            let mut out = Vec::new();
            pv.curves_for_pair_unordered_into_with_pool(
                ti,
                to,
                ctx,
                &ComputePool::inline(),
                &mut out,
            );
            out
        })
    }

    // ── Fork-safe ChainEvent & RPC Ingestion ─────────────────────────────────────────────────────

    /// Seeds (or resets) the canonical baseline proposal at `head`.
    ///
    /// On initial startup (`nodes` empty and `active_block_number == 0`), pre-initialized pools
    /// remain immediately quotable. On subsequent resets (e.g., after a gap or resnapshot to a
    /// different proposal), existing pools are marked stale and flagged for RPC refresh so
    /// pre-gap balances are never quoted until reconciled.
    pub fn seed_canonical(&mut self, head: &ChainBlockHead) {
        let key = ProposalKey::from_head(head);
        let had_chain = !self.nodes.is_empty() || self.active_block_number > 0;
        let changed_head = had_chain && self.active_key != Some(key);
        self.nodes.clear();
        self.rejected_keys.clear();
        self.buffered_storage.clear();
        self.mid_block_anchors.clear();
        self.mid_block.clear();
        self.mid_block_invalidated.clear();
        if changed_head {
            Arc::make_mut(&mut self.active_stale).fill(true);
            for (i, ps) in self.poll_states.iter_mut().enumerate() {
                if !self.retired[i] {
                    ps.needs_refresh = true;
                    ps.last_polled_ms = 0;
                }
            }
        }
        let ts = head.timestamp.unwrap_or(0);
        self.node_seq = self.node_seq.saturating_add(1);
        self.nodes.insert(
            key,
            VenueProposalNode {
                key,
                parent: None,
                linked_to_parent: false,
                block_number: head.block_number,
                block_hash: head.block_hash,
                block_timestamp: ts,
                logs_applied: false,
                pools: Arc::clone(&self.active_pools),
                stale_flags: Arc::clone(&self.active_stale),
                seq: self.node_seq,
            },
        );
        self.active_key = Some(key);
        self.active_block_number = head.block_number;
        self.active_timestamp = ts;
        self.bump_and_publish();
    }

    /// Marks every registered pool stale and schedules an immediate RPC refresh, publishing an
    /// updated snapshot so concurrent readers fail closed until reconciliation completes.
    pub fn invalidate_all_pools(&mut self) {
        self.mid_block_anchors.clear();
        self.mid_block.clear();
        self.mid_block_invalidated.clear();
        Arc::make_mut(&mut self.active_stale).fill(true);
        if let Some(ak) = self.active_key
            && let Some(node) = self.nodes.get_mut(&ak)
        {
            node.stale_flags = Arc::clone(&self.active_stale);
        }
        for (i, ps) in self.poll_states.iter_mut().enumerate() {
            if !self.retired[i] {
                ps.needs_refresh = true;
                ps.last_polled_ms = 0;
            }
        }
        self.bump_and_publish();
    }

    /// Resolves a proposal node key from `(block_number, block_hash, proposal_id)`, matching
    /// `ProposalTree`'s identity resolution rules (explicit `proposal_id` -> `block_hash` -> unique
    /// height match).
    pub fn resolve_proposal_key(
        &self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> Option<ProposalKey> {
        if let Some(pid) = proposal_id
            && pid != [0u8; 32]
        {
            let pk = ProposalKey(pid);
            if self.nodes.contains_key(&pk) {
                return Some(pk);
            }
        }
        if block_hash != [0u8; 32] {
            let hk = ProposalKey(block_hash);
            if self.nodes.contains_key(&hk) {
                return Some(hk);
            }
            if let Some(found) = self
                .nodes
                .values()
                .filter(|n| {
                    n.block_hash == block_hash
                        && (block_number == 0 || n.block_number == block_number)
                })
                .max_by_key(|n| n.seq)
            {
                return Some(found.key);
            }
        }
        let has_identity =
            proposal_id.is_some_and(|p| p != [0u8; 32]) || block_hash != [0u8; 32];
        if !has_identity && block_number > 0 {
            let mut matches = self.nodes.values().filter(|n| n.block_number == block_number);
            if let Some(first) = matches.next()
                && matches.next().is_none()
            {
                return Some(first.key);
            }
        }
        None
    }

    /// Explicitly activates a cached proposal node `key` (used by `EngineCore` so `ProposalTree`
    /// remains the single authority for branch selection). Returns `true` if the active tip changed.
    pub fn activate_proposal(&mut self, key: ProposalKey) -> bool {
        if self.active_key == Some(key) {
            return false;
        }
        let Some(node) = self.nodes.get(&key).cloned() else {
            return false;
        };
        let prev_active = Arc::clone(&self.active_pools);
        self.active_key = Some(node.key);
        self.active_block_number = node.block_number;
        self.active_timestamp = node.block_timestamp;
        self.active_pools = Arc::clone(&node.pools);
        self.active_stale = Arc::clone(&node.stale_flags);
        self.sync_metadata_and_pair_index();
        self.bump_and_publish();
        self.fire_branch_change_hooks(&prev_active, TriggerCause::BranchSwitch, &[]);
        true
    }

    /// Applies one block's `logs` (plus any buffered pre-`Block` storage deltas for this proposal)
    /// into a new Copy-on-Write proposal node and activates it when its height `>= active_block_number`.
    ///
    /// Sibling proposals at the same height branch cleanly from their shared parent without
    /// contaminating each other's pool states.
    pub fn apply_block(&mut self, head: &ChainBlockHead, logs: &[ChainLog]) -> VenueBlockApplyOutcome {
        let activate = head.block_number >= self.active_block_number || self.active_key.is_none();
        self.apply_block_with_activation(head, logs, activate)
    }

    /// Applies one block's `logs` into a Copy-on-Write proposal node, activating the node iff
    /// `activate` is `true` (allowing an external authority such as `ProposalTree` to govern active
    /// head selection across delayed lower-height siblings and forks).
    pub fn apply_block_with_activation(
        &mut self,
        head: &ChainBlockHead,
        logs: &[ChainLog],
        activate: bool,
    ) -> VenueBlockApplyOutcome {
        let key = ProposalKey::from_head(head);
        if self.rejected_keys.contains(&key)
            || (head.block_hash != [0; 32]
                && self.rejected_keys.contains(&ProposalKey(head.block_hash)))
        {
            return VenueBlockApplyOutcome::default();
        }
        // Distinguish completing/redelivering a known proposal node (e.g. `BlockStart` ->
        // `StorageUpdated` -> `BlockEnd` or `seed_canonical` -> `apply_block`) from branching a
        // new child node off its parent. Known proposals preserve accumulated storage/RPC updates
        // and skip duplicate log replay once completed.
        let (
            parent_key,
            linked_to_parent,
            gap_detected,
            base_pools,
            base_stale,
            skip_logs,
            next_block_hash,
            next_timestamp,
            next_logs_applied,
        ) = if let Some(existing) = self.nodes.get(&key).cloned() {
            let hash = if head.block_hash != [0u8; 32] {
                head.block_hash
            } else {
                existing.block_hash
            };
            let ts = head.timestamp.unwrap_or(existing.block_timestamp);
            let applied =
                existing.logs_applied || !logs.is_empty() || head.block_hash != [0u8; 32];
            (
                existing.parent,
                existing.linked_to_parent,
                false,
                existing.pools,
                existing.stale_flags,
                existing.logs_applied,
                hash,
                ts,
                applied,
            )
        } else {
            let (pk, gap) = self.resolve_contiguous_parent_key(head);
            let (bp, bs) = pk
                .and_then(|p| self.nodes.get(&p))
                .map(|n| (Arc::clone(&n.pools), Arc::clone(&n.stale_flags)))
                .unwrap_or_else(|| (Arc::clone(&self.active_pools), Arc::clone(&self.active_stale)));
            let ts = head.timestamp.unwrap_or(0);
            let applied = !logs.is_empty() || head.block_hash != [0u8; 32];
            (
                pk,
                pk.is_some() && !gap,
                gap,
                bp,
                bs,
                false,
                head.block_hash,
                ts,
                applied,
            )
        };

        let prev_active = Arc::clone(&self.active_pools);
        let prev_active_key = self.active_key;
        let mut next_pools = base_pools;
        let mut next_stale = if gap_detected {
            Arc::new(vec![true; self.metas.len()])
        } else {
            base_stale
        };
        let block_ctx = BlockContext {
            block_number: head.block_number,
            proposal_key: Some(key),
            timestamp: next_timestamp,
            base_fee_wei: head.base_fee_wei,
        };

        let mut outcome = VenueBlockApplyOutcome {
            proposal_key: Some(key),
            updated_pools: Vec::new(),
            rpc_refresh_needed: Vec::new(),
        };
        let mut commit_indices: Vec<PoolIdx> = Vec::new();
        let mut hook_events: Vec<(PoolIdx, TriggerCause)> = Vec::new();
        let check_hooks = !self.hooks.is_empty();
        let buffered = self.buffered_storage.remove(&key);
        let buffered_slice: &[(u64, StorageUpdate)] = buffered.as_deref().unwrap_or(&[]);
        let active_logs: &[ChainLog] = if skip_logs { &[] } else { logs };

        let try_parallel = self.compute.is_parallel()
            && buffered_slice.len().saturating_add(active_logs.len())
                >= self.compute.parallel_min_batch();

        if try_parallel {
            struct PoolBlockJob {
                idx: PoolIdx,
                pool: Box<dyn VenuePool>,
                storage_indices: Vec<usize>,
                log_indices: Vec<usize>,
                track_hooks: bool,
                updated: bool,
                committed: bool,
                stale_override: Option<bool>,
                rpc_refreshes: Vec<&'static str>,
                hooks: Vec<TriggerCause>,
            }

            let mut job_by_pool: HashMap<PoolIdx, usize> = HashMap::new();
            let mut jobs: Vec<PoolBlockJob> = Vec::new();

            for (s_idx, (_, upd)) in buffered_slice.iter().enumerate() {
                if let Some(candidates) = self.addr_to_pools.get(&upd.address) {
                    for &idx in candidates {
                        let pos = *job_by_pool.entry(idx).or_insert_with(|| {
                            let p = jobs.len();
                            jobs.push(PoolBlockJob {
                                idx,
                                pool: next_pools[idx.0 as usize].clone_box(),
                                storage_indices: Vec::new(),
                                log_indices: Vec::new(),
                                track_hooks: check_hooks && self.hooks.has_hooks_for(idx),
                                updated: false,
                                committed: false,
                                stale_override: None,
                                rpc_refreshes: Vec::new(),
                                hooks: Vec::new(),
                            });
                            p
                        });
                        jobs[pos].storage_indices.push(s_idx);
                    }
                }
            }
            for (l_idx, log) in active_logs.iter().enumerate() {
                let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
                let (slice_a, slice_b) = self.matching_pool_slices(log);
                if slice_a.is_empty() && slice_b.is_empty() {
                    continue;
                }
                for &idx in slice_a.iter().chain(slice_b.iter()) {
                    let meta = &self.metas[idx.0 as usize];
                    if !meta.subscribed_topics.is_empty()
                        && !meta.subscribed_topics.contains(&topic0)
                    {
                        continue;
                    }
                    let pos = *job_by_pool.entry(idx).or_insert_with(|| {
                        let p = jobs.len();
                        jobs.push(PoolBlockJob {
                            idx,
                            pool: next_pools[idx.0 as usize].clone_box(),
                            storage_indices: Vec::new(),
                            log_indices: Vec::new(),
                            track_hooks: check_hooks && self.hooks.has_hooks_for(idx),
                            updated: false,
                            committed: false,
                            stale_override: None,
                            rpc_refreshes: Vec::new(),
                            hooks: Vec::new(),
                        });
                        p
                    });
                    jobs[pos].log_indices.push(l_idx);
                }
            }

            // Distinct pools are 100% independent; each pool preserves its own exact intra-pool
            // storage/log order while distinct pools execute concurrently across ComputePool!
            self.compute.par_for_each_mut(&mut jobs, |_, job| {
                for &s_idx in &job.storage_indices {
                    let upd = &buffered_slice[s_idx].1;
                    match job.pool.apply_storage_update(upd, &block_ctx) {
                        VenueDeltaOutcome::Ignored => {}
                        VenueDeltaOutcome::Updated { .. } => {
                            job.updated = true;
                            job.committed = true;
                            if job.track_hooks {
                                job.hooks.push(TriggerCause::StorageWrite { slot: upd.slot });
                            }
                        }
                        VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                            job.stale_override = Some(true);
                            job.committed = true;
                            job.rpc_refreshes.push(reason);
                        }
                    }
                }
                for &l_idx in &job.log_indices {
                    let log = &active_logs[l_idx];
                    let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
                    match job.pool.apply_log(log, &block_ctx) {
                        VenueDeltaOutcome::Ignored => {}
                        VenueDeltaOutcome::Updated { event_tag } => {
                            job.updated = true;
                            job.committed = true;
                            if job.pool.is_authoritative_log_event(event_tag)
                                && job.pool.is_ready()
                            {
                                job.stale_override = Some(false);
                            }
                            if job.track_hooks {
                                job.hooks.push(TriggerCause::Log { topic0, event_tag });
                            }
                        }
                        VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                            job.stale_override = Some(true);
                            job.committed = true;
                            job.rpc_refreshes.push(reason);
                        }
                    }
                }
            });

            let any_committed = jobs.iter().any(|j| j.committed);
            let mut pools_slice = any_committed.then(|| Arc::make_mut(&mut next_pools));
            for job in jobs {
                let idx = job.idx;
                let i = idx.0 as usize;
                if job.updated {
                    outcome.updated_pools.push(idx);
                }
                if job.committed {
                    commit_indices.push(idx);
                    if let Some(slice) = pools_slice.as_deref_mut() {
                        slice[i] = Arc::from(job.pool);
                    }
                }
                if let Some(is_stale) = job.stale_override {
                    if next_stale[i] != is_stale {
                        Arc::make_mut(&mut next_stale)[i] = is_stale;
                    }
                    if activate && let Some(ps) = self.poll_states.get_mut(i) {
                        ps.needs_refresh = is_stale;
                        if is_stale {
                            ps.last_polled_ms = 0;
                        }
                    }
                }
                for reason in job.rpc_refreshes {
                    outcome.rpc_refresh_needed.push((idx, reason));
                }
                for cause in job.hooks {
                    hook_events.push((idx, cause));
                }
            }
        } else {
            // Single-threaded inline fast path (zero grouping overhead when compute_workers == 1
            // or below parallel_min_batch).
            let mut working: HashMap<PoolIdx, Box<dyn VenuePool>> = HashMap::new();

            // 1. Replay any pre-Block buffered storage updates scoped to this proposal.
            for (_, upd) in buffered_slice {
                if let Some(candidates) = self.addr_to_pools.get(&upd.address) {
                    for &idx in candidates {
                        let pool = working
                            .entry(idx)
                            .or_insert_with(|| next_pools[idx.0 as usize].clone_box());
                        match pool.apply_storage_update(upd, &block_ctx) {
                            VenueDeltaOutcome::Ignored => {}
                            VenueDeltaOutcome::Updated { .. } => {
                                if !outcome.updated_pools.contains(&idx) {
                                    outcome.updated_pools.push(idx);
                                }
                                if !commit_indices.contains(&idx) {
                                    commit_indices.push(idx);
                                }
                                if check_hooks && self.hooks.has_hooks_for(idx) {
                                    hook_events.push((
                                        idx,
                                        TriggerCause::StorageWrite { slot: upd.slot },
                                    ));
                                }
                            }
                            VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                                if !next_stale[idx.0 as usize] {
                                    Arc::make_mut(&mut next_stale)[idx.0 as usize] = true;
                                }
                                if !commit_indices.contains(&idx) {
                                    commit_indices.push(idx);
                                }
                                if activate
                                    && let Some(ps) = self.poll_states.get_mut(idx.0 as usize)
                                {
                                    ps.needs_refresh = true;
                                    ps.last_polled_ms = 0;
                                }
                                outcome.rpc_refresh_needed.push((idx, reason));
                            }
                        }
                    }
                }
            }

            // 2. Apply matching block logs via single-clone Copy-on-Write (untouched pools share Arc!).
            for log in active_logs {
                let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
                let (slice_a, slice_b): (&[PoolIdx], &[PoolIdx]) = if log.topics.len() >= 2 {
                    let standalone = self
                        .standalone_addr_to_pools
                        .get(&log.address)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    let singletons = self
                        .singleton_to_pools
                        .get(&(log.address, log.topics[1]))
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    (standalone, singletons)
                } else {
                    let all = self
                        .addr_to_pools
                        .get(&log.address)
                        .map(Vec::as_slice)
                        .unwrap_or(&[]);
                    (all, &[])
                };
                if slice_a.is_empty() && slice_b.is_empty() {
                    continue;
                }
                for &idx in slice_a.iter().chain(slice_b.iter()) {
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
                            if !commit_indices.contains(&idx) {
                                commit_indices.push(idx);
                            }
                            if pool.is_authoritative_log_event(event_tag) && pool.is_ready() {
                                if next_stale[idx.0 as usize] {
                                    Arc::make_mut(&mut next_stale)[idx.0 as usize] = false;
                                }
                                if activate
                                    && let Some(ps) = self.poll_states.get_mut(idx.0 as usize)
                                {
                                    ps.needs_refresh = false;
                                }
                            }
                            if check_hooks && self.hooks.has_hooks_for(idx) {
                                hook_events.push((
                                    idx,
                                    TriggerCause::Log { topic0, event_tag },
                                ));
                            }
                        }
                        VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                            if !next_stale[idx.0 as usize] {
                                Arc::make_mut(&mut next_stale)[idx.0 as usize] = true;
                            }
                            if !commit_indices.contains(&idx) {
                                commit_indices.push(idx);
                            }
                            if activate
                                && let Some(ps) = self.poll_states.get_mut(idx.0 as usize)
                            {
                                ps.needs_refresh = true;
                                ps.last_polled_ms = 0;
                            }
                            outcome.rpc_refresh_needed.push((idx, reason));
                        }
                    }
                }
            }

            // Commit pools that mutated (including structural invalidations returning NeedsRpcRefresh).
            if !commit_indices.is_empty() {
                let slice = Arc::make_mut(&mut next_pools);
                for &idx in &commit_indices {
                    if let Some(boxed) = working.remove(&idx) {
                        slice[idx.0 as usize] = Arc::from(boxed);
                    }
                }
            }
        }

        // 3. Insert node and promote to active tip when requested.
        if next_logs_applied {
            if !self.mid_block.is_empty() {
                self.mid_block.remove(&key);
            }
            if !self.mid_block_anchors.is_empty() {
                self.mid_block_anchors.remove(&key);
            }
            self.mid_block_invalidated.remove(&key);
        }
        if gap_detected && activate && parent_key.is_none() {
            // Re-rooting across a block gap disconnects all pre-gap cached nodes from the new
            // tip; clear them so a later finality event for a pre-gap node cannot prune the new
            // active tip and rewind VenueStore backwards.
            self.nodes.clear();
            self.mid_block.clear();
            self.mid_block_anchors.clear();
            self.mid_block_invalidated.clear();
        }
        self.node_seq = self.node_seq.saturating_add(1);
        self.nodes.insert(
            key,
            VenueProposalNode {
                key,
                parent: parent_key,
                linked_to_parent,
                block_number: head.block_number,
                block_hash: next_block_hash,
                block_timestamp: next_timestamp,
                logs_applied: next_logs_applied,
                pools: Arc::clone(&next_pools),
                stale_flags: Arc::clone(&next_stale),
                seq: self.node_seq,
            },
        );
        if activate {
            let switched_branch = prev_active_key.is_some()
                && prev_active_key != Some(key)
                && parent_key != prev_active_key;
            self.active_key = Some(key);
            self.active_block_number = head.block_number;
            self.active_timestamp = next_timestamp;
            self.active_pools = next_pools;
            self.active_stale = next_stale;
            if gap_detected {
                for (i, ps) in self.poll_states.iter_mut().enumerate() {
                    if !self.retired[i] && self.active_stale[i] {
                        ps.needs_refresh = true;
                        ps.last_polled_ms = 0;
                    }
                }
            }
            if !commit_indices.is_empty() || switched_branch {
                self.sync_metadata_and_pair_index();
            }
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
                        block_timestamp: next_timestamp,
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
                        block_timestamp: next_timestamp,
                        proposal_key: Some(key),
                        cause,
                        prev: prev_ref,
                        current: cur_ref,
                        overrides: &self.overrides,
                    };
                    self.hooks.evaluate_state(&transition);
                }
                // 3. When a competing sibling or reorg branch replaced the previous tip, notify
                //    opted-in rollback hooks for pools whose state reverted without receiving a new
                //    log on the replacement block.
                if switched_branch {
                    self.fire_branch_change_hooks(
                        &prev_active,
                        TriggerCause::BranchSwitch,
                        &outcome.updated_pools,
                    );
                }
            }
        }
        self.prune_excess_nodes();
        outcome
    }

    /// Records the parent-proposal anchor and header metadata for an in-progress proposal
    /// (`ChainEvent::BlockStart`) so subsequent [`Self::apply_tx_logs`] calls and
    /// [`Self::proposal_view`] queries resolve the exact parent proposal even across concurrent
    /// forks before the first watched pool write arrives, without mutating completed-block state.
    pub fn begin_mid_block(&mut self, head: &ChainBlockHead) {
        let key = ProposalKey::from_head(head);
        if self.rejected_keys.contains(&key)
            || self.nodes.get(&key).is_some_and(|n| n.logs_applied)
            || self.mid_block_anchors.contains_key(&key)
            || self.mid_block_invalidated.contains(&key)
        {
            return;
        }
        let (parent_key, gap_detected) = self.resolve_contiguous_parent_key(head);
        let cap = self.cfg.max_buffered_proposals.max(1);
        if self.mid_block_anchors.len() >= cap
            && let Some(oldest) = self
                .mid_block_anchors
                .iter()
                .min_by_key(|(_, a)| (a.block_number, a.seq))
                .map(|(&k, _)| k)
            && let Some(evicted) = self.mid_block_anchors.remove(&oldest)
            && evicted.invalidated
        {
            self.mid_block_invalidated
                .insert(oldest, cap.saturating_mul(4));
        }
        self.mid_block_seq = self.mid_block_seq.saturating_add(1);
        self.mid_block_anchors.insert(
            key,
            ProposalTxAnchor {
                block_number: head.block_number,
                parent_key,
                gap_detected,
                block_timestamp: head.timestamp.unwrap_or(0),
                base_fee_wei: head.base_fee_wei,
                last_tx_index: None,
                invalidated: false,
                seq: self.mid_block_seq,
            },
        );
    }

    /// Incrementally applies sub-block transaction logs (e.g. from Monad `TxnEnd` + `TxnLog`) into
    /// a speculative mid-block CoW overlay scoped to `block.proposal_key`.
    ///
    /// Does **not** mutate completed-block `active_pools`, `ProposalTree`-aligned `nodes`, poll
    /// state, `generation`, or `VenueSnapshotReader`. Callers query the resulting preview with zero
    /// allocations via [`Self::proposal_view`] (recommended, checked and parent-resolving even
    /// before the first watched write) or [`Self::mid_block_view`].
    ///
    /// # Feed ordering contract
    ///
    /// Feeds enabling mid-block overlays must deliver per-proposal transactions in non-decreasing
    /// `tx_index` order (sparse indices such as `1` then `3` are valid; raw interleaved record
    /// assembly belongs in the feed/decoder):
    /// - **Exact duplicate** (`tx_index == last_tx_index`): ignored idempotently; the speculative
    ///   view remains valid.
    /// - **Backward regression** (`tx_index < last_tx_index`): marks the proposal's speculative
    ///   mid-block view **invalidated** fail-closed until authoritative recovery (`apply_block`,
    ///   `reject_proposal`, `finalize_proposal`, `seed_canonical`, or `clear_mid_block_overlay`).
    ///
    /// When the completed block arrives via [`Self::apply_block`] /
    /// [`Self::apply_block_with_activation`], the mid-block overlay and anchor are evicted
    /// automatically and `BlockEnd`'s full logs are applied authoritatively from the parent proposal
    /// so incremental reducers never double-apply.
    pub fn apply_tx_logs(
        &mut self,
        block: &BlockContext,
        parent_key: Option<ProposalKey>,
        tx_index: Option<u32>,
        logs: &[ChainLog],
    ) -> VenueBlockApplyOutcome {
        let Some(proposal_key) = block.proposal_key else {
            return VenueBlockApplyOutcome::default();
        };
        if self.rejected_keys.contains(&proposal_key)
            || self
                .nodes
                .get(&proposal_key)
                .is_some_and(|n| n.logs_applied)
            || self.is_mid_block_invalidated(proposal_key)
        {
            return VenueBlockApplyOutcome::default();
        }
        let prev_tx_index = self
            .mid_block
            .get(&proposal_key)
            .and_then(|o| o.last_tx_index)
            .or_else(|| {
                self.mid_block_anchors
                    .get(&proposal_key)
                    .and_then(|a| a.last_tx_index)
            });
        if let (Some(ti), Some(prev)) = (tx_index, prev_tx_index) {
            if ti == prev {
                // Exact duplicate of the last applied transaction index: ignore idempotently.
                return VenueBlockApplyOutcome::default();
            }
            if ti < prev {
                // Backward index regression: speculative view may have missed earlier mutations.
                // Mark invalidated fail-closed until authoritative BlockEnd / reset recovery.
                if let Some(overlay) = self.mid_block.get_mut(&proposal_key) {
                    overlay.invalidated = true;
                }
                if let Some(anchor) = self.mid_block_anchors.get_mut(&proposal_key) {
                    anchor.invalidated = true;
                }
                let inv_cap = self.cfg.max_buffered_proposals.max(1).saturating_mul(4);
                self.mid_block_invalidated.insert(proposal_key, inv_cap);
                return VenueBlockApplyOutcome::default();
            }
        }
        if logs.is_empty() {
            if let Some(ti) = tx_index {
                if let Some(overlay) = self.mid_block.get_mut(&proposal_key) {
                    overlay.last_tx_index = Some(ti);
                }
                if let Some(anchor) = self.mid_block_anchors.get_mut(&proposal_key) {
                    anchor.last_tx_index = Some(ti);
                }
            }
            return VenueBlockApplyOutcome::default();
        }

        // Fast-path scan: avoid creating/cloning an overlay when no log matches a registered pool.
        let mut any_match = false;
        'scan: for log in logs {
            let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
            let (slice_a, slice_b) = self.matching_pool_slices(log);
            for &idx in slice_a.iter().chain(slice_b.iter()) {
                let meta = &self.metas[idx.0 as usize];
                if meta.subscribed_topics.is_empty() || meta.subscribed_topics.contains(&topic0) {
                    any_match = true;
                    break 'scan;
                }
            }
        }
        if !any_match {
            if let Some(ti) = tx_index {
                if let Some(overlay) = self.mid_block.get_mut(&proposal_key) {
                    overlay.last_tx_index = Some(ti);
                }
                if let Some(anchor) = self.mid_block_anchors.get_mut(&proposal_key) {
                    anchor.last_tx_index = Some(ti);
                }
            }
            return VenueBlockApplyOutcome::default();
        }

        // Materialize or fetch the proposal's mid-block CoW overlay.
        if !self.mid_block.contains_key(&proposal_key) {
            let anchor = self.mid_block_anchors.get(&proposal_key).copied();
            let (
                resolved_parent,
                parent_unresolved,
                base_block_number,
                base_pools,
                base_stale,
                anchor_ts,
                anchor_base_fee,
            ) = if let Some(existing_node) = self.nodes.get(&proposal_key) {
                (
                    existing_node.parent,
                    false,
                    existing_node.block_number,
                    Arc::clone(&existing_node.pools),
                    Arc::clone(&existing_node.stale_flags),
                    existing_node.block_timestamp,
                    0u128,
                )
            } else if let Some(pk) = parent_key {
                if let Some(node) = self.nodes.get(&pk) {
                    (
                        Some(pk),
                        false,
                        node.block_number,
                        Arc::clone(&node.pools),
                        Arc::clone(&node.stale_flags),
                        anchor.map_or(node.block_timestamp, |a| a.block_timestamp),
                        anchor.map_or(0, |a| a.base_fee_wei),
                    )
                } else {
                    (
                        Some(pk),
                        true,
                        self.active_block_number,
                        Arc::clone(&self.active_pools),
                        Arc::new(vec![true; self.metas.len()]),
                        anchor.map_or(self.active_timestamp, |a| a.block_timestamp),
                        anchor.map_or(0, |a| a.base_fee_wei),
                    )
                }
            } else if let Some(a) = anchor {
                if a.gap_detected {
                    (
                        a.parent_key,
                        true,
                        self.active_block_number,
                        Arc::clone(&self.active_pools),
                        Arc::new(vec![true; self.metas.len()]),
                        a.block_timestamp,
                        a.base_fee_wei,
                    )
                } else if let Some(p) = a.parent_key
                    && let Some(node) = self.nodes.get(&p)
                {
                    (
                        Some(p),
                        false,
                        node.block_number,
                        Arc::clone(&node.pools),
                        Arc::clone(&node.stale_flags),
                        if a.block_timestamp > 0 {
                            a.block_timestamp
                        } else {
                            node.block_timestamp
                        },
                        a.base_fee_wei,
                    )
                } else {
                    (
                        a.parent_key,
                        true,
                        self.active_block_number,
                        Arc::clone(&self.active_pools),
                        Arc::new(vec![true; self.metas.len()]),
                        a.block_timestamp,
                        a.base_fee_wei,
                    )
                }
            } else {
                // Neither an explicit parent_key nor a recorded BlockStart anchor exists for this
                // proposal: preserve permissive fallback state for legacy `mid_block_view`, while
                // marking the parent unresolved so checked `proposal_view()` fails closed.
                (
                    self.active_key,
                    true,
                    self.active_block_number,
                    Arc::clone(&self.active_pools),
                    Arc::clone(&self.active_stale),
                    self.active_timestamp,
                    0u128,
                )
            };

            let cap = self.cfg.max_buffered_proposals.max(1);
            if self.mid_block.len() >= cap
                && let Some(oldest) = self
                    .mid_block
                    .iter()
                    .min_by_key(|(_, o)| (o.block_number, o.seq))
                    .map(|(&k, _)| k)
            {
                self.mid_block.remove(&oldest);
                // Evicting an overlay drops either its invalidated status or its earlier watched
                // writes; mark it invalidated so later transactions cannot resurrect a partial view.
                if let Some(anchor) = self.mid_block_anchors.get_mut(&oldest) {
                    anchor.invalidated = true;
                }
                self.mid_block_invalidated
                    .insert(oldest, cap.saturating_mul(4));
            }
            self.mid_block_seq = self.mid_block_seq.saturating_add(1);
            let block_number = if block.block_number > 0 {
                block.block_number
            } else {
                anchor.map_or(self.active_block_number.saturating_add(1), |a| a.block_number)
            };
            let block_timestamp = if block.timestamp > 0 {
                block.timestamp
            } else {
                anchor_ts
            };
            let base_fee_wei = if block.base_fee_wei > 0 {
                block.base_fee_wei
            } else {
                anchor_base_fee
            };
            self.mid_block.insert(
                proposal_key,
                ProposalTxOverlay {
                    parent: resolved_parent,
                    parent_unresolved,
                    base_block_number,
                    block_number,
                    block_timestamp,
                    base_fee_wei,
                    last_tx_index: None,
                    invalidated: false,
                    pools: base_pools,
                    stale_flags: base_stale,
                    seq: self.mid_block_seq,
                },
            );
        }

        let overlay = self
            .mid_block
            .get(&proposal_key)
            .expect("mid_block overlay just ensured");
        let effective_block = BlockContext {
            block_number: if block.block_number > 0 {
                block.block_number
            } else {
                overlay.block_number
            },
            proposal_key: Some(proposal_key),
            timestamp: if block.timestamp > 0 {
                block.timestamp
            } else {
                overlay.block_timestamp
            },
            base_fee_wei: if block.base_fee_wei > 0 {
                block.base_fee_wei
            } else {
                overlay.base_fee_wei
            },
        };
        let mut next_pools = Arc::clone(&overlay.pools);
        let mut next_stale = Arc::clone(&overlay.stale_flags);
        let mut outcome = VenueBlockApplyOutcome {
            proposal_key: Some(proposal_key),
            updated_pools: Vec::new(),
            rpc_refresh_needed: Vec::new(),
        };

        if self.compute.is_parallel() && logs.len() >= self.compute.parallel_min_batch() {
            struct TxPoolJob {
                idx: PoolIdx,
                pool: Box<dyn VenuePool>,
                log_indices: Vec<usize>,
                updated: bool,
                committed: bool,
                stale_override: Option<bool>,
                rpc_refreshes: Vec<&'static str>,
            }
            let mut job_by_pool: HashMap<PoolIdx, usize> = HashMap::new();
            let mut jobs: Vec<TxPoolJob> = Vec::new();
            for (l_idx, log) in logs.iter().enumerate() {
                let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
                let (slice_a, slice_b) = self.matching_pool_slices(log);
                if slice_a.is_empty() && slice_b.is_empty() {
                    continue;
                }
                for &idx in slice_a.iter().chain(slice_b.iter()) {
                    let meta = &self.metas[idx.0 as usize];
                    if !meta.subscribed_topics.is_empty()
                        && !meta.subscribed_topics.contains(&topic0)
                    {
                        continue;
                    }
                    let pos = *job_by_pool.entry(idx).or_insert_with(|| {
                        let p = jobs.len();
                        jobs.push(TxPoolJob {
                            idx,
                            pool: next_pools[idx.0 as usize].clone_box(),
                            log_indices: Vec::new(),
                            updated: false,
                            committed: false,
                            stale_override: None,
                            rpc_refreshes: Vec::new(),
                        });
                        p
                    });
                    jobs[pos].log_indices.push(l_idx);
                }
            }
            self.compute.par_for_each_mut(&mut jobs, |_, job| {
                for &l_idx in &job.log_indices {
                    match job.pool.apply_log(&logs[l_idx], &effective_block) {
                        VenueDeltaOutcome::Ignored => {}
                        VenueDeltaOutcome::Updated { event_tag } => {
                            job.updated = true;
                            job.committed = true;
                            if job.pool.is_authoritative_log_event(event_tag)
                                && job.pool.is_ready()
                            {
                                job.stale_override = Some(false);
                            }
                        }
                        VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                            job.stale_override = Some(true);
                            job.committed = true;
                            job.rpc_refreshes.push(reason);
                        }
                    }
                }
            });
            let any_committed = jobs.iter().any(|j| j.committed);
            let mut pools_slice = any_committed.then(|| Arc::make_mut(&mut next_pools));
            for job in jobs {
                let idx = job.idx;
                let i = idx.0 as usize;
                if job.updated {
                    outcome.updated_pools.push(idx);
                }
                if job.committed
                    && let Some(slice) = pools_slice.as_deref_mut()
                {
                    slice[i] = Arc::from(job.pool);
                }
                if let Some(is_stale) = job.stale_override
                    && next_stale[i] != is_stale
                {
                    Arc::make_mut(&mut next_stale)[i] = is_stale;
                }
                for reason in job.rpc_refreshes {
                    outcome.rpc_refresh_needed.push((idx, reason));
                }
            }
        } else {
            let mut working: HashMap<PoolIdx, Box<dyn VenuePool>> = HashMap::new();
            let mut commit_indices: Vec<PoolIdx> = Vec::new();
            for log in logs {
                let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
                let (slice_a, slice_b) = self.matching_pool_slices(log);
                if slice_a.is_empty() && slice_b.is_empty() {
                    continue;
                }
                for &idx in slice_a.iter().chain(slice_b.iter()) {
                    let meta = &self.metas[idx.0 as usize];
                    if !meta.subscribed_topics.is_empty()
                        && !meta.subscribed_topics.contains(&topic0)
                    {
                        continue;
                    }
                    let pool = working
                        .entry(idx)
                        .or_insert_with(|| next_pools[idx.0 as usize].clone_box());
                    match pool.apply_log(log, &effective_block) {
                        VenueDeltaOutcome::Ignored => {}
                        VenueDeltaOutcome::Updated { event_tag } => {
                            if !outcome.updated_pools.contains(&idx) {
                                outcome.updated_pools.push(idx);
                            }
                            if !commit_indices.contains(&idx) {
                                commit_indices.push(idx);
                            }
                            if pool.is_authoritative_log_event(event_tag)
                                && pool.is_ready()
                                && next_stale[idx.0 as usize]
                            {
                                Arc::make_mut(&mut next_stale)[idx.0 as usize] = false;
                            }
                        }
                        VenueDeltaOutcome::NeedsRpcRefresh(reason) => {
                            if !next_stale[idx.0 as usize] {
                                Arc::make_mut(&mut next_stale)[idx.0 as usize] = true;
                            }
                            if !commit_indices.contains(&idx) {
                                commit_indices.push(idx);
                            }
                            outcome.rpc_refresh_needed.push((idx, reason));
                        }
                    }
                }
            }

            if !commit_indices.is_empty() {
                let slice = Arc::make_mut(&mut next_pools);
                for &idx in &commit_indices {
                    if let Some(boxed) = working.remove(&idx) {
                        slice[idx.0 as usize] = Arc::from(boxed);
                    }
                }
            }
        }
        if let Some(overlay_mut) = self.mid_block.get_mut(&proposal_key) {
            overlay_mut.block_number = effective_block.block_number;
            overlay_mut.block_timestamp = effective_block.timestamp;
            overlay_mut.base_fee_wei = effective_block.base_fee_wei;
            overlay_mut.pools = next_pools;
            overlay_mut.stale_flags = next_stale;
            if let Some(ti) = tx_index {
                overlay_mut.last_tx_index = Some(ti);
            }
        }
        if let Some(ti) = tx_index
            && let Some(anchor_mut) = self.mid_block_anchors.get_mut(&proposal_key)
        {
            anchor_mut.last_tx_index = Some(ti);
        }
        outcome
    }

    #[inline]
    fn matching_pool_slices(&self, log: &ChainLog) -> (&[PoolIdx], &[PoolIdx]) {
        if log.topics.len() >= 2 {
            let standalone = self
                .standalone_addr_to_pools
                .get(&log.address)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let singletons = self
                .singleton_to_pools
                .get(&(log.address, log.topics[1]))
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            (standalone, singletons)
        } else {
            let all = self
                .addr_to_pools
                .get(&log.address)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            (all, &[])
        }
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
                let buf = self
                    .buffered_storage
                    .get_or_insert(pk, self.cfg.max_buffered_proposals);
                if buf.len() < self.cfg.max_buffered_storage_per_proposal {
                    buf.push((block_number, update));
                }
                if let Some(overlay) = self.mid_block.get_mut(&pk)
                    && !overlay.invalidated
                    && let Some(candidates) = self.addr_to_pools.get(&update.address)
                {
                    let block_ctx = BlockContext {
                        block_number,
                        proposal_key: Some(pk),
                        timestamp: overlay.block_timestamp,
                        base_fee_wei: overlay.base_fee_wei,
                    };
                    for &idx in candidates {
                        let mut cloned = overlay.pools[idx.0 as usize].clone_box();
                        match cloned.apply_storage_update(&update, &block_ctx) {
                            VenueDeltaOutcome::Ignored => {}
                            VenueDeltaOutcome::Updated { .. } => {
                                Arc::make_mut(&mut overlay.pools)[idx.0 as usize] =
                                    Arc::from(cloned);
                            }
                            VenueDeltaOutcome::NeedsRpcRefresh(_) => {
                                Arc::make_mut(&mut overlay.stale_flags)[idx.0 as usize] = true;
                                if !cloned.is_ready() {
                                    Arc::make_mut(&mut overlay.pools)[idx.0 as usize] =
                                        Arc::from(cloned);
                                }
                            }
                        }
                    }
                }
                return VenueBlockApplyOutcome::default();
            }
        } else if self.active_key.is_some()
            && block_number > 0
            && block_number != self.active_block_number
        {
            // Ignore ambiguous unkeyed storage writes from a different height so they cannot
            // corrupt the active proposal.
            return VenueBlockApplyOutcome::default();
        }

        let is_active = target_key.is_none() || target_key == self.active_key;
        let prev_active = Arc::clone(&self.active_pools);
        let (mut pools, mut stale_flags, ts) = if let Some(pk) = target_key
            && let Some(node) = self.nodes.get(&pk)
        {
            (
                Arc::clone(&node.pools),
                Arc::clone(&node.stale_flags),
                node.block_timestamp,
            )
        } else {
            (
                Arc::clone(&self.active_pools),
                Arc::clone(&self.active_stale),
                self.active_timestamp,
            )
        };
        let block_ctx = BlockContext {
            block_number,
            proposal_key: target_key.or(self.active_key),
            timestamp: ts,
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
            &mut stale_flags,
            &update,
            &block_ctx,
            &mut mutated_set,
            &mut outcome,
            check_hooks.then_some(&mut hook_events),
        );

        if outcome.updated_pools.is_empty() && outcome.rpc_refresh_needed.is_empty() {
            return outcome;
        }
        // Persist storage writes & invalidations onto the target (or active) proposal node so
        // subsequent child blocks inherit them across CoW extensions.
        if let Some(pk) = target_key.or(self.active_key)
            && let Some(node) = self.nodes.get_mut(&pk)
        {
            node.pools = Arc::clone(&pools);
            node.stale_flags = Arc::clone(&stale_flags);
        }
        if is_active {
            self.active_pools = pools;
            self.active_stale = stale_flags;
            self.bump_and_publish();
            for (idx, cause) in hook_events {
                let transition = PoolTransition {
                    pool_idx: idx,
                    pool_key: self.metas[idx.0 as usize].key,
                    block_number,
                    block_timestamp: ts,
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
    /// Enforces fork provenance, monotonic height, and authoritative-refresh guarantees:
    /// - Responses tagged with a `proposal_key` MUST lie on the active proposal lineage (either
    ///   matching `active_key` or an active ancestor whose pool state has not since been mutated
    ///   by a newer descendant delta; inactive siblings, pruned descendants, and rejected
    ///   proposals are discarded).
    /// - Responses older than the pool's `last_updated_block()` are discarded even while stale so
    ///   late ancestor polls can never erase newer swap/storage deltas.
    /// - Post-gap staleness clears ONLY when [`VenuePool::is_authoritative_rpc_refresh`] confirms
    ///   the response refreshed complete pricing/liquidity state (never on static metadata reads).
    /// - Definite validation/decoding errors from `apply_rpc_responses` fail closed immediately,
    ///   marking the pool stale and publishing to concurrent readers before returning `Err`.
    pub fn apply_rpc_responses(
        &mut self,
        pool_key: PoolKey,
        block: &BlockContext,
        responses: &[(u32, Vec<u8>)],
        now_ms: u64,
    ) -> Result<bool> {
        if let Some(pk) = block.proposal_key {
            if self.rejected_keys.contains(&pk) {
                return Ok(false);
            }
            let Some(active_k) = self.active_key else {
                return Ok(false);
            };
            if !self.nodes.contains_key(&pk) || !self.is_contiguous_descendant(active_k, pk) {
                return Ok(false);
            }
        }
        let idx = self
            .index_of(pool_key)
            .ok_or_else(|| anyhow!("unknown pool key {pool_key:?}"))?;
        let prev_pool = Arc::clone(&self.active_pools[idx.0 as usize]);
        let was_stale = self.is_pool_stale(idx);
        let prev_updated = prev_pool.last_updated_block();
        if prev_updated > 0 && block.block_number < prev_updated {
            if was_stale {
                let ps = &mut self.poll_states[idx.0 as usize];
                ps.needs_refresh = true;
                ps.last_polled_ms = 0;
            }
            return Ok(false);
        }
        if !self.snapshot_covers_registration(idx, block) {
            if was_stale {
                let ps = &mut self.poll_states[idx.0 as usize];
                ps.needs_refresh = true;
                ps.last_polled_ms = 0;
            }
            return Ok(false);
        }
        if let Some(pk) = block.proposal_key
            && let Some(origin) = self.nodes.get(&pk)
            && !Arc::ptr_eq(&origin.pools[idx.0 as usize], &prev_pool)
        {
            if was_stale {
                let ps = &mut self.poll_states[idx.0 as usize];
                ps.needs_refresh = true;
                ps.last_polled_ms = 0;
            }
            return Ok(false);
        }
        if was_stale
            && block.proposal_key.is_none()
            && block.block_number > 0
            && block.block_number < self.active_block_number
        {
            return Ok(false);
        }

        let effective_block = if block.timestamp == 0 {
            let ts = block
                .proposal_key
                .and_then(|pk| self.nodes.get(&pk))
                .map(|n| n.block_timestamp)
                .unwrap_or(self.active_timestamp);
            BlockContext {
                timestamp: ts,
                ..*block
            }
        } else {
            *block
        };

        let mut cloned = prev_pool.clone_box();
        let changed = match cloned.apply_rpc_responses(responses, &effective_block) {
            Ok(c) => c,
            Err(err) => {
                let ps = &mut self.poll_states[idx.0 as usize];
                ps.last_polled_block = effective_block.block_number;
                ps.last_polled_ms = now_ms;
                ps.needs_refresh = true;
                let updated: Arc<dyn VenuePool> = if !cloned.is_ready() {
                    Arc::from(cloned)
                } else {
                    Arc::clone(&prev_pool)
                };
                self.commit_pool_update_on_lineage(
                    idx,
                    &prev_pool,
                    &updated,
                    true,
                    effective_block.proposal_key,
                );
                self.bump_and_publish();
                return Err(err);
            }
        };
        let now_ready = cloned.is_ready();
        let authoritative = cloned.is_authoritative_rpc_refresh(responses);
        let new_stale = if was_stale {
            !(now_ready && authoritative)
        } else {
            !now_ready
        };
        let ps = &mut self.poll_states[idx.0 as usize];
        ps.last_polled_block = effective_block.block_number;
        ps.last_polled_ms = now_ms;
        ps.needs_refresh = new_stale || !now_ready;

        let stale_changed = was_stale != new_stale;
        if !changed && !stale_changed {
            return Ok(false);
        }
        let updated: Arc<dyn VenuePool> = Arc::from(cloned);
        self.commit_pool_update_on_lineage(
            idx,
            &prev_pool,
            &updated,
            new_stale,
            effective_block.proposal_key,
        );
        if updated.metadata().tokens != self.metas[idx.0 as usize].tokens {
            self.sync_metadata_and_pair_index();
        }
        self.bump_and_publish();

        if changed && self.hooks.has_hooks_for(idx) {
            let transition = PoolTransition {
                pool_idx: idx,
                pool_key,
                block_number: effective_block.block_number,
                block_timestamp: effective_block.timestamp,
                proposal_key: effective_block.proposal_key.or(self.active_key),
                cause: TriggerCause::RpcSnapshot,
                prev: Some(prev_pool.as_ref()),
                current: updated.as_ref(),
                overrides: &self.overrides,
            };
            self.hooks.evaluate_state(&transition);
        }
        Ok(true)
    }

    /// Applies a batch of RPC response payloads for multiple pools pinned to the same `block`,
    /// decoding distinct pools concurrently via this store's [`ComputePool`] and committing the
    /// entire wave in a single Copy-on-Write snapshot publication.
    ///
    /// Preserves all active-lineage, monotonic-height, registration-coverage, and fail-closed
    /// decoding invariants of [`Self::apply_rpc_responses`].
    pub fn apply_rpc_responses_batch(
        &mut self,
        block: &BlockContext,
        updates: &[VenueRpcPoolUpdate],
        now_ms: u64,
    ) -> Vec<(PoolKey, Result<bool>)> {
        if updates.is_empty() {
            return Vec::new();
        }
        if updates.len() == 1 {
            let (k, resps) = &updates[0];
            return vec![(*k, self.apply_rpc_responses(*k, block, resps, now_ms))];
        }
        if let Some(pk) = block.proposal_key {
            if self.rejected_keys.contains(&pk) {
                return updates.iter().map(|(k, _)| (*k, Ok(false))).collect();
            }
            let Some(active_k) = self.active_key else {
                return updates.iter().map(|(k, _)| (*k, Ok(false))).collect();
            };
            if !self.nodes.contains_key(&pk) || !self.is_contiguous_descendant(active_k, pk) {
                return updates.iter().map(|(k, _)| (*k, Ok(false))).collect();
            }
        }

        let effective_block = if block.timestamp == 0 {
            let ts = block
                .proposal_key
                .and_then(|pk| self.nodes.get(&pk))
                .map(|n| n.block_timestamp)
                .unwrap_or(self.active_timestamp);
            BlockContext {
                timestamp: ts,
                ..*block
            }
        } else {
            *block
        };

        struct RpcDecodeJob<'a> {
            out_pos: usize,
            idx: PoolIdx,
            pool_key: PoolKey,
            prev_pool: Arc<dyn VenuePool>,
            cloned: Box<dyn VenuePool>,
            was_stale: bool,
            responses: &'a [(u32, Vec<u8>)],
            result: Option<Result<(bool, bool, bool)>>,
        }

        let mut results: Vec<Option<(PoolKey, Result<bool>)>> =
            (0..updates.len()).map(|_| None).collect();
        let mut seen_pools: HashSet<PoolIdx> = HashSet::with_capacity(updates.len());
        let mut duplicate_positions: Vec<usize> = Vec::new();
        let mut jobs: Vec<RpcDecodeJob<'_>> = Vec::with_capacity(updates.len());

        for (out_pos, (pool_key, responses)) in updates.iter().enumerate() {
            let Some(idx) = self.index_of(*pool_key) else {
                results[out_pos] = Some((*pool_key, Err(anyhow!("unknown pool key {pool_key:?}"))));
                continue;
            };
            if !seen_pools.insert(idx) {
                duplicate_positions.push(out_pos);
                continue;
            }
            let prev_pool = Arc::clone(&self.active_pools[idx.0 as usize]);
            let was_stale = self.is_pool_stale(idx);
            let prev_updated = prev_pool.last_updated_block();
            if prev_updated > 0 && block.block_number < prev_updated {
                if was_stale {
                    let ps = &mut self.poll_states[idx.0 as usize];
                    ps.needs_refresh = true;
                    ps.last_polled_ms = 0;
                }
                results[out_pos] = Some((*pool_key, Ok(false)));
                continue;
            }
            if !self.snapshot_covers_registration(idx, block) {
                if was_stale {
                    let ps = &mut self.poll_states[idx.0 as usize];
                    ps.needs_refresh = true;
                    ps.last_polled_ms = 0;
                }
                results[out_pos] = Some((*pool_key, Ok(false)));
                continue;
            }
            if let Some(pk) = block.proposal_key
                && let Some(origin) = self.nodes.get(&pk)
                && !Arc::ptr_eq(&origin.pools[idx.0 as usize], &prev_pool)
            {
                if was_stale {
                    let ps = &mut self.poll_states[idx.0 as usize];
                    ps.needs_refresh = true;
                    ps.last_polled_ms = 0;
                }
                results[out_pos] = Some((*pool_key, Ok(false)));
                continue;
            }
            if was_stale
                && block.proposal_key.is_none()
                && block.block_number > 0
                && block.block_number < self.active_block_number
            {
                results[out_pos] = Some((*pool_key, Ok(false)));
                continue;
            }
            jobs.push(RpcDecodeJob {
                out_pos,
                idx,
                pool_key: *pool_key,
                cloned: prev_pool.clone_box(),
                prev_pool,
                was_stale,
                responses: responses.as_slice(),
                result: None,
            });
        }

        // Decode all eligible distinct pools concurrently across ComputePool.
        self.compute.par_for_each_mut(&mut jobs, |_, job| {
            let res = job
                .cloned
                .apply_rpc_responses(job.responses, &effective_block)
                .map(|changed| {
                    let now_ready = job.cloned.is_ready();
                    let authoritative = job.cloned.is_authoritative_rpc_refresh(job.responses);
                    (changed, now_ready, authoritative)
                });
            job.result = Some(res);
        });

        let mut any_published = false;
        let mut need_meta_sync = false;
        let mut hook_commits: Vec<RpcHookCommit> = Vec::new();

        for job in jobs {
            let idx = job.idx;
            let i = idx.0 as usize;
            match job.result.expect("every rpc decode job evaluated") {
                Err(err) => {
                    let ps = &mut self.poll_states[i];
                    ps.last_polled_block = effective_block.block_number;
                    ps.last_polled_ms = now_ms;
                    ps.needs_refresh = true;
                    let updated: Arc<dyn VenuePool> = if !job.cloned.is_ready() {
                        Arc::from(job.cloned)
                    } else {
                        Arc::clone(&job.prev_pool)
                    };
                    self.commit_pool_update_on_lineage(
                        idx,
                        &job.prev_pool,
                        &updated,
                        true,
                        effective_block.proposal_key,
                    );
                    any_published = true;
                    results[job.out_pos] = Some((job.pool_key, Err(err)));
                }
                Ok((changed, now_ready, authoritative)) => {
                    let new_stale = if job.was_stale {
                        !(now_ready && authoritative)
                    } else {
                        !now_ready
                    };
                    let ps = &mut self.poll_states[i];
                    ps.last_polled_block = effective_block.block_number;
                    ps.last_polled_ms = now_ms;
                    ps.needs_refresh = new_stale || !now_ready;

                    let stale_changed = job.was_stale != new_stale;
                    if !changed && !stale_changed {
                        results[job.out_pos] = Some((job.pool_key, Ok(false)));
                        continue;
                    }
                    let updated: Arc<dyn VenuePool> = Arc::from(job.cloned);
                    self.commit_pool_update_on_lineage(
                        idx,
                        &job.prev_pool,
                        &updated,
                        new_stale,
                        effective_block.proposal_key,
                    );
                    if updated.metadata().tokens != self.metas[i].tokens {
                        need_meta_sync = true;
                    }
                    any_published = true;
                    if changed && self.hooks.has_hooks_for(idx) {
                        hook_commits.push((idx, job.pool_key, job.prev_pool, updated));
                    }
                    results[job.out_pos] = Some((job.pool_key, Ok(true)));
                }
            }
        }

        if need_meta_sync {
            self.sync_metadata_and_pair_index();
        }
        if any_published {
            self.bump_and_publish();
        }
        for (idx, pool_key, prev_pool, updated) in hook_commits {
            let transition = PoolTransition {
                pool_idx: idx,
                pool_key,
                block_number: effective_block.block_number,
                block_timestamp: effective_block.timestamp,
                proposal_key: effective_block.proposal_key.or(self.active_key),
                cause: TriggerCause::RpcSnapshot,
                prev: Some(prev_pool.as_ref()),
                current: updated.as_ref(),
                overrides: &self.overrides,
            };
            self.hooks.evaluate_state(&transition);
        }

        // Apply any duplicate updates for an already-seen pool sequentially in original order.
        for pos in duplicate_positions {
            let (pool_key, responses) = &updates[pos];
            results[pos] = Some((
                *pool_key,
                self.apply_rpc_responses(*pool_key, block, responses, now_ms),
            ));
        }

        results
            .into_iter()
            .map(|r| r.expect("every batch item resolved"))
            .collect()
    }

    /// Replaces a registered pool with an externally bootstrapped authoritative snapshot (e.g.,
    /// after an out-of-band storage traversal or tick-lens batch), clearing post-gap staleness iff
    /// `pool.is_ready()` while enforcing the same active-lineage and monotonic-height guarantees
    /// as [`Self::apply_rpc_responses`].
    pub fn update_pool_snapshot(
        &mut self,
        pool_key: PoolKey,
        pool: Box<dyn VenuePool>,
        block: &BlockContext,
        now_ms: u64,
    ) -> Result<bool> {
        if pool.metadata().key != pool_key {
            bail!(
                "replacement pool key {:?} does not match target {:?}",
                pool.metadata().key,
                pool_key
            );
        }
        if let Some(pk) = block.proposal_key {
            if self.rejected_keys.contains(&pk) {
                return Ok(false);
            }
            let Some(active_k) = self.active_key else {
                return Ok(false);
            };
            if !self.nodes.contains_key(&pk) || !self.is_contiguous_descendant(active_k, pk) {
                return Ok(false);
            }
        }
        let idx = self
            .index_of(pool_key)
            .ok_or_else(|| anyhow!("unknown pool key {pool_key:?}"))?;
        let prev_pool = Arc::clone(&self.active_pools[idx.0 as usize]);
        let was_stale = self.is_pool_stale(idx);
        let prev_updated = prev_pool.last_updated_block();
        if prev_updated > 0 && block.block_number < prev_updated {
            return Ok(false);
        }
        if !self.snapshot_covers_registration(idx, block) {
            return Ok(false);
        }
        if let Some(pk) = block.proposal_key
            && let Some(origin) = self.nodes.get(&pk)
            && !Arc::ptr_eq(&origin.pools[idx.0 as usize], &prev_pool)
        {
            return Ok(false);
        }
        if was_stale
            && block.proposal_key.is_none()
            && block.block_number > 0
            && block.block_number < self.active_block_number
        {
            return Ok(false);
        }
        let now_ready = pool.is_ready();
        let new_stale = !now_ready;
        let ps = &mut self.poll_states[idx.0 as usize];
        ps.last_polled_block = block.block_number;
        ps.last_polled_ms = now_ms;
        ps.needs_refresh = new_stale;

        let updated: Arc<dyn VenuePool> = Arc::from(pool);
        self.commit_pool_update_on_lineage(idx, &prev_pool, &updated, new_stale, block.proposal_key);
        if updated.metadata().tokens != self.metas[idx.0 as usize].tokens {
            self.sync_metadata_and_pair_index();
        }
        self.bump_and_publish();

        if self.hooks.has_hooks_for(idx) {
            let ts = if block.timestamp > 0 {
                block.timestamp
            } else {
                self.active_timestamp
            };
            let transition = PoolTransition {
                pool_idx: idx,
                pool_key,
                block_number: block.block_number,
                block_timestamp: ts,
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

    /// Registers a pool if not yet present (using [`VenuePool::clone_uninitialized`] to keep
    /// cached proposals isolated) and hydrates it via [`Self::update_pool_snapshot`] in one call.
    ///
    /// Eliminates the need for off-thread hydrators to construct and carry separate uninitialized
    /// and hydrated `Box<dyn VenuePool>` instances. Returns `(idx, snapshot_applied)`:
    /// - When `snapshot_applied == false` (for example, if `block.proposal_key` shifted or was
    ///   rejected while the snapshot RPC was in flight), the newly registered slot remains safely
    ///   marked stale across all cached proposals and appears in [`Self::stale_pools`] /
    ///   [`Self::pools_needing_snapshot_recovery`] so the caller can re-hydrate it at the new tip.
    pub fn register_and_hydrate_pool(
        &mut self,
        pool: Box<dyn VenuePool>,
        block: &BlockContext,
        now_ms: u64,
    ) -> Result<(PoolIdx, bool)> {
        let pool_key = pool.metadata().key;
        if let Some(idx) = self.index_of(pool_key) {
            let applied = self.update_pool_snapshot(pool_key, pool, block, now_ms)?;
            return Ok((idx, applied));
        }
        if !pool.has_branch_state() {
            let idx = self.register_pool(pool)?;
            return Ok((idx, false));
        }
        let blank = pool.clone_uninitialized().ok_or_else(|| {
            anyhow!(
                "pool {:?} does not implement VenuePool::clone_uninitialized(); register an \
                 uninitialized shell via register_pool before calling update_pool_snapshot",
                pool_key
            )
        })?;
        if blank.has_branch_state() {
            bail!(
                "VenuePool::clone_uninitialized() for {:?} returned a stateful pool",
                pool_key
            );
        }
        if blank.metadata().key != pool_key {
            bail!(
                "VenuePool::clone_uninitialized() returned mismatched key {:?} (expected {:?})",
                blank.metadata().key,
                pool_key
            );
        }
        let idx = self.register_pool(blank)?;
        let applied = self.update_pool_snapshot(pool_key, pool, block, now_ms)?;
        Ok((idx, applied))
    }

    /// Returns `true` iff `block` is either pinned directly to the active tip OR lies at or after
    /// the proposal where `idx` was registered (ensuring every intervening block between `block`
    /// and `active_key` was actually processed while this slot existed in the store).
    fn snapshot_covers_registration(&self, idx: PoolIdx, block: &BlockContext) -> bool {
        let ps = self.poll_states[idx.0 as usize];
        if let Some(pk) = block.proposal_key {
            if Some(pk) == self.active_key {
                return true;
            }
            match ps.registered_at_proposal {
                None => true,
                Some(reg_pk) if self.nodes.contains_key(&reg_pk) => {
                    pk == reg_pk || self.is_contiguous_descendant(pk, reg_pk)
                }
                Some(_) => {
                    let block_num = self
                        .nodes
                        .get(&pk)
                        .map_or(block.block_number, |n| n.block_number);
                    block_num >= ps.registered_at_block
                }
            }
        } else {
            self.active_block_number == 0
                || block.block_number >= self.active_block_number
                || block.block_number >= ps.registered_at_block
        }
    }

    fn commit_pool_update_on_lineage(
        &mut self,
        idx: PoolIdx,
        prev_pool: &Arc<dyn VenuePool>,
        updated: &Arc<dyn VenuePool>,
        new_stale: bool,
        stop_key: Option<ProposalKey>,
    ) {
        if !Arc::ptr_eq(&self.active_pools[idx.0 as usize], updated) {
            Arc::make_mut(&mut self.active_pools)[idx.0 as usize] = Arc::clone(updated);
        }
        if self.active_stale[idx.0 as usize] != new_stale {
            Arc::make_mut(&mut self.active_stale)[idx.0 as usize] = new_stale;
        }
        let stop_at = stop_key.or(self.active_key);
        let mut cursor = self.active_key;
        let mut hops = 0usize;
        while let Some(k) = cursor {
            if hops > self.nodes.len() {
                break;
            }
            let parent = if let Some(node) = self.nodes.get_mut(&k) {
                if Arc::ptr_eq(&node.pools[idx.0 as usize], prev_pool) {
                    if !Arc::ptr_eq(&node.pools[idx.0 as usize], updated) {
                        Arc::make_mut(&mut node.pools)[idx.0 as usize] = Arc::clone(updated);
                    }
                    if node.stale_flags[idx.0 as usize] != new_stale {
                        Arc::make_mut(&mut node.stale_flags)[idx.0 as usize] = new_stale;
                    }
                }
                node.parent
            } else {
                None
            };
            if Some(k) == stop_at {
                break;
            }
            cursor = parent;
            hops += 1;
        }
        if !self.mid_block.is_empty() {
            let matching_overlays: Vec<ProposalKey> = self
                .mid_block
                .iter()
                .filter_map(|(&ok, overlay)| {
                    if overlay.invalidated {
                        return None;
                    }
                    let parent_matches = match (overlay.parent, stop_at) {
                        (Some(op), Some(sa)) => self.is_contiguous_descendant(op, sa),
                        (None, None) => true,
                        _ => false,
                    };
                    (parent_matches && Arc::ptr_eq(&overlay.pools[idx.0 as usize], prev_pool))
                        .then_some(ok)
                })
                .collect();
            for ok in matching_overlays {
                if let Some(overlay) = self.mid_block.get_mut(&ok) {
                    if !Arc::ptr_eq(&overlay.pools[idx.0 as usize], updated) {
                        Arc::make_mut(&mut overlay.pools)[idx.0 as usize] = Arc::clone(updated);
                    }
                    if overlay.stale_flags[idx.0 as usize] != new_stale {
                        Arc::make_mut(&mut overlay.stale_flags)[idx.0 as usize] = new_stale;
                    }
                }
            }
        }
    }

    /// Rejects a proposal identified by `(block_number, block_hash, proposal_id)`, resolving
    /// hash-only rejections cleanly even when nodes are keyed by a distinct `proposal_id`.
    pub fn reject_proposal_by_ref(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> VenueRollbackOutcome {
        let key = self
            .resolve_proposal_key(block_number, block_hash, proposal_id)
            .or_else(|| ProposalKey::from_id_or_hash(proposal_id, block_hash));
        if let Some(key) = key {
            let id = proposal_id
                .filter(|id| *id != [0; 32])
                .map(ProposalKey)
                .unwrap_or(key);
            self.rejected_keys
                .record_with_hash(id, block_hash, self.cfg.max_proposals);
            self.reject_proposal(key)
        } else {
            VenueRollbackOutcome::InactivePruned { pruned_count: 0 }
        }
    }

    /// Prunes a rejected speculative proposal (and all its descendants), rolling back active pool
    /// state atomically via an O(1) `Arc` swap to the nearest surviving ancestor if the active
    /// branch was affected while leaving valid sibling branches untouched.
    pub fn reject_proposal(&mut self, key: ProposalKey) -> VenueRollbackOutcome {
        let hash = self.nodes.get(&key).map_or([0; 32], |n| n.block_hash);
        self.rejected_keys
            .record_with_hash(key, hash, self.cfg.max_proposals);
        self.buffered_storage.remove(&key);
        if !self.mid_block.is_empty() {
            self.mid_block.remove(&key);
        }
        if !self.mid_block_anchors.is_empty() {
            self.mid_block_anchors.remove(&key);
        }
        self.mid_block_invalidated.remove(&key);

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
        for &k in &to_prune {
            let hash = self.nodes.get(&k).map_or([0; 32], |n| n.block_hash);
            self.rejected_keys
                .record_with_hash(k, hash, self.cfg.max_proposals);
            self.nodes.remove(&k);
            self.buffered_storage.remove(&k);
            self.mid_block_invalidated.remove(&k);
        }
        if !self.mid_block.is_empty() {
            self.mid_block
                .retain(|k, o| !to_prune.contains(k) && !o.parent.is_some_and(|p| to_prune.contains(&p)));
        }
        if !self.mid_block_anchors.is_empty() {
            self.mid_block_anchors
                .retain(|k, a| !to_prune.contains(k) && !a.parent_key.is_some_and(|p| to_prune.contains(&p)));
        }

        if !active_affected {
            return VenueRollbackOutcome::InactivePruned { pruned_count };
        }

        if let Some(parent_k) = surviving_parent
            && let Some(parent_node) = self.nodes.get(&parent_k).cloned()
        {
            for ps in &mut self.poll_states {
                if ps.registered_at_proposal.is_some_and(|rp| to_prune.contains(&rp)) {
                    ps.registered_at_proposal = Some(parent_node.key);
                    ps.registered_at_block = parent_node.block_number;
                }
            }
            self.active_key = Some(parent_node.key);
            self.active_block_number = parent_node.block_number;
            self.active_timestamp = parent_node.block_timestamp;
            self.active_pools = Arc::clone(&parent_node.pools);
            self.active_stale = Arc::clone(&parent_node.stale_flags);
            self.sync_metadata_and_pair_index();
            self.bump_and_publish();
            self.fire_branch_change_hooks(&prev_active, TriggerCause::Rollback, &[]);
            return VenueRollbackOutcome::RolledBack {
                pruned_count,
                new_tip: parent_node.key,
                new_block_number: parent_node.block_number,
            };
        }

        // No surviving cached ancestor: clear active tip, mark all pools stale fail-closed, and
        // publish immediately so concurrent snapshot readers never serve the rejected fork.
        self.active_key = None;
        self.active_block_number = 0;
        self.active_timestamp = 0;
        Arc::make_mut(&mut self.active_stale).fill(true);
        for (i, ps) in self.poll_states.iter_mut().enumerate() {
            if ps.registered_at_proposal.is_some_and(|rp| to_prune.contains(&rp)) {
                ps.registered_at_proposal = None;
                ps.registered_at_block = 0;
            }
            if !self.retired[i] {
                ps.needs_refresh = true;
                ps.last_polled_ms = 0;
            }
        }
        self.bump_and_publish();
        VenueRollbackOutcome::NoSurvivingAncestor { pruned_count }
    }

    /// Promotes a finalized proposal identified by `(block_number, block_hash, proposal_id)`,
    /// resolving hash-only finalizations cleanly even when nodes are keyed by `proposal_id`.
    pub fn finalize_proposal_by_ref(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> VenueFinalizationOutcome {
        if let Some(resolved) = self.resolve_proposal_key(block_number, block_hash, proposal_id) {
            return self.finalize_proposal(resolved, block_number);
        }
        let fallback = proposal_id
            .filter(|id| *id != [0u8; 32])
            .or((block_hash != [0u8; 32]).then_some(block_hash))
            .map(ProposalKey)
            .unwrap_or(ProposalKey([0u8; 32]));
        self.finalize_proposal(fallback, block_number)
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
            if !self.mid_block.is_empty() {
                self.mid_block
                    .retain(|&k, o| k != key && o.block_number > self.finalized_block);
            }
            if !self.mid_block_anchors.is_empty() {
                self.mid_block_anchors
                    .retain(|&k, a| k != key && a.block_number > self.finalized_block);
            }
            return VenueFinalizationOutcome::Unchanged;
        };

        let active_descends = self.active_key.is_some_and(|ak| self.is_descendant(ak, key));
        let outcome = if active_descends {
            VenueFinalizationOutcome::Unchanged
        } else {
            let prev_active = Arc::clone(&self.active_pools);
            self.active_key = Some(fin_node.key);
            self.active_block_number = fin_node.block_number;
            self.active_timestamp = fin_node.block_timestamp;
            self.active_pools = Arc::clone(&fin_node.pools);
            self.active_stale = Arc::clone(&fin_node.stale_flags);
            self.sync_metadata_and_pair_index();
            self.bump_and_publish();
            self.fire_branch_change_hooks(&prev_active, TriggerCause::BranchSwitch, &[]);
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
        if !self.mid_block.is_empty() {
            self.mid_block.retain(|&k, o| {
                k != key
                    && o.block_number > self.finalized_block
                    && o.parent.is_none_or(|p| keep.contains(&p))
            });
        }
        if !self.mid_block_anchors.is_empty() {
            self.mid_block_anchors.retain(|&k, a| {
                k != key
                    && a.block_number > self.finalized_block
                    && a.parent_key.is_none_or(|p| keep.contains(&p))
            });
        }
        if let Some(fin) = self.nodes.get_mut(&key) {
            fin.parent = None;
        }
        outcome
    }

    /// Returns all pools that currently require an `eth_call` poll (either due to `NeedsRpcRefresh`
    /// / staleness / uninitialized state, or because their configured [`UpdateMode`] interval elapsed).
    pub fn pools_due_for_rpc_poll(&self, current_block: u64, now_ms: u64) -> Vec<PoolPollRequest> {
        let mut out = Vec::new();
        for (i, meta) in self.metas.iter().enumerate() {
            if self.retired[i] {
                continue;
            }
            let ps = self.poll_states[i];
            let pool = &self.active_pools[i];
            let is_stale = self.active_stale.get(i).copied().unwrap_or(false);
            let due = if ps.needs_refresh || is_stale || !pool.is_ready() {
                // Respect a tiny min_interval guard only if already polled recently.
                ps.last_polled_ms == 0 || now_ms.saturating_sub(ps.last_polled_ms) >= 150
            } else {
                match pool.metadata().update_mode {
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
        for (i, ps) in self.poll_states.iter_mut().enumerate() {
            if !self.retired[i] {
                ps.needs_refresh = true;
            }
        }
    }

    // ── Internal Helpers ─────────────────────────────────────────────────────────────────────────

    #[allow(clippy::too_many_arguments)]
    fn apply_storage_to_vec(
        &mut self,
        pools: &mut Arc<Vec<Arc<dyn VenuePool>>>,
        stale_flags: &mut Arc<Vec<bool>>,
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
                    if !stale_flags[idx.0 as usize] {
                        Arc::make_mut(stale_flags)[idx.0 as usize] = true;
                    }
                    if !cloned.is_ready() {
                        Arc::make_mut(pools)[idx.0 as usize] = Arc::from(cloned);
                    }
                    if let Some(ps) = self.poll_states.get_mut(idx.0 as usize) {
                        ps.needs_refresh = true;
                        ps.last_polled_ms = 0;
                    }
                    outcome.rpc_refresh_needed.push((idx, reason));
                }
            }
        }
    }

    fn resolve_contiguous_parent_key(&self, head: &ChainBlockHead) -> (Option<ProposalKey>, bool) {
        if self.nodes.is_empty() {
            return (None, false);
        }
        // Duplicate/re-delivered known node preserves its existing parent without flagging a gap.
        let key = ProposalKey::from_head(head);
        if let Some(existing) = self.nodes.get(&key) {
            return (existing.parent, false);
        }
        if let Some(ph) = head.parent_hash
            && ph != [0u8; 32]
        {
            let pk = ProposalKey(ph);
            if let Some(node) = self.nodes.get(&pk) {
                let gap = head.block_number != node.block_number.saturating_add(1);
                return (Some(pk), gap);
            }
            if let Some(found) = self
                .nodes
                .values()
                .filter(|n| n.block_hash == ph && n.block_number < head.block_number)
                .max_by_key(|n| n.seq)
            {
                let gap = head.block_number != found.block_number.saturating_add(1);
                return (Some(found.key), gap);
            }
            // Explicit non-zero `parent_hash` not found in our cached DAG: unlinked gap / fork.
            return (self.resolve_fallback_parent_key(head), true);
        }
        // No explicit `parent_hash`: require a contiguous parent at `head.block_number - 1`.
        if let Some(ak) = self.active_key
            && let Some(an) = self.nodes.get(&ak)
        {
            if an.block_number.saturating_add(1) == head.block_number {
                return (Some(ak), false);
            }
            if an.block_number == head.block_number
                && let Some(p) = an.parent
                && self
                    .nodes
                    .get(&p)
                    .is_some_and(|pn| pn.block_number.saturating_add(1) == head.block_number)
            {
                return (Some(p), false);
            }
        }
        if let Some(found) = self
            .nodes
            .values()
            .filter(|n| n.block_number.saturating_add(1) == head.block_number)
            .max_by_key(|n| n.seq)
        {
            return (Some(found.key), false);
        }
        (self.resolve_fallback_parent_key(head), true)
    }

    fn resolve_fallback_parent_key(&self, head: &ChainBlockHead) -> Option<ProposalKey> {
        if let Some(ak) = self.active_key
            && let Some(an) = self.nodes.get(&ak)
        {
            if an.block_number < head.block_number {
                return Some(ak);
            }
            if an.block_number == head.block_number {
                return an.parent;
            }
        }
        self.nodes
            .values()
            .filter(|n| n.block_number < head.block_number)
            .max_by_key(|n| (n.block_number, n.seq))
            .map(|n| n.key)
    }

    fn sync_metadata_and_pair_index(&mut self) {
        let mut changed = false;
        for (i, pool) in self.active_pools.iter().enumerate() {
            if self.retired[i] {
                continue;
            }
            let pool_tokens = &pool.metadata().tokens;
            if self.metas[i].tokens != *pool_tokens {
                self.metas[i].tokens = pool_tokens.clone();
                changed = true;
            }
        }
        if !changed {
            return;
        }
        let mut next_pairs: PairPoolIndex = HashMap::new();
        for (idx_u, meta) in self.metas.iter().enumerate() {
            if self.retired[idx_u] {
                continue;
            }
            let idx = PoolIdx(idx_u as u32);
            for (i, ti) in meta.tokens.iter().enumerate() {
                for (j, tj) in meta.tokens.iter().enumerate() {
                    if i != j {
                        let list = next_pairs.entry((ti.address, tj.address)).or_default();
                        if !list.contains(&idx) {
                            list.push(idx);
                        }
                    }
                }
            }
        }
        self.pair_to_pools = Arc::new(next_pairs);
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

    /// Like [`Self::is_descendant`], but refuses to traverse across an unlinked post-gap edge
    /// (`!node.linked_to_parent`) so pre-gap snapshots or RPC responses cannot bridge missed blocks.
    fn is_contiguous_descendant(&self, mut cursor: ProposalKey, ancestor: ProposalKey) -> bool {
        let mut hops = 0usize;
        while hops <= self.nodes.len() {
            if cursor == ancestor {
                return true;
            }
            let Some(node) = self.nodes.get(&cursor) else {
                return false;
            };
            if !node.linked_to_parent {
                return false;
            }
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
        exclude: &[PoolIdx],
    ) {
        if self.hooks.is_empty() {
            return;
        }
        for i in 0..self.active_pools.len() {
            if self.retired[i] {
                continue;
            }
            let idx = PoolIdx(i as u32);
            if exclude.contains(&idx) || !self.hooks.has_hooks_for(idx) {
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
                block_timestamp: self.active_timestamp,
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
            bus.latest.store(snap);
            bus.generation.store(self.generation, Ordering::Release);
        }
    }
}

struct PairQueryView<'a> {
    pools: &'a [Arc<dyn VenuePool>],
    stale_flags: &'a [bool],
    pair_to_pools: &'a PairPoolIndex,
    overrides: &'a OverridePipeline,
    active_clock: (u64, u64),
}

impl<'a> PairQueryView<'a> {
    #[inline]
    fn pools_for_pair(&self, token_in: [u8; 20], token_out: [u8; 20]) -> &'a [PoolIdx] {
        self.pair_to_pools
            .get(&(token_in, token_out))
            .map(Vec::as_slice)
            .unwrap_or(&[])
    }

    #[inline]
    fn is_pool_stale(&self, idx: PoolIdx) -> bool {
        self.stale_flags.get(idx.0 as usize).copied().unwrap_or(true)
    }

    #[inline]
    fn get_by_idx(&self, idx: PoolIdx) -> Option<&'a dyn VenuePool> {
        self.pools.get(idx.0 as usize).map(|p| p.as_ref())
    }

    fn best_quote_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
    ) -> Option<RankedVenueQuote> {
        self.best_quote_for_pair_with_pool(
            token_in,
            token_out,
            amount_in_raw,
            ctx,
            &ComputePool::inline(),
        )
    }

    fn best_quote_for_pair_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in_raw: u128,
        ctx: &QuoteContext,
        pool: &ComputePool,
    ) -> Option<RankedVenueQuote> {
        let candidates = self.pools_for_pair(token_in, token_out);
        if candidates.is_empty() {
            return None;
        }
        // Single-pair read-only quote evaluations can be sub-microsecond per pool (e.g. V2), so
        // scale the fan-out floor above `parallel_min_batch` (default 4 * 8 = 32 pools) to avoid
        // paying cross-core dispatch latency on small candidate lists.
        let min_batch = pool.parallel_min_batch().saturating_mul(8);
        let req = QuoteRequest::new(token_in, token_out, amount_in_raw, *ctx);
        pool.par_fold_reduce_with_min_batch(
            candidates.len(),
            min_batch,
            || None::<RankedVenueQuote>,
            |best, pos| {
                let idx = candidates[pos];
                if self.is_pool_stale(idx) {
                    return;
                }
                let Some(venue) = self.get_by_idx(idx) else {
                    return;
                };
                if !venue.is_ready() {
                    return;
                }
                if let Ok(quote) =
                    eval_quote_on(venue, false, self.active_clock, self.overrides, &req)
                    && quote.amount_out_raw > 0
                    && best.is_none_or(|b| quote.amount_out_raw > b.quote.amount_out_raw)
                {
                    *best = Some(RankedVenueQuote {
                        pool_idx: idx,
                        pool_key: venue.metadata().key,
                        quote,
                    });
                }
            },
            |a, b| match (a, b) {
                (Some(x), Some(y)) => {
                    if y.quote.amount_out_raw > x.quote.amount_out_raw
                        || (y.quote.amount_out_raw == x.quote.amount_out_raw
                            && y.pool_idx.0 < x.pool_idx.0)
                    {
                        Some(y)
                    } else {
                        Some(x)
                    }
                }
                (Some(x), None) => Some(x),
                (None, Some(y)) => Some(y),
                (None, None) => None,
            },
        )
    }

    fn curves_for_pair_unordered_into_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        pool: &ComputePool,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        out.clear();
        let candidates = self.pools_for_pair(token_in, token_out);
        if candidates.is_empty() {
            return;
        }
        let min_batch = pool.parallel_min_batch().saturating_mul(8);
        if !pool.is_parallel() || candidates.len() < min_batch {
            for &idx in candidates {
                if self.is_pool_stale(idx) {
                    continue;
                }
                let Some(venue) = self.get_by_idx(idx) else {
                    continue;
                };
                if !venue.is_ready() {
                    continue;
                }
                if let Ok(c) = eval_curve_on(
                    venue,
                    false,
                    self.active_clock,
                    self.overrides,
                    token_in,
                    token_out,
                    ctx,
                ) && c.r0 > 0.0
                    && c.max_input_raw > 0
                {
                    out.push((venue.metadata().key, c));
                }
            }
            return;
        }
        let collected = pool.par_fold_reduce_with_min_batch(
            candidates.len(),
            min_batch,
            Vec::new,
            |acc, pos| {
                let idx = candidates[pos];
                if self.is_pool_stale(idx) {
                    return;
                }
                let Some(venue) = self.get_by_idx(idx) else {
                    return;
                };
                if !venue.is_ready() {
                    return;
                }
                if let Ok(c) = eval_curve_on(
                    venue,
                    false,
                    self.active_clock,
                    self.overrides,
                    token_in,
                    token_out,
                    ctx,
                ) && c.r0 > 0.0
                    && c.max_input_raw > 0
                {
                    acc.push((venue.metadata().key, c));
                }
            },
            |mut a, b| {
                a.extend(b);
                a
            },
        );
        out.extend(collected);
    }

    fn curves_for_pair_into(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.curves_for_pair_into_with_pool(token_in, token_out, ctx, &ComputePool::inline(), out);
    }

    fn curves_for_pair_into_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        pool: &ComputePool,
        out: &mut Vec<(PoolKey, PoolCurve)>,
    ) {
        self.curves_for_pair_unordered_into_with_pool(token_in, token_out, ctx, pool, out);
        out.sort_by(|a, b| b.1.r0.total_cmp(&a.1.r0));
    }

    fn moose_lanes_for_pair(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
    ) -> Vec<MooseLaneDepth> {
        self.moose_lanes_for_pair_with_pool(
            token_in,
            token_out,
            ctx,
            exclude_address,
            &ComputePool::inline(),
        )
    }

    fn moose_lanes_for_pair_with_pool(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        exclude_address: Option<[u8; 20]>,
        pool: &ComputePool,
    ) -> Vec<MooseLaneDepth> {
        let candidates = self.pools_for_pair(token_in, token_out);
        if candidates.is_empty() {
            return Vec::new();
        }
        let mut curves = pool.par_fold_reduce(
            candidates.len(),
            Vec::new,
            |acc, pos| {
                let idx = candidates[pos];
                if self.is_pool_stale(idx) {
                    return;
                }
                let Some(venue) = self.get_by_idx(idx) else {
                    return;
                };
                if exclude_address.is_some_and(|ex| venue.metadata().key.primary_address() == ex) {
                    return;
                }
                if !venue.is_ready() {
                    return;
                }
                if let Ok(c) = eval_curve_on(
                    venue,
                    false,
                    self.active_clock,
                    self.overrides,
                    token_in,
                    token_out,
                    ctx,
                ) && c.r0 > 0.0
                    && c.max_input_raw > 0
                {
                    acc.push(c);
                }
            },
            |mut a, b| {
                a.extend(b);
                a
            },
        );
        if curves.is_empty() {
            return Vec::new();
        }
        curves.sort_by(|a, b| b.r0.total_cmp(&a.r0));
        let best_r0 = curves[0].r0;
        let mut lanes = Vec::with_capacity(curves.len());
        for c in &curves {
            if let Some(lane) = c.to_moose_lane_depth(best_r0) {
                lanes.push(lane);
            }
        }
        lanes
    }
}

fn resolve_effective_ctx(
    ctx: &QuoteContext,
    active_block: u64,
    active_timestamp: u64,
) -> QuoteContext {
    let mut out = *ctx;
    if out.block_number == 0 && active_block > 0 {
        out.block_number = active_block;
    }
    if out.timestamp == 0 && active_timestamp > 0 {
        out.timestamp = active_timestamp;
    }
    out
}

fn eval_quote_on(
    pool: &dyn VenuePool,
    is_stale: bool,
    active_clock: (u64, u64),
    overrides: &OverridePipeline,
    req: &QuoteRequest,
) -> Result<VenueQuote> {
    if is_stale {
        bail!(
            "pool '{}' is stale pending RPC refresh",
            pool.metadata().label
        );
    }
    let effective_req = QuoteRequest {
        context: resolve_effective_ctx(&req.context, active_clock.0, active_clock.1),
        ..*req
    };
    let cap_opt = overrides.resolve_pre_quote(pool.metadata(), &effective_req)?;
    let mut q = match cap_opt {
        Some(0) if effective_req.amount_in_raw > 0 => VenueQuote {
            amount_in_raw: effective_req.amount_in_raw,
            consumed_in_raw: 0,
            amount_out_raw: 0,
            effective_rate: 0.0,
            marginal_rate: 0.0,
            fee_bps: 0.0,
            gas_estimate: 0,
            steps_crossed: 0,
            partial_fill: true,
        },
        Some(cap) if cap < effective_req.amount_in_raw => {
            let capped_req = QuoteRequest {
                amount_in_raw: cap,
                ..effective_req
            };
            let mut q = pool.quote(&capped_req)?;
            q.amount_in_raw = effective_req.amount_in_raw;
            q.partial_fill = q.consumed_in_raw < effective_req.amount_in_raw;
            q
        }
        _ => pool.quote(&effective_req)?,
    };
    overrides.apply_to_quote(pool.metadata(), &effective_req, &mut q)?;
    Ok(q)
}

fn eval_curve_on(
    pool: &dyn VenuePool,
    is_stale: bool,
    active_clock: (u64, u64),
    overrides: &OverridePipeline,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
) -> Result<PoolCurve> {
    if is_stale {
        bail!(
            "pool '{}' is stale pending RPC refresh",
            pool.metadata().label
        );
    }
    let effective_ctx = resolve_effective_ctx(ctx, active_clock.0, active_clock.1);
    let mut c = pool.curve(token_in, token_out, &effective_ctx)?;
    overrides.apply_to_curve(pool.metadata(), token_in, token_out, &effective_ctx, &mut c)?;
    Ok(c)
}

fn eval_capacity_on(
    pool: &dyn VenuePool,
    is_stale: bool,
    active_clock: (u64, u64),
    overrides: &OverridePipeline,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
) -> Result<PoolCapacity> {
    if is_stale {
        bail!(
            "pool '{}' is stale pending RPC refresh",
            pool.metadata().label
        );
    }
    let effective_ctx = resolve_effective_ctx(ctx, active_clock.0, active_clock.1);
    let mut cap = pool.capacity(token_in, token_out, &effective_ctx)?;
    overrides.apply_to_capacity(
        pool.metadata(),
        token_in,
        token_out,
        &effective_ctx,
        &mut cap,
    );
    Ok(cap)
}
