//! First-class Proposal DAG (`ProposalTree`) for Monad's speculative consensus execution.
//!
//! Instead of bolting rollback rings and ad-hoc nonce flags onto flat `latest_head`/`latest_snap`
//! fields, `ProposalTree` models every active speculative proposal as a lightweight CoW (`Arc`)
//! overlay node carrying:
//! - Consensus header metadata (`ChainBlockHead`, `parent_key`, `block_ended`)
//! - PropAMM Page-0 state (`Arc<DecodedPoolSnapshot>`)
//! - Per-proposal sender nonce/balance overlays (`Arc<BTreeMap<[u8; 20], SenderProposalOverlay>>`)
//! - Highest Lane-1 price sequence confirmed on THIS branch (`highest_applied_price_seq`)
//!
//! Guarantees by construction:
//! 1. **Sibling isolation:** Interleaved proposals `101A` and `101B` mutate separate nodes and can
//!    never contaminate each other's pool state, nonces, or publication sequences.
//! 2. **Atomic multi-subsystem rollback:** Rejecting `101A` prunes ONLY `101A` and its descendants.
//!    If `102B` is active on a sibling branch, `102B` stays completely untouched. If `101A` was
//!    active, switching tip back to parent `100` restores pool state, reverted sender nonces, and
//!    price sequence tracking atomically without RPC.
//! 3. **Pre-`BlockEnd` `TxnEnd` isolation:** Transactions included on speculative proposal `P`
//!    advance ONLY `P`'s overlay (buffering receipts that arrive before `P`'s block node exists
//!    instead of mutating the active parent) while leaving parent and sibling overlays untouched.

use crate::chain_feed::{
    ChainBlockHead, ChainLog, ChainTxInclusion, PoolDeltaOutcome, apply_prop_amm_log,
    apply_taker_policy_log,
};
use crate::sender_pool::SenderAccountSnapshot;
use crate::snapshot::DecodedPoolSnapshot;
use crate::wire::sequence_advances;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// `BlockApplyOutcome::NeedsResnapshot` reason emitted when incremental blocks arrive while
/// `ProposalTree` is unsynced and awaiting a canonical resnapshot.
pub const REASON_TREE_UNSYNCED: &str = "tree_unsynced_needs_resnapshot";

/// Stable key identifying a consensus proposal node in [`ProposalTree`].
///
/// Uses `head.proposal_id` (e.g. Monad permanent `BlockID` available at `BlockStart` before
/// `BlockEnd` hashes the block) when present, falling back to `head.block_hash` (or a synthetic
/// height-derived key for zero-hash local shadow heads).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProposalKey(pub [u8; 32]);

/// Recent rejection identities in insertion order. Eviction drops one marker at a time.
#[derive(Clone, Debug, Default)]
pub struct RecentProposals {
    // Each rejected ID has a history slot. Several slots can refer to the same hash.
    keys: HashMap<ProposalKey, usize>,
    order: std::collections::VecDeque<(ProposalKey, Option<ProposalKey>)>,
}
impl RecentProposals {
    pub fn contains(&self, key: &ProposalKey) -> bool {
        self.keys.contains_key(key)
    }
    pub fn clear(&mut self) {
        self.keys.clear();
        self.order.clear();
    }
    pub fn record(&mut self, key: ProposalKey, capacity: usize) {
        self.record_with_hash(key, [0; 32], capacity);
    }
    pub fn record_with_hash(&mut self, key: ProposalKey, hash: [u8; 32], capacity: usize) {
        let alias = (hash != [0; 32] && hash != key.0).then_some(ProposalKey(hash));
        if self.contains(&key) {
            // An ID-only rejection can acquire its hash later.
            if let Some(hash) = alias
                && let Some((_, slot)) = self.order.iter_mut().find(|(id, _)| *id == key)
                && slot.is_none()
            {
                *slot = Some(hash);
                *self.keys.entry(hash).or_default() += 1;
            }
            return;
        }
        self.keys.insert(key, 1);
        if let Some(hash) = alias {
            // Complete a hash-only rejection in place. A different ID already paired
            // with this hash keeps its own slot.
            if self.contains(&hash)
                && let Some(entry) = self
                    .order
                    .iter_mut()
                    .find(|(id, h)| *id == hash && h.is_none())
            {
                *entry = (key, Some(hash));
                return;
            }
            *self.keys.entry(hash).or_default() += 1;
        }
        self.order.push_back((key, alias));
        if self.order.len() > capacity.saturating_mul(8)
            && let Some((old, alias)) = self.order.pop_front()
        {
            for k in [Some(old), alias].into_iter().flatten() {
                if let Some(count) = self.keys.get_mut(&k) {
                    *count -= 1;
                    if *count == 0 {
                        self.keys.remove(&k);
                    }
                }
            }
        }
    }
}

/// Sparse pre-block updates. Only overflow needs to find the oldest arrival.
#[derive(Clone, Debug)]
pub struct ProposalBuffer<T> {
    next: u64,
    entries: BTreeMap<ProposalKey, (u64, T)>,
}
impl<T> Default for ProposalBuffer<T> {
    fn default() -> Self {
        Self {
            next: 0,
            entries: BTreeMap::new(),
        }
    }
}
impl<T: Default> ProposalBuffer<T> {
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn clear(&mut self) {
        self.entries.clear();
    }
    pub fn contains_key(&self, key: &ProposalKey) -> bool {
        self.entries.contains_key(key)
    }
    pub fn remove(&mut self, key: &ProposalKey) -> Option<T> {
        self.entries.remove(key).map(|v| v.1)
    }
    pub fn get_or_insert(&mut self, key: ProposalKey, capacity: usize) -> &mut T {
        if self.entries.len() >= capacity
            && !self.entries.contains_key(&key)
            && let Some((&old, _)) = self.entries.iter().min_by_key(|(_, v)| v.0)
        {
            self.entries.remove(&old);
        }
        &mut self
            .entries
            .entry(key)
            .or_insert_with(|| {
                self.next = self.next.wrapping_add(1);
                (self.next, T::default())
            })
            .1
    }
}

impl ProposalKey {
    pub fn from_head(head: &ChainBlockHead) -> Self {
        if let Some(pid) = head.proposal_id
            && pid != [0u8; 32]
        {
            return Self(pid);
        }
        if head.block_hash != [0u8; 32] {
            return Self(head.block_hash);
        }
        let mut synthetic = [0u8; 32];
        synthetic[..8].copy_from_slice(&head.block_number.to_be_bytes());
        synthetic[31] = 1;
        Self(synthetic)
    }

    pub fn from_id_or_hash(proposal_id: Option<[u8; 32]>, block_hash: [u8; 32]) -> Option<Self> {
        if let Some(pid) = proposal_id
            && pid != [0u8; 32]
        {
            return Some(Self(pid));
        }
        if block_hash != [0u8; 32] {
            return Some(Self(block_hash));
        }
        None
    }
}

/// Per-EOA state captured on a specific proposal branch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SenderProposalOverlay {
    /// Confirmed next nonce on this proposal branch (`mined_nonce + 1` after inclusion).
    pub next_nonce: u64,
    /// Optional updated MON balance (wei) after gas expenditure or account snapshot on this branch.
    pub balance_wei: Option<u128>,
}

/// Buffered transaction inclusion received for an explicit `proposal_id` before its proposal node
/// has been inserted into [`ProposalTree`].
#[derive(Clone, Copy, Debug)]
struct BufferedProposalReceipt {
    sender: [u8; 20],
    mined_nonce: u64,
    balance_after_wei: Option<u128>,
    applied_price_seq: Option<u16>,
}

// One arrival order and eviction unit for all pre-block streams.
#[derive(Default)]
struct PendingProposal {
    receipts: Vec<BufferedProposalReceipt>,
    accounts: Vec<SenderAccountSnapshot>,
    inclusions: Vec<ChainTxInclusion>,
}
/// One node in the active proposal DAG.
#[derive(Clone, Debug)]
pub struct ProposalNode {
    pub key: ProposalKey,
    pub parent_key: Option<ProposalKey>,
    pub head: ChainBlockHead,
    pub pool: Arc<DecodedPoolSnapshot>,
    /// Per-proposal EOA nonce/balance state (CoW via `Arc::make_mut` only on tx inclusion/update).
    pub senders: Arc<BTreeMap<[u8; 20], SenderProposalOverlay>>,
    /// Senders whose speculative nonce/balance overlay was actually modified on THIS node
    /// (excluding untouched senders merely inherited from ancestors).
    pub dirty_senders: BTreeSet<[u8; 20]>,
    deferred_inclusions: Vec<ChainTxInclusion>,
    /// Highest Lane 1 price sequence confirmed applied on this branch.
    pub highest_applied_price_seq: u16,
    /// Whether this proposal has reached `BlockEnd` (or arrived as a complete RPC snapshot).
    pub block_ended: bool,
    /// Monotonic insertion/update counter used for bounded pruning.
    pub seq: u64,
}

/// Result of applying a [`crate::chain_feed::ChainEvent::BlockFinalized`] to [`ProposalTree`].
#[derive(Debug)]
pub enum FinalizationOutcome {
    /// Active branch matches or descends from the finalized proposal (or finality is older).
    Unchanged,
    /// Active tip lay on a conflicting sibling branch; switched atomically to the finalized node.
    SwitchedBranch {
        new_tip: Box<ProposalNode>,
        reverted_senders: Vec<[u8; 20]>,
    },
    /// Active tip conflicted with an uncached finalized proposal; caller must fail closed and resnapshot.
    NeedsResnapshot {
        reverted_senders: Vec<[u8; 20]>,
    },
}

/// Result of applying a [`crate::chain_feed::ChainEvent::Block`] to [`ProposalTree`].
#[derive(Debug)]
pub enum BlockApplyOutcome {
    /// Proposal applied cleanly and is now the active tip.
    Applied {
        key: ProposalKey,
        head_changed: bool,
        reorg_detected: bool,
        applied_logs: usize,
        /// Full `SenderAccountSnapshot`s that were buffered for this proposal prior to its
        /// `Block` event and drained onto the node on activation (empty on ordinary blocks).
        drained_accounts: Vec<SenderAccountSnapshot>,
    },
    /// Proposal arrived for an already-rejected key or stale lower height; ignored.
    IgnoredStale,
    /// Structural log, uncached block gap, or unknown ancestor; caller must fail closed
    /// (`is_synced() == false`) and request an off-loop pinned `getPoolData(0, 20)` resnapshot.
    NeedsResnapshot {
        reason: &'static str,
        reorg_detected: bool,
    },
}

/// Result of pruning a rejected proposal via [`ProposalTree::reject`].
#[derive(Debug)]
pub enum RejectionOutcome {
    /// Rejected proposal was NOT on the active branch (e.g. a late rejection of a superseded
    /// sibling or unknown old proposal); active tip stays completely intact.
    InactiveBranchPruned { pruned_count: usize },
    /// Rejected proposal lay on the active branch and was rolled back in O(1) to the surviving
    /// ancestor node (carrying its exact pool snapshot, sender overlays, and price sequence).
    RolledBack {
        pruned_count: usize,
        new_tip: Box<ProposalNode>,
        reverted_senders: Vec<[u8; 20]>,
    },
    /// Rejected proposal invalidated the active branch (or could not be proven disjoint) and no
    /// surviving ancestor exists in memory; caller must suspend trading and resnapshot.
    NeedsResnapshot {
        pruned_count: usize,
        reverted_senders: Vec<[u8; 20]>,
    },
}

/// In-memory Proposal DAG owning canonical + active speculative chain state.
pub struct ProposalTree {
    capacity: usize,
    nodes: HashMap<ProposalKey, ProposalNode>,
    /// Secondary lookup from Ethereum `block_hash` -> `ProposalKey` (for parent links and
    /// `ProposalRejected` / `BlockFinalized` messages that only carry `block_hash`).
    by_block_hash: HashMap<[u8; 32], ProposalKey>,
    active_key: Option<ProposalKey>,
    finalized_block: u64,
    finalized_senders: BTreeMap<[u8; 20], SenderProposalOverlay>,
    /// Recently rejected keys/hashes (bounded ring) so delayed RPC responses or out-of-order
    /// block messages can never resurrect a rejected proposal.
    rejected_keys: RecentProposals,
    pending: ProposalBuffer<PendingProposal>,
    /// Monotonic chain epoch bumped on every fork, rollback, or resync invalidation.
    chain_epoch: u64,
    /// False whenever an unrecovered gap, structural mutation, or ancestor-less rejection occurs.
    synced: bool,
    next_seq: u64,
}

impl ProposalTree {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(4),
            nodes: HashMap::new(),
            by_block_hash: HashMap::new(),
            active_key: None,
            finalized_block: 0,
            finalized_senders: BTreeMap::new(),
            rejected_keys: Default::default(),
            pending: Default::default(),
            chain_epoch: 1,
            synced: false,
            next_seq: 1,
        }
    }

    #[inline]
    pub fn chain_epoch(&self) -> u64 {
        self.chain_epoch
    }

    #[inline]
    pub fn bump_epoch(&mut self) -> u64 {
        self.chain_epoch = self.chain_epoch.saturating_add(1);
        self.chain_epoch
    }

    #[inline]
    pub fn is_synced(&self) -> bool {
        self.synced
    }

    #[inline]
    pub fn mark_unsynced(&mut self) -> u64 {
        self.synced = false;
        self.bump_epoch()
    }

    #[inline]
    pub fn finalized_block(&self) -> u64 {
        self.finalized_block
    }

    #[inline]
    pub fn active_key(&self) -> Option<ProposalKey> {
        self.active_key
    }

    #[inline]
    pub fn active(&self) -> Option<&ProposalNode> {
        self.active_key.and_then(|k| self.nodes.get(&k))
    }

    #[inline]
    pub fn active_head(&self) -> Option<&ChainBlockHead> {
        self.active().map(|n| &n.head)
    }

    #[inline]
    pub fn active_pool(&self) -> Option<&Arc<DecodedPoolSnapshot>> {
        self.active().map(|n| &n.pool)
    }

    /// Returns the canonical non-zero `block_hash` at `block_number` along the currently active
    /// lineage if that height is present in the tree's ancestor cache (`None` if pruned/unknown).
    pub fn active_block_hash_at(&self, block_number: u64) -> Option<[u8; 32]> {
        let mut cursor = self.active_key;
        let mut steps = 0usize;
        while let Some(k) = cursor {
            if steps > self.nodes.len() {
                break;
            }
            steps += 1;
            let node = self.nodes.get(&k)?;
            if node.head.block_number == block_number {
                return (node.head.block_hash != [0u8; 32]).then_some(node.head.block_hash);
            }
            if node.head.block_number < block_number {
                return None;
            }
            cursor = node.parent_key;
        }
        None
    }

    #[inline]
    pub fn node(&self, key: ProposalKey) -> Option<&ProposalNode> {
        self.nodes.get(&key)
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn is_rejected(&self, key: ProposalKey, block_hash: [u8; 32]) -> bool {
        self.rejected_keys.contains(&key)
            || (block_hash != [0u8; 32] && self.rejected_keys.contains(&ProposalKey(block_hash)))
    }

    // getPoolData excludes the separate taker policy. Only this proposal or its
    // own parent can supply that observation. Never copy it from an active sibling.
    fn restore_taker_spread(
        &self,
        key: ProposalKey,
        parent: Option<ProposalKey>,
        pool: &mut Arc<DecodedPoolSnapshot>,
        logs: &[ChainLog],
    ) {
        let taker = pool.taker_contract;
        if taker == [0; 20] {
            return;
        }
        let mut spread = pool.taker_default_spread_units.or_else(|| {
            self.nodes
                .get(&key)
                .or_else(|| parent.and_then(|p| self.nodes.get(&p)))
                .filter(|node| node.pool.taker_contract == taker)
                .and_then(|node| node.pool.taker_default_spread_units)
        });
        // The last matching update wins. The snapshot already includes all pool logs.
        for log in logs.iter().rev() {
            if apply_taker_policy_log(taker, &mut spread, log) {
                break;
            }
        }
        if pool.taker_default_spread_units != spread {
            Arc::make_mut(pool).taker_default_spread_units = spread;
        }
    }

    /// Seeds or replaces the active tip from an authoritative canonical snapshot (startup, RPC
    /// polling block, or completed background recovery resnapshot).
    pub fn seed_canonical(
        &mut self,
        head: ChainBlockHead,
        mut pool: Arc<DecodedPoolSnapshot>,
        sender_overlays: Option<BTreeMap<[u8; 20], SenderProposalOverlay>>,
        allow_lower_height: bool,
    ) -> Result<ProposalKey, &'static str> {
        let key = ProposalKey::from_head(&head);
        if self.is_rejected(key, head.block_hash) {
            return Err("refusing to seed an already-rejected proposal");
        }
        if !allow_lower_height
            && let Some(cur) = self.active()
            && head.block_number < cur.head.block_number
        {
            return Err("ignoring stale canonical snapshot below active block height");
        }

        let parent_key = self
            .resolve_parent_key(&head)
            .or_else(|| self.nodes.get(&key).and_then(|n| n.parent_key));
        let senders = match sender_overlays {
            Some(map) => Arc::new(map),
            None => parent_key
                .and_then(|pk| self.nodes.get(&pk))
                .map(|p| Arc::clone(&p.senders))
                .unwrap_or_else(|| Arc::new(self.finalized_senders.clone())),
        };
        if parent_key.is_none() {
            // Re-seeding at a rootless canonical snapshot disconnects all previously cached nodes
            // from the new tip; drop them so a later finality event for an older cached node can
            // never prune the new canonical head and rewind state backwards.
            self.clear_cached_nodes_except(key);
        }
        self.restore_taker_spread(key, parent_key, &mut pool, &[]);
        let highest_seq = pool.price_sequence;
        let seq = self.alloc_seq();
        let mut node = ProposalNode {
            key,
            parent_key,
            head: head.clone(),
            pool,
            senders,
            dirty_senders: BTreeSet::new(),
            deferred_inclusions: self.take_deferred_inclusions(&key).unwrap_or_default(),
            highest_applied_price_seq: highest_seq,
            block_ended: true,
            seq,
        };
        let _ = self.drain_buffered_receipts_into(&mut node);
        self.insert_node(node);
        self.active_key = Some(key);
        self.synced = true;
        self.prune_to_capacity();
        Ok(key)
    }

    /// Applies an incoming block / proposal update (`BlockStart`, `BlockEnd`, or full snapshot).
    ///
    /// When `snapshot` is `Some`, installs it authoritatively as a complete block node.
    /// When `snapshot` is `None`, inherits the parent proposal's `Arc<DecodedPoolSnapshot>` and
    /// applies `logs` incrementally via [`apply_prop_amm_log`], preserving exact
    /// `parent_block_hash` lineage and never mutating parent or sibling proposals.
    pub fn apply_block(
        &mut self,
        prop_amm: [u8; 20],
        head: ChainBlockHead,
        logs: &[ChainLog],
        snapshot: Option<Arc<DecodedPoolSnapshot>>,
    ) -> BlockApplyOutcome {
        let key = ProposalKey::from_head(&head);
        if self.is_rejected(key, head.block_hash) {
            return BlockApplyOutcome::IgnoredStale;
        }

        // Complete snapshot (RPC polling or full-snapshot ChainFeed): install directly.
        if let Some(mut snap) = snapshot {
            let reorg_detected = self.detect_reorg(&head, key);
            if reorg_detected {
                self.bump_epoch();
            }
            let parent_key = self
                .resolve_parent_key(&head)
                .or_else(|| self.nodes.get(&key).and_then(|n| n.parent_key));
            let senders = parent_key
                .and_then(|pk| self.nodes.get(&pk))
                .map(|p| Arc::clone(&p.senders))
                .or_else(|| self.active().map(|a| Arc::clone(&a.senders)))
                .unwrap_or_else(|| Arc::new(self.finalized_senders.clone()));
            if parent_key.is_none() {
                self.clear_cached_nodes_except(key);
            }
            self.restore_taker_spread(key, parent_key, &mut snap, logs);
            let highest_seq = snap.price_sequence;
            let seq = self.alloc_seq();
            let mut node = ProposalNode {
                key,
                parent_key,
                head,
                pool: snap,
                senders,
                dirty_senders: BTreeSet::new(),
                deferred_inclusions: self.take_deferred_inclusions(&key).unwrap_or_default(),
                highest_applied_price_seq: highest_seq,
                block_ended: true,
                seq,
            };
            let drained_accounts = self.drain_buffered_receipts_into(&mut node);
            let head_changed = self.active_key != Some(key);
            self.insert_node(node);
            self.active_key = Some(key);
            self.synced = true;
            self.prune_to_capacity();
            return BlockApplyOutcome::Applied {
                key,
                head_changed,
                reorg_detected,
                applied_logs: logs.len(),
                drained_accounts,
            };
        }

        // Incremental update (`snapshot == None`): apply `PropAMM` logs along strict ancestry.
        self.apply_incremental_block(Some(prop_amm), head, logs)
    }

    /// Advances `ProposalTree` for a block without requiring an authoritative `PropAMM` snapshot
    /// or `PropAMM` log scanning (used when `PropAMM` bootstrap is disabled).
    ///
    /// Preserves exact `parent_hash` ancestry, sibling isolation, stale lower-height protection,
    /// gap detection, and per-proposal sender overlays while carrying an empty placeholder pool
    /// snapshot.
    pub fn apply_head_only_block(&mut self, head: ChainBlockHead) -> BlockApplyOutcome {
        let key = ProposalKey::from_head(&head);
        if self.is_rejected(key, head.block_hash) {
            return BlockApplyOutcome::IgnoredStale;
        }
        self.apply_incremental_block(None, head, &[])
    }

    fn apply_incremental_block(
        &mut self,
        prop_amm: Option<[u8; 20]>,
        head: ChainBlockHead,
        logs: &[ChainLog],
    ) -> BlockApplyOutcome {
        let key = ProposalKey::from_head(&head);
        // Incremental update (`snapshot == None`): refuse to advance while unsynced!
        if !self.synced {
            return BlockApplyOutcome::NeedsResnapshot {
                reason: if self.nodes.is_empty() {
                    "initial_snapshot_missing"
                } else {
                    REASON_TREE_UNSYNCED
                },
                reorg_detected: false,
            };
        }

        // Case 1: Updating an existing proposal node in-place (e.g. `BlockStart` -> `BlockEnd`
        // carrying final `block_hash` + logs for the SAME `proposal_id`).
        // IMPORTANT: Updating an inactive sibling or lower-height proposal MUST stay in-place and
        // NEVER regress or hijack `active_key`!
        if let Some(existing) = self.nodes.get(&key).cloned() {
            let mut pool_arc = Arc::clone(&existing.pool);
            let mut applied_logs = 0usize;
            if let Some(prop_amm_addr) = prop_amm
                && !logs.is_empty()
            {
                let pool_mut = Arc::make_mut(&mut pool_arc);
                for log in logs {
                    match apply_prop_amm_log(pool_mut, prop_amm_addr, log) {
                        PoolDeltaOutcome::Applied => applied_logs += 1,
                        PoolDeltaOutcome::Ignored => {}
                        PoolDeltaOutcome::NeedsResnapshot(reason) => {
                            let is_active = self.active_key == Some(key);
                            if is_active {
                                self.synced = false;
                                self.bump_epoch();
                                return BlockApplyOutcome::NeedsResnapshot {
                                    reason,
                                    reorg_detected: false,
                                };
                            }
                            return BlockApplyOutcome::IgnoredStale;
                        }
                    }
                }
            }
            // Refresh header fields on the node's pool snapshot.
            {
                let pool_mut = Arc::make_mut(&mut pool_arc);
                pool_mut.block_number = head.block_number;
                pool_mut.base_fee_per_gas = head.base_fee_wei;
                if let Some(ph) = head.parent_hash {
                    pool_mut.parent_block_hash = ph;
                }
            }
            let seq = self.alloc_seq();
            let mut updated = existing;
            updated.head = head;
            updated.highest_applied_price_seq =
                merge_canonical_seq(updated.highest_applied_price_seq, pool_arc.price_sequence);
            updated.pool = pool_arc;
            updated.block_ended = true;
            updated.seq = seq;
            let drained_accounts = self.drain_buffered_receipts_into(&mut updated);
            let was_active = self.active_key == Some(key);
            let activate = was_active || self.active().is_none();
            self.insert_node(updated);
            if activate {
                self.active_key = Some(key);
            }
            self.prune_to_capacity();
            return if activate {
                BlockApplyOutcome::Applied {
                    key,
                    head_changed: !was_active,
                    reorg_detected: false,
                    applied_logs,
                    drained_accounts,
                }
            } else {
                BlockApplyOutcome::IgnoredStale
            };
        }

        // Case 2: Brand-new proposal node — resolve exact parent in the DAG.
        let reorg_detected = self.detect_reorg(&head, key);
        let parent_node = self.resolve_parent_node(&head);
        let Some(parent) = parent_node else {
            // If lower than active height with unknown parent, ignore unless it's a reorg gap.
            if let Some(cur) = self.active()
                && head.block_number < cur.head.block_number
            {
                return BlockApplyOutcome::IgnoredStale;
            }
            self.synced = false;
            self.bump_epoch();
            return BlockApplyOutcome::NeedsResnapshot {
                reason: if reorg_detected {
                    "reorg_unknown_parent"
                } else {
                    "block_gap_unknown_parent"
                },
                reorg_detected,
            };
        };

        // Ensure strict +1 contiguity on incremental application (no skipped block logs!).
        if head.block_number != parent.head.block_number.saturating_add(1) {
            self.synced = false;
            self.bump_epoch();
            return BlockApplyOutcome::NeedsResnapshot {
                reason: "non_contiguous_block_jump",
                reorg_detected,
            };
        }

        // Clone parent's pool snapshot CoW and apply logs ONLY to this new proposal node.
        let mut pool_arc = Arc::clone(&parent.pool);
        let mut applied_logs = 0usize;
        {
            let pool_mut = Arc::make_mut(&mut pool_arc);
            pool_mut.block_number = head.block_number;
            pool_mut.base_fee_per_gas = head.base_fee_wei;
            pool_mut.parent_block_hash = head.parent_hash.unwrap_or(parent.head.block_hash);
            if let Some(prop_amm_addr) = prop_amm {
                for log in logs {
                    match apply_prop_amm_log(pool_mut, prop_amm_addr, log) {
                        PoolDeltaOutcome::Applied => applied_logs += 1,
                        PoolDeltaOutcome::Ignored => {}
                        PoolDeltaOutcome::NeedsResnapshot(reason) => {
                            self.synced = false;
                            self.bump_epoch();
                            return BlockApplyOutcome::NeedsResnapshot {
                                reason,
                                reorg_detected,
                            };
                        }
                    }
                }
            }
        }

        // Advance active tip ONLY if this proposal is >= active height (delayed lower siblings are
        // cached cleanly without hijacking active_key or bumping the epoch).
        let should_activate = self
            .active()
            .is_none_or(|cur| head.block_number >= cur.head.block_number);
        let active_reorg = reorg_detected && should_activate;
        if active_reorg {
            self.bump_epoch();
        }
        let highest_seq =
            merge_canonical_seq(parent.highest_applied_price_seq, pool_arc.price_sequence);
        let seq = self.alloc_seq();
        let mut node = ProposalNode {
            key,
            parent_key: Some(parent.key),
            head,
            pool: pool_arc,
            senders: Arc::clone(&parent.senders),
            dirty_senders: BTreeSet::new(),
            deferred_inclusions: Vec::new(),
            highest_applied_price_seq: highest_seq,
            block_ended: true,
            seq,
        };
        let drained_accounts = self.drain_buffered_receipts_into(&mut node);
        self.insert_node(node);
        let head_changed = should_activate && self.active_key != Some(key);
        if should_activate {
            self.active_key = Some(key);
        }
        self.prune_to_capacity();
        BlockApplyOutcome::Applied {
            key,
            head_changed,
            reorg_detected: active_reorg,
            applied_logs,
            drained_accounts: if should_activate {
                drained_accounts
            } else {
                Vec::new()
            },
        }
    }

    pub fn defer_inclusion(&mut self, key: ProposalKey, inc: ChainTxInclusion) {
        if let Some(node) = self.nodes.get_mut(&key) {
            node.deferred_inclusions.push(inc);
        } else if !self.is_rejected(key, [0; 32]) {
            self.pending
                .get_or_insert(key, self.capacity)
                .inclusions
                .push(inc);
        }
    }
    pub fn take_deferred_inclusions(&mut self, key: &ProposalKey) -> Option<Vec<ChainTxInclusion>> {
        let node = self.nodes.get_mut(key)?;
        (!node.deferred_inclusions.is_empty())
            .then(|| std::mem::take(&mut node.deferred_inclusions))
    }
    pub fn has_deferred_inclusions(&self, key: &ProposalKey) -> bool {
        self.nodes
            .get(key)
            .is_some_and(|n| !n.deferred_inclusions.is_empty())
            || self
                .pending
                .entries
                .get(key)
                .is_some_and(|(_, p)| !p.inclusions.is_empty())
    }
    pub fn deferred_inclusion_groups(&self) -> usize {
        self.nodes
            .values()
            .filter(|n| !n.deferred_inclusions.is_empty())
            .count()
            + self
                .pending
                .entries
                .values()
                .filter(|(_, p)| !p.inclusions.is_empty())
                .count()
    }
    pub fn clear_deferred_updates(&mut self) {
        self.pending.clear();
        for node in self.nodes.values_mut() {
            node.deferred_inclusions.clear();
        }
    }
    /// Records a speculative transaction inclusion (`TxnEnd`) on the target proposal.
    ///
    /// - If `proposal_id` is `Some(pid)` (`pid != 0`) and `pid` is NOT yet in `ProposalTree`,
    ///   buffers the receipt under `ProposalKey(pid)` so it applies automatically when that
    ///   proposal node arrives — **NEVER** mutating the active parent node!
    /// - Returns `true` if applied directly to the currently active tip, or `false` if buffered
    ///   for an unseen/inactive proposal (or rejected).
    pub fn record_tx_inclusion(
        &mut self,
        proposal_id: Option<[u8; 32]>,
        sender: [u8; 20],
        mined_nonce: u64,
        balance_after_wei: Option<u128>,
        applied_price_seq: Option<u16>,
    ) -> bool {
        if let Some(pid) = proposal_id.filter(|id| *id != [0u8; 32]) {
            let pk = ProposalKey(pid);
            if self.is_rejected(pk, [0u8; 32]) {
                return false;
            }
            if let Some(node) = self.nodes.get_mut(&pk) {
                apply_receipt_to_node(
                    node,
                    sender,
                    mined_nonce,
                    balance_after_wei,
                    applied_price_seq,
                );
                return self.active_key == Some(pk);
            }
            // Proposal not seen yet -> buffer safely instead of corrupting the parent/active node!
            self.pending
                .get_or_insert(pk, self.capacity)
                .receipts
                .push(BufferedProposalReceipt {
                    sender,
                    mined_nonce,
                    balance_after_wei,
                    applied_price_seq,
                });
            return false;
        }
        let Some(key) = self.active_key else {
            return false;
        };
        if let Some(node) = self.nodes.get_mut(&key) {
            apply_receipt_to_node(
                node,
                sender,
                mined_nonce,
                balance_after_wei,
                applied_price_seq,
            );
            return true;
        }
        false
    }

    /// Records a proposal-scoped account balance/nonce snapshot.
    ///
    /// - When `proposal_id` is `Some(pid)` (`pid != 0`), mutates ONLY that proposal node's overlay
    ///   (or buffers under `ProposalKey(pid)` if the proposal's `Block` has not arrived yet — never
    ///   corrupting the active parent or finalized baseline!).
    /// - Returns `true` if applied to the active branch (or canonical unscoped), `false` if isolated
    ///   onto an inactive/unseen/rejected proposal.
    pub fn record_account_snapshot_for_proposal(
        &mut self,
        proposal_id: Option<[u8; 32]>,
        snapshot: SenderAccountSnapshot,
    ) -> bool {
        let Some(pid) = proposal_id.filter(|id| *id != [0u8; 32]) else {
            self.record_account_snapshot(
                snapshot.address,
                snapshot.latest_nonce,
                snapshot.balance_wei,
                snapshot.block_number,
            );
            return true;
        };
        let pk = ProposalKey(pid);
        if self.is_rejected(pk, [0u8; 32]) {
            return false;
        }
        let overlay = SenderProposalOverlay {
            next_nonce: snapshot.latest_nonce,
            balance_wei: Some(snapshot.balance_wei),
        };
        if let Some(node) = self.nodes.get_mut(&pk) {
            if node.senders.get(&snapshot.address) != Some(&overlay) {
                Arc::make_mut(&mut node.senders).insert(snapshot.address, overlay);
                node.dirty_senders.insert(snapshot.address);
            }
            return self.active_key == Some(pk);
        }
        self.pending
            .get_or_insert(pk, self.capacity)
            .accounts
            .push(snapshot);
        false
    }

    /// Records an account balance/nonce snapshot onto the active proposal overlay (and finalized
    /// base if `block_number <= finalized_block`).
    pub fn record_account_snapshot(
        &mut self,
        sender: [u8; 20],
        latest_nonce: u64,
        balance_wei: u128,
        block_number: u64,
    ) {
        let overlay = SenderProposalOverlay {
            next_nonce: latest_nonce,
            balance_wei: Some(balance_wei),
        };
        if block_number <= self.finalized_block || !self.finalized_senders.contains_key(&sender) {
            self.finalized_senders.insert(sender, overlay);
        }
        if let Some(key) = self.active_key
            && let Some(node) = self.nodes.get_mut(&key)
            && block_number >= node.head.block_number
            && node.senders.get(&sender) != Some(&overlay)
        {
            Arc::make_mut(&mut node.senders).insert(sender, overlay);
            node.dirty_senders.insert(sender);
        }
    }

    /// Prunes a rejected proposal and ALL of its descendants from the DAG without touching valid
    /// sibling branches.
    pub fn reject(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> RejectionOutcome {
        if let Some(k) = ProposalKey::from_id_or_hash(proposal_id, block_hash) {
            self.record_rejected_marker(k, block_hash);
            self.pending.remove(&k);
        } else if block_hash != [0u8; 32] {
            let k = ProposalKey(block_hash);
            self.record_rejected_marker(k, block_hash);
            self.pending.remove(&k);
        }

        // 1. Identify root node(s) directly matching the rejection.
        let mut to_remove: HashSet<ProposalKey> = HashSet::new();
        if let Some(pid) = proposal_id
            && pid != [0u8; 32]
        {
            let pk = ProposalKey(pid);
            if self.nodes.contains_key(&pk) {
                to_remove.insert(pk);
            }
        }
        if block_hash != [0u8; 32]
            && let Some(&hk) = self.by_block_hash.get(&block_hash)
        {
            to_remove.insert(hk);
        }
        // Fallback if neither proposal_id nor block_hash was supplied (height-only rejection).
        let has_identity = proposal_id.is_some_and(|p| p != [0u8; 32]) || block_hash != [0u8; 32];
        if !has_identity {
            for (&k, node) in &self.nodes {
                if node.head.block_number >= block_number {
                    to_remove.insert(k);
                }
            }
        }

        // If no cached node matched an identified rejection:
        if to_remove.is_empty() {
            if block_number <= self.finalized_block {
                return RejectionOutcome::InactiveBranchPruned { pruned_count: 0 };
            }
            // Check whether the rejection could possibly affect our active branch.
            let active_safe = self.active().is_some_and(|cur| {
                // If active height is strictly below rejected height, active is safe.
                // Or if we have explicit identity and active (plus all its cached ancestors at
                // `block_number`, or the root's `parent_hash`) has a different identity/hash,
                // active is on a proven sibling!
                if cur.head.block_number < block_number {
                    return true;
                }
                if has_identity {
                    return self.active_branch_proven_disjoint(block_number, block_hash, proposal_id);
                }
                false
            });
            if active_safe {
                return RejectionOutcome::InactiveBranchPruned { pruned_count: 0 };
            }
            // Cannot prove active branch is disjoint -> fail closed!
            self.synced = false;
            self.bump_epoch();
            let reverted = self
                .active()
                .map(|n| n.senders.keys().copied().collect())
                .unwrap_or_default();
            return RejectionOutcome::NeedsResnapshot {
                pruned_count: 0,
                reverted_senders: reverted,
            };
        }

        // 2. Transitively collect all descendants of `to_remove`.
        loop {
            let mut added = false;
            for (&k, node) in &self.nodes {
                if to_remove.contains(&k) {
                    continue;
                }
                let parent_removed = node.parent_key.is_some_and(|pk| to_remove.contains(&pk))
                    || node.head.parent_hash.is_some_and(|ph| {
                        ph != [0u8; 32]
                            && self
                                .by_block_hash
                                .get(&ph)
                                .is_some_and(|pk| to_remove.contains(pk))
                    });
                if parent_removed {
                    to_remove.insert(k);
                    added = true;
                }
            }
            if !added {
                break;
            }
        }

        // 3. Collect senders touched on removed nodes before pruning them.
        let active_was_removed = self.active_key.is_some_and(|ak| to_remove.contains(&ak));
        let mut surviving_parent: Option<ProposalKey> = None;
        if active_was_removed {
            // Walk up the active branch to find the nearest surviving ancestor.
            let mut cursor = self.active_key;
            while let Some(ck) = cursor {
                if !to_remove.contains(&ck) {
                    surviving_parent = Some(ck);
                    break;
                }
                cursor = self.nodes.get(&ck).and_then(|n| n.parent_key);
            }
        }

        let mut touched_senders: BTreeSet<[u8; 20]> = BTreeSet::new();
        for &rk in &to_remove {
            self.pending.remove(&rk);
            if let Some(node) = self.nodes.remove(&rk) {
                if node.head.block_hash != [0u8; 32] {
                    self.by_block_hash.remove(&node.head.block_hash);
                    self.record_rejected_marker(rk, node.head.block_hash);
                }
                for &addr in &node.dirty_senders {
                    touched_senders.insert(addr);
                }
            }
        }
        let pruned_count = to_remove.len();

        if !active_was_removed {
            return RejectionOutcome::InactiveBranchPruned { pruned_count };
        }

        // Active branch was pruned -> bump epoch immediately to cancel any in-flight sends!
        self.bump_epoch();
        if let Some(parent_key) = surviving_parent
            && let Some(new_tip) = self.nodes.get(&parent_key).cloned()
        {
            self.active_key = Some(parent_key);
            let reverted_senders: Vec<[u8; 20]> = touched_senders.into_iter().collect();
            return RejectionOutcome::RolledBack {
                pruned_count,
                new_tip: Box::new(new_tip),
                reverted_senders,
            };
        }

        // No surviving ancestor cached -> fail closed and request recovery resnapshot.
        self.active_key = None;
        self.synced = false;
        RejectionOutcome::NeedsResnapshot {
            pruned_count,
            reverted_senders: touched_senders.into_iter().collect(),
        }
    }

    /// Marks a block/proposal finalized, enforcing ancestry:
    /// - Promotes the finalized node's sender overlays into `finalized_senders`.
    /// - Prunes obsolete forks and any conflicting sibling branch not descending from the
    ///   finalized proposal.
    /// - If the current active tip lay on a conflicting branch, switches atomically to the
    ///   finalized node (or marks unsynced if the finalized proposal isn't cached) and bumps epoch!
    pub fn mark_finalized(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> FinalizationOutcome {
        if block_number < self.finalized_block {
            return FinalizationOutcome::Unchanged;
        }
        self.finalized_block = block_number;
        let has_identity =
            proposal_id.is_some_and(|p| p != [0u8; 32]) || block_hash != [0u8; 32];
        let fin_key = ProposalKey::from_id_or_hash(proposal_id, block_hash)
            .filter(|k| self.nodes.contains_key(k))
            .or_else(|| {
                (block_hash != [0u8; 32])
                    .then(|| self.by_block_hash.get(&block_hash).copied())
                    .flatten()
            });

        if let Some(fk) = fin_key {
            if let Some(node) = self.nodes.get(&fk) {
                for (&addr, &ov) in node.senders.iter() {
                    self.finalized_senders.insert(addr, ov);
                }
            }
            // Keep ONLY `fk` and nodes that descend from `fk`.
            let keep: HashSet<ProposalKey> = self
                .nodes
                .keys()
                .copied()
                .filter(|&k| k == fk || self.is_descendant_of(k, fk))
                .collect();
            let active_conflicted = self.active_key.is_some_and(|ak| !keep.contains(&ak));
            let mut reverted: BTreeSet<[u8; 20]> = BTreeSet::new();
            let to_prune: Vec<ProposalKey> = self
                .nodes
                .keys()
                .copied()
                .filter(|k| !keep.contains(k))
                .collect();
            for k in to_prune {
                self.pending.remove(&k);
                if let Some(n) = self.nodes.remove(&k) {
                    if n.head.block_hash != [0u8; 32] {
                        self.by_block_hash.remove(&n.head.block_hash);
                    }
                    if active_conflicted {
                        for &addr in &n.dirty_senders {
                            reverted.insert(addr);
                        }
                    }
                }
            }
            if let Some(fin_node) = self.nodes.get_mut(&fk) {
                fin_node.parent_key = None;
            }
            if active_conflicted {
                self.bump_epoch();
                self.active_key = Some(fk);
                if let Some(new_tip) = self.nodes.get(&fk).cloned() {
                    return FinalizationOutcome::SwitchedBranch {
                        new_tip: Box::new(new_tip),
                        reverted_senders: reverted.into_iter().collect(),
                    };
                }
            }
            return FinalizationOutcome::Unchanged;
        }

        // Finalized node is not in cache: check whether active branch conflicts with finalized
        // identity. Finality strictly below the oldest cached ancestor (common immediately after
        // startup or resnapshot because finality trails head) is already final unless the root's
        // direct `parent_hash` contradicts `block_hash`.
        if has_identity
            && let Some(cur) = self.active()
            && cur.head.block_number >= block_number
            && self.active_branch_conflicts_with_finality(block_number, block_hash, proposal_id)
        {
            self.bump_epoch();
            self.synced = false;
            let mut reverted: BTreeSet<[u8; 20]> = BTreeSet::new();
            let mut cursor = self.active_key;
            while let Some(ck) = cursor {
                if let Some(n) = self.nodes.get(&ck) {
                    for &addr in &n.dirty_senders {
                        reverted.insert(addr);
                    }
                    cursor = n.parent_key;
                } else {
                    break;
                }
            }
            self.active_key = None;
            return FinalizationOutcome::NeedsResnapshot {
                reverted_senders: reverted.into_iter().collect(),
            };
        }

        // Otherwise prune nodes strictly below finalized_block (keeping active tip).
        let active = self.active_key;
        let stale: Vec<ProposalKey> = self
            .nodes
            .iter()
            .filter(|&(&k, n)| n.head.block_number < block_number && Some(k) != active)
            .map(|(&k, _)| k)
            .collect();
        for k in stale {
            self.pending.remove(&k);
            if let Some(n) = self.nodes.remove(&k)
                && n.head.block_hash != [0u8; 32]
            {
                self.by_block_hash.remove(&n.head.block_hash);
            }
        }
        FinalizationOutcome::Unchanged
    }

    fn is_descendant_of(&self, mut key: ProposalKey, ancestor: ProposalKey) -> bool {
        let mut hops = 0usize;
        while let Some(node) = self.nodes.get(&key) {
            if key == ancestor {
                return true;
            }
            let Some(pk) = node.parent_key else {
                return false;
            };
            key = pk;
            hops += 1;
            if hops > self.capacity + 4 {
                return false;
            }
        }
        false
    }

    /// Returns `true` if `(block_number, block_hash, proposal_id)` lies on the current active
    /// lineage (used to invalidate speculative early receipt bookings across branch switches).
    pub fn is_on_active_branch(
        &self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> bool {
        self.active_branch_matches_identity(block_number, block_hash, proposal_id)
    }

    /// Returns the sender overlay map of `key`'s parent proposal (pre-receipt baseline for `key`).
    pub fn parent_senders(
        &self,
        key: ProposalKey,
    ) -> Option<&BTreeMap<[u8; 20], SenderProposalOverlay>> {
        let pk = self.nodes.get(&key)?.parent_key?;
        self.nodes.get(&pk).map(|n| n.senders.as_ref())
    }

    /// Returns `true` iff an uncached finality event at `(block_number, block_hash, proposal_id)`
    /// contradicts the cached active lineage.
    ///
    /// - If the active lineage contains a cached node at `block_number`, returns `true` unless
    ///   both `proposal_id` and `block_hash` (when non-zero) match.
    /// - If the active lineage has a cached ancestor strictly below `block_number` without
    ///   containing `block_number`, returns `true` (active lineage skipped the finalized block).
    /// - If `block_number` lies strictly below the oldest cached ancestor (`root`), returns `true`
    ///   only when `block_number + 1 == root.head.block_number` and `root.head.parent_hash` is
    ///   non-zero and differs from a non-zero `block_hash`; older blocks below our cached window
    ///   are treated as already final (`false`).
    fn active_branch_conflicts_with_finality(
        &self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> bool {
        let mut cursor = self.active_key;
        let mut oldest: Option<&ProposalNode> = None;
        let mut hops = 0usize;
        while let Some(ck) = cursor {
            let Some(node) = self.nodes.get(&ck) else {
                break;
            };
            if node.head.block_number == block_number {
                let id_ok = proposal_id
                    .filter(|p| *p != [0u8; 32])
                    .is_none_or(|p| node.head.proposal_id == Some(p) || node.key == ProposalKey(p));
                let hash_ok = block_hash == [0u8; 32] || node.head.block_hash == block_hash;
                return !(id_ok && hash_ok);
            }
            if node.head.block_number < block_number {
                return true;
            }
            oldest = Some(node);
            cursor = node.parent_key;
            hops += 1;
            if hops > self.capacity + 4 {
                break;
            }
        }
        if let Some(root) = oldest
            && block_number.saturating_add(1) == root.head.block_number
            && block_hash != [0u8; 32]
            && let Some(ph) = root.head.parent_hash
            && ph != [0u8; 32]
        {
            return ph != block_hash;
        }
        false
    }

    fn clear_cached_nodes_except(&mut self, keep_key: ProposalKey) {
        let removed_keys: Vec<ProposalKey> = self
            .nodes
            .keys()
            .copied()
            .filter(|&k| k != keep_key)
            .collect();
        for k in removed_keys {
            self.pending.remove(&k);
            if let Some(n) = self.nodes.remove(&k)
                && n.head.block_hash != [0u8; 32]
            {
                self.by_block_hash.remove(&n.head.block_hash);
            }
        }
    }

    fn active_branch_matches_identity(
        &self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) -> bool {
        let mut cursor = self.active_key;
        let mut hops = 0usize;
        while let Some(ck) = cursor {
            let Some(node) = self.nodes.get(&ck) else {
                break;
            };
            if node.head.block_number == block_number {
                let id_ok = proposal_id
                    .filter(|p| *p != [0u8; 32])
                    .is_none_or(|p| node.head.proposal_id == Some(p) || node.key == ProposalKey(p));
                let hash_ok = block_hash == [0u8; 32] || node.head.block_hash == block_hash;
                return id_ok && hash_ok;
            }
            if node.head.block_number < block_number {
                return false;
            }
            cursor = node.parent_key;
            hops += 1;
            if hops > self.capacity + 4 {
                break;
            }
        }
        false
    }

    fn drain_buffered_receipts_into(
        &mut self,
        node: &mut ProposalNode,
    ) -> Vec<SenderAccountSnapshot> {
        let Some(pending) = self.pending.remove(&node.key) else {
            return Vec::new();
        };
        node.deferred_inclusions.extend(pending.inclusions);
        for r in pending.receipts {
            apply_receipt_to_node(
                node,
                r.sender,
                r.mined_nonce,
                r.balance_after_wei,
                r.applied_price_seq,
            );
        }
        let buffered_accts = pending.accounts;
        if !buffered_accts.is_empty() {
            let map = Arc::make_mut(&mut node.senders);
            for snap in &buffered_accts {
                let overlay = SenderProposalOverlay {
                    next_nonce: snap.latest_nonce,
                    balance_wei: Some(snap.balance_wei),
                };
                if map.get(&snap.address) != Some(&overlay) {
                    map.insert(snap.address, overlay);
                    node.dirty_senders.insert(snap.address);
                }
            }
            return buffered_accts;
        }
        Vec::new()
    }

    /// Returns the finalized baseline sender overlay map.
    pub fn finalized_senders(&self) -> &BTreeMap<[u8; 20], SenderProposalOverlay> {
        &self.finalized_senders
    }

    // ── Internal helpers ──────────────────────────────────────────────────────────────────────────

    fn alloc_seq(&mut self) -> u64 {
        let s = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        s
    }

    fn insert_node(&mut self, node: ProposalNode) {
        if node.head.block_hash != [0u8; 32] {
            self.by_block_hash.insert(node.head.block_hash, node.key);
        }
        self.nodes.insert(node.key, node);
    }

    fn resolve_parent_key(&self, head: &ChainBlockHead) -> Option<ProposalKey> {
        if let Some(ph) = head.parent_hash
            && ph != [0u8; 32]
            && let Some(&pk) = self.by_block_hash.get(&ph)
        {
            return Some(pk);
        }
        // Fallback when feed doesn't populate `parent_hash`: link to active tip if height == active + 1.
        if head.parent_hash.is_none()
            && let Some(cur) = self.active()
            && head.block_number == cur.head.block_number.saturating_add(1)
        {
            return Some(cur.key);
        }
        None
    }

    fn resolve_parent_node(&self, head: &ChainBlockHead) -> Option<ProposalNode> {
        self.resolve_parent_key(head)
            .and_then(|pk| self.nodes.get(&pk).cloned())
    }

    fn detect_reorg(&self, head: &ChainBlockHead, key: ProposalKey) -> bool {
        let Some(cur) = self.active() else {
            return false;
        };
        if key == cur.key {
            return false;
        }
        // Sibling replacement at same height or rewind to lower height.
        if head.block_number <= cur.head.block_number {
            return true;
        }
        // Next block whose parent hash doesn't match our current active head's block hash.
        if head.block_number == cur.head.block_number.saturating_add(1)
            && let Some(ph) = head.parent_hash
            && ph != [0u8; 32]
            && cur.head.block_hash != [0u8; 32]
            && ph != cur.head.block_hash
        {
            return true;
        }
        false
    }

    fn active_branch_proven_disjoint(
        &self,
        rejected_block: u64,
        rejected_hash: [u8; 32],
        rejected_pid: Option<[u8; 32]>,
    ) -> bool {
        // Walk ancestors of active tip looking for the node at `rejected_block`.
        let mut cursor = self.active_key;
        let mut oldest: Option<&ProposalNode> = None;
        while let Some(ck) = cursor {
            let Some(node) = self.nodes.get(&ck) else {
                break;
            };
            if node.head.block_number == rejected_block {
                let same_pid = rejected_pid
                    .filter(|p| *p != [0u8; 32])
                    .is_some_and(|rp| node.head.proposal_id == Some(rp));
                let same_hash = rejected_hash != [0u8; 32] && node.head.block_hash == rejected_hash;
                return !same_pid && !same_hash;
            }
            if node.head.block_number < rejected_block {
                break;
            }
            oldest = Some(node);
            cursor = node.parent_key;
        }
        if let Some(root) = oldest
            && rejected_block.saturating_add(1) == root.head.block_number
            && rejected_hash != [0u8; 32]
            && let Some(ph) = root.head.parent_hash
            && ph != [0u8; 32]
        {
            return ph != rejected_hash;
        }
        false
    }

    fn record_rejected_marker(&mut self, key: ProposalKey, block_hash: [u8; 32]) {
        self.rejected_keys
            .record_with_hash(key, block_hash, self.capacity);
    }

    fn prune_to_capacity(&mut self) {
        while self.nodes.len() > self.capacity {
            let active = self.active_key;
            let active_parent = active.and_then(|k| self.nodes.get(&k)).and_then(|n| n.parent_key);
            let victim = self
                .nodes
                .iter()
                .filter(|&(&k, _)| Some(k) != active && Some(k) != active_parent)
                .min_by_key(|(_, n)| n.seq)
                .map(|(&k, _)| k);
            let Some(vk) = victim else {
                break;
            };
            if let Some(removed) = self.nodes.remove(&vk)
                && removed.head.block_hash != [0u8; 32]
            {
                self.by_block_hash.remove(&removed.head.block_hash);
            }
        }
    }
}

fn apply_receipt_to_node(
    node: &mut ProposalNode,
    sender: [u8; 20],
    mined_nonce: u64,
    balance_after_wei: Option<u128>,
    applied_price_seq: Option<u16>,
) {
    let next_nonce = mined_nonce.saturating_add(1);
    let map = Arc::make_mut(&mut node.senders);
    let entry = map.entry(sender).or_insert(SenderProposalOverlay {
        next_nonce,
        balance_wei: balance_after_wei,
    });
    if next_nonce >= entry.next_nonce {
        entry.next_nonce = next_nonce;
        if balance_after_wei.is_some() {
            entry.balance_wei = balance_after_wei;
        }
    }
    node.dirty_senders.insert(sender);
    if let Some(seq) = applied_price_seq {
        node.highest_applied_price_seq = advance_seq(node.highest_applied_price_seq, seq);
    }
}

#[inline]
fn advance_seq(prev: u16, candidate: u16) -> u16 {
    if candidate != 0 && (prev == 0 || sequence_advances(prev, candidate)) {
        candidate
    } else {
        prev
    }
}

/// Merges an authoritative block snapshot's `canon_seq` with `prev` (which may be ahead by
/// `1..15` from an early `TxIncluded` receipt). Handles normal increments, wraparound, AND
/// `+16` epoch jumps from `syncMultipliers` / `syncMultipliersAndPushPrices`.
#[inline]
fn merge_canonical_seq(prev: u16, canon_seq: u16) -> u16 {
    if canon_seq == 0 {
        prev
    } else if prev == 0 || !sequence_advances(canon_seq, prev) {
        canon_seq
    } else {
        prev
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::DecodedPoolSnapshot;

    fn snap_at(block: u64, _hash: [u8; 32], price_seq: u16) -> Arc<DecodedPoolSnapshot> {
        let mut s = DecodedPoolSnapshot::empty_placeholder(block);
        s.price_sequence = price_seq;
        Arc::new(s)
    }

    fn head_with(
        block: u64,
        hash: u8,
        parent: Option<u8>,
        pid: Option<u8>,
    ) -> ChainBlockHead {
        let mut h = ChainBlockHead::new(
            block,
            [hash; 32],
            parent.map(|p| [p; 32]),
            1_000_000_000,
        );
        h.proposal_id = pid.map(|p| [p; 32]);
        h
    }

    #[test]
    fn interleaved_early_events_share_one_eviction_order() {
        let mut tree = ProposalTree::new(4);
        let key = |n| ProposalKey([n; 32]);
        let account = |n| SenderAccountSnapshot {
            address: [n; 20],
            latest_nonce: 7,
            pending_nonce: 7,
            balance_wei: 99,
            block_number: 101,
        };
        tree.record_account_snapshot_for_proposal(Some(key(5).0), account(5));
        for n in [2, 3, 4, 5] {
            let proposal = key(n);
            tree.record_tx_inclusion(Some(proposal.0), [n; 20], 6, None, None);
            tree.defer_inclusion(
                proposal,
                ChainTxInclusion {
                    proposal_id: Some(proposal.0),
                    ..Default::default()
                },
            );
        }
        // A fifth key arrives on the account stream. All fragments of the oldest key leave together.
        tree.record_account_snapshot_for_proposal(Some(key(1).0), account(1));
        assert!(!tree.pending.contains_key(&key(5)));
        for n in [2, 3, 4] {
            let pending = tree.pending.remove(&key(n)).unwrap();
            assert_eq!((pending.receipts.len(), pending.inclusions.len()), (1, 1));
        }
        assert_eq!(tree.pending.remove(&key(1)).unwrap().accounts.len(), 1);
    }

    #[test]
    fn rejected_ids_share_a_hash_until_the_last_id_is_evicted() {
        let key = |n| ProposalKey([n; 32]);
        let mut rejected = RecentProposals::default();
        let hash = key(42);
        // A hash-only rejection can be completed later without consuming another slot.
        rejected.record(hash, 1);
        rejected.record_with_hash(key(1), hash.0, 1);
        rejected.record_with_hash(key(2), hash.0, 1);
        rejected.record_with_hash(key(1), hash.0, 1);
        for id in 3..=8 {
            rejected.record(key(id), 1);
        }
        assert!(rejected.contains(&key(1)));
        assert!(rejected.contains(&key(2)));
        assert!(rejected.contains(&hash));

        rejected.record(key(9), 1);
        assert!(!rejected.contains(&key(1)));
        assert!(rejected.contains(&key(2)));
        assert!(rejected.contains(&hash));
        rejected.record(key(10), 1);
        assert!(!rejected.contains(&key(2)));
        assert!(!rejected.contains(&hash));
    }

    #[test]
    fn overflow_evicts_oldest_arrival_and_preserves_recent_rejections() {
        let mut queued: ProposalBuffer<Vec<u8>> = ProposalBuffer::default();
        let key = |n| ProposalKey([n; 32]);
        for n in [8, 1, 8, 4] {
            queued.get_or_insert(key(n), 2).push(n);
        }
        assert!(queued.remove(&key(8)).is_none());
        assert_eq!(queued.remove(&key(1)), Some(vec![1]));
        assert_eq!(queued.remove(&key(4)), Some(vec![4]));
        let mut rejected = RecentProposals::default();
        for n in 1..100 {
            rejected.record(key(n), 4);
        }
        assert!(!rejected.contains(&key(1)));
        assert!(rejected.contains(&key(98)) && rejected.contains(&key(99)));
    }
    #[test]
    fn rejecting_old_sibling_never_rolls_back_valid_descendant() {
        let mut tree = ProposalTree::new(16);
        let h100 = head_with(100, 100, None, Some(100));
        tree.seed_canonical(h100, snap_at(100, [100; 32], 1), None, false)
            .unwrap();

        // Proposal 101A arrives first
        let h101a = head_with(101, 11, Some(100), Some(11));
        assert!(matches!(
            tree.apply_block([0xAA; 20], h101a, &[], None),
            BlockApplyOutcome::Applied { .. }
        ));
        // Replacement sibling 101B arrives, then 102B builds on 101B
        let h101b = head_with(101, 12, Some(100), Some(12));
        assert!(matches!(
            tree.apply_block([0xAA; 20], h101b, &[], None),
            BlockApplyOutcome::Applied { reorg_detected: true, .. }
        ));
        let h102b = head_with(102, 22, Some(12), Some(22));
        assert!(matches!(
            tree.apply_block([0xAA; 20], h102b, &[], None),
            BlockApplyOutcome::Applied { reorg_detected: false, .. }
        ));
        assert_eq!(tree.active_head().unwrap().block_number, 102);
        assert_eq!(tree.active_pool().unwrap().parent_block_hash, [12; 32]);

        // Late rejection of 101A must leave 102B completely untouched!
        let rej = tree.reject(101, [11; 32], Some([11; 32]));
        assert!(matches!(rej, RejectionOutcome::InactiveBranchPruned { pruned_count: 1 }));
        assert_eq!(tree.active_head().unwrap().block_number, 102);
        assert_eq!(tree.active_head().unwrap().block_hash, [22; 32]);
        // Delayed resnapshot for rejected 101A must be refused.
        assert!(
            tree.seed_canonical(head_with(101, 11, Some(100), Some(11)), snap_at(101, [11; 32], 1), None, true)
                .is_err()
        );
    }

    #[test]
    fn rejecting_active_proposal_restores_ancestor_pool_nonces_and_seq() {
        let mut tree = ProposalTree::new(16);
        let sender = [0x11; 20];
        let mut base_senders = BTreeMap::new();
        base_senders.insert(
            sender,
            SenderProposalOverlay {
                next_nonce: 4,
                balance_wei: Some(10_000),
            },
        );
        tree.seed_canonical(
            head_with(100, 100, None, Some(100)),
            snap_at(100, [100; 32], 2),
            Some(base_senders),
            false,
        )
        .unwrap();

        // Speculative proposal 101A mines nonce 4 and advances price seq to 3
        let h101a = head_with(101, 11, Some(100), Some(11));
        assert!(matches!(
            tree.apply_block([0xAA; 20], h101a, &[], None),
            BlockApplyOutcome::Applied { .. }
        ));
        tree.record_tx_inclusion(Some([11; 32]), sender, 4, Some(9_500), Some(3));
        assert_eq!(tree.active().unwrap().senders[&sender].next_nonce, 5);
        assert_eq!(tree.active().unwrap().highest_applied_price_seq, 3);

        // Reject 101A -> rolls back atomically to 100 with nonce 4 and seq 2!
        let epoch_before = tree.chain_epoch();
        match tree.reject(101, [11; 32], Some([11; 32])) {
            RejectionOutcome::RolledBack {
                pruned_count,
                new_tip,
                reverted_senders,
            } => {
                assert_eq!(pruned_count, 1);
                assert_eq!(new_tip.head.block_number, 100);
                assert_eq!(new_tip.senders[&sender].next_nonce, 4);
                assert_eq!(new_tip.highest_applied_price_seq, 2);
                assert!(reverted_senders.contains(&sender));
            }
            other => panic!("expected RolledBack, got {other:?}"),
        }
        assert!(tree.chain_epoch() > epoch_before);
    }

    #[test]
    fn sibling_proposals_isolate_txn_end_sender_overlays() {
        let mut tree = ProposalTree::new(16);
        let sender = [0x22; 20];
        let mut base = BTreeMap::new();
        base.insert(
            sender,
            SenderProposalOverlay {
                next_nonce: 7,
                balance_wei: Some(50_000),
            },
        );
        tree.seed_canonical(
            head_with(100, 100, None, Some(100)),
            snap_at(100, [100; 32], 1),
            Some(base),
            false,
        )
        .unwrap();

        // Proposal 101A arrives and mines nonce 7
        tree.apply_block([0xAA; 20], head_with(101, 11, Some(100), Some(11)), &[], None);
        tree.record_tx_inclusion(Some([11; 32]), sender, 7, Some(49_000), None);
        assert_eq!(tree.node(ProposalKey([11; 32])).unwrap().senders[&sender].next_nonce, 8);

        // Sibling 101B forks from 100 -> inherits 100's clean nonce 7, NOT 101A's nonce 8!
        tree.apply_block([0xAA; 20], head_with(101, 12, Some(100), Some(12)), &[], None);
        assert_eq!(tree.active().unwrap().senders[&sender].next_nonce, 7);
    }

    #[test]
    fn proposal_scoped_account_updates_isolate_unseen_and_drain_on_arrival() {
        let mut tree = ProposalTree::new(16);
        let sender = [0x33; 20];
        let mut base = BTreeMap::new();
        base.insert(
            sender,
            SenderProposalOverlay {
                next_nonce: 2,
                balance_wei: Some(10_000),
            },
        );
        tree.seed_canonical(
            head_with(100, 100, None, Some(100)),
            snap_at(100, [100; 32], 1),
            Some(base),
            false,
        )
        .unwrap();

        // Pre-proposal account updates for unseen 101A and 101B must NOT mutate active root 100!
        assert!(!tree.record_account_snapshot_for_proposal(
            Some([11; 32]),
            SenderAccountSnapshot {
                address: sender,
                latest_nonce: 3,
                pending_nonce: 3,
                balance_wei: 9_500,
                block_number: 101,
            },
        ));
        assert!(!tree.record_account_snapshot_for_proposal(
            Some([12; 32]),
            SenderAccountSnapshot {
                address: sender,
                latest_nonce: 4,
                pending_nonce: 4,
                balance_wei: 8_000,
                block_number: 101,
            },
        ));
        assert_eq!(tree.active().unwrap().senders[&sender].next_nonce, 2);
        assert_eq!(tree.active().unwrap().senders[&sender].balance_wei, Some(10_000));

        // Reject unseen 101B -> drops its buffered account update cleanly.
        let _ = tree.reject(101, [12; 32], Some([12; 32]));

        // Accept 101A -> drains buffered account update onto 101A automatically!
        tree.apply_block([0xAA; 20], head_with(101, 11, Some(100), Some(11)), &[], None);
        assert_eq!(tree.active().unwrap().senders[&sender].next_nonce, 3);
        assert_eq!(tree.active().unwrap().senders[&sender].balance_wei, Some(9_500));
    }

    #[test]
    fn finality_below_cached_root_stays_synced_and_parent_mismatch_conflicts() {
        let mut tree = ProposalTree::new(16);
        tree.seed_canonical(
            head_with(100, 100, Some(99), Some(100)),
            snap_at(100, [100; 32], 1),
            None,
            false,
        )
        .unwrap();
        let _ = tree.apply_block([0xAA; 20], head_with(101, 101, Some(100), Some(101)), &[], None);
        let epoch_before = tree.chain_epoch();

        // Lagged finality at 99 matching root's parent_hash and older 98 below root must NOT
        // trigger a spurious conflict or epoch bump.
        assert!(matches!(
            tree.mark_finalized(99, [99; 32], None),
            FinalizationOutcome::Unchanged
        ));
        assert!(tree.is_synced());
        assert_eq!(tree.chain_epoch(), epoch_before);
        assert_eq!(tree.finalized_block(), 99);

        assert!(matches!(
            tree.mark_finalized(98, [98; 32], None),
            FinalizationOutcome::Unchanged
        ));
        assert!(tree.is_synced());
        assert_eq!(tree.chain_epoch(), epoch_before);

        // Contradicting block_hash at root - 1 MUST still conflict and force resnapshot!
        let mut tree2 = ProposalTree::new(16);
        tree2
            .seed_canonical(
                head_with(100, 100, Some(99), Some(100)),
                snap_at(100, [100; 32], 1),
                None,
                false,
            )
            .unwrap();
        let _ = tree2.apply_block([0xAA; 20], head_with(101, 101, Some(100), Some(101)), &[], None);
        assert!(matches!(
            tree2.mark_finalized(99, [0xEE; 32], None),
            FinalizationOutcome::NeedsResnapshot { .. }
        ));
        assert!(!tree2.is_synced());
    }

    #[test]
    fn reseed_and_disconnected_snapshot_drop_old_nodes_preventing_finality_rewind() {
        let mut tree = ProposalTree::new(16);
        tree.seed_canonical(
            head_with(100, 100, None, Some(100)),
            snap_at(100, [100; 32], 1),
            None,
            false,
        )
        .unwrap();
        let _ = tree.apply_block(
            [0xAA; 20],
            head_with(101, 101, Some(100), Some(101)),
            &[],
            Some(snap_at(101, [101; 32], 2)),
        );

        // Recovery re-seed at disconnected RPC head 102 (no parent_hash link to 100/101).
        tree.seed_canonical(
            head_with(102, 102, None, Some(102)),
            snap_at(102, [102; 32], 3),
            None,
            true,
        )
        .unwrap();
        assert_eq!(tree.active().unwrap().head.block_number, 102);
        assert_eq!(tree.active().unwrap().pool.price_sequence, 3);

        // Late finality for old block 100 MUST NOT rewind active head back to 100!
        assert!(matches!(
            tree.mark_finalized(100, [100; 32], None),
            FinalizationOutcome::Unchanged
        ));
        assert!(tree.is_synced());
        assert_eq!(tree.active().unwrap().head.block_number, 102);
        assert_eq!(tree.active().unwrap().pool.price_sequence, 3);

        // Same invariant when a disconnected full snapshot arrives via `apply_block`:
        let _ = tree.apply_block(
            [0xAA; 20],
            head_with(105, 105, None, Some(105)),
            &[],
            Some(snap_at(105, [105; 32], 7)),
        );
        assert!(matches!(
            tree.mark_finalized(102, [102; 32], None),
            FinalizationOutcome::Unchanged
        ));
        assert!(tree.is_synced());
        assert_eq!(tree.active().unwrap().head.block_number, 105);
        assert_eq!(tree.active().unwrap().pool.price_sequence, 7);
    }
}
