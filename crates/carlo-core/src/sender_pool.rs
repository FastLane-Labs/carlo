//! Multi-EOA rotation, nonce tracking, and RPC-polling desync recovery.
//!
//! Designed specifically for operators who poll a remote/public Monad RPC (no
//! local node execution-events stream required). Handles:
//! - Round-robin rotation across approved updater EOAs
//! - Strict in-flight nonce/fee tracking
//! - Automatic detection and canonical RPC recovery of desynced nonces
//! - Monad-compatible fee bumps (>= 115%) when replacing an unmined nonce

use crate::execution::SenderTier;
use crate::proposal_tree::SenderProposalOverlay;
use crate::signer::LocalSigner;
use anyhow::{Result, bail};
use std::collections::{BTreeMap, HashMap, HashSet};

pub const DEFAULT_REPLACEMENT_BUMP_PCT: u128 = 15;

#[derive(Clone, Debug)]
pub struct SenderAccountSnapshot {
    pub address: [u8; 20],
    pub latest_nonce: u64,
    pub pending_nonce: u64,
    pub balance_wei: u128,
    pub block_number: u64,
}

/// Read-only preview of the exact EOA, nonce, and post-replacement fees that
/// [`SenderPool::acquire_for_tx_tiered`] would assign without mutating pool state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SenderPreview {
    pub address: [u8; 20],
    pub nonce: u64,
    pub balance_wei: u128,
    pub effective_fee_cap: u128,
    pub effective_tip_cap: u128,
    pub min_replacement_fee_cap: u128,
    pub min_replacement_tip_cap: u128,
    pub is_replacement: bool,
}

/// Typed failure classification returned by [`SenderPool::preview_acquire_tiered`] and
/// [`SenderPool::acquire_for_tx_tiered_typed`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SenderAcquireError {
    NoSyncedSenders,
    AllSendersBusy,
    SpecificSenderUnavailable,
    TipCapExceeded,
    InsufficientFunds { min_needed_wei: u128 },
}

impl std::fmt::Display for SenderAcquireError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NoSyncedSenders => {
                f.write_str("no synced updater EOAs available (waiting for RPC account sync)")
            }
            Self::AllSendersBusy => f.write_str("all updater EOAs currently in use"),
            Self::SpecificSenderUnavailable => {
                f.write_str("requested specific updater EOA is unknown, unsynced, or busy")
            }
            Self::TipCapExceeded => f.write_str(
                "no idle updater EOA fits effective priority fee cap (replacement bump too high)",
            ),
            Self::InsufficientFunds { min_needed_wei } => write!(
                f,
                "no idle updater EOA has at least {min_needed_wei} wei MON (including replacement bump)"
            ),
        }
    }
}

impl std::error::Error for SenderAcquireError {}

#[derive(Clone, Debug)]
pub struct SenderAssignment {
    pub assignment_id: u64,
    pub address: [u8; 20],
    pub signer: LocalSigner,
    pub nonce: u64,
    pub balance_wei: u128,
    /// Final effective maxFeePerGas (already incorporates >=15% replacement bump if replacing an unmined nonce).
    pub effective_fee_cap: u128,
    /// Final effective maxPriorityFeePerGas (already incorporates >=15% replacement bump if replacing an unmined nonce).
    pub effective_tip_cap: u128,
    /// If replacing an unmined tx at the same nonce, caller MUST ensure fee_cap and tip_cap
    /// are bumped at least to these minimums so Monad's mempool accepts the replacement.
    pub min_replacement_fee_cap: u128,
    pub min_replacement_tip_cap: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RpcErrorAction {
    /// Transaction is already live in the mempool; keep assignment active and watch its receipt!
    AlreadyKnown,
    /// Nonce desync detected; sender has been marked `needs_resync = true` and released.
    NeedsNonceResync,
    /// Replacement fee too low; sender bumped minimum replacement fee and released.
    NeedsHigherFee,
    /// Sender lacks MON balance; marked underfunded for refill coordinator.
    InsufficientFunds,
    /// Transient transport/RPC error; sender released without advancing nonce.
    TransientRelease,
}

#[derive(Clone, Debug)]
pub struct SenderStatus {
    pub address: [u8; 20],
    pub nonce: u64,
    pub pending_nonce: u64,
    pub balance_wei: u128,
    pub in_use: bool,
    pub needs_resync: bool,
    pub high_balance: bool,
    pub last_target_block: u64,
    pub last_tx_hash: Option<[u8; 32]>,
    pub desync_recoveries: u64,
}

/// Per-leg fee and tier requirements for [`SenderPool::acquire_exclusive_pair_typed`].
#[derive(Clone, Copy, Debug)]
pub struct ExclusivePairLegReq {
    pub gas_limit: u64,
    pub desired_fee_cap: u128,
    pub desired_tip_cap: u128,
    pub value_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
    pub tier: SenderTier,
}

struct SenderSlot {
    signer: LocalSigner,
    address: [u8; 20],
    high_balance: bool,
    nonce: u64,
    /// Highest nonce strictly confirmed mined via canonical receipt or RPC `latest_nonce`.
    /// Prevents a load-balanced lagging RPC backend from rolling `nonce` backward after `mark_mined`.
    confirmed_nonce: u64,
    pending_nonce: u64,
    balance_wei: u128,
    in_use: bool,
    /// True between `acquire_for_tx*` and `mark_submitted` (tx is still being signed / broadcast).
    /// Prevents concurrent background RPC polls from expiring an in-progress submission based on
    /// the sender's previous `last_target_block`!
    broadcast_pending: bool,
    /// True when a pre-broadcast watchdog timed out while transport outcome was still unknown,
    /// quarantining this sender (`needs_resync = true`) until either a late `mark_submitted` or an
    /// assignment-scoped RPC reconciliation establishes canonical nonce/mempool state.
    broadcast_timed_out: bool,
    needs_resync: bool,
    /// True when an explicit RPC balance refresh was requested (e.g. after a FastLane/value tx on
    /// a feed without account updates) without weakening `last_synced_block` stale-RPC protection.
    needs_balance_refresh: bool,
    initialized: bool,
    assignment_id: u64,
    last_tx_hash: Option<[u8; 32]>,
    last_mined_proposal_id: Option<[u8; 32]>,
    last_target_block: u64,
    last_fee_cap: u128,
    last_tip_cap: u128,
    was_last_mined: bool,
    last_synced_block: u64,
    desync_recoveries: u64,
}

pub struct SenderPool {
    slots: Vec<SenderSlot>,
    by_address: HashMap<[u8; 20], usize>,
    next_cursor: usize,
    high_cursor: usize,
    next_assignment_id: u64,
    reuse_after_blocks: u64,
    idle_poll_interval_blocks: u64,
    replacement_bump_pct: u128,
    proportional_replacement_tip: bool,
}

impl SenderPool {
    pub fn new(signers: Vec<LocalSigner>, reuse_after_blocks: u64) -> Result<Self> {
        Self::new_with_idle_poll(signers, reuse_after_blocks, 15)
    }

    pub fn new_with_idle_poll(
        signers: Vec<LocalSigner>,
        reuse_after_blocks: u64,
        idle_poll_interval_blocks: u64,
    ) -> Result<Self> {
        if signers.is_empty() {
            bail!("sender pool requires at least one updater signer");
        }
        let mut by_address = HashMap::with_capacity(signers.len());
        let mut slots = Vec::with_capacity(signers.len());
        for signer in signers {
            let addr = signer.address();
            if by_address.contains_key(&addr) {
                bail!("duplicate updater private key for 0x{}", hex::encode(addr));
            }
            by_address.insert(addr, slots.len());
            slots.push(SenderSlot {
                signer,
                address: addr,
                high_balance: false,
                nonce: 0,
                confirmed_nonce: 0,
                pending_nonce: 0,
                balance_wei: 0,
                in_use: false,
                broadcast_pending: false,
                broadcast_timed_out: false,
                needs_resync: true,
                needs_balance_refresh: false,
                initialized: false,
                assignment_id: 0,
                last_tx_hash: None,
                last_mined_proposal_id: None,
                last_target_block: 0,
                last_fee_cap: 0,
                last_tip_cap: 0,
                was_last_mined: true,
                last_synced_block: 0,
                desync_recoveries: 0,
            });
        }
        Ok(Self {
            slots,
            by_address,
            next_cursor: 0,
            high_cursor: 0,
            next_assignment_id: 1,
            reuse_after_blocks: reuse_after_blocks.max(1),
            idle_poll_interval_blocks: idle_poll_interval_blocks.max(1),
            replacement_bump_pct: DEFAULT_REPLACEMENT_BUMP_PCT,
            proportional_replacement_tip: true,
        })
    }

    /// Configures the minimum percentage fee bump applied when replacing an unmined nonce
    /// (default: `15` for +15%; configurable to match target mempool rules).
    pub fn with_replacement_bump_pct(mut self, pct: u128) -> Self {
        self.replacement_bump_pct = pct;
        self
    }

    /// When `true` (default), if replacing an unmined nonce bumps `effective_fee_cap` above
    /// `desired_fee_cap`, proportionally scales `desired_tip_cap` (ceiling-rounded, floored at
    /// `min_replacement_tip_cap` and capped at `effective_fee_cap`).
    pub fn with_proportional_replacement_tip(mut self, enabled: bool) -> Self {
        self.proportional_replacement_tip = enabled;
        self
    }

    /// Designates a subset of updater addresses as high-balance EOAs preferred for
    /// [`SenderTier::HighBalance`] requests (e.g. taker bids/PGA) while leaving the rest as
    /// standard EOAs preferred for [`SenderTier::Standard`] requests (e.g. Maker updates).
    pub fn with_high_balance_senders(mut self, addresses: &[[u8; 20]]) -> Self {
        let set: HashSet<[u8; 20]> = addresses.iter().copied().collect();
        for slot in &mut self.slots {
            slot.high_balance = set.contains(&slot.address);
        }
        self
    }

    pub fn replacement_bump_pct(&self) -> u128 {
        self.replacement_bump_pct
    }

    pub fn slot_count(&self) -> usize {
        self.slots.len()
    }

    /// Returns a cloned [`LocalSigner`] for `address`, enabling custom transports or tooling to
    /// initialize per-EOA signing scratch state at startup.
    pub fn signer_for(&self, address: [u8; 20]) -> Option<LocalSigner> {
        self.by_address
            .get(&address)
            .map(|&idx| self.slots[idx].signer.clone())
    }

    /// Returns `true` if `address` is one of this pool's managed updater EOAs.
    #[inline]
    pub fn contains_address(&self, address: &[u8; 20]) -> bool {
        self.by_address.contains_key(address)
    }

    /// O(1) lookup of an EOA's current cached native balance (wei) with zero allocation.
    #[inline]
    pub fn balance_of(&self, address: [u8; 20]) -> Option<u128> {
        self.by_address
            .get(&address)
            .map(|&idx| self.slots[idx].balance_wei)
    }

    /// Flag an EOA so the next poll refreshes its canonical RPC balance/nonce
    /// (e.g. after a FastLane bid or external/refill transfer) while preserving
    /// `last_synced_block` stale-RPC protection.
    pub fn mark_needs_balance_refresh(&mut self, address: [u8; 20]) {
        if let Some(&idx) = self.by_address.get(&address) {
            self.slots[idx].needs_balance_refresh = true;
        }
    }

    /// Returns `true` iff `address` is initialized, idle, and not quarantined for resync.
    #[inline]
    pub fn is_sender_idle_and_synced(&self, address: [u8; 20]) -> bool {
        self.by_address.get(&address).is_some_and(|&idx| {
            let s = &self.slots[idx];
            s.initialized && !s.in_use && !s.needs_resync
        })
    }

    /// Quarantines a sender whose pre-broadcast transport outcome timed out without releasing the
    /// nonce for reuse, preserving replacement fee floors until canonical RPC reconciliation or a
    /// late `mark_submitted` resolves the dispatch.
    pub fn mark_broadcast_timed_out(
        &mut self,
        assignment: &SenderAssignment,
        fee_cap: u128,
        tip_cap: u128,
    ) {
        if let Some(&idx) = self.by_address.get(&assignment.address) {
            let slot = &mut self.slots[idx];
            if slot.assignment_id == assignment.assignment_id {
                slot.broadcast_pending = false;
                slot.broadcast_timed_out = true;
                slot.needs_resync = true;
                slot.was_last_mined = false;
                slot.last_fee_cap = slot.last_fee_cap.max(fee_cap);
                slot.last_tip_cap = slot.last_tip_cap.max(tip_cap);
            }
        }
    }

    pub fn addresses(&self) -> Vec<[u8; 20]> {
        self.slots.iter().map(|s| s.address).collect()
    }

    pub fn statuses(&self) -> Vec<SenderStatus> {
        self.slots
            .iter()
            .map(|s| SenderStatus {
                address: s.address,
                nonce: s.nonce,
                pending_nonce: s.pending_nonce,
                balance_wei: s.balance_wei,
                in_use: s.in_use,
                needs_resync: s.needs_resync,
                high_balance: s.high_balance,
                last_target_block: s.last_target_block,
                last_tx_hash: s.last_tx_hash,
                desync_recoveries: s.desync_recoveries,
            })
            .collect()
    }

    /// Returns addresses that currently need an RPC nonce/balance poll:
    /// - uninitialized or explicitly flagged `needs_resync`
    /// - in-flight transactions whose target block is at least `reuse_after_blocks` behind `head_block`
    /// - idle senders whose last sync is at least `idle_poll_interval_blocks` old (discovers external top-ups!)
    /// - all addresses on periodic sweep when `include_all == true`
    pub fn addresses_needing_poll(&self, head_block: u64, include_all: bool) -> Vec<[u8; 20]> {
        self.poll_targets(head_block, include_all)
            .into_iter()
            .map(|(addr, _)| addr)
            .collect()
    }

    /// Returns `(address, observed_assignment_id)` pairs needing an RPC nonce/balance poll.
    /// Passing `observed_assignment_id` back to [`Self::reconcile_rpc_snapshot_for_assignment`] prevents
    /// an asynchronous RPC poll started before a new acquisition from expiring that newer submission.
    pub fn poll_targets(&self, head_block: u64, include_all: bool) -> Vec<([u8; 20], u64)> {
        self.poll_targets_with_options(head_block, include_all, true)
    }

    /// Same as [`Self::poll_targets`], allowing callers backed by a live `provides_account_updates`
    /// execution-events stream to set `poll_idle = false` so healthy idle senders emit zero
    /// steady-state HTTP RPC polls while uninitialized, desynced, and stuck-in-flight safety nets
    /// remain active.
    pub fn poll_targets_with_options(
        &self,
        head_block: u64,
        include_all: bool,
        poll_idle: bool,
    ) -> Vec<([u8; 20], u64)> {
        self.slots
            .iter()
            .filter(|s| {
                include_all
                    || !s.initialized
                    || s.needs_resync
                    || (!s.in_use && s.needs_balance_refresh)
                    || (s.in_use
                        && !s.broadcast_pending
                        && head_block >= s.last_target_block.saturating_add(self.reuse_after_blocks))
                    || (poll_idle
                        && !s.in_use
                        && head_block
                            >= s.last_synced_block.saturating_add(self.idle_poll_interval_blocks))
            })
            .map(|s| (s.address, s.assignment_id))
            .collect()
    }

    /// O(1) allocation-free check for whether any sender requires an RPC poll under the given options.
    pub fn has_poll_targets(&self, head_block: u64, include_all: bool, poll_idle: bool) -> bool {
        self.slots.iter().any(|s| {
            include_all
                || !s.initialized
                || s.needs_resync
                || (!s.in_use && s.needs_balance_refresh)
                || (s.in_use
                    && !s.broadcast_pending
                    && head_block >= s.last_target_block.saturating_add(self.reuse_after_blocks))
                || (poll_idle
                    && !s.in_use
                    && head_block
                        >= s.last_synced_block.saturating_add(self.idle_poll_interval_blocks))
        })
    }

    /// Reconcile a canonical RPC account snapshot (`latest` nonce, `pending` nonce, balance).
    /// Handles startup seeding, mined confirmations, external/displaced nonce jumps, and
    /// stale unmined transaction reuse!
    pub fn reconcile_rpc_snapshot(&mut self, snap: SenderAccountSnapshot) {
        self.reconcile_rpc_snapshot_for_assignment(snap, None);
    }

    /// Same as [`Self::reconcile_rpc_snapshot`], scoped to the `observed_assignment_id` that was active
    /// when the asynchronous RPC poll began so a stale pre-acquisition poll can never release a
    /// freshly acquired or newly broadcast sender assignment!
    pub fn reconcile_rpc_snapshot_for_assignment(
        &mut self,
        snap: SenderAccountSnapshot,
        observed_assignment_id: Option<u64>,
    ) {
        let Some(&idx) = self.by_address.get(&snap.address) else {
            return;
        };
        let slot = &mut self.slots[idx];
        // Ignore stale pre-acquisition RPC polls while a timed-out pre-broadcast assignment is
        // quarantined awaiting reconciliation for this exact assignment.
        if slot.in_use
            && slot.broadcast_timed_out
            && observed_assignment_id.is_some_and(|obs| obs != slot.assignment_id)
        {
            return;
        }
        if snap.block_number < slot.last_synced_block && slot.initialized && !slot.needs_resync {
            return;
        }
        slot.last_synced_block = snap.block_number;
        slot.balance_wei = snap.balance_wei;
        slot.needs_balance_refresh = false;
        slot.pending_nonce = snap.pending_nonce.max(snap.latest_nonce);

        if !slot.initialized {
            slot.initialized = true;
            slot.needs_resync = false;
            slot.confirmed_nonce = snap.latest_nonce;
            if slot.in_use {
                // Preserve a startup-restored pending reservation unless chain state proves it
                // already mined (`latest_nonce > restored_nonce`) or the restored nonce is ahead
                // of chain latest (nonce gap). Once the target block + reuse window has elapsed,
                // allow replacement while retaining `was_last_mined = false` and fee floors.
                if snap.latest_nonce > slot.nonce {
                    slot.nonce = snap.latest_nonce;
                    slot.in_use = false;
                    slot.broadcast_pending = false;
                    slot.was_last_mined = true;
                    slot.last_tx_hash = None;
                    slot.last_fee_cap = 0;
                    slot.last_tip_cap = 0;
                } else if snap.latest_nonce == slot.nonce {
                    slot.pending_nonce = slot.pending_nonce.max(slot.nonce.saturating_add(1));
                    slot.was_last_mined = false;
                    if snap.block_number
                        >= slot.last_target_block.saturating_add(self.reuse_after_blocks)
                    {
                        slot.in_use = false;
                    }
                } else {
                    slot.nonce = snap.latest_nonce;
                    slot.in_use = false;
                    slot.broadcast_pending = false;
                    slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
                    slot.last_tx_hash = None;
                    slot.last_fee_cap = 0;
                    slot.last_tip_cap = 0;
                }
                return;
            }
            // On startup, use canonical latest nonce; if pending > latest there is an unknown
            // in-flight tx, so mark `was_last_mined = false` so replacement rules apply if reused.
            slot.nonce = snap.latest_nonce;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.in_use = false;
            slot.broadcast_pending = false;
            return;
        }

        // Case 1: Canonical nonce moved forward -> previous tx(s) landed or were displaced!
        if snap.latest_nonce > slot.nonce {
            if slot.needs_resync {
                slot.desync_recoveries += 1;
            }
            slot.nonce = snap.latest_nonce;
            slot.confirmed_nonce = slot.confirmed_nonce.max(snap.latest_nonce);
            slot.in_use = false;
            slot.broadcast_pending = false;
            slot.broadcast_timed_out = false;
            slot.needs_resync = false;
            slot.last_mined_proposal_id = None;
            slot.was_last_mined = true;
            slot.last_tx_hash = None;
            slot.last_fee_cap = 0;
            slot.last_tip_cap = 0;
            return;
        }

        // Case 2: Canonical nonce is strictly behind our local nonce.
        if snap.latest_nonce < slot.nonce {
            // Protect against load-balanced lagging RPC nodes returning a stale pre-mined nonce
            // immediately after `mark_mined` observed a receipt! Only roll backward if an explicit
            // resync was requested (e.g. after a reorg / `nonce too high` error).
            if !slot.needs_resync && snap.latest_nonce < slot.confirmed_nonce {
                return;
            }
            slot.nonce = snap.latest_nonce;
            slot.confirmed_nonce = snap.latest_nonce;
            slot.in_use = false;
            slot.broadcast_pending = false;
            slot.broadcast_timed_out = false;
            slot.needs_resync = false;
            slot.last_mined_proposal_id = None;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.desync_recoveries += 1;
            return;
        }

        // Case 3: Canonical nonce == local nonce.
        if slot.needs_resync {
            slot.needs_resync = false;
            slot.last_mined_proposal_id = None;
            slot.in_use = false;
            slot.broadcast_pending = false;
            slot.broadcast_timed_out = false;
            slot.was_last_mined = snap.pending_nonce <= snap.latest_nonce;
            slot.desync_recoveries += 1;
            return;
        }

        // Only expire a confirmed-broadcast assignment that matches the generation observed when
        // this poll started; NEVER release a `broadcast_pending` slot or a newer acquisition!
        if slot.in_use
            && !slot.broadcast_pending
            && observed_assignment_id.is_none_or(|obs| obs == slot.assignment_id)
            && snap.block_number >= slot.last_target_block.saturating_add(self.reuse_after_blocks)
        {
            slot.in_use = false;
            slot.was_last_mined = false;
        }
    }

    /// Acquire the next idle, synced, sufficiently funded EOA via round-robin rotation.
    /// Computes each candidate's final effective fees (including >=15% replacement bump if reusing an
    /// unmined nonce) BEFORE checking balance affordability!
    pub fn acquire_for_tx(
        &mut self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
    ) -> Result<SenderAssignment> {
        self.acquire_for_tx_capped(gas_limit, desired_fee_cap, desired_tip_cap, value_wei, None)
    }

    /// Same as `acquire_for_tx`, with an optional ceiling `max_effective_tip_cap` that skips any
    /// EOA whose replacement bump would push `effective_tip` above the caller's economic budget
    /// (used for opportunistic taker swaps while Maker price updates keep `None`).
    pub fn acquire_for_tx_capped(
        &mut self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
    ) -> Result<SenderAssignment> {
        self.acquire_for_tx_tiered(
            gas_limit,
            desired_fee_cap,
            desired_tip_cap,
            value_wei,
            max_effective_tip_cap,
            SenderTier::Any,
        )
    }

    /// Read-only preview of the EOA, nonce, and final post-replacement fees that
    /// [`Self::acquire_for_tx_tiered`] would assign — lets strategies inspect exact gas/RBF spend
    /// and affordability before building calldata or committing local reservations.
    pub fn preview_acquire_tiered(
        &self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
        tier: SenderTier,
    ) -> std::result::Result<SenderPreview, SenderAcquireError> {
        let (_, preview, _) = self.select_candidate_slot(
            gas_limit,
            desired_fee_cap,
            desired_tip_cap,
            value_wei,
            max_effective_tip_cap,
            tier,
        )?;
        Ok(preview)
    }

    /// Typed variant of [`Self::acquire_for_tx_tiered`] returning [`SenderAcquireError`] directly
    /// so callers can classify exact rejection reasons without string matching.
    pub fn acquire_for_tx_tiered_typed(
        &mut self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
        tier: SenderTier,
    ) -> std::result::Result<SenderAssignment, SenderAcquireError> {
        let (idx, preview, used_high_cursor) = self.select_candidate_slot(
            gas_limit,
            desired_fee_cap,
            desired_tip_cap,
            value_wei,
            max_effective_tip_cap,
            tier,
        )?;
        let len = self.slots.len();
        let assignment_id = self.next_assignment_id;
        self.next_assignment_id += 1;
        let slot = &mut self.slots[idx];
        slot.in_use = true;
        slot.broadcast_pending = true;
        slot.assignment_id = assignment_id;
        if !matches!(tier, SenderTier::Specific(_)) {
            if used_high_cursor {
                self.high_cursor = (idx + 1) % len;
            } else {
                self.next_cursor = (idx + 1) % len;
            }
        }
        Ok(SenderAssignment {
            assignment_id,
            address: preview.address,
            signer: slot.signer.clone(),
            nonce: preview.nonce,
            balance_wei: preview.balance_wei,
            effective_fee_cap: preview.effective_fee_cap,
            effective_tip_cap: preview.effective_tip_cap,
            min_replacement_fee_cap: preview.min_replacement_fee_cap,
            min_replacement_tip_cap: preview.min_replacement_tip_cap,
        })
    }

    /// Atomically acquires ONE `(sender, nonce)` reservation for two mutually exclusive
    /// pre-signed alternatives (`primary` and `fallback`), intersecting their [`SenderTier`]
    /// requirements and evaluating EACH leg's own tip cap, proportional replacement bump, and
    /// balance affordability independently against the same candidate slot.
    pub fn acquire_exclusive_pair_typed(
        &mut self,
        primary: ExclusivePairLegReq,
        fallback: ExclusivePairLegReq,
    ) -> std::result::Result<(SenderAssignment, SenderAssignment), SenderAcquireError> {
        let combined_tier = match (primary.tier, fallback.tier) {
            (SenderTier::Specific(a), SenderTier::Specific(b)) => {
                if a == b {
                    SenderTier::Specific(a)
                } else {
                    return Err(SenderAcquireError::SpecificSenderUnavailable);
                }
            }
            (SenderTier::Specific(a), _) | (_, SenderTier::Specific(a)) => SenderTier::Specific(a),
            (SenderTier::HighBalance, _) | (_, SenderTier::HighBalance) => SenderTier::HighBalance,
            (SenderTier::Standard, _) | (_, SenderTier::Standard) => SenderTier::Standard,
            (SenderTier::Any, SenderTier::Any) => SenderTier::Any,
        };

        let eval_pair = |slot: &SenderSlot| -> std::result::Result<(SenderPreview, SenderPreview), SenderAcquireError> {
            let p1 = self.evaluate_slot_fees(
                slot,
                primary.gas_limit,
                primary.desired_fee_cap,
                primary.desired_tip_cap,
                primary.value_wei,
                primary.max_effective_tip_cap,
            )?;
            let p2 = self.evaluate_slot_fees(
                slot,
                fallback.gas_limit,
                fallback.desired_fee_cap,
                fallback.desired_tip_cap,
                fallback.value_wei,
                fallback.max_effective_tip_cap,
            )?;
            Ok((p1, p2))
        };

        let (idx, prev1, prev2, used_high_cursor) = if let SenderTier::Specific(addr) = combined_tier
        {
            let Some(&idx) = self.by_address.get(&addr) else {
                return Err(SenderAcquireError::SpecificSenderUnavailable);
            };
            let slot = &self.slots[idx];
            if !slot.initialized || slot.needs_resync || slot.in_use {
                return Err(SenderAcquireError::SpecificSenderUnavailable);
            }
            let (p1, p2) = eval_pair(slot)?;
            (idx, p1, p2, slot.high_balance)
        } else {
            let len = self.slots.len();
            let mut saw_synced = false;
            let mut saw_idle = false;
            let mut saw_tip_eligible = false;
            let mut min_needed_wei = u128::MAX;
            let passes: [Option<bool>; 2] = match combined_tier {
                SenderTier::Any => [None, None],
                SenderTier::HighBalance => [Some(true), Some(false)],
                SenderTier::Standard => [Some(false), Some(true)],
                SenderTier::Specific(_) => unreachable!(),
            };
            let pass_count = if combined_tier == SenderTier::Any { 1 } else { 2 };
            let mut found = None;
            'outer: for filter_high in passes.into_iter().take(pass_count) {
                let start_cursor = match filter_high {
                    Some(true) => self.high_cursor,
                    _ => self.next_cursor,
                };
                for offset in 0..len {
                    let idx = (start_cursor + offset) % len;
                    let slot = &self.slots[idx];
                    if let Some(want_high) = filter_high
                        && slot.high_balance != want_high
                    {
                        continue;
                    }
                    if !slot.initialized || slot.needs_resync {
                        continue;
                    }
                    saw_synced = true;
                    if slot.in_use {
                        continue;
                    }
                    saw_idle = true;
                    match eval_pair(slot) {
                        Ok((p1, p2)) => {
                            found = Some((idx, p1, p2, filter_high == Some(true)));
                            break 'outer;
                        }
                        Err(SenderAcquireError::TipCapExceeded) => continue,
                        Err(SenderAcquireError::InsufficientFunds { min_needed_wei: need }) => {
                            saw_tip_eligible = true;
                            min_needed_wei = min_needed_wei.min(need);
                        }
                        Err(_) => continue,
                    }
                }
            }
            match found {
                Some(hit) => hit,
                None if !saw_synced => return Err(SenderAcquireError::NoSyncedSenders),
                None if !saw_idle => return Err(SenderAcquireError::AllSendersBusy),
                None if !saw_tip_eligible => return Err(SenderAcquireError::TipCapExceeded),
                None => return Err(SenderAcquireError::InsufficientFunds { min_needed_wei }),
            }
        };

        let len = self.slots.len();
        let assignment_id = self.next_assignment_id;
        self.next_assignment_id += 1;
        let slot = &mut self.slots[idx];
        slot.in_use = true;
        slot.broadcast_pending = true;
        slot.assignment_id = assignment_id;
        if !matches!(combined_tier, SenderTier::Specific(_)) {
            if used_high_cursor {
                self.high_cursor = (idx + 1) % len;
            } else {
                self.next_cursor = (idx + 1) % len;
            }
        }
        let mk_assign = |prev: SenderPreview, signer: LocalSigner| SenderAssignment {
            assignment_id,
            address: prev.address,
            signer,
            nonce: prev.nonce,
            balance_wei: prev.balance_wei,
            effective_fee_cap: prev.effective_fee_cap,
            effective_tip_cap: prev.effective_tip_cap,
            min_replacement_fee_cap: prev.min_replacement_fee_cap,
            min_replacement_tip_cap: prev.min_replacement_tip_cap,
        };
        Ok((
            mk_assign(prev1, slot.signer.clone()),
            mk_assign(prev2, slot.signer.clone()),
        ))
    }

    /// Reserves an EOA slot at startup for a pending transaction restored from a durable journal,
    /// preventing Core from handing out the same nonce without replacement checks even when the
    /// startup RPC snapshot has not yet observed the pending mempool transaction.
    ///
    /// Returns `true` if the restored nonce is still pending (`confirmed_nonce <= nonce`), or
    /// `false` if the sender is unknown or the nonce has already been mined onchain.
    pub fn reserve_restored_in_flight(
        &mut self,
        address: [u8; 20],
        nonce: u64,
        tx_hash: Option<[u8; 32]>,
        target_block: u64,
        fee_cap: u128,
        tip_cap: u128,
    ) -> bool {
        let Some(&idx) = self.by_address.get(&address) else {
            return false;
        };
        let assignment_id = self.next_assignment_id;
        self.next_assignment_id += 1;
        let slot = &mut self.slots[idx];
        if slot.initialized && slot.confirmed_nonce > nonce {
            return false;
        }
        slot.nonce = if slot.initialized {
            slot.nonce.min(nonce)
        } else {
            nonce
        };
        slot.pending_nonce = slot.pending_nonce.max(nonce.saturating_add(1));
        slot.in_use = true;
        slot.broadcast_pending = false;
        slot.was_last_mined = false;
        slot.assignment_id = assignment_id;
        slot.last_tx_hash = tx_hash;
        slot.last_target_block = slot.last_target_block.max(target_block);
        slot.last_fee_cap = slot.last_fee_cap.max(fee_cap);
        slot.last_tip_cap = slot.last_tip_cap.max(tip_cap);
        true
    }

    /// Tier-aware EOA acquisition with replacement-bump enforcement and optional effective tip cap.
    ///
    /// - [`SenderTier::Any`]: standard round-robin across all synced EOAs.
    /// - [`SenderTier::HighBalance`]: prefers EOAs marked `high_balance`, falling back to standard
    ///   EOAs only if no high-balance EOA is eligible.
    /// - [`SenderTier::Standard`]: prefers non-`high_balance` EOAs, falling back to high-balance
    ///   EOAs only if no standard EOA is eligible.
    /// - [`SenderTier::Specific`]: acquires one exact EOA address (never falls back to another).
    pub fn acquire_for_tx_tiered(
        &mut self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
        tier: SenderTier,
    ) -> Result<SenderAssignment> {
        self.acquire_for_tx_tiered_typed(
            gas_limit,
            desired_fee_cap,
            desired_tip_cap,
            value_wei,
            max_effective_tip_cap,
            tier,
        )
        .map_err(anyhow::Error::new)
    }

    fn evaluate_slot_fees(
        &self,
        slot: &SenderSlot,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
    ) -> std::result::Result<SenderPreview, SenderAcquireError> {
        let is_replacement = !slot.was_last_mined && slot.last_fee_cap > 0;
        let (min_fee, min_tip) = if is_replacement {
            (
                bump_by_pct(slot.last_fee_cap, self.replacement_bump_pct),
                bump_by_pct(slot.last_tip_cap, self.replacement_bump_pct).max(1),
            )
        } else {
            (0, 0)
        };
        let mut effective_fee = desired_fee_cap.max(min_fee);
        let mut effective_tip = desired_tip_cap.max(min_tip);
        if self.proportional_replacement_tip
            && is_replacement
            && desired_tip_cap > 0
            && desired_fee_cap > 0
            && effective_fee > desired_fee_cap
        {
            let scaled = crate::wire::mul_div_ceil_u128(
                desired_tip_cap,
                effective_fee,
                desired_fee_cap,
            );
            effective_tip = effective_tip.max(scaled);
        }
        effective_fee = effective_fee.max(effective_tip);
        if let Some(max_tip) = max_effective_tip_cap
            && effective_tip > max_tip
        {
            return Err(SenderAcquireError::TipCapExceeded);
        }
        let required_balance = u128::from(gas_limit)
            .saturating_mul(effective_fee)
            .saturating_add(value_wei);
        if slot.balance_wei < required_balance {
            return Err(SenderAcquireError::InsufficientFunds {
                min_needed_wei: required_balance,
            });
        }
        Ok(SenderPreview {
            address: slot.address,
            nonce: slot.nonce,
            balance_wei: slot.balance_wei,
            effective_fee_cap: effective_fee,
            effective_tip_cap: effective_tip,
            min_replacement_fee_cap: min_fee,
            min_replacement_tip_cap: min_tip,
            is_replacement,
        })
    }

    fn select_candidate_slot(
        &self,
        gas_limit: u64,
        desired_fee_cap: u128,
        desired_tip_cap: u128,
        value_wei: u128,
        max_effective_tip_cap: Option<u128>,
        tier: SenderTier,
    ) -> std::result::Result<(usize, SenderPreview, bool), SenderAcquireError> {
        if let SenderTier::Specific(addr) = tier {
            let Some(&idx) = self.by_address.get(&addr) else {
                return Err(SenderAcquireError::SpecificSenderUnavailable);
            };
            let slot = &self.slots[idx];
            if !slot.initialized || slot.needs_resync || slot.in_use {
                return Err(SenderAcquireError::SpecificSenderUnavailable);
            }
            let preview = self.evaluate_slot_fees(
                slot,
                gas_limit,
                desired_fee_cap,
                desired_tip_cap,
                value_wei,
                max_effective_tip_cap,
            )?;
            return Ok((idx, preview, slot.high_balance));
        }

        let len = self.slots.len();
        let mut saw_synced = false;
        let mut saw_idle = false;
        let mut saw_tip_eligible = false;
        let mut min_needed_wei = u128::MAX;

        let passes: [Option<bool>; 2] = match tier {
            SenderTier::Any => [None, None],
            SenderTier::HighBalance => [Some(true), Some(false)],
            SenderTier::Standard => [Some(false), Some(true)],
            SenderTier::Specific(_) => unreachable!(),
        };
        let pass_count = if tier == SenderTier::Any { 1 } else { 2 };

        for filter_high in passes.into_iter().take(pass_count) {
            let start_cursor = match filter_high {
                Some(true) => self.high_cursor,
                _ => self.next_cursor,
            };
            for offset in 0..len {
                let idx = (start_cursor + offset) % len;
                let slot = &self.slots[idx];
                if let Some(want_high) = filter_high
                    && slot.high_balance != want_high
                {
                    continue;
                }
                if !slot.initialized || slot.needs_resync {
                    continue;
                }
                saw_synced = true;
                if slot.in_use {
                    continue;
                }
                saw_idle = true;

                match self.evaluate_slot_fees(
                    slot,
                    gas_limit,
                    desired_fee_cap,
                    desired_tip_cap,
                    value_wei,
                    max_effective_tip_cap,
                ) {
                    Ok(preview) => {
                        return Ok((idx, preview, filter_high == Some(true)));
                    }
                    Err(SenderAcquireError::TipCapExceeded) => continue,
                    Err(SenderAcquireError::InsufficientFunds { min_needed_wei: need }) => {
                        saw_tip_eligible = true;
                        min_needed_wei = min_needed_wei.min(need);
                    }
                    Err(_) => continue,
                }
            }
        }

        if !saw_synced {
            return Err(SenderAcquireError::NoSyncedSenders);
        }
        if !saw_idle {
            return Err(SenderAcquireError::AllSendersBusy);
        }
        if !saw_tip_eligible {
            return Err(SenderAcquireError::TipCapExceeded);
        }
        Err(SenderAcquireError::InsufficientFunds { min_needed_wei })
    }

    /// Record successful broadcast of a signed tx for `assignment`.
    pub fn mark_submitted(
        &mut self,
        assignment: &SenderAssignment,
        tx_hash: [u8; 32],
        target_block: u64,
        fee_cap: u128,
        tip_cap: u128,
    ) {
        if let Some(&idx) = self.by_address.get(&assignment.address) {
            let slot = &mut self.slots[idx];
            if slot.assignment_id == assignment.assignment_id {
                slot.broadcast_pending = false;
                if slot.broadcast_timed_out {
                    slot.broadcast_timed_out = false;
                    slot.needs_resync = false;
                }
                slot.last_tx_hash = Some(tx_hash);
                slot.last_target_block = target_block;
                slot.last_fee_cap = slot.last_fee_cap.max(fee_cap);
                slot.last_tip_cap = slot.last_tip_cap.max(tip_cap);
                slot.was_last_mined = false;
            }
        }
    }

    /// Record an ambiguous broadcast outcome where signed transaction bytes may have reached a
    /// node without a validated acknowledgment.
    ///
    /// Keeps the sender reserved (`in_use = true`), preserves `tx_hash`, `target_block`, and
    /// replacement fee floors, and leaves canonical reconciliation (receipts, inclusion events, or
    /// replacement-window nonce polling) responsible for releasing or advancing the nonce.
    pub fn mark_delivery_unknown(
        &mut self,
        assignment: &SenderAssignment,
        tx_hash: [u8; 32],
        target_block: u64,
        fee_cap: u128,
        tip_cap: u128,
    ) {
        self.mark_submitted(assignment, tx_hash, target_block, fee_cap, tip_cap);
    }

    /// Mark an EOA tx confirmed mined (e.g. from receipt poll), advancing nonce immediately.
    pub fn mark_mined(
        &mut self,
        address: [u8; 20],
        mined_nonce: u64,
        gas_spent_wei: u128,
        block_number: u64,
    ) {
        self.mark_mined_for_proposal(address, mined_nonce, gas_spent_wei, block_number, None);
    }

    /// Same as [`Self::mark_mined`], tagging the slot with the originating consensus `proposal_id`
    /// when known so a subsequent `ProposalRejected` only flags affected senders for nonce rollback.
    pub fn mark_mined_for_proposal(
        &mut self,
        address: [u8; 20],
        mined_nonce: u64,
        gas_spent_wei: u128,
        block_number: u64,
        proposal_id: Option<[u8; 32]>,
    ) {
        if let Some(&idx) = self.by_address.get(&address) {
            let slot = &mut self.slots[idx];
            if mined_nonce >= slot.nonce {
                slot.nonce = mined_nonce + 1;
                slot.confirmed_nonce = slot.confirmed_nonce.max(slot.nonce);
                slot.pending_nonce = slot.pending_nonce.max(slot.nonce);
                slot.balance_wei = slot.balance_wei.saturating_sub(gas_spent_wei);
                slot.in_use = false;
                slot.broadcast_pending = false;
                slot.broadcast_timed_out = false;
                slot.needs_resync = false;
                slot.was_last_mined = true;
                slot.last_tx_hash = None;
                slot.last_mined_proposal_id = proposal_id;
                slot.last_fee_cap = 0;
                slot.last_tip_cap = 0;
                slot.last_synced_block = slot.last_synced_block.max(block_number);
            }
        }
    }

    /// Flags senders whose speculative inclusion or account state may have been invalidated by a
    /// rejected proposal (`ProposalRejected`) so they are excluded from new acquisitions until a
    /// canonical `AccountUpdated` or RPC snapshot reconciles their nonce (allowing controlled
    /// backward nonce rollback without relaxing stale-RPC protection on normal blocks).
    pub fn mark_reorg_resync_for_proposal(
        &mut self,
        rejected_block: u64,
        proposal_id: Option<[u8; 32]>,
    ) -> usize {
        let mut flagged = 0usize;
        for slot in &mut self.slots {
            if !slot.initialized {
                continue;
            }
            let affected = match (proposal_id, slot.last_mined_proposal_id) {
                (Some(rej_pid), Some(slot_pid)) => rej_pid == slot_pid,
                _ => slot.last_synced_block >= rejected_block,
            };
            if affected {
                slot.needs_resync = true;
                slot.last_mined_proposal_id = None;
                flagged += 1;
            }
        }
        flagged
    }

    /// Captures all initialized senders into a [`crate::proposal_tree::ProposalTree`] overlay map (used when seeding a
    /// canonical root or updating finalized baseline state).
    pub fn overlay_snapshot(&self) -> BTreeMap<[u8; 20], SenderProposalOverlay> {
        self.slots
            .iter()
            .filter(|s| s.initialized)
            .map(|s| {
                (
                    s.address,
                    SenderProposalOverlay {
                        next_nonce: s.confirmed_nonce,
                        balance_wei: Some(s.balance_wei),
                    },
                )
            })
            .collect()
    }

    /// Restores reverted senders directly from a surviving ancestor's [`crate::proposal_tree::ProposalTree`] overlay
    /// after an active-branch rollback — reverting speculative nonce advances in O(1) with ZERO
    /// RPC calls whenever the ancestor baseline is known, and flagging `needs_resync` only for
    /// senders lacking an ancestor baseline.
    pub fn restore_from_proposal_rollback(
        &mut self,
        ancestor_overlays: &BTreeMap<[u8; 20], SenderProposalOverlay>,
        finalized_overlays: &BTreeMap<[u8; 20], SenderProposalOverlay>,
        reverted_senders: &[[u8; 20]],
        ancestor_block: u64,
    ) -> usize {
        let mut resync_needed = 0usize;
        for addr in reverted_senders {
            let Some(&idx) = self.by_address.get(addr) else {
                continue;
            };
            let slot = &mut self.slots[idx];
            if !slot.initialized {
                continue;
            }
            if let Some(ov) = ancestor_overlays
                .get(addr)
                .or_else(|| finalized_overlays.get(addr))
            {
                slot.nonce = ov.next_nonce;
                slot.confirmed_nonce = ov.next_nonce;
                slot.pending_nonce = ov.next_nonce;
                if let Some(bal) = ov.balance_wei {
                    slot.balance_wei = bal;
                }
                slot.in_use = false;
                slot.broadcast_pending = false;
                slot.broadcast_timed_out = false;
                slot.needs_resync = false;
                slot.was_last_mined = true;
                slot.last_tx_hash = None;
                slot.last_mined_proposal_id = None;
                slot.last_fee_cap = 0;
                slot.last_tip_cap = 0;
                slot.last_synced_block = ancestor_block;
            } else {
                slot.in_use = false;
                slot.broadcast_pending = false;
                slot.needs_resync = true;
                slot.last_mined_proposal_id = None;
                resync_needed += 1;
            }
        }
        resync_needed
    }

    /// Release an assignment if building/signing failed before broadcast.
    pub fn cancel_assignment(&mut self, assignment: &SenderAssignment) {
        if let Some(&idx) = self.by_address.get(&assignment.address) {
            let slot = &mut self.slots[idx];
            if slot.assignment_id == assignment.assignment_id {
                slot.in_use = false;
                slot.broadcast_pending = false;
                if slot.broadcast_timed_out {
                    slot.broadcast_timed_out = false;
                    slot.needs_resync = false;
                }
            }
        }
    }

    /// Classify an RPC submission error and trigger targeted desync recovery when needed.
    pub fn on_rpc_send_error(
        &mut self,
        assignment: &SenderAssignment,
        err_msg: &str,
        attempted_fee_cap: u128,
        attempted_tip_cap: u128,
    ) -> RpcErrorAction {
        self.on_rpc_send_error_inner(
            assignment,
            err_msg,
            attempted_fee_cap,
            attempted_tip_cap,
            true,
        )
    }

    /// Classify a typed definitive RPC rejection without reinterpreting the error message as
    /// [`RpcErrorAction::AlreadyKnown`].
    pub fn on_rpc_rejected_error(
        &mut self,
        assignment: &SenderAssignment,
        err_msg: &str,
        attempted_fee_cap: u128,
        attempted_tip_cap: u128,
    ) -> RpcErrorAction {
        self.on_rpc_send_error_inner(
            assignment,
            err_msg,
            attempted_fee_cap,
            attempted_tip_cap,
            false,
        )
    }

    fn on_rpc_send_error_inner(
        &mut self,
        assignment: &SenderAssignment,
        err_msg: &str,
        attempted_fee_cap: u128,
        attempted_tip_cap: u128,
        allow_already_known: bool,
    ) -> RpcErrorAction {
        let lower = err_msg.to_ascii_lowercase();
        let Some(&idx) = self.by_address.get(&assignment.address) else {
            return RpcErrorAction::TransientRelease;
        };
        let slot = &mut self.slots[idx];
        if slot.assignment_id != assignment.assignment_id {
            return RpcErrorAction::TransientRelease;
        }

        // Exact tx is already live in the mempool (do NOT release or treat as a nonce failure!).
        let was_timed_out = slot.broadcast_timed_out;
        slot.broadcast_timed_out = false;
        if allow_already_known && is_already_known_error_message(&lower) {
            slot.broadcast_pending = false;
            if was_timed_out {
                slot.needs_resync = false;
            }
            return RpcErrorAction::AlreadyKnown;
        }
        slot.broadcast_pending = false;
        if lower.contains("nonce too low")
            || lower.contains("nonce too high")
            || lower.contains("future nonce")
            || lower.contains("invalid nonce")
            || lower.contains("incorrect nonce")
            || lower.contains("nonce has already been used")
        {
            slot.in_use = false;
            slot.needs_resync = true;
            return RpcErrorAction::NeedsNonceResync;
        }
        if lower.contains("underpriced")
            || lower.contains("fee too low")
            || lower.contains("max fee per gas less than block base fee")
            || lower.contains("gas price too low")
        {
            slot.in_use = false;
            if was_timed_out {
                slot.needs_resync = false;
            }
            slot.was_last_mined = false;
            slot.last_fee_cap = slot.last_fee_cap.max(attempted_fee_cap);
            slot.last_tip_cap = slot.last_tip_cap.max(attempted_tip_cap);
            return RpcErrorAction::NeedsHigherFee;
        }
        if lower.contains("insufficient funds")
            || lower.contains("insufficient balance")
            || lower.contains("not enough funds")
        {
            slot.in_use = false;
            slot.needs_resync = true;
            return RpcErrorAction::InsufficientFunds;
        }

        slot.in_use = false;
        if was_timed_out {
            slot.needs_resync = false;
        }
        RpcErrorAction::TransientRelease
    }
}

#[inline]
fn contains_word_bounded_phrase(haystack: &str, needle: &str) -> bool {
    let bytes = haystack.as_bytes();
    let mut start = 0;
    while let Some(rel) = haystack[start..].find(needle) {
        let idx = start + rel;
        let end = idx + needle.len();
        let left_ok = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
        let right_ok = end == bytes.len() || !bytes[end].is_ascii_alphanumeric();
        if left_ok && right_ok {
            return true;
        }
        start = idx + 1;
    }
    false
}

/// Returns `true` if an RPC submission error message indicates the exact signed transaction is
/// already present in the node's mempool.
#[inline]
pub fn is_already_known_error_message(err_msg: &str) -> bool {
    let lower = err_msg.to_ascii_lowercase();
    contains_word_bounded_phrase(&lower, "already known")
        || contains_word_bounded_phrase(&lower, "known transaction")
        || contains_word_bounded_phrase(&lower, "already imported")
        || contains_word_bounded_phrase(&lower, "already have transaction")
        || contains_word_bounded_phrase(&lower, "already in mempool")
}

fn bump_by_pct(v: u128, pct: u128) -> u128 {
    v.saturating_mul(100u128.saturating_add(pct))
        .div_ceil(100)
        .max(v.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_signers() -> Vec<LocalSigner> {
        vec![
            LocalSigner::from_hex("0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80").unwrap(),
            LocalSigner::from_hex("0x59c6995e998f97a5a0044966f0945389dc9e86dae88c7a8412f4603b6b78690d").unwrap(),
        ]
    }

    #[test]
    fn rpc_spending_limit_errors_do_not_escalate_fees() {
        for (message, expected) in [
            (
                "tx fee exceeds the configured cap",
                RpcErrorAction::TransientRelease,
            ),
            (
                "priority fee higher than max fee per gas",
                RpcErrorAction::TransientRelease,
            ),
            (
                "replacement transaction underpriced",
                RpcErrorAction::NeedsHigherFee,
            ),
            (
                "unknown transaction type",
                RpcErrorAction::TransientRelease,
            ),
            (
                "known transaction: 0xdeadbeef",
                RpcErrorAction::AlreadyKnown,
            ),
        ] {
            let signers = test_signers();
            let address = signers[0].address();
            let mut pool = SenderPool::new(signers, 5).unwrap();
            pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
                address,
                latest_nonce: 0,
                pending_nonce: 0,
                balance_wei: 100_000_000,
                block_number: 100,
            });
            let a = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
            assert_eq!(pool.on_rpc_send_error(&a, message, 100, 10), expected);
        }
    }
    #[test]
    fn rotates_eoas_and_recovers_from_nonce_desync() {
        let signers = test_signers();
        let addr0 = signers[0].address();
        let addr1 = signers[1].address();
        let mut pool = SenderPool::new(signers, 5).unwrap();

        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 100,
        });
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 20,
            pending_nonce: 20,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 100,
        });

        // Round-robin acquires addr0 then addr1
        let a0 = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(a0.address, addr0);
        assert_eq!(a0.nonce, 10);
        pool.mark_submitted(&a0, [1u8; 32], 101, 100, 10);

        let a1 = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(a1.address, addr1);
        assert_eq!(a1.nonce, 20);

        // Simulate RPC "nonce too low" desync on addr1 -> flagged for resync
        let action = pool.on_rpc_send_error(&a1, "nonce too low: next nonce 22, tx nonce 20", 100, 10);
        assert_eq!(action, RpcErrorAction::NeedsNonceResync);
        assert!(pool.addresses_needing_poll(101, false).contains(&addr1));

        // Verify Monad-specific mempool rejection messages & "already known"
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 22,
            pending_nonce: 22,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 102,
        });
        let a1_fee = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(
            pool.on_rpc_send_error(&a1_fee, "fee too low: max fee per gas less than block base fee", 100, 10),
            RpcErrorAction::NeedsHigherFee
        );
        let a1_known = pool.acquire_for_tx(10_000, 200, 20, 0).unwrap();
        assert_eq!(
            pool.on_rpc_send_error(&a1_known, "already known", 200, 20),
            RpcErrorAction::AlreadyKnown
        );
        // AlreadyKnown keeps the slot in_use (live in mempool) until mined or timed out.
        assert!(pool.statuses().iter().find(|s| s.address == addr1).unwrap().in_use);
        pool.mark_mined(addr1, 22, 1000, 103);
        let a1_bal = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(
            pool.on_rpc_send_error(&a1_bal, "insufficient balance for gas * price + value", 100, 10),
            RpcErrorAction::InsufficientFunds
        );

        // Canonical RPC resync advances addr1 to nonce 22 and makes it immediately usable
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 22,
            pending_nonce: 22,
            balance_wei: 49_000_000_000_000_000_000,
            block_number: 102,
        });
        let a1_next = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(a1_next.address, addr1);
        assert_eq!(a1_next.nonce, 22);

        // Unmined tx on addr0 times out after reuse_after_blocks=5 -> released with >=15% fee bump
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 11,
            balance_wei: 50_000_000_000_000_000_000,
            block_number: 106,
        });
        let a0_retry = pool.acquire_for_tx(10_000, 100, 10, 0).unwrap();
        assert_eq!(a0_retry.address, addr0);
        assert_eq!(a0_retry.nonce, 10);
        assert!(a0_retry.min_replacement_fee_cap >= 115);
        assert!(a0_retry.min_replacement_tip_cap >= 12);
        assert!(a0_retry.effective_fee_cap >= 115);
    }

    #[test]
    fn idle_poll_discovers_external_funding_and_replacement_checks_bumped_affordability() {
        let signers = vec![test_signers()[0].clone()];
        let addr0 = signers[0].address();
        let mut pool = SenderPool::new_with_idle_poll(signers, 5, 10).unwrap();

        // Seed zero-balance account at block 100
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 0,
            pending_nonce: 0,
            balance_wei: 0,
            block_number: 100,
        });
        assert!(pool.addresses_needing_poll(105, false).is_empty());
        // After idle_poll_interval_blocks (10 blocks), idle sender IS scheduled for balance poll!
        assert_eq!(pool.addresses_needing_poll(110, false), vec![addr0]);

        // Fund with 110 wei, submit tx at gas=1, fee_cap=100, then expire -> replacement needs >=115 wei!
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 0,
            pending_nonce: 0,
            balance_wei: 110,
            block_number: 110,
        });
        let a = pool.acquire_for_tx(1, 100, 10, 0).unwrap();
        pool.mark_submitted(&a, [9u8; 32], 111, 100, 10);
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 0,
            pending_nonce: 1,
            balance_wei: 110,
            block_number: 116,
        });
        // Base fee 100 fits 110, but bumped replacement fee 115 does NOT -> must reject!
        assert!(pool.acquire_for_tx(1, 100, 10, 0).is_err());
    }

    #[test]
    fn lagging_rpc_snapshot_never_rolls_back_receipt_confirmed_nonce() {
        let signers = vec![test_signers()[0].clone()];
        let addr0 = signers[0].address();
        let mut pool = SenderPool::new(signers, 5).unwrap();

        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 10_000_000,
            block_number: 100,
        });
        let a = pool.acquire_for_tx(100, 100, 10, 0).unwrap();
        assert_eq!(a.nonce, 10);
        pool.mark_submitted(&a, [7u8; 32], 101, 100, 10);
        // Receipt confirms nonce 10 mined at block 101 -> confirmed_nonce = 11
        pool.mark_mined(addr0, 10, 5_000, 101);

        // Load-balanced lagging RPC backend reports block 102 with stale latest_nonce = 10!
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 10_000_000,
            block_number: 102,
        });
        let next = pool.acquire_for_tx(100, 100, 10, 0).unwrap();
        assert_eq!(next.nonce, 11, "lagging RPC must not roll confirmed nonce 11 back to 10");

        // Explicit resync (e.g. after a chain reorg causing `nonce too high`) IS allowed to roll back.
        let action = pool.on_rpc_send_error(&next, "nonce too high: expected 10", 100, 10);
        assert_eq!(action, RpcErrorAction::NeedsNonceResync);
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 10_000_000,
            block_number: 103,
        });
        let recovered = pool.acquire_for_tx(100, 100, 10, 0).unwrap();
        assert_eq!(recovered.nonce, 10);
    }

    #[test]
    fn acquire_for_tx_capped_skips_over_bumped_eoa_and_picks_clean_sender() {
        let signers = test_signers();
        let a0_addr = signers[0].address();
        let a1_addr = signers[1].address();
        let mut pool = SenderPool::new(signers, 2).unwrap();
        for (addr, nonce) in [(a0_addr, 5), (a1_addr, 7)] {
            pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
                address: addr,
                latest_nonce: nonce,
                pending_nonce: nonce,
                balance_wei: 100_000_000_000_000_000_000,
                block_number: 100,
            });
        }
        // EOA 0 submits with huge tip = 1000 wei, then times out unmined so its replacement bump is 1150 wei!
        let s0 = pool.acquire_for_tx(10_000, 2_000, 1_000, 0).unwrap();
        assert_eq!(s0.address, a0_addr);
        pool.mark_submitted(&s0, [1u8; 32], 101, 2_000, 1_000);
        // Advance block past reuse_after_blocks -> EOA 0 released unmined (`min_tip = 1150`)
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: a0_addr,
            latest_nonce: 5,
            pending_nonce: 6,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 104,
        });
        // Rotate cursor back to EOA 0 by consuming & cancelling EOA 1
        let s1_tmp = pool.acquire_for_tx(10_000, 200, 50, 0).unwrap();
        assert_eq!(s1_tmp.address, a1_addr);
        pool.cancel_assignment(&s1_tmp);

        // Request with max_effective_tip_cap = Some(200) MUST skip bumped EOA 0 (needs 1150) and pick clean EOA 1!
        let picked = pool.acquire_for_tx_capped(10_000, 200, 50, 0, Some(200)).unwrap();
        assert_eq!(picked.address, a1_addr);
        assert_eq!(picked.effective_tip_cap, 50);

        // With EOA 1 busy, EOA 0 alone cannot satisfy Some(200) -> returns Err cleanly!
        assert!(pool.acquire_for_tx_capped(10_000, 200, 50, 0, Some(200)).is_err());
        // Uncapped Maker tx (None) CAN still use bumped EOA 0!
        let maker = pool.acquire_for_tx_capped(10_000, 200, 50, 0, None).unwrap();
        assert_eq!(maker.address, a0_addr);
        assert!(maker.effective_tip_cap >= 1150);
    }

    #[test]
    fn background_rpc_poll_never_releases_acquired_broadcast_pending_nonce() {
        let signers = vec![test_signers().remove(0)];
        let addr = signers[0].address();
        let mut pool = SenderPool::new(signers, 3).unwrap();
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 1_000,
        });

        // 1. Background poller snapshots idle sender (observed_assignment_id == 0) before acquisition.
        let targets = pool.poll_targets(1_000, true);
        assert_eq!(targets, vec![(addr, 0)]);

        // 2. Publisher acquires sender (nonce 10, broadcast_pending == true, last_target_block == 0).
        let a1 = pool.acquire_for_tx(100_000, 100, 10, 0).unwrap();
        assert_eq!(a1.nonce, 10);

        // 3. Earlier background RPC poll returns BEFORE mark_submitted() runs!
        //    MUST NOT expire `in_use` (neither with observed_assignment_id nor with None)!
        pool.reconcile_rpc_snapshot_for_assignment(
            SenderAccountSnapshot {
                address: addr,
                latest_nonce: 10,
                pending_nonce: 10,
                balance_wei: 100_000_000_000_000_000_000,
                block_number: 1_000,
            },
            Some(0),
        );
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 10,
            pending_nonce: 10,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 1_001,
        });
        assert!(
            pool.acquire_for_tx(100_000, 100, 10, 0).is_err(),
            "in-flight broadcast_pending sender must never hand out duplicate nonce 10"
        );

        // 4. After mark_submitted(target_block = 1002), a stale pre-acquisition poll
        //    (observed_assignment_id == 0) arriving at block 1010 STILL must not release assignment 1!
        pool.mark_submitted(&a1, [0xaa; 32], 1_002, 100, 10);
        pool.reconcile_rpc_snapshot_for_assignment(
            SenderAccountSnapshot {
                address: addr,
                latest_nonce: 10,
                pending_nonce: 10,
                balance_wei: 100_000_000_000_000_000_000,
                block_number: 1_010,
            },
            Some(0),
        );
        assert!(
            pool.acquire_for_tx(100_000, 100, 10, 0).is_err(),
            "stale poll from prior assignment_id must never release newer broadcast assignment"
        );

        // 5. A fresh poll observing assignment_id == a1.assignment_id at block >= 1005 DOES release!
        let fresh_targets = pool.poll_targets(1_010, false);
        assert_eq!(fresh_targets, vec![(addr, a1.assignment_id)]);
        pool.reconcile_rpc_snapshot_for_assignment(
            SenderAccountSnapshot {
                address: addr,
                latest_nonce: 10,
                pending_nonce: 10,
                balance_wei: 100_000_000_000_000_000_000,
                block_number: 1_010,
            },
            Some(a1.assignment_id),
        );
        let a2 = pool.acquire_for_tx(100_000, 100, 10, 0).unwrap();
        assert_eq!(a2.nonce, 10);
    }

    #[test]
    fn tiered_acquisition_and_configurable_replacement_bump_work_cleanly() {
        let signers = test_signers();
        let std_addr = signers[0].address();
        let hi_addr = signers[1].address();
        let mut pool = SenderPool::new(signers, 2)
            .unwrap()
            .with_replacement_bump_pct(11)
            .with_high_balance_senders(&[hi_addr]);
        assert_eq!(pool.replacement_bump_pct(), 11);

        for (addr, bal) in [
            (std_addr, 5_000_000_000_000_000_000u128),
            (hi_addr, 500_000_000_000_000_000_000u128),
        ] {
            pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
                address: addr,
                latest_nonce: 1,
                pending_nonce: 1,
                balance_wei: bal,
                block_number: 100,
            });
        }

        // HighBalance prefers hi_addr even when cursor starts at std_addr!
        let hi = pool
            .acquire_for_tx_tiered(10_000, 100, 10, 0, None, SenderTier::HighBalance)
            .unwrap();
        assert_eq!(hi.address, hi_addr);

        // Standard prefers std_addr.
        let std_a = pool
            .acquire_for_tx_tiered(10_000, 100, 10, 0, None, SenderTier::Standard)
            .unwrap();
        assert_eq!(std_a.address, std_addr);

        // Verify configured RBF bump on unmined replacement (1000 -> 1110, not default 1150).
        pool.mark_submitted(&hi, [0xaa; 32], 101, 1_000, 1_000);
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: hi_addr,
            latest_nonce: 1,
            pending_nonce: 2,
            balance_wei: 500_000_000_000_000_000_000,
            block_number: 105,
        });
        let rbf = pool
            .acquire_for_tx_tiered(10_000, 1_000, 1_000, 0, Some(1_120), SenderTier::HighBalance)
            .unwrap();
        assert_eq!(rbf.address, hi_addr);
        assert_eq!(rbf.min_replacement_fee_cap, 1_110);
        assert_eq!(rbf.effective_tip_cap, 1_110);
    }

    #[test]
    fn preview_specific_sender_and_proportional_tip_toggle() {
        let signers = test_signers();
        let addr0 = signers[0].address();
        let addr1 = signers[1].address();
        let mut pool = SenderPool::new(signers, 1)
            .unwrap()
            .with_replacement_bump_pct(15)
            .with_proportional_replacement_tip(true);
        for &addr in &[addr0, addr1] {
            pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
                address: addr,
                latest_nonce: 5,
                pending_nonce: 5,
                balance_wei: 100_000_000_000_000_000_000,
                block_number: 100,
            });
        }

        // Read-only preview matches Specific acquisition without consuming the EOA.
        let prev = pool
            .preview_acquire_tiered(100_000, 1_000, 100, 0, None, SenderTier::Specific(addr1))
            .unwrap();
        assert_eq!(prev.address, addr1);
        assert_eq!(prev.nonce, 5);
        assert!(!prev.is_replacement);

        let a1 = pool
            .acquire_for_tx_tiered_typed(100_000, 1_000, 100, 0, None, SenderTier::Specific(addr1))
            .unwrap();
        assert_eq!(a1.address, addr1);
        assert_eq!(a1.nonce, prev.nonce);

        // Specific(addr1) while busy MUST NOT fall back to addr0!
        assert!(matches!(
            pool.preview_acquire_tiered(100_000, 1_000, 100, 0, None, SenderTier::Specific(addr1)),
            Err(SenderAcquireError::SpecificSenderUnavailable)
        ));

        // Simulate unmined replacement where prior fee_cap = 2000 (bump -> 2300) and prior tip = 100
        // (bump -> 115). With desired (fee=1000, tip=200):
        // - proportional=true scales tip by 2300/1000 => 460
        // - proportional=false keeps desired_tip.max(min_tip) => 200
        pool.mark_submitted(&a1, [0x11; 32], 101, 2_000, 100);
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 5,
            pending_nonce: 6,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 103,
        });
        let p_prop = pool
            .preview_acquire_tiered(100_000, 1_000, 200, 0, None, SenderTier::Specific(addr1))
            .unwrap();
        assert!(p_prop.is_replacement);
        assert_eq!(p_prop.effective_fee_cap, 2_300);
        assert_eq!(p_prop.effective_tip_cap, 460);

        // Exclusive pair MUST produce the EXACT same proportional replacement tip as preview!
        let mut pool_pair = SenderPool::new(test_signers(), 1)
            .unwrap()
            .with_replacement_bump_pct(15)
            .with_proportional_replacement_tip(true);
        pool_pair.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 5,
            pending_nonce: 5,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        });
        let a_init = pool_pair
            .acquire_for_tx_tiered_typed(100_000, 1_000, 100, 0, None, SenderTier::Specific(addr1))
            .unwrap();
        pool_pair.mark_submitted(&a_init, [0x22; 32], 101, 2_000, 100);
        pool_pair.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr1,
            latest_nonce: 5,
            pending_nonce: 6,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 103,
        });
        let leg = ExclusivePairLegReq {
            gas_limit: 100_000,
            desired_fee_cap: 1_000,
            desired_tip_cap: 200,
            value_wei: 0,
            max_effective_tip_cap: None,
            tier: SenderTier::Specific(addr1),
        };
        let (p1, p2) = pool_pair.acquire_exclusive_pair_typed(leg, leg).unwrap();
        assert_eq!(p1.effective_fee_cap, 2_300);
        assert_eq!(p1.effective_tip_cap, 460);
        assert_eq!(p2.effective_tip_cap, 460);

        let pool_flat = pool.with_proportional_replacement_tip(false);
        let p_flat = pool_flat
            .preview_acquire_tiered(100_000, 1_000, 200, 0, None, SenderTier::Specific(addr1))
            .unwrap();
        assert_eq!(p_flat.effective_fee_cap, 2_300);
        assert_eq!(p_flat.effective_tip_cap, 200);
    }

    #[test]
    fn mark_needs_balance_refresh_preserves_stale_block_guard_and_schedules_poll() {
        let mut pool = SenderPool::new(test_signers(), 3).unwrap();
        let addr = pool.addresses()[0];
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 5,
            pending_nonce: 5,
            balance_wei: 1_000_000,
            block_number: 100,
        });
        // Block 101 inclusion deducts 21_000 wei gas and requests balance refresh.
        pool.mark_mined_for_proposal(addr, 5, 21_000, 101, None);
        pool.mark_needs_balance_refresh(addr);
        assert_eq!(pool.balance_of(addr), Some(979_000));
        assert!(
            pool.poll_targets_with_options(101, false, false)
                .iter()
                .any(|&(a, _)| a == addr),
            "needs_balance_refresh must schedule an RPC poll even when poll_idle=false"
        );

        // Delayed block-100 RPC snapshot MUST be ignored rather than restoring pre-inclusion balance!
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 5,
            pending_nonce: 5,
            balance_wei: 1_000_000,
            block_number: 100,
        });
        assert_eq!(
            pool.balance_of(addr),
            Some(979_000),
            "stale block-100 RPC snapshot must not overwrite block-101 post-gas balance"
        );

        // Fresh block-101 RPC snapshot updates canonical balance and clears needs_balance_refresh.
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 6,
            pending_nonce: 6,
            balance_wei: 950_000,
            block_number: 101,
        });
        assert_eq!(pool.balance_of(addr), Some(950_000));
        assert!(
            !pool
                .poll_targets_with_options(101, false, false)
                .iter()
                .any(|&(a, _)| a == addr)
        );
    }
}
