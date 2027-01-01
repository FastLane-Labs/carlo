//! Transaction broadcast outcome handling, receipt reconciliation, and sender account updates.

use super::EngineCore;
use crate::protocol::{Command, TxFailureKind};
use crate::strategy::Strategy;
use crate::tracker::{LANE_PRICES, LANE_RISK, LANE_WRAPPERS};
use crate::world::{EarlyReceiptBooking, InclusionLookup};
use carlo_core::chain_feed::ChainTxInclusion;
use carlo_core::sender_pool::{RpcErrorAction, SenderAccountSnapshot};
use std::sync::atomic::Ordering;
use std::time::Instant;

impl<S: Strategy> EngineCore<S> {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_tx_broadcast(
        &mut self,
        dispatch_id: u64,
        sender: [u8; 20],
        nonce: u64,
        tx_hash: [u8; 32],
        sent_at: Instant,
        effective_fee_cap: u128,
        effective_tip_cap: u128,
    ) -> bool {
        self.scheduled_send_at.remove(&dispatch_id);
        self.pre_broadcast_timed_out.remove(&dispatch_id);
        let already_mined = self
            .world
            .in_flight
            .get_by_id(dispatch_id)
            .is_some_and(|t| t.early_booking.is_some());
        if !already_mined
            && let Some(assign) = self.active_assignments.get(&dispatch_id).cloned()
            && let Some(pool) = self.world.senders.as_mut()
        {
            let target_block = self
                .world
                .in_flight
                .get_by_id(dispatch_id)
                .map(|t| t.target_block)
                .unwrap_or(0);
            pool.mark_submitted(
                &assign,
                tx_hash,
                target_block,
                effective_fee_cap,
                effective_tip_cap,
            );
        }
        self.world.publications.attach_tx_hash(dispatch_id, tx_hash);
        if let Some(meta) = self
            .world
            .in_flight
            .attach_broadcast(dispatch_id, tx_hash, sent_at)
            .cloned()
        {
            self.strategy.on_tx_broadcast_with_actions(
                &self.world,
                tx_hash,
                meta.target_block,
                sent_at,
                meta.is_fastlane,
                &mut self.followup_buf,
            );
        } else {
            // Inclusion already arrived and reconciled by (sender, nonce) before TxBroadcast!
            let _ = (sender, nonce);
            self.active_assignments.remove(&dispatch_id);
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_tx_broadcast_failed(
        &mut self,
        dispatch_id: u64,
        aborted_by_epoch: bool,
        failure_kind: TxFailureKind,
        error: &str,
        fee_cap: u128,
        tip_cap: u128,
        tx_hash: Option<[u8; 32]>,
        sent_at: Option<Instant>,
        cmds: &mut Vec<Command>,
    ) -> bool {
        self.scheduled_send_at.remove(&dispatch_id);
        self.pre_broadcast_timed_out.remove(&dispatch_id);

        // If fast inclusion already landed onchain (either fully reconciled or awaiting full RPC
        // receipt logs via `early_booking`), never revoke in-flight/publication state or mutate
        // the sender's already-advanced nonce.
        let Some(existing) = self.world.in_flight.get_by_id(dispatch_id) else {
            self.active_assignments.remove(&dispatch_id);
            return true;
        };
        if existing.early_booking.is_some() {
            self.active_assignments.remove(&dispatch_id);
            return true;
        }
        let target_block = existing.target_block;

        let assign = self.active_assignments.remove(&dispatch_id);
        if let Some(assign) = assign
            && let Some(pool) = self.world.senders.as_mut()
        {
            // For exclusive same-nonce pairs, never cancel or release the shared EOA
            // assignment while a sibling alternative is still live under the same
            // `assignment_id` (both for epoch/claim aborts AND pre-send local rejections
            // such as queue saturation, signing errors, or `NotSent`).
            let sibling_active = self
                .active_assignments
                .values()
                .any(|a| a.assignment_id == assign.assignment_id);
            match failure_kind {
                TxFailureKind::NotSent => {
                    if !sibling_active {
                        pool.cancel_assignment(&assign);
                    }
                }
                TxFailureKind::AlreadyKnown => {
                    if let Some(h) = tx_hash {
                        let ts = sent_at.unwrap_or(self.world.now);
                        pool.mark_submitted(&assign, h, target_block, fee_cap, tip_cap);
                        self.world.publications.attach_tx_hash(dispatch_id, h);
                        let _ = self.world.in_flight.attach_broadcast(dispatch_id, h, ts);
                    }
                    self.active_assignments.insert(dispatch_id, assign);
                    return true;
                }
                TxFailureKind::DeliveryUnknown => {
                    if let Some(h) = tx_hash {
                        let ts = sent_at.unwrap_or(self.world.now);
                        pool.mark_delivery_unknown(&assign, h, target_block, fee_cap, tip_cap);
                        self.world.publications.attach_tx_hash(dispatch_id, h);
                        let _ = self.world.in_flight.attach_broadcast(dispatch_id, h, ts);
                    } else {
                        // Defensive fallback when a caller synthesizes DeliveryUnknown without
                        // a signed tx hash: quarantine sender via existing pre-broadcast timeout
                        // reconciliation without releasing the nonce prematurely.
                        self.pre_broadcast_timed_out.insert(dispatch_id);
                        pool.mark_broadcast_timed_out(&assign, fee_cap, tip_cap);
                        if let Some(head) = self.world.head() {
                            cmds.push(Command::PollSenders {
                                targets: vec![(assign.address, Some(assign.assignment_id))],
                                block_number: head.block_number,
                            });
                        }
                    }
                    self.active_assignments.insert(dispatch_id, assign);
                    return true;
                }
                TxFailureKind::Rejected => {
                    if aborted_by_epoch {
                        if !sibling_active {
                            pool.cancel_assignment(&assign);
                        }
                    } else if sibling_active && sent_at.is_none() {
                        // Local pre-send rejection on one leg while sibling still owns the EOA.
                    } else {
                        let action = pool.on_rpc_send_error(&assign, error, fee_cap, tip_cap);
                        match action {
                            RpcErrorAction::AlreadyKnown => {
                                if let Some(h) = tx_hash {
                                    let ts = sent_at.unwrap_or(self.world.now);
                                    pool.mark_submitted(&assign, h, target_block, fee_cap, tip_cap);
                                    self.world.publications.attach_tx_hash(dispatch_id, h);
                                    let _ =
                                        self.world.in_flight.attach_broadcast(dispatch_id, h, ts);
                                }
                                self.active_assignments.insert(dispatch_id, assign);
                                return true;
                            }
                            RpcErrorAction::NeedsNonceResync
                            | RpcErrorAction::InsufficientFunds => {
                                if let Some(head) = self.world.head() {
                                    cmds.push(Command::PollSenders {
                                        targets: vec![(assign.address, None)],
                                        block_number: head.block_number,
                                    });
                                }
                            }
                            RpcErrorAction::NeedsHigherFee | RpcErrorAction::TransientRelease => {}
                        }
                    }
                }
            }
        } else if matches!(
            failure_kind,
            TxFailureKind::AlreadyKnown | TxFailureKind::DeliveryUnknown
        ) {
            // Even without a SenderPool (e.g. unit harnesses), keep in-flight/publication state
            // tracked by hash so subsequent inclusion or receipt timeout reconciles once.
            if let Some(h) = tx_hash {
                let ts = sent_at.unwrap_or(self.world.now);
                self.world.publications.attach_tx_hash(dispatch_id, h);
                let _ = self.world.in_flight.attach_broadcast(dispatch_id, h, ts);
            }
            return true;
        }

        let removed = self.world.in_flight.remove_by_id(dispatch_id);
        self.world.publications.remove_dispatch(dispatch_id);
        if let Some(meta) = removed
            && !aborted_by_epoch
            && let Some((pair_key, _)) = meta.taker_pair
        {
            self.strategy
                .on_taker_dispatch_error(pair_key, self.world.now);
        }
        true
    }

    pub(super) fn handle_rpc_receipt_resolved(
        &mut self,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        inclusion: &Option<ChainTxInclusion>,
        timed_out: bool,
        cmds: &mut Vec<Command>,
    ) -> bool {
        if let Some(inc) = inclusion {
            // Only apply a positive RPC receipt when the exact tx_hash is still in flight with an
            // active receipt poll on the current branch. This prevents delayed RPC responses from
            // reapplying rolled-back receipts or resurrecting already-retired dispatches.
            if self
                .world
                .in_flight
                .get_by_hash(tx_hash)
                .is_some_and(|e| e.receipt_poll_in_flight)
            {
                self.reconcile_tx_inclusion(inc, true, cmds);
            }
        } else if timed_out {
            // Match strictly by exact `tx_hash` so a stale timeout for hash A can NEVER
            // remove a newer replacement tx with hash B on the same (sender, nonce)!
            if let Some(meta) = self.world.in_flight.take_by_hash(tx_hash) {
                let obs_assign_id = self
                    .active_assignments
                    .remove(&meta.dispatch_id)
                    .map(|a| a.assignment_id);
                self.scheduled_send_at.remove(&meta.dispatch_id);
                self.pre_broadcast_timed_out.remove(&meta.dispatch_id);
                self.world.publications.remove_dispatch(meta.dispatch_id);
                if let Some((pair_key, _)) = meta.taker_pair {
                    self.strategy.on_taker_confirmed_at_block(
                        pair_key,
                        false,
                        None,
                        self.world.chain.chain_epoch(),
                        self.world.now,
                    );
                }
                if let Some(head) = self.world.head() {
                    cmds.push(Command::PollSenders {
                        targets: vec![(sender, obs_assign_id)],
                        block_number: head.block_number,
                    });
                }
            }
        } else if let Some(tx) = self.world.in_flight.get_mut_by_hash(tx_hash) {
            // Receipt not ready yet; clear in-flight poll flag so sweeper can retry later.
            tx.receipt_poll_in_flight = false;
        }
        false
    }

    pub(super) fn handle_senders_polled(
        &mut self,
        snapshots: &[(SenderAccountSnapshot, Option<u64>)],
    ) -> bool {
        for (snap, obs_id) in snapshots {
            if let Some(pool) = self.world.senders.as_mut() {
                pool.reconcile_rpc_snapshot_for_assignment(snap.clone(), *obs_id);
            }
            self.world.chain.record_account_snapshot(
                snap.address,
                snap.latest_nonce,
                snap.balance_wei,
                snap.block_number,
            );
            // Retire any timed-out unhashed dispatches for this sender now that RPC reconciliation
            // has established canonical nonce/mempool state and released the quarantine.
            if !self.pre_broadcast_timed_out.is_empty()
                && self
                    .world
                    .senders
                    .as_ref()
                    .is_some_and(|p| p.is_sender_idle_and_synced(snap.address))
            {
                let to_retire: Vec<u64> = self
                    .pre_broadcast_timed_out
                    .iter()
                    .copied()
                    .filter(|id| {
                        self.world
                            .in_flight
                            .get_by_id(*id)
                            .is_some_and(|t| t.sender == snap.address && t.tx_hash.is_none())
                    })
                    .collect();
                for dispatch_id in to_retire {
                    self.pre_broadcast_timed_out.remove(&dispatch_id);
                    self.scheduled_send_at.remove(&dispatch_id);
                    self.active_assignments.remove(&dispatch_id);
                    if let Some(meta) = self.world.in_flight.remove_by_id(dispatch_id) {
                        self.world.publications.remove_dispatch(dispatch_id);
                        if snap.latest_nonce <= meta.nonce
                            && let Some((pair_key, _)) = meta.taker_pair
                        {
                            self.strategy
                                .on_taker_dispatch_error(pair_key, self.world.now);
                        }
                    }
                }
            }
        }
        self.emit_sender_metrics();
        false
    }

    pub(super) fn reconcile_tx_inclusion(
        &mut self,
        inc: &ChainTxInclusion,
        from_rpc_receipt: bool,
        cmds: &mut Vec<Command>,
    ) {
        self.reconcile_tx_inclusion_inner(inc, from_rpc_receipt, false, cmds);
    }

    pub(super) fn reconcile_tx_inclusion_inner(
        &mut self,
        inc: &ChainTxInclusion,
        from_rpc_receipt: bool,
        replayed_from_buffer: bool,
        cmds: &mut Vec<Command>,
    ) {
        let non_zero_proposal = if !from_rpc_receipt {
            inc.proposal_id
                .filter(|id| *id != [0u8; 32])
                .map(carlo_core::proposal_tree::ProposalKey)
        } else {
            None
        };
        // Ignore late inclusions from already-rejected proposals.
        if let Some(pkey) = non_zero_proposal
            && self.world.chain.is_rejected(pkey, [0u8; 32])
        {
            return;
        }

        // Opt-in mid-block venue tx-log overlay: apply succeeded `TxnEnd` logs scoped to
        // `proposal_id` before firing `on_tx_observed` so strategies can read up-to-the-tx venue
        // quotes via `world.venues().mid_block_view(pkey)` without mutating completed-block state.
        if self.venue_mid_block_tx_logs
            && !from_rpc_receipt
            && !replayed_from_buffer
            && inc.status
            && !inc.logs.is_empty()
            && let Some(pkey) = non_zero_proposal
            && let Some(venues) = self.world.venues.as_mut()
        {
            let block_ctx = carlo_venues::BlockContext {
                block_number: inc.block_number,
                proposal_key: Some(pkey),
                timestamp: 0,
                base_fee_wei: 0,
            };
            venues.apply_tx_logs(&block_ctx, None, inc.tx_index, &inc.logs);
        }

        // Fire speculative feed-order observation once for every non-rejected execution-event tx
        // (tracked and third-party on the same timeline) before buffering or reconciliation.
        // Any emitted follow-ups are queued and executed after event reconciliation settles.
        if !from_rpc_receipt && !replayed_from_buffer {
            self.strategy.on_tx_observed_with_actions(
                &self.world,
                inc,
                self.world.now,
                &mut self.followup_buf,
            );
        }

        // Single-probe lookup distinguishes exact/unhashed match, same-nonce conflict (e.g.
        // rotated-out sender replaced by another hash), and completely untracked transactions.
        let (matched_id, is_tracked) = if from_rpc_receipt {
            let id = self
                .world
                .in_flight
                .get_by_hash(inc.tx_hash)
                .map(|t| t.dispatch_id);
            (id, id.is_some())
        } else {
            match self
                .world
                .in_flight
                .lookup_inclusion(inc.tx_hash, inc.sender, inc.nonce)
            {
                InclusionLookup::Matched(id) => (Some(id), true),
                InclusionLookup::SameNonceConflict => (None, true),
                InclusionLookup::NotFound => (
                    None,
                    self.world
                        .senders
                        .as_ref()
                        .is_some_and(|pool| pool.contains_address(&inc.sender)),
                ),
            }
        };
        if !from_rpc_receipt && !is_tracked {
            return;
        }

        // Isolate BOTH known inactive siblings AND unseen future `proposal_id`s inside
        // `ProposalTree` without mutating the active parent or `SenderPool`.
        if let Some(pkey) = non_zero_proposal
            && self.world.chain.active_key() != Some(pkey)
        {
            if self.world.chain.is_rejected(pkey, [0; 32]) {
                return;
            }
            let _ = self.world.chain.record_tx_inclusion(
                inc.proposal_id,
                inc.sender,
                inc.nonce,
                None,
                None,
            );
            self.world.chain.defer_inclusion(pkey, inc.clone());
            return;
        }

        let (already_recorded_nonce, may_spend_value) = matched_id
            .and_then(|id| self.world.in_flight.get_by_id(id))
            .map_or((false, false), |t| {
                (
                    t.early_booking.is_some(),
                    t.is_fastlane || t.kind == carlo_core::execution::TxKind::Custom,
                )
            });

        let billed_gas = inc.billed_gas();
        let mut balance_after = None;
        if !already_recorded_nonce {
            let gas_spent = u128::from(billed_gas).saturating_mul(inc.effective_gas_price);
            if let Some(pool) = self.world.senders.as_mut() {
                pool.mark_mined_for_proposal(
                    inc.sender,
                    inc.nonce,
                    gas_spent,
                    inc.block_number,
                    inc.proposal_id,
                );
                if may_spend_value
                    && (!self.world.feed_caps.provides_account_updates
                        || self.world.using_fallback_rpc)
                {
                    pool.mark_needs_balance_refresh(inc.sender);
                }
                balance_after = pool.balance_of(inc.sender);
            }
        }

        // Header-only receipt from a fast execution-events feed (status == true, logs == empty):
        // release the EOA nonce immediately (above!), keep the in-flight entry alive, and schedule
        // an RPC receipt lookup so Maker lane application & Taker fill evidence are verified from
        // full logs exactly once!
        if !from_rpc_receipt
            && inc.status
            && inc.logs.is_empty()
            && let Some(id) = matched_id
            && let Some(entry) = self.world.in_flight.get_by_id(id)
            && (entry.publication_lane.is_some() || entry.taker_pair.is_some())
        {
            // Duplicate header-only receipt for an already-booked tx on the active branch: keep
            // the original fee booking intact and avoid scheduling a redundant CheckReceipt.
            if already_recorded_nonce {
                if !entry.receipt_poll_in_flight {
                    if let Some(e) = self.world.in_flight.get_mut_by_id(id) {
                        e.receipt_poll_in_flight = true;
                    }
                    cmds.push(Command::CheckReceipt {
                        tx_hash: inc.tx_hash,
                        sender: inc.sender,
                        nonce: inc.nonce,
                        timed_out: false,
                    });
                }
                return;
            }
            if entry.tx_hash.is_none() {
                let _ = self
                    .world
                    .in_flight
                    .attach_broadcast(id, inc.tx_hash, self.world.now);
                self.world.publications.attach_tx_hash(id, inc.tx_hash);
            }
            let should_poll = if let Some(e) = self.world.in_flight.get_mut_by_id(id) {
                if let Some(c) = e.cancel.as_ref() {
                    c.store(true, Ordering::Release);
                }
                e.early_booking = Some(EarlyReceiptBooking {
                    block_number: inc.block_number,
                    proposal_id: inc.proposal_id,
                    billed_gas,
                    effective_gas_price: inc.effective_gas_price,
                });
                let emit = !e.receipt_poll_in_flight;
                e.receipt_poll_in_flight = true;
                emit
            } else {
                false
            };
            // Cancel and retire any OTHER same-nonce siblings or held replacements immediately
            // now that the nonce has been consumed onchain, while preserving `id` for full log check.
            let other_siblings = self.world.in_flight.take_other_for_sender_nonce(
                inc.sender,
                inc.nonce,
                id,
            );
            for sib in &other_siblings {
                if let Some(c) = sib.cancel.as_ref() {
                    c.store(true, Ordering::Release);
                }
                self.active_assignments.remove(&sib.dispatch_id);
                self.world.publications.remove_dispatch(sib.dispatch_id);
            }
            let _ = self.world.chain.record_tx_inclusion(
                inc.proposal_id,
                inc.sender,
                inc.nonce,
                balance_after,
                None,
            );
            if should_poll {
                cmds.push(Command::CheckReceipt {
                    tx_hash: inc.tx_hash,
                    sender: inc.sender,
                    nonce: inc.nonce,
                    timed_out: false,
                });
            }
            // EOA nonce is now released and siblings cancelled; notify strategy and queue follow-ups.
            self.strategy.on_tx_included_with_actions(
                &self.world,
                inc,
                self.world.now,
                &mut self.followup_buf,
            );
            return;
        }

        let taken = matched_id.and_then(|id| self.world.in_flight.remove_by_id(id));
        if let Some(ref t) = taken
            && let Some(c) = t.cancel.as_ref()
        {
            c.store(true, Ordering::Release);
        }
        // Since EVM consensus executes at most ONE transaction for a given `(sender, nonce)`,
        // revoke broadcaster authorization and retire any other same-nonce sibling/replacement
        // entries so held work can NEVER fire after the nonce is already consumed!
        let siblings_retired = self
            .world
            .in_flight
            .take_all_for_sender_nonce(inc.sender, inc.nonce);
        for sib in &siblings_retired {
            if let Some(c) = sib.cancel.as_ref() {
                c.store(true, Ordering::Release);
            }
            self.active_assignments.remove(&sib.dispatch_id);
            self.world.publications.remove_dispatch(sib.dispatch_id);
        }
        let applied_price_seq = taken.as_ref().and_then(|t| {
            (t.publication_lane == Some(LANE_PRICES)
                && inc.status
                && inc.has_maker_page_updated(&self.world.prop_amm, LANE_PRICES))
            .then_some(t.publication_seq)
            .flatten()
        });
        if !already_recorded_nonce {
            let _ = self.world.chain.record_tx_inclusion(
                inc.proposal_id,
                inc.sender,
                inc.nonce,
                balance_after,
                applied_price_seq,
            );
        }

        let Some(meta) = taken else {
            if !already_recorded_nonce {
                self.strategy.on_tx_included_with_actions(
                    &self.world,
                    inc,
                    self.world.now,
                    &mut self.followup_buf,
                );
            }
            return;
        };
        if meta.kind == carlo_core::execution::TxKind::XStockMultiplierSync && inc.status {
            // A successful no-op emits no log. Keep the exact request until
            // canonical pool state covers the inclusion, even for header receipts.
            for (_, _, state) in self.world.multiplier_syncs.values_mut() {
                if matches!(*state, crate::world::SyncProgress::Pending(id) if id == meta.dispatch_id)
                {
                    *state = crate::world::SyncProgress::Included(inc.block_number);
                }
            }
        }
        let (telemetry_gas, telemetry_price) = match meta.early_booking {
            Some(b) => (
                b.billed_gas,
                if b.effective_gas_price > 0 {
                    b.effective_gas_price
                } else {
                    inc.effective_gas_price
                },
            ),
            None => (billed_gas, inc.effective_gas_price),
        };
        self.active_assignments.remove(&meta.dispatch_id);
        self.scheduled_send_at.remove(&meta.dispatch_id);
        self.pre_broadcast_timed_out.remove(&meta.dispatch_id);

        if let Some(lane) = meta.publication_lane
            && let Some(snap) = self.world.pool().cloned()
        {
            let (applied, risk_meta, confirmed_seq) = self.world.publications.on_lane_inclusion(
                lane,
                meta.dispatch_id,
                meta.publication_seq,
                &self.world.prop_amm,
                &snap,
                inc,
                self.world.now,
            );
            self.world.telemetry.on_maker_tx_outcome(
                lane,
                applied,
                if meta.taker_pair.is_some() {
                    0
                } else {
                    telemetry_gas
                },
                telemetry_price,
            );
            if applied {
                if lane == LANE_RISK {
                    if let Some(rm) = risk_meta.or(meta.risk_meta) {
                        if let Some(rev) = rm.shorts_rev {
                            self.world.publications.last_risk_shorts_rev =
                                self.world.publications.last_risk_shorts_rev.max(rev);
                        }
                        if rm.clears_capital_refresh {
                            self.world.publications.pending_capital_risk_refresh = false;
                        }
                    }
                    if let Some(seq) = confirmed_seq {
                        self.strategy.on_risk_confirmed(seq, inc.block_number);
                    }
                } else if lane == LANE_WRAPPERS
                    && let Some(seq) = confirmed_seq
                {
                    self.strategy.on_wrappers_confirmed(seq, inc.block_number);
                }
            }
        }

        if let Some((pair_key, pair_label)) = meta.taker_pair {
            let filled = inc.status
                && !inc.has_fastlane_call_failed(&self.world.prop_amm)
                && inc.has_taker_execution_completed(&self.world.prop_amm);
            self.strategy.on_taker_confirmed_at_block(
                pair_key,
                filled,
                Some(inc.block_number),
                self.world.chain.chain_epoch(),
                self.world.now,
            );
            self.world.telemetry.on_taker_outcome(
                &pair_label,
                filled,
                telemetry_gas,
                telemetry_price,
            );
        }

        if !already_recorded_nonce {
            self.strategy.on_tx_included_with_actions(
                &self.world,
                inc,
                self.world.now,
                &mut self.followup_buf,
            );
        }
    }
}
