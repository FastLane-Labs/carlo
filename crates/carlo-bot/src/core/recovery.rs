//! Proposal lineage, branch transitions, crash-recovery restoration, and resnapshot scheduling.

use super::{EngineCore, QueuedResnap};
use crate::planning::validate_shadow_mode_snapshot;
use crate::protocol::Command;
use crate::strategy::Strategy;
use crate::tracker::{LANE_PRICES, LANE_RISK, LANE_WRAPPERS, PendingLaneTx, PendingPriceTx};
use crate::world::InFlightTx;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent};
use carlo_core::proposal_tree::{
    BlockApplyOutcome, FinalizationOutcome, ProposalKey, ProposalNode, REASON_TREE_UNSYNCED,
    RejectionOutcome, SenderProposalOverlay,
};
use carlo_core::sender_pool::SenderAccountSnapshot;
use carlo_core::snapshot::DecodedPoolSnapshot;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, warn};

impl<S: Strategy> EngineCore<S> {
    /// Fallible crash-recovery restoration for previously dispatched pending transactions.
    ///
    /// Validates `dispatch_id` (non-zero, strictly `< u64::MAX`, unique) and `tx_hash` (required
    /// and unique — only signed/broadcast transactions can be polled/reconciled after restart),
    /// advances Core's dispatch-ID allocator strictly past every restored ID, resets process-local
    /// `receipt_poll_in_flight` / `cancel` state, reserves each still-pending sender nonce and
    /// historical replacement fee floor in [`carlo_core::sender_pool::SenderPool`], and
    /// reconstructs pending Maker lane sequence tracking in [`crate::tracker::PublicationTracker`].
    pub fn restore_in_flight(&mut self, txs: Vec<InFlightTx>) -> anyhow::Result<()> {
        let mut seen_ids = std::collections::HashSet::with_capacity(txs.len());
        let mut seen_hashes = std::collections::HashSet::with_capacity(txs.len());
        for tx in &txs {
            if tx.dispatch_id == 0 {
                anyhow::bail!("restored InFlightTx has invalid dispatch_id 0");
            }
            if tx.dispatch_id == u64::MAX {
                anyhow::bail!(
                    "restored InFlightTx has dispatch_id u64::MAX which exhausts the allocator"
                );
            }
            if !seen_ids.insert(tx.dispatch_id)
                || self.world.in_flight.get_by_id(tx.dispatch_id).is_some()
            {
                anyhow::bail!(
                    "duplicate dispatch_id {} in restored in-flight transactions",
                    tx.dispatch_id
                );
            }
            let Some(h) = tx.tx_hash else {
                anyhow::bail!(
                    "restored InFlightTx {} has no tx_hash; only signed/broadcast transactions can be restored",
                    tx.dispatch_id
                );
            };
            if !seen_hashes.insert(h) || self.world.in_flight.contains_hash(&h) {
                anyhow::bail!("duplicate tx_hash in restored in-flight transactions");
            }
        }
        let default_reg_gen = self
            .world
            .pool()
            .map(|p| p.registry_generation)
            .unwrap_or(self.world.publications.last_seen_gen);
        for mut tx in txs {
            tx.receipt_poll_in_flight = false;
            tx.cancel = None;
            self.next_dispatch_id = self
                .next_dispatch_id
                .max(tx.dispatch_id.saturating_add(1));
            if let Some(pool) = self.world.senders.as_mut() {
                pool.reserve_restored_in_flight(
                    tx.sender,
                    tx.nonce,
                    tx.tx_hash,
                    tx.target_block,
                    tx.effective_fee_cap,
                    tx.effective_tip_cap,
                );
            }
            let reg_gen = tx
                .publication_registry_generation
                .unwrap_or(default_reg_gen);
            match tx.publication_lane {
                Some(LANE_PRICES) => {
                    if let Some(seq) = tx.publication_seq {
                        self.world
                            .publications
                            .register_price_dispatch(PendingPriceTx {
                                conditional: tx.taker_pair.is_some(),
                                dispatch_id: tx.dispatch_id,
                                tx_hash: tx.tx_hash,
                                sender: tx.sender,
                                nonce: tx.nonce,
                                sequence: seq,
                                registry_generation: reg_gen,
                                valid_until_block: tx
                                    .publication_valid_until_block
                                    .unwrap_or_else(|| tx.target_block.max(1)),
                                submitted_block: tx.target_block.saturating_sub(1),
                                sides_mask: tx.publication_sides_mask.unwrap_or(0),
                                prices_usd: Vec::new(),
                            });
                    }
                }
                Some(LANE_RISK) => {
                    if let Some(seq) = tx.publication_lane_seq {
                        let replace = self
                            .world
                            .publications
                            .pending_risk
                            .as_ref()
                            .is_none_or(|cur| seq >= cur.sequence);
                        if replace {
                            self.world.publications.pending_risk = Some(PendingLaneTx {
                                dispatch_id: tx.dispatch_id,
                                tx_hash: tx.tx_hash,
                                sender: tx.sender,
                                nonce: tx.nonce,
                                sequence: seq,
                                registry_generation: reg_gen,
                                submitted_at: tx.broadcast_at.unwrap_or(tx.created_at),
                                risk_meta: tx.risk_meta,
                            });
                        }
                    }
                }
                Some(LANE_WRAPPERS) => {
                    if let Some(seq) = tx.publication_lane_seq {
                        let replace = self
                            .world
                            .publications
                            .pending_wrapper
                            .as_ref()
                            .is_none_or(|cur| seq >= cur.sequence);
                        if replace {
                            self.world.publications.pending_wrapper = Some(PendingLaneTx {
                                dispatch_id: tx.dispatch_id,
                                tx_hash: tx.tx_hash,
                                sender: tx.sender,
                                nonce: tx.nonce,
                                sequence: seq,
                                registry_generation: reg_gen,
                                submitted_at: tx.broadcast_at.unwrap_or(tx.created_at),
                                risk_meta: None,
                            });
                        }
                    }
                }
                _ => {}
            }
            self.world.in_flight.insert(tx);
        }
        if let Some(pool) = self.world.pool() {
            self.order_restored_prices(pool.price_sequence);
        }
        self.sync_issued_price_seq_atomic();
        Ok(())
    }

    // Persistence order is arbitrary. Restore the dispatch order expected by the tracker's
    // reverse lookup, including reservations that cross the u16 wrap.
    fn order_restored_prices(&mut self, canonical: u16) {
        self.world
            .publications
            .pending_prices
            .sort_unstable_by_key(|p| p.sequence.wrapping_sub(canonical));
    }

    /// Unified canonical startup initializer: seeds `ProposalTree`, reconciles `PublicationTracker`
    /// (`registry_generation`, `price_sequence`, `risk_sequence`, `wrapper_sequence`), and emits
    /// initial block telemetry before processing any live or replayed event.
    pub fn seed_initial_state(
        &mut self,
        head: ChainBlockHead,
        snap: Arc<DecodedPoolSnapshot>,
    ) -> Result<(), &'static str> {
        let sender_overlays = self.world.senders.as_ref().map(|p| p.overlay_snapshot());
        self.world
            .chain
            .seed_canonical(head.clone(), Arc::clone(&snap), sender_overlays, true)?;
        self.clear_resnap_retry_state();
        if let Some(venues) = self.world.venues.as_mut() {
            venues.seed_canonical(&head);
        }
        self.world.xstock_multipliers.seed_from_snapshot(&snap);
        self.on_canonical_head_accepted(&head, &snap, false);
        self.order_restored_prices(snap.price_sequence);
        Ok(())
    }

    /// If a fail-closed safety invariant was violated (e.g. `shadowMode() == false` onchain while
    /// running `--shadow-mode onchain`), returns the fatal reason and refuses further trading.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn handle_resnapshot_loaded(
        &mut self,
        epoch: u64,
        head: &ChainBlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        from_fallback: bool,
        refresh_senders: bool,
        allow_lower_height: bool,
        cmds: &mut Vec<Command>,
    ) -> bool {
        self.resnap_in_flight = false;
        let active_req = self.active_resnap.take();
        if epoch != self.world.chain.chain_epoch() {
            warn!(
                resnap_epoch = epoch,
                cur_epoch = self.world.chain.chain_epoch(),
                block = head.block_number,
                "discarding stale background resnapshot from superseded chain epoch"
            );
            self.flush_queued_resnap(cmds);
            return false;
        }
        if (self.world.prop_amm_bootstrap || is_real_prop_amm_snapshot(snap))
            && let Err(err) = validate_shadow_mode_snapshot(
                self.world.shadow_mode,
                self.world.prop_amm,
                snap,
                &self.world.cfg.chain.rpc_urls,
            )
        {
            error!(error = %err, "fail-closed shadow mode violation on resnapshot");
            self.fatal_error = Some(err.to_string());
            return false;
        }
        let prev_active_key = self.world.chain.active_key();
        let sender_overlays = self
            .world
            .senders
            .as_ref()
            .map(|p| p.overlay_snapshot());
        let seeded_key = match self.world.chain.seed_canonical(
            head.clone(),
            Arc::clone(snap),
            sender_overlays,
            allow_lower_height,
        ) {
            Ok(key) => key,
            Err(reason) => {
                warn!(reason, block = head.block_number, "rejected resnapshot seed");
                self.flush_queued_resnap(cmds);
                return false;
            }
        };
        if let Some(venues) = self.world.venues.as_mut() {
            venues.seed_canonical(head);
        }
        self.clear_resnap_retry_state();
        self.world.chain.clear_deferred_updates();
        // A background RPC resnapshot clears an active primary-feed disconnect ONLY when it is the
        // accepted pinned snapshot requested by a newer/competing completed primary `ChainEvent::Block`
        // (e.g. heads-only primary feed or primary gap recovery) with no intervening disconnect.
        let primary_pinned_recovered = !from_fallback
            && prev_active_key != Some(seeded_key)
            && active_req.as_ref().is_some_and(|r| {
                r.clears_fallback_on_accept
                    && r.target_head
                        .as_ref()
                        .is_some_and(|th| ProposalKey::from_head(th) == seeded_key)
            });
        if primary_pinned_recovered {
            self.world.using_fallback_rpc = false;
        } else {
            self.world.using_fallback_rpc = from_fallback || self.world.using_fallback_rpc;
        }
        self.world.xstock_multipliers.seed_from_snapshot(snap);
        self.world.xstock_multipliers.on_block_applied();
        self.on_canonical_head_accepted(head, snap, from_fallback);
        if refresh_senders {
            self.emit_sender_poll(head.block_number, true, false, cmds);
        }
        self.emit_venue_poll_if_due(head, cmds);
        self.flush_queued_resnap(cmds);
        true
    }

    pub(super) fn handle_resnapshot_failed(
        &mut self,
        epoch: u64,
        reason: &str,
        cmds: &mut Vec<Command>,
    ) -> bool {
        self.resnap_in_flight = false;
        let failed = self.active_resnap.take();
        warn!(epoch, reason = %reason, "background resnapshot failed");
        if self.queued_resnap.is_some() {
            self.flush_queued_resnap(cmds);
        } else if !self.world.is_chain_ready() {
            // Retain the recovery requirement under bounded backoff so contiguous blocks or
            // timer ticks retry automatically until canonical sync is restored!
            self.resnap_failures = self.resnap_failures.saturating_add(1).min(8);
            let shift = self.resnap_failures.saturating_sub(1).min(3);
            let delay_ms = 250u64.saturating_mul(1u64 << shift).min(2_000);
            self.retry_resnap = Some(failed.unwrap_or(QueuedResnap {
                target_head: None,
                from_fallback: self.world.using_fallback_rpc,
                refresh_senders: true,
                allow_lower_height: true,
                clears_fallback_on_accept: false,
                reason: "resnapshot_retry_after_failure",
            }));
            self.next_resnap_retry_at = Some(self.world.now + Duration::from_millis(delay_ms));
        }
        false
    }

    pub(super) fn apply_chain_event(
        &mut self,
        chain_ev: &ChainEvent,
        from_fallback: bool,
        cmds: &mut Vec<Command>,
    ) -> bool {
        match chain_ev {
            ChainEvent::BlockStart(head) => {
                // Early consensus proposal start wakes Strategy immediately without altering the
                // completed pool snapshot in ProposalTree. When mid-block venue tx logs are opted
                // in, record the proposal anchor so subsequent `TxnEnd` logs branch off the exact
                // parent proposal.
                if self.venue_mid_block_tx_logs
                    && let Some(venues) = self.world.venues.as_mut()
                {
                    venues.begin_mid_block(head);
                }
                true
            }

            ChainEvent::BlockQc { .. } => {
                // Early consensus QC wakes Strategy immediately without altering ProposalTree.
                true
            }

            ChainEvent::StorageUpdated {
                block_number,
                proposal_id,
                tx_index,
                address,
                slot,
                value,
            } => {
                // Tracked Backed xStock multiplier storage writes (0x106 / 0x10b / 0x10c) update
                // the event-driven schedule tracker immediately (marked pending_block_commit until
                // BlockEnd so mid-tx updates hold trading without firing a premature sync).
                let snap = self.world.pool().cloned();
                self.world.xstock_multipliers.apply_storage_update(
                    *address,
                    *slot,
                    *value,
                    snap.as_deref(),
                );
                if let Some(venues) = self.world.venues.as_mut() {
                    let upd = carlo_venues::StorageUpdate {
                        address: *address,
                        slot: *slot,
                        value: *value,
                        tx_index: *tx_index,
                    };
                    venues.apply_storage_update(*block_number, *proposal_id, upd);
                    venues.drain_triggers_into(&mut self.world.venue_triggers);
                }
                true
            }

            ChainEvent::Block {
                head,
                logs,
                snapshot,
            } => {
                let snap_arc = snapshot.as_ref().map(|b| Arc::new((**b).clone()));
                if let Some(s) = &snap_arc
                    && (self.world.prop_amm_bootstrap || is_real_prop_amm_snapshot(s))
                    && let Err(err) = validate_shadow_mode_snapshot(
                        self.world.shadow_mode,
                        self.world.prop_amm,
                        s,
                        &self.world.cfg.chain.rpc_urls,
                    )
                {
                    error!(error = %err, "fail-closed shadow mode violation on block");
                    self.fatal_error = Some(err.to_string());
                    return false;
                }
                if !from_fallback
                    && self.world.using_fallback_rpc
                    && self
                        .world
                        .chain
                        .active()
                        .is_some_and(|cur| head.block_number < cur.head.block_number)
                {
                    warn!(
                        block = head.block_number,
                        active_block = self
                            .world
                            .chain
                            .active()
                            .map(|n| n.head.block_number)
                            .unwrap_or(0),
                        "ignoring stale lower-height primary block while recovering from fallback"
                    );
                    return false;
                }
                if self.world.prop_amm_bootstrap
                    && snap_arc.is_none()
                    && !self.world.feed_caps.provides_pool_events
                {
                    // Partial heads-only feed (no pool events and no embedded snapshot): suspend
                    // trading and fetch a pinned `getPoolData(0, 20)` snapshot for this head!
                    let is_dup_active =
                        self.world.chain.active_key() == Some(ProposalKey::from_head(head));
                    let epoch = self.world.chain.mark_unsynced();
                    cmds.push(Command::BumpEpoch(epoch));
                    self.request_resnapshot(
                        QueuedResnap {
                            target_head: Some(head.clone()),
                            from_fallback,
                            refresh_senders: false,
                            allow_lower_height: false,
                            clears_fallback_on_accept: !from_fallback && !is_dup_active,
                            reason: "heads_only_feed_requires_snapshot",
                        },
                        cmds,
                    );
                    return false;
                }
                let prev_active_senders = self
                    .world
                    .chain
                    .active()
                    .map(|n| Arc::clone(&n.senders));
                let mut prev_xstock_mults = [([0u8; 20], 0u128); 32];
                let mut prev_xstock_len = 0usize;
                if let Some(s) = self.world.pool() {
                    for tok in &s.tokens {
                        if tok.is_rebasing && prev_xstock_len < prev_xstock_mults.len() {
                            prev_xstock_mults[prev_xstock_len] =
                                (tok.address, tok.stored_multiplier);
                            prev_xstock_len += 1;
                        }
                    }
                }
                let apply_outcome = if !self.world.prop_amm_bootstrap && snap_arc.is_none() {
                    self.world.chain.apply_head_only_block(head.clone())
                } else {
                    self.world
                        .chain
                        .apply_block(self.world.prop_amm, head.clone(), logs, snap_arc)
                };
                match apply_outcome {
                    BlockApplyOutcome::Applied {
                        key,
                        reorg_detected,
                        head_changed,
                        drained_accounts,
                        ..
                    } => {
                        if self.world.chain.active_key() == Some(key)
                            && (from_fallback || head_changed || reorg_detected)
                        {
                            self.world.using_fallback_rpc = from_fallback;
                        }
                        if self.world.is_chain_ready() {
                            self.clear_resnap_retry_state();
                        }
                        if reorg_detected {
                            if let Some(new_tip) = self.world.chain.active().cloned() {
                                let reverted = diff_sender_overlays(
                                    prev_active_senders.as_deref(),
                                    &new_tip.senders,
                                );
                                self.activate_branch_with_replay(
                                    &new_tip,
                                    &reverted,
                                    drained_accounts,
                                    None,
                                    None,
                                    cmds,
                                );
                            } else {
                                cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
                                self.invalidate_branch_scoped_in_flight();
                            }
                        } else if head_changed {
                            // Replay buffered pre-proposal tracked receipts FIRST (without holding
                            // a cloned `ProposalNode`!) so `Arc::make_mut` inside
                            // `record_tx_inclusion` updates `node.senders` in place with zero
                            // redundant `BTreeMap` copy.
                            if self.world.chain.active_key() == Some(key)
                                && let Some(buffered) =
                                    self.world.chain.take_deferred_inclusions(&key)
                            {
                                for inc in &buffered {
                                    self.reconcile_tx_inclusion_inner(inc, false, true, cmds);
                                }
                            }
                            let mut acct_updated_addrs =
                                HashSet::with_capacity(drained_accounts.len());
                            for acct in drained_accounts {
                                acct_updated_addrs.insert(acct.address);
                                self.world
                                    .chain
                                    .record_account_snapshot_for_proposal(
                                        head.proposal_id,
                                        acct.clone(),
                                    );
                                if let Some(pool) = self.world.senders.as_mut() {
                                    pool.reconcile_rpc_snapshot(acct);
                                }
                            }
                            // Borrow active tip directly (zero clone) for the nonce-only fallback.
                            if let Some(new_tip) = self.world.chain.active()
                                && let Some(pool) = self.world.senders.as_mut()
                            {
                                for &addr in &new_tip.dirty_senders {
                                    if acct_updated_addrs.contains(&addr) {
                                        continue;
                                    }
                                    if let Some(ov) = new_tip.senders.get(&addr)
                                        && ov.next_nonce > 0
                                    {
                                        pool.mark_mined_for_proposal(
                                            addr,
                                            ov.next_nonce - 1,
                                            0,
                                            new_tip.head.block_number,
                                            new_tip.head.proposal_id,
                                        );
                                    }
                                }
                            }
                        } else if self.world.chain.active_key() == Some(key)
                            && let Some(buffered) = self.world.chain.take_deferred_inclusions(&key)
                        {
                            for inc in &buffered {
                                self.reconcile_tx_inclusion_inner(inc, false, true, cmds);
                            }
                        }
                        let mut venues_need_poll = false;
                        if let Some(venues) = self.world.venues.as_mut() {
                            // ProposalTree is the single authority for active branch selection.
                            let activate = self.world.chain.active_key() == Some(key);
                            let vo = venues.apply_block_with_activation(head, logs, activate);
                            if let Some(tree_active) = self.world.chain.active_key()
                                && venues.active_proposal() != Some(tree_active)
                            {
                                venues.activate_proposal(tree_active);
                            }
                            venues.drain_triggers_into(&mut self.world.venue_triggers);
                            venues_need_poll = !vo.rpc_refresh_needed.is_empty();
                        }
                        if venues_need_poll
                            && let Some(active_head) = self.world.head().cloned()
                        {
                            self.emit_venue_poll_if_due(&active_head, cmds);
                        }
                        if let Some(snap) = self.world.pool().cloned() {
                            if (self.world.prop_amm_bootstrap || is_real_prop_amm_snapshot(&snap))
                                && let Err(err) = validate_shadow_mode_snapshot(
                                    self.world.shadow_mode,
                                    self.world.prop_amm,
                                    &snap,
                                    &self.world.cfg.chain.rpc_urls,
                                )
                            {
                                error!(error = %err, "fail-closed shadow mode turned off live");
                                self.fatal_error = Some(err.to_string());
                                return false;
                            }
                            // If any rebasing xStock's stored multiplier changed on this block
                            // (via MakerMultiplierUpdated or snapshot diff), invalidate any cached
                            // pre-rebase valuation in SignalState so a fresh post-rebase valuation
                            // is required before reopening Maker sides.
                            if prev_xstock_len > 0 {
                                for tok in &snap.tokens {
                                    if !tok.is_rebasing {
                                        continue;
                                    }
                                    if prev_xstock_mults[..prev_xstock_len]
                                        .iter()
                                        .find(|(a, _)| *a == tok.address)
                                        .is_some_and(|(_, prev)| {
                                            *prev != 0 && *prev != tok.stored_multiplier
                                        })
                                    {
                                        self.world.invalidate_token_valuation(tok.address);
                                    }
                                }
                            }
                            self.world.xstock_multipliers.seed_from_snapshot(&snap);
                            self.world.xstock_multipliers.on_block_applied();
                            self.world.xstock_multipliers.apply_logs(
                                logs,
                                head.timestamp,
                                Some(&snap),
                            );
                            if self.world.chain.active_key() == Some(key) {
                                self.on_canonical_head_accepted(head, &snap, from_fallback);
                            }
                        }
                        true
                    }
                    BlockApplyOutcome::IgnoredStale => false,
                    BlockApplyOutcome::NeedsResnapshot {
                        reason,
                        reorg_detected,
                    } => {
                        let epoch = self.world.chain.chain_epoch();
                        cmds.push(Command::BumpEpoch(epoch));
                        if !self.world.prop_amm_bootstrap && reason != REASON_TREE_UNSYNCED {
                            let placeholder = Arc::new(DecodedPoolSnapshot::empty_placeholder(
                                head.block_number,
                            ));
                            let sender_overlays = self
                                .world
                                .senders
                                .as_ref()
                                .map(|p| p.overlay_snapshot());
                            if self
                                .world
                                .chain
                                .seed_canonical(
                                    head.clone(),
                                    Arc::clone(&placeholder),
                                    sender_overlays,
                                    reorg_detected,
                                )
                                .is_ok()
                            {
                                self.world.using_fallback_rpc = from_fallback;
                            }
                            self.clear_resnap_retry_state();
                            if let Some(venues) = self.world.venues.as_mut() {
                                // Reseed marks pre-gap pools stale fail-closed; applying this
                                // block's logs clears staleness only for pools with authoritative
                                // full-state logs (e.g. V2 Sync) while scheduling RPC polls for
                                // all remaining stale pools.
                                venues.seed_canonical(head);
                                venues.apply_block_with_activation(head, logs, true);
                                venues.drain_triggers_into(&mut self.world.venue_triggers);
                            }
                            self.emit_venue_poll_if_due(head, cmds);
                            self.emit_sender_poll(head.block_number, true, false, cmds);
                            self.on_canonical_head_accepted(head, &placeholder, from_fallback);
                            return true;
                        }
                        let is_dup_active =
                            self.world.chain.active_key() == Some(ProposalKey::from_head(head));
                        self.request_resnapshot(
                            QueuedResnap {
                                target_head: Some(head.clone()),
                                from_fallback,
                                refresh_senders: reorg_detected,
                                allow_lower_height: reorg_detected,
                                clears_fallback_on_accept: !from_fallback && !is_dup_active,
                                reason,
                            },
                            cmds,
                        );
                        false
                    }
                }
            }

            ChainEvent::ProposalRejected {
                block_number,
                block_hash,
                proposal_id,
                reason,
            } => {
                warn!(
                    block = block_number,
                    reason = %reason,
                    "consensus proposal rejected"
                );
                let notify = match self
                    .world
                    .chain
                    .reject(*block_number, *block_hash, *proposal_id)
                {
                    RejectionOutcome::InactiveBranchPruned { .. } => false,
                    RejectionOutcome::RolledBack {
                        new_tip,
                        reverted_senders,
                        ..
                    } => {
                        self.activate_branch_with_replay(
                            &new_tip,
                            &reverted_senders,
                            Vec::new(),
                            None,
                            None,
                            cmds,
                        );
                        true
                    }
                    RejectionOutcome::NeedsResnapshot { .. } => {
                        cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
                        if let Some(pool) = self.world.senders.as_mut() {
                            pool.mark_reorg_resync_for_proposal(*block_number, *proposal_id);
                        }
                        self.request_resnapshot(
                            QueuedResnap {
                                target_head: None,
                                from_fallback,
                                refresh_senders: true,
                                allow_lower_height: true,
                                clears_fallback_on_accept: false,
                                reason: "proposal_rejected_no_ancestor",
                            },
                            cmds,
                        );
                        false
                    }
                };
                if let Some(venues) = self.world.venues.as_mut() {
                    venues.reject_proposal_by_ref(*block_number, *block_hash, *proposal_id);
                    match self.world.chain.active_key() {
                        Some(tree_active) if venues.active_proposal() != Some(tree_active) => {
                            venues.activate_proposal(tree_active);
                        }
                        None => {
                            venues.invalidate_all_pools();
                        }
                        _ => {}
                    }
                    venues.drain_triggers_into(&mut self.world.venue_triggers);
                }
                // Notify AFTER rollback/epoch bump so the strategy sees restored nonces, pool
                // state, venues, and the new chain epoch; follow-ups drain immediately after apply_event.
                self.strategy.on_proposal_rejected_with_actions(
                    &self.world,
                    *block_number,
                    *block_hash,
                    *proposal_id,
                    &mut self.followup_buf,
                );
                notify
            }

            ChainEvent::BlockFinalized {
                block_number,
                block_hash,
                proposal_id,
            } => {
                // Capture pre-finalization sender baseline only when the finalized proposal has
                // buffered receipts awaiting replay (`mark_finalized` promotes node overlays and
                // prunes the parent before returning).
                let fin_key = ProposalKey::from_id_or_hash(*proposal_id, *block_hash);
                let pre_receipt_baseline = fin_key
                    .filter(|k| self.world.chain.has_deferred_inclusions(k))
                    .map(|k| {
                        let parent = self.world.chain.parent_senders(k).cloned();
                        let fin = self.world.chain.finalized_senders().clone();
                        (parent, fin)
                    });
                let notify = match self
                    .world
                    .chain
                    .mark_finalized(*block_number, *block_hash, *proposal_id)
                {
                    FinalizationOutcome::Unchanged => false,
                    FinalizationOutcome::SwitchedBranch {
                        new_tip,
                        reverted_senders,
                    } => {
                        warn!(
                            finalized_block = block_number,
                            "BlockFinalized conflicted with active branch; switched atomically to finalized lineage"
                        );
                        let (parent_ov, fin_ov) = match pre_receipt_baseline {
                            Some((p, f)) => (p, Some(f)),
                            None => (None, None),
                        };
                        self.activate_branch_with_replay(
                            &new_tip,
                            &reverted_senders,
                            Vec::new(),
                            parent_ov.as_ref(),
                            fin_ov.as_ref(),
                            cmds,
                        );
                        true
                    }
                    FinalizationOutcome::NeedsResnapshot { reverted_senders } => {
                        warn!(
                            finalized_block = block_number,
                            "BlockFinalized conflicted with active branch (finalized node uncached); suspending trading for resnapshot"
                        );
                        cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
                        if !reverted_senders.is_empty()
                            && let Some(pool) = self.world.senders.as_mut()
                        {
                            pool.mark_reorg_resync_for_proposal(*block_number, None);
                        }
                        self.request_resnapshot(
                            QueuedResnap {
                                target_head: None,
                                from_fallback,
                                refresh_senders: true,
                                allow_lower_height: true,
                                clears_fallback_on_accept: false,
                                reason: "finalized_branch_conflict",
                            },
                            cmds,
                        );
                        false
                    }
                };
                if let Some(venues) = self.world.venues.as_mut() {
                    venues.finalize_proposal_by_ref(*block_number, *block_hash, *proposal_id);
                    match self.world.chain.active_key() {
                        Some(tree_active) if venues.active_proposal() != Some(tree_active) => {
                            venues.activate_proposal(tree_active);
                        }
                        None => {
                            venues.invalidate_all_pools();
                        }
                        _ => {}
                    }
                    venues.drain_triggers_into(&mut self.world.venue_triggers);
                }
                notify
            }

            ChainEvent::TxIncluded(inc) => {
                self.reconcile_tx_inclusion(inc, false, cmds);
                false
            }

            ChainEvent::AccountUpdated {
                snapshot: snap,
                proposal_id,
            } => {
                let applied_to_active = self
                    .world
                    .chain
                    .record_account_snapshot_for_proposal(*proposal_id, snap.clone());
                if applied_to_active && let Some(pool) = self.world.senders.as_mut() {
                    pool.reconcile_rpc_snapshot(snap.clone());
                }
                false
            }

            ChainEvent::ResyncRequired { reason } => {
                warn!(reason = %reason, "chain feed requested full resync");
                if let Some(venues) = self.world.venues.as_mut() {
                    venues.invalidate_all_pools();
                }
                self.invalidate_pending_resnap_primary_recovery();
                let epoch = self.world.chain.mark_unsynced();
                cmds.push(Command::BumpEpoch(epoch));
                self.request_resnapshot(
                    QueuedResnap {
                        target_head: None,
                        from_fallback: from_fallback || self.world.using_fallback_rpc,
                        refresh_senders: true,
                        allow_lower_height: true,
                        clears_fallback_on_accept: false,
                        reason: "feed_resync_required",
                    },
                    cmds,
                );
                true
            }

            ChainEvent::Disconnected { reason } => {
                warn!(reason = %reason, "chain feed disconnected; switching to fallback");
                self.world.using_fallback_rpc = true;
                self.invalidate_pending_resnap_primary_recovery();
                true
            }
        }
    }

    fn on_canonical_head_accepted(
        &mut self,
        head: &ChainBlockHead,
        snap: &DecodedPoolSnapshot,
        from_fallback: bool,
    ) {
        let confirmed = self.world.publications.reconcile_canonical(
            snap,
            head.block_number,
            self.world.now,
            self.world.cfg.runtime.receipt_timeout_secs,
        );
        self.sync_issued_price_seq_atomic();
        if let Some((risk_seq, meta)) = confirmed.risk {
            if let Some(m) = meta {
                if let Some(rev) = m.shorts_rev {
                    self.world.publications.last_risk_shorts_rev =
                        self.world.publications.last_risk_shorts_rev.max(rev);
                }
                if m.clears_capital_refresh {
                    self.world.publications.pending_capital_risk_refresh = false;
                }
            }
            self.strategy.on_risk_confirmed(risk_seq, head.block_number);
        }
        if let Some(wrapper_seq) = confirmed.wrapper_seq {
            self.strategy
                .on_wrappers_confirmed(wrapper_seq, head.block_number);
        }
        self.world
            .telemetry
            .on_block(head.block_number, head.base_fee_wei, snap, from_fallback);
    }

    /// Invalidates speculative early receipt bookings whose originating proposal is no longer on
    /// the active branch and resets in-flight RPC receipt polls so stale pre-switch responses
    /// cannot mutate the new branch.
    fn invalidate_branch_scoped_in_flight(&mut self) {
        for tx in self.world.in_flight.values_mut() {
            if let Some(b) = tx.early_booking
                && !self
                    .world
                    .chain
                    .is_on_active_branch(b.block_number, [0u8; 32], b.proposal_id)
            {
                tx.early_booking = None;
            }
            tx.receipt_poll_in_flight = false;
        }
    }

    /// Unified active-branch transition helper ensuring epoch bump, branch-scoped receipt-booking
    /// invalidation, publication rollback, pre-receipt sender restoration, buffered-receipt replay,
    /// and authoritative account reconciliation execute atomically across direct reorgs,
    /// `ProposalRejected` rollbacks, and conflicting `BlockFinalized` switches.
    fn activate_branch_with_replay(
        &mut self,
        new_tip: &ProposalNode,
        reverted_senders: &[[u8; 20]],
        drained_accounts: Vec<SenderAccountSnapshot>,
        parent_override: Option<&BTreeMap<[u8; 20], SenderProposalOverlay>>,
        finalized_override: Option<&BTreeMap<[u8; 20], SenderProposalOverlay>>,
        cmds: &mut Vec<Command>,
    ) {
        cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
        self.invalidate_branch_scoped_in_flight();
        self.world
            .publications
            .on_rollback(&new_tip.pool, new_tip.highest_applied_price_seq);
        self.world.xstock_multipliers.on_block_applied();

        let buffered = self
            .world
            .chain
            .take_deferred_inclusions(&new_tip.key)
            .unwrap_or_default();
        let acct_updated_addrs: HashSet<[u8; 20]> =
            drained_accounts.iter().map(|a| a.address).collect();

        // Any sender with a buffered receipt awaiting replay (and no authoritative account
        // snapshot overriding its balance) must be restored to its pre-receipt parent baseline
        // first so replaying the receipt advances the nonce and deducts exact gas once.
        let mut restore_addrs: Vec<[u8; 20]> = reverted_senders.to_vec();
        let mut buffered_senders = HashSet::new();
        for inc in &buffered {
            if !acct_updated_addrs.contains(&inc.sender) {
                buffered_senders.insert(inc.sender);
                if !restore_addrs.contains(&inc.sender) {
                    restore_addrs.push(inc.sender);
                }
            }
        }

        if !restore_addrs.is_empty()
            && let Some(pool) = self.world.senders.as_mut()
        {
            let adjusted_map: Option<BTreeMap<[u8; 20], SenderProposalOverlay>> =
                if !buffered_senders.is_empty() {
                    let parent = parent_override
                        .or_else(|| self.world.chain.parent_senders(new_tip.key));
                    let mut m = (*new_tip.senders).clone();
                    for addr in &buffered_senders {
                        if let Some(ov) = parent.and_then(|p| p.get(addr)) {
                            m.insert(*addr, *ov);
                        } else {
                            m.remove(addr);
                        }
                    }
                    Some(m)
                } else {
                    None
                };
            let restore_map = adjusted_map.as_ref().unwrap_or(new_tip.senders.as_ref());
            let finalized_map = finalized_override.unwrap_or_else(|| self.world.chain.finalized_senders());
            let need_rpc = pool.restore_from_proposal_rollback(
                restore_map,
                finalized_map,
                &restore_addrs,
                new_tip.head.block_number,
            );
            if need_rpc > 0 {
                self.emit_sender_poll(new_tip.head.block_number, false, false, cmds);
            }
        }

        for inc in &buffered {
            self.reconcile_tx_inclusion_inner(inc, false, true, cmds);
        }

        for acct in drained_accounts {
            self.world
                .chain
                .record_account_snapshot_for_proposal(new_tip.head.proposal_id, acct.clone());
            if let Some(pool) = self.world.senders.as_mut() {
                pool.reconcile_rpc_snapshot(acct);
            }
        }
    }

    #[inline]
    fn invalidate_pending_resnap_primary_recovery(&mut self) {
        if let Some(req) = self.active_resnap.as_mut() {
            req.clears_fallback_on_accept = false;
        }
        if let Some(req) = self.queued_resnap.as_mut() {
            req.clears_fallback_on_accept = false;
        }
        if let Some(req) = self.retry_resnap.as_mut() {
            req.clears_fallback_on_accept = false;
        }
    }

    #[inline]
    fn clear_resnap_retry_state(&mut self) {
        self.retry_resnap = None;
        self.next_resnap_retry_at = None;
        self.resnap_failures = 0;
    }

    pub(super) fn request_resnapshot(&mut self, req: QueuedResnap, cmds: &mut Vec<Command>) {
        if self.resnap_in_flight {
            self.queued_resnap = Some(req);
            return;
        }
        if req.reason == REASON_TREE_UNSYNCED
            && self
                .next_resnap_retry_at
                .is_some_and(|retry_at| self.world.now < retry_at)
        {
            self.retry_resnap = Some(req);
            return;
        }
        self.resnap_in_flight = true;
        self.active_resnap = Some(req.clone());
        self.retry_resnap = None;
        self.next_resnap_retry_at = None;
        cmds.push(Command::Resnapshot {
            epoch: self.world.chain.chain_epoch(),
            target_head: req.target_head,
            from_fallback: req.from_fallback,
            refresh_senders: req.refresh_senders,
            allow_lower_height: req.allow_lower_height,
            reason: req.reason,
        });
    }

    fn flush_queued_resnap(&mut self, cmds: &mut Vec<Command>) {
        if !self.resnap_in_flight
            && let Some(next) = self.queued_resnap.take()
        {
            self.request_resnapshot(next, cmds);
        }
    }
}

/// Returns `true` when `snap` represents real onchain `PropAMM` state rather than Carlo's
/// synthetic empty placeholder (`DecodedPoolSnapshot::empty_placeholder`).
#[inline]
fn is_real_prop_amm_snapshot(snap: &DecodedPoolSnapshot) -> bool {
    !snap.tokens.is_empty() || snap.enabled || !snap.paused
}

fn diff_sender_overlays(
    prev: Option<&BTreeMap<[u8; 20], SenderProposalOverlay>>,
    next: &BTreeMap<[u8; 20], SenderProposalOverlay>,
) -> Vec<[u8; 20]> {
    let Some(prev) = prev else {
        return Vec::new();
    };
    let mut changed = Vec::new();
    for (addr, prev_ov) in prev {
        if next.get(addr) != Some(prev_ov) {
            changed.push(*addr);
        }
    }
    for addr in next.keys() {
        if !prev.contains_key(addr) {
            changed.push(*addr);
        }
    }
    changed
}
