//! Single-threaded deterministic [`EngineCore`]: the beating heart of Carlo.
//!
//! Owns [`WorldState`] and [`Strategy`] exclusively on one pinned OS thread with zero locks,
//! zero `RwLock`/`Mutex` contention, and zero `.await` calls. Every external input arrives as an
//! [`Event`], mutates [`WorldState`] atomically, invokes [`Strategy::on_event`], validates
//! emitted [`Action`]s against fail-closed safety gates, and returns concrete [`Command`]s for
//! parallel/async edge executors.

use crate::planning::{snapshot_offchain_shorts, token_symbol_for_addr, validate_shadow_mode_snapshot};
use crate::protocol::{
    Action, ActionBuf, CancelSelector, Command, Event, MakerPriceAction, RawTxAction, RiskAction,
    TakerAction, TxDispatch, WrapperAction,
};
use crate::strategy::Strategy;
use crate::tracker::{
    ConfirmedRiskMeta, LANE_PRICES, LANE_RISK, LANE_WRAPPERS, PendingLaneTx, PendingPriceTx,
};
use crate::world::{CachedPairDepth, InFlightTx, WorldState};
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainTxInclusion};
use carlo_core::config::ShadowMode;
use carlo_core::execution::{
    ActionRejectReason, SenderStatusMetric, SenderTier, TxKind, TxRouteIntent,
};
use carlo_core::proposal_tree::{
    BlockApplyOutcome, FinalizationOutcome, ProposalKey, ProposalNode, RejectionOutcome,
};
use carlo_core::sender_pool::{ExclusivePairLegReq, RpcErrorAction, SenderAcquireError};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::TakerPayment;
use carlo_core::wire::{
    encode_execute_taker_call, encode_execute_taker_with_prices_call, encode_single_bytes_call,
    encode_sync_multipliers_call, next_price_sequence, pack_prices_payload,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::{error, info, warn};

#[derive(Clone, Debug)]
struct QueuedResnap {
    target_head: Option<ChainBlockHead>,
    from_fallback: bool,
    refresh_senders: bool,
    allow_lower_height: bool,
    reason: &'static str,
}

/// Deterministic, single-threaded Carlo engine core.
pub struct EngineCore<S: Strategy> {
    pub world: WorldState,
    pub strategy: S,
    actions_buf: ActionBuf,
    next_dispatch_id: u64,
    /// Pending `SenderAssignment`s indexed by `dispatch_id` so broadcast errors can feed back into
    /// `SenderPool::on_rpc_send_error` / `cancel_assignment` accurately.
    active_assignments: HashMap<u64, carlo_core::sender_pool::SenderAssignment>,
    /// Pre-`BlockEnd` `TxnEnd` inclusions that arrived for an unseen or inactive `proposal_id`,
    /// replayed cleanly once that proposal becomes active (or discarded on rejection/finality).
    buffered_inclusions: BTreeMap<ProposalKey, Vec<ChainTxInclusion>>,
    resnap_in_flight: bool,
    active_resnap: Option<QueuedResnap>,
    queued_resnap: Option<QueuedResnap>,
    retry_resnap: Option<QueuedResnap>,
    next_resnap_retry_at: Option<Instant>,
    resnap_failures: u32,
    capital_in_flight: bool,
    refill_in_flight: bool,
    xstock_check_in_flight: bool,
    moose_depth_in_flight: bool,
    shadow_probe_in_flight: bool,
    last_xstock_check: Option<Instant>,
    last_capital_cycle: Option<Instant>,
    last_refill_cycle: Option<Instant>,
    last_shadow_probe: Option<Instant>,
    last_moose_depth_refresh: Option<Instant>,
    last_sender_metrics_emit: Option<Instant>,
    fatal_error: Option<String>,
}

impl<S: Strategy> EngineCore<S> {
    pub fn new(mut world: WorldState, strategy: S) -> Self {
        let mut next_dispatch_id = world.in_flight.max_dispatch_id().saturating_add(1).max(1);
        // Sanitize any pre-populated in-flight entries (e.g. injected directly onto WorldState
        // before construction): clear stale process-local receipt poll flags and reserve their
        // sender nonces so Core never re-issues an in-flight nonce.
        let pre_ids: Vec<u64> = world.in_flight.values().map(|t| t.dispatch_id).collect();
        for id in pre_ids {
            next_dispatch_id = next_dispatch_id.max(id.saturating_add(1));
            if let Some(tx) = world.in_flight.get_mut_by_id(id) {
                tx.receipt_poll_in_flight = false;
                tx.cancel = None;
                let (sender, nonce, tx_hash, target_block) =
                    (tx.sender, tx.nonce, tx.tx_hash, tx.target_block);
                if let Some(pool) = world.senders.as_mut() {
                    pool.reserve_restored_in_flight(sender, nonce, tx_hash, target_block, 0, 0);
                }
            }
        }
        Self {
            world,
            strategy,
            actions_buf: ActionBuf::with_capacity(8),
            next_dispatch_id,
            active_assignments: HashMap::new(),
            buffered_inclusions: BTreeMap::new(),
            resnap_in_flight: false,
            active_resnap: None,
            queued_resnap: None,
            retry_resnap: None,
            next_resnap_retry_at: None,
            resnap_failures: 0,
            capital_in_flight: false,
            refill_in_flight: false,
            xstock_check_in_flight: false,
            moose_depth_in_flight: false,
            shadow_probe_in_flight: false,
            last_xstock_check: None,
            last_capital_cycle: None,
            last_refill_cycle: None,
            last_shadow_probe: None,
            last_moose_depth_refresh: None,
            last_sender_metrics_emit: None,
            fatal_error: None,
        }
    }

    /// Fallible crash-recovery restoration for previously dispatched pending transactions.
    ///
    /// Validates `dispatch_id` (non-zero, strictly `< u64::MAX`, unique) and `tx_hash` (required
    /// and unique — only signed/broadcast transactions can be polled/reconciled after restart),
    /// advances Core's dispatch-ID allocator strictly past every restored ID, resets process-local
    /// `receipt_poll_in_flight` / `cancel` state, reserves each still-pending sender nonce and
    /// historical replacement fee floor in [`SenderPool`], and reconstructs pending Maker lane
    /// sequence tracking in [`PublicationTracker`].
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
                        self.world.publications.register_price_dispatch(PendingPriceTx {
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
        Ok(())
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
        self.on_canonical_head_accepted(&head, &snap, false);
        Ok(())
    }

    /// If a fail-closed safety invariant was violated (e.g. `shadowMode() == false` onchain while
    /// running `--shadow-mode onchain`), returns the fatal reason and refuses further trading.
    #[inline]
    pub fn fatal_error(&self) -> Option<&str> {
        self.fatal_error.as_deref()
    }

    /// Next monotonic wakeup deadline requested by either the active [`Strategy`] or Core timers.
    pub fn next_deadline(&self) -> Option<Instant> {
        let mut earliest = self.strategy.next_timer(&self.world);
        if let Some(retry_at) = self.next_resnap_retry_at {
            earliest = Some(earliest.map_or(retry_at, |e| e.min(retry_at)));
        }
        // If any tx is pending, wake before its RPC receipt fallback defer threshold.
        if !self.world.in_flight.is_empty() {
            let poll_wait = Duration::from_millis(250);
            let candidate = self.world.now + poll_wait;
            earliest = Some(earliest.map_or(candidate, |e| e.min(candidate)));
        }
        earliest
    }

    /// Returns whether the active strategy currently requests a quiet RPC window.
    #[inline]
    pub fn is_quiet_window(&self) -> bool {
        self.strategy.is_quiet_window(&self.world)
    }

    /// Advances the deterministic state machine by ONE [`Event`] at explicit clock `(now, now_unix_ns)`
    /// and returns all resulting side-effect [`Command`]s.
    pub fn step(&mut self, event: Event, now: Instant, now_unix_ns: u64) -> Vec<Command> {
        let mut cmds = Vec::new();
        self.step_into(event, now, now_unix_ns, &mut cmds);
        cmds
    }

    /// Allocation-free hot-path variant of [`Self::step`] appending emitted [`Command`]s into a
    /// caller-owned reusable `cmds` buffer.
    pub fn step_into(
        &mut self,
        event: Event,
        now: Instant,
        now_unix_ns: u64,
        cmds: &mut Vec<Command>,
    ) {
        cmds.clear();
        self.world.now = now;
        self.world.now_unix_ns = now_unix_ns;
        self.world.signals.set_clock_unix_ns(now_unix_ns);
        if self.fatal_error.is_some() {
            return;
        }

        // Phase 1: Apply event to single-owner WorldState (ProposalTree, signals, senders, receipts).
        let invoke_strategy = self.apply_event(&event, cmds);
        if self.fatal_error.is_some() {
            return;
        }

        // Phase 2: Invoke pure synchronous Strategy::on_event(&WorldState, &Event, &mut ActionBuf)
        // reusing `actions_buf`'s backing capacity across turns (zero per-step Vec allocation).
        if invoke_strategy {
            let mut actions = std::mem::take(&mut self.actions_buf);
            actions.drain();
            self.strategy.on_event(&self.world, &event, &mut actions);
            for action in actions.drain() {
                self.translate_action(action, cmds);
            }
            self.actions_buf = actions;
        }

        // Phase 3: Periodic background maintenance (respects Strategy::is_quiet_window).
        if matches!(
            event,
            Event::Chain {
                event: ChainEvent::Block { .. },
                ..
            } | Event::ResnapshotLoaded { .. }
                | Event::TimerTick
        ) {
            self.schedule_maintenance(cmds);
        }
    }

    // ── Phase 1: Event Application ────────────────────────────────────────────────────────────────

    fn apply_event(&mut self, event: &Event, cmds: &mut Vec<Command>) -> bool {
        match event {
            Event::Chain {
                event: chain_ev,
                from_fallback,
            } => self.apply_chain_event(chain_ev, *from_fallback, cmds),

            Event::ResnapshotLoaded {
                epoch,
                head,
                snap,
                from_fallback,
                refresh_senders,
                allow_lower_height,
            } => {
                self.resnap_in_flight = false;
                self.active_resnap = None;
                if *epoch != self.world.chain.chain_epoch() {
                    warn!(
                        resnap_epoch = epoch,
                        cur_epoch = self.world.chain.chain_epoch(),
                        block = head.block_number,
                        "discarding stale background resnapshot from superseded chain epoch"
                    );
                    self.flush_queued_resnap(cmds);
                    return false;
                }
                if let Err(err) = validate_shadow_mode_snapshot(
                    self.world.shadow_mode,
                    self.world.prop_amm,
                    snap,
                    &self.world.cfg.chain.rpc_urls,
                ) {
                    error!(error = %err, "fail-closed shadow mode violation on resnapshot");
                    self.fatal_error = Some(err.to_string());
                    return false;
                }
                let sender_overlays = self
                    .world
                    .senders
                    .as_ref()
                    .map(|p| p.overlay_snapshot());
                if let Err(reason) = self.world.chain.seed_canonical(
                    head.clone(),
                    Arc::clone(snap),
                    sender_overlays,
                    *allow_lower_height,
                ) {
                    warn!(reason, block = head.block_number, "rejected resnapshot seed");
                    self.flush_queued_resnap(cmds);
                    return false;
                }
                self.retry_resnap = None;
                self.next_resnap_retry_at = None;
                self.resnap_failures = 0;
                self.buffered_inclusions.clear();
                self.world.using_fallback_rpc = *from_fallback;
                self.on_canonical_head_accepted(head, snap, *from_fallback);
                if *refresh_senders {
                    self.emit_sender_poll(head.block_number, true, false, cmds);
                }
                self.flush_queued_resnap(cmds);
                true
            }

            Event::ResnapshotFailed { epoch, reason } => {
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
                        reason: "resnapshot_retry_after_failure",
                    }));
                    self.next_resnap_retry_at =
                        Some(self.world.now + Duration::from_millis(delay_ms));
                }
                false
            }

            Event::SignalsUpdated { .. } => true,

            Event::SignalDelta(delta) => self.world.signals.apply_delta(delta.clone(), self.world.now),

            Event::LeaderScheduleUpdated {
                entries,
                fetched_at,
            } => {
                self.world.leader.update(entries, *fetched_at);
                true
            }

            Event::TxBroadcast {
                dispatch_id,
                client_tag: _,
                sender,
                nonce,
                tx_hash,
                sent_at,
                returned_at: _,
                effective_fee_cap,
                effective_tip_cap,
            } => {
                let already_mined = self
                    .world
                    .in_flight
                    .get_by_id(*dispatch_id)
                    .is_some_and(|t| t.mined_nonce_recorded);
                if !already_mined
                    && let Some(assign) = self.active_assignments.get(dispatch_id).cloned()
                    && let Some(pool) = self.world.senders.as_mut()
                {
                    let target_block = self
                        .world
                        .in_flight
                        .get_by_id(*dispatch_id)
                        .map(|t| t.target_block)
                        .unwrap_or(0);
                    pool.mark_submitted(
                        &assign,
                        *tx_hash,
                        target_block,
                        *effective_fee_cap,
                        *effective_tip_cap,
                    );
                }
                self.world.publications.attach_tx_hash(*dispatch_id, *tx_hash);
                if let Some(meta) = self
                    .world
                    .in_flight
                    .attach_broadcast(*dispatch_id, *tx_hash, *sent_at)
                    .cloned()
                {
                    self.strategy.on_tx_broadcast(
                        *tx_hash,
                        meta.target_block,
                        *sent_at,
                        meta.is_fastlane,
                    );
                } else {
                    // Inclusion already arrived and reconciled by (sender, nonce) before TxBroadcast!
                    let _ = (sender, nonce);
                    self.active_assignments.remove(dispatch_id);
                }
                true
            }

            Event::TxBroadcastFailed {
                dispatch_id,
                client_tag: _,
                sender: _,
                nonce: _,
                aborted_by_epoch,
                error,
                fee_cap,
                tip_cap,
                tx_hash,
                sent_at,
                returned_at: _,
            } => {
                let assign = self.active_assignments.remove(dispatch_id);
                if let Some(assign) = assign
                    && let Some(pool) = self.world.senders.as_mut()
                {
                    // For exclusive same-nonce pairs, never cancel or release the shared EOA
                    // assignment while a sibling alternative is still live under the same
                    // `assignment_id` (both for epoch/claim aborts AND pre-send local rejections
                    // such as queue saturation or signing errors!).
                    let sibling_active = self
                        .active_assignments
                        .values()
                        .any(|a| a.assignment_id == assign.assignment_id);
                    if *aborted_by_epoch {
                        if !sibling_active {
                            pool.cancel_assignment(&assign);
                        }
                    } else if sibling_active && sent_at.is_none() {
                        // Local pre-send rejection on one leg while sibling still owns the EOA.
                    } else {
                        let action = pool.on_rpc_send_error(&assign, error, *fee_cap, *tip_cap);
                        match action {
                            RpcErrorAction::AlreadyKnown => {
                                let target_block = self
                                    .world
                                    .in_flight
                                    .get_by_id(*dispatch_id)
                                    .map(|t| t.target_block)
                                    .unwrap_or(0);
                                if let Some(h) = *tx_hash {
                                    let ts = sent_at.unwrap_or(self.world.now);
                                    pool.mark_submitted(
                                        &assign,
                                        h,
                                        target_block,
                                        *fee_cap,
                                        *tip_cap,
                                    );
                                    self.world.publications.attach_tx_hash(*dispatch_id, h);
                                    let _ = self
                                        .world
                                        .in_flight
                                        .attach_broadcast(*dispatch_id, h, ts);
                                }
                                self.active_assignments.insert(*dispatch_id, assign);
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

                let removed = self.world.in_flight.remove_by_id(*dispatch_id);
                self.world.publications.remove_dispatch(*dispatch_id);
                if let Some(meta) = removed
                    && !*aborted_by_epoch
                {
                    if let Some((pair_key, _)) = meta.taker_pair {
                        self.strategy
                            .on_taker_dispatch_error(pair_key, self.world.now);
                    }
                    if let Some(lane) = meta.publication_lane {
                        self.world.publications.record_failure(lane, self.world.now);
                    }
                }
                true
            }

            Event::RpcReceiptResolved {
                tx_hash,
                sender,
                nonce: _,
                inclusion,
                timed_out,
            } => {
                if let Some(inc) = inclusion {
                    self.reconcile_tx_inclusion(inc, true, cmds);
                } else if *timed_out {
                    // Match strictly by exact `tx_hash` so a stale timeout for hash A can NEVER
                    // remove a newer replacement tx with hash B on the same (sender, nonce)!
                    if let Some(meta) = self.world.in_flight.take_by_hash(*tx_hash) {
                        self.active_assignments.remove(&meta.dispatch_id);
                        self.world.publications.remove_dispatch(meta.dispatch_id);
                        if let Some((pair_key, _)) = meta.taker_pair {
                            self.strategy
                                .on_taker_confirmed(pair_key, false, self.world.now);
                        }
                        if let Some(head) = self.world.head() {
                            cmds.push(Command::PollSenders {
                                targets: vec![(*sender, None)],
                                block_number: head.block_number,
                            });
                        }
                    }
                } else if let Some(tx) = self.world.in_flight.get_mut_by_hash(*tx_hash) {
                    // Receipt not ready yet; clear in-flight poll flag so sweeper can retry later.
                    tx.receipt_poll_in_flight = false;
                }
                false
            }

            Event::SendersPolled { snapshots } => {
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
                }
                self.emit_sender_metrics();
                false
            }

            Event::RiskPayloadReady { .. } | Event::RiskBuildFailed { .. } => true,

            Event::StaleXStocksFound { .. } => {
                self.xstock_check_in_flight = false;
                true
            }

            Event::CapitalCycleDone {
                module,
                actions_executed,
                trigger_risk_republish,
                ok,
            } => {
                self.capital_in_flight = false;
                self.world
                    .telemetry
                    .on_capital_cycle(module, *actions_executed, *ok);
                if *trigger_risk_republish {
                    self.world.publications.pending_capital_risk_refresh = true;
                }
                true
            }

            Event::RefillCycleDone { .. } => {
                self.refill_in_flight = false;
                false
            }

            Event::MooseDepthUpdated {
                pair,
                lanes,
                est_tx_gas,
                est_execution_gas,
            } => {
                self.world.moose_depths.insert(
                    *pair,
                    CachedPairDepth {
                        lanes: lanes.clone(),
                        est_tx_gas: *est_tx_gas,
                        est_execution_gas: *est_execution_gas,
                        updated_at: self.world.now,
                    },
                );
                true
            }

            Event::MooseDepthRefreshDone => {
                self.moose_depth_in_flight = false;
                false
            }

            Event::ShadowProbesDone => {
                self.shadow_probe_in_flight = false;
                false
            }

            Event::MooseQuoteReady(resp) => {
                if resp.epoch == self.world.chain.chain_epoch()
                    && let Ok(q) = &resp.result
                    && let Some(refreshed) = &q.refreshed_lanes
                {
                    self.world.moose_depths.insert(
                        resp.pair_key,
                        CachedPairDepth {
                            lanes: refreshed.clone(),
                            est_tx_gas: q.est_tx_gas,
                            est_execution_gas: q.est_execution_gas,
                            updated_at: self.world.now,
                        },
                    );
                }
                true
            }

            Event::TimerTick | Event::Custom(_) => true,
            Event::Wake => false,
        }
    }

    fn apply_chain_event(
        &mut self,
        chain_ev: &ChainEvent,
        from_fallback: bool,
        cmds: &mut Vec<Command>,
    ) -> bool {
        match chain_ev {
            ChainEvent::BlockStart(_)
            | ChainEvent::BlockQc { .. }
            | ChainEvent::StorageUpdated { .. } => {
                // Early consensus proposal start, QC, and tracked storage writes wake Strategy
                // immediately without altering the completed pool snapshot in ProposalTree.
                true
            }

            ChainEvent::Block {
                head,
                logs,
                snapshot,
            } => {
                self.world.using_fallback_rpc = from_fallback;
                let snap_arc = snapshot.as_ref().map(|b| Arc::new((**b).clone()));
                if let Some(s) = &snap_arc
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
                // Partial heads-only feed (no pool events and no embedded snapshot): suspend
                // trading and fetch a pinned `getPoolData(0, 20)` snapshot for this head!
                if snap_arc.is_none() && !self.world.feed_caps.provides_pool_events {
                    let epoch = self.world.chain.mark_unsynced();
                    cmds.push(Command::BumpEpoch(epoch));
                    self.request_resnapshot(
                        QueuedResnap {
                            target_head: Some(head.clone()),
                            from_fallback,
                            refresh_senders: false,
                            allow_lower_height: false,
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
                match self
                    .world
                    .chain
                    .apply_block(self.world.prop_amm, head.clone(), logs, snap_arc)
                {
                    BlockApplyOutcome::Applied {
                        key,
                        reorg_detected,
                        head_changed,
                        drained_accounts,
                        ..
                    } => {
                        if reorg_detected {
                            if let Some(new_tip) = self.world.chain.active().cloned() {
                                let reverted = diff_sender_overlays(
                                    prev_active_senders.as_deref(),
                                    &new_tip.senders,
                                );
                                self.apply_branch_switch(&new_tip, &reverted, cmds);
                            } else {
                                cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
                            }
                            if !drained_accounts.is_empty()
                                && let Some(pool) = self.world.senders.as_mut()
                            {
                                for acct in drained_accounts {
                                    pool.reconcile_rpc_snapshot(acct);
                                }
                            }
                        } else if head_changed
                            && let Some(new_tip) = self.world.chain.active().cloned()
                            && let Some(pool) = self.world.senders.as_mut()
                        {
                            // Apply buffered pre-proposal full account snapshots directly (preserving
                            // exact balance, latest_nonce, and pending_nonce identically to post-block
                            // `AccountUpdated` events), and advance nonces for receipt-only overlays.
                            let mut acct_updated_addrs =
                                std::collections::HashSet::with_capacity(drained_accounts.len());
                            for acct in drained_accounts {
                                acct_updated_addrs.insert(acct.address);
                                pool.reconcile_rpc_snapshot(acct);
                            }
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
                        if self.world.chain.active_key() == Some(key)
                            && let Some(buffered) = self.buffered_inclusions.remove(&key)
                        {
                            for inc in &buffered {
                                self.reconcile_tx_inclusion(inc, false, cmds);
                            }
                        }
                        if let Some(snap) = self.world.pool().cloned() {
                            if let Err(err) = validate_shadow_mode_snapshot(
                                self.world.shadow_mode,
                                self.world.prop_amm,
                                &snap,
                                &self.world.cfg.chain.rpc_urls,
                            ) {
                                error!(error = %err, "fail-closed shadow mode turned off live");
                                self.fatal_error = Some(err.to_string());
                                return false;
                            }
                            self.on_canonical_head_accepted(head, &snap, from_fallback);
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
                        self.request_resnapshot(
                            QueuedResnap {
                                target_head: Some(head.clone()),
                                from_fallback,
                                refresh_senders: reorg_detected,
                                allow_lower_height: reorg_detected,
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
                self.strategy
                    .on_proposal_rejected(*block_number, *block_hash, *proposal_id);
                if let Some(pid) = proposal_id.filter(|id| *id != [0u8; 32]) {
                    self.buffered_inclusions.remove(&ProposalKey(pid));
                }
                if *block_hash != [0u8; 32] {
                    self.buffered_inclusions.remove(&ProposalKey(*block_hash));
                }
                match self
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
                        self.apply_branch_switch(&new_tip, &reverted_senders, cmds);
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
                                reason: "proposal_rejected_no_ancestor",
                            },
                            cmds,
                        );
                        false
                    }
                }
            }

            ChainEvent::BlockFinalized {
                block_number,
                block_hash,
                proposal_id,
            } => {
                match self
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
                        self.apply_branch_switch(&new_tip, &reverted_senders, cmds);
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
                                reason: "finalized_branch_conflict",
                            },
                            cmds,
                        );
                        false
                    }
                }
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
                let epoch = self.world.chain.mark_unsynced();
                cmds.push(Command::BumpEpoch(epoch));
                self.request_resnapshot(
                    QueuedResnap {
                        target_head: None,
                        from_fallback,
                        refresh_senders: true,
                        allow_lower_height: true,
                        reason: "feed_resync_required",
                    },
                    cmds,
                );
                false
            }

            ChainEvent::Disconnected { reason } => {
                warn!(reason = %reason, "chain feed disconnected; switching to fallback");
                self.world.using_fallback_rpc = true;
                false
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

    /// Unified active-branch transition helper ensuring epoch bump, publication rollback, and
    /// reverted-sender restoration ALWAYS execute atomically together across direct reorgs,
    /// `ProposalRejected` rollbacks, and conflicting `BlockFinalized` switches.
    fn apply_branch_switch(
        &mut self,
        new_tip: &ProposalNode,
        reverted_senders: &[[u8; 20]],
        cmds: &mut Vec<Command>,
    ) {
        cmds.push(Command::BumpEpoch(self.world.chain.chain_epoch()));
        self.world
            .publications
            .on_rollback(&new_tip.pool, new_tip.highest_applied_price_seq);
        if !reverted_senders.is_empty()
            && let Some(pool) = self.world.senders.as_mut()
        {
            let need_rpc = pool.restore_from_proposal_rollback(
                &new_tip.senders,
                self.world.chain.finalized_senders(),
                reverted_senders,
                new_tip.head.block_number,
            );
            if need_rpc > 0 {
                self.emit_sender_poll(new_tip.head.block_number, false, false, cmds);
            }
        }
    }

    fn reconcile_tx_inclusion(
        &mut self,
        inc: &ChainTxInclusion,
        from_rpc_receipt: bool,
        cmds: &mut Vec<Command>,
    ) {
        // Ignore late inclusions from already-rejected proposals, and isolate BOTH known inactive
        // siblings AND unseen future `proposal_id`s inside `ProposalTree` without mutating the
        // active parent or `SenderPool`!
        if !from_rpc_receipt
            && let Some(pid) = inc.proposal_id.filter(|id| *id != [0u8; 32])
        {
            let pkey = carlo_core::proposal_tree::ProposalKey(pid);
            if self.world.chain.is_rejected(pkey, [0u8; 32]) {
                return;
            }
            if self.world.chain.active_key() != Some(pkey) {
                let _ = self.world.chain.record_tx_inclusion(
                    inc.proposal_id,
                    inc.sender,
                    inc.nonce,
                    None,
                    None,
                );
                if self.buffered_inclusions.len() >= 64
                    && !self.buffered_inclusions.contains_key(&pkey)
                    && let Some(first_key) = self.buffered_inclusions.keys().next().copied()
                {
                    self.buffered_inclusions.remove(&first_key);
                }
                self.buffered_inclusions
                    .entry(pkey)
                    .or_default()
                    .push(inc.clone());
                return;
            }
        }

        let matched_id = if from_rpc_receipt {
            self.world
                .in_flight
                .get_mut_by_hash(inc.tx_hash)
                .map(|t| t.dispatch_id)
        } else {
            self.world
                .in_flight
                .find_id_by_hash_or_unhashed_sender_nonce(inc.tx_hash, inc.sender, inc.nonce)
        };
        let already_recorded_nonce = matched_id
            .and_then(|id| self.world.in_flight.get_by_id(id))
            .is_some_and(|t| t.mined_nonce_recorded);

        let mut balance_after = None;
        if !already_recorded_nonce {
            self.strategy.on_tx_included(inc, self.world.now);
            let gas_spent = u128::from(inc.gas_used).saturating_mul(inc.effective_gas_price);
            if let Some(pool) = self.world.senders.as_mut() {
                pool.mark_mined_for_proposal(
                    inc.sender,
                    inc.nonce,
                    gas_spent,
                    inc.block_number,
                    inc.proposal_id,
                );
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
            if entry.tx_hash.is_none() {
                let _ = self
                    .world
                    .in_flight
                    .attach_broadcast(id, inc.tx_hash, self.world.now);
                self.world.publications.attach_tx_hash(id, inc.tx_hash);
            }
            if let Some(e) = self.world.in_flight.get_mut_by_id(id) {
                if let Some(c) = e.cancel.as_ref() {
                    c.store(true, Ordering::Release);
                }
                e.mined_nonce_recorded = true;
                e.receipt_poll_in_flight = true;
            }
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
            cmds.push(Command::CheckReceipt {
                tx_hash: inc.tx_hash,
                sender: inc.sender,
                nonce: inc.nonce,
                timed_out: false,
            });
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
            return;
        };
        self.active_assignments.remove(&meta.dispatch_id);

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
                inc.gas_used,
                inc.effective_gas_price,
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
            self.strategy
                .on_taker_confirmed(pair_key, filled, self.world.now);
            self.world.telemetry.on_taker_outcome(
                &pair_label,
                filled,
                inc.gas_used,
                inc.effective_gas_price,
            );
        }
    }

    // ── Phase 2: Authoritative Action -> Command Translation ──────────────────────────────────────

    fn translate_action(&mut self, action: Action, cmds: &mut Vec<Command>) {
        match action {
            Action::PushPrices(act) => self.handle_push_prices(act, cmds),
            Action::PushRisk(act) => self.handle_push_risk(act, cmds),
            Action::PushWrappers(act) => self.handle_push_wrappers(act, cmds),
            Action::SyncXStocks {
                tokens,
                fee,
                gas_limit,
            } => self.handle_sync_xstocks(tokens, fee, gas_limit, cmds),
            Action::ExecuteTaker(act) => self.handle_taker_batch(vec![*act], cmds),
            Action::ExecuteTakerBatch(batch) => self.handle_taker_batch(batch, cmds),
            Action::RawTx(act) => self.handle_raw_tx(act, cmds),
            Action::SubmitExclusivePair { primary, fallback } => {
                self.handle_exclusive_pair(*primary, *fallback, cmds)
            }
            Action::CancelDispatch(id_or_tag) => self.handle_cancel_dispatch(id_or_tag),
            Action::RequestMooseQuote(req) => cmds.push(Command::FetchMooseQuote(req)),
            Action::RequestLendingRiskBuild {
                risk_sequence,
                shorts_rev,
                clears_capital_refresh,
            } => {
                if let (Some(head), Some(snap)) =
                    (self.world.head().cloned(), self.world.pool().cloned())
                {
                    let offchain_shorts = match snapshot_offchain_shorts(
                        &self.world.cfg,
                        &snap,
                        &self.world.signals,
                        self.world.now,
                    ) {
                        Ok(shorts) => shorts,
                        Err(err) => {
                            warn!(
                                error = %err,
                                "aborting async Lane 2 risk build: required offchain hedge position missing/stale"
                            );
                            let fail_ev = Event::RiskBuildFailed {
                                epoch: self.world.chain.chain_epoch(),
                                error: err.to_string(),
                            };
                            let mut ignored = ActionBuf::default();
                            self.strategy.on_event(&self.world, &fail_ev, &mut ignored);
                            return;
                        }
                    };
                    let prices = self.world.live_token_prices_usd(&snap);
                    self.world.publications.last_hedge_risk_attempt = Some(self.world.now);
                    cmds.push(Command::BuildRiskPayload {
                        epoch: self.world.chain.chain_epoch(),
                        head,
                        snap,
                        risk_sequence,
                        shorts_rev,
                        clears_capital_refresh,
                        token_prices_usd: prices,
                        offchain_shorts,
                    });
                }
            }
            Action::CustomEffect(payload) => cmds.push(Command::Custom(payload)),
        }
    }

    fn handle_push_prices(&mut self, act: MakerPriceAction, cmds: &mut Vec<Command>) {
        if !self.world.is_chain_ready() {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        if snap.paused {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::PoolPaused);
            return;
        }
        if act.valid_until_block < head.block_number {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ExpiredValidUntilBlock);
            return;
        }

        // ShadowMode::Local: virtual simulation only (zero signing keys, zero txs).
        if self.world.shadow_mode == ShadowMode::Local {
            let bid_wei = match act.route {
                TxRouteIntent::FastLaneBid { bid_wei, .. } => bid_wei,
                TxRouteIntent::DirectPga => 0,
            };
            let gas_cost_mon = ((act.gas_limit as f64)
                * ((head.base_fee_wei.saturating_add(act.priority_fee_wei)) as f64))
                / 1e18;
            let vs = &mut self.world.virtual_shadow;
            vs.price_sequence = next_price_sequence(vs.price_sequence);
            vs.posted_block = Some(head.block_number);
            vs.prices_usd = Some(act.plan.prices_usd.clone());
            vs.sides_mask = Some(act.plan.sides_mask);
            vs.sim_price_pushes = vs.sim_price_pushes.saturating_add(1);
            vs.sim_gas_mon_spent += gas_cost_mon;
            vs.sim_fastlane_bids_mon += (bid_wei as f64) / 1e18;
            self.world.telemetry.on_maker_price_push(
                act.lane_name,
                act.gas_limit,
                bid_wei,
                act.priority_fee_wei,
                act.plan.sides_mask,
                true,
            );
            info!(
                mode = "local",
                lane = act.lane_name,
                reason = %act.reason_label,
                seq = vs.price_sequence,
                total_sim_pushes = vs.sim_price_pushes,
                block = head.block_number,
                sides = format!("0x{:x}", act.plan.sides_mask),
                gas_limit = act.gas_limit,
                est_gas_mon = format!("{gas_cost_mon:.5}"),
                "[SHADOW-LOCAL] simulated Maker price push (no tx sent)"
            );
            return;
        }

        let Some(seq) = self.world.publications.next_price_sequence_for(&snap) else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::SequenceExhausted);
            return;
        };
        let Ok(packed) = pack_prices_payload(
            seq,
            true,
            act.plan.sides_mask,
            snap.registry_generation,
            act.valid_until_block.min(u64::from(u32::MAX)) as u32,
            &act.plan.packed_prices,
        ) else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::EncodingFailed);
            return;
        };
        let calldata = encode_single_bytes_call("pushPrices(bytes)", &packed);
        let value_wei = match act.route {
            TxRouteIntent::FastLaneBid {
                bid_wei,
                bid_funded_by_contract: false,
                ..
            } => bid_wei,
            _ => 0,
        };
        let Some(pool) = self.world.senders.as_mut() else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.max_fee_per_gas_wei,
            act.priority_fee_wei,
            value_wei,
            act.max_effective_tip_cap,
            act.sender_tier,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.strategy
                    .on_action_rejected(act.client_tag, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let cancel = Arc::new(AtomicBool::new(false));
        let is_fastlane = matches!(act.route, TxRouteIntent::FastLaneBid { .. });
        let bid_wei = match act.route {
            TxRouteIntent::FastLaneBid { bid_wei, .. } => bid_wei,
            TxRouteIntent::DirectPga => 0,
        };

        self.world.publications.register_price_dispatch(PendingPriceTx {
            dispatch_id,
            tx_hash: None,
            sender: assignment.address,
            nonce: assignment.nonce,
            sequence: seq,
            registry_generation: snap.registry_generation,
            valid_until_block: act.valid_until_block,
            submitted_block: head.block_number,
            sides_mask: act.plan.sides_mask,
            prices_usd: act.plan.prices_usd,
        });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: act.client_tag,
            kind: TxKind::MakerPrices,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: act.target_block,
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(seq),
            publication_lane_seq: None,
            publication_registry_generation: Some(snap.registry_generation),
            publication_valid_until_block: Some(act.valid_until_block),
            publication_sides_mask: Some(act.plan.sides_mask),
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            mined_nonce_recorded: false,
            cancel: Some(Arc::clone(&cancel)),
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        self.world.telemetry.on_maker_price_push(
            act.lane_name,
            act.gas_limit,
            bid_wei,
            assignment.effective_tip_cap,
            act.plan.sides_mask,
            false,
        );
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: act.client_tag,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerPrices,
            label: format!("maker-prices-{}", act.lane_name),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit: act.gas_limit,
            route: act.route,
            access_list: act.access_list,
            head_block: head.block_number,
            target_block: act.target_block,
            send_at: act.send_at,
            cancel: Some(cancel),
            exclusive_claim: None,
        })));
    }

    fn handle_push_risk(&mut self, act: RiskAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode == ShadowMode::Local || !self.world.is_chain_ready() {
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            return;
        };
        if snap.paused || snap.registry_generation != act.registry_generation {
            return;
        }
        let Some(pool) = self.world.senders.as_mut() else {
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.fee.max_fee_per_gas_wei,
            act.fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.strategy.on_action_rejected(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_single_bytes_call("pushRiskParams(bytes)", &act.payload);
        let risk_meta = ConfirmedRiskMeta {
            shorts_rev: act.shorts_rev,
            clears_capital_refresh: act.clears_capital_refresh,
        };
        self.world.publications.last_hedge_risk_attempt = Some(self.world.now);
        self.world.publications.pending_risk = Some(PendingLaneTx {
            dispatch_id,
            tx_hash: None,
            sender: assignment.address,
            nonce: assignment.nonce,
            sequence: act.risk_sequence,
            registry_generation: act.registry_generation,
            submitted_at: self.world.now,
            risk_meta: Some(risk_meta),
        });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::MakerRisk,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
            publication_lane: Some(LANE_RISK),
            publication_seq: None,
            publication_lane_seq: Some(act.risk_sequence),
            publication_registry_generation: Some(act.registry_generation),
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: Some(risk_meta),
            taker_pair: None,
            receipt_poll_in_flight: false,
            mined_nonce_recorded: false,
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerRisk,
            label: "maker-risk".to_owned(),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit: act.gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }

    fn handle_push_wrappers(&mut self, act: WrapperAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode == ShadowMode::Local || !self.world.is_chain_ready() {
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            return;
        };
        if snap.paused || snap.registry_generation != act.registry_generation {
            return;
        }
        let Some(pool) = self.world.senders.as_mut() else {
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.fee.max_fee_per_gas_wei,
            act.fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.strategy.on_action_rejected(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_single_bytes_call("pushWrapperParams(bytes)", &act.payload);
        self.world.publications.pending_wrapper = Some(PendingLaneTx {
            dispatch_id,
            tx_hash: None,
            sender: assignment.address,
            nonce: assignment.nonce,
            sequence: act.wrapper_sequence,
            registry_generation: act.registry_generation,
            submitted_at: self.world.now,
            risk_meta: None,
        });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::MakerWrappers,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
            publication_lane: Some(LANE_WRAPPERS),
            publication_seq: None,
            publication_lane_seq: Some(act.wrapper_sequence),
            publication_registry_generation: Some(act.registry_generation),
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            mined_nonce_recorded: false,
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerWrappers,
            label: "maker-wrappers".to_owned(),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit: act.gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }

    fn handle_sync_xstocks(
        &mut self,
        tokens: Vec<[u8; 20]>,
        fee: carlo_core::execution::TxFeeQuote,
        gas_limit: u64,
        cmds: &mut Vec<Command>,
    ) {
        if tokens.is_empty()
            || self.world.shadow_mode == ShadowMode::Local
            || !self.world.is_chain_ready()
        {
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            return;
        };
        let Some(pool) = self.world.senders.as_mut() else {
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            gas_limit,
            fee.max_fee_per_gas_wei,
            fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.strategy.on_action_rejected(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_sync_multipliers_call(&tokens);
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::XStockMultiplierSync,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
            publication_lane: None,
            publication_seq: None,
            publication_lane_seq: None,
            publication_registry_generation: None,
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            mined_nonce_recorded: false,
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::XStockMultiplierSync,
            label: "sync-xstocks".to_owned(),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }

    fn handle_taker_batch(&mut self, batch: Vec<TakerAction>, cmds: &mut Vec<Command>) {
        if batch.is_empty() {
            return;
        }
        if !self.world.is_chain_ready() {
            for act in batch {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            }
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            for act in batch {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            }
            return;
        };
        if snap.paused {
            for act in batch {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::PoolPaused);
            }
            return;
        }

        let mut dispatches = Vec::with_capacity(batch.len());

        for act in batch {
            // Unbypassable authorization gate.
            if !act.decision.should_fire
                || act.outer_gas_limit == 0
                || act.tokens_touched.is_empty()
                || act.taker_calldata.is_empty()
            {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::InvalidAction);
                continue;
            }
            if act.valid_until_block < head.block_number {
                self.strategy.on_action_rejected(
                    act.client_tag,
                    ActionRejectReason::ExpiredValidUntilBlock,
                );
                continue;
            }
            let route_label = match act.decision.payment {
                TakerPayment::FastLane { .. } => "fastlane",
                TakerPayment::DirectPga { .. } => "pga",
            };
            let bid_or_tip_mon = match act.decision.payment {
                TakerPayment::FastLane { bid_wei } => (bid_wei as f64) / 1e18,
                TakerPayment::DirectPga { priority_fee_wei } => {
                    (u128::from(act.outer_gas_limit).saturating_mul(priority_fee_wei) as f64)
                        / 1e18
                }
            };

            // Shadow modes: record & log simulated fill, NEVER broadcast!
            if self.world.shadow_mode != ShadowMode::Off {
                self.strategy
                    .on_taker_dispatched(act.pair_key, self.world.now);
                if self.world.shadow_mode == ShadowMode::Local {
                    self.world.virtual_shadow.sim_taker_fills += 1;
                    self.world.virtual_shadow.sim_taker_net_surplus_usd +=
                        act.decision.net_surplus_usd;
                }
                self.world.telemetry.on_taker_attempt(
                    &act.pair_label,
                    route_label,
                    act.expected_surplus_usd,
                    act.decision.net_surplus_usd,
                    bid_or_tip_mon,
                    true,
                );
                info!(
                    mode = %self.world.shadow_mode,
                    pair = %act.pair_label,
                    route = route_label,
                    expected_surplus_usd = format!("{:.4}", act.expected_surplus_usd),
                    net_surplus_usd = format!("{:.4}", act.decision.net_surplus_usd),
                    "[SHADOW] simulated Taker swap (no tx broadcast)"
                );
                continue;
            }

            if snap.taker_contract == [0u8; 20] {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::NoTakerContract);
                continue;
            }

            // Optional atomic `executeTakerWithPrices` bundling (never downgrade if required!).
            let (calldata, bundled_seq, bundled_plan) =
                if let Some(plan) = act.bundled_price_plan.clone() {
                    match self.world.publications.next_price_sequence_for(&snap) {
                        Some(seq) => {
                            let Ok(packed) = pack_prices_payload(
                                seq,
                                true,
                                plan.sides_mask,
                                snap.registry_generation,
                                act.valid_until_block.min(u64::from(u32::MAX)) as u32,
                                &plan.packed_prices,
                            ) else {
                                self.strategy.on_action_rejected(
                                    act.client_tag,
                                    ActionRejectReason::EncodingFailed,
                                );
                                continue;
                            };
                            (
                                encode_execute_taker_with_prices_call(
                                    &act.tokens_touched,
                                    &act.taker_calldata,
                                    &packed,
                                    act.taker_gas_limit,
                                ),
                                Some(seq),
                                Some(plan),
                            )
                        }
                        None => {
                            if act.requires_bundled_prices {
                                self.strategy.on_action_rejected(
                                    act.client_tag,
                                    ActionRejectReason::SequenceExhausted,
                                );
                                continue;
                            }
                            (
                                encode_execute_taker_call(&act.tokens_touched, &act.taker_calldata),
                                None,
                                None,
                            )
                        }
                    }
                } else {
                    if act.requires_bundled_prices {
                        self.strategy.on_action_rejected(
                            act.client_tag,
                            ActionRejectReason::BundledPricesRequired,
                        );
                        continue;
                    }
                    (
                        encode_execute_taker_call(&act.tokens_touched, &act.taker_calldata),
                        None,
                        None,
                    )
                };

            let (tx_route, tip_wei, value_wei) = match act.decision.payment {
                TakerPayment::FastLane { bid_wei } => (
                    TxRouteIntent::fastlane_bid(
                        snap.fastlane_auction,
                        bid_wei,
                        act.target_block,
                        act.bid_funded_by_contract,
                    ),
                    act.min_pga_tip_wei,
                    if act.bid_funded_by_contract {
                        0
                    } else {
                        bid_wei
                    },
                ),
                TakerPayment::DirectPga { priority_fee_wei } => {
                    (TxRouteIntent::DirectPga, priority_fee_wei, 0)
                }
            };
            let fee_cap = carlo_core::execution::compute_fee_cap(
                head.base_fee_wei,
                self.world.cfg.gas.base_fee_headroom_blocks,
                tip_wei,
            );
            let Some(pool) = self.world.senders.as_mut() else {
                self.strategy
                    .on_action_rejected(act.client_tag, ActionRejectReason::SenderUnavailable);
                continue;
            };
            let assignment = match pool.acquire_for_tx_tiered_typed(
                act.outer_gas_limit,
                fee_cap,
                tip_wei,
                value_wei,
                Some(act.decision.max_allowed_tip_wei),
                act.sender_tier,
            ) {
                Ok(a) => a,
                Err(err) => {
                    self.strategy
                        .on_action_rejected(act.client_tag, map_sender_err(err));
                    continue;
                }
            };

            let dispatch_id = self.alloc_dispatch_id();
            let cancel = Arc::new(AtomicBool::new(false));
            let is_fastlane = matches!(tx_route, TxRouteIntent::FastLaneBid { .. });

            let bundled_sides_mask = bundled_plan.as_ref().map(|p| p.sides_mask);
            if let (Some(seq), Some(plan)) = (bundled_seq, bundled_plan) {
                self.world.publications.register_price_dispatch(PendingPriceTx {
                    dispatch_id,
                    tx_hash: None,
                    sender: assignment.address,
                    nonce: assignment.nonce,
                    sequence: seq,
                    registry_generation: snap.registry_generation,
                    valid_until_block: act.valid_until_block,
                    submitted_block: head.block_number,
                    sides_mask: plan.sides_mask,
                    prices_usd: plan.prices_usd,
                });
            }

            self.world.in_flight.insert(InFlightTx {
                dispatch_id,
                client_tag: act.client_tag,
                kind: TxKind::TakerSwap,
                sender: assignment.address,
                nonce: assignment.nonce,
                tx_hash: None,
                created_at: self.world.now,
                broadcast_at: None,
                target_block: act.target_block,
                effective_fee_cap: assignment.effective_fee_cap,
                effective_tip_cap: assignment.effective_tip_cap,
                is_fastlane,
                publication_lane: bundled_seq.map(|_| LANE_PRICES),
                publication_seq: bundled_seq,
                publication_lane_seq: None,
                publication_registry_generation: bundled_seq.map(|_| snap.registry_generation),
                publication_valid_until_block: bundled_seq.map(|_| act.valid_until_block),
                publication_sides_mask: bundled_sides_mask,
                risk_meta: None,
                taker_pair: Some((act.pair_key, act.pair_label.clone())),
                receipt_poll_in_flight: false,
                mined_nonce_recorded: false,
                cancel: Some(Arc::clone(&cancel)),
            });
            self.active_assignments
                .insert(dispatch_id, assignment.clone());
            self.strategy
                .on_taker_dispatched(act.pair_key, self.world.now);
            self.world.telemetry.on_taker_attempt(
                &act.pair_label,
                route_label,
                act.expected_surplus_usd,
                act.decision.net_surplus_usd,
                bid_or_tip_mon,
                false,
            );
            dispatches.push(TxDispatch {
                dispatch_id,
                client_tag: act.client_tag,
                epoch: self.world.chain.chain_epoch(),
                kind: TxKind::TakerSwap,
                label: format!("taker-{}", act.pair_label),
                assignment,
                chain_id: self.world.cfg.chain.chain_id,
                to: self.world.prop_amm,
                calldata,
                value_wei: 0,
                gas_limit: act.outer_gas_limit,
                route: tx_route,
                access_list: act.access_list,
                head_block: head.block_number,
                target_block: act.target_block,
                send_at: act.send_at,
                cancel: Some(cancel),
                exclusive_claim: None,
            });
        }

        if dispatches.len() == 1 {
            cmds.push(Command::SubmitTx(Box::new(
                dispatches.into_iter().next().unwrap(),
            )));
        } else if !dispatches.is_empty() {
            cmds.push(Command::SubmitBatch(dispatches));
        }
    }

    fn handle_raw_tx(&mut self, act: RawTxAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode != ShadowMode::Off {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ShadowModeBlocked);
            return;
        }
        if !self.world.is_chain_ready() {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        let value_needed = raw_tx_value_needed(&act);
        let Some(pool) = self.world.senders.as_mut() else {
            self.strategy
                .on_action_rejected(act.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.max_fee_per_gas_wei,
            act.priority_fee_wei,
            value_needed,
            act.max_effective_tip_cap,
            act.sender_tier,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.strategy
                    .on_action_rejected(act.client_tag, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let cancel = act
            .cancel
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let is_fastlane = matches!(act.route, TxRouteIntent::FastLaneBid { .. });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: act.client_tag,
            kind: TxKind::Custom,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: act.target_block,
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane,
            publication_lane: None,
            publication_seq: None,
            publication_lane_seq: None,
            publication_registry_generation: None,
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            mined_nonce_recorded: false,
            cancel: Some(Arc::clone(&cancel)),
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: act.client_tag,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::Custom,
            label: act.label.to_owned(),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: act.to,
            calldata: act.calldata,
            value_wei: act.value_wei,
            gas_limit: act.gas_limit,
            route: act.route,
            access_list: act.access_list,
            head_block: head.block_number,
            target_block: act.target_block,
            send_at: act.send_at,
            cancel: Some(cancel),
            exclusive_claim: None,
        })));
    }

    fn handle_exclusive_pair(
        &mut self,
        primary: RawTxAction,
        fallback: RawTxAction,
        cmds: &mut Vec<Command>,
    ) {
        if self.world.shadow_mode != ShadowMode::Off {
            self.strategy
                .on_action_rejected(primary.client_tag, ActionRejectReason::ShadowModeBlocked);
            self.strategy
                .on_action_rejected(fallback.client_tag, ActionRejectReason::ShadowModeBlocked);
            return;
        }
        if !self.world.is_chain_ready() {
            self.strategy
                .on_action_rejected(primary.client_tag, ActionRejectReason::ChainNotReady);
            self.strategy
                .on_action_rejected(fallback.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            self.strategy
                .on_action_rejected(primary.client_tag, ActionRejectReason::ChainNotReady);
            self.strategy
                .on_action_rejected(fallback.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        let Some(pool) = self.world.senders.as_mut() else {
            self.strategy
                .on_action_rejected(primary.client_tag, ActionRejectReason::SenderUnavailable);
            self.strategy
                .on_action_rejected(fallback.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let req_primary = ExclusivePairLegReq {
            gas_limit: primary.gas_limit,
            desired_fee_cap: primary.max_fee_per_gas_wei,
            desired_tip_cap: primary.priority_fee_wei,
            value_wei: raw_tx_value_needed(&primary),
            max_effective_tip_cap: primary.max_effective_tip_cap,
            tier: primary.sender_tier,
        };
        let req_fallback = ExclusivePairLegReq {
            gas_limit: fallback.gas_limit,
            desired_fee_cap: fallback.max_fee_per_gas_wei,
            desired_tip_cap: fallback.priority_fee_wei,
            value_wei: raw_tx_value_needed(&fallback),
            max_effective_tip_cap: fallback.max_effective_tip_cap,
            tier: fallback.sender_tier,
        };
        let (assign_primary, assign_fallback) =
            match pool.acquire_exclusive_pair_typed(req_primary, req_fallback) {
                Ok(pair) => pair,
                Err(err) => {
                    let reason = map_sender_err(err);
                    self.strategy.on_action_rejected(primary.client_tag, reason);
                    self.strategy
                        .on_action_rejected(fallback.client_tag, reason);
                    return;
                }
            };

        let shared_claim = Arc::new(AtomicBool::new(false));
        let epoch = self.world.chain.chain_epoch();
        let chain_id = self.world.cfg.chain.chain_id;
        let mut batch = Vec::with_capacity(2);
        for (leg, leg_assign) in [(primary, assign_primary), (fallback, assign_fallback)] {
            let dispatch_id = self.alloc_dispatch_id();
            let cancel = leg
                .cancel
                .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
            let is_fastlane = matches!(leg.route, TxRouteIntent::FastLaneBid { .. });
            self.world.in_flight.insert(InFlightTx {
                dispatch_id,
                client_tag: leg.client_tag,
                kind: TxKind::Custom,
                sender: leg_assign.address,
                nonce: leg_assign.nonce,
                tx_hash: None,
                created_at: self.world.now,
                broadcast_at: None,
                target_block: leg.target_block,
                effective_fee_cap: leg_assign.effective_fee_cap,
                effective_tip_cap: leg_assign.effective_tip_cap,
                is_fastlane,
                publication_lane: None,
                publication_seq: None,
                publication_lane_seq: None,
                publication_registry_generation: None,
                publication_valid_until_block: None,
                publication_sides_mask: None,
                risk_meta: None,
                taker_pair: None,
                receipt_poll_in_flight: false,
                mined_nonce_recorded: false,
                cancel: Some(Arc::clone(&cancel)),
            });
            self.active_assignments
                .insert(dispatch_id, leg_assign.clone());
            batch.push(TxDispatch {
                dispatch_id,
                client_tag: leg.client_tag,
                epoch,
                kind: TxKind::Custom,
                label: leg.label.to_owned(),
                assignment: leg_assign,
                chain_id,
                to: leg.to,
                calldata: leg.calldata,
                value_wei: leg.value_wei,
                gas_limit: leg.gas_limit,
                route: leg.route,
                access_list: leg.access_list,
                head_block: head.block_number,
                target_block: leg.target_block,
                send_at: leg.send_at,
                cancel: Some(cancel),
                exclusive_claim: Some(Arc::clone(&shared_claim)),
            });
        }
        cmds.push(Command::SubmitBatch(batch));
    }

    fn handle_cancel_dispatch(&mut self, selector: CancelSelector) {
        match selector {
            CancelSelector::ByDispatchId(id) => {
                if id == 0 {
                    return;
                }
                if let Some(tx) = self.world.in_flight.get_by_id(id)
                    && let Some(flag) = tx.cancel.as_ref()
                {
                    flag.store(true, Ordering::Release);
                }
            }
            CancelSelector::ByClientTag(tag) => {
                if tag == 0 {
                    return;
                }
                for tx in self.world.in_flight.values() {
                    if tx.client_tag == tag
                        && let Some(flag) = tx.cancel.as_ref()
                    {
                        flag.store(true, Ordering::Release);
                    }
                }
            }
        }
    }

    // ── Phase 3: Periodic Maintenance & Helpers ───────────────────────────────────────────────────

    fn schedule_maintenance(&mut self, cmds: &mut Vec<Command>) {
        // 0. Retry pending recovery resnapshot even while unsynced (never stall recovery!).
        if !self.world.is_chain_ready()
            && !self.resnap_in_flight
            && self
                .next_resnap_retry_at
                .is_none_or(|retry_at| self.world.now >= retry_at)
            && let Some(req) = self.retry_resnap.take().or_else(|| self.queued_resnap.take())
        {
            self.next_resnap_retry_at = None;
            self.request_resnapshot(req, cmds);
        }

        // 1. Overdue receipt fallback sweeper (runs even during quiet windows so stuck txs clear).
        let defer = if self.world.feed_caps.provides_tx_receipts && !self.world.using_fallback_rpc {
            Duration::from_millis(self.world.cfg.runtime.receipt_rpc_defer_ms)
        } else {
            Duration::from_millis(250)
        };
        let timeout = Duration::from_secs(self.world.cfg.runtime.receipt_timeout_secs);
        let now = self.world.now;
        for tx in self.world.in_flight.values_mut() {
            if tx.receipt_poll_in_flight {
                continue;
            }
            let Some(tx_hash) = tx.tx_hash else { continue };
            let age = now.saturating_duration_since(tx.broadcast_at.unwrap_or(tx.created_at));
            if age >= defer {
                tx.receipt_poll_in_flight = true;
                cmds.push(Command::CheckReceipt {
                    tx_hash,
                    sender: tx.sender,
                    nonce: tx.nonce,
                    timed_out: age >= timeout,
                });
            }
        }

        if !self.world.is_chain_ready() || self.strategy.is_quiet_window(&self.world) {
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            return;
        };

        // 2. Sender RPC polling — ZERO steady-state idle sender RPC when feed provides account updates!
        let poll_idle =
            !self.world.feed_caps.provides_account_updates || self.world.using_fallback_rpc;
        self.emit_sender_poll(head.block_number, false, poll_idle, cmds);

        // 3. Periodic sender telemetry gauge refresh.
        if self
            .last_sender_metrics_emit
            .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(5))
        {
            self.last_sender_metrics_emit = Some(now);
            self.emit_sender_metrics();
        }

        // 4. Moose liquidity-depth refresh.
        if self.world.cfg.taker.enabled
            && !self.world.cfg.taker.pairs.is_empty()
            && !self.moose_depth_in_flight
        {
            let depth_interval =
                Duration::from_secs(self.world.cfg.taker.depth_refresh_secs.max(2));
            if self
                .last_moose_depth_refresh
                .is_none_or(|t| now.saturating_duration_since(t) >= depth_interval)
            {
                self.last_moose_depth_refresh = Some(now);
                self.moose_depth_in_flight = true;
                cmds.push(Command::RefreshMooseDepths {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                });
            }
        }

        // 5. Rebasing xStock multiplier check (non-local shadow).
        if self.world.shadow_mode != ShadowMode::Local
            && !self.xstock_check_in_flight
            && snap.tokens.iter().any(|t| t.is_rebasing)
        {
            let xstock_interval =
                Duration::from_secs(self.world.cfg.risk.xstock_sync_interval_secs.max(5));
            if self
                .last_xstock_check
                .is_none_or(|t| now.saturating_duration_since(t) >= xstock_interval)
            {
                self.last_xstock_check = Some(now);
                self.xstock_check_in_flight = true;
                cmds.push(Command::CheckStaleXStocks {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                });
            }
        }

        // 6. Capital management (live mode only!).
        if self.world.shadow_mode == ShadowMode::Off
            && self.world.cfg.lending.enabled
            && !self.capital_in_flight
        {
            let cap_interval = Duration::from_secs(self.world.cfg.lending.check_interval_secs.max(5));
            if self
                .last_capital_cycle
                .is_none_or(|t| now.saturating_duration_since(t) >= cap_interval)
            {
                self.last_capital_cycle = Some(now);
                self.capital_in_flight = true;
                let prices = self.world.live_token_prices_usd(&snap);
                cmds.push(Command::RunCapitalCycle {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                    token_prices_usd: prices,
                    protective_only: snap.paused || snap.shadow_mode,
                });
            }
        }

        // 7. Durable `gasRefiller` EOA refill cycle (non-local shadow).
        if self.world.shadow_mode != ShadowMode::Local
            && self.world.cfg.senders.refill.enabled
            && !self.refill_in_flight
        {
            let refill_interval =
                Duration::from_secs(self.world.cfg.senders.refill.check_interval_secs.max(5));
            if self
                .last_refill_cycle
                .is_none_or(|t| now.saturating_duration_since(t) >= refill_interval)
            {
                self.last_refill_cycle = Some(now);
                self.refill_in_flight = true;
                let updater_balances = self
                    .world
                    .senders
                    .as_ref()
                    .map(|p| {
                        p.statuses()
                            .into_iter()
                            .map(|s| (s.address, s.balance_wei))
                            .collect()
                    })
                    .unwrap_or_default();
                cmds.push(Command::RunRefillCycle {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                    updater_balances,
                });
            }
        }

        // 8. Dual shadow-mode swap probes.
        if self.world.shadow_mode != ShadowMode::Off {
            let probe_interval =
                Duration::from_secs(self.world.cfg.shadow.probe_interval_secs.max(1));
            if self
                .last_shadow_probe
                .is_none_or(|t| now.saturating_duration_since(t) >= probe_interval)
            {
                self.last_shadow_probe = Some(now);
                if self.world.shadow_mode == ShadowMode::Local {
                    self.log_local_shadow_probe(&snap);
                } else if !self.shadow_probe_in_flight {
                    self.shadow_probe_in_flight = true;
                    cmds.push(Command::RunShadowProbes { head, snap });
                }
            }
        }
    }

    fn log_local_shadow_probe(&self, snap: &carlo_core::snapshot::DecodedPoolSnapshot) {
        let Some(prices) = self.world.virtual_shadow.prices_usd.as_ref() else {
            return;
        };
        if snap.token_count < 2 || prices.len() < 2 {
            return;
        }
        let max_pairs = self.world.cfg.runtime.shadow_max_probe_pairs.max(1);
        let probe_usd = self.world.cfg.shadow.probe_usd;
        for j in (1..snap.token_count).take(max_pairs) {
            let sym_a = token_symbol_for_addr(&self.world.cfg, snap.tokens[0].address);
            let sym_b = token_symbol_for_addr(&self.world.cfg, snap.tokens[j].address);
            let spread_bps = (f64::from(snap.tokens[0].bid_spread_units)
                + f64::from(snap.tokens[j].ask_spread_units))
                / 100.0;
            let pair_label = format!("{sym_a}->{sym_b}");
            self.world
                .telemetry
                .on_shadow_swap_probe(&pair_label, probe_usd, spread_bps, true);
            info!(
                mode = "local",
                pair = %pair_label,
                probe_usd,
                eff_spread_bps = format!("{spread_bps:.2}"),
                "[SHADOW-LOCAL] simulated Maker quote"
            );
        }
    }

    fn request_resnapshot(&mut self, req: QueuedResnap, cmds: &mut Vec<Command>) {
        if self.resnap_in_flight {
            self.queued_resnap = Some(req);
            return;
        }
        if req.reason == "chain_unsynced_awaiting_resnapshot"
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

    fn emit_sender_poll(
        &self,
        block_number: u64,
        include_all: bool,
        poll_idle: bool,
        cmds: &mut Vec<Command>,
    ) {
        let Some(pool) = self.world.senders.as_ref() else {
            return;
        };
        if !pool.has_poll_targets(block_number, include_all, poll_idle) {
            return;
        }
        let targets: Vec<([u8; 20], Option<u64>)> = pool
            .poll_targets_with_options(block_number, include_all, poll_idle)
            .into_iter()
            .map(|(addr, id)| (addr, Some(id)))
            .collect();
        if !targets.is_empty() {
            cmds.push(Command::PollSenders {
                targets,
                block_number,
            });
        }
    }

    fn emit_sender_metrics(&self) {
        let Some(pool) = self.world.senders.as_ref() else {
            return;
        };
        let metrics: Vec<SenderStatusMetric> = pool
            .statuses()
            .into_iter()
            .map(|s| SenderStatusMetric {
                address: s.address,
                balance_wei: s.balance_wei,
                in_use: s.in_use,
                needs_resync: s.needs_resync,
                nonce: s.nonce,
            })
            .collect();
        self.world.telemetry.on_sender_balances(&metrics);
    }

    #[inline]
    fn alloc_dispatch_id(&mut self) -> u64 {
        let mut id = self.next_dispatch_id.max(1);
        while self.world.in_flight.get_by_id(id).is_some() {
            id = id.wrapping_add(1).max(1);
        }
        self.next_dispatch_id = id.wrapping_add(1).max(1);
        id
    }
}

fn diff_sender_overlays(
    prev: Option<&std::collections::BTreeMap<[u8; 20], carlo_core::proposal_tree::SenderProposalOverlay>>,
    next: &std::collections::BTreeMap<[u8; 20], carlo_core::proposal_tree::SenderProposalOverlay>,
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

#[inline]
fn raw_tx_value_needed(act: &RawTxAction) -> u128 {
    match act.route {
        TxRouteIntent::FastLaneBid {
            bid_wei,
            bid_funded_by_contract: false,
            ..
        } => act.value_wei.saturating_add(bid_wei),
        _ => act.value_wei,
    }
}

#[inline]
fn map_sender_err(err: SenderAcquireError) -> ActionRejectReason {
    match err {
        SenderAcquireError::NoSyncedSenders
        | SenderAcquireError::AllSendersBusy
        | SenderAcquireError::SpecificSenderUnavailable => ActionRejectReason::SenderUnavailable,
        SenderAcquireError::TipCapExceeded => ActionRejectReason::TipCapExceeded,
        SenderAcquireError::InsufficientFunds { .. } => ActionRejectReason::InsufficientFunds,
    }
}
