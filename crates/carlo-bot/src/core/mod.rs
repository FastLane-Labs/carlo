//! Single-threaded deterministic [`EngineCore`]: the beating heart of Carlo.
//!
//! Owns [`WorldState`] and [`Strategy`] exclusively on one pinned OS thread with zero locks,
//! zero `RwLock`/`Mutex` contention, and zero `.await` calls. Every external input arrives as an
//! [`Event`], mutates [`WorldState`] atomically, invokes [`Strategy::on_event`], validates
//! emitted [`crate::protocol::Action`]s against fail-closed safety gates, and returns concrete
//! [`Command`]s for parallel/async edge executors.

mod dispatch;
mod maintenance;
mod maker;
mod receipts;
mod recovery;

use crate::protocol::{ActionBuf, Command, Event};
use crate::strategy::Strategy;
use crate::world::{CachedPairDepth, WorldState};
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::{Duration, Instant};
use tracing::warn;

/// Upper bound on same-turn follow-up waves drained after an event or action batch settles.
/// Prevents unbounded synchronous rejection loops while letting rejected follow-ups react cleanly.
const MAX_FOLLOWUP_WAVES: usize = 4;

#[derive(Clone, Debug)]
pub(super) struct QueuedResnap {
    pub(super) target_head: Option<ChainBlockHead>,
    pub(super) from_fallback: bool,
    pub(super) refresh_senders: bool,
    pub(super) allow_lower_height: bool,
    /// Set `true` only when a completed primary `ChainEvent::Block` triggered this pinned
    /// resnapshot (e.g. heads-only primary feed or primary gap recovery), cleared immediately if a
    /// subsequent `Disconnected` or `ResyncRequired` occurs before completion.
    pub(super) clears_fallback_on_accept: bool,
    pub(super) reason: &'static str,
}

/// Deterministic, single-threaded Carlo engine core.
pub struct EngineCore<S: Strategy> {
    pub world: WorldState,
    pub strategy: S,
    actions_buf: ActionBuf,
    followup_buf: ActionBuf,
    next_dispatch_id: u64,
    /// Pending `SenderAssignment`s indexed by `dispatch_id` so broadcast errors can feed back into
    /// `SenderPool::on_rpc_send_error` / `cancel_assignment` accurately.
    active_assignments: HashMap<u64, carlo_core::sender_pool::SenderAssignment>,
    /// Optional future `send_at` release times indexed by `dispatch_id` (populated only when a
    /// dispatch specifies `send_at: Some(...)`) so the pre-broadcast watchdog never cancels a
    /// legitimately scheduled transaction before its release window.
    scheduled_send_at: HashMap<u64, Instant>,
    /// Dispatches whose pre-broadcast outcome timed out and quarantined their sender for RPC
    /// reconciliation while preserving dispatch identity for any late `TxBroadcast` or receipt.
    pre_broadcast_timed_out: HashSet<u64>,
    resnap_in_flight: bool,
    active_resnap: Option<QueuedResnap>,
    queued_resnap: Option<QueuedResnap>,
    retry_resnap: Option<QueuedResnap>,
    next_resnap_retry_at: Option<Instant>,
    resnap_failures: u32,
    capital_in_flight: bool,
    refill_in_flight: bool,
    shadow_probe_in_flight: bool,
    venue_poll_in_flight: bool,
    pub(super) venue_mid_block_tx_logs: bool,
    last_capital_cycle: Option<Instant>,
    last_refill_cycle: Option<Instant>,
    last_shadow_probe: Option<Instant>,
    last_sender_metrics_emit: Option<Instant>,
    /// Anchor timestamp for `runtime.in_flight_tick_ms` deadlines so inline clock refreshes
    /// between maintenance passes do not push the pending-tx wake deadline forward indefinitely.
    in_flight_tick_anchor: Option<Instant>,
    /// Irreversible Maker shutdown barrier set by [`Event::BeginMakerShutdown`].
    pub(super) maker_shutdown_active: bool,
    /// Optional lock-free mirror of `world.publications.highest_issued_price_seq` updated on price
    /// dispatch so `RuntimeBuilder` still knows the exact issued high-water mark if Core exits
    /// unexpectedly.
    issued_price_seq_atomic: Option<Arc<AtomicU16>>,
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
        let in_flight_tick_anchor = (!world.in_flight.is_empty()).then_some(world.now);
        Self {
            world,
            strategy,
            actions_buf: ActionBuf::with_capacity(8),
            followup_buf: ActionBuf::with_capacity(8),
            next_dispatch_id,
            active_assignments: HashMap::new(),
            scheduled_send_at: HashMap::new(),
            pre_broadcast_timed_out: HashSet::new(),
            resnap_in_flight: false,
            active_resnap: None,
            queued_resnap: None,
            retry_resnap: None,
            next_resnap_retry_at: None,
            resnap_failures: 0,
            capital_in_flight: false,
            refill_in_flight: false,
            shadow_probe_in_flight: false,
            venue_poll_in_flight: false,
            venue_mid_block_tx_logs: false,
            last_capital_cycle: None,
            last_refill_cycle: None,
            last_shadow_probe: None,
            last_sender_metrics_emit: None,
            in_flight_tick_anchor,
            maker_shutdown_active: false,
            issued_price_seq_atomic: None,
            fatal_error: None,
        }
    }

    #[inline]
    pub fn fatal_error(&self) -> Option<&str> {
        self.fatal_error.as_deref()
    }

    /// Returns `true` once [`Event::BeginMakerShutdown`] has irreversibly halted trading and
    /// publication actions for this [`EngineCore`] instance.
    #[inline]
    pub fn is_maker_shutdown_active(&self) -> bool {
        self.maker_shutdown_active
    }

    /// Returns the highest Lane-1 `pushPrices` sequence issued by this [`EngineCore`] instance in
    /// the current `registry_generation` (`0` if none has been issued).
    #[inline]
    pub fn highest_issued_price_seq(&self) -> u16 {
        self.world.publications.highest_issued_price_seq
    }

    /// Attaches an `Arc<AtomicU16>` mirrored on every Lane-1 price dispatch / generation reset so
    /// the host runtime retains the exact issued-sequence high-water mark even on abrupt exit.
    pub(crate) fn with_issued_price_seq_tracker(mut self, tracker: Arc<AtomicU16>) -> Self {
        tracker.store(
            self.world.publications.highest_issued_price_seq,
            Ordering::Release,
        );
        self.issued_price_seq_atomic = Some(tracker);
        self
    }

    #[inline]
    pub(super) fn sync_issued_price_seq_atomic(&self) {
        if let Some(tracker) = &self.issued_price_seq_atomic {
            tracker.store(
                self.world.publications.highest_issued_price_seq,
                Ordering::Release,
            );
        }
    }

    /// Opts into mid-block `TxnEnd` log overlays inside `WorldState.venues` (default: `false`).
    ///
    /// When enabled, `ChainEvent::BlockStart` anchors the proposal and `ChainEvent::TxIncluded`
    /// feeds per-proposal ordered `tx_index` + succeeded logs into `venues.apply_tx_logs` right
    /// before `Strategy::on_tx_observed` without mutating completed-block state or double-applying
    /// logs on `BlockEnd`. Strategies should read via `venues.proposal_view(proposal_key)` so
    /// parent resolution, proposal height, and backward `tx_index` regression invalidation are
    /// enforced fail-closed.
    pub fn with_venue_mid_block_tx_logs(mut self, enabled: bool) -> Self {
        self.venue_mid_block_tx_logs = enabled;
        self
    }

    /// Dynamically toggles mid-block `TxnEnd` log overlays inside `WorldState.venues`.
    pub fn set_venue_mid_block_tx_logs(&mut self, enabled: bool) {
        self.venue_mid_block_tx_logs = enabled;
    }

    #[cfg(test)]
    pub(crate) fn buffered_inclusions_len(&self) -> usize {
        self.world.chain.deferred_inclusion_groups()
    }

    /// Next monotonic wakeup deadline requested by either the active [`Strategy`] or Core timers.
    pub fn next_deadline(&self) -> Option<Instant> {
        let mut earliest = self.strategy.next_timer(&self.world);
        if !self.world.is_chain_ready()
            && let Some(retry_at) = self.next_resnap_retry_at
        {
            earliest = Some(earliest.map_or(retry_at, |e| e.min(retry_at)));
        }
        // If any tx is pending, wake on the anchored in-flight tick cadence.
        if !self.world.in_flight.is_empty() {
            let poll_wait = Duration::from_millis(self.world.cfg.runtime.in_flight_tick_ms);
            let anchor = self.in_flight_tick_anchor.unwrap_or(self.world.now);
            let candidate = anchor + poll_wait;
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
        self.world.venue_triggers.clear();
        self.world.now = now;
        self.world.now_unix_ns = now_unix_ns;
        self.world.signals.set_clock_unix_ns(now_unix_ns);
        if self.fatal_error.is_some() {
            return;
        }

        // Phase 1: Apply event to single-owner WorldState (ProposalTree, signals, senders, receipts).
        let invoke_strategy = self.apply_event(&event, cmds);
        if self.fatal_error.is_some() {
            self.followup_buf.clear();
            return;
        }
        // Drain any lifecycle follow-ups queued during Phase 1 AFTER state transitions (rollbacks,
        // epoch bumps, EOA nonce releases, and in-flight retirements) have fully settled.
        self.drain_followups(cmds);

        // Phase 2: Invoke pure synchronous Strategy::on_event(&WorldState, &Event, &mut ActionBuf)
        // reusing `actions_buf`'s backing capacity across turns (zero per-step Vec allocation).
        if invoke_strategy {
            let mut actions = std::mem::take(&mut self.actions_buf);
            actions.drain();
            self.strategy.on_event(&self.world, &event, &mut actions);
            let first_dispatch = self.next_dispatch_id;
            for action in actions.drain() {
                self.translate_action(action, first_dispatch, cmds);
            }
            self.actions_buf = actions;
            // Drain any rejection follow-ups AFTER the entire primary batch has run so mid-batch
            // follow-ups never jump ahead of later primary legs or steal their EOAs.
            self.drain_followups(cmds);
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

        // Maintain anchored in-flight wake timestamp across idle <-> pending transitions.
        if self.world.in_flight.is_empty() {
            self.in_flight_tick_anchor = None;
        } else if self.in_flight_tick_anchor.is_none() {
            self.in_flight_tick_anchor = Some(self.world.now);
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
            } => self.handle_resnapshot_loaded(
                *epoch,
                head,
                snap,
                *from_fallback,
                *refresh_senders,
                *allow_lower_height,
                cmds,
            ),

            Event::ResnapshotFailed { epoch, reason } => {
                self.handle_resnapshot_failed(*epoch, reason, cmds)
            }

            Event::SignalsUpdated { .. } => true,

            Event::SignalDelta(delta) => self.world.signals.apply_delta_ref(delta, self.world.now),

            Event::LeaderScheduleUpdated {
                entries,
                fetched_at,
            } => {
                self.world.leader.update(entries, *fetched_at);
                true
            }

            Event::TxBroadcast {
                dispatch_id,
                sender,
                nonce,
                tx_hash,
                sent_at,
                effective_fee_cap,
                effective_tip_cap,
                ..
            } => self.handle_tx_broadcast(
                *dispatch_id,
                *sender,
                *nonce,
                *tx_hash,
                *sent_at,
                *effective_fee_cap,
                *effective_tip_cap,
            ),

            Event::TxBroadcastFailed {
                dispatch_id,
                aborted_by_epoch,
                failure_kind,
                error,
                fee_cap,
                tip_cap,
                tx_hash,
                sent_at,
                ..
            } => self.handle_tx_broadcast_failed(
                *dispatch_id,
                *aborted_by_epoch,
                *failure_kind,
                error,
                *fee_cap,
                *tip_cap,
                *tx_hash,
                *sent_at,
                cmds,
            ),

            Event::RpcReceiptResolved {
                tx_hash,
                sender,
                inclusion,
                timed_out,
                ..
            } => self.handle_rpc_receipt_resolved(*tx_hash, *sender, inclusion, *timed_out, cmds),

            Event::SendersPolled { snapshots } => self.handle_senders_polled(snapshots),

            Event::RiskPayloadReady { .. }
            | Event::RiskBuildFailed { .. }
            | Event::LendingExposuresLoaded { .. }
            | Event::LendingExposuresFailed { .. } => true,

            Event::XStockSchedulesSeeded { epoch, schedules } => {
                if *epoch == self.world.chain.chain_epoch() {
                    self.world.xstock_multipliers.seed_rpc_schedules(schedules);
                    true
                } else {
                    false
                }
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

            Event::MooseDepthUpdated { pair, epoch, depth } => {
                let effective_epoch = if *epoch == 0 && depth.stream.is_some() {
                    self.world.chain.chain_epoch()
                } else {
                    *epoch
                };
                self.update_moose_depth_cache(*pair, effective_epoch, Arc::clone(depth))
            }

            Event::MooseDepthAnchorUpdated(upd) => {
                self.apply_moose_depth_anchor_update(upd.as_ref());
                false
            }

            Event::MooseDepthUnavailable { pair } => {
                self.world.moose_depths.remove(pair).is_some()
            }

            Event::MooseDepthReset => {
                self.world.moose_depths.clear();
                true
            }

            Event::ShadowProbesDone => {
                self.shadow_probe_in_flight = false;
                false
            }

            Event::VenueRpcUpdated(update) => {
                let mut changed = false;
                let base_fee_wei = self
                    .world
                    .head()
                    .map(|h| h.base_fee_wei)
                    .unwrap_or(0);
                let now_ms = self.world.now_unix_ns / 1_000_000;
                if let Some(venues) = self.world.venues.as_mut() {
                    let block_ctx = carlo_venues::BlockContext {
                        block_number: update.block_number,
                        proposal_key: update.proposal_key,
                        timestamp: update.block_timestamp,
                        base_fee_wei,
                    };
                    match venues.apply_rpc_responses(
                        update.pool_key,
                        &block_ctx,
                        &update.responses,
                        now_ms,
                    ) {
                        Ok(c) => {
                            changed = c;
                            venues.drain_triggers_into(&mut self.world.venue_triggers);
                        }
                        Err(err) => {
                            warn!(
                                pool = ?update.pool_key,
                                block = update.block_number,
                                error = %err,
                                "failed applying venue RPC response batch"
                            );
                        }
                    }
                }
                changed || !self.world.venue_triggers.is_empty()
            }

            Event::VenueRpcBatchUpdated(batch) => {
                let mut changed = false;
                let base_fee_wei = self.world.head().map(|h| h.base_fee_wei).unwrap_or(0);
                let now_ms = self.world.now_unix_ns / 1_000_000;
                if let Some(venues) = self.world.venues.as_mut() {
                    let block_ctx = carlo_venues::BlockContext {
                        block_number: batch.block_number,
                        proposal_key: batch.proposal_key,
                        timestamp: batch.block_timestamp,
                        base_fee_wei,
                    };
                    for (pool_key, res) in
                        venues.apply_rpc_responses_batch(&block_ctx, &batch.updates, now_ms)
                    {
                        match res {
                            Ok(c) => changed |= c,
                            Err(err) => {
                                warn!(
                                    pool = ?pool_key,
                                    block = batch.block_number,
                                    error = %err,
                                    "failed applying venue RPC response in batch"
                                );
                            }
                        }
                    }
                    venues.drain_triggers_into(&mut self.world.venue_triggers);
                }
                changed || !self.world.venue_triggers.is_empty()
            }

            Event::VenuePollDone => {
                self.venue_poll_in_flight = false;
                false
            }

            Event::BeginMakerShutdown => {
                self.maker_shutdown_active = true;
                for tx in self.world.in_flight.values() {
                    if let Some(cancel) = &tx.cancel {
                        cancel.store(true, Ordering::Release);
                    }
                }
                let epoch = self.world.chain.bump_epoch();
                cmds.push(Command::BumpEpoch(epoch));
                self.sync_issued_price_seq_atomic();
                false
            }

            Event::TimerTick | Event::Custom(_) => !self.maker_shutdown_active,
            Event::Wake => false,
        }
    }

    /// Inserts `depth` into `world.moose_depths` with a single `Arc::clone` (zero deep copy).
    ///
    /// Streamed depth (`depth.stream.is_some()`) is applied strictly in wire order so Core stays
    /// in lockstep with the stream supervisor's `materialId` even across block-height reorgs.
    /// Synthetic non-stream snapshots (`depth.stream.is_none()`) enforce non-decreasing
    /// `simulation_block` within the same epoch and never overwrite a streamed entry.
    fn update_moose_depth_cache(
        &mut self,
        pair: crate::world::PairKey,
        epoch: u64,
        depth: Arc<crate::moose::MooseDepthSnapshot>,
    ) -> bool {
        if epoch != self.world.chain.chain_epoch() || depth.lanes.is_empty() {
            return false;
        }
        if depth.stream.is_none()
            && let Some(existing) = self.world.moose_depths.get(&pair)
            && existing.epoch == epoch
        {
            if existing.depth.stream.is_some() {
                return false;
            }
            if existing.depth.simulation_block > 0
                && (depth.simulation_block == 0
                    || depth.simulation_block < existing.depth.simulation_block)
            {
                return false;
            }
        }
        self.world.moose_depths.insert(
            pair,
            CachedPairDepth {
                epoch,
                depth,
                updated_at: self.world.now,
            },
        );
        true
    }

    /// Applies an in-place Moose depth-stream `anchor` refresh in wire order (`material_id` must
    /// match the cached book; updates `simulation_block`, `anchor_block_hash`, `head_time_unix_ms`,
    /// and the signed `DirectPlan`'s `(quote_id, deadline, block_number, block_hash, plan_signature)`
    /// while sharing the pre-encoded `routes_abi_tail` / `xstocks_abi_tail` via `Arc<[u8]>`).
    fn apply_moose_depth_anchor_update(&mut self, upd: &crate::protocol::MooseDepthAnchorUpdate) {
        let cur_epoch = self.world.chain.chain_epoch();
        let effective_epoch = if upd.epoch == 0 { cur_epoch } else { upd.epoch };
        if effective_epoch != cur_epoch {
            return;
        }
        let Some(entry) = self.world.moose_depths.get_mut(&upd.pair) else {
            return;
        };
        if entry
            .depth
            .stream
            .as_ref()
            .is_none_or(|s| s.material_id != upd.material_id)
        {
            return;
        }
        entry.epoch = cur_epoch;
        entry.updated_at = self.world.now;
        let snap_mut = Arc::make_mut(&mut entry.depth);
        snap_mut.simulation_block = upd.block_number;
        if let Some(meta) = snap_mut.stream.as_mut() {
            meta.anchor_block_hash = upd.block_hash;
            meta.anchor_head_time_unix_ms = upd.head_time_unix_ms;
            if let Some(plan) = meta.executable_plan.as_mut() {
                plan.refresh_anchor(
                    upd.block_number,
                    upd.block_hash,
                    upd.quote_id,
                    upd.deadline,
                    upd.plan_signature,
                );
            }
        }
    }

    /// Drains queued lifecycle and rejection follow-up actions in bounded same-turn waves once the
    /// enclosing event application or primary action batch has settled.
    fn drain_followups(&mut self, cmds: &mut Vec<Command>) {
        for wave in 0..MAX_FOLLOWUP_WAVES {
            if self.followup_buf.is_empty() {
                return;
            }
            let mut current = std::mem::take(&mut self.followup_buf);
            let first_dispatch = self.next_dispatch_id;
            for action in current.drain() {
                self.translate_action(action, first_dispatch, cmds);
            }
            if self.followup_buf.is_empty() {
                self.followup_buf = current;
                return;
            }
            if wave + 1 == MAX_FOLLOWUP_WAVES {
                warn!(
                    dropped = self.followup_buf.len(),
                    max_waves = MAX_FOLLOWUP_WAVES,
                    "same-turn follow-up wave limit reached; dropping remaining follow-ups"
                );
                self.followup_buf.clear();
                self.followup_buf = current;
            }
        }
    }

    /// Invokes [`Strategy::on_action_rejected_with_actions`] and queues any follow-up actions to
    /// execute in the same turn once the current action batch has settled.
    #[inline]
    pub(super) fn reject_action(
        &mut self,
        client_tag: u64,
        reason: carlo_core::execution::ActionRejectReason,
    ) {
        self.strategy.on_action_rejected_with_actions(
            &self.world,
            client_tag,
            reason,
            &mut self.followup_buf,
        );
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

