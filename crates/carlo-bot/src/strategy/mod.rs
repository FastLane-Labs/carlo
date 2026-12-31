//! Unified [`Strategy`] trait and composable [`StandardStrategy`] (4 pure synchronous sub-traits).
//!
//! - **Drop-in users:** start from [`StandardStrategy::defaults`] and swap only the
//!   sub-component(s) you want (`.with_risk_policy(...)`, `.with_pricer(...)`,
//!   `.with_scheduler(...)`, `.with_taker_planner(...)`).
//! - **Power users / bespoke HFT engines:** implement [`Strategy`] directly with `&mut self`
//!   access (zero locks, zero `Send + Sync` ceremony) and full visibility into `&WorldState`.

pub mod planner;
pub mod pricer;
pub mod risk;
pub mod scheduler;

pub use planner::{MooseTakerPlanner, NoopTakerPlanner, TakerPlanner};
pub use pricer::{DefaultExecutionPricer, ExecutionPricer};
pub use risk::{DefaultRiskPolicy, RiskPolicy, RiskPushDecision, TakerPolicyOverlay, default_should_push_risk};
pub use scheduler::{
    DefaultSendScheduler, MakerCadenceBaseline, MakerScheduleDecision, SendScheduler,
    TakerScheduleDecision,
};

use crate::protocol::{
    Action, ActionBuf, Event, MakerPriceAction, RiskAction, WrapperAction,
};
use crate::tracker::{LANE_PRICES, LANE_RISK, LANE_WRAPPERS};
use crate::world::WorldState;
use carlo_core::cadence::UpdateRoute;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainTxInclusion};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::execution::{ActionRejectReason, MaintenanceTxKind, SenderTier, TxKind, TxRouteIntent};
use carlo_core::signer::AccessListEntry;
use carlo_core::wire::{
    pack_risk_params_payload_with_rounding, pack_wrapper_params_payload,
    price_push_access_list_keys,
};
use carlo_core::xstock::is_xstock_multiplier_slot;
use std::time::{Duration, Instant};
use tracing::warn;

/// Minimum block spacing between consecutive `syncMultipliers(tokens, expectedMultipliers)`
/// attempts if a previous attempt reverted (e.g., transient backend/onchain mismatch).
const XSTOCK_SYNC_RETRY_BLOCKS: u64 = 8;

/// The single authoritative trading brain plugged into [`crate::core::EngineCore`].
///
/// Runs synchronously on Core's pinned OS thread with `&mut self` (zero locks, zero `.await`).
pub trait Strategy: 'static {
    fn name(&self) -> &'static str;

    /// Reacts synchronously to an incoming [`Event`] given the coherent `&WorldState` and emits
    /// zero or more [`Action`]s into `out`.
    fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf);

    /// Optional next monotonic wakeup time requested by this strategy (drives event-driven Core
    /// sleep/spin without polling).
    fn next_timer(&self, _world: &WorldState) -> Option<Instant> {
        None
    }

    /// When `true`, Core defers non-critical background RPC maintenance (sender sweeps, shadow
    /// probes) so hot latency windows stay quiet.
    fn is_quiet_window(&self, _world: &WorldState) -> bool {
        false
    }

    /// Optional custom FastLane validator override for `target_block`.
    fn is_fastlane_enabled(&self, _world: &WorldState, _target_block: u64) -> Option<bool> {
        None
    }

    /// Feedback callbacks invoked synchronously by Core on lifecycle transitions.
    fn on_tx_broadcast(
        &mut self,
        _tx_hash: [u8; 32],
        _target_block: u64,
        _sent_at: Instant,
        _is_fastlane: bool,
    ) {
    }
    /// Immediate speculative feed-order observation for every non-rejected execution-event
    /// transaction (both tracked and third-party), fired as soon as `TxnEnd` arrives — even before
    /// its proposal's `BlockEnd` completes.
    ///
    /// Correlate events by `proposal_id` and `tx_index`, and discard speculative state for any
    /// rejected proposal inside [`Self::on_proposal_rejected`]. For reconciled tracked-sender
    /// lifecycle callbacks in canonical/active-proposal order, use [`Self::on_tx_included`].
    fn on_tx_observed(&mut self, _inc: &ChainTxInclusion, _observed_at: Instant) {}
    /// Reconciled inclusion callback for tracked transactions on the active branch (in activation
    /// order; never mixes speculative third-party observations).
    fn on_tx_included(&mut self, _inc: &ChainTxInclusion, _observed_at: Instant) {}
    fn on_proposal_rejected(
        &mut self,
        _block_number: u64,
        _block_hash: [u8; 32],
        _proposal_id: Option<[u8; 32]>,
    ) {
    }
    fn on_taker_dispatched(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_taker_dispatch_error(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_taker_confirmed(&mut self, _pair_key: ([u8; 20], [u8; 20]), _succeeded: bool, _now: Instant) {}
    /// Block- and epoch-aware taker confirmation callback (`block_number = Some(blk)` on inclusion,
    /// `None` on receipt timeout). Defaults to [`Self::on_taker_confirmed`] for backwards compatibility.
    fn on_taker_confirmed_at_block(
        &mut self,
        pair_key: ([u8; 20], [u8; 20]),
        succeeded: bool,
        _block_number: Option<u64>,
        _chain_epoch: u64,
        now: Instant,
    ) {
        self.on_taker_confirmed(pair_key, succeeded, now);
    }
    fn on_risk_confirmed(&mut self, _risk_seq: u32, _block_number: u64) {}
    fn on_wrappers_confirmed(&mut self, _wrapper_seq: u32, _block_number: u64) {}
    /// Invoked synchronously by Core whenever an emitted `Action` is rejected before broadcast
    /// (EOA exhaustion, tip cap exceeded, insufficient funds, expired block, unsynced chain, etc.).
    fn on_action_rejected(&mut self, _client_tag: u64, _reason: ActionRejectReason) {}

    /// Same-turn action-emitting variant of [`Self::on_tx_broadcast`].
    fn on_tx_broadcast_with_actions(
        &mut self,
        _world: &WorldState,
        tx_hash: [u8; 32],
        target_block: u64,
        sent_at: Instant,
        is_fastlane: bool,
        _out: &mut ActionBuf,
    ) {
        self.on_tx_broadcast(tx_hash, target_block, sent_at, is_fastlane);
    }
    /// Same-turn action-emitting variant of [`Self::on_tx_observed`].
    fn on_tx_observed_with_actions(
        &mut self,
        _world: &WorldState,
        inc: &ChainTxInclusion,
        observed_at: Instant,
        _out: &mut ActionBuf,
    ) {
        self.on_tx_observed(inc, observed_at);
    }
    /// Same-turn action-emitting variant of [`Self::on_tx_included`].
    fn on_tx_included_with_actions(
        &mut self,
        _world: &WorldState,
        inc: &ChainTxInclusion,
        observed_at: Instant,
        _out: &mut ActionBuf,
    ) {
        self.on_tx_included(inc, observed_at);
    }
    /// Same-turn action-emitting variant of [`Self::on_proposal_rejected`].
    fn on_proposal_rejected_with_actions(
        &mut self,
        _world: &WorldState,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
        _out: &mut ActionBuf,
    ) {
        self.on_proposal_rejected(block_number, block_hash, proposal_id);
    }
    /// Same-turn action-emitting variant of [`Self::on_action_rejected`].
    fn on_action_rejected_with_actions(
        &mut self,
        _world: &WorldState,
        client_tag: u64,
        reason: ActionRejectReason,
        _out: &mut ActionBuf,
    ) {
        self.on_action_rejected(client_tag, reason);
    }
}

/// Composable default Maker + Taker strategy combining four clean pure sub-traits:
/// [`RiskPolicy`], [`ExecutionPricer`], [`SendScheduler`], and [`TakerPlanner`].
pub struct StandardStrategy {
    pub risk: Box<dyn RiskPolicy>,
    pub pricer: Box<dyn ExecutionPricer>,
    pub scheduler: Box<dyn SendScheduler>,
    pub taker: Box<dyn TakerPlanner>,
    last_risk_periodic_check: Option<Instant>,
    risk_build_in_flight: bool,
    last_xstock_sync_attempt_block: Option<u64>,
    last_price_plan_err: Option<(String, Instant)>,
}

impl StandardStrategy {
    pub fn defaults(cfg: &BotConfig) -> Self {
        Self {
            risk: Box::new(DefaultRiskPolicy::new()),
            pricer: Box::new(DefaultExecutionPricer::new()),
            scheduler: Box::new(DefaultSendScheduler::new()),
            taker: Box::new(MooseTakerPlanner::new(
                cfg.runtime.taker_backoff_base_ms,
                cfg.runtime.taker_backoff_max_ms,
            )),
            last_risk_periodic_check: None,
            risk_build_in_flight: false,
            last_xstock_sync_attempt_block: None,
            last_price_plan_err: None,
        }
    }

    pub fn with_risk_policy(mut self, risk: impl RiskPolicy) -> Self {
        self.risk = Box::new(risk);
        self
    }

    pub fn with_pricer(mut self, pricer: impl ExecutionPricer) -> Self {
        self.pricer = Box::new(pricer);
        self
    }

    pub fn with_scheduler(mut self, scheduler: impl SendScheduler) -> Self {
        self.scheduler = Box::new(scheduler);
        self
    }

    pub fn with_taker_planner(mut self, taker: impl TakerPlanner) -> Self {
        self.taker = Box::new(taker);
        self
    }

    fn evaluate_trading_pass(&mut self, world: &WorldState, out: &mut ActionBuf) {
        if !world.is_chain_ready() {
            return;
        }
        let Some(head) = world.head() else {
            return;
        };
        let Some(snap) = world.pool() else {
            return;
        };
        if snap.paused || snap.token_count == 0 {
            return;
        }

        // 1. Evaluate Taker first when enabled (so a price-bundled Taker swap suppresses a
        //    duplicate standalone Maker price push in the same pass!).
        let prev_len = out.len();
        if self.taker.is_enabled(world) {
            self.taker.plan(
                world,
                self.risk.as_mut(),
                self.pricer.as_mut(),
                self.scheduler.as_mut(),
                out,
            );
        }
        let taker_bundled_prices = out.as_slice()[prev_len..].iter().any(|a| match a {
            Action::ExecuteTaker(t) => t.bundled_price_plan.is_some(),
            Action::ExecuteTakerBatch(batch) => {
                batch.iter().any(|t| t.bundled_price_plan.is_some())
            }
            _ => false,
        });

        // 2. Evaluate Maker Lane 1 (`pushPrices`) unless suppressed by a bundled Taker swap.
        if !taker_bundled_prices {
            self.evaluate_maker_prices(world, head, out);
        }

        // 3. Evaluate Maker Lane 2 (`pushRiskParams`), Lane 4 (`pushWrapperParams`), and
        //    event-driven xStock multiplier syncs in live / onchain-shadow modes.
        if world.shadow_mode != ShadowMode::Local {
            self.evaluate_xstock_sync(world, head, out);
            self.evaluate_risk_lane(world, out);
            self.evaluate_wrapper_lane(world, out);
        }
    }

    fn evaluate_xstock_sync(
        &mut self,
        world: &WorldState,
        head: &ChainBlockHead,
        out: &mut ActionBuf,
    ) {
        let Some(snap) = world.pool() else {
            return;
        };
        let updates = world.pending_xstock_syncs();
        if updates.is_empty() {
            self.last_xstock_sync_attempt_block = None;
            return;
        }
        if world
            .in_flight
            .values()
            .any(|tx| tx.kind == TxKind::XStockMultiplierSync)
        {
            return;
        }
        if self
            .last_xstock_sync_attempt_block
            .is_some_and(|b| head.block_number < b.saturating_add(XSTOCK_SYNC_RETRY_BLOCKS))
        {
            return;
        }
        let gas_limit =
            world
                .gas_scaler
                .compute_xstock_sync_limit(snap.registry_generation, updates.len(), None);
        let fee = self.pricer.price_maintenance(
            world,
            MaintenanceTxKind::XStockMultiplierSync,
            gas_limit,
        );
        self.last_xstock_sync_attempt_block = Some(head.block_number);
        out.push(Action::SyncXStocks {
            updates,
            fee,
            gas_limit,
        });
    }

    fn evaluate_maker_prices(
        &mut self,
        world: &WorldState,
        head: &ChainBlockHead,
        out: &mut ActionBuf,
    ) {
        let Some(snap) = world.pool() else {
            return;
        };
        let mut plan = match self.risk.evaluate_maker_prices(world) {
            Ok(p) => {
                self.last_price_plan_err = None;
                p
            }
            Err(err) => {
                let msg = err.to_string();
                let should_log = self.last_price_plan_err.as_ref().is_none_or(|(prev, at)| {
                    prev != &msg || world.now.saturating_duration_since(*at) >= Duration::from_secs(10)
                });
                if should_log {
                    warn!(error = %msg, "Maker price plan unavailable; skipping Lane 1 price evaluation");
                    self.last_price_plan_err = Some((msg, world.now));
                }
                return;
            }
        };
        risk::apply_xstock_holds_to_plan(world, snap, &mut plan);
        let is_urgent_side_pull = (snap.sides_mask & !plan.sides_mask) != 0;
        let (last_sent_block, last_sent_prices, last_sides_mask) =
            if world.shadow_mode == ShadowMode::Local {
                (
                    world.virtual_shadow.posted_block,
                    world.virtual_shadow.prices_usd.clone(),
                    world.virtual_shadow.sides_mask,
                )
            } else {
                world.publications.maker_cadence_baseline(snap)
            };
        let lookahead = world.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let lookahead_target = head.block_number.saturating_add(lookahead);
        let target_fastlane = self
            .scheduler
            .is_fastlane_enabled(world, lookahead_target)
            .or_else(|| world.is_fastlane_enabled(lookahead_target));

        let sched = self.scheduler.decide_maker(
            world,
            &plan,
            MakerCadenceBaseline {
                last_sent_block,
                last_sent_prices_usd: last_sent_prices,
                last_sides_mask,
                target_fastlane,
            },
        );
        let mut route = sched.route;
        if route == UpdateRoute::Skip {
            return;
        }
        // Lane 1 failure backoff throttles only routine heartbeats / regular refreshes; urgent
        // price moves (`UrgentFastLane` / `UrgentPgaFallback`) and active side pulls MUST always
        // bypass backoff so stale or hazardous quotes are updated immediately!
        if world.shadow_mode != ShadowMode::Local
            && !is_urgent_side_pull
            && matches!(route, UpdateRoute::RegularDirect { .. })
            && world.publications.is_backed_off(LANE_PRICES, world.now)
        {
            return;
        }
        let actual_fl = if sched.target_block == lookahead_target {
            target_fastlane
        } else {
            self.scheduler
                .is_fastlane_enabled(world, sched.target_block)
                .or_else(|| world.is_fastlane_enabled(sched.target_block))
        };
        if let UpdateRoute::UrgentFastLane { reason } = &route
            && actual_fl != Some(true)
        {
            route = UpdateRoute::UrgentPgaFallback {
                reason: reason.clone(),
            };
        }

        let scaled = world.gas_scaler.compute(
            snap.registry_generation,
            snap.token_count,
            snap.category_count,
        );
        let pick_gas = |fl: bool| match (fl, world.cfg.gas.use_access_list) {
            (true, true) => scaled.price_push_fastlane_access_list,
            (true, false) => scaled.price_push_fastlane,
            (false, true) => scaled.price_push_access_list,
            (false, false) => scaled.price_push_direct,
        };
        let initial_fl = matches!(route, UpdateRoute::UrgentFastLane { .. });
        let priced = self.pricer.price_maker(
            world,
            &route,
            sched.target_block,
            sched.valid_until_block,
            pick_gas(initial_fl),
            actual_fl,
        );
        let use_fl = priced.use_fastlane && actual_fl == Some(true) && priced.fastlane_bid_wei > 0;
        let gas_limit = pick_gas(use_fl);
        let lane_name = if use_fl {
            "fastlane"
        } else if matches!(route, UpdateRoute::UrgentPgaFallback { .. }) {
            "pga_fallback"
        } else {
            "regular"
        };
        let tx_route = if use_fl {
            TxRouteIntent::fastlane_bid(
                snap.fastlane_auction,
                priced.fastlane_bid_wei,
                sched.target_block,
                false,
            )
        } else {
            TxRouteIntent::DirectPga
        };
        let access_list = if world.cfg.gas.use_access_list {
            vec![AccessListEntry {
                address: world.prop_amm,
                storage_keys: price_push_access_list_keys(snap.token_count),
            }]
        } else {
            Vec::new()
        };
        out.push(Action::PushPrices(MakerPriceAction {
            client_tag: 0,
            plan,
            lane_name,
            reason_label: format!("{route:?}"),
            route: tx_route,
            target_block: sched.target_block,
            valid_until_block: sched.valid_until_block,
            gas_limit,
            priority_fee_wei: priced.priority_fee_wei,
            max_fee_per_gas_wei: priced.max_fee_per_gas_wei,
            max_effective_tip_cap: priced.max_effective_tip_cap,
            access_list,
            send_at: sched.send_at,
            sender_tier: SenderTier::Any,
        }));
    }

    fn evaluate_risk_lane(&mut self, world: &WorldState, out: &mut ActionBuf) {
        if self.risk_build_in_flight
            || world.publications.pending_risk.is_some()
            || world.publications.is_backed_off(LANE_RISK, world.now)
        {
            return;
        }
        let Some(snap) = world.pool() else {
            return;
        };
        let interval = Duration::from_secs(world.cfg.risk.risk_push_interval_secs.max(1));
        let periodic_due = self
            .last_risk_periodic_check
            .is_none_or(|t| world.now.saturating_duration_since(t) >= interval);
        let decision = self.risk.should_push_risk(world, periodic_due);
        if decision == RiskPushDecision::Skip {
            return;
        }
        if periodic_due {
            self.last_risk_periodic_check = Some(world.now);
        }
        let risk_seq = world.publications.next_risk_sequence(snap);
        let shorts_rev = world.signals.shorts_rev();
        let clears_cap = world.publications.pending_capital_risk_refresh;

        if self.risk.needs_rpc_lending_for_risk(world) {
            self.risk_build_in_flight = true;
            out.push(Action::RequestLendingRiskBuild {
                risk_sequence: risk_seq,
                shorts_rev,
                clears_capital_refresh: clears_cap,
            });
            return;
        }

        match self.risk.build_risk_input_sync(world, risk_seq) {
            Ok(input) => match pack_risk_params_payload_with_rounding(
                &input,
                world.cfg.risk.round_up_spreads,
            ) {
                Ok(payload) => {
                    let scaled = world.gas_scaler.compute(
                        snap.registry_generation,
                        snap.token_count,
                        snap.category_count,
                    );
                    let fee = self.pricer.price_maintenance(
                        world,
                        MaintenanceTxKind::RiskParams,
                        scaled.risk_push,
                    );
                    out.push(Action::PushRisk(RiskAction {
                        risk_sequence: risk_seq,
                        registry_generation: snap.registry_generation,
                        payload,
                        gas_limit: scaled.risk_push,
                        fee,
                        shorts_rev: Some(shorts_rev),
                        clears_capital_refresh: clears_cap,
                    }));
                }
                Err(err) => warn!(error = %err, "failed encoding Lane 2 risk payload"),
            },
            Err(err) => warn!(error = %err, "failed building sync Lane 2 risk input"),
        }
    }

    fn evaluate_wrapper_lane(&mut self, world: &WorldState, out: &mut ActionBuf) {
        if world.publications.pending_wrapper.is_some()
            || world.publications.is_backed_off(LANE_WRAPPERS, world.now)
        {
            return;
        }
        let Some(snap) = world.pool() else {
            return;
        };
        let Ok(true) = self.risk.should_push_wrappers(world) else {
            return;
        };
        let wrapper_seq = world.publications.next_wrapper_sequence(snap);
        match self.risk.build_wrapper_input(world, wrapper_seq) {
            Ok(input) => match pack_wrapper_params_payload(&input) {
                Ok(payload) => {
                    let scaled = world.gas_scaler.compute(
                        snap.registry_generation,
                        snap.token_count,
                        snap.category_count,
                    );
                    let fee = self.pricer.price_maintenance(
                        world,
                        MaintenanceTxKind::WrapperParams,
                        scaled.wrapper_push,
                    );
                    out.push(Action::PushWrappers(WrapperAction {
                        wrapper_sequence: wrapper_seq,
                        registry_generation: snap.registry_generation,
                        payload,
                        gas_limit: scaled.wrapper_push,
                        fee,
                    }));
                }
                Err(err) => warn!(error = %err, "failed encoding Lane 4 wrapper payload"),
            },
            Err(err) => warn!(error = %err, "failed building Lane 4 wrapper input"),
        }
    }
}

impl Strategy for StandardStrategy {
    fn name(&self) -> &'static str {
        "standard-strategy"
    }

    fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
        match event {
            Event::Chain {
                event: ChainEvent::Block { head, .. },
                ..
            } => {
                self.scheduler.on_block(world, head);
                self.risk.on_block(world);
                self.evaluate_trading_pass(world, out);
            }
            Event::ResnapshotLoaded { head, .. } => {
                self.scheduler.on_block(world, head);
                self.risk.on_block(world);
                self.evaluate_trading_pass(world, out);
            }
            Event::Chain {
                event: ChainEvent::StorageUpdated { address, slot, .. },
                ..
            } if is_xstock_multiplier_slot(slot)
                && world.xstock_multipliers.schedule(address).is_some() =>
            {
                self.evaluate_trading_pass(world, out);
            }
            Event::MooseDepthUpdated { pair, .. } => {
                if self.taker.is_enabled(world) {
                    self.taker.on_depth_updated(
                        world,
                        *pair,
                        self.risk.as_mut(),
                        self.pricer.as_mut(),
                        self.scheduler.as_mut(),
                        out,
                    );
                }
            }
            Event::SignalsUpdated { .. }
            | Event::SignalDelta(_)
            | Event::XStockSchedulesSeeded { .. }
            | Event::TimerTick => {
                self.evaluate_trading_pass(world, out);
            }
            Event::RiskPayloadReady {
                epoch,
                registry_generation,
                risk_sequence,
                payload,
                shorts_rev,
                clears_capital_refresh,
            } => {
                self.risk_build_in_flight = false;
                if *epoch != world.chain.chain_epoch() {
                    return;
                }
                let Some(snap) = world.pool() else {
                    return;
                };
                if snap.registry_generation != *registry_generation {
                    return;
                }
                let scaled = world.gas_scaler.compute(
                    snap.registry_generation,
                    snap.token_count,
                    snap.category_count,
                );
                let fee = self.pricer.price_maintenance(
                    world,
                    MaintenanceTxKind::RiskParams,
                    scaled.risk_push,
                );
                out.push(Action::PushRisk(RiskAction {
                    risk_sequence: *risk_sequence,
                    registry_generation: *registry_generation,
                    payload: payload.clone(),
                    gas_limit: scaled.risk_push,
                    fee,
                    shorts_rev: *shorts_rev,
                    clears_capital_refresh: *clears_capital_refresh,
                }));
            }
            Event::RiskBuildFailed { .. } => {
                self.risk_build_in_flight = false;
            }
            Event::CapitalCycleDone {
                trigger_risk_republish,
                ..
            } if *trigger_risk_republish && world.shadow_mode != ShadowMode::Local => {
                self.evaluate_risk_lane(world, out);
            }
            _ => {}
        }
    }

    fn next_timer(&self, world: &WorldState) -> Option<Instant> {
        self.scheduler.next_wake_at(world)
    }

    fn is_quiet_window(&self, world: &WorldState) -> bool {
        self.scheduler.is_quiet_window(world)
    }

    fn is_fastlane_enabled(&self, world: &WorldState, target_block: u64) -> Option<bool> {
        self.scheduler.is_fastlane_enabled(world, target_block)
    }

    fn on_tx_broadcast(
        &mut self,
        tx_hash: [u8; 32],
        target_block: u64,
        sent_at: Instant,
        is_fastlane: bool,
    ) {
        self.scheduler
            .on_tx_broadcast(tx_hash, target_block, sent_at, is_fastlane);
    }

    fn on_tx_observed(&mut self, inc: &ChainTxInclusion, observed_at: Instant) {
        self.scheduler.on_tx_observed(inc, observed_at);
    }

    fn on_tx_included(&mut self, inc: &ChainTxInclusion, observed_at: Instant) {
        self.scheduler.on_tx_included(inc, observed_at);
    }

    fn on_proposal_rejected(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    ) {
        self.scheduler
            .on_proposal_rejected(block_number, block_hash, proposal_id);
    }

    fn on_taker_dispatched(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.taker.on_attempt_dispatched(pair_key, now);
    }

    fn on_taker_dispatch_error(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.taker.on_dispatch_error(pair_key, now);
    }

    fn on_taker_confirmed(&mut self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool, now: Instant) {
        self.taker.on_tx_confirmed(pair_key, succeeded, now);
    }

    fn on_taker_confirmed_at_block(
        &mut self,
        pair_key: ([u8; 20], [u8; 20]),
        succeeded: bool,
        block_number: Option<u64>,
        chain_epoch: u64,
        now: Instant,
    ) {
        self.taker
            .on_tx_confirmed_at_block(pair_key, succeeded, block_number, chain_epoch, now);
    }

    fn on_risk_confirmed(&mut self, risk_seq: u32, block_number: u64) {
        self.risk.on_risk_confirmed(risk_seq, block_number);
    }

    fn on_wrappers_confirmed(&mut self, wrapper_seq: u32, block_number: u64) {
        self.risk.on_wrappers_confirmed(wrapper_seq, block_number);
    }

    fn on_action_rejected(&mut self, client_tag: u64, reason: ActionRejectReason) {
        self.scheduler.on_action_rejected(client_tag, reason);
        if reason == ActionRejectReason::SenderUnavailable {
            self.last_xstock_sync_attempt_block = None;
        }
    }

    fn on_action_rejected_with_actions(
        &mut self,
        world: &WorldState,
        client_tag: u64,
        reason: ActionRejectReason,
        _out: &mut ActionBuf,
    ) {
        self.taker.on_action_rejected(client_tag, reason, world.now);
        self.on_action_rejected(client_tag, reason);
    }
}
