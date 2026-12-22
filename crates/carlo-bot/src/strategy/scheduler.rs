//! Pure synchronous [`SendScheduler`] sub-trait for [`super::StandardStrategy`].

use crate::planning::PricePlan;
use crate::world::WorldState;
use carlo_core::cadence::{CadenceSnapshot, UpdateRoute, evaluate_cadence};
use carlo_core::chain_feed::{ChainBlockHead, ChainTxInclusion};
use carlo_core::execution::ActionRejectReason;
use std::time::Instant;

/// Baseline Maker price state (pending or canonical) passed into [`SendScheduler::decide_maker`].
#[derive(Clone, Debug)]
pub struct MakerCadenceBaseline {
    pub last_sent_block: Option<u64>,
    pub last_sent_prices_usd: Option<Vec<f64>>,
    pub last_sides_mask: Option<u64>,
    pub target_fastlane: Option<bool>,
}

/// Output of [`SendScheduler::decide_maker`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MakerScheduleDecision {
    pub route: UpdateRoute,
    pub target_block: u64,
    pub valid_until_block: u64,
    /// Optional precision monotonic release time enforced by `TxBroadcaster` (pre-signs early,
    /// spins to deadline, and aborts automatically if `active_epoch` changes).
    pub send_at: Option<Instant>,
}

/// Output of [`SendScheduler::decide_taker`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakerScheduleDecision {
    pub allow_send: bool,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub send_at: Option<Instant>,
    pub reason: &'static str,
}

/// Pluggable scheduling & timing module governing Maker cadence, Taker send windows, precision
/// `send_at` release deadlines, quiet windows for background RPC deferral, and event-driven
/// wakeups.
pub trait SendScheduler: 'static {
    fn name(&self) -> &'static str;

    fn decide_maker(
        &mut self,
        world: &WorldState,
        plan: &PricePlan,
        baseline: MakerCadenceBaseline,
    ) -> MakerScheduleDecision;

    fn decide_taker(
        &mut self,
        world: &WorldState,
        pair_label: &str,
        expected_surplus_usd: f64,
        net_surplus_usd: f64,
        in_cooldown: bool,
        is_backed_off: bool,
    ) -> TakerScheduleDecision;

    /// Next monotonic wakeup deadline requested by this scheduler (e.g. target prepare time).
    fn next_wake_at(&self, _world: &WorldState) -> Option<Instant> {
        None
    }

    /// When `true`, Core defers non-critical background RPC maintenance (sender sweeps, xStock
    /// checks, shadow probes) so the hot window stays clean.
    fn is_quiet_window(&self, _world: &WorldState) -> bool {
        false
    }

    /// Optional custom FastLane validator override for `target_block` (`None` = use built-in API).
    fn is_fastlane_enabled(&self, _world: &WorldState, _target_block: u64) -> Option<bool> {
        None
    }

    /// Lifecycle timing hooks (~ns, `&mut self`).
    fn on_block(&mut self, _world: &WorldState, _head: &ChainBlockHead) {}
    fn on_proposal_rejected(
        &mut self,
        _block_number: u64,
        _block_hash: [u8; 32],
        _proposal_id: Option<[u8; 32]>,
    ) {
    }
    fn on_tx_broadcast(
        &mut self,
        _tx_hash: [u8; 32],
        _target_block: u64,
        _sent_at: Instant,
        _is_fastlane: bool,
    ) {
    }
    fn on_tx_observed(&mut self, _inc: &ChainTxInclusion, _observed_at: Instant) {}
    fn on_tx_included(&mut self, _inc: &ChainTxInclusion, _observed_at: Instant) {}
    fn on_action_rejected(&mut self, _client_tag: u64, _reason: ActionRejectReason) {}
}

/// Default config-driven send scheduler (3 blocks / 6 bps / 30% spread cadence + FastLane
/// lookahead; zero validator-specific timing logic).
#[derive(Default)]
pub struct DefaultSendScheduler;

impl DefaultSendScheduler {
    pub fn new() -> Self {
        Self
    }
}

impl SendScheduler for DefaultSendScheduler {
    fn name(&self) -> &'static str {
        "default-send-scheduler"
    }

    fn decide_maker(
        &mut self,
        world: &WorldState,
        plan: &PricePlan,
        baseline: MakerCadenceBaseline,
    ) -> MakerScheduleDecision {
        let head_block = world.head().map(|h| h.block_number).unwrap_or(0);
        let snap = CadenceSnapshot {
            current_block: head_block,
            last_sent_block: baseline.last_sent_block,
            current_prices_usd: plan.prices_usd.clone(),
            last_sent_prices_usd: baseline.last_sent_prices_usd,
            effective_spreads_bps: plan.effective_spreads_bps.clone(),
            token_active: plan.token_active.clone(),
            current_sides_mask: plan.sides_mask,
            last_sides_mask: baseline.last_sides_mask,
            target_validator_fastlane: baseline.target_fastlane,
        };
        let route = evaluate_cadence(&world.cfg.cadence, &snap);
        let lookahead = world.cfg.cadence.fastlane.lookahead_blocks.max(1);
        MakerScheduleDecision {
            route,
            target_block: head_block.saturating_add(lookahead),
            valid_until_block: head_block
                .saturating_add(u64::from(world.cfg.cadence.max_price_tx_age_blocks)),
            send_at: None,
        }
    }

    fn decide_taker(
        &mut self,
        world: &WorldState,
        _pair_label: &str,
        expected_surplus_usd: f64,
        net_surplus_usd: f64,
        in_cooldown: bool,
        is_backed_off: bool,
    ) -> TakerScheduleDecision {
        let head_block = world.head().map(|h| h.block_number).unwrap_or(0);
        let lookahead = world.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let target_block = head_block.saturating_add(lookahead);
        let valid_until_block =
            head_block.saturating_add(u64::from(world.cfg.cadence.max_price_tx_age_blocks));
        if is_backed_off {
            return TakerScheduleDecision {
                allow_send: false,
                target_block,
                valid_until_block,
                send_at: None,
                reason: "backed_off",
            };
        }
        if in_cooldown {
            return TakerScheduleDecision {
                allow_send: false,
                target_block,
                valid_until_block,
                send_at: None,
                reason: "pair_cooldown",
            };
        }
        if expected_surplus_usd <= 0.0 || net_surplus_usd <= 0.0 {
            return TakerScheduleDecision {
                allow_send: false,
                target_block,
                valid_until_block,
                send_at: None,
                reason: "non_positive_surplus",
            };
        }
        TakerScheduleDecision {
            allow_send: true,
            target_block,
            valid_until_block,
            send_at: None,
            reason: "ok",
        }
    }
}
