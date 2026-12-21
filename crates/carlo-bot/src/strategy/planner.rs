//! Pure synchronous [`TakerPlanner`] sub-trait and built-in [`MooseTakerPlanner`].
//!
//! Zero `.await` inside planning:
//! - Direct DEX/CLOB planners compute calldata synchronously from `&WorldState` and emit
//!   `Action::ExecuteTaker` / `Action::ExecuteTakerBatch` in microseconds.
//! - HTTP aggregator planners like [`MooseTakerPlanner`] run pure synchronous pre-scoring on
//!   cached depth profiles, emit `Action::RequestMooseQuote`, and when `Event::MooseQuoteReady`
//!   arrives, re-validate synchronously against the *current* `&WorldState` (eliminating every
//!   stale-state / fork-during-await concurrency race by construction!).

use super::pricer::ExecutionPricer;
use super::risk::RiskPolicy;
use super::scheduler::SendScheduler;
use crate::protocol::{
    Action, ActionBuf, MooseQuoteRequest, MooseQuoteResponse, TakerAction,
};
use crate::world::WorldState;
use carlo_core::config::ShadowMode;
use carlo_core::execution::{SenderTier, compute_priority_fee};
use carlo_core::taker::{
    TakerFireInputs, TakerSizingParams, compute_taker_outer_gas_limit,
    evaluate_taker_required_out, quantize_xstock_representable_amount, size_taker_swap_local,
};
use carlo_core::wire::parse_address;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::debug;

/// Pluggable synchronous Taker opportunity planner used by [`super::StandardStrategy`].
pub trait TakerPlanner: 'static {
    fn name(&self) -> &'static str;

    fn is_enabled(&self, world: &WorldState) -> bool;

    /// Evaluates current `&WorldState` for taker opportunities (called on blocks, signal updates,
    /// depth refreshes, and timer ticks).
    fn plan(
        &mut self,
        world: &WorldState,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    );

    /// Handles an asynchronous Moose quote response (default: no-op for non-Moose planners).
    fn on_moose_quote_ready(
        &mut self,
        _world: &WorldState,
        _resp: &MooseQuoteResponse,
        _risk: &mut dyn RiskPolicy,
        _pricer: &mut dyn ExecutionPricer,
        _scheduler: &mut dyn SendScheduler,
        _out: &mut ActionBuf,
    ) {
    }

    fn on_attempt_dispatched(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_dispatch_error(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_tx_confirmed(&mut self, _pair_key: ([u8; 20], [u8; 20]), _succeeded: bool, _now: Instant) {
    }
}

/// No-op taker planner disabling all taking cleanly.
#[derive(Default)]
pub struct NoopTakerPlanner;

impl TakerPlanner for NoopTakerPlanner {
    fn name(&self) -> &'static str {
        "noop-taker-planner"
    }
    fn is_enabled(&self, _world: &WorldState) -> bool {
        false
    }
    fn plan(
        &mut self,
        _world: &WorldState,
        _risk: &mut dyn RiskPolicy,
        _pricer: &mut dyn ExecutionPricer,
        _scheduler: &mut dyn SendScheduler,
        _out: &mut ActionBuf,
    ) {
    }
}

/// Built-in Moose taker planner: zero-lock local scoring + async quote fetch + synchronous
/// post-quote re-validation & optional atomic `executeTakerWithPrices` bundling.
#[derive(Default)]
pub struct MooseTakerPlanner {
    next_request_id: u64,
    in_flight_quote_id: Option<u64>,
    last_fire: HashMap<([u8; 20], [u8; 20]), Instant>,
    consecutive_failures: u32,
    backoff_until: Option<Instant>,
    backoff_base_ms: u64,
    backoff_max_ms: u64,
}

impl MooseTakerPlanner {
    pub fn new(backoff_base_ms: u64, backoff_max_ms: u64) -> Self {
        Self {
            next_request_id: 1,
            in_flight_quote_id: None,
            last_fire: HashMap::new(),
            consecutive_failures: 0,
            backoff_until: None,
            backoff_base_ms: backoff_base_ms.max(100),
            backoff_max_ms: backoff_max_ms.max(1_000),
        }
    }

    #[inline]
    fn is_backed_off(&self, now: Instant) -> bool {
        self.backoff_until.is_some_and(|u| now < u)
    }

    #[inline]
    fn is_in_cooldown(&self, pair: ([u8; 20], [u8; 20]), now: Instant, cooldown: Duration) -> bool {
        self.last_fire
            .get(&pair)
            .is_some_and(|t| now.saturating_duration_since(*t) < cooldown)
    }

    fn record_failure(&mut self, now: Instant) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1).min(8);
        let shift = self.consecutive_failures.saturating_sub(1).min(5);
        let delay_ms = self
            .backoff_base_ms
            .saturating_mul(1u64 << shift)
            .min(self.backoff_max_ms);
        self.backoff_until = Some(now + Duration::from_millis(delay_ms));
    }
}

impl TakerPlanner for MooseTakerPlanner {
    fn name(&self) -> &'static str {
        "moose-taker-planner"
    }

    fn is_enabled(&self, world: &WorldState) -> bool {
        world.cfg.taker.enabled && !world.cfg.taker.pairs.is_empty()
    }

    fn plan(
        &mut self,
        world: &WorldState,
        risk: &mut dyn RiskPolicy,
        _pricer: &mut dyn ExecutionPricer,
        _scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) {
        if !self.is_enabled(world) || self.in_flight_quote_id.is_some() || self.is_backed_off(world.now) {
            return;
        }
        let Some(head) = world.head() else {
            return;
        };
        let Some(snap) = world.pool() else {
            return;
        };
        if snap.paused || !snap.enabled || snap.token_count < 2 {
            return;
        }
        if world.shadow_mode == ShadowMode::Off && snap.taker_contract == [0u8; 20] {
            return;
        }

        let overlay = risk.evaluate_taker_policy(world);
        if overlay.halt_all_taking {
            return;
        }
        let compromised = risk.compute_compromised_categories(world);
        let mut live_prices = world.live_token_prices_usd(snap);
        if let Some(overrides) = &overlay.valuation_overrides_usd {
            for (dst, ov) in live_prices.iter_mut().zip(overrides.iter()) {
                if ov.is_some() {
                    *dst = *ov;
                }
            }
        }
        let cooldown = Duration::from_millis(world.cfg.taker.cooldown_ms);
        let max_trade_usd = (world.cfg.taker.max_trade_usd * overlay.max_trade_notional_scale)
            .max(world.cfg.taker.min_trade_usd);

        let mut best_req: Option<(f64, MooseQuoteRequest)> = None;

        for pair_cfg in &world.cfg.taker.pairs {
            let Some(tok_in_cfg) = world.cfg.find_token_config(&pair_cfg.token_in) else {
                continue;
            };
            let Some(tok_out_cfg) = world.cfg.find_token_config(&pair_cfg.token_out) else {
                continue;
            };
            let (Ok(addr_in), Ok(addr_out)) = (
                parse_address(&tok_in_cfg.address),
                parse_address(&tok_out_cfg.address),
            ) else {
                continue;
            };
            let Some(in_idx) = snap.tokens.iter().position(|t| t.address == addr_in) else {
                continue;
            };
            let Some(out_idx) = snap.tokens.iter().position(|t| t.address == addr_out) else {
                continue;
            };
            if in_idx == out_idx {
                continue;
            }
            let pair_key = (addr_in, addr_out);
            if self.is_in_cooldown(pair_key, world.now, cooldown) {
                continue;
            }
            let in_cat = usize::from(snap.tokens[in_idx].category);
            let out_cat = usize::from(snap.tokens[out_idx].category);
            if compromised.get(in_cat).copied().unwrap_or(false)
                || compromised.get(out_cat).copied().unwrap_or(false)
                || overlay.is_category_blocked(in_cat)
                || overlay.is_category_blocked(out_cat)
            {
                continue;
            }
            if !overlay.taker_sides_allowed(world, snap, in_idx, out_idx) {
                continue;
            }
            let (Some(price_in), Some(_price_out)) = (live_prices[in_idx], live_prices[out_idx]) else {
                continue;
            };
            let Some(market_rate) = world.resolve_pair_market_rate(pair_cfg) else {
                continue;
            };
            let Some(depth) = world.fresh_moose_depth(pair_key) else {
                continue;
            };
            if depth.lanes.is_empty() {
                continue;
            }

            let sizing = size_taker_swap_local(
                snap,
                &live_prices,
                &depth.lanes,
                &TakerSizingParams {
                    token_in_idx: in_idx,
                    token_out_idx: out_idx,
                    market_rate,
                    volume_buffer: world.cfg.taker.taker_volume_buffer,
                    min_trade_usd: world.cfg.taker.min_trade_usd,
                    max_trade_usd,
                    extra_edge_bps: overlay.extra_edge_bps,
                    allow_risk_credit: overlay.allow_risk_credit,
                    max_risk_credit_bps: overlay.max_risk_credit_bps,
                },
            );
            let Some(sized) = sizing else {
                continue;
            };
            let amount_in_raw = quantize_xstock_representable_amount(
                sized.buffered_amount_in_raw,
                snap.tokens[in_idx].is_rebasing,
                snap.tokens[in_idx].stored_multiplier,
            );
            let notional_usd = ((amount_in_raw as f64)
                / 10f64.powi(i32::from(snap.tokens[in_idx].decimals)))
                * price_in;
            if notional_usd < world.cfg.taker.min_trade_usd || sized.expected_surplus_usd <= 0.0 {
                continue;
            }

            let label = format!("{}/{}", tok_in_cfg.symbol, tok_out_cfg.symbol);
            let use_onchain_sizing =
                world.shadow_mode != ShadowMode::Local && snap.taker_contract != [0u8; 20];
            let req = MooseQuoteRequest {
                request_id: self.next_request_id,
                epoch: world.chain.chain_epoch(),
                pair_label: label,
                pair_key,
                in_idx,
                out_idx,
                amount_in_raw,
                market_rate,
                extra_edge_bps: overlay.extra_edge_bps,
                allow_risk_credit: overlay.allow_risk_credit,
                max_risk_credit_bps: overlay.max_risk_credit_bps,
                taker_volume_buffer: world.cfg.taker.taker_volume_buffer,
                max_trade_usd,
                head: head.clone(),
                snap: Arc::clone(snap),
                live_prices: live_prices.clone(),
                use_onchain_sizing,
            };
            if best_req
                .as_ref()
                .is_none_or(|(best_s, _)| sized.expected_surplus_usd > *best_s)
            {
                best_req = Some((sized.expected_surplus_usd, req));
            }
        }

        if let Some((_score, req)) = best_req {
            self.in_flight_quote_id = Some(req.request_id);
            self.next_request_id = self.next_request_id.saturating_add(1);
            out.push(Action::RequestMooseQuote(req));
        }
    }

    fn on_moose_quote_ready(
        &mut self,
        world: &WorldState,
        resp: &MooseQuoteResponse,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) {
        if self.in_flight_quote_id == Some(resp.request_id) {
            self.in_flight_quote_id = None;
        }
        // Reject stale quotes from superseded epochs/forks immediately!
        if resp.epoch != world.chain.chain_epoch() {
            debug!(
                pair = %resp.pair_label,
                req_epoch = resp.epoch,
                cur_epoch = world.chain.chain_epoch(),
                "discarding Moose quote from superseded chain epoch"
            );
            return;
        }
        let Ok(quote) = &resp.result else {
            return;
        };
        let Some(head) = world.head() else {
            return;
        };
        let Some(snap) = world.pool() else {
            return;
        };
        if snap.paused || !snap.enabled || self.is_backed_off(world.now) {
            return;
        }

        let overlay = risk.evaluate_taker_policy(world);
        if overlay.halt_all_taking {
            return;
        }
        let compromised = risk.compute_compromised_categories(world);
        let in_idx = resp.in_idx;
        let out_idx = resp.out_idx;
        if in_idx >= snap.token_count || out_idx >= snap.token_count {
            return;
        }
        let in_cat = usize::from(snap.tokens[in_idx].category);
        let out_cat = usize::from(snap.tokens[out_idx].category);
        if compromised.get(in_cat).copied().unwrap_or(false)
            || compromised.get(out_cat).copied().unwrap_or(false)
            || overlay.is_category_blocked(in_cat)
            || overlay.is_category_blocked(out_cat)
            || !overlay.taker_sides_allowed(world, snap, in_idx, out_idx)
        {
            return;
        }

        let mut live_prices = world.live_token_prices_usd(snap);
        if let Some(overrides) = &overlay.valuation_overrides_usd {
            for (dst, ov) in live_prices.iter_mut().zip(overrides.iter()) {
                if ov.is_some() {
                    *dst = *ov;
                }
            }
        }
        let (Some(price_in), Some(price_out)) = (live_prices[in_idx], live_prices[out_idx]) else {
            return;
        };
        let Some(mon_usd) = snap.tokens.iter().enumerate().find_map(|(i, t)| {
            (t.address == world.wmon).then(|| live_prices[i]).flatten()
        }) else {
            return;
        };

        // Re-evaluate Maker-consistent reservation floor against CURRENT post-HTTP WorldState!
        let Some(req) = evaluate_taker_required_out(
            snap,
            &live_prices,
            in_idx,
            out_idx,
            quote.amount_in_raw,
            overlay.extra_edge_bps,
            overlay.allow_risk_credit,
            overlay.max_risk_credit_bps,
        ) else {
            return;
        };
        let expected_surplus_usd = quote.expected_net_out_human * price_out - req.required_out_usd;
        if !expected_surplus_usd.is_finite() || expected_surplus_usd <= 0.0 {
            return;
        }

        // Check if onchain marks diverged from live Monte marks -> require atomic price bundling.
        let prices_match = snap.tokens[in_idx]
            .price_usd
            .is_some_and(|p| ((p - price_in).abs() / price_in) < 5e-5)
            && snap.tokens[out_idx]
                .price_usd
                .is_some_and(|p| ((p - price_out).abs() / price_out) < 5e-5);
        let requires_bundled_prices = !prices_match;
        let bundled_price_plan = if world.shadow_mode == ShadowMode::Off {
            risk.evaluate_maker_prices(world).ok()
        } else {
            None
        };
        if requires_bundled_prices
            && world.shadow_mode == ShadowMode::Off
            && bundled_price_plan.is_none()
        {
            return;
        }

        let lookahead = world.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let default_target = head.block_number.saturating_add(lookahead);
        let min_pga_tip_wei = compute_priority_fee(
            head.base_fee_wei,
            world.cfg.gas.priority_fee_pct_of_base_fee,
            world.cfg.gas.min_priority_fee_gwei,
        );
        let wrapper_overhead = world.cfg.cadence.fastlane.gas_overhead;
        let bundles = bundled_price_plan.is_some();
        let gas_for = |fl: bool| {
            compute_taker_outer_gas_limit(
                quote.est_tx_gas,
                quote.est_execution_gas,
                wrapper_overhead,
                fl,
                bundles,
            )
        };
        let default_fl = world.cfg.cadence.fastlane.enabled
            && scheduler
                .is_fastlane_enabled(world, default_target)
                .or_else(|| world.is_fastlane_enabled(default_target))
                == Some(true);
        let mut outer_gas_limit = gas_for(default_fl);
        let mut decision = pricer.price_taker(
            world,
            &resp.pair_label,
            default_target,
            TakerFireInputs {
                expected_surplus_usd,
                outer_gas_limit,
                base_fee_wei: head.base_fee_wei,
                mon_usd,
                required_surplus_gas_multiplier: world.cfg.taker.required_surplus_gas_multiplier,
                min_net_surplus_usd: world.cfg.taker.min_net_surplus_usd,
                fastlane_available: default_fl,
                fastlane_bid_pct: world.cfg.taker.fastlane_bid_pct,
                pga_tip_pct: world.cfg.taker.pga_tip_pct,
                max_fastlane_bid_mon: world.cfg.taker.max_fastlane_bid_mon,
                max_pga_tip_mon: world.cfg.taker.max_pga_tip_mon,
                min_pga_priority_fee_wei: min_pga_tip_wei,
            },
        );
        let cooldown = Duration::from_millis(world.cfg.taker.cooldown_ms);
        let in_cooldown = self.is_in_cooldown(resp.pair_key, world.now, cooldown);
        let sched = scheduler.decide_taker(
            world,
            &resp.pair_label,
            expected_surplus_usd,
            decision.net_surplus_usd,
            in_cooldown,
            self.is_backed_off(world.now),
        );
        if !sched.allow_send {
            return;
        }
        if sched.target_block != default_target {
            let re_fl = world.cfg.cadence.fastlane.enabled
                && scheduler
                    .is_fastlane_enabled(world, sched.target_block)
                    .or_else(|| world.is_fastlane_enabled(sched.target_block))
                    == Some(true);
            outer_gas_limit = gas_for(re_fl);
            decision = pricer.price_taker(
                world,
                &resp.pair_label,
                sched.target_block,
                TakerFireInputs {
                    expected_surplus_usd,
                    outer_gas_limit,
                    base_fee_wei: head.base_fee_wei,
                    mon_usd,
                    required_surplus_gas_multiplier: world
                        .cfg
                        .taker
                        .required_surplus_gas_multiplier,
                    min_net_surplus_usd: world.cfg.taker.min_net_surplus_usd,
                    fastlane_available: re_fl,
                    fastlane_bid_pct: world.cfg.taker.fastlane_bid_pct,
                    pga_tip_pct: world.cfg.taker.pga_tip_pct,
                    max_fastlane_bid_mon: world.cfg.taker.max_fastlane_bid_mon,
                    max_pga_tip_mon: world.cfg.taker.max_pga_tip_mon,
                    min_pga_priority_fee_wei: min_pga_tip_wei,
                },
            );
        }
        if !decision.should_fire {
            return;
        }

        out.push(Action::ExecuteTaker(Box::new(TakerAction {
            pair_label: resp.pair_label.clone(),
            pair_key: resp.pair_key,
            tokens_touched: vec![resp.pair_key.0, resp.pair_key.1],
            amount_in_raw: quote.amount_in_raw,
            planned_min_amount_out_raw: req.min_amount_out_raw.max(quote.planned_min_amount_out_raw),
            expected_gross_out_human: quote.expected_gross_out_human,
            expected_net_out_human: quote.expected_net_out_human,
            protocol_fee_usd: quote.protocol_fee_usd,
            expected_surplus_usd,
            decision,
            outer_gas_limit,
            taker_gas_limit: 0,
            access_list: Vec::new(),
            send_at: sched.send_at,
            bid_funded_by_contract: false,
            sender_tier: SenderTier::Any,
            taker_calldata: quote.taker_calldata.clone(),
            used_onchain_sizing: quote.used_onchain_sizing,
            target_block: sched.target_block,
            valid_until_block: sched.valid_until_block,
            min_pga_tip_wei,
            bundled_price_plan,
            requires_bundled_prices,
        })));
    }

    fn on_attempt_dispatched(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.last_fire.insert(pair_key, now);
    }

    fn on_dispatch_error(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.last_fire.insert(pair_key, now);
        self.record_failure(now);
    }

    fn on_tx_confirmed(&mut self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool, now: Instant) {
        if succeeded {
            self.consecutive_failures = 0;
            self.backoff_until = None;
            self.last_fire.insert(pair_key, now);
        } else {
            self.record_failure(now);
        }
    }
}
