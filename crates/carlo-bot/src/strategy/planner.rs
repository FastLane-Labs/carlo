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
use carlo_core::execution::compute_priority_fee;
use carlo_core::taker::{
    TakerFireInputs, TakerSizingParams, compute_taker_outer_gas_limit,
    evaluate_taker_required_out, moose_modeled_output_human, quantize_xstock_representable_amount,
    size_taker_swap_local,
};
use carlo_core::wire::{parse_address, patch_moose_taker_swap_calldata};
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

#[derive(Clone, Copy, Debug)]
struct PendingQuoteMeta {
    request_id: u64,
    epoch: u64,
    registry_generation: u32,
    pair_key: ([u8; 20], [u8; 20]),
    amount_in_raw: u128,
}

/// Built-in Moose taker planner: zero-lock local scoring + async quote fetch + synchronous
/// post-quote re-validation & optional atomic `executeTakerWithPrices` bundling.
#[derive(Default)]
pub struct MooseTakerPlanner {
    next_request_id: u64,
    in_flight_quotes: HashMap<([u8; 20], [u8; 20]), PendingQuoteMeta>,
    committed_epoch: u64,
    committed_in_raw: HashMap<[u8; 20], u128>,
    max_concurrent_quotes: Option<usize>,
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
            in_flight_quotes: HashMap::new(),
            committed_epoch: 0,
            committed_in_raw: HashMap::new(),
            max_concurrent_quotes: None,
            last_fire: HashMap::new(),
            consecutive_failures: 0,
            backoff_until: None,
            backoff_base_ms: backoff_base_ms.max(100),
            backoff_max_ms: backoff_max_ms.max(1_000),
        }
    }

    #[inline]
    fn sync_epoch_reservations(&mut self, cur_epoch: u64) {
        self.in_flight_quotes
            .retain(|_, meta| meta.epoch == cur_epoch);
        if self.committed_epoch != cur_epoch {
            self.committed_epoch = cur_epoch;
            self.committed_in_raw.clear();
        }
    }

    #[inline]
    fn reserved_input_raw(&self, token_in: [u8; 20], cur_epoch: u64) -> u128 {
        let mut total = if self.committed_epoch == cur_epoch {
            self.committed_in_raw.get(&token_in).copied().unwrap_or(0)
        } else {
            0
        };
        for meta in self.in_flight_quotes.values() {
            if meta.epoch == cur_epoch && meta.pair_key.0 == token_in {
                total = total.saturating_add(meta.amount_in_raw);
            }
        }
        total
    }

    /// Overrides `taker.max_concurrent_quotes` for parallel multi-pair Moose quote fetches.
    pub fn with_max_concurrent_quotes(mut self, max: usize) -> Self {
        self.max_concurrent_quotes = Some(max.max(1));
        self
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
        let cur_epoch = world.chain.chain_epoch();
        self.sync_epoch_reservations(cur_epoch);
        let max_quotes = self
            .max_concurrent_quotes
            .unwrap_or(world.cfg.taker.max_concurrent_quotes)
            .max(1);
        if self.in_flight_quotes.len() >= max_quotes {
            return;
        }
        if !self.is_enabled(world) || self.is_backed_off(world.now) {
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

        let mut best_req: Option<(f64, MooseQuoteRequest)> = None;

        for (pair_idx, pair_cfg) in world.cfg.taker.pairs.iter().enumerate() {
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
            if self.in_flight_quotes.contains_key(&pair_key)
                || self.is_in_cooldown(pair_key, world.now, cooldown)
            {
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
            let pair_min_trade_usd = pair_cfg
                .min_trade_usd
                .unwrap_or(world.cfg.taker.min_trade_usd);
            let reserved_in = self.reserved_input_raw(addr_in, cur_epoch);
            let avail_in_raw = snap.tokens[in_idx]
                .physical_balance
                .saturating_sub(reserved_in);
            if avail_in_raw == 0 {
                continue;
            }
            let avail_in_usd = ((avail_in_raw as f64)
                / 10f64.powi(i32::from(snap.tokens[in_idx].decimals)))
                * price_in;
            let pair_max_trade_usd = (pair_cfg
                .max_trade_usd
                .unwrap_or(world.cfg.taker.max_trade_usd)
                * overlay.max_trade_notional_scale)
                .min(avail_in_usd);
            if !pair_max_trade_usd.is_finite()
                || pair_max_trade_usd <= 0.0
                || pair_max_trade_usd < pair_min_trade_usd
            {
                continue;
            }
            let pair_volume_buffer = pair_cfg
                .taker_volume_buffer
                .unwrap_or(world.cfg.taker.taker_volume_buffer);

            let Some(market_rate) = world.resolve_pair_market_rate_idx(pair_idx) else {
                continue;
            };
            let Some(depth) = world.fresh_moose_depth(pair_key) else {
                continue;
            };
            if depth.depth.lanes.is_empty() {
                continue;
            }

            let sizing = size_taker_swap_local(
                snap,
                &live_prices,
                &depth.depth.lanes,
                &TakerSizingParams {
                    token_in_idx: in_idx,
                    token_out_idx: out_idx,
                    market_rate,
                    volume_buffer: pair_volume_buffer,
                    min_trade_usd: pair_min_trade_usd,
                    max_trade_usd: pair_max_trade_usd,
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
            if notional_usd < pair_min_trade_usd
                || notional_usd > pair_max_trade_usd * (1.0 + 1e-6)
                || sized.expected_surplus_usd <= 0.0
            {
                continue;
            }

            let label = format!("{}/{}", tok_in_cfg.symbol, tok_out_cfg.symbol);
            let use_onchain_sizing = world.cfg.taker.use_onchain_sizing_call
                && world.shadow_mode != ShadowMode::Local
                && snap.taker_contract != [0u8; 20];
            let req = MooseQuoteRequest {
                request_id: self.next_request_id,
                epoch: world.chain.chain_epoch(),
                registry_generation: snap.registry_generation,
                pair_label: label,
                pair_key,
                in_idx,
                out_idx,
                amount_in_raw,
                market_rate,
                extra_edge_bps: overlay.extra_edge_bps,
                allow_risk_credit: overlay.allow_risk_credit,
                max_risk_credit_bps: overlay.max_risk_credit_bps,
                taker_volume_buffer: pair_volume_buffer,
                min_trade_usd: pair_min_trade_usd,
                max_trade_usd: pair_max_trade_usd,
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
            self.in_flight_quotes.insert(
                req.pair_key,
                PendingQuoteMeta {
                    request_id: req.request_id,
                    epoch: req.epoch,
                    registry_generation: req.registry_generation,
                    pair_key: req.pair_key,
                    amount_in_raw: req.amount_in_raw,
                },
            );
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
        if let Some(meta) = self.in_flight_quotes.get(&resp.pair_key).copied() {
            if meta.request_id == resp.request_id {
                self.in_flight_quotes.remove(&resp.pair_key);
                if meta.pair_key != resp.pair_key
                    || world
                        .pool()
                        .is_some_and(|s| s.registry_generation != meta.registry_generation)
                {
                    return;
                }
            } else {
                // Ignore unsolicited or older quote while a newer request is in flight for this pair.
                return;
            }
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
        // Reject quotes whose simulation block has been superseded by a newer same-epoch depth
        // snapshot (e.g. external liquidity collapsed between quote request and response).
        if let Some(q_depth) = quote.depth.as_deref()
            && let Some(cached) = world.fresh_moose_depth(resp.pair_key)
            && cached.depth.simulation_block > 0
            && (q_depth.simulation_block == 0
                || q_depth.simulation_block < cached.depth.simulation_block)
        {
            debug!(
                pair = %resp.pair_label,
                quote_block = q_depth.simulation_block,
                cached_block = cached.depth.simulation_block,
                "discarding Moose quote superseded by newer cached depth block"
            );
            return;
        }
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
        // Guard against registry compaction / token slot reassignment during HTTP flight!
        if snap.tokens[in_idx].address != resp.pair_key.0
            || snap.tokens[out_idx].address != resp.pair_key.1
        {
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

        // Resolve matching configured pair and re-check LIVE market rate & effective limits!
        let pair_cfg = world.cfg.taker.pairs.iter().find(|p| {
            let a_in = world
                .cfg
                .find_token_config(&p.token_in)
                .and_then(|t| parse_address(&t.address).ok());
            let a_out = world
                .cfg
                .find_token_config(&p.token_out)
                .and_then(|t| parse_address(&t.address).ok());
            a_in == Some(resp.pair_key.0) && a_out == Some(resp.pair_key.1)
        });
        let Some(pair_cfg) = pair_cfg else {
            return;
        };
        let Some(live_market_rate) = world.resolve_pair_market_rate(pair_cfg) else {
            debug!(
                pair = %resp.pair_label,
                "discarding Moose quote: live market rate invalidated while quote was in flight"
            );
            return;
        };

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
        let pair_min_trade_usd = pair_cfg
            .min_trade_usd
            .unwrap_or(world.cfg.taker.min_trade_usd);
        let pair_max_trade_usd = pair_cfg
            .max_trade_usd
            .unwrap_or(world.cfg.taker.max_trade_usd)
            * overlay.max_trade_notional_scale;
        let in_scale = 10f64.powi(i32::from(snap.tokens[in_idx].decimals));
        let in_human = (quote.amount_in_raw as f64) / in_scale;
        let notional_usd = in_human * price_in;
        if !pair_max_trade_usd.is_finite()
            || pair_max_trade_usd < pair_min_trade_usd
            || notional_usd < pair_min_trade_usd
            || notional_usd > pair_max_trade_usd * (1.0 + 1e-6)
        {
            return;
        }

        // Resolve MON USD price via pre-resolved `taker.mon_valuation_key` slot, else WMON token.
        let Some(mon_usd) = world.resolve_taker_mon_usd(snap, &live_prices) else {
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

        // Reprice expected output against the CURRENT live market rate & latest lanes!
        let active_lanes = quote
            .depth
            .as_deref()
            .map(|d| d.lanes.as_slice())
            .filter(|l| !l.is_empty())
            .or_else(|| {
                world
                    .fresh_moose_depth(resp.pair_key)
                    .map(|d| d.depth.lanes.as_slice())
            });
        let (expected_gross_out_human, expected_net_out_human) = match active_lanes {
            Some(lanes) if !lanes.is_empty() => {
                let gross = moose_modeled_output_human(in_scale, live_market_rate, lanes, in_human);
                let fee_human = (quote.protocol_fee_usd / price_out).max(0.0);
                (gross, (gross - fee_human).max(0.0))
            }
            _ => (quote.expected_gross_out_human, quote.expected_net_out_human),
        };
        let expected_surplus_usd = expected_net_out_human * price_out - req.required_out_usd;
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
        if requires_bundled_prices && !world.cfg.taker.bundle_fresh_prices {
            return;
        }
        let bundled_price_plan =
            if world.shadow_mode == ShadowMode::Off && world.cfg.taker.bundle_fresh_prices {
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
        let wrapper_overhead = world.cfg.taker.wrapper_gas_overhead;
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

        let cur_epoch = world.chain.chain_epoch();
        self.sync_epoch_reservations(cur_epoch);
        // Guard against concurrent/same-epoch quotes sharing an input token overspending balance.
        let other_reserved = self.reserved_input_raw(resp.pair_key.0, cur_epoch);
        if quote.amount_in_raw.saturating_add(other_reserved)
            > snap.tokens[in_idx].physical_balance
        {
            debug!(
                pair = %resp.pair_label,
                amount_in_raw = quote.amount_in_raw,
                other_reserved,
                balance = snap.tokens[in_idx].physical_balance,
                "discarding Moose quote: concurrent same-epoch swaps exceed available input balance"
            );
            return;
        }

        // Embed the final post-quote floor & policy extra spread directly into `taker_calldata`!
        let final_min_out = req.min_amount_out_raw.max(quote.planned_min_amount_out_raw);
        let extra_spread_units = (overlay.extra_edge_bps * 100.0)
            .round()
            .clamp(0.0, u64::MAX as f64) as u64;
        let final_taker_calldata = patch_moose_taker_swap_calldata(
            &quote.taker_calldata,
            extra_spread_units,
            final_min_out,
        );

        let sender_tier = pricer.taker_sender_tier(world, &resp.pair_label, &decision);
        let bid_funded_by_contract =
            pricer.taker_bid_funded_by_contract(world, &resp.pair_label, &decision);

        let entry = self.committed_in_raw.entry(resp.pair_key.0).or_insert(0);
        *entry = entry.saturating_add(quote.amount_in_raw);

        out.push(Action::ExecuteTaker(Box::new(TakerAction {
            client_tag: 0,
            pair_label: resp.pair_label.clone(),
            pair_key: resp.pair_key,
            tokens_touched: vec![resp.pair_key.0, resp.pair_key.1],
            amount_in_raw: quote.amount_in_raw,
            planned_min_amount_out_raw: final_min_out,
            expected_gross_out_human,
            expected_net_out_human,
            protocol_fee_usd: quote.protocol_fee_usd,
            expected_surplus_usd,
            decision,
            outer_gas_limit,
            taker_gas_limit: 0,
            access_list: Vec::new(),
            send_at: sched.send_at,
            bid_funded_by_contract,
            sender_tier,
            taker_calldata: final_taker_calldata,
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
