//! Pure synchronous [`TakerPlanner`] sub-trait and built-in [`MooseTakerPlanner`].
//!
//! Zero `.await` and zero HTTP round-trips inside planning:
//! - Direct DEX/CLOB planners compute calldata synchronously from `&WorldState` and emit
//!   `Action::ExecuteTaker` / `Action::ExecuteTakerBatch` in microseconds.
//! - [`MooseTakerPlanner`] consumes Moose's signed, size-independent executable `DirectPlan`
//!   snapshots streamed via `POST /v1/depth/stream` (`world.moose_depths`), sizes the optimal
//!   input locally, validates anchor/deadline/reorg safety and `SurplusFee` economics, assembles
//!   `PropAMMMooseTaker.executeMooseSwapCalldata(MooseAggregator.swapDirect(trade, planSig97), ...)`
//!   from pre-encoded ABI tails. Maker scheduling is independent of conditional price writes.

use super::pricer::ExecutionPricer;
use super::risk::{RiskPolicy, TakerPolicyOverlay};
use super::scheduler::SendScheduler;
use crate::moose::{MooseExecutablePlan, estimate_signed_baseline_human};
use crate::planning::PricePlan;
use crate::protocol::{Action, ActionBuf, TakerAction};
use crate::world::{CachedPairDepth, WorldReadView, WorldState};
use carlo_core::chain_feed::ChainBlockHead;
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::execution::{ActionRejectReason, compute_priority_fee};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::{
    MONAD_MAX_TX_GAS, MOOSE_MAX_ANCHOR_LAG_BLOCKS, RouteGasModel, TakerFireDecision,
    TakerFireInputs, TakerPayment, TakerSizingParams, estimate_moose_surplus_fee_human,
    evaluate_taker_required_out, moose_modeled_output_human, prague_calldata_floor_gas,
    size_taker_swap_local_with_limit,
};
use carlo_core::wire::{
    encode_moose_taker_swap_calldata, parse_address, patch_moose_taker_swap_min_out_in_place,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

/// Pluggable synchronous Taker opportunity planner used by [`super::StandardStrategy`].
pub trait TakerPlanner: 'static {
    fn name(&self) -> &'static str;

    fn is_enabled(&self, world: &WorldState) -> bool;

    /// Evaluates current `&WorldState` for taker opportunities (called on blocks, signal updates,
    /// and timer ticks).
    fn plan(
        &mut self,
        world: &WorldState,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    );

    /// Evaluates a single direction whose Moose executable depth plan just updated.
    ///
    /// Defaults to [`TakerPlanner::plan`] for backwards compatibility with custom planners;
    /// [`MooseTakerPlanner`] overrides this to perform an O(1) direction-specific check without
    /// scanning unrelated configured pairs or running Maker logic.
    fn on_depth_updated(
        &mut self,
        world: &WorldState,
        _pair: ([u8; 20], [u8; 20]),
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) {
        self.plan(world, risk, pricer, scheduler, out);
    }

    fn on_attempt_dispatched(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_dispatch_error(&mut self, _pair_key: ([u8; 20], [u8; 20]), _now: Instant) {}
    fn on_tx_confirmed(&mut self, _pair_key: ([u8; 20], [u8; 20]), _succeeded: bool, _now: Instant) {
    }
    /// Block- and epoch-aware confirmation callback invoked when a taker transaction is confirmed
    /// onchain (`block_number = Some(blk)`) or times out awaiting a receipt (`block_number = None`).
    ///
    /// Defaults to [`Self::on_tx_confirmed`] for backwards compatibility with custom planners.
    fn on_tx_confirmed_at_block(
        &mut self,
        pair_key: ([u8; 20], [u8; 20]),
        succeeded: bool,
        _block_number: Option<u64>,
        _chain_epoch: u64,
        now: Instant,
    ) {
        self.on_tx_confirmed(pair_key, succeeded, now);
    }
    /// Invoked synchronously when Core rejects an emitted taker action before broadcast (e.g.
    /// insufficient sender balance, EOA exhaustion, pool pause/shadow mode, expired block).
    fn on_action_rejected(
        &mut self,
        _client_tag: u64,
        _reason: ActionRejectReason,
        _now: Instant,
    ) {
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

#[derive(Clone, Debug)]
struct ResolvedTakerPair {
    pair_idx: usize,
    pair_key: ([u8; 20], [u8; 20]),
    label: String,
    cached_in_idx: Option<usize>,
    cached_out_idx: Option<usize>,
}

struct PlannedCandidate {
    pair_label: String,
    pair_key: ([u8; 20], [u8; 20]),
    amount_in_raw: u128,
    min_amount_out_raw: u128,
    price_out: f64,
    out_scale: f64,
    expected_gross_out_human: f64,
    expected_net_out_human: f64,
    protocol_fee_usd: f64,
    expected_surplus_usd: f64,
    taker_calldata: Vec<u8>,
    target_block: u64,
    valid_until_block: u64,
    send_at: Option<Instant>,
    unbundled: Option<(TakerFireDecision, u64, u64)>,
    min_pga_tip_wei: u128,
    category_room_usd: f64,
    category_growth_usd: f64,
    input_idx: usize,
    output_idx: usize,
    outer_gas_limit: u64,
    decision: TakerFireDecision,
    bundled_price_plan: Option<PricePlan>,
    requires_bundled_prices: bool,
}

struct PrecomputedPairSizing {
    slot: usize,
    in_idx: usize,
    out_idx: usize,
    in_cat: usize,
    out_cat: usize,
    price_out: f64,
    out_scale: f64,
    notional_usd: f64,
    amount_in_raw: u128,
    min_amount_out_raw: u128,
    expected_gross_out_human: f64,
    expected_net_out_human: f64,
    protocol_fee_usd: f64,
    expected_surplus_usd: f64,
    anchor_block_number: u64,
    anchor_end: u64,
    execution_gas: u32,
    taker_calldata: Vec<u8>,
    moose_tx_gas: u64,
    pre_engine_buffer_gas: u64,
    output_category_room_usd: f64,
}

/// Pure, lock-free per-pair sizing, reservation-floor, SurplusFee, gas-band, and ABI calldata
/// computation safe to execute concurrently across [`carlo_core::compute::ComputePool`] workers.
#[allow(clippy::too_many_arguments)]
fn precompute_pair_sizing(
    slot: usize,
    entry: &ResolvedTakerPair,
    view: &WorldReadView<'_>,
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    overlay: &TakerPolicyOverlay,
    live_prices: &[Option<f64>],
    shared_depth: bool,
    prevalidated: Option<(f64, &CachedPairDepth, &MooseExecutablePlan)>,
) -> Option<PrecomputedPairSizing> {
    let pair_idx = entry.pair_idx;
    let pair_key = entry.pair_key;
    let in_idx = entry
        .cached_in_idx
        .filter(|&i| i < snap.tokens.len() && snap.tokens[i].address == pair_key.0)
        .or_else(|| snap.tokens.iter().position(|t| t.address == pair_key.0))?;
    let out_idx = entry
        .cached_out_idx
        .filter(|&i| i < snap.tokens.len() && snap.tokens[i].address == pair_key.1)
        .or_else(|| snap.tokens.iter().position(|t| t.address == pair_key.1))?;
    if in_idx == out_idx {
        return None;
    }

    let in_cat = usize::from(snap.tokens[in_idx].category);
    let out_cat = usize::from(snap.tokens[out_idx].category);
    if overlay.is_category_blocked(in_cat) || overlay.is_category_blocked(out_cat) {
        return None;
    }
    if view.cfg.runtime.taker_side_controls {
        let max_age = std::time::Duration::from_millis(view.cfg.risk.stale_valuation_ms);
        let in_ct = view.cfg.find_token_by_address(&snap.tokens[in_idx].address);
        let out_ct = view.cfg.find_token_by_address(&snap.tokens[out_idx].address);
        let in_bits = crate::planning::allowed_side_bits(in_ct, view.signals, view.now, max_age);
        let out_bits = crate::planning::allowed_side_bits(out_ct, view.signals, view.now, max_age);
        if (in_bits & crate::signals::SIDE_ASK) == 0 || (out_bits & crate::signals::SIDE_BID) == 0 {
            return None;
        }
    }
    let (Some(price_in), Some(price_out)) = (live_prices[in_idx], live_prices[out_idx]) else {
        return None;
    };
    let pair_cfg = &view.cfg.taker.pairs[pair_idx];
    let pair_min_trade_usd = pair_cfg
        .min_trade_usd
        .unwrap_or(view.cfg.taker.min_trade_usd);
    let (market_rate, depth, plan) = match prevalidated {
        Some(validated) => validated,
        None => {
            let rate = view.resolve_pair_market_rate_idx(pair_idx)?;
            let (d, p) = view.fresh_executable_moose_depth(pair_key, std::time::Duration::MAX)?;
            (rate, d, p)
        }
    };
    if depth.depth.lanes.is_empty() {
        return None;
    }
    let anchor_end = plan
        .anchor_block_number
        .saturating_add(MOOSE_MAX_ANCHOR_LAG_BLOCKS);

    let avail_in_raw = snap.tokens[in_idx].physical_balance;
    let direction_max_in_raw = depth.depth.direction_max_input_raw();
    let effective_avail_in_raw =
        direction_max_in_raw.map_or(avail_in_raw, |cap| avail_in_raw.min(cap));
    if effective_avail_in_raw < 20 {
        return None;
    }
    let in_scale = 10f64.powi(i32::from(snap.tokens[in_idx].decimals));
    let avail_in_usd = ((effective_avail_in_raw as f64) / in_scale) * price_in;
    let pair_max_trade_usd = (pair_cfg
        .max_trade_usd
        .unwrap_or(view.cfg.taker.max_trade_usd)
        * overlay.max_trade_notional_scale)
        .min(avail_in_usd);
    if !pair_max_trade_usd.is_finite()
        || pair_max_trade_usd <= 0.0
        || pair_max_trade_usd < pair_min_trade_usd
    {
        return None;
    }
    let pair_volume_buffer = pair_cfg
        .taker_volume_buffer
        .unwrap_or(view.cfg.taker.taker_volume_buffer);

    if !overlay.extra_edge_bps.is_finite()
        || overlay.extra_edge_bps < 0.0
        || (overlay.extra_edge_bps * 100.).round() >= 1_000_000.
    {
        return None;
    }

    let extra_spread_units = (overlay.extra_edge_bps * 100.0)
        .round()
        .clamp(0.0, u64::MAX as f64) as u64;
    let effective_bps = snap
        .effective_taker_spread_units(extra_spread_units)
        .map_or(overlay.extra_edge_bps, |units| units as f64 / 100.0);
    let sized = size_taker_swap_local_with_limit(
        snap,
        live_prices,
        &depth.depth.lanes,
        &TakerSizingParams {
            token_in_idx: in_idx,
            token_out_idx: out_idx,
            market_rate,
            volume_buffer: pair_volume_buffer,
            min_trade_usd: pair_min_trade_usd,
            max_trade_usd: pair_max_trade_usd,
            extra_edge_bps: effective_bps,
            allow_risk_credit: overlay.allow_risk_credit,
            max_risk_credit_bps: overlay.max_risk_credit_bps,
        },
        effective_avail_in_raw,
    )?;
    let amount_in_raw = sized.buffered_amount_in_raw;
    if amount_in_raw < 20 {
        return None;
    }
    let in_human = (amount_in_raw as f64) / in_scale;
    let notional_usd = in_human * price_in;
    if notional_usd < pair_min_trade_usd {
        return None;
    }

    let req = evaluate_taker_required_out(
        snap,
        live_prices,
        in_idx,
        out_idx,
        amount_in_raw,
        effective_bps,
        overlay.allow_risk_credit,
        overlay.max_risk_credit_bps,
    )?;
    if req.min_amount_out_raw == 0 {
        return None;
    }

    let out_scale = 10f64.powi(i32::from(snap.tokens[out_idx].decimals));
    let expected_gross_out_human =
        moose_modeled_output_human(in_scale, market_rate, &depth.depth.lanes, in_human);
    let (fee, cap) = plan.surplus_fees?;
    let surplus_fee_human = if fee == 0 || cap == 0 {
        0.
    } else {
        let baseline_human = estimate_signed_baseline_human(
            &depth.depth.routes,
            snap.tokens[out_idx].decimals,
            amount_in_raw,
        )?;
        let trade_min_out_human = (req.min_amount_out_raw as f64) / out_scale;
        estimate_moose_surplus_fee_human(
            expected_gross_out_human,
            baseline_human,
            trade_min_out_human,
            fee,
            cap,
        )
    };
    let expected_net_out_human = (expected_gross_out_human - surplus_fee_human).max(0.0);
    let protocol_fee_usd = surplus_fee_human * price_out;
    let expected_surplus_usd = expected_net_out_human * price_out - req.required_out_usd;
    if !expected_surplus_usd.is_finite() {
        return None;
    }

    let _ = head;
    let execution_gas = depth.depth.execution_gas_for(
        amount_in_raw,
        view.cfg.taker.execution_gas_headroom_pct,
        view.cfg.taker.min_execution_gas,
        view.cfg.taker.max_execution_gas,
        shared_depth,
    )?;
    let swap_direct_data =
        plan.encode_swap_direct(amount_in_raw, req.min_amount_out_raw, execution_gas);
    let taker_calldata = encode_moose_taker_swap_calldata(
        &swap_direct_data,
        extra_spread_units,
        req.min_amount_out_raw,
    );
    let moose_tx_gas = plan.estimate_moose_tx_gas(u64::from(execution_gas), &swap_direct_data);

    Some(PrecomputedPairSizing {
        slot,
        in_idx,
        out_idx,
        in_cat,
        out_cat,
        price_out,
        out_scale,
        notional_usd,
        amount_in_raw,
        min_amount_out_raw: req.min_amount_out_raw,
        expected_gross_out_human,
        expected_net_out_human,
        protocol_fee_usd,
        expected_surplus_usd,
        anchor_block_number: plan.anchor_block_number,
        anchor_end,
        execution_gas,
        taker_calldata,
        moose_tx_gas,
        pre_engine_buffer_gas: plan.pre_engine_buffer_gas,
        output_category_room_usd: sized.output_category_room_usd,
    })
}

/// Distinguishes planner-generated action tags in lifecycle callbacks.
const MOOSE_TAKER_TAG_BASE: u64 = 1u64 << 62;

/// Built-in synchronous Moose taker planner: zero-lock local sizing + direct assembly of signed
/// executable `DirectPlan`s streamed via `POST /v1/depth/stream` + optional atomic
/// `executeTakerWithPrices` bundling.
pub struct MooseTakerPlanner {
    gas: RouteGasModel,
    next_action_tag: u64,
    resolved_cfg_ptr: usize,
    resolved_cfg_len: usize,
    resolved_pairs: Vec<ResolvedTakerPair>,
    pair_index: HashMap<([u8; 20], [u8; 20]), usize>,
}

impl Default for MooseTakerPlanner {
    fn default() -> Self {
        Self::new()
    }
}

impl MooseTakerPlanner {
    pub fn with_gas_model(mut self, gas: RouteGasModel) -> Self {
        self.gas = gas;
        self
    }
    pub fn new() -> Self {
        Self {
            gas: RouteGasModel::default(),
            next_action_tag: MOOSE_TAKER_TAG_BASE,
            resolved_cfg_ptr: 0,
            resolved_cfg_len: 0,
            resolved_pairs: Vec::new(),
            pair_index: HashMap::new(),
        }
    }

    #[inline]
    fn alloc_action_tag(&mut self) -> u64 {
        let mut tag = self.next_action_tag.max(MOOSE_TAKER_TAG_BASE);
        self.next_action_tag = tag.wrapping_add(1).max(MOOSE_TAKER_TAG_BASE);
        if tag == 0 {
            tag = MOOSE_TAKER_TAG_BASE;
        }
        tag
    }

    fn ensure_pairs_resolved(&mut self, cfg: &Arc<BotConfig>) {
        let ptr = Arc::as_ptr(cfg) as usize;
        if self.resolved_cfg_ptr == ptr && self.resolved_cfg_len == cfg.taker.pairs.len() {
            return;
        }
        self.resolved_pairs.clear();
        self.pair_index.clear();
        for (pair_idx, pair_cfg) in cfg.taker.pairs.iter().enumerate() {
            let Some(tok_in_cfg) = cfg.find_token_config(&pair_cfg.token_in) else {
                continue;
            };
            let Some(tok_out_cfg) = cfg.find_token_config(&pair_cfg.token_out) else {
                continue;
            };
            let (Ok(addr_in), Ok(addr_out)) = (
                parse_address(&tok_in_cfg.address),
                parse_address(&tok_out_cfg.address),
            ) else {
                continue;
            };
            if addr_in == addr_out {
                continue;
            }
            let pair_key = (addr_in, addr_out);
            let slot = self.resolved_pairs.len();
            self.resolved_pairs.push(ResolvedTakerPair {
                pair_idx,
                pair_key,
                label: format!("{}/{}", tok_in_cfg.symbol, tok_out_cfg.symbol),
                cached_in_idx: None,
                cached_out_idx: None,
            });
            self.pair_index.entry(pair_key).or_insert(slot);
        }
        self.resolved_cfg_ptr = ptr;
        self.resolved_cfg_len = cfg.taker.pairs.len();
    }

    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn outer_gas_for(
        &self,
        moose_tx_gas: u64,
        execution_gas: u32,
        pre_engine_buffer_gas: u64,
        wrapper_overhead: u64,
        taker_calldata: &[u8],
        via_fastlane: bool,
        bundles_prices: bool,
    ) -> u64 {
        // A pricer may include a contingent bid into both 16-byte `u128` `minAmountOut`
        // fields (`minAmountOutFloor` + `Trade.minAmountOut`) in place after pricing. Budget the
        // exact worst-case zero->nonzero byte delta upfront so `TakerFireDecision`'s gas hurdle
        // and `max_allowed_tip_wei` remain valid for the final emitted calldata with zero
        // post-pricing gas bump.
        let (effective_moose_tx_gas, mutable_floor_zeros) = if via_fastlane
            && taker_calldata.len() >= 328
        {
            let floor_zeros = taker_calldata[84..100].iter().filter(|&&b| b == 0).count() as u64;
            let trade_zeros = taker_calldata[312..328].iter().filter(|&&b| b == 0).count() as u64;
            // In `compute_moose_swap_direct_tx_gas`, flipping `trade_zeros` bytes nonzero adds
            // at most `12 * trade_zeros` to intrinsic gas or `30 * trade_zeros` to the Prague
            // floor (`max` of the two branches is bounded above by `30 * trade_zeros`).
            (
                moose_tx_gas.saturating_add(trade_zeros.saturating_mul(30)),
                floor_zeros.saturating_add(trade_zeros),
            )
        } else {
            (moose_tx_gas, 0)
        };
        let base = self.gas.estimate(
            effective_moose_tx_gas,
            u64::from(execution_gas),
            pre_engine_buffer_gas,
            wrapper_overhead,
            via_fastlane,
            bundles_prices,
        );
        let extra_outer_bytes = (if bundles_prices {
            self.gas.bundle_bytes
        } else {
            self.gas.plain_bytes
        })
        .saturating_add(if via_fastlane {
            self.gas.auction_bytes
        } else {
            0
        });
        let floor = prague_calldata_floor_gas(taker_calldata, extra_outer_bytes)
            .saturating_add(mutable_floor_zeros.saturating_mul(30));
        base.max(floor).min(MONAD_MAX_TX_GAS)
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_precomputed_candidate(
        &self,
        pre: PrecomputedPairSizing,
        world: &WorldState,
        head: &ChainBlockHead,
        snap: &DecodedPoolSnapshot,
        mon_usd: f64,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        cached_bundled_plan: &mut Option<Option<PricePlan>>,
    ) -> Option<PlannedCandidate> {
        let entry = &self.resolved_pairs[pre.slot];
        let next = head.block_number.saturating_add(1);
        let sched = scheduler.decide_taker(
            world,
            &entry.label,
            pre.expected_surplus_usd,
            next.max(pre.anchor_block_number.saturating_add(1))..=pre.anchor_end,
        );
        if !sched.allow_send {
            return None;
        }
        let target_block = sched
            .target_block
            .max(next)
            .max(pre.anchor_block_number.saturating_add(1));
        let mut valid_until_block = sched.valid_until_block.min(pre.anchor_end);
        if target_block > valid_until_block {
            return None;
        }
        let posted = u64::from(snap.posted_block);
        let requires_bundled_prices = posted == 0
            || posted > target_block
            || snap.max_age == 0
            || target_block > posted.saturating_add(u64::from(snap.max_age))
            || [pre.in_idx, pre.out_idx].iter().any(|&i| {
                !snap.tokens[i]
                    .price_usd
                    .is_some_and(|p| p.is_finite() && p > 0.0)
            });
        let payload_end = head
            .block_number
            .saturating_add(u64::from(world.cfg.cadence.max_price_tx_age_blocks));
        let mut bundled_price_plan = if world.shadow_mode == ShadowMode::Off
            && (requires_bundled_prices || world.cfg.taker.bundle_fresh_prices)
            && target_block <= payload_end
            && world.publications.next_price_sequence_for(snap).is_some()
        {
            cached_bundled_plan
                .get_or_insert_with(|| risk.evaluate_maker_prices(world).ok())
                .clone()
        } else {
            None
        };
        if requires_bundled_prices
            && world.shadow_mode == ShadowMode::Off
            && bundled_price_plan.is_none()
        {
            return None;
        }

        let min_pga_tip_wei = compute_priority_fee(
            head.base_fee_wei,
            world.cfg.gas.priority_fee_pct_of_base_fee,
            world.cfg.gas.min_priority_fee_gwei,
        );
        let bundles = bundled_price_plan.is_some();
        let fl_available = world.cfg.cadence.fastlane.enabled
            && scheduler
                .is_fastlane_enabled(world, target_block)
                .or_else(|| world.is_fastlane_enabled(target_block))
                == Some(true);
        let gas_for = |via_fastlane, bundled| {
            self.outer_gas_for(
                pre.moose_tx_gas,
                pre.execution_gas,
                pre.pre_engine_buffer_gas,
                world.cfg.taker.wrapper_gas_overhead,
                &pre.taker_calldata,
                via_fastlane,
                bundled,
            )
        };
        let pair_label = entry.label.clone();
        let mut price = |bundled| {
            let direct_gas = gas_for(false, bundled);
            let auction_gas = if fl_available {
                gas_for(true, bundled)
            } else {
                direct_gas
            };
            let decision = pricer.price_taker_route(
                world,
                &pair_label,
                target_block,
                direct_gas,
                TakerFireInputs {
                    expected_surplus_usd: pre.expected_surplus_usd,
                    outer_gas_limit: auction_gas,
                    base_fee_wei: head.base_fee_wei,
                    mon_usd,
                    required_surplus_gas_multiplier: world
                        .cfg
                        .taker
                        .required_surplus_gas_multiplier,
                    min_net_surplus_usd: world.cfg.taker.min_net_surplus_usd,
                    fastlane_available: fl_available,
                    fastlane_bid_pct: world.cfg.taker.fastlane_bid_pct,
                    pga_tip_pct: world.cfg.taker.pga_tip_pct,
                    max_fastlane_bid_mon: world.cfg.taker.max_fastlane_bid_mon,
                    max_pga_tip_mon: world.cfg.taker.max_pga_tip_mon,
                    min_pga_priority_fee_wei: min_pga_tip_wei,
                },
            );
            let auction = matches!(decision.payment, TakerPayment::FastLane { .. });
            if !decision.should_fire || (!auction && pre.anchor_block_number >= next) {
                return None;
            }
            Some((decision, if auction { auction_gas } else { direct_gas }))
        };
        let preferred = price(bundles);
        let mut unbundled = if bundles && !requires_bundled_prices {
            price(false).map(|(decision, gas)| (decision, gas, valid_until_block))
        } else {
            None
        };
        let (decision, outer_gas_limit) = match preferred {
            Some(quote) => {
                if bundles {
                    valid_until_block = valid_until_block.min(payload_end);
                }
                quote
            }
            None => {
                let (decision, gas, _) = unbundled.take()?;
                bundled_price_plan = None;
                (decision, gas)
            }
        };
        Some(PlannedCandidate {
            pair_label,
            pair_key: entry.pair_key,
            amount_in_raw: pre.amount_in_raw,
            min_amount_out_raw: pre.min_amount_out_raw,
            price_out: pre.price_out,
            out_scale: pre.out_scale,
            expected_gross_out_human: pre.expected_gross_out_human,
            expected_net_out_human: pre.expected_net_out_human,
            protocol_fee_usd: pre.protocol_fee_usd,
            expected_surplus_usd: pre.expected_surplus_usd,
            taker_calldata: pre.taker_calldata,
            min_pga_tip_wei,
            target_block,
            valid_until_block,
            send_at: sched.send_at,
            unbundled,
            category_room_usd: pre.output_category_room_usd,
            category_growth_usd: pre.expected_net_out_human * pre.price_out
                - if pre.in_cat == pre.out_cat {
                    pre.notional_usd
                } else {
                    0.
                },
            input_idx: pre.in_idx,
            output_idx: pre.out_idx,
            outer_gas_limit,
            decision,
            bundled_price_plan,
            requires_bundled_prices,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_pair_slot(
        &mut self,
        slot: usize,
        world: &WorldState,
        head: &ChainBlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        overlay: &TakerPolicyOverlay,
        live_prices: &[Option<f64>],
        mon_usd: f64,
        prevalidated: Option<(f64, &CachedPairDepth, &MooseExecutablePlan)>,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        cached_bundled_plan: &mut Option<Option<PricePlan>>,
    ) -> Option<PlannedCandidate> {
        let view = world.read_view();
        let pre = precompute_pair_sizing(
            slot,
            &self.resolved_pairs[slot],
            &view,
            head,
            snap,
            overlay,
            live_prices,
            self.gas.shared_depth,
            prevalidated,
        )?;
        let entry = &mut self.resolved_pairs[slot];
        entry.cached_in_idx = Some(pre.in_idx);
        entry.cached_out_idx = Some(pre.out_idx);
        self.finalize_precomputed_candidate(
            pre,
            world,
            head,
            snap,
            mon_usd,
            risk,
            pricer,
            scheduler,
            cached_bundled_plan,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build_action(
        &mut self,
        cand: PlannedCandidate,
        world: &WorldState,
        mon_usd: f64,
        pricer: &mut dyn ExecutionPricer,
    ) -> TakerAction {
        let decision = cand.decision;
        let mut taker_calldata = cand.taker_calldata;
        let final_min_out = pricer.taker_min_out(
            world,
            &decision,
            cand.min_amount_out_raw,
            mon_usd / cand.price_out * cand.out_scale,
        );
        if final_min_out != cand.min_amount_out_raw {
            let patched =
                patch_moose_taker_swap_min_out_in_place(&mut taker_calldata, final_min_out);
            debug_assert!(patched);
        }
        let sender_tier = pricer.taker_sender_tier(world, &cand.pair_label, &decision);
        let bid_funded_by_contract =
            pricer.taker_bid_funded_by_contract(world, &cand.pair_label, &decision);
        let unbundled = cand
            .unbundled
            .map(
                |(decision, gas_limit, valid_until_block)| crate::protocol::UnbundledTakerQuote {
                    min_out: pricer.taker_min_out(
                        world,
                        &decision,
                        cand.min_amount_out_raw,
                        mon_usd / cand.price_out * cand.out_scale,
                    ),
                    bid_funded_by_contract: pricer.taker_bid_funded_by_contract(
                        world,
                        &cand.pair_label,
                        &decision,
                    ),
                    sender_tier: pricer.taker_sender_tier(world, &cand.pair_label, &decision),
                    decision,
                    gas_limit,
                    valid_until_block,
                },
            );
        let client_tag = self.alloc_action_tag();
        TakerAction {
            client_tag,
            pair_label: cand.pair_label,
            pair_key: cand.pair_key,
            tokens_touched: vec![cand.pair_key.0, cand.pair_key.1],
            amount_in_raw: cand.amount_in_raw,
            planned_min_amount_out_raw: final_min_out,
            expected_gross_out_human: cand.expected_gross_out_human,
            expected_net_out_human: cand.expected_net_out_human,
            protocol_fee_usd: cand.protocol_fee_usd,
            expected_surplus_usd: cand.expected_surplus_usd,
            decision,
            outer_gas_limit: cand.outer_gas_limit,
            unbundled,
            auction_options: pricer.auction_options(world, true),
            taker_gas_limit: 0,
            access_list: Vec::new(),
            send_at: cand.send_at,
            bid_funded_by_contract,
            sender_tier,
            taker_calldata,
            target_block: cand.target_block,
            valid_until_block: cand.valid_until_block,
            min_pga_tip_wei: cand.min_pga_tip_wei,
            bundled_price_plan: cand.bundled_price_plan,
            requires_bundled_prices: cand.requires_bundled_prices,
        }
    }
}

impl TakerPlanner for MooseTakerPlanner {
    fn name(&self) -> &'static str {
        "moose-taker-planner"
    }

    fn is_enabled(&self, world: &WorldState) -> bool {
        world.cfg.taker.enabled
            && !world.cfg.taker.pairs.is_empty()
            && !(world.shadow_mode == ShadowMode::Off
                && world.pool().is_some_and(|p| p.shadow_mode))
    }

    fn on_depth_updated(
        &mut self,
        world: &WorldState,
        pair: ([u8; 20], [u8; 20]),
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) {
        if !self.is_enabled(world) {
            return;
        }
        self.ensure_pairs_resolved(&world.cfg);
        let Some(&slot) = self.pair_index.get(&pair) else {
            return;
        };
        let Some(head) = world.head() else {
            return;
        };
        let Some(snap) = world.pool() else {
            return;
        };
        if snap.paused || snap.token_count < 2 {
            return;
        }
        if world.shadow_mode == ShadowMode::Off && snap.taker_contract == [0u8; 20] {
            return;
        }
        let pair_idx = self.resolved_pairs[slot].pair_idx;
        let Some(market_rate) = world.resolve_pair_market_rate_idx(pair_idx) else {
            return;
        };
        let Some((depth, plan)) = world.fresh_executable_moose_depth(pair, std::time::Duration::MAX)
        else {
            return;
        };
        if depth.depth.lanes.is_empty() {
            return;
        }

        let overlay = risk.evaluate_taker_policy(world);
        if overlay.halt_all_taking {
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
        let Some(mon_usd) = world.resolve_taker_mon_usd(snap, &live_prices) else {
            return;
        };

        let mut cached_bundled_plan = None;
        if let Some(cand) = self.evaluate_pair_slot(
            slot,
            world,
            head,
            snap,
            &overlay,
            &live_prices,
            mon_usd,
            Some((market_rate, depth, plan)),
            risk,
            pricer,
            scheduler,
            &mut cached_bundled_plan,
        ) {
            out.push(Action::ExecuteTaker(Box::new(
                self.build_action(cand, world, mon_usd, pricer),
            )));
        }
    }

    fn plan(
        &mut self,
        world: &WorldState,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) {
        if !self.is_enabled(world) {
            return;
        }
        let Some(head) = world.head() else {
            return;
        };
        let Some(snap) = world.pool() else {
            return;
        };
        if snap.paused || snap.token_count < 2 {
            return;
        }
        if world.shadow_mode == ShadowMode::Off && snap.taker_contract == [0u8; 20] {
            return;
        }

        self.ensure_pairs_resolved(&world.cfg);
        if self.resolved_pairs.is_empty() {
            return;
        }

        let overlay = risk.evaluate_taker_policy(world);
        if overlay.halt_all_taking {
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
        let Some(mon_usd) = world.resolve_taker_mon_usd(snap, &live_prices) else {
            return;
        };

        let mut cached_bundled_plan = None;
        let mut candidates: Vec<PlannedCandidate> = Vec::new();
        let pair_count = self.resolved_pairs.len();
        if world.compute.is_parallel() && pair_count >= world.compute.parallel_min_batch() {
            // Refresh cached pool token indices once so parallel workers stay read-only.
            for entry in &mut self.resolved_pairs {
                if entry
                    .cached_in_idx
                    .is_none_or(|i| i >= snap.tokens.len() || snap.tokens[i].address != entry.pair_key.0)
                {
                    entry.cached_in_idx =
                        snap.tokens.iter().position(|t| t.address == entry.pair_key.0);
                }
                if entry
                    .cached_out_idx
                    .is_none_or(|i| i >= snap.tokens.len() || snap.tokens[i].address != entry.pair_key.1)
                {
                    entry.cached_out_idx =
                        snap.tokens.iter().position(|t| t.address == entry.pair_key.1);
                }
            }
            let view = world.read_view();
            let resolved = &self.resolved_pairs;
            let shared_depth = self.gas.shared_depth;
            let precomputed = world.compute.par_fold_reduce(
                pair_count,
                Vec::new,
                |acc, slot| {
                    if let Some(pre) = precompute_pair_sizing(
                        slot,
                        &resolved[slot],
                        &view,
                        head,
                        snap,
                        &overlay,
                        &live_prices,
                        shared_depth,
                        None,
                    ) {
                        acc.push(pre);
                    }
                },
                |mut a, b| {
                    a.extend(b);
                    a
                },
            );
            for pre in precomputed {
                if let Some(cand) = self.finalize_precomputed_candidate(
                    pre,
                    world,
                    head,
                    snap,
                    mon_usd,
                    risk,
                    pricer,
                    scheduler,
                    &mut cached_bundled_plan,
                ) {
                    candidates.push(cand);
                }
            }
        } else {
            for slot in 0..pair_count {
                if let Some(cand) = self.evaluate_pair_slot(
                    slot,
                    world,
                    head,
                    snap,
                    &overlay,
                    &live_prices,
                    mon_usd,
                    None,
                    risk,
                    pricer,
                    scheduler,
                    &mut cached_bundled_plan,
                ) {
                    candidates.push(cand);
                }
            }
        }
        if candidates.is_empty() {
            return;
        }
        if candidates.len() == 1 {
            out.push(Action::ExecuteTaker(Box::new(self.build_action(
                candidates.pop().unwrap(),
                world,
                mon_usd,
                pricer,
            ))));
            return;
        }
        candidates.sort_by(|a, b| {
            b.decision
                .net_surplus_usd
                .total_cmp(&a.decision.net_surplus_usd)
        });
        let mut spent = [0u128; carlo_core::wire::MAX_TOKENS];
        let mut growth = [0f64; carlo_core::wire::MAX_TOKENS];
        let mut received = [0u128; carlo_core::wire::MAX_TOKENS];
        let mut batch = Vec::with_capacity(candidates.len());
        for cand in candidates {
            let i = cand.input_idx;
            let j = cand.output_idx;
            let amount = (cand.expected_net_out_human * cand.out_scale).ceil() as u128;
            // Reserve only competing claims in this batch. No pair lock survives a planning pass.
            let cat = usize::from(snap.tokens[j].category);
            if growth[cat] + cand.category_growth_usd > cand.category_room_usd
                || cand.amount_in_raw > snap.tokens[i].physical_balance.saturating_sub(spent[i])
                || (received[j] > 0
                    && amount
                        > snap
                            .token_cap_raw(j)
                            .saturating_sub(snap.tokens[j].physical_balance)
                            .saturating_sub(received[j]))
            {
                continue;
            }
            growth[cat] += cand.category_growth_usd.max(0.);
            spent[i] += cand.amount_in_raw;
            received[j] = received[j].saturating_add(amount);
            batch.push(self.build_action(cand, world, mon_usd, pricer));
        }
        if !batch.is_empty() {
            out.push(Action::ExecuteTakerBatch(batch));
        }
    }
}
