//! Pure synchronous [`TakerPlanner`] sub-trait and built-in [`MooseTakerPlanner`].
//!
//! Zero `.await` and zero HTTP round-trips inside planning:
//! - Direct DEX/CLOB planners compute calldata synchronously from `&WorldState` and emit
//!   `Action::ExecuteTaker` / `Action::ExecuteTakerBatch` in microseconds.
//! - [`MooseTakerPlanner`] consumes Moose's signed, size-independent executable `DirectPlan`
//!   snapshots streamed via `POST /v1/depth/stream` (`world.moose_depths`), sizes the optimal
//!   input locally, validates anchor/deadline/reorg safety and `SurplusFee` economics, assembles
//!   `PropAMMMooseTaker.executeMooseSwapCalldata(MooseAggregator.swapDirect(trade, planSig97), ...)`
//!   from pre-encoded `Route[]`/`xStocks[]` ABI tails in nanoseconds, and emits
//!   `Action::ExecuteTaker` synchronously on the very same `EngineCore::step` turn — allowing
//!   atomic `executeTakerWithPrices` bundling to suppress duplicate standalone `pushPrices`
//!   transactions immediately.

use super::pricer::ExecutionPricer;
use super::risk::{RiskPolicy, TakerPolicyOverlay, apply_xstock_holds_to_plan};
use super::scheduler::SendScheduler;
use crate::moose::estimate_signed_baseline_human;
use crate::planning::PricePlan;
use crate::protocol::{Action, ActionBuf, TakerAction};
use crate::world::WorldState;
use carlo_core::chain_feed::ChainBlockHead;
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::execution::{ActionRejectReason, compute_priority_fee};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::{
    MONAD_MAX_TX_GAS, MOOSE_MAX_ANCHOR_LAG_BLOCKS, TakerFireDecision, TakerFireInputs,
    TakerPayment, TakerSizingParams, compute_taker_outer_gas_limit_with_buffer,
    estimate_moose_surplus_fee_human, evaluate_taker_required_out, moose_modeled_output_human,
    prague_calldata_floor_gas, quantize_xstock_representable_amount, size_taker_swap_local,
};
use carlo_core::wire::{
    encode_moose_taker_swap_calldata, parse_address, patch_moose_taker_swap_min_out_in_place,
};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Hard maximum anchor lag enforced by Moose's `DirectSwapPolicy.authorizeTrade`
/// (`block.number - trade.blockNumber <= 67`).
const MOOSE_POLICY_MAX_ANCHOR_AGE_BLOCKS: u64 = 67;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct OpportunityFingerprint {
    material_id: Option<[u8; 32]>,
    book_block: u64,
    amount_in_raw: u128,
    market_rate_bits: u64,
}

#[derive(Clone, Debug)]
struct ResolvedTakerPair {
    pair_idx: usize,
    pair_key: ([u8; 20], [u8; 20]),
    label: String,
    cached_in_idx: Option<usize>,
    cached_out_idx: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
struct PendingActionMeta {
    pair_key: ([u8; 20], [u8; 20]),
    fingerprint: OpportunityFingerprint,
}

struct PlannedCandidate {
    pair_label: String,
    pair_key: ([u8; 20], [u8; 20]),
    fingerprint: OpportunityFingerprint,
    amount_in_raw: u128,
    min_amount_out_raw: u128,
    price_out: f64,
    out_scale: f64,
    expected_gross_out_human: f64,
    expected_net_out_human: f64,
    protocol_fee_usd: f64,
    expected_surplus_usd: f64,
    taker_calldata: Vec<u8>,
    moose_tx_gas: u64,
    execution_gas: u32,
    pre_engine_buffer_gas: u64,
    anchor_block_number: u64,
    default_target: u64,
    min_pga_tip_wei: u128,
    outer_gas_limit: u64,
    decision: TakerFireDecision,
    bundled_price_plan: Option<PricePlan>,
    requires_bundled_prices: bool,
}

/// Namespace bit tagging `TakerAction::client_tag` values emitted by [`MooseTakerPlanner`] so
/// Core rejection callbacks map unambiguously back to the rejected pair without colliding with
/// Maker client tags.
const MOOSE_TAKER_TAG_BASE: u64 = 1u64 << 62;

/// Built-in synchronous Moose taker planner: zero-lock local sizing + direct assembly of signed
/// executable `DirectPlan`s streamed via `POST /v1/depth/stream` + optional atomic
/// `executeTakerWithPrices` bundling.
pub struct MooseTakerPlanner {
    next_action_tag: u64,
    pending_action_tags: HashMap<u64, PendingActionMeta>,
    last_fire: HashMap<([u8; 20], [u8; 20]), Instant>,
    last_fill_block: HashMap<([u8; 20], [u8; 20]), u64>,
    last_seen_epoch: Option<u64>,
    suppressed_opportunities: HashMap<([u8; 20], [u8; 20]), (OpportunityFingerprint, Instant)>,
    consecutive_failures: u32,
    backoff_until: Option<Instant>,
    backoff_base_ms: u64,
    backoff_max_ms: u64,
    resolved_cfg_ptr: usize,
    resolved_cfg_len: usize,
    resolved_pairs: Vec<ResolvedTakerPair>,
    pair_index: HashMap<([u8; 20], [u8; 20]), usize>,
}

impl Default for MooseTakerPlanner {
    fn default() -> Self {
        Self::new(1_000, 30_000)
    }
}

impl MooseTakerPlanner {
    /// Creates a [`MooseTakerPlanner`] with exponential backoff parameters for global dispatch
    /// errors and insufficient-funds rejections. Setting either `backoff_base_ms` or
    /// `backoff_max_ms` to `0` disables global backoff cleanly.
    pub fn new(backoff_base_ms: u64, backoff_max_ms: u64) -> Self {
        Self {
            next_action_tag: MOOSE_TAKER_TAG_BASE,
            pending_action_tags: HashMap::new(),
            last_fire: HashMap::new(),
            last_fill_block: HashMap::new(),
            last_seen_epoch: None,
            suppressed_opportunities: HashMap::new(),
            consecutive_failures: 0,
            backoff_until: None,
            backoff_base_ms,
            backoff_max_ms,
            resolved_cfg_ptr: 0,
            resolved_cfg_len: 0,
            resolved_pairs: Vec::new(),
            pair_index: HashMap::new(),
        }
    }

    #[inline]
    fn sync_epoch(&mut self, cur_epoch: u64) {
        if let Some(prev) = self.last_seen_epoch
            && prev != cur_epoch
        {
            self.last_fill_block.clear();
        }
        self.last_seen_epoch = Some(cur_epoch);
    }

    #[inline]
    fn sync_chain_epoch(&mut self, world: &WorldState) {
        self.sync_epoch(world.chain.chain_epoch());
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

    #[inline]
    fn suppress_opportunity(
        &mut self,
        pair_key: ([u8; 20], [u8; 20]),
        fingerprint: OpportunityFingerprint,
        now: Instant,
    ) {
        self.suppressed_opportunities
            .insert(pair_key, (fingerprint, now));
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
        if self.backoff_base_ms == 0 || self.backoff_max_ms == 0 {
            return;
        }
        self.consecutive_failures = self.consecutive_failures.saturating_add(1).min(8);
        let shift = self.consecutive_failures.saturating_sub(1).min(5);
        let base_ms = self.backoff_base_ms;
        let max_ms = self.backoff_max_ms.max(base_ms);
        let delay_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);
        let deadline = now + Duration::from_millis(delay_ms);
        self.backoff_until = Some(self.backoff_until.map_or(deadline, |cur| cur.max(deadline)));
    }

    #[inline]
    fn outer_gas_for(
        moose_tx_gas: u64,
        execution_gas: u32,
        pre_engine_buffer_gas: u64,
        wrapper_overhead: u64,
        taker_calldata: &[u8],
        via_fastlane: bool,
        bundles_prices: bool,
    ) -> u64 {
        // FastLane taker execution folds the contingent bid into both 16-byte `u128` `minAmountOut`
        // fields (`minAmountOutFloor` + `Trade.minAmountOut`) in place after pricing. Budget the
        // exact worst-case zero->nonzero byte delta upfront so `TakerFireDecision`'s gas hurdle
        // and `max_allowed_tip_wei` remain valid for the final emitted calldata with zero
        // post-pricing gas bump.
        let (effective_moose_tx_gas, mutable_floor_zeros) =
            if via_fastlane && taker_calldata.len() >= 328 {
                let floor_zeros = taker_calldata[84..100]
                    .iter()
                    .filter(|&&b| b == 0)
                    .count() as u64;
                let trade_zeros = taker_calldata[312..328]
                    .iter()
                    .filter(|&&b| b == 0)
                    .count() as u64;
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
        let base = compute_taker_outer_gas_limit_with_buffer(
            effective_moose_tx_gas,
            u64::from(execution_gas),
            pre_engine_buffer_gas,
            wrapper_overhead,
            via_fastlane,
            bundles_prices,
        );
        let extra_outer_bytes =
            if bundles_prices { 2_048 } else { 512 } + if via_fastlane { 512 } else { 0 };
        let floor = prague_calldata_floor_gas(taker_calldata, extra_outer_bytes)
            .saturating_add(mutable_floor_zeros.saturating_mul(30));
        base.max(floor).min(MONAD_MAX_TX_GAS)
    }

    #[allow(clippy::too_many_arguments)]
    fn evaluate_pair_slot(
        &mut self,
        slot: usize,
        world: &WorldState,
        head: &ChainBlockHead,
        snap: &Arc<DecodedPoolSnapshot>,
        overlay: &TakerPolicyOverlay,
        compromised: &[bool],
        live_prices: &[Option<f64>],
        mon_usd: f64,
        cooldown: Duration,
        risk: &mut dyn RiskPolicy,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        cached_bundled_plan: &mut Option<Option<PricePlan>>,
    ) -> Option<PlannedCandidate> {
        let (pair_idx, pair_key, cached_in, cached_out) = {
            let entry = &self.resolved_pairs[slot];
            (
                entry.pair_idx,
                entry.pair_key,
                entry.cached_in_idx,
                entry.cached_out_idx,
            )
        };
        if self.is_in_cooldown(pair_key, world.now, cooldown) {
            return None;
        }
        let in_idx = cached_in
            .filter(|&i| i < snap.tokens.len() && snap.tokens[i].address == pair_key.0)
            .or_else(|| snap.tokens.iter().position(|t| t.address == pair_key.0))?;
        let out_idx = cached_out
            .filter(|&i| i < snap.tokens.len() && snap.tokens[i].address == pair_key.1)
            .or_else(|| snap.tokens.iter().position(|t| t.address == pair_key.1))?;
        if in_idx == out_idx {
            return None;
        }
        if cached_in != Some(in_idx) || cached_out != Some(out_idx) {
            let entry = &mut self.resolved_pairs[slot];
            entry.cached_in_idx = Some(in_idx);
            entry.cached_out_idx = Some(out_idx);
        }

        let in_cat = usize::from(snap.tokens[in_idx].category);
        let out_cat = usize::from(snap.tokens[out_idx].category);
        if compromised.get(in_cat).copied().unwrap_or(false)
            || compromised.get(out_cat).copied().unwrap_or(false)
            || overlay.is_category_blocked(in_cat)
            || overlay.is_category_blocked(out_cat)
        {
            return None;
        }
        if !overlay.taker_sides_allowed(world, snap, in_idx, out_idx) {
            return None;
        }
        let (Some(price_in), Some(price_out)) = (live_prices[in_idx], live_prices[out_idx]) else {
            return None;
        };
        let pair_cfg = &world.cfg.taker.pairs[pair_idx];
        let pair_min_trade_usd = pair_cfg
            .min_trade_usd
            .unwrap_or(world.cfg.taker.min_trade_usd);
        let market_rate = world.resolve_pair_market_rate_idx(pair_idx)?;
        let depth = world.fresh_moose_depth(pair_key)?;
        if depth.depth.lanes.is_empty() {
            return None;
        }
        let plan = depth.depth.executable_plan()?;
        if plan.token_in != pair_key.0 || plan.token_out != pair_key.1 {
            return None;
        }
        // After a confirmed fill in block B, wait for Moose depth anchored at block >= B so the
        // planner does not immediately re-fire against the pre-fill liquidity state we just consumed.
        // Branch rollbacks/reorgs clear `last_fill_block` via `chain_epoch`, never via a lagging
        // local `head.block_number` (an RPC receipt can confirm block B before the head feed catches up).
        if self
            .last_fill_block
            .get(&pair_key)
            .is_some_and(|&fill_block| plan.anchor_block_number < fill_block)
        {
            return None;
        }

        // Enforce Moose DirectSwapPolicy anchor block age, canonical blockhash non-contradiction,
        // and execution deadline before spending any CPU on sizing or calldata assembly.
        if head.block_number.saturating_sub(plan.anchor_block_number) > MOOSE_MAX_ANCHOR_LAG_BLOCKS
            || plan.anchor_block_number > head.block_number.saturating_add(2)
        {
            return None;
        }
        if world
            .chain
            .active_block_hash_at(plan.anchor_block_number)
            .is_some_and(|h| h != plan.anchor_block_hash)
        {
            return None;
        }
        if plan.deadline == 0
            || head.timestamp.is_some_and(|ts| ts >= plan.deadline)
            || (world.now_unix_ns > 0 && (world.now_unix_ns / 1_000_000_000) >= plan.deadline)
        {
            return None;
        }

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
            .unwrap_or(world.cfg.taker.max_trade_usd)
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
            .unwrap_or(world.cfg.taker.taker_volume_buffer);

        let sized = size_taker_swap_local(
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
                extra_edge_bps: overlay.extra_edge_bps,
                allow_risk_credit: overlay.allow_risk_credit,
                max_risk_credit_bps: overlay.max_risk_credit_bps,
            },
        )?;
        let capped_raw = direction_max_in_raw
            .map_or(sized.buffered_amount_in_raw, |cap| {
                sized.buffered_amount_in_raw.min(cap)
            })
            .min(avail_in_raw);
        let amount_in_raw = quantize_xstock_representable_amount(
            capped_raw,
            snap.tokens[in_idx].is_rebasing,
            snap.tokens[in_idx].stored_multiplier,
        );
        if amount_in_raw < 20 || direction_max_in_raw.is_some_and(|cap| amount_in_raw > cap) {
            return None;
        }
        let in_human = (amount_in_raw as f64) / in_scale;
        let notional_usd = in_human * price_in;
        if notional_usd < pair_min_trade_usd
            || notional_usd > pair_max_trade_usd * (1.0 + 1e-6)
            || sized.expected_surplus_usd <= 0.0
        {
            return None;
        }

        let fingerprint = OpportunityFingerprint {
            material_id: depth.depth.stream.as_ref().map(|s| s.material_id),
            book_block: depth.depth.book_block(),
            amount_in_raw,
            market_rate_bits: market_rate.to_bits(),
        };
        if let Some(&(sup_fp, sup_at)) = self.suppressed_opportunities.get(&pair_key)
            && sup_fp == fingerprint
            && world.now.saturating_duration_since(sup_at) < cooldown
        {
            return None;
        }

        // Re-evaluate Maker-consistent reservation floor at the exact quantized `amount_in_raw`
        // and subtract Moose's SurplusFee protocol fee drag.
        let Some(req) = evaluate_taker_required_out(
            snap,
            live_prices,
            in_idx,
            out_idx,
            amount_in_raw,
            overlay.extra_edge_bps,
            overlay.allow_risk_credit,
            overlay.max_risk_credit_bps,
        ) else {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        };
        if req.min_amount_out_raw == 0 {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        }

        let out_scale = 10f64.powi(i32::from(snap.tokens[out_idx].decimals));
        let expected_gross_out_human =
            moose_modeled_output_human(in_scale, market_rate, &depth.depth.lanes, in_human);
        let baseline_human = estimate_signed_baseline_human(
            &depth.depth.routes,
            snap.tokens[out_idx].decimals,
            amount_in_raw,
        )
        .unwrap_or(expected_gross_out_human);
        let trade_min_out_human = (req.min_amount_out_raw as f64) / out_scale;
        let surplus_fee_human = estimate_moose_surplus_fee_human(
            expected_gross_out_human,
            baseline_human,
            trade_min_out_human,
            plan.surplus_fee_bps,
            plan.surplus_fee_cap_bps,
        );
        let expected_net_out_human = (expected_gross_out_human - surplus_fee_human).max(0.0);
        let protocol_fee_usd = surplus_fee_human * price_out;
        let expected_surplus_usd = expected_net_out_human * price_out - req.required_out_usd;
        if !expected_surplus_usd.is_finite() || expected_surplus_usd <= 0.0 {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        }

        // Check whether onchain marks diverged from live Monte marks -> require atomic price bundling.
        let prices_match = snap.tokens[in_idx]
            .price_usd
            .is_some_and(|p| ((p - price_in).abs() / price_in) < 5e-5)
            && snap.tokens[out_idx]
                .price_usd
                .is_some_and(|p| ((p - price_out).abs() / price_out) < 5e-5);
        let requires_bundled_prices = !prices_match;
        if requires_bundled_prices && !world.cfg.taker.bundle_fresh_prices {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        }
        let bundled_price_plan = if world.shadow_mode == ShadowMode::Off
            && world.cfg.taker.bundle_fresh_prices
        {
            cached_bundled_plan
                .get_or_insert_with(|| {
                    risk.evaluate_maker_prices(world).ok().map(|mut p| {
                        apply_xstock_holds_to_plan(world, snap, &mut p);
                        p
                    })
                })
                .clone()
        } else {
            None
        };
        if requires_bundled_prices
            && world.shadow_mode == ShadowMode::Off
            && bundled_price_plan.is_none()
        {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        }

        // Select engine gas budget from streamed gasBands (with headroom + sharedDepth floor)
        // and assemble `executeMooseSwapCalldata(swapDirect(trade, planSig97), ...)` synchronously.
        let Some(execution_gas) = depth.depth.select_execution_gas_for(
            amount_in_raw,
            world.cfg.taker.execution_gas_headroom_pct,
            world.cfg.taker.min_execution_gas,
            world.cfg.taker.max_execution_gas,
        ) else {
            self.suppress_opportunity(pair_key, fingerprint, world.now);
            return None;
        };

        let lookahead = world.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let min_target = plan.anchor_block_number.saturating_add(1);
        let default_target = head.block_number.saturating_add(lookahead).max(min_target);
        if default_target.saturating_sub(plan.anchor_block_number)
            > MOOSE_POLICY_MAX_ANCHOR_AGE_BLOCKS
        {
            return None;
        }

        let extra_spread_units = (overlay.extra_edge_bps * 100.0)
            .round()
            .clamp(0.0, u64::MAX as f64) as u64;
        let swap_direct_data =
            plan.encode_swap_direct(amount_in_raw, req.min_amount_out_raw, execution_gas);
        let taker_calldata = encode_moose_taker_swap_calldata(
            &swap_direct_data,
            extra_spread_units,
            req.min_amount_out_raw,
        );
        let moose_tx_gas = plan.estimate_moose_tx_gas(u64::from(execution_gas), &swap_direct_data);
        let pre_engine_buffer_gas = plan.pre_engine_buffer_gas;
        let anchor_block_number = plan.anchor_block_number;

        let min_pga_tip_wei = compute_priority_fee(
            head.base_fee_wei,
            world.cfg.gas.priority_fee_pct_of_base_fee,
            world.cfg.gas.min_priority_fee_gwei,
        );
        let bundles = bundled_price_plan.is_some();
        let default_fl = world.cfg.cadence.fastlane.enabled
            && scheduler
                .is_fastlane_enabled(world, default_target)
                .or_else(|| world.is_fastlane_enabled(default_target))
                == Some(true);
        let outer_gas_limit = Self::outer_gas_for(
            moose_tx_gas,
            execution_gas,
            pre_engine_buffer_gas,
            world.cfg.taker.wrapper_gas_overhead,
            &taker_calldata,
            default_fl,
            bundles,
        );
        let pair_label = self.resolved_pairs[slot].label.clone();
        let decision = pricer.price_taker(
            world,
            &pair_label,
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

        Some(PlannedCandidate {
            pair_label,
            pair_key,
            fingerprint,
            amount_in_raw,
            min_amount_out_raw: req.min_amount_out_raw,
            price_out,
            out_scale,
            expected_gross_out_human,
            expected_net_out_human,
            protocol_fee_usd,
            expected_surplus_usd,
            taker_calldata,
            moose_tx_gas,
            execution_gas,
            pre_engine_buffer_gas,
            anchor_block_number,
            default_target,
            min_pga_tip_wei,
            outer_gas_limit,
            decision,
            bundled_price_plan,
            requires_bundled_prices,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_and_emit(
        &mut self,
        cand: PlannedCandidate,
        world: &WorldState,
        head: &ChainBlockHead,
        mon_usd: f64,
        cooldown: Duration,
        pricer: &mut dyn ExecutionPricer,
        scheduler: &mut dyn SendScheduler,
        out: &mut ActionBuf,
    ) -> bool {
        let in_cooldown = self.is_in_cooldown(cand.pair_key, world.now, cooldown);
        let sched = scheduler.decide_taker(
            world,
            &cand.pair_label,
            cand.expected_surplus_usd,
            cand.decision.net_surplus_usd,
            in_cooldown,
            self.is_backed_off(world.now),
        );
        if !sched.allow_send {
            self.suppress_opportunity(cand.pair_key, cand.fingerprint, world.now);
            return false;
        }

        let min_target = cand.anchor_block_number.saturating_add(1);
        let target_block = sched.target_block.max(min_target);
        let valid_until_block = sched.valid_until_block.max(target_block);
        if target_block.saturating_sub(cand.anchor_block_number)
            > MOOSE_POLICY_MAX_ANCHOR_AGE_BLOCKS
        {
            self.suppress_opportunity(cand.pair_key, cand.fingerprint, world.now);
            return false;
        }

        let mut outer_gas_limit = cand.outer_gas_limit;
        let mut decision = cand.decision;
        if target_block != cand.default_target {
            let re_fl = world.cfg.cadence.fastlane.enabled
                && scheduler
                    .is_fastlane_enabled(world, target_block)
                    .or_else(|| world.is_fastlane_enabled(target_block))
                    == Some(true);
            outer_gas_limit = Self::outer_gas_for(
                cand.moose_tx_gas,
                cand.execution_gas,
                cand.pre_engine_buffer_gas,
                world.cfg.taker.wrapper_gas_overhead,
                &cand.taker_calldata,
                re_fl,
                cand.bundled_price_plan.is_some(),
            );
            decision = pricer.price_taker(
                world,
                &cand.pair_label,
                target_block,
                TakerFireInputs {
                    expected_surplus_usd: cand.expected_surplus_usd,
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
                    min_pga_priority_fee_wei: cand.min_pga_tip_wei,
                },
            );
        }
        if !decision.should_fire {
            self.suppress_opportunity(cand.pair_key, cand.fingerprint, world.now);
            return false;
        }

        // FastLane bids are paid ONLY when the swap succeeds (unlike sunk PGA priority fees), so
        // fold the contingent bid into both `Trade.minAmountOut` and `minAmountOutFloor` in place
        // (zero re-encoding allocation; `outer_gas_for` already budgeted worst-case byte flips).
        let mut final_min_out = cand.min_amount_out_raw;
        let mut taker_calldata = cand.taker_calldata;
        if let TakerPayment::FastLane { bid_wei } = decision.payment
            && bid_wei > 0
            && mon_usd.is_finite()
            && mon_usd > 0.0
            && cand.price_out.is_finite()
            && cand.price_out > 0.0
        {
            let bid_usd = (bid_wei as f64 / 1e18) * mon_usd;
            let bid_out_raw = ((bid_usd / cand.price_out) * cand.out_scale)
                .ceil()
                .clamp(0.0, u128::MAX as f64) as u128;
            if bid_out_raw > 0 {
                final_min_out = cand.min_amount_out_raw.saturating_add(bid_out_raw);
                let patched =
                    patch_moose_taker_swap_min_out_in_place(&mut taker_calldata, final_min_out);
                debug_assert!(patched, "canonical Moose taker calldata must patch in place");
            }
        }

        self.suppressed_opportunities.remove(&cand.pair_key);

        let sender_tier = pricer.taker_sender_tier(world, &cand.pair_label, &decision);
        let bid_funded_by_contract =
            pricer.taker_bid_funded_by_contract(world, &cand.pair_label, &decision);
        let client_tag = self.alloc_action_tag();
        if self.pending_action_tags.len() >= 64 {
            self.pending_action_tags.clear();
        }
        self.pending_action_tags.insert(
            client_tag,
            PendingActionMeta {
                pair_key: cand.pair_key,
                fingerprint: cand.fingerprint,
            },
        );

        out.push(Action::ExecuteTaker(Box::new(TakerAction {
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
            outer_gas_limit,
            taker_gas_limit: 0,
            access_list: Vec::new(),
            send_at: sched.send_at,
            bid_funded_by_contract,
            sender_tier,
            taker_calldata,
            target_block,
            valid_until_block,
            min_pga_tip_wei: cand.min_pga_tip_wei,
            bundled_price_plan: cand.bundled_price_plan,
            requires_bundled_prices: cand.requires_bundled_prices,
        })));
        true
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
        if !self.is_enabled(world) || self.is_backed_off(world.now) {
            return;
        }
        self.sync_chain_epoch(world);
        self.ensure_pairs_resolved(&world.cfg);
        let Some(&slot) = self.pair_index.get(&pair) else {
            return;
        };
        let cooldown = Duration::from_millis(world.cfg.taker.cooldown_ms);
        if self.is_in_cooldown(pair, world.now, cooldown) {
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
        let pair_idx = self.resolved_pairs[slot].pair_idx;
        if world.resolve_pair_market_rate_idx(pair_idx).is_none()
            || world.fresh_moose_depth(pair).is_none()
        {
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
            &compromised,
            &live_prices,
            mon_usd,
            cooldown,
            risk,
            pricer,
            scheduler,
            &mut cached_bundled_plan,
        ) {
            self.finalize_and_emit(
                cand, world, head, mon_usd, cooldown, pricer, scheduler, out,
            );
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
        if !self.is_enabled(world) || self.is_backed_off(world.now) {
            return;
        }
        self.sync_chain_epoch(world);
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

        self.ensure_pairs_resolved(&world.cfg);
        if self.resolved_pairs.is_empty() {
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
        let Some(mon_usd) = world.resolve_taker_mon_usd(snap, &live_prices) else {
            return;
        };
        let cooldown = Duration::from_millis(world.cfg.taker.cooldown_ms);

        let mut cached_bundled_plan = None;
        let mut candidates: Vec<PlannedCandidate> = Vec::new();
        let pair_count = self.resolved_pairs.len();
        for slot in 0..pair_count {
            if let Some(cand) = self.evaluate_pair_slot(
                slot,
                world,
                head,
                snap,
                &overlay,
                &compromised,
                &live_prices,
                mon_usd,
                cooldown,
                risk,
                pricer,
                scheduler,
                &mut cached_bundled_plan,
            ) {
                candidates.push(cand);
            }
        }
        if candidates.is_empty() {
            return;
        }
        if candidates.len() > 1 {
            candidates.sort_by(|a, b| {
                b.decision
                    .should_fire
                    .cmp(&a.decision.should_fire)
                    .then_with(|| {
                        b.decision
                            .net_surplus_usd
                            .total_cmp(&a.decision.net_surplus_usd)
                    })
            });
        }
        for cand in candidates {
            if self.finalize_and_emit(
                cand, world, head, mon_usd, cooldown, pricer, scheduler, out,
            ) {
                return;
            }
        }
    }

    fn on_attempt_dispatched(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.last_fire.insert(pair_key, now);
        self.pending_action_tags
            .retain(|_, meta| meta.pair_key != pair_key);
    }

    fn on_dispatch_error(&mut self, pair_key: ([u8; 20], [u8; 20]), now: Instant) {
        self.last_fire.insert(pair_key, now);
        self.record_failure(now);
    }

    fn on_tx_confirmed(&mut self, _pair_key: ([u8; 20], [u8; 20]), succeeded: bool, _now: Instant) {
        if succeeded {
            self.consecutive_failures = 0;
            self.backoff_until = None;
        }
    }

    fn on_tx_confirmed_at_block(
        &mut self,
        pair_key: ([u8; 20], [u8; 20]),
        succeeded: bool,
        block_number: Option<u64>,
        chain_epoch: u64,
        _now: Instant,
    ) {
        self.sync_epoch(chain_epoch);
        if succeeded || block_number.is_some() {
            self.consecutive_failures = 0;
            self.backoff_until = None;
        }
        if succeeded && let Some(blk) = block_number {
            self.last_fill_block
                .entry(pair_key)
                .and_modify(|prev| *prev = (*prev).max(blk))
                .or_insert(blk);
        }
    }

    fn on_action_rejected(
        &mut self,
        client_tag: u64,
        reason: ActionRejectReason,
        now: Instant,
    ) {
        let Some(PendingActionMeta {
            pair_key,
            fingerprint,
        }) = self.pending_action_tags.remove(&client_tag)
        else {
            return;
        };
        self.last_fire.insert(pair_key, now);
        self.suppressed_opportunities
            .insert(pair_key, (fingerprint, now));
        if matches!(reason, ActionRejectReason::InsufficientFunds) {
            self.record_failure(now);
        }
    }
}
