//! Optional Moose-powered taker worker.
//!
//! Responsibilities are intentionally minimal:
//! 1. Lazily refresh Moose liquidity-depth profiles (`MooseLaneDepth`, stripped of stale `r0Wad`)
//!    for configured `[[taker.pairs]]` in the background.
//! 2. On evaluation ticks, score configured pairs against live Monte fair valuations, live Monte
//!    onchain market rates, and Maker Page 0 risk/caps/wrapper state; verify onchain sizing via
//!    `PropAMMMooseTaker.estimateIdealVolume`; fetch verbatim Moose `swapDirect` calldata for the
//!    buffered size; and enforce the simplified `required_surplus_gas_multiplier` fire gate.

use crate::leader::FastLaneLeaderClient;
use crate::modules::{DefaultPolicyModule, PolicyContext, PolicyModule, TakerPolicyContext};
use crate::moose::{MooseClient, estimate_signed_baseline_human, extract_depth_lanes};
use crate::publisher::PricePlan;
#[cfg(test)]
use crate::publisher::allowed_side_bits;
use crate::rpc::{BlockHead, RpcClient};
use crate::state::{MarketRateStore, OffchainShortStore, ValuationStore};
#[cfg(test)]
use crate::state::{SIDE_ASK, SIDE_BID};
use prop_amm_core::config::{BotConfig, ShadowMode, TakerPairConfig};
use prop_amm_core::modules::{
    ExecutionPricingModule, SendTimingModule, TakerPricingContext, TakerTimingContext,
};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::{
    MooseLaneDepth, TakerFireDecision, TakerFireInputs, TakerPayment, TakerSizingParams,
    compute_taker_outer_gas_limit, estimate_moose_surplus_fee_human, evaluate_taker_required_out,
    moose_modeled_output_human, quantize_xstock_representable_amount, size_taker_swap_local,
};
use prop_amm_core::wire::{
    decode_moose_taker_sizing_result, encode_moose_taker_estimate_volume_call,
    encode_moose_taker_swap_calldata, parse_address,
};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

const FALLBACK_MOOSE_TX_GAS: u64 = 12_000_000;
const FALLBACK_MOOSE_EXEC_GAS: u64 = 10_000_000;

#[derive(Clone, Debug)]
struct CachedPairDepth {
    lanes: Vec<MooseLaneDepth>,
    est_tx_gas: u64,
    est_execution_gas: u64,
    updated_at: Instant,
}

#[derive(Default)]
struct TakerStateInner {
    depths: HashMap<([u8; 20], [u8; 20]), CachedPairDepth>,
    last_fire: HashMap<([u8; 20], [u8; 20]), Instant>,
    consecutive_failures: u32,
    backoff_until: Option<Instant>,
}

#[derive(Clone, Default)]
pub struct TakerRuntimeState {
    inner: Arc<Mutex<TakerStateInner>>,
}

impl TakerRuntimeState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_backed_off(&self) -> bool {
        let g = self.inner.lock().expect("taker state lock");
        g.backoff_until.is_some_and(|t| Instant::now() < t)
    }

    pub fn record_failure(&self) {
        let mut g = self.inner.lock().expect("taker state lock");
        g.consecutive_failures = g.consecutive_failures.saturating_add(1);
        let shift = (g.consecutive_failures.saturating_sub(1)).min(5);
        let delay_ms = 1_000u64.saturating_mul(1u64 << shift).min(30_000);
        g.backoff_until = Some(Instant::now() + Duration::from_millis(delay_ms));
    }

    pub fn record_success(&self, pair: ([u8; 20], [u8; 20])) {
        let mut g = self.inner.lock().expect("taker state lock");
        g.consecutive_failures = 0;
        g.backoff_until = None;
        g.last_fire.insert(pair, Instant::now());
    }

    pub fn mark_cooldown(&self, pair: ([u8; 20], [u8; 20])) {
        let mut g = self.inner.lock().expect("taker state lock");
        g.last_fire.insert(pair, Instant::now());
    }

    fn is_in_cooldown(&self, pair: ([u8; 20], [u8; 20]), cooldown: Duration) -> bool {
        let g = self.inner.lock().expect("taker state lock");
        g.last_fire.get(&pair).is_some_and(|t| t.elapsed() < cooldown)
    }

    fn update_depth(
        &self,
        pair: ([u8; 20], [u8; 20]),
        lanes: Vec<MooseLaneDepth>,
        est_tx_gas: u64,
        est_execution_gas: u64,
    ) {
        let mut g = self.inner.lock().expect("taker state lock");
        g.depths.insert(
            pair,
            CachedPairDepth {
                lanes,
                est_tx_gas,
                est_execution_gas,
                updated_at: Instant::now(),
            },
        );
    }

    fn get_fresh_depth(&self, pair: ([u8; 20], [u8; 20]), max_age: Duration) -> Option<CachedPairDepth> {
        let g = self.inner.lock().expect("taker state lock");
        let entry = g.depths.get(&pair)?;
        if !entry.lanes.is_empty() && entry.updated_at.elapsed() <= max_age {
            Some(entry.clone())
        } else {
            None
        }
    }
}

/// Prepared taker swap ready for `PublisherService` to wrap in `executeTaker*` / FastLane and broadcast.
#[derive(Clone, Debug)]
pub struct TakerSubmission {
    pub pair_label: String,
    pub addr_in: [u8; 20],
    pub addr_out: [u8; 20],
    pub amount_in_raw: u128,
    pub planned_min_amount_out_raw: u128,
    pub expected_gross_out_human: f64,
    pub expected_net_out_human: f64,
    pub est_moose_fee_usd: f64,
    pub expected_surplus_usd: f64,
    pub decision: TakerFireDecision,
    pub outer_gas_limit: u64,
    pub taker_calldata: Vec<u8>,
    pub used_onchain_sizing: bool,
    /// Fresh head observed AFTER the Moose HTTP quote round-trip (used for target_block & baseFee).
    pub fresh_head: BlockHead,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub send_at: Option<Instant>,
    pub min_pga_tip_wei: u128,
    /// Coherent post-HTTP Maker price plan built from the exact same validated Monte snapshot.
    pub bundled_price_plan: Option<PricePlan>,
    /// True whenever the trade was evaluated against Monte prices that differ from onchain marks;
    /// the publisher MUST NOT downgrade to plain `executeTaker` if bundling cannot proceed.
    pub requires_bundled_prices: bool,
}

/// Resolves a `TakerPairConfig` token identifier (symbol in `monte.tokens` or `0x` address) to its
/// onchain index inside `snap.tokens`.
fn resolve_pair_token_index(cfg: &BotConfig, snap: &DecodedPoolSnapshot, spec: &str) -> Option<usize> {
    let trimmed = spec.trim();
    if let Ok(addr) = parse_address(trimmed) {
        return snap.tokens.iter().position(|t| t.address == addr);
    }
    let cfg_tok = cfg
        .monte
        .tokens
        .iter()
        .find(|t| t.symbol.eq_ignore_ascii_case(trimmed))?;
    let addr = parse_address(&cfg_tok.address).ok()?;
    snap.tokens.iter().position(|t| t.address == addr)
}

/// Resolves fresh fair USD valuations for every token in `snap.tokens` from Monte / fixed prices.
pub fn resolve_live_prices(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
) -> Vec<Option<f64>> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    snap.tokens
        .iter()
        .map(|tok| {
            let ct = cfg.find_token_by_address(&tok.address)?;
            if let Some(fixed) = ct.fixed_price_usd {
                return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
            }
            let key = ct.monte_valuation_key.as_deref()?;
            valuations.get_fresh_scoped(ct.monte_strategy_id.as_deref(), key, max_age)
        })
        .collect()
}

/// Resolves the fresh live USD price of native MON for computing gas hurdle & FastLane bid sizing.
/// Never falls back unconditionally to a stale onchain WMON mark when the configured live feed is absent.
fn resolve_mon_usd(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    live_prices: &[Option<f64>],
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    wmon: [u8; 20],
) -> Option<f64> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    if let Some(key) = cfg.taker.mon_valuation_key.as_deref().filter(|s| !s.trim().is_empty()) {
        return valuations
            .get_fresh(key, max_age)
            .or_else(|| market_rates.get_fresh(key, max_age));
    }
    snap.tokens
        .iter()
        .position(|t| t.address == wmon)
        .and_then(|idx| live_prices.get(idx).copied().flatten())
}

fn lookup_signal_value(
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    strategy_id: Option<&str>,
    key: &str,
    max_age: Duration,
) -> Option<f64> {
    valuations
        .get_fresh_scoped(strategy_id, key, max_age)
        .or_else(|| market_rates.get_fresh_scoped(strategy_id, key, max_age))
        .or_else(|| {
            // If strategy_id was configured on the pair but the rate arrived on an unscoped
            // `prop_amm.taker_rate.*` NATS subject, allow fallback to market_rates unscoped.
            strategy_id.and_then(|_| market_rates.get_fresh(key, max_age))
        })
}

/// Resolves Monte's live onchain market rate (human `token_out` per 1 human `token_in`).
/// Never uses Moose quotes as a price signal!
/// Supports:
/// - `monte_market_rate_key` (optionally inverted via `invert_rate = true`)
/// - `monte_onchain_price_in_key` / `monte_onchain_price_out_key`, falling back to `fixed_price_usd`
///   from `[[monte.tokens]]` when either side's key is omitted (e.g. USDC = $1.0).
pub fn resolve_pair_market_rate(
    cfg: &BotConfig,
    pair: &TakerPairConfig,
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    max_age: Duration,
) -> Option<f64> {
    let sid = pair.monte_strategy_id.as_deref();
    if let Some(rate_key) = pair.monte_market_rate_key.as_deref().filter(|s| !s.trim().is_empty()) {
        let raw = lookup_signal_value(valuations, market_rates, sid, rate_key, max_age)?;
        if !raw.is_finite() || raw <= 0.0 {
            return None;
        }
        let rate = if pair.invert_rate { 1.0 / raw } else { raw };
        return (rate.is_finite() && rate > 0.0).then_some(rate);
    }
    let px_in = if let Some(k_in) = pair
        .monte_onchain_price_in_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        lookup_signal_value(valuations, market_rates, sid, k_in, max_age)?
    } else {
        cfg.find_token_config(&pair.token_in)?.fixed_price_usd?
    };
    let px_out = if let Some(k_out) = pair
        .monte_onchain_price_out_key
        .as_deref()
        .filter(|s| !s.trim().is_empty())
    {
        lookup_signal_value(valuations, market_rates, sid, k_out, max_age)?
    } else {
        cfg.find_token_config(&pair.token_out)?.fixed_price_usd?
    };
    let rate = px_in / px_out;
    (rate.is_finite() && rate > 0.0).then_some(rate)
}

/// On Moose the pool sells `token_in` (its ask side) and buys `token_out` (its bid side), so a
/// taker trade needs the same side permissions as the maker quote that moves inventory that way.
#[cfg(test)]
pub(crate) fn taker_sides_allowed(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    in_idx: usize,
    out_idx: usize,
    valuations: &ValuationStore,
) -> bool {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let bits = |idx: usize| {
        allowed_side_bits(cfg.find_token_by_address(&snap.tokens[idx].address), valuations, max_age)
    };
    bits(in_idx) & SIDE_ASK != 0 && bits(out_idx) & SIDE_BID != 0
}

/// Refreshes Moose liquidity-depth profiles (`MooseLaneDepth`) for all configured taker pairs.
/// Spaced gently (120ms between requests) to stay comfortably under Moose's 10 req/s rate limit.
pub async fn refresh_taker_depths(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    valuations: &ValuationStore,
    moose: &MooseClient,
    state: &TakerRuntimeState,
) {
    if !cfg.taker.enabled || cfg.taker.pairs.is_empty() || snap.token_count == 0 {
        return;
    }
    // Retry GET /v1/config lazily if startup verification missed (populates surplusFeeBps / cap).
    if !moose.is_config_verified() {
        let _ = moose.verify_config().await;
    }
    let live_prices = resolve_live_prices(cfg, snap, valuations);
    for (idx, pair) in cfg.taker.pairs.iter().enumerate() {
        if idx > 0 {
            tokio::time::sleep(Duration::from_millis(120)).await;
        }
        let Some(in_idx) = resolve_pair_token_index(cfg, snap, &pair.token_in) else {
            continue;
        };
        let Some(out_idx) = resolve_pair_token_index(cfg, snap, &pair.token_out) else {
            continue;
        };
        if in_idx == out_idx {
            continue;
        }
        // Admin token kill-switch (`setTokenEnabled(tok, false)`) blocks taker swaps too.
        if !snap.tokens[in_idx].enabled || !snap.tokens[out_idx].enabled {
            continue;
        }
        let tok_in = &snap.tokens[in_idx];
        let tok_out = &snap.tokens[out_idx];
        let Some(price_in) = live_prices[in_idx]
            .or(tok_in.price_usd)
            .filter(|p| p.is_finite() && *p > 0.0)
        else {
            continue;
        };

        let probe_usd = pair.depth_probe_usd.unwrap_or(cfg.taker.depth_probe_usd);
        let in_scale = 10f64.powi(i32::from(tok_in.decimals));
        let probe_raw = ((probe_usd / price_in) * in_scale)
            .floor()
            .clamp(20.0, u128::MAX as f64) as u128;

        match moose
            .fetch_quote(tok_in.address, tok_out.address, probe_raw, cfg.taker.moose_slippage_bps)
            .await
        {
            Ok(q) => {
                let lanes = extract_depth_lanes(&q.routes, tok_in.decimals, prop_amm);
                if lanes.is_empty() {
                    debug!(
                        token_in = %pair.token_in,
                        token_out = %pair.token_out,
                        "Moose returned zero external depth lanes after excluding self PropAMM"
                    );
                    continue;
                }
                let tx_gas = if q.tx_gas > 0 { q.tx_gas } else { FALLBACK_MOOSE_TX_GAS };
                let exec_gas = if q.execution_gas > 0 {
                    q.execution_gas
                } else {
                    FALLBACK_MOOSE_EXEC_GAS
                };
                state.update_depth((tok_in.address, tok_out.address), lanes, tx_gas, exec_gas);
            }
            Err(err) => {
                warn!(
                    token_in = %pair.token_in,
                    token_out = %pair.token_out,
                    error = %err,
                    "Moose depth profile refresh failed"
                );
            }
        }
    }
}

struct RankedCandidate<'a> {
    pair: &'a TakerPairConfig,
    in_idx: usize,
    out_idx: usize,
    addr_in: [u8; 20],
    addr_out: [u8; 20],
    volume_buffer: f64,
    min_trade_usd: f64,
    max_trade_usd: f64,
    depth: CachedPairDepth,
    local: prop_amm_core::taker::TakerLocalSizing,
    prefilter_decision: TakerFireDecision,
}

/// Evaluates all configured taker pairs against live Monte fair values, Monte onchain market rates,
/// and cached Moose depth profiles, skips any category whose risk/hedge/valuation dependencies are
/// compromised, optionally calls `PropAMMMooseTaker.estimateIdealVolume` onchain with exact
/// `extra_spread_units`, fetches fresh verbatim Moose `swapDirect` calldata for the buffered volume,
/// and re-evaluates the latest block head + latest pool snapshot + FastLane leader +
/// `required_surplus_gas_multiplier` gate AFTER the Moose HTTP call before returning a ready
/// `TakerSubmission`.
#[allow(clippy::too_many_arguments)]
pub async fn plan_best_taker_submission(
    cfg: &BotConfig,
    rpc: &RpcClient,
    moose: &MooseClient,
    leader: &FastLaneLeaderClient,
    latest_head: &Arc<RwLock<BlockHead>>,
    latest_snap: &Arc<RwLock<Arc<DecodedPoolSnapshot>>>,
    state: &TakerRuntimeState,
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    shorts: &OffchainShortStore,
    will_bundle_prices: bool,
    shadow_mode: ShadowMode,
    pricing: &dyn ExecutionPricingModule,
    timing: &dyn SendTimingModule,
) -> Option<TakerSubmission> {
    let default_policy = DefaultPolicyModule::new();
    plan_best_taker_submission_with_policy(
        cfg,
        rpc,
        moose,
        leader,
        latest_head,
        latest_snap,
        state,
        head,
        snap,
        prop_amm,
        wmon,
        valuations,
        market_rates,
        shorts,
        will_bundle_prices,
        shadow_mode,
        pricing,
        timing,
        &default_policy,
    )
    .await
}

/// Same as [`plan_best_taker_submission`], but evaluates shared risk/side/edge/valuation controls
/// and bundled Maker price plans through the active [`PolicyModule`].
#[allow(clippy::too_many_arguments)]
pub async fn plan_best_taker_submission_with_policy(
    cfg: &BotConfig,
    rpc: &RpcClient,
    moose: &MooseClient,
    leader: &FastLaneLeaderClient,
    latest_head: &Arc<RwLock<BlockHead>>,
    latest_snap: &Arc<RwLock<Arc<DecodedPoolSnapshot>>>,
    state: &TakerRuntimeState,
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    shorts: &OffchainShortStore,
    will_bundle_prices: bool,
    shadow_mode: ShadowMode,
    pricing: &dyn ExecutionPricingModule,
    timing: &dyn SendTimingModule,
    policy: &dyn PolicyModule,
) -> Option<TakerSubmission> {
    let require_taker_contract = shadow_mode == ShadowMode::Off;
    if !cfg.taker.enabled
        || snap.paused
        || snap.token_count == 0
        || (require_taker_contract && snap.taker_contract == [0u8; 20])
        || !snap.all_tokens_policy_ready()
        || state.is_backed_off()
    {
        return None;
    }

    // Fail closed if Moose `/v1/config` has never succeeded yet (ensures aggregator address,
    // chainId, and live `surplusFeeBps` / `surplusFeeCapBps` are verified before sizing/bidding!).
    if !moose.is_config_verified()
        && let Err(err) = moose.verify_config().await
    {
        warn!(
            error = %err,
            "deferring Moose taker: /v1/config unverified (surplus fee & aggregator unknown)"
        );
        return None;
    }

    let policy_ctx = PolicyContext {
        cfg,
        head,
        snap,
        valuations,
        shorts,
    };
    let overlay = policy.evaluate_taker_policy(&TakerPolicyContext {
        cfg,
        head,
        snap,
        valuations,
        shorts,
    });
    if overlay.halt_all_taking {
        debug!(policy = policy.name(), "taker halted by PolicyModule");
        return None;
    }
    let compromised_categories = policy.compute_compromised_categories(&policy_ctx);

    let leader_stale = Duration::from_millis(cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
    let lookahead = cfg.cadence.fastlane.lookahead_blocks.max(1);
    let check_fastlane_target = |target_blk: u64| -> bool {
        if !cfg.cadence.fastlane.enabled {
            return false;
        }
        timing
            .is_fastlane_enabled(target_blk)
            .or_else(|| leader.is_fastlane_enabled(target_blk, leader_stale))
            == Some(true)
    };
    let compute_min_tip = |base_fee_wei: u128| -> u128 {
        prop_amm_core::modules::DefaultExecutionPricingModule::compute_priority_fee(
            base_fee_wei,
            cfg.gas.priority_fee_pct_of_base_fee,
            cfg.gas.min_priority_fee_gwei,
        )
    };

    let pre_fastlane_leader = check_fastlane_target(head.block_number + lookahead);
    let pre_want_fastlane =
        pre_fastlane_leader && cfg.taker.fastlane_bid_pct > 0.0 && cfg.taker.max_fastlane_bid_mon > 0.0;
    let pre_min_tip = compute_min_tip(head.base_fee_wei);

    let mut live_prices = resolve_live_prices(cfg, snap, valuations);
    if let Some(overrides) = overlay.valuation_overrides_usd.as_ref() {
        for (dst, &ov) in live_prices.iter_mut().zip(overrides.iter()) {
            if let Some(px) = ov.filter(|p| p.is_finite() && *p > 0.0) {
                *dst = Some(px);
            }
        }
    }
    let mon_usd = resolve_mon_usd(cfg, snap, &live_prices, valuations, market_rates, wmon)?;
    let rate_max_age = Duration::from_millis(cfg.taker.stale_market_rate_ms);
    let depth_max_age = Duration::from_secs(cfg.taker.depth_refresh_secs.saturating_mul(4).max(30));
    let cooldown = Duration::from_millis(cfg.taker.cooldown_ms);
    let notional_scale = overlay.max_trade_notional_scale.max(0.0);
    if notional_scale <= 0.0 {
        return None;
    }

    let mut best: Option<RankedCandidate<'_>> = None;

    for pair in &cfg.taker.pairs {
        let Some(in_idx) = resolve_pair_token_index(cfg, snap, &pair.token_in) else {
            continue;
        };
        let Some(out_idx) = resolve_pair_token_index(cfg, snap, &pair.token_out) else {
            continue;
        };
        if in_idx == out_idx {
            continue;
        }
        // Admin token kill-switch (`setTokenEnabled(tok, false)`) blocks taker swaps too.
        if !snap.tokens[in_idx].enabled || !snap.tokens[out_idx].enabled {
            continue;
        }
        // Require fresh Monte fair values for BOTH endpoints AND non-compromised risk categories
        // (e.g. if an offchain hedge position dropped out under lambda > 0, never trade that category!).
        if live_prices[in_idx].is_none() || live_prices[out_idx].is_none() {
            continue;
        }
        let in_cat = usize::from(snap.tokens[in_idx].category);
        let out_cat = usize::from(snap.tokens[out_idx].category);
        if compromised_categories.get(in_cat).copied().unwrap_or(false)
            || compromised_categories.get(out_cat).copied().unwrap_or(false)
            || overlay.is_category_blocked(in_cat)
            || overlay.is_category_blocked(out_cat)
        {
            continue;
        }
        if !overlay.taker_sides_allowed(cfg, snap, in_idx, out_idx, valuations) {
            continue;
        }
        let addr_in = snap.tokens[in_idx].address;
        let addr_out = snap.tokens[out_idx].address;
        if state.is_in_cooldown((addr_in, addr_out), cooldown) {
            continue;
        }
        let Some(market_rate) = resolve_pair_market_rate(cfg, pair, valuations, market_rates, rate_max_age) else {
            continue;
        };
        let Some(depth) = state.get_fresh_depth((addr_in, addr_out), depth_max_age) else {
            continue;
        };

        let volume_buffer = pair.taker_volume_buffer.unwrap_or(cfg.taker.taker_volume_buffer);
        let min_trade_usd = pair.min_trade_usd.unwrap_or(cfg.taker.min_trade_usd);
        let max_trade_usd = pair.max_trade_usd.unwrap_or(cfg.taker.max_trade_usd) * notional_scale;
        if max_trade_usd < min_trade_usd {
            continue;
        }

        let Some(local) = size_taker_swap_local(
            snap,
            &live_prices,
            &depth.lanes,
            &TakerSizingParams {
                token_in_idx: in_idx,
                token_out_idx: out_idx,
                market_rate,
                volume_buffer,
                min_trade_usd,
                max_trade_usd,
                extra_edge_bps: overlay.extra_edge_bps,
                allow_risk_credit: overlay.allow_risk_credit,
                max_risk_credit_bps: overlay.max_risk_credit_bps,
            },
        ) else {
            continue;
        };

        let est_outer_gas = compute_taker_outer_gas_limit(
            depth.est_tx_gas,
            depth.est_execution_gas,
            cfg.taker.wrapper_gas_overhead,
            pre_want_fastlane,
            will_bundle_prices,
        );
        let pair_label = format!("{}->{}", pair.token_in, pair.token_out);
        let decision = pricing.price_taker_execution(&TakerPricingContext {
            pair_label: &pair_label,
            block_number: head.block_number,
            target_block: head.block_number + lookahead,
            inputs: TakerFireInputs {
                expected_surplus_usd: local.expected_surplus_usd,
                outer_gas_limit: est_outer_gas,
                base_fee_wei: head.base_fee_wei,
                mon_usd,
                required_surplus_gas_multiplier: cfg.taker.required_surplus_gas_multiplier,
                min_net_surplus_usd: cfg.taker.min_net_surplus_usd,
                fastlane_available: pre_fastlane_leader,
                fastlane_bid_pct: cfg.taker.fastlane_bid_pct,
                pga_tip_pct: cfg.taker.pga_tip_pct,
                max_fastlane_bid_mon: cfg.taker.max_fastlane_bid_mon,
                max_pga_tip_mon: cfg.taker.max_pga_tip_mon,
                min_pga_priority_fee_wei: pre_min_tip,
            },
        });
        if !decision.should_fire {
            continue;
        }
        if best
            .as_ref()
            .is_none_or(|b| decision.net_surplus_usd > b.prefilter_decision.net_surplus_usd)
        {
            best = Some(RankedCandidate {
                pair,
                in_idx,
                out_idx,
                addr_in,
                addr_out,
                volume_buffer,
                min_trade_usd,
                max_trade_usd,
                depth,
                local,
                prefilter_decision: decision,
            });
        }
    }

    let cand = best?;
    let tok_in = &snap.tokens[cand.in_idx];
    let tok_out = &snap.tokens[cand.out_idx];
    let price_in_usd = live_prices[cand.in_idx]?;
    let price_out_usd = live_prices[cand.out_idx]?;
    let extra_spread_units = (overlay.extra_edge_bps * 100.0).round().clamp(0.0, 999_999.0) as u64;

    // Check whether onchain `estimateIdealVolume` reflects the exact same fair prices we'll execute with.
    // If we're bundling a fresh price move via `executeTakerWithPrices`, onchain `eth_call` at `head`
    // would still see the pre-move price, so we use our exact local sizing evaluated at the new prices
    // while `PropAMMMooseTaker` still enforces the live onchain `minAmountOut` post-price-push!
    let prices_match_onchain = tok_in
        .price_usd
        .is_some_and(|p| ((p - price_in_usd).abs() / price_in_usd) < 5e-5)
        && tok_out
            .price_usd
            .is_some_and(|p| ((p - price_out_usd).abs() / price_out_usd) < 5e-5);

    let mut chosen_amount_in = cand.local.buffered_amount_in_raw;
    let mut used_onchain_sizing = false;

    if cfg.taker.use_onchain_sizing_call
        && shadow_mode != ShadowMode::Local
        && snap.taker_contract != [0u8; 20]
        && (!will_bundle_prices || prices_match_onchain)
    {
        let lane_tuples: Vec<(u128, u128, u128, u128)> =
            cand.depth.lanes.iter().map(MooseLaneDepth::to_abi_tuple).collect();
        let buffer_bps = ((cand.volume_buffer * 10_000.0).round() as u16).min(9_500);
        let est_call = encode_moose_taker_estimate_volume_call(
            cand.addr_in,
            cand.addr_out,
            cand.local.market_rate_wad,
            &lane_tuples,
            buffer_bps,
            cand.local.max_input_override_raw,
            extra_spread_units,
        );
        match rpc.eth_call_at(snap.taker_contract, &est_call, &head.block_tag()).await {
            Ok(ret) => match decode_moose_taker_sizing_result(&ret) {
                Ok(onchain) => {
                    used_onchain_sizing = true;
                    let onchain_surplus = (onchain.expected_surplus_usd_wad as f64) / 1e18;
                    if onchain.buffered_amount_in < 20 || onchain_surplus <= 0.0 {
                        debug!(
                            token_in = %cand.pair.token_in,
                            token_out = %cand.pair.token_out,
                            "onchain estimateIdealVolume returned non-profitable size; skipping"
                        );
                        return None;
                    }
                    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
                    let onchain_notional = (onchain.buffered_amount_in as f64 / in_scale) * price_in_usd;
                    if onchain_notional < cand.min_trade_usd || onchain_notional > cand.max_trade_usd {
                        return None;
                    }
                    chosen_amount_in = onchain.buffered_amount_in;
                }
                Err(err) => {
                    warn!(error = %err, "failed to decode PropAMMMooseTaker.estimateIdealVolume; skipping");
                    return None;
                }
            },
            Err(err) => {
                warn!(
                    token_in = %cand.pair.token_in,
                    token_out = %cand.pair.token_out,
                    error = %err,
                    "PropAMMMooseTaker.estimateIdealVolume eth_call failed; skipping"
                );
                return None;
            }
        }
    }

    // For rebasing xStocks with multiplier > 1e18, quantize `chosen_amount_in` down to an exact
    // share-representable balance so Moose's `XStockRounding.exactDebit` always succeeds cleanly.
    chosen_amount_in =
        quantize_xstock_representable_amount(chosen_amount_in, tok_in.is_rebasing, tok_in.stored_multiplier);
    if chosen_amount_in < 20 {
        return None;
    }

    // Fetch fresh verbatim EIP-191 signed Moose `swapDirect` execution calldata for `chosen_amount_in`.
    let quote = match moose
        .fetch_quote(
            cand.addr_in,
            cand.addr_out,
            chosen_amount_in,
            cfg.taker.moose_slippage_bps,
        )
        .await
    {
        Ok(q) => q,
        Err(err) => {
            warn!(
                token_in = %cand.pair.token_in,
                token_out = %cand.pair.token_out,
                amount_in = chosen_amount_in,
                error = %err,
                "Moose execution quote fetch failed"
            );
            state.record_failure();
            return None;
        }
    };

    // Update cached depth & verify external lanes (excluding our own PropAMM) have full capacity.
    let fresh_lanes = extract_depth_lanes(&quote.routes, tok_in.decimals, prop_amm);
    let tx_gas = if quote.tx_gas > 0 {
        quote.tx_gas
    } else {
        cand.depth.est_tx_gas
    };
    let exec_gas = if quote.execution_gas > 0 {
        quote.execution_gas
    } else {
        cand.depth.est_execution_gas
    };
    if fresh_lanes.is_empty() {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            "Moose execution quote returned zero external lanes after excluding self PropAMM; aborting"
        );
        return None;
    }
    state.update_depth((cand.addr_in, cand.addr_out), fresh_lanes.clone(), tx_gas, exec_gas);
    let total_fresh_external_cap = fresh_lanes
        .iter()
        .fold(0u128, |acc, l| acc.saturating_add(l.max_input_raw));
    if total_fresh_external_cap < chosen_amount_in {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            chosen_amount_in,
            total_fresh_external_cap,
            "Moose fresh external lane capacity below chosen amount_in; aborting"
        );
        return None;
    }

    // Refresh BOTH latest_head and latest_snap after the Moose HTTP round-trip so we never mix
    // stale pre-HTTP pool inventory/policy/generation with a newer block head!
    let fresh_head = latest_head.read().expect("latest_head lock").clone();
    let fresh_snap = latest_snap.read().expect("latest_snap lock").clone();
    if fresh_snap.registry_generation != snap.registry_generation
        || fresh_snap.paused
        || !fresh_snap.all_tokens_policy_ready()
        || (require_taker_contract && fresh_snap.taker_contract == [0u8; 20])
        || cand.in_idx >= fresh_snap.tokens.len()
        || cand.out_idx >= fresh_snap.tokens.len()
        || fresh_snap.tokens[cand.in_idx].address != cand.addr_in
        || fresh_snap.tokens[cand.out_idx].address != cand.addr_out
        || !fresh_snap.tokens[cand.in_idx].enabled
        || !fresh_snap.tokens[cand.out_idx].enabled
    {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            "pool snapshot changed generation/policy while Moose quote was in flight; aborting"
        );
        return None;
    }
    let fresh_tok_in = &fresh_snap.tokens[cand.in_idx];
    let fresh_tok_out = &fresh_snap.tokens[cand.out_idx];

    // Re-validate a coherent post-HTTP Monte + PolicyModule snapshot (fair values, market rate,
    // MON/USD, hedges, and compromised/blocked category status) against `fresh_snap`!
    let fresh_policy_ctx = PolicyContext {
        cfg,
        head: &fresh_head,
        snap: &fresh_snap,
        valuations,
        shorts,
    };
    let fresh_overlay = policy.evaluate_taker_policy(&TakerPolicyContext {
        cfg,
        head: &fresh_head,
        snap: &fresh_snap,
        valuations,
        shorts,
    });
    if fresh_overlay.halt_all_taking {
        debug!(policy = policy.name(), "taker halted by PolicyModule while Moose quote was in flight; aborting");
        return None;
    }
    let mut fresh_live_prices = resolve_live_prices(cfg, &fresh_snap, valuations);
    if let Some(overrides) = fresh_overlay.valuation_overrides_usd.as_ref() {
        for (dst, &ov) in fresh_live_prices.iter_mut().zip(overrides.iter()) {
            if let Some(px) = ov.filter(|p| p.is_finite() && *p > 0.0) {
                *dst = Some(px);
            }
        }
    }
    let fresh_price_in_usd = fresh_live_prices[cand.in_idx]?;
    let fresh_price_out_usd = fresh_live_prices[cand.out_idx]?;
    let fresh_mon_usd = resolve_mon_usd(cfg, &fresh_snap, &fresh_live_prices, valuations, market_rates, wmon)?;
    let fresh_market_rate = resolve_pair_market_rate(cfg, cand.pair, valuations, market_rates, rate_max_age)?;
    let fresh_compromised = policy.compute_compromised_categories(&fresh_policy_ctx);
    if !fresh_overlay.taker_sides_allowed(cfg, &fresh_snap, cand.in_idx, cand.out_idx, valuations) {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            "external or policy side control closed this direction while Moose quote was in flight; aborting"
        );
        return None;
    }
    let in_cat = usize::from(fresh_tok_in.category);
    let out_cat = usize::from(fresh_tok_out.category);
    if fresh_compromised.get(in_cat).copied().unwrap_or(false)
        || fresh_compromised.get(out_cat).copied().unwrap_or(false)
        || fresh_overlay.is_category_blocked(in_cat)
        || fresh_overlay.is_category_blocked(out_cat)
    {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            "category became compromised or policy-blocked while Moose quote was in flight; aborting"
        );
        return None;
    }

    let fresh_req = evaluate_taker_required_out(
        &fresh_snap,
        &fresh_live_prices,
        cand.in_idx,
        cand.out_idx,
        chosen_amount_in,
        fresh_overlay.extra_edge_bps,
        fresh_overlay.allow_risk_credit,
        fresh_overlay.max_risk_credit_bps,
    )?;
    let fresh_max_trade_usd = cand.pair.max_trade_usd.unwrap_or(cfg.taker.max_trade_usd)
        * fresh_overlay.max_trade_notional_scale.max(0.0);

    let in_scale = 10f64.powi(i32::from(fresh_tok_in.decimals));
    let out_scale = 10f64.powi(i32::from(fresh_tok_out.decimals));
    let chosen_human = (chosen_amount_in as f64) / in_scale;
    let fresh_notional_in_usd = chosen_human * fresh_price_in_usd;
    if fresh_notional_in_usd < cand.min_trade_usd || fresh_notional_in_usd > fresh_max_trade_usd {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            fresh_notional_in_usd,
            min_trade_usd = cand.min_trade_usd,
            max_trade_usd = fresh_max_trade_usd,
            "post-HTTP repriced notional outside [min_trade_usd, max_trade_usd]; aborting"
        );
        return None;
    }
    let fresh_exp_gross_out_human =
        moose_modeled_output_human(in_scale, fresh_market_rate, &fresh_lanes, chosen_human);
    let fresh_exp_gross_out_raw =
        ((fresh_exp_gross_out_human * out_scale).floor().clamp(0.0, u128::MAX as f64)) as u128;
    // If Moose's own signed `trade.minAmountOut` already exceeds our live modeled gross output,
    // `MooseAggregator.swapDirect` will deterministically revert onchain -> skip without burning gas!
    if quote.min_amount_out_raw > 0 && fresh_exp_gross_out_raw < quote.min_amount_out_raw {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            fresh_exp_gross_out_raw,
            moose_min_amount_out_raw = quote.min_amount_out_raw,
            "modeled gross output below Moose signed trade.minAmountOut; aborting"
        );
        return None;
    }

    // Deduct Moose's onchain SurplusFee drag (strictly as a protocol fee cost; Monte remains sole price signal!).
    let (surplus_fee_bps, surplus_fee_cap_bps) = moose.surplus_fee_params();
    let est_moose_fee_human = if surplus_fee_bps > 0 {
        estimate_signed_baseline_human(&quote.routes, fresh_tok_out.decimals, chosen_amount_in)
            .map(|baseline_human| {
                let trade_min_out_human = (quote.min_amount_out_raw as f64) / out_scale;
                estimate_moose_surplus_fee_human(
                    fresh_exp_gross_out_human,
                    baseline_human,
                    trade_min_out_human,
                    surplus_fee_bps,
                    surplus_fee_cap_bps,
                )
            })
            .unwrap_or(0.0)
    } else {
        0.0
    };
    let fresh_exp_net_out_human = (fresh_exp_gross_out_human - est_moose_fee_human).max(0.0);
    let fresh_exp_net_out_raw = ((fresh_exp_net_out_human * out_scale).floor().clamp(0.0, u128::MAX as f64)) as u128;
    if fresh_exp_net_out_raw <= fresh_req.min_amount_out_raw {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            fresh_exp_net_out_raw,
            min_amount_out_raw = fresh_req.min_amount_out_raw,
            est_moose_fee_human,
            "net expected output after Moose surplus fee no longer clears reservation floor; aborting"
        );
        return None;
    }
    let chosen_surplus_usd = fresh_exp_net_out_human * fresh_price_out_usd - fresh_req.required_out_usd;

    // Determine whether this trade depends on bundling fresh Monte prices and build a coherent
    // PricePlan from the EXACT same post-HTTP state (never downgrading a price-dependent trade!).
    let prices_match_onchain_now = fresh_tok_in
        .price_usd
        .is_some_and(|p| ((p - fresh_price_in_usd).abs() / fresh_price_in_usd) < 5e-5)
        && fresh_tok_out
            .price_usd
            .is_some_and(|p| ((p - fresh_price_out_usd).abs() / fresh_price_out_usd) < 5e-5);
    let requires_bundled_prices = !prices_match_onchain_now;
    let bundled_price_plan = if shadow_mode != ShadowMode::Off {
        None
    } else if will_bundle_prices {
        match policy.evaluate_maker_prices(&fresh_policy_ctx) {
            Ok(plan) => {
                // Ensure the built price plan actually carries the exact same fresh valuations for both endpoints!
                let in_ok = (plan.sides_mask & (0b11u64 << (cand.in_idx * 2))) != 0
                    && (plan.prices_usd[cand.in_idx] - fresh_price_in_usd).abs() <= fresh_price_in_usd * 1e-6;
                let out_ok = (plan.sides_mask & (0b11u64 << (cand.out_idx * 2))) != 0
                    && (plan.prices_usd[cand.out_idx] - fresh_price_out_usd).abs() <= fresh_price_out_usd * 1e-6;
                if !in_ok || !out_ok {
                    debug!(
                        token_in = %cand.pair.token_in,
                        token_out = %cand.pair.token_out,
                        "bundled price plan drifted or lost fresh endpoint valuation after Moose quote; aborting"
                    );
                    return None;
                }
                Some(plan)
            }
            Err(err) => {
                if requires_bundled_prices {
                    debug!(
                        token_in = %cand.pair.token_in,
                        token_out = %cand.pair.token_out,
                        error = %err,
                        "cannot build required bundled price plan after Moose quote; aborting"
                    );
                    return None;
                }
                None
            }
        }
    } else if requires_bundled_prices {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            "fresh Monte prices diverged from onchain marks while price bundling is unavailable; aborting"
        );
        return None;
    } else {
        None
    };

    // Coordinate SendTimingModule -> target validator -> exact route gas limit -> ExecutionPricingModule!
    // Ensures custom timing target-block overrides AND DirectPga fallbacks always use the exact
    // validator's FastLane status and exact outer gas limit (never inflating DirectPga with FastLane gas!).
    let pair_label = format!("{}->{}", cand.pair.token_in, cand.pair.token_out);
    let min_pga_tip_now = compute_min_tip(fresh_head.base_fee_wei);
    let actual_bundles_prices = bundled_price_plan.is_some();

    let price_for_target = |target_blk: u64| -> (u64, TakerFireDecision, bool) {
        let fl_leader = check_fastlane_target(target_blk);
        let try_fl =
            fl_leader && cfg.taker.fastlane_bid_pct > 0.0 && cfg.taker.max_fastlane_bid_mon > 0.0;
        let gas_initial = compute_taker_outer_gas_limit(
            tx_gas,
            exec_gas,
            cfg.taker.wrapper_gas_overhead,
            try_fl,
            actual_bundles_prices,
        );
        let dec = pricing.price_taker_execution(&TakerPricingContext {
            pair_label: &pair_label,
            block_number: fresh_head.block_number,
            target_block: target_blk,
            inputs: TakerFireInputs {
                expected_surplus_usd: chosen_surplus_usd,
                outer_gas_limit: gas_initial,
                base_fee_wei: fresh_head.base_fee_wei,
                mon_usd: fresh_mon_usd,
                required_surplus_gas_multiplier: cfg.taker.required_surplus_gas_multiplier,
                min_net_surplus_usd: cfg.taker.min_net_surplus_usd,
                fastlane_available: fl_leader,
                fastlane_bid_pct: cfg.taker.fastlane_bid_pct,
                pga_tip_pct: cfg.taker.pga_tip_pct,
                max_fastlane_bid_mon: cfg.taker.max_fastlane_bid_mon,
                max_pga_tip_mon: cfg.taker.max_pga_tip_mon,
                min_pga_priority_fee_wei: min_pga_tip_now,
            },
        });
        // If FastLane gas was estimated but pricing fell back to DirectPga, recompute with exact
        // DirectPga outer gas so neither the gas limit nor the hurdle is inflated by ~1.5M gas!
        if try_fl && matches!(dec.payment, prop_amm_core::taker::TakerPayment::DirectPga { .. }) {
            let gas_pga = compute_taker_outer_gas_limit(
                tx_gas,
                exec_gas,
                cfg.taker.wrapper_gas_overhead,
                false,
                actual_bundles_prices,
            );
            let dec_pga = pricing.price_taker_execution(&TakerPricingContext {
                pair_label: &pair_label,
                block_number: fresh_head.block_number,
                target_block: target_blk,
                inputs: TakerFireInputs {
                    expected_surplus_usd: chosen_surplus_usd,
                    outer_gas_limit: gas_pga,
                    base_fee_wei: fresh_head.base_fee_wei,
                    mon_usd: fresh_mon_usd,
                    required_surplus_gas_multiplier: cfg.taker.required_surplus_gas_multiplier,
                    min_net_surplus_usd: cfg.taker.min_net_surplus_usd,
                    fastlane_available: false,
                    fastlane_bid_pct: cfg.taker.fastlane_bid_pct,
                    pga_tip_pct: cfg.taker.pga_tip_pct,
                    max_fastlane_bid_mon: cfg.taker.max_fastlane_bid_mon,
                    max_pga_tip_mon: cfg.taker.max_pga_tip_mon,
                    min_pga_priority_fee_wei: min_pga_tip_now,
                },
            });
            return (gas_pga, dec_pga, false);
        }
        (gas_initial, dec, fl_leader)
    };

    let default_target = fresh_head.block_number + lookahead;
    let (mut final_outer_gas, mut final_decision, default_fl) = price_for_target(default_target);

    let timing_dec = timing.decide_taker_send(&TakerTimingContext {
        pair_label: &pair_label,
        head_block: fresh_head.block_number,
        fastlane_available: default_fl,
        expected_surplus_usd: chosen_surplus_usd,
        net_surplus_usd: final_decision.net_surplus_usd,
        in_cooldown: state.is_in_cooldown((cand.addr_in, cand.addr_out), cooldown),
        is_backed_off: state.is_backed_off(),
    });
    if !timing_dec.allow_send {
        debug!(
            pair = %pair_label,
            reason = timing_dec.reason,
            "taker candidate deferred by SendTimingModule"
        );
        return None;
    }
    let target_block = timing_dec.target_block;
    let valid_until_block = timing_dec.valid_until_block;
    if target_block != default_target {
        let (re_gas, re_dec, _) = price_for_target(target_block);
        final_outer_gas = re_gas;
        final_decision = re_dec;
    }
    if !final_decision.should_fire {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            target_block,
            surplus_usd = chosen_surplus_usd,
            hurdle_usd = final_decision.min_gas_hurdle_usd,
            reason = final_decision.reason,
            "taker candidate aborted on final Moose gas/depth/fee check"
        );
        return None;
    }

    let fresh_extra_spread_units =
        (fresh_overlay.extra_edge_bps * 100.0).round().clamp(0.0, 999_999.0) as u64;
    let taker_calldata = encode_moose_taker_swap_calldata(
        &quote.tx_data,
        fresh_extra_spread_units,
        fresh_req.min_amount_out_raw,
    );

    info!(
        pair = %format!("{}->{}", cand.pair.token_in, cand.pair.token_out),
        amount_in = chosen_amount_in,
        planned_min_out = fresh_req.min_amount_out_raw,
        est_moose_fee = format!("{:.6}", est_moose_fee_human),
        surplus_usd = format!("{:.4}", chosen_surplus_usd),
        gas_hurdle_usd = format!("{:.4}", final_decision.min_gas_hurdle_usd),
        net_surplus_usd = format!("{:.4}", final_decision.net_surplus_usd),
        outer_gas = final_outer_gas,
        onchain_sized = used_onchain_sizing,
        payment = ?final_decision.payment,
        "prepared Moose taker submission"
    );

    Some(TakerSubmission {
        pair_label: format!("{}->{}", cand.pair.token_in, cand.pair.token_out),
        addr_in: cand.addr_in,
        addr_out: cand.addr_out,
        amount_in_raw: chosen_amount_in,
        planned_min_amount_out_raw: fresh_req.min_amount_out_raw,
        expected_gross_out_human: fresh_exp_gross_out_human,
        expected_net_out_human: fresh_exp_net_out_human,
        est_moose_fee_usd: est_moose_fee_human * fresh_price_out_usd,
        expected_surplus_usd: chosen_surplus_usd,
        decision: final_decision,
        outer_gas_limit: final_outer_gas,
        taker_calldata,
        used_onchain_sizing,
        fresh_head,
        target_block,
        valid_until_block,
        send_at: timing_dec.send_at,
        min_pga_tip_wei: min_pga_tip_now,
        bundled_price_plan,
        requires_bundled_prices,
    })
}

/// Helper exposing payment classification cleanly for telemetry / callers.
pub fn is_fastlane_payment(p: &TakerPayment) -> bool {
    matches!(p, TakerPayment::FastLane { .. })
}

#[cfg(test)]
mod tests {
    use super::*;
    use prop_amm_core::config::{
        CadenceConfig, ChainConfig, ContractConfig, GasConfig, LendingConfig, MonteConfig,
        RiskConfig, SendersConfig, ShadowConfig, TakerConfig, TokenConfig,
    };

    #[test]
    fn resolve_pair_market_rate_supports_fixed_price_fallback_and_invert_rate() {
        let cfg = BotConfig {
            chain: ChainConfig {
                chain_id: 143,
                rpc_urls: vec!["http://127.0.0.1:8545".into()],
                block_time_ms: 300,
                head_poll_ms: 100,
                exec_events: Default::default(),
            },
            contract: ContractConfig {
                prop_amm_address: "0x1111111111111111111111111111111111111111".into(),
                factory_address: None,
                wmon_address: "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A".into(),
                fastlane_auction_address: "0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58".into(),
            },
            monte: MonteConfig {
                nats_addr: "127.0.0.1:4222".into(),
                strategy_status_subjects: vec![],
                valuation_subjects: vec![],
                offchain_short_subjects: vec![],
                side_control_subjects: vec![],
                allowed_strategy_ids: vec![],
                monte_strategy_json: None,
                max_feed_silence_secs: 10.0,
                tokens: vec![
                    TokenConfig {
                        symbol: "USDC".into(),
                        address: "0x754704Bc059F8C67012fEd69BC8A327a5aafb603".into(),
                        decimals: 6,
                        category: 0,
                        is_rebasing: false,
                        fixed_price_usd: Some(1.0),
                        monte_valuation_key: None,
                        monte_position_instrument: None,
                        monte_position_unit_scale: 1.0,
                        monte_strategy_id: None,
                        bid_spread_bps: 1.0,
                        ask_spread_bps: 1.0,
                        volume_rate_bps_per_1000_usd: 0.0,
                        wrapper_kind: 0,
                        wrapper_coeff: 0.0,
                        wrapper_refund_permille: 0,
                    },
                    TokenConfig {
                        symbol: "WMON".into(),
                        address: "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A".into(),
                        decimals: 18,
                        category: 1,
                        is_rebasing: false,
                        fixed_price_usd: None,
                        monte_valuation_key: Some("mon_fair_usd".into()),
                        monte_position_instrument: None,
                        monte_position_unit_scale: 1.0,
                        monte_strategy_id: None,
                        bid_spread_bps: 2.0,
                        ask_spread_bps: 2.0,
                        volume_rate_bps_per_1000_usd: 0.1,
                        wrapper_kind: 0,
                        wrapper_coeff: 0.0,
                        wrapper_refund_permille: 0,
                    },
                ],
                categories: vec![],
                pair_spreads_bps: Default::default(),
            },
            risk: RiskConfig::default(),
            cadence: CadenceConfig::default(),
            gas: GasConfig::default(),
            senders: SendersConfig::default(),
            lending: LendingConfig::default(),
            taker: TakerConfig::default(),
            shadow: ShadowConfig::default(),
            metrics: Default::default(),
        };

        let vals = ValuationStore::new();
        let rates = MarketRateStore::new();
        vals.update("wmon_dex_ask_usd", 0.05, true, "test");
        vals.update("wmon_dex_bid_usd", 0.049, true, "test");

        // USDC -> WMON omitting in_key (uses USDC fixed_price_usd = 1.0) => 1.0 / 0.05 = 20.0 WMON/USDC
        let buy_wmon = TakerPairConfig {
            token_in: "USDC".into(),
            token_out: "WMON".into(),
            monte_market_rate_key: None,
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: Some("wmon_dex_ask_usd".into()),
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: None,
            min_trade_usd: None,
            max_trade_usd: None,
            depth_probe_usd: None,
        };
        let r_buy = resolve_pair_market_rate(&cfg, &buy_wmon, &vals, &rates, Duration::from_secs(5)).unwrap();
        assert!((r_buy - 20.0).abs() < 1e-9);

        // WMON -> USDC omitting out_key (uses USDC fixed_price_usd = 1.0) => 0.049 / 1.0 = 0.049 USDC/WMON
        let sell_wmon = TakerPairConfig {
            token_in: "WMON".into(),
            token_out: "USDC".into(),
            monte_market_rate_key: None,
            monte_onchain_price_in_key: Some("wmon_dex_bid_usd".into()),
            monte_onchain_price_out_key: None,
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: None,
            min_trade_usd: None,
            max_trade_usd: None,
            depth_probe_usd: None,
        };
        let r_sell = resolve_pair_market_rate(&cfg, &sell_wmon, &vals, &rates, Duration::from_secs(5)).unwrap();
        assert!((r_sell - 0.049).abs() < 1e-9);

        // Single direct key with invert_rate = true => 1 / 0.05 = 20.0
        let inv_pair = TakerPairConfig {
            token_in: "USDC".into(),
            token_out: "WMON".into(),
            monte_market_rate_key: Some("wmon_dex_ask_usd".into()),
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: None,
            invert_rate: true,
            monte_strategy_id: None,
            taker_volume_buffer: None,
            min_trade_usd: None,
            max_trade_usd: None,
            depth_probe_usd: None,
        };
        let r_inv = resolve_pair_market_rate(&cfg, &inv_pair, &vals, &rates, Duration::from_secs(5)).unwrap();
        assert!((r_inv - 20.0).abs() < 1e-9);
    }
}
