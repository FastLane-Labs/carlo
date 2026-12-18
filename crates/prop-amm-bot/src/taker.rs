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
use crate::moose::{MooseClient, extract_depth_lanes};
use crate::rpc::{BlockHead, RpcClient};
use crate::state::{MarketRateStore, ValuationStore};
use prop_amm_core::config::{BotConfig, TakerPairConfig};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::{
    MooseLaneDepth, TakerFireDecision, TakerFireInputs, TakerPayment, TakerSizingParams,
    compute_taker_outer_gas_limit, evaluate_taker_fire, moose_modeled_output_human,
    size_taker_swap_local,
};
use prop_amm_core::wire::{
    decode_moose_taker_sizing_result, encode_moose_taker_estimate_volume_call,
    encode_moose_taker_swap_calldata, format_address, parse_address,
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
    pub expected_surplus_usd: f64,
    pub decision: TakerFireDecision,
    pub outer_gas_limit: u64,
    pub taker_calldata: Vec<u8>,
    pub used_onchain_sizing: bool,
    /// Fresh head observed AFTER the Moose HTTP quote round-trip (used for target_block & baseFee).
    pub fresh_head: BlockHead,
    pub target_block: u64,
    pub min_pga_tip_wei: u128,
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
            let hex_lower = format_address(&tok.address);
            let ct = cfg
                .monte
                .tokens
                .iter()
                .find(|t| t.address.eq_ignore_ascii_case(&hex_lower))?;
            if let Some(fixed) = ct.fixed_price_usd {
                return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
            }
            let key = ct.monte_valuation_key.as_deref()?;
            valuations.get_fresh_scoped(ct.monte_strategy_id.as_deref(), key, max_age)
        })
        .collect()
}

/// Resolves the live USD price of native MON for computing gas hurdle & FastLane bid sizing.
fn resolve_mon_usd(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    wmon: [u8; 20],
) -> Option<f64> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    if let Some(key) = cfg.taker.mon_valuation_key.as_deref().filter(|s| !s.trim().is_empty())
        && let Some(px) = valuations
            .get_fresh(key, max_age)
            .or_else(|| market_rates.get_fresh(key, max_age))
    {
        return Some(px);
    }
    if let Some(idx) = snap.tokens.iter().position(|t| t.address == wmon) {
        let live = resolve_live_prices(cfg, snap, valuations);
        if let Some(px) = live.get(idx).copied().flatten() {
            return Some(px);
        }
        if let Some(px) = snap.tokens[idx].price_usd.filter(|p| p.is_finite() && *p > 0.0) {
            return Some(px);
        }
    }
    None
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
fn resolve_pair_market_rate(
    pair: &TakerPairConfig,
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    max_age: Duration,
) -> Option<f64> {
    let sid = pair.monte_strategy_id.as_deref();
    if let Some(rate_key) = pair.monte_market_rate_key.as_deref().filter(|s| !s.trim().is_empty()) {
        return lookup_signal_value(valuations, market_rates, sid, rate_key, max_age);
    }
    let k_in = pair.monte_onchain_price_in_key.as_deref()?;
    let k_out = pair.monte_onchain_price_out_key.as_deref()?;
    let px_in = lookup_signal_value(valuations, market_rates, sid, k_in, max_age)?;
    let px_out = lookup_signal_value(valuations, market_rates, sid, k_out, max_age)?;
    let rate = px_in / px_out;
    (rate.is_finite() && rate > 0.0).then_some(rate)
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
    market_rate: f64,
    volume_buffer: f64,
    min_trade_usd: f64,
    depth: CachedPairDepth,
    local: prop_amm_core::taker::TakerLocalSizing,
    prefilter_decision: TakerFireDecision,
}

/// Evaluates all configured taker pairs against live Monte fair values, Monte onchain market rates,
/// and cached Moose depth profiles, skips any category whose risk/hedge/valuation dependencies are
/// compromised, optionally calls `PropAMMMooseTaker.estimateIdealVolume` onchain with exact
/// `extra_spread_units`, fetches fresh verbatim Moose `swapDirect` calldata for the buffered volume,
/// and re-evaluates the latest block head + FastLane leader + `required_surplus_gas_multiplier` gate
/// AFTER the Moose HTTP call before returning a ready `TakerSubmission`.
#[allow(clippy::too_many_arguments)]
pub async fn plan_best_taker_submission(
    cfg: &BotConfig,
    rpc: &RpcClient,
    moose: &MooseClient,
    leader: &FastLaneLeaderClient,
    latest_head: &Arc<RwLock<BlockHead>>,
    state: &TakerRuntimeState,
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    valuations: &ValuationStore,
    market_rates: &MarketRateStore,
    compromised_categories: &[bool],
    will_bundle_prices: bool,
) -> Option<TakerSubmission> {
    if !cfg.taker.enabled
        || snap.paused
        || snap.token_count == 0
        || snap.taker_contract == [0u8; 20]
        || !snap.all_tokens_policy_ready()
        || state.is_backed_off()
    {
        return None;
    }

    let leader_stale = Duration::from_millis(cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
    let lookahead = cfg.cadence.fastlane.lookahead_blocks.max(1);
    let check_fastlane = |blk: u64| -> bool {
        cfg.cadence.fastlane.enabled && leader.is_fastlane_enabled(blk + lookahead, leader_stale) == Some(true)
    };
    let compute_min_tip = |base_fee_wei: u128| -> u128 {
        let pct_tip = ((base_fee_wei as f64) * (cfg.gas.priority_fee_pct_of_base_fee / 100.0)).round() as u128;
        let floor_tip = (cfg.gas.min_priority_fee_gwei * 1e9).round() as u128;
        pct_tip.max(floor_tip)
    };

    let pre_fastlane = check_fastlane(head.block_number);
    let pre_min_tip = compute_min_tip(head.base_fee_wei);

    let mon_usd = resolve_mon_usd(cfg, snap, valuations, market_rates, wmon)?;
    let live_prices = resolve_live_prices(cfg, snap, valuations);
    let rate_max_age = Duration::from_millis(cfg.taker.stale_market_rate_ms);
    let depth_max_age = Duration::from_secs(cfg.taker.depth_refresh_secs.saturating_mul(4).max(30));
    let cooldown = Duration::from_millis(cfg.taker.cooldown_ms);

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
        // Require fresh Monte fair values for BOTH endpoints AND non-compromised risk categories
        // (e.g. if an offchain hedge position dropped out under lambda > 0, never trade that category!).
        if live_prices[in_idx].is_none() || live_prices[out_idx].is_none() {
            continue;
        }
        let in_cat = usize::from(snap.tokens[in_idx].category);
        let out_cat = usize::from(snap.tokens[out_idx].category);
        if compromised_categories.get(in_cat).copied().unwrap_or(false)
            || compromised_categories.get(out_cat).copied().unwrap_or(false)
        {
            continue;
        }
        let addr_in = snap.tokens[in_idx].address;
        let addr_out = snap.tokens[out_idx].address;
        if state.is_in_cooldown((addr_in, addr_out), cooldown) {
            continue;
        }
        let Some(market_rate) = resolve_pair_market_rate(pair, valuations, market_rates, rate_max_age) else {
            continue;
        };
        let Some(depth) = state.get_fresh_depth((addr_in, addr_out), depth_max_age) else {
            continue;
        };

        let volume_buffer = pair.taker_volume_buffer.unwrap_or(cfg.taker.taker_volume_buffer);
        let min_trade_usd = pair.min_trade_usd.unwrap_or(cfg.taker.min_trade_usd);
        let max_trade_usd = pair.max_trade_usd.unwrap_or(cfg.taker.max_trade_usd);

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
                extra_edge_bps: cfg.taker.extra_edge_bps,
                allow_risk_credit: cfg.taker.allow_risk_credit,
                max_risk_credit_bps: cfg.taker.max_risk_credit_bps,
            },
        ) else {
            continue;
        };

        let est_outer_gas = compute_taker_outer_gas_limit(
            depth.est_tx_gas,
            depth.est_execution_gas,
            cfg.taker.wrapper_gas_overhead,
            pre_fastlane,
            will_bundle_prices,
        );
        let decision = evaluate_taker_fire(&TakerFireInputs {
            expected_surplus_usd: local.expected_surplus_usd,
            outer_gas_limit: est_outer_gas,
            base_fee_wei: head.base_fee_wei,
            mon_usd,
            required_surplus_gas_multiplier: cfg.taker.required_surplus_gas_multiplier,
            min_net_surplus_usd: cfg.taker.min_net_surplus_usd,
            fastlane_available: pre_fastlane,
            fastlane_bid_pct: cfg.taker.fastlane_bid_pct,
            pga_tip_pct: cfg.taker.pga_tip_pct,
            max_fastlane_bid_mon: cfg.taker.max_fastlane_bid_mon,
            max_pga_tip_mon: cfg.taker.max_pga_tip_mon,
            min_pga_priority_fee_wei: pre_min_tip,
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
                market_rate,
                volume_buffer,
                min_trade_usd,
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
    let extra_spread_units = (cfg.taker.extra_edge_bps * 100.0).round().clamp(0.0, 999_999.0) as u64;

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
    let mut chosen_surplus_usd = cand.local.expected_surplus_usd;
    let mut chosen_req_out_usd = cand.local.required_out_usd;
    let mut used_onchain_sizing = false;

    if cfg.taker.use_onchain_sizing_call && (!will_bundle_prices || prices_match_onchain) {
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
                    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
                    let onchain_notional = (onchain.buffered_amount_in as f64 / in_scale) * price_in_usd;
                    if onchain_notional < cand.min_trade_usd {
                        return None;
                    }
                    chosen_amount_in = onchain.buffered_amount_in;
                    chosen_surplus_usd = onchain_surplus;
                    chosen_req_out_usd = (onchain.expected_output as f64 / out_scale) * price_out_usd - onchain_surplus;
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

    // Update cached depth & re-check surplus against the fresh route depth!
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
    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
    let chosen_human = (chosen_amount_in as f64) / in_scale;
    let fresh_exp_out_human = moose_modeled_output_human(in_scale, cand.market_rate, &fresh_lanes, chosen_human);
    let fresh_exp_out_usd = fresh_exp_out_human * price_out_usd;
    let fresh_surplus = fresh_exp_out_usd - chosen_req_out_usd;
    chosen_surplus_usd = chosen_surplus_usd.min(fresh_surplus);

    // Re-read latest block head & re-evaluate FastLane leader AFTER the Moose HTTP round-trip!
    let fresh_head = latest_head.read().expect("latest_head lock").clone();
    let target_block = fresh_head.block_number + lookahead;
    let fastlane_now = check_fastlane(fresh_head.block_number);
    let min_pga_tip_now = compute_min_tip(fresh_head.base_fee_wei);

    let final_outer_gas = compute_taker_outer_gas_limit(
        tx_gas,
        exec_gas,
        cfg.taker.wrapper_gas_overhead,
        fastlane_now,
        will_bundle_prices,
    );
    let final_decision = evaluate_taker_fire(&TakerFireInputs {
        expected_surplus_usd: chosen_surplus_usd,
        outer_gas_limit: final_outer_gas,
        base_fee_wei: fresh_head.base_fee_wei,
        mon_usd,
        required_surplus_gas_multiplier: cfg.taker.required_surplus_gas_multiplier,
        min_net_surplus_usd: cfg.taker.min_net_surplus_usd,
        fastlane_available: fastlane_now,
        fastlane_bid_pct: cfg.taker.fastlane_bid_pct,
        pga_tip_pct: cfg.taker.pga_tip_pct,
        max_fastlane_bid_mon: cfg.taker.max_fastlane_bid_mon,
        max_pga_tip_mon: cfg.taker.max_pga_tip_mon,
        min_pga_priority_fee_wei: min_pga_tip_now,
    });
    if !final_decision.should_fire {
        debug!(
            token_in = %cand.pair.token_in,
            token_out = %cand.pair.token_out,
            surplus_usd = chosen_surplus_usd,
            hurdle_usd = final_decision.min_gas_hurdle_usd,
            reason = final_decision.reason,
            "taker candidate aborted on final Moose gas/depth check"
        );
        return None;
    }

    let taker_calldata = encode_moose_taker_swap_calldata(&quote.tx_data, extra_spread_units);

    info!(
        pair = %format!("{}->{}", cand.pair.token_in, cand.pair.token_out),
        amount_in = chosen_amount_in,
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
        expected_surplus_usd: chosen_surplus_usd,
        decision: final_decision,
        outer_gas_limit: final_outer_gas,
        taker_calldata,
        used_onchain_sizing,
        fresh_head,
        target_block,
        min_pga_tip_wei: min_pga_tip_now,
    })
}

/// Helper exposing payment classification cleanly for telemetry / callers.
pub fn is_fastlane_payment(p: &TakerPayment) -> bool {
    matches!(p, TakerPayment::FastLane { .. })
}
