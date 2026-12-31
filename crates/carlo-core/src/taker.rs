//! Core offchain mirror of `PropAMMMooseTaker` onchain sizing & simplified taker fire gate.
//!
//! Design principles:
//! 1. Moose calldata is used ONLY for adaptive onchain routing and liquidity depth (`maxInput`,
//!    normalized `-r1/r0`, `-r2/r0`). Moose's stale `r0Wad` spot quote is stripped and NEVER used
//!    as a price signal.
//! 2. Trade sizing anchors Moose's liquidity depth at Monte's live onchain market rate and solves
//!    against the exact Maker Page 0 inventory leans, Kelly covariance risk, volume-rate, wrapper,
//!    and inventory-cap formulae, then applies `taker_volume_buffer` (`buffered = ideal * (1 - buf)`).
//! 3. Inclusion gas is excluded from onchain `minAmountOut` (sunk once executing on Monad), while
//!    the offchain fire gate enforces `expected_surplus_usd > raw_gas_cost_usd * required_surplus_gas_multiplier`.

use crate::snapshot::DecodedPoolSnapshot;

const WAD_F64: f64 = 1e18;
pub const MONAD_MAX_TX_GAS: u64 = 30_000_000;
/// Moose `DirectSwapPolicy.MIN_EXECUTION_GAS` lower bound for `Trade.executionGas`.
pub const MOOSE_MIN_EXECUTION_GAS: u64 = 500_000;
/// Moose `DirectSwapPolicy.MAX_EXECUTION_GAS` upper bound for `Trade.executionGas`.
pub const MOOSE_MAX_EXECUTION_GAS: u64 = 20_000_000;
/// Moose engine gas floor used when an order can saturate both a continuous direct maker and its
/// shared multi-hop corridor (`sharedDepthFits`).
pub const MOOSE_SHARED_DEPTH_EXECUTION_GAS: u64 = 12_500_000;
/// Maximum anchor distance at inclusion per DirectSwapPolicy.
pub const MOOSE_MAX_ANCHOR_LAG_BLOCKS: u64 = 67;

/// Raw Moose `SwapMath.Curve` parameters decoded from `/v1/depth/stream` `routes`.
#[derive(Clone, Debug)]
pub struct MooseCurveRaw {
    pub input_scale: f64,
    pub output_scale: Option<f64>,
    pub r0_wad: f64,
    pub r1_wad: f64,
    pub r2_wad: f64,
    pub max_input_raw: u128,
}

/// Depth-only lane profile matching `PropAMMMooseTaker.MooseLaneDepth`.
/// Stripped of Moose's stale absolute `r0Wad` spot price; retains capacity, relative starting
/// tier discount below the best lane (`start_offset_wad = (r0_best - r0_i) / r0_best`), and
/// normalized fractional impact slopes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MooseLaneDepth {
    pub max_input_raw: u128,
    /// Relative fractional discount below the best lane in WAD (`0` for the top lane).
    pub start_offset_wad: u128,
    /// Linear fractional impact per 1 human `token_in` (WAD).
    pub slope_wad_per_input: u128,
    /// Quadratic fractional curvature per `(1 human token_in)^2` (WAD).
    pub quad_wad_per_input2: i128,
}

impl MooseLaneDepth {
    /// The onchain sizing helper has unsigned curvature. Execution uses the signed route unchanged.
    pub fn to_abi_tuple(&self) -> Option<(u128, u128, u128, u128)> {
        Some((
            self.max_input_raw,
            self.start_offset_wad,
            self.slope_wad_per_input,
            u128::try_from(self.quad_wad_per_input2).ok()?,
        ))
    }
}

/// Normalizes a Moose `SwapMath.Curve` into a depth-only `MooseLaneDepth` per 1 human `token_in`.
///
/// `best_r0_wad` is the highest `r0_wad` among active lanes in the same Moose snapshot, used ONLY
/// to compute this lane's dimensionless relative starting offset `(best_r0 - r0) / best_r0` (so a
/// deep 30bp-fee pool is not mistaken for 0bp top-of-book depth). Absolute spot prices are NEVER
/// retained; all sizing remains anchored to Monte's live onchain `market_rate`.
pub fn extract_depth_lane(curve: &MooseCurveRaw, token_in_decimals: u8) -> Option<MooseLaneDepth> {
    extract_depth_lane_with_offset(curve, token_in_decimals, curve.r0_wad)
}

pub fn extract_depth_lane_with_offset(
    curve: &MooseCurveRaw,
    token_in_decimals: u8,
    best_r0_wad: f64,
) -> Option<MooseLaneDepth> {
    if curve.max_input_raw == 0
        || !curve.r0_wad.is_finite()
        || curve.r0_wad <= 0.0
        || !curve.input_scale.is_finite()
        || curve.input_scale <= 0.0
    {
        return None;
    }
    let token_in_scale = 10f64.powi(i32::from(token_in_decimals));
    let scale_ratio = token_in_scale / curve.input_scale;
    if !scale_ratio.is_finite() || scale_ratio <= 0.0 {
        return None;
    }

    let rel_offset = if best_r0_wad.is_finite() && best_r0_wad > curve.r0_wad {
        ((best_r0_wad - curve.r0_wad) / best_r0_wad).clamp(0.0, 1.0)
    } else {
        0.0
    };
    if rel_offset >= 1.0 {
        return None;
    }

    let neg_r1 = if curve.r1_wad.is_finite() && curve.r1_wad < 0.0 {
        -curve.r1_wad
    } else {
        0.0
    };
    let neg_r2 = -curve.r2_wad;
    let k1 = (neg_r1 / curve.r0_wad) * scale_ratio;
    let k2 = (neg_r2 / curve.r0_wad) * scale_ratio * scale_ratio;
    if !k1.is_finite() || !k2.is_finite() || k1 < 0.0 {
        return None;
    }

    // Clamp to contract's quadratic safe ceiling (1e36 WAD) so extremely illiquid pools never overflow.
    let start_offset_wad = ((rel_offset * WAD_F64).round().clamp(0.0, WAD_F64 - 1.0)) as u128;
    let slope_wad_per_input = ((k1 * WAD_F64).round().clamp(0.0, 1e36)) as u128;
    let quad_wad_per_input2 = ((k2 * WAD_F64).round().clamp(-1e36, 1e36)) as i128;
    // Stop at the turning point of the encoded marginal. The inverse has
    // no decreasing branch beyond it, even if the pool has more liquidity.
    let mut max_input_raw = curve.max_input_raw;
    if quad_wad_per_input2 < 0 {
        let turn = crate::wire::mul_div_u128(
            slope_wad_per_input,
            10u128.checked_pow(u32::from(token_in_decimals))?,
            quad_wad_per_input2.unsigned_abs(),
        );
        max_input_raw = max_input_raw.min(turn);
        if max_input_raw == 0 {
            return None;
        }
    }
    Some(MooseLaneDepth {
        max_input_raw,
        start_offset_wad,
        slope_wad_per_input,
        quad_wad_per_input2,
    })
}

/// Parameters controlling local sizing for one directed taker swap (`token_in -> token_out`).
#[derive(Clone, Debug)]
pub struct TakerSizingParams {
    /// Token index PropAMM sells to Moose (Maker's `tokenOut`).
    pub token_in_idx: usize,
    /// Token index PropAMM receives from Moose (Maker's `tokenIn`).
    pub token_out_idx: usize,
    /// Backend-supplied onchain market rate (human `token_out` per 1 human `token_in`) from Monte.
    pub market_rate: f64,
    /// Fractional volume haircut in `[0.0, 0.95]` (`buffered = ideal * (1 - volume_buffer)`).
    pub volume_buffer: f64,
    pub min_trade_usd: f64,
    pub max_trade_usd: f64,
    pub extra_edge_bps: f64,
    pub allow_risk_credit: bool,
    pub max_risk_credit_bps: u16,
}

#[derive(Clone, Debug)]
pub struct TakerLocalSizing {
    /// Remaining room before this swap, used for competing outputs in a batch.
    pub output_category_room_usd: f64,
    pub ideal_amount_in_raw: u128,
    pub buffered_amount_in_raw: u128,
    pub buffered_notional_usd: f64,
    pub min_amount_out_raw: u128,
    pub expected_output_raw: u128,
    pub expected_surplus_usd: f64,
    pub risk_delta_usd: f64,
    pub required_out_usd: f64,
    pub market_rate_wad: u128,
    pub max_input_override_raw: u128,
}

/// Fixed-input taker reservation evaluation matching `PropAMMMooseTaker._minAmountOut`.
#[derive(Clone, Debug)]
pub struct TakerRequiredOut {
    pub required_out_usd: f64,
    pub min_amount_out_raw: u128,
    pub risk_delta_usd: f64,
}

/// Evaluates `PropAMMMooseTaker._minAmountOut` locally for a specific fixed `amount_in_raw`
/// against `live_prices_usd` (used both during initial sizing and post-Moose-HTTP revalidation).
#[allow(clippy::too_many_arguments)]
pub fn evaluate_taker_required_out(
    snap: &DecodedPoolSnapshot,
    live_prices_usd: &[Option<f64>],
    token_in_idx: usize,
    token_out_idx: usize,
    amount_in_raw: u128,
    extra_edge_bps: f64,
    allow_risk_credit: bool,
    max_risk_credit_bps: u16,
) -> Option<TakerRequiredOut> {
    if snap.paused
        || !snap.risk_ready
        || !snap.wrapper_ready
        || amount_in_raw == 0
        || token_in_idx == token_out_idx
        || token_in_idx >= snap.tokens.len()
        || token_out_idx >= snap.tokens.len()
    {
        return None;
    }
    let tok_in = &snap.tokens[token_in_idx];
    let tok_out = &snap.tokens[token_out_idx];
    if !tok_in.enabled
        || !tok_out.enabled
        || !tok_in.risk_ready
        || !tok_in.wrapper_ready
        || !tok_out.risk_ready
        || !tok_out.wrapper_ready
    {
        return None;
    }

    let price_usd_at = |idx: usize| -> Option<f64> {
        live_prices_usd
            .get(idx)
            .copied()
            .flatten()
            .or_else(|| snap.tokens.get(idx).and_then(|t| t.price_usd))
            .filter(|p| p.is_finite() && *p > 0.0)
    };
    let price_in_usd = price_usd_at(token_in_idx)?;
    let price_out_usd = price_usd_at(token_out_idx)?;

    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
    let in_dust_raw = transfer_dust(tok_in.is_rebasing, tok_in.stored_multiplier);
    let out_dust_raw = transfer_dust(tok_out.is_rebasing, tok_out.stored_multiplier);
    if amount_in_raw.saturating_add(in_dust_raw) > tok_in.physical_balance {
        return None;
    }

    let in_cat = usize::from(tok_out.category);
    let out_cat = usize::from(tok_in.category);
    let lambda = f64::from(snap.lambda_q) / 1e6;

    let (variance_rate, gradient_usd) = if lambda > 0.0 && in_cat != out_cat {
        let cov = |a: usize, b: usize| -> f64 {
            snap.covariance_ticks
                .get(a)
                .and_then(|r| r.get(b))
                .copied()
                .map(f64::from)
                .unwrap_or(0.0)
                * 1e-9
        };
        let var_rate = cov(in_cat, in_cat) + cov(out_cat, out_cat) - 2.0 * cov(in_cat, out_cat);
        let mut grad = 0.0f64;
        for (c, cat) in snap.categories.iter().enumerate() {
            let cov_diff = cov(in_cat, c) - cov(out_cat, c);
            if cov_diff == 0.0 {
                continue;
            }
            let anchor_price = price_usd_at(usize::from(cat.anchor_token_index))?;
            let mut exp_usd = (cat.external_offset_micro as f64) * anchor_price / 1e6;
            for (i, t) in snap.tokens.iter().enumerate() {
                if usize::from(t.category) != c {
                    continue;
                }
                let p = price_usd_at(i)?;
                let mut raw_bal = if i == token_in_idx || i == token_out_idx {
                    t.physical_balance
                } else {
                    accounted_amount_raw(t.accounted_units, t.is_rebasing, t.stored_multiplier)
                };
                if t.address == snap.wmon {
                    raw_bal = raw_bal.saturating_add(snap.native_balance_wei);
                }
                exp_usd += (raw_bal as f64) / 10f64.powi(i32::from(t.decimals)) * p;
            }
            grad += exp_usd * cov_diff;
        }
        (var_rate, grad)
    } else {
        (0.0, 0.0)
    };

    let in_inv_usd = (tok_in.physical_balance as f64 / in_scale) * price_in_usd;
    let out_inv_usd = (tok_out.physical_balance as f64 / out_scale) * price_out_usd;

    let entry_fixed = if tok_out.wrapper_kind == 1 {
        tok_out.wrapper_coeff_wad as f64 / WAD_F64
    } else {
        0.0
    };
    let entry_slope = if tok_out.wrapper_kind == 2 {
        let target_usd = snap
            .categories
            .get(in_cat)
            .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
            .unwrap_or(0.0);
        if target_usd <= 0.0 {
            return None;
        }
        (tok_out.wrapper_coeff_wad as f64 / WAD_F64) / target_usd
    } else {
        0.0
    };

    let exit_fixed = if tok_in.wrapper_kind == 1 {
        tok_in.wrapper_coeff_wad as f64 / WAD_F64
    } else {
        0.0
    };
    let exit_slope = if tok_in.wrapper_kind == 2 {
        let target_usd = snap
            .categories
            .get(out_cat)
            .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
            .unwrap_or(0.0);
        if target_usd <= 0.0 {
            return None;
        }
        (tok_in.wrapper_coeff_wad as f64 / WAD_F64)
            * (f64::from(tok_in.wrapper_refund_permille) / 1000.0)
            / target_usd
    } else {
        0.0
    };

    let amount_in_human = (amount_in_raw as f64) / in_scale;
    let in_dust_human = (in_dust_raw as f64) / in_scale;
    let notional_usd = (amount_in_human + in_dust_human) * price_in_usd;
    let mut risk_delta = if lambda > 0.0 {
        (notional_usd * notional_usd * variance_rate + 2.0 * notional_usd * gradient_usd) * lambda
    } else {
        0.0
    };
    let max_credit_frac = f64::from(max_risk_credit_bps) / 10_000.0;
    if !allow_risk_credit && risk_delta < 0.0 {
        risk_delta = 0.0;
    } else if risk_delta < 0.0 {
        let max_credit = notional_usd * max_credit_frac;
        if -risk_delta > max_credit {
            risk_delta = -max_credit;
        }
    }
    let vol_cost = notional_usd * notional_usd * (f64::from(tok_out.volume_rate_units) / 1e9);
    let entry_cost = if entry_fixed != 0.0 {
        notional_usd * entry_fixed
    } else if entry_slope != 0.0 {
        0.5 * entry_slope * notional_usd * (2.0 * out_inv_usd + notional_usd)
    } else {
        0.0
    };
    let exit_cost = if exit_fixed != 0.0 {
        notional_usd * exit_fixed
    } else if exit_slope != 0.0 {
        let refundable = notional_usd.min(in_inv_usd);
        -0.5 * exit_slope * refundable * (2.0 * in_inv_usd - refundable)
    } else {
        0.0
    };
    let extra_cost = notional_usd * (extra_edge_bps / 10_000.0);
    let required_out_usd = notional_usd + risk_delta + vol_cost + entry_cost + exit_cost + extra_cost;
    if !required_out_usd.is_finite() || required_out_usd <= 0.0 {
        return None;
    }
    let min_amount_out_raw = ((required_out_usd / price_out_usd) * out_scale)
        .ceil()
        .clamp(0.0, u128::MAX as f64) as u128
        + out_dust_raw;

    Some(TakerRequiredOut {
        required_out_usd,
        min_amount_out_raw,
        risk_delta_usd: risk_delta,
    })
}

/// Quantizes `amount_raw` down to the nearest balance representable in integer shares at
/// `stored_multiplier` (1e18-scaled) so Moose's `XStockRounding.exactDebit` always succeeds when
/// `PropAMMMooseTaker` holds exact shares (`balance - amount == 0`).
/// For non-rebasing tokens or `multiplier <= 1e18`, every integer amount is already representable.
pub fn quantize_xstock_representable_amount(amount_raw: u128, is_rebasing: bool, stored_multiplier: u128) -> u128 {
    const WAD: u128 = 1_000_000_000_000_000_000;
    if !is_rebasing || stored_multiplier <= WAD || amount_raw == 0 {
        return amount_raw;
    }
    // Find largest integer share count `s` with `floor(s * m / 1e18) <= amount_raw`:
    // check `s_ceil = ceil(amount_raw * 1e18 / m)` first so already-representable values stay exact.
    let s_ceil = crate::wire::mul_div_ceil_u128(amount_raw, WAD, stored_multiplier);
    let repr_ceil = crate::wire::mul_div_u128(s_ceil, stored_multiplier, WAD);
    if repr_ceil <= amount_raw {
        repr_ceil
    } else if s_ceil > 0 {
        crate::wire::mul_div_u128(s_ceil - 1, stored_multiplier, WAD)
    } else {
        0
    }
}

/// Exact mirror of Moose's `SurplusFee.calculate(output, baseline, minimum, feeBps, capBps)`
/// in human output units. Used strictly to deduct Moose's protocol fee from Monte-anchored
/// expected gross output — NEVER as a trading price signal!
pub fn estimate_moose_surplus_fee_human(
    expected_gross_out_human: f64,
    signed_baseline_human: f64,
    trade_min_out_human: f64,
    surplus_fee_bps: u16,
    surplus_fee_cap_bps: u16,
) -> f64 {
    if !expected_gross_out_human.is_finite()
        || !signed_baseline_human.is_finite()
        || !trade_min_out_human.is_finite()
        || surplus_fee_bps == 0
        || expected_gross_out_human <= signed_baseline_human
        || expected_gross_out_human <= trade_min_out_human
    {
        return 0.0;
    }
    let surplus = expected_gross_out_human - signed_baseline_human;
    let cap_surplus = signed_baseline_human.max(0.0) * (f64::from(surplus_fee_cap_bps) / 10_000.0);
    let feeable = surplus.min(cap_surplus);
    let uncapped_fee = feeable * (f64::from(surplus_fee_bps) / 10_000.0);
    uncapped_fee.min(expected_gross_out_human - trade_min_out_human).max(0.0)
}

/// Fast local mirror of `PropAMMMooseTaker.estimateIdealVolume` used to size candidate taker
/// trades synchronously against streamed Moose depth lanes before assembling `swapDirect` calldata.
///
/// `live_prices_usd` (indexed by onchain token index) lets local sizing evaluate against fresh
/// Monte valuations that will be bundled atomically via `executeTakerWithPrices`, falling back
/// to the snapshot's stored prices when an entry is `None`.
pub fn size_taker_swap_local(
    snap: &DecodedPoolSnapshot,
    live_prices_usd: &[Option<f64>],
    lanes: &[MooseLaneDepth],
    params: &TakerSizingParams,
) -> Option<TakerLocalSizing> {
    size_taker_swap_local_with_limit(snap, live_prices_usd, lanes, params, u128::MAX)
}

/// Keep the exact raw route limit through final rounding, even when the
/// notional used to search for an optimum cannot represent every raw unit.
pub fn size_taker_swap_local_with_limit(
    snap: &DecodedPoolSnapshot,
    live_prices_usd: &[Option<f64>],
    lanes: &[MooseLaneDepth],
    params: &TakerSizingParams,
    route_limit_raw: u128,
) -> Option<TakerLocalSizing> {
    if snap.paused
        || !snap.risk_ready
        || !snap.wrapper_ready
        || lanes.is_empty()
        || !params.market_rate.is_finite()
        || params.market_rate <= 0.0
        || !(0.0..=0.95).contains(&params.volume_buffer)
        || params.token_in_idx == params.token_out_idx
        || params.token_in_idx >= snap.tokens.len()
        || params.token_out_idx >= snap.tokens.len()
    {
        return None;
    }

    let tok_in = &snap.tokens[params.token_in_idx];
    let tok_out = &snap.tokens[params.token_out_idx];
    if !tok_in.enabled
        || !tok_out.enabled
        || !tok_in.risk_ready
        || !tok_in.wrapper_ready
        || !tok_out.risk_ready
        || !tok_out.wrapper_ready
    {
        return None;
    }

    let price_usd_at = |idx: usize| -> Option<f64> {
        live_prices_usd
            .get(idx)
            .copied()
            .flatten()
            .or_else(|| snap.tokens.get(idx).and_then(|t| t.price_usd))
            .filter(|p| p.is_finite() && *p > 0.0)
    };
    let price_in_usd = price_usd_at(params.token_in_idx)?;
    let price_out_usd = price_usd_at(params.token_out_idx)?;

    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
    let in_dust_raw = transfer_dust(tok_in.is_rebasing, tok_in.stored_multiplier);
    let out_dust_raw = transfer_dust(tok_out.is_rebasing, tok_out.stored_multiplier);

    let avail_in_raw = tok_in.physical_balance.saturating_sub(in_dust_raw);
    if avail_in_raw == 0 {
        return None;
    }

    // Maker coordinates: makerIn = token_out (entering PropAMM), makerOut = token_in (leaving PropAMM).
    let in_cat = usize::from(tok_out.category);
    let out_cat = usize::from(tok_in.category);
    let lambda = f64::from(snap.lambda_q) / 1e6;

    // 1. Kelly covariance quadratic & linear risk coefficients (exact Maker formula).
    let (variance_rate, gradient_usd) = if lambda > 0.0 && in_cat != out_cat {
        let cov = |a: usize, b: usize| -> f64 {
            snap.covariance_ticks
                .get(a)
                .and_then(|r| r.get(b))
                .copied()
                .map(f64::from)
                .unwrap_or(0.0)
                * 1e-9
        };
        let var_rate = cov(in_cat, in_cat) + cov(out_cat, out_cat) - 2.0 * cov(in_cat, out_cat);
        let mut grad = 0.0f64;
        for (c, cat) in snap.categories.iter().enumerate() {
            let cov_diff = cov(in_cat, c) - cov(out_cat, c);
            if cov_diff == 0.0 {
                continue;
            }
            let anchor_price = price_usd_at(usize::from(cat.anchor_token_index))?;
            let mut exp_usd = (cat.external_offset_micro as f64) * anchor_price / 1e6;
            for (i, t) in snap.tokens.iter().enumerate() {
                if usize::from(t.category) != c {
                    continue;
                }
                let p = price_usd_at(i)?;
                let mut raw_bal = if i == params.token_in_idx || i == params.token_out_idx {
                    t.physical_balance
                } else {
                    accounted_amount_raw(t.accounted_units, t.is_rebasing, t.stored_multiplier)
                };
                if t.address == snap.wmon {
                    raw_bal = raw_bal.saturating_add(snap.native_balance_wei);
                }
                exp_usd += (raw_bal as f64) / 10f64.powi(i32::from(t.decimals)) * p;
            }
            grad += exp_usd * cov_diff;
        }
        (var_rate, grad)
    } else {
        (0.0, 0.0)
    };

    // 2. Wrapper entry (on token_out) and exit (on token_in) parameters.
    let in_inv_usd = (tok_in.physical_balance as f64 / in_scale) * price_in_usd;
    let out_inv_usd = (tok_out.physical_balance as f64 / out_scale) * price_out_usd;

    let entry_fixed = if tok_out.wrapper_kind == 1 {
        tok_out.wrapper_coeff_wad as f64 / WAD_F64
    } else {
        0.0
    };
    let entry_slope = if tok_out.wrapper_kind == 2 {
        let target_usd = snap
            .categories
            .get(in_cat)
            .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
            .unwrap_or(0.0);
        if target_usd <= 0.0 {
            return None;
        }
        (tok_out.wrapper_coeff_wad as f64 / WAD_F64) / target_usd
    } else {
        0.0
    };

    let exit_fixed = if tok_in.wrapper_kind == 1 {
        tok_in.wrapper_coeff_wad as f64 / WAD_F64
    } else {
        0.0
    };
    let exit_slope = if tok_in.wrapper_kind == 2 {
        let target_usd = snap
            .categories
            .get(out_cat)
            .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
            .unwrap_or(0.0);
        if target_usd <= 0.0 {
            return None;
        }
        (tok_in.wrapper_coeff_wad as f64 / WAD_F64)
            * (f64::from(tok_in.wrapper_refund_permille) / 1000.0)
            / target_usd
    } else {
        0.0
    };

    // 3. Hard input ceiling: balance, lane sum, max_trade_usd, TOKEN_CAP & CATEGORY_CAP room.
    let mut lane_cap_sum = 0u128;
    for l in lanes {
        lane_cap_sum = lane_cap_sum.saturating_add(l.max_input_raw);
    }
    let max_input_override_raw = ((params.max_trade_usd / price_in_usd) * in_scale)
        .floor()
        .clamp(0.0, u128::MAX as f64) as u128;
    if max_input_override_raw == 0 {
        return None;
    }

    let hard_max_raw = avail_in_raw
        .min(lane_cap_sum)
        .min(max_input_override_raw)
        .min(route_limit_raw);

    // Check TOKEN_CAP / CATEGORY_CAP room for incoming `token_out` (including net growth on same-category swaps).
    let raw_tok_cap = snap.token_cap_raw(params.token_out_idx);
    let rem_out_tok_raw = raw_tok_cap.saturating_sub(tok_out.physical_balance);
    let mut output_category_room_usd = f64::INFINITY;
    let mut max_out_cap_human = (rem_out_tok_raw as f64) / out_scale;
    let raw_cat_cap_wad = snap.category_cap_usd_wad(in_cat);
    if raw_cat_cap_wad < u128::MAX {
        let cat_cap_usd = (raw_cat_cap_wad as f64) / WAD_F64;
        let mut cur_cat_usd = 0.0f64;
        for (i, t) in snap.tokens.iter().enumerate() {
            if usize::from(t.category) != in_cat {
                continue;
            }
            let p = price_usd_at(i)?;
            let mut bal = if i == params.token_out_idx || i == params.token_in_idx {
                t.physical_balance
            } else {
                accounted_amount_raw(t.accounted_units, t.is_rebasing, t.stored_multiplier)
            };
            if t.address == snap.wmon {
                bal = bal.saturating_add(snap.native_balance_wei);
            }
            cur_cat_usd += (bal as f64) / 10f64.powi(i32::from(t.decimals)) * p;
        }
        output_category_room_usd = (cat_cap_usd - cur_cat_usd).max(0.0);
        if in_cat != out_cat {
            max_out_cap_human = max_out_cap_human.min(output_category_room_usd / price_out_usd);
        }
    }
    if max_out_cap_human <= 0.0 || hard_max_raw == 0 {
        return None;
    }

    let hard_max_human = (hard_max_raw as f64) / in_scale;
    let in_dust_human = (in_dust_raw as f64) / in_scale;
    let vol_rate_units = f64::from(tok_out.volume_rate_units);
    let max_credit_frac = f64::from(params.max_risk_credit_bps) / 10_000.0;
    let extra_edge_frac = params.extra_edge_bps / 10_000.0;

    // Precompute lane f64 parameters once (stack buffer for <= 16 lanes -> zero heap allocs).
    let mut stack_lanes = [PrecomputedLane::ZERO; 16];
    let heap_lanes: Vec<PrecomputedLane>;
    let pre_lanes: &[PrecomputedLane] = if lanes.len() <= stack_lanes.len() {
        for (dst, src) in stack_lanes.iter_mut().zip(lanes.iter()) {
            *dst = PrecomputedLane::from_depth(src, in_scale);
        }
        &stack_lanes[..lanes.len()]
    } else {
        heap_lanes = lanes
            .iter()
            .map(|src| PrecomputedLane::from_depth(src, in_scale))
            .collect();
        &heap_lanes
    };

    let eval_required = |amount_in_human: f64| -> (f64, f64) {
        let notional_usd = (amount_in_human + in_dust_human) * price_in_usd;
        let mut risk_delta = if lambda > 0.0 {
            let delta = notional_usd * notional_usd * variance_rate + 2.0 * notional_usd * gradient_usd;
            delta * lambda
        } else {
            0.0
        };
        if !params.allow_risk_credit && risk_delta < 0.0 {
            risk_delta = 0.0;
        } else if risk_delta < 0.0 {
            let max_credit = notional_usd * max_credit_frac;
            if -risk_delta > max_credit {
                risk_delta = -max_credit;
            }
        }
        let vol_cost = notional_usd * notional_usd * (vol_rate_units / 1e9);
        let entry_cost = if entry_fixed != 0.0 {
            notional_usd * entry_fixed
        } else if entry_slope != 0.0 {
            0.5 * entry_slope * notional_usd * (2.0 * out_inv_usd + notional_usd)
        } else {
            0.0
        };
        let exit_cost = if exit_fixed != 0.0 {
            notional_usd * exit_fixed
        } else if exit_slope != 0.0 {
            let refundable = notional_usd.min(in_inv_usd);
            -0.5 * exit_slope * refundable * (2.0 * in_inv_usd - refundable)
        } else {
            0.0
        };
        let extra_cost = notional_usd * extra_edge_frac;
        let required_usd = notional_usd + risk_delta + vol_cost + entry_cost + exit_cost + extra_cost;
        (required_usd, risk_delta)
    };

    // Fast exact zero-size convexity pre-check: when `required_usd(x)` is convex (`variance_rate
    // >= 0`, nonnegative quadratic costs) with `required_usd(0) >= 0`, and the best lane's
    // zero-size marginal revenue `Y'(0+)` does not exceed `R'(0+)`, then `surplus(x) <= 0` for
    // every `x > 0`. Rejects the 99.9% no-edge case in ~80 ns with zero false rejects.
    let max_lane_top_rate = pre_lanes
        .iter()
        .filter(|l| l.cap > 0.0 && l.offset < 1.0)
        .map(|l| 1.0 - l.offset)
        .fold(0.0f64, f64::max);
    if max_lane_top_rate <= 0.0 {
        return None;
    }
    if variance_rate >= 0.0 && vol_rate_units >= 0.0 && entry_slope >= 0.0 && exit_slope >= 0.0 {
        let (req_at_0, _) = eval_required(0.0);
        if req_at_0 >= 0.0 {
            let n0 = in_dust_human * price_in_usd;
            let risk_slope = if lambda > 0.0 {
                let r_raw = lambda * (n0 * n0 * variance_rate + 2.0 * n0 * gradient_usd);
                let r_deriv = 2.0 * lambda * (n0 * variance_rate + gradient_usd);
                if !params.allow_risk_credit {
                    if r_raw > 0.0 {
                        r_deriv
                    } else if r_raw < 0.0 {
                        0.0
                    } else {
                        r_deriv.max(0.0)
                    }
                } else {
                    let floor = -max_credit_frac * n0;
                    if r_raw > floor {
                        r_deriv
                    } else if r_raw < floor {
                        -max_credit_frac
                    } else {
                        r_deriv.max(-max_credit_frac)
                    }
                }
            } else {
                0.0
            };
            let vol_slope = 2.0 * n0 * (vol_rate_units / 1e9);
            let entry_slope_0 = if entry_fixed != 0.0 {
                entry_fixed
            } else if entry_slope != 0.0 {
                entry_slope * (out_inv_usd + n0)
            } else {
                0.0
            };
            let exit_slope_0 = if exit_fixed != 0.0 {
                exit_fixed
            } else if exit_slope != 0.0 && n0 < in_inv_usd {
                -exit_slope * (in_inv_usd - n0)
            } else {
                0.0
            };
            let dr_dx_0 =
                price_in_usd * (1.0 + risk_slope + vol_slope + entry_slope_0 + exit_slope_0 + extra_edge_frac);
            let max_rev_slope = max_lane_top_rate * params.market_rate * price_out_usd;
            if dr_dx_0 > 0.0 && max_rev_slope <= dr_dx_0 * (1.0 - 1e-12) {
                return None;
            }
        }
    }

    let surplus_at = |x_human: f64| -> f64 {
        if x_human <= 0.0 {
            return 0.0;
        }
        let (req_usd, _) = eval_required(x_human);
        if req_usd <= 0.0 {
            return f64::NEG_INFINITY;
        }
        let exp_out_human = moose_modeled_output_precomputed(params.market_rate, pre_lanes, x_human);
        exp_out_human * price_out_usd - req_usd
    };

    // 4. Unimodal golden-section search maximizing `surplus_usd(x)` on `[0, hard_max_human]`
    //    (reuses one interior evaluation per step -> half the evaluations and tighter precision).
    const INV_PHI: f64 = 0.618_033_988_749_894_9;
    const INV_PHI2: f64 = 0.381_966_011_250_105_1;
    let mut lo = 0.0f64;
    let mut hi = hard_max_human;
    let mut span = hi - lo;
    let mut m1 = lo + INV_PHI2 * span;
    let mut m2 = lo + INV_PHI * span;
    let mut s1 = surplus_at(m1);
    let mut s2 = surplus_at(m2);
    for _ in 0..42 {
        if s1 < s2 {
            lo = m1;
            m1 = m2;
            s1 = s2;
            span = hi - lo;
            m2 = lo + INV_PHI * span;
            s2 = surplus_at(m2);
        } else {
            hi = m2;
            m2 = m1;
            s2 = s1;
            span = hi - lo;
            m1 = lo + INV_PHI2 * span;
            s1 = surplus_at(m1);
        }
    }
    let mut best_x = 0.0f64;
    let mut best_s = 0.0f64;
    for (cand, s) in [
        (lo, surplus_at(lo)),
        (m1, s1),
        (m2, s2),
        (hi, surplus_at(hi)),
    ] {
        if s > best_s {
            best_s = s;
            best_x = cand;
        }
    }
    if best_x <= 0.0 || best_s <= 0.0 {
        return None;
    }

    let output_at = |x| moose_modeled_output_precomputed(params.market_rate, pre_lanes, x);
    // Bound the increasing token output first, then check category growth in USD.
    // Within one category a larger trade can fit where a smaller one fails,
    // because the input leaves inventory. Only bisect a binding constraint.
    let input_credit = if in_cat == out_cat { price_in_usd } else { 0.0 };
    let limits = [
        (1.0, 0.0, max_out_cap_human),
        (price_out_usd, input_credit, output_category_room_usd),
    ];
    let mut best_output = output_at(best_x);
    for (value, credit, room) in limits {
        if best_output * value - best_x * credit <= room {
            continue;
        }
        let mut high = best_x;
        best_x = 0.0;
        best_output = 0.0;
        for _ in 0..42 {
            let mid = (high + best_x) * 0.5;
            let output = output_at(mid);
            if output * value - mid * credit <= room {
                best_x = mid;
                best_output = output;
            } else {
                high = mid;
            }
        }
    }
    let ideal_amount_in_raw = ((best_x * in_scale).floor().clamp(0.0, hard_max_raw as f64)) as u128;
    let quantize = |raw| {
        quantize_xstock_representable_amount(raw, tok_in.is_rebasing, tok_in.stored_multiplier)
    };
    let buffered = (best_x * (1.0 - params.volume_buffer) * in_scale).floor() as u128;
    let mut buffered_amount_in_raw = quantize(buffered.min(hard_max_raw));
    let mut exp_out_human = output_at(buffered_amount_in_raw as f64 / in_scale);
    // Check the actual representable proposal in the same order. Buffering
    // and rounding can move it back into an interval of higher net exposure.
    for (value, credit, room) in limits {
        let x = buffered_amount_in_raw as f64 / in_scale;
        if exp_out_human * value - x * credit <= room {
            continue;
        }
        let (mut low, mut high) = (0, buffered_amount_in_raw);
        buffered_amount_in_raw = 0;
        while high - low > 1 {
            let mid = low + (high - low) / 2;
            let raw = quantize(mid);
            let x = raw as f64 / in_scale;
            let output = output_at(x);
            if output * value - x * credit <= room {
                low = mid;
                buffered_amount_in_raw = raw;
                exp_out_human = output;
            } else {
                high = mid;
            }
        }
    }
    if buffered_amount_in_raw == 0 {
        return None;
    }

    let buffered_human = (buffered_amount_in_raw as f64) / in_scale;
    let buffered_notional_usd = buffered_human * price_in_usd;
    if buffered_notional_usd < params.min_trade_usd {
        return None;
    }

    let (required_out_usd, risk_delta_usd) = eval_required(buffered_human);
    if required_out_usd <= 0.0 {
        return None;
    }
    let min_amount_out_raw = ((required_out_usd / price_out_usd) * out_scale)
        .ceil()
        .clamp(0.0, u128::MAX as f64) as u128
        + out_dust_raw;
    let expected_output_raw = ((exp_out_human * out_scale)
        .floor()
        .clamp(0.0, u128::MAX as f64)) as u128;
    if expected_output_raw <= min_amount_out_raw {
        return None;
    }
    let expected_surplus_usd = exp_out_human * price_out_usd - required_out_usd;
    if expected_surplus_usd <= 0.0 {
        return None;
    }

    let market_rate_wad = ((params.market_rate * WAD_F64).round().clamp(1.0, u128::MAX as f64)) as u128;
    Some(TakerLocalSizing {
        output_category_room_usd,
        ideal_amount_in_raw,
        buffered_amount_in_raw,
        buffered_notional_usd,
        min_amount_out_raw,
        expected_output_raw,
        expected_surplus_usd,
        risk_delta_usd,
        required_out_usd,
        market_rate_wad,
        max_input_override_raw,
    })
}

/// Invert k1*x + k2*x²/2 on the decreasing marginal branch, including signed curvature.
pub fn marginal_allocation(k1: f64, k2: f64, drop: f64, cap: f64) -> f64 {
    if drop < 0.0 {
        return 0.0;
    }
    let cap = if k2 < 0.0 { cap.min(k1 / -k2) } else { cap };
    if k1 == 0.0 && k2 == 0.0 {
        return cap;
    }
    if drop == 0.0 {
        return 0.0;
    }
    let disc = k1 * k1 + 2. * k2 * drop;
    if disc <= 0.0 {
        return cap;
    }
    (2. * drop / (k1 + disc.sqrt())).min(cap)
}

#[derive(Clone, Copy)]
struct PrecomputedLane {
    cap: f64,
    offset: f64,
    k1: f64,
    k2: f64,
}

impl PrecomputedLane {
    const ZERO: Self = Self {
        cap: 0.0,
        offset: 1.0,
        k1: 0.0,
        k2: 0.0,
    };

    #[inline]
    fn from_depth(lane: &MooseLaneDepth, in_scale: f64) -> Self {
        Self {
            cap: (lane.max_input_raw as f64) / in_scale,
            offset: (lane.start_offset_wad as f64) / WAD_F64,
            k1: (lane.slope_wad_per_input as f64) / WAD_F64,
            k2: (lane.quad_wad_per_input2 as f64) / WAD_F64,
        }
    }

    #[inline]
    fn alloc(&self, delta: f64) -> f64 {
        if self.cap <= 0.0 || self.offset >= 1.0 || delta < self.offset {
            return 0.0;
        }
        marginal_allocation(self.k1, self.k2, delta - self.offset, self.cap)
    }
}

#[inline]
fn moose_modeled_output_precomputed(
    market_rate: f64,
    lanes: &[PrecomputedLane],
    total_in_human: f64,
) -> f64 {
    if total_in_human <= 0.0 || lanes.is_empty() {
        return 0.0;
    }
    if lanes.len() == 1 {
        let lane = &lanes[0];
        let u = lane.alloc(1.0).min(total_in_human);
        if u <= 0.0 {
            return 0.0;
        }
        let impact = lane.offset + 0.5 * lane.k1 * u + (1.0 / 6.0) * lane.k2 * u * u;
        return if impact < 1.0 {
            u * (1.0 - impact) * market_rate
        } else {
            0.0
        };
    }

    let mut lo = 0.0f64;
    let mut hi = 1.0f64;
    for _ in 0..32 {
        let mid = 0.5 * (lo + hi);
        let mut sum = 0.0f64;
        for l in lanes {
            sum += l.alloc(mid);
        }
        if sum < total_in_human {
            lo = mid;
        } else {
            hi = mid;
        }
    }

    let mut remaining = total_in_human;
    let mut eff_in = 0.0f64;
    for lane in lanes {
        if remaining <= 0.0 {
            break;
        }
        let u = lane.alloc(hi).min(remaining);
        if u <= 0.0 {
            continue;
        }
        remaining -= u;
        let impact = lane.offset + 0.5 * lane.k1 * u + (1.0 / 6.0) * lane.k2 * u * u;
        if impact < 1.0 {
            eff_in += u * (1.0 - impact);
        }
    }
    eff_in * market_rate
}

/// Waterfills `total_in_human` across Moose depth lanes anchored at `market_rate`, matching
/// `PropAMMMooseTaker._mooseModeledOutput`.
pub fn moose_modeled_output_human(
    in_scale: f64,
    market_rate: f64,
    lanes: &[MooseLaneDepth],
    total_in_human: f64,
) -> f64 {
    if total_in_human <= 0.0 || lanes.is_empty() {
        return 0.0;
    }
    let mut stack_lanes = [PrecomputedLane::ZERO; 16];
    let heap_lanes: Vec<PrecomputedLane>;
    let pre: &[PrecomputedLane] = if lanes.len() <= stack_lanes.len() {
        for (dst, src) in stack_lanes.iter_mut().zip(lanes.iter()) {
            *dst = PrecomputedLane::from_depth(src, in_scale);
        }
        &stack_lanes[..lanes.len()]
    } else {
        heap_lanes = lanes
            .iter()
            .map(|src| PrecomputedLane::from_depth(src, in_scale))
            .collect();
        &heap_lanes
    };
    moose_modeled_output_precomputed(market_rate, pre, total_in_human)
}

/// Computes Prague/EIP-7623 calldata floor gas for an outer transaction payload (`extra_nonzero_bytes`
/// conservatively accounts for outer `executeTakerWithPrices` / FastLane wrapper framing bytes).
#[inline]
pub fn prague_calldata_floor_gas(data: &[u8], extra_nonzero_bytes: u64) -> u64 {
    let zero_bytes = data.iter().filter(|&&b| b == 0).count() as u64;
    let nonzero_bytes = (data.len() as u64)
        .saturating_sub(zero_bytes)
        .saturating_add(extra_nonzero_bytes);
    21_000u64.saturating_add(
        zero_bytes
            .saturating_add(nonzero_bytes.saturating_mul(4))
            .saturating_mul(10),
    )
}

/// Computes Moose's exact `swapDirect` standalone transaction gas limit from `execution_gas`,
/// route-derived `pre_engine_buffer` (`900_000 + 25_000*linear + 65_000*quad + 10_000*extraPools`),
/// and encoded `swapDirect(Trade, bytes)` calldata (mirroring `moose-backend`'s `transactionGas`).
pub fn compute_moose_swap_direct_tx_gas(
    execution_gas: u64,
    pre_engine_buffer: u64,
    swap_direct_data: &[u8],
) -> u64 {
    let zero_bytes = swap_direct_data.iter().filter(|&&b| b == 0).count() as u64;
    let nonzero_bytes = (swap_direct_data.len() as u64).saturating_sub(zero_bytes);
    let intrinsic_gas = 21_000u64
        .saturating_add(zero_bytes.saturating_mul(4))
        .saturating_add(nonzero_bytes.saturating_mul(16));
    let buffer = pre_engine_buffer.max(900_000);
    let inner = (execution_gas.saturating_mul(64) / 63).saturating_add(buffer);
    let gas = (inner.saturating_mul(64) / 63).saturating_add(intrinsic_gas);
    let floor_gas = prague_calldata_floor_gas(swap_direct_data, 0);
    gas.max(floor_gas)
}

/// Computes the outer transaction gas limit required for `PropAMM.executeTaker* -> PropAMMMooseTaker
/// -> MooseAggregator.swapDirect`, accounting for every real EVM 63/64 `CALL`/`DELEGATECALL` proxy
/// frame, `MooseAggregator`'s hard `gasleft() >= executionGas + executionGas/63 + 300_000` guard,
/// route-dependent pre-engine/settlement buffer (`authorizeTrade`, `transferFrom`, `_quotedOutput`),
/// and bundled `pushPrices`.
pub fn compute_taker_outer_gas_limit_with_buffer(
    moose_tx_gas: u64,
    moose_execution_gas: u64,
    pre_engine_buffer: u64,
    wrapper_gas_overhead: u64,
    via_fastlane: bool,
    bundles_prices: bool,
) -> u64 {
    RouteGasModel::default().estimate(
        moose_tx_gas,
        moose_execution_gas,
        pre_engine_buffer,
        wrapper_gas_overhead,
        via_fastlane,
        bundles_prices,
    )
}

/// Optional padding for the Moose estimator. Forwarding ratios and call depth are structural.
#[derive(Clone, Copy, Debug)]
pub struct RouteGasModel {
    pub per_hop: u64,
    pub bundle: u64,
    pub auction: u64,
    pub shared_depth: bool,
    pub plain_bytes: u64,
    pub bundle_bytes: u64,
    pub auction_bytes: u64,
}
impl Default for RouteGasModel {
    fn default() -> Self {
        Self {
            per_hop: 15_000,
            bundle: 250_000,
            auction: 150_000,
            shared_depth: false,
            plain_bytes: 512,
            bundle_bytes: 2048,
            auction_bytes: 512,
        }
    }
}
impl RouteGasModel {
    pub fn estimate(
        &self,
        moose_tx_gas: u64,
        moose_execution_gas: u64,
        pre_engine_buffer: u64,
        wrapper_gas_overhead: u64,
        via_fastlane: bool,
        bundles_prices: bool,
    ) -> u64 {
        // Gas required at the entry of `MooseAggregator` proxy so `swapDirect` clears its hard
        // `gasleft()` guard after its own proxy DELEGATECALL + authorizeTrade + transferFrom + _quotedOutput.
        let buffer = pre_engine_buffer.max(900_000);
        let moose_inner_floor = moose_execution_gas
            .saturating_add(moose_execution_gas / 63)
            .saturating_add(buffer)
            .saturating_mul(64)
            .div_ceil(63);
        let mut needed = moose_tx_gas.max(moose_inner_floor);

        // Real EVM 63/64 hops OUTSIDE MooseAggregator proxy:
        //   Direct executeTaker:               3 (PropAMM proxy, taker.call, moose.call)
        //   Direct executeTakerWithPrices:     5 (+ executeTakerChild CALL + PropAMM proxy)
        //   FastLane executeTaker:             9 (+ AuctionHandler proxy, this.bidWrapper CALL + proxy, fastLaneCall, PropAMM proxy, self.call)
        //   FastLane executeTakerWithPrices:  11 (+ executeTakerChild CALL + PropAMM proxy)
        let outer_hops: u32 = match (via_fastlane, bundles_prices) {
            (false, false) => 3,
            (false, true) => 5,
            (true, false) => 9,
            (true, true) => 11,
        };
        for _ in 0..outer_hops {
            needed = needed
                .saturating_mul(64)
                .div_ceil(63)
                .saturating_add(self.per_hop);
        }
        let extra = wrapper_gas_overhead
            .saturating_add(if bundles_prices { self.bundle } else { 0 })
            .saturating_add(if via_fastlane { self.auction } else { 0 });
        needed.saturating_add(extra).min(MONAD_MAX_TX_GAS)
    }
}
/// Computes the outer transaction gas limit using the baseline 900k Moose pre-engine buffer.
pub fn compute_taker_outer_gas_limit(
    moose_tx_gas: u64,
    moose_execution_gas: u64,
    wrapper_gas_overhead: u64,
    via_fastlane: bool,
    bundles_prices: bool,
) -> u64 {
    compute_taker_outer_gas_limit_with_buffer(
        moose_tx_gas,
        moose_execution_gas,
        900_000,
        wrapper_gas_overhead,
        via_fastlane,
        bundles_prices,
    )
}

#[derive(Clone, Debug)]
pub struct TakerFireInputs {
    pub expected_surplus_usd: f64,
    pub outer_gas_limit: u64,
    pub base_fee_wei: u128,
    pub mon_usd: f64,
    pub required_surplus_gas_multiplier: f64,
    pub min_net_surplus_usd: f64,
    pub fastlane_available: bool,
    pub fastlane_bid_pct: f64,
    pub pga_tip_pct: f64,
    pub max_fastlane_bid_mon: f64,
    pub max_pga_tip_mon: f64,
    pub min_pga_priority_fee_wei: u128,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TakerPayment {
    FastLane { bid_wei: u128 },
    DirectPga { priority_fee_wei: u128 },
}

#[derive(Clone, Debug)]
pub struct TakerFireDecision {
    pub should_fire: bool,
    pub raw_gas_cost_usd: f64,
    pub min_gas_hurdle_usd: f64,
    pub net_surplus_usd: f64,
    pub payment: TakerPayment,
    /// Hard ceiling on per-gas priority fee (wei) enforced during EOA selection so sender
    /// replacement bumps can never violate `max_pga_tip_mon` or make the tx negative EV.
    pub max_allowed_tip_wei: u128,
    pub reason: &'static str,
}

/// Simplified taker fire gate:
/// fires iff `expected_surplus_usd - raw_gas_cost_usd * required_surplus_gas_multiplier > min_net_surplus_usd`,
/// accounts for both FastLane's transaction priority fee and `max_pga_tip_mon` hard cap, and returns
/// an explicit `max_allowed_tip_wei` ceiling for EOA replacement-bump safety.
pub fn evaluate_taker_fire(inp: &TakerFireInputs) -> TakerFireDecision {
    let fallback_payment = TakerPayment::DirectPga {
        priority_fee_wei: inp.min_pga_priority_fee_wei,
    };
    if !inp.expected_surplus_usd.is_finite()
        || inp.expected_surplus_usd <= 0.0
        || !inp.mon_usd.is_finite()
        || inp.mon_usd <= 0.0
        || inp.outer_gas_limit == 0
    {
        return TakerFireDecision {
            should_fire: false,
            raw_gas_cost_usd: 0.0,
            min_gas_hurdle_usd: 0.0,
            net_surplus_usd: 0.0,
            payment: fallback_payment,
            max_allowed_tip_wei: 0,
            reason: "nonpositive_surplus_or_price",
        };
    }

    let raw_gas_cost_mon = (inp.outer_gas_limit as f64) * (inp.base_fee_wei as f64) / WAD_F64;
    let raw_gas_cost_usd = raw_gas_cost_mon * inp.mon_usd;
    let min_gas_hurdle_usd = raw_gas_cost_usd * inp.required_surplus_gas_multiplier;
    let net_surplus_usd = inp.expected_surplus_usd - min_gas_hurdle_usd;

    if !net_surplus_usd.is_finite() || net_surplus_usd <= inp.min_net_surplus_usd || net_surplus_usd <= 0.0 {
        return TakerFireDecision {
            should_fire: false,
            raw_gas_cost_usd,
            min_gas_hurdle_usd,
            net_surplus_usd,
            payment: fallback_payment,
            max_allowed_tip_wei: 0,
            reason: "below_gas_surplus_hurdle",
        };
    }

    let min_tip_cost_usd =
        (inp.min_pga_priority_fee_wei as f64) * (inp.outer_gas_limit as f64) / WAD_F64 * inp.mon_usd;

    if inp.fastlane_available && inp.fastlane_bid_pct > 0.0 && inp.max_fastlane_bid_mon > 0.0 {
        // FastLane transactions STILL pay Monad's transaction priority fee on top of base fee!
        let fl_net_surplus_usd = net_surplus_usd - min_tip_cost_usd;
        if fl_net_surplus_usd > inp.min_net_surplus_usd && fl_net_surplus_usd > 0.0 {
            let bid_mon = (fl_net_surplus_usd * inp.fastlane_bid_pct / inp.mon_usd).min(inp.max_fastlane_bid_mon);
            let bid_wei = (bid_mon * WAD_F64).floor().clamp(0.0, u128::MAX as f64) as u128;
            let bid_usd = (bid_wei as f64) / WAD_F64 * inp.mon_usd;
            let tip_headroom_usd = net_surplus_usd - inp.min_net_surplus_usd - bid_usd;
            if bid_wei > 0 && tip_headroom_usd >= min_tip_cost_usd {
                let max_tip_from_margin = (tip_headroom_usd / inp.mon_usd * WAD_F64 / (inp.outer_gas_limit as f64))
                    .floor()
                    .clamp(0.0, u128::MAX as f64) as u128;
                return TakerFireDecision {
                    should_fire: true,
                    raw_gas_cost_usd,
                    min_gas_hurdle_usd,
                    net_surplus_usd: fl_net_surplus_usd - bid_usd,
                    payment: TakerPayment::FastLane { bid_wei },
                    max_allowed_tip_wei: max_tip_from_margin.max(inp.min_pga_priority_fee_wei),
                    reason: "fire_fastlane",
                };
            }
        }
    }

    let max_pga_tip_mon = inp.max_pga_tip_mon.max(0.0);
    let uncapped_tip_mon = (net_surplus_usd * inp.pga_tip_pct / inp.mon_usd).max(0.0);
    let capped_tip_mon = uncapped_tip_mon.min(max_pga_tip_mon);
    let tip_budget_wei = capped_tip_mon * WAD_F64;
    let computed_tip = (tip_budget_wei / (inp.outer_gas_limit as f64))
        .floor()
        .clamp(0.0, u128::MAX as f64) as u128;
    let priority_fee_wei = computed_tip.max(inp.min_pga_priority_fee_wei);
    let pga_tip_mon = (priority_fee_wei as f64) * (inp.outer_gas_limit as f64) / WAD_F64;
    if pga_tip_mon > max_pga_tip_mon + 1e-12 {
        return TakerFireDecision {
            should_fire: false,
            raw_gas_cost_usd,
            min_gas_hurdle_usd,
            net_surplus_usd,
            payment: TakerPayment::DirectPga { priority_fee_wei },
            max_allowed_tip_wei: 0,
            reason: "min_pga_tip_exceeds_cap",
        };
    }
    let pga_cost_usd = pga_tip_mon * inp.mon_usd;
    let remaining_surplus_usd = net_surplus_usd - pga_cost_usd;
    if remaining_surplus_usd <= inp.min_net_surplus_usd || remaining_surplus_usd <= 0.0 {
        return TakerFireDecision {
            should_fire: false,
            raw_gas_cost_usd,
            min_gas_hurdle_usd,
            net_surplus_usd,
            payment: TakerPayment::DirectPga { priority_fee_wei },
            max_allowed_tip_wei: 0,
            reason: "pga_tip_exceeds_net_surplus",
        };
    }

    let max_tip_from_cap = (max_pga_tip_mon * WAD_F64 / (inp.outer_gas_limit as f64))
        .floor()
        .clamp(0.0, u128::MAX as f64) as u128;
    let max_tip_from_surplus = ((net_surplus_usd - inp.min_net_surplus_usd) / inp.mon_usd * WAD_F64
        / (inp.outer_gas_limit as f64))
        .floor()
        .clamp(0.0, u128::MAX as f64) as u128;
    let max_allowed_tip_wei = max_tip_from_cap.min(max_tip_from_surplus).max(priority_fee_wei);

    TakerFireDecision {
        should_fire: true,
        raw_gas_cost_usd,
        min_gas_hurdle_usd,
        net_surplus_usd: remaining_surplus_usd,
        payment: TakerPayment::DirectPga { priority_fee_wei },
        max_allowed_tip_wei,
        reason: "fire_pga",
    }
}

/// Exact mirror of `PropAMMInventory.transferDust`: returns `0` for non-rebasing tokens, and
/// `ceil((shareDust(m) + 1) * m / 1e18)` for any rebasing xStock so transfer dust covers `floor`
/// rounding plus the full tolerated `-shareDust(m)` share shortfall.
fn transfer_dust(is_rebasing: bool, stored_multiplier: u128) -> u128 {
    const WAD: u128 = 1_000_000_000_000_000_000;
    if !is_rebasing || stored_multiplier == 0 {
        0
    } else {
        let share_dust = if stored_multiplier >= 2 * WAD {
            2
        } else {
            (2 * WAD).div_ceil(stored_multiplier).max(2)
        };
        let factor = share_dust.saturating_add(1);
        let q = stored_multiplier / WAD;
        let r = stored_multiplier % WAD;
        factor
            .saturating_mul(q)
            .saturating_add(factor.saturating_mul(r).div_ceil(WAD))
    }
}

fn accounted_amount_raw(accounted_units: u128, is_rebasing: bool, stored_multiplier: u128) -> u128 {
    if !is_rebasing {
        accounted_units
    } else if stored_multiplier == 0 {
        0
    } else {
        // Overflow-safe `(accounted_units * stored_multiplier) / 1e18`
        let q = accounted_units / 1_000_000_000_000_000_000;
        let r = accounted_units % 1_000_000_000_000_000_000;
        q.saturating_mul(stored_multiplier)
            .saturating_add(r.saturating_mul(stored_multiplier) / 1_000_000_000_000_000_000)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{DecodedCategoryRecord, DecodedTokenRecord};
    use crate::wire::{DefenseConfig, SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word};

    fn test_snapshot(usdc_bal: u128, weth_bal: u128, lambda_q: u32, vol_rate_units: u16) -> DecodedPoolSnapshot {
        let mut page_words = [Word::zero(); 128];
        // Set INFINITY caps (0xffffff) for tokens 0,1 and categories 0,1
        let mut tok_cap = Word::zero();
        tok_cap.or_bits(0, 24, 0x00ff_ffff).unwrap();
        tok_cap.or_bits(24, 24, 0x00ff_ffff).unwrap();
        page_words[usize::from(SLOT_TOKEN_CAP)] = tok_cap;
        page_words[usize::from(SLOT_CATEGORY_CAP)] = tok_cap;

        DecodedPoolSnapshot {
            schema_version: 9,
            block_number: 1000,
            base_fee_per_gas: 50_000_000_000,
            parent_block_hash: [0u8; 32],
            layout_version: 9,
            token_count: 2,
            category_count: 2,
            price_sequence: 1,
            posted_block: 1000,
            sides_mask: 0x0f,
            paused: false,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            max_age: 20,
            widen_per_block_units: 50,
            lambda_q,
            registry_generation: 1,
            risk_sequence: 1,
            wrapper_sequence: 1,
            lending_sequence: 0,
            admin: [1u8; 20],
            taker_contract: [2u8; 20],
            taker_default_spread_units: None,
            shadow_mode: false,
            token_enabled_mask: 0b11,
            token_risk_ready_mask: 0b11,
            token_wrapper_ready_mask: 0b11,
            defense: DefenseConfig {
                enabled: false,
                fastlane_enabled: false,
                priority_fee_enabled: false,
                same_block_discount_enabled: false,
                fastlane_friction_units: 0,
                tier1_ratio_bps: 0,
                tier1_friction_units: 0,
                tier2_ratio_bps: 0,
                tier2_friction_units: 0,
                tier3_ratio_bps: 0,
                tier3_friction_units: 0,
                same_block_divisor: 1,
                same_block_subtract_units: 0,
                zero_base_fee_friction_units: 0,
            },
            pair_mask_0: Word::zero(),
            pair_mask_1: Word::zero(),
            tokens: vec![
                DecodedTokenRecord {
                    index: 0,
                    address: [0x11; 20],
                    decimals: 6,
                    category: 0,
                    is_rebasing: false,
                    bid_spread_units: 0,
                    ask_spread_units: 0,
                    volume_rate_units: vol_rate_units,
                    wrapper_kind: 0,
                    wrapper_refund_permille: 0,
                    wrapper_coeff_wad: 0,
                    enabled: true,
                    risk_ready: true,
                    wrapper_ready: true,
                    packed_price: 0,
                    price_usd: Some(1.0),
                    accounted_units: usdc_bal,
                    physical_balance: usdc_bal,
                    stored_multiplier: 1_000_000_000_000_000_000,
                },
                DecodedTokenRecord {
                    index: 1,
                    address: [0x22; 20],
                    decimals: 18,
                    category: 1,
                    is_rebasing: false,
                    bid_spread_units: 0,
                    ask_spread_units: 0,
                    volume_rate_units: vol_rate_units,
                    wrapper_kind: 0,
                    wrapper_refund_permille: 0,
                    wrapper_coeff_wad: 0,
                    enabled: true,
                    risk_ready: true,
                    wrapper_ready: true,
                    packed_price: 0,
                    price_usd: Some(2000.0),
                    accounted_units: weth_bal,
                    physical_balance: weth_bal,
                    stored_multiplier: 1_000_000_000_000_000_000,
                },
            ],
            categories: vec![
                DecodedCategoryRecord {
                    category: 0,
                    external_offset_micro: 0,
                    category_spread_units: 0,
                    anchor_token_index: 0,
                    wrapper_target_micro_usd: 0,
                },
                DecodedCategoryRecord {
                    category: 1,
                    external_offset_micro: 0,
                    category_spread_units: 0,
                    anchor_token_index: 1,
                    wrapper_target_micro_usd: 0,
                },
            ],
            covariance_ticks: vec![vec![0, 0], vec![0, 1000]], // 1e-6 daily variance on cat 1
            native_balance_wei: 0,
            neverland_pool: [0u8; 20],
            neverland_borrow_mask: 0,
            neverland_provider: [0u8; 20],
            neverland_oracle: [0u8; 20],
            neverland_collateral: [0u8; 20],
            euler_evc: [0u8; 20],
            wmon: [0x99; 20],
            fastlane_auction: [0xaa; 20],
            page_words,
        }
    }

    #[test]
    fn final_size_fits_net_category_room_after_buffer_and_rounding() {
        let mut s = test_snapshot(100_000_000, 100_000_000_000_000_000_000, 0, 0);
        s.tokens[1].category = 0;
        s.tokens[1].wrapper_kind = 2;
        s.tokens[1].wrapper_coeff_wad = 50_000_000_000_000_000;
        s.tokens[1].wrapper_refund_permille = 1000;
        s.categories[0].wrapper_target_micro_usd = 100_000_000;
        let mut cap = Word::zero();
        cap.or_bits(0, 24, (200_300_000_000_000_000_000u128 >> 52) | (52 << 16))
            .unwrap();
        s.page_words[usize::from(SLOT_CATEGORY_CAP)] = cap;
        let lane = MooseLaneDepth {
            max_input_raw: 100_000_000_000_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 500_000_000_000_000,
            quad_wad_per_input2: 0,
        };
        let prices = [Some(1.), Some(1.)];
        let lanes = [lane];
        let mut params = TakerSizingParams {
            token_in_idx: 1,
            token_out_idx: 0,
            market_rate: 1.02,
            volume_buffer: 0.25,
            min_trade_usd: 0.,
            max_trade_usd: 100.,
            extra_edge_bps: 0.,
            allow_risk_credit: true,
            max_risk_credit_bps: 500,
        };
        let sz = size_taker_swap_local(&s, &prices, &lanes, &params).unwrap();
        assert!((sz.ideal_amount_in_raw as f64 / 1e18 - 69.31).abs() < 0.1);
        assert!(sz.buffered_notional_usd < 51.98);
        let growth = sz.expected_output_raw as f64 / 1e6 - sz.buffered_notional_usd;
        assert!(
            growth <= sz.output_category_room_usd,
            "growth {growth} exceeds room, {sz:?}"
        );

        params.volume_buffer = 0.;
        let limit = 51_980_000_000_000_000_001;
        let limited =
            size_taker_swap_local_with_limit(&s, &prices, &lanes, &params, limit).unwrap();
        assert!(limited.buffered_amount_in_raw <= limit);
        assert!(
            limited.expected_output_raw as f64 / 1e6 - limited.buffered_notional_usd
                <= limited.output_category_room_usd
        );

        // With a refund the economic optimum can reduce inventory value.
        params.market_rate = 0.995;
        let mut full = Word::zero();
        full.or_bits(0, 24, (200_000_000_000_000_000_000u128 >> 52) | (52 << 16))
            .unwrap();
        s.page_words[usize::from(SLOT_CATEGORY_CAP)] = full;
        let reducing = size_taker_swap_local(&s, &prices, &lanes, &params).unwrap();
        assert_eq!(reducing.output_category_room_usd, 0.);
        assert!(reducing.expected_output_raw as f64 / 1e6 < reducing.buffered_notional_usd);

        // The token cap permits about 52 units. At this rate the midpoint
        // increases category exposure, but a 50-unit trade reduces it.
        let mut token_cap = Word::zero();
        token_cap
            .or_bits(0, 24, (152_000_000u128 >> 12) | (12 << 16))
            .unwrap();
        token_cap.or_bits(24, 24, 0x00ff_ffff).unwrap();
        s.page_words[usize::from(SLOT_TOKEN_CAP)] = token_cap;
        let room = s.token_cap_raw(0) - s.tokens[0].physical_balance;
        params.market_rate = 1.01;
        for max in [50., 100.] {
            params.max_trade_usd = max;
            let trade = size_taker_swap_local(&s, &prices, &lanes, &params).unwrap();
            assert_eq!(trade.output_category_room_usd, 0.);
            assert!(trade.buffered_notional_usd >= 50.);
            assert!(trade.expected_output_raw <= room);
            assert!(trade.expected_output_raw as f64 / 1e6 < trade.buffered_notional_usd);
            assert!(trade.expected_output_raw > trade.min_amount_out_raw);
        }
    }

    #[test]
    fn signed_allocation_stays_on_the_decreasing_branch() {
        let curve = MooseCurveRaw {
            input_scale: 1.,
            output_scale: None,
            r0_wad: 1e18,
            r1_wad: -1e17,
            r2_wad: 6e17,
            max_input_raw: 1,
        };
        // One raw unit would already be past the turn at 1/6.
        assert!(extract_depth_lane(&curve, 0).is_none());
        let scaled = MooseCurveRaw {
            input_scale: 1e6,
            max_input_raw: 1_000_000,
            ..curve
        };
        let lane = extract_depth_lane(&scaled, 6).unwrap();
        assert_eq!(lane.max_input_raw, 166_666);
        let modeled = moose_modeled_output_human(1e6, 1., std::slice::from_ref(&lane), 1.);
        assert!(modeled > 0. && modeled <= 1. / 6.);
        let two = moose_modeled_output_human(1e6, 1., &[lane.clone(), lane], 0.2);
        let exact = 2. * 0.1 * (1. - 0.05 * 0.1 + 0.1 * 0.1 * 0.1);
        assert!((two - exact).abs() < 1e-10);
        for (k1, k2, drop, want) in [
            (0., 0., 0., 1.),
            (0., -1., 0.1, 0.),
            (0., 1., 0., 0.),
            (1., -2., 0., 0.),
            (1., -2., 0.25, 0.5),
            (1., -2., 1., 0.5),
            (1., -2., 0.1875, 0.25),
            (0., 2., 0.25, 0.5),
        ] {
            let pre = PrecomputedLane {
                k1,
                k2,
                offset: 0.,
                cap: 1.,
            };
            assert_eq!(pre.alloc(drop), want);
            assert_eq!(marginal_allocation(k1, k2, drop, 1.), want);
        }
    }

    #[test]
    fn depth_extraction_strips_stale_r0_and_normalizes_input_scale() {
        // Real Moose curve shape: USDC (6 dec) -> WMON (18 dec), r0 = 123.5689e18, r1 = -1.4419e13
        let c1 = MooseCurveRaw {
            input_scale: 1e6,
            output_scale: None,
            r0_wad: 123.568965587e18,
            r1_wad: -14_419_659_196_258.0,
            r2_wad: 766_012_670.0, // positive curvature retained up to the turning point
            max_input_raw: 3_471_683_793,
        };
        // Identical liquidity depth at a 2x stale r0 (proportional r1): must yield identical k1!
        let c2 = MooseCurveRaw {
            input_scale: 1e6,
            output_scale: None,
            r0_wad: 2.0 * c1.r0_wad,
            r1_wad: 2.0 * c1.r1_wad,
            r2_wad: -100_000_000.0, // negative concave r2 -> retained
            max_input_raw: c1.max_input_raw,
        };
        let d1 = extract_depth_lane(&c1, 6).unwrap();
        let d2 = extract_depth_lane(&c2, 6).unwrap();
        assert_eq!(d1.slope_wad_per_input, d2.slope_wad_per_input);
        assert!(d1.quad_wad_per_input2 < 0);
        assert!(d1.to_abi_tuple().is_none());
        assert!(d2.quad_wad_per_input2 > 0);
        // Check non-decimal input_scale invariance (input_scale = 100 * 10^6 => 100x larger scale_ratio)
        let c3 = MooseCurveRaw {
            input_scale: 1e8,
            output_scale: None,
            r0_wad: c1.r0_wad,
            r1_wad: c1.r1_wad * 100.0,
            r2_wad: 0.0,
            max_input_raw: c1.max_input_raw,
        };
        let d3 = extract_depth_lane(&c3, 6).unwrap();
        assert_eq!(d1.slope_wad_per_input, d3.slope_wad_per_input);
    }

    #[test]
    fn sizing_applies_buffer_and_kelly_risk_credit_for_overweight_unwind() {
        // Pool holds 100 WETH ($200k overweight long WETH), 500k USDC.
        let snap = test_snapshot(500_000_000_000, 100_000_000_000_000_000_000, 500, 0);
        // Selling WETH -> USDC at exact fair rate 2000 USDC/WETH STILL has positive surplus
        // because Kelly risk credit rewards unwinding overweight WETH!
        let lanes = vec![MooseLaneDepth {
            max_input_raw: 50_000_000_000_000_000_000, // 50 WETH
            start_offset_wad: 0,
            slope_wad_per_input: 5_000_000_000_000_000, // 50 bps per WETH
            quad_wad_per_input2: 0,
        }];
        let s0 = size_taker_swap_local(
            &snap,
            &[Some(1.0), Some(2000.0)],
            &lanes,
            &TakerSizingParams {
                token_in_idx: 1,
                token_out_idx: 0,
                market_rate: 2000.0, // zero naive spot arb; purely risk-reducing!
                volume_buffer: 0.0,
                min_trade_usd: 50.0,
                max_trade_usd: 100_000.0,
                extra_edge_bps: 0.0,
                allow_risk_credit: true,
                max_risk_credit_bps: 500,
            },
        )
        .expect("risk-reducing unwind should find positive surplus");
        assert!(s0.risk_delta_usd < 0.0);
        assert!(s0.expected_surplus_usd > 0.0);

        let s25 = size_taker_swap_local(
            &snap,
            &[Some(1.0), Some(2000.0)],
            &lanes,
            &TakerSizingParams {
                token_in_idx: 1,
                token_out_idx: 0,
                market_rate: 2000.0,
                volume_buffer: 0.25,
                min_trade_usd: 50.0,
                max_trade_usd: 100_000.0,
                extra_edge_bps: 0.0,
                allow_risk_credit: true,
                max_risk_credit_bps: 500,
            },
        )
        .unwrap();
        assert_eq!(s25.ideal_amount_in_raw, s0.ideal_amount_in_raw);
        let ratio = (s25.buffered_amount_in_raw as f64) / (s0.ideal_amount_in_raw as f64);
        assert!((ratio - 0.75).abs() < 1e-3);

        // Disabling risk credit blocks a zero-spot-edge trade
        let blocked = size_taker_swap_local(
            &snap,
            &[Some(1.0), Some(2000.0)],
            &lanes,
            &TakerSizingParams {
                token_in_idx: 1,
                token_out_idx: 0,
                market_rate: 2000.0,
                volume_buffer: 0.25,
                min_trade_usd: 50.0,
                max_trade_usd: 100_000.0,
                extra_edge_bps: 0.0,
                allow_risk_credit: false,
                max_risk_credit_bps: 500,
            },
        );
        assert!(blocked.is_none());
    }

    #[test]
    fn fire_gate_enforces_gas_multiplier_and_splits_fastlane_vs_pga() {
        // outer_gas = 12M, base_fee = 100 gwei => 1.2 MON; at $0.05/MON => $0.06 raw gas
        // multiplier = 1.5 => hurdle = $0.09
        let base = TakerFireInputs {
            expected_surplus_usd: 0.08,
            outer_gas_limit: 12_000_000,
            base_fee_wei: 100_000_000_000,
            mon_usd: 0.05,
            required_surplus_gas_multiplier: 1.5,
            min_net_surplus_usd: 0.0,
            fastlane_available: true,
            fastlane_bid_pct: 0.25,
            pga_tip_pct: 0.15,
            max_fastlane_bid_mon: 10.0,
            max_pga_tip_mon: 2.0,
            min_pga_priority_fee_wei: 1_000_000_000,
        };
        let d_no = evaluate_taker_fire(&base);
        assert!(!d_no.should_fire);
        assert_eq!(d_no.reason, "below_gas_surplus_hurdle");

        let mut fl = base.clone();
        fl.expected_surplus_usd = 1.09; // net surplus = $1.00
        let d_fl = evaluate_taker_fire(&fl);
        assert!(d_fl.should_fire);
        match d_fl.payment {
            // FastLane net surplus subtracts 1 gwei * 12M = 0.012 MON ($0.0006) tx priority fee:
            // 25% of ($1.00 - $0.0006) / $0.05 = 4.997 MON
            TakerPayment::FastLane { bid_wei } => {
                let mon = (bid_wei as f64) / 1e18;
                assert!((mon - 4.997).abs() < 1e-6, "got {mon}");
            }
            _ => panic!("expected FastLane payment"),
        }

        // Non-FastLane leader -> uncapped PGA tip would be 3 MON, capped by max_pga_tip_mon = 2.0 MON -> 166.67 gwei
        let mut pga = fl.clone();
        pga.fastlane_available = false;
        let d_pga = evaluate_taker_fire(&pga);
        assert!(d_pga.should_fire);
        match d_pga.payment {
            TakerPayment::DirectPga { priority_fee_wei } => {
                let total_mon = (priority_fee_wei as f64) * 12_000_000.0 / 1e18;
                assert!((total_mon - 2.0).abs() < 1e-3, "got {total_mon}");
            }
            _ => panic!("expected DirectPga payment"),
        }
    }

    #[test]
    fn outer_gas_limit_accounts_for_real_proxy_depth_and_dust_at_unit_multiplier() {
        let g_direct = compute_taker_outer_gas_limit(11_461_878, 9_808_197, 650_000, false, true);
        let g_fl = compute_taker_outer_gas_limit(11_461_878, 9_808_197, 650_000, true, true);
        // Must clear MooseAggregator 6-frame (direct) and 10-frame (FastLane) 63/64 checks!
        assert!(g_direct >= 13_000_000, "direct composite gas too small: {g_direct}");
        assert!(g_fl >= 14_000_000, "FastLane composite gas too small: {g_fl}");
        assert!(g_fl <= MONAD_MAX_TX_GAS);
        let g_huge = compute_taker_outer_gas_limit(40_000_000, 29_000_000, 1_000_000, true, true);
        assert_eq!(g_huge, MONAD_MAX_TX_GAS);

        // Rebasing dust rule matches PropAMMInventory.transferDust: ceil((shareDust(m) + 1) * m / 1e18)
        assert_eq!(transfer_dust(false, 1_000_000_000_000_000_000), 0);
        assert_eq!(transfer_dust(true, 1_000_000_000_000_000_000), 3);
        assert_eq!(transfer_dust(true, 1_050_000_000_000_000_000), 4);
        assert_eq!(transfer_dust(true, 2_500_000_000_000_000_000), 8);
        assert_eq!(transfer_dust(true, 105_000_000_000_000_000), 3);
    }

    #[test]
    fn fire_gate_enforces_pga_cap_fastlane_priority_fee_and_tip_budget() {
        // Case A: min_pga_priority_fee_wei (10 gwei * 14M = 0.14 MON) exceeds max_pga_tip_mon (0.10 MON) -> MUST REJECT!
        let mut gate = TakerFireInputs {
            expected_surplus_usd: 1.0,
            outer_gas_limit: 14_000_000,
            base_fee_wei: 100_000_000_000,
            mon_usd: 0.05,
            required_surplus_gas_multiplier: 1.2,
            min_net_surplus_usd: 0.0,
            fastlane_available: false,
            fastlane_bid_pct: 0.25,
            pga_tip_pct: 0.15,
            max_fastlane_bid_mon: 10.0,
            max_pga_tip_mon: 0.10,
            min_pga_priority_fee_wei: 10_000_000_000,
        };
        let d_cap = evaluate_taker_fire(&gate);
        assert!(!d_cap.should_fire);
        assert_eq!(d_cap.reason, "min_pga_tip_exceeds_cap");

        // Case B: FastLane with multiplier=1.0, expected=$0.072, base_gas=$0.070, min_tip=$0.007 -> net negative -> MUST REJECT!
        gate.fastlane_available = true;
        gate.expected_surplus_usd = 0.072;
        gate.required_surplus_gas_multiplier = 1.0;
        gate.max_pga_tip_mon = 2.0;
        let d_fl_neg = evaluate_taker_fire(&gate);
        assert!(!d_fl_neg.should_fire, "FastLane must account for tx priority fee");

        // Case C: Profitable FastLane trade returns a strict `max_allowed_tip_wei` ceiling keeping net EV positive!
        gate.expected_surplus_usd = 0.20; // base=$0.07, min_tip=$0.007, fl_net=$0.123, bid=25%=$0.03075
        let d_fl_ok = evaluate_taker_fire(&gate);
        assert!(d_fl_ok.should_fire);
        let TakerPayment::FastLane { bid_wei } = d_fl_ok.payment else {
            panic!("expected FastLane");
        };
        let max_total_cost_usd = d_fl_ok.raw_gas_cost_usd
            + (bid_wei as f64 / 1e18) * gate.mon_usd
            + (d_fl_ok.max_allowed_tip_wei as f64 * gate.outer_gas_limit as f64 / 1e18) * gate.mon_usd;
        assert!(max_total_cost_usd <= gate.expected_surplus_usd + 1e-6);
    }

    #[test]
    fn moose_surplus_fee_and_xstock_representable_quantization() {
        // Exact mirror of SurplusFee.calculate(10_010, 9_970, 9_000, 5000, 100) = 20 USDC!
        let fee_wide = estimate_moose_surplus_fee_human(10_010.0, 9_970.0, 9_000.0, 5000, 100);
        assert!((fee_wide - 20.0).abs() < 1e-9, "got {fee_wide}");
        // Clipped by trade.minAmountOut = 10_000 -> fee = 10 USDC!
        let fee_tight = estimate_moose_surplus_fee_human(10_010.0, 9_970.0, 10_000.0, 5000, 100);
        assert!((fee_tight - 10.0).abs() < 1e-9, "got {fee_tight}");
        // No positive slippage -> zero fee!
        assert_eq!(estimate_moose_surplus_fee_human(9_960.0, 9_970.0, 9_000.0, 5000, 100), 0.0);
        // Capped at 1% feeable surplus (50% * 1% = 50 bps of baseline = 50 USDC on 10,000)
        let fee_capped = estimate_moose_surplus_fee_human(10_500.0, 10_000.0, 9_000.0, 5000, 100);
        assert!((fee_capped - 50.0).abs() < 1e-9, "got {fee_capped}");

        // At 1.75x multiplier, `1.75e18 + 6` is unrepresentable -> quantizes cleanly down to `1.75e18 + 5`!
        let m = 1_750_000_000_000_000_000u128;
        let q = quantize_xstock_representable_amount(1_750_000_000_000_000_006u128, true, m);
        assert_eq!(q, 1_750_000_000_000_000_005u128);
        // Already representable amount stays exact, and non-rebasing / unit multiplier stays untouched!
        assert_eq!(quantize_xstock_representable_amount(q, true, m), q);
        assert_eq!(quantize_xstock_representable_amount(12345, false, m), 12345);
        assert_eq!(quantize_xstock_representable_amount(12345, true, 1_000_000_000_000_000_000), 12345);
    }

    #[test]
    fn disabled_tokens_rejected_by_local_sizing_and_required_out() {
        let mut snap = test_snapshot(500_000_000_000, 100_000_000_000_000_000_000, 0, 0);
        let lanes = vec![MooseLaneDepth {
            max_input_raw: 10_000_000_000_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 1_000_000_000_000_000,
            quad_wad_per_input2: 0,
        }];
        let params = TakerSizingParams {
            token_in_idx: 1,
            token_out_idx: 0,
            market_rate: 2050.0, // clear 250 bps spot edge
            volume_buffer: 0.1,
            min_trade_usd: 50.0,
            max_trade_usd: 50_000.0,
            extra_edge_bps: 0.0,
            allow_risk_credit: false,
            max_risk_credit_bps: 50,
        };
        assert!(size_taker_swap_local(&snap, &[Some(1.0), Some(2000.0)], &lanes, &params).is_some());
        assert!(
            evaluate_taker_required_out(&snap, &[Some(1.0), Some(2000.0)], 1, 0, 1_000_000_000_000_000_000, 0.0, false, 50)
                .is_some()
        );

        // Disabling either token MUST reject both sizing and required-out evaluation!
        snap.tokens[1].enabled = false;
        assert!(size_taker_swap_local(&snap, &[Some(1.0), Some(2000.0)], &lanes, &params).is_none());
        assert!(
            evaluate_taker_required_out(&snap, &[Some(1.0), Some(2000.0)], 1, 0, 1_000_000_000_000_000_000, 0.0, false, 50)
                .is_none()
        );
    }

    #[test]
    fn size_taker_swap_local_matches_dense_reference_on_psd_and_non_psd_cases() {
        fn next_u64(state: &mut u64) -> u64 {
            *state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            *state
        }
        fn next_f64(state: &mut u64, lo: f64, hi: f64) -> f64 {
            let u = ((next_u64(state) >> 11) as f64) / ((1u64 << 53) as f64);
            lo + u * (hi - lo)
        }

        let mut rng = 0x5EED_CAFE_1234_5678u64;
        let mut tested_positive = 0usize;
        let mut tested_zero_edge = 0usize;

        for case_idx in 0..400 {
            let non_psd = case_idx % 8 == 7;
            let lambda_q = (next_u64(&mut rng) % 100_000) as u32;
            let vol_units = (next_u64(&mut rng) % 500) as u16;
            let mut snap = test_snapshot(
                500_000_000_000,
                250_000_000_000_000_000_000,
                lambda_q,
                vol_units,
            );
            snap.categories[1].external_offset_micro =
                (next_f64(&mut rng, -50_000.0, 50_000.0) as i64) * 1_000_000;
            snap.covariance_ticks = if non_psd {
                vec![vec![0, 0], vec![0, -500]]
            } else {
                vec![vec![0, 0], vec![0, (next_u64(&mut rng) % 500) as i16]]
            };
            snap.tokens[0].bid_spread_units = (next_u64(&mut rng) % 2_000) as u16;
            snap.tokens[0].ask_spread_units = (next_u64(&mut rng) % 2_000) as u16;
            snap.tokens[1].bid_spread_units = (next_u64(&mut rng) % 2_000) as u16;
            snap.tokens[1].ask_spread_units = (next_u64(&mut rng) % 2_000) as u16;
            snap.tokens[0].volume_rate_units = (next_u64(&mut rng) % 500) as u16;
            snap.tokens[1].volume_rate_units = (next_u64(&mut rng) % 500) as u16;

            let num_lanes = match case_idx % 4 {
                0 => 1,
                1 => 2,
                2 => 4,
                _ => 8,
            };
            let mut lanes = Vec::with_capacity(num_lanes);
            for _ in 0..num_lanes {
                lanes.push(MooseLaneDepth {
                    max_input_raw: (next_f64(&mut rng, 0.5, 15.0) * 1e18) as u128,
                    start_offset_wad: (next_f64(&mut rng, 0.0, 0.005) * 1e18) as u128,
                    slope_wad_per_input: (next_f64(&mut rng, 1e-4, 5e-3) * 1e18) as u128,
                    quad_wad_per_input2: if next_u64(&mut rng) & 1 == 0 {
                        0
                    } else {
                        (next_f64(&mut rng, 0.0, 5e-5) * 1e18) as i128
                    },
                });
            }
            // Half the cases have negative/zero edge, half have positive edge.
            let market_rate = if case_idx % 2 == 0 {
                2000.0 * next_f64(&mut rng, 0.990, 1.0005)
            } else {
                2000.0 * next_f64(&mut rng, 1.002, 1.04)
            };
            let params = TakerSizingParams {
                token_in_idx: 1,
                token_out_idx: 0,
                market_rate,
                volume_buffer: 0.0,
                min_trade_usd: 10.0,
                max_trade_usd: 25_000.0,
                extra_edge_bps: next_f64(&mut rng, 0.0, 5.0),
                allow_risk_credit: case_idx % 3 == 0,
                max_risk_credit_bps: 50,
            };
            let prices = [Some(1.0), Some(2000.0)];
            let got = size_taker_swap_local(&snap, &prices, &lanes, &params);

            // Reference dense grid evaluation across [min_in, max_in].
            let total_cap: u128 = lanes.iter().fold(0u128, |acc, l| acc.saturating_add(l.max_input_raw));
            let in_scale = 1e18f64;
            let max_in_human = (25_000.0_f64 / 2000.0).min((total_cap as f64) / in_scale);
            let min_in_human = 10.0 / 2000.0;
            let mut ref_best = f64::NEG_INFINITY;
            for step in 0..=400 {
                let x = min_in_human + (max_in_human - min_in_human) * (step as f64 / 400.0);
                let amt_raw = (x * in_scale).round() as u128;
                if let Some(req) = evaluate_taker_required_out(
                    &snap,
                    &prices,
                    1,
                    0,
                    amt_raw,
                    params.extra_edge_bps,
                    params.allow_risk_credit,
                    params.max_risk_credit_bps,
                ) {
                    let gross_out = moose_modeled_output_human(in_scale, market_rate, &lanes, x);
                    let surplus = gross_out - req.required_out_usd;
                    if surplus > ref_best {
                        ref_best = surplus;
                    }
                }
            }

            if ref_best > 1e-4 {
                tested_positive += 1;
                let res = got.unwrap_or_else(|| {
                    panic!("false reject on case {case_idx} (non_psd={non_psd}, ref_best={ref_best})")
                });
                assert!(
                    res.expected_surplus_usd + 0.05 >= ref_best,
                    "suboptimal surplus on case {case_idx}: got={} vs ref={ref_best}",
                    res.expected_surplus_usd
                );
            } else if got.is_none() {
                tested_zero_edge += 1;
            }
        }
        assert!(tested_positive > 50, "expected plenty of positive-edge cases");
        assert!(tested_zero_edge > 50, "expected plenty of zero-edge cases");
    }
}
