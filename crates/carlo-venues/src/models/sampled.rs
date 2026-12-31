//! Shared sampled-quote ladder and orderbook curve-fitting utilities.
//!
//! Used by venues that expose onchain view-quote ladders (e.g. `Crystal`, `LFJ POE`, `WOOFi`,
//! `Metric`) and piecewise orderbooks (`Kuru V2`, `Hanji`, `Crystal`) to interpolate quotes and
//! derive Moose-compatible `(r0, r1, r2)` curves without duplicating numerical routines.

use crate::math::pow10_f64;
use crate::types::{PoolCapacity, PoolCurve, QuoteContext, QuoteRequest, VenuePool, VenueQuote};
use anyhow::{Result, bail};

/// Default cliff threshold matching Moose's orderbook ladder trim (200 bps below best prefix rate).
pub const ORDERBOOK_CLIFF_FLOOR_RATIO: f64 = 0.98;

/// Immutable, strictly increasing ladder of `(consumed_in_raw, amount_out_raw)` quote samples
/// for a single directed pair.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SampledCurveLadder {
    /// Sorted strictly ascending by `consumed_in_raw`, all positive.
    points: Vec<(u128, u128)>,
    /// Optional explicit maximum fillable input cap (defaults to last sample's input).
    max_input_raw: u128,
}

impl SampledCurveLadder {
    /// Builds a validated monotone sample ladder from raw `(consumed_in, amount_out)` observations.
    ///
    /// Deduplicates equal input points (keeping the conservative smaller output), filters zero
    /// points, and discards any non-monotone tail where output fails to advance.
    pub fn from_samples(mut raw: Vec<(u128, u128)>) -> Self {
        raw.retain(|&(x, y)| x > 0 && y > 0);
        raw.sort_by_key(|&(x, y)| (x, y));
        let mut points: Vec<(u128, u128)> = Vec::with_capacity(raw.len());
        for (x, y) in raw {
            if let Some(&(last_x, last_y)) = points.last() {
                if x == last_x {
                    // Same consumed input -> keep conservative output (already sorted ascending).
                    continue;
                }
                if y < last_y {
                    // Reject non-monotone point.
                    continue;
                }
            }
            points.push((x, y));
        }
        let max_input_raw = points.last().map(|&(x, _)| x).unwrap_or(0);
        Self {
            points,
            max_input_raw,
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.points.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.points.len()
    }

    #[inline]
    pub fn points(&self) -> &[(u128, u128)] {
        &self.points
    }

    #[inline]
    pub fn max_input_raw(&self) -> u128 {
        self.max_input_raw
    }

    #[inline]
    pub fn max_output_raw(&self) -> u128 {
        self.points.last().map(|&(_, y)| y).unwrap_or(0)
    }

    /// Interpolates `(consumed_in_raw, amount_out_raw, marginal_rate_human, partial_fill)` at
    /// `amount_in_raw`. When `reject_partial` is true, requests above `max_input_raw` fail.
    pub fn quote(
        &self,
        amount_in_raw: u128,
        in_decimals: u8,
        out_decimals: u8,
        fee_bps: f64,
        gas_estimate: u64,
        reject_partial: bool,
    ) -> Result<VenueQuote> {
        if self.points.is_empty() {
            bail!("sampled quote ladder is empty");
        }
        if amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        if reject_partial && amount_in_raw > self.max_input_raw {
            bail!(
                "amount_in_raw ({amount_in_raw}) exceeds sampled capacity ({})",
                self.max_input_raw
            );
        }
        let consumed = amount_in_raw.min(self.max_input_raw);
        let partial_fill = consumed < amount_in_raw;
        let in_scale = pow10_f64(in_decimals);
        let out_scale = pow10_f64(out_decimals);

        let (out_raw, marginal_raw_slope) = match self
            .points
            .binary_search_by_key(&consumed, |&(x, _)| x)
        {
            Ok(idx) => {
                let (x, y) = self.points[idx];
                let slope = if idx > 0 {
                    let (px, py) = self.points[idx - 1];
                    (y.saturating_sub(py) as f64) / (x.saturating_sub(px) as f64)
                } else {
                    (y as f64) / (x as f64)
                };
                (y, slope)
            }
            Err(0) => {
                // Below first sample: linear through origin (0, 0) -> (x0, y0).
                let (x0, y0) = self.points[0];
                let slope = (y0 as f64) / (x0 as f64);
                let out = ((consumed as f64) * slope)
                    .floor()
                    .clamp(0.0, y0 as f64) as u128;
                (out, slope)
            }
            Err(idx) => {
                let (x0, y0) = self.points[idx - 1];
                let (x1, y1) = self.points[idx];
                let dx = (x1 - x0) as f64;
                let dy = (y1.saturating_sub(y0)) as f64;
                let slope = if dx > 0.0 { dy / dx } else { 0.0 };
                let out = (y0 as f64 + ((consumed - x0) as f64) * slope)
                    .floor()
                    .clamp(y0 as f64, y1 as f64) as u128;
                (out, slope)
            }
        };

        let x_h = (consumed as f64) / in_scale;
        let y_h = (out_raw as f64) / out_scale;
        let marginal_rate = marginal_raw_slope * (in_scale / out_scale);

        Ok(VenueQuote {
            amount_in_raw,
            consumed_in_raw: consumed,
            amount_out_raw: out_raw,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate,
            fee_bps,
            gas_estimate,
            steps_crossed: 0,
            partial_fill,
        })
    }

    /// Fits a local Moose-compatible [`PoolCurve`] `(r0, r1, r2)` from the sampled points.
    pub fn curve(
        &self,
        in_decimals: u8,
        out_decimals: u8,
        gas_base: u64,
        gas_per_step: u64,
    ) -> PoolCurve {
        let in_scale = pow10_f64(in_decimals);
        let out_scale = pow10_f64(out_decimals);
        if self.points.is_empty() {
            return PoolCurve {
                r0: 0.0,
                r1: 0.0,
                r2: 0.0,
                max_input_raw: 0,
                max_input_human: 0.0,
                max_output_raw: 0,
                input_decimals: in_decimals,
                output_decimals: out_decimals,
                gas_base,
                gas_per_step,
            };
        }
        let samples_h: Vec<(f64, f64)> = self
            .points
            .iter()
            .map(|&(x, y)| ((x as f64) / in_scale, (y as f64) / out_scale))
            .collect();
        let (r0, r1, r2) = fit_quadratic_avg_rate(&samples_h);
        let max_in_raw = self.max_input_raw;
        PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: self.max_output_raw(),
            input_decimals: in_decimals,
            output_decimals: out_decimals,
            gas_base,
            gas_per_step,
        }
    }

    /// Summarizes capacity and spot rate from this ladder.
    pub fn capacity(&self, in_decimals: u8, out_decimals: u8) -> PoolCapacity {
        let in_scale = pow10_f64(in_decimals);
        let out_scale = pow10_f64(out_decimals);
        if self.points.is_empty() {
            return PoolCapacity {
                max_input_raw: 0,
                max_input_human: 0.0,
                max_output_raw: 0,
                max_output_human: 0.0,
                virtual_reserve_in: 0.0,
                virtual_reserve_out: 0.0,
                spot_rate: 0.0,
            };
        }
        let curve = self.curve(in_decimals, out_decimals, 0, 0);
        let max_in_h = (self.max_input_raw as f64) / in_scale;
        let max_out_raw = self.max_output_raw();
        let max_out_h = (max_out_raw as f64) / out_scale;
        let vr_in = if curve.r1 < 0.0 && curve.r0 > 0.0 {
            (-2.0 * curve.r0 / curve.r1).max(max_in_h)
        } else {
            max_in_h
        };
        PoolCapacity {
            max_input_raw: self.max_input_raw,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            max_output_human: max_out_h,
            virtual_reserve_in: vr_in,
            virtual_reserve_out: vr_in * curve.r0,
            spot_rate: curve.r0,
        }
    }
}

/// Fits `(r0, r1, r2)` where average rate `A(x) = y(x)/x ≈ r0 + (r1/2)*x + (r2/6)*x^2` from
/// strictly increasing `(x_human, y_human)` samples.
pub fn fit_quadratic_avg_rate(samples_h: &[(f64, f64)]) -> (f64, f64, f64) {
    let valid: Vec<(f64, f64)> = samples_h
        .iter()
        .copied()
        .filter(|&(x, y)| x > 0.0 && y >= 0.0 && x.is_finite() && y.is_finite())
        .collect();
    if valid.is_empty() {
        return (0.0, 0.0, 0.0);
    }
    if valid.len() == 1 {
        let (x, y) = valid[0];
        return ((y / x).max(0.0), 0.0, 0.0);
    }
    if valid.len() == 2 {
        let (x1, y1) = valid[0];
        let (x2, y2) = valid[1];
        let a1 = y1 / x1;
        let a2 = y2 / x2;
        if x2 <= x1 {
            return (a1.max(0.0), 0.0, 0.0);
        }
        let c1 = (a2 - a1) / (x2 - x1);
        let c0 = a1 - c1 * x1;
        return (c0.max(0.0), 2.0 * c1, 0.0);
    }
    // Use first, middle, and last points of the leading pre-cliff prefix for stability.
    let mid_idx = valid.len() / 2;
    let last_idx = valid.len() - 1;
    let (x1, y1) = valid[0];
    let (x2, y2) = valid[mid_idx];
    let (x3, y3) = valid[last_idx];
    let a1 = y1 / x1;
    let a2 = y2 / x2;
    let a3 = y3 / x3;
    if !(x2 > x1 && x3 > x2) {
        return (a1.max(0.0), 0.0, 0.0);
    }
    let d12 = (a2 - a1) / (x2 - x1);
    let d23 = (a3 - a2) / (x3 - x2);
    let c2 = (d23 - d12) / (x3 - x1); // = r2 / 6
    let c1 = d12 - c2 * (x1 + x2); // = r1 / 2
    let c0 = a1 - c1 * x1 - c2 * x1 * x1; // = r0
    (c0.max(0.0), 2.0 * c1, 6.0 * c2)
}

/// Fits a smooth Moose-compatible [`PoolCurve`] for quantized / piecewise orderbooks by sampling
/// quantized inputs up to the active pre-cliff capacity (trimming wide off-market resting orders
/// whose incremental marginal rate falls below `ORDERBOOK_CLIFF_FLOOR_RATIO * spot_rate`).
#[allow(clippy::too_many_arguments)]
pub fn fit_orderbook_curve<P: VenuePool + ?Sized>(
    pool: &P,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
    cap: PoolCapacity,
    in_decimals: u8,
    out_decimals: u8,
    input_quantum: u128,
    gas_base: u64,
    gas_per_step: u64,
) -> PoolCurve {
    fit_sampled_curve(
        pool,
        token_in,
        token_out,
        ctx,
        cap,
        in_decimals,
        out_decimals,
        input_quantum,
        gas_base,
        gas_per_step,
        Some(ORDERBOOK_CLIFF_FLOOR_RATIO),
    )
}

/// Fit across the supplied capacity. The optional ratio selects a leading
/// order-book prefix for fitting only and does not affect individual quotes.
#[allow(clippy::too_many_arguments)]
pub fn fit_sampled_curve<P: VenuePool + ?Sized>(
    pool: &P,
    token_in: [u8; 20],
    token_out: [u8; 20],
    ctx: &QuoteContext,
    cap: PoolCapacity,
    in_decimals: u8,
    out_decimals: u8,
    input_quantum: u128,
    gas_base: u64,
    gas_per_step: u64,
    cliff_ratio: Option<f64>,
) -> PoolCurve {
    if cap.max_input_raw == 0 || cap.spot_rate <= 0.0 {
        return PoolCurve {
            r0: 0.0,
            r1: 0.0,
            r2: 0.0,
            max_input_raw: 0,
            max_input_human: 0.0,
            max_output_raw: 0,
            input_decimals: in_decimals,
            output_decimals: out_decimals,
            gas_base,
            gas_per_step,
        };
    }
    let q = input_quantum.max(1);
    let quantize = |amt: u128| -> u128 { (amt / q).saturating_mul(q).max(q).min(cap.max_input_raw) };

    let in_scale = pow10_f64(in_decimals);
    let out_scale = pow10_f64(out_decimals);
    let r0 = cap.spot_rate;

    // Sample up to 6 quantized rungs covering [5%, 15%, 30%, 50%, 75%, 100%] of capacity,
    // Optional trimming uses incremental rates, independent of the exact venue capacity.
    let fracs = [5u128, 15, 30, 50, 75, 100];
    let mut prefix: Vec<(u128, u128)> = Vec::with_capacity(fracs.len());
    let mut prev_in = 0u128;
    let mut prev_out = 0u128;
    let mut last_req = 0u128;
    for frac in fracs {
        let target = quantize(cap.max_input_raw.saturating_mul(frac) / 100);
        if target <= last_req {
            continue;
        }
        last_req = target;
        let Ok(quote) = pool.quote(&QuoteRequest::new(token_in, token_out, target, *ctx)) else {
            break;
        };
        if quote.consumed_in_raw <= prev_in || quote.amount_out_raw < prev_out {
            break;
        }
        let dx_h = ((quote.consumed_in_raw - prev_in) as f64) / in_scale;
        let dy_h = ((quote.amount_out_raw - prev_out) as f64) / out_scale;
        let inc_rate = if dx_h > 0.0 { dy_h / dx_h } else { 0.0 };
        if !prefix.is_empty() && cliff_ratio.is_some_and(|ratio| inc_rate < r0 * ratio) {
            break;
        }
        prefix.push((quote.consumed_in_raw, quote.amount_out_raw));
        prev_in = quote.consumed_in_raw;
        prev_out = quote.amount_out_raw;
    }

    if prefix.is_empty() {
        return PoolCurve {
            r0: 0.0,
            r1: 0.0,
            r2: 0.0,
            max_input_raw: 0,
            max_input_human: 0.0,
            max_output_raw: 0,
            input_decimals: in_decimals,
            output_decimals: out_decimals,
            gas_base,
            gas_per_step,
        };
    }

    let (r1, r2) = if prefix.len() >= 2 {
        let (x1_raw, y1_raw) = prefix[0];
        let (x2_raw, y2_raw) = prefix[prefix.len() - 1];
        let x1 = (x1_raw as f64) / in_scale;
        let x2 = (x2_raw as f64) / in_scale;
        let a1 = ((y1_raw as f64) / out_scale) / x1;
        let a2 = ((y2_raw as f64) / out_scale) / x2;
        if x2 > x1 {
            let d1 = (a1 - r0) / x1;
            let d2 = (a2 - r0) / x2;
            let c2 = (d2 - d1) / (x2 - x1);
            let c1 = d1 - c2 * x1;
            if c1 > 0.0 {
                let c2_clamped = (a2 - r0) / (x2 * x2);
                (0.0, 6.0 * c2_clamped)
            } else {
                (2.0 * c1, 6.0 * c2)
            }
        } else {
            (0.0, 0.0)
        }
    } else if let Some(&(x1_raw, y1_raw)) = prefix.first() {
        let x1 = (x1_raw as f64) / in_scale;
        let a1 = ((y1_raw as f64) / out_scale) / x1;
        let slope = 2.0 * (a1 - r0) / x1;
        (slope.min(0.0), 0.0)
    } else {
        (0.0, 0.0)
    };

    let active_max_in_raw = prefix
        .last()
        .map(|&(x, _)| x)
        .unwrap_or(cap.max_input_raw);
    let active_max_out_raw = prefix
        .last()
        .map(|&(_, y)| y)
        .unwrap_or(cap.max_output_raw);

    PoolCurve {
        r0,
        r1,
        r2,
        max_input_raw: active_max_in_raw,
        max_input_human: (active_max_in_raw as f64) / in_scale,
        max_output_raw: active_max_out_raw,
        input_decimals: in_decimals,
        output_decimals: out_decimals,
        gas_base,
        gas_per_step,
    }
}
