//! Configurable quote overrides and dynamic modifiers applied consistently to `quote()`,
//! `curve()`, and `capacity()`.

use crate::math::pow10_f64;
use crate::types::{
    ExecutionRoute, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    VenueKind, VenueQuote,
};
use anyhow::bail;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// Selects which pools a declarative [`QuoteOverrideRule`] targets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PoolMatcher {
    AllPools,
    Pool(PoolKey),
    Venue(VenueKind),
    Pair {
        token_in: [u8; 20],
        token_out: [u8; 20],
    },
    UnorderedPair {
        token_a: [u8; 20],
        token_b: [u8; 20],
    },
}

impl PoolMatcher {
    #[inline]
    pub fn matches(&self, meta: &PoolMetadata, token_in: [u8; 20], token_out: [u8; 20]) -> bool {
        match self {
            Self::AllPools => true,
            Self::Pool(k) => *k == meta.key,
            Self::Venue(v) => *v == meta.kind,
            Self::Pair {
                token_in: ti,
                token_out: to,
            } => *ti == token_in && *to == token_out,
            Self::UnorderedPair { token_a, token_b } => {
                (*token_a == token_in && *token_b == token_out)
                    || (*token_a == token_out && *token_b == token_in)
            }
        }
    }
}

/// Selects which [`QuoteContext`]s activate a [`QuoteOverrideRule`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContextMatcher {
    AnyContext,
    Route(ExecutionRoute),
    /// Matches when `(ctx.flags & mask) == mask`.
    FlagMask(u64),
    Caller([u8; 20]),
}

impl ContextMatcher {
    #[inline]
    pub fn matches(&self, ctx: &QuoteContext) -> bool {
        match self {
            Self::AnyContext => true,
            Self::Route(r) => ctx.route == *r,
            Self::FlagMask(mask) => (ctx.flags & *mask) == *mask,
            Self::Caller(c) => ctx.caller == Some(*c),
        }
    }
}

/// Declarative adjustment applied to a matching quote, curve, or capacity query.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum QuoteAdjustment {
    /// Applies an extra proportional fee/spread upcharge in basis points (e.g. `15.0` scales
    /// output and curve `r0, r1, r2` by `1 - 15 / 10_000`). Negative values represent rebates.
    ExtraFeeBps(f64),
    /// Multiplies output amount and curve `r0, r1, r2` by a constant factor (`> 0.0`).
    RateMultiplier(f64),
    /// Caps fillable input volume (`max_input_raw`) at this ceiling.
    FixedInputCapRaw(u128),
    /// Adds fixed execution gas overhead for this route/context.
    FixedGasOverhead(u64),
    /// Disables quoting from this pool in matching contexts (returns zero capacity / error).
    Disable,
}

/// Declarative, serializable override rule pairing target matchers with a [`QuoteAdjustment`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct QuoteOverrideRule {
    pub name: String,
    pub pool: PoolMatcher,
    pub context: ContextMatcher,
    pub adjustment: QuoteAdjustment,
}

impl QuoteOverrideRule {
    pub fn new(
        name: impl Into<String>,
        pool: PoolMatcher,
        context: ContextMatcher,
        adjustment: QuoteAdjustment,
    ) -> Self {
        Self {
            name: name.into(),
            pool,
            context,
            adjustment,
        }
    }
}

/// Pluggable dynamic modifier for arbitrary user-defined quote/curve/capacity overrides.
pub trait QuoteModifier: Send + Sync + 'static {
    fn adjust_quote(&self, _meta: &PoolMetadata, _req: &QuoteRequest, _quote: &mut VenueQuote) {}

    fn adjust_curve(
        &self,
        _meta: &PoolMetadata,
        _token_in: [u8; 20],
        _token_out: [u8; 20],
        _ctx: &QuoteContext,
        _curve: &mut PoolCurve,
    ) {
    }

    fn adjust_capacity(
        &self,
        _meta: &PoolMetadata,
        _token_in: [u8; 20],
        _token_out: [u8; 20],
        _ctx: &QuoteContext,
        _cap: &mut PoolCapacity,
    ) {
    }
}

/// Ordered pipeline of declarative rules and custom [`QuoteModifier`]s.
///
/// Fast-paths cleanly in O(1) with zero overhead when no rules or modifiers are registered.
#[derive(Clone, Default)]
pub struct OverridePipeline {
    rules: Vec<QuoteOverrideRule>,
    modifiers: Vec<Arc<dyn QuoteModifier>>,
}

impl OverridePipeline {
    pub fn new() -> Self {
        Self::default()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty() && self.modifiers.is_empty()
    }

    pub fn add_rule(&mut self, rule: QuoteOverrideRule) {
        self.rules.push(rule);
    }

    pub fn clear_rules(&mut self) {
        self.rules.clear();
    }

    pub fn add_modifier(&mut self, modifier: Arc<dyn QuoteModifier>) {
        self.modifiers.push(modifier);
    }

    pub fn rules(&self) -> &[QuoteOverrideRule] {
        &self.rules
    }

    /// Evaluates pre-quote rules (`Disable` and `FixedInputCapRaw`) BEFORE invoking `pool.quote`.
    ///
    /// Returns `Err` if a matching `Disable` rule forbids quoting, or `Ok(Some(cap))` with the
    /// tightest matching `FixedInputCapRaw` ceiling so the pool evaluates nonlinear pricing math
    /// directly at the capped input volume.
    pub fn resolve_pre_quote(
        &self,
        meta: &PoolMetadata,
        req: &QuoteRequest,
    ) -> anyhow::Result<Option<u128>> {
        if self.rules.is_empty() {
            return Ok(None);
        }
        let mut cap: Option<u128> = None;
        for rule in &self.rules {
            if !rule.pool.matches(meta, req.token_in, req.token_out)
                || !rule.context.matches(&req.context)
            {
                continue;
            }
            match rule.adjustment {
                QuoteAdjustment::Disable => {
                    bail!(
                        "pool '{}' disabled by quote override '{}'",
                        meta.label,
                        rule.name
                    );
                }
                QuoteAdjustment::FixedInputCapRaw(limit) => {
                    cap = Some(cap.map_or(limit, |prev| prev.min(limit)));
                }
                _ => {}
            }
        }
        Ok(cap)
    }

    pub fn apply_to_quote(
        &self,
        meta: &PoolMetadata,
        req: &QuoteRequest,
        quote: &mut VenueQuote,
    ) -> anyhow::Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        for rule in &self.rules {
            if !rule.pool.matches(meta, req.token_in, req.token_out)
                || !rule.context.matches(&req.context)
            {
                continue;
            }
            match rule.adjustment {
                QuoteAdjustment::ExtraFeeBps(bps) => {
                    let mult = (1.0 - bps / 10_000.0).max(0.0);
                    scale_quote_output(quote, mult);
                    quote.fee_bps += bps;
                }
                QuoteAdjustment::RateMultiplier(mult) => {
                    let m = mult.max(0.0);
                    scale_quote_output(quote, m);
                }
                QuoteAdjustment::FixedInputCapRaw(cap) => {
                    if quote.consumed_in_raw > cap && quote.consumed_in_raw > 0 {
                        let frac = (cap as f64) / (quote.consumed_in_raw as f64);
                        quote.consumed_in_raw = cap;
                        quote.amount_out_raw = ((quote.amount_out_raw as f64) * frac)
                            .floor()
                            .clamp(0.0, u128::MAX as f64)
                            as u128;
                        quote.partial_fill = quote.consumed_in_raw < quote.amount_in_raw;
                    }
                }
                QuoteAdjustment::FixedGasOverhead(extra_gas) => {
                    quote.gas_estimate = quote.gas_estimate.saturating_add(extra_gas);
                }
                QuoteAdjustment::Disable => {
                    bail!(
                        "pool '{}' disabled by quote override '{}'",
                        meta.label,
                        rule.name
                    );
                }
            }
        }
        for modifier in &self.modifiers {
            modifier.adjust_quote(meta, req, quote);
        }
        Ok(())
    }

    pub fn apply_to_curve(
        &self,
        meta: &PoolMetadata,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        curve: &mut PoolCurve,
    ) -> anyhow::Result<()> {
        if self.is_empty() {
            return Ok(());
        }
        for rule in &self.rules {
            if !rule.pool.matches(meta, token_in, token_out) || !rule.context.matches(ctx) {
                continue;
            }
            match rule.adjustment {
                QuoteAdjustment::ExtraFeeBps(bps) => {
                    let mult = (1.0 - bps / 10_000.0).max(0.0);
                    curve.r0 *= mult;
                    curve.r1 *= mult;
                    curve.r2 *= mult;
                }
                QuoteAdjustment::RateMultiplier(mult) => {
                    let m = mult.max(0.0);
                    curve.r0 *= m;
                    curve.r1 *= m;
                    curve.r2 *= m;
                }
                QuoteAdjustment::FixedInputCapRaw(cap) => {
                    if curve.max_input_raw > cap {
                        curve.max_input_raw = cap;
                        curve.max_input_human = (cap as f64) / pow10_f64(curve.input_decimals);
                    }
                }
                QuoteAdjustment::FixedGasOverhead(extra_gas) => {
                    curve.gas_base = curve.gas_base.saturating_add(extra_gas);
                }
                QuoteAdjustment::Disable => {
                    curve.r0 = 0.0;
                    curve.r1 = 0.0;
                    curve.r2 = 0.0;
                    curve.max_input_raw = 0;
                    curve.max_input_human = 0.0;
                    curve.max_output_raw = 0;
                    return Ok(());
                }
            }
        }
        for modifier in &self.modifiers {
            modifier.adjust_curve(meta, token_in, token_out, ctx, curve);
        }
        Ok(())
    }

    pub fn apply_to_capacity(
        &self,
        meta: &PoolMetadata,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
        cap: &mut PoolCapacity,
    ) {
        if self.is_empty() {
            return;
        }
        let in_scale = meta.token_decimals(token_in).map(pow10_f64).unwrap_or(1.0);
        for rule in &self.rules {
            if !rule.pool.matches(meta, token_in, token_out) || !rule.context.matches(ctx) {
                continue;
            }
            match rule.adjustment {
                QuoteAdjustment::ExtraFeeBps(bps) => {
                    let mult = (1.0 - bps / 10_000.0).max(0.0);
                    cap.spot_rate *= mult;
                }
                QuoteAdjustment::RateMultiplier(mult) => {
                    cap.spot_rate *= mult.max(0.0);
                }
                QuoteAdjustment::FixedInputCapRaw(limit) => {
                    if cap.max_input_raw > limit {
                        cap.max_input_raw = limit;
                        cap.max_input_human = (limit as f64) / in_scale;
                    }
                }
                QuoteAdjustment::FixedGasOverhead(_) => {}
                QuoteAdjustment::Disable => {
                    cap.max_input_raw = 0;
                    cap.max_input_human = 0.0;
                    cap.max_output_raw = 0;
                    cap.max_output_human = 0.0;
                    cap.spot_rate = 0.0;
                    return;
                }
            }
        }
        for modifier in &self.modifiers {
            modifier.adjust_capacity(meta, token_in, token_out, ctx, cap);
        }
    }
}

#[inline]
fn scale_quote_output(quote: &mut VenueQuote, mult: f64) {
    quote.amount_out_raw = ((quote.amount_out_raw as f64) * mult)
        .floor()
        .clamp(0.0, u128::MAX as f64) as u128;
    quote.effective_rate *= mult;
    quote.marginal_rate *= mult;
}
