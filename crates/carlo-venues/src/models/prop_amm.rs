//! `PropAMM` venue model wrapping Carlo's [`DecodedPoolSnapshot`].
//!
//! Mirrors `PropAMM`'s exact onchain quote waterfall (fair prices, spreads, block-age widening,
//! Kelly covariance risk skew, quadratic volume size fees, token wrapper entry/exit curves,
//! optional auction execution defenses, and physical inventory caps), supports O(1) incremental
//! log deltas via `carlo_core::chain_feed::apply_prop_amm_log`, and supports `getPoolData(0, 20)`
//! RPC polling with a pluggable [`PoolStateDecoder`].

use crate::math::{WAD_F64, pow10_f64};
use crate::types::{
    BlockContext, ExecutionRoute, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata,
    QuoteContext, QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind,
    VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::{ChainLog, PoolDeltaOutcome, apply_prop_amm_log};
use carlo_core::snapshot::{DecodedPoolSnapshot, decode_pool_data_return};
use carlo_core::wire::{
    MAX_TOKENS, PAIR_SPREAD_PER_WORD, SLOT_PAIR_SPREAD, encode_get_pool_data_call,
};
use std::any::Any;
use std::sync::Arc;

pub const RPC_TAG_GET_POOL_DATA: u32 = 1;

/// Pluggable ABI decoder turning raw `eth_call` return bytes into a [`DecodedPoolSnapshot`].
///
/// Defaults to [`decode_pool_data_return`] (Wire v9 / Schema v9 `getPoolData(0, 20)`). Custom
/// deployments with a different contract ABI/layout can supply their own decoder without forking
/// `carlo`.
pub type PoolStateDecoder = Arc<dyn Fn(&[u8]) -> Result<DecodedPoolSnapshot> + Send + Sync>;

/// `PropAMM` pool modeled inside [`crate::VenueStore`].
#[derive(Clone)]
pub struct PropAmmVenuePool {
    meta: PoolMetadata,
    address: [u8; 20],
    snap: Arc<DecodedPoolSnapshot>,
    decoder: Option<PoolStateDecoder>,
    /// When `true` (default), applies onchain `DefenseConfig.fastlane_friction_units` automatically
    /// whenever `QuoteContext.route == ExecutionRoute::Auction`.
    apply_auction_defense: bool,
    base_gas: u64,
    ready: bool,
}

impl PropAmmVenuePool {
    /// Creates an uninitialized `PropAmmVenuePool` with explicit known token metadata so pair
    /// indices are registered immediately prior to the first `getPoolData(0, 20)` RPC poll.
    pub fn new(
        address: [u8; 20],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::PropAmm,
            label,
            tokens,
        )
        .with_update_mode(update_mode);
        Self {
            meta,
            address,
            snap: Arc::new(DecodedPoolSnapshot::empty_placeholder(0)),
            decoder: None,
            apply_auction_defense: true,
            base_gas: 120_000,
            ready: false,
        }
    }

    pub fn from_snapshot(
        address: [u8; 20],
        label: impl Into<String>,
        snap: Arc<DecodedPoolSnapshot>,
        update_mode: UpdateMode,
    ) -> Self {
        let tokens: Vec<TokenInfo> = snap
            .tokens
            .iter()
            .map(|t| TokenInfo::new(t.address, t.decimals))
            .collect();
        let ready = !snap.tokens.is_empty();
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::PropAmm,
            label,
            tokens,
        )
        .with_update_mode(update_mode);
        Self {
            meta,
            address,
            snap,
            decoder: None,
            apply_auction_defense: true,
            base_gas: 120_000,
            ready,
        }
    }

    pub fn with_decoder(mut self, decoder: PoolStateDecoder) -> Self {
        self.decoder = Some(decoder);
        self
    }

    pub fn with_apply_auction_defense(mut self, apply: bool) -> Self {
        self.apply_auction_defense = apply;
        self
    }

    #[inline]
    pub fn snapshot(&self) -> &Arc<DecodedPoolSnapshot> {
        &self.snap
    }

    pub fn set_snapshot(&mut self, snap: Arc<DecodedPoolSnapshot>) {
        self.ready = !snap.tokens.is_empty();
        self.meta.tokens = snap
            .tokens
            .iter()
            .map(|t| TokenInfo::new(t.address, t.decimals))
            .collect();
        self.snap = snap;
    }

    fn pair_spread_units(&self, in_idx: usize, out_idx: usize) -> u16 {
        let (a, b) = if in_idx < out_idx {
            (in_idx, out_idx)
        } else {
            (out_idx, in_idx)
        };
        if b >= MAX_TOKENS || a == b {
            return 0;
        }
        let pair_id = a * (2 * MAX_TOKENS - a - 1) / 2 + (b - a - 1);
        let word_idx = usize::from(SLOT_PAIR_SPREAD) + pair_id / PAIR_SPREAD_PER_WORD;
        let bit_off = (pair_id % PAIR_SPREAD_PER_WORD) * 16;
        self.snap
            .page_words
            .get(word_idx)
            .map(|w| w.get_u64(bit_off, 16) as u16)
            .unwrap_or(0)
    }

    fn eval_quote_params(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PropAmmPairParams> {
        let snap = &self.snap;
        if snap.paused || !snap.enabled || !snap.risk_ready || !snap.wrapper_ready {
            bail!("PropAMM '{}' is paused or not ready", self.meta.label);
        }
        let in_idx = snap
            .tokens
            .iter()
            .position(|t| t.address == token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for PropAMM"))?;
        let out_idx = snap
            .tokens
            .iter()
            .position(|t| t.address == token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for PropAMM"))?;
        if in_idx == out_idx {
            bail!("token_in and token_out must differ");
        }
        let tok_in = &snap.tokens[in_idx];
        let tok_out = &snap.tokens[out_idx];
        if !tok_in.enabled || !tok_out.enabled || !tok_in.risk_ready || !tok_out.risk_ready {
            bail!("PropAMM token disabled or not risk-ready");
        }
        if !snap.is_directed_pair_enabled(in_idx, out_idx) {
            bail!("PropAMM directed pair disabled");
        }
        // Check bid bit for token_in (bit 0) and ask bit for token_out (bit 1).
        let in_bid_on = ((snap.sides_mask >> (in_idx * 2)) & 1) != 0;
        let out_ask_on = ((snap.sides_mask >> (out_idx * 2 + 1)) & 1) != 0;
        if !in_bid_on || !out_ask_on {
            bail!("PropAMM side disabled in sides_mask");
        }
        let block_num = if ctx.block_number > 0 {
            ctx.block_number
        } else {
            snap.block_number
        };
        let block_age = block_num.saturating_sub(u64::from(snap.posted_block));
        if snap.max_age > 0 && block_age > u64::from(snap.max_age) {
            bail!("PropAMM quote expired (age {block_age} > max_age {})", snap.max_age);
        }
        let p_in = tok_in
            .price_usd
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| anyhow::anyhow!("PropAMM missing token_in price"))?;
        let p_out = tok_out
            .price_usd
            .filter(|p| p.is_finite() && *p > 0.0)
            .ok_or_else(|| anyhow::anyhow!("PropAMM missing token_out price"))?;

        let in_cat = usize::from(tok_in.category);
        let out_cat = usize::from(tok_out.category);
        let cat_in_spread = snap
            .categories
            .get(in_cat)
            .map(|c| c.category_spread_units)
            .unwrap_or(0);
        let cat_out_spread = snap
            .categories
            .get(out_cat)
            .map(|c| c.category_spread_units)
            .unwrap_or(0);
        let pair_spread = self.pair_spread_units(in_idx, out_idx);
        let age_widen = block_age.saturating_mul(u64::from(snap.widen_per_block_units));
        let total_spread_units = u64::from(tok_in.bid_spread_units)
            + u64::from(tok_out.ask_spread_units)
            + u64::from(cat_in_spread)
            + u64::from(cat_out_spread)
            + u64::from(pair_spread)
            + age_widen;
        let base_spread_frac = (total_spread_units as f64) / 1_000_000.0;
        if base_spread_frac >= 1.0 {
            bail!("PropAMM spread >= 100%");
        }

        // Kelly covariance linear & quadratic terms in USD notional V.
        let lambda = f64::from(snap.lambda_q) / 1e6;
        let (kelly_lin, kelly_quad) = if lambda > 0.0 && in_cat != out_cat {
            let cov = |a: usize, b: usize| -> f64 {
                snap.covariance_ticks
                    .get(a)
                    .and_then(|r| r.get(b))
                    .copied()
                    .map(f64::from)
                    .unwrap_or(0.0)
                    * 1e-9
            };
            let var_rate =
                cov(in_cat, in_cat) + cov(out_cat, out_cat) - 2.0 * cov(in_cat, out_cat);
            let mut grad = 0.0f64;
            for (c, cat) in snap.categories.iter().enumerate() {
                let cov_diff = cov(in_cat, c) - cov(out_cat, c);
                if cov_diff == 0.0 {
                    continue;
                }
                let anchor_p = snap
                    .tokens
                    .get(usize::from(cat.anchor_token_index))
                    .and_then(|t| t.price_usd)
                    .unwrap_or(0.0);
                let mut exp_usd = (cat.external_offset_micro as f64) * anchor_p / 1e6;
                for t in &snap.tokens {
                    if usize::from(t.category) == c
                        && let Some(tp) = t.price_usd
                    {
                        let mut raw = t.physical_balance;
                        if t.address == snap.wmon {
                            raw = raw.saturating_add(snap.native_balance_wei);
                        }
                        exp_usd += (raw as f64) / pow10_f64(t.decimals) * tp;
                    }
                }
                grad += exp_usd * cov_diff;
            }
            // Penalty is floored at 0 (no subsidy below fair value).
            let lin = (2.0 * lambda * grad).max(0.0);
            let quad = (lambda * var_rate).max(0.0);
            (lin, quad)
        } else {
            (0.0, 0.0)
        };

        // Volume quadratic coefficient per $1 notional^2: `volume_rate_units / 1e9`.
        let vol_quad = f64::from(tok_in.volume_rate_units) / 1e9;

        // Wrapper entry cost (linear + quadratic in V) and exit divisor.
        let in_scale = pow10_f64(tok_in.decimals);
        let out_scale = pow10_f64(tok_out.decimals);
        let in_inv_usd = (tok_in.physical_balance as f64 / in_scale) * p_in;
        let out_inv_usd = (tok_out.physical_balance as f64 / out_scale) * p_out;
        let (wrap_lin, wrap_quad) = match tok_in.wrapper_kind {
            1 => (tok_in.wrapper_coeff_wad as f64 / WAD_F64, 0.0),
            2 => {
                let target_usd = snap
                    .categories
                    .get(in_cat)
                    .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
                    .unwrap_or(0.0);
                if target_usd > 0.0 {
                    let slope = (tok_in.wrapper_coeff_wad as f64 / WAD_F64) / target_usd;
                    (slope * in_inv_usd, 0.5 * slope)
                } else {
                    (0.0, 0.0)
                }
            }
            _ => (0.0, 0.0),
        };
        let exit_mult = match tok_out.wrapper_kind {
            1 => 1.0 / (1.0 + (tok_out.wrapper_coeff_wad as f64 / WAD_F64)),
            2 => {
                let target_usd = snap
                    .categories
                    .get(out_cat)
                    .map(|c| c.wrapper_target_micro_usd as f64 / 1e6)
                    .unwrap_or(0.0);
                if target_usd > 0.0 {
                    let slope = (tok_out.wrapper_coeff_wad as f64 / WAD_F64)
                        * (f64::from(tok_out.wrapper_refund_permille) / 1000.0)
                        / target_usd;
                    let denom = 1.0 - slope * out_inv_usd;
                    if denom <= 0.0 {
                        bail!("PropAMM nonpositive wrapper exit value");
                    }
                    1.0 / denom
                } else {
                    1.0
                }
            }
            _ => 1.0,
        };

        // Optional onchain execution defense friction for auction-route swaps.
        let defense_frac = if self.apply_auction_defense
            && ctx.route == ExecutionRoute::Auction
            && snap.defense.enabled
            && snap.defense.fastlane_enabled
        {
            let mut units = u64::from(snap.defense.fastlane_friction_units);
            if snap.defense.same_block_discount_enabled && block_age == 0 {
                if snap.defense.same_block_divisor > 1 {
                    units /= u64::from(snap.defense.same_block_divisor);
                }
                units = units.saturating_sub(u64::from(snap.defense.same_block_subtract_units));
            }
            ((units as f64) / 1_000_000.0).min(0.99)
        } else {
            0.0
        };

        // Fillable capacity bounded by physical output balance and TOKEN_CAP on incoming token.
        let tok_in_cap = snap.token_cap_raw(in_idx);
        let rem_in_cap_raw = tok_in_cap.saturating_sub(tok_in.physical_balance);
        let avail_out_raw = tok_out.physical_balance;
        let lin_cost = base_spread_frac + kelly_lin + wrap_lin;
        let spot_eff_ratio = ((1.0 - lin_cost).max(0.0)) * (1.0 - defense_frac) * exit_mult;
        let spot_rate = (p_in / p_out) * spot_eff_ratio;
        let max_in_from_out_raw = if spot_rate > 0.0 {
            (((avail_out_raw as f64) / out_scale) / spot_rate * in_scale)
                .floor()
                .clamp(0.0, u128::MAX as f64) as u128
        } else {
            0
        };
        let max_input_raw = rem_in_cap_raw.min(max_in_from_out_raw);

        Ok(PropAmmPairParams {
            dec_in: tok_in.decimals,
            dec_out: tok_out.decimals,
            p_in,
            p_out,
            lin_cost,
            quad_cost_per_usd: kelly_quad + vol_quad + wrap_quad,
            exit_mult,
            defense_frac,
            avail_out_raw,
            max_input_raw,
        })
    }
}

struct PropAmmPairParams {
    dec_in: u8,
    dec_out: u8,
    p_in: f64,
    p_out: f64,
    lin_cost: f64,
    quad_cost_per_usd: f64,
    exit_mult: f64,
    defense_frac: f64,
    avail_out_raw: u128,
    max_input_raw: u128,
}

impl VenuePool for PropAmmVenuePool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && !self.snap.paused && self.snap.enabled && !self.snap.tokens.is_empty()
    }

    fn last_updated_block(&self) -> u64 {
        self.snap.block_number
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let p = self.eval_quote_params(req.token_in, req.token_out, &req.context)?;
        let in_scale = pow10_f64(p.dec_in);
        let out_scale = pow10_f64(p.dec_out);
        let consumed = req.amount_in_raw.min(p.max_input_raw);
        let x_h = (consumed as f64) / in_scale;
        let v_usd = x_h * p.p_in;
        let budget_usd = (v_usd * (1.0 - p.lin_cost) - v_usd * v_usd * p.quad_cost_per_usd).max(0.0);
        let out_usd = budget_usd * p.exit_mult * (1.0 - p.defense_frac);
        let out_h = out_usd / p.p_out;
        let amount_out_raw = (out_h * out_scale)
            .floor()
            .clamp(0.0, p.avail_out_raw as f64) as u128;

        // Instantaneous marginal rate dy/dx at x_h:
        //   y(x) = (p_in / p_out) * exit_mult * (1 - defense) * (x*(1 - lin_cost) - quad*p_in*x^2)
        //   y'(x) = (p_in / p_out) * exit_mult * (1 - defense) * ((1 - lin_cost) - 2*quad*p_in*x)
        let scale_mult = (p.p_in / p.p_out) * p.exit_mult * (1.0 - p.defense_frac);
        let marginal = (scale_mult * ((1.0 - p.lin_cost) - 2.0 * p.quad_cost_per_usd * v_usd))
            .max(0.0);
        let fee_bps = (p.lin_cost + p.defense_frac + p.quad_cost_per_usd * v_usd) * 10_000.0;

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed,
            amount_out_raw,
            effective_rate: if x_h > 0.0 {
                ((amount_out_raw as f64) / out_scale) / x_h
            } else {
                0.0
            },
            marginal_rate: marginal,
            fee_bps,
            gas_estimate: self.base_gas,
            steps_crossed: 0,
            partial_fill: consumed < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let p = self.eval_quote_params(token_in, token_out, ctx)?;
        let in_scale = pow10_f64(p.dec_in);
        let scale_mult = (p.p_in / p.p_out) * p.exit_mult * (1.0 - p.defense_frac);
        // Exact analytical derivatives of y(x) = scale_mult * ((1 - lin_cost)*x - quad*p_in*x^2):
        //   m(x)   = y'(x)  = scale_mult * ((1 - lin_cost) - 2*quad*p_in*x)
        //   r0     = m(0)   = scale_mult * (1 - lin_cost)
        //   r1     = m'(0)  = -2 * scale_mult * quad * p_in
        //   r2     = m''(0) = 0
        let r0 = (scale_mult * (1.0 - p.lin_cost)).max(0.0);
        let r1 = -2.0 * scale_mult * p.quad_cost_per_usd * p.p_in;
        Ok(PoolCurve {
            r0,
            r1,
            r2: 0.0,
            max_input_raw: p.max_input_raw,
            max_input_human: (p.max_input_raw as f64) / in_scale,
            max_output_raw: p.avail_out_raw,
            input_decimals: p.dec_in,
            output_decimals: p.dec_out,
            gas_base: self.base_gas,
            gas_per_step: 0,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let p = self.eval_quote_params(token_in, token_out, ctx)?;
        let in_scale = pow10_f64(p.dec_in);
        let out_scale = pow10_f64(p.dec_out);
        let scale_mult = (p.p_in / p.p_out) * p.exit_mult * (1.0 - p.defense_frac);
        let r0 = (scale_mult * (1.0 - p.lin_cost)).max(0.0);
        let max_in_h = (p.max_input_raw as f64) / in_scale;
        let max_out_h = (p.avail_out_raw as f64) / out_scale;
        Ok(PoolCapacity {
            max_input_raw: p.max_input_raw,
            max_input_human: max_in_h,
            max_output_raw: p.avail_out_raw,
            max_output_human: max_out_h,
            virtual_reserve_in: max_in_h,
            virtual_reserve_out: max_out_h,
            spot_rate: r0,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.address {
            return VenueDeltaOutcome::Ignored;
        }
        let snap_mut = Arc::make_mut(&mut self.snap);
        match apply_prop_amm_log(snap_mut, self.address, log) {
            PoolDeltaOutcome::Ignored => VenueDeltaOutcome::Ignored,
            PoolDeltaOutcome::Applied => {
                snap_mut.block_number = block.block_number;
                VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::PriceUpdate),
                }
            }
            PoolDeltaOutcome::NeedsResnapshot(reason) => VenueDeltaOutcome::NeedsRpcRefresh(reason),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        vec![RpcCallSpec {
            tag: RPC_TAG_GET_POOL_DATA,
            to: self.address,
            calldata: encode_get_pool_data_call(0, MAX_TOKENS as u8),
        }]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_GET_POOL_DATA)
        else {
            return Ok(false);
        };
        let mut decoded = match &self.decoder {
            Some(dec) => dec(data)?,
            None => decode_pool_data_return(data)?,
        };
        if block.block_number > 0 {
            decoded.block_number = block.block_number;
        }
        self.set_snapshot(Arc::new(decoded));
        Ok(true)
    }
}
