//! WOOFi `WooPPV2` Synthetic Proactive Market Making (sPMM) multi-token pool model.
//!
//! Models WOOFi's exact quadratic sPMM pricing curve across `quote_token` and arbitrary listed
//! base tokens (supporting `base -> quote`, `quote -> base`, and `baseA -> baseB` via virtual
//! quote routing):
//! - Exact sPMM math: `out = (in * p) * (1 - k * notional - s) * (1 - fee)` with `max_gamma`,
//!   `max_notional_swap`, and strict output-reserve caps (`out <= reserve[token_out]`).
//! - Exact closed-form analytical `(r0, r1, r2)` derivatives (quadratic for direct pairs,
//!   cubic-composed for `baseA -> baseB`).
//! - Incremental `WooSwap` log reserve deltas (accounting for quote-denominated `swapFee` and
//!   requesting RPC refresh when `coeff > 0` mutates oracle state) and `tokenInfos(address)` /
//!   `state(address)` RPC polling.

use crate::math::{
    U256, WAD_F64, encode_address_word, event_topic, fn_selector, pow10_f64, read_abi_u256,
};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_WOOFI_TOKEN_INFO_BASE: u32 = 100;
pub const RPC_TAG_WOOFI_ORACLE_STATE_BASE: u32 = 200;

const FEE_DENOM_1E5: f64 = 100_000.0;
const ORACLE_PRICE_SCALE: f64 = 1e8;

pub static TOPIC_WOO_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("WooSwap(address,address,uint256,uint256,address,address,address,uint256,uint256)")
});
pub static SEL_WOOFI_TOKEN_INFOS: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("tokenInfos(address)"));
/// `IWooracleV2.state(address)` — the exact bound-checked oracle view used by `WooPPV2` swaps.
pub static SEL_WOOFI_ORACLE_STATE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("state(address)"));
pub static SEL_WOOFI_WO_STATE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("woState(address)"));

/// Per-token reserve, fee, risk limit, and WOOOracleV2 state inside a [`WoofiPool`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WoofiTokenState {
    pub token: TokenInfo,
    /// Available token reserve in raw atoms (`tokenInfos(token).reserve`).
    pub reserve: u128,
    /// Swap fee rate in `1e5` units (e.g. `25` = 2.5 bps).
    pub fee_rate_1e5: u32,
    /// Maximum price-impact gamma (`1e18` WAD, e.g. `0.1e18` = 10%).
    pub max_gamma_wad: u128,
    /// Maximum single-swap quote notional in raw `quote_token` atoms.
    pub max_notional_swap_raw: u128,
    /// Oracle price in `1e8` quote-human per base-human units (ignored for `quote_token`).
    pub oracle_price_1e8: u128,
    /// Oracle half-spread in `1e18` WAD (e.g. `5e14` = 5 bps).
    pub spread_wad: u64,
    /// Oracle slippage coefficient `k` in `1e18` WAD (per 1 human quote notional).
    pub coeff_wad: u64,
    /// Whether this token is currently active/tradable.
    pub feasible: bool,
}

impl WoofiTokenState {
    pub fn quote_token(token: TokenInfo, reserve: u128) -> Self {
        Self {
            token,
            reserve,
            fee_rate_1e5: 0,
            max_gamma_wad: 1_000_000_000_000_000_000,
            max_notional_swap_raw: u128::MAX,
            oracle_price_1e8: 100_000_000,
            spread_wad: 0,
            coeff_wad: 0,
            feasible: true,
        }
    }
}

/// Deterministic multi-token WOOFi `WooPPV2` sPMM pool model.
#[derive(Clone, Debug)]
pub struct WoofiPool {
    meta: PoolMetadata,
    /// Index `0` is always the pool's `quote_token`.
    tokens: Vec<WoofiTokenState>,
    /// Optional `WOOOracleV2` address for polling `woState(address)`.
    oracle: Option<[u8; 20]>,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl WoofiPool {
    pub fn new(
        pool_address: [u8; 20],
        label: impl Into<String>,
        quote_token: TokenInfo,
        base_tokens: Vec<TokenInfo>,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if base_tokens.is_empty() {
            bail!("WoofiPool requires at least one base token");
        }
        let mut all_meta = Vec::with_capacity(1 + base_tokens.len());
        let mut states = Vec::with_capacity(1 + base_tokens.len());
        all_meta.push(quote_token);
        states.push(WoofiTokenState::quote_token(quote_token, 0));
        for bt in base_tokens {
            if bt.address == quote_token.address {
                bail!("base token cannot equal quote token in WoofiPool");
            }
            all_meta.push(bt);
            states.push(WoofiTokenState {
                token: bt,
                reserve: 0,
                fee_rate_1e5: 25,
                max_gamma_wad: 100_000_000_000_000_000, // 10%
                max_notional_swap_raw: u128::MAX,
                oracle_price_1e8: 0,
                spread_wad: 0,
                coeff_wad: 0,
                feasible: false,
            });
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(pool_address),
            VenueKind::Woofi,
            label,
            all_meta,
        )
        .with_subscribed_topics(vec![*TOPIC_WOO_SWAP])
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            tokens: states,
            oracle: None,
            base_gas: 235_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_oracle(mut self, oracle: [u8; 20]) -> Self {
        self.oracle = Some(oracle);
        self
    }

    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    /// Updates state for a specific token (quote or base).
    pub fn set_token_state(&mut self, state: WoofiTokenState, block_number: u64) -> Result<()> {
        let idx = self
            .tokens
            .iter()
            .position(|t| t.token.address == state.token.address)
            .ok_or_else(|| anyhow::anyhow!("unknown token for WoofiPool"))?;
        self.tokens[idx] = state;
        self.refresh_ready();
        self.last_block = block_number;
        Ok(())
    }

    #[inline]
    pub fn token_states(&self) -> &[WoofiTokenState] {
        &self.tokens
    }

    fn refresh_ready(&mut self) {
        let quote_ok = self.tokens[0].reserve > 0;
        let any_base = self.tokens[1..]
            .iter()
            .any(|t| t.feasible && t.oracle_price_1e8 > 0);
        self.ready = quote_ok || any_base;
    }

    fn resolve_indices(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(usize, usize)> {
        let i = self
            .tokens
            .iter()
            .position(|t| t.token.address == token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for WoofiPool"))?;
        let j = self
            .tokens
            .iter()
            .position(|t| t.token.address == token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for WoofiPool"))?;
        if i == j {
            bail!("token_in and token_out must differ");
        }
        Ok((i, j))
    }

    #[inline]
    fn quote_scale(&self) -> f64 {
        pow10_f64(self.tokens[0].token.decimals)
    }

    /// Evaluates `base -> quote` pre-fee gross output and checks `max_gamma` / `max_notional`.
    fn sell_base_leg(
        &self,
        base_idx: usize,
        base_h: f64,
        spread_override: Option<f64>,
    ) -> Result<(f64, f64, f64, f64)> {
        let st = &self.tokens[base_idx];
        if !st.feasible || st.oracle_price_1e8 == 0 {
            bail!("WOOFi base token is not feasible");
        }
        let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
        let s = spread_override.unwrap_or_else(|| (st.spread_wad as f64) / WAD_F64);
        let k = (st.coeff_wad as f64) / WAD_F64;
        let max_g = (st.max_gamma_wad as f64) / WAD_F64;
        let max_notional_h = (st.max_notional_swap_raw as f64) / self.quote_scale();

        let notional = base_h * p;
        let gamma_impact = k * notional;
        if notional > max_notional_h || gamma_impact > max_g || gamma_impact + s >= 1.0 {
            bail!("WOOFi sell_base exceeds gamma/notional limits");
        }
        // gross_quote(x) = p*(1 - s)*x - k*p^2*x^2
        let gross_q = notional * (1.0 - gamma_impact - s);
        let d1 = p * (1.0 - s) - 2.0 * k * p * p * base_h;
        let r0 = p * (1.0 - s);
        let r1 = -2.0 * k * p * p;
        Ok((gross_q.max(0.0), d1.max(0.0), r0, r1))
    }

    /// Evaluates `quote -> base` output for net quote amount `quote_h` (after swap fee).
    fn buy_base_leg(
        &self,
        base_idx: usize,
        quote_h: f64,
        spread_override: Option<f64>,
    ) -> Result<(f64, f64, f64, f64)> {
        let st = &self.tokens[base_idx];
        if !st.feasible || st.oracle_price_1e8 == 0 {
            bail!("WOOFi base token is not feasible");
        }
        let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
        let s = spread_override.unwrap_or_else(|| (st.spread_wad as f64) / WAD_F64);
        let k = (st.coeff_wad as f64) / WAD_F64;
        let max_g = (st.max_gamma_wad as f64) / WAD_F64;
        let max_notional_h = (st.max_notional_swap_raw as f64) / self.quote_scale();

        let gamma_impact = k * quote_h;
        if quote_h > max_notional_h || gamma_impact > max_g || gamma_impact + s >= 1.0 {
            bail!("WOOFi buy_base exceeds gamma/notional limits");
        }
        // base_out(q) = ((1 - s)/p)*q - (k/p)*q^2
        let base_out = (quote_h / p) * (1.0 - gamma_impact - s);
        let d1 = (1.0 - s - 2.0 * k * quote_h) / p;
        let r0 = (1.0 - s) / p;
        let r1 = -2.0 * k / p;
        Ok((base_out.max(0.0), d1.max(0.0), r0, r1))
    }

    #[inline]
    fn cross_base_leg_spread(&self, a: usize, b: usize) -> f64 {
        // WooPPV2._swapBaseToBase applies half the larger spread (`max(s1, s2) / 2`) on each leg.
        0.5 * ((self.tokens[a].spread_wad.max(self.tokens[b].spread_wad) as f64) / WAD_F64)
    }

    fn effective_fee_frac(&self, i: usize, j: usize) -> f64 {
        let rate = match (i, j) {
            (0, b) | (b, 0) => self.tokens[b].fee_rate_1e5,
            (a, b) => self.tokens[a].fee_rate_1e5.max(self.tokens[b].fee_rate_1e5),
        };
        (rate as f64) / FEE_DENOM_1E5
    }
}

impl VenuePool for WoofiPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        for (i, ts) in blank.tokens.iter_mut().enumerate() {
            ts.reserve = 0;
            ts.oracle_price_1e8 = 0;
            ts.spread_wad = 0;
            ts.coeff_wad = 0;
            ts.feasible = i == 0;
        }
        blank.ready = false;
        blank.last_block = 0;
        Some(Box::new(blank))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        self.oracle.is_some()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("WoofiPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (i, j) = self.resolve_indices(req.token_in, req.token_out)?;
        let in_scale = pow10_f64(self.tokens[i].token.decimals);
        let out_scale = pow10_f64(self.tokens[j].token.decimals);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let fee_frac = self.effective_fee_frac(i, j);
        let fee_mult = 1.0 - fee_frac;

        let (out_h, post_marginal) = match (i, j) {
            (b, 0) => {
                let (gross_q, d1, _, _) = self.sell_base_leg(b, x_h, None)?;
                (gross_q * fee_mult, d1 * fee_mult)
            }
            (0, b) => {
                let net_q = x_h * fee_mult;
                let (out_b, d1, _, _) = self.buy_base_leg(b, net_q, None)?;
                (out_b, d1 * fee_mult)
            }
            (a, b) => {
                let leg_spread = self.cross_base_leg_spread(a, b);
                let (gross_q, d1_a, _, _) = self.sell_base_leg(a, x_h, Some(leg_spread))?;
                let net_q = gross_q * fee_mult;
                let (out_b, d1_b, _, _) = self.buy_base_leg(b, net_q, Some(leg_spread))?;
                (out_b, d1_b * d1_a * fee_mult)
            }
        };

        let out_raw = (out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        if out_raw == 0 {
            bail!("WoofiPool swap returned zero output");
        }
        if out_raw > self.tokens[j].reserve {
            bail!(
                "WoofiPool output ({out_raw}) exceeds pool reserve ({})",
                self.tokens[j].reserve
            );
        }

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: ((out_raw as f64) / out_scale) / x_h,
            marginal_rate: post_marginal,
            fee_bps: fee_frac * 10_000.0,
            gas_estimate: self.base_gas,
            steps_crossed: 0,
            partial_fill: false,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!("WoofiPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let cap = self.capacity(token_in, token_out, ctx)?;
        let fee_mult = 1.0 - self.effective_fee_frac(i, j);

        let (r0, r1, r2) = match (i, j) {
            (b, 0) => {
                let st = &self.tokens[b];
                if !st.feasible || st.oracle_price_1e8 == 0 {
                    (0.0, 0.0, 0.0)
                } else {
                    let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let s = (st.spread_wad as f64) / WAD_F64;
                    let k = (st.coeff_wad as f64) / WAD_F64;
                    (fee_mult * p * (1.0 - s).max(0.0), -2.0 * fee_mult * k * p * p, 0.0)
                }
            }
            (0, b) => {
                let st = &self.tokens[b];
                if !st.feasible || st.oracle_price_1e8 == 0 {
                    (0.0, 0.0, 0.0)
                } else {
                    let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let s = (st.spread_wad as f64) / WAD_F64;
                    let k = (st.coeff_wad as f64) / WAD_F64;
                    (
                        fee_mult * (1.0 - s).max(0.0) / p,
                        -2.0 * fee_mult * fee_mult * k / p,
                        0.0,
                    )
                }
            }
            (a, b) => {
                let sa = &self.tokens[a];
                let sb = &self.tokens[b];
                if !sa.feasible || !sb.feasible || sa.oracle_price_1e8 == 0 || sb.oracle_price_1e8 == 0
                {
                    (0.0, 0.0, 0.0)
                } else {
                    // Compose q(x) = a1*x + a2*x^2 with out(q) = b1*q + b2*q^2:
                    // out(x) = (b1*a1)*x + (b1*a2 + b2*a1^2)*x^2 + (2*b2*a1*a2)*x^3 + O(x^4)
                    // => r0 = b1*a1, r1 = 2*(b1*a2 + b2*a1^2), r2 = 6*(2*b2*a1*a2)
                    let pa = (sa.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let ka = (sa.coeff_wad as f64) / WAD_F64;
                    let pb = (sb.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let kb = (sb.coeff_wad as f64) / WAD_F64;
                    let leg_spread = self.cross_base_leg_spread(a, b);
                    let a1 = fee_mult * pa * (1.0 - leg_spread).max(0.0);
                    let a2 = -fee_mult * ka * pa * pa;
                    let b1 = (1.0 - leg_spread).max(0.0) / pb;
                    let b2 = -kb / pb;
                    let r0 = b1 * a1;
                    let r1 = 2.0 * (b1 * a2 + b2 * a1 * a1);
                    let r2 = 12.0 * b2 * a1 * a2;
                    (r0.max(0.0), r1, r2)
                }
            }
        };

        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: cap.max_input_raw,
            max_input_human: cap.max_input_human,
            max_output_raw: cap.max_output_raw,
            input_decimals: self.tokens[i].token.decimals,
            output_decimals: self.tokens[j].token.decimals,
            gas_base: self.base_gas,
            gas_per_step: 0,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        if !self.is_ready() {
            bail!("WoofiPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let in_scale = pow10_f64(self.tokens[i].token.decimals);
        let out_scale = pow10_f64(self.tokens[j].token.decimals);
        let max_out_raw = self.tokens[j].reserve;
        let max_out_h = (max_out_raw as f64) / out_scale;
        let fee_mult = 1.0 - self.effective_fee_frac(i, j);

        let cap_leg_notional = |idx: usize, spread_override: Option<f64>| -> f64 {
            let st = &self.tokens[idx];
            if !st.feasible || st.oracle_price_1e8 == 0 {
                return 0.0;
            }
            let k = (st.coeff_wad as f64) / WAD_F64;
            let s = spread_override.unwrap_or_else(|| (st.spread_wad as f64) / WAD_F64);
            let max_g = ((st.max_gamma_wad as f64) / WAD_F64).min((1.0 - s).max(0.0) * 0.5);
            let by_gamma = if k > 0.0 { max_g / k } else { f64::MAX };
            let by_notional = (st.max_notional_swap_raw as f64) / self.quote_scale();
            by_gamma.min(by_notional)
        };

        let (spot_rate, limit_in_h) = match (i, j) {
            (b, 0) => {
                let st = &self.tokens[b];
                if !st.feasible || st.oracle_price_1e8 == 0 {
                    (0.0, 0.0)
                } else {
                    let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let s = (st.spread_wad as f64) / WAD_F64;
                    let r0 = fee_mult * p * (1.0 - s).max(0.0);
                    let max_n = cap_leg_notional(b, None);
                    let by_reserve = if r0 > 0.0 { max_out_h / r0 } else { 0.0 };
                    (r0, (max_n / p).min(by_reserve))
                }
            }
            (0, b) => {
                let st = &self.tokens[b];
                if !st.feasible || st.oracle_price_1e8 == 0 {
                    (0.0, 0.0)
                } else {
                    let p = (st.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let s = (st.spread_wad as f64) / WAD_F64;
                    let r0 = fee_mult * (1.0 - s).max(0.0) / p;
                    let max_n = if fee_mult > 0.0 {
                        cap_leg_notional(b, None) / fee_mult
                    } else {
                        0.0
                    };
                    let by_reserve = if r0 > 0.0 { max_out_h / r0 } else { 0.0 };
                    (r0, max_n.min(by_reserve))
                }
            }
            (a, b) => {
                let sa = &self.tokens[a];
                let sb = &self.tokens[b];
                if !sa.feasible || !sb.feasible || sa.oracle_price_1e8 == 0 || sb.oracle_price_1e8 == 0
                {
                    (0.0, 0.0)
                } else {
                    let pa = (sa.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let pb = (sb.oracle_price_1e8 as f64) / ORACLE_PRICE_SCALE;
                    let leg_spread = self.cross_base_leg_spread(a, b);
                    let mult = (1.0 - leg_spread).max(0.0);
                    let r0 = fee_mult * (pa / pb) * mult * mult;
                    let max_n = cap_leg_notional(a, Some(leg_spread)).min(if fee_mult > 0.0 {
                        cap_leg_notional(b, Some(leg_spread)) / fee_mult
                    } else {
                        0.0
                    });
                    let by_reserve = if r0 > 0.0 { max_out_h / r0 } else { 0.0 };
                    (r0, (max_n / pa).min(by_reserve))
                }
            }
        };

        let max_in_h = limit_in_h.max(0.0);
        let max_in_raw = (max_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            max_output_human: max_out_h,
            virtual_reserve_in: max_in_h,
            virtual_reserve_out: max_out_h,
            spot_rate,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if topic0 != *TOPIC_WOO_SWAP {
            return VenueDeltaOutcome::Ignored;
        }
        // WooSwap(address indexed fromToken, address indexed toToken, uint256 fromAmount,
        //         uint256 toAmount, address from, address indexed to, address rebateTo,
        //         uint256 swapVol, uint256 swapFee)
        let (Some(ft_t), Some(tt_t)) = (log.topics.get(1), log.topics.get(2)) else {
            return VenueDeltaOutcome::NeedsRpcRefresh("malformed WooSwap topics");
        };
        let mut ft = [0u8; 20];
        let mut tt = [0u8; 20];
        ft.copy_from_slice(&ft_t[12..32]);
        tt.copy_from_slice(&tt_t[12..32]);
        let (Some(from_amt), Some(to_amt), Some(swap_fee)) = (
            read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
            read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            read_abi_u256(&log.data, 160).and_then(U256::to_u128_checked),
        ) else {
            return VenueDeltaOutcome::NeedsRpcRefresh("malformed WooSwap data");
        };
        let from_idx = self.tokens.iter().position(|t| t.token.address == ft);
        let to_idx = self.tokens.iter().position(|t| t.token.address == tt);
        if from_idx.is_none() && to_idx.is_none() {
            return VenueDeltaOutcome::Ignored;
        }
        // In WooPPV2, `swapFee` is always denominated in `quoteToken` and routed to `unclaimedFee`,
        // so quote reserve changes by `fromAmount - swapFee` (sell quote), `-(toAmount + swapFee)`
        // (sell base), or `-swapFee` (base-to-base).
        if let Some(i) = from_idx {
            if i == 0 {
                self.tokens[0].reserve = self.tokens[0]
                    .reserve
                    .saturating_add(from_amt)
                    .saturating_sub(swap_fee);
            } else {
                self.tokens[i].reserve = self.tokens[i].reserve.saturating_add(from_amt);
            }
        }
        if let Some(j) = to_idx {
            self.tokens[j].reserve = self.tokens[j].reserve.saturating_sub(to_amt);
        }
        if from_idx != Some(0) && swap_fee > 0 {
            self.tokens[0].reserve = self.tokens[0].reserve.saturating_sub(swap_fee);
        }
        // WooPPV2 calls `wooracle.postPrice(baseToken, newPrice)` on every swap; when `coeff > 0`
        // that mutates oracle pricing/feasibility bounds onchain, so invalidate affected bases and
        // request an RPC refresh rather than quoting stale oracle state.
        let mut oracle_mutated = false;
        for idx in [from_idx, to_idx].into_iter().flatten() {
            if idx > 0 && self.tokens[idx].coeff_wad > 0 {
                self.tokens[idx].feasible = false;
                oracle_mutated = true;
            }
        }
        self.refresh_ready();
        self.last_block = block.block_number;
        if oracle_mutated {
            return VenueDeltaOutcome::NeedsRpcRefresh("WooSwap mutated oracle price state");
        }
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let pool = self.meta.key.primary_address();
        let mut specs = Vec::with_capacity(self.tokens.len() * 2);
        for (i, st) in self.tokens.iter().enumerate() {
            let mut cd = Vec::with_capacity(36);
            cd.extend_from_slice(&*SEL_WOOFI_TOKEN_INFOS);
            cd.extend_from_slice(&encode_address_word(st.token.address));
            specs.push(RpcCallSpec {
                tag: RPC_TAG_WOOFI_TOKEN_INFO_BASE + i as u32,
                to: pool,
                calldata: cd,
            });
            if i > 0
                && let Some(oracle) = self.oracle
            {
                let mut ocd = Vec::with_capacity(36);
                ocd.extend_from_slice(&*SEL_WOOFI_ORACLE_STATE);
                ocd.extend_from_slice(&encode_address_word(st.token.address));
                specs.push(RpcCallSpec {
                    tag: RPC_TAG_WOOFI_ORACLE_STATE_BASE + i as u32,
                    to: oracle,
                    calldata: ocd,
                });
            }
        }
        specs
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut changed = false;
        for (i, st) in self.tokens.iter_mut().enumerate() {
            let info_tag = RPC_TAG_WOOFI_TOKEN_INFO_BASE + i as u32;
            if let Some((_, data)) = responses.iter().find(|(t, _)| *t == info_tag) {
                // tokenInfos(address) -> (uint192 reserve, uint16 feeRate, uint256 maxGamma,
                //                         uint256 maxNotionalSwap, uint256 capBal)
                if data.len() < 128 {
                    bail!("invalid WOOFi tokenInfos[{i}] response length");
                }
                let reserve = read_abi_u256(data, 0)
                    .map(U256::to_u128_saturating)
                    .ok_or_else(|| anyhow::anyhow!("invalid WOOFi reserve[{i}]"))?;
                let fee = read_abi_u256(data, 32)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid WOOFi feeRate[{i}]"))?
                    as u32;
                let max_gamma = read_abi_u256(data, 64)
                    .map(U256::to_u128_saturating)
                    .ok_or_else(|| anyhow::anyhow!("invalid WOOFi maxGamma[{i}]"))?;
                let max_notional = read_abi_u256(data, 96)
                    .map(U256::to_u128_saturating)
                    .ok_or_else(|| anyhow::anyhow!("invalid WOOFi maxNotionalSwap[{i}]"))?;
                if st.reserve != reserve
                    || st.fee_rate_1e5 != fee
                    || st.max_gamma_wad != max_gamma
                    || st.max_notional_swap_raw != max_notional
                {
                    st.reserve = reserve;
                    st.fee_rate_1e5 = fee;
                    st.max_gamma_wad = max_gamma;
                    st.max_notional_swap_raw = max_notional;
                    changed = true;
                }
            }
            if i > 0 {
                let oracle_tag = RPC_TAG_WOOFI_ORACLE_STATE_BASE + i as u32;
                if let Some((_, data)) = responses.iter().find(|(t, _)| *t == oracle_tag) {
                    // woState(address) -> (uint128 price, uint64 spread, uint64 coeff, bool woFeasible)
                    if data.len() < 128 {
                        bail!("invalid WOOOracle woState[{i}] response length");
                    }
                    let price = read_abi_u256(data, 0)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid WOOOracle price[{i}]"))?;
                    let spread = read_abi_u256(data, 32)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid WOOOracle spread[{i}]"))?
                        as u64;
                    let coeff = read_abi_u256(data, 64)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid WOOOracle coeff[{i}]"))?
                        as u64;
                    let feasible = read_abi_u256(data, 96)
                        .map(|v| !v.is_zero())
                        .ok_or_else(|| anyhow::anyhow!("invalid WOOOracle feasible[{i}]"))?;
                    if st.oracle_price_1e8 != price
                        || st.spread_wad != spread
                        || st.coeff_wad != coeff
                        || st.feasible != feasible
                    {
                        st.oracle_price_1e8 = price;
                        st.spread_wad = spread;
                        st.coeff_wad = coeff;
                        st.feasible = feasible;
                        changed = true;
                    }
                }
            }
        }
        let was_ready = self.ready;
        self.refresh_ready();
        if changed || self.ready != was_ready {
            self.last_block = block.block_number;
            return Ok(true);
        }
        Ok(false)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready() {
            return false;
        }
        let has_quote = responses
            .iter()
            .any(|(t, _)| *t == RPC_TAG_WOOFI_TOKEN_INFO_BASE);
        if !has_quote {
            return false;
        }
        (1..self.tokens.len()).all(|i| {
            let info_ok = responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_WOOFI_TOKEN_INFO_BASE + i as u32);
            let oracle_ok = responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_WOOFI_ORACLE_STATE_BASE + i as u32);
            info_ok && oracle_ok
        })
    }
}
