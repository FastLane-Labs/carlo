//! Curve V2 CryptoSwap (`TwoCrypto-NG` / `TriCrypto-NG`) volatile-asset AMM pool model.
//!
//! Solves Curve's volatile invariant:
//! `K * (S / D - 1) + (K0 - 1) / n^n = 0`, where
//! `K0 = n^n * prod(x_i) / D^n` and `K = A_eff * K0 * gamma^2 / (gamma + 1 - K0)^2`,
//! with per-coin `price_scale` normalization, exact Curve V2 dynamic swap fee interpolation
//! (`mid_fee` .. `out_fee` via `fee_gamma`), incremental `TokenExchange(uint256)` log deltas,
//! and `balances` / `price_scale` / `A` / `gamma` RPC polling.

use crate::math::{U256, WAD_F64, event_topic, fn_selector, pow10_f64, read_abi_u256};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote, numerical_curve_from_quote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_CRYPTO_A: u32 = 1;
pub const RPC_TAG_CRYPTO_GAMMA: u32 = 2;
pub const RPC_TAG_CRYPTO_MID_FEE: u32 = 3;
pub const RPC_TAG_CRYPTO_OUT_FEE: u32 = 4;
pub const RPC_TAG_CRYPTO_FEE_GAMMA: u32 = 5;
pub const RPC_TAG_CRYPTO_BALANCE_BASE: u32 = 100;
pub const RPC_TAG_CRYPTO_PRICE_SCALE_BASE: u32 = 200;

const FEE_DENOM_1E10: f64 = 1e10;
const A_MULTIPLIER: f64 = 10_000.0;

/// Legacy Curve V2 CryptoSwap `TokenExchange` signature (4 non-indexed uint256 args).
pub static TOPIC_CRYPTO_TOKEN_EXCHANGE: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("TokenExchange(address,uint256,uint256,uint256,uint256)")
});
/// Curve TwoCrypto-NG & TriCrypto-NG `TokenExchange` signature (6 non-indexed uint256 args,
/// including `fee` and `packed_price_scale`).
pub static TOPIC_CRYPTO_TOKEN_EXCHANGE_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("TokenExchange(address,uint256,uint256,uint256,uint256,uint256,uint256)")
});
pub static TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityOne(address,uint256,uint256,uint256)")
});
pub static TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityOne(address,uint256,uint256,uint256,uint256)")
});
pub static TOPIC_CRYPTO_CLAIM_ADMIN_FEES: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("ClaimAdminFees(address,uint256)"));
pub static TOPIC_CRYPTO_RAMP_AGAMMA: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RampAgamma(uint256,uint256,uint256,uint256,uint256,uint256)")
});
pub static TOPIC_CRYPTO_STOP_RAMP_A: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("StopRampA(uint256,uint256,uint256)"));

fn cryptoswap_subscribed_topics(n: usize) -> Vec<[u8; 32]> {
    vec![
        *TOPIC_CRYPTO_TOKEN_EXCHANGE_NG,
        *TOPIC_CRYPTO_TOKEN_EXCHANGE,
        event_topic(&format!("AddLiquidity(address,uint256[{n}],uint256,uint256)")),
        event_topic(&format!(
            "AddLiquidity(address,uint256[{n}],uint256,uint256,uint256)"
        )),
        event_topic(&format!("RemoveLiquidity(address,uint256[{n}],uint256)")),
        event_topic(&format!(
            "RemoveLiquidity(address,uint256[{n}],uint256,uint256)"
        )),
        *TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE,
        *TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE_NG,
        *TOPIC_CRYPTO_CLAIM_ADMIN_FEES,
        *TOPIC_CRYPTO_RAMP_AGAMMA,
        *TOPIC_CRYPTO_STOP_RAMP_A,
    ]
}
pub static SEL_CRYPTO_A: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("A()"));
pub static SEL_CRYPTO_GAMMA: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("gamma()"));
pub static SEL_CRYPTO_MID_FEE: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("mid_fee()"));
pub static SEL_CRYPTO_OUT_FEE: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("out_fee()"));
pub static SEL_CRYPTO_FEE_GAMMA: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("fee_gamma()"));
pub static SEL_CRYPTO_BALANCES: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("balances(uint256)"));
pub static SEL_CRYPTO_PRICE_SCALE_2: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("price_scale()"));
pub static SEL_CRYPTO_PRICE_SCALE_N: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("price_scale(uint256)"));

/// Deterministic Curve TwoCrypto-NG (`n = 2`) and TriCrypto-NG (`n = 3`) pool model.
#[derive(Clone, Debug)]
pub struct CryptoSwapPool {
    meta: PoolMetadata,
    tokens: Vec<TokenInfo>,
    balances: Vec<u128>,
    /// Internal `price_scale` per coin `k >= 1` relative to coin `0` (in `1e18` WAD; coin 0 is `1e18`).
    price_scales_wad: Vec<u128>,
    /// Onchain `A()` parameter (`A_user * n^n * 10_000`, e.g. `400_000` for TwoCrypto `A=10`).
    a_raw: u64,
    /// Onchain `gamma()` in `1e18` WAD (e.g. `145_000_000_000_000` = `0.000145`).
    gamma_wad: u128,
    /// Minimum dynamic fee at balance in `1e10` units (e.g. `3_000_000` = 3 bps).
    mid_fee_1e10: u64,
    /// Maximum dynamic fee far from balance in `1e10` units (e.g. `30_000_000` = 30 bps).
    out_fee_1e10: u64,
    /// Dynamic fee transition parameter `fee_gamma` in `1e18` WAD (e.g. `2.3e14`).
    fee_gamma_wad: u128,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl CryptoSwapPool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        address: [u8; 20],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        a_raw: u64,
        gamma_wad: u128,
        mid_fee_1e10: u64,
        out_fee_1e10: u64,
        fee_gamma_wad: u128,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if tokens.len() < 2 || tokens.len() > 3 {
            bail!("CryptoSwapPool supports 2 (TwoCrypto) or 3 (TriCrypto) tokens");
        }
        if a_raw == 0 || gamma_wad == 0 || fee_gamma_wad == 0 {
            bail!("CryptoSwapPool A, gamma, and fee_gamma must be positive");
        }
        if mid_fee_1e10 > 10_000_000_000 || out_fee_1e10 > 10_000_000_000 {
            bail!("CryptoSwap fee exceeds 100%");
        }
        let n = tokens.len();
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::CryptoSwap,
            label,
            tokens.clone(),
        )
        .with_subscribed_topics(cryptoswap_subscribed_topics(n))
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            tokens,
            balances: vec![0; n],
            price_scales_wad: vec![1_000_000_000_000_000_000u128; n - 1],
            a_raw,
            gamma_wad,
            mid_fee_1e10,
            out_fee_1e10,
            fee_gamma_wad,
            base_gas: 195_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_state(
        mut self,
        balances: Vec<u128>,
        price_scales_wad: Vec<u128>,
        block_number: u64,
    ) -> Result<Self> {
        self.set_state(balances, price_scales_wad, block_number)?;
        Ok(self)
    }

    pub fn set_state(
        &mut self,
        balances: Vec<u128>,
        price_scales_wad: Vec<u128>,
        block_number: u64,
    ) -> Result<()> {
        if balances.len() != self.tokens.len() {
            bail!("CryptoSwapPool balance count mismatch");
        }
        if price_scales_wad.len() != self.tokens.len() - 1 || price_scales_wad.contains(&0) {
            bail!("CryptoSwapPool price_scales length mismatch or zero scale");
        }
        self.ready = balances.iter().all(|&b| b > 0);
        self.balances = balances;
        self.price_scales_wad = price_scales_wad;
        self.last_block = block_number;
        Ok(())
    }

    #[inline]
    pub fn balances(&self) -> &[u128] {
        &self.balances
    }

    #[inline]
    pub fn price_scales_wad(&self) -> &[u128] {
        &self.price_scales_wad
    }

    #[inline]
    fn coin_scale(&self, idx: usize) -> f64 {
        if idx == 0 {
            1.0
        } else {
            (self.price_scales_wad[idx - 1] as f64) / WAD_F64
        }
    }

    /// Scaled balances in human coin-0 units.
    fn xp_human(&self) -> ([f64; 3], usize) {
        let n = self.tokens.len();
        let mut xp = [0.0f64; 3];
        for (i, slot) in xp.iter_mut().enumerate().take(n) {
            *slot = (self.balances[i] as f64) / pow10_f64(self.tokens[i].decimals)
                * self.coin_scale(i);
        }
        (xp, n)
    }

    #[inline]
    fn a_eff(&self) -> f64 {
        let n = self.tokens.len() as f64;
        let n_pow_n = n.powf(n);
        (self.a_raw as f64) / (A_MULTIPLIER * n_pow_n)
    }

    #[inline]
    fn gamma(&self) -> f64 {
        (self.gamma_wad as f64) / WAD_F64
    }

    /// Evaluates `F(xp, D) = K * (S / D - 1) + (K0 - 1) / n^n`.
    /// Note `F` is strictly decreasing in `D` for `D > 0` and strictly increasing in any `xp[j]`.
    fn eval_invariant(xp: &[f64], d: f64, a_eff: f64, gamma: f64) -> f64 {
        let n = xp.len() as f64;
        let n_pow_n = n.powf(n);
        let mut s = 0.0f64;
        let mut prod = 1.0f64;
        for &x in xp {
            s += x;
            prod *= x;
        }
        let k0 = n_pow_n * prod / d.powf(n);
        let g1k0 = gamma + 1.0 - k0;
        let k = a_eff * k0 * (gamma * gamma) / (g1k0 * g1k0);
        k * (s / d - 1.0) + (k0 - 1.0) / n_pow_n
    }

    /// Solves invariant `D` such that `F(xp, D) = 0`.
    fn solve_d(&self, xp: &[f64]) -> Option<f64> {
        let n = xp.len() as f64;
        if xp.iter().any(|&x| !x.is_finite() || x <= 0.0) {
            return None;
        }
        let s: f64 = xp.iter().sum();
        let prod: f64 = xp.iter().product();
        let d_geom = n * prod.powf(1.0 / n);
        // Since F(xp, D) > 0 at D <= d_geom and F(xp, D) <= 0 at D >= s, root is strictly in [d_geom, s]!
        let a_eff = self.a_eff();
        let gamma = self.gamma();
        let mut lo = d_geom * (1.0 - 1e-12);
        let mut hi = s * (1.0 + 1e-12);
        // Handle balanced pool fast path.
        if (hi - lo).abs() <= 1e-13 * s.max(1.0) {
            return Some(0.5 * (lo + hi));
        }
        let mut d = 0.5 * (lo + hi);
        for _ in 0..80 {
            let f = Self::eval_invariant(xp, d, a_eff, gamma);
            if f.abs() <= 1e-14 {
                return Some(d);
            }
            if f > 0.0 {
                lo = d;
            } else {
                hi = d;
            }
            // Secant / central-diff Newton step safeguarded inside (lo, hi).
            let eps = (d * 1e-7).max(1e-12);
            let fp = (Self::eval_invariant(xp, d + eps, a_eff, gamma) - f) / eps;
            let cand = if fp.is_finite() && fp.abs() > 1e-18 {
                d - f / fp
            } else {
                0.5 * (lo + hi)
            };
            d = if cand > lo && cand < hi {
                cand
            } else {
                0.5 * (lo + hi)
            };
            if (hi - lo) <= 1e-13 * d.max(1.0) {
                break;
            }
        }
        Some(d)
    }

    /// Solves post-swap scaled balance `xp[j]` given fixed `D` and updated `xp[i] = x_new`.
    ///
    /// Because every valid root satisfies `K0 <= 1`, the root is guaranteed to lie inside
    /// `(0, (D / n)^n / prod_{k != j} x_k]`, where `gamma + 1 - K0 >= gamma > 0` and `F` is
    /// strictly increasing with zero singularities.
    fn solve_y(&self, xp: &[f64], j: usize, d: f64) -> Option<f64> {
        let a_eff = self.a_eff();
        let gamma = self.gamma();
        let mut work = [0.0f64; 3];
        let n = xp.len();
        work[..n].copy_from_slice(xp);

        let mut prod_other = 1.0f64;
        for (k, &xk) in xp.iter().enumerate() {
            if k != j {
                if xk <= 0.0 || !xk.is_finite() {
                    return None;
                }
                prod_other *= xk;
            }
        }
        let n_f = n as f64;
        let y_upper = (d / n_f).powf(n_f) / prod_other;
        if !y_upper.is_finite() || y_upper <= 0.0 {
            return None;
        }
        let mut hi = y_upper;
        let mut lo = (y_upper * 1e-12).min(xp[j] * 1e-9).max(1e-30);
        work[j] = lo;
        while Self::eval_invariant(&work[..n], d, a_eff, gamma) > 0.0 {
            lo *= 0.1;
            work[j] = lo;
            if lo <= 1e-300 {
                return None;
            }
        }

        let mut y = xp[j].clamp(lo * 1.01, hi * 0.999_999);
        for _ in 0..80 {
            work[j] = y;
            let f = Self::eval_invariant(&work[..n], d, a_eff, gamma);
            if f.abs() <= 1e-14 {
                return Some(y);
            }
            if f < 0.0 {
                lo = y;
            } else {
                hi = y;
            }
            let eps = (y * 1e-7).min((hi - y) * 0.25).max(1e-15);
            work[j] = (y + eps).min(hi);
            let dy_eps = work[j] - y;
            let cand = if dy_eps > 0.0 {
                let fp = (Self::eval_invariant(&work[..n], d, a_eff, gamma) - f) / dy_eps;
                if fp.is_finite() && fp.abs() > 1e-18 {
                    y - f / fp
                } else {
                    0.5 * (lo + hi)
                }
            } else {
                0.5 * (lo + hi)
            };
            y = if cand > lo && cand < hi {
                cand
            } else {
                0.5 * (lo + hi)
            };
            if (hi - lo) <= 1e-13 * y.max(1.0) {
                break;
            }
        }
        Some(y)
    }

    /// Computes Curve V2 dynamic swap fee fraction for post-swap scaled balances `xp`.
    fn dynamic_fee_frac(&self, xp: &[f64]) -> Result<f64> {
        let n = xp.len() as f64;
        let s: f64 = xp.iter().sum();
        if s <= 0.0 {
            bail!("invalid CryptoSwap balance sum");
        }
        let prod: f64 = xp.iter().product();
        let k0 = (n.powf(n) * prod / s.powf(n)).clamp(0.0, 1.0);
        let fg = (self.fee_gamma_wad as f64) / WAD_F64;
        let denom = fg + (1.0 - k0);
        if !denom.is_finite() || denom <= 0.0 {
            bail!("invalid CryptoSwap fee denominator");
        }
        let w = fg / denom;
        let mid = (self.mid_fee_1e10 as f64) / FEE_DENOM_1E10;
        let out = (self.out_fee_1e10 as f64) / FEE_DENOM_1E10;
        Ok(w * mid + (1.0 - w) * out)
    }

    fn resolve_indices(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(usize, usize)> {
        let i = self
            .meta
            .token_index(token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for CryptoSwapPool"))?;
        let j = self
            .meta
            .token_index(token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for CryptoSwapPool"))?;
        if i == j {
            bail!("token_in and token_out must differ");
        }
        Ok((i, j))
    }
}

impl VenuePool for CryptoSwapPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.balances.iter().all(|&b| b > 0)
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        blank.balances.fill(0);
        blank.price_scales_wad.fill(crate::math::WAD_U128);
        blank.ready = false;
        blank.last_block = 0;
        Some(Box::new(blank))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        true
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("CryptoSwapPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (i, j) = self.resolve_indices(req.token_in, req.token_out)?;
        let (xp_arr, n) = self.xp_human();
        let d = self
            .solve_d(&xp_arr[..n])
            .ok_or_else(|| anyhow::anyhow!("CryptoSwap invariant D failed"))?;

        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let dx_h = (req.amount_in_raw as f64) / in_scale;
        let dx_scaled = dx_h * self.coin_scale(i);

        let mut post = xp_arr;
        post[i] += dx_scaled;
        let y_new = self
            .solve_y(&post[..n], j, d)
            .ok_or_else(|| anyhow::anyhow!("CryptoSwap solve_y failed"))?;
        let dy_scaled = (xp_arr[j] - y_new).max(0.0);
        post[j] = y_new;
        let fee_frac = self.dynamic_fee_frac(&post[..n])?;
        let net_dy_scaled = dy_scaled * (1.0 - fee_frac);
        let net_out_h = net_dy_scaled / self.coin_scale(j);
        let out_raw = (net_out_h * out_scale)
            .floor()
            .clamp(0.0, self.balances[j].saturating_sub(1) as f64) as u128;

        // Post-swap marginal rate via tiny perturbation at post state.
        let eps = (post[i] * 1e-6).max(1e-9);
        let mut post2 = post;
        post2[i] += eps;
        let marginal_rate = self
            .solve_y(&post2[..n], j, d)
            .map(|y2| {
                let d_y = (post[j] - y2).max(0.0);
                (d_y / eps) * (1.0 - fee_frac) * (self.coin_scale(i) / self.coin_scale(j))
            })
            .unwrap_or(0.0);

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: if dx_h > 0.0 {
                ((out_raw as f64) / out_scale) / dx_h
            } else {
                0.0
            },
            marginal_rate,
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
        let mut c = numerical_curve_from_quote(self, token_in, token_out, ctx)?;
        c.gas_base = self.base_gas;
        Ok(c)
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        if !self.is_ready() {
            bail!("CryptoSwapPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let (xp_arr, n) = self.xp_human();
        let d = self
            .solve_d(&xp_arr[..n])
            .ok_or_else(|| anyhow::anyhow!("CryptoSwap invariant D failed"))?;
        let fee_frac = self.dynamic_fee_frac(&xp_arr[..n])?;
        let eps = (xp_arr[i] * 1e-6).max(1e-9);
        let mut pert = xp_arr;
        pert[i] += eps;
        let spot_rate = self
            .solve_y(&pert[..n], j, d)
            .map(|y1| {
                ((xp_arr[j] - y1).max(0.0) / eps)
                    * (1.0 - fee_frac)
                    * (self.coin_scale(i) / self.coin_scale(j))
            })
            .unwrap_or(0.0);

        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let max_out_raw = self.balances[j].saturating_sub(1);
        let max_out_h = (max_out_raw as f64) / out_scale;
        let bal_in_h = (self.balances[i] as f64) / in_scale;
        let max_in_h = if spot_rate > 0.0 {
            max_out_h / spot_rate
        } else {
            0.0
        };
        Ok(PoolCapacity {
            max_input_raw: (max_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            max_output_human: max_out_h,
            virtual_reserve_in: bal_in_h,
            virtual_reserve_out: bal_in_h * spot_rate,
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
        let is_ng = topic0 == *TOPIC_CRYPTO_TOKEN_EXCHANGE_NG;
        if !is_ng && topic0 != *TOPIC_CRYPTO_TOKEN_EXCHANGE {
            if self.meta.subscribed_topics.contains(&topic0) {
                return VenueDeltaOutcome::NeedsRpcRefresh(
                    "Curve CryptoSwap liquidity or parameter event",
                );
            }
            return VenueDeltaOutcome::Ignored;
        }
        let (Some(si), Some(tokens_sold), Some(bi), Some(tokens_bought)) = (
            read_abi_u256(&log.data, 0)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok()),
            read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            read_abi_u256(&log.data, 64)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok()),
            read_abi_u256(&log.data, 96).and_then(U256::to_u128_checked),
        ) else {
            return VenueDeltaOutcome::NeedsRpcRefresh("malformed CryptoSwap TokenExchange log");
        };
        if si >= self.balances.len() || bi >= self.balances.len() || si == bi {
            return VenueDeltaOutcome::NeedsRpcRefresh("out-of-range CryptoSwap coin index");
        }
        if is_ng {
            // NG layout: sold_id (0), tokens_sold (32), bought_id (64), tokens_bought (96),
            //            fee (128), packed_price_scale (160).
            let Some(packed_ps) = read_abi_u256(&log.data, 160) else {
                return VenueDeltaOutcome::NeedsRpcRefresh(
                    "malformed CryptoSwap-NG packed_price_scale",
                );
            };
            if self.tokens.len() == 2 {
                let Some(ps) = packed_ps.to_u128_checked().filter(|&v| v > 0) else {
                    return VenueDeltaOutcome::NeedsRpcRefresh(
                        "invalid TwoCrypto-NG price_scale",
                    );
                };
                self.price_scales_wad[0] = ps;
            } else if self.tokens.len() == 3 {
                // TriCrypto-NG packs 2 x 128-bit prices:
                //   unpacked[0] = packed & ((1 << 128) - 1)  (low 128 bits)
                //   unpacked[1] = packed >> 128              (high 128 bits)
                let be = packed_ps.to_be_bytes();
                let ps1 = u128::from_be_bytes(be[0..16].try_into().unwrap());
                let ps0 = u128::from_be_bytes(be[16..32].try_into().unwrap());
                if ps0 == 0 || ps1 == 0 {
                    return VenueDeltaOutcome::NeedsRpcRefresh(
                        "invalid TriCrypto-NG packed_price_scale",
                    );
                }
                self.price_scales_wad[0] = ps0;
                self.price_scales_wad[1] = ps1;
            } else {
                return VenueDeltaOutcome::NeedsRpcRefresh(
                    "unsupported CryptoSwap-NG coin count for packed_price_scale",
                );
            }
        }
        self.balances[si] = self.balances[si].saturating_add(tokens_sold);
        self.balances[bi] = self.balances[bi].saturating_sub(tokens_bought);
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let addr = self.meta.key.primary_address();
        let n = self.tokens.len();
        let mut specs = Vec::with_capacity(5 + 2 * n - 1);
        for (tag, sel) in [
            (RPC_TAG_CRYPTO_A, &*SEL_CRYPTO_A),
            (RPC_TAG_CRYPTO_GAMMA, &*SEL_CRYPTO_GAMMA),
            (RPC_TAG_CRYPTO_MID_FEE, &*SEL_CRYPTO_MID_FEE),
            (RPC_TAG_CRYPTO_OUT_FEE, &*SEL_CRYPTO_OUT_FEE),
            (RPC_TAG_CRYPTO_FEE_GAMMA, &*SEL_CRYPTO_FEE_GAMMA),
        ] {
            specs.push(RpcCallSpec {
                tag,
                to: addr,
                calldata: sel.to_vec(),
            });
        }
        for i in 0..n {
            let mut cd = Vec::with_capacity(36);
            cd.extend_from_slice(&*SEL_CRYPTO_BALANCES);
            cd.extend_from_slice(&U256::from_u64(i as u64).to_be_bytes());
            specs.push(RpcCallSpec {
                tag: RPC_TAG_CRYPTO_BALANCE_BASE + i as u32,
                to: addr,
                calldata: cd,
            });
        }
        if n == 2 {
            specs.push(RpcCallSpec {
                tag: RPC_TAG_CRYPTO_PRICE_SCALE_BASE,
                to: addr,
                calldata: SEL_CRYPTO_PRICE_SCALE_2.to_vec(),
            });
        } else {
            for k in 0..(n - 1) {
                let mut cd = Vec::with_capacity(36);
                cd.extend_from_slice(&*SEL_CRYPTO_PRICE_SCALE_N);
                cd.extend_from_slice(&U256::from_u64(k as u64).to_be_bytes());
                specs.push(RpcCallSpec {
                    tag: RPC_TAG_CRYPTO_PRICE_SCALE_BASE + k as u32,
                    to: addr,
                    calldata: cd,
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
        for (tag, d) in responses {
            if matches!(*tag, RPC_TAG_CRYPTO_MID_FEE | RPC_TAG_CRYPTO_OUT_FEE)
                && read_abi_u256(d, 0)
                    .and_then(U256::to_u128_checked)
                    .is_none_or(|fee| fee > 10_000_000_000)
            {
                bail!("invalid CryptoSwap fee");
            }
        }
        let mut changed = false;
        if let Some((_, d)) = responses.iter().find(|(t, _)| *t == RPC_TAG_CRYPTO_A)
            && let Some(v) = read_abi_u256(d, 0).and_then(U256::to_u128_checked)
            && v > 0
        {
            let v64 = v as u64;
            if v64 != self.a_raw {
                self.a_raw = v64;
                changed = true;
            }
        }
        if let Some((_, d)) = responses.iter().find(|(t, _)| *t == RPC_TAG_CRYPTO_GAMMA)
            && let Some(v) = read_abi_u256(d, 0).and_then(U256::to_u128_checked)
            && v > 0
            && v != self.gamma_wad
        {
            self.gamma_wad = v;
            changed = true;
        }
        if let Some((_, d)) = responses.iter().find(|(t, _)| *t == RPC_TAG_CRYPTO_MID_FEE)
            && let Some(v) = read_abi_u256(d, 0).and_then(U256::to_u128_checked)
        {
            let v64 = v as u64;
            if v64 != self.mid_fee_1e10 {
                self.mid_fee_1e10 = v64;
                changed = true;
            }
        }
        if let Some((_, d)) = responses.iter().find(|(t, _)| *t == RPC_TAG_CRYPTO_OUT_FEE)
            && let Some(v) = read_abi_u256(d, 0).and_then(U256::to_u128_checked)
        {
            let v64 = v as u64;
            if v64 != self.out_fee_1e10 {
                self.out_fee_1e10 = v64;
                changed = true;
            }
        }
        if let Some((_, d)) = responses.iter().find(|(t, _)| *t == RPC_TAG_CRYPTO_FEE_GAMMA)
            && let Some(v) = read_abi_u256(d, 0).and_then(U256::to_u128_checked)
            && v > 0
            && v != self.fee_gamma_wad
        {
            self.fee_gamma_wad = v;
            changed = true;
        }

        let mut next_bal = self.balances.clone();
        let mut saw_bal = false;
        for (i, slot) in next_bal.iter_mut().enumerate().take(self.tokens.len()) {
            let tag = RPC_TAG_CRYPTO_BALANCE_BASE + i as u32;
            if let Some((_, d)) = responses.iter().find(|(t, _)| *t == tag) {
                *slot = read_abi_u256(d, 0)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid CryptoSwap balances({i})"))?;
                saw_bal = true;
            }
        }

        let mut next_ps = self.price_scales_wad.clone();
        let mut saw_ps = false;
        for (k, slot) in next_ps.iter_mut().enumerate() {
            let tag = RPC_TAG_CRYPTO_PRICE_SCALE_BASE + k as u32;
            if let Some((_, d)) = responses.iter().find(|(t, _)| *t == tag) {
                let ps = read_abi_u256(d, 0)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid CryptoSwap price_scale({k})"))?;
                if ps == 0 {
                    bail!("zero CryptoSwap price_scale({k})");
                }
                *slot = ps;
                saw_ps = true;
            }
        }

        if saw_bal || saw_ps {
            changed |= !self.ready || next_bal != self.balances || next_ps != self.price_scales_wad;
            self.set_state(next_bal, next_ps, block.block_number)?;
        }
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready() {
            return false;
        }
        let all_bals = (0..self.tokens.len()).all(|i| {
            responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_CRYPTO_BALANCE_BASE + i as u32)
        });
        let all_ps = (0..self.price_scales_wad.len()).all(|k| {
            responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_CRYPTO_PRICE_SCALE_BASE + k as u32)
        });
        all_bals && all_ps
    }
}
