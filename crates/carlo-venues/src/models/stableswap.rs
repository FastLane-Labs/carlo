//! Curve-style N-token StableSwap invariant pool model.
//!
//! Solves `Ann * sum(x_i) + D = Ann * D + D^(n+1) / (n^n * prod(x_i))` with Curve's onchain
//! amplification convention `Ann = A * n` in exact `U256` Newton-Raphson arithmetic for quoting,
//! computes exact implicit-differentiation `(r0, r1, r2)` derivatives at `x = 0`, supports
//! `TokenExchange` log deltas, and supports `balances(uint256)` + `A()` RPC polling.

use crate::math::{U256, event_topic, fn_selector, pow10_f64, read_abi_i128, read_abi_u256};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_AMP: u32 = 1;
pub const RPC_TAG_BALANCE_BASE: u32 = 100;

const FEE_DENOM_1E10: u128 = 10_000_000_000;

pub static TOPIC_CURVE_TOKEN_EXCHANGE: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("TokenExchange(address,int128,uint256,int128,uint256)")
});
pub static TOPIC_CURVE_TOKEN_EXCHANGE_UINT256: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("TokenExchange(address,uint256,uint256,uint256,uint256)")
});
pub static TOPIC_CURVE_ADD_LIQUIDITY_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("AddLiquidity(address,uint256[],uint256[],uint256,uint256)")
});
pub static TOPIC_CURVE_REMOVE_LIQUIDITY_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidity(address,uint256[],uint256[],uint256)")
});
pub static TOPIC_CURVE_REMOVE_LIQUIDITY_IMBALANCE_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityImbalance(address,uint256[],uint256[],uint256,uint256)")
});
pub static TOPIC_CURVE_REMOVE_LIQUIDITY_ONE: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityOne(address,uint256,uint256)")
});
pub static TOPIC_CURVE_REMOVE_LIQUIDITY_ONE_NG: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityOne(address,int128,uint256,uint256,uint256)")
});
pub static TOPIC_CURVE_REMOVE_LIQUIDITY_ONE_UINT: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("RemoveLiquidityOne(address,uint256,uint256,uint256)")
});
pub static TOPIC_CURVE_RAMP_A: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("RampA(uint256,uint256,uint256,uint256)"));
pub static TOPIC_CURVE_STOP_RAMP_A: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("StopRampA(uint256,uint256)"));
pub static SEL_CURVE_A: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("A()"));
pub static SEL_CURVE_BALANCES: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("balances(uint256)"));

fn stableswap_liquidity_topics(n: usize) -> Vec<[u8; 32]> {
    vec![
        *TOPIC_CURVE_TOKEN_EXCHANGE,
        *TOPIC_CURVE_TOKEN_EXCHANGE_UINT256,
        event_topic(&format!(
            "AddLiquidity(address,uint256[{n}],uint256[{n}],uint256,uint256)"
        )),
        event_topic(&format!(
            "RemoveLiquidity(address,uint256[{n}],uint256[{n}],uint256)"
        )),
        event_topic(&format!(
            "RemoveLiquidityImbalance(address,uint256[{n}],uint256[{n}],uint256,uint256)"
        )),
        *TOPIC_CURVE_ADD_LIQUIDITY_NG,
        *TOPIC_CURVE_REMOVE_LIQUIDITY_NG,
        *TOPIC_CURVE_REMOVE_LIQUIDITY_IMBALANCE_NG,
        *TOPIC_CURVE_REMOVE_LIQUIDITY_ONE,
        *TOPIC_CURVE_REMOVE_LIQUIDITY_ONE_NG,
        *TOPIC_CURVE_REMOVE_LIQUIDITY_ONE_UINT,
        *TOPIC_CURVE_RAMP_A,
        *TOPIC_CURVE_STOP_RAMP_A,
    ]
}

/// N-token Curve StableSwap pool model.
#[derive(Clone, Debug)]
pub struct StableSwapPool {
    meta: PoolMetadata,
    tokens: Vec<TokenInfo>,
    balances: Vec<u128>,
    /// Amplification coefficient `A` (unscaled, e.g. `100`, `500`, `2000`).
    amp: u64,
    /// Swap fee in 1e10 units (e.g. `4_000_000` = 4 bps, `1_000_000` = 1 bp).
    fee_1e10: u64,
    /// Admin fee fraction of swap fee in 1e10 units (e.g. `5_000_000_000` = 50%).
    admin_fee_1e10: u64,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl StableSwapPool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    pub fn new(
        address: [u8; 20],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        amp: u64,
        fee_1e10: u64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if tokens.len() < 2 || tokens.len() > 8 {
            bail!("StableSwapPool supports 2..=8 tokens");
        }
        if fee_1e10 > 5_000_000_000 {
            bail!("StableSwap fee exceeds 50%");
        }
        let n = tokens.len();
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::StableSwap,
            label,
            tokens.clone(),
        )
        .with_subscribed_topics(stableswap_liquidity_topics(n))
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            tokens,
            balances: vec![0; n],
            amp: amp.max(1),
            fee_1e10,
            admin_fee_1e10: 0,
            base_gas: 140_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_balances(mut self, balances: Vec<u128>, block_number: u64) -> Result<Self> {
        self.set_balances(balances, block_number)?;
        Ok(self)
    }

    pub fn with_admin_fee_1e10(mut self, admin_fee_1e10: u64) -> Result<Self> {
        if admin_fee_1e10 > 10_000_000_000 {
            bail!("StableSwap admin fee exceeds 100%");
        }
        self.admin_fee_1e10 = admin_fee_1e10;
        Ok(self)
    }

    pub fn set_balances(&mut self, balances: Vec<u128>, block_number: u64) -> Result<()> {
        if balances.len() != self.tokens.len() {
            bail!("StableSwapPool balance count mismatch");
        }
        self.ready = balances.iter().all(|&b| b > 0);
        self.balances = balances;
        self.last_block = block_number;
        Ok(())
    }

    #[inline]
    pub fn balances(&self) -> &[u128] {
        &self.balances
    }

    #[inline]
    pub fn amp(&self) -> u64 {
        self.amp
    }

    fn precision_mul(&self, idx: usize) -> U256 {
        let shift = 18u8.saturating_sub(self.tokens[idx].decimals);
        U256::from_u128(10u128.pow(u32::from(shift)))
    }

    fn xp(&self) -> Vec<U256> {
        self.balances
            .iter()
            .enumerate()
            .map(|(i, &b)| {
                U256::from_u128(b)
                    .checked_mul(self.precision_mul(i))
                    .unwrap_or(U256::MAX)
            })
            .collect()
    }

    fn resolve_indices(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(usize, usize)> {
        let i = self
            .meta
            .token_index(token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for StableSwapPool"))?;
        let j = self
            .meta
            .token_index(token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for StableSwapPool"))?;
        if i == j {
            bail!("token_in and token_out must differ");
        }
        Ok((i, j))
    }

    /// Computes StableSwap invariant `D` in 1e18 normalized units via exact `U256` Newton-Raphson.
    fn compute_d(xp: &[U256], amp: u64) -> Option<U256> {
        let n = xp.len() as u64;
        let n_u256 = U256::from_u64(n);
        let mut s = U256::ZERO;
        for &x in xp {
            if x.is_zero() {
                return Some(U256::ZERO);
            }
            s = s.checked_add(x)?;
        }
        if s.is_zero() {
            return Some(U256::ZERO);
        }
        // Curve's onchain `A()` convention uses `Ann = A * n`.
        let ann = U256::from_u64(amp).checked_mul(n_u256)?;
        let ann_minus_1 = ann.saturating_sub(U256::ONE);
        let mut d = s;
        for _ in 0..255 {
            let mut d_p = d;
            for &x in xp {
                let denom = x.checked_mul(n_u256)?;
                d_p = d_p.mul_div(d, denom)?;
            }
            let d_prev = d;
            // d = (ann * s + d_p * n) * d / ((ann - 1) * d + (n + 1) * d_p)
            let num_term = ann.checked_mul(s)?.checked_add(d_p.checked_mul(n_u256)?)?;
            let den = ann_minus_1
                .checked_mul(d)?
                .checked_add(d_p.checked_mul(U256::from_u64(n + 1))?)?;
            d = num_term.mul_div(d, den)?;
            let diff = if d >= d_prev {
                d.saturating_sub(d_prev)
            } else {
                d_prev.saturating_sub(d)
            };
            if diff <= U256::ONE {
                return Some(d);
            }
        }
        Some(d)
    }

    /// Computes new normalized balance `y` of token `j` when token `i` moves to `x_new`.
    fn compute_y(xp: &[U256], i: usize, j: usize, x_new: U256, amp: u64) -> Option<U256> {
        let d = Self::compute_d(xp, amp)?;
        if d.is_zero() {
            return Some(U256::ZERO);
        }
        let n = xp.len() as u64;
        let n_u256 = U256::from_u64(n);
        // Curve's onchain `A()` convention uses `Ann = A * n`.
        let ann = U256::from_u64(amp).checked_mul(n_u256)?;

        let mut c = d;
        let mut s_prime = U256::ZERO;
        for (k, &xk) in xp.iter().enumerate() {
            let val = if k == i {
                x_new
            } else if k == j {
                continue;
            } else {
                xk
            };
            s_prime = s_prime.checked_add(val)?;
            c = c.mul_div(d, val.checked_mul(n_u256)?)?;
        }
        c = c.mul_div(d, ann.checked_mul(n_u256)?)?;
        let b = s_prime.checked_add(d.checked_div(ann)?)?;

        let mut y = d;
        for _ in 0..255 {
            let y_prev = y;
            let num = y.checked_mul(y)?.checked_add(c)?;
            let den = y.checked_mul(U256::from_u64(2))?.checked_add(b)?.saturating_sub(d);
            y = num.checked_div(den)?;
            let diff = if y >= y_prev {
                y.saturating_sub(y_prev)
            } else {
                y_prev.saturating_sub(y)
            };
            if diff <= U256::ONE {
                return Some(y);
            }
        }
        Some(y)
    }

    /// Computes exact analytical `(r0, r1, r2)` via implicit differentiation of the StableSwap
    /// invariant `c1 * (x + y) - K / (x * y) = const` in normalized human units.
    fn analytical_derivatives(&self, i: usize, j: usize) -> Result<(f64, f64, f64)> {
        let xp = self.xp();
        let d_u256 = Self::compute_d(&xp, self.amp)
            .ok_or_else(|| anyhow::anyhow!("StableSwap invariant D failed"))?;
        let n = self.tokens.len() as f64;
        let n_pow_n = n.powf(n);
        let d = d_u256.to_f64() / 1e18;
        let x = xp[i].to_f64() / 1e18;
        let y = xp[j].to_f64() / 1e18;
        if d <= 0.0 || x <= 0.0 || y <= 0.0 {
            return Ok((0.0, 0.0, 0.0));
        }

        // In normalized 1.0-scale human units:
        //   F(x, y) = c1 * (x + y) - K / (x * y) = const
        //   c1 = Ann = A * n,  K = D^(n+1) / (n^n * prod_{k != i,j} x_k)
        let c1 = (self.amp as f64) * n;
        let mut prod_other = 1.0f64;
        for (k, xk) in xp.iter().enumerate() {
            if k != i && k != j {
                prod_other *= xk.to_f64() / 1e18;
            }
        }
        let k_const = d.powf(n + 1.0) / (n_pow_n * prod_other);

        // First derivative:
        //   g(x, y) := c1 * x^2 * y^2 + K * y  -> wait: directly differentiate F(x, y) = const:
        //   F_x = c1 + K / (x^2 * y),  F_y = c1 + K / (x * y^2)
        //   y1  = dy/dx = -F_x / F_y
        let inv_x = 1.0 / x;
        let inv_y = 1.0 / y;
        let k_xy = k_const * inv_x * inv_y;
        let fx = c1 + k_xy * inv_x;
        let fy = c1 + k_xy * inv_y;
        let y1 = -fx / fy;

        // Second derivative: differentiate F_x + F_y * y1 = 0 w.r.t. x:
        //   F_xx = -2*K / (x^3 * y),  F_xy = -K / (x^2 * y^2),  F_yy = -2*K / (x * y^3)
        //   y2   = -(F_xx + 2*F_xy*y1 + F_yy*y1^2) / F_y
        let fxx = -2.0 * k_xy * inv_x * inv_x;
        let fxy = -k_xy * inv_x * inv_y;
        let fyy = -2.0 * k_xy * inv_y * inv_y;
        let y2 = -(fxx + 2.0 * fxy * y1 + fyy * y1 * y1) / fy;

        // Third derivative: differentiate F_xx + 2*F_xy*y1 + F_yy*y1^2 + F_y*y2 = 0 w.r.t. x:
        //   F_xxx = 6*K / (x^4 * y),  F_xxy = 2*K / (x^3 * y^2),
        //   F_xyy = 2*K / (x^2 * y^3), F_yyy = 6*K / (x * y^4)
        //   y3 = -(F_xxx + 3*F_xxy*y1 + 3*F_xyy*y1^2 + F_yyy*y1^3
        //          + 3*F_xy*y2 + 3*F_yy*y1*y2) / F_y
        let fxxx = 6.0 * k_xy * inv_x * inv_x * inv_x;
        let fxxy = 2.0 * k_xy * inv_x * inv_x * inv_y;
        let fxyy = 2.0 * k_xy * inv_x * inv_y * inv_y;
        let fyyy = 6.0 * k_xy * inv_y * inv_y * inv_y;
        let num3 = fxxx
            + 3.0 * fxxy * y1
            + 3.0 * fxyy * y1 * y1
            + fyyy * y1 * y1 * y1
            + 3.0 * fxy * y2
            + 3.0 * fyy * y1 * y2;
        let y3 = -num3 / fy;

        // Curve output is z(x) = gamma * (y0 - y(x)), so z'(0) = -gamma*y1, z''(0) = -gamma*y2,
        // z'''(0) = -gamma*y3.
        let gamma = 1.0 - (self.fee_1e10 as f64) / (FEE_DENOM_1E10 as f64);
        Ok((-gamma * y1, -gamma * y2, -gamma * y3))
    }
}

impl VenuePool for StableSwapPool {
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
            bail!("StableSwapPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (i, j) = self.resolve_indices(req.token_in, req.token_out)?;
        let xp = self.xp();
        let dx_norm = U256::from_u128(req.amount_in_raw)
            .checked_mul(self.precision_mul(i))
            .ok_or_else(|| anyhow::anyhow!("StableSwap dx overflow"))?;
        let x_new = xp[i]
            .checked_add(dx_norm)
            .ok_or_else(|| anyhow::anyhow!("StableSwap x_new overflow"))?;
        let y_new = Self::compute_y(&xp, i, j, x_new, self.amp)
            .ok_or_else(|| anyhow::anyhow!("StableSwap compute_y failed"))?;
        let dy_norm = xp[j].saturating_sub(y_new).saturating_sub(U256::ONE);
        let fee_norm = dy_norm
            .mul_div(
                U256::from_u64(self.fee_1e10),
                U256::from_u128(FEE_DENOM_1E10),
            )
            .unwrap_or(U256::ZERO);
        let dy_after_fee = dy_norm.saturating_sub(fee_norm);
        let out_raw = dy_after_fee
            .checked_div(self.precision_mul(j))
            .map(U256::to_u128_saturating)
            .unwrap_or(0);

        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let y_h = (out_raw as f64) / out_scale;

        // Post-swap marginal rate via a cloned balance state.
        let mut post = self.clone();
        post.balances[i] = post.balances[i].saturating_add(req.amount_in_raw);
        post.balances[j] = post.balances[j].saturating_sub(out_raw).max(1);
        let post_marginal = post
            .analytical_derivatives(i, j)
            .map(|(r0, _, _)| r0)
            .unwrap_or(0.0);

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate: post_marginal,
            fee_bps: (self.fee_1e10 as f64) / 1_000_000.0,
            gas_estimate: self.base_gas,
            steps_crossed: 0,
            partial_fill: false,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!("StableSwapPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let (r0, r1, r2) = self.analytical_derivatives(i, j)?;
        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let max_out_raw = self.balances[j].saturating_sub(1);
        let max_out_h = (max_out_raw as f64) / out_scale;
        let max_in_h = if r0 > 0.0 { max_out_h / r0 } else { 0.0 };
        let max_in_raw = (max_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128;

        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: max_in_raw,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            input_decimals: self.tokens[i].decimals,
            output_decimals: self.tokens[j].decimals,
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
            bail!("StableSwapPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let (r0, r1, _) = self.analytical_derivatives(i, j)?;
        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let max_out_raw = self.balances[j].saturating_sub(1);
        let max_out_h = (max_out_raw as f64) / out_scale;
        let max_in_h = if r0 > 0.0 { max_out_h / r0 } else { 0.0 };
        let max_in_raw = (max_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        // Effective local virtual reserve matching constant-product curvature `-2 * r0 / vr_in = r1`.
        let vr_in = if r1 < 0.0 {
            (-2.0 * r0 / r1).max((self.balances[i] as f64) / in_scale)
        } else {
            (self.balances[i] as f64) / in_scale
        };
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            max_output_human: max_out_h,
            virtual_reserve_in: vr_in,
            virtual_reserve_out: vr_in * r0,
            spot_rate: r0,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if topic0 != *TOPIC_CURVE_TOKEN_EXCHANGE && topic0 != *TOPIC_CURVE_TOKEN_EXCHANGE_UINT256 {
            if self.meta.subscribed_topics.contains(&topic0) {
                return VenueDeltaOutcome::NeedsRpcRefresh(
                    "Curve StableSwap liquidity or parameter event",
                );
            }
            return VenueDeltaOutcome::Ignored;
        }
        // TokenExchange(address indexed buyer, int128|uint256 sold_id, uint256 tokens_sold,
        //               int128|uint256 bought_id, uint256 tokens_bought)
        let (sold_opt, bought_opt) = if topic0 == *TOPIC_CURVE_TOKEN_EXCHANGE {
            (
                read_abi_i128(&log.data, 0).and_then(|v| usize::try_from(v).ok()),
                read_abi_i128(&log.data, 64).and_then(|v| usize::try_from(v).ok()),
            )
        } else {
            (
                read_abi_u256(&log.data, 0)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| usize::try_from(v).ok()),
                read_abi_u256(&log.data, 64)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| usize::try_from(v).ok()),
            )
        };
        let (Some(si), Some(tokens_sold), Some(bi), Some(tokens_bought)) = (
            sold_opt,
            read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            bought_opt,
            read_abi_u256(&log.data, 96).and_then(U256::to_u128_checked),
        ) else {
            return VenueDeltaOutcome::NeedsRpcRefresh("malformed Curve TokenExchange log");
        };
        if si >= self.balances.len() || bi >= self.balances.len() || si == bi {
            return VenueDeltaOutcome::NeedsRpcRefresh("out-of-range Curve token index");
        }
        // Approximate admin fee skim on output when admin_fee_1e10 > 0; exact if admin_fee == 0.
        let admin_skim = if self.admin_fee_1e10 > 0 && self.fee_1e10 > 0 {
            let gross_fee = U256::from_u128(tokens_bought)
                .mul_div(
                    U256::from_u64(self.fee_1e10),
                    U256::from_u128(FEE_DENOM_1E10 - u128::from(self.fee_1e10)),
                )
                .unwrap_or(U256::ZERO);
            gross_fee
                .mul_div(
                    U256::from_u64(self.admin_fee_1e10),
                    U256::from_u128(FEE_DENOM_1E10),
                )
                .map(U256::to_u128_saturating)
                .unwrap_or(0)
        } else {
            0
        };
        self.balances[si] = self.balances[si].saturating_add(tokens_sold);
        self.balances[bi] = self.balances[bi]
            .saturating_sub(tokens_bought)
            .saturating_sub(admin_skim);
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let addr = self.meta.key.primary_address();
        let mut specs = Vec::with_capacity(self.tokens.len() + 1);
        specs.push(RpcCallSpec {
            tag: RPC_TAG_AMP,
            to: addr,
            calldata: SEL_CURVE_A.to_vec(),
        });
        for i in 0..self.tokens.len() {
            let mut cd = Vec::with_capacity(36);
            cd.extend_from_slice(&*SEL_CURVE_BALANCES);
            cd.extend_from_slice(&U256::from_u64(i as u64).to_be_bytes());
            specs.push(RpcCallSpec {
                tag: RPC_TAG_BALANCE_BASE + i as u32,
                to: addr,
                calldata: cd,
            });
        }
        specs
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut changed = false;
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_AMP)
            && let Some(a) = read_abi_u256(data, 0).and_then(U256::to_u128_checked)
        {
            let a_u64 = (a as u64).max(1);
            if a_u64 != self.amp {
                self.amp = a_u64;
                changed = true;
            }
        }
        let mut next = self.balances.clone();
        let mut saw_any = false;
        for (i, slot) in next.iter_mut().enumerate().take(self.tokens.len()) {
            let tag = RPC_TAG_BALANCE_BASE + i as u32;
            if let Some((_, data)) = responses.iter().find(|(t, _)| *t == tag) {
                let b = read_abi_u256(data, 0)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid Curve balances({i})"))?;
                *slot = b;
                saw_any = true;
            }
        }
        if saw_any {
            changed |= !self.ready || next != self.balances;
            self.set_balances(next, block.block_number)?;
        }
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready()
            && (0..self.tokens.len()).all(|i| {
                responses
                    .iter()
                    .any(|(t, _)| *t == RPC_TAG_BALANCE_BASE + i as u32)
            })
    }
}
