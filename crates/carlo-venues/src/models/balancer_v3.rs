//! Balancer V3 Vault pool models covering **Weighted**, **Stable**, and **Gyro E-CLP**
//! invariants, with native support for **ERC-4626 boosted token buffers**.
//!
//! Features:
//! - Exact Balancer V3 Vault swap/liquidity event reducers (`Swap`, `LiquidityAdded`,
//!   `LiquidityRemoved`) and `getCurrentLiveBalances(address)` / `getStaticSwapFeePercentage(address)`
//!   RPC polling.
//! - Exact **Gyro E-CLP** elliptic concentrated-liquidity math (`alpha`, `beta`, `c`, `s`,
//!   `lambda`) with closed-form analytical `(r0, r1, r2)` volume-rate derivatives.
//! - Exact **Balancer V3 Stable** and **Weighted** invariants with per-token scaling/rate factors.
//! - Transparent **ERC-4626 boosted endpoint wrappers** (`previewDeposit` / `previewRedeem`
//!   rate composition via exact chain-rule derivative scaling).

use crate::math::{
    U256, WAD_F64, WAD_U128, encode_address_word, event_topic, fn_selector, pow10_f64,
    read_abi_u256,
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

pub const RPC_TAG_BALV3_LIVE_BALANCES: u32 = 1;
pub const RPC_TAG_BALV3_SWAP_FEE: u32 = 2;
pub const RPC_TAG_BALV3_WRAP_RATE_BASE: u32 = 100;

pub static TOPIC_BALV3_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(address,address,address,uint256,uint256,uint256,uint256)")
});
pub static TOPIC_BALV3_LIQUIDITY_ADDED: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("LiquidityAdded(address,address,uint8,uint256,uint256[],uint256[])")
});
pub static TOPIC_BALV3_LIQUIDITY_REMOVED: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("LiquidityRemoved(address,address,uint8,uint256,uint256[],uint256[])")
});
pub static SEL_BALV3_LIVE_BALANCES: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getCurrentLiveBalances(address)"));
pub static SEL_BALV3_SWAP_FEE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getStaticSwapFeePercentage(address)"));
pub static SEL_ERC4626_PREVIEW_REDEEM: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("previewRedeem(uint256)"));

/// Optional ERC-4626 wrapper binding on a Balancer V3 pool endpoint (for boosted buffer pools).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Erc4626EndpointWrapper {
    /// Vault-registered ERC-4626 share token inside the pool.
    pub wrapped_token: [u8; 20],
    /// Underlying ERC-20 asset exposed to external callers.
    pub underlying_token: [u8; 20],
    /// Underlying decimals.
    pub underlying_decimals: u8,
    /// Wrapped share decimals.
    pub wrapped_decimals: u8,
    /// Assets per `1e18` shares in WAD (`previewRedeem(1e18)` scaled to human-asset/human-share WAD).
    pub assets_per_share_wad: u128,
}

impl Erc4626EndpointWrapper {
    /// Human assets received per 1 human wrapped share.
    #[inline]
    pub fn assets_per_share(&self) -> f64 {
        (self.assets_per_share_wad as f64) / WAD_F64
    }
}

/// Exact Gyroscope E-CLP elliptic concentrated-liquidity parameters.
///
/// The invariant in shifted coordinates `(X, Y) = (a - x, b - y)` with `a = r * a_hat`,
/// `b = r * b_hat` is:
/// `(s * X + c * Y)^2 + (c * X - s * Y)^2 / lambda^2 = r^2`
/// where `(c, s) = (cos(phi), sin(phi))`, `lambda >= 1.0`, and spot price `p = -dy/dx in [alpha, beta]`.
#[derive(Clone, Copy, Debug)]
pub struct GyroEclpParams {
    /// Lower price bound `alpha` (token1 per token0 in human units).
    pub alpha: f64,
    /// Upper price bound `beta` (`beta > alpha`).
    pub beta: f64,
    /// `cos(phi)` (`> 0`).
    pub c: f64,
    /// `sin(phi)` (`>= 0`, `c^2 + s^2 ≈ 1`).
    pub s: f64,
    /// Stretching factor `lambda >= 1.0`.
    pub lambda: f64,
    // Precomputed positive-definite quadratic form entries & unit-radius offsets:
    q_xx: f64,
    q_xy: f64,
    q_yy: f64,
    inv_lambda_sq: f64,
    a_hat: f64,
    b_hat: f64,
    x_alpha_hat: f64,
    y_beta_hat: f64,
    a_r: f64,
}

impl GyroEclpParams {
    pub fn new(alpha: f64, beta: f64, c: f64, s: f64, lambda: f64) -> Result<Self> {
        if !(alpha.is_finite() && beta.is_finite() && alpha > 0.0 && beta > alpha) {
            bail!("Gyro E-CLP requires finite 0 < alpha < beta");
        }
        if !(c.is_finite() && s.is_finite() && c > 0.0 && s >= 0.0) {
            bail!("Gyro E-CLP requires finite c > 0, s >= 0");
        }
        if !(lambda.is_finite() && lambda >= 1.0) {
            bail!("Gyro E-CLP requires finite lambda >= 1.0");
        }
        let norm = (c * c + s * s).sqrt();
        let c = c / norm;
        let s = s / norm;
        let inv_lambda_sq = 1.0 / (lambda * lambda);
        let q_xx = s * s + c * c * inv_lambda_sq;
        let q_xy = s * c * (1.0 - inv_lambda_sq);
        let q_yy = c * c + s * s * inv_lambda_sq;

        let unit_point = |p: f64| -> Result<(f64, f64)> {
            let vx = q_yy * p - q_xy;
            let vy = q_xx - q_xy * p;
            let denom_sq = q_yy * p * p - 2.0 * q_xy * p + q_xx;
            if !(denom_sq.is_finite() && denom_sq > 0.0) {
                bail!("Gyro E-CLP price bound {p} lies outside valid ellipse arc");
            }
            let scale = lambda / denom_sq.sqrt();
            Ok((scale * vx, scale * vy))
        };

        let (a_hat, y_beta_hat) = unit_point(beta)?;
        let (x_alpha_hat, b_hat) = unit_point(alpha)?;
        let a_r = q_xx * a_hat * a_hat + 2.0 * q_xy * a_hat * b_hat + q_yy * b_hat * b_hat - 1.0;
        if !(a_r.is_finite() && a_r > 0.0) {
            bail!("Gyro E-CLP invalid ellipse geometry (a_r <= 0)");
        }
        Ok(Self {
            alpha,
            beta,
            c,
            s,
            lambda,
            q_xx,
            q_xy,
            q_yy,
            inv_lambda_sq,
            a_hat,
            b_hat,
            x_alpha_hat,
            y_beta_hat,
            a_r,
        })
    }

    /// Solves the invariant radius `r > 0` for scaled human pool balances `(x, y)`.
    pub fn invariant_r(&self, x: f64, y: f64) -> Option<f64> {
        if x < 0.0 || y < 0.0 || (x == 0.0 && y == 0.0) {
            return None;
        }
        let b_r = self.q_xx * self.a_hat * x
            + self.q_xy * (self.a_hat * y + self.b_hat * x)
            + self.q_yy * self.b_hat * y;
        let c_r = self.q_xx * x * x + 2.0 * self.q_xy * x * y + self.q_yy * y * y;
        let disc = (b_r * b_r - self.a_r * c_r).max(0.0);
        let r = (b_r + disc.sqrt()) / self.a_r;
        if r.is_finite() && r > 0.0 {
            Some(r)
        } else {
            None
        }
    }

    /// Exact swap output `dy` for net input `dx_net > 0` (token 0 -> 1 if `zero_for_one`).
    pub fn calc_out_given_in(&self, x: f64, y: f64, dx_net: f64, zero_for_one: bool) -> Option<f64> {
        let r = self.invariant_r(x, y)?;
        let a = r * self.a_hat;
        let b = r * self.b_hat;
        if zero_for_one {
            let x_max = (a - r * self.x_alpha_hat).max(x);
            let x_new = (x + dx_net).min(x_max);
            let cap_x = a - x_new;
            let disc = (self.q_yy * r * r - self.inv_lambda_sq * cap_x * cap_x).max(0.0);
            let cap_y_new = (-self.q_xy * cap_x + disc.sqrt()) / self.q_yy;
            let y_new = (b - cap_y_new).max(0.0);
            Some((y - y_new).max(0.0))
        } else {
            let y_max = (b - r * self.y_beta_hat).max(y);
            let y_new = (y + dx_net).min(y_max);
            let cap_y = b - y_new;
            let disc = (self.q_xx * r * r - self.inv_lambda_sq * cap_y * cap_y).max(0.0);
            let cap_x_new = (-self.q_xy * cap_y + disc.sqrt()) / self.q_xx;
            let x_new = (a - cap_x_new).max(0.0);
            Some((x - x_new).max(0.0))
        }
    }

    /// Maximum net input allowed before hitting the price boundary (`alpha` or `beta`).
    pub fn max_net_in(&self, x: f64, y: f64, zero_for_one: bool) -> f64 {
        let Some(r) = self.invariant_r(x, y) else {
            return 0.0;
        };
        if zero_for_one {
            let x_max = r * (self.a_hat - self.x_alpha_hat);
            (x_max - x).max(0.0)
        } else {
            let y_max = r * (self.b_hat - self.y_beta_hat);
            (y_max - y).max(0.0)
        }
    }

    /// Exact closed-form `(r0, r1, r2)` volume-rate derivatives at `(x, y)` for fee factor `gamma`.
    pub fn analytical_derivatives(
        &self,
        x: f64,
        y: f64,
        gamma: f64,
        zero_for_one: bool,
    ) -> Option<(f64, f64, f64)> {
        let r = self.invariant_r(x, y)?;
        let cap_x = r * self.a_hat - x;
        let cap_y = r * self.b_hat - y;
        if zero_for_one {
            let s_sq = self.q_yy * r * r - self.inv_lambda_sq * cap_x * cap_x;
            if s_sq <= 0.0 {
                return None;
            }
            let s = s_sq.sqrt();
            let r0 = gamma * (self.q_xy + cap_x * self.inv_lambda_sq / s) / self.q_yy;
            let r1 = -gamma * gamma * r * r * self.inv_lambda_sq / (s * s * s);
            let r2 = gamma * gamma * gamma * 3.0 * r * r * cap_x * self.inv_lambda_sq
                * self.inv_lambda_sq
                / (s * s * s * s * s);
            Some((r0.max(0.0), r1, r2))
        } else {
            let s_sq = self.q_xx * r * r - self.inv_lambda_sq * cap_y * cap_y;
            if s_sq <= 0.0 {
                return None;
            }
            let s = s_sq.sqrt();
            let r0 = gamma * (self.q_xy + cap_y * self.inv_lambda_sq / s) / self.q_xx;
            let r1 = -gamma * gamma * r * r * self.inv_lambda_sq / (s * s * s);
            let r2 = gamma * gamma * gamma * 3.0 * r * r * cap_y * self.inv_lambda_sq
                * self.inv_lambda_sq
                / (s * s * s * s * s);
            Some((r0.max(0.0), r1, r2))
        }
    }
}

/// Mathematical invariant family inside a Balancer V3 Vault pool.
#[derive(Clone, Debug)]
pub enum BalancerV3Kind {
    Weighted {
        weights: Vec<f64>,
        max_in_ratio: f64,
    },
    Stable {
        amp: u64,
    },
    GyroEclp(GyroEclpParams),
}

/// Deterministic model of a Balancer V3 Vault pool (Weighted, Stable, or Gyro E-CLP) with
/// optional ERC-4626 boosted buffer endpoint wrapping.
#[derive(Clone, Debug)]
pub struct BalancerV3Pool {
    meta: PoolMetadata,
    vault: [u8; 20],
    pool_address: [u8; 20],
    /// Pool-internal tokens (may be ERC-4626 wrapped shares).
    pool_tokens: Vec<TokenInfo>,
    /// Optional per-token ERC-4626 wrapper exposing the underlying asset as an external endpoint.
    wrappers: Vec<Option<Erc4626EndpointWrapper>>,
    /// Per-token live rate multiplier (`1.0` for standard ERC-20s, or rate-provider value).
    token_rates: Vec<f64>,
    /// Live pool balances in pool-internal raw token atoms.
    balances: Vec<u128>,
    /// Swap fee fraction in `[0.0, 1.0)` (from `getStaticSwapFeePercentage`, 1e18 scaled).
    swap_fee: f64,
    kind: BalancerV3Kind,
    base_gas: u64,
    gas_per_wrap: u64,
    ready: bool,
    last_block: u64,
}

impl BalancerV3Pool {
    pub fn with_gas_model(mut self, base_gas: u64, gas_per_wrap: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_wrap = gas_per_wrap;
        self
    }

    fn swap_gas(&self, wrap_in: bool, wrap_out: bool) -> u64 {
        self.base_gas.saturating_add(
            self.gas_per_wrap
                .saturating_mul(u64::from(wrap_in) + u64::from(wrap_out)),
        )
    }
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    /// Creates a Balancer V3 Weighted pool.
    #[allow(clippy::too_many_arguments)]
    pub fn new_weighted(
        vault: [u8; 20],
        pool_address: [u8; 20],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        weights: Vec<f64>,
        swap_fee: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if tokens.len() < 2 || tokens.len() != weights.len() {
            bail!("BalancerV3 weighted pool requires >= 2 tokens with matching weights");
        }
        if weights.iter().any(|w| !w.is_finite() || *w <= 0.0) {
            bail!("BalancerV3 weights must be positive and finite");
        }
        Self::new_inner(
            vault,
            pool_address,
            VenueKind::BalancerV3,
            label,
            tokens,
            swap_fee,
            BalancerV3Kind::Weighted {
                weights,
                max_in_ratio: 0.30,
            },
            update_mode,
        )
    }

    /// Creates a Balancer V3 Stable pool (`amp` = unscaled amplification parameter `A`).
    #[allow(clippy::too_many_arguments)]
    pub fn new_stable(
        vault: [u8; 20],
        pool_address: [u8; 20],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        amp: u64,
        swap_fee: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if tokens.len() < 2 || tokens.len() > 8 {
            bail!("BalancerV3 stable pool supports 2..=8 tokens");
        }
        Self::new_inner(
            vault,
            pool_address,
            VenueKind::BalancerV3,
            label,
            tokens,
            swap_fee,
            BalancerV3Kind::Stable { amp: amp.max(1) },
            update_mode,
        )
    }

    /// Creates a Balancer V3 Gyro E-CLP 2-token elliptic concentrated-liquidity pool.
    #[allow(clippy::too_many_arguments)]
    pub fn new_gyro_eclp(
        vault: [u8; 20],
        pool_address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        params: GyroEclpParams,
        swap_fee: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        Self::new_inner(
            vault,
            pool_address,
            VenueKind::GyroEclp,
            label,
            vec![token0, token1],
            swap_fee,
            BalancerV3Kind::GyroEclp(params),
            update_mode,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        vault: [u8; 20],
        pool_address: [u8; 20],
        venue_kind: VenueKind,
        label: impl Into<String>,
        pool_tokens: Vec<TokenInfo>,
        swap_fee: f64,
        kind: BalancerV3Kind,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        let mut pool_id = [0u8; 32];
        pool_id[12..32].copy_from_slice(&pool_address);
        let meta = PoolMetadata::new(
            PoolKey::Singleton {
                manager: vault,
                pool_id,
            },
            venue_kind,
            label,
            pool_tokens.clone(),
        )
        .with_subscribed_addresses(vec![vault, pool_address])
        .with_subscribed_topics(vec![
            *TOPIC_BALV3_SWAP,
            *TOPIC_BALV3_LIQUIDITY_ADDED,
            *TOPIC_BALV3_LIQUIDITY_REMOVED,
        ])
        .with_update_mode(update_mode);
        let n = pool_tokens.len();
        Ok(Self {
            meta,
            vault,
            pool_address,
            pool_tokens,
            wrappers: vec![None; n],
            token_rates: vec![1.0; n],
            balances: vec![0; n],
            swap_fee: swap_fee.clamp(0.0, 0.999_999),
            kind,
            base_gas: 320_000,
            gas_per_wrap: 45_000,
            ready: false,
            last_block: 0,
        })
    }

    /// Attaches an ERC-4626 boosted wrapper on pool token index `idx`, exposing `underlying_token`
    /// as an additional tradable endpoint in `PoolMetadata`.
    pub fn with_erc4626_wrapper(
        mut self,
        idx: usize,
        wrapper: Erc4626EndpointWrapper,
    ) -> Result<Self> {
        if idx >= self.pool_tokens.len() {
            bail!("BalancerV3 wrapper index {idx} out of range");
        }
        if wrapper.wrapped_token != self.pool_tokens[idx].address {
            bail!("ERC-4626 wrapper token does not match pool token[{idx}]");
        }
        if wrapper.assets_per_share_wad == 0 {
            bail!("ERC-4626 wrapper rate must be positive");
        }
        self.wrappers[idx] = Some(wrapper);
        // Replace exposed endpoint token metadata with underlying so VenueStore indexes it!
        self.meta.tokens[idx] = TokenInfo::new(wrapper.underlying_token, wrapper.underlying_decimals);
        Ok(self)
    }

    pub fn with_token_rates(mut self, rates: Vec<f64>) -> Result<Self> {
        if rates.len() != self.pool_tokens.len() || rates.iter().any(|r| !r.is_finite() || *r <= 0.0)
        {
            bail!("invalid BalancerV3 token rates");
        }
        self.token_rates = rates;
        Ok(self)
    }

    pub fn with_balances(mut self, balances: Vec<u128>, block_number: u64) -> Result<Self> {
        self.set_balances(balances, block_number)?;
        Ok(self)
    }

    pub fn set_balances(&mut self, balances: Vec<u128>, block_number: u64) -> Result<()> {
        if balances.len() != self.pool_tokens.len() {
            bail!("BalancerV3 balance count mismatch");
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
    pub fn swap_fee(&self) -> f64 {
        self.swap_fee
    }

    /// Resolves either the direct pool token OR its registered ERC-4626 underlying asset.
    /// Returns `(pool_idx, endpoint_decimals, uses_wrapper)`.
    fn resolve_endpoint(&self, addr: [u8; 20]) -> Option<(usize, u8, bool)> {
        for (i, tok) in self.pool_tokens.iter().enumerate() {
            if tok.address == addr {
                return Some((i, tok.decimals, false));
            }
            if let Some(w) = self.wrappers[i]
                && w.underlying_token == addr
            {
                return Some((i, w.underlying_decimals, true));
            }
        }
        None
    }

    /// Converts an endpoint human amount into pool-internal scaled human units (`rate * pool_human`),
    /// returning the multiplier `w_in` such that `pool_scaled = w_in * endpoint_human`.
    fn input_scale_factor(&self, idx: usize, uses_wrapper: bool) -> f64 {
        let rate = self.token_rates[idx];
        if uses_wrapper {
            let aps = self.wrappers[idx]
                .map(|w| w.assets_per_share())
                .unwrap_or(1.0);
            if aps > 0.0 { rate / aps } else { 0.0 }
        } else {
            rate
        }
    }

    /// Converts pool-internal scaled human output back to endpoint human units, returning `u_out`
    /// such that `endpoint_human = u_out * pool_scaled`.
    fn output_scale_factor(&self, idx: usize, uses_wrapper: bool) -> f64 {
        let rate = self.token_rates[idx];
        let base = if rate > 0.0 { 1.0 / rate } else { 0.0 };
        if uses_wrapper {
            let aps = self.wrappers[idx]
                .map(|w| w.assets_per_share())
                .unwrap_or(1.0);
            base * aps
        } else {
            base
        }
    }

    /// Scaled human live balances (`balance_human * token_rate`).
    fn scaled_balances_human(&self) -> Vec<f64> {
        self.balances
            .iter()
            .enumerate()
            .map(|(i, &b)| (b as f64) / pow10_f64(self.pool_tokens[i].decimals) * self.token_rates[i])
            .collect()
    }

    /// Internal pool quote in scaled human units (before endpoint unwrapping).
    fn internal_quote_scaled(
        &self,
        i: usize,
        j: usize,
        dx_scaled: f64,
    ) -> Result<(f64, f64, f64, bool)> {
        let scaled = self.scaled_balances_human();
        let gamma = 1.0 - self.swap_fee;
        match &self.kind {
            BalancerV3Kind::Weighted {
                weights,
                max_in_ratio,
            } => {
                let max_in = scaled[i] * *max_in_ratio;
                let consumed = dx_scaled.min(max_in);
                let partial = consumed < dx_scaled;
                let alpha = weights[i] / weights[j];
                let ratio = gamma * consumed / scaled[i];
                let dy = scaled[j] * (-(-alpha * ratio.ln_1p()).exp_m1());
                let base = 1.0 / (1.0 + ratio);
                let marg = alpha * gamma * (scaled[j] / scaled[i]) * base.powf(alpha + 1.0);
                Ok((consumed, dy, marg, partial))
            }
            BalancerV3Kind::Stable { amp } => {
                let dx_net = dx_scaled * gamma;
                let dy = stableswap_out_f64(&scaled, i, j, dx_net, *amp)?;
                let mut post = scaled.clone();
                post[i] += dx_net;
                post[j] = (post[j] - dy).max(1e-12);
                let (post_r0, _, _) = stableswap_derivs_f64(&post, i, j, *amp, gamma)?;
                Ok((dx_scaled, dy, post_r0, false))
            }
            BalancerV3Kind::GyroEclp(params) => {
                let zero_for_one = i == 0 && j == 1;
                let max_net = params.max_net_in(scaled[0], scaled[1], zero_for_one);
                let max_gross = if gamma > 0.0 { max_net / gamma } else { 0.0 };
                let consumed = dx_scaled.min(max_gross);
                let partial = consumed < dx_scaled;
                let dx_net = consumed * gamma;
                let dy = params
                    .calc_out_given_in(scaled[0], scaled[1], dx_net, zero_for_one)
                    .ok_or_else(|| anyhow::anyhow!("Gyro E-CLP invariant evaluation failed"))?;
                let (post_x, post_y) = if zero_for_one {
                    (scaled[0] + dx_net, (scaled[1] - dy).max(0.0))
                } else {
                    ((scaled[0] - dy).max(0.0), scaled[1] + dx_net)
                };
                let post_marg = params
                    .analytical_derivatives(post_x, post_y, gamma, zero_for_one)
                    .map(|(r0, _, _)| r0)
                    .unwrap_or(0.0);
                Ok((consumed, dy, post_marg, partial))
            }
        }
    }

    fn internal_curve_scaled(&self, i: usize, j: usize) -> Result<(f64, f64, f64, f64, f64)> {
        let scaled = self.scaled_balances_human();
        let gamma = 1.0 - self.swap_fee;
        match &self.kind {
            BalancerV3Kind::Weighted {
                weights,
                max_in_ratio,
            } => {
                let alpha = weights[i] / weights[j];
                let r0 = alpha * gamma * (scaled[j] / scaled[i]);
                let beta = gamma / scaled[i];
                let r1 = -(alpha + 1.0) * beta * r0;
                let r2 = (alpha + 1.0) * (alpha + 2.0) * beta * beta * r0;
                Ok((r0, r1, r2, scaled[i] * *max_in_ratio, scaled[j] * *max_in_ratio))
            }
            BalancerV3Kind::Stable { amp } => {
                let (r0, r1, r2) = stableswap_derivs_f64(&scaled, i, j, *amp, gamma)?;
                let max_out = scaled[j];
                let max_in = if r0 > 0.0 { max_out / r0 } else { 0.0 };
                Ok((r0, r1, r2, max_in, max_out))
            }
            BalancerV3Kind::GyroEclp(params) => {
                let zero_for_one = i == 0 && j == 1;
                let (r0, r1, r2) = params
                    .analytical_derivatives(scaled[0], scaled[1], gamma, zero_for_one)
                    .ok_or_else(|| anyhow::anyhow!("Gyro E-CLP derivative evaluation failed"))?;
                let max_net = params.max_net_in(scaled[0], scaled[1], zero_for_one);
                let max_in = if gamma > 0.0 { max_net / gamma } else { 0.0 };
                let max_out = scaled[j];
                Ok((r0, r1, r2, max_in, max_out))
            }
        }
    }
}

/// StableSwap invariant solver in f64 normalized human units (for Balancer V3 Stable pools).
fn stableswap_d_f64(xp: &[f64], amp: u64) -> Option<f64> {
    let n = xp.len() as f64;
    let s: f64 = xp.iter().sum();
    if s <= 0.0 || xp.iter().any(|&x| x <= 0.0) {
        return None;
    }
    let ann = (amp as f64) * n;
    let mut d = s;
    for _ in 0..128 {
        let mut d_p = d;
        for &x in xp {
            d_p = d_p * d / (x * n);
        }
        let d_prev = d;
        d = (ann * s + d_p * n) * d / ((ann - 1.0) * d + (n + 1.0) * d_p);
        if (d - d_prev).abs() <= 1e-13 * d.max(1.0) {
            return Some(d);
        }
    }
    Some(d)
}

fn stableswap_out_f64(xp: &[f64], i: usize, j: usize, dx_net: f64, amp: u64) -> Result<f64> {
    let d = stableswap_d_f64(xp, amp).ok_or_else(|| anyhow::anyhow!("BalancerV3 Stable D failed"))?;
    let n = xp.len() as f64;
    let ann = (amp as f64) * n;
    let x_new = xp[i] + dx_net;
    let mut c = d;
    let mut s_prime = 0.0;
    for (k, &xk) in xp.iter().enumerate() {
        if k == j {
            continue;
        }
        let v = if k == i { x_new } else { xk };
        s_prime += v;
        c = c * d / (v * n);
    }
    c = c * d / (ann * n);
    let b = s_prime + d / ann;
    let mut y = d;
    for _ in 0..128 {
        let y_prev = y;
        y = (y * y + c) / (2.0 * y + b - d);
        if (y - y_prev).abs() <= 1e-13 * y.max(1.0) {
            break;
        }
    }
    Ok((xp[j] - y).max(0.0))
}

fn stableswap_derivs_f64(
    xp: &[f64],
    i: usize,
    j: usize,
    amp: u64,
    gamma: f64,
) -> Result<(f64, f64, f64)> {
    let d = stableswap_d_f64(xp, amp).ok_or_else(|| anyhow::anyhow!("BalancerV3 Stable D failed"))?;
    let n = xp.len() as f64;
    let c1 = (amp as f64) * n;
    let mut prod_other = 1.0f64;
    for (k, &xk) in xp.iter().enumerate() {
        if k != i && k != j {
            prod_other *= xk;
        }
    }
    let k_const = d.powf(n + 1.0) / (n.powf(n) * prod_other);
    let inv_x = 1.0 / xp[i];
    let inv_y = 1.0 / xp[j];
    let k_xy = k_const * inv_x * inv_y;
    let fx = c1 + k_xy * inv_x;
    let fy = c1 + k_xy * inv_y;
    let y1 = -fx / fy;
    let fxx = -2.0 * k_xy * inv_x * inv_x;
    let fxy = -k_xy * inv_x * inv_y;
    let fyy = -2.0 * k_xy * inv_y * inv_y;
    let y2 = -(fxx + 2.0 * fxy * y1 + fyy * y1 * y1) / fy;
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
    // Balancer V3 charges swap fee on input (`dx_net = gamma * dx`):
    // z(x) = y0 - y(gamma * x) => z'(0) = -gamma*y1, z''(0) = -gamma^2*y2, z'''(0) = -gamma^3*y3.
    Ok((-gamma * y1, -gamma * gamma * y2, -gamma * gamma * gamma * y3))
}

impl VenuePool for BalancerV3Pool {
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
            bail!("BalancerV3 pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (i, in_dec, wrap_in) = self
            .resolve_endpoint(req.token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for BalancerV3 pool"))?;
        let (j, out_dec, wrap_out) = self
            .resolve_endpoint(req.token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for BalancerV3 pool"))?;
        if i == j {
            bail!("token_in and token_out resolve to the same pool token");
        }
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let w_in = self.input_scale_factor(i, wrap_in);
        let u_out = self.output_scale_factor(j, wrap_out);
        let dx_h = (req.amount_in_raw as f64) / in_scale;
        let dx_scaled = dx_h * w_in;

        let (consumed_scaled, dy_scaled, post_marg_scaled, partial) =
            self.internal_quote_scaled(i, j, dx_scaled)?;
        let consumed_h = if w_in > 0.0 { consumed_scaled / w_in } else { 0.0 };
        let out_h = dy_scaled * u_out;
        let consumed_raw = if partial {
            (consumed_h * in_scale)
                .floor()
                .clamp(0.0, req.amount_in_raw as f64) as u128
        } else {
            req.amount_in_raw
        };
        let out_raw = (out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        let marginal_rate = post_marg_scaled * w_in * u_out;

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed_raw,
            amount_out_raw: out_raw,
            effective_rate: if consumed_h > 0.0 {
                ((out_raw as f64) / out_scale) / ((consumed_raw as f64) / in_scale)
            } else {
                0.0
            },
            marginal_rate: marginal_rate.max(0.0),
            fee_bps: self.swap_fee * 10_000.0,
            gas_estimate: self.swap_gas(wrap_in, wrap_out),
            steps_crossed: 0,
            partial_fill: partial,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!("BalancerV3 pool '{}' is not initialized", self.meta.label);
        }
        let (i, in_dec, wrap_in) = self
            .resolve_endpoint(token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for BalancerV3 pool"))?;
        let (j, out_dec, wrap_out) = self
            .resolve_endpoint(token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for BalancerV3 pool"))?;
        if i == j {
            bail!("token_in and token_out must differ");
        }
        let w_in = self.input_scale_factor(i, wrap_in);
        let u_out = self.output_scale_factor(j, wrap_out);
        let (r0_s, r1_s, r2_s, max_in_s, max_out_s) = self.internal_curve_scaled(i, j)?;
        // Chain rule for g(x) = u_out * f(w_in * x):
        let r0 = u_out * w_in * r0_s;
        let r1 = u_out * w_in * w_in * r1_s;
        let r2 = u_out * w_in * w_in * w_in * r2_s;
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let max_in_h = if w_in > 0.0 { max_in_s / w_in } else { 0.0 };
        let max_out_h = max_out_s * u_out;
        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: (max_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
            max_input_human: max_in_h,
            max_output_raw: (max_out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
            input_decimals: in_dec,
            output_decimals: out_dec,
            gas_base: self.swap_gas(wrap_in, wrap_out),
            gas_per_step: 0,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let curve = self.curve(token_in, token_out, ctx)?;
        let out_scale = pow10_f64(curve.output_decimals);
        let vr_in = if curve.r1 < 0.0 && curve.r0 > 0.0 {
            (-2.0 * curve.r0 / curve.r1).max(curve.max_input_human)
        } else {
            curve.max_input_human
        };
        Ok(PoolCapacity {
            max_input_raw: curve.max_input_raw,
            max_input_human: curve.max_input_human,
            max_output_raw: curve.max_output_raw,
            max_output_human: (curve.max_output_raw as f64) / out_scale,
            virtual_reserve_in: vr_in,
            virtual_reserve_out: vr_in * curve.r0,
            spot_rate: curve.r0,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.vault {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        let pool_topic = encode_address_word(self.pool_address);
        if log.topics.get(1) != Some(&pool_topic) {
            return VenueDeltaOutcome::Ignored;
        }
        if topic0 == *TOPIC_BALV3_SWAP {
            // Swap(address indexed pool, IERC20 indexed tokenIn, IERC20 indexed tokenOut,
            //      uint256 amountIn, uint256 amountOut, uint256 swapFeePercentage, uint256 swapFeeAmount)
            let (Some(ti_t), Some(to_t)) = (log.topics.get(2), log.topics.get(3)) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed BalancerV3 Swap topics");
            };
            let mut ti = [0u8; 20];
            let mut to = [0u8; 20];
            ti.copy_from_slice(&ti_t[12..32]);
            to.copy_from_slice(&to_t[12..32]);
            let Some(i) = self.pool_tokens.iter().position(|t| t.address == ti) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("unknown BalancerV3 Swap tokenIn");
            };
            let Some(j) = self.pool_tokens.iter().position(|t| t.address == to) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("unknown BalancerV3 Swap tokenOut");
            };
            let (Some(amt_in), Some(amt_out), Some(fee_wad)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed BalancerV3 Swap data");
            };
            self.balances[i] = self.balances[i].saturating_add(amt_in);
            self.balances[j] = self.balances[j].saturating_sub(amt_out);
            if fee_wad < WAD_U128 {
                self.swap_fee = (fee_wad as f64) / WAD_F64;
            }
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }
        if topic0 == *TOPIC_BALV3_LIQUIDITY_ADDED || topic0 == *TOPIC_BALV3_LIQUIDITY_REMOVED {
            // IVaultEvents:
            // LiquidityAdded/Removed(address indexed pool, address indexed liquidityProvider,
            //                        Add/RemoveLiquidityKind indexed kind, uint256 totalSupply,
            //                        uint256[] amountsAdded/RemovedRaw, uint256[] swapFeeAmountsRaw)
            // `kind` is indexed (`topics[3]`), so `log.data` layout is:
            //   word 0 (offset 0):  totalSupply
            //   word 1 (offset 32): byte offset of `amountsAddedRaw` / `amountsRemovedRaw`
            //   word 2 (offset 64): byte offset of `swapFeeAmountsRaw`
            let Some(arr_off) = read_abi_u256(&log.data, 32)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok())
            else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed BalancerV3 liquidity offset");
            };
            let Some(len) = read_abi_u256(&log.data, arr_off)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok())
            else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed BalancerV3 liquidity len");
            };
            if len != self.balances.len() {
                return VenueDeltaOutcome::NeedsRpcRefresh("BalancerV3 liquidity count mismatch");
            }
            let added = topic0 == *TOPIC_BALV3_LIQUIDITY_ADDED;
            for (k, slot) in self.balances.iter_mut().enumerate().take(len) {
                let Some(amt) = read_abi_u256(&log.data, arr_off + 32 + k * 32)
                    .and_then(U256::to_u128_checked)
                else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("BalancerV3 liquidity element decode");
                };
                *slot = if added {
                    (*slot).saturating_add(amt)
                } else {
                    (*slot).saturating_sub(amt)
                };
            }
            self.ready = self.balances.iter().all(|&b| b > 0);
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::LiquidityChange),
            };
        }
        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let mut specs = Vec::with_capacity(2 + self.wrappers.len());
        let mut bal_cd = Vec::with_capacity(36);
        bal_cd.extend_from_slice(&*SEL_BALV3_LIVE_BALANCES);
        bal_cd.extend_from_slice(&encode_address_word(self.pool_address));
        specs.push(RpcCallSpec {
            tag: RPC_TAG_BALV3_LIVE_BALANCES,
            to: self.vault,
            calldata: bal_cd,
        });

        let mut fee_cd = Vec::with_capacity(36);
        fee_cd.extend_from_slice(&*SEL_BALV3_SWAP_FEE);
        fee_cd.extend_from_slice(&encode_address_word(self.pool_address));
        specs.push(RpcCallSpec {
            tag: RPC_TAG_BALV3_SWAP_FEE,
            to: self.vault,
            calldata: fee_cd,
        });

        for (i, wrap_opt) in self.wrappers.iter().enumerate() {
            if let Some(w) = wrap_opt {
                let one_share = 10u128.pow(u32::from(w.wrapped_decimals));
                let mut cd = Vec::with_capacity(36);
                cd.extend_from_slice(&*SEL_ERC4626_PREVIEW_REDEEM);
                cd.extend_from_slice(&U256::from_u128(one_share).to_be_bytes());
                specs.push(RpcCallSpec {
                    tag: RPC_TAG_BALV3_WRAP_RATE_BASE + i as u32,
                    to: w.wrapped_token,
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
        let mut changed = false;
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_BALV3_SWAP_FEE)
            && let Some(fee_wad) = read_abi_u256(data, 0).and_then(U256::to_u128_checked)
            && fee_wad < WAD_U128
        {
            let next_fee = (fee_wad as f64) / WAD_F64;
            if (next_fee - self.swap_fee).abs() > 1e-12 {
                self.swap_fee = next_fee;
                changed = true;
            }
        }
        for (i, wrap_opt) in self.wrappers.iter_mut().enumerate() {
            let Some(w) = wrap_opt else {
                continue;
            };
            let tag = RPC_TAG_BALV3_WRAP_RATE_BASE + i as u32;
            if let Some((_, data)) = responses.iter().find(|(t, _)| *t == tag) {
                let assets_raw = read_abi_u256(data, 0)
                    .ok_or_else(|| anyhow::anyhow!("invalid ERC-4626 previewRedeem[{i}]"))?;
                // Scale raw assets per 1 whole share to human-assets per human-share WAD.
                let asset_scale = 10u128.pow(u32::from(w.underlying_decimals));
                let wad = assets_raw
                    .mul_div(U256::from_u128(WAD_U128), U256::from_u128(asset_scale))
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("ERC-4626 wrapper rate overflow"))?;
                if wad == 0 {
                    bail!("zero ERC-4626 previewRedeem rate for token[{i}]");
                }
                if w.assets_per_share_wad != wad {
                    w.assets_per_share_wad = wad;
                    changed = true;
                }
            }
        }
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_BALV3_LIVE_BALANCES)
        {
            let off = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid BalancerV3 balances offset"))?;
            let len = read_abi_u256(data, off)
                .and_then(U256::to_u128_checked)
                .and_then(|v| usize::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid BalancerV3 balances len"))?;
            if len != self.pool_tokens.len() {
                bail!("BalancerV3 getCurrentLiveBalances length mismatch");
            }
            // `IVaultExtension.getCurrentLiveBalances` returns 18-decimal, rate-adjusted live
            // balances (`raw * 10^(18 - decimals) * token_rate`). Convert back to raw token atoms
            // so `self.balances` stays consistent with raw `Swap`/`LiquidityAdded` event deltas
            // and `scaled_balances_human()` does not double-scale.
            let mut next = Vec::with_capacity(len);
            for k in 0..len {
                let live_scaled18 = read_abi_u256(data, off + 32 + k * 32)
                    .ok_or_else(|| anyhow::anyhow!("invalid BalancerV3 live balance[{k}]"))?;
                let rate = self.token_rates[k];
                let unrated18 = if (rate - 1.0).abs() <= 1e-12 {
                    live_scaled18
                } else {
                    let rate_wad = (rate * WAD_F64).round().clamp(1.0, u128::MAX as f64) as u128;
                    live_scaled18
                        .mul_div(U256::from_u128(WAD_U128), U256::from_u128(rate_wad))
                        .ok_or_else(|| anyhow::anyhow!("BalancerV3 live balance rate unscale overflow"))?
                };
                let dec = self.pool_tokens[k].decimals;
                let raw = if dec <= 18 {
                    let scale = 10u128.pow(u32::from(18 - dec));
                    unrated18
                        .checked_div(U256::from_u128(scale))
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("BalancerV3 live balance[{k}] overflow"))?
                } else {
                    let scale = 10u128.pow(u32::from(dec - 18));
                    unrated18
                        .checked_mul(U256::from_u128(scale))
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("BalancerV3 live balance[{k}] overflow"))?
                };
                next.push(raw);
            }
            let bal_changed = !self.ready || next != self.balances;
            self.set_balances(next, block.block_number)?;
            changed |= bal_changed;
        }
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready()
            || !responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_BALV3_LIVE_BALANCES)
        {
            return false;
        }
        for (i, w) in self.wrappers.iter().enumerate() {
            if w.is_some()
                && !responses
                    .iter()
                    .any(|(t, _)| *t == RPC_TAG_BALV3_WRAP_RATE_BASE + i as u32)
            {
                return false;
            }
        }
        true
    }
}
