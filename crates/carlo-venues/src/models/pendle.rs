//! Pendle V2 Principal-Token (PT) / Standardized-Yield (SY) AMM & matured-PT redemption model.
//!
//! Faithfully captures both lifecycle regimes of a Pendle V2 market:
//! - **Pre-expiry (`timestamp < expiry && !expired`):** Exact Pendle V2 logit-curve AMM math
//!   (`rate_scalar = scalar_root / time_to_expiry_years`, `exchange_rate = ln(p / (1 - p)) / rate_scalar + rate_anchor`,
//!   time-scaled fee `exp(ln_fee_rate_root * t)`, `MAX_MARKET_PROPORTION = 0.96`, par floor `rate >= 1.0`),
//!   exact `Swap`/`Mint`/`Burn` log reserve updates, and `readState(address)` / `isExpired()` RPC polling.
//! - **Post-expiry (`timestamp >= expiry || expired`):** Disables PT buys (`Token -> PT` fails /
//!   zero capacity) while retaining exact 1:1 matured-PT redemption (`PT -> Token` via SY exchange rate).

use crate::math::{
    U256, WAD_F64, encode_address_word, event_topic, fn_selector, pow10_f64, read_abi_bool,
    read_abi_i128, read_abi_u256,
};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote, numerical_curve_from_quote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_PENDLE_STATE: u32 = 1;
pub const RPC_TAG_PENDLE_EXPIRED: u32 = 2;
pub const RPC_TAG_PENDLE_SY_RATE: u32 = 3;

const SECONDS_PER_YEAR: f64 = 365.0 * 86_400.0;
const MAX_MARKET_PERCENT: u128 = 96;
const MAX_MARKET_PROPORTION: f64 = MAX_MARKET_PERCENT as f64 / 100.;

pub static TOPIC_PENDLE_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(address,address,int256,int256,uint256,uint256)")
});
pub static TOPIC_PENDLE_MINT: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Mint(address,uint256,uint256,uint256)"));
pub static TOPIC_PENDLE_BURN: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Burn(address,address,uint256,uint256,uint256)"));
pub static SEL_PENDLE_READ_STATE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("readState(address)"));
pub static SEL_PENDLE_IS_EXPIRED: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("isExpired()"));
pub static SEL_SY_EXCHANGE_RATE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("exchangeRate()"));

/// Core onchain Pendle V2 `MarketState` parameters.
#[derive(Clone, Copy, Debug)]
pub struct PendleMarketState {
    pub total_pt: u128,
    pub total_sy: u128,
    pub total_lp: u128,
    /// `scalarRoot` in `1e18` WAD (e.g. `50e18`).
    pub scalar_root_wad: u128,
    /// `initialAnchor` in `1e18` WAD (e.g. `1.05e18`).
    pub initial_anchor_wad: u128,
    /// `lnFeeRateRoot` in `1e18` WAD (e.g. `2e15` ≈ 20 bps/year).
    pub ln_fee_rate_root_wad: u128,
    /// Last annualized `lnImpliedRate` in `1e18` WAD (used to compute continuous `rateAnchor`).
    pub last_ln_implied_rate_wad: u128,
    /// Market maturity unix timestamp in seconds.
    pub expiry: u64,
    /// SY `exchangeRate()` in `1e18` WAD (underlying asset units per 1 SY).
    pub sy_index_wad: u128,
    /// Whether the market has expired onchain.
    pub expired: bool,
}

/// Deterministic Pendle V2 PT <-> underlying ERC-20 market model.
#[derive(Clone, Debug)]
pub struct PendleMarketPool {
    meta: PoolMetadata,
    pt: TokenInfo,
    underlying: TokenInfo,
    sy_address: [u8; 20],
    router_address: [u8; 20],
    state: PendleMarketState,
    /// Current chain unix timestamp in seconds (updated from `BlockContext.timestamp`).
    current_timestamp: u64,
    /// Conversion factor from human `underlying` -> human `SY` (`1.0` when `underlying` is SY's
    /// direct asset at 1:1; adjust when depositing/redeeming through a non-1:1 SY token).
    token_to_sy_rate: f64,
    sy_to_token_rate: f64,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl PendleMarketPool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        market: [u8; 20],
        sy_address: [u8; 20],
        router_address: [u8; 20],
        label: impl Into<String>,
        pt: TokenInfo,
        underlying: TokenInfo,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if pt.address == underlying.address {
            bail!("PendleMarketPool PT and underlying token must differ");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(market),
            VenueKind::Pendle,
            label,
            vec![pt, underlying],
        )
        .with_subscribed_topics(vec![
            *TOPIC_PENDLE_SWAP,
            *TOPIC_PENDLE_MINT,
            *TOPIC_PENDLE_BURN,
        ])
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            pt,
            underlying,
            sy_address,
            router_address,
            state: PendleMarketState {
                total_pt: 0,
                total_sy: 0,
                total_lp: 0,
                scalar_root_wad: 0,
                initial_anchor_wad: 0,
                ln_fee_rate_root_wad: 0,
                last_ln_implied_rate_wad: 0,
                expiry: 0,
                sy_index_wad: 1_000_000_000_000_000_000,
                expired: false,
            },
            current_timestamp: 0,
            token_to_sy_rate: 1.0,
            sy_to_token_rate: 1.0,
            base_gas: 1_100_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_state(
        mut self,
        state: PendleMarketState,
        current_timestamp: u64,
        block_number: u64,
    ) -> Self {
        self.set_state(state, current_timestamp, block_number);
        self
    }

    pub fn with_sy_token_rates(mut self, token_to_sy: f64, sy_to_token: f64) -> Result<Self> {
        if !(token_to_sy.is_finite()
            && sy_to_token.is_finite()
            && token_to_sy > 0.0
            && sy_to_token > 0.0)
        {
            bail!("Pendle SY conversion rates must be positive and finite");
        }
        self.token_to_sy_rate = token_to_sy;
        self.sy_to_token_rate = sy_to_token;
        Ok(self)
    }

    pub fn set_state(
        &mut self,
        state: PendleMarketState,
        current_timestamp: u64,
        block_number: u64,
    ) {
        self.state = state;
        if current_timestamp > 0 {
            self.current_timestamp = current_timestamp;
        }
        self.ready = state.sy_index_wad > 0
            && (self.is_expired_now()
                || (state.total_pt > 0 && state.total_sy > 0 && state.scalar_root_wad > 0));
        self.last_block = block_number;
    }

    pub fn set_timestamp(&mut self, timestamp: u64) {
        self.current_timestamp = timestamp;
    }

    #[inline]
    pub fn state(&self) -> &PendleMarketState {
        &self.state
    }

    #[inline]
    pub fn is_expired_now(&self) -> bool {
        self.is_expired_at(self.current_timestamp)
    }

    #[inline]
    pub fn is_expired_at(&self, timestamp: u64) -> bool {
        let effective_ts = timestamp.max(self.current_timestamp);
        self.state.expired || (self.state.expiry > 0 && effective_ts >= self.state.expiry)
    }

    /// Returns `true` when selling `PT -> underlying`, `false` when buying `PT` with `underlying`.
    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.pt.address && token_out == self.underlying.address {
            Ok(true)
        } else if token_in == self.underlying.address && token_out == self.pt.address {
            Ok(false)
        } else {
            bail!("pair not supported by PendleMarketPool '{}'", self.meta.label);
        }
    }

    /// Computes `(rate_scalar, rate_anchor, fee_rate, total_pt_h, total_asset_h)` for pre-expiry AMM.
    fn pre_expiry_params_at(&self, timestamp: u64) -> Result<(f64, f64, f64, f64, f64)> {
        let effective_ts = timestamp.max(self.current_timestamp);
        if self.is_expired_at(effective_ts) {
            bail!("Pendle market is expired");
        }
        let t_sec = self.state.expiry.saturating_sub(effective_ts);
        if t_sec == 0 {
            bail!("Pendle market has zero time to expiry");
        }
        let t_years = (t_sec as f64) / SECONDS_PER_YEAR;
        let scalar_root = (self.state.scalar_root_wad as f64) / WAD_F64;
        let rate_scalar = scalar_root / t_years;
        let ln_fee_root = (self.state.ln_fee_rate_root_wad as f64) / WAD_F64;
        let fee_rate = (ln_fee_root * t_years).exp().max(1.0);

        let pt_scale = pow10_f64(self.pt.decimals);
        let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
        let total_pt_h = (self.state.total_pt as f64) / pt_scale;
        let total_sy_h = (self.state.total_sy as f64) / pt_scale;
        let total_asset_h = total_sy_h * sy_index;
        if total_pt_h <= 0.0 || total_asset_h <= 0.0 {
            bail!("Pendle market has empty reserves");
        }
        let p0 = total_pt_h / (total_pt_h + total_asset_h);
        let logit0 = (p0 / (1.0 - p0)).ln();
        let rate_anchor = if self.state.last_ln_implied_rate_wad > 0 {
            let ln_imp = (self.state.last_ln_implied_rate_wad as f64) / WAD_F64;
            let last_exchange_rate = (ln_imp * t_years).exp();
            last_exchange_rate - logit0 / rate_scalar
        } else {
            (self.state.initial_anchor_wad as f64) / WAD_F64
        };
        Ok((rate_scalar, rate_anchor, fee_rate, total_pt_h, total_asset_h))
    }

    /// Pre-fee exchange rate (PT per asset) for trade changing pool PT by `-net_pt_to_account`.
    #[inline]
    fn trade_exchange_rate(
        net_pt_to_account: f64,
        total_pt: f64,
        total_asset: f64,
        rate_scalar: f64,
        rate_anchor: f64,
    ) -> Option<f64> {
        let total = total_pt + total_asset;
        let new_pt = total_pt - net_pt_to_account;
        if new_pt <= 0.0 || total <= 0.0 {
            return None;
        }
        let prop = new_pt / total;
        if prop <= 0.0 || prop > MAX_MARKET_PROPORTION {
            return None;
        }
        let rate = (prop / (1.0 - prop)).ln() / rate_scalar + rate_anchor;
        if rate.is_finite() && rate >= 1.0 {
            Some(rate)
        } else {
            None
        }
    }

    /// Computes exact human `underlying_out` for selling `pt_in_h` human PT pre-expiry.
    fn sell_pt_human(&self, pt_in_h: f64, timestamp: u64) -> Result<(f64, f64, f64)> {
        let (rate_scalar, rate_anchor, fee_rate, total_pt_h, total_asset_h) =
            self.pre_expiry_params_at(timestamp)?;
        let rate = Self::trade_exchange_rate(
            -pt_in_h,
            total_pt_h,
            total_asset_h,
            rate_scalar,
            rate_anchor,
        )
        .ok_or_else(|| anyhow::anyhow!("Pendle PT sell exceeds MAX_MARKET_PROPORTION"))?;
        let eff_rate = rate * fee_rate;
        let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
        let asset_out_h = pt_in_h / eff_rate;
        let sy_out_h = asset_out_h / sy_index;
        let token_out_h = sy_out_h * self.sy_to_token_rate;
        let fee_bps = (1.0 - 1.0 / fee_rate) * 10_000.0;

        // Instantaneous marginal rate dy/dx at pt_in_h.
        let eps = (pt_in_h * 1e-6).max(1e-9);
        let marg = Self::trade_exchange_rate(
            -(pt_in_h + eps),
            total_pt_h,
            total_asset_h,
            rate_scalar,
            rate_anchor,
        )
        .map(|r2| {
            let out2 = ((pt_in_h + eps) / (r2 * fee_rate)) / sy_index * self.sy_to_token_rate;
            ((out2 - token_out_h) / eps).max(0.0)
        })
        .unwrap_or(0.0);
        Ok((token_out_h, marg, fee_bps))
    }

    // Solve the same after-fee par boundary for sizing and quoting. Work
    // in token units so the last feasible amount is rounded down.
    fn largest_input(mut hi: u128, fits: impl Fn(u128) -> bool) -> u128 {
        let mut lo = 0;
        while hi > lo {
            let mid = lo + (hi - lo).div_ceil(2);
            if fits(mid) {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        lo
    }

    fn asset_input(&self, token_in_h: f64, sy_index: f64) -> f64 {
        token_in_h * self.token_to_sy_rate * sy_index
    }

    #[inline]
    fn max_pt_buy(&self, price: impl Fn(f64) -> Option<f64>) -> (f64, f64) {
        let scale = pow10_f64(self.pt.decimals);
        let mut lo = 0u128;
        let mut hi = self.state.total_pt.saturating_sub(1);
        let mut asset = 0.0;
        while hi > lo {
            let mid = lo + (hi - lo).div_ceil(2);
            if let Some(value) = price(mid as f64 / scale) {
                lo = mid;
                asset = value;
            } else {
                hi = mid - 1;
            }
        }
        (lo as f64 / scale, asset)
    }

    fn buy_pt_human(&self, token_in_h: f64, timestamp: u64) -> Result<(f64, f64, f64)> {
        let (rate_scalar, rate_anchor, fee_rate, total_pt_h, total_asset_h) =
            self.pre_expiry_params_at(timestamp)?;
        let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
        let asset_in_h = self.asset_input(token_in_h, sy_index);
        let fee_bps = (1.0 - 1.0 / fee_rate) * 10_000.0;

        let mut lo = 0.0f64;
        let asset_needed = |pt_out: f64| -> Option<f64> {
            let rate = Self::trade_exchange_rate(
                pt_out,
                total_pt_h,
                total_asset_h,
                rate_scalar,
                rate_anchor,
            )?;
            let eff_rate = rate / fee_rate;
            if eff_rate < 1.0 {
                return None;
            }
            Some(pt_out / eff_rate)
        };
        // Locate upper feasible pt_out bound where eff_rate >= 1.0.
        let (mut hi, max_asset) = self.max_pt_buy(asset_needed);
        if hi <= 0.0 || asset_in_h > max_asset {
            bail!("Pendle PT buy exceeds market PT liquidity or par bound");
        }

        for _ in 0..64 {
            let mid = 0.5 * (lo + hi);
            match asset_needed(mid) {
                Some(needed) if needed <= asset_in_h => lo = mid,
                _ => hi = mid,
            }
            if (hi - lo) <= 1e-13 * hi.max(1.0) {
                break;
            }
        }
        let pt_out_h = if asset_in_h == max_asset { hi } else { lo };
        let eps = (pt_out_h * 1e-6).max(1e-9);
        let marg = asset_needed(pt_out_h + eps)
            .map(|a2| {
                let da = a2 - asset_in_h;
                if da > 0.0 {
                    (eps / da) * self.token_to_sy_rate * sy_index
                } else {
                    0.0
                }
            })
            .unwrap_or(0.0);
        Ok((pt_out_h, marg, fee_bps))
    }
}

impl VenuePool for PendleMarketPool {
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
        blank.state = PendleMarketState {
            total_pt: 0,
            total_sy: 0,
            total_lp: 0,
            scalar_root_wad: 0,
            initial_anchor_wad: 0,
            ln_fee_rate_root_wad: 0,
            last_ln_implied_rate_wad: 0,
            expiry: 0,
            sy_index_wad: 1_000_000_000_000_000_000,
            expired: false,
        };
        blank.current_timestamp = 0;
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
            bail!("PendleMarketPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let sell_pt = self.resolve_dir(req.token_in, req.token_out)?;
        let (in_dec, out_dec) = if sell_pt {
            (self.pt.decimals, self.underlying.decimals)
        } else {
            (self.underlying.decimals, self.pt.decimals)
        };
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let x_h = (req.amount_in_raw as f64) / in_scale;

        let eval_ts = req.context.timestamp.max(self.current_timestamp);
        if self.is_expired_at(eval_ts) {
            if !sell_pt {
                bail!("Pendle market '{}' is expired; PT buys are disabled", self.meta.label);
            }
            // Post-expiry matured PT redemption: 1 PT -> 1/sy_index SY -> underlying.
            let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
            let rate = (1.0 / sy_index) * self.sy_to_token_rate;
            let out_h = x_h * rate;
            let out_raw = (out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
            if out_raw == 0 {
                bail!("Pendle redemption produced zero output");
            }
            return Ok(VenueQuote {
                amount_in_raw: req.amount_in_raw,
                consumed_in_raw: req.amount_in_raw,
                amount_out_raw: out_raw,
                effective_rate: ((out_raw as f64) / out_scale) / x_h,
                marginal_rate: rate,
                fee_bps: 0.0,
                gas_estimate: self.base_gas,
                steps_crossed: 0,
                partial_fill: false,
            });
        }

        let (out_h, marginal_rate, fee_bps) = if sell_pt {
            self.sell_pt_human(x_h, eval_ts)?
        } else {
            self.buy_pt_human(x_h, eval_ts)?
        };
        let out_raw = (out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        if out_raw == 0 {
            bail!("Pendle swap produced zero output");
        }
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: ((out_raw as f64) / out_scale) / x_h,
            marginal_rate,
            fee_bps,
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
            bail!("PendleMarketPool '{}' is not initialized", self.meta.label);
        }
        let sell_pt = self.resolve_dir(token_in, token_out)?;
        let eval_ts = ctx.timestamp.max(self.current_timestamp);
        if self.is_expired_at(eval_ts) {
            if !sell_pt {
                return Ok(PoolCurve {
                    r0: 0.0,
                    r1: 0.0,
                    r2: 0.0,
                    max_input_raw: 0,
                    max_input_human: 0.0,
                    max_output_raw: 0,
                    input_decimals: self.underlying.decimals,
                    output_decimals: self.pt.decimals,
                    gas_base: self.base_gas,
                    gas_per_step: 0,
                });
            }
            let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
            let r0 = (1.0 / sy_index) * self.sy_to_token_rate;
            let cap = self.capacity(token_in, token_out, ctx)?;
            return Ok(PoolCurve {
                r0,
                r1: 0.0,
                r2: 0.0,
                max_input_raw: cap.max_input_raw,
                max_input_human: cap.max_input_human,
                max_output_raw: cap.max_output_raw,
                input_decimals: self.pt.decimals,
                output_decimals: self.underlying.decimals,
                gas_base: self.base_gas,
                gas_per_step: 0,
            });
        }
        let mut c = numerical_curve_from_quote(self, token_in, token_out, ctx)?;
        c.gas_base = self.base_gas;
        Ok(c)
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        if !self.is_ready() {
            bail!("PendleMarketPool '{}' is not initialized", self.meta.label);
        }
        let sell_pt = self.resolve_dir(token_in, token_out)?;
        let pt_scale = pow10_f64(self.pt.decimals);
        let und_scale = pow10_f64(self.underlying.decimals);
        let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
        let eval_ts = ctx.timestamp.max(self.current_timestamp);

        if self.is_expired_at(eval_ts) {
            if !sell_pt {
                return Ok(PoolCapacity {
                    max_input_raw: 0,
                    max_input_human: 0.0,
                    max_output_raw: 0,
                    max_output_human: 0.0,
                    virtual_reserve_in: 0.0,
                    virtual_reserve_out: 0.0,
                    spot_rate: 0.0,
                });
            }
            let r0 = (1.0 / sy_index) * self.sy_to_token_rate;
            let max_in_raw = self.state.total_pt.max(10u128.pow(u32::from(self.pt.decimals)));
            let max_in_h = (max_in_raw as f64) / pt_scale;
            let max_out_h = max_in_h * r0;
            return Ok(PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: (max_out_h * und_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
                max_output_human: max_out_h,
                virtual_reserve_in: max_in_h,
                virtual_reserve_out: max_out_h,
                spot_rate: r0,
            });
        }

        let (rate_scalar, rate_anchor, fee_rate, total_pt_h, total_asset_h) =
            self.pre_expiry_params_at(eval_ts)?;
        let spot_base =
            Self::trade_exchange_rate(0.0, total_pt_h, total_asset_h, rate_scalar, rate_anchor)
                .ok_or_else(|| anyhow::anyhow!("Pendle spot outside market bounds"))?;
        if sell_pt {
            // Convert SY at the current index before applying the market proportion.
            let asset_raw = carlo_core::wire::mul_div_u128(
                self.state.total_sy,
                self.state.sy_index_wad,
                1_000_000_000_000_000_000,
            );
            let total_raw = self
                .state
                .total_pt
                .checked_add(asset_raw)
                .ok_or_else(|| anyhow::anyhow!("Pendle reserve sum overflow"))?;
            let max_in_raw = carlo_core::wire::mul_div_u128(total_raw, MAX_MARKET_PERCENT, 100)
                .saturating_sub(self.state.total_pt);
            // The integer market bound can round above the floating point model's boundary.
            let fits = |raw| {
                Self::trade_exchange_rate(
                    -(raw as f64 / pt_scale),
                    total_pt_h,
                    total_asset_h,
                    rate_scalar,
                    rate_anchor,
                )
                .is_some()
            };
            let max_in_raw = if fits(max_in_raw) {
                max_in_raw
            } else {
                Self::largest_input(max_in_raw, fits)
            };
            let max_pt_h = max_in_raw as f64 / pt_scale;
            let spot_rate = (1.0 / (spot_base * fee_rate)) / sy_index * self.sy_to_token_rate;
            let max_out_h = self.sell_pt_human(max_pt_h, eval_ts)?.0;
            Ok(PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_pt_h,
                max_output_raw: (max_out_h * und_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
                max_output_human: max_out_h,
                virtual_reserve_in: total_pt_h,
                virtual_reserve_out: total_asset_h / sy_index * self.sy_to_token_rate,
                spot_rate,
            })
        } else {
            let (max_pt_out, max_asset) = self.max_pt_buy(|x| {
                let rate = Self::trade_exchange_rate(
                    x,
                    total_pt_h,
                    total_asset_h,
                    rate_scalar,
                    rate_anchor,
                )? / fee_rate;
                (rate >= 1.0).then_some(x / rate)
            });
            let spot_rate = spot_base / fee_rate * self.token_to_sy_rate * sy_index;
            // Search raw units using exactly the conversion and comparison used by buy_pt_human.
            let max_in_raw = if max_pt_out > 0.0 {
                Self::largest_input(u128::MAX, |raw| {
                    self.asset_input(raw as f64 / und_scale, sy_index) <= max_asset
                })
            } else {
                0
            };
            let max_in_h = max_in_raw as f64 / und_scale;
            Ok(PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: (max_pt_out * pt_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
                max_output_human: max_pt_out,
                virtual_reserve_in: total_asset_h / (self.token_to_sy_rate * sy_index),
                virtual_reserve_out: total_pt_h,
                spot_rate,
            })
        }
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if block.timestamp > 0 {
            self.current_timestamp = block.timestamp;
        }
        if topic0 == *TOPIC_PENDLE_SWAP {
            // Swap(address indexed caller, address indexed receiver,
            //      int256 netPtOut, int256 netSyOut, uint256 netSyFee, uint256 netSyToReserve)
            let (Some(net_pt_out), Some(net_sy_out), Some(net_sy_to_res)) = (
                read_abi_i128(&log.data, 0),
                read_abi_i128(&log.data, 32),
                read_abi_u256(&log.data, 96).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Pendle Swap log");
            };
            // Preserve the pre-swap logit anchor while advancing `last_ln_implied_rate_wad` to
            // the post-swap proportion so spot price moves monotonically with the swap.
            let pre_params = self.pre_expiry_params_at(self.current_timestamp).ok();
            self.state.total_pt = apply_signed_out(self.state.total_pt, net_pt_out);
            self.state.total_sy =
                apply_signed_out(self.state.total_sy, net_sy_out).saturating_sub(net_sy_to_res);
            if let Some((rate_scalar, rate_anchor, _, _, _)) = pre_params
                && !self.is_expired_now()
                && self.state.total_pt > 0
                && self.state.total_sy > 0
            {
                let t_years =
                    (self.state.expiry.saturating_sub(self.current_timestamp) as f64)
                        / SECONDS_PER_YEAR;
                if t_years > 0.0 {
                    let pt_scale = pow10_f64(self.pt.decimals);
                    let sy_index = (self.state.sy_index_wad as f64) / WAD_F64;
                    let new_pt_h = (self.state.total_pt as f64) / pt_scale;
                    let new_asset_h = ((self.state.total_sy as f64) / pt_scale) * sy_index;
                    if let Some(new_rate) = Self::trade_exchange_rate(
                        0.0,
                        new_pt_h,
                        new_asset_h,
                        rate_scalar,
                        rate_anchor,
                    ) {
                        let new_ln_imp = new_rate.ln() / t_years;
                        if new_ln_imp.is_finite() && new_ln_imp > 0.0 {
                            self.state.last_ln_implied_rate_wad =
                                (new_ln_imp * WAD_F64).round().clamp(1.0, u128::MAX as f64) as u128;
                        }
                    }
                }
            }
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }
        if topic0 == *TOPIC_PENDLE_MINT {
            // Mint(address indexed receiver, uint256 netLpMinted, uint256 netSyUsed, uint256 netPtUsed)
            let (Some(lp), Some(sy), Some(pt)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Pendle Mint log");
            };
            self.state.total_lp = self.state.total_lp.saturating_add(lp);
            self.state.total_sy = self.state.total_sy.saturating_add(sy);
            self.state.total_pt = self.state.total_pt.saturating_add(pt);
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Mint),
            };
        }
        if topic0 == *TOPIC_PENDLE_BURN {
            // Burn(address indexed receiverSy, address indexed receiverPt,
            //      uint256 netLpBurned, uint256 netSyOut, uint256 netPtOut)
            let (Some(lp), Some(sy), Some(pt)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Pendle Burn log");
            };
            self.state.total_lp = self.state.total_lp.saturating_sub(lp);
            self.state.total_sy = self.state.total_sy.saturating_sub(sy);
            self.state.total_pt = self.state.total_pt.saturating_sub(pt);
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Burn),
            };
        }
        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let market = self.meta.key.primary_address();
        let mut read_state_cd = Vec::with_capacity(36);
        read_state_cd.extend_from_slice(&*SEL_PENDLE_READ_STATE);
        read_state_cd.extend_from_slice(&encode_address_word(self.router_address));
        vec![
            RpcCallSpec {
                tag: RPC_TAG_PENDLE_STATE,
                to: market,
                calldata: read_state_cd,
            },
            RpcCallSpec {
                tag: RPC_TAG_PENDLE_EXPIRED,
                to: market,
                calldata: SEL_PENDLE_IS_EXPIRED.to_vec(),
            },
            RpcCallSpec {
                tag: RPC_TAG_PENDLE_SY_RATE,
                to: self.sy_address,
                calldata: SEL_SY_EXCHANGE_RATE.to_vec(),
            },
        ]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut next = self.state;
        let mut touched = false;
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_PENDLE_STATE) {
            // MarketState static tuple (9 words):
            // 0: int256 totalPt, 1: int256 totalSy, 2: int256 totalLp, 3: address treasury,
            // 4: int256 scalarRoot, 5: uint256 expiry, 6: uint256 lnFeeRateRoot,
            // 7: uint256 reserveFeePercent, 8: uint256 lastLnImpliedRate
            if data.len() < 9 * 32 {
                bail!("invalid Pendle readState() length: {}", data.len());
            }
            next.total_pt = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle totalPt"))?;
            next.total_sy = read_abi_u256(data, 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle totalSy"))?;
            next.total_lp = read_abi_u256(data, 64)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle totalLp"))?;
            next.scalar_root_wad = read_abi_u256(data, 4 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle scalarRoot"))?;
            next.expiry = read_abi_u256(data, 5 * 32)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle expiry"))?;
            next.ln_fee_rate_root_wad = read_abi_u256(data, 6 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle lnFeeRateRoot"))?;
            next.last_ln_implied_rate_wad = read_abi_u256(data, 8 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle lastLnImpliedRate"))?;
            touched = true;
        }
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_PENDLE_EXPIRED) {
            next.expired = read_abi_bool(data, 0)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle isExpired()"))?;
            touched = true;
        }
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_PENDLE_SY_RATE) {
            next.sy_index_wad = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Pendle SY exchangeRate()"))?;
            touched = true;
        }
        if !touched {
            return Ok(false);
        }
        let ts_changed = block.timestamp > 0 && block.timestamp != self.current_timestamp;
        let changed = !self.ready
            || ts_changed
            || next.total_pt != self.state.total_pt
            || next.total_sy != self.state.total_sy
            || next.expired != self.state.expired
            || next.sy_index_wad != self.state.sy_index_wad
            || next.last_ln_implied_rate_wad != self.state.last_ln_implied_rate_wad;
        self.set_state(next, block.timestamp, block.block_number);
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready()
            && responses.iter().any(|(t, _)| *t == RPC_TAG_PENDLE_STATE)
            && responses.iter().any(|(t, _)| *t == RPC_TAG_PENDLE_EXPIRED)
            && responses.iter().any(|(t, _)| *t == RPC_TAG_PENDLE_SY_RATE)
    }
}

#[inline]
fn apply_signed_out(reserve: u128, net_out_to_account: i128) -> u128 {
    if net_out_to_account >= 0 {
        reserve.saturating_sub(net_out_to_account as u128)
    } else {
        reserve.saturating_add(net_out_to_account.unsigned_abs())
    }
}
