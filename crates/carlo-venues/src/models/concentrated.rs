//! Concentrated-liquidity (Uniswap V3 / PancakeSwap V3 / Uniswap V4 singleton) pool model.
//!
//! Tracks exact Q96 `sqrt_price_x96`, active `tick`, active `liquidity`, and an ordered
//! initialized tick map (`BTreeMap<i32, i128>` of `liquidity_net` deltas). Supports multi-tick
//! exact swap stepping, incremental `Swap`/`Mint`/`Burn` (V3) and `Swap`/`ModifyLiquidity` (V4)
//! log updates, `slot0()`/`liquidity()` RPC polling, and analytical `(r0, r1, r2)` derivatives.

use crate::math::{
    MAX_TICK, MIN_TICK, Q96_U128, U256, event_topic, fn_selector, pow10_f64, read_abi_i32,
    read_abi_i128, read_abi_u256, tick_to_sqrt_price_x96,
};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{LazyLock, OnceLock};

pub const RPC_TAG_SLOT0: u32 = 1;
pub const RPC_TAG_LIQUIDITY: u32 = 2;

const FEE_DENOM: u128 = 1_000_000;
const DEFAULT_MAX_TICKS_WALKED: usize = 64;
const GAS_PER_TICK_CROSS: u64 = 30_000;

pub static TOPIC_V3_INITIALIZE: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Initialize(uint160,int24)"));
pub static TOPIC_V3_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(address,address,int256,int256,uint160,uint128,int24)")
});
pub static TOPIC_PANCAKE_V3_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(address,address,int256,int256,uint160,uint128,int24,uint128,uint128)")
});
pub static TOPIC_V3_MINT: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Mint(address,address,int24,int24,uint128,uint256,uint256)")
});
pub static TOPIC_V3_BURN: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Burn(address,int24,int24,uint128,uint256,uint256)"));
pub static TOPIC_V4_INITIALIZE: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Initialize(bytes32,address,address,uint24,int24,address,uint160,int24)")
});
pub static TOPIC_V4_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)")
});
pub static TOPIC_V4_MODIFY_LIQUIDITY: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("ModifyLiquidity(bytes32,address,int24,int24,int256,bytes32)")
});
pub static SEL_SLOT0: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("slot0()"));
pub static SEL_LIQUIDITY: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("liquidity()"));

/// Concentrated-liquidity pool state supporting both standalone V3 and singleton V4 pools.
#[derive(Clone, Debug)]
pub struct ConcentratedLiquidityPool {
    meta: PoolMetadata,
    token0: TokenInfo,
    token1: TokenInfo,
    /// Swap fee in hundredths of a bip (pips: `500` = 5 bps, `3000` = 30 bps).
    fee_pips: u32,
    tick_spacing: i32,
    sqrt_price_x96: U256,
    tick: i32,
    liquidity: u128,
    /// Initialized tick index -> `liquidity_net` added when crossing left-to-right (increasing tick).
    ticks: BTreeMap<i32, i128>,
    base_gas: u64,
    gas_per_tick: u64,
    allow_virtual_depth: bool,
    max_ticks_walked: usize,
    ready: bool,
    last_block: u64,
    /// Per-state lazy caches for `compute_capacity_raw(true)` and `compute_capacity_raw(false)`.
    /// Immutable once committed into an `Arc<dyn VenuePool>` and reset on any state/tick mutation.
    cap_cache_0_to_1: OnceLock<(u128, u128)>,
    cap_cache_1_to_0: OnceLock<(u128, u128)>,
}

impl ConcentratedLiquidityPool {
    pub fn with_gas_model(mut self, base_gas: u64, gas_per_tick: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_tick = gas_per_tick;
        self
    }
    /// Allow a single-range approximation only while no ticks are loaded.
    pub fn with_virtual_depth(mut self, allow: bool) -> Self {
        self.allow_virtual_depth = allow;
        self.invalidate_capacity_cache();
        self
    }
    pub fn uses_virtual_depth(&self) -> bool {
        self.allow_virtual_depth && self.ticks.is_empty()
    }

    /// Creates a standalone Uniswap V3 / Pancake V3 concentrated-liquidity pool.
    pub fn new_v3(
        address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        fee_pips: u32,
        tick_spacing: i32,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::ConcentratedLiquidity,
            label,
            vec![token0, token1],
        )
        .with_subscribed_topics(vec![
            *TOPIC_V3_INITIALIZE,
            *TOPIC_V3_SWAP,
            *TOPIC_PANCAKE_V3_SWAP,
            *TOPIC_V3_MINT,
            *TOPIC_V3_BURN,
        ])
        .with_update_mode(update_mode);
        Self {
            meta,
            token0,
            token1,
            fee_pips: fee_pips.min(999_999),
            tick_spacing: tick_spacing.max(1),
            sqrt_price_x96: U256::ZERO,
            tick: 0,
            liquidity: 0,
            ticks: BTreeMap::new(),
            base_gas: 120_000,
            gas_per_tick: GAS_PER_TICK_CROSS,
            allow_virtual_depth: false,
            max_ticks_walked: DEFAULT_MAX_TICKS_WALKED,
            ready: false,
            last_block: 0,
            cap_cache_0_to_1: OnceLock::new(),
            cap_cache_1_to_0: OnceLock::new(),
        }
    }

    /// Creates a singleton-manager Uniswap V4 concentrated-liquidity pool keyed by `pool_id`.
    #[allow(clippy::too_many_arguments)]
    pub fn new_v4(
        pool_manager: [u8; 20],
        pool_id: [u8; 32],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        fee_pips: u32,
        tick_spacing: i32,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Singleton {
                manager: pool_manager,
                pool_id,
            },
            VenueKind::ConcentratedLiquidity,
            label,
            vec![token0, token1],
        )
        .with_subscribed_topics(vec![
            *TOPIC_V4_INITIALIZE,
            *TOPIC_V4_SWAP,
            *TOPIC_V4_MODIFY_LIQUIDITY,
        ])
        .with_update_mode(update_mode);
        Self {
            meta,
            token0,
            token1,
            fee_pips: fee_pips.min(999_999),
            tick_spacing: tick_spacing.max(1),
            sqrt_price_x96: U256::ZERO,
            tick: 0,
            liquidity: 0,
            ticks: BTreeMap::new(),
            base_gas: 110_000,
            gas_per_tick: 20_000,
            allow_virtual_depth: false,
            max_ticks_walked: DEFAULT_MAX_TICKS_WALKED,
            ready: false,
            last_block: 0,
            cap_cache_0_to_1: OnceLock::new(),
            cap_cache_1_to_0: OnceLock::new(),
        }
    }

    pub fn with_state(
        mut self,
        sqrt_price_x96: U256,
        tick: i32,
        liquidity: u128,
        block_number: u64,
    ) -> Self {
        self.set_state(sqrt_price_x96, tick, liquidity, block_number);
        self
    }

    #[inline]
    fn invalidate_capacity_cache(&mut self) {
        self.cap_cache_0_to_1 = OnceLock::new();
        self.cap_cache_1_to_0 = OnceLock::new();
    }

    pub fn with_ticks(mut self, ticks: impl IntoIterator<Item = (i32, i128)>) -> Self {
        for (t, net) in ticks {
            if net != 0 {
                self.ticks.insert(t, net);
            }
        }
        self.invalidate_capacity_cache();
        self
    }

    pub fn with_max_ticks_walked(mut self, max_ticks: usize) -> Self {
        self.max_ticks_walked = max_ticks;
        self.invalidate_capacity_cache();
        self
    }

    pub fn set_state(
        &mut self,
        sqrt_price_x96: U256,
        tick: i32,
        liquidity: u128,
        block_number: u64,
    ) {
        self.sqrt_price_x96 = sqrt_price_x96;
        self.tick = tick;
        self.liquidity = liquidity;
        self.ready = !sqrt_price_x96.is_zero();
        self.last_block = block_number;
        self.invalidate_capacity_cache();
    }

    pub fn set_tick_net(&mut self, tick: i32, liquidity_net: i128) {
        if liquidity_net == 0 {
            self.ticks.remove(&tick);
        } else {
            self.ticks.insert(tick, liquidity_net);
        }
        self.invalidate_capacity_cache();
    }

    #[inline]
    pub fn sqrt_price_x96(&self) -> U256 {
        self.sqrt_price_x96
    }

    #[inline]
    pub fn tick(&self) -> i32 {
        self.tick
    }

    #[inline]
    pub fn liquidity(&self) -> u128 {
        self.liquidity
    }

    #[inline]
    pub fn fee_pips(&self) -> u32 {
        self.fee_pips
    }

    #[inline]
    pub fn tick_spacing(&self) -> i32 {
        self.tick_spacing
    }

    #[inline]
    pub fn ticks(&self) -> &BTreeMap<i32, i128> {
        &self.ticks
    }

    fn apply_liquidity_delta(&mut self, tick_lower: i32, tick_upper: i32, delta: i128) {
        if delta == 0 {
            return;
        }
        let lower_net = self.ticks.get(&tick_lower).copied().unwrap_or(0).saturating_add(delta);
        self.set_tick_net(tick_lower, lower_net);
        let upper_net = self.ticks.get(&tick_upper).copied().unwrap_or(0).saturating_sub(delta);
        self.set_tick_net(tick_upper, upper_net);
        if self.tick >= tick_lower && self.tick < tick_upper {
            self.liquidity = add_signed_liquidity(self.liquidity, delta);
        }
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(bool, u8, u8)> {
        if token_in == self.token0.address && token_out == self.token1.address {
            Ok((true, self.token0.decimals, self.token1.decimals))
        } else if token_in == self.token1.address && token_out == self.token0.address {
            Ok((false, self.token1.decimals, self.token0.decimals))
        } else {
            bail!(
                "pair not supported by concentrated-liquidity pool '{}'",
                self.meta.label
            );
        }
    }

    /// Simulates an exact-input swap walking initialized ticks deterministically.
    fn simulate_swap(
        &self,
        zero_for_one: bool,
        amount_in_raw: u128,
    ) -> Result<(u128, u128, U256, u32)> {
        let mut remaining = amount_in_raw;
        let mut total_out = 0u128;
        let mut sqrt_p = self.sqrt_price_x96;
        let mut tick = self.tick;
        let mut liq = self.liquidity;
        let mut crossed = 0u32;
        let fee_u128 = u128::from(self.fee_pips);

        for _ in 0..self.max_ticks_walked {
            if remaining == 0 {
                break;
            }
            let next_tick_entry = if zero_for_one {
                self.ticks
                    .range(..=tick)
                    .next_back()
                    .map(|(&t, &net)| (t, net))
            } else {
                self.ticks
                    .range((tick.saturating_add(1))..)
                    .next()
                    .map(|(&t, &net)| (t, net))
            };
            let (target_tick, net_delta, has_boundary) = match next_tick_entry {
                Some((t, net)) => (t, net, true),
                None if !self.uses_virtual_depth() => {
                    // When an initialized tick window is populated, stop at the loaded tick
                    // horizon rather than extrapolating active liquidity to MIN_TICK/MAX_TICK
                    // (staying consistent with `compute_capacity_raw` / `capacity()`).
                    break;
                }
                None => {
                    let bound = if zero_for_one { MIN_TICK } else { MAX_TICK };
                    (bound, 0, false)
                }
            };
            let Some(sqrt_target) = tick_to_sqrt_price_x96(target_tick) else {
                break;
            };

            if liq == 0 {
                if !has_boundary {
                    break;
                }
                sqrt_p = sqrt_target;
                let signed = if zero_for_one { -net_delta } else { net_delta };
                liq = add_signed_liquidity(liq, signed);
                tick = if zero_for_one {
                    target_tick.saturating_sub(1)
                } else {
                    target_tick
                };
                crossed = crossed.saturating_add(1);
                continue;
            }

            let rem_less_fee = U256::from_u128(remaining)
                .mul_div(
                    U256::from_u128(FEE_DENOM - fee_u128),
                    U256::from_u128(FEE_DENOM),
                )
                .unwrap_or(U256::ZERO)
                .to_u128_saturating();

            let max_in_net = if zero_for_one {
                amount0_delta_round_up(sqrt_target, sqrt_p, liq)
            } else {
                amount1_delta_round_up(sqrt_p, sqrt_target, liq)
            };

            if rem_less_fee >= max_in_net && has_boundary {
                // Consume the whole tick interval and cross `target_tick`.
                let out_step = if zero_for_one {
                    amount1_delta_round_down(sqrt_target, sqrt_p, liq)
                } else {
                    amount0_delta_round_down(sqrt_p, sqrt_target, liq)
                };
                let gross_in_step = if fee_u128 == 0 {
                    max_in_net
                } else {
                    U256::from_u128(max_in_net)
                        .mul_div_ceil(
                            U256::from_u128(FEE_DENOM),
                            U256::from_u128(FEE_DENOM - fee_u128),
                        )
                        .map(U256::to_u128_saturating)
                        .unwrap_or(remaining)
                }
                .min(remaining);
                remaining = remaining.saturating_sub(gross_in_step);
                total_out = total_out.saturating_add(out_step);
                sqrt_p = sqrt_target;
                let signed = if zero_for_one { -net_delta } else { net_delta };
                liq = add_signed_liquidity(liq, signed);
                tick = if zero_for_one {
                    target_tick.saturating_sub(1)
                } else {
                    target_tick
                };
                crossed = crossed.saturating_add(1);
            } else {
                // Swap settles inside the current tick interval.
                let eff_in = rem_less_fee.min(max_in_net);
                let next_sqrt_p = if zero_for_one {
                    next_sqrt_price_from_amount0(sqrt_p, liq, eff_in)
                } else {
                    next_sqrt_price_from_amount1(sqrt_p, liq, eff_in)
                };
                let out_step = if zero_for_one {
                    amount1_delta_round_down(next_sqrt_p, sqrt_p, liq)
                } else {
                    amount0_delta_round_down(sqrt_p, next_sqrt_p, liq)
                };
                let consumed_gross = if eff_in == rem_less_fee {
                    remaining
                } else {
                    U256::from_u128(eff_in)
                        .mul_div_ceil(
                            U256::from_u128(FEE_DENOM),
                            U256::from_u128(FEE_DENOM - fee_u128),
                        )
                        .map(U256::to_u128_saturating)
                        .unwrap_or(remaining)
                        .min(remaining)
                };
                remaining = remaining.saturating_sub(consumed_gross);
                total_out = total_out.saturating_add(out_step);
                sqrt_p = next_sqrt_p;
                break;
            }
        }
        let consumed = amount_in_raw.saturating_sub(remaining);
        Ok((consumed, total_out, sqrt_p, crossed))
    }

    #[inline]
    fn cached_capacity_raw(&self, zero_for_one: bool) -> (u128, u128) {
        let slot = if zero_for_one {
            &self.cap_cache_0_to_1
        } else {
            &self.cap_cache_1_to_0
        };
        *slot.get_or_init(|| self.compute_capacity_raw(zero_for_one))
    }

    /// Computes total fillable capacity across initialized ticks (or active virtual reserves if
    /// no tick boundaries are populated).
    fn compute_capacity_raw(&self, zero_for_one: bool) -> (u128, u128) {
        if self.uses_virtual_depth() {
            // Single-range fallback when only slot0 + active liquidity were polled.
            let sp = self.sqrt_price_x96.to_f64() / (Q96_U128 as f64);
            if sp <= 0.0 || self.liquidity == 0 {
                return (0, 0);
            }
            let l = self.liquidity as f64;
            let (in_raw, out_raw) = if zero_for_one {
                (l / sp, l * sp)
            } else {
                (l * sp, l / sp)
            };
            return (
                in_raw.clamp(0.0, u128::MAX as f64) as u128,
                out_raw.clamp(0.0, u128::MAX as f64) as u128,
            );
        }
        let mut total_in = 0u128;
        let mut total_out = 0u128;
        let mut sqrt_p = self.sqrt_price_x96;
        let mut tick = self.tick;
        let mut liq = self.liquidity;
        let fee_u128 = u128::from(self.fee_pips);

        for _ in 0..self.max_ticks_walked {
            let next_tick = if zero_for_one {
                self.ticks
                    .range(..=tick)
                    .next_back()
                    .map(|(&t, &net)| (t, net))
            } else {
                self.ticks
                    .range((tick.saturating_add(1))..)
                    .next()
                    .map(|(&t, &net)| (t, net))
            };
            let Some((target_tick, net_delta)) = next_tick else {
                break;
            };
            let Some(sqrt_target) = tick_to_sqrt_price_x96(target_tick) else {
                break;
            };
            if liq > 0 {
                let net_in = if zero_for_one {
                    amount0_delta_round_up(sqrt_target, sqrt_p, liq)
                } else {
                    amount1_delta_round_up(sqrt_p, sqrt_target, liq)
                };
                let gross_in = U256::from_u128(net_in)
                    .mul_div_ceil(
                        U256::from_u128(FEE_DENOM),
                        U256::from_u128(FEE_DENOM - fee_u128),
                    )
                    .map(U256::to_u128_saturating)
                    .unwrap_or(u128::MAX);
                let step_out = if zero_for_one {
                    amount1_delta_round_down(sqrt_target, sqrt_p, liq)
                } else {
                    amount0_delta_round_down(sqrt_p, sqrt_target, liq)
                };
                total_in = total_in.saturating_add(gross_in);
                total_out = total_out.saturating_add(step_out);
            }
            sqrt_p = sqrt_target;
            let signed = if zero_for_one { -net_delta } else { net_delta };
            liq = add_signed_liquidity(liq, signed);
            tick = if zero_for_one {
                target_tick.saturating_sub(1)
            } else {
                target_tick
            };
        }
        (total_in, total_out)
    }

    fn local_virtual_reserves_human(&self, zero_for_one: bool) -> (f64, f64) {
        let sp = self.sqrt_price_x96.to_f64() / (Q96_U128 as f64);
        if sp <= 0.0 || self.liquidity == 0 {
            return (0.0, 0.0);
        }
        let l = self.liquidity as f64;
        let x0_h = (l / sp) / pow10_f64(self.token0.decimals);
        let x1_h = (l * sp) / pow10_f64(self.token1.decimals);
        if zero_for_one {
            (x0_h, x1_h)
        } else {
            (x1_h, x0_h)
        }
    }
}

impl VenuePool for ConcentratedLiquidityPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && !self.sqrt_price_x96.is_zero()
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        Some(Box::new(Self {
            meta: self.meta.clone(),
            token0: self.token0,
            token1: self.token1,
            fee_pips: self.fee_pips,
            tick_spacing: self.tick_spacing,
            sqrt_price_x96: U256::ZERO,
            tick: 0,
            liquidity: 0,
            ticks: BTreeMap::new(),
            base_gas: self.base_gas,
            gas_per_tick: self.gas_per_tick,
            allow_virtual_depth: self.allow_virtual_depth,
            max_ticks_walked: self.max_ticks_walked,
            ready: false,
            last_block: 0,
            cap_cache_0_to_1: OnceLock::new(),
            cap_cache_1_to_0: OnceLock::new(),
        }))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        false
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!(
                "concentrated-liquidity pool '{}' is not initialized",
                self.meta.label
            );
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (zero_for_one, dec_in, dec_out) = self.resolve_dir(req.token_in, req.token_out)?;
        let (consumed, amount_out, post_sqrt_p, crossed) =
            self.simulate_swap(zero_for_one, req.amount_in_raw)?;
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let x_h = (consumed as f64) / in_scale;
        let y_h = (amount_out as f64) / out_scale;
        let gamma = 1.0 - f64::from(self.fee_pips) / 1_000_000.0;
        let post_sp = post_sqrt_p.to_f64() / (Q96_U128 as f64);
        let raw_price_1_per_0 = post_sp * post_sp;
        let post_marginal = if raw_price_1_per_0 > 0.0 {
            if zero_for_one {
                gamma * raw_price_1_per_0 * (in_scale / out_scale)
            } else {
                gamma * (1.0 / raw_price_1_per_0) * (in_scale / out_scale)
            }
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed,
            amount_out_raw: amount_out,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate: post_marginal,
            fee_bps: f64::from(self.fee_pips) / 100.0,
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(crossed).saturating_mul(self.gas_per_tick)),
            steps_crossed: crossed,
            partial_fill: consumed < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!(
                "concentrated-liquidity pool '{}' is not initialized",
                self.meta.label
            );
        }
        let (zero_for_one, dec_in, dec_out) = self.resolve_dir(token_in, token_out)?;
        let (vr_in, vr_out) = self.local_virtual_reserves_human(zero_for_one);
        let (max_in_raw, max_out_raw) = self.cached_capacity_raw(zero_for_one);
        let in_scale = pow10_f64(dec_in);
        let gamma = 1.0 - f64::from(self.fee_pips) / 1_000_000.0;

        let (r0, r1, r2) = if vr_in > 0.0 && vr_out > 0.0 {
            // Within the active tick range, concentrated liquidity has the exact same rational
            // hyperbolic law y(x) = gamma * vr_out * x / (vr_in + gamma * x).
            let r0 = gamma * vr_out / vr_in;
            let beta = gamma / vr_in;
            (r0, -2.0 * r0 * beta, 6.0 * r0 * beta * beta)
        } else {
            (0.0, 0.0, 0.0)
        };

        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            input_decimals: dec_in,
            output_decimals: dec_out,
            gas_base: self.base_gas,
            gas_per_step: self.gas_per_tick,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        if !self.is_ready() {
            bail!(
                "concentrated-liquidity pool '{}' is not initialized",
                self.meta.label
            );
        }
        let (zero_for_one, dec_in, dec_out) = self.resolve_dir(token_in, token_out)?;
        let (vr_in, vr_out) = self.local_virtual_reserves_human(zero_for_one);
        let (max_in_raw, max_out_raw) = self.cached_capacity_raw(zero_for_one);
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let gamma = 1.0 - f64::from(self.fee_pips) / 1_000_000.0;
        let spot_rate = if vr_in > 0.0 {
            gamma * vr_out / vr_in
        } else {
            0.0
        };
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            max_output_human: (max_out_raw as f64) / out_scale,
            virtual_reserve_in: vr_in,
            virtual_reserve_out: vr_out,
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

        // Singleton V4 filtering by indexed topic1 == pool_id.
        if let PoolKey::Singleton { pool_id, .. } = self.meta.key {
            if log.topics.get(1) != Some(&pool_id) {
                return VenueDeltaOutcome::Ignored;
            }
            if topic0 == *TOPIC_V4_INITIALIZE {
                // Initialize(bytes32 indexed id, Currency indexed currency0, Currency indexed currency1,
                //            uint24 fee, int24 tickSpacing, IHooks hooks, uint160 sqrtPriceX96, int24 tick)
                let (Some(fee), Some(spacing), Some(sqrt_p), Some(tick)) = (
                    read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                    read_abi_i32(&log.data, 32),
                    read_abi_u256(&log.data, 96),
                    read_abi_i32(&log.data, 128),
                ) else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("malformed V4 Initialize log");
                };
                if fee >= FEE_DENOM || spacing <= 0 || sqrt_p.is_zero() {
                    return VenueDeltaOutcome::NeedsRpcRefresh("invalid V4 Initialize values");
                }
                self.fee_pips = fee as u32;
                self.tick_spacing = spacing;
                self.set_state(sqrt_p, tick, self.liquidity, block.block_number);
                return VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::PriceUpdate),
                };
            }
            if topic0 == *TOPIC_V4_SWAP {
                // Swap(bytes32 indexed id, address indexed sender, int128 amount0, int128 amount1,
                //      uint160 sqrtPriceX96, uint128 liquidity, int24 tick, uint24 fee)
                let (Some(sqrt_p), Some(liq), Some(tick), Some(fee)) = (
                    read_abi_u256(&log.data, 64),
                    read_abi_u256(&log.data, 96).and_then(U256::to_u128_checked),
                    read_abi_i32(&log.data, 128),
                    read_abi_u256(&log.data, 160).and_then(U256::to_u128_checked),
                ) else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("malformed V4 Swap log");
                };
                if fee < FEE_DENOM {
                    self.fee_pips = fee as u32;
                }
                self.set_state(sqrt_p, tick, liq, block.block_number);
                return VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::Swap),
                };
            }
            if topic0 == *TOPIC_V4_MODIFY_LIQUIDITY {
                // ModifyLiquidity(bytes32 indexed id, address indexed sender,
                //                 int24 tickLower, int24 tickUpper, int256 liquidityDelta, bytes32 salt)
                let (Some(tl), Some(tu), Some(delta)) = (
                    read_abi_i32(&log.data, 0),
                    read_abi_i32(&log.data, 32),
                    read_abi_i128(&log.data, 64),
                ) else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("malformed V4 ModifyLiquidity log");
                };
                self.apply_liquidity_delta(tl, tu, delta);
                self.last_block = block.block_number;
                return VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::LiquidityChange),
                };
            }
            return VenueDeltaOutcome::Ignored;
        }

        // Standalone V3 / Pancake V3 events.
        if topic0 == *TOPIC_V3_INITIALIZE {
            let (Some(sqrt_p), Some(tick)) =
                (read_abi_u256(&log.data, 0), read_abi_i32(&log.data, 32))
            else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed V3 Initialize log");
            };
            if sqrt_p.is_zero() {
                return VenueDeltaOutcome::NeedsRpcRefresh("zero V3 Initialize sqrtPriceX96");
            }
            self.set_state(sqrt_p, tick, self.liquidity, block.block_number);
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::PriceUpdate),
            };
        }
        if topic0 == *TOPIC_V3_SWAP || topic0 == *TOPIC_PANCAKE_V3_SWAP {
            // Swap(address indexed sender, address indexed recipient,
            //      int256 amount0, int256 amount1, uint160 sqrtPriceX96, uint128 liquidity, int24 tick[, ...])
            let (Some(sqrt_p), Some(liq), Some(tick)) = (
                read_abi_u256(&log.data, 64),
                read_abi_u256(&log.data, 96).and_then(U256::to_u128_checked),
                read_abi_i32(&log.data, 128),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed V3 Swap log");
            };
            self.set_state(sqrt_p, tick, liq, block.block_number);
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }
        if topic0 == *TOPIC_V3_MINT {
            // Mint(address sender, address indexed owner, int24 indexed tickLower, int24 indexed tickUpper,
            //      uint128 amount, uint256 amount0, uint256 amount1)
            let (Some(tl), Some(tu), Some(amt)) = (
                log.topics.get(2).and_then(|t| read_abi_i32(t, 0)),
                log.topics.get(3).and_then(|t| read_abi_i32(t, 0)),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed V3 Mint log");
            };
            if let Ok(delta) = i128::try_from(amt) {
                self.apply_liquidity_delta(tl, tu, delta);
                self.last_block = block.block_number;
                return VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::Mint),
                };
            }
            return VenueDeltaOutcome::NeedsRpcRefresh("V3 Mint liquidity overflow");
        }
        if topic0 == *TOPIC_V3_BURN {
            // Burn(address indexed owner, int24 indexed tickLower, int24 indexed tickUpper,
            //      uint128 amount, uint256 amount0, uint256 amount1)
            let (Some(tl), Some(tu), Some(amt)) = (
                log.topics.get(2).and_then(|t| read_abi_i32(t, 0)),
                log.topics.get(3).and_then(|t| read_abi_i32(t, 0)),
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed V3 Burn log");
            };
            if let Ok(delta) = i128::try_from(amt) {
                self.apply_liquidity_delta(tl, tu, -delta);
                self.last_block = block.block_number;
                return VenueDeltaOutcome::Updated {
                    event_tag: Some(PoolEventTag::Burn),
                };
            }
            return VenueDeltaOutcome::NeedsRpcRefresh("V3 Burn liquidity overflow");
        }
        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        // Standalone V3 pools expose direct `slot0()` and `liquidity()` views; singleton V4 pools
        // typically use a state-view lens or event/storage updates.
        match self.meta.key {
            PoolKey::Address(addr) => vec![
                RpcCallSpec {
                    tag: RPC_TAG_SLOT0,
                    to: addr,
                    calldata: SEL_SLOT0.to_vec(),
                },
                RpcCallSpec {
                    tag: RPC_TAG_LIQUIDITY,
                    to: addr,
                    calldata: SEL_LIQUIDITY.to_vec(),
                },
            ],
            PoolKey::Singleton { .. } => Vec::new(),
        }
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut sqrt_p = self.sqrt_price_x96;
        let mut tick = self.tick;
        let mut liq = self.liquidity;
        let mut touched = false;

        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_SLOT0) {
            sqrt_p = read_abi_u256(data, 0)
                .ok_or_else(|| anyhow::anyhow!("invalid V3 slot0() sqrtPriceX96"))?;
            tick = read_abi_i32(data, 32)
                .ok_or_else(|| anyhow::anyhow!("invalid V3 slot0() tick"))?;
            touched = true;
        }
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_LIQUIDITY) {
            liq = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid V3 liquidity()"))?;
            touched = true;
        }
        if !touched {
            return Ok(false);
        }
        let changed =
            !self.ready || self.sqrt_price_x96 != sqrt_p || self.tick != tick || self.liquidity != liq;
        self.set_state(sqrt_p, tick, liq, block.block_number);
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, _responses: &[(u32, Vec<u8>)]) -> bool {
        // `slot0()` and `liquidity()` alone cannot prove initialized tick ranges did not move
        // during missed blocks; recover stale CL pools via tick-lens snapshot replacement
        // (`VenueStore::update_pool_snapshot`).
        false
    }

    fn has_branch_state(&self) -> bool {
        self.ready || self.last_block != 0 || !self.ticks.is_empty()
    }
}

#[inline]
fn add_signed_liquidity(liq: u128, delta: i128) -> u128 {
    if delta >= 0 {
        liq.saturating_add(delta as u128)
    } else {
        liq.saturating_sub(delta.unsigned_abs())
    }
}

/// `ceil(L * (sqrt_b - sqrt_a) * 2^96 / (sqrt_b * sqrt_a))` with `sqrt_a <= sqrt_b`.
fn amount0_delta_round_up(sqrt_a: U256, sqrt_b: U256, liq: u128) -> u128 {
    if sqrt_b <= sqrt_a || sqrt_a.is_zero() || liq == 0 {
        return 0;
    }
    let diff = sqrt_b.saturating_sub(sqrt_a);
    let num1 = U256::from_u128(liq).shl_bits(96);
    let step = num1
        .mul_div_ceil(diff, sqrt_b)
        .unwrap_or(U256::MAX);
    step.mul_div_ceil(U256::ONE, sqrt_a)
        .map(U256::to_u128_saturating)
        .unwrap_or(u128::MAX)
}

fn amount0_delta_round_down(sqrt_a: U256, sqrt_b: U256, liq: u128) -> u128 {
    if sqrt_b <= sqrt_a || sqrt_a.is_zero() || liq == 0 {
        return 0;
    }
    let diff = sqrt_b.saturating_sub(sqrt_a);
    let num1 = U256::from_u128(liq).shl_bits(96);
    let step = num1.mul_div(diff, sqrt_b).unwrap_or(U256::ZERO);
    step.checked_div(sqrt_a)
        .map(U256::to_u128_saturating)
        .unwrap_or(0)
}

fn amount1_delta_round_up(sqrt_a: U256, sqrt_b: U256, liq: u128) -> u128 {
    if sqrt_b <= sqrt_a || liq == 0 {
        return 0;
    }
    let diff = sqrt_b.saturating_sub(sqrt_a);
    U256::from_u128(liq)
        .mul_div_ceil(diff, U256::Q96)
        .map(U256::to_u128_saturating)
        .unwrap_or(u128::MAX)
}

fn amount1_delta_round_down(sqrt_a: U256, sqrt_b: U256, liq: u128) -> u128 {
    if sqrt_b <= sqrt_a || liq == 0 {
        return 0;
    }
    let diff = sqrt_b.saturating_sub(sqrt_a);
    U256::from_u128(liq)
        .mul_div(diff, U256::Q96)
        .map(U256::to_u128_saturating)
        .unwrap_or(0)
}

/// Exact Uniswap V3 `getNextSqrtPriceFromAmount0RoundingUp`:
/// `sqrt_next = (L * 2^96 * sqrt_p) / (L * 2^96 + amount0 * sqrt_p)`.
fn next_sqrt_price_from_amount0(sqrt_p: U256, liq: u128, amount0: u128) -> U256 {
    if amount0 == 0 || liq == 0 {
        return sqrt_p;
    }
    let num1 = U256::from_u128(liq).shl_bits(96);
    let amt = U256::from_u128(amount0);
    if let Some(prod) = amt.checked_mul(sqrt_p)
        && let Some(denom) = num1.checked_add(prod)
        && let Some(res) = num1.mul_div_ceil(sqrt_p, denom)
    {
        return res;
    }
    // Overflow-safe fallback: `num1 / (num1 / sqrt_p + amount0)`.
    let Some(base) = num1.checked_div(sqrt_p) else {
        return sqrt_p;
    };
    let denom = base.saturating_add(amt);
    num1.mul_div_ceil(U256::ONE, denom).unwrap_or(sqrt_p)
}

/// Exact Uniswap V3 `getNextSqrtPriceFromAmount1RoundingDown`:
/// `sqrt_next = sqrt_p + floor(amount1 * 2^96 / L)`.
fn next_sqrt_price_from_amount1(sqrt_p: U256, liq: u128, amount1: u128) -> U256 {
    if amount1 == 0 || liq == 0 {
        return sqrt_p;
    }
    let delta = U256::from_u128(amount1)
        .mul_div(U256::Q96, U256::from_u128(liq))
        .unwrap_or(U256::ZERO);
    sqrt_p.saturating_add(delta)
}
