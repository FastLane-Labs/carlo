//! Constant-product (`x * y = k`) Uniswap V2-style AMM pool model.
//!
//! Supports arbitrary fee schedules (ppm, e.g. `3000` = 30 bps, `2500` = 25 bps), incremental
//! `Sync(uint112,uint112)` log updates, `getReserves()` RPC polling, exact integer `getAmountOut`,
//! and a monotone marginal fit matching spot, local slope and output at one third of input reserves.

use crate::math::{U256, event_topic, fn_selector, pow10_f64, read_abi_u256};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_GET_RESERVES: u32 = 1;
const FEE_DENOM_PPM: u128 = 1_000_000;

pub static TOPIC_V2_SYNC: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Sync(uint112,uint112)"));
pub static SEL_GET_RESERVES: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("getReserves()"));

#[derive(Clone, Debug)]
pub struct ConstantProductV2Pool {
    meta: PoolMetadata,
    token0: TokenInfo,
    token1: TokenInfo,
    /// Swap fee in parts per million (e.g. `3000` = 30 bps, `2500` = 25 bps).
    fee_ppm: u32,
    reserve0: u128,
    reserve1: u128,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl ConstantProductV2Pool {
    pub fn new(
        address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        fee_ppm: u32,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::ConstantProductV2,
            label,
            vec![token0, token1],
        )
        .with_subscribed_topics(vec![*TOPIC_V2_SYNC])
        .with_update_mode(update_mode);
        Self {
            meta,
            token0,
            token1,
            fee_ppm: fee_ppm.min(999_999),
            reserve0: 0,
            reserve1: 0,
            base_gas: 96_000,
            ready: false,
            last_block: 0,
        }
    }

    /// Preset for standard 30 bps (`3000` ppm) Uniswap V2-style pools.
    pub fn uniswap_v2(
        address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        update_mode: UpdateMode,
    ) -> Self {
        Self::new(address, label, token0, token1, 3_000, update_mode)
    }

    /// Preset for 25 bps (`2500` ppm) PancakeSwap V2-style pools.
    pub fn pancake_v2(
        address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        update_mode: UpdateMode,
    ) -> Self {
        Self::new(address, label, token0, token1, 2_500, update_mode)
    }

    /// Preset for 100 bps (`10000` ppm) high-fee constant-product V2 pools.
    pub fn high_fee_v2(
        address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        update_mode: UpdateMode,
    ) -> Self {
        Self::new(address, label, token0, token1, 10_000, update_mode)
    }

    pub fn with_reserves(mut self, reserve0: u128, reserve1: u128, block_number: u64) -> Self {
        self.set_reserves(reserve0, reserve1, block_number);
        self
    }

    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    #[inline]
    pub fn set_reserves(&mut self, reserve0: u128, reserve1: u128, block_number: u64) {
        self.reserve0 = reserve0;
        self.reserve1 = reserve1;
        self.ready = reserve0 > 0 && reserve1 > 0;
        self.last_block = block_number;
    }

    #[inline]
    pub fn reserves(&self) -> (u128, u128) {
        (self.reserve0, self.reserve1)
    }

    #[inline]
    pub fn fee_ppm(&self) -> u32 {
        self.fee_ppm
    }

    fn amount_out(&self, r_in: u128, r_out: u128, input: u128) -> Result<u128> {
        let gamma_num = U256::from_u128(FEE_DENOM_PPM - u128::from(self.fee_ppm));
        let amount_in_with_fee = U256::from_u128(input)
            .checked_mul(gamma_num)
            .ok_or_else(|| anyhow::anyhow!("V2 input overflow"))?;
        let denom = U256::from_u128(r_in)
            .checked_mul(U256::from_u128(FEE_DENOM_PPM))
            .and_then(|v| v.checked_add(amount_in_with_fee))
            .ok_or_else(|| anyhow::anyhow!("V2 denominator overflow"))?;
        let amount_out = amount_in_with_fee
            .mul_div(U256::from_u128(r_out), denom)
            .ok_or_else(|| anyhow::anyhow!("V2 mul_div overflow"))?
            .to_u128_saturating();
        Ok(amount_out)
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(u128, u128, u8, u8)> {
        if token_in == self.token0.address && token_out == self.token1.address {
            Ok((
                self.reserve0,
                self.reserve1,
                self.token0.decimals,
                self.token1.decimals,
            ))
        } else if token_in == self.token1.address && token_out == self.token0.address {
            Ok((
                self.reserve1,
                self.reserve0,
                self.token1.decimals,
                self.token0.decimals,
            ))
        } else {
            bail!("pair not supported by V2 pool '{}'", self.meta.label);
        }
    }
}

impl VenuePool for ConstantProductV2Pool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.reserve0 > 0 && self.reserve1 > 0
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        blank.reserve0 = 0;
        blank.reserve1 = 0;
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
            bail!("V2 pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (r_in, r_out, dec_in, dec_out) = self.resolve_dir(req.token_in, req.token_out)?;
        let amount_out = self.amount_out(r_in, r_out, req.amount_in_raw)?;

        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let y_h = (amount_out as f64) / out_scale;
        let gamma = 1.0 - f64::from(self.fee_ppm) / 1_000_000.0;
        let r_in_h = (r_in as f64) / in_scale;
        let r_out_h = (r_out as f64) / out_scale;
        let post_denom = r_in_h + gamma * x_h;
        let marginal_rate = if post_denom > 0.0 {
            gamma * r_out_h * r_in_h / (post_denom * post_denom)
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: amount_out,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate,
            fee_bps: f64::from(self.fee_ppm) / 100.0,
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
            bail!("V2 pool '{}' is not initialized", self.meta.label);
        }
        let (r_in, r_out, dec_in, dec_out) = self.resolve_dir(token_in, token_out)?;
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let r_in_h = (r_in as f64) / in_scale;
        let r_out_h = (r_out as f64) / out_scale;
        let gamma = 1.0 - f64::from(self.fee_ppm) / 1_000_000.0;

        // Exact output is r0*x/(1+t), t=gamma*x/R. Match spot and slope
        // at zero, then integrated output at x=R/3. Relative output error
        // is t²*(t-gamma/3)/(1+gamma/3), between -1/243 and zero.
        let alpha = gamma / r_in_h;
        let r0 = alpha * r_out_h;
        let r1 = -2.0 * r0 * alpha;
        let r2 = 6.0 * r0 * alpha * alpha / (1.0 + gamma / 3.0);
        let max_input_raw = r_in / 3;
        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw,
            max_input_human: (max_input_raw as f64) / in_scale,
            max_output_raw: self.amount_out(r_in, r_out, max_input_raw)?,
            input_decimals: dec_in,
            output_decimals: dec_out,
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
            bail!("V2 pool '{}' is not initialized", self.meta.label);
        }
        let (r_in, r_out, dec_in, dec_out) = self.resolve_dir(token_in, token_out)?;
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let r_in_h = (r_in as f64) / in_scale;
        let r_out_h = (r_out as f64) / out_scale;
        let gamma = 1.0 - f64::from(self.fee_ppm) / 1_000_000.0;
        Ok(PoolCapacity {
            max_input_raw: r_in,
            max_input_human: r_in_h,
            max_output_raw: r_out.saturating_sub(1),
            max_output_human: (r_out.saturating_sub(1) as f64) / out_scale,
            virtual_reserve_in: r_in_h,
            virtual_reserve_out: r_out_h,
            spot_rate: gamma * r_out_h / r_in_h,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if topic0 != *TOPIC_V2_SYNC {
            return VenueDeltaOutcome::Ignored;
        }
        let (Some(r0), Some(r1)) = (read_abi_u256(&log.data, 0), read_abi_u256(&log.data, 32))
        else {
            return VenueDeltaOutcome::NeedsRpcRefresh("malformed V2 Sync log");
        };
        let (Some(r0_u128), Some(r1_u128)) = (r0.to_u128_checked(), r1.to_u128_checked()) else {
            return VenueDeltaOutcome::NeedsRpcRefresh("V2 reserve overflow");
        };
        self.set_reserves(r0_u128, r1_u128, block.block_number);
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Sync),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        vec![RpcCallSpec {
            tag: RPC_TAG_GET_RESERVES,
            to: self.meta.key.primary_address(),
            calldata: SEL_GET_RESERVES.to_vec(),
        }]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_GET_RESERVES) else {
            return Ok(false);
        };
        let r0 = read_abi_u256(data, 0)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid V2 getReserves() reserve0"))?;
        let r1 = read_abi_u256(data, 32)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid V2 getReserves() reserve1"))?;
        let changed = !self.ready || self.reserve0 != r0 || self.reserve1 != r1;
        self.set_reserves(r0, r1, block.block_number);
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready() && responses.iter().any(|(t, _)| *t == RPC_TAG_GET_RESERVES)
    }
}
