//! Metric Legacy (`metric`) and Metric V2 (`metric_v2`) Oracle Market Maker (OMM) venue models.
//!
//! Faithfully mirrors both generations of Metric OMM pools:
//! - `MetricVersion::Legacy` (`VenueKind::MetricLegacy`): 14-word `getImmutables()`, `u128::MAX`
//!   input cap, full-input consumption enforcement.
//! - `MetricVersion::V2` (`VenueKind::MetricV2`): 24-word (768-byte) `getImmutables()`, signed
//!   `int128::MAX` input cap, callback-settlement full-input consumption enforcement.
//! - Supports deterministic in-memory oracle-anchored bin-walk quoting (`oracle_price_x64`,
//!   `bin_step_bps`, per-bin token reserves & fees) **and** optional `SampledCurveLadder` overrides
//!   for pools with custom V2 extensions.

use crate::math::{U256, fn_selector, pow10_f64, read_abi_address, read_abi_i32, read_abi_u256};
use crate::models::sampled::{SampledCurveLadder, fit_sampled_curve};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    RpcCallSpec, TokenInfo, UpdateMode, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub const RPC_TAG_METRIC_IMMUTABLES: u32 = 1;
const Q64_F64: f64 = 18_446_744_073_709_551_616.0; // 2^64

pub static SEL_METRIC_GET_IMMUTABLES: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getImmutables()"));

/// Metric OMM contract generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum MetricVersion {
    /// Legacy Metric OMM (`router.swapExactInput`, `uint128` input cap, 14-word `getImmutables`).
    Legacy,
    /// Metric V2 OMM (`pool.swap`, signed `int128` input cap, 24-word `getImmutables`).
    V2,
}

impl MetricVersion {
    #[inline]
    pub const fn max_amount_in(self) -> u128 {
        match self {
            Self::Legacy => u128::MAX,
            Self::V2 => i128::MAX as u128,
        }
    }

    #[inline]
    pub const fn venue_kind(self) -> VenueKind {
        match self {
            Self::Legacy => VenueKind::MetricLegacy,
            Self::V2 => VenueKind::MetricV2,
        }
    }
}

/// Onchain immutable metadata shared across Metric Legacy and Metric V2 pools.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetricImmutables {
    pub factory: [u8; 20],
    pub price_provider: [u8; 20],
    pub lowest_bin: i32,
    pub highest_bin: i32,
    pub token0_scale_multiplier: u128,
    pub token1_scale_multiplier: u128,
}

/// Liquidity stored inside one signed relative bin index around the oracle anchor price.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct MetricBin {
    /// Raw `token0` liquidity available in this bin (output for `token1 -> token0` swaps).
    pub reserve0: u128,
    /// Raw `token1` liquidity available in this bin (output for `token0 -> token1` swaps).
    pub reserve1: u128,
    /// Fee in basis points applied when executing against this bin.
    pub fee_bps: f64,
}

/// Deterministic Metric Legacy / Metric V2 Oracle Market Maker pool model.
#[derive(Clone, Debug)]
pub struct MetricPool {
    meta: PoolMetadata,
    version: MetricVersion,
    token0: TokenInfo,
    token1: TokenInfo,
    immutables: MetricImmutables,
    /// Oracle reference price in Q64.64 fixed point (human `token1` per human `token0`).
    oracle_price_x64: u128,
    /// Price spacing per bin step in basis points (e.g. `5.0` = 5 bps per bin).
    bin_step_bps: f64,
    /// Relative bin index -> bin reserves (`bin = 0` is at oracle price; negative bins favor
    /// `0 -> 1` lower prices; positive bins favor `1 -> 0` higher prices).
    bins: BTreeMap<i32, MetricBin>,
    /// Optional sampled quote ladders (for pools with custom V2 hooks/extensions).
    ladder_0_to_1: SampledCurveLadder,
    ladder_1_to_0: SampledCurveLadder,
    cliff_ratio: Option<f64>,
    base_gas: u64,
    gas_per_bin: u64,
    ready: bool,
    last_block: u64,
}

impl MetricPool {
    pub fn with_gas_model(mut self, base_gas: u64, gas_per_bin: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_bin = gas_per_bin;
        self
    }
    /// Select the incremental rate floor as a share of spot for curve fitting.
    /// None uses the entire sampled ladder.
    pub fn with_cliff_ratio(mut self, ratio: Option<f64>) -> Self {
        self.cliff_ratio = ratio;
        self
    }

    pub fn new_legacy(
        pool_address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        bin_step_bps: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        Self::new(
            pool_address,
            MetricVersion::Legacy,
            label,
            token0,
            token1,
            bin_step_bps,
            update_mode,
        )
    }

    pub fn new_v2(
        pool_address: [u8; 20],
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        bin_step_bps: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        Self::new(
            pool_address,
            MetricVersion::V2,
            label,
            token0,
            token1,
            bin_step_bps,
            update_mode,
        )
    }

    pub fn new(
        pool_address: [u8; 20],
        version: MetricVersion,
        label: impl Into<String>,
        token0: TokenInfo,
        token1: TokenInfo,
        bin_step_bps: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if token0.address == token1.address {
            bail!("MetricPool token0 and token1 must differ");
        }
        if !(bin_step_bps.is_finite() && bin_step_bps > 0.0) {
            bail!("MetricPool bin_step_bps must be positive and finite");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(pool_address),
            version.venue_kind(),
            label,
            vec![token0, token1],
        )
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            version,
            token0,
            token1,
            immutables: MetricImmutables::default(),
            oracle_price_x64: 0,
            bin_step_bps,
            bins: BTreeMap::new(),
            ladder_0_to_1: SampledCurveLadder::default(),
            ladder_1_to_0: SampledCurveLadder::default(),
            cliff_ratio: None,
            base_gas: 235_000,
            gas_per_bin: 14_000,
            ready: false,
            last_block: 0,
        })
    }

    /// Updates oracle Q64.64 price and full bin distribution.
    pub fn set_bin_state(
        &mut self,
        oracle_price_x64: u128,
        bins: BTreeMap<i32, MetricBin>,
        block_number: u64,
    ) {
        self.oracle_price_x64 = oracle_price_x64;
        self.bins = bins;
        self.ladder_0_to_1 = SampledCurveLadder::default();
        self.ladder_1_to_0 = SampledCurveLadder::default();
        self.ready = oracle_price_x64 > 0 && !self.bins.is_empty();
        self.last_block = block_number;
    }

    /// Supplies sampled quote ladders directly (useful when V2 extension hooks modify pricing).
    pub fn set_sampled_ladders(
        &mut self,
        ladder_0_to_1: SampledCurveLadder,
        ladder_1_to_0: SampledCurveLadder,
        block_number: u64,
    ) {
        self.ladder_0_to_1 = ladder_0_to_1;
        self.ladder_1_to_0 = ladder_1_to_0;
        self.ready = !self.ladder_0_to_1.is_empty() || !self.ladder_1_to_0.is_empty();
        self.last_block = block_number;
    }

    #[inline]
    pub fn version(&self) -> MetricVersion {
        self.version
    }

    #[inline]
    pub fn immutables(&self) -> &MetricImmutables {
        &self.immutables
    }

    #[inline]
    pub fn oracle_price_x64(&self) -> u128 {
        self.oracle_price_x64
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.token0.address && token_out == self.token1.address {
            Ok(true) // zero_for_one
        } else if token_in == self.token1.address && token_out == self.token0.address {
            Ok(false) // one_for_zero
        } else {
            bail!("pair not supported by MetricPool '{}'", self.meta.label);
        }
    }

    fn use_sampled(&self, zero_for_one: bool) -> bool {
        if zero_for_one {
            !self.ladder_0_to_1.is_empty()
        } else {
            !self.ladder_1_to_0.is_empty()
        }
    }

    /// Human `token1 / token0` price at relative bin index `bin`.
    #[inline]
    fn bin_price_1_per_0(&self, bin: i32) -> f64 {
        let base = (self.oracle_price_x64 as f64) / Q64_F64;
        let step = 1.0 + self.bin_step_bps / 10_000.0;
        base * step.powi(bin)
    }
}

impl VenuePool for MetricPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready
            && ((self.oracle_price_x64 > 0 && !self.bins.is_empty())
                || !self.ladder_0_to_1.is_empty()
                || !self.ladder_1_to_0.is_empty())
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
            version: self.version,
            token0: self.token0,
            token1: self.token1,
            immutables: self.immutables,
            oracle_price_x64: 0,
            bin_step_bps: self.bin_step_bps,
            bins: BTreeMap::new(),
            ladder_0_to_1: SampledCurveLadder::default(),
            ladder_1_to_0: SampledCurveLadder::default(),
            cliff_ratio: self.cliff_ratio,
            base_gas: self.base_gas,
            gas_per_bin: self.gas_per_bin,
            ready: false,
            last_block: 0,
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
            bail!("MetricPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 || req.amount_in_raw > self.version.max_amount_in() {
            bail!("MetricPool amount_in_raw out of bounds");
        }
        let zero_for_one = self.resolve_dir(req.token_in, req.token_out)?;
        let (in_dec, out_dec) = if zero_for_one {
            (self.token0.decimals, self.token1.decimals)
        } else {
            (self.token1.decimals, self.token0.decimals)
        };
        if self.use_sampled(zero_for_one) {
            let ladder = if zero_for_one {
                &self.ladder_0_to_1
            } else {
                &self.ladder_1_to_0
            };
            return ladder.quote(req.amount_in_raw, in_dec, out_dec, 0.0, self.base_gas, true);
        }

        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let mut remaining_in_h = (req.amount_in_raw as f64) / in_scale;
        let mut total_out_h = 0.0f64;
        let mut last_rate = 0.0f64;
        let mut last_fee_bps = 0.0f64;
        let mut crossed = 0u32;

        if zero_for_one {
            // Selling token0 for token1: start from highest price bin (best rate for seller) downward.
            for (&bin_id, bin) in self.bins.iter().rev() {
                if remaining_in_h <= 1e-18 {
                    break;
                }
                if bin.reserve1 == 0 {
                    continue;
                }
                let price = self.bin_price_1_per_0(bin_id);
                let rate = price * (1.0 - bin.fee_bps / 10_000.0).max(0.0);
                if rate <= 0.0 {
                    continue;
                }
                let avail_out_h = (bin.reserve1 as f64) / out_scale;
                let max_in_bin = avail_out_h / rate;
                let take_in = remaining_in_h.min(max_in_bin);
                total_out_h += take_in * rate;
                remaining_in_h -= take_in;
                last_rate = rate;
                last_fee_bps = bin.fee_bps;
                crossed = crossed.saturating_add(1);
            }
        } else {
            // Selling token1 for token0: start from lowest price bin (cheapest token0) upward.
            for (&bin_id, bin) in &self.bins {
                if remaining_in_h <= 1e-18 {
                    break;
                }
                if bin.reserve0 == 0 {
                    continue;
                }
                let price = self.bin_price_1_per_0(bin_id);
                if price <= 0.0 {
                    continue;
                }
                let rate = (1.0 / price) * (1.0 - bin.fee_bps / 10_000.0).max(0.0);
                if rate <= 0.0 {
                    continue;
                }
                let avail_out_h = (bin.reserve0 as f64) / out_scale;
                let max_in_bin = avail_out_h / rate;
                let take_in = remaining_in_h.min(max_in_bin);
                total_out_h += take_in * rate;
                remaining_in_h -= take_in;
                last_rate = rate;
                last_fee_bps = bin.fee_bps;
                crossed = crossed.saturating_add(1);
            }
        }

        // Metric adapters enforce full input consumption.
        if remaining_in_h > 1e-12 * ((req.amount_in_raw as f64) / in_scale).max(1.0) {
            bail!("MetricPool bin liquidity exhausted before full input consumption");
        }
        let out_raw = (total_out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        if out_raw == 0 {
            bail!("MetricPool swap produced zero output");
        }
        let x_h = (req.amount_in_raw as f64) / in_scale;
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: ((out_raw as f64) / out_scale) / x_h,
            marginal_rate: last_rate,
            fee_bps: last_fee_bps,
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(crossed).saturating_mul(self.gas_per_bin)),
            steps_crossed: crossed,
            partial_fill: false,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let zero_for_one = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if zero_for_one {
            (self.token0.decimals, self.token1.decimals)
        } else {
            (self.token1.decimals, self.token0.decimals)
        };
        if self.use_sampled(zero_for_one) {
            let ladder = if zero_for_one {
                &self.ladder_0_to_1
            } else {
                &self.ladder_1_to_0
            };
            return Ok(ladder.curve(in_dec, out_dec, self.base_gas, self.gas_per_bin));
        }
        let cap = self.capacity(token_in, token_out, ctx)?;
        Ok(fit_sampled_curve(
            self,
            token_in,
            token_out,
            ctx,
            cap,
            in_dec,
            out_dec,
            1,
            self.base_gas,
            self.gas_per_bin,
            self.cliff_ratio,
        ))
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let zero_for_one = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if zero_for_one {
            (self.token0.decimals, self.token1.decimals)
        } else {
            (self.token1.decimals, self.token0.decimals)
        };
        if self.use_sampled(zero_for_one) {
            let ladder = if zero_for_one {
                &self.ladder_0_to_1
            } else {
                &self.ladder_1_to_0
            };
            return Ok(ladder.capacity(in_dec, out_dec));
        }
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let mut total_in_h = 0.0f64;
        let mut total_out_h = 0.0f64;
        let mut spot_rate = 0.0f64;

        if zero_for_one {
            for (&bin_id, bin) in self.bins.iter().rev() {
                if bin.reserve1 == 0 {
                    continue;
                }
                let rate = self.bin_price_1_per_0(bin_id) * (1.0 - bin.fee_bps / 10_000.0).max(0.0);
                if rate <= 0.0 {
                    continue;
                }
                if spot_rate == 0.0 {
                    spot_rate = rate;
                }
                let out_h = (bin.reserve1 as f64) / out_scale;
                total_out_h += out_h;
                total_in_h += out_h / rate;
            }
        } else {
            for (&bin_id, bin) in &self.bins {
                if bin.reserve0 == 0 {
                    continue;
                }
                let price = self.bin_price_1_per_0(bin_id);
                if price <= 0.0 {
                    continue;
                }
                let rate = (1.0 / price) * (1.0 - bin.fee_bps / 10_000.0).max(0.0);
                if rate <= 0.0 {
                    continue;
                }
                if spot_rate == 0.0 {
                    spot_rate = rate;
                }
                let out_h = (bin.reserve0 as f64) / out_scale;
                total_out_h += out_h;
                total_in_h += out_h / rate;
            }
        }

        let max_in_raw = ((total_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128)
            .min(self.version.max_amount_in());
        let max_out_raw = (total_out_h * out_scale).floor().clamp(0.0, u128::MAX as f64) as u128;
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            max_output_human: total_out_h,
            virtual_reserve_in: total_in_h,
            virtual_reserve_out: total_out_h,
            spot_rate,
        })
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        vec![RpcCallSpec {
            tag: RPC_TAG_METRIC_IMMUTABLES,
            to: self.meta.key.primary_address(),
            calldata: SEL_METRIC_GET_IMMUTABLES.to_vec(),
        }]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_METRIC_IMMUTABLES)
        else {
            return Ok(false);
        };
        let next = match self.version {
            MetricVersion::Legacy => {
                // 14 words (448 bytes):
                // 0: factory, 1: priceProvider, 2: token0, 3: token1, ..., 10: lowestBin,
                // 11: highestBin, 12: token0ScaleMultiplier, 13: token1ScaleMultiplier
                if data.len() != 14 * 32 {
                    bail!("invalid MetricLegacy getImmutables() length: {}", data.len());
                }
                let t0 = read_abi_address(data, 2 * 32)
                    .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy token0"))?;
                let t1 = read_abi_address(data, 3 * 32)
                    .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy token1"))?;
                if t0 != self.token0.address || t1 != self.token1.address {
                    bail!("MetricLegacy getImmutables() token pair mismatch");
                }
                MetricImmutables {
                    factory: read_abi_address(data, 0)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy factory"))?,
                    price_provider: read_abi_address(data, 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy priceProvider"))?,
                    lowest_bin: read_abi_i32(data, 10 * 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy lowestBin"))?,
                    highest_bin: read_abi_i32(data, 11 * 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy highestBin"))?,
                    token0_scale_multiplier: read_abi_u256(data, 12 * 32)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy token0Scale"))?,
                    token1_scale_multiplier: read_abi_u256(data, 13 * 32)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricLegacy token1Scale"))?,
                }
            }
            MetricVersion::V2 => {
                // 24 words (768 bytes):
                // 0: factory, 1: token0, 2: token1, 3: token0ScaleMultiplier, 4: token1ScaleMultiplier,
                // ..., 8: immutablePriceProvider, 9: lowestBin, 10: highestBin, ...
                if data.len() != 24 * 32 {
                    bail!("invalid MetricV2 getImmutables() length: {}", data.len());
                }
                let t0 = read_abi_address(data, 32)
                    .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 token0"))?;
                let t1 = read_abi_address(data, 2 * 32)
                    .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 token1"))?;
                if t0 != self.token0.address || t1 != self.token1.address {
                    bail!("MetricV2 getImmutables() token pair mismatch");
                }
                MetricImmutables {
                    factory: read_abi_address(data, 0)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 factory"))?,
                    price_provider: read_abi_address(data, 8 * 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 immutablePriceProvider"))?,
                    lowest_bin: read_abi_i32(data, 9 * 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 lowestBin"))?,
                    highest_bin: read_abi_i32(data, 10 * 32)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 highestBin"))?,
                    token0_scale_multiplier: read_abi_u256(data, 3 * 32)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 token0Scale"))?,
                    token1_scale_multiplier: read_abi_u256(data, 4 * 32)
                        .and_then(U256::to_u128_checked)
                        .ok_or_else(|| anyhow::anyhow!("invalid MetricV2 token1Scale"))?,
                }
            }
        };
        let changed = next != self.immutables;
        self.immutables = next;
        self.last_block = block.block_number;
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, _responses: &[(u32, Vec<u8>)]) -> bool {
        // `getImmutables()` reads only static deployment parameters, never oracle price or bin
        // reserves, so it cannot certify stale liquidity after a block gap.
        false
    }
}
