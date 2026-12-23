//! Uniswap V4 ERC-4626 / rebasing conversion-hook pool model (`V4ConversionPool`).
//!
//! Models zero-slippage linear conversion pools backed by a live multiplier rate (`multiplier_wad`,
//! `1e18` scale = underlying units per `1e18` wrapped units), matching Uniswap V4 wrapper hooks:
//! - Exact integer linear conversion:
//!   - `wrapped -> underlying`: `floor(amount * multiplier_wad / 1e18)`
//!   - `underlying -> wrapped`: `floor(amount * 1e18 / multiplier_wad)`
//! - Enforces Uniswap V4's signed `int128` delta domain (`<= 2^127 - 1`) on both input and output.
//! - Zero price impact (`r1 = 0.0`, `r2 = 0.0`).
//! - Fail-closed RPC polling via `getCurrentMultiplier()`, `feePerPeriod()` (must equal 0), and
//!   `previewRedeem(1e18)` (must agree with `multiplier_wad`).

use crate::math::{U256, WAD_F64, WAD_U128, fn_selector, pow10_f64, read_abi_u256};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    RpcCallSpec, TokenInfo, UpdateMode, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_V4_CONV_MULTIPLIER: u32 = 1;
pub const RPC_TAG_V4_CONV_FEE_PER_PERIOD: u32 = 2;
pub const RPC_TAG_V4_CONV_PREVIEW_REDEEM: u32 = 3;

/// Maximum positive magnitude of a Uniswap V4 signed `int128` BalanceDelta (`2^127 - 1`).
pub const MAX_SIGNED_DELTA_RAW: u128 = i128::MAX as u128;

pub static SEL_GET_CURRENT_MULTIPLIER: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getCurrentMultiplier()"));
pub static SEL_FEE_PER_PERIOD: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("feePerPeriod()"));
pub static SEL_PREVIEW_REDEEM: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("previewRedeem(uint256)"));

/// Deterministic model of a Uniswap V4 ERC-4626 / rebasing linear conversion hook pool.
#[derive(Clone, Debug)]
pub struct V4ConversionPool {
    meta: PoolMetadata,
    underlying: TokenInfo,
    wrapped: TokenInfo,
    /// `1e18`-scaled multiplier (`underlying_raw` per `1e18` `wrapped_raw`, or human ratio when
    /// decimals match).
    multiplier_wad: u128,
    /// Optional explicit raw input capacity override (defaults to `MAX_SIGNED_DELTA_RAW`).
    max_input_override_raw: Option<u128>,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl V4ConversionPool {
    pub fn new(
        pool_manager: [u8; 20],
        pool_id: [u8; 32],
        label: impl Into<String>,
        underlying: TokenInfo,
        wrapped: TokenInfo,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if underlying.address == wrapped.address {
            bail!("V4ConversionPool underlying and wrapped tokens must differ");
        }
        let meta = PoolMetadata::new(
            PoolKey::Singleton {
                manager: pool_manager,
                pool_id,
            },
            VenueKind::V4Conversion,
            label,
            vec![underlying, wrapped],
        )
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            underlying,
            wrapped,
            multiplier_wad: 0,
            max_input_override_raw: None,
            base_gas: 600_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_multiplier(mut self, multiplier_wad: u128, block_number: u64) -> Self {
        self.set_multiplier(multiplier_wad, block_number);
        self
    }

    pub fn with_max_input_raw(mut self, max_input_raw: u128) -> Self {
        self.max_input_override_raw = Some(max_input_raw.min(MAX_SIGNED_DELTA_RAW));
        self
    }

    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    #[inline]
    pub fn set_multiplier(&mut self, multiplier_wad: u128, block_number: u64) {
        self.multiplier_wad = multiplier_wad;
        self.ready = multiplier_wad > 0;
        self.last_block = block_number;
    }

    #[inline]
    pub fn multiplier_wad(&self) -> u128 {
        self.multiplier_wad
    }

    /// Returns `true` when converting `underlying -> wrapped`, `false` for `wrapped -> underlying`.
    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(bool, u8, u8)> {
        if token_in == self.underlying.address && token_out == self.wrapped.address {
            Ok((true, self.underlying.decimals, self.wrapped.decimals))
        } else if token_in == self.wrapped.address && token_out == self.underlying.address {
            Ok((false, self.wrapped.decimals, self.underlying.decimals))
        } else {
            bail!("pair not supported by V4ConversionPool '{}'", self.meta.label);
        }
    }

    fn max_in_raw_for_dir(&self, underlying_to_wrapped: bool) -> u128 {
        if self.multiplier_wad == 0 {
            return 0;
        }
        // Both input and output must fit in signed int128 (<= MAX_SIGNED_DELTA_RAW).
        let by_out_domain = if underlying_to_wrapped {
            // floor(in * 1e18 / m) <= MAX => in <= floor(MAX * m / 1e18)
            U256::from_u128(MAX_SIGNED_DELTA_RAW)
                .mul_div(U256::from_u128(self.multiplier_wad), U256::from_u128(WAD_U128))
                .map(U256::to_u128_saturating)
                .unwrap_or(MAX_SIGNED_DELTA_RAW)
        } else {
            // floor(in * m / 1e18) <= MAX => in <= floor(MAX * 1e18 / m)
            U256::from_u128(MAX_SIGNED_DELTA_RAW)
                .mul_div(U256::from_u128(WAD_U128), U256::from_u128(self.multiplier_wad))
                .map(U256::to_u128_saturating)
                .unwrap_or(MAX_SIGNED_DELTA_RAW)
        };
        let cap = MAX_SIGNED_DELTA_RAW.min(by_out_domain);
        match self.max_input_override_raw {
            Some(ov) => cap.min(ov),
            None => cap,
        }
    }
}

impl VenuePool for V4ConversionPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.multiplier_wad > 0
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        blank.multiplier_wad = 0;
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
            bail!("V4ConversionPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 || req.amount_in_raw > MAX_SIGNED_DELTA_RAW {
            bail!("V4ConversionPool input exceeds signed int128 delta domain");
        }
        let (u_to_w, dec_in, dec_out) = self.resolve_dir(req.token_in, req.token_out)?;
        let (num, den) = if u_to_w {
            (U256::from_u128(WAD_U128), U256::from_u128(self.multiplier_wad))
        } else {
            (U256::from_u128(self.multiplier_wad), U256::from_u128(WAD_U128))
        };
        let out_raw = U256::from_u128(req.amount_in_raw)
            .mul_div(num, den)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("V4ConversionPool output overflow"))?;
        if out_raw == 0 || out_raw > MAX_SIGNED_DELTA_RAW {
            bail!("V4ConversionPool output is zero or exceeds signed int128 delta domain");
        }

        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let y_h = (out_raw as f64) / out_scale;
        let m = (self.multiplier_wad as f64) / WAD_F64;
        let spot_rate = if u_to_w {
            (1.0 / m) * (in_scale / out_scale)
        } else {
            m * (in_scale / out_scale)
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate: spot_rate,
            fee_bps: 0.0,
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
            bail!("V4ConversionPool '{}' is not initialized", self.meta.label);
        }
        let (u_to_w, dec_in, dec_out) = self.resolve_dir(token_in, token_out)?;
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let m = (self.multiplier_wad as f64) / WAD_F64;
        let r0 = if u_to_w {
            (1.0 / m) * (in_scale / out_scale)
        } else {
            m * (in_scale / out_scale)
        };
        let max_in_raw = self.max_in_raw_for_dir(u_to_w);
        let max_out_raw = if u_to_w {
            U256::from_u128(max_in_raw)
                .mul_div(U256::from_u128(WAD_U128), U256::from_u128(self.multiplier_wad))
                .map(U256::to_u128_saturating)
                .unwrap_or(0)
        } else {
            U256::from_u128(max_in_raw)
                .mul_div(U256::from_u128(self.multiplier_wad), U256::from_u128(WAD_U128))
                .map(U256::to_u128_saturating)
                .unwrap_or(0)
        };
        Ok(PoolCurve {
            r0,
            r1: 0.0,
            r2: 0.0,
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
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
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let curve = self.curve(token_in, token_out, ctx)?;
        let out_scale = pow10_f64(curve.output_decimals);
        Ok(PoolCapacity {
            max_input_raw: curve.max_input_raw,
            max_input_human: curve.max_input_human,
            max_output_raw: curve.max_output_raw,
            max_output_human: (curve.max_output_raw as f64) / out_scale,
            virtual_reserve_in: curve.max_input_human,
            virtual_reserve_out: (curve.max_output_raw as f64) / out_scale,
            spot_rate: curve.r0,
        })
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let mut preview_cd = Vec::with_capacity(36);
        preview_cd.extend_from_slice(&*SEL_PREVIEW_REDEEM);
        preview_cd.extend_from_slice(&U256::from_u128(WAD_U128).to_be_bytes());
        vec![
            RpcCallSpec {
                tag: RPC_TAG_V4_CONV_MULTIPLIER,
                to: self.underlying.address,
                calldata: SEL_GET_CURRENT_MULTIPLIER.to_vec(),
            },
            RpcCallSpec {
                tag: RPC_TAG_V4_CONV_FEE_PER_PERIOD,
                to: self.underlying.address,
                calldata: SEL_FEE_PER_PERIOD.to_vec(),
            },
            RpcCallSpec {
                tag: RPC_TAG_V4_CONV_PREVIEW_REDEEM,
                to: self.wrapped.address,
                calldata: preview_cd,
            },
        ]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, rate_raw)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_V4_CONV_MULTIPLIER)
        else {
            return Ok(false);
        };
        let Some((_, fee_raw)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_V4_CONV_FEE_PER_PERIOD)
        else {
            self.ready = false;
            bail!("missing V4Conversion feePerPeriod() response");
        };
        let Some((_, preview_raw)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_V4_CONV_PREVIEW_REDEEM)
        else {
            self.ready = false;
            bail!("missing V4Conversion previewRedeem(1e18) response");
        };
        // Fail closed on non-zero feePerPeriod, invalid multiplier, or vault mismatch.
        if rate_raw.len() != 96 || fee_raw.len() != 32 || preview_raw.len() != 32 {
            self.ready = false;
            bail!("invalid V4Conversion RPC response lengths");
        }
        let fee = read_abi_u256(fee_raw, 0).unwrap_or(U256::MAX);
        if !fee.is_zero() {
            self.ready = false;
            bail!("unsupported non-zero V4Conversion feePerPeriod");
        }
        let multiplier = read_abi_u256(rate_raw, 0)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| {
                self.ready = false;
                anyhow::anyhow!("invalid V4Conversion multiplier")
            })?;
        let preview = read_abi_u256(preview_raw, 0)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| {
                self.ready = false;
                anyhow::anyhow!("invalid V4Conversion previewRedeem")
            })?;
        if multiplier == 0 || preview != multiplier {
            self.ready = false;
            bail!("V4Conversion multiplier ({multiplier}) disagrees with previewRedeem ({preview})");
        }
        let changed = !self.ready || self.multiplier_wad != multiplier;
        self.set_multiplier(multiplier, block.block_number);
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready()
            && responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_V4_CONV_MULTIPLIER)
            && responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_V4_CONV_FEE_PER_PERIOD)
            && responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_V4_CONV_PREVIEW_REDEEM)
    }
}
