//! Native Liquid-Staking Token (LST) one-way direct mint venue model.
//!
//! Covers all five native-LST mint entrypoint variants supported by Moose's `NativeLSTMintAdapter`:
//! - `DepositUint256Receiver`: ERC-4626 `deposit(uint256,address)` (e.g., `previewDeposit` + `maxDeposit`).
//! - `DepositMonReceiverReferral`: `depositMON(address,uint256)`.
//! - `Receive`: direct native transfer fallback.
//! - `DepositUint96Receiver`: `deposit(uint96,address)` (capped at `u96::MAX`).
//! - `DepositUint96MinSharesReceiver`: `deposit(uint96,address)` with min-shares arg (capped at `u96::MAX`).
//!
//! Strictly one-way (`wrapped_native -> lst_token`): reverse sells are disabled and return zero
//! capacity, with zero price impact (`r1 = 0.0`, `r2 = 0.0`).

use crate::math::{
    U256, WAD_F64, WAD_U128, encode_address_word, fn_selector, pow10_f64, read_abi_u256,
};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    RpcCallSpec, TokenInfo, UpdateMode, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_LST_PREVIEW_DEPOSIT: u32 = 1;
pub const RPC_TAG_LST_MAX_DEPOSIT: u32 = 2;
pub const RPC_TAG_LST_TOTAL_ASSETS: u32 = 3;
pub const RPC_TAG_LST_TOTAL_SUPPLY: u32 = 4;

pub const MAX_UINT96_RAW: u128 = (1u128 << 96) - 1;

pub static SEL_PREVIEW_DEPOSIT: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("previewDeposit(uint256)"));
pub static SEL_MAX_DEPOSIT: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("maxDeposit(address)"));
pub static SEL_TOTAL_ASSETS: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("totalAssets()"));
pub static SEL_TOTAL_SUPPLY: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("totalSupply()"));

/// Native LST mint call variant matching `NativeLSTMintCallKind`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum NativeLstCallKind {
    DepositUint256Receiver,
    DepositMonReceiverReferral,
    Receive,
    DepositUint96Receiver,
    DepositUint96MinSharesReceiver,
}

impl NativeLstCallKind {
    #[inline]
    pub const fn abi_cap_raw(self) -> u128 {
        match self {
            Self::DepositUint96Receiver | Self::DepositUint96MinSharesReceiver => MAX_UINT96_RAW,
            _ => u128::MAX,
        }
    }
}

/// Deterministic one-way native-LST mint venue (`wrapped_native -> lst_token`).
#[derive(Clone, Debug)]
pub struct NativeLstMintPool {
    meta: PoolMetadata,
    wrapped_native: TokenInfo,
    lst_token: TokenInfo,
    call_kind: NativeLstCallKind,
    /// Exact rational exchange rate `shares_out = floor(assets_in * rate_num / rate_den)`.
    rate_num: u128,
    rate_den: u128,
    /// Optional mint fee in parts per million (`0` for zero-fee vaults).
    mint_fee_ppm: u32,
    /// Effective raw input deposit cap (bounded by `call_kind.abi_cap_raw()` and `maxDeposit`).
    max_deposit_raw: u128,
    /// Caller address passed to `maxDeposit(address)` during RPC polling.
    max_deposit_receiver: [u8; 20],
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl NativeLstMintPool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    pub fn new(
        lst_address: [u8; 20],
        label: impl Into<String>,
        wrapped_native: TokenInfo,
        lst_token: TokenInfo,
        call_kind: NativeLstCallKind,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if wrapped_native.address == lst_token.address {
            bail!("NativeLstMintPool wrapped_native and lst_token must differ");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(lst_address),
            VenueKind::NativeLstMint,
            label,
            vec![wrapped_native, lst_token],
        )
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            wrapped_native,
            lst_token,
            call_kind,
            rate_num: 0,
            rate_den: WAD_U128,
            mint_fee_ppm: 0,
            max_deposit_raw: call_kind.abi_cap_raw(),
            max_deposit_receiver: [0u8; 20],
            base_gas: 260_000,
            ready: false,
            last_block: 0,
        })
    }

    /// Sets the mint exchange rate as `shares_per_1e18_assets` (matching `previewDeposit(1e18)`).
    pub fn with_shares_per_wad(mut self, shares_per_wad: u128, block_number: u64) -> Self {
        self.set_rate(shares_per_wad, WAD_U128, block_number);
        self
    }

    pub fn with_mint_fee_ppm(mut self, fee_ppm: u32) -> Self {
        self.mint_fee_ppm = fee_ppm.min(999_999);
        self
    }

    pub fn with_max_deposit_raw(mut self, max_deposit_raw: u128) -> Self {
        self.max_deposit_raw = max_deposit_raw.min(self.call_kind.abi_cap_raw());
        self
    }

    pub fn with_max_deposit_receiver(mut self, receiver: [u8; 20]) -> Self {
        self.max_deposit_receiver = receiver;
        self
    }

    /// Updates the rational share minting rate (`rate_num / rate_den`, e.g. `totalSupply / totalAssets`).
    pub fn set_rate(&mut self, rate_num: u128, rate_den: u128, block_number: u64) {
        self.rate_num = rate_num;
        self.rate_den = rate_den;
        self.ready = rate_num > 0 && rate_den > 0;
        self.last_block = block_number;
    }

    #[inline]
    pub fn call_kind(&self) -> NativeLstCallKind {
        self.call_kind
    }

    #[inline]
    pub fn max_deposit_raw(&self) -> u128 {
        self.max_deposit_raw
    }

    fn is_mint_direction(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.wrapped_native.address && token_out == self.lst_token.address {
            Ok(true)
        } else if token_in == self.lst_token.address && token_out == self.wrapped_native.address {
            Ok(false)
        } else {
            bail!("pair not supported by NativeLstMintPool '{}'", self.meta.label);
        }
    }
}

impl VenuePool for NativeLstMintPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.rate_num > 0 && self.rate_den > 0
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        blank.rate_num = 0;
        blank.rate_den = WAD_U128;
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
            bail!("NativeLstMintPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        if !self.is_mint_direction(req.token_in, req.token_out)? {
            bail!("NativeLstMintPool '{}' is one-way mint only", self.meta.label);
        }
        if req.amount_in_raw > self.max_deposit_raw {
            bail!(
                "NativeLstMintPool input ({}) exceeds max_deposit ({})",
                req.amount_in_raw,
                self.max_deposit_raw
            );
        }
        let eff_in = if self.mint_fee_ppm == 0 {
            U256::from_u128(req.amount_in_raw)
        } else {
            U256::from_u128(req.amount_in_raw)
                .mul_div(
                    U256::from_u64(1_000_000 - u64::from(self.mint_fee_ppm)),
                    U256::from_u64(1_000_000),
                )
                .ok_or_else(|| anyhow::anyhow!("NativeLstMint fee overflow"))?
        };
        let out_raw = eff_in
            .mul_div(U256::from_u128(self.rate_num), U256::from_u128(self.rate_den))
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("NativeLstMint output overflow"))?;
        if out_raw == 0 {
            bail!("NativeLstMint produced zero shares");
        }

        let in_scale = pow10_f64(self.wrapped_native.decimals);
        let out_scale = pow10_f64(self.lst_token.decimals);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let y_h = (out_raw as f64) / out_scale;
        let gamma = 1.0 - f64::from(self.mint_fee_ppm) / 1_000_000.0;
        let spot_rate =
            gamma * ((self.rate_num as f64) / (self.rate_den as f64)) * (in_scale / out_scale);

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate: spot_rate,
            fee_bps: f64::from(self.mint_fee_ppm) / 100.0,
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
            bail!("NativeLstMintPool '{}' is not initialized", self.meta.label);
        }
        if !self.is_mint_direction(token_in, token_out)? {
            return Ok(PoolCurve {
                r0: 0.0,
                r1: 0.0,
                r2: 0.0,
                max_input_raw: 0,
                max_input_human: 0.0,
                max_output_raw: 0,
                input_decimals: self.lst_token.decimals,
                output_decimals: self.wrapped_native.decimals,
                gas_base: self.base_gas,
                gas_per_step: 0,
            });
        }
        let in_scale = pow10_f64(self.wrapped_native.decimals);
        let out_scale = pow10_f64(self.lst_token.decimals);
        let gamma = 1.0 - f64::from(self.mint_fee_ppm) / 1_000_000.0;
        let r0 = gamma * ((self.rate_num as f64) / (self.rate_den as f64)) * (in_scale / out_scale);
        let max_in_raw = self.max_deposit_raw;
        let eff_max_in = if self.mint_fee_ppm == 0 {
            U256::from_u128(max_in_raw)
        } else {
            U256::from_u128(max_in_raw)
                .mul_div(
                    U256::from_u64(1_000_000 - u64::from(self.mint_fee_ppm)),
                    U256::from_u64(1_000_000),
                )
                .unwrap_or(U256::ZERO)
        };
        let max_out_raw = eff_max_in
            .mul_div(U256::from_u128(self.rate_num), U256::from_u128(self.rate_den))
            .map(U256::to_u128_saturating)
            .unwrap_or(u128::MAX);
        Ok(PoolCurve {
            r0,
            r1: 0.0,
            r2: 0.0,
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            input_decimals: self.wrapped_native.decimals,
            output_decimals: self.lst_token.decimals,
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
        let addr = self.meta.key.primary_address();
        if self.call_kind == NativeLstCallKind::DepositUint256Receiver {
            let mut preview_cd = Vec::with_capacity(36);
            preview_cd.extend_from_slice(&*SEL_PREVIEW_DEPOSIT);
            preview_cd.extend_from_slice(&U256::from_u128(WAD_U128).to_be_bytes());
            let mut max_cd = Vec::with_capacity(36);
            max_cd.extend_from_slice(&*SEL_MAX_DEPOSIT);
            max_cd.extend_from_slice(&encode_address_word(self.max_deposit_receiver));
            vec![
                RpcCallSpec {
                    tag: RPC_TAG_LST_PREVIEW_DEPOSIT,
                    to: addr,
                    calldata: preview_cd,
                },
                RpcCallSpec {
                    tag: RPC_TAG_LST_MAX_DEPOSIT,
                    to: addr,
                    calldata: max_cd,
                },
            ]
        } else {
            vec![
                RpcCallSpec {
                    tag: RPC_TAG_LST_TOTAL_ASSETS,
                    to: addr,
                    calldata: SEL_TOTAL_ASSETS.to_vec(),
                },
                RpcCallSpec {
                    tag: RPC_TAG_LST_TOTAL_SUPPLY,
                    to: addr,
                    calldata: SEL_TOTAL_SUPPLY.to_vec(),
                },
            ]
        }
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut changed = false;
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_LST_MAX_DEPOSIT)
            && let Some(max_dep) = read_abi_u256(data, 0).map(U256::to_u128_saturating)
        {
            let bounded = max_dep.min(self.call_kind.abi_cap_raw());
            if bounded != self.max_deposit_raw {
                self.max_deposit_raw = bounded;
                changed = true;
            }
        }
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_LST_PREVIEW_DEPOSIT)
        {
            let shares = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NativeLst previewDeposit(1e18)"))?;
            if shares == 0 {
                self.ready = false;
                bail!("zero NativeLst previewDeposit(1e18)");
            }
            if !self.ready || self.rate_num != shares || self.rate_den != WAD_U128 {
                self.set_rate(shares, WAD_U128, block.block_number);
                changed = true;
            }
            return Ok(changed);
        }
        let assets_opt = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_LST_TOTAL_ASSETS)
            .and_then(|(_, d)| read_abi_u256(d, 0).and_then(U256::to_u128_checked));
        let supply_opt = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_LST_TOTAL_SUPPLY)
            .and_then(|(_, d)| read_abi_u256(d, 0).and_then(U256::to_u128_checked));
        if let (Some(assets), Some(supply)) = (assets_opt, supply_opt) {
            if assets == 0 || supply == 0 {
                self.ready = false;
                bail!("zero NativeLst totalAssets or totalSupply");
            }
            if !self.ready || self.rate_num != supply || self.rate_den != assets {
                self.set_rate(supply, assets, block.block_number);
                changed = true;
            }
        }
        let _ = WAD_F64;
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready() {
            return false;
        }
        let has_preview = responses
            .iter()
            .any(|(t, _)| *t == RPC_TAG_LST_PREVIEW_DEPOSIT);
        let has_ratio = responses
            .iter()
            .any(|(t, _)| *t == RPC_TAG_LST_TOTAL_ASSETS)
            && responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_LST_TOTAL_SUPPLY);
        has_preview || has_ratio
    }
}
