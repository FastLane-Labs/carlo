//! NadFun V2 bonding-curve and graduation-lifecycle venue model (`INadFunV2BondingCurve`).
//!
//! Models both phases of a NadFun V2 launched token:
//! - **Pre-graduation (`!graduated`):** Constant-product virtual-reserve bonding curve
//!   (`virtual_quote_reserve * virtual_token_reserve = k`) with protocol + creator fee, strict buy
//!   cap at `min_token_reserve`, sell cap at real quote reserve, and closed-form analytical
//!   `(r0, r1, r2)` derivatives.
//! - **Post-graduation (`graduated == true`):** Seamlessly delegates quotes to optional synced
//!   graduated DEX reserves (`graduated_reserves`), or marks the bonding curve inactive until
//!   the graduated pair is synced.
//! - Supports `getCurve(address)` 16-word ABI RPC decoding and `CurveBuy`/`CurveSell`/`CurveGraduate`
//!   log updates.

use crate::math::{
    U256, encode_address_word, event_topic, fn_selector, pow10_f64, read_abi_address,
    read_abi_bool, read_abi_u256,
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

pub const RPC_TAG_NADFUN_GET_CURVE: u32 = 1;
const FEE_DENOM_BPS: u128 = 10_000;

pub static TOPIC_NADFUN_BUY: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("CurveBuy(address,address,uint256,uint256)")
});
pub static TOPIC_NADFUN_SELL: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("CurveSell(address,address,uint256,uint256)")
});
pub static TOPIC_NADFUN_GRADUATE: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("CurveGraduate(address,address)"));
pub static SEL_NADFUN_GET_CURVE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getCurve(address)"));

/// Exact onchain `INadFunV2BondingCurve.Curve` snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NadFunCurveState {
    pub virtual_quote_reserve: u128,
    pub virtual_token_reserve: u128,
    pub k: U256,
    pub min_token_reserve: u128,
    pub initial_quote_reserve: u128,
    pub initial_token_reserve: u128,
    pub graduated: bool,
    /// Creator fee in basis points (added to `protocol_fee_bps`).
    pub creator_fee_bps: u16,
    pub pair: [u8; 20],
}

/// Deterministic NadFun V2 bonding-curve + graduated-pool lifecycle model.
#[derive(Clone, Debug)]
pub struct NadFunV2Pool {
    meta: PoolMetadata,
    bonding_curve_contract: [u8; 20],
    launched_token: TokenInfo,
    quote_token: TokenInfo,
    /// Protocol fee in basis points (default: 100 bps = 1%).
    protocol_fee_bps: u16,
    curve_state: NadFunCurveState,
    /// Optional post-graduation DEX reserves `(token_reserve, quote_reserve, fee_ppm)`.
    graduated_dex: Option<(u128, u128, u32)>,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl NadFunV2Pool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pair_address: [u8; 20],
        bonding_curve_contract: [u8; 20],
        label: impl Into<String>,
        launched_token: TokenInfo,
        quote_token: TokenInfo,
        protocol_fee_bps: u16,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if launched_token.address == quote_token.address {
            bail!("NadFunV2Pool launched token and quote token must differ");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(pair_address),
            VenueKind::NadFunV2,
            label,
            vec![launched_token, quote_token],
        )
        .with_subscribed_addresses(vec![bonding_curve_contract, pair_address])
        .with_subscribed_topics(vec![
            *TOPIC_NADFUN_BUY,
            *TOPIC_NADFUN_SELL,
            *TOPIC_NADFUN_GRADUATE,
        ])
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            bonding_curve_contract,
            launched_token,
            quote_token,
            protocol_fee_bps: protocol_fee_bps.min(9_999),
            curve_state: NadFunCurveState {
                virtual_quote_reserve: 0,
                virtual_token_reserve: 0,
                k: U256::ZERO,
                min_token_reserve: 0,
                initial_quote_reserve: 0,
                initial_token_reserve: 0,
                graduated: false,
                creator_fee_bps: 0,
                pair: pair_address,
            },
            graduated_dex: None,
            base_gas: 235_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_curve_state(mut self, state: NadFunCurveState, block_number: u64) -> Self {
        self.set_curve_state(state, block_number);
        self
    }

    pub fn with_graduated_dex_reserves(
        mut self,
        token_reserve: u128,
        quote_reserve: u128,
        fee_ppm: u32,
        block_number: u64,
    ) -> Self {
        self.set_graduated_dex_reserves(token_reserve, quote_reserve, fee_ppm, block_number);
        self
    }

    pub fn set_curve_state(&mut self, state: NadFunCurveState, block_number: u64) {
        self.curve_state = state;
        self.refresh_ready();
        self.last_block = block_number;
    }

    pub fn set_graduated_dex_reserves(
        &mut self,
        token_reserve: u128,
        quote_reserve: u128,
        fee_ppm: u32,
        block_number: u64,
    ) {
        self.graduated_dex = Some((token_reserve, quote_reserve, fee_ppm.min(999_999)));
        self.refresh_ready();
        self.last_block = block_number;
    }

    #[inline]
    pub fn curve_state(&self) -> &NadFunCurveState {
        &self.curve_state
    }

    fn refresh_ready(&mut self) {
        if self.curve_state.graduated {
            self.ready = self
                .graduated_dex
                .is_some_and(|(rt, rq, _)| rt > 0 && rq > 0);
        } else {
            self.ready = self.curve_state.virtual_quote_reserve > 0
                && self.curve_state.virtual_token_reserve > 0
                && !self.curve_state.k.is_zero();
        }
    }

    #[inline]
    fn total_fee_bps(&self) -> u128 {
        (u128::from(self.protocol_fee_bps) + u128::from(self.curve_state.creator_fee_bps))
            .min(FEE_DENOM_BPS - 1)
    }

    /// Returns `true` for buying `launched_token` with `quote_token`.
    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.quote_token.address && token_out == self.launched_token.address {
            Ok(true) // buy
        } else if token_in == self.launched_token.address && token_out == self.quote_token.address {
            Ok(false) // sell
        } else {
            bail!("pair not supported by NadFunV2Pool '{}'", self.meta.label);
        }
    }

    /// Active `(r_in, r_out, fee_frac, max_in_raw, max_out_raw)` in raw units.
    fn active_cp_params(&self, is_buy: bool) -> Result<(u128, u128, f64, u128, u128)> {
        if self.curve_state.graduated {
            let Some((rt, rq, fee_ppm)) = self.graduated_dex else {
                bail!("NadFunV2 pool graduated without synced DEX reserves");
            };
            let fee_frac = f64::from(fee_ppm) / 1_000_000.0;
            return if is_buy {
                Ok((rq, rt, fee_frac, rq, rt.saturating_sub(1)))
            } else {
                Ok((rt, rq, fee_frac, rt, rq.saturating_sub(1)))
            };
        }
        let vq = self.curve_state.virtual_quote_reserve;
        let vt = self.curve_state.virtual_token_reserve;
        let fee_bps = self.total_fee_bps();
        let fee_frac = (fee_bps as f64) / (FEE_DENOM_BPS as f64);
        if is_buy {
            // Cannot buy past `min_token_reserve`.
            let max_token_out = vt.saturating_sub(self.curve_state.min_token_reserve);
            let max_quote_in = if max_token_out == 0 || vt <= max_token_out {
                0
            } else {
                let target_vt = vt - max_token_out;
                let target_vq = self
                    .curve_state
                    .k
                    .checked_div(U256::from_u128(target_vt))
                    .map(U256::to_u128_saturating)
                    .unwrap_or(u128::MAX);
                let net_in = target_vq.saturating_sub(vq);
                U256::from_u128(net_in)
                    .mul_div(
                        U256::from_u128(FEE_DENOM_BPS),
                        U256::from_u128(FEE_DENOM_BPS - fee_bps),
                    )
                    .map(U256::to_u128_saturating)
                    .unwrap_or(u128::MAX)
            };
            Ok((vq, vt, fee_frac, max_quote_in, max_token_out))
        } else {
            // Cannot drain more quote than real quote reserve above initial virtual reserve.
            let real_quote = vq.saturating_sub(self.curve_state.initial_quote_reserve);
            let max_token_in = if real_quote == 0 {
                0
            } else {
                let target_vq = vq.saturating_sub(real_quote).max(1);
                let target_vt = self
                    .curve_state
                    .k
                    .checked_div(U256::from_u128(target_vq))
                    .map(U256::to_u128_saturating)
                    .unwrap_or(u128::MAX);
                target_vt.saturating_sub(vt)
            };
            Ok((vt, vq, fee_frac, max_token_in, real_quote))
        }
    }
}

impl VenuePool for NadFunV2Pool {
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
        blank.curve_state = NadFunCurveState {
            virtual_quote_reserve: 0,
            virtual_token_reserve: 0,
            k: U256::ZERO,
            min_token_reserve: 0,
            initial_quote_reserve: 0,
            initial_token_reserve: 0,
            graduated: false,
            creator_fee_bps: 0,
            pair: self.meta.key.primary_address(),
        };
        blank.graduated_dex = None;
        blank.ready = false;
        blank.last_block = 0;
        Some(Box::new(blank))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        !self.curve_state.graduated || self.graduated_dex.is_some()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("NadFunV2Pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let is_buy = self.resolve_dir(req.token_in, req.token_out)?;
        let (r_in, r_out, fee_frac, max_in_raw, max_out_raw) = self.active_cp_params(is_buy)?;
        if max_in_raw == 0 || max_out_raw == 0 {
            bail!("NadFunV2Pool has zero available liquidity in this direction");
        }
        if req.amount_in_raw > max_in_raw {
            bail!(
                "NadFunV2Pool input ({}) exceeds bonding-curve capacity ({max_in_raw})",
                req.amount_in_raw
            );
        }

        let (dec_in, dec_out) = if is_buy {
            (self.quote_token.decimals, self.launched_token.decimals)
        } else {
            (self.launched_token.decimals, self.quote_token.decimals)
        };
        let out_raw = if self.curve_state.graduated {
            let (_, _, fee_ppm) = self.graduated_dex.unwrap();
            let gamma_num = U256::from_u64(1_000_000 - u64::from(fee_ppm));
            let in_with_fee = U256::from_u128(req.amount_in_raw)
                .checked_mul(gamma_num)
                .ok_or_else(|| anyhow::anyhow!("NadFun graduated overflow"))?;
            let denom = U256::from_u128(r_in)
                .checked_mul(U256::from_u64(1_000_000))
                .and_then(|v| v.checked_add(in_with_fee))
                .ok_or_else(|| anyhow::anyhow!("NadFun graduated denom overflow"))?;
            in_with_fee
                .mul_div(U256::from_u128(r_out), denom)
                .map(U256::to_u128_saturating)
                .unwrap_or(0)
        } else {
            let fee_bps = self.total_fee_bps();
            if is_buy {
                // Buy: fee deducted from quote input before constant-product k.
                let dx_net = U256::from_u128(req.amount_in_raw)
                    .mul_div(
                        U256::from_u128(FEE_DENOM_BPS - fee_bps),
                        U256::from_u128(FEE_DENOM_BPS),
                    )
                    .ok_or_else(|| anyhow::anyhow!("NadFun buy fee overflow"))?;
                let new_vq = U256::from_u128(r_in)
                    .checked_add(dx_net)
                    .ok_or_else(|| anyhow::anyhow!("NadFun vq overflow"))?;
                let new_vt = self
                    .curve_state
                    .k
                    .mul_div_ceil(U256::ONE, new_vq)
                    .map(U256::to_u128_saturating)
                    .unwrap_or(r_out);
                r_out.saturating_sub(new_vt).min(max_out_raw)
            } else {
                // Sell: constant-product k then fee deducted from quote output.
                let new_vt = U256::from_u128(r_in)
                    .checked_add(U256::from_u128(req.amount_in_raw))
                    .ok_or_else(|| anyhow::anyhow!("NadFun vt overflow"))?;
                let new_vq = self
                    .curve_state
                    .k
                    .mul_div_ceil(U256::ONE, new_vt)
                    .map(U256::to_u128_saturating)
                    .unwrap_or(r_out);
                let gross_out = r_out.saturating_sub(new_vq);
                U256::from_u128(gross_out)
                    .mul_div(
                        U256::from_u128(FEE_DENOM_BPS - fee_bps),
                        U256::from_u128(FEE_DENOM_BPS),
                    )
                    .map(U256::to_u128_saturating)
                    .unwrap_or(0)
                    .min(max_out_raw)
            }
        };

        if out_raw == 0 {
            bail!("NadFunV2Pool swap returned zero output");
        }
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let x_h = (req.amount_in_raw as f64) / in_scale;
        let y_h = (out_raw as f64) / out_scale;
        let gamma = 1.0 - fee_frac;
        let r_in_h = (r_in as f64) / in_scale;
        let r_out_h = (r_out as f64) / out_scale;
        let eff_x = if is_buy || self.curve_state.graduated {
            gamma * x_h
        } else {
            x_h
        };
        let denom = r_in_h + eff_x;
        let marginal = if denom > 0.0 {
            gamma * r_out_h * r_in_h / (denom * denom)
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out_raw,
            effective_rate: y_h / x_h,
            marginal_rate: marginal,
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
        _ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!("NadFunV2Pool '{}' is not initialized", self.meta.label);
        }
        let is_buy = self.resolve_dir(token_in, token_out)?;
        let (r_in, r_out, fee_frac, max_in_raw, max_out_raw) = self.active_cp_params(is_buy)?;
        let (dec_in, dec_out) = if is_buy {
            (self.quote_token.decimals, self.launched_token.decimals)
        } else {
            (self.launched_token.decimals, self.quote_token.decimals)
        };
        let in_scale = pow10_f64(dec_in);
        let out_scale = pow10_f64(dec_out);
        let r_in_h = (r_in as f64) / in_scale;
        let r_out_h = (r_out as f64) / out_scale;
        let gamma = 1.0 - fee_frac;
        let r0 = gamma * r_out_h / r_in_h;
        // Fee on input (buy or graduated): beta = gamma / r_in_h; fee on output (bonding sell): beta = 1 / r_in_h.
        let beta = if is_buy || self.curve_state.graduated {
            gamma / r_in_h
        } else {
            1.0 / r_in_h
        };
        let r1 = -2.0 * r0 * beta;
        let r2 = 6.0 * r0 * beta * beta;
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
        let is_buy = self.resolve_dir(token_in, token_out)?;
        let (r_in, r_out, _, _, _) = self.active_cp_params(is_buy)?;
        let in_scale = pow10_f64(curve.input_decimals);
        let out_scale = pow10_f64(curve.output_decimals);
        Ok(PoolCapacity {
            max_input_raw: curve.max_input_raw,
            max_input_human: curve.max_input_human,
            max_output_raw: curve.max_output_raw,
            max_output_human: (curve.max_output_raw as f64) / out_scale,
            virtual_reserve_in: (r_in as f64) / in_scale,
            virtual_reserve_out: (r_out as f64) / out_scale,
            spot_rate: curve.r0,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if log.address != self.bonding_curve_contract
            && log.address != self.meta.key.primary_address()
        {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        let tok_topic = encode_address_word(self.launched_token.address);
        if topic0 == *TOPIC_NADFUN_GRADUATE {
            if log.topics.get(1) != Some(&tok_topic) {
                return VenueDeltaOutcome::Ignored;
            }
            self.curve_state.graduated = true;
            self.refresh_ready();
            self.last_block = block.block_number;
            return VenueDeltaOutcome::NeedsRpcRefresh("NadFunV2 token graduated");
        }
        if topic0 == *TOPIC_NADFUN_BUY || topic0 == *TOPIC_NADFUN_SELL {
            if log.topics.get(2) != Some(&tok_topic) && log.topics.get(1) != Some(&tok_topic) {
                return VenueDeltaOutcome::Ignored;
            }
            if self.curve_state.graduated {
                return VenueDeltaOutcome::Ignored;
            }
            let (Some(amt_in), Some(amt_out)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed NadFun swap log");
            };
            let fee_bps = self.total_fee_bps();
            if topic0 == *TOPIC_NADFUN_BUY {
                let net_in = U256::from_u128(amt_in)
                    .mul_div(
                        U256::from_u128(FEE_DENOM_BPS - fee_bps),
                        U256::from_u128(FEE_DENOM_BPS),
                    )
                    .map(U256::to_u128_saturating)
                    .unwrap_or(amt_in);
                self.curve_state.virtual_quote_reserve =
                    self.curve_state.virtual_quote_reserve.saturating_add(net_in);
                self.curve_state.virtual_token_reserve = self
                    .curve_state
                    .virtual_token_reserve
                    .saturating_sub(amt_out);
            } else {
                let gross_out = U256::from_u128(amt_out)
                    .mul_div(
                        U256::from_u128(FEE_DENOM_BPS),
                        U256::from_u128(FEE_DENOM_BPS - fee_bps),
                    )
                    .map(U256::to_u128_saturating)
                    .unwrap_or(amt_out);
                self.curve_state.virtual_token_reserve = self
                    .curve_state
                    .virtual_token_reserve
                    .saturating_add(amt_in);
                self.curve_state.virtual_quote_reserve = self
                    .curve_state
                    .virtual_quote_reserve
                    .saturating_sub(gross_out);
            }
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }
        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let mut cd = Vec::with_capacity(36);
        cd.extend_from_slice(&*SEL_NADFUN_GET_CURVE);
        cd.extend_from_slice(&encode_address_word(self.launched_token.address));
        vec![RpcCallSpec {
            tag: RPC_TAG_NADFUN_GET_CURVE,
            to: self.bonding_curve_contract,
            calldata: cd,
        }]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_NADFUN_GET_CURVE)
        else {
            return Ok(false);
        };
        // INadFunV2BondingCurve.Curve is a static 16-word struct (512 bytes):
        // 0: token, 1: creator, 2: quoteToken, 3: virtualQuoteReserve, 4: virtualTokenReserve,
        // 5: k, 6: minTokenReserve, 7: initialQuoteReserve, 8: initialTokenReserve,
        // 9: createdAtBlock, 10: graduated, 11: creatorFeeRate, 12: version, 13: dexType,
        // 14: pair, 15: graduateFee
        if data.len() < 16 * 32 {
            bail!("invalid NadFun getCurve() length: {}", data.len());
        }
        let tok = read_abi_address(data, 0)
            .ok_or_else(|| anyhow::anyhow!("invalid NadFun curve.token"))?;
        let quote = read_abi_address(data, 2 * 32)
            .ok_or_else(|| anyhow::anyhow!("invalid NadFun curve.quoteToken"))?;
        if tok != self.launched_token.address || quote != self.quote_token.address {
            bail!("NadFun getCurve() token pair mismatch");
        }
        let next = NadFunCurveState {
            virtual_quote_reserve: read_abi_u256(data, 3 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun virtualQuoteReserve"))?,
            virtual_token_reserve: read_abi_u256(data, 4 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun virtualTokenReserve"))?,
            k: read_abi_u256(data, 5 * 32)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun k"))?,
            min_token_reserve: read_abi_u256(data, 6 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun minTokenReserve"))?,
            initial_quote_reserve: read_abi_u256(data, 7 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun initialQuoteReserve"))?,
            initial_token_reserve: read_abi_u256(data, 8 * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun initialTokenReserve"))?,
            graduated: read_abi_bool(data, 10 * 32)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun graduated flag"))?,
            creator_fee_bps: read_abi_u256(data, 11 * 32)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u16::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun creatorFeeRate"))?,
            pair: read_abi_address(data, 14 * 32)
                .ok_or_else(|| anyhow::anyhow!("invalid NadFun pair"))?,
        };
        let changed = !self.ready || next != self.curve_state;
        self.set_curve_state(next, block.block_number);
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready() && responses.iter().any(|(t, _)| *t == RPC_TAG_NADFUN_GET_CURVE)
    }
}
