//! LFJ POE (`OraclePool` / Proof-of-Execution) venue model (`ILFJPOEPool`).
//!
//! Supports both:
//! 1. **In-memory deterministic oracle-anchored bin/inventory model (zero RPC):**
//!    Oracle reference price (`oracle_price_wad`: `tokenY / tokenX`), directional stepped liquidity
//!    bins (per-bin spread bps + raw output capacity), strict inventory bounds (`reserve_x`,
//!    `reserve_y`), and strict full-input fill semantics (matching `LFJPOEAdapter`, which rejects
//!    partial consumption at the inventory boundary by default).
//! 2. **View-quote RPC ladder mode:** Batched `ILFJPOEPool.getQuote(bool swapXtoY, uint256 amountIn)`
//!    polling across configurable sample ladders, rejecting partial fills (`amountInUsed != amountIn`).

use crate::math::{U256, WAD_F64, fn_selector, pow10_f64, read_abi_u256};
use crate::models::sampled::{SampledCurveLadder, fit_sampled_curve};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    RpcCallSpec, TokenInfo, UpdateMode, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_LFJ_X_TO_Y_BASE: u32 = 1_000;
pub const RPC_TAG_LFJ_Y_TO_X_BASE: u32 = 2_000;

pub static SEL_LFJ_GET_QUOTE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getQuote(bool,uint256)"));

/// One stepped liquidity tranche in an LFJ POE oracle pool.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct LfjPoeTranche {
    /// Additional spread/fee in basis points applied to the oracle price for this tranche.
    pub spread_bps: f64,
    /// Maximum raw input atoms fillable inside this tranche.
    pub max_input_raw: u128,
}

/// Deterministic model of an LFJ POE (`OraclePool`) venue.
#[derive(Clone, Debug)]
pub struct LfjPoePool {
    meta: PoolMetadata,
    token_x: TokenInfo,
    token_y: TokenInfo,
    /// Oracle reference price in `1e18` WAD (human `token_y` per human `token_x`).
    oracle_price_wad: u128,
    reserve_x: u128,
    reserve_y: u128,
    /// Ordered tranches for `X -> Y` (best/tightest spread first).
    tranches_x_to_y: Vec<LfjPoeTranche>,
    /// Ordered tranches for `Y -> X` (best/tightest spread first).
    tranches_y_to_x: Vec<LfjPoeTranche>,
    /// Configurable `getQuote(bool,uint256)` RPC probe ladders.
    probe_x_to_y: Vec<u128>,
    probe_y_to_x: Vec<u128>,
    ladder_x_to_y: SampledCurveLadder,
    ladder_y_to_x: SampledCurveLadder,
    /// Rejects partial fills at inventory boundaries (default `true`, matching `LFJPOEAdapter`).
    reject_partial_fills: bool,
    cliff_ratio: Option<f64>,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl LfjPoePool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }
    /// Select the incremental rate floor as a share of spot for curve fitting.
    /// None uses the entire sampled ladder.
    pub fn with_cliff_ratio(mut self, ratio: Option<f64>) -> Self {
        self.cliff_ratio = ratio;
        self
    }

    pub fn new(
        pool_address: [u8; 20],
        label: impl Into<String>,
        token_x: TokenInfo,
        token_y: TokenInfo,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if token_x.address == token_y.address {
            bail!("LfjPoePool token_x and token_y must differ");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(pool_address),
            VenueKind::LfjPoe,
            label,
            vec![token_x, token_y],
        )
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            token_x,
            token_y,
            oracle_price_wad: 0,
            reserve_x: 0,
            reserve_y: 0,
            tranches_x_to_y: Vec::new(),
            tranches_y_to_x: Vec::new(),
            probe_x_to_y: Vec::new(),
            probe_y_to_x: Vec::new(),
            ladder_x_to_y: SampledCurveLadder::default(),
            ladder_y_to_x: SampledCurveLadder::default(),
            reject_partial_fills: true,
            cliff_ratio: None,
            base_gas: 235_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_quote_probe_ladders(
        mut self,
        x_to_y_amounts: Vec<u128>,
        y_to_x_amounts: Vec<u128>,
    ) -> Self {
        self.probe_x_to_y = x_to_y_amounts;
        self.probe_y_to_x = y_to_x_amounts;
        self
    }

    pub fn with_reject_partial_fills(mut self, reject: bool) -> Self {
        self.reject_partial_fills = reject;
        self
    }

    /// Sets oracle price (`token_y / token_x` WAD), raw reserves, and directional liquidity tranches.
    pub fn set_oracle_state(
        &mut self,
        oracle_price_wad: u128,
        reserve_x: u128,
        reserve_y: u128,
        tranches_x_to_y: Vec<LfjPoeTranche>,
        tranches_y_to_x: Vec<LfjPoeTranche>,
        block_number: u64,
    ) {
        self.oracle_price_wad = oracle_price_wad;
        self.reserve_x = reserve_x;
        self.reserve_y = reserve_y;
        self.tranches_x_to_y = tranches_x_to_y;
        self.tranches_y_to_x = tranches_y_to_x;
        self.ladder_x_to_y = SampledCurveLadder::default();
        self.ladder_y_to_x = SampledCurveLadder::default();
        self.ready = oracle_price_wad > 0 && (reserve_x > 0 || reserve_y > 0);
        self.last_block = block_number;
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.token_x.address && token_out == self.token_y.address {
            Ok(true) // X -> Y
        } else if token_in == self.token_y.address && token_out == self.token_x.address {
            Ok(false) // Y -> X
        } else {
            bail!("pair not supported by LfjPoePool '{}'", self.meta.label);
        }
    }

    fn use_sampled(&self, x_to_y: bool) -> bool {
        if x_to_y {
            self.tranches_x_to_y.is_empty() && !self.ladder_x_to_y.is_empty()
        } else {
            self.tranches_y_to_x.is_empty() && !self.ladder_y_to_x.is_empty()
        }
    }
}

impl VenuePool for LfjPoePool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready
            && (self.oracle_price_wad > 0
                || !self.ladder_x_to_y.is_empty()
                || !self.ladder_y_to_x.is_empty())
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
            token_x: self.token_x,
            token_y: self.token_y,
            oracle_price_wad: 0,
            reserve_x: 0,
            reserve_y: 0,
            tranches_x_to_y: Vec::new(),
            tranches_y_to_x: Vec::new(),
            probe_x_to_y: self.probe_x_to_y.clone(),
            probe_y_to_x: self.probe_y_to_x.clone(),
            ladder_x_to_y: SampledCurveLadder::default(),
            ladder_y_to_x: SampledCurveLadder::default(),
            reject_partial_fills: self.reject_partial_fills,
            cliff_ratio: self.cliff_ratio,
            base_gas: self.base_gas,
            ready: false,
            last_block: 0,
        }))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        !self.probe_x_to_y.is_empty() || !self.probe_y_to_x.is_empty()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("LfjPoePool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let x_to_y = self.resolve_dir(req.token_in, req.token_out)?;
        let (in_dec, out_dec) = if x_to_y {
            (self.token_x.decimals, self.token_y.decimals)
        } else {
            (self.token_y.decimals, self.token_x.decimals)
        };
        if self.use_sampled(x_to_y) {
            let ladder = if x_to_y {
                &self.ladder_x_to_y
            } else {
                &self.ladder_y_to_x
            };
            return ladder.quote(
                req.amount_in_raw,
                in_dec,
                out_dec,
                0.0,
                self.base_gas,
                self.reject_partial_fills,
            );
        }

        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let p_xy = (self.oracle_price_wad as f64) / WAD_F64;
        if p_xy <= 0.0 {
            bail!("LfjPoePool oracle price is zero");
        }
        let base_rate = if x_to_y { p_xy } else { 1.0 / p_xy };
        let reserve_out = if x_to_y { self.reserve_y } else { self.reserve_x };
        let tranches = if x_to_y {
            &self.tranches_x_to_y
        } else {
            &self.tranches_y_to_x
        };
        if reserve_out == 0 || tranches.is_empty() {
            bail!("LfjPoePool has no liquidity in this direction");
        }

        let mut remaining = req.amount_in_raw;
        let mut total_out_h = 0.0f64;
        let mut last_rate = 0.0f64;
        let mut first_spread_bps = tranches[0].spread_bps;
        let mut crossed = 0u32;
        let max_out_h = (reserve_out as f64) / out_scale;

        for tr in tranches {
            if remaining == 0 {
                break;
            }
            let rate = base_rate * (1.0 - tr.spread_bps / 10_000.0).max(0.0);
            if rate <= 0.0 || tr.max_input_raw == 0 {
                continue;
            }
            let take = remaining.min(tr.max_input_raw);
            let take_h = (take as f64) / in_scale;
            let step_out_h = take_h * rate;
            if total_out_h + step_out_h > max_out_h {
                let avail_out_h = (max_out_h - total_out_h).max(0.0);
                let avail_in_raw = ((avail_out_h / rate) * in_scale)
                    .floor()
                    .clamp(0.0, u128::MAX as f64) as u128;
                let actual_take = avail_in_raw.min(take);
                if actual_take > 0 {
                    let actual_out_h = ((actual_take as f64) / in_scale) * rate;
                    remaining = remaining.saturating_sub(actual_take);
                    total_out_h = (total_out_h + actual_out_h).min(max_out_h);
                    last_rate = rate;
                    first_spread_bps = tr.spread_bps;
                    crossed = crossed.saturating_add(1);
                }
                break;
            }
            total_out_h += step_out_h;
            remaining -= take;
            last_rate = rate;
            first_spread_bps = tr.spread_bps;
            crossed = crossed.saturating_add(1);
        }

        let consumed = req.amount_in_raw.saturating_sub(remaining);
        if self.reject_partial_fills && consumed < req.amount_in_raw {
            bail!(
                "LfjPoePool partial fill rejected (consumed {consumed} < requested {})",
                req.amount_in_raw
            );
        }
        let out_raw = (total_out_h * out_scale)
            .floor()
            .clamp(0.0, reserve_out as f64) as u128;
        if consumed == 0 || out_raw == 0 {
            bail!("LfjPoePool returned zero output");
        }
        let x_h = (consumed as f64) / in_scale;
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed,
            amount_out_raw: out_raw,
            effective_rate: ((out_raw as f64) / out_scale) / x_h,
            marginal_rate: last_rate,
            fee_bps: first_spread_bps,
            gas_estimate: self.base_gas,
            steps_crossed: crossed,
            partial_fill: consumed < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let x_to_y = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if x_to_y {
            (self.token_x.decimals, self.token_y.decimals)
        } else {
            (self.token_y.decimals, self.token_x.decimals)
        };
        if self.use_sampled(x_to_y) {
            let ladder = if x_to_y {
                &self.ladder_x_to_y
            } else {
                &self.ladder_y_to_x
            };
            return Ok(ladder.curve(in_dec, out_dec, self.base_gas, 0));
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
            0,
            self.cliff_ratio,
        ))
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let x_to_y = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if x_to_y {
            (self.token_x.decimals, self.token_y.decimals)
        } else {
            (self.token_y.decimals, self.token_x.decimals)
        };
        if self.use_sampled(x_to_y) {
            let ladder = if x_to_y {
                &self.ladder_x_to_y
            } else {
                &self.ladder_y_to_x
            };
            return Ok(ladder.capacity(in_dec, out_dec));
        }
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let p_xy = (self.oracle_price_wad as f64) / WAD_F64;
        let base_rate = if p_xy > 0.0 {
            if x_to_y { p_xy } else { 1.0 / p_xy }
        } else {
            0.0
        };
        let reserve_out = if x_to_y { self.reserve_y } else { self.reserve_x };
        let tranches = if x_to_y {
            &self.tranches_x_to_y
        } else {
            &self.tranches_y_to_x
        };
        let max_out_h = (reserve_out as f64) / out_scale;
        let mut total_in_raw = 0u128;
        let mut total_out_h = 0.0f64;
        for tr in tranches {
            let rate = base_rate * (1.0 - tr.spread_bps / 10_000.0).max(0.0);
            if rate <= 0.0 || tr.max_input_raw == 0 {
                continue;
            }
            let step_out = ((tr.max_input_raw as f64) / in_scale) * rate;
            if total_out_h + step_out >= max_out_h {
                let rem_out = (max_out_h - total_out_h).max(0.0);
                let add_in = ((rem_out / rate) * in_scale)
                    .floor()
                    .clamp(0.0, u128::MAX as f64) as u128;
                let actual_in = add_in.min(tr.max_input_raw);
                total_in_raw = total_in_raw.saturating_add(actual_in);
                total_out_h = (total_out_h + ((actual_in as f64) / in_scale) * rate).min(max_out_h);
                break;
            }
            total_in_raw = total_in_raw.saturating_add(tr.max_input_raw);
            total_out_h += step_out;
        }
        let spot_rate = tranches
            .first()
            .map(|t| base_rate * (1.0 - t.spread_bps / 10_000.0).max(0.0))
            .unwrap_or(0.0);
        let max_in_h = (total_in_raw as f64) / in_scale;
        let max_out_raw = (total_out_h * out_scale)
            .floor()
            .clamp(0.0, reserve_out as f64) as u128;
        Ok(PoolCapacity {
            max_input_raw: total_in_raw,
            max_input_human: max_in_h,
            max_output_raw: max_out_raw,
            max_output_human: total_out_h,
            virtual_reserve_in: max_in_h,
            virtual_reserve_out: total_out_h,
            spot_rate,
        })
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let pool = self.meta.key.primary_address();
        let mut specs = Vec::with_capacity(self.probe_x_to_y.len() + self.probe_y_to_x.len());
        let build = |tag: u32, x_to_y: bool, amt: u128| -> RpcCallSpec {
            let mut cd = Vec::with_capacity(4 + 64);
            cd.extend_from_slice(&*SEL_LFJ_GET_QUOTE);
            cd.extend_from_slice(&U256::from_u64(u64::from(x_to_y)).to_be_bytes());
            cd.extend_from_slice(&U256::from_u128(amt).to_be_bytes());
            RpcCallSpec {
                tag,
                to: pool,
                calldata: cd,
            }
        };
        for (i, &amt) in self.probe_x_to_y.iter().enumerate() {
            specs.push(build(RPC_TAG_LFJ_X_TO_Y_BASE + i as u32, true, amt));
        }
        for (i, &amt) in self.probe_y_to_x.iter().enumerate() {
            specs.push(build(RPC_TAG_LFJ_Y_TO_X_BASE + i as u32, false, amt));
        }
        specs
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut pts_xy = Vec::new();
        let mut pts_yx = Vec::new();
        let mut saw_xy = false;
        let mut saw_yx = false;
        for (tag, data) in responses {
            let (is_xy, req_amt) = if *tag >= RPC_TAG_LFJ_X_TO_Y_BASE
                && (*tag - RPC_TAG_LFJ_X_TO_Y_BASE) < self.probe_x_to_y.len() as u32
            {
                saw_xy = true;
                (true, self.probe_x_to_y[(*tag - RPC_TAG_LFJ_X_TO_Y_BASE) as usize])
            } else if *tag >= RPC_TAG_LFJ_Y_TO_X_BASE
                && (*tag - RPC_TAG_LFJ_Y_TO_X_BASE) < self.probe_y_to_x.len() as u32
            {
                saw_yx = true;
                (false, self.probe_y_to_x[(*tag - RPC_TAG_LFJ_Y_TO_X_BASE) as usize])
            } else {
                continue;
            };
            // getQuote(bool,uint256) -> (uint256 amountOut, uint256 amountInUsed, uint256 feeX, uint256 feeY)
            if data.len() < 64 {
                continue;
            }
            let (Some(out), Some(used)) = (
                read_abi_u256(data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(data, 32).and_then(U256::to_u128_checked),
            ) else {
                continue;
            };
            if out == 0 || used == 0 || (self.reject_partial_fills && used != req_amt) {
                continue;
            }
            if is_xy {
                pts_xy.push((used, out));
            } else {
                pts_yx.push((used, out));
            }
        }
        if !saw_xy && !saw_yx {
            return Ok(false);
        }
        let mut changed = false;
        if saw_xy {
            let next = SampledCurveLadder::from_samples(pts_xy);
            if next != self.ladder_x_to_y {
                self.ladder_x_to_y = next;
                changed = true;
            }
        }
        if saw_yx {
            let next = SampledCurveLadder::from_samples(pts_yx);
            if next != self.ladder_y_to_x {
                self.ladder_y_to_x = next;
                changed = true;
            }
        }
        let was_ready = self.ready;
        self.ready = self.oracle_price_wad > 0
            || !self.ladder_x_to_y.is_empty()
            || !self.ladder_y_to_x.is_empty();
        self.last_block = block.block_number;
        Ok(changed || self.ready != was_ready)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready() {
            return false;
        }
        let need_xy = !self.probe_x_to_y.is_empty();
        let need_yx = !self.probe_y_to_x.is_empty();
        if !need_xy && !need_yx {
            return false;
        }
        let has_xy = responses.iter().any(|(tag, _)| {
            *tag >= RPC_TAG_LFJ_X_TO_Y_BASE
                && (*tag - RPC_TAG_LFJ_X_TO_Y_BASE) < self.probe_x_to_y.len() as u32
        });
        let has_yx = responses.iter().any(|(tag, _)| {
            *tag >= RPC_TAG_LFJ_Y_TO_X_BASE
                && (*tag - RPC_TAG_LFJ_Y_TO_X_BASE) < self.probe_y_to_x.len() as u32
        });
        (!need_xy || has_xy) && (!need_yx || has_yx)
    }
}
