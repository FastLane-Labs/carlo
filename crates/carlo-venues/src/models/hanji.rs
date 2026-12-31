//! Hanji onchain CLOB venue model (`IHanjiOnchainCLOB` + `FastQuoterHelper`).
//!
//! Faithfully mirrors the deployed Hanji orderbook contract semantics:
//! - Lot-quantized input/output amounts (`lot_x`, `lot_y`), rejecting non-multiples.
//! - Exact 1e18-scaled aggressive taker fee (`ceil(executed_value * fee / 1e18)`).
//! - Sells (`token_x -> token_y`) require full input fill across bid levels.
//! - Buys (`token_y -> token_x`) cap ask prices at `999_999 * 1e15`, respect `asks_truncated`,
//!   and enforce the single-realized-lot remainder bound `(budget - spent) * shares <= spent`.
//! - Supports declarative RPC polling via `getConfig()` + `FastQuoterHelper.assembleOrderbookFromOrders`.

use crate::math::{
    U256, encode_address_word, fn_selector, pow10_f64, read_abi_address, read_abi_u256,
};
use crate::models::sampled::fit_sampled_curve;
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolKey, PoolMetadata, QuoteContext, QuoteRequest,
    RpcCallSpec, TokenInfo, UpdateMode, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_HANJI_CONFIG: u32 = 1;
pub const RPC_TAG_HANJI_BIDS: u32 = 2;
pub const RPC_TAG_HANJI_ASKS: u32 = 3;

pub const HANJI_FEE_SCALE: u128 = 1_000_000_000_000_000_000;
/// Maximum ask price accepted by the Hanji market-buy entrypoint (`999_999 * 1e15`).
pub const HANJI_MAX_BUY_PRICE: u128 = 999_999_000_000_000_000_000;
pub const HANJI_DEFAULT_DEPTH_LIMIT: u32 = 32;

pub static SEL_HANJI_GET_CONFIG: LazyLock<[u8; 4]> = LazyLock::new(|| fn_selector("getConfig()"));
pub static SEL_HANJI_ASSEMBLE_BOOK: LazyLock<[u8; 4]> = LazyLock::new(|| {
    fn_selector("assembleOrderbookFromOrders(address,bool,uint24)")
});

/// Single Hanji orderbook price level in contract lot units (`price` token-Y lots per token-X lot).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HanjiLevel {
    pub price: u128,
    pub shares: u128,
}

/// Exact deterministic model of a Hanji onchain CLOB market.
#[derive(Clone, Debug)]
pub struct HanjiPool {
    meta: PoolMetadata,
    token_x: TokenInfo,
    token_y: TokenInfo,
    lot_x: u128,
    lot_y: u128,
    /// Aggressive taker fee rate in `1e18` units (`< 1e18`).
    fee_rate_1e18: u64,
    /// Optional `FastQuoterHelper` contract used for `assembleOrderbookFromOrders` RPC polling.
    fast_quoter_helper: Option<[u8; 20]>,
    depth_limit: u32,
    /// Bids sorted strictly descending by `price`.
    bids: Vec<HanjiLevel>,
    /// Asks sorted strictly ascending by `price` (filtered to `price <= HANJI_MAX_BUY_PRICE`).
    asks: Vec<HanjiLevel>,
    asks_truncated: bool,
    cliff_ratio: Option<f64>,
    base_gas: u64,
    gas_per_level: u64,
    ready: bool,
    last_block: u64,
}

impl HanjiPool {
    /// Select the incremental rate floor as a share of spot for curve fitting.
    /// None uses the entire sampled ladder.
    pub fn with_cliff_ratio(mut self, ratio: Option<f64>) -> Self {
        self.cliff_ratio = ratio;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub fn new(
        market: [u8; 20],
        label: impl Into<String>,
        token_x: TokenInfo,
        token_y: TokenInfo,
        lot_x: u128,
        lot_y: u128,
        fee_rate_1e18: u64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if lot_x == 0 || lot_y == 0 {
            bail!("Hanji lot sizes must be positive");
        }
        if u128::from(fee_rate_1e18) >= HANJI_FEE_SCALE {
            bail!("Hanji fee_rate_1e18 must be < 1e18");
        }
        let meta = PoolMetadata::new(
            PoolKey::Address(market),
            VenueKind::Hanji,
            label,
            vec![token_x, token_y],
        )
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            token_x,
            token_y,
            lot_x,
            lot_y,
            fee_rate_1e18,
            fast_quoter_helper: None,
            depth_limit: HANJI_DEFAULT_DEPTH_LIMIT,
            bids: Vec::new(),
            asks: Vec::new(),
            asks_truncated: false,
            cliff_ratio: Some(crate::models::sampled::ORDERBOOK_CLIFF_FLOOR_RATIO),
            base_gas: 235_000,
            gas_per_level: 15_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_fast_quoter_helper(mut self, helper: [u8; 20], depth_limit: u32) -> Self {
        self.fast_quoter_helper = Some(helper);
        self.depth_limit = depth_limit;
        self
    }

    pub fn with_gas_model(mut self, base_gas: u64, gas_per_level: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_level = gas_per_level;
        self
    }

    /// Replaces bids and asks with validated levels.
    pub fn set_book(
        &mut self,
        bids: Vec<HanjiLevel>,
        mut asks: Vec<HanjiLevel>,
        mut asks_truncated: bool,
        block_number: u64,
    ) -> Result<()> {
        validate_levels(&bids, false)?;
        validate_levels(&asks, true)?;
        if let Some(pos) = asks.iter().position(|lvl| lvl.price > HANJI_MAX_BUY_PRICE) {
            asks.truncate(pos);
            asks_truncated = false;
        }
        self.bids = bids;
        self.asks = asks;
        self.asks_truncated = asks_truncated;
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block_number;
        Ok(())
    }

    #[inline]
    pub fn lot_x(&self) -> u128 {
        self.lot_x
    }

    #[inline]
    pub fn lot_y(&self) -> u128 {
        self.lot_y
    }

    #[inline]
    pub fn fee_rate_1e18(&self) -> u64 {
        self.fee_rate_1e18
    }

    #[inline]
    pub fn bids(&self) -> &[HanjiLevel] {
        &self.bids
    }

    #[inline]
    pub fn asks(&self) -> &[HanjiLevel] {
        &self.asks
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.token_x.address && token_out == self.token_y.address {
            Ok(true) // sell X -> Y
        } else if token_in == self.token_y.address && token_out == self.token_x.address {
            Ok(false) // buy X with Y
        } else {
            bail!("pair not supported by Hanji pool '{}'", self.meta.label);
        }
    }
}

fn validate_levels(levels: &[HanjiLevel], is_ask: bool) -> Result<()> {
    const MAX_PRICE_72: u128 = (1u128 << 72) - 1;
    for (i, lvl) in levels.iter().enumerate() {
        if lvl.price == 0 || lvl.price > MAX_PRICE_72 || lvl.shares == 0 {
            bail!("invalid Hanji depth level");
        }
        if i > 0 {
            let prev = levels[i - 1].price;
            if (is_ask && lvl.price <= prev) || (!is_ask && lvl.price >= prev) {
                bail!("unordered Hanji depth levels");
            }
        }
    }
    Ok(())
}

/// Computes `ceil(value * fee_rate / HANJI_FEE_SCALE)` in exact 512-bit intermediate precision.
#[inline]
fn ceil_fee_lots(value: U256, fee_rate_1e18: u64) -> Result<U256> {
    if fee_rate_1e18 == 0 || value.is_zero() {
        return Ok(U256::ZERO);
    }
    value
        .mul_div_ceil(U256::from_u64(fee_rate_1e18), U256::from_u128(HANJI_FEE_SCALE))
        .ok_or_else(|| anyhow::anyhow!("Hanji fee overflow"))
}

/// Finds the largest `v` such that `v + ceil(v * fee / 1e18) <= budget`.
fn max_buy_exec_value(budget: U256, fee_rate_1e18: u64) -> Result<U256> {
    if fee_rate_1e18 == 0 {
        return Ok(budget);
    }
    let scale = U256::from_u128(HANJI_FEE_SCALE);
    let denom = scale
        .checked_add(U256::from_u64(fee_rate_1e18))
        .ok_or_else(|| anyhow::anyhow!("Hanji fee scale overflow"))?;
    let mut v = budget
        .mul_div(scale, denom)
        .ok_or_else(|| anyhow::anyhow!("Hanji buy value overflow"))?;
    while !v.is_zero() {
        let total = v.saturating_add(ceil_fee_lots(v, fee_rate_1e18)?);
        if total <= budget {
            break;
        }
        v = v.saturating_sub(U256::ONE);
    }
    if let Some(next) = v.checked_add(U256::ONE) {
        let total = next.saturating_add(ceil_fee_lots(next, fee_rate_1e18)?);
        if total <= budget {
            v = next;
        }
    }
    Ok(v)
}

impl VenuePool for HanjiPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && (!self.bids.is_empty() || !self.asks.is_empty())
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
            lot_x: self.lot_x,
            lot_y: self.lot_y,
            fee_rate_1e18: self.fee_rate_1e18,
            fast_quoter_helper: self.fast_quoter_helper,
            depth_limit: self.depth_limit,
            bids: Vec::new(),
            asks: Vec::new(),
            asks_truncated: false,
            cliff_ratio: self.cliff_ratio,
            base_gas: self.base_gas,
            gas_per_level: self.gas_per_level,
            ready: false,
            last_block: 0,
        }))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        self.fast_quoter_helper.is_some()
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("Hanji pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let sell_x = self.resolve_dir(req.token_in, req.token_out)?;
        let (input_lot, output_lot, in_dec, out_dec) = if sell_x {
            (
                self.lot_x,
                self.lot_y,
                self.token_x.decimals,
                self.token_y.decimals,
            )
        } else {
            (
                self.lot_y,
                self.lot_x,
                self.token_y.decimals,
                self.token_x.decimals,
            )
        };
        if !req.amount_in_raw.is_multiple_of(input_lot) {
            bail!(
                "Hanji amount_in_raw ({}) is not a multiple of input lot ({})",
                req.amount_in_raw,
                input_lot
            );
        }
        let budget_u128 = req.amount_in_raw / input_lot;
        if budget_u128 == 0 {
            bail!("Hanji input lots must be positive");
        }
        let budget = U256::from_u128(budget_u128);
        let levels = if sell_x { &self.bids } else { &self.asks };
        if levels.is_empty() {
            bail!("Hanji orderbook side is empty");
        }

        let mut remaining = if sell_x {
            budget
        } else {
            max_buy_exec_value(budget, self.fee_rate_1e18)?
        };
        let mut shares = U256::ZERO;
        let mut value = U256::ZERO;
        let mut crossed = 0u32;
        let mut last_price = 0u128;

        for lvl in levels {
            if remaining.is_zero() {
                break;
            }
            let price = U256::from_u128(lvl.price);
            let lvl_shares = U256::from_u128(lvl.shares);
            let take = if sell_x {
                remaining.min(lvl_shares)
            } else {
                let max_take = remaining.checked_div(price).unwrap_or(U256::ZERO);
                if max_take.is_zero() {
                    break;
                }
                max_take.min(lvl_shares)
            };
            let cost = take
                .checked_mul(price)
                .ok_or_else(|| anyhow::anyhow!("Hanji level cost overflow"))?;
            shares = shares
                .checked_add(take)
                .ok_or_else(|| anyhow::anyhow!("Hanji shares overflow"))?;
            value = value
                .checked_add(cost)
                .ok_or_else(|| anyhow::anyhow!("Hanji value overflow"))?;
            remaining = if sell_x {
                remaining.saturating_sub(take)
            } else {
                remaining.saturating_sub(cost)
            };
            last_price = lvl.price;
            crossed = crossed.saturating_add(1);
        }

        if shares.is_zero() || shares.to_u128_checked().is_none() || value.to_u128_checked().is_none()
        {
            bail!("Hanji fill empty or exceeded uint128 bounds");
        }

        let fee_lots = ceil_fee_lots(value, self.fee_rate_1e18)?;
        let (consumed_raw, output_raw) = if sell_x {
            if !remaining.is_zero() {
                bail!("Hanji sell could not be fully filled");
            }
            if fee_lots >= value {
                bail!("Hanji sell fee exceeds executed value");
            }
            let net_value = value.saturating_sub(fee_lots);
            let out = net_value
                .checked_mul(U256::from_u128(output_lot))
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Hanji sell output overflow"))?;
            if out == 0 {
                bail!("Hanji sell output is zero");
            }
            (req.amount_in_raw, out)
        } else {
            if self.asks_truncated
                && let Some(last) = self.asks.last()
                && remaining >= U256::from_u128(last.price)
            {
                bail!("Hanji asks truncated before completing buy quote");
            }
            let spent = value
                .checked_add(fee_lots)
                .ok_or_else(|| anyhow::anyhow!("Hanji spent overflow"))?;
            if spent > budget {
                bail!("Hanji buy spent exceeded budget");
            }
            let refund = budget.saturating_sub(spent);
            // Enforce single-realized-lot remainder bound: refund * shares <= spent.
            let lhs = refund
                .checked_mul(shares)
                .ok_or_else(|| anyhow::anyhow!("Hanji refund check overflow"))?;
            if lhs > spent {
                bail!("Hanji buy remainder exceeds one realized lot");
            }
            let consumed = spent
                .checked_mul(U256::from_u128(input_lot))
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Hanji consumed overflow"))?;
            let out = shares
                .checked_mul(U256::from_u128(output_lot))
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Hanji buy output overflow"))?;
            if consumed == 0 || out == 0 {
                bail!("Hanji buy produced zero fill");
            }
            (consumed, out)
        };

        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let x_h = (consumed_raw as f64) / in_scale;
        let y_h = (output_raw as f64) / out_scale;
        let fee_frac = (self.fee_rate_1e18 as f64) / (HANJI_FEE_SCALE as f64);
        let lot_ratio = if sell_x {
            ((last_price as f64) * (self.lot_y as f64) / out_scale)
                / ((self.lot_x as f64) / in_scale)
                * (1.0 - fee_frac)
        } else if last_price > 0 {
            ((self.lot_x as f64) / out_scale)
                / ((last_price as f64) * (self.lot_y as f64) / in_scale)
                / (1.0 + fee_frac)
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed_raw,
            amount_out_raw: output_raw,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate: lot_ratio.max(0.0),
            fee_bps: fee_frac * 10_000.0,
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(crossed).saturating_mul(self.gas_per_level)),
            steps_crossed: crossed,
            partial_fill: consumed_raw < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let cap = self.capacity(token_in, token_out, ctx)?;
        let sell_x = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec, quantum) = if sell_x {
            (self.token_x.decimals, self.token_y.decimals, self.lot_x)
        } else {
            (self.token_y.decimals, self.token_x.decimals, self.lot_y)
        };
        Ok(fit_sampled_curve(
            self,
            token_in,
            token_out,
            ctx,
            cap,
            in_dec,
            out_dec,
            quantum,
            self.base_gas,
            self.gas_per_level,
            self.cliff_ratio,
        ))
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let sell_x = self.resolve_dir(token_in, token_out)?;
        let fee_frac = (self.fee_rate_1e18 as f64) / (HANJI_FEE_SCALE as f64);
        let (in_dec, out_dec) = if sell_x {
            (self.token_x.decimals, self.token_y.decimals)
        } else {
            (self.token_y.decimals, self.token_x.decimals)
        };
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);

        if sell_x {
            let mut total_shares = U256::ZERO;
            let mut total_val = U256::ZERO;
            for lvl in &self.bids {
                total_shares = total_shares.saturating_add(U256::from_u128(lvl.shares));
                total_val = total_val
                    .saturating_add(U256::from_u128(lvl.shares).checked_mul(U256::from_u128(lvl.price)).unwrap_or(U256::MAX));
            }
            let fee = ceil_fee_lots(total_val, self.fee_rate_1e18).unwrap_or(U256::ZERO);
            let net_val = total_val.saturating_sub(fee);
            let max_in_raw = total_shares
                .checked_mul(U256::from_u128(self.lot_x))
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            let max_out_raw = net_val
                .checked_mul(U256::from_u128(self.lot_y))
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            let spot_rate = self
                .bids
                .first()
                .map(|lvl| {
                    ((lvl.price as f64) * (self.lot_y as f64) / out_scale)
                        / ((self.lot_x as f64) / in_scale)
                        * (1.0 - fee_frac)
                })
                .unwrap_or(0.0);
            let max_in_h = (max_in_raw as f64) / in_scale;
            let max_out_h = (max_out_raw as f64) / out_scale;
            Ok(PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: max_out_raw,
                max_output_human: max_out_h,
                virtual_reserve_in: max_in_h,
                virtual_reserve_out: max_out_h,
                spot_rate,
            })
        } else {
            let mut total_shares = U256::ZERO;
            let mut total_val = U256::ZERO;
            for lvl in &self.asks {
                total_shares = total_shares.saturating_add(U256::from_u128(lvl.shares));
                total_val = total_val
                    .saturating_add(U256::from_u128(lvl.shares).checked_mul(U256::from_u128(lvl.price)).unwrap_or(U256::MAX));
            }
            let fee = ceil_fee_lots(total_val, self.fee_rate_1e18).unwrap_or(U256::ZERO);
            let gross_val = total_val.saturating_add(fee);
            let max_in_raw = gross_val
                .checked_mul(U256::from_u128(self.lot_y))
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            let max_out_raw = total_shares
                .checked_mul(U256::from_u128(self.lot_x))
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            let spot_rate = self
                .asks
                .first()
                .filter(|lvl| lvl.price > 0)
                .map(|lvl| {
                    ((self.lot_x as f64) / out_scale)
                        / ((lvl.price as f64) * (self.lot_y as f64) / in_scale)
                        / (1.0 + fee_frac)
                })
                .unwrap_or(0.0);
            let max_in_h = (max_in_raw as f64) / in_scale;
            let max_out_h = (max_out_raw as f64) / out_scale;
            Ok(PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: max_out_raw,
                max_output_human: max_out_h,
                virtual_reserve_in: max_in_h,
                virtual_reserve_out: max_out_h,
                spot_rate,
            })
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let market = self.meta.key.primary_address();
        let mut specs = vec![RpcCallSpec {
            tag: RPC_TAG_HANJI_CONFIG,
            to: market,
            calldata: SEL_HANJI_GET_CONFIG.to_vec(),
        }];
        if let Some(helper) = self.fast_quoter_helper {
            for (tag, is_ask) in [(RPC_TAG_HANJI_BIDS, false), (RPC_TAG_HANJI_ASKS, true)] {
                let mut cd = Vec::with_capacity(4 + 96);
                cd.extend_from_slice(&*SEL_HANJI_ASSEMBLE_BOOK);
                cd.extend_from_slice(&encode_address_word(market));
                cd.extend_from_slice(&U256::from_u64(u64::from(is_ask)).to_be_bytes());
                cd.extend_from_slice(&U256::from_u64(u64::from(self.depth_limit)).to_be_bytes());
                specs.push(RpcCallSpec {
                    tag,
                    to: helper,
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
        if let Some((_, data)) = responses.iter().find(|(t, _)| *t == RPC_TAG_HANJI_CONFIG) {
            if data.len() != 13 * 32 {
                bail!("invalid Hanji getConfig() length: {}", data.len());
            }
            let lot_x = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji lotX"))?;
            let lot_y = read_abi_u256(data, 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji lotY"))?;
            let tok_x = read_abi_address(data, 64)
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji tokenX"))?;
            let tok_y = read_abi_address(data, 96)
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji tokenY"))?;
            let aggressive = read_abi_u256(data, 9 * 32)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji aggressive fee"))?;
            let payout = read_abi_u256(data, 11 * 32)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u64::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid Hanji payout fee"))?;
            if tok_x != self.token_x.address || tok_y != self.token_y.address {
                bail!("Hanji getConfig() token mismatch");
            }
            if lot_x == 0 || lot_y == 0 || payout != 0 || u128::from(aggressive) >= HANJI_FEE_SCALE {
                bail!("invalid or unsupported Hanji config parameters");
            }
            if self.lot_x != lot_x || self.lot_y != lot_y || self.fee_rate_1e18 != aggressive {
                self.lot_x = lot_x;
                self.lot_y = lot_y;
                self.fee_rate_1e18 = aggressive;
                changed = true;
            }
        }

        let bids_opt = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_HANJI_BIDS)
            .map(|(_, d)| decode_hanji_levels(d))
            .transpose()?;
        let asks_opt = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_HANJI_ASKS)
            .map(|(_, d)| decode_hanji_levels(d))
            .transpose()?;

        if bids_opt.is_some() || asks_opt.is_some() {
            let next_bids = bids_opt.unwrap_or_else(|| self.bids.clone());
            let (next_asks, asks_trunc) = match asks_opt {
                Some(a) => {
                    let trunc = a.len() >= self.depth_limit as usize;
                    (a, trunc)
                }
                None => (self.asks.clone(), self.asks_truncated),
            };
            let book_changed = !self.ready
                || next_bids != self.bids
                || next_asks != self.asks
                || asks_trunc != self.asks_truncated;
            self.set_book(next_bids, next_asks, asks_trunc, block.block_number)?;
            changed |= book_changed;
        }
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        // `getConfig()` alone never certifies orderbook depth after a block gap; require both
        // bid and ask depth responses from `FastQuoterHelper`.
        self.is_ready()
            && responses.iter().any(|(t, _)| *t == RPC_TAG_HANJI_BIDS)
            && responses.iter().any(|(t, _)| *t == RPC_TAG_HANJI_ASKS)
    }
}

fn decode_hanji_levels(raw: &[u8]) -> Result<Vec<HanjiLevel>> {
    if raw.len() < 128 || !raw.len().is_multiple_of(32) {
        bail!("invalid Hanji assembleOrderbookFromOrders payload");
    }
    let prices_off = read_abi_u256(raw, 0)
        .and_then(U256::to_u128_checked)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| anyhow::anyhow!("invalid Hanji prices offset"))?;
    let shares_off = read_abi_u256(raw, 32)
        .and_then(U256::to_u128_checked)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| anyhow::anyhow!("invalid Hanji shares offset"))?;
    let n_prices = read_abi_u256(raw, prices_off)
        .and_then(U256::to_u128_checked)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| anyhow::anyhow!("invalid Hanji prices len"))?;
    let n_shares = read_abi_u256(raw, shares_off)
        .and_then(U256::to_u128_checked)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| anyhow::anyhow!("invalid Hanji shares len"))?;
    if n_prices != n_shares {
        bail!("mismatched Hanji price/share array lengths");
    }
    let array_bytes = n_prices
        .checked_mul(32)
        .ok_or_else(|| anyhow::anyhow!("Hanji array length overflow"))?;
    let prices_end = prices_off
        .checked_add(32)
        .and_then(|v| v.checked_add(array_bytes))
        .ok_or_else(|| anyhow::anyhow!("Hanji prices range overflow"))?;
    let shares_end = shares_off
        .checked_add(32)
        .and_then(|v| v.checked_add(array_bytes))
        .ok_or_else(|| anyhow::anyhow!("Hanji shares range overflow"))?;
    if prices_end > raw.len() || shares_end > raw.len() {
        bail!(
            "Hanji orderbook payload truncated (len={}, need prices_end={}, shares_end={})",
            raw.len(),
            prices_end,
            shares_end
        );
    }
    let mut out = Vec::with_capacity(n_prices);
    for i in 0..n_prices {
        let p = read_abi_u256(raw, prices_off + 32 + i * 32)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid Hanji price[{i}]"))?;
        let s = read_abi_u256(raw, shares_off + 32 + i * 32)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid Hanji share[{i}]"))?;
        out.push(HanjiLevel { price: p, shares: s });
    }
    Ok(out)
}
