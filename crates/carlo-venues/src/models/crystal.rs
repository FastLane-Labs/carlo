//! Crystal onchain CLOB venue model (`ICrystalExchange` + `ICrystalMarket`).
//!
//! Supports both:
//! 1. **In-memory deterministic orderbook mode (zero RPC):** Sorted bid/ask price levels with
//!    external-settlement partial-fill quoting (`consumed_in_raw <= amount_in_raw`), tick-aligned
//!    level updates, and cliff-aware Moose curve fitting.
//! 2. **View-quote RPC ladder mode:** Batched `ICrystalExchange.getQuote(market, isBuy, true, false, amountIn, 0)`
//!    polling across configurable sell/buy sample ladders, matching Crystal's exact onchain
//!    external-settlement quote entrypoint.

use crate::math::{U256, WAD_F64, encode_address_word, fn_selector, pow10_f64, read_abi_u256};
use crate::models::sampled::{SampledCurveLadder, fit_orderbook_curve};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub const RPC_TAG_CRYSTAL_SELL_BASE: u32 = 1_000;
pub const RPC_TAG_CRYSTAL_BUY_BASE: u32 = 2_000;

pub static SEL_CRYSTAL_GET_QUOTE: LazyLock<[u8; 4]> = LazyLock::new(|| {
    fn_selector("getQuote(address,bool,bool,bool,uint256,uint256)")
});

/// Deterministic model of a Crystal onchain CLOB market.
#[derive(Clone, Debug)]
pub struct CrystalPool {
    meta: PoolMetadata,
    exchange: [u8; 20],
    base: TokenInfo,
    quote: TokenInfo,
    taker_fee_bps: f64,
    /// In-memory bids: WAD quote-per-base price -> raw base size.
    bids: BTreeMap<u128, u128>,
    /// In-memory asks: WAD quote-per-base price -> raw base size.
    asks: BTreeMap<u128, u128>,
    /// Optional `getQuote` RPC probe ladders (raw base inputs for sells, raw quote inputs for buys).
    sell_probe_amounts: Vec<u128>,
    buy_probe_amounts: Vec<u128>,
    /// Latest sampled ladders populated from `ICrystalExchange.getQuote` RPC responses.
    sell_ladder: SampledCurveLadder,
    buy_ladder: SampledCurveLadder,
    base_gas: u64,
    gas_per_level: u64,
    ready: bool,
    last_block: u64,
}

impl CrystalPool {
    pub fn new(
        market: [u8; 20],
        exchange: [u8; 20],
        label: impl Into<String>,
        base: TokenInfo,
        quote: TokenInfo,
        taker_fee_bps: f64,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Address(market),
            VenueKind::Crystal,
            label,
            vec![base, quote],
        )
        .with_subscribed_addresses(vec![market, exchange])
        .with_update_mode(update_mode);
        Self {
            meta,
            exchange,
            base,
            quote,
            taker_fee_bps: taker_fee_bps.clamp(0.0, 9_999.0),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            sell_probe_amounts: Vec::new(),
            buy_probe_amounts: Vec::new(),
            sell_ladder: SampledCurveLadder::default(),
            buy_ladder: SampledCurveLadder::default(),
            base_gas: 255_000,
            gas_per_level: 18_000,
            ready: false,
            last_block: 0,
        }
    }

    /// Configures raw input ladders polled via `ICrystalExchange.getQuote(...)`.
    pub fn with_quote_probe_ladders(
        mut self,
        sell_base_amounts: Vec<u128>,
        buy_quote_amounts: Vec<u128>,
    ) -> Self {
        self.sell_probe_amounts = sell_base_amounts;
        self.buy_probe_amounts = buy_quote_amounts;
        self
    }

    pub fn with_gas_model(mut self, base_gas: u64, gas_per_level: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_level = gas_per_level;
        self
    }

    /// Replaces the in-memory bid and ask books (clears sampled ladders so direct book dominates).
    pub fn replace_book(
        &mut self,
        bids: impl IntoIterator<Item = (u128, u128)>,
        asks: impl IntoIterator<Item = (u128, u128)>,
        block_number: u64,
    ) {
        self.bids.clear();
        for (p, s) in bids {
            if p > 0 && s > 0 {
                self.bids.insert(p, s);
            }
        }
        self.asks.clear();
        for (p, s) in asks {
            if p > 0 && s > 0 {
                self.asks.insert(p, s);
            }
        }
        self.sell_ladder = SampledCurveLadder::default();
        self.buy_ladder = SampledCurveLadder::default();
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block_number;
    }

    /// Applies an incremental signed raw base-size delta to a bid or ask level.
    pub fn apply_level_delta(
        &mut self,
        is_bid: bool,
        price_wad: u128,
        size_delta_raw: i128,
        block: &BlockContext,
    ) -> VenueDeltaOutcome {
        if price_wad == 0 || size_delta_raw == 0 {
            return VenueDeltaOutcome::Ignored;
        }
        let side = if is_bid { &mut self.bids } else { &mut self.asks };
        let cur = side.get(&price_wad).copied().unwrap_or(0);
        let next = if size_delta_raw >= 0 {
            cur.saturating_add(size_delta_raw as u128)
        } else {
            cur.saturating_sub(size_delta_raw.unsigned_abs())
        };
        if next == 0 {
            side.remove(&price_wad);
        } else {
            side.insert(price_wad, next);
        }
        self.ready = !self.bids.is_empty()
            || !self.asks.is_empty()
            || !self.sell_ladder.is_empty()
            || !self.buy_ladder.is_empty();
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::OrderBookUpdate),
        }
    }

    #[inline]
    pub fn exchange(&self) -> [u8; 20] {
        self.exchange
    }

    #[inline]
    pub fn bids(&self) -> &BTreeMap<u128, u128> {
        &self.bids
    }

    #[inline]
    pub fn asks(&self) -> &BTreeMap<u128, u128> {
        &self.asks
    }

    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.base.address && token_out == self.quote.address {
            Ok(true) // sell base -> quote (isBuy = false)
        } else if token_in == self.quote.address && token_out == self.base.address {
            Ok(false) // buy base with quote (isBuy = true)
        } else {
            bail!("pair not supported by Crystal pool '{}'", self.meta.label);
        }
    }

    fn use_sampled(&self, sell_base: bool) -> bool {
        if sell_base {
            self.bids.is_empty() && !self.sell_ladder.is_empty()
        } else {
            self.asks.is_empty() && !self.buy_ladder.is_empty()
        }
    }
}

impl VenuePool for CrystalPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready
            && (!self.bids.is_empty()
                || !self.asks.is_empty()
                || !self.sell_ladder.is_empty()
                || !self.buy_ladder.is_empty())
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("Crystal pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let sell_base = self.resolve_dir(req.token_in, req.token_out)?;
        let (in_dec, out_dec) = if sell_base {
            (self.base.decimals, self.quote.decimals)
        } else {
            (self.quote.decimals, self.base.decimals)
        };
        if self.use_sampled(sell_base) {
            let ladder = if sell_base {
                &self.sell_ladder
            } else {
                &self.buy_ladder
            };
            return ladder.quote(
                req.amount_in_raw,
                in_dec,
                out_dec,
                self.taker_fee_bps,
                self.base_gas,
                false,
            );
        }

        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        // Crystal charges taker fees in quote tokens (`fee_ppm` in 1e6 scale; 10 bps = 1_000 ppm).
        let fee_ppm = (self.taker_fee_bps * 100.0)
            .round()
            .clamp(0.0, 999_999.0) as u128;
        let net_ppm = 1_000_000u128 - fee_ppm;
        let gamma = (net_ppm as f64) / 1_000_000.0;

        let mut last_rate = 0.0f64;
        let mut crossed = 0u32;

        let (consumed_in_raw, amount_out_raw, consumed_in_h, net_out_h) = if sell_base {
            let mut remaining_in_h = (req.amount_in_raw as f64) / base_scale;
            let mut consumed_h = 0.0f64;
            let mut gross_quote_h = 0.0f64;
            for (&price_wad, &size_base_raw) in self.bids.iter().rev() {
                if remaining_in_h <= 0.0 {
                    break;
                }
                let price = (price_wad as f64) / WAD_F64;
                let avail_base = (size_base_raw as f64) / base_scale;
                let take = remaining_in_h.min(avail_base);
                consumed_h += take;
                gross_quote_h += take * price;
                remaining_in_h -= take;
                last_rate = price * gamma;
                crossed = crossed.saturating_add(1);
            }
            let net_quote_h = gross_quote_h * gamma;
            let consumed_raw = (consumed_h * base_scale)
                .round()
                .clamp(0.0, req.amount_in_raw as f64) as u128;
            let out_raw = (net_quote_h * quote_scale)
                .floor()
                .clamp(0.0, u128::MAX as f64) as u128;
            (consumed_raw, out_raw, consumed_h, net_quote_h)
        } else {
            // Buying base with quote: deduct taker fee from quote input upfront, walk asks for
            // full base output, and gross up consumed quote on partial fills.
            let spendable_quote_raw = U256::from_u128(req.amount_in_raw)
                .mul_div(U256::from_u128(net_ppm), U256::from_u128(1_000_000))
                .and_then(U256::to_u128_checked)
                .unwrap_or(0);
            let spendable_quote_h = (spendable_quote_raw as f64) / quote_scale;
            let mut remaining_net_quote_h = spendable_quote_h;
            let mut spent_net_quote_h = 0.0f64;
            let mut base_bought_h = 0.0f64;
            for (&price_wad, &size_base_raw) in &self.asks {
                if remaining_net_quote_h <= 0.0 {
                    break;
                }
                let price = (price_wad as f64) / WAD_F64;
                if price <= 0.0 {
                    continue;
                }
                let avail_base = (size_base_raw as f64) / base_scale;
                let level_net_quote = avail_base * price;
                if remaining_net_quote_h >= level_net_quote {
                    spent_net_quote_h += level_net_quote;
                    base_bought_h += avail_base;
                    remaining_net_quote_h -= level_net_quote;
                } else {
                    spent_net_quote_h += remaining_net_quote_h;
                    base_bought_h += remaining_net_quote_h / price;
                    remaining_net_quote_h = 0.0;
                }
                last_rate = (1.0 / price) * gamma;
                crossed = crossed.saturating_add(1);
            }
            let out_raw = (base_bought_h * base_scale)
                .floor()
                .clamp(0.0, u128::MAX as f64) as u128;
            let consumed_raw = if remaining_net_quote_h <= 1e-12 * spendable_quote_h.max(1.0) {
                req.amount_in_raw
            } else {
                let spent_net_raw = (spent_net_quote_h * quote_scale)
                    .round()
                    .clamp(0.0, spendable_quote_raw as f64) as u128;
                // ceil(spent_net_raw * 1_000_000 / net_ppm)
                let gross_raw = U256::from_u128(spent_net_raw)
                    .checked_mul(U256::from_u128(1_000_000))
                    .and_then(|num| num.checked_add(U256::from_u128(net_ppm - 1)))
                    .and_then(|num| num.checked_div(U256::from_u128(net_ppm)))
                    .and_then(U256::to_u128_checked)
                    .unwrap_or(req.amount_in_raw);
                gross_raw.min(req.amount_in_raw)
            };
            let consumed_h = (consumed_raw as f64) / quote_scale;
            (consumed_raw, out_raw, consumed_h, (out_raw as f64) / base_scale)
        };

        if consumed_in_raw == 0 || amount_out_raw == 0 {
            bail!("Crystal orderbook has no fillable liquidity");
        }

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw,
            amount_out_raw,
            effective_rate: if consumed_in_h > 0.0 {
                net_out_h / consumed_in_h
            } else {
                0.0
            },
            marginal_rate: last_rate,
            fee_bps: self.taker_fee_bps,
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(crossed).saturating_mul(self.gas_per_level)),
            steps_crossed: crossed,
            partial_fill: consumed_in_raw < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let sell_base = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if sell_base {
            (self.base.decimals, self.quote.decimals)
        } else {
            (self.quote.decimals, self.base.decimals)
        };
        if self.use_sampled(sell_base) {
            let ladder = if sell_base {
                &self.sell_ladder
            } else {
                &self.buy_ladder
            };
            return Ok(ladder.curve(in_dec, out_dec, self.base_gas, self.gas_per_level));
        }
        let cap = self.capacity(token_in, token_out, ctx)?;
        Ok(fit_orderbook_curve(
            self,
            token_in,
            token_out,
            ctx,
            cap,
            in_dec,
            out_dec,
            1,
            self.base_gas,
            self.gas_per_level,
        ))
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let sell_base = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec) = if sell_base {
            (self.base.decimals, self.quote.decimals)
        } else {
            (self.quote.decimals, self.base.decimals)
        };
        if self.use_sampled(sell_base) {
            let ladder = if sell_base {
                &self.sell_ladder
            } else {
                &self.buy_ladder
            };
            return Ok(ladder.capacity(in_dec, out_dec));
        }
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        let fee_ppm = (self.taker_fee_bps * 100.0)
            .round()
            .clamp(0.0, 999_999.0) as u128;
        let net_ppm = 1_000_000u128 - fee_ppm;
        let gamma = (net_ppm as f64) / 1_000_000.0;
        let mut total_in_h = 0.0f64;
        let mut total_out_h = 0.0f64;
        let (max_in_raw, max_out_raw, spot_rate) = if sell_base {
            for (&p_wad, &s_raw) in self.bids.iter().rev() {
                let p = (p_wad as f64) / WAD_F64;
                let s = (s_raw as f64) / base_scale;
                total_in_h += s;
                total_out_h += s * p * gamma;
            }
            let sr = self
                .bids
                .iter()
                .next_back()
                .map(|(&p, _)| ((p as f64) / WAD_F64) * gamma)
                .unwrap_or(0.0);
            (
                (total_in_h * base_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
                (total_out_h * quote_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
                sr,
            )
        } else {
            let mut total_net_quote_h = 0.0f64;
            let mut total_base_raw = 0u128;
            for (&p_wad, &s_raw) in &self.asks {
                let p = (p_wad as f64) / WAD_F64;
                if p <= 0.0 {
                    continue;
                }
                let s = (s_raw as f64) / base_scale;
                total_net_quote_h += s * p;
                total_out_h += s;
                total_base_raw = total_base_raw.saturating_add(s_raw);
            }
            let total_net_quote_raw = (total_net_quote_h * quote_scale)
                .round()
                .clamp(0.0, u128::MAX as f64) as u128;
            let gross_quote_raw = if total_net_quote_raw == 0 {
                0
            } else {
                U256::from_u128(total_net_quote_raw)
                    .checked_mul(U256::from_u128(1_000_000))
                    .and_then(|num| num.checked_add(U256::from_u128(net_ppm - 1)))
                    .and_then(|num| num.checked_div(U256::from_u128(net_ppm)))
                    .and_then(U256::to_u128_checked)
                    .unwrap_or(u128::MAX)
            };
            total_in_h = (gross_quote_raw as f64) / quote_scale;
            let sr = self
                .asks
                .iter()
                .next()
                .filter(|&(&p, _)| p > 0)
                .map(|(&p, _)| (WAD_F64 / (p as f64)) * gamma)
                .unwrap_or(0.0);
            (gross_quote_raw, total_base_raw, sr)
        };
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: total_in_h,
            max_output_raw: max_out_raw,
            max_output_human: total_out_h,
            virtual_reserve_in: total_in_h,
            virtual_reserve_out: total_out_h,
            spot_rate,
        })
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let market = self.meta.key.primary_address();
        let mut specs =
            Vec::with_capacity(self.sell_probe_amounts.len() + self.buy_probe_amounts.len());
        let build = |tag: u32, is_buy: bool, size: u128| -> RpcCallSpec {
            let mut cd = Vec::with_capacity(4 + 6 * 32);
            cd.extend_from_slice(&*SEL_CRYSTAL_GET_QUOTE);
            cd.extend_from_slice(&encode_address_word(market));
            cd.extend_from_slice(&U256::from_u64(u64::from(is_buy)).to_be_bytes());
            cd.extend_from_slice(&U256::ONE.to_be_bytes()); // isExactInput = true
            cd.extend_from_slice(&U256::ZERO.to_be_bytes()); // isCompleteFill = false
            cd.extend_from_slice(&U256::from_u128(size).to_be_bytes());
            cd.extend_from_slice(&U256::ZERO.to_be_bytes()); // worstPrice = 0
            RpcCallSpec {
                tag,
                to: self.exchange,
                calldata: cd,
            }
        };
        for (i, &amt) in self.sell_probe_amounts.iter().enumerate() {
            specs.push(build(RPC_TAG_CRYSTAL_SELL_BASE + i as u32, false, amt));
        }
        for (i, &amt) in self.buy_probe_amounts.iter().enumerate() {
            specs.push(build(RPC_TAG_CRYSTAL_BUY_BASE + i as u32, true, amt));
        }
        specs
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut sell_pts = Vec::new();
        let mut buy_pts = Vec::new();
        let mut saw_sell = false;
        let mut saw_buy = false;

        for (tag, data) in responses {
            let is_sell = *tag >= RPC_TAG_CRYSTAL_SELL_BASE
                && (*tag - RPC_TAG_CRYSTAL_SELL_BASE) < self.sell_probe_amounts.len() as u32;
            let is_buy = *tag >= RPC_TAG_CRYSTAL_BUY_BASE
                && (*tag - RPC_TAG_CRYSTAL_BUY_BASE) < self.buy_probe_amounts.len() as u32;
            if !is_sell && !is_buy {
                continue;
            }
            if is_sell {
                saw_sell = true;
            } else {
                saw_buy = true;
            }
            if data.len() != 64 {
                continue;
            }
            let (Some(used), Some(out)) = (
                read_abi_u256(data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(data, 32).and_then(U256::to_u128_checked),
            ) else {
                continue;
            };
            if used == 0 || out == 0 {
                continue;
            }
            if is_sell {
                sell_pts.push((used, out));
            } else {
                buy_pts.push((used, out));
            }
        }
        if !saw_sell && !saw_buy {
            return Ok(false);
        }
        let mut changed = false;
        if saw_sell {
            let next = SampledCurveLadder::from_samples(sell_pts);
            if next != self.sell_ladder {
                self.sell_ladder = next;
                changed = true;
            }
        }
        if saw_buy {
            let next = SampledCurveLadder::from_samples(buy_pts);
            if next != self.buy_ladder {
                self.buy_ladder = next;
                changed = true;
            }
        }
        let was_ready = self.ready;
        self.ready = !self.bids.is_empty()
            || !self.asks.is_empty()
            || !self.sell_ladder.is_empty()
            || !self.buy_ladder.is_empty();
        self.last_block = block.block_number;
        Ok(changed || self.ready != was_ready)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if !self.is_ready() {
            return false;
        }
        let need_sell = !self.sell_probe_amounts.is_empty();
        let need_buy = !self.buy_probe_amounts.is_empty();
        if !need_sell && !need_buy {
            return false;
        }
        let has_sell = responses.iter().any(|(tag, _)| {
            *tag >= RPC_TAG_CRYSTAL_SELL_BASE
                && (*tag - RPC_TAG_CRYSTAL_SELL_BASE) < self.sell_probe_amounts.len() as u32
        });
        let has_buy = responses.iter().any(|(tag, _)| {
            *tag >= RPC_TAG_CRYSTAL_BUY_BASE
                && (*tag - RPC_TAG_CRYSTAL_BUY_BASE) < self.buy_probe_amounts.len() as u32
        });
        (!need_sell || has_sell) && (!need_buy || has_buy)
    }
}
