//! Generic onchain central-limit order book (CLOB) venue model.
//!
//! Stores sorted bid and ask price levels (`BTreeMap<u128, u128>` mapping WAD quote-per-base price
//! to raw base-token size), supports exact level-walking `quote()` with partial fills, incremental
//! level deltas or full snapshots, and smooth top-of-book `(r0, r1, r2)` curve estimation.

use crate::math::{WAD_F64, pow10_f64};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool, VenueQuote,
};
use anyhow::{Result, bail};
use std::any::Any;
use std::collections::BTreeMap;

/// Generic discrete price-level onchain order book (`base_token` priced in `quote_token`).
#[derive(Clone, Debug)]
pub struct OrderBookPool {
    meta: PoolMetadata,
    base: TokenInfo,
    quote: TokenInfo,
    /// Taker fee in basis points applied to swap outputs.
    taker_fee_bps: f64,
    /// Bids: price (`quote_human / base_human * 1e18`) -> available size in raw `base` atoms.
    bids: BTreeMap<u128, u128>,
    /// Asks: price (`quote_human / base_human * 1e18`) -> available size in raw `base` atoms.
    asks: BTreeMap<u128, u128>,
    base_gas: u64,
    gas_per_level: u64,
    ready: bool,
    last_block: u64,
}

impl OrderBookPool {
    pub fn new(
        address: [u8; 20],
        label: impl Into<String>,
        base: TokenInfo,
        quote: TokenInfo,
        taker_fee_bps: f64,
        update_mode: UpdateMode,
    ) -> Self {
        let meta = PoolMetadata::new(
            PoolKey::Address(address),
            VenueKind::OrderBook,
            label,
            vec![base, quote],
        )
        .with_update_mode(update_mode);
        Self {
            meta,
            base,
            quote,
            taker_fee_bps: taker_fee_bps.clamp(0.0, 9_999.0),
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            base_gas: 110_000,
            gas_per_level: 18_000,
            ready: false,
            last_block: 0,
        }
    }

    pub fn with_gas_model(mut self, base_gas: u64, gas_per_level: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_level = gas_per_level;
        self
    }

    /// Replaces the entire bid and ask ladders from a snapshot.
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
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block_number;
    }

    /// Sets a bid level's exact raw base size (`0` removes the level).
    pub fn set_bid_level(&mut self, price_wad: u128, base_size_raw: u128, block_number: u64) {
        if base_size_raw == 0 {
            self.bids.remove(&price_wad);
        } else if price_wad > 0 {
            self.bids.insert(price_wad, base_size_raw);
        }
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block_number;
    }

    /// Sets an ask level's exact raw base size (`0` removes the level).
    pub fn set_ask_level(&mut self, price_wad: u128, base_size_raw: u128, block_number: u64) {
        if base_size_raw == 0 {
            self.asks.remove(&price_wad);
        } else if price_wad > 0 {
            self.asks.insert(price_wad, base_size_raw);
        }
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block_number;
    }

    /// Applies a signed raw base-size delta to a bid (`is_bid = true`) or ask level.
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
        self.ready = !self.bids.is_empty() || !self.asks.is_empty();
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::OrderBookUpdate),
        }
    }

    #[inline]
    pub fn best_bid(&self) -> Option<(u128, u128)> {
        self.bids.iter().next_back().map(|(&p, &s)| (p, s))
    }

    #[inline]
    pub fn best_ask(&self) -> Option<(u128, u128)> {
        self.asks.iter().next().map(|(&p, &s)| (p, s))
    }

    #[inline]
    pub fn bids(&self) -> &BTreeMap<u128, u128> {
        &self.bids
    }

    #[inline]
    pub fn asks(&self) -> &BTreeMap<u128, u128> {
        &self.asks
    }

    /// Returns `true` for selling `base -> quote` (hitting bids), `false` for buying `base` with
    /// `quote` (lifting asks).
    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.base.address && token_out == self.quote.address {
            Ok(true)
        } else if token_in == self.quote.address && token_out == self.base.address {
            Ok(false)
        } else {
            bail!("pair not supported by OrderBookPool '{}'", self.meta.label);
        }
    }
}

impl VenuePool for OrderBookPool {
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
            base: self.base,
            quote: self.quote,
            taker_fee_bps: self.taker_fee_bps,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            base_gas: self.base_gas,
            gas_per_level: self.gas_per_level,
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
            bail!("OrderBookPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let sell_base = self.resolve_dir(req.token_in, req.token_out)?;
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        let gamma = 1.0 - self.taker_fee_bps / 10_000.0;

        let mut remaining_in_h =
            (req.amount_in_raw as f64) / if sell_base { base_scale } else { quote_scale };
        let mut consumed_in_h = 0.0f64;
        let mut gross_out_h = 0.0f64;
        let mut last_rate = 0.0f64;
        let mut levels_crossed = 0u32;

        if sell_base {
            for (&price_wad, &size_base_raw) in self.bids.iter().rev() {
                if remaining_in_h <= 0.0 {
                    break;
                }
                let price = (price_wad as f64) / WAD_F64;
                let avail_base_h = (size_base_raw as f64) / base_scale;
                let take = remaining_in_h.min(avail_base_h);
                consumed_in_h += take;
                gross_out_h += take * price;
                remaining_in_h -= take;
                last_rate = price * gamma;
                levels_crossed = levels_crossed.saturating_add(1);
            }
        } else {
            for (&price_wad, &size_base_raw) in &self.asks {
                if remaining_in_h <= 0.0 {
                    break;
                }
                let price = (price_wad as f64) / WAD_F64;
                if price <= 0.0 {
                    continue;
                }
                let avail_base_h = (size_base_raw as f64) / base_scale;
                let max_quote_h = avail_base_h * price;
                let take_quote = remaining_in_h.min(max_quote_h);
                consumed_in_h += take_quote;
                gross_out_h += take_quote / price;
                remaining_in_h -= take_quote;
                last_rate = (1.0 / price) * gamma;
                levels_crossed = levels_crossed.saturating_add(1);
            }
        }

        let in_scale = if sell_base { base_scale } else { quote_scale };
        let out_scale = if sell_base { quote_scale } else { base_scale };
        let net_out_h = gross_out_h * gamma;
        let consumed_in_raw = (consumed_in_h * in_scale)
            .round()
            .clamp(0.0, req.amount_in_raw as f64) as u128;
        let amount_out_raw = (net_out_h * out_scale)
            .floor()
            .clamp(0.0, u128::MAX as f64) as u128;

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
                .saturating_add(u64::from(levels_crossed).saturating_mul(self.gas_per_level)),
            steps_crossed: levels_crossed,
            partial_fill: consumed_in_raw < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let cap = self.capacity(token_in, token_out, ctx)?;
        let sell_base = self.resolve_dir(token_in, token_out)?;
        let dec_in = if sell_base {
            self.base.decimals
        } else {
            self.quote.decimals
        };
        let dec_out = if sell_base {
            self.quote.decimals
        } else {
            self.base.decimals
        };
        if cap.max_input_raw == 0 || cap.spot_rate <= 0.0 {
            return Ok(PoolCurve {
                r0: 0.0,
                r1: 0.0,
                r2: 0.0,
                max_input_raw: 0,
                max_input_human: 0.0,
                max_output_raw: 0,
                input_decimals: dec_in,
                output_decimals: dec_out,
                gas_base: self.base_gas,
                gas_per_step: self.gas_per_level,
            });
        }

        // Fit slope/curvature from exact top-of-book spot rate and 25% / 50% depth quotes so
        // piecewise-stepped books yield accurate Moose-compatible depth lanes.
        let r0 = cap.spot_rate;
        let q_lo = (cap.max_input_raw / 4).max(1);
        let q_hi = (cap.max_input_raw / 2).max(q_lo);
        let in_scale = pow10_f64(dec_in);
        let (r1, r2) = if q_hi > q_lo {
            let avg1 = self
                .quote(&QuoteRequest::new(token_in, token_out, q_lo, *ctx))
                .map(|q| q.effective_rate)
                .unwrap_or(r0);
            let avg2 = self
                .quote(&QuoteRequest::new(token_in, token_out, q_hi, *ctx))
                .map(|q| q.effective_rate)
                .unwrap_or(r0);
            let x1 = (q_lo as f64) / in_scale;
            let x2 = (q_hi as f64) / in_scale;
            // Average rate A(x) = r0 + (r1/2)*x + (r2/6)*x^2 -> solve 2x2 system for c1=r1/2, c2=r2/6.
            let d1 = (avg1 - r0) / x1;
            let d2 = (avg2 - r0) / x2;
            let c2 = (d2 - d1) / (x2 - x1);
            let c1 = d1 - c2 * x1;
            if c1 > 0.0 {
                // Flat top-of-book level (`r1 == 0`); fit quadratic directly through `(x2, avg2)`.
                let c2_clamped = (avg2 - r0) / (x2 * x2);
                (0.0, 6.0 * c2_clamped)
            } else {
                (2.0 * c1, 6.0 * c2)
            }
        } else {
            (0.0, 0.0)
        };

        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: cap.max_input_raw,
            max_input_human: cap.max_input_human,
            max_output_raw: cap.max_output_raw,
            input_decimals: dec_in,
            output_decimals: dec_out,
            gas_base: self.base_gas,
            gas_per_step: self.gas_per_level,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let sell_base = self.resolve_dir(token_in, token_out)?;
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        let gamma = 1.0 - self.taker_fee_bps / 10_000.0;

        let (mut total_in_h, mut total_out_h, spot_rate) = (0.0f64, 0.0f64, 0.0f64);
        let spot_rate = if sell_base {
            for (&price_wad, &size_base_raw) in self.bids.iter().rev() {
                let p = (price_wad as f64) / WAD_F64;
                let s = (size_base_raw as f64) / base_scale;
                total_in_h += s;
                total_out_h += s * p * gamma;
            }
            self.best_bid()
                .map(|(p, _)| ((p as f64) / WAD_F64) * gamma)
                .unwrap_or(spot_rate)
        } else {
            for (&price_wad, &size_base_raw) in &self.asks {
                let p = (price_wad as f64) / WAD_F64;
                if p <= 0.0 {
                    continue;
                }
                let s = (size_base_raw as f64) / base_scale;
                total_in_h += s * p;
                total_out_h += s * gamma;
            }
            self.best_ask()
                .filter(|(p, _)| *p > 0)
                .map(|(p, _)| (WAD_F64 / (p as f64)) * gamma)
                .unwrap_or(spot_rate)
        };

        let in_scale = if sell_base { base_scale } else { quote_scale };
        let out_scale = if sell_base { quote_scale } else { base_scale };
        Ok(PoolCapacity {
            max_input_raw: (total_in_h * in_scale).floor().clamp(0.0, u128::MAX as f64) as u128,
            max_input_human: total_in_h,
            max_output_raw: (total_out_h * out_scale)
                .floor()
                .clamp(0.0, u128::MAX as f64) as u128,
            max_output_human: total_out_h,
            virtual_reserve_in: total_in_h,
            virtual_reserve_out: total_out_h,
            spot_rate,
        })
    }

    fn is_authoritative_rpc_refresh(&self, _responses: &[(u32, Vec<u8>)]) -> bool {
        false
    }
}
