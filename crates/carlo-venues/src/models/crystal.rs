//! Crystal onchain CLOB venue model (`ICrystalExchange` + `ICrystalMarket`).
//!
//! Pinned public contract reference:
//! `CrystalExch/Crystal-Contracts` commit `0c0ecd74f87e479a6b9087e5a434aa59092c38b4`
//! (`contracts/core/Crystal.sol`, `contracts/core/CrystalMarket.sol`,
//! `contracts/interfaces/ICrystal.sol`).
//!
//! Supports three modes:
//! 1. **In-memory manual orderbook mode (legacy default, zero RPC):** WAD quote-per-base price
//!    levels populated via [`CrystalPool::replace_book`] / [`CrystalPool::apply_level_delta`].
//! 2. **View-quote RPC ladder mode (legacy default):** Batched
//!    `ICrystalExchange.getQuote(market, isBuy, true, false, amountIn, 0)` polling across
//!    configurable sell/buy sample ladders (captures combined AMM + CLOB output).
//! 3. **Opt-in event-replay orderbook mode ([`CrystalPool::with_event_book_config`]):** Replays
//!    verified `OrdersUpdated`, `Fill`, and `MarketParamsChanged` logs emitted by `exchange` for
//!    `market` on top of a complete proposal-scoped seed ([`CrystalPool::seed_event_book`]).
//!    Tracks resting CLOB liquidity only (AMM `Sync` never certifies orderbook depth or clears
//!    staleness, and empty sides never fall back to a sampled ladder). To switch back to sampled
//!    or manual mode, construct a new `CrystalPool::new(...)` without
//!    `with_event_book_config(...)` and replace it via `VenueStore::update_pool_snapshot`.
//!
//! # Event-book unit conventions
//! - **Prices:** raw integer ticks validated against `(market_type, tick_size, max_price)`.
//!   Human quote-per-base price is `price_raw * 10^(base_decimals - quote_decimals) / scale_factor`.
//! - **Sizes:** asymmetric onchain venue units — resting **bids** are denominated in raw **quote**
//!   atoms (`quote.decimals`), while resting **asks** are denominated in raw **base** atoms
//!   (`base.decimals`), both strictly `< 2^112`.
//! - **Fees:** `taker_fee_1e5` and `maker_rebate_1e5` use Crystal's `100_000` denominator
//!   (e.g. `99_965` = 3.5 bps taker fee, `99_995` = 0.5 bps maker rebate), matching
//!   `CrystalMarket.sol` integer rounding.

use crate::math::{
    U256, WAD_F64, encode_address_word, event_topic, fn_selector, pow10_f64, read_abi_address,
    read_abi_bool, read_abi_u256,
};
use crate::models::sampled::{SampledCurveLadder, fit_sampled_curve};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail, ensure};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::LazyLock;

pub const RPC_TAG_CRYSTAL_SELL_BASE: u32 = 1_000;
pub const RPC_TAG_CRYSTAL_BUY_BASE: u32 = 2_000;

/// Crystal `1e5` fee/rebate scale denominator (`CrystalMarket.sol`).
pub const CRYSTAL_FEE_SCALE: u32 = 100_000;

/// Exclusive upper bound on raw onchain resting order / price-level sizes (`uint112`).
const MAX_LEVEL_SIZE_RAW: u128 = 1u128 << 112;

pub static SEL_CRYSTAL_GET_QUOTE: LazyLock<[u8; 4]> = LazyLock::new(|| {
    fn_selector("getQuote(address,bool,bool,bool,uint256,uint256)")
});

/// `OrdersUpdated(address indexed market, address indexed user, bytes orderData)`
/// (`0x7ebb55d14fb18179d0ee498ab0f21c070fad7368e44487d51cdac53d6f74812c`).
pub static TOPIC_CRYSTAL_ORDERS_UPDATED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("OrdersUpdated(address,address,bytes)"));

/// `Fill(address indexed market, address indexed user, uint256 fillInfo, uint256 fillAmount)`
/// (`0xa195980963150be5fcca4acd6a80bf5a9de7f9c862258501b7c705e7d2c2d2f4`).
pub static TOPIC_CRYSTAL_FILL: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Fill(address,address,uint256,uint256)"));

/// `Trade(address indexed market, address indexed user, bool isBuy, uint256 amountIn, uint256 amountOut, uint256 startPrice, uint256 endPrice)`.
/// Ignored by the orderbook reducer because per-order `Fill` logs already reconcile resting depth.
pub static TOPIC_CRYSTAL_TRADE: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Trade(address,address,bool,uint256,uint256,uint256,uint256)"));

/// `MarketParamsChanged(address indexed market, address creator, uint256 minSize, uint24 takerFee, uint24 makerRebate, uint8 creatorFee, bool isAMMEnabled, bool isCanonical)`.
pub static TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("MarketParamsChanged(address,address,uint256,uint24,uint24,uint8,bool,bool)")
});

/// `Sync(address indexed market, uint112 reserve0, uint112 reserve1)`.
/// Represents Crystal AMM reserves only; never certifies CLOB depth or clears staleness.
pub static TOPIC_CRYSTAL_SYNC: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Sync(address,uint112,uint112)"));

/// Onchain tick-grid, scale, and fee parameters for opt-in Crystal event-book replay.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CrystalEventBookConfig {
    /// Crystal `marketType`: `0` = linear ticks (`price / tick_size`),
    /// `1` = 5-significant-figure decimal grid (`CrystalMath`).
    pub market_type: u8,
    /// Raw price tick increment (`tickSize()`).
    pub tick_size: u128,
    /// Exclusive upper bound on valid raw prices (`maxPrice()`).
    pub max_price: u128,
    /// Price scaling denominator (`scaleFactor()`), e.g. `10^21` for 18/6 MON/USDC.
    pub scale_factor: u128,
    /// Taker fee retention factor scaled by `100_000` (e.g. `99_965` = 3.5 bps fee, `100_000` = 0 bps).
    pub taker_fee_1e5: u32,
    /// Maker rebate factor scaled by `100_000` (e.g. `99_995` = 0.5 bps rebate, `100_000` = 0 rebate).
    pub maker_rebate_1e5: u32,
    /// Minimum resting limit order size (`minSize`).
    pub min_size: u128,
    /// Whether Crystal's hybrid AMM is enabled for this market (`isAMMEnabled`).
    pub is_amm_enabled: bool,
}

impl CrystalEventBookConfig {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.market_type <= 1,
            "unsupported Crystal market_type {}",
            self.market_type
        );
        ensure!(self.tick_size > 0, "Crystal tick_size must be positive");
        ensure!(
            self.max_price > self.tick_size,
            "Crystal max_price must exceed tick_size"
        );
        ensure!(
            self.scale_factor > 0,
            "Crystal scale_factor must be positive"
        );
        ensure!(
            (1..=CRYSTAL_FEE_SCALE).contains(&self.taker_fee_1e5),
            "Crystal taker_fee_1e5 {} out of range 1..={CRYSTAL_FEE_SCALE}",
            self.taker_fee_1e5
        );
        ensure!(
            (1..=CRYSTAL_FEE_SCALE).contains(&self.maker_rebate_1e5),
            "Crystal maker_rebate_1e5 {} out of range 1..={CRYSTAL_FEE_SCALE}",
            self.maker_rebate_1e5
        );
        Ok(())
    }

    /// Maps a raw onchain price to its canonical Crystal tick index, rejecting off-grid prices.
    pub fn tick(&self, price_raw: u128) -> Result<u128> {
        ensure!(
            self.tick_size > 0 && price_raw.is_multiple_of(self.tick_size),
            "invalid Crystal tick size or price {price_raw}"
        );
        let p = price_raw / self.tick_size;
        if self.market_type == 0 || p <= 100_000 {
            return Ok(p);
        }
        ensure!(
            self.market_type == 1 && p <= 1_000_000_000_000_000,
            "Crystal price {price_raw} outside supported decimal tick grid"
        );
        let mut step: u128 = 10;
        let mut offset: u128 = 90_000;
        while p >= step * 100_000 && step < 10_000_000_000 {
            step *= 10;
            offset += 90_000;
        }
        ensure!(
            p.is_multiple_of(step),
            "Crystal price {price_raw} is not aligned to decimal tick step {step}"
        );
        Ok(offset + p / step)
    }

    /// Combined effective taker fee in basis points (`(1 - taker_fee * maker_rebate / 1e10) * 1e4`).
    #[inline]
    pub fn effective_taker_fee_bps(&self) -> f64 {
        let gamma = (f64::from(self.taker_fee_1e5) / f64::from(CRYSTAL_FEE_SCALE))
            * (f64::from(self.maker_rebate_1e5) / f64::from(CRYSTAL_FEE_SCALE));
        ((1.0 - gamma) * 10_000.0).max(0.0)
    }
}

/// Identity key for same-block deferred `OrdersUpdated` `Place` reconciliation:
/// `(is_bid, price_raw, owner_topic, order_id)`.
type PendingOrderKey = (bool, u128, [u8; 32], u64);

#[derive(Clone, Debug)]
struct CrystalEventBook {
    cfg: CrystalEventBookConfig,
    /// Exact raw resting bids: `price_raw -> total quote raw atoms`.
    raw_bids: BTreeMap<u128, u128>,
    /// Exact raw resting asks: `price_raw -> total base raw atoms`.
    raw_asks: BTreeMap<u128, u128>,
    /// `true` once seeded from a complete proposal-scoped snapshot via `seed_event_book`.
    seeded: bool,
    /// `true` after malformed data, impossible removal, crossed book, unsupported parameter
    /// transition, or unresolved prior-block fill deficit; cleared only by full replacement.
    broken: bool,
    /// Block number owning `pending_deficits` / `pending_min_levels` (same-tx buffered `OrdersUpdated`
    /// `Place` following `Fill`).
    pending_block: u64,
    /// Temporary same-block fill deficits keyed by exact order identity `(is_bid, price, owner, order_id)`.
    pending_deficits: BTreeMap<PendingOrderKey, u128>,
    /// Temporary same-block minimum resting level required by a partial `Fill`'s `remainingSize`,
    /// keyed by exact order identity `(is_bid, price, owner, order_id)`.
    pending_min_levels: BTreeMap<PendingOrderKey, u128>,
}

impl CrystalEventBook {
    fn new(cfg: CrystalEventBookConfig) -> Self {
        Self {
            cfg,
            raw_bids: BTreeMap::new(),
            raw_asks: BTreeMap::new(),
            seeded: false,
            broken: false,
            pending_block: 0,
            pending_deficits: BTreeMap::new(),
            pending_min_levels: BTreeMap::new(),
        }
    }

    fn invalidate(&mut self) {
        self.raw_bids.clear();
        self.raw_asks.clear();
        self.pending_deficits.clear();
        self.pending_min_levels.clear();
        self.broken = true;
    }

    fn check_uncrossed(&self) -> Result<()> {
        if let (Some((&best_bid, _)), Some((&best_ask, _))) =
            (self.raw_bids.last_key_value(), self.raw_asks.first_key_value())
        {
            ensure!(
                best_bid < best_ask,
                "crossed Crystal orderbook: best_bid {best_bid} >= best_ask {best_ask}"
            );
        }
        Ok(())
    }

    fn validate_price(&self, price_raw: u128) -> Result<()> {
        ensure!(
            price_raw > 0 && price_raw < self.cfg.max_price,
            "Crystal price {price_raw} out of bounds (0, {})",
            self.cfg.max_price
        );
        self.cfg.tick(price_raw)?;
        Ok(())
    }

    fn apply_place(
        &mut self,
        is_bid: bool,
        price_raw: u128,
        owner: [u8; 32],
        order_id: u64,
        size_raw: u128,
    ) -> Result<()> {
        self.validate_price(price_raw)?;
        ensure!(
            size_raw > 0 && size_raw < MAX_LEVEL_SIZE_RAW,
            "invalid Crystal place size {size_raw}"
        );
        let key = (is_bid, price_raw, owner, order_id);
        let mut add = size_raw;
        if !self.pending_deficits.is_empty()
            && let Some(deficit) = self.pending_deficits.get_mut(&key)
        {
            if add >= *deficit {
                add -= *deficit;
                self.pending_deficits.remove(&key);
            } else {
                *deficit -= add;
                add = 0;
            }
        }
        let levels = if is_bid {
            &mut self.raw_bids
        } else {
            &mut self.raw_asks
        };
        let next = if let Some(slot) = levels.get_mut(&price_raw) {
            let v = slot
                .checked_add(add)
                .ok_or_else(|| anyhow::anyhow!("Crystal level overflow at price {price_raw}"))?;
            ensure!(
                v < MAX_LEVEL_SIZE_RAW,
                "Crystal level {v} exceeds uint112 at price {price_raw}"
            );
            *slot = v;
            v
        } else {
            ensure!(
                add < MAX_LEVEL_SIZE_RAW,
                "Crystal level {add} exceeds uint112 at price {price_raw}"
            );
            if add > 0 {
                levels.insert(price_raw, add);
            }
            add
        };
        if !self.pending_min_levels.is_empty()
            && !self.pending_deficits.contains_key(&key)
            && let Some(&min_req) = self.pending_min_levels.get(&key)
            && next >= min_req
        {
            self.pending_min_levels.remove(&key);
        }
        Ok(())
    }

    fn apply_removal(
        &mut self,
        is_bid: bool,
        price_raw: u128,
        owner: [u8; 32],
        order_id: u64,
        removed_raw: u128,
    ) -> Result<()> {
        self.validate_price(price_raw)?;
        ensure!(
            removed_raw > 0 && removed_raw < MAX_LEVEL_SIZE_RAW,
            "invalid Crystal removal size {removed_raw}"
        );
        let key = (is_bid, price_raw, owner, order_id);
        ensure!(
            self.pending_deficits.is_empty() || !self.pending_deficits.contains_key(&key),
            "Crystal removal at price {price_raw} while fill deficit is unresolved"
        );
        let levels = if is_bid {
            &mut self.raw_bids
        } else {
            &mut self.raw_asks
        };
        let cur = levels.get(&price_raw).copied().unwrap_or(0);
        ensure!(
            cur >= removed_raw,
            "impossible Crystal removal of {removed_raw} from {cur} at price {price_raw}"
        );
        let next = cur - removed_raw;
        if next == 0 {
            levels.remove(&price_raw);
        } else if let Some(slot) = levels.get_mut(&price_raw) {
            *slot = next;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_fill(
        &mut self,
        is_bid: bool,
        price_raw: u128,
        owner: [u8; 32],
        order_id: u64,
        fill_raw: u128,
        remaining_raw: u128,
        block_number: u64,
    ) -> Result<()> {
        self.validate_price(price_raw)?;
        ensure!(
            (fill_raw > 0 || remaining_raw > 0)
                && fill_raw < MAX_LEVEL_SIZE_RAW
                && remaining_raw < MAX_LEVEL_SIZE_RAW,
            "Crystal fill/remaining out of range"
        );
        let key = (is_bid, price_raw, owner, order_id);
        let levels = if is_bid {
            &mut self.raw_bids
        } else {
            &mut self.raw_asks
        };
        let cur = levels.get(&price_raw).copied().unwrap_or(0);
        let next = if cur >= fill_raw {
            cur - fill_raw
        } else {
            let shortfall = fill_raw - cur;
            self.pending_block = block_number;
            let entry = self.pending_deficits.entry(key).or_insert(0);
            *entry = entry
                .checked_add(shortfall)
                .ok_or_else(|| anyhow::anyhow!("Crystal fill deficit overflow"))?;
            0
        };
        if next == 0 {
            levels.remove(&price_raw);
        } else if let Some(slot) = levels.get_mut(&price_raw) {
            *slot = next;
        }
        if remaining_raw > 0
            && (next < remaining_raw || self.pending_deficits.contains_key(&key))
        {
            self.pending_block = block_number;
            let min_entry = self.pending_min_levels.entry(key).or_insert(0);
            *min_entry = (*min_entry).max(remaining_raw);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
enum CrystalBookMode {
    /// Legacy manual WAD book (`replace_book` / `apply_level_delta`) and/or sampled `getQuote` RPC ladder.
    Legacy,
    /// Opt-in onchain event-replay CLOB book (resting orders only; never falls back to sampled ladders).
    EventOrderbook(CrystalEventBook),
}

/// Deterministic model of a Crystal onchain CLOB market.
#[derive(Clone, Debug)]
pub struct CrystalPool {
    meta: PoolMetadata,
    exchange: [u8; 20],
    base: TokenInfo,
    quote: TokenInfo,
    taker_fee_bps: f64,
    /// Legacy in-memory bids: WAD quote-per-base price -> raw base size.
    bids: BTreeMap<u128, u128>,
    /// Legacy in-memory asks: WAD quote-per-base price -> raw base size.
    asks: BTreeMap<u128, u128>,
    /// Optional `getQuote` RPC probe ladders (raw base inputs for sells, raw quote inputs for buys).
    sell_probe_amounts: Vec<u128>,
    buy_probe_amounts: Vec<u128>,
    /// Latest sampled ladders populated from `ICrystalExchange.getQuote` RPC responses.
    sell_ladder: SampledCurveLadder,
    buy_ladder: SampledCurveLadder,
    mode: CrystalBookMode,
    cliff_ratio: Option<f64>,
    base_gas: u64,
    gas_per_level: u64,
    ready: bool,
    last_block: u64,
}

impl CrystalPool {
    /// Select the incremental rate floor as a share of spot for curve fitting.
    /// None uses the entire sampled ladder.
    pub fn with_cliff_ratio(mut self, ratio: Option<f64>) -> Self {
        self.cliff_ratio = ratio;
        self
    }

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
            mode: CrystalBookMode::Legacy,
            cliff_ratio: Some(crate::models::sampled::ORDERBOOK_CLIFF_FLOOR_RATIO),
            base_gas: 255_000,
            gas_per_level: 18_000,
            ready: false,
            last_block: 0,
        }
    }

    /// Explicitly enables opt-in onchain event-replay orderbook mode (resting CLOB orders only).
    ///
    /// Starts unseeded (`!is_ready() && last_updated_block() == 0`) so it can be registered once
    /// into a live `VenueStore` and hydrated for a specific proposal via `update_pool_snapshot`.
    /// Clears any sampled quote ladders and narrows `subscribed_topics` to Crystal's orderbook
    /// events (`OrdersUpdated`, `Fill`, `MarketParamsChanged`, `Sync`).
    pub fn with_event_book_config(mut self, cfg: CrystalEventBookConfig) -> Result<Self> {
        cfg.validate()?;
        self.taker_fee_bps = cfg.effective_taker_fee_bps();
        self.bids.clear();
        self.asks.clear();
        self.sell_probe_amounts.clear();
        self.buy_probe_amounts.clear();
        self.sell_ladder = SampledCurveLadder::default();
        self.buy_ladder = SampledCurveLadder::default();
        self.meta.subscribed_addresses = vec![self.exchange];
        self.meta.subscribed_topics = vec![
            *TOPIC_CRYSTAL_ORDERS_UPDATED,
            *TOPIC_CRYSTAL_FILL,
            *TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED,
            *TOPIC_CRYSTAL_SYNC,
        ];
        self.mode = CrystalBookMode::EventOrderbook(CrystalEventBook::new(cfg));
        self.ready = false;
        self.last_block = 0;
        Ok(self)
    }

    /// Seeds (or replaces) the complete event-replay orderbook at `block_number` using exact raw
    /// venue units: `bids_quote_raw` is `(price_raw, quote_size_raw)` and `asks_base_raw` is
    /// `(price_raw, base_size_raw)`.
    pub fn seed_event_book(
        &mut self,
        bids_quote_raw: impl IntoIterator<Item = (u128, u128)>,
        asks_base_raw: impl IntoIterator<Item = (u128, u128)>,
        block_number: u64,
    ) -> Result<()> {
        let CrystalBookMode::EventOrderbook(eb) = &mut self.mode else {
            bail!(
                "Crystal pool '{}' is not in event-replay orderbook mode; call with_event_book_config first",
                self.meta.label
            );
        };
        let mut next_bids: BTreeMap<u128, u128> = BTreeMap::new();
        for (p, s) in bids_quote_raw {
            eb.validate_price(p)?;
            ensure!(
                s > 0 && s < MAX_LEVEL_SIZE_RAW,
                "invalid Crystal seed bid size {s} at price {p}"
            );
            let merged = next_bids
                .get(&p)
                .copied()
                .unwrap_or(0)
                .checked_add(s)
                .ok_or_else(|| anyhow::anyhow!("Crystal seed bid overflow at {p}"))?;
            ensure!(merged < MAX_LEVEL_SIZE_RAW, "Crystal seed bid exceeds uint112");
            next_bids.insert(p, merged);
        }
        let mut next_asks: BTreeMap<u128, u128> = BTreeMap::new();
        for (p, s) in asks_base_raw {
            eb.validate_price(p)?;
            ensure!(
                s > 0 && s < MAX_LEVEL_SIZE_RAW,
                "invalid Crystal seed ask size {s} at price {p}"
            );
            let merged = next_asks
                .get(&p)
                .copied()
                .unwrap_or(0)
                .checked_add(s)
                .ok_or_else(|| anyhow::anyhow!("Crystal seed ask overflow at {p}"))?;
            ensure!(merged < MAX_LEVEL_SIZE_RAW, "Crystal seed ask exceeds uint112");
            next_asks.insert(p, merged);
        }
        if let (Some((&best_bid, _)), Some((&best_ask, _))) =
            (next_bids.last_key_value(), next_asks.first_key_value())
        {
            ensure!(
                best_bid < best_ask,
                "crossed Crystal seed book: best_bid {best_bid} >= best_ask {best_ask}"
            );
        }
        eb.raw_bids = next_bids;
        eb.raw_asks = next_asks;
        eb.pending_deficits.clear();
        eb.pending_min_levels.clear();
        eb.pending_block = 0;
        eb.seeded = true;
        eb.broken = false;
        self.sell_ladder = SampledCurveLadder::default();
        self.buy_ladder = SampledCurveLadder::default();
        self.ready = true;
        self.last_block = block_number;
        Ok(())
    }

    /// Builder convenience wrapping [`Self::seed_event_book`].
    pub fn with_seeded_event_book(
        mut self,
        bids_quote_raw: impl IntoIterator<Item = (u128, u128)>,
        asks_base_raw: impl IntoIterator<Item = (u128, u128)>,
        block_number: u64,
    ) -> Result<Self> {
        self.seed_event_book(bids_quote_raw, asks_base_raw, block_number)?;
        Ok(self)
    }

    /// Configures raw input ladders polled via `ICrystalExchange.getQuote(...)` (legacy sampled mode).
    /// Ignored when opt-in event-replay orderbook mode is enabled.
    pub fn with_quote_probe_ladders(
        mut self,
        sell_base_amounts: Vec<u128>,
        buy_quote_amounts: Vec<u128>,
    ) -> Self {
        if self.is_event_orderbook_mode() {
            return self;
        }
        self.sell_probe_amounts = sell_base_amounts;
        self.buy_probe_amounts = buy_quote_amounts;
        self
    }

    pub fn with_gas_model(mut self, base_gas: u64, gas_per_level: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_level = gas_per_level;
        self
    }

    /// Replaces the legacy in-memory WAD bid and ask books (clears sampled ladders so direct book dominates).
    /// Ignored when opt-in event-replay orderbook mode is enabled.
    pub fn replace_book(
        &mut self,
        bids: impl IntoIterator<Item = (u128, u128)>,
        asks: impl IntoIterator<Item = (u128, u128)>,
        block_number: u64,
    ) {
        if self.is_event_orderbook_mode() {
            return;
        }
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

    /// Applies an incremental signed raw base-size delta to a legacy WAD bid or ask level.
    /// Ignored when opt-in event-replay orderbook mode is enabled.
    pub fn apply_level_delta(
        &mut self,
        is_bid: bool,
        price_wad: u128,
        size_delta_raw: i128,
        block: &BlockContext,
    ) -> VenueDeltaOutcome {
        if self.is_event_orderbook_mode() || price_wad == 0 || size_delta_raw == 0 {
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

    #[inline]
    pub fn is_event_orderbook_mode(&self) -> bool {
        matches!(self.mode, CrystalBookMode::EventOrderbook(_))
    }

    #[inline]
    pub fn event_book_config(&self) -> Option<&CrystalEventBookConfig> {
        match &self.mode {
            CrystalBookMode::EventOrderbook(eb) => Some(&eb.cfg),
            CrystalBookMode::Legacy => None,
        }
    }

    /// Exact raw resting bids (`price_raw -> total quote raw atoms`) in event-replay orderbook mode.
    #[inline]
    pub fn raw_bids(&self) -> Option<&BTreeMap<u128, u128>> {
        match &self.mode {
            CrystalBookMode::EventOrderbook(eb) => Some(&eb.raw_bids),
            CrystalBookMode::Legacy => None,
        }
    }

    /// Exact raw resting asks (`price_raw -> total base raw atoms`) in event-replay orderbook mode.
    #[inline]
    pub fn raw_asks(&self) -> Option<&BTreeMap<u128, u128>> {
        match &self.mode {
            CrystalBookMode::EventOrderbook(eb) => Some(&eb.raw_asks),
            CrystalBookMode::Legacy => None,
        }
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
        if self.is_event_orderbook_mode() {
            return false;
        }
        if sell_base {
            self.bids.is_empty() && !self.sell_ladder.is_empty()
        } else {
            self.asks.is_empty() && !self.buy_ladder.is_empty()
        }
    }

    fn invalidate_event_book(&mut self, block_number: u64) {
        if let CrystalBookMode::EventOrderbook(eb) = &mut self.mode {
            eb.invalidate();
        }
        self.sell_ladder = SampledCurveLadder::default();
        self.buy_ladder = SampledCurveLadder::default();
        self.ready = false;
        self.last_block = block_number;
    }

    fn human_price_from_raw(&self, cfg: &CrystalEventBookConfig, price_raw: u128) -> f64 {
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        ((price_raw as f64) * base_scale) / (quote_scale * (cfg.scale_factor as f64))
    }

    fn quote_event_book(
        &self,
        eb: &CrystalEventBook,
        sell_base: bool,
        amount_in_raw: u128,
    ) -> Result<VenueQuote> {
        let cfg = eb.cfg;
        let scale = U256::from_u128(cfg.scale_factor);
        let taker_fee = U256::from_u64(u64::from(cfg.taker_fee_1e5));
        let maker_rebate = U256::from_u64(u64::from(cfg.maker_rebate_1e5));
        let fee_denom = U256::from_u64(u64::from(CRYSTAL_FEE_SCALE));
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        let gamma_total = (f64::from(cfg.taker_fee_1e5) / f64::from(CRYSTAL_FEE_SCALE))
            * (f64::from(cfg.maker_rebate_1e5) / f64::from(CRYSTAL_FEE_SCALE));

        let mut crossed = 0u32;
        let mut last_price_raw = 0u128;

        let (consumed_in_raw, amount_out_raw) = if sell_base {
            // Taker sells base into resting quote-denominated bids (`isBuy = false`).
            let mut size_left = U256::from_u128(amount_in_raw);
            let mut amount_in = U256::ZERO;
            let mut gross_quote_out = U256::ZERO;

            for (&price_raw, &liq_quote_raw) in eb.raw_bids.iter().rev() {
                if size_left.is_zero() {
                    break;
                }
                let p = U256::from_u128(price_raw);
                let liq = U256::from_u128(liq_quote_raw);
                let adjusted = size_left
                    .mul_div(maker_rebate, fee_denom)
                    .unwrap_or(U256::ZERO);
                let rem_quote_out = adjusted.mul_div(p, scale).unwrap_or(U256::ZERO);
                if liq > rem_quote_out {
                    gross_quote_out = gross_quote_out.saturating_add(rem_quote_out);
                    amount_in = amount_in.saturating_add(size_left);
                    size_left = U256::ZERO;
                    crossed = crossed.saturating_add(1);
                    last_price_raw = price_raw;
                    break;
                } else {
                    let level_base_in = liq
                        .mul_div(scale, p)
                        .and_then(|v| v.mul_div(fee_denom, maker_rebate))
                        .unwrap_or(U256::MAX);
                    amount_in = amount_in.saturating_add(level_base_in);
                    gross_quote_out = gross_quote_out.saturating_add(liq);
                    size_left = size_left.saturating_sub(level_base_in);
                    crossed = crossed.saturating_add(1);
                    last_price_raw = price_raw;
                }
            }
            let net_out = gross_quote_out
                .mul_div(taker_fee, fee_denom)
                .and_then(U256::to_u128_checked)
                .unwrap_or(0);
            let consumed = if size_left.is_zero() {
                amount_in_raw
            } else {
                amount_in.to_u128_saturating().min(amount_in_raw)
            };
            (consumed, net_out)
        } else {
            // Taker buys base with quote into resting base-denominated asks (`isBuy = true`).
            let net_budget = U256::from_u128(amount_in_raw)
                .mul_div_ceil(taker_fee, fee_denom)
                .unwrap_or(U256::ZERO);
            let mut size_left = net_budget;
            let mut net_quote_in = U256::ZERO;
            let mut base_out = U256::ZERO;

            for (&price_raw, &liq_base_raw) in &eb.raw_asks {
                if size_left.is_zero() {
                    break;
                }
                let p = U256::from_u128(price_raw);
                let liq = U256::from_u128(liq_base_raw);
                let adjusted = size_left
                    .mul_div(maker_rebate, fee_denom)
                    .unwrap_or(U256::ZERO);
                let rem_base_out = adjusted.mul_div(scale, p).unwrap_or(U256::ZERO);
                if liq > rem_base_out {
                    base_out = base_out.saturating_add(rem_base_out);
                    net_quote_in = net_quote_in.saturating_add(size_left);
                    crossed = crossed.saturating_add(1);
                    last_price_raw = price_raw;
                    break;
                } else {
                    let level_net_quote = liq
                        .mul_div(p, scale)
                        .and_then(|v| v.mul_div(fee_denom, maker_rebate))
                        .unwrap_or(U256::MAX);
                    net_quote_in = net_quote_in.saturating_add(level_net_quote);
                    base_out = base_out.saturating_add(liq);
                    size_left = size_left.saturating_sub(level_net_quote);
                    crossed = crossed.saturating_add(1);
                    last_price_raw = price_raw;
                }
            }
            let out_raw = base_out.to_u128_saturating();
            let consumed = if net_quote_in == net_budget && !net_budget.is_zero() {
                amount_in_raw
            } else {
                net_quote_in
                    .mul_div_ceil(fee_denom, taker_fee)
                    .map(U256::to_u128_saturating)
                    .unwrap_or(amount_in_raw)
                    .min(amount_in_raw)
            };
            (consumed, out_raw)
        };

        if consumed_in_raw == 0 || amount_out_raw == 0 {
            bail!("Crystal orderbook has no fillable liquidity");
        }

        let (in_scale, out_scale) = if sell_base {
            (base_scale, quote_scale)
        } else {
            (quote_scale, base_scale)
        };
        let in_h = (consumed_in_raw as f64) / in_scale;
        let out_h = (amount_out_raw as f64) / out_scale;
        let last_price = self.human_price_from_raw(&cfg, last_price_raw);
        let marginal_rate = if sell_base {
            last_price * gamma_total
        } else if last_price > 0.0 {
            (1.0 / last_price) * gamma_total
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw,
            consumed_in_raw,
            amount_out_raw,
            effective_rate: if in_h > 0.0 { out_h / in_h } else { 0.0 },
            marginal_rate,
            fee_bps: cfg.effective_taker_fee_bps(),
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(crossed).saturating_mul(self.gas_per_level)),
            steps_crossed: crossed,
            partial_fill: consumed_in_raw < amount_in_raw,
        })
    }

    fn capacity_event_book(&self, eb: &CrystalEventBook, sell_base: bool) -> PoolCapacity {
        let cfg = eb.cfg;
        let scale = U256::from_u128(cfg.scale_factor);
        let taker_fee = U256::from_u64(u64::from(cfg.taker_fee_1e5));
        let maker_rebate = U256::from_u64(u64::from(cfg.maker_rebate_1e5));
        let fee_denom = U256::from_u64(u64::from(CRYSTAL_FEE_SCALE));
        let base_scale = pow10_f64(self.base.decimals);
        let quote_scale = pow10_f64(self.quote.decimals);
        let gamma_total = (f64::from(cfg.taker_fee_1e5) / f64::from(CRYSTAL_FEE_SCALE))
            * (f64::from(cfg.maker_rebate_1e5) / f64::from(CRYSTAL_FEE_SCALE));

        if sell_base {
            let mut total_base_in = U256::ZERO;
            let mut total_gross_quote = U256::ZERO;
            for (&price_raw, &liq_quote_raw) in eb.raw_bids.iter().rev() {
                let p = U256::from_u128(price_raw);
                let liq = U256::from_u128(liq_quote_raw);
                let level_base = liq
                    .mul_div(scale, p)
                    .and_then(|v| v.mul_div(fee_denom, maker_rebate))
                    .unwrap_or(U256::MAX);
                total_base_in = total_base_in.saturating_add(level_base);
                total_gross_quote = total_gross_quote.saturating_add(liq);
            }
            let max_in_raw = total_base_in.to_u128_saturating();
            let max_out_raw = total_gross_quote
                .mul_div(taker_fee, fee_denom)
                .map(U256::to_u128_saturating)
                .unwrap_or(0);
            let max_in_h = (max_in_raw as f64) / base_scale;
            let max_out_h = (max_out_raw as f64) / quote_scale;
            let spot_rate = eb
                .raw_bids
                .last_key_value()
                .map(|(&p, _)| self.human_price_from_raw(&cfg, p) * gamma_total)
                .unwrap_or(0.0);
            PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: max_out_raw,
                max_output_human: max_out_h,
                virtual_reserve_in: max_in_h,
                virtual_reserve_out: max_out_h,
                spot_rate,
            }
        } else {
            let mut total_net_quote = U256::ZERO;
            let mut total_base_out = U256::ZERO;
            for (&price_raw, &liq_base_raw) in &eb.raw_asks {
                let p = U256::from_u128(price_raw);
                let liq = U256::from_u128(liq_base_raw);
                let level_net_quote = liq
                    .mul_div(p, scale)
                    .and_then(|v| v.mul_div(fee_denom, maker_rebate))
                    .unwrap_or(U256::MAX);
                total_net_quote = total_net_quote.saturating_add(level_net_quote);
                total_base_out = total_base_out.saturating_add(liq);
            }
            let max_in_raw = total_net_quote
                .mul_div_ceil(fee_denom, taker_fee)
                .map(U256::to_u128_saturating)
                .unwrap_or(0);
            let max_out_raw = total_base_out.to_u128_saturating();
            let max_in_h = (max_in_raw as f64) / quote_scale;
            let max_out_h = (max_out_raw as f64) / base_scale;
            let spot_rate = eb
                .raw_asks
                .first_key_value()
                .map(|(&p, _)| {
                    let hp = self.human_price_from_raw(&cfg, p);
                    if hp > 0.0 {
                        (1.0 / hp) * gamma_total
                    } else {
                        0.0
                    }
                })
                .unwrap_or(0.0);
            PoolCapacity {
                max_input_raw: max_in_raw,
                max_input_human: max_in_h,
                max_output_raw: max_out_raw,
                max_output_human: max_out_h,
                virtual_reserve_in: max_in_h,
                virtual_reserve_out: max_out_h,
                spot_rate,
            }
        }
    }
}

fn read_be_u128(slice: &[u8]) -> Result<u128> {
    ensure!(slice.len() <= 32, "oversized Crystal integer");
    let split = slice.len().saturating_sub(16);
    ensure!(
        slice[..split].iter().all(|&b| b == 0),
        "Crystal integer exceeds u128"
    );
    Ok(slice[split..]
        .iter()
        .fold(0u128, |acc, &b| (acc << 8) | u128::from(b)))
}

fn decode_topic_address(topic: &[u8; 32]) -> Option<[u8; 20]> {
    if topic[..12].iter().any(|&b| b != 0) {
        return None;
    }
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&topic[12..32]);
    Some(addr)
}

fn read_be_u64_7(slice: &[u8]) -> u64 {
    slice.iter().fold(0u64, |acc, &b| (acc << 8) | u64::from(b))
}

#[derive(Clone, Copy, Debug)]
enum DecodedOrderAction {
    Place {
        is_bid: bool,
        price_raw: u128,
        order_id: u64,
        size_raw: u128,
    },
    Cancel {
        is_bid: bool,
        price_raw: u128,
        order_id: u64,
        size_raw: u128,
    },
    Decrease {
        is_bid: bool,
        price_raw: u128,
        order_id: u64,
        removed_raw: u128,
    },
}

fn orders_updated_words(data: &[u8]) -> Result<&[[u8; 32]]> {
    ensure!(
        data.len() >= 64 && read_be_u128(&data[..32])? == 32,
        "invalid Crystal OrdersUpdated ABI offset"
    );
    let len = usize::try_from(read_be_u128(&data[32..64])?)?;
    ensure!(
        len.is_multiple_of(32) && len == data.len() - 64,
        "invalid Crystal OrdersUpdated ABI length"
    );
    Ok(data[64..].as_chunks::<32>().0)
}

fn decode_order_word(word: &[u8; 32]) -> Result<DecodedOrderAction> {
    let flag = word[0] >> 4;
    ensure!(
        (word[0] & 0x0f) == 0 && flag <= 5,
        "invalid Crystal OrdersUpdated flag byte 0x{:02x}",
        word[0]
    );
    let is_bid = flag.is_multiple_of(2);
    let price_raw = read_be_u128(&word[1..11])?;
    let order_id = read_be_u64_7(&word[11..18]);
    let size_raw = read_be_u128(&word[18..32])?;
    Ok(match flag {
        2 | 3 => DecodedOrderAction::Place {
            is_bid,
            price_raw,
            order_id,
            size_raw,
        },
        0 | 1 => DecodedOrderAction::Cancel {
            is_bid,
            price_raw,
            order_id,
            size_raw,
        },
        _ => DecodedOrderAction::Decrease {
            is_bid,
            price_raw,
            order_id,
            removed_raw: size_raw,
        },
    })
}

#[derive(Clone, Copy, Debug)]
struct DecodedFill {
    maker_is_bid: bool,
    price_raw: u128,
    order_id: u64,
    remaining_raw: u128,
    fill_raw: u128,
}

fn decode_fill_payload(data: &[u8]) -> Result<DecodedFill> {
    ensure!(
        data.len() == 64 && (data[0] & 0x0f) == 0 && (data[0] >> 4) <= 1,
        "invalid Crystal Fill ABI payload"
    );
    // Flag encodes taker side (0 = taker buy -> maker ask; 1 = taker sell -> maker bid).
    let maker_is_bid = (data[0] >> 4) == 1;
    let price_raw = read_be_u128(&data[1..11])?;
    let order_id = read_be_u64_7(&data[11..18]);
    let remaining_raw = read_be_u128(&data[18..32])?;
    let _received_raw = read_be_u128(&data[32..48])?;
    let fill_raw = read_be_u128(&data[48..64])?;
    Ok(DecodedFill {
        maker_is_bid,
        price_raw,
        order_id,
        remaining_raw,
        fill_raw,
    })
}

#[derive(Clone, Copy, Debug)]
struct DecodedMarketParams {
    min_size: u128,
    taker_fee_1e5: u32,
    maker_rebate_1e5: u32,
    is_amm_enabled: bool,
}

fn decode_market_params_changed_payload(data: &[u8]) -> Result<DecodedMarketParams> {
    ensure!(
        data.len() == 7 * 32,
        "invalid Crystal MarketParamsChanged ABI length {}",
        data.len()
    );
    let _creator = read_abi_address(data, 0)
        .ok_or_else(|| anyhow::anyhow!("invalid creator address in MarketParamsChanged"))?;
    let min_size = read_abi_u256(data, 32)
        .and_then(U256::to_u128_checked)
        .filter(|&v| v > 0)
        .ok_or_else(|| anyhow::anyhow!("invalid minSize in MarketParamsChanged"))?;
    let taker_fee_1e5 = read_abi_u256(data, 64)
        .and_then(U256::to_u128_checked)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|v| (1..=CRYSTAL_FEE_SCALE).contains(v))
        .ok_or_else(|| anyhow::anyhow!("invalid takerFee in MarketParamsChanged"))?;
    let maker_rebate_1e5 = read_abi_u256(data, 96)
        .and_then(U256::to_u128_checked)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|v| (1..=CRYSTAL_FEE_SCALE).contains(v))
        .ok_or_else(|| anyhow::anyhow!("invalid makerRebate in MarketParamsChanged"))?;
    let creator_fee = read_abi_u256(data, 128)
        .and_then(U256::to_u128_checked)
        .filter(|&v| v <= 50)
        .ok_or_else(|| anyhow::anyhow!("invalid creatorFee in MarketParamsChanged"))?;
    let _ = creator_fee;
    let is_amm_enabled = read_abi_bool(data, 160)
        .ok_or_else(|| anyhow::anyhow!("invalid isAMMEnabled in MarketParamsChanged"))?;
    let _is_canonical = read_abi_bool(data, 192)
        .ok_or_else(|| anyhow::anyhow!("invalid isCanonical in MarketParamsChanged"))?;
    Ok(DecodedMarketParams {
        min_size,
        taker_fee_1e5,
        maker_rebate_1e5,
        is_amm_enabled,
    })
}

impl VenuePool for CrystalPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        match &self.mode {
            CrystalBookMode::EventOrderbook(eb) => {
                self.ready
                    && eb.seeded
                    && !eb.broken
                    && eb.pending_deficits.is_empty()
                    && eb.pending_min_levels.is_empty()
            }
            CrystalBookMode::Legacy => {
                self.ready
                    && (!self.bids.is_empty()
                        || !self.asks.is_empty()
                        || !self.sell_ladder.is_empty()
                        || !self.buy_ladder.is_empty())
            }
        }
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
            exchange: self.exchange,
            base: self.base,
            quote: self.quote,
            taker_fee_bps: self.taker_fee_bps,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
            sell_probe_amounts: self.sell_probe_amounts.clone(),
            buy_probe_amounts: self.buy_probe_amounts.clone(),
            sell_ladder: SampledCurveLadder::default(),
            buy_ladder: SampledCurveLadder::default(),
            mode: match &self.mode {
                CrystalBookMode::Legacy => CrystalBookMode::Legacy,
                CrystalBookMode::EventOrderbook(eb) => {
                    CrystalBookMode::EventOrderbook(CrystalEventBook::new(eb.cfg))
                }
            },
            cliff_ratio: self.cliff_ratio,
            base_gas: self.base_gas,
            gas_per_level: self.gas_per_level,
            ready: false,
            last_block: 0,
        }))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        !self.is_event_orderbook_mode()
            && (!self.sell_probe_amounts.is_empty() || !self.buy_probe_amounts.is_empty())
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

        if let CrystalBookMode::EventOrderbook(eb) = &self.mode {
            return self.quote_event_book(eb, sell_base, req.amount_in_raw);
        }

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
        if !self.is_ready() {
            bail!("Crystal pool '{}' is not initialized", self.meta.label);
        }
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
        if !self.is_ready() {
            bail!("Crystal pool '{}' is not initialized", self.meta.label);
        }
        let sell_base = self.resolve_dir(token_in, token_out)?;
        if let CrystalBookMode::EventOrderbook(eb) = &self.mode {
            return Ok(self.capacity_event_book(eb, sell_base));
        }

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

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if !self.is_event_orderbook_mode() {
            return VenueDeltaOutcome::Ignored;
        }
        // Filter strictly by emitting exchange contract and decoded indexed market address before
        // touching any state.
        if log.address != self.exchange || log.topics.len() < 2 {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(log_market) = decode_topic_address(&log.topics[1]) else {
            return VenueDeltaOutcome::Ignored;
        };
        if log_market != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }

        let topic0 = log.topics[0];
        if topic0 == *TOPIC_CRYSTAL_SYNC || topic0 == *TOPIC_CRYSTAL_TRADE {
            // AMM `Sync` never certifies CLOB depth or clears staleness; aggregate `Trade` volume
            // is already reflected per maker order in `Fill`.
            return VenueDeltaOutcome::Ignored;
        }
        let is_orders = topic0 == *TOPIC_CRYSTAL_ORDERS_UPDATED;
        let is_fill = topic0 == *TOPIC_CRYSTAL_FILL;
        let is_params = topic0 == *TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED;
        if !is_orders && !is_fill && !is_params {
            return VenueDeltaOutcome::Ignored;
        }

        let CrystalBookMode::EventOrderbook(eb) = &self.mode else {
            return VenueDeltaOutcome::Ignored;
        };
        if !eb.seeded || eb.broken {
            self.invalidate_event_book(block.block_number);
            return VenueDeltaOutcome::NeedsRpcRefresh("crystal_event_book_unseeded_or_broken");
        }
        if (!eb.pending_deficits.is_empty() || !eb.pending_min_levels.is_empty())
            && block.block_number != eb.pending_block
        {
            self.invalidate_event_book(block.block_number);
            return VenueDeltaOutcome::NeedsRpcRefresh("crystal_unresolved_fill_deficit");
        }

        // Mutate the block's CoW working book in place (zero per-log book cloning). On any error,
        // `invalidate_event_book` clears the entire book and fails closed immediately.
        if is_orders {
            if log.topics.len() < 3 {
                self.invalidate_event_book(block.block_number);
                return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_orders_updated");
            }
            let words = match orders_updated_words(&log.data) {
                Ok(w) => w,
                Err(_) => {
                    self.invalidate_event_book(block.block_number);
                    return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_orders_updated");
                }
            };
            if words.is_empty() {
                return VenueDeltaOutcome::Ignored;
            }
            // Zero-allocation pre-validation pass over every word before touching book levels.
            for word in words {
                if decode_order_word(word).is_err() {
                    self.invalidate_event_book(block.block_number);
                    return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_orders_updated");
                }
            }
            let owner = log.topics[2];
            let apply_res = {
                let CrystalBookMode::EventOrderbook(eb) = &mut self.mode else {
                    unreachable!();
                };
                let mut res = Ok(());
                for word in words {
                    let action = decode_order_word(word).expect("pre-validated word");
                    res = match action {
                        DecodedOrderAction::Place {
                            is_bid,
                            price_raw,
                            order_id,
                            size_raw,
                        } => eb.apply_place(is_bid, price_raw, owner, order_id, size_raw),
                        DecodedOrderAction::Cancel {
                            is_bid,
                            price_raw,
                            order_id,
                            size_raw,
                        } => eb.apply_removal(is_bid, price_raw, owner, order_id, size_raw),
                        DecodedOrderAction::Decrease {
                            is_bid,
                            price_raw,
                            order_id,
                            removed_raw,
                        } => eb.apply_removal(is_bid, price_raw, owner, order_id, removed_raw),
                    };
                    if res.is_err() {
                        break;
                    }
                }
                if res.is_ok()
                    && eb.pending_deficits.is_empty()
                    && eb.pending_min_levels.is_empty()
                    && eb.check_uncrossed().is_err()
                {
                    Err("crystal_crossed_orderbook")
                } else if res.is_err() {
                    Err("crystal_invalid_order_update")
                } else {
                    Ok(())
                }
            };
            if let Err(reason) = apply_res {
                self.invalidate_event_book(block.block_number);
                return VenueDeltaOutcome::NeedsRpcRefresh(reason);
            }
            self.ready = true;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::OrderBookUpdate),
            };
        }

        if is_fill {
            if log.topics.len() < 3 {
                self.invalidate_event_book(block.block_number);
                return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_fill");
            }
            let decoded = match decode_fill_payload(&log.data) {
                Ok(d) => d,
                Err(_) => {
                    self.invalidate_event_book(block.block_number);
                    return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_fill");
                }
            };
            let owner = log.topics[2];
            let apply_res = {
                let CrystalBookMode::EventOrderbook(eb) = &mut self.mode else {
                    unreachable!();
                };
                if eb
                    .apply_fill(
                        decoded.maker_is_bid,
                        decoded.price_raw,
                        owner,
                        decoded.order_id,
                        decoded.fill_raw,
                        decoded.remaining_raw,
                        block.block_number,
                    )
                    .is_err()
                {
                    Err("crystal_invalid_fill")
                } else if eb.pending_deficits.is_empty()
                    && eb.pending_min_levels.is_empty()
                    && eb.check_uncrossed().is_err()
                {
                    Err("crystal_crossed_orderbook")
                } else {
                    Ok(())
                }
            };
            if let Err(reason) = apply_res {
                self.invalidate_event_book(block.block_number);
                return VenueDeltaOutcome::NeedsRpcRefresh(reason);
            }
            self.ready = true;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::OrderBookUpdate),
            };
        }

        // `MarketParamsChanged`: apply verified fee/min-size changes; invalidate if AMM enablement
        // changes (requires AMM reserve state outside the orderbook-only model).
        let params = match decode_market_params_changed_payload(&log.data) {
            Ok(p) => p,
            Err(_) => {
                self.invalidate_event_book(block.block_number);
                return VenueDeltaOutcome::NeedsRpcRefresh("crystal_malformed_market_params");
            }
        };
        let amm_changed = {
            let CrystalBookMode::EventOrderbook(eb) = &self.mode else {
                unreachable!();
            };
            params.is_amm_enabled != eb.cfg.is_amm_enabled
        };
        if amm_changed {
            self.invalidate_event_book(block.block_number);
            return VenueDeltaOutcome::NeedsRpcRefresh("crystal_amm_mode_changed");
        }
        let next_fee_bps = {
            let CrystalBookMode::EventOrderbook(eb) = &mut self.mode else {
                unreachable!();
            };
            eb.cfg.min_size = params.min_size;
            eb.cfg.taker_fee_1e5 = params.taker_fee_1e5;
            eb.cfg.maker_rebate_1e5 = params.maker_rebate_1e5;
            eb.cfg.effective_taker_fee_bps()
        };
        self.taker_fee_bps = next_fee_bps;
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::RiskUpdate),
        }
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        if self.is_event_orderbook_mode() {
            return Vec::new();
        }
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
        // Sampled quote ladders must never populate or revive an event-replay orderbook.
        if self.is_event_orderbook_mode() {
            return Ok(false);
        }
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

    fn is_authoritative_log_event(&self, _event_tag: Option<PoolEventTag>) -> bool {
        // Crystal `Sync` carries AMM reserves only and no event conveys a complete orderbook;
        // post-gap recovery in event-book mode always requires a complete keyed snapshot.
        false
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        if self.is_event_orderbook_mode() || !self.is_ready() {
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

    fn has_branch_state(&self) -> bool {
        match &self.mode {
            CrystalBookMode::EventOrderbook(eb) => {
                self.ready
                    || self.last_block != 0
                    || eb.seeded
                    || eb.broken
                    || !eb.raw_bids.is_empty()
                    || !eb.raw_asks.is_empty()
            }
            CrystalBookMode::Legacy => {
                self.ready
                    || self.last_block != 0
                    || !self.bids.is_empty()
                    || !self.asks.is_empty()
                    || !self.sell_ladder.is_empty()
                    || !self.buy_ladder.is_empty()
            }
        }
    }
}
