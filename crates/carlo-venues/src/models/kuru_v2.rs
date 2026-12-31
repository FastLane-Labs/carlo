//! Kuru V2 onchain CLOB venue model (FIFO active orders + passive liquidity bands + RAB).
//!
//! Faithfully mirrors Kuru V2's deployed matching engine and AccountCore fee/pause state:
//! - Exact FIFO active order queue (`user_id`, `slot`, `order_id`, `price`, `size`, `sequence`,
//!   `min_size_after_block`) plus passive liquidity bands (`low_price`, `base_at_high`, `quote_at_low`).
//! - Exact **Reduce After Block (RAB)** semantics: orders with `min_size_after_block > 0` cap
//!   visible liquidity to the two-ceil inverse of `min_quote_notional` once `block > min_size_after_block`,
//!   evaluated dynamically against `QuoteContext.block_number` even on empty blocks.
//! - Exact matching boundaries in stack-allocated 256/512-bit integer arithmetic (zero heap
//!   allocations per fill):
//!   - Active asks share a cumulative 512-bit numerator with ceiling settlement.
//!   - Passive asks use two ceilings per fill; all bids use two floors per fill.
//!   - Taker fee is ceiled once on total raw quote principal (`10_000_000` pps denominator).
//!   - Enforces Kuru V2 dust rules, `base_size_multiplier` quantum, and optional self-trade guard.
//! - Incremental byte-packed log reducers for `BookUpdatesPacked` (39-byte records),
//!   `TradesPacked` (64-byte records), `PassiveBandUpdated`, `MarketStateUpdated`, and
//!   `AccountCore` fee/pause/freeze events.
//! - Declarative RPC polling via `getMarketParams()`, `marketState()`, and `getL2Book(uint256)`
//!   (where `getL2Book` verifies an initialized full FIFO + passive snapshot and fails closed on
//!   divergence rather than fabricating synthetic order IDs).

use crate::math::{
    U256, add_u512, div_ceil_u512_by_u256, div_rem_u512_by_u256, event_topic, fn_selector, mul_wide,
    pow10_f64, pow10_u256, read_abi_address, read_abi_bool, read_abi_u256, sub_u512,
};
use crate::models::sampled::fit_sampled_curve;
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};

pub const RPC_TAG_KURU_MARKET_PARAMS: u32 = 1;
pub const RPC_TAG_KURU_MARKET_STATE: u32 = 2;
pub const RPC_TAG_KURU_L2_BOOK: u32 = 3;

pub const KURU_FEE_DENOM: u64 = 10_000_000;
pub const KURU_MAX_FEE_PPS: u32 = 100_000;
const MAX_UINT96: u128 = (1u128 << 96) - 1;

pub static TOPIC_KURU_MARKET_STATE_UPDATED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("MarketStateUpdated(uint8,uint8)"));
pub static TOPIC_KURU_BOOK_UPDATES_PACKED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("BookUpdatesPacked(uint40,address,bytes32,bytes)"));
pub static TOPIC_KURU_TRADES_PACKED: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("TradesPacked(uint40,address,bytes32,uint24,address,uint24,bytes)")
});
pub static TOPIC_KURU_PASSIVE_BAND_UPDATED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("PassiveBandUpdated(uint32,uint128,uint128,uint128)"));
pub static TOPIC_KURU_DEFAULT_FEES: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("DefaultSpotFeesUpdated(uint24,uint24,bool,address)"));
pub static TOPIC_KURU_ACCOUNT_FEE_TIER: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("AccountFeeTierUpdated(uint40,uint24,uint24,bool,address)"));
pub static TOPIC_KURU_BUILDER_REFERRAL: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("BuilderReferralUpdated(uint40,address,address,uint24,uint24,uint64,bool)")
});
pub static TOPIC_KURU_PROTOCOL_STATE: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("ProtocolStateUpdated(bool,bool,address)"));
pub static TOPIC_KURU_WITHDRAWALS_FROZEN: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("WithdrawalsFrozen(bool)"));
pub static TOPIC_KURU_TOKEN_WITHDRAWALS_FROZEN: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("TokenWithdrawalsFrozen(address,bool)"));
pub static TOPIC_KURU_SPOT_TOKEN_CONFIGURED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("SpotTokenConfigured(address,uint8,bool,address)"));
pub static TOPIC_KURU_UPGRADED: LazyLock<[u8; 32]> =
    LazyLock::new(|| event_topic("Upgraded(address)"));

pub static SEL_KURU_GET_MARKET_PARAMS: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getMarketParams()"));
pub static SEL_KURU_MARKET_STATE: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("marketState()"));
pub static SEL_KURU_GET_L2_BOOK: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getL2Book(uint256)"));

/// Immutable / semi-static Kuru V2 market parameters.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KuruMarketParams {
    pub price_precision: u32,
    /// Size precision divisor (`uint96`).
    pub size_precision: u128,
    /// Raw base atoms per normalized size unit (`uint96`, `size_precision * base_size_multiplier = 10^base_decimals`).
    pub base_size_multiplier: u128,
    pub tick_size: u32,
    pub passive_spread_ticks: u32,
    /// Minimum order quote notional in raw quote atoms (`uint96`), used for RAB floor.
    pub min_quote_notional: u128,
    pub max_quote_notional: u128,
    /// Market taker fee cap in parts per `10_000_000` (`<= 100_000`).
    pub taker_fee_cap_pps: u32,
    pub maker_fee_cap_pps: u32,
}

impl KuruMarketParams {
    pub fn validate(&self, quote_decimals: u8) -> Result<()> {
        if self.price_precision == 0
            || self.size_precision == 0
            || self.size_precision > MAX_UINT96
            || self.base_size_multiplier == 0
            || self.base_size_multiplier > MAX_UINT96
            || quote_decimals > 77
            || self.tick_size == 0
            || self.passive_spread_ticks == 0
            || self.min_quote_notional == 0
            || self.min_quote_notional > MAX_UINT96
            || u64::from(self.tick_size) * u64::from(self.passive_spread_ticks) > u64::from(u32::MAX)
            || self.taker_fee_cap_pps > KURU_MAX_FEE_PPS
            || self.maker_fee_cap_pps > self.taker_fee_cap_pps
        {
            bail!("invalid Kuru V2 market parameters");
        }
        Ok(())
    }
}

/// AccountCore fee tier, referral, and protocol pause/freeze state for a Kuru V2 market.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KuruFeeState {
    /// Taker root account ID (`uint40`); `0` disables self-trade & account-specific tier matching.
    pub account_id: u64,
    pub default_taker_pps: u32,
    pub default_active: bool,
    pub account_taker_pps: u32,
    pub account_active: bool,
    pub referral_taker_pps: u32,
    pub referral_expiry: u64,
    pub referral_active: bool,
    pub paused: bool,
    pub withdrawals_frozen: bool,
    pub base_disabled: bool,
    pub quote_disabled: bool,
    pub base_frozen: bool,
    pub quote_frozen: bool,
}

impl KuruFeeState {
    /// Resolves effective taker fee (pps) matching Kuru AccountCore's precedence rules.
    #[inline]
    pub fn effective_taker_fee_pps(&self, market_cap_pps: u32, timestamp: u64) -> u32 {
        let mut rate = market_cap_pps;
        if self.default_active {
            rate = self.default_taker_pps;
        }
        if self.account_active {
            rate = self.account_taker_pps;
        }
        if self.referral_active
            && (self.referral_expiry == 0 || timestamp <= self.referral_expiry)
            && self.referral_taker_pps < rate
        {
            rate = self.referral_taker_pps;
        }
        rate.min(market_cap_pps)
    }

    #[inline]
    pub fn is_tradable(&self) -> bool {
        !self.paused
            && !self.withdrawals_frozen
            && !self.base_disabled
            && !self.quote_disabled
            && !self.base_frozen
            && !self.quote_frozen
    }
}

/// Single resting FIFO active order on a Kuru V2 book.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KuruOrder {
    pub user_id: u64,
    pub slot: u8,
    pub order_id: u64,
    pub price: u32,
    /// Stored normalized size (`uint96`, in `size_precision` units).
    pub size: u128,
    pub is_buy: bool,
    /// Reduce After Block deadline (`0` = disabled). Strictly greater-than (`block > deadline`).
    pub min_size_after_block: u32,
    pub maker_fee_pps: u32,
    /// Monotonic local FIFO insertion sequence.
    pub sequence: u64,
}

impl KuruOrder {
    #[inline]
    pub const fn slot_key(&self) -> u64 {
        (self.user_id << 8) | (self.slot as u64)
    }
}

/// Single Kuru V2 passive liquidity band spanning `[low_price, low_price + tick_size * passive_spread_ticks]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KuruPassiveBand {
    pub low_price: u32,
    /// Normalized base size resting at `high_price`.
    pub base_at_high: u128,
    /// Raw quote atoms resting at `low_price`.
    pub quote_at_low: u128,
    pub total_shares: u128,
}

/// Compiled sorted liquidity record used on the lock-free quote hot path.
#[derive(Clone, Copy, Debug)]
struct KuruLiquidityEntry {
    price: u32,
    size: u128,
    user_id: u64,
    sequence: u64,
    min_size_after_block: u32,
    passive: bool,
}

#[derive(Clone, Debug, Default)]
struct CompiledKuruBook {
    bids: Vec<KuruLiquidityEntry>,
    asks: Vec<KuruLiquidityEntry>,
}

/// Exact deterministic Kuru V2 onchain CLOB pool model.
#[derive(Clone, Debug)]
pub struct KuruV2Pool {
    meta: PoolMetadata,
    base: TokenInfo,
    quote: TokenInfo,
    account_core: Option<[u8; 20]>,
    params: KuruMarketParams,
    fee_state: KuruFeeState,
    /// Market state enum (`0` = active/normal; non-zero = paused/cancel-only).
    market_state: u8,
    last_trade_id: u64,
    next_sequence: u64,
    current_timestamp: u64,
    orders: BTreeMap<u64, KuruOrder>,
    order_ids: BTreeMap<u64, u64>,
    bands: BTreeMap<u32, KuruPassiveBand>,
    compiled: Arc<CompiledKuruBook>,
    l2_depth_limit: u32,
    cliff_ratio: Option<f64>,
    base_gas: u64,
    gas_per_visit: u64,
    ready: bool,
    last_block: u64,
}

impl KuruV2Pool {
    pub fn with_gas_model(mut self, base_gas: u64, gas_per_visit: u64) -> Self {
        self.base_gas = base_gas;
        self.gas_per_visit = gas_per_visit;
        self
    }
    /// Select the incremental rate floor as a share of spot for curve fitting.
    /// None uses the entire sampled ladder.
    pub fn with_cliff_ratio(mut self, ratio: Option<f64>) -> Self {
        self.cliff_ratio = ratio;
        self
    }

    pub fn new(
        market: [u8; 20],
        label: impl Into<String>,
        base: TokenInfo,
        quote: TokenInfo,
        params: KuruMarketParams,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if base.address == quote.address {
            bail!("KuruV2Pool base and quote tokens must differ");
        }
        params.validate(quote.decimals)?;
        let meta = PoolMetadata::new(
            PoolKey::Address(market),
            VenueKind::KuruV2,
            label,
            vec![base, quote],
        )
        .with_subscribed_topics(vec![
            *TOPIC_KURU_BOOK_UPDATES_PACKED,
            *TOPIC_KURU_TRADES_PACKED,
            *TOPIC_KURU_PASSIVE_BAND_UPDATED,
            *TOPIC_KURU_MARKET_STATE_UPDATED,
        ])
        .with_update_mode(update_mode);
        Ok(Self {
            meta,
            base,
            quote,
            account_core: None,
            params,
            fee_state: KuruFeeState::default(),
            market_state: 0,
            last_trade_id: 0,
            next_sequence: 0,
            current_timestamp: 0,
            orders: BTreeMap::new(),
            order_ids: BTreeMap::new(),
            bands: BTreeMap::new(),
            compiled: Arc::new(CompiledKuruBook::default()),
            l2_depth_limit: 64,
            cliff_ratio: Some(crate::models::sampled::ORDERBOOK_CLIFF_FLOOR_RATIO),
            base_gas: 255_000,
            gas_per_visit: 60_000,
            ready: false,
            last_block: 0,
        })
    }

    /// Subscribes this pool to `AccountCore` fee/pause/freeze events as well as book events.
    pub fn with_account_core(mut self, account_core: [u8; 20], fee_state: KuruFeeState) -> Self {
        let market = self.meta.key.primary_address();
        self.account_core = Some(account_core);
        self.fee_state = fee_state;
        self.meta.subscribed_addresses = vec![market, account_core];
        self.meta.subscribed_topics = vec![
            *TOPIC_KURU_BOOK_UPDATES_PACKED,
            *TOPIC_KURU_TRADES_PACKED,
            *TOPIC_KURU_PASSIVE_BAND_UPDATED,
            *TOPIC_KURU_MARKET_STATE_UPDATED,
            *TOPIC_KURU_DEFAULT_FEES,
            *TOPIC_KURU_ACCOUNT_FEE_TIER,
            *TOPIC_KURU_BUILDER_REFERRAL,
            *TOPIC_KURU_PROTOCOL_STATE,
            *TOPIC_KURU_WITHDRAWALS_FROZEN,
            *TOPIC_KURU_TOKEN_WITHDRAWALS_FROZEN,
            *TOPIC_KURU_SPOT_TOKEN_CONFIGURED,
            *TOPIC_KURU_UPGRADED,
        ];
        self
    }

    pub fn with_fee_state(mut self, fee_state: KuruFeeState) -> Self {
        self.fee_state = fee_state;
        self
    }

    pub fn with_l2_depth_limit(mut self, depth: u32) -> Self {
        self.l2_depth_limit = depth;
        self
    }

    /// Seeds a full FIFO active order + passive band snapshot at `block_number`.
    pub fn set_snapshot(
        &mut self,
        orders: Vec<KuruOrder>,
        bands: Vec<KuruPassiveBand>,
        market_state: u8,
        last_trade_id: u64,
        block_number: u64,
    ) -> Result<()> {
        self.orders.clear();
        self.order_ids.clear();
        self.bands.clear();
        self.next_sequence = 0;
        for mut ord in orders {
            if ord.price == 0 || !ord.price.is_multiple_of(self.params.tick_size) || ord.size == 0 {
                bail!("invalid Kuru V2 snapshot order");
            }
            if ord.sequence == 0 {
                self.next_sequence = self.next_sequence.saturating_add(1);
                ord.sequence = self.next_sequence;
            } else {
                self.next_sequence = self.next_sequence.max(ord.sequence);
            }
            let key = ord.slot_key();
            self.order_ids.insert(ord.order_id, key);
            self.orders.insert(key, ord);
        }
        let spread = u64::from(self.params.tick_size) * u64::from(self.params.passive_spread_ticks);
        for band in bands {
            if band.low_price == 0
                || !band.low_price.is_multiple_of(self.params.tick_size)
                || u64::from(band.low_price) + spread > u64::from(u32::MAX)
            {
                bail!("invalid Kuru V2 passive band");
            }
            if band.base_at_high > 0 || band.quote_at_low > 0 || band.total_shares > 0 {
                self.bands.insert(band.low_price, band);
            }
        }
        self.market_state = market_state;
        self.last_trade_id = last_trade_id;
        self.last_block = block_number;
        self.rebuild_compiled();
        self.ready = true;
        Ok(())
    }

    #[inline]
    pub fn params(&self) -> &KuruMarketParams {
        &self.params
    }

    #[inline]
    pub fn fee_state(&self) -> &KuruFeeState {
        &self.fee_state
    }

    #[inline]
    pub fn market_state(&self) -> u8 {
        self.market_state
    }

    #[inline]
    pub fn order_count(&self) -> usize {
        self.orders.len()
    }

    #[inline]
    pub fn band_count(&self) -> usize {
        self.bands.len()
    }

    fn quote_scale_u256(&self) -> U256 {
        pow10_u256(self.quote.decimals).unwrap_or(U256::ONE)
    }

    /// Two-floor quote value: `floor(floor(price * size / size_precision) * quote_scale / price_precision)`.
    fn quote_floor(&self, price: u32, size: u128) -> U256 {
        let price_units = U256::from_u64(u64::from(price))
            .mul_div(
                U256::from_u128(size),
                U256::from_u128(self.params.size_precision),
            )
            .unwrap_or(U256::ZERO);
        price_units
            .mul_div(
                self.quote_scale_u256(),
                U256::from_u64(u64::from(self.params.price_precision)),
            )
            .unwrap_or(U256::ZERO)
    }

    /// Two-ceil quote charge for passive asks:
    /// `ceil(ceil(price * size / size_precision) * quote_scale / price_precision)`.
    fn quote_ceil_two_stage(&self, price: u32, size: u128) -> Option<U256> {
        let step1 = U256::from_u64(u64::from(price)).mul_div_ceil(
            U256::from_u128(size),
            U256::from_u128(self.params.size_precision),
        )?;
        step1.mul_div_ceil(
            self.quote_scale_u256(),
            U256::from_u64(u64::from(self.params.price_precision)),
        )
    }

    /// Two-floor base from quote: `floor(floor(quote * price_precision / quote_scale) * size_precision / price)`.
    fn base_from_quote(&self, price: u32, quote: U256) -> U256 {
        if price == 0 {
            return U256::ZERO;
        }
        let price_units = quote
            .mul_div(
                U256::from_u64(u64::from(self.params.price_precision)),
                self.quote_scale_u256(),
            )
            .unwrap_or(U256::ZERO);
        price_units
            .mul_div(
                U256::from_u128(self.params.size_precision),
                U256::from_u64(u64::from(price)),
            )
            .unwrap_or(U256::ZERO)
    }

    /// Two-ceil inverse of `quote_floor`: minimum normalized size whose quote value meets `raw_quote`.
    fn minimum_size(&self, price: u32, raw_quote: u128) -> u128 {
        if price == 0 {
            return 0;
        }
        let Some(price_units) = U256::from_u128(raw_quote).mul_div_ceil(
            U256::from_u64(u64::from(self.params.price_precision)),
            self.quote_scale_u256(),
        ) else {
            return u128::MAX;
        };
        price_units
            .mul_div_ceil(
                U256::from_u128(self.params.size_precision),
                U256::from_u64(u64::from(price)),
            )
            .map(U256::to_u128_saturating)
            .unwrap_or(u128::MAX)
    }

    /// Visible order size at `eval_block`, enforcing Reduce After Block (`eval_block > min_size_after_block`).
    #[inline]
    fn visible_size_for(&self, price: u32, stored_size: u128, min_size_after_block: u32, eval_block: u64) -> u128 {
        if min_size_after_block == 0 || eval_block <= u64::from(min_size_after_block) {
            return stored_size;
        }
        stored_size.min(self.minimum_size(price, self.params.min_quote_notional))
    }

    /// Executable passive band edge size matching `kuruV2Book.passiveSize`.
    fn passive_edge_size(&self, band: &KuruPassiveBand, is_buy: bool) -> u128 {
        let high = band.low_price + self.params.tick_size * self.params.passive_spread_ticks;
        let mid = ((u64::from(band.low_price) + u64::from(high)) / 2) as u32;
        if !is_buy {
            let size = band.base_at_high.min(MAX_UINT96);
            if self.quote_floor(mid, size).is_zero() {
                return 0;
            }
            return size;
        }
        let max_base = u128::MAX / self.params.base_size_multiplier;
        let raw_sz = self
            .base_from_quote(band.low_price, U256::from_u128(band.quote_at_low))
            .to_u128_saturating()
            .min(max_base)
            .min(MAX_UINT96);
        let edge_quote = self.quote_floor(band.low_price, raw_sz);
        if edge_quote.is_zero() || self.base_from_quote(mid, edge_quote).is_zero() {
            return 0;
        }
        raw_sz
    }

    fn rebuild_compiled(&mut self) {
        let mut bids = Vec::with_capacity(self.orders.len() / 2 + self.bands.len());
        let mut asks = Vec::with_capacity(self.orders.len() / 2 + self.bands.len());
        for ord in self.orders.values() {
            if ord.size == 0 {
                continue;
            }
            let entry = KuruLiquidityEntry {
                price: ord.price,
                size: ord.size,
                user_id: ord.user_id,
                sequence: ord.sequence,
                min_size_after_block: ord.min_size_after_block,
                passive: false,
            };
            if ord.is_buy {
                bids.push(entry);
            } else {
                asks.push(entry);
            }
        }
        let spread = self.params.tick_size * self.params.passive_spread_ticks;
        for band in self.bands.values() {
            let bid_sz = self.passive_edge_size(band, true);
            if bid_sz > 0 {
                bids.push(KuruLiquidityEntry {
                    price: band.low_price,
                    size: bid_sz,
                    user_id: 0,
                    sequence: 0,
                    min_size_after_block: 0,
                    passive: true,
                });
            }
            let ask_sz = self.passive_edge_size(band, false);
            if ask_sz > 0 {
                asks.push(KuruLiquidityEntry {
                    price: band.low_price + spread,
                    size: ask_sz,
                    user_id: 0,
                    sequence: 0,
                    min_size_after_block: 0,
                    passive: true,
                });
            }
        }
        // Equal-price passive edges precede active orders, then ascending FIFO sequence.
        bids.sort_unstable_by(|a, b| {
            b.price
                .cmp(&a.price)
                .then_with(|| b.passive.cmp(&a.passive))
                .then_with(|| a.sequence.cmp(&b.sequence))
        });
        asks.sort_unstable_by(|a, b| {
            a.price
                .cmp(&b.price)
                .then_with(|| b.passive.cmp(&a.passive))
                .then_with(|| a.sequence.cmp(&b.sequence))
        });
        self.compiled = Arc::new(CompiledKuruBook { bids, asks });
    }

    /// Returns `true` for buying base with quote (`isBuy = true`), `false` for selling base (`isBuy = false`).
    fn resolve_dir(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<bool> {
        if token_in == self.quote.address && token_out == self.base.address {
            Ok(true) // buy base
        } else if token_in == self.base.address && token_out == self.quote.address {
            Ok(false) // sell base
        } else {
            bail!("pair not supported by KuruV2Pool '{}'", self.meta.label);
        }
    }

    /// Executes exact Kuru V2 swap matching against compiled FIFO + passive liquidity.
    fn match_exact(
        &self,
        is_buy: bool,
        amount_in_raw: u128,
        eval_block: u64,
        fee_pps: u32,
    ) -> Result<(u128, u128, u32, u32)> {
        if self.market_state != 0 || !self.fee_state.is_tradable() {
            bail!("Kuru V2 market '{}' is paused or frozen", self.meta.label);
        }
        if u64::from(fee_pps) >= KURU_FEE_DENOM {
            bail!("invalid Kuru V2 taker fee");
        }
        let quote_scale = self.quote_scale_u256();
        let size_prec = U256::from_u128(self.params.size_precision);
        let price_prec = U256::from_u64(u64::from(self.params.price_precision));
        let base_mult = U256::from_u128(self.params.base_size_multiplier);
        let denominator = size_prec
            .checked_mul(price_prec)
            .ok_or_else(|| anyhow::anyhow!("Kuru V2 denominator overflow"))?;
        let fee_den = U256::from_u64(KURU_FEE_DENOM);
        let fee_u = U256::from_u64(u64::from(fee_pps));

        let mut remaining = if is_buy {
            U256::from_u128(amount_in_raw)
                .mul_div(fee_den, fee_den.saturating_add(fee_u))
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 buy budget overflow"))?
        } else {
            U256::from_u128(amount_in_raw)
                .checked_div(base_mult)
                .unwrap_or(U256::ZERO)
        };
        let levels = if is_buy {
            &self.compiled.asks
        } else {
            &self.compiled.bids
        };

        let mut quote_total = U256::ZERO;
        let mut base_total = U256::ZERO;
        let mut active_numerator = [0u64; 8];
        let mut active_ceil = U256::ZERO;
        let mut visits = 0u32;
        let mut last_price = 0u32;

        for lvl in levels {
            if remaining.is_zero() {
                break;
            }
            let vis_u128 = if lvl.passive {
                lvl.size
            } else {
                self.visible_size_for(lvl.price, lvl.size, lvl.min_size_after_block, eval_block)
            };
            if vis_u128 == 0 {
                continue;
            }
            visits = visits.saturating_add(1);
            let size = U256::from_u128(vis_u128);
            let price_u = U256::from_u64(u64::from(lvl.price));
            let unit_numerator = price_u
                .checked_mul(quote_scale)
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 unit_numerator overflow"))?;

            let fill = if is_buy {
                let raw_fill = if lvl.passive {
                    let step1 = remaining
                        .mul_div(price_prec, quote_scale)
                        .unwrap_or(U256::ZERO);
                    step1.mul_div(size_prec, price_u).unwrap_or(U256::ZERO)
                } else {
                    // floor(((active_ceil + remaining) * denominator - active_numerator) / unit_numerator)
                    let sum = active_ceil
                        .checked_add(remaining)
                        .ok_or_else(|| anyhow::anyhow!("Kuru V2 active sum overflow"))?;
                    let prod = mul_wide(sum, denominator);
                    let Some(diff) = sub_u512(prod, active_numerator) else {
                        break;
                    };
                    div_rem_u512_by_u256(diff, unit_numerator)
                        .map(|(q, _)| q)
                        .unwrap_or(U256::MAX)
                };
                raw_fill.min(size)
            } else {
                size.min(remaining)
            };

            if fill.is_zero() {
                continue;
            }
            if !lvl.passive
                && self.fee_state.account_id != 0
                && lvl.user_id == self.fee_state.account_id
            {
                bail!("Kuru V2 self-trade against account {}", lvl.user_id);
            }

            let fill_u128 = fill.to_u128_saturating();
            if is_buy {
                // Dust check: discard proposed chunk whose two-floor quote value is zero.
                if self.quote_floor(lvl.price, fill_u128).is_zero() {
                    if fill < size {
                        break;
                    }
                    continue;
                }
                let quote_cost = if lvl.passive {
                    self.quote_ceil_two_stage(lvl.price, fill_u128)
                        .ok_or_else(|| anyhow::anyhow!("Kuru V2 passive ask ceil overflow"))?
                } else {
                    let term = mul_wide(unit_numerator, fill);
                    let num = add_u512(active_numerator, term)
                        .ok_or_else(|| anyhow::anyhow!("Kuru V2 active numerator overflow"))?;
                    let ceil_q = div_ceil_u512_by_u256(num, denominator)
                        .ok_or_else(|| anyhow::anyhow!("Kuru V2 active ceil overflow"))?;
                    let delta = ceil_q.saturating_sub(active_ceil);
                    active_numerator = num;
                    active_ceil = ceil_q;
                    delta
                };
                remaining = remaining.saturating_sub(quote_cost);
                quote_total = quote_total
                    .checked_add(quote_cost)
                    .ok_or_else(|| anyhow::anyhow!("Kuru V2 quote_total overflow"))?;
            } else {
                let quote_out = self.quote_floor(lvl.price, fill_u128);
                if quote_out.is_zero() {
                    continue;
                }
                remaining = remaining.saturating_sub(fill);
                quote_total = quote_total
                    .checked_add(quote_out)
                    .ok_or_else(|| anyhow::anyhow!("Kuru V2 quote_total overflow"))?;
            }
            base_total = base_total
                .checked_add(fill)
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 base_total overflow"))?;
            last_price = lvl.price;
        }

        let fee = quote_total
            .mul_div_ceil(fee_u, fee_den)
            .ok_or_else(|| anyhow::anyhow!("Kuru V2 fee overflow"))?;
        let (used, output) = if is_buy {
            let used_u = quote_total
                .checked_add(fee)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 buy used exceeds uint128"))?;
            let out_u = base_total
                .checked_mul(base_mult)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 buy output exceeds uint128"))?;
            (used_u, out_u)
        } else {
            let used_u = base_total
                .checked_mul(base_mult)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 sell used exceeds uint128"))?;
            if fee > quote_total {
                bail!("Kuru V2 sell fee exceeded quote output");
            }
            let out_u = quote_total
                .saturating_sub(fee)
                .to_u128_checked()
                .ok_or_else(|| anyhow::anyhow!("Kuru V2 sell output exceeds uint128"))?;
            (used_u, out_u)
        };
        if used > amount_in_raw {
            bail!("Kuru V2 used ({used}) exceeded input ({amount_in_raw})");
        }
        Ok((used, output, visits, last_price))
    }

    /// Computes total fillable `(max_in_raw, max_out_raw)` stopping before any self-trade order.
    fn compute_capacity_raw(&self, is_buy: bool, eval_block: u64, fee_pps: u32) -> (u128, u128) {
        let levels = if is_buy {
            &self.compiled.asks
        } else {
            &self.compiled.bids
        };
        let quote_scale = self.quote_scale_u256();
        let size_prec = U256::from_u128(self.params.size_precision);
        let price_prec = U256::from_u64(u64::from(self.params.price_precision));
        let base_mult = U256::from_u128(self.params.base_size_multiplier);
        let Some(denominator) = size_prec.checked_mul(price_prec) else {
            return (0, 0);
        };
        let fee_den = U256::from_u64(KURU_FEE_DENOM);
        let fee_u = U256::from_u64(u64::from(fee_pps));

        let mut quote_total = U256::ZERO;
        let mut base_total = U256::ZERO;
        let mut active_numerator = [0u64; 8];
        let mut active_ceil = U256::ZERO;

        for lvl in levels {
            let vis = if lvl.passive {
                lvl.size
            } else {
                self.visible_size_for(lvl.price, lvl.size, lvl.min_size_after_block, eval_block)
            };
            if vis == 0 {
                continue;
            }
            if !lvl.passive
                && self.fee_state.account_id != 0
                && lvl.user_id == self.fee_state.account_id
            {
                break;
            }
            let size = U256::from_u128(vis);
            if is_buy {
                if self.quote_floor(lvl.price, vis).is_zero() {
                    continue;
                }
                let q_cost = if lvl.passive {
                    match self.quote_ceil_two_stage(lvl.price, vis) {
                        Some(v) => v,
                        None => break,
                    }
                } else {
                    let Some(unit_num) =
                        U256::from_u64(u64::from(lvl.price)).checked_mul(quote_scale)
                    else {
                        break;
                    };
                    let term = mul_wide(unit_num, size);
                    let Some(num) = add_u512(active_numerator, term) else {
                        break;
                    };
                    let Some(ceil_q) = div_ceil_u512_by_u256(num, denominator) else {
                        break;
                    };
                    let delta = ceil_q.saturating_sub(active_ceil);
                    active_numerator = num;
                    active_ceil = ceil_q;
                    delta
                };
                quote_total = quote_total.saturating_add(q_cost);
                base_total = base_total.saturating_add(size);
            } else {
                let q_out = self.quote_floor(lvl.price, vis);
                if q_out.is_zero() {
                    continue;
                }
                quote_total = quote_total.saturating_add(q_out);
                base_total = base_total.saturating_add(size);
            }
        }
        let fee = quote_total
            .mul_div_ceil(fee_u, fee_den)
            .unwrap_or(U256::ZERO);
        if is_buy {
            let max_in = quote_total.saturating_add(fee).to_u128_saturating();
            let max_out = base_total
                .checked_mul(base_mult)
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            (max_in, max_out)
        } else {
            let max_in = base_total
                .checked_mul(base_mult)
                .map(U256::to_u128_saturating)
                .unwrap_or(u128::MAX);
            let max_out = quote_total.saturating_sub(fee).to_u128_saturating();
            (max_in, max_out)
        }
    }

    fn apply_account_core_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if topic0 == *TOPIC_KURU_UPGRADED {
            return VenueDeltaOutcome::NeedsRpcRefresh("Kuru AccountCore upgraded");
        }
        if topic0 == *TOPIC_KURU_DEFAULT_FEES || topic0 == *TOPIC_KURU_ACCOUNT_FEE_TIER {
            let is_acct = topic0 == *TOPIC_KURU_ACCOUNT_FEE_TIER;
            let req_topics = if is_acct { 3 } else { 2 };
            if log.topics.len() != req_topics || log.data.len() != 96 {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru fee tier log");
            }
            if is_acct {
                let id = read_abi_u256(&log.topics[1], 0)
                    .and_then(U256::to_u128_checked)
                    .unwrap_or(0) as u64;
                if id == 0 || id != self.fee_state.account_id {
                    return VenueDeltaOutcome::Ignored;
                }
            }
            let (Some(maker), Some(taker), Some(active)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_bool(&log.data, 64),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru fee values");
            };
            if taker > u128::from(KURU_MAX_FEE_PPS) || maker > taker {
                return VenueDeltaOutcome::NeedsRpcRefresh("out-of-range Kuru fee tier");
            }
            if is_acct {
                self.fee_state.account_taker_pps = taker as u32;
                self.fee_state.account_active = active;
            } else {
                self.fee_state.default_taker_pps = taker as u32;
                self.fee_state.default_active = active;
            }
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }
        if topic0 == *TOPIC_KURU_BUILDER_REFERRAL {
            if log.topics.len() != 4 || log.data.len() != 128 {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru referral log");
            }
            let id = read_abi_u256(&log.topics[1], 0)
                .and_then(U256::to_u128_checked)
                .unwrap_or(0) as u64;
            if id == 0 || id != self.fee_state.account_id {
                return VenueDeltaOutcome::Ignored;
            }
            let (Some(maker), Some(taker), Some(expiry), Some(active)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
                read_abi_bool(&log.data, 96),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru referral fields");
            };
            if taker > u128::from(KURU_MAX_FEE_PPS) || maker > taker {
                return VenueDeltaOutcome::NeedsRpcRefresh("out-of-range Kuru referral fee");
            }
            self.fee_state.referral_taker_pps = taker as u32;
            self.fee_state.referral_expiry = expiry as u64;
            self.fee_state.referral_active = active;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }
        if topic0 == *TOPIC_KURU_PROTOCOL_STATE {
            let Some(paused) = read_abi_bool(&log.data, 32) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru protocol state log");
            };
            self.fee_state.paused = paused;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }
        if topic0 == *TOPIC_KURU_WITHDRAWALS_FROZEN {
            let Some(frozen) = read_abi_bool(&log.data, 0) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru freeze log");
            };
            self.fee_state.withdrawals_frozen = frozen;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }
        if topic0 == *TOPIC_KURU_TOKEN_WITHDRAWALS_FROZEN
            || topic0 == *TOPIC_KURU_SPOT_TOKEN_CONFIGURED
        {
            let Some(token) = log.topics.get(1).and_then(|t| read_abi_address(t, 0)) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru token topic");
            };
            if token != self.base.address && token != self.quote.address {
                return VenueDeltaOutcome::Ignored;
            }
            let is_cfg = topic0 == *TOPIC_KURU_SPOT_TOKEN_CONFIGURED;
            let Some(flag) = read_abi_bool(&log.data, if is_cfg { 32 } else { 0 }) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru token flag");
            };
            if is_cfg {
                if token == self.base.address {
                    self.fee_state.base_disabled = !flag;
                } else {
                    self.fee_state.quote_disabled = !flag;
                }
            } else if token == self.base.address {
                self.fee_state.base_frozen = flag;
            } else {
                self.fee_state.quote_frozen = flag;
            }
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }
        VenueDeltaOutcome::Ignored
    }
}

impl VenuePool for KuruV2Pool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.market_state == 0 && self.fee_state.is_tradable()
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
            account_core: self.account_core,
            params: self.params,
            fee_state: KuruFeeState::default(),
            market_state: 0,
            last_trade_id: 0,
            next_sequence: 0,
            current_timestamp: 0,
            orders: BTreeMap::new(),
            order_ids: BTreeMap::new(),
            bands: BTreeMap::new(),
            compiled: Arc::new(CompiledKuruBook::default()),
            l2_depth_limit: self.l2_depth_limit,
            cliff_ratio: self.cliff_ratio,
            base_gas: self.base_gas,
            gas_per_visit: self.gas_per_visit,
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
        if !self.ready {
            bail!("KuruV2Pool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let is_buy = self.resolve_dir(req.token_in, req.token_out)?;
        let eval_block = req.context.block_number.max(self.last_block);
        let eval_ts = req.context.timestamp.max(self.current_timestamp);
        let fee_pps = self
            .fee_state
            .effective_taker_fee_pps(self.params.taker_fee_cap_pps, eval_ts);
        let (used, output, visits, last_price) =
            self.match_exact(is_buy, req.amount_in_raw, eval_block, fee_pps)?;
        if used == 0 || output == 0 {
            bail!("KuruV2Pool '{}' produced zero fill", self.meta.label);
        }
        let (in_dec, out_dec) = if is_buy {
            (self.quote.decimals, self.base.decimals)
        } else {
            (self.base.decimals, self.quote.decimals)
        };
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let x_h = (used as f64) / in_scale;
        let y_h = (output as f64) / out_scale;
        let fee_frac = (fee_pps as f64) / (KURU_FEE_DENOM as f64);
        let price_human = (last_price as f64) / f64::from(self.params.price_precision);
        let marginal_rate = if price_human > 0.0 {
            if is_buy {
                (1.0 / price_human) / (1.0 + fee_frac)
            } else {
                price_human * (1.0 - fee_frac)
            }
        } else {
            0.0
        };

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: used,
            amount_out_raw: output,
            effective_rate: if x_h > 0.0 { y_h / x_h } else { 0.0 },
            marginal_rate,
            fee_bps: fee_frac * 10_000.0,
            gas_estimate: self
                .base_gas
                .saturating_add(u64::from(visits).saturating_mul(self.gas_per_visit)),
            steps_crossed: visits,
            partial_fill: used < req.amount_in_raw,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        let cap = self.capacity(token_in, token_out, ctx)?;
        let is_buy = self.resolve_dir(token_in, token_out)?;
        let (in_dec, out_dec, quantum) = if is_buy {
            (self.quote.decimals, self.base.decimals, 1u128)
        } else {
            (
                self.base.decimals,
                self.quote.decimals,
                self.params.base_size_multiplier,
            )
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
            self.gas_per_visit,
            self.cliff_ratio,
        ))
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let is_buy = self.resolve_dir(token_in, token_out)?;
        if !self.is_ready() {
            return Ok(PoolCapacity {
                max_input_raw: 0,
                max_input_human: 0.0,
                max_output_raw: 0,
                max_output_human: 0.0,
                virtual_reserve_in: 0.0,
                virtual_reserve_out: 0.0,
                spot_rate: 0.0,
            });
        }
        let eval_block = ctx.block_number.max(self.last_block);
        let eval_ts = ctx.timestamp.max(self.current_timestamp);
        let fee_pps = self
            .fee_state
            .effective_taker_fee_pps(self.params.taker_fee_cap_pps, eval_ts);
        // Walk levels stopping before any self-trade order so resting own orders on deeper ticks
        // do not zero out fillable liquidity ahead of them.
        let (max_in_raw, max_out_raw) = self.compute_capacity_raw(is_buy, eval_block, fee_pps);
        let (in_dec, out_dec) = if is_buy {
            (self.quote.decimals, self.base.decimals)
        } else {
            (self.base.decimals, self.quote.decimals)
        };
        let in_scale = pow10_f64(in_dec);
        let out_scale = pow10_f64(out_dec);
        let fee_frac = (fee_pps as f64) / (KURU_FEE_DENOM as f64);
        let levels = if is_buy {
            &self.compiled.asks
        } else {
            &self.compiled.bids
        };
        let spot_rate = levels
            .iter()
            .find(|l| {
                if l.passive {
                    l.size > 0
                } else {
                    self.visible_size_for(l.price, l.size, l.min_size_after_block, eval_block) > 0
                }
            })
            .map(|l| {
                let p = (l.price as f64) / f64::from(self.params.price_precision);
                if is_buy {
                    (1.0 / p) / (1.0 + fee_frac)
                } else {
                    p * (1.0 - fee_frac)
                }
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

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        if block.timestamp > 0 {
            self.current_timestamp = block.timestamp;
        }
        if Some(log.address) == self.account_core {
            return self.apply_account_core_log(log, block);
        }
        if log.address != self.meta.key.primary_address() {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };

        if topic0 == *TOPIC_KURU_MARKET_STATE_UPDATED {
            if log.data.len() != 64 {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru MarketStateUpdated");
            }
            let (Some(prev), Some(next)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru MarketStateUpdated words");
            };
            if prev as u8 != self.market_state {
                return VenueDeltaOutcome::NeedsRpcRefresh("Kuru MarketStateUpdated history gap");
            }
            self.market_state = next as u8;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::RiskUpdate),
            };
        }

        if topic0 == *TOPIC_KURU_PASSIVE_BAND_UPDATED {
            if log.topics.len() != 2 || log.data.len() != 96 {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru PassiveBandUpdated");
            }
            let low_price = read_abi_u256(&log.topics[1], 0)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u32::try_from(v).ok())
                .unwrap_or(0);
            let (Some(base_at_high), Some(quote_at_low), Some(total_shares)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru PassiveBandUpdated data");
            };
            let spread = u64::from(self.params.tick_size) * u64::from(self.params.passive_spread_ticks);
            if low_price == 0
                || !low_price.is_multiple_of(self.params.tick_size)
                || u64::from(low_price) + spread > u64::from(u32::MAX)
            {
                return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru passive band low_price");
            }
            if base_at_high == 0 && quote_at_low == 0 && total_shares == 0 {
                self.bands.remove(&low_price);
            } else {
                self.bands.insert(
                    low_price,
                    KuruPassiveBand {
                        low_price,
                        base_at_high,
                        quote_at_low,
                        total_shares,
                    },
                );
            }
            self.last_block = block.block_number;
            self.rebuild_compiled();
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::OrderBookUpdate),
            };
        }

        if topic0 == *TOPIC_KURU_BOOK_UPDATES_PACKED {
            let Some(packed) = decode_packed_bytes(&log.data, 2, 39) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru BookUpdatesPacked");
            };
            for rec in packed.as_chunks::<39>().0 {
                let user_id = read_u40_be(&rec[0..5]);
                let slot = rec[5];
                let flags = rec[6];
                let is_buy = (flags & 1) != 0;
                let live = (flags & 0x80) != 0;
                let outcome = (flags >> 1) & 0x1f;
                if (flags & 0x40) != 0 || outcome > 10 {
                    return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru book record flags");
                }
                if !live && user_id == 0 {
                    continue; // operation sentinel
                }
                let price = u32::from_be_bytes(rec[7..11].try_into().unwrap());
                let size = read_u96_be(&rec[11..23]);
                let order_id = u64::from_be_bytes(rec[23..31].try_into().unwrap());
                let min_size_after_block = u32::from_be_bytes(rec[32..36].try_into().unwrap());
                let maker_fee_pps = read_u24_be(&rec[36..39]);
                if user_id == 0
                    || price == 0
                    || !price.is_multiple_of(self.params.tick_size)
                    || order_id == 0
                    || (live && size == 0)
                {
                    return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru book order fields");
                }
                let key = (user_id << 8) | u64::from(slot);
                if live {
                    if self.orders.contains_key(&key) || self.order_ids.contains_key(&order_id) {
                        return VenueDeltaOutcome::NeedsRpcRefresh("Kuru live order collision");
                    }
                    self.next_sequence = self.next_sequence.saturating_add(1);
                    let ord = KuruOrder {
                        user_id,
                        slot,
                        order_id,
                        price,
                        size,
                        is_buy,
                        min_size_after_block,
                        maker_fee_pps,
                        sequence: self.next_sequence,
                    };
                    self.orders.insert(key, ord);
                    self.order_ids.insert(order_id, key);
                } else {
                    let Some(old) = self.orders.get(&key).copied() else {
                        return VenueDeltaOutcome::NeedsRpcRefresh("Kuru delete missing order");
                    };
                    if old.order_id != order_id
                        || old.price != price
                        || old.is_buy != is_buy
                        || old.size != size
                    {
                        return VenueDeltaOutcome::NeedsRpcRefresh("Kuru delete order mismatch");
                    }
                    self.orders.remove(&key);
                    self.order_ids.remove(&order_id);
                }
            }
            self.last_block = block.block_number;
            self.rebuild_compiled();
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::OrderBookUpdate),
            };
        }

        if topic0 == *TOPIC_KURU_TRADES_PACKED {
            let Some(packed) = decode_packed_bytes(&log.data, 5, 64) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Kuru TradesPacked");
            };
            for rec in packed.as_chunks::<64>().0 {
                let user_id = read_u40_be(&rec[0..5]);
                let slot = rec[5];
                let flags = rec[6];
                let is_buy = (flags & 1) != 0;
                let passive = (flags & 2) != 0;
                let price = u32::from_be_bytes(rec[7..11].try_into().unwrap());
                let fill_size = read_u96_be(&rec[11..23]);
                let order_id = u64::from_be_bytes(rec[23..31].try_into().unwrap());
                let updated_size = read_u96_be(&rec[32..44]);
                let maker_fee_pps = read_u24_be(&rec[44..47]);
                let trade_id = u64::from_be_bytes(rec[56..64].try_into().unwrap());
                if trade_id <= self.last_trade_id || price == 0 || order_id == 0 || fill_size == 0 {
                    return VenueDeltaOutcome::NeedsRpcRefresh("invalid Kuru TradesPacked record");
                }
                if passive {
                    let want_price = if is_buy {
                        order_id
                    } else {
                        order_id.saturating_add(
                            u64::from(self.params.passive_spread_ticks)
                                * u64::from(self.params.tick_size),
                        )
                    };
                    if u64::from(price) != want_price {
                        return VenueDeltaOutcome::NeedsRpcRefresh(
                            "Kuru passive trade price mismatch",
                        );
                    }
                    self.last_trade_id = trade_id;
                    continue;
                }
                let key = (user_id << 8) | u64::from(slot);
                let Some(mut old) = self.orders.get(&key).copied() else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("Kuru trade references missing order");
                };
                if old.order_id != order_id
                    || old.price != price
                    || old.is_buy != is_buy
                    || old.maker_fee_pps != maker_fee_pps
                {
                    return VenueDeltaOutcome::NeedsRpcRefresh("Kuru trade order identity mismatch");
                }
                let visible =
                    self.visible_size_for(old.price, old.size, old.min_size_after_block, block.block_number);
                if fill_size > visible {
                    return VenueDeltaOutcome::NeedsRpcRefresh("Kuru trade fill exceeds visible");
                }
                if updated_size == 0 {
                    self.orders.remove(&key);
                    self.order_ids.remove(&order_id);
                } else {
                    if updated_size != visible - fill_size {
                        return VenueDeltaOutcome::NeedsRpcRefresh("Kuru trade residual mismatch");
                    }
                    old.size = updated_size;
                    self.orders.insert(key, old);
                }
                self.last_trade_id = trade_id;
            }
            self.last_block = block.block_number;
            self.rebuild_compiled();
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }

        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let market = self.meta.key.primary_address();
        let mut l2_cd = Vec::with_capacity(36);
        l2_cd.extend_from_slice(&*SEL_KURU_GET_L2_BOOK);
        l2_cd.extend_from_slice(&U256::from_u64(u64::from(self.l2_depth_limit)).to_be_bytes());
        vec![
            RpcCallSpec {
                tag: RPC_TAG_KURU_MARKET_PARAMS,
                to: market,
                calldata: SEL_KURU_GET_MARKET_PARAMS.to_vec(),
            },
            RpcCallSpec {
                tag: RPC_TAG_KURU_MARKET_STATE,
                to: market,
                calldata: SEL_KURU_MARKET_STATE.to_vec(),
            },
            RpcCallSpec {
                tag: RPC_TAG_KURU_L2_BOOK,
                to: market,
                calldata: l2_cd,
            },
        ]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let mut changed = false;
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_KURU_MARKET_PARAMS)
        {
            if data.len() < 7 * 32 {
                bail!("invalid Kuru getMarketParams() length");
            }
            let next = KuruMarketParams {
                price_precision: read_abi_u256(data, 0)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru pricePrecision"))?,
                size_precision: read_abi_u256(data, 32)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru sizePrecision"))?,
                base_size_multiplier: self.params.base_size_multiplier,
                tick_size: read_abi_u256(data, 2 * 32)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru tickSize"))?,
                passive_spread_ticks: self.params.passive_spread_ticks,
                min_quote_notional: read_abi_u256(data, 3 * 32)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru minQuoteNotional"))?,
                max_quote_notional: read_abi_u256(data, 4 * 32)
                    .and_then(U256::to_u128_checked)
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru maxQuoteNotional"))?,
                taker_fee_cap_pps: read_abi_u256(data, 5 * 32)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru takerFeePps"))?,
                maker_fee_cap_pps: read_abi_u256(data, 6 * 32)
                    .and_then(U256::to_u128_checked)
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(|| anyhow::anyhow!("invalid Kuru makerFeePps"))?,
            };
            next.validate(self.quote.decimals)?;
            if next != self.params {
                self.params = next;
                changed = true;
            }
        }
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_KURU_MARKET_STATE)
        {
            let st = read_abi_u256(data, 0)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u8::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid Kuru marketState()"))?;
            if st != self.market_state {
                self.market_state = st;
                changed = true;
            }
        }
        if block.timestamp > self.current_timestamp {
            self.current_timestamp = block.timestamp;
        }
        if let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_KURU_L2_BOOK)
        {
            // Aggregate L2 depth verifies an existing full FIFO + passive snapshot and never seeds
            // synthetic order identities (which would lose maker self-trade protection, FIFO order,
            // RAB deadlines, and passive band separation).
            if !self.ready {
                bail!(
                    "Kuru V2 getL2Book verifies an initialized snapshot and cannot seed order identities"
                );
            }
            let (bids_l2, asks_l2) = decode_kuru_l2_book(data)?;
            let limit = self.l2_depth_limit as usize;
            let mut local_bids_all: BTreeMap<u32, u128> = BTreeMap::new();
            for e in &self.compiled.bids {
                if e.size > 0 {
                    let s = local_bids_all.entry(e.price).or_insert(0);
                    *s = s.saturating_add(e.size);
                }
            }
            let local_bids: BTreeMap<u32, u128> =
                local_bids_all.into_iter().rev().take(limit).collect();

            let mut local_asks_all: BTreeMap<u32, u128> = BTreeMap::new();
            for e in &self.compiled.asks {
                if e.size > 0 {
                    let s = local_asks_all.entry(e.price).or_insert(0);
                    *s = s.saturating_add(e.size);
                }
            }
            let local_asks: BTreeMap<u32, u128> =
                local_asks_all.into_iter().take(limit).collect();

            let mut remote_bids: BTreeMap<u32, u128> = BTreeMap::new();
            for (p, sz) in bids_l2 {
                if remote_bids.insert(p, sz).is_some() {
                    self.ready = false;
                    bail!("duplicate Kuru V2 L2 bid price {p}");
                }
            }
            let mut remote_asks: BTreeMap<u32, u128> = BTreeMap::new();
            for (p, sz) in asks_l2 {
                if remote_asks.insert(p, sz).is_some() {
                    self.ready = false;
                    bail!("duplicate Kuru V2 L2 ask price {p}");
                }
            }
            if local_bids != remote_bids || local_asks != remote_asks {
                self.ready = false;
                bail!(
                    "Kuru V2 L2 depth disagrees with local FIFO/passive snapshot; full snapshot resync required"
                );
            }
        }
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, _responses: &[(u32, Vec<u8>)]) -> bool {
        // Aggregate L2 + market params cannot reconstruct missing FIFO order identities or passive
        // bands after a block gap; restore via `set_snapshot` / `VenueStore::update_pool_snapshot`.
        false
    }
}

fn decode_packed_bytes(data: &[u8], head_words: usize, record_width: usize) -> Option<&[u8]> {
    let head = head_words.checked_mul(32)?;
    if data.len() < head + 32 {
        return None;
    }
    let off = read_abi_u256(data, head - 32)?.to_u128_checked()? as usize;
    if off != head {
        return None;
    }
    let len = read_abi_u256(data, head)?.to_u128_checked()? as usize;
    if len == 0 || !len.is_multiple_of(record_width) {
        return None;
    }
    let start = head + 32;
    let end = start.checked_add(len)?;
    if end > data.len() {
        return None;
    }
    Some(&data[start..end])
}

type KuruL2Side = Vec<(u32, u128)>;

fn decode_kuru_l2_book(data: &[u8]) -> Result<(KuruL2Side, KuruL2Side)> {
    if data.len() < 128 {
        bail!("truncated Kuru getL2Book() payload");
    }
    let mut slices: [&[u8]; 4] = [&[]; 4];
    for (i, slot) in slices.iter_mut().enumerate() {
        let off = read_abi_u256(data, i * 32)
            .and_then(U256::to_u128_checked)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| anyhow::anyhow!("invalid Kuru L2 offset[{i}]"))?;
        let n = read_abi_u256(data, off)
            .and_then(U256::to_u128_checked)
            .and_then(|v| usize::try_from(v).ok())
            .ok_or_else(|| anyhow::anyhow!("invalid Kuru L2 len[{i}]"))?;
        let start = off + 32;
        let end = start
            .checked_add(n.checked_mul(32).ok_or_else(|| anyhow::anyhow!("Kuru L2 len overflow"))?)
            .ok_or_else(|| anyhow::anyhow!("Kuru L2 slice overflow"))?;
        if end > data.len() {
            bail!("Kuru L2 array[{i}] out of bounds");
        }
        *slot = &data[start..end];
    }
    let parse_side = |prices: &[u8], sizes: &[u8]| -> Result<Vec<(u32, u128)>> {
        if prices.len() != sizes.len() {
            bail!("mismatched Kuru L2 price/size lengths");
        }
        let mut out = Vec::with_capacity(prices.len() / 32);
        for off in (0..prices.len()).step_by(32) {
            let p = read_abi_u256(prices, off)
                .and_then(U256::to_u128_checked)
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| anyhow::anyhow!("invalid Kuru L2 price"))?;
            let s = read_abi_u256(sizes, off)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid Kuru L2 size"))?;
            if p == 0 {
                if s != 0 {
                    bail!("nonzero Kuru L2 padding size");
                }
                break;
            }
            if s > MAX_UINT96 {
                bail!("Kuru L2 size overflow");
            }
            if s > 0 {
                out.push((p, s));
            }
        }
        Ok(out)
    };
    Ok((
        parse_side(slices[0], slices[1])?,
        parse_side(slices[2], slices[3])?,
    ))
}

#[inline]
fn read_u40_be(b: &[u8]) -> u64 {
    (u64::from(b[0]) << 32) | u64::from(u32::from_be_bytes(b[1..5].try_into().unwrap()))
}

#[inline]
fn read_u24_be(b: &[u8]) -> u32 {
    (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2])
}

#[inline]
fn read_u96_be(b: &[u8]) -> u128 {
    let mut buf = [0u8; 16];
    buf[4..16].copy_from_slice(b);
    u128::from_be_bytes(buf)
}
