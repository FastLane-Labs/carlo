//! Pure, zero-overhead execution value types and timing/fee primitives shared across `carlo-core`,
//! `carlo-bot`, and downstream strategies.

use crate::signer::base_fee_cap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Sender tier hint for EOA acquisition when separating high-balance / large-bid EOAs from
/// standard gas EOAs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SenderTier {
    /// Any synced, funded EOA via round-robin (default).
    #[default]
    Any,
    /// Prefer EOAs configured in `senders.high_balance_senders` (falling back to any EOA if none
    /// are available).
    HighBalance,
    /// Prefer standard (non-high-balance) EOAs (falling back to high-balance EOAs if none are
    /// available).
    Standard,
    /// Acquire one specific updater EOA address (never falls back to another EOA).
    Specific([u8; 20]),
}

/// Classification of a transaction dispatched through Carlo's parallel `TxBroadcaster`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxKind {
    MakerPrices,
    MakerRisk,
    MakerWrappers,
    XStockMultiplierSync,
    TakerSwap,
    Custom,
}

/// How a transaction should be routed onchain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxRouteIntent {
    /// Direct EIP-1559 transaction to `to` (all-pay PGA).
    DirectPga,
    /// Wrap inner calldata into `FastLaneAuction.flashExecutionBid(...)`.
    /// When `bid_funded_by_contract == true`, `msg.value` is `0` and the target contract funds the
    /// bid via `fastLaneCall` return/transfer instead of debiting the EOA.
    FastLaneBid {
        fastlane_auction: [u8; 20],
        bid_wei: u128,
        target_block: u64,
        bid_funded_by_contract: bool,
        /// Forwarded as `executeOnLoss` to `FastLaneAuction.flashExecutionBid` (default: `true`).
        execute_on_loss: bool,
        /// Forwarded as `payBidOnFail` to `FastLaneAuction.flashExecutionBid` (default: `false`).
        pay_bid_on_fail: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuctionOptions {
    pub execute_on_loss: bool,
    pub pay_bid_on_fail: bool,
    pub maker_contract_funding: bool,
}
impl Default for AuctionOptions {
    fn default() -> Self {
        Self {
            execute_on_loss: true,
            pay_bid_on_fail: false,
            maker_contract_funding: false,
        }
    }
}
impl AuctionOptions {
    pub fn route(
        self,
        fastlane_auction: [u8; 20],
        bid_wei: u128,
        target_block: u64,
        bid_funded_by_contract: bool,
    ) -> TxRouteIntent {
        TxRouteIntent::FastLaneBid {
            fastlane_auction,
            bid_wei,
            target_block,
            bid_funded_by_contract,
            execute_on_loss: self.execute_on_loss,
            pay_bid_on_fail: self.pay_bid_on_fail,
        }
    }
}
impl TxRouteIntent {
    /// Constructs a standard `FastLaneBid` route (`execute_on_loss = true`, `pay_bid_on_fail = false`).
    #[inline]
    pub const fn fastlane_bid(
        fastlane_auction: [u8; 20],
        bid_wei: u128,
        target_block: u64,
        bid_funded_by_contract: bool,
    ) -> Self {
        Self::FastLaneBid {
            fastlane_auction,
            bid_wei,
            target_block,
            bid_funded_by_contract,
            execute_on_loss: true,
            pay_bid_on_fail: false,
        }
    }
}

/// Structured reason reported to `Strategy::on_action_rejected` whenever Core drops an emitted
/// trading/transaction `Action` prior to broadcast.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionRejectReason {
    ChainNotReady,
    ShadowModeBlocked,
    PoolPaused,
    ExpiredValidUntilBlock,
    NoTakerContract,
    BundledPricesRequired,
    InvalidAction,
    SenderUnavailable,
    TipCapExceeded,
    InsufficientFunds,
    SequenceExhausted,
    EncodingFailed,
    /// Graceful Maker shutdown has begun; no new trading or publication transactions may be issued.
    ShuttingDown,
}

/// Priced Maker update route + EIP-1559 fee parameters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MakerExecutionPrice {
    pub use_fastlane: bool,
    pub fastlane_bid_wei: u128,
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
}

/// Classification of background maintenance transactions priced by `ExecutionPricer`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaintenanceTxKind {
    RiskParams,
    WrapperParams,
    XStockMultiplierSync,
}

/// EIP-1559 fee quote for a single transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxFeeQuote {
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
}

/// Lightweight per-EOA status snapshot reported to telemetry sinks.
#[derive(Clone, Debug)]
pub struct SenderStatusMetric {
    pub address: [u8; 20],
    pub balance_wei: u128,
    pub in_use: bool,
    pub needs_resync: bool,
    pub nonce: u64,
}

/// Computes baseline priority fee from `base_fee_wei * (pct_of_base / 100)` floored at `min_gwei`.
#[inline]
pub fn compute_priority_fee(base_fee_wei: u128, pct_of_base: f64, min_gwei: f64) -> u128 {
    let pct_wei = if pct_of_base.is_finite() && pct_of_base > 0.0 {
        ((base_fee_wei as f64) * (pct_of_base / 100.0)).round() as u128
    } else {
        0
    };
    let floor_wei = if min_gwei.is_finite() && min_gwei > 0.0 {
        (min_gwei * 1e9).round() as u128
    } else {
        0
    };
    pct_wei.max(floor_wei)
}

/// Computes an EIP-1559 `maxFeePerGas` given `base_fee_wei`, headroom block count, and `tip_wei`.
#[inline]
pub fn compute_fee_cap(base_fee_wei: u128, headroom_blocks: u64, tip_wei: u128) -> u128 {
    let base_cap = base_fee_cap(base_fee_wei, headroom_blocks);
    base_cap.saturating_add(tip_wei).max(tip_wei)
}

/// Waits until `deadline` using coarse OS sleeps followed by a tight `spin_window` busy-spin,
/// aborting immediately (`false`) if `epoch_fence` diverges from `expected_epoch`, `shutdown` is
/// set, or the optional per-dispatch `cancel` flag is set.
#[inline]
pub fn wait_until_send_at_cancellable(
    deadline: Instant,
    epoch_fence: &AtomicU64,
    expected_epoch: u64,
    cancel: Option<&AtomicBool>,
    shutdown: Option<&AtomicBool>,
    spin_window: Duration,
) -> bool {
    const COARSE_SLICE: Duration = Duration::from_millis(2);
    let aborted = || {
        epoch_fence.load(Ordering::Acquire) != expected_epoch
            || shutdown.is_some_and(|s| s.load(Ordering::Acquire))
            || cancel.is_some_and(|c| c.load(Ordering::Acquire))
    };
    loop {
        if aborted() {
            return false;
        }
        let now = Instant::now();
        if now >= deadline {
            return true;
        }
        let remaining = deadline.saturating_duration_since(now);
        if remaining > spin_window {
            let sleep_for = remaining.saturating_sub(spin_window).min(COARSE_SLICE);
            std::thread::sleep(sleep_for);
        } else {
            break;
        }
    }
    while Instant::now() < deadline {
        if aborted() {
            return false;
        }
        std::hint::spin_loop();
    }
    !aborted()
}

/// Waits until `deadline` using coarse OS sleeps followed by a tight `spin_window` busy-spin,
/// aborting immediately (`false`) if `epoch_fence` diverges from `expected_epoch`.
#[inline]
pub fn wait_until_send_at_blocking(
    deadline: Instant,
    epoch_fence: &AtomicU64,
    expected_epoch: u64,
    spin_window: Duration,
) -> bool {
    wait_until_send_at_cancellable(deadline, epoch_fence, expected_epoch, None, None, spin_window)
}

/// Tight CPU spin until `deadline`, aborting immediately (`false`) if `epoch_fence` changes.
#[inline]
pub fn spin_until_send_at(
    deadline: Instant,
    epoch_fence: &AtomicU64,
    expected_epoch: u64,
) -> bool {
    while Instant::now() < deadline {
        if epoch_fence.load(Ordering::Acquire) != expected_epoch {
            return false;
        }
        std::hint::spin_loop();
    }
    epoch_fence.load(Ordering::Acquire) == expected_epoch
}
