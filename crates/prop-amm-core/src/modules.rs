//! Pure, zero-overhead core contracts for pluggable `prop-amm-bot` modules.
//!
//! Each module trait is synchronous on latency-critical hot paths (`ExecutionPricingModule`,
//! `SendTimingModule`) so replacing the default logic in a downstream Rust crate incurs a single
//! direct trait call (~nanoseconds) with zero IPC overhead and no repository fork required.

use crate::cadence::{CadenceSnapshot, UpdateRoute};
use crate::chain_feed::{ChainBlockHead, ChainTxInclusion};
use crate::config::{CadenceConfig, GasConfig};
use crate::refill::mon_to_wei;
use crate::signer::{AccessListEntry, base_fee_cap};
use crate::taker::{TakerFireDecision, TakerFireInputs, evaluate_taker_fire};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

// -----------------------------------------------------------------------------
// 1. Execution Pricing Module (MEV bids, priority gas fees, taker fire gate)
// -----------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct MakerPricingContext<'a> {
    pub route: &'a UpdateRoute,
    pub base_fee_wei: u128,
    pub block_number: u64,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub gas_limit: u64,
    pub fastlane_available: Option<bool>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MakerExecutionPrice {
    pub use_fastlane: bool,
    pub fastlane_bid_wei: u128,
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaintenanceTxKind {
    RiskParams,
    WrapperParams,
    XStockMultiplierSync,
}

#[derive(Clone, Debug)]
pub struct MaintenancePricingContext {
    pub kind: MaintenanceTxKind,
    pub base_fee_wei: u128,
    pub block_number: u64,
    pub gas_limit: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TxFeeQuote {
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
}

#[derive(Clone, Debug)]
pub struct TakerPricingContext<'a> {
    pub pair_label: &'a str,
    pub block_number: u64,
    pub target_block: u64,
    pub inputs: TakerFireInputs,
}

/// Pluggable execution pricing strategy controlling MEV bids (FastLane), priority gas fees (PGA),
/// EIP-1559 fee caps, and taker surplus-hurdle economics.
///
/// The default implementation ([`DefaultExecutionPricingModule`]) preserves the repository's
/// simple baseline percentage-of-baseFee, fixed FastLane bid, and `required_surplus_gas_multiplier`
/// logic. Users can replace this with dynamic MEV/priority-fee models without forking.
pub trait ExecutionPricingModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice;

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote;

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision;
}

/// Default execution pricing module implementing the baseline config-driven rules.
#[derive(Clone, Debug)]
pub struct DefaultExecutionPricingModule {
    gas: GasConfig,
    fastlane_bid_mon: f64,
}

impl DefaultExecutionPricingModule {
    pub fn new(gas: GasConfig, fastlane_bid_mon: f64) -> Self {
        Self {
            gas,
            fastlane_bid_mon,
        }
    }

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

    fn fee_cap(&self, base_fee_wei: u128, tip_wei: u128) -> u128 {
        let base_cap = base_fee_cap(base_fee_wei, self.gas.base_fee_headroom_blocks);
        base_cap.saturating_add(tip_wei).max(tip_wei)
    }
}

impl ExecutionPricingModule for DefaultExecutionPricingModule {
    fn name(&self) -> &'static str {
        "default-basic-pricing"
    }

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
        match ctx.route {
            UpdateRoute::UrgentFastLane { .. } => {
                let bid_wei = mon_to_wei(self.fastlane_bid_mon);
                let tip = Self::compute_priority_fee(
                    ctx.base_fee_wei,
                    self.gas.priority_fee_pct_of_base_fee,
                    self.gas.min_priority_fee_gwei,
                );
                MakerExecutionPrice {
                    use_fastlane: true,
                    fastlane_bid_wei: bid_wei,
                    priority_fee_wei: tip,
                    max_fee_per_gas_wei: self.fee_cap(ctx.base_fee_wei, tip),
                    max_effective_tip_cap: None,
                }
            }
            UpdateRoute::UrgentPgaFallback { .. } => {
                let tip = Self::compute_priority_fee(
                    ctx.base_fee_wei,
                    self.gas.pga_priority_fee_pct_of_base_fee,
                    self.gas.min_pga_priority_fee_gwei,
                );
                MakerExecutionPrice {
                    use_fastlane: false,
                    fastlane_bid_wei: 0,
                    priority_fee_wei: tip,
                    max_fee_per_gas_wei: self.fee_cap(ctx.base_fee_wei, tip),
                    max_effective_tip_cap: None,
                }
            }
            UpdateRoute::RegularDirect { .. } | UpdateRoute::Skip => {
                let tip = Self::compute_priority_fee(
                    ctx.base_fee_wei,
                    self.gas.priority_fee_pct_of_base_fee,
                    self.gas.min_priority_fee_gwei,
                );
                MakerExecutionPrice {
                    use_fastlane: false,
                    fastlane_bid_wei: 0,
                    priority_fee_wei: tip,
                    max_fee_per_gas_wei: self.fee_cap(ctx.base_fee_wei, tip),
                    max_effective_tip_cap: None,
                }
            }
        }
    }

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
        let tip = Self::compute_priority_fee(
            ctx.base_fee_wei,
            self.gas.priority_fee_pct_of_base_fee,
            self.gas.min_priority_fee_gwei,
        );
        TxFeeQuote {
            priority_fee_wei: tip,
            max_fee_per_gas_wei: self.fee_cap(ctx.base_fee_wei, tip),
        }
    }

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
        evaluate_taker_fire(&ctx.inputs)
    }
}

// -----------------------------------------------------------------------------
// 2. Transaction Send-Timing Module (When to send Maker / Taker transactions)
// -----------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct MakerTimingContext<'a> {
    pub cadence: &'a CadenceSnapshot,
    pub is_shadow_local: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MakerSendDecision {
    pub route: UpdateRoute,
    pub target_block: u64,
    pub valid_until_block: u64,
    /// Optional precision wall-clock release time (`None` = broadcast immediately).
    /// When `Some`, `TxExecutionModule` pre-signs immediately and holds wire release until
    /// `send_at`, aborting cleanly if `reorg_fence` advances first.
    pub send_at: Option<Instant>,
}

#[derive(Clone, Debug)]
pub struct TakerTimingContext<'a> {
    pub pair_label: &'a str,
    pub head_block: u64,
    pub fastlane_available: bool,
    pub expected_surplus_usd: f64,
    pub net_surplus_usd: f64,
    pub in_cooldown: bool,
    pub is_backed_off: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TakerSendDecision {
    pub allow_send: bool,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub reason: &'static str,
    /// Optional precision wall-clock release time (`None` = broadcast immediately).
    pub send_at: Option<Instant>,
}

/// Pluggable send-timing scheduler deciding *when* Maker price pushes and Taker swaps should fire,
/// which block they target for inclusion (`target_block`), their `validUntilBlock` window,
/// optional precision `send_at` release times, wake deadlines, quiet windows, and optional
/// dynamic FastLane leader overrides.
///
/// The default implementation ([`DefaultSendTimingModule`]) uses only the repo's simple block/bps/spread
/// cadence thresholds (`3 blocks / 6 bps / 30% spread` + separate FastLane thresholds) with ZERO
/// validator-specific timing logic. Users running proprietary slot/leader-offset schedulers can swap
/// in their own implementation without forking.
pub trait SendTimingModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision;

    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision;

    /// Optional next exact deadline when `PublisherService` should wake and re-evaluate.
    fn next_wake_at(&self) -> Option<Instant> {
        None
    }

    /// When `true`, `PublisherService` defers non-critical background RPC ticks (sender polls,
    /// refills, shadow probes, depth refreshes) to eliminate jitter right before a send deadline.
    fn is_quiet_window(&self) -> bool {
        false
    }

    /// Optional dynamic FastLane override for `target_block`. Return `None` to fall back to
    /// `FastLaneLeaderClient`.
    fn is_fastlane_enabled(&self, _target_block: u64) -> Option<bool> {
        None
    }

    /// Zero-allocation hook invoked on every accepted block head.
    fn on_block_observed(&self, _head: &ChainBlockHead) {}

    /// Zero-allocation hook invoked when consensus rejects an optimistic block proposal.
    /// `proposal_id` carries the consensus `BlockID` when available (even before `BlockEnd`).
    fn on_proposal_rejected(
        &self,
        _block_number: u64,
        _block_hash: [u8; 32],
        _proposal_id: Option<[u8; 32]>,
    ) {
    }

    /// Zero-allocation hook invoked immediately after a transaction is broadcast.
    fn on_tx_submitted(
        &self,
        _kind: TxKind,
        _target_block: u64,
        _tx_hash: [u8; 32],
        _submitted_at: Instant,
    ) {
    }

    /// Zero-allocation hook invoked when a transaction inclusion/receipt is observed.
    fn on_tx_included(&self, _inc: &ChainTxInclusion) {}
}

#[derive(Clone, Debug)]
pub struct DefaultSendTimingModule {
    cadence: CadenceConfig,
}

impl DefaultSendTimingModule {
    pub fn new(cadence: CadenceConfig) -> Self {
        Self { cadence }
    }
}

impl SendTimingModule for DefaultSendTimingModule {
    fn name(&self) -> &'static str {
        "default-cadence-timing"
    }

    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
        let route = crate::cadence::evaluate_cadence(&self.cadence, ctx.cadence);
        let lookahead = self.cadence.fastlane.lookahead_blocks.max(1);
        let target_block = ctx.cadence.current_block.saturating_add(lookahead);
        let valid_until_block = ctx
            .cadence
            .current_block
            .saturating_add(u64::from(self.cadence.max_price_tx_age_blocks.max(1)));
        MakerSendDecision {
            route,
            target_block,
            valid_until_block,
            send_at: None,
        }
    }

    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
        let lookahead = self.cadence.fastlane.lookahead_blocks.max(1);
        let target_block = ctx.head_block.saturating_add(lookahead);
        let valid_until_block = ctx
            .head_block
            .saturating_add(u64::from(self.cadence.max_price_tx_age_blocks.max(1)));
        if ctx.is_backed_off {
            return TakerSendDecision {
                allow_send: false,
                target_block,
                valid_until_block,
                reason: "taker backed off",
                send_at: None,
            };
        }
        if ctx.in_cooldown {
            return TakerSendDecision {
                allow_send: false,
                target_block,
                valid_until_block,
                reason: "pair in cooldown",
                send_at: None,
            };
        }
        TakerSendDecision {
            allow_send: true,
            target_block,
            valid_until_block,
            reason: "ok",
            send_at: None,
        }
    }
}

// -----------------------------------------------------------------------------
// 3. Shared Transaction Execution & Metrics Payload Types
// -----------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxKind {
    MakerPrices,
    MakerRisk,
    MakerWrappers,
    XStockMultiplierSync,
    TakerSwap,
}

/// Transport/auction routing intent handed to `TxExecutionModule`.
/// Today Monad uses either FastLane `flashExecutionBid` or direct all-pay PGA; future private
/// relays / bundle endpoints can inspect or override this inside a custom `TxExecutionModule`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TxRouteIntent {
    FastLaneBid {
        auction_address: [u8; 20],
        bid_wei: u128,
        expiry_block: u64,
    },
    DirectPga,
}

/// Preferred updater EOA funding tier when acquiring a signer from [`crate::sender_pool::SenderPool`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SenderTier {
    /// Standard round-robin across all synced updater EOAs (default).
    #[default]
    Any,
    /// Prefer high-balance EOAs (e.g. taker PGA / EOA-funded FastLane bids), falling back to
    /// standard EOAs if all high-balance EOAs are busy or underfunded.
    HighBalance,
    /// Prefer standard-balance EOAs (e.g. Maker price/risk pushes), falling back to high-balance
    /// EOAs if all standard EOAs are busy or underfunded.
    Standard,
}

/// Tight CPU spin until `send_at`, checking `reorg_fence` on every spin iteration so an
/// invalidated proposal / reorg aborts wire release within nanoseconds.
///
/// Returns `true` if `send_at` was reached cleanly, or `false` if `reorg_fence` changed from
/// `expected_gen` (when `expected_gen != 0`).
#[inline]
pub fn spin_until_send_at(send_at: Instant, reorg_fence: &AtomicU64, expected_gen: u64) -> bool {
    loop {
        if expected_gen != 0 && reorg_fence.load(Ordering::Acquire) != expected_gen {
            return false;
        }
        if Instant::now() >= send_at {
            return true;
        }
        std::hint::spin_loop();
    }
}

#[derive(Clone, Debug)]
pub struct TxExecutionRequest {
    pub kind: TxKind,
    pub route: TxRouteIntent,
    /// Inner target contract (e.g. `PropAMM` proxy). For `FastLaneBid`, the default executor wraps
    /// `calldata` inside `AuctionHandler.flashExecutionBid(..., target_contract, calldata)`.
    pub target_contract: [u8; 20],
    pub calldata: Vec<u8>,
    pub value_wei: u128,
    pub gas_limit: u64,
    pub priority_fee_wei: u128,
    pub max_fee_per_gas_wei: u128,
    pub max_effective_tip_cap: Option<u128>,
    pub access_list: Vec<AccessListEntry>,
    pub head_block: u64,
    pub target_block: u64,
    /// Optional precision wall-clock release time (`None` = broadcast immediately).
    pub send_at: Option<Instant>,
    /// When `true` on `TxRouteIntent::FastLaneBid`, the outer `flashExecutionBid` tx carries
    /// `value = req.value_wei` (usually `0`) so `PropAMM.fastLaneCall` pays the bid directly from
    /// the contract's native MON / WMON reserve instead of draining the updater EOA.
    pub bid_funded_by_contract: bool,
    /// Preferred updater EOA funding tier in `SenderPool`.
    pub sender_tier: SenderTier,
    /// Snapshot of `reorg_fence` at planning time (`0` = fence check disabled). If the fence
    /// advances before broadcast, the executor aborts cleanly without hitting the wire.
    pub claim_generation: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TxSubmissionReceipt {
    pub tx_hash: [u8; 32],
    pub sender: [u8; 20],
    pub nonce: u64,
    pub effective_priority_fee_wei: u128,
    pub effective_max_fee_wei: u128,
    pub used_fastlane: bool,
}

#[derive(Clone, Debug)]
pub struct SenderStatusMetric {
    pub address: [u8; 20],
    pub balance_wei: u128,
    pub in_flight: bool,
    pub next_nonce: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cadence::TriggerReason;

    #[test]
    fn default_pricing_and_timing_modules_preserve_baseline_behavior() {
        let pricing = DefaultExecutionPricingModule::new(GasConfig::default(), 0.01);
        let timing = DefaultSendTimingModule::new(CadenceConfig::default());

        let snap = CadenceSnapshot {
            current_block: 100,
            last_sent_block: Some(97),
            current_prices_usd: vec![1.0, 2000.0],
            last_sent_prices_usd: Some(vec![1.0, 2000.0]),
            effective_spreads_bps: vec![2.0, 4.0],
            token_active: vec![true, true],
            current_sides_mask: 0x0f,
            last_sides_mask: Some(0x0f),
            target_validator_fastlane: Some(true),
        };
        let t_dec = timing.decide_maker_send(&MakerTimingContext {
            cadence: &snap,
            is_shadow_local: false,
        });
        assert_eq!(
            t_dec.route,
            UpdateRoute::RegularDirect {
                reason: TriggerReason::MaxBlocks {
                    elapsed: 3,
                    threshold: 3,
                }
            }
        );
        assert_eq!(t_dec.target_block, 101);
        assert_eq!(t_dec.valid_until_block, 106);

        let p_reg = pricing.price_maker_update(&MakerPricingContext {
            route: &t_dec.route,
            base_fee_wei: 100_000_000_000,
            block_number: 100,
            target_block: t_dec.target_block,
            valid_until_block: t_dec.valid_until_block,
            gas_limit: 90_000,
            fastlane_available: Some(true),
        });
        assert!(!p_reg.use_fastlane);
        assert_eq!(p_reg.priority_fee_wei, 10_000_000_000); // 10% of 100 gwei

        let fl_route = UpdateRoute::UrgentFastLane {
            reason: TriggerReason::PriceMoveBps {
                token_index: 1,
                move_bps_x100: 1200,
            },
        };
        let p_fl = pricing.price_maker_update(&MakerPricingContext {
            route: &fl_route,
            base_fee_wei: 100_000_000_000,
            block_number: 100,
            target_block: 101,
            valid_until_block: 106,
            gas_limit: 375_000,
            fastlane_available: Some(true),
        });
        assert!(p_fl.use_fastlane);
        assert_eq!(p_fl.fastlane_bid_wei, 10_000_000_000_000_000); // 0.01 MON
    }
}
