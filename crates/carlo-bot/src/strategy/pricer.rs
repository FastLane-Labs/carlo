//! Pure synchronous [`ExecutionPricer`] sub-trait for [`super::StandardStrategy`].

use crate::world::WorldState;
use carlo_core::cadence::UpdateRoute;
use carlo_core::execution::{
    MaintenanceTxKind, MakerExecutionPrice, SenderTier, TxFeeQuote, compute_fee_cap,
    compute_priority_fee,
};
use carlo_core::refill::mon_to_wei;
use carlo_core::taker::{TakerFireDecision, TakerFireInputs, evaluate_taker_fire};

/// Pluggable execution pricing strategy controlling MEV bids (FastLane), PGA tips, EIP-1559 fee
/// caps, and taker surplus-hurdle economics.
pub trait ExecutionPricer: 'static {
    fn name(&self) -> &'static str;

    fn price_maker(
        &mut self,
        world: &WorldState,
        route: &UpdateRoute,
        target_block: u64,
        valid_until_block: u64,
        gas_limit: u64,
        fastlane_available: Option<bool>,
    ) -> MakerExecutionPrice;

    fn price_maintenance(
        &mut self,
        world: &WorldState,
        kind: MaintenanceTxKind,
        gas_limit: u64,
    ) -> TxFeeQuote;

    fn price_taker(
        &mut self,
        world: &WorldState,
        pair_label: &str,
        target_block: u64,
        inputs: TakerFireInputs,
    ) -> TakerFireDecision;

    /// Price the selected route at its own gas limit. Override for other route preferences.
    fn price_taker_route(
        &mut self,
        world: &WorldState,
        pair: &str,
        target: u64,
        direct_gas: u64,
        mut inputs: TakerFireInputs,
    ) -> TakerFireDecision {
        if inputs.fastlane_available {
            let decision = self.price_taker(world, pair, target, inputs.clone());
            if matches!(
                decision.payment,
                carlo_core::taker::TakerPayment::FastLane { .. }
            ) {
                return decision;
            }
            inputs.fastlane_available = false;
        }
        inputs.outer_gas_limit = direct_gas;
        self.price_taker(world, pair, target, inputs)
    }
    /// Defaults to the reservation floor. A pricer can add a contingent bid in output units.
    fn taker_min_out(
        &self,
        _world: &WorldState,
        _decision: &TakerFireDecision,
        floor: u128,
        _raw_per_mon: f64,
    ) -> u128 {
        floor
    }
    fn auction_options(
        &self,
        _world: &WorldState,
        _taker: bool,
    ) -> carlo_core::execution::AuctionOptions {
        carlo_core::execution::AuctionOptions::default()
    }
    /// Selects the EOA tier used for a taker transaction (defaults to [`SenderTier::Any`]).
    fn taker_sender_tier(
        &self,
        _world: &WorldState,
        _pair_label: &str,
        _decision: &TakerFireDecision,
    ) -> SenderTier {
        SenderTier::Any
    }

    /// Whether a taker FastLane bid is funded by the contract rather than the sender EOA
    /// (defaults to `false`).
    fn taker_bid_funded_by_contract(
        &self,
        _world: &WorldState,
        _pair_label: &str,
        _decision: &TakerFireDecision,
    ) -> bool {
        false
    }
}

/// Default config-driven execution pricer (percentage-of-baseFee PGA tip, configured FastLane bid,
/// and baseline `required_surplus_gas_multiplier` taker fire gate).
#[derive(Default)]
pub struct DefaultExecutionPricer;

impl DefaultExecutionPricer {
    pub fn new() -> Self {
        Self
    }
}

impl ExecutionPricer for DefaultExecutionPricer {
    fn name(&self) -> &'static str {
        "default-execution-pricer"
    }

    fn price_maker(
        &mut self,
        world: &WorldState,
        route: &UpdateRoute,
        _target_block: u64,
        _valid_until_block: u64,
        _gas_limit: u64,
        _fastlane_available: Option<bool>,
    ) -> MakerExecutionPrice {
        let base_fee = world.head().map(|h| h.base_fee_wei).unwrap_or(0);
        let gas = &world.cfg.gas;
        let tip = compute_priority_fee(
            base_fee,
            gas.priority_fee_pct_of_base_fee,
            gas.min_priority_fee_gwei,
        );
        match route {
            UpdateRoute::UrgentFastLane { .. } => MakerExecutionPrice {
                use_fastlane: true,
                fastlane_bid_wei: mon_to_wei(world.cfg.cadence.fastlane.bid_mon),
                priority_fee_wei: tip,
                max_fee_per_gas_wei: compute_fee_cap(base_fee, gas.base_fee_headroom_blocks, tip),
                max_effective_tip_cap: None,
            },
            UpdateRoute::UrgentPgaFallback { .. } => {
                let pga_tip = compute_priority_fee(
                    base_fee,
                    gas.pga_priority_fee_pct_of_base_fee,
                    gas.min_pga_priority_fee_gwei,
                )
                .max(tip);
                MakerExecutionPrice {
                    use_fastlane: false,
                    fastlane_bid_wei: 0,
                    priority_fee_wei: pga_tip,
                    max_fee_per_gas_wei: compute_fee_cap(
                        base_fee,
                        gas.base_fee_headroom_blocks,
                        pga_tip,
                    ),
                    max_effective_tip_cap: None,
                }
            }
            UpdateRoute::RegularDirect { .. } | UpdateRoute::Skip => MakerExecutionPrice {
                use_fastlane: false,
                fastlane_bid_wei: 0,
                priority_fee_wei: tip,
                max_fee_per_gas_wei: compute_fee_cap(base_fee, gas.base_fee_headroom_blocks, tip),
                max_effective_tip_cap: None,
            },
        }
    }

    fn price_maintenance(
        &mut self,
        world: &WorldState,
        _kind: MaintenanceTxKind,
        _gas_limit: u64,
    ) -> TxFeeQuote {
        let base_fee = world.head().map(|h| h.base_fee_wei).unwrap_or(0);
        let gas = &world.cfg.gas;
        let tip = compute_priority_fee(
            base_fee,
            gas.priority_fee_pct_of_base_fee,
            gas.min_priority_fee_gwei,
        );
        TxFeeQuote {
            priority_fee_wei: tip,
            max_fee_per_gas_wei: compute_fee_cap(base_fee, gas.base_fee_headroom_blocks, tip),
        }
    }

    fn price_taker(
        &mut self,
        _world: &WorldState,
        _pair_label: &str,
        _target_block: u64,
        inputs: TakerFireInputs,
    ) -> TakerFireDecision {
        evaluate_taker_fire(&inputs)
    }
}
