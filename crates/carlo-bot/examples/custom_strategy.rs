//! Zero-fork customization example for Carlo's deterministic Core architecture.
//!
//! Demonstrates three levels of customization with zero `Arc<Mutex/RwLock>` boilerplate:
//! 1. **Composable [`StandardStrategy`]:** swap just the [`RiskPolicy`], [`ExecutionPricer`], or
//!    [`SendScheduler`] sub-traits while keeping all Maker + Taker + Lending defaults.
//! 2. **Power-user [`Strategy`]:** implement the single `&mut self` `Strategy` trait directly with
//!    full read-only access to `&WorldState` (including `ProposalTree`, `SignalState`, `SenderPool`,
//!    and `Extensions`) and emit `Action::ExecuteTakerBatch` / `Action::RawTx`.
//! 3. **Pluggable [`TxTransport`] + Deterministic [`ReplayRunner`]:** wrap raw signed transactions
//!    for a custom relay and replay any event stream offline with zero Tokio runtime or network I/O.
//!
//! Run tests for this example:
//! ```bash
//! cargo test -p carlo-bot --example custom_strategy
//! ```

use anyhow::Result;
use carlo_bot::core::EngineCore;
use carlo_bot::planning::PricePlan;
use carlo_bot::protocol::{Action, ActionBuf, BoxFuture, Event, RawTxAction, SignedTxEnvelope};
use carlo_bot::replay::ReplayRunner;
use carlo_bot::runtime::{TxSubmitOutcome, TxTransport};
use carlo_bot::signals::unix_now_ns;
use carlo_bot::strategy::{
    DefaultExecutionPricer, DefaultRiskPolicy, DefaultSendScheduler, ExecutionPricer,
    MakerCadenceBaseline, MakerScheduleDecision, RiskPolicy, SendScheduler, StandardStrategy,
    Strategy, TakerPolicyOverlay, TakerScheduleDecision,
};
use carlo_bot::world::WorldState;
use carlo_core::cadence::UpdateRoute;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainFeedCapabilities};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::execution::{
    MaintenanceTxKind, MakerExecutionPrice, SenderTier, TxFeeQuote, TxRouteIntent,
};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::{TakerFireDecision, TakerFireInputs};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

// -----------------------------------------------------------------------------
// 1. Composable `StandardStrategy` overrides (pure `&mut self`, zero locks)
// -----------------------------------------------------------------------------

/// Custom `RiskPolicy` that halts category 0 whenever an auxiliary signal exceeds a threshold.
struct VolatilityHaltRiskPolicy {
    inner: DefaultRiskPolicy,
    aux_key: String,
    max_abs_vol: f64,
}

impl VolatilityHaltRiskPolicy {
    fn high_volatility(&self, world: &WorldState) -> bool {
        let max_age = Duration::from_millis(world.cfg.risk.stale_valuation_ms);
        world
            .signals
            .get_aux(&self.aux_key, world.now, max_age)
            .is_some_and(|v| v.abs() > self.max_abs_vol)
    }
}

impl RiskPolicy for VolatilityHaltRiskPolicy {
    fn name(&self) -> &'static str {
        "volatility-halt-risk-policy"
    }

    fn compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool> {
        let mut compromised = self.inner.compute_compromised_categories(world);
        if self.high_volatility(world)
            && let Some(cat0) = compromised.first_mut()
        {
            *cat0 = true; // Maker quotes only
        }
        compromised
    }

    // Omit this override to keep the Taker policy independent of the Maker halt.
    fn evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay {
        let mut policy = self.inner.evaluate_taker_policy(world);
        if self.high_volatility(world) {
            policy.blocked_categories = vec![true]; // category 0
        }
        policy
    }
}

/// Custom `ExecutionPricer` scaling FastLane bids by a multiplier while keeping all other defaults.
struct ScaledBidPricer {
    inner: DefaultExecutionPricer,
    bid_scale: f64,
}

impl ExecutionPricer for ScaledBidPricer {
    fn name(&self) -> &'static str {
        "scaled-bid-pricer"
    }

    fn price_maker(
        &mut self,
        world: &WorldState,
        route: &UpdateRoute,
        target_block: u64,
        valid_until_block: u64,
        gas_limit: u64,
        fastlane_available: Option<bool>,
    ) -> MakerExecutionPrice {
        let mut priced = self.inner.price_maker(
            world,
            route,
            target_block,
            valid_until_block,
            gas_limit,
            fastlane_available,
        );
        if priced.use_fastlane {
            priced.fastlane_bid_wei =
                ((priced.fastlane_bid_wei as f64) * self.bid_scale).round().max(1.0) as u128;
        }
        priced
    }

    fn price_maintenance(
        &mut self,
        world: &WorldState,
        kind: MaintenanceTxKind,
        gas_limit: u64,
    ) -> TxFeeQuote {
        self.inner.price_maintenance(world, kind, gas_limit)
    }

    fn price_taker(
        &mut self,
        world: &WorldState,
        pair_label: &str,
        target_block: u64,
        inputs: TakerFireInputs,
    ) -> TakerFireDecision {
        self.inner
            .price_taker(world, pair_label, target_block, inputs)
    }
}

/// Custom `SendScheduler` marking a quiet window immediately after each block arrival.
struct BlockQuietScheduler {
    inner: DefaultSendScheduler,
    quiet_ms: u64,
}

impl SendScheduler for BlockQuietScheduler {
    fn name(&self) -> &'static str {
        "block-quiet-scheduler"
    }

    fn decide_maker(
        &mut self,
        world: &WorldState,
        plan: &PricePlan,
        baseline: MakerCadenceBaseline,
    ) -> MakerScheduleDecision {
        self.inner.decide_maker(world, plan, baseline)
    }

    fn decide_taker(
        &mut self,
        world: &WorldState,
        pair_label: &str,
        expected_surplus_usd: f64,
        window: std::ops::RangeInclusive<u64>,
    ) -> TakerScheduleDecision {
        self.inner
            .decide_taker(world, pair_label, expected_surplus_usd, window)
    }

    fn is_quiet_window(&self, world: &WorldState) -> bool {
        world.head().and_then(|h| h.received_at).is_some_and(|rx| {
            world.now.saturating_duration_since(rx) < Duration::from_millis(self.quiet_ms)
        })
    }
}

/// Build a customized `StandardStrategy` with zero boilerplate.
pub fn build_custom_standard_strategy(cfg: &BotConfig) -> StandardStrategy {
    StandardStrategy::defaults(cfg)
        .with_risk_policy(VolatilityHaltRiskPolicy {
            inner: DefaultRiskPolicy::new(),
            aux_key: "vol_zscore".to_owned(),
            max_abs_vol: 3.0,
        })
        .with_pricer(ScaledBidPricer {
            inner: DefaultExecutionPricer::new(),
            bid_scale: 1.15,
        })
        .with_scheduler(BlockQuietScheduler {
            inner: DefaultSendScheduler::new(),
            quiet_ms: 80,
        })
}

// -----------------------------------------------------------------------------
// 2. Power-user direct `Strategy` (100% bespoke decision logic + `Action::RawTx`)
// -----------------------------------------------------------------------------

/// Example bespoke strategy that tracks block arrivals with `&mut self` (zero locks) and emits
/// a custom contract call on every even block.
#[allow(dead_code)]
pub struct BespokePingStrategy {
    pub target_contract: [u8; 20],
    pub pings_emitted: u64,
}

impl Strategy for BespokePingStrategy {
    fn name(&self) -> &'static str {
        "bespoke-ping-strategy"
    }

    fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
        if !world.is_chain_ready() {
            return;
        }
        let Event::Chain {
            event: ChainEvent::Block { head, .. },
            ..
        } = event
        else {
            return;
        };
        if head.block_number.is_multiple_of(2) {
            self.pings_emitted += 1;
            out.push(Action::RawTx(RawTxAction {
                client_tag: 0,
                label: "bespoke_ping",
                to: self.target_contract,
                calldata: vec![0xde, 0xad, 0xbe, 0xef],
                value_wei: 0,
                gas_limit: 50_000,
                priority_fee_wei: 1_000_000_000,
                max_fee_per_gas_wei: head.base_fee_wei.saturating_mul(2).max(2_000_000_000),
                max_effective_tip_cap: None,
                route: TxRouteIntent::DirectPga,
                access_list: Vec::new(),
                target_block: head.block_number + 1,
                send_at: None,
                sender_tier: SenderTier::Any,
                cancel: None,
            }));
        }
    }
}

// -----------------------------------------------------------------------------
// 3. Custom `TxTransport` (e.g. wrap a private relay or multi-RPC sprayer)
// -----------------------------------------------------------------------------

#[allow(dead_code)]
struct DryRunRelayTransport;

impl TxTransport for DryRunRelayTransport {
    fn name(&self) -> &'static str {
        "dry-run-relay"
    }

    fn send_raw_tx<'a>(&'a self, _env: &'a SignedTxEnvelope) -> BoxFuture<'a, TxSubmitOutcome> {
        Box::pin(async move { TxSubmitOutcome::Accepted })
    }
}

fn main() -> Result<()> {
    let cfg = BotConfig::load_with_options(
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/quickstart.toml"
        )),
        true,
    )?;
    let now = Instant::now();
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        now,
        unix_now_ns(),
    )?;
    let mut runner = ReplayRunner::new(EngineCore::new(
        world,
        build_custom_standard_strategy(&cfg),
    ));
    let snap = DecodedPoolSnapshot::empty_placeholder(100);
    let head = ChainBlockHead {
        block_number: 100,
        block_hash: [1u8; 32],
        parent_hash: Some([0u8; 32]),
        proposal_id: Some([1u8; 32]),
        base_fee_wei: 50_000_000_000,
        timestamp: Some(1_700_000_000),
        round: None,
        proposer: None,
        proposal_epoch_ns: None,
        received_at: Some(now),
    };
    let cmd_count = runner
        .push(
            now,
            unix_now_ns(),
            Event::Chain {
                event: ChainEvent::Block {
                    head,
                    logs: Vec::new(),
                    snapshot: Some(Box::new(snap)),
                },
                from_fallback: false,
            },
        )
        .len();
    println!(
        "replayed custom strategy '{}' cleanly (commands={cmd_count})",
        runner.core.strategy.name(),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_standard_and_bespoke_strategies_run_in_deterministic_replay() {
        let cfg = BotConfig::load_with_options(
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../config/quickstart.toml"
            )),
            true,
        )
        .unwrap();
        let t0 = Instant::now();
        let world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            1_000,
        )
        .unwrap();
        let mut runner = ReplayRunner::new(EngineCore::new(
            world,
            build_custom_standard_strategy(&cfg),
        ));
        let snap = DecodedPoolSnapshot::empty_placeholder(100);
        let head = ChainBlockHead {
            block_number: 100,
            block_hash: [0x11; 32],
            parent_hash: Some([0x10; 32]),
            proposal_id: Some([0x11; 32]),
            base_fee_wei: 1_000_000_000,
            timestamp: Some(1_700_000_100),
            round: None,
            proposer: None,
            proposal_epoch_ns: None,
            received_at: Some(t0),
        };
        let _ = runner.push(
            t0,
            1_000,
            Event::Chain {
                event: ChainEvent::Block {
                    head: head.clone(),
                    logs: vec![],
                    snapshot: Some(Box::new(snap.clone())),
                },
                from_fallback: false,
            },
        );
        assert!(runner.core.strategy.is_quiet_window(&runner.core.world));

        let world2 = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            1_000,
        )
        .unwrap();
        let mut bespoke = ReplayRunner::new(EngineCore::new(
            world2,
            BespokePingStrategy {
                target_contract: [0xaa; 20],
                pings_emitted: 0,
            },
        ));
        let _ = bespoke.push(
            t0,
            1_000,
            Event::Chain {
                event: ChainEvent::Block {
                    head,
                    logs: vec![],
                    snapshot: Some(Box::new(snap)),
                },
                from_fallback: false,
            },
        );
        assert_eq!(bespoke.core.strategy.pings_emitted, 1);
    }
}
