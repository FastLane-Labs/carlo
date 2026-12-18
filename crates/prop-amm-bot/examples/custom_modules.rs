//! Zero-fork customization example showing how a downstream operator crate can replace
//! ANY subset of `prop-amm-bot`'s 7 pluggable modules while keeping all upstream defaults,
//! zero IPC latency on hot paths, and effortless upstream upgrades (`cargo update`).
//!
//! Run locally with zero keys / zero onchain transactions:
//! ```bash
//! cargo run -p prop-amm-bot --example custom_modules -- config/quickstart.toml
//! ```

use anyhow::Result;
use prop_amm_bot::modules::{
    BotModules, BoxFuture, CapitalCycleContext, CapitalCycleOutcome, CapitalManagementModule,
    DefaultExecutionPricingModule, DefaultSendTimingModule, DefaultTxExecutionModule,
    ExecutionPricingModule, MaintenancePricingContext, MakerExecutionPrice, MakerPricingContext,
    MakerSendDecision, MakerTimingContext, MetricsPublisherModule, PrometheusMetricsModule,
    SendTimingModule, SenderStatusMetric, TakerContext, TakerExecutionPlan, TakerModule,
    TakerPlanContext, TakerPricingContext, TakerSendDecision, TakerTimingContext,
    TxExecutionContext, TxExecutionModule, TxExecutionRequest, TxFeeQuote, TxSubmissionReceipt,
};
use prop_amm_bot::{load_config_for_run, load_dotenv_file, run_bot_with_modules};
use prop_amm_core::config::ShadowMode;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::TakerFireDecision;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tracing::info;

/// Example 1: Custom Execution Pricing Module (MEV bids + priority fees).
/// Wraps `DefaultExecutionPricingModule` and adjusts bids/tips synchronously (~nanoseconds).
struct DynamicMevPricing {
    base: DefaultExecutionPricingModule,
    urgent_tip_bonus_wei: u128,
}

impl ExecutionPricingModule for DynamicMevPricing {
    fn name(&self) -> &'static str {
        "example-dynamic-mev-pricing"
    }

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
        let mut p = self.base.price_maker_update(ctx);
        if !p.use_fastlane {
            p.priority_fee_wei = p.priority_fee_wei.saturating_add(self.urgent_tip_bonus_wei);
            p.max_fee_per_gas_wei = p.max_fee_per_gas_wei.max(ctx.base_fee_wei + p.priority_fee_wei);
        }
        p
    }

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
        self.base.price_maintenance_tx(ctx)
    }

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
        self.base.price_taker_execution(ctx)
    }
}

/// Example 2: Custom Send-Timing Module (wrapping default cadence with your own timing logic).
struct CustomTiming {
    base: DefaultSendTimingModule,
}

impl SendTimingModule for CustomTiming {
    fn name(&self) -> &'static str {
        "example-custom-timing"
    }

    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
        self.base.decide_maker_send(ctx)
    }

    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
        self.base.decide_taker_send(ctx)
    }
}

/// Example 3: Custom Taker Execution Module (if replacing the default Moose taker module).
/// Here we demonstrate wrapping an arbitrary custom taker or delegating to `MooseTakerModule`.
struct CustomVenueTaker;

impl TakerModule for CustomVenueTaker {
    fn name(&self) -> &'static str {
        "example-custom-venue-taker"
    }
    fn is_enabled(&self) -> bool {
        true
    }
    fn refresh_interval(&self) -> Duration {
        Duration::from_secs(15)
    }
    fn on_startup<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async {
            info!("custom taker module initialized");
            Ok(())
        })
    }
    fn refresh_liquidity<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
    fn plan_execution<'a>(
        &'a self,
        _ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>> {
        // Compute your own custom swap calldata targeting your `PropAMM.takerContract` here!
        Box::pin(async { None })
    }
    fn is_backed_off(&self) -> bool {
        false
    }
    fn on_attempt_dispatched(&self, _pair_key: ([u8; 20], [u8; 20])) {}
    fn on_dispatch_error(&self, _pair_key: ([u8; 20], [u8; 20])) {}
    fn on_tx_confirmed(&self, _pair_key: ([u8; 20], [u8; 20]), _succeeded: bool) {}
}

/// Example 4: Custom Hedging / Capital Management Module (e.g. CEX hedger or custom lending).
struct CustomCapitalManager;

impl CapitalManagementModule for CustomCapitalManager {
    fn name(&self) -> &'static str {
        "example-cex-hedger"
    }
    fn is_enabled(&self) -> bool {
        false
    }
    fn check_interval(&self) -> Duration {
        Duration::from_secs(30)
    }
    fn run_cycle<'a>(
        &'a self,
        ctx: &'a CapitalCycleContext<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async move {
            Ok(CapitalCycleOutcome {
                executed_actions: 0,
                trigger_risk_republish: false,
                latest_head: ctx.head.clone(),
                latest_snapshot: ctx.snap.clone(),
            })
        })
    }
}

/// Example 5: Custom Transaction Execution Module (placeholder for future Monad private relays / bundles).
struct CustomRelayExecutor {
    fallback: DefaultTxExecutionModule,
}

impl TxExecutionModule for CustomRelayExecutor {
    fn name(&self) -> &'static str {
        "example-relay-or-default"
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>> {
        // Future private relay / bundle endpoint goes here; delegate to default FastLane/PGA otherwise.
        self.fallback.execute(ctx, req)
    }
}

/// Example 6: Custom Metrics / Telemetry Module (wraps Prometheus and forwards to your own sink).
struct CustomMetricsSink {
    prom: PrometheusMetricsModule,
}

impl MetricsPublisherModule for CustomMetricsSink {
    fn name(&self) -> &'static str {
        "example-prometheus-plus-custom-sink"
    }
    fn on_block(&self, b: u64, bf: u128, s: &DecodedPoolSnapshot, fb: bool) {
        self.prom.on_block(b, bf, s, fb);
    }
    fn on_maker_price_push(&self, lane: &str, gl: u64, bid: u128, tip: u128, sides: u64, sim: bool) {
        self.prom.on_maker_price_push(lane, gl, bid, tip, sides, sim);
    }
    fn on_maker_tx_outcome(&self, lane: u8, ok: bool, gas: u64, price: u128) {
        self.prom.on_maker_tx_outcome(lane, ok, gas, price);
    }
    fn on_taker_attempt(&self, pair: &str, route: &str, exp: f64, net: f64, cost: f64, sim: bool) {
        self.prom.on_taker_attempt(pair, route, exp, net, cost, sim);
    }
    fn on_taker_outcome(&self, pair: &str, ok: bool, gas: u64, price: u128) {
        self.prom.on_taker_outcome(pair, ok, gas, price);
    }
    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]) {
        self.prom.on_sender_balances(statuses);
    }
    fn on_capital_cycle(&self, m: &str, actions: usize, ok: bool) {
        self.prom.on_capital_cycle(m, actions, ok);
    }
    fn on_shadow_swap_probe(&self, pair: &str, usd: f64, bps: f64, ok: bool) {
        self.prom.on_shadow_swap_probe(pair, usd, bps, ok);
    }
    fn render_snapshot(&self) -> String {
        self.prom.render_snapshot()
    }
}

fn main() -> Result<()> {
    // SAFETY: Single-threaded process startup before Tokio threads spawn.
    unsafe {
        load_dotenv_file(Path::new(".env"));
    }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cfg_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config/quickstart.toml".to_owned());

    let rt = tokio::runtime::Builder::new_multi_thread().enable_all().build()?;
    rt.block_on(async move {
        let shadow_mode = ShadowMode::Local;
        let cfg = load_config_for_run(Path::new(&cfg_path), Some(shadow_mode))?;

        // Start from ALL built-in defaults (Moose taker, basic pricing, cadence timing,
        // Neverland/Euler capital, FastLane/PGA executor, Prometheus/Grafana metrics)
        // and replace ONLY the modules you want!
        let modules = BotModules::defaults(&cfg, shadow_mode)?
            .with_pricing_module(Arc::new(DynamicMevPricing {
                base: DefaultExecutionPricingModule::new(
                    cfg.gas.clone(),
                    cfg.cadence.fastlane.bid_mon,
                ),
                urgent_tip_bonus_wei: 1_000_000_000, // +1 gwei example override
            }))
            .with_timing_module(Arc::new(CustomTiming {
                base: DefaultSendTimingModule::new(cfg.cadence.clone()),
            }))
            // Keep default Moose taker by omitting `.with_taker_module(...)`, or swap your own:
            .with_taker_module(Arc::new(CustomVenueTaker))
            .with_capital_module(Arc::new(CustomCapitalManager))
            .with_execution_module(Arc::new(CustomRelayExecutor {
                fallback: DefaultTxExecutionModule,
            }))
            .with_metrics_module(Arc::new(CustomMetricsSink {
                prom: PrometheusMetricsModule::new(),
            }));

        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(true);
        });
        run_bot_with_modules(cfg, Some(shadow_mode), modules, rx).await
    })
}
