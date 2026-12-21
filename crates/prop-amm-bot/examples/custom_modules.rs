//! Zero-fork customization example showing how a downstream operator crate can replace
//! ANY subset of Carlo's (`prop-amm-bot`) 8 pluggable modules while keeping all upstream defaults,
//! zero IPC latency on hot paths, and effortless upstream upgrades (`cargo update`).
//!
//! Companion guide: `docs/CUSTOM_MODULES_GUIDE.md`
//!
//! Run locally with zero keys / zero onchain transactions:
//! ```bash
//! cargo run -p prop-amm-bot --example custom_modules -- config/quickstart.toml
//! ```

use anyhow::Result;
use prop_amm_bot::modules::{
    BotModules, BoxFuture, CapitalCycleContext, CapitalCycleOutcome, CapitalManagementModule,
    DefaultCapitalManagementModule, DefaultExecutionPricingModule, DefaultPolicyModule,
    DefaultSendTimingModule, DefaultTxExecutionModule, ExecutionPricingModule,
    MaintenancePricingContext, MakerExecutionPrice, MakerPricingContext, MakerSendDecision,
    MakerTimingContext, MetricsPublisherModule, PolicyContext, PolicyModule,
    PrometheusMetricsModule, SendTimingModule, SenderStatusMetric, TakerContext,
    TakerExecutionPlan, TakerModule, TakerPlanContext, TakerPolicyContext, TakerPolicyOverlay,
    TakerPricingContext, TakerSendDecision, TakerTimingContext, TxExecutionContext,
    TxExecutionModule, TxExecutionRequest, TxFeeQuote, TxKind, TxSubmissionReceipt,
};
use prop_amm_bot::{load_config_for_run, load_dotenv_file, run_bot_with_modules};
use prop_amm_core::cadence::{TriggerReason, UpdateRoute};
use prop_amm_core::config::ShadowMode;
use prop_amm_core::refill::mon_to_wei;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::{TakerFireDecision, TakerPayment};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, watch};
use tracing::info;

// -----------------------------------------------------------------------------
// Example 1: Bespoke Execution Pricing Module (move-scaled FastLane bids + PGA floor)
// -----------------------------------------------------------------------------
struct VolatilityScaledPricing {
    base: DefaultExecutionPricingModule,
    max_maker_bid_mon: f64,
    min_taker_bid_pct: f64,
    max_taker_bid_pct: f64,
}

impl ExecutionPricingModule for VolatilityScaledPricing {
    fn name(&self) -> &'static str {
        "example-volatility-scaled-pricing"
    }

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
        let mut p = self.base.price_maker_update(ctx);
        if p.use_fastlane {
            let multiplier = match ctx.route {
                UpdateRoute::UrgentFastLane {
                    reason: TriggerReason::SidesChanged { .. },
                } => 3.0, // Pulling stale quotes: bid aggressively for top-of-block inclusion
                UpdateRoute::UrgentFastLane {
                    reason: TriggerReason::PriceMoveBps { move_bps_x100, .. },
                } => ((*move_bps_x100 as f64) / 1000.0).clamp(1.0, 5.0),
                _ => 1.0,
            };
            let scaled = ((p.fastlane_bid_wei as f64) * multiplier).round() as u128;
            p.fastlane_bid_wei = scaled.min(mon_to_wei(self.max_maker_bid_mon));
        }
        p
    }

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
        self.base.price_maintenance_tx(ctx)
    }

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
        let mut inputs = ctx.inputs.clone();
        let alpha = (inputs.expected_surplus_usd / 50.0).clamp(0.0, 1.0);
        inputs.fastlane_bid_pct =
            self.min_taker_bid_pct + alpha * (self.max_taker_bid_pct - self.min_taker_bid_pct);
        let mut dec = self.base.price_taker_execution(&TakerPricingContext {
            pair_label: ctx.pair_label,
            block_number: ctx.block_number,
            target_block: ctx.target_block,
            inputs,
        });
        if matches!(dec.payment, TakerPayment::DirectPga { .. }) && dec.net_surplus_usd < 0.25 {
            dec.should_fire = false;
            dec.reason = "example_pga_min_net_floor";
        }
        dec
    }
}

// -----------------------------------------------------------------------------
// Example 2: Bespoke Send-Timing Module (sub-slot delayed heartbeats, instant urgent pulls)
// -----------------------------------------------------------------------------
struct SlotPhaseTiming {
    base: DefaultSendTimingModule,
    heartbeat_delay: Duration,
    last_head: Mutex<(u64, Instant)>,
}

impl SlotPhaseTiming {
    fn new(base: DefaultSendTimingModule, heartbeat_delay: Duration) -> Self {
        Self {
            base,
            heartbeat_delay,
            last_head: Mutex::new((0, Instant::now())),
        }
    }

    fn elapsed_since_head(&self, block: u64) -> Duration {
        let mut g = self.last_head.lock().expect("last_head lock");
        if block > g.0 {
            *g = (block, Instant::now());
        }
        g.1.elapsed()
    }
}

impl SendTimingModule for SlotPhaseTiming {
    fn name(&self) -> &'static str {
        "example-slot-phase-timing"
    }

    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
        let mut dec = self.base.decide_maker_send(ctx);
        let since_head = self.elapsed_since_head(ctx.cadence.current_block);
        // Defer routine MaxBlocks heartbeats into the 300ms slot to capture fresher marks;
        // NEVER defer urgent price moves or TriggerReason::SidesChanged quote pulls!
        if matches!(
            dec.route,
            UpdateRoute::RegularDirect {
                reason: TriggerReason::MaxBlocks { .. }
            }
        ) && since_head < self.heartbeat_delay
        {
            dec.route = UpdateRoute::Skip;
        }
        dec
    }

    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
        self.base.decide_taker_send(ctx)
    }
}

// -----------------------------------------------------------------------------
// Example 3: Bespoke Taker Execution Module (with receipt-driven backoff & cooldowns)
// -----------------------------------------------------------------------------
#[derive(Default)]
struct CustomTakerBackoff {
    consecutive_failures: u32,
    backoff_until: Option<Instant>,
    cooldowns: HashMap<([u8; 20], [u8; 20]), Instant>,
}

struct CustomVenueTaker {
    backoff: Mutex<CustomTakerBackoff>,
}

impl CustomVenueTaker {
    fn new() -> Self {
        Self {
            backoff: Mutex::new(CustomTakerBackoff::default()),
        }
    }
}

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

    fn on_startup<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            info!(
                module = self.name(),
                shadow_mode = %ctx.shadow_mode,
                "custom taker module initialized"
            );
            Ok(())
        })
    }

    fn refresh_liquidity<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async {
            // Poll external venue orderbooks / reserves off the hot evaluation loop here.
        })
    }

    fn plan_execution<'a>(
        &'a self,
        _ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>> {
        // See `docs/CUSTOM_MODULES_GUIDE.md` Section 3 for the complete venue sizing +
        // `evaluate_taker_required_out` + `timing` + `pricing` + `bundled_price_plan` flow.
        Box::pin(async { None })
    }

    fn is_backed_off(&self) -> bool {
        let g = self.backoff.lock().expect("backoff lock");
        g.backoff_until.is_some_and(|until| Instant::now() < until)
    }

    fn on_attempt_dispatched(&self, pair_key: ([u8; 20], [u8; 20])) {
        self.backoff
            .lock()
            .expect("backoff lock")
            .cooldowns
            .insert(pair_key, Instant::now());
    }

    fn on_dispatch_error(&self, pair_key: ([u8; 20], [u8; 20])) {
        let mut g = self.backoff.lock().expect("backoff lock");
        g.cooldowns.insert(pair_key, Instant::now());
        g.consecutive_failures = g.consecutive_failures.saturating_add(1).min(8);
        let secs = 2u64.saturating_pow(g.consecutive_failures).min(60);
        g.backoff_until = Some(Instant::now() + Duration::from_secs(secs));
    }

    fn on_tx_confirmed(&self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool) {
        let mut g = self.backoff.lock().expect("backoff lock");
        if succeeded {
            g.consecutive_failures = 0;
            g.backoff_until = None;
            g.cooldowns.insert(pair_key, Instant::now());
        } else {
            g.consecutive_failures = g.consecutive_failures.saturating_add(1).min(8);
            let secs = 2u64.saturating_pow(g.consecutive_failures).min(60);
            g.backoff_until = Some(Instant::now() + Duration::from_secs(secs));
        }
    }
}

// -----------------------------------------------------------------------------
// Example 4: Composite Capital Management Module (Neverland/Euler + Custom CEX Hedger)
// -----------------------------------------------------------------------------
struct CompositeCapitalManager {
    lending: DefaultCapitalManagementModule,
    interval: Duration,
}

impl CapitalManagementModule for CompositeCapitalManager {
    fn name(&self) -> &'static str {
        "example-composite-lending-and-cex-hedger"
    }

    fn is_enabled(&self) -> bool {
        self.lending.is_enabled()
    }

    fn check_interval(&self) -> Duration {
        self.interval
    }

    fn run_cycle<'a>(
        &'a self,
        ctx: &'a CapitalCycleContext<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async move {
            let outcome = if self.lending.is_enabled() {
                self.lending.run_cycle(ctx).await?
            } else {
                CapitalCycleOutcome {
                    executed_actions: 0,
                    trigger_risk_republish: false,
                    latest_head: ctx.head.clone(),
                    latest_snapshot: ctx.snap.clone(),
                }
            };
            // Place your CEX hedge logic here; when filled, update `ctx.shorts.update(...)`
            // and set `outcome.trigger_risk_republish = true`.
            Ok(outcome)
        })
    }
}

// -----------------------------------------------------------------------------
// Example 5: Bespoke Transaction Execution Module (Future Private Relay + Fallback)
// -----------------------------------------------------------------------------
struct CustomRelayExecutor {
    relay_url: Option<String>,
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
        Box::pin(async move {
            if req.kind == TxKind::TakerSwap && let Some(_url) = &self.relay_url {
                // Future Monad private relay / builder bundle submission goes here!
            }
            self.fallback.execute(ctx, req).await
        })
    }
}

// -----------------------------------------------------------------------------
// Example 6: Bespoke Metrics Module (Prometheus `/metrics` + non-blocking async sink)
// -----------------------------------------------------------------------------
#[derive(Debug)]
enum CustomTelemetryEvent {
    Block { block: u64, base_fee_gwei: f64, fallback_rpc: bool },
    TakerOutcome { pair: String, succeeded: bool },
}

struct CustomMetricsSink {
    prom: PrometheusMetricsModule,
    sink_tx: mpsc::Sender<CustomTelemetryEvent>,
}

impl MetricsPublisherModule for CustomMetricsSink {
    fn name(&self) -> &'static str {
        "example-prometheus-plus-async-sink"
    }

    fn on_block(&self, b: u64, bf: u128, s: &DecodedPoolSnapshot, fb: bool) {
        self.prom.on_block(b, bf, s, fb);
        let _ = self.sink_tx.try_send(CustomTelemetryEvent::Block {
            block: b,
            base_fee_gwei: (bf as f64) / 1e9,
            fallback_rpc: fb,
        });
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
        let _ = self.sink_tx.try_send(CustomTelemetryEvent::TakerOutcome {
            pair: pair.to_owned(),
            succeeded: ok,
        });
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

// =================================================================================================
// 7. Custom Policy / Risk / Wrapper Module (unified Maker + Taker risk overlay)
// =================================================================================================

struct CustomPolicy {
    base: DefaultPolicyModule,
    extra_taker_edge_bps: f64,
}

impl PolicyModule for CustomPolicy {
    fn name(&self) -> &'static str {
        "custom-policy"
    }

    fn evaluate_taker_policy(&self, ctx: &TakerPolicyContext<'_>) -> TakerPolicyOverlay {
        let mut overlay = self.base.evaluate_taker_policy(ctx);
        overlay.extra_edge_bps += self.extra_taker_edge_bps;
        overlay
    }

    fn should_push_wrappers(&self, ctx: &PolicyContext<'_>) -> Result<bool> {
        self.base.should_push_wrappers(ctx)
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

        // Background consumer draining non-blocking custom telemetry events (never blocks hot path).
        let (sink_tx, mut sink_rx) = mpsc::channel::<CustomTelemetryEvent>(1024);
        tokio::spawn(async move {
            while let Some(ev) = sink_rx.recv().await {
                match ev {
                    CustomTelemetryEvent::Block {
                        block,
                        base_fee_gwei,
                        fallback_rpc,
                    } => {
                        tracing::debug!(block, base_fee_gwei, fallback_rpc, "telemetry block");
                    }
                    CustomTelemetryEvent::TakerOutcome { pair, succeeded } => {
                        tracing::debug!(pair = %pair, succeeded, "telemetry taker outcome");
                    }
                }
            }
        });

        // Start from ALL 8 built-in defaults (Moose taker, basic pricing, cadence timing,
        // Neverland/Euler capital, FastLane/PGA executor, Prometheus/Grafana metrics, default policy)
        // and replace ONLY the modules you want!
        let modules = BotModules::defaults(&cfg, shadow_mode)?
            .with_pricing_module(Arc::new(VolatilityScaledPricing {
                base: DefaultExecutionPricingModule::new(
                    cfg.gas.clone(),
                    cfg.cadence.fastlane.bid_mon,
                ),
                max_maker_bid_mon: 0.25,
                min_taker_bid_pct: 0.25,
                max_taker_bid_pct: 0.65,
            }))
            .with_timing_module(Arc::new(SlotPhaseTiming::new(
                DefaultSendTimingModule::new(cfg.cadence.clone()),
                Duration::from_millis(80),
            )))
            // Keep default Moose taker by omitting `.with_taker_module(...)`, or swap your own:
            .with_taker_module(Arc::new(CustomVenueTaker::new()))
            .with_capital_module(Arc::new(CompositeCapitalManager {
                lending: DefaultCapitalManagementModule::from_config(&cfg, shadow_mode)?,
                interval: Duration::from_secs(30),
            }))
            .with_execution_module(Arc::new(CustomRelayExecutor {
                relay_url: std::env::var("MY_PRIVATE_RELAY_URL").ok(),
                fallback: DefaultTxExecutionModule,
            }))
            .with_metrics_module(Arc::new(CustomMetricsSink {
                prom: PrometheusMetricsModule::new(),
                sink_tx,
            }))
            .with_policy_module(Arc::new(CustomPolicy {
                base: DefaultPolicyModule::new(),
                extra_taker_edge_bps: 1.0,
            }));

        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(true);
        });
        run_bot_with_modules(cfg, Some(shadow_mode), modules, rx).await
    })
}
