//! Modular plugin assembly (`BotModules`) for zero-fork, zero-latency customization.
//!
//! Every trading subsystem in `prop-amm-bot` is wired behind a clean trait with the repository's
//! built-in implementation active as the default:
//! 1. **Chain Feed** (`ChainFeed`): default HTTP JSON-RPC polling or `[chain.exec_events]` NATS relay.
//! 2. **Taker Execution** (`TakerModule`): default [`MooseTakerModule`] (active by default!).
//! 3. **Execution Pricing** (`ExecutionPricingModule`): default [`DefaultExecutionPricingModule`]
//!    (basic MEV FastLane bid + priority fee % of baseFee + taker gas hurdle).
//! 4. **Send Timing** (`SendTimingModule`): default [`DefaultSendTimingModule`]
//!    (basic block/bps/spread Maker cadence + taker cooldown/backoff).
//! 5. **Hedging & Capital Management** (`CapitalManagementModule`): default
//!    [`DefaultCapitalManagementModule`] (Neverland & Euler borrow/collateral maintenance).
//! 6. **Transaction Execution** (`TxExecutionModule`): default [`DefaultTxExecutionModule`]
//!    (FastLane `flashExecutionBid` vs. direct all-pay PGA over RPC; placeholder for future relays).
//! 7. **Data & Metrics Publishing** (`MetricsPublisherModule`): default [`PrometheusMetricsModule`]
//!    (lock-free metrics + built-in Prometheus `/metrics` endpoint for Grafana).
//! 8. **Policy, Risk & Wrappers** (`PolicyModule`): default [`DefaultPolicyModule`]
//!    (unified Maker + Taker risk gates, Lane 1 pricing, dynamic Lane 2 risk/covariance, dynamic
//!    Lane 4 wrapper parameters, and xStock multiplier sync).
//!
//! Downstream users can depend on `prop-amm-bot` from a tiny private crate (zero fork!), override
//! only the module(s) they want via `BotModules::defaults(&cfg, shadow_mode)?.with_*()`, and call
//! `PublisherService::with_modules(modules)`.

pub mod capital;
pub mod execution;
pub mod metrics;
pub mod policy;
pub mod taker_module;

pub use crate::chain_feed::{ChainFeed, ChainFeedContext, ChannelChainFeed};
pub use capital::{
    CapitalCycleContext, CapitalCycleOutcome, CapitalManagementModule,
    DefaultCapitalManagementModule, NoopCapitalManagementModule,
};
pub use execution::{
    DefaultTxExecutionModule, TxExecutionContext, TxExecutionModule, wait_until_send_at,
};
pub use metrics::{
    MetricsPublisherModule, NoopMetricsModule, PrometheusMetricsModule, spawn_metrics_http_server,
};
pub use policy::{
    DefaultPolicyModule, PolicyContext, PolicyModule, RiskBuildContext, RiskPolicyContext,
    RiskPushDecision, TakerPolicyContext, TakerPolicyOverlay, WrapperBuildContext,
    XStockCheckContext, default_should_push_risk, read_onchain_lending_exposures_rpc,
    read_stale_xstock_multipliers_rpc,
};
pub use prop_amm_core::modules::{
    DefaultExecutionPricingModule, DefaultSendTimingModule, ExecutionPricingModule,
    MaintenancePricingContext, MaintenanceTxKind, MakerExecutionPrice, MakerPricingContext,
    MakerSendDecision, MakerTimingContext, SendTimingModule, SenderStatusMetric, SenderTier,
    TakerPricingContext, TakerSendDecision, TakerTimingContext, TxExecutionRequest, TxFeeQuote,
    TxKind, TxRouteIntent, TxSubmissionReceipt, spin_until_send_at,
};
pub use taker_module::{
    MooseTakerModule, NoopTakerModule, TakerContext, TakerExecutionPlan, TakerModule,
    TakerPlanContext,
};

use anyhow::Result;
use prop_amm_core::config::{BotConfig, ShadowMode};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

/// Heap-boxed `Send` future alias used by async module traits (zero proc-macro dependencies).
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Complete assembly of all pluggable `prop-amm-bot` modules.
/// Start with [`BotModules::defaults`] and override only the modules you want to customize!
pub struct BotModules {
    pub chain_feed: Option<Box<dyn ChainFeed>>,
    pub taker: Arc<dyn TakerModule>,
    pub pricing: Arc<dyn ExecutionPricingModule>,
    pub timing: Arc<dyn SendTimingModule>,
    pub capital: Arc<dyn CapitalManagementModule>,
    pub executor: Arc<dyn TxExecutionModule>,
    pub metrics: Arc<dyn MetricsPublisherModule>,
    pub policy: Arc<dyn PolicyModule>,
}

impl BotModules {
    /// Builds the full default module stack directly from `BotConfig` and `ShadowMode`:
    /// - `chain_feed`: `None` (uses `[chain.exec_events]` NATS feed if enabled, else `RpcPollingChainFeed`)
    /// - `taker`: [`MooseTakerModule`] (default taker engine!)
    /// - `pricing`: [`DefaultExecutionPricingModule`]
    /// - `timing`: [`DefaultSendTimingModule`]
    /// - `capital`: [`DefaultCapitalManagementModule`]
    /// - `executor`: [`DefaultTxExecutionModule`]
    /// - `metrics`: [`PrometheusMetricsModule`]
    /// - `policy`: [`DefaultPolicyModule`]
    pub fn defaults(cfg: &BotConfig, shadow_mode: ShadowMode) -> Result<Self> {
        Ok(Self {
            chain_feed: None,
            taker: Arc::new(MooseTakerModule::from_config(cfg)?),
            pricing: Arc::new(DefaultExecutionPricingModule::new(
                cfg.gas.clone(),
                cfg.cadence.fastlane.bid_mon,
            )),
            timing: Arc::new(DefaultSendTimingModule::new(cfg.cadence.clone())),
            capital: Arc::new(DefaultCapitalManagementModule::from_config(cfg, shadow_mode)?),
            executor: Arc::new(DefaultTxExecutionModule),
            metrics: Arc::new(PrometheusMetricsModule::new()),
            policy: Arc::new(DefaultPolicyModule::new()),
        })
    }

    pub fn with_chain_feed(mut self, feed: Box<dyn ChainFeed>) -> Self {
        self.chain_feed = Some(feed);
        self
    }

    pub fn with_taker_module(mut self, taker: Arc<dyn TakerModule>) -> Self {
        self.taker = taker;
        self
    }

    pub fn with_pricing_module(mut self, pricing: Arc<dyn ExecutionPricingModule>) -> Self {
        self.pricing = pricing;
        self
    }

    pub fn with_timing_module(mut self, timing: Arc<dyn SendTimingModule>) -> Self {
        self.timing = timing;
        self
    }

    pub fn with_capital_module(mut self, capital: Arc<dyn CapitalManagementModule>) -> Self {
        self.capital = capital;
        self
    }

    pub fn with_execution_module(mut self, executor: Arc<dyn TxExecutionModule>) -> Self {
        self.executor = executor;
        self
    }

    pub fn with_metrics_module(mut self, metrics: Arc<dyn MetricsPublisherModule>) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_policy_module(mut self, policy: Arc<dyn PolicyModule>) -> Self {
        self.policy = policy;
        self
    }
}
