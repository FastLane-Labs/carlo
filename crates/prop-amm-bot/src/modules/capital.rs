//! Hedging & Capital Management Module (`CapitalManagementModule`).
//!
//! Default implementation: [`DefaultCapitalManagementModule`] — runs the repository's built-in
//! automated Neverland & Euler borrow, repay, collateral top-up/withdrawal, cross-venue collateral
//! reallocation, and liquidation-protection cycle (`crate::lending::run_lending_cycle`).
//!
//! Users who want to add or swap in their own CEX hedging loop, Hyperliquid/Binance auto-rebalancer,
//! treasury sweeper, or custom DeFi lending strategy can replace this module via
//! `BotModules::with_capital_module(...)` without forking.

use super::BoxFuture;
use super::metrics::MetricsPublisherModule;
use crate::lending::run_lending_cycle;
use crate::rpc::{BlockHead, RpcClient};
use crate::state::{OffchainShortStore, ValuationStore};
use anyhow::{Context, Result, bail};
use prop_amm_core::config::{BotConfig, ShadowMode};
use prop_amm_core::signer::LocalSigner;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use std::time::Duration;

/// Context handed to [`CapitalManagementModule::run_cycle`] on each maintenance tick.
pub struct CapitalCycleContext<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub prop_amm: [u8; 20],
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub shadow_mode: ShadowMode,
    pub metrics: &'a dyn MetricsPublisherModule,
}

/// Result returned by a capital-management / hedging maintenance cycle.
#[derive(Clone, Debug)]
pub struct CapitalCycleOutcome {
    /// Number of onchain or offchain capital actions executed during this cycle.
    pub executed_actions: usize,
    /// If true, `PublisherService` immediately triggers a fresh `pushRiskParams` update to
    /// propagate updated debt/hedge exposure or `lendingSequence` onchain.
    pub trigger_risk_republish: bool,
    pub latest_head: BlockHead,
    pub latest_snapshot: DecodedPoolSnapshot,
}

/// Pluggable hedging & capital management module (rebalancing, lending borrows/collateral,
/// liquidation protection, or external CEX hedging).
pub trait CapitalManagementModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn is_enabled(&self) -> bool;

    /// Whether `PublisherService` should still invoke this module when `PropAMM.paused() == true`.
    /// Defaults to `false` so custom hedgers/treasury modules halt automatically on pause.
    /// [`DefaultCapitalManagementModule`] opts in (`true`) and restricts itself to protective
    /// emergency repays and collateral top-ups while paused.
    fn runs_when_paused(&self) -> bool {
        false
    }

    fn check_interval(&self) -> Duration;

    fn run_cycle<'a>(
        &'a self,
        ctx: &'a CapitalCycleContext<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>>;
}

/// Default capital management module executing automated Neverland & Euler borrow/collateral
/// maintenance via the least-privilege `lendingManager` signer.
pub struct DefaultCapitalManagementModule {
    enabled: bool,
    interval: Duration,
    lending_manager_signer: Option<LocalSigner>,
}

impl DefaultCapitalManagementModule {
    pub fn from_config(cfg: &BotConfig, shadow_mode: ShadowMode) -> Result<Self> {
        let interval = Duration::from_secs(cfg.lending.check_interval_secs.max(5));
        if shadow_mode != ShadowMode::Off || !cfg.lending.enabled {
            return Ok(Self {
                enabled: false,
                interval,
                lending_manager_signer: None,
            });
        }
        let raw = std::env::var(&cfg.lending.lending_manager_key_env).with_context(|| {
            format!(
                "lending.enabled=true requires env var {} (least-privilege lendingManager EOA key)",
                cfg.lending.lending_manager_key_env
            )
        })?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            bail!(
                "lending.enabled=true but {} is empty",
                cfg.lending.lending_manager_key_env
            );
        }
        let signer = LocalSigner::from_hex(trimmed)?;
        Ok(Self {
            enabled: true,
            interval,
            lending_manager_signer: Some(signer),
        })
    }
}

impl CapitalManagementModule for DefaultCapitalManagementModule {
    fn name(&self) -> &'static str {
        "default-neverland-euler-lending"
    }

    fn is_enabled(&self) -> bool {
        self.enabled && self.lending_manager_signer.is_some()
    }

    fn runs_when_paused(&self) -> bool {
        true
    }

    fn check_interval(&self) -> Duration {
        self.interval
    }

    fn run_cycle<'a>(
        &'a self,
        ctx: &'a CapitalCycleContext<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async move {
            let Some(mgr) = self.lending_manager_signer.as_ref() else {
                return Ok(CapitalCycleOutcome {
                    executed_actions: 0,
                    trigger_risk_republish: false,
                    latest_head: ctx.head.clone(),
                    latest_snapshot: ctx.snap.clone(),
                });
            };
            let outcome = run_lending_cycle(
                ctx.cfg,
                ctx.rpc,
                mgr,
                ctx.prop_amm,
                ctx.valuations,
                ctx.head,
                ctx.snap,
                ctx.snap.paused || ctx.snap.shadow_mode,
            )
            .await?;
            Ok(CapitalCycleOutcome {
                executed_actions: usize::from(outcome.executed_any),
                trigger_risk_republish: outcome.executed_any,
                latest_head: outcome.latest_head,
                latest_snapshot: outcome.latest_snapshot,
            })
        })
    }
}

/// No-op capital management module when automated lending/rebalancing is disabled.
pub struct NoopCapitalManagementModule;

impl CapitalManagementModule for NoopCapitalManagementModule {
    fn name(&self) -> &'static str {
        "noop-capital"
    }

    fn is_enabled(&self) -> bool {
        false
    }

    fn check_interval(&self) -> Duration {
        Duration::from_secs(60)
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
