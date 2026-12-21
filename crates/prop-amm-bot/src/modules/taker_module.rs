//! Pluggable Taker Execution Module (`TakerModule`).
//!
//! **Default module:** [`MooseTakerModule`] (enabled by default in `TakerConfig::default()`; stays
//! cleanly idle when `[[taker.pairs]]` is empty, and activates as soon as pairs are configured).
//!
//! Users who want to execute taker swaps through a different DEX aggregator, direct AMM/CLOB router,
//! or their own custom `PropAMM.takerContract` ABI can implement [`TakerModule`] and plug it in via
//! `BotModules::with_taker_module(...)` while automatically inheriting `PublisherService`'s atomic
//! price bundling (`executeTakerWithPrices`), `ExecutionPricingModule`, `SendTimingModule`,
//! `TxExecutionModule`, EOA rotation, dual shadow modes, and Grafana metrics!

use super::BoxFuture;
use super::policy::PolicyModule;
use crate::leader::FastLaneLeaderClient;
use crate::moose::MooseClient;
use crate::publisher::PricePlan;
use crate::rpc::{BlockHead, RpcClient};
use crate::state::{MarketRateStore, OffchainShortStore, ValuationStore};
use crate::taker::{
    TakerRuntimeState, plan_best_taker_submission_with_policy, refresh_taker_depths,
};
use anyhow::Result;
use prop_amm_core::config::{BotConfig, ShadowMode};
use prop_amm_core::modules::{ExecutionPricingModule, SendTimingModule, SenderTier};
use prop_amm_core::signer::AccessListEntry;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::TakerFireDecision;
use prop_amm_core::wire::parse_address;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Generic taker execution plan returned by ANY [`TakerModule`] (default Moose or user custom).
/// `PublisherService` takes this plan, optionally bundles fresh Maker prices (`executeTakerWithPrices`),
/// enforces shadow-mode safety, submits via `TxExecutionModule`, and records metrics & receipts.
#[derive(Clone, Debug)]
pub struct TakerExecutionPlan {
    pub pair_label: String,
    pub pair_key: ([u8; 20], [u8; 20]),
    /// All token addresses whose balances inside `PropAMM` may change (reconciled atomically onchain!).
    pub tokens_touched: Vec<[u8; 20]>,
    pub amount_in_raw: u128,
    pub planned_min_amount_out_raw: u128,
    pub expected_gross_out_human: f64,
    pub expected_net_out_human: f64,
    pub protocol_fee_usd: f64,
    pub expected_surplus_usd: f64,
    pub decision: TakerFireDecision,
    pub outer_gas_limit: u64,
    /// Inner `takerGasLimit` forwarded to `PropAMM.executeTakerWithPrices(..., takerGasLimit)`
    /// (`0` = forward full available gas; nonzero protects bundled Maker price updates when an
    /// inner taker leg reverts).
    pub taker_gas_limit: u64,
    /// Optional EIP-2930 access list attached to the outer taker transaction.
    pub access_list: Vec<AccessListEntry>,
    /// Optional precision wall-clock release time (`None` = broadcast immediately).
    pub send_at: Option<Instant>,
    /// When `true` on FastLane bids, outer tx carries `msg.value = 0` so `PropAMM.fastLaneCall`
    /// funds the bid directly from contract native MON / WMON reserves.
    pub bid_funded_by_contract: bool,
    /// Preferred updater EOA funding tier in `SenderPool`.
    pub sender_tier: SenderTier,
    /// ABI calldata executed against `PropAMM.takerContract` via `executeTaker` / `executeTakerWithPrices`.
    pub taker_calldata: Vec<u8>,
    pub used_onchain_sizing: bool,
    pub fresh_head: BlockHead,
    pub target_block: u64,
    pub valid_until_block: u64,
    pub min_pga_tip_wei: u128,
    pub bundled_price_plan: Option<PricePlan>,
    pub requires_bundled_prices: bool,
}

/// Startup & background-refresh context passed to [`TakerModule`].
pub struct TakerContext<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub prop_amm: [u8; 20],
    pub valuations: &'a ValuationStore,
    pub shadow_mode: ShadowMode,
}

/// Per-tick planning context passed to [`TakerModule::plan_execution`].
pub struct TakerPlanContext<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub leader: &'a FastLaneLeaderClient,
    pub latest_head: &'a Arc<RwLock<BlockHead>>,
    pub latest_snap: &'a Arc<RwLock<Arc<DecodedPoolSnapshot>>>,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub prop_amm: [u8; 20],
    pub wmon: [u8; 20],
    pub valuations: &'a ValuationStore,
    pub market_rates: &'a MarketRateStore,
    pub shorts: &'a OffchainShortStore,
    pub can_bundle_prices: bool,
    pub shadow_mode: ShadowMode,
    pub pricing: &'a dyn ExecutionPricingModule,
    pub timing: &'a dyn SendTimingModule,
    pub policy: &'a dyn PolicyModule,
}

/// Pluggable taker execution module (default: [`MooseTakerModule`]).
pub trait TakerModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn is_enabled(&self) -> bool;

    fn refresh_interval(&self) -> Duration;

    /// Optional one-time startup check (e.g. verifying external router API config & taker contract).
    fn on_startup<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>>;

    /// Periodic background liquidity/depth refresh (runs off the hot evaluation loop).
    fn refresh_liquidity<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()>;

    /// Evaluates current market conditions and optionally produces a ready [`TakerExecutionPlan`].
    fn plan_execution<'a>(
        &'a self,
        ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>>;

    /// Evaluates current market conditions and returns 0..=N conflict-free [`TakerExecutionPlan`]s
    /// to dispatch concurrently in a single pass via `TxExecutionModule::execute_batch`.
    ///
    /// Defaults to wrapping [`TakerModule::plan_execution`] into a 0-or-1 element `Vec` so
    /// single-trade modules need not override this.
    fn plan_executions<'a>(
        &'a self,
        ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Vec<TakerExecutionPlan>> {
        Box::pin(async move { self.plan_execution(ctx).await.into_iter().collect() })
    }

    fn is_backed_off(&self) -> bool;

    fn on_attempt_dispatched(&self, pair_key: ([u8; 20], [u8; 20]));

    fn on_dispatch_error(&self, pair_key: ([u8; 20], [u8; 20]));

    fn on_tx_confirmed(&self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool);
}

/// Default Moose adaptive-routing taker module (`PropAMMMooseTaker` + Moose Spot API).
pub struct MooseTakerModule {
    moose: Option<MooseClient>,
    state: TakerRuntimeState,
    refresh_interval: Duration,
    has_pairs: bool,
}

impl MooseTakerModule {
    pub fn from_config(cfg: &BotConfig) -> Result<Self> {
        let refresh_interval = Duration::from_secs(cfg.taker.depth_refresh_secs.max(5));
        let has_pairs = !cfg.taker.pairs.is_empty();
        let moose = if cfg.taker.enabled {
            let agg = parse_address(&cfg.taker.moose_aggregator_address)?;
            Some(MooseClient::new(
                cfg.taker.moose_api_url.clone(),
                agg,
                cfg.chain.chain_id,
            )?)
        } else {
            None
        };
        Ok(Self {
            moose,
            state: TakerRuntimeState::new(),
            refresh_interval,
            has_pairs,
        })
    }
}

impl TakerModule for MooseTakerModule {
    fn name(&self) -> &'static str {
        "default-moose-taker"
    }

    fn is_enabled(&self) -> bool {
        self.moose.is_some() && self.has_pairs
    }

    fn refresh_interval(&self) -> Duration {
        self.refresh_interval
    }

    fn on_startup<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let Some(moose) = self.moose.as_ref() else {
                return Ok(());
            };
            if !self.has_pairs {
                info!(
                    module = self.name(),
                    "Moose taker module active (default) with 0 [[taker.pairs]] configured — idling cleanly until pairs are added"
                );
                return Ok(());
            }
            match moose.verify_config().await {
                Ok(mcfg) => {
                    info!(
                        module = self.name(),
                        aggregator = %mcfg.aggregator.address,
                        chain_id = mcfg.chain_id,
                        pairs = ctx.cfg.taker.pairs.len(),
                        buffer = ctx.cfg.taker.taker_volume_buffer,
                        gas_mult = ctx.cfg.taker.required_surplus_gas_multiplier,
                        "Moose taker module verified"
                    );
                }
                Err(err) => {
                    let msg = err.to_string();
                    if msg.contains("mismatch") || msg.contains("!=") {
                        return Err(err);
                    }
                    warn!(error = %err, "Moose /v1/config check failed at startup; will retry on depth refresh");
                }
            }
            let synthetic_local = ctx.shadow_mode == ShadowMode::Local && ctx.prop_amm == [0u8; 20];
            if ctx.snap.taker_contract == [0u8; 20] {
                if ctx.shadow_mode == ShadowMode::Off {
                    warn!("taker.enabled=true with configured pairs, but PropAMM.takerContract is zero; deploy PropAMMMooseTaker and call setTakerContract");
                } else {
                    info!(
                        mode = %ctx.shadow_mode,
                        "Moose taker shadow mode active with no PropAMMMooseTaker deployed yet; using exact local sizing + live Moose quotes"
                    );
                }
            } else if !synthetic_local {
                match ctx
                    .rpc
                    .read_moose_taker_risk_policy_at(ctx.snap.taker_contract, &ctx.head.block_tag())
                    .await
                {
                    Ok((onchain_allow, onchain_cap_bps, onchain_default_spread)) => {
                        if onchain_allow != ctx.cfg.taker.allow_risk_credit
                            || onchain_cap_bps != ctx.cfg.taker.max_risk_credit_bps
                        {
                            warn!(
                                onchain_allow_risk_credit = onchain_allow,
                                config_allow_risk_credit = ctx.cfg.taker.allow_risk_credit,
                                onchain_max_risk_credit_bps = onchain_cap_bps,
                                config_max_risk_credit_bps = ctx.cfg.taker.max_risk_credit_bps,
                                onchain_default_extra_spread_units = onchain_default_spread,
                                "PropAMMMooseTaker onchain risk policy differs from [taker] config; align them so local pre-filtering matches onchain minAmountOut"
                            );
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "could not cross-check PropAMMMooseTaker risk policy at startup");
                    }
                }
            }
            Ok(())
        })
    }

    fn refresh_liquidity<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let Some(moose) = self.moose.as_ref() else {
                return;
            };
            if !self.has_pairs {
                return;
            }
            refresh_taker_depths(
                ctx.cfg,
                ctx.snap,
                ctx.prop_amm,
                ctx.valuations,
                moose,
                &self.state,
            )
            .await;
        })
    }

    fn plan_execution<'a>(
        &'a self,
        ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>> {
        Box::pin(async move {
            let moose = self.moose.as_ref()?;
            if !self.has_pairs {
                return None;
            }
            let sub = plan_best_taker_submission_with_policy(
                ctx.cfg,
                ctx.rpc,
                moose,
                ctx.leader,
                ctx.latest_head,
                ctx.latest_snap,
                &self.state,
                ctx.head,
                ctx.snap,
                ctx.prop_amm,
                ctx.wmon,
                ctx.valuations,
                ctx.market_rates,
                ctx.shorts,
                ctx.can_bundle_prices,
                ctx.shadow_mode,
                ctx.pricing,
                ctx.timing,
                ctx.policy,
            )
            .await?;
            Some(TakerExecutionPlan {
                pair_label: sub.pair_label,
                pair_key: (sub.addr_in, sub.addr_out),
                tokens_touched: vec![sub.addr_in, sub.addr_out],
                amount_in_raw: sub.amount_in_raw,
                planned_min_amount_out_raw: sub.planned_min_amount_out_raw,
                expected_gross_out_human: sub.expected_gross_out_human,
                expected_net_out_human: sub.expected_net_out_human,
                protocol_fee_usd: sub.est_moose_fee_usd,
                expected_surplus_usd: sub.expected_surplus_usd,
                decision: sub.decision,
                outer_gas_limit: sub.outer_gas_limit,
                taker_gas_limit: 0,
                access_list: Vec::new(),
                send_at: sub.send_at,
                bid_funded_by_contract: false,
                sender_tier: SenderTier::HighBalance,
                taker_calldata: sub.taker_calldata,
                used_onchain_sizing: sub.used_onchain_sizing,
                fresh_head: sub.fresh_head,
                target_block: sub.target_block,
                valid_until_block: sub.valid_until_block,
                min_pga_tip_wei: sub.min_pga_tip_wei,
                bundled_price_plan: sub.bundled_price_plan,
                requires_bundled_prices: sub.requires_bundled_prices,
            })
        })
    }

    fn is_backed_off(&self) -> bool {
        self.state.is_backed_off()
    }

    fn on_attempt_dispatched(&self, pair_key: ([u8; 20], [u8; 20])) {
        self.state.mark_cooldown(pair_key);
    }

    fn on_dispatch_error(&self, pair_key: ([u8; 20], [u8; 20])) {
        self.state.record_failure();
        self.state.mark_cooldown(pair_key);
    }

    fn on_tx_confirmed(&self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool) {
        if succeeded {
            self.state.record_success(pair_key);
        } else {
            self.state.record_failure();
        }
    }
}

/// No-op taker module for Maker-only deployments that want taking completely disabled.
pub struct NoopTakerModule;

impl TakerModule for NoopTakerModule {
    fn name(&self) -> &'static str {
        "noop-taker"
    }
    fn is_enabled(&self) -> bool {
        false
    }
    fn refresh_interval(&self) -> Duration {
        Duration::from_secs(60)
    }
    fn on_startup<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Ok(()) })
    }
    fn refresh_liquidity<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }
    fn plan_execution<'a>(
        &'a self,
        _ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>> {
        Box::pin(async { None })
    }
    fn is_backed_off(&self) -> bool {
        false
    }
    fn on_attempt_dispatched(&self, _pair_key: ([u8; 20], [u8; 20])) {}
    fn on_dispatch_error(&self, _pair_key: ([u8; 20], [u8; 20])) {}
    fn on_tx_confirmed(&self, _pair_key: ([u8; 20], [u8; 20]), _succeeded: bool) {}
}
