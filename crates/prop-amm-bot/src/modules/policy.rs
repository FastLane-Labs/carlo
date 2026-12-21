//! Unified Maker + Taker Policy, Risk, and Wrapper Module (`PolicyModule`).
//!
//! **Default module:** [`DefaultPolicyModule`] (reads static spreads/covariance/wrappers from
//! `BotConfig`, fetches Neverland/Euler lending positions via RPC on Lane 2 pushes, caches
//! wrapper-drift checks with lock-free atomics for zero hot-path allocations, and applies
//! `[taker]` risk/edge parameters to Taker execution).
//!
//! Implement [`PolicyModule`] and wire it via `BotModules::with_policy_module(...)` to share one
//! coherent, low-latency policy interface across **both Maker and Taker**:
//! - Custom Maker Lane 1 (`pushPrices`) pricing and side-enable evaluation
//! - Custom Maker Lane 2 (`pushRiskParams`) dispatch triggers and payload construction
//! - Custom Maker Lane 4 (`pushWrapperParams`) dispatch triggers and payload construction
//! - Shared Maker + Taker category-health checks and [`TakerPolicyOverlay`] overrides
//! - Custom rebasing token multiplier staleness checks

use super::BoxFuture;
use crate::publisher::{
    PricePlan, allowed_side_bits, build_price_plan_with_compromised, build_risk_input,
    build_wrapper_input, compute_compromised_categories, wrappers_need_publish,
};
use crate::rpc::{BlockHead, RpcClient};
use crate::state::{OffchainShortStore, SIDE_ASK, SIDE_BID, SIDES_BOTH, ValuationStore};
use anyhow::{Context, Result, anyhow};
use prop_amm_core::config::{BorrowsMode, BotConfig};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::{RiskParamsInput, WrapperParamsInput, format_address};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::warn;

/// Read-only market + canonical pool state passed to synchronous [`PolicyModule`] evaluations.
pub struct PolicyContext<'a> {
    pub cfg: &'a BotConfig,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
}

/// Context passed to [`PolicyModule::evaluate_taker_policy`] so Maker and Taker share one risk view.
pub struct TakerPolicyContext<'a> {
    pub cfg: &'a BotConfig,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
}

/// Dynamic risk & pricing overlay returned by [`PolicyModule::evaluate_taker_policy`].
///
/// [`DefaultPolicyModule`] constructs [`TakerPolicyOverlay::from_config`] with zero heap
/// allocations (`Vec::new()` / `None` fields). Custom policies can set only the overrides they
/// need (e.g. `halt_all_taking`, `blocked_categories`, `extra_edge_bps`, `valuation_overrides_usd`).
#[derive(Clone, Debug)]
pub struct TakerPolicyOverlay {
    /// Hard kill-switch halting all taker activity (e.g. critical drawdown / circuit breaker).
    pub halt_all_taking: bool,
    /// Optional per-category block mask (`len == snap.category_count`) stacked on top of
    /// `compute_compromised_categories`.
    pub blocked_categories: Vec<bool>,
    /// Optional per-token allowed side bitmasks (`SIDE_BID | SIDE_ASK`) narrowing/overriding
    /// default external side controls (`None` = use default `allowed_side_bits`).
    pub allowed_sides_override: Option<Vec<u64>>,
    /// Extra required edge in basis points over fair value (defaults to `cfg.taker.extra_edge_bps`).
    pub extra_edge_bps: f64,
    /// Whether overweight-inventory unwinds receive Kelly risk credit (`cfg.taker.allow_risk_credit`).
    pub allow_risk_credit: bool,
    /// Cap on Kelly risk credit in bps (`cfg.taker.max_risk_credit_bps`).
    pub max_risk_credit_bps: u16,
    /// Optional per-token USD fair-price overrides (`len == snap.token_count`) applied to Taker
    /// sizing and required-out floors.
    pub valuation_overrides_usd: Option<Vec<Option<f64>>>,
    /// Multiplier applied to configured `max_trade_usd` (`1.0` = unchanged; `0.5` = half max size).
    pub max_trade_notional_scale: f64,
}

impl TakerPolicyOverlay {
    /// Zero-allocation default overlay reflecting static `[taker]` config fields.
    #[inline]
    pub fn from_config(cfg: &BotConfig) -> Self {
        Self {
            halt_all_taking: false,
            blocked_categories: Vec::new(),
            allowed_sides_override: None,
            extra_edge_bps: cfg.taker.extra_edge_bps,
            allow_risk_credit: cfg.taker.allow_risk_credit,
            max_risk_credit_bps: cfg.taker.max_risk_credit_bps,
            valuation_overrides_usd: None,
            max_trade_notional_scale: 1.0,
        }
    }

    /// Returns `true` if `cat` is blocked by this overlay.
    #[inline]
    pub fn is_category_blocked(&self, cat: usize) -> bool {
        self.blocked_categories.get(cat).copied().unwrap_or(false)
    }

    /// Resolves allowed side bits for token index `idx`, intersecting any policy override with
    /// external `ValuationStore` side controls (fail-closed: overrides can tighten or govern sides).
    #[inline]
    pub fn allowed_sides_for_token(
        &self,
        cfg: &BotConfig,
        snap: &DecodedPoolSnapshot,
        idx: usize,
        valuations: &ValuationStore,
        max_age: Duration,
    ) -> u64 {
        let base = allowed_side_bits(
            cfg.find_token_by_address(&snap.tokens[idx].address),
            valuations,
            max_age,
        );
        match self.allowed_sides_override.as_ref().and_then(|v| v.get(idx)) {
            Some(&override_bits) => base & (override_bits & SIDES_BOTH),
            None => base,
        }
    }

    /// Returns `true` if taking `in_idx -> out_idx` (pool sells `in_idx` ask, buys `out_idx` bid)
    /// is permitted under both external side controls and this overlay.
    #[inline]
    pub fn taker_sides_allowed(
        &self,
        cfg: &BotConfig,
        snap: &DecodedPoolSnapshot,
        in_idx: usize,
        out_idx: usize,
        valuations: &ValuationStore,
    ) -> bool {
        let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
        let in_bits = self.allowed_sides_for_token(cfg, snap, in_idx, valuations, max_age);
        let out_bits = self.allowed_sides_for_token(cfg, snap, out_idx, valuations, max_age);
        (in_bits & SIDE_ASK) != 0 && (out_bits & SIDE_BID) != 0
    }
}

/// Decision returned by [`PolicyModule::should_push_risk`] for Maker Lane 2 (`pushRiskParams`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskPushDecision {
    Skip,
    Push { reason: &'static str },
}

/// Context passed to [`PolicyModule::should_push_risk`] on every evaluation cycle and periodic tick.
pub struct RiskPolicyContext<'a> {
    pub cfg: &'a BotConfig,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
    pub pending_capital_risk_refresh: bool,
    pub last_risk_shorts_rev: u64,
    pub last_hedge_risk_attempt: Instant,
    /// `true` when triggered by the periodic `risk_push_interval_secs` timer.
    pub periodic_due: bool,
}

/// Context passed to [`PolicyModule::build_risk_params`] when assembling a Lane 2 payload.
pub struct RiskBuildContext<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub prop_amm: [u8; 20],
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
    pub risk_sequence: u32,
}

/// Context passed to [`PolicyModule::build_wrapper_params`] when assembling a Lane 4 payload.
pub struct WrapperBuildContext<'a> {
    pub cfg: &'a BotConfig,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub valuations: &'a ValuationStore,
    pub shorts: &'a OffchainShortStore,
    pub wrapper_sequence: u32,
}

/// Context passed to [`PolicyModule::check_stale_xstock_multipliers`] for rebasing token sync.
pub struct XStockCheckContext<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
}

/// Concurrent pinned-block RPC helper reading Neverland variable debt/collateral and Euler vault
/// balances for [`DefaultPolicyModule::build_risk_params`]. Custom policies that read lending state
/// from execution events can skip this completely for zero-RPC Lane 2 publication.
pub async fn read_onchain_lending_exposures_rpc(
    cfg: &BotConfig,
    rpc: &RpcClient,
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
) -> Result<(HashMap<[u8; 20], f64>, HashMap<[u8; 20], f64>)> {
    let block_tag = head.block_tag();
    let mut onchain_debt_by_addr: HashMap<[u8; 20], f64> = HashMap::new();
    let mut onchain_collateral_by_addr: HashMap<[u8; 20], f64> = HashMap::new();

    if !matches!(cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
        return Ok((onchain_debt_by_addr, onchain_collateral_by_addr));
    }

    if cfg.risk.neverland_enabled && snap.neverland_provider != [0u8; 20] {
        let mut set: JoinSet<Result<([u8; 20], u8, u128)>> = JoinSet::new();
        for tok in &snap.tokens {
            let rpc = rpc.clone();
            let provider = snap.neverland_provider;
            let asset = tok.address;
            let decimals = tok.decimals;
            let tag = block_tag.clone();
            let blk = head.block_number;
            set.spawn(async move {
                let raw = rpc
                    .read_neverland_variable_debt_at(provider, asset, prop_amm, &tag)
                    .await
                    .with_context(|| {
                        format!(
                            "Neverland debt RPC failed for token {} at block {}",
                            format_address(&asset),
                            blk
                        )
                    })?;
                Ok((asset, decimals, raw))
            });
        }
        let col_task = if snap.neverland_collateral != [0u8; 20]
            && let Some(col_tok) = snap
                .tokens
                .iter()
                .find(|t| t.address == snap.neverland_collateral)
        {
            let rpc = rpc.clone();
            let col_asset = col_tok.address;
            let col_dec = col_tok.decimals;
            let tag = block_tag.clone();
            Some(tokio::spawn(async move {
                let pos = rpc
                    .read_neverland_reserve_position_at(prop_amm, col_asset, &tag)
                    .await
                    .with_context(|| {
                        format!(
                            "Neverland collateral RPC failed for {}",
                            format_address(&col_asset)
                        )
                    })?;
                Ok::<([u8; 20], u8, u128), anyhow::Error>((
                    col_asset,
                    col_dec,
                    pos.current_a_token_balance,
                ))
            }))
        } else {
            None
        };

        while let Some(joined) = set.join_next().await {
            let (asset, decimals, raw_debt) = joined.context("Neverland debt task panicked")??;
            if raw_debt > 0 {
                let units = (raw_debt as f64) / 10f64.powi(i32::from(decimals));
                *onchain_debt_by_addr.entry(asset).or_default() += units;
            }
        }
        if let Some(ct) = col_task {
            let (col_asset, col_dec, raw_col) =
                ct.await.context("Neverland collateral task panicked")??;
            if raw_col > 0 {
                let units = (raw_col as f64) / 10f64.powi(i32::from(col_dec));
                *onchain_collateral_by_addr.entry(col_asset).or_default() += units;
            }
        }
    }

    if cfg.risk.euler_enabled && snap.euler_evc != [0u8; 20] {
        let vaults = rpc
            .read_euler_vaults_at(prop_amm, &block_tag)
            .await
            .context("Euler getEulerVaults() RPC failed")?;
        type EulerBalTask = Result<([u8; 20], crate::rpc::EulerVaultBalances)>;
        let mut set: JoinSet<EulerBalTask> = JoinSet::new();
        for vault in vaults {
            let rpc = rpc.clone();
            let tag = block_tag.clone();
            set.spawn(async move {
                let bal = rpc
                    .read_euler_vault_balances_at(prop_amm, vault, &tag)
                    .await
                    .with_context(|| {
                        format!(
                            "Euler balances RPC failed for vault {}",
                            format_address(&vault)
                        )
                    })?;
                Ok((vault, bal))
            });
        }
        let mut seen_euler_col_vaults: HashSet<[u8; 20]> = HashSet::new();
        while let Some(joined) = set.join_next().await {
            let (vault, bal) = joined.context("Euler balances task panicked")??;
            let debt_tok = snap
                .tokens
                .iter()
                .find(|t| t.address == bal.debt_asset)
                .ok_or_else(|| {
                    anyhow!(
                        "Euler vault {} debt asset {} is not in active registry",
                        format_address(&vault),
                        format_address(&bal.debt_asset)
                    )
                })?;
            if bal.debt_assets > 0 {
                let units = (bal.debt_assets as f64) / 10f64.powi(i32::from(debt_tok.decimals));
                *onchain_debt_by_addr.entry(bal.debt_asset).or_default() += units;
            }
            if bal.collateral_assets > 0
                && seen_euler_col_vaults.insert(bal.collateral_vault)
                && let Some(col_tok) = snap
                    .tokens
                    .iter()
                    .find(|t| t.address == bal.collateral_asset)
            {
                let units = (bal.collateral_assets as f64) / 10f64.powi(i32::from(col_tok.decimals));
                *onchain_collateral_by_addr
                    .entry(bal.collateral_asset)
                    .or_default() += units;
            }
        }
    }

    Ok((onchain_debt_by_addr, onchain_collateral_by_addr))
}

/// Default RPC helper checking rebasing xStock issuer multipliers against `snap.tokens`.
pub async fn read_stale_xstock_multipliers_rpc(
    rpc: &RpcClient,
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
) -> Result<Vec<[u8; 20]>> {
    let block_tag = head.block_tag();
    let mut stale = Vec::new();
    for tok in &snap.tokens {
        if !tok.is_rebasing {
            continue;
        }
        match rpc
            .read_xstock_issuer_multiplier_at(tok.address, &block_tag)
            .await
        {
            Ok(issuer) => {
                if issuer != 0 && issuer != tok.stored_multiplier {
                    stale.push(tok.address);
                }
            }
            Err(err) => {
                warn!(
                    token = %format_address(&tok.address),
                    error = %err,
                    "failed reading xStock issuer multiplier; skipping this token"
                );
            }
        }
    }
    Ok(stale)
}

/// Pluggable unified Policy, Risk, and Wrapper module shared by Maker and Taker.
///
/// Every method except `name()` has a production-safe default matching `DefaultPolicyModule`, so
/// downstream implementations only need to override the specific controls they want to customize.
pub trait PolicyModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    // ── Shared Maker + Taker controls ─────────────────────────────────────────────────────────────

    /// Computes compromised category flags (propagated across nonzero Kelly covariance entries).
    fn compute_compromised_categories(&self, ctx: &PolicyContext<'_>) -> Vec<bool> {
        compute_compromised_categories(ctx.cfg, ctx.snap, ctx.valuations, ctx.shorts)
    }

    /// Evaluates Maker Lane 1 prices, active flags, effective spreads, and side-enable bitmask.
    /// Used identically by live Maker pushes, local shadow simulation, and Taker price bundling.
    /// Respects [`Self::compute_compromised_categories`] automatically so shared Maker + Taker
    /// category halts are authoritative without duplicating price-plan construction.
    fn evaluate_maker_prices(&self, ctx: &PolicyContext<'_>) -> Result<PricePlan> {
        let compromised = self.compute_compromised_categories(ctx);
        build_price_plan_with_compromised(
            ctx.cfg,
            ctx.snap,
            ctx.valuations,
            ctx.shorts,
            &compromised,
        )
    }

    /// Evaluates Taker-side risk/edge/valuation/side policy controls from the same unified state.
    fn evaluate_taker_policy(&self, ctx: &TakerPolicyContext<'_>) -> TakerPolicyOverlay {
        TakerPolicyOverlay::from_config(ctx.cfg)
    }

    // ── Maker Lane 2 (pushRiskParams) ─────────────────────────────────────────────────────────────

    /// Decides whether Lane 2 (`pushRiskParams`) should be dispatched right now.
    fn should_push_risk(&self, ctx: &RiskPolicyContext<'_>) -> RiskPushDecision {
        default_should_push_risk(ctx)
    }

    /// Builds the Lane 2 `RiskParamsInput` payload (covariance matrix, lambda, external offsets,
    /// token/category/pair spreads, volume rates).
    fn build_risk_params<'a>(
        &'a self,
        ctx: &'a RiskBuildContext<'a>,
    ) -> BoxFuture<'a, Result<RiskParamsInput>> {
        Box::pin(async move {
            let (debts, collaterals) = read_onchain_lending_exposures_rpc(
                ctx.cfg,
                ctx.rpc,
                ctx.head,
                ctx.snap,
                ctx.prop_amm,
            )
            .await?;
            build_risk_input(
                ctx.cfg,
                ctx.snap,
                ctx.valuations,
                ctx.shorts,
                &debts,
                &collaterals,
                ctx.risk_sequence,
            )
        })
    }

    // ── Maker Lane 4 (pushWrapperParams) ──────────────────────────────────────────────────────────

    /// Returns `true` when Lane 4 (`pushWrapperParams`) should be published.
    fn should_push_wrappers(&self, ctx: &PolicyContext<'_>) -> Result<bool> {
        wrappers_need_publish(ctx.cfg, ctx.snap)
    }

    /// Builds the Lane 4 `WrapperParamsInput` payload (kinds, coefficients, refund slopes, targets).
    fn build_wrapper_params(&self, ctx: &WrapperBuildContext<'_>) -> Result<WrapperParamsInput> {
        build_wrapper_input(ctx.cfg, ctx.snap, ctx.wrapper_sequence)
    }

    // ── Rebasing xStock multiplier sync ───────────────────────────────────────────────────────────

    /// Returns rebasing token addresses whose issuer multiplier differs from onchain stored state.
    fn check_stale_xstock_multipliers<'a>(
        &'a self,
        ctx: &'a XStockCheckContext<'a>,
    ) -> BoxFuture<'a, Result<Vec<[u8; 20]>>> {
        Box::pin(async move { read_stale_xstock_multipliers_rpc(ctx.rpc, ctx.head, ctx.snap).await })
    }

    // ── Zero-allocation lifecycle feedback hooks (~ns) ────────────────────────────────────────────

    /// Invoked whenever a canonical block snapshot is accepted by `PublisherService`.
    fn on_block_state(&self, _head: &BlockHead, _snap: &DecodedPoolSnapshot) {}

    /// Invoked when a Lane 2 (`pushRiskParams`) update confirms onchain.
    fn on_risk_confirmed(&self, _risk_seq: u32, _block_number: u64) {}

    /// Invoked when a Lane 4 (`pushWrapperParams`) update confirms onchain.
    fn on_wrappers_confirmed(&self, _wrapper_seq: u32, _block_number: u64) {}
}

/// Default Lane 2 push policy matching upstream readiness, capital refresh, offchain hedge change,
/// and periodic cadence rules.
#[inline]
pub fn default_should_push_risk(ctx: &RiskPolicyContext<'_>) -> RiskPushDecision {
    if !ctx.snap.all_tokens_risk_ready() {
        return RiskPushDecision::Push {
            reason: "initial/generation",
        };
    }
    if ctx.pending_capital_risk_refresh {
        return RiskPushDecision::Push {
            reason: "post_capital_retry",
        };
    }
    if (ctx.snap.lambda_q > 0 || ctx.cfg.risk.lambda > 0.0)
        && matches!(
            ctx.cfg.risk.borrows_mode,
            BorrowsMode::Offchain | BorrowsMode::Both
        )
        && ctx.shorts.revision() != ctx.last_risk_shorts_rev
        && ctx.last_hedge_risk_attempt.elapsed() >= Duration::from_secs(1)
    {
        return RiskPushDecision::Push {
            reason: "offchain_hedge_change",
        };
    }
    if ctx.periodic_due {
        return RiskPushDecision::Push { reason: "periodic" };
    }
    RiskPushDecision::Skip
}

/// Built-in default [`PolicyModule`] with lock-free fork-safe clean-wrapper caching so steady-state
/// evaluation ticks perform zero allocations when onchain wrappers match `BotConfig`.
pub struct DefaultPolicyModule {
    /// Packed `((registry_generation as u64) << 32) | (wrapper_sequence as u64)` of the most
    /// recently verified clean wrapper state (`0` = uncached).
    clean_wrapper_key: AtomicU64,
    /// Monotonic fork/replacement invalidation epoch preventing stale workers from repopulating
    /// `clean_wrapper_key` across a proposal replacement or rollback.
    invalidation_epoch: AtomicU64,
    last_block_number: AtomicU64,
    last_block_hash_lo: AtomicU64,
}

impl Default for DefaultPolicyModule {
    fn default() -> Self {
        Self::new()
    }
}

impl DefaultPolicyModule {
    pub fn new() -> Self {
        Self {
            clean_wrapper_key: AtomicU64::new(0),
            invalidation_epoch: AtomicU64::new(0),
            last_block_number: AtomicU64::new(0),
            last_block_hash_lo: AtomicU64::new(0),
        }
    }

    #[inline]
    fn hash_lo(hash: &[u8; 32]) -> u64 {
        u64::from_le_bytes(hash[..8].try_into().expect("8-byte slice"))
    }

    #[inline]
    fn invalidate_wrapper_cache(&self) {
        self.invalidation_epoch.fetch_add(1, Ordering::AcqRel);
        self.clean_wrapper_key.store(0, Ordering::Release);
    }

    #[inline]
    fn wrapper_cache_key(snap: &DecodedPoolSnapshot) -> Option<u64> {
        if snap.registry_generation == 0 || snap.wrapper_sequence == 0 {
            return None;
        }
        Some(((u64::from(snap.registry_generation)) << 32) | u64::from(snap.wrapper_sequence))
    }
}

impl PolicyModule for DefaultPolicyModule {
    fn name(&self) -> &'static str {
        "default-config-policy"
    }

    fn on_block_state(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let hash_lo = Self::hash_lo(&head.block_hash);
        let prev_num = self
            .last_block_number
            .swap(head.block_number, Ordering::AcqRel);
        let prev_hash = self.last_block_hash_lo.swap(hash_lo, Ordering::AcqRel);
        if prev_num == 0 {
            return;
        }
        let same_block = head.block_number == prev_num && hash_lo == prev_hash;
        let linear_child = head.block_number == prev_num.saturating_add(1)
            && (snap.parent_block_hash == [0u8; 32]
                || Self::hash_lo(&snap.parent_block_hash) == prev_hash);
        if !same_block && !linear_child {
            // Same-height sibling replacement, rollback, or parent mismatch: invalidate cache
            // because a sibling proposal can reuse the same `(registry_generation, wrapper_sequence)`
            // with different wrapper parameters.
            self.invalidate_wrapper_cache();
        }
    }

    fn should_push_wrappers(&self, ctx: &PolicyContext<'_>) -> Result<bool> {
        if ctx.snap.token_count == 0 {
            return Ok(false);
        }
        if !ctx.snap.all_tokens_wrapper_ready() {
            return Ok(true);
        }
        let epoch_before = self.invalidation_epoch.load(Ordering::Acquire);
        if let Some(key) = Self::wrapper_cache_key(ctx.snap)
            && self.clean_wrapper_key.load(Ordering::Acquire) == key
        {
            return Ok(false);
        }
        let needs = wrappers_need_publish(ctx.cfg, ctx.snap)?;
        if !needs
            && let Some(key) = Self::wrapper_cache_key(ctx.snap)
            && self.invalidation_epoch.load(Ordering::Acquire) == epoch_before
        {
            self.clean_wrapper_key.store(key, Ordering::Release);
        }
        Ok(needs)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::publisher::build_synthetic_local_snapshot;
    use prop_amm_core::config::{CategoryConfig, TokenConfig};
    use prop_amm_core::wire::format_address;

    fn sample_cfg() -> BotConfig {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../config/quickstart.toml");
        let mut cfg = BotConfig::load_with_options(&path, true).unwrap();
        cfg.monte.tokens = vec![TokenConfig {
            symbol: "USDC".into(),
            address: format_address(&[0x01; 20]),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            monte_strategy_id: None,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 2,
            wrapper_coeff: 0.25,
            wrapper_refund_permille: 500,
        }];
        cfg.monte.categories = vec![CategoryConfig {
            category: 0,
            anchor_symbol: "USDC".into(),
            category_spread_bps: 0.0,
            target_anchor_units: 0.0,
            wrapper_target_usd: 50_000.0,
            covariance_row: vec![0.0],
        }];
        cfg
    }

    #[test]
    fn default_policy_caches_clean_wrapper_state_and_invalidates_on_seq_or_gen_change() {
        let cfg = sample_cfg();
        let head = BlockHead {
            block_number: 100,
            block_hash: [0u8; 32],
            base_fee_wei: 50_000_000_000,
        };
        let mut snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
        let policy = DefaultPolicyModule::new();
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();

        let ctx = PolicyContext {
            cfg: &cfg,
            head: &head,
            snap: &snap,
            valuations: &vals,
            shorts: &shorts,
        };
        assert!(!policy.should_push_wrappers(&ctx).unwrap());
        assert_ne!(
            policy.clean_wrapper_key.load(Ordering::Acquire),
            0,
            "clean check must populate atomic cache key"
        );
        // Repeat check hits fast atomic path.
        assert!(!policy.should_push_wrappers(&ctx).unwrap());

        // Bumping wrapper_sequence + mutating wrapper state must re-evaluate and detect drift.
        snap.wrapper_sequence += 1;
        snap.tokens[0].wrapper_refund_permille = 250;
        let ctx2 = PolicyContext {
            cfg: &cfg,
            head: &head,
            snap: &snap,
            valuations: &vals,
            shorts: &shorts,
        };
        assert!(policy.should_push_wrappers(&ctx2).unwrap());

        // Clearing readiness bit bypasses cache immediately.
        snap.tokens[0].wrapper_refund_permille = 500;
        snap.token_wrapper_ready_mask = 0;
        let ctx3 = PolicyContext {
            cfg: &cfg,
            head: &head,
            snap: &snap,
            valuations: &vals,
            shorts: &shorts,
        };
        assert!(policy.should_push_wrappers(&ctx3).unwrap());
    }

    #[test]
    fn maker_price_evaluation_respects_custom_shared_category_halt() {
        struct HaltAll;
        impl PolicyModule for HaltAll {
            fn name(&self) -> &'static str {
                "halt-all"
            }
            fn compute_compromised_categories(&self, ctx: &PolicyContext<'_>) -> Vec<bool> {
                vec![true; ctx.snap.category_count]
            }
        }
        let cfg = sample_cfg();
        let head = BlockHead {
            block_number: 100,
            block_hash: [1; 32],
            base_fee_wei: 1,
        };
        let snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
        let ctx = PolicyContext {
            cfg: &cfg,
            head: &head,
            snap: &snap,
            valuations: &ValuationStore::new(),
            shorts: &OffchainShortStore::new(),
        };
        assert_ne!(
            DefaultPolicyModule::new()
                .evaluate_maker_prices(&ctx)
                .unwrap()
                .sides_mask,
            0
        );
        assert_eq!(HaltAll.compute_compromised_categories(&ctx), vec![true]);
        assert_eq!(HaltAll.evaluate_maker_prices(&ctx).unwrap().sides_mask, 0);
    }

    #[test]
    fn wrapper_cache_invalidates_on_sibling_replacement_with_same_sequence() {
        let cfg = sample_cfg();
        let head_a = BlockHead {
            block_number: 100,
            block_hash: [1; 32],
            base_fee_wei: 1,
        };
        let head_b = BlockHead {
            block_hash: [2; 32],
            ..head_a.clone()
        };
        let original = build_synthetic_local_snapshot(&cfg, &head_a).unwrap();
        let mut sibling = original.clone();
        sibling.tokens[0].wrapper_refund_permille = 250;
        let policy = DefaultPolicyModule::new();
        let valuations = ValuationStore::new();
        let shorts = OffchainShortStore::new();

        policy.on_block_state(&head_a, &original);
        assert!(
            !policy
                .should_push_wrappers(&PolicyContext {
                    cfg: &cfg,
                    head: &head_a,
                    snap: &original,
                    valuations: &valuations,
                    shorts: &shorts,
                })
                .unwrap()
        );

        policy.on_block_state(&head_b, &sibling);
        assert!(wrappers_need_publish(&cfg, &sibling).unwrap());
        assert!(
            policy
                .should_push_wrappers(&PolicyContext {
                    cfg: &cfg,
                    head: &head_b,
                    snap: &sibling,
                    valuations: &valuations,
                    shorts: &shorts,
                })
                .unwrap()
        );
    }
}
