//! Pure synchronous unified Maker + Taker [`RiskPolicy`] sub-trait for [`super::StandardStrategy`].
//!
//! Runs directly on the single-threaded Core with `&mut self` (zero locks, zero atomics, zero
//! `.await`). Every method except `name()` has a production-safe default matching
//! [`DefaultRiskPolicy`].

use crate::planning::{
    PricePlan, allowed_side_bits, build_price_plan_bound, build_price_plan_bound_with_spreads,
    build_risk_input_from_slices, build_wrapper_input, compute_compromised_categories_bound,
    compute_effective_spreads_bps, snapshot_offchain_shorts, wrappers_need_publish,
};
use crate::signals::{SIDE_ASK, SIDE_BID, SIDES_BOTH};
use crate::world::WorldState;
use anyhow::Result;
use carlo_core::config::{BorrowsMode, BotConfig};
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{RiskParamsInput, Word, WrapperParamsInput};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

/// Dynamic risk & pricing overlay returned by [`RiskPolicy::evaluate_taker_policy`].
#[derive(Clone, Debug)]
pub struct TakerPolicyOverlay {
    pub halt_all_taking: bool,
    pub blocked_categories: Vec<bool>,
    pub allowed_sides_override: Option<Vec<u64>>,
    pub extra_edge_bps: f64,
    pub allow_risk_credit: bool,
    pub max_risk_credit_bps: u16,
    pub valuation_overrides_usd: Option<Vec<Option<f64>>>,
    pub max_trade_notional_scale: f64,
}

impl TakerPolicyOverlay {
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

    #[inline]
    pub fn is_category_blocked(&self, cat: usize) -> bool {
        self.blocked_categories.get(cat).copied().unwrap_or(false)
    }

    #[inline]
    pub fn allowed_sides_for_token(
        &self,
        world: &WorldState,
        snap: &DecodedPoolSnapshot,
        idx: usize,
    ) -> u64 {
        if world.is_xstock_held(snap, idx) {
            return 0;
        }
        let max_age = Duration::from_millis(world.cfg.risk.stale_valuation_ms);
        let base = if world.cfg.runtime.taker_side_controls {
            allowed_side_bits(
                world.cfg.find_token_by_address(&snap.tokens[idx].address),
                &world.signals,
                world.now,
                max_age,
            )
        } else {
            SIDES_BOTH
        };
        match self
            .allowed_sides_override
            .as_ref()
            .and_then(|v| v.get(idx))
        {
            Some(&override_bits) => base & (override_bits & SIDES_BOTH),
            None => base,
        }
    }

    #[inline]
    pub fn taker_sides_allowed(
        &self,
        world: &WorldState,
        snap: &DecodedPoolSnapshot,
        in_idx: usize,
        out_idx: usize,
    ) -> bool {
        let in_bits = self.allowed_sides_for_token(world, snap, in_idx);
        let out_bits = self.allowed_sides_for_token(world, snap, out_idx);
        (in_bits & SIDE_ASK) != 0 && (out_bits & SIDE_BID) != 0
    }
}

/// Decision returned by [`RiskPolicy::should_push_risk`] for Maker Lane 2 (`pushRiskParams`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RiskPushDecision {
    Skip,
    Push { reason: &'static str },
}

/// Unified Maker + Taker policy, risk, and wrapper sub-trait.
pub trait RiskPolicy: 'static {
    fn name(&self) -> &'static str;

    /// Returns the maker categories with missing exposure inputs.
    fn compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool> {
        let Some(snap) = world.pool() else {
            return Vec::new();
        };
        compute_compromised_categories_bound(
            &world.cfg,
            world.signal_bindings(),
            snap,
            &world.signals,
            world.now,
        )
    }

    /// Evaluates Maker Lane 1 prices, active flags, effective spreads, and side-enable bitmask.
    /// Automatically honors [`Self::compute_compromised_categories`] so custom category halts
    /// apply to maker quotes. Takers use the independent overlay below.
    fn evaluate_maker_prices(&mut self, world: &WorldState) -> Result<PricePlan> {
        let snap = world
            .pool()
            .ok_or_else(|| anyhow::anyhow!("pool snapshot unavailable"))?;
        let compromised = self.compute_compromised_categories(world);
        let mut plan = build_price_plan_bound(
            &world.cfg,
            world.signal_bindings(),
            snap,
            &world.signals,
            world.now,
            &compromised,
        )?;
        apply_xstock_holds_to_plan(world, snap, &mut plan);
        Ok(plan)
    }

    /// Evaluates Taker-side risk/edge/valuation/side controls from the same unified `&WorldState`.
    fn evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay {
        TakerPolicyOverlay::from_config(&world.cfg)
    }

    /// Decides whether Lane 2 (`pushRiskParams`) should be dispatched right now.
    fn should_push_risk(&mut self, world: &WorldState, periodic_due: bool) -> RiskPushDecision {
        default_should_push_risk(world, periodic_due)
    }

    /// Returns `true` if Lane 2 needs the async maintenance worker to read Neverland/Euler lending
    /// balances over RPC before building the payload. Custom policies tracking lending via
    /// execution events can return `false` for zero-RPC synchronous Lane 2 publication!
    fn needs_rpc_lending_for_risk(&self, world: &WorldState) -> bool {
        let Some(snap) = world.pool() else {
            return false;
        };
        matches!(
            world.cfg.risk.borrows_mode,
            BorrowsMode::Onchain | BorrowsMode::Both
        ) && ((world.cfg.risk.neverland_enabled && snap.neverland_provider != [0u8; 20])
            || (world.cfg.risk.euler_enabled && snap.euler_evc != [0u8; 20]))
    }

    /// Select the marks used to value auxiliary exposures in both risk builders.
    fn exposure_marks(&self, world: &WorldState, snap: &DecodedPoolSnapshot) -> Vec<Option<f64>> {
        let mut prices = world.live_token_prices_usd(snap);
        for (mark, tok) in prices.iter_mut().zip(&snap.tokens) {
            *mark = mark.or(tok.price_usd);
        }
        prices
    }
    /// Synchronous Lane 2 `RiskParamsInput` builder used when `needs_rpc_lending_for_risk` is false.
    fn build_risk_input_sync(
        &mut self,
        world: &WorldState,
        risk_sequence: u32,
    ) -> Result<RiskParamsInput> {
        let snap = world
            .pool()
            .ok_or_else(|| anyhow::anyhow!("pool snapshot unavailable"))?;
        let empty = HashMap::new();
        let shorts = snapshot_offchain_shorts(&world.cfg, snap, &world.signals, world.now)?;
        build_risk_input_from_slices(
            &world.cfg,
            snap,
            &self.exposure_marks(world, snap),
            &shorts,
            &empty,
            &empty,
            risk_sequence,
        )
    }

    /// Returns `true` when Lane 4 (`pushWrapperParams`) should be published.
    fn should_push_wrappers(&mut self, world: &WorldState) -> Result<bool> {
        let Some(snap) = world.pool() else {
            return Ok(false);
        };
        wrappers_need_publish(&world.cfg, snap)
    }

    /// Builds the Lane 4 `WrapperParamsInput` payload.
    fn build_wrapper_input(
        &mut self,
        world: &WorldState,
        wrapper_sequence: u32,
    ) -> Result<WrapperParamsInput> {
        let snap = world
            .pool()
            .ok_or_else(|| anyhow::anyhow!("pool snapshot unavailable"))?;
        build_wrapper_input(&world.cfg, snap, wrapper_sequence)
    }

    /// Optional lifecycle feedback hooks (~ns, `&mut self`).
    fn on_block(&mut self, _world: &WorldState) {}
    fn on_risk_confirmed(&mut self, _risk_seq: u32, _block_number: u64) {}
    fn on_wrappers_confirmed(&mut self, _wrapper_seq: u32, _block_number: u64) {}
}

/// Clears Maker bid/ask side bits and active flags for any rebasing xStock held out by an
/// imminent or unsynced issuer multiplier change.
///
/// Custom price-plan builders (for example strategies constructing a [`PricePlan`] via
/// [`crate::planning::build_price_plan_bound`] or custom logic) should call this helper after
/// finalizing per-token side choices and before submitting the plan:
///
/// ```no_run
/// # use carlo_bot::planning::PricePlan;
/// # use carlo_bot::world::WorldState;
/// # use carlo_core::snapshot::DecodedPoolSnapshot;
/// # fn apply(world: &WorldState, snap: &DecodedPoolSnapshot, mut plan: PricePlan) -> PricePlan {
/// use carlo_bot::strategy::risk::apply_xstock_holds_to_plan;
///
/// apply_xstock_holds_to_plan(world, snap, &mut plan);
/// # plan
/// # }
/// ```
#[inline]
pub fn apply_xstock_holds_to_plan(
    world: &WorldState,
    snap: &DecodedPoolSnapshot,
    plan: &mut PricePlan,
) {
    for i in 0..snap.token_count.min(plan.token_active.len()) {
        if world.is_xstock_held(snap, i) {
            plan.sides_mask &= !(3u64 << (i * 2));
            plan.token_active[i] = false;
        }
    }
}

/// Default Lane 2 push trigger rules (initial/generation readiness, post-capital refresh, offchain
/// hedge change, and periodic timer).
#[inline]
pub fn default_should_push_risk(world: &WorldState, periodic_due: bool) -> RiskPushDecision {
    let Some(snap) = world.pool() else {
        return RiskPushDecision::Skip;
    };
    if !snap.all_tokens_risk_ready() {
        return RiskPushDecision::Push {
            reason: "initial/generation",
        };
    }
    if world.publications.pending_capital_risk_refresh {
        return RiskPushDecision::Push {
            reason: "post_capital_refresh",
        };
    }
    if matches!(
        world.cfg.risk.borrows_mode,
        BorrowsMode::Offchain | BorrowsMode::Both
    ) {
        let cur_rev = world.signals.shorts_rev();
        if cur_rev != world.publications.last_risk_shorts_rev {
            return RiskPushDecision::Push {
                reason: "offchain_hedge_change",
            };
        }
    }
    if periodic_due {
        return RiskPushDecision::Push { reason: "periodic" };
    }
    RiskPushDecision::Skip
}

/// Built-in default risk & wrapper policy with fork-safe O(1) clean-wrapper caching keyed by
/// `(registry_generation, wrapper_sequence, active_proposal_key)` and cached signal-independent
/// Maker effective spreads keyed by `(registry_generation, risk_sequence, token_count, pair_masks)`.
#[derive(Default)]
pub struct DefaultRiskPolicy {
    clean_wrapper_key: Option<(u32, u32, ProposalKey)>,
    effective_spreads_key: Option<(u32, u32, usize, Word, Word, usize)>,
    effective_spreads_bps: Vec<f64>,
}

impl DefaultRiskPolicy {
    pub fn new() -> Self {
        Self::default()
    }
}

impl RiskPolicy for DefaultRiskPolicy {
    fn name(&self) -> &'static str {
        "default-risk-policy"
    }

    fn evaluate_maker_prices(&mut self, world: &WorldState) -> Result<PricePlan> {
        let snap = world
            .pool()
            .ok_or_else(|| anyhow::anyhow!("pool snapshot unavailable"))?;
        let key = (
            snap.registry_generation,
            snap.risk_sequence,
            snap.token_count,
            snap.pair_mask_0,
            snap.pair_mask_1,
            Arc::as_ptr(&world.cfg) as usize,
        );
        if self.effective_spreads_key != Some(key) {
            self.effective_spreads_bps = compute_effective_spreads_bps(&world.cfg, snap);
            self.effective_spreads_key = Some(key);
        }
        let compromised = self.compute_compromised_categories(world);
        let mut plan = build_price_plan_bound_with_spreads(
            &world.cfg,
            world.signal_bindings(),
            snap,
            &world.signals,
            world.now,
            &compromised,
            &self.effective_spreads_bps,
        )?;
        apply_xstock_holds_to_plan(world, snap, &mut plan);
        Ok(plan)
    }

    fn should_push_wrappers(&mut self, world: &WorldState) -> Result<bool> {
        let Some(node) = world.chain.active() else {
            return Ok(false);
        };
        let snap = &node.pool;
        if snap.token_count == 0 {
            return Ok(false);
        }
        let cache_key = (snap.registry_generation, snap.wrapper_sequence, node.key);
        if snap.all_tokens_wrapper_ready() && self.clean_wrapper_key == Some(cache_key) {
            return Ok(false);
        }
        let needed = wrappers_need_publish(&world.cfg, snap)?;
        if !needed {
            self.clean_wrapper_key = Some(cache_key);
        } else {
            self.clean_wrapper_key = None;
        }
        Ok(needed)
    }
}
