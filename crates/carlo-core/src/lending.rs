//! Pure deterministic Neverland & Euler borrow and collateral maintenance planner.
//!
//! Designed around strict safety invariants (inspired by production PropAMM lending automation,
//! without any proprietary alpha or strategy logic):
//! 1. **Liquidation protection first:** Critical/warning health or coverage triggers immediate
//!    idle-balance repayment and collateral top-up before any target adjustments.
//! 2. **Repay before borrow:** Excess debt repayments always precede collateral deposits and new borrows.
//! 3. **Never borrow against projected deposits:** Whenever a repay or collateral deposit is emitted,
//!    the planner stops the batch (`needs_resync = true`) so the executor re-reads pinned canonical
//!    onchain state before computing any borrow increase.
//! 4. **Ceiling rounding & cold-start reserve LTV/LT:** Uses exact integer ceiling math and falls
//!    back to the collateral reserve's own LTV/LT when account collateral is 0.
//! 5. **Protocol safety bounds:** Enforces reserve active/frozen/borrowingEnabled flags, Euler
//!    `borrowPaused`, available pool liquidity/vault cash, borrow/supply caps, `min_idle_collateral_usd`,
//!    and `type(uint256).max` dust-free full unwinds.

use crate::config::LendingConfig;
use crate::wire::Word;
use crate::wire::{mul_div_ceil_u128, mul_div_u128};

pub const BASE_UNIT_8: u128 = 100_000_000; // 1e8 Neverland / Aave V3 oracle base currency
pub const WAD_18: u128 = 1_000_000_000_000_000_000;
const BPS_DENOM: u128 = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LendingAmount {
    Exact(u128),
    /// `type(uint256).max` for dust-free full repayment or full collateral withdrawal.
    Max,
}

impl LendingAmount {
    pub fn to_word(self) -> Word {
        match self {
            Self::Exact(v) => Word::from_u128(v),
            Self::Max => Word::max_u256(),
        }
    }
}

#[derive(Clone, Debug)]
pub struct NeverlandReserveState {
    pub asset: [u8; 20],
    pub symbol: String,
    pub decimals: u8,
    pub borrow_allowed_onchain: bool,
    pub is_active: bool,
    pub is_frozen: bool,
    pub borrowing_enabled: bool,
    /// 8-decimal oracle price from Neverland Oracle (`getNeverlandAssetPrice`).
    pub price_base: u128,
    pub current_variable_debt: u128,
    pub wallet_balance: u128,
    /// Available liquidity in the reserve (`asset.balanceOf(aToken)`).
    pub available_liquidity: u128,
    /// Total protocol debt (`variableDebt.totalSupply() + stableDebt.totalSupply()`).
    pub total_protocol_debt: u128,
    /// Raw token borrow cap (`borrowCapWhole * 10^decimals`; 0 means uncapped).
    pub borrow_cap_raw: u128,
    /// An omitted debt target leaves routine debt management inactive. Some(0.0) requests repayment.
    pub target_borrow_usd: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct NeverlandCollateralState {
    pub asset: [u8; 20],
    pub decimals: u8,
    pub price_base: u128,
    pub a_token_balance: u128,
    pub usage_as_collateral: bool,
    pub wallet_balance: u128,
    pub ltv_bps: u64,
    pub liquidation_threshold_bps: u64,
    pub is_active: bool,
    pub is_frozen: bool,
    /// Raw token supply cap (`supplyCapWhole * 10^decimals`; 0 means uncapped).
    pub supply_cap_raw: u128,
    pub total_a_token_supply: u128,
}

#[derive(Clone, Debug)]
pub struct NeverlandState {
    pub total_collateral_base: u128,
    pub total_debt_base: u128,
    pub available_borrows_base: u128,
    pub current_lt_bps: u64,
    pub account_ltv_bps: u64,
    pub health_factor_wad: u128,
    pub collateral: NeverlandCollateralState,
    pub reserves: Vec<NeverlandReserveState>,
}

#[derive(Clone, Debug)]
pub struct EulerVaultState {
    pub liability_vault: [u8; 20],
    pub collateral_vault: [u8; 20],
    pub collateral_asset: [u8; 20],
    pub collateral_decimals: u8,
    pub collateral_price_usd: f64,
    pub collateral_wallet_balance: u128,
    pub debt_asset: [u8; 20],
    pub debt_decimals: u8,
    pub debt_price_usd: f64,
    pub debt_wallet_balance: u128,
    pub vault_cash_available: u128,
    pub borrow_paused: bool,
    pub collateral_assets: u128,
    pub collateral_shares: u128,
    pub debt_assets: u128,
    pub collateral_value: u128,
    pub liability_value: u128,
    /// An omitted debt target leaves routine debt management inactive. Some(0.0) requests repayment.
    pub target_borrow_usd: Option<f64>,
    /// Borrow LTV for this liability/collateral vault pair, read at the snapshot block.
    pub borrow_ltv_bps: u16,
}

#[derive(Clone, Debug, Default)]
pub struct LendingSnapshot {
    pub neverland: Option<NeverlandState>,
    pub euler: Vec<EulerVaultState>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LendingAction {
    NeverlandRepayMany {
        assets: Vec<[u8; 20]>,
        amounts: Vec<LendingAmount>,
        reason: &'static str,
    },
    NeverlandSupplyCollateral {
        amount: u128,
        use_as_collateral: bool,
        reason: &'static str,
    },
    NeverlandWithdrawCollateral {
        amount: LendingAmount,
        reason: &'static str,
    },
    NeverlandBorrowMany {
        assets: Vec<[u8; 20]>,
        amounts: Vec<u128>,
        reason: &'static str,
    },
    EulerRepay {
        liability_vault: [u8; 20],
        amount: LendingAmount,
        reason: &'static str,
    },
    EulerDepositCollateral {
        liability_vault: [u8; 20],
        amount: u128,
        enable_account: bool,
        reason: &'static str,
    },
    EulerWithdrawCollateral {
        liability_vault: [u8; 20],
        amount: LendingAmount,
        reason: &'static str,
    },
    EulerBorrow {
        liability_vault: [u8; 20],
        amount: u128,
        reason: &'static str,
    },
}

#[derive(Clone, Debug, Default)]
pub struct LendingPlan {
    /// Ordered actions to execute in this pass.
    pub actions: Vec<LendingAction>,
    /// True when the executor MUST re-read pinned canonical state before planning a follow-up pass
    /// (e.g. after a repay, collateral top-up, or cross-venue donor withdrawal).
    pub needs_resync_followup: bool,
}

/// Computes the next safe maintenance step(s) from a pinned canonical onchain lending snapshot.
/// Returns at most one logical phase per pass so repays and collateral moves ALWAYS settle and
/// get re-verified onchain before any subsequent borrow increase is computed.
pub fn plan_lending_step(cfg: &LendingConfig, snap: &LendingSnapshot) -> LendingPlan {
    plan_lending_step_inner(cfg, snap, false)
}

/// Protective-only variant used while the pool is `paused`: permits emergency repays, target debt
/// unwinds, and health-restoring collateral top-ups, while strictly refusing new borrows or excess
/// collateral withdrawals.
pub fn plan_lending_protective_step(cfg: &LendingConfig, snap: &LendingSnapshot) -> LendingPlan {
    plan_lending_step_inner(cfg, snap, true)
}

fn plan_lending_step_inner(
    cfg: &LendingConfig,
    snap: &LendingSnapshot,
    protective_only: bool,
) -> LendingPlan {
    if !cfg.enabled {
        return LendingPlan::default();
    }

    // -------------------------------------------------------------------------
    // Phase 1: Emergency liquidation protection (Neverland <= critical OR Euler <= critical)
    // -------------------------------------------------------------------------
    if cfg.neverland.enabled
        && let Some(nv) = snap.neverland.as_ref()
            && let Some(plan) = plan_neverland_emergency(cfg, nv, &snap.euler) {
                return plan;
            }
    if cfg.euler.enabled {
        for (idx, v) in snap.euler.iter().enumerate() {
            if let Some(plan) = plan_euler_emergency(cfg, v, idx, snap) {
                return plan;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Phase 2: Target debt repayments (ALWAYS execute repayments before deposits/borrows)
    // -------------------------------------------------------------------------
    let mut repay_actions = Vec::new();
    if cfg.neverland.enabled
        && let Some(nv) = snap.neverland.as_ref()
            && let Some(act) = plan_neverland_target_repays(cfg, nv) {
                repay_actions.push(act);
            }
    if cfg.euler.enabled {
        for v in &snap.euler {
            if let Some(act) = plan_euler_target_repay(cfg, v) {
                repay_actions.push(act);
            }
        }
    }
    if !repay_actions.is_empty() {
        return LendingPlan {
            actions: repay_actions,
            needs_resync_followup: true,
        };
    }

    // -------------------------------------------------------------------------
    // Phase 3: Warning-tier & pre-borrow collateral top-ups (including cross-venue reallocation)
    // -------------------------------------------------------------------------
    if cfg.neverland.enabled
        && let Some(nv) = snap.neverland.as_ref()
            && let Some(plan) = plan_neverland_collateral_topup(cfg, nv, &snap.euler, protective_only) {
                return plan;
            }
    if cfg.euler.enabled {
        for (idx, v) in snap.euler.iter().enumerate() {
            if let Some(plan) = plan_euler_collateral_topup(cfg, v, idx, snap, protective_only) {
                return plan;
            }
        }
    }

    if protective_only {
        return LendingPlan::default();
    }

    // -------------------------------------------------------------------------
    // Phase 4: Target borrow increases (strictly bounded by LIVE confirmed onchain headroom!)
    // -------------------------------------------------------------------------
    let mut borrow_actions = Vec::new();
    if cfg.neverland.enabled
        && let Some(nv) = snap.neverland.as_ref()
            && let Some(act) = plan_neverland_target_borrows(cfg, nv) {
                borrow_actions.push(act);
            }
    if cfg.euler.enabled {
        for v in &snap.euler {
            if let Some(act) = plan_euler_target_borrow(cfg, v) {
                borrow_actions.push(act);
            }
        }
    }
    if !borrow_actions.is_empty() {
        return LendingPlan {
            actions: borrow_actions,
            needs_resync_followup: true,
        };
    }

    // -------------------------------------------------------------------------
    // Phase 5: Excess collateral withdrawal back to PropAMM (frees inventory for quoting)
    // -------------------------------------------------------------------------
    if cfg.allow_excess_collateral_withdraw {
        if cfg.neverland.enabled
            && let Some(nv) = snap.neverland.as_ref()
                && let Some(act) = plan_neverland_excess_withdraw(cfg, nv) {
                    return LendingPlan {
                        actions: vec![act],
                        needs_resync_followup: false,
                    };
                }
        if cfg.euler.enabled {
            for v in &snap.euler {
                if let Some(act) = plan_euler_excess_withdraw(cfg, v) {
                    return LendingPlan {
                        actions: vec![act],
                        needs_resync_followup: false,
                    };
                }
            }
        }
    }

    LendingPlan::default()
}

// =============================================================================
// Neverland Planning Logic
// =============================================================================

fn neverland_effective_ltv_lt(nv: &NeverlandState) -> (u64, u64) {
    let ltv = if nv.total_collateral_base > 0 && nv.account_ltv_bps > 0 {
        nv.account_ltv_bps
    } else {
        nv.collateral.ltv_bps
    };
    let lt = if nv.total_collateral_base > 0 && nv.current_lt_bps > 0 {
        nv.current_lt_bps
    } else {
        nv.collateral.liquidation_threshold_bps
    };
    (ltv, lt)
}

fn neverland_health_factor(nv: &NeverlandState) -> f64 {
    if nv.total_debt_base == 0 || nv.health_factor_wad == u128::MAX {
        f64::INFINITY
    } else {
        (nv.health_factor_wad as f64) / (WAD_18 as f64)
    }
}

fn plan_neverland_emergency(
    cfg: &LendingConfig,
    nv: &NeverlandState,
    euler_vaults: &[EulerVaultState],
) -> Option<LendingPlan> {
    if nv.total_debt_base == 0 {
        return None;
    }
    let hf = neverland_health_factor(nv);
    if hf > cfg.neverland.critical_health_factor {
        return None;
    }
    let (_, lt_bps) = neverland_effective_ltv_lt(nv);
    if lt_bps == 0 {
        return None;
    }
    // How much debt (in 8-dec base currency) must be repaid to restore warning_health_factor?
    let warn_hf_bps = f64_to_bps(cfg.neverland.warning_health_factor);
    let max_debt_base = mul_div_floor(nv.total_collateral_base, u128::from(lt_bps), warn_hf_bps);
    let need_repay_base = nv.total_debt_base.saturating_sub(max_debt_base);

    // 1. Repay using idle PropAMM debt-token balances first (prioritizing largest wallet USD balance).
    if need_repay_base > 0 {
        let mut candidates: Vec<(&NeverlandReserveState, u128)> = nv
            .reserves
            .iter()
            .filter(|r| r.current_variable_debt > 0 && r.wallet_balance > 0 && r.price_base > 0)
            .map(|r| {
                let repayable_raw = r.current_variable_debt.min(r.wallet_balance);
                let repayable_base = raw_to_base(repayable_raw, r.decimals, r.price_base);
                (r, repayable_base)
            })
            .filter(|(_, b)| *b > 0)
            .collect();
        candidates.sort_by_key(|a| std::cmp::Reverse(a.1));

        let mut remaining_base = need_repay_base;
        let mut assets = Vec::new();
        let mut amounts = Vec::new();
        for (res, avail_base) in candidates {
            if remaining_base == 0 {
                break;
            }
            let take_base = remaining_base.min(avail_base);
            let want_raw = base_to_raw_ceil(take_base, res.decimals, res.price_base);
            let amt = choose_repay_amount(res.current_variable_debt, res.wallet_balance, want_raw, want_raw >= res.current_variable_debt);
            if !is_zero_amount(amt) {
                assets.push(res.asset);
                amounts.push(amt);
                remaining_base = remaining_base.saturating_sub(take_base);
            }
        }
        if !assets.is_empty() {
            return Some(LendingPlan {
                actions: vec![LendingAction::NeverlandRepayMany {
                    assets,
                    amounts,
                    reason: "neverland_critical_hf_repay",
                }],
                needs_resync_followup: true,
            });
        }
    }

    // Existing debt needs liquidation protection even with no borrowing capacity.
    let req_col_base = mul_div_ceil(
        nv.total_debt_base,
        f64_to_bps(cfg.neverland.target_health_factor),
        u128::from(lt_bps),
    );
    let add_base = req_col_base.saturating_sub(nv.total_collateral_base);
    if add_base > 0 && nv.collateral.is_active && !nv.collateral.is_frozen && nv.collateral.price_base > 0 {
        let want_raw = base_to_raw_ceil(add_base, nv.collateral.decimals, nv.collateral.price_base);
        let cap_headroom = supply_cap_headroom(&nv.collateral);
        let deposit = want_raw.min(nv.collateral.wallet_balance).min(cap_headroom);
        if deposit > 0 {
            return Some(LendingPlan {
                actions: vec![LendingAction::NeverlandSupplyCollateral {
                    amount: deposit,
                    use_as_collateral: true,
                    reason: "neverland_critical_hf_collateral",
                }],
                needs_resync_followup: true,
            });
        }
        // 3. Emergency cross-venue reallocation from an over-collateralized Euler vault!
        //    Phase 1 emergencies bypass routine `min_collateral_delta_usd` (`0.0`).
        if cfg.allow_cross_venue_reallocation && cap_headroom > 0 {
            let need_donor = want_raw.min(cap_headroom);
            if let Some(donor_act) = find_euler_collateral_donor(
                cfg,
                euler_vaults,
                None,
                nv.collateral.asset,
                need_donor,
                0.0,
                true,
            ) {
                return Some(LendingPlan {
                    actions: vec![donor_act],
                    needs_resync_followup: true,
                });
            }
        }
    }
    None
}

fn plan_neverland_target_repays(cfg: &LendingConfig, nv: &NeverlandState) -> Option<LendingAction> {
    let mut assets = Vec::new();
    let mut amounts = Vec::new();

    for res in &nv.reserves {
        if res.current_variable_debt == 0 || res.wallet_balance == 0 || res.price_base == 0 {
            continue;
        }
        let current_usd = base_to_usd(raw_to_base(
            res.current_variable_debt,
            res.decimals,
            res.price_base,
        ));
        let Some(target) = res.target_borrow_usd else {
            continue;
        };
        let full_unwind = target == 0.0;
        let excess_usd = current_usd - target;
        if !full_unwind && excess_usd < cfg.min_debt_delta_usd {
            continue;
        }
        if excess_usd <= 0.0 {
            continue;
        }
        let want_raw = if full_unwind {
            res.current_variable_debt
        } else {
            usd_to_raw_floor(excess_usd, res.decimals, res.price_base)
        };
        let amt = choose_repay_amount(res.current_variable_debt, res.wallet_balance, want_raw, full_unwind);
        if !is_zero_amount(amt) {
            assets.push(res.asset);
            amounts.push(amt);
        }
    }

    if assets.is_empty() {
        None
    } else {
        Some(LendingAction::NeverlandRepayMany {
            assets,
            amounts,
            reason: "neverland_target_repay",
        })
    }
}

fn neverland_desired_additional_debt_base(cfg: &LendingConfig, nv: &NeverlandState) -> u128 {
    let mut extra_base = 0u128;
    for res in &nv.reserves {
        if !res.borrow_allowed_onchain
            || !res.is_active
            || res.is_frozen
            || !res.borrowing_enabled
            || res.price_base == 0
            || res.target_borrow_usd.unwrap_or_default() <= 0.0
        {
            continue;
        }
        let cur_base = raw_to_base(res.current_variable_debt, res.decimals, res.price_base);
        let tgt_base = usd_to_base(res.target_borrow_usd.unwrap_or_default());
        let shortfall_base = tgt_base.saturating_sub(cur_base);
        if base_to_usd(shortfall_base) < cfg.min_debt_delta_usd {
            continue;
        }
        let max_raw = neverland_reserve_borrow_cap_and_liq(res);
        let max_base = raw_to_base(max_raw, res.decimals, res.price_base);
        extra_base = extra_base.saturating_add(shortfall_base.min(max_base));
    }
    extra_base
}

fn plan_neverland_collateral_topup(
    cfg: &LendingConfig,
    nv: &NeverlandState,
    euler_vaults: &[EulerVaultState],
    protective_only: bool,
) -> Option<LendingPlan> {
    if !nv.collateral.is_active || nv.collateral.is_frozen || nv.collateral.price_base == 0 {
        return None;
    }
    let hf = neverland_health_factor(nv);
    let desired_add_debt_base = if protective_only {
        0
    } else {
        neverland_desired_additional_debt_base(cfg, nv)
    };
    let projected_debt_base = nv.total_debt_base.saturating_add(desired_add_debt_base);

    // Only top up if either:
    // (a) existing debt is below warning_health_factor, OR
    // (b) a pending target borrow increase requires more collateral to stay >= target_health_factor & LTV headroom!
    let below_warning = nv.total_debt_base > 0 && hf <= cfg.neverland.warning_health_factor;
    if !below_warning && desired_add_debt_base == 0 {
        return None;
    }

    let req_col_base = if below_warning {
        let (_, lt) = neverland_effective_ltv_lt(nv);
        if lt == 0 {
            return None;
        }
        mul_div_ceil(
            nv.total_debt_base,
            f64_to_bps(cfg.neverland.target_health_factor),
            u128::from(lt),
        )
    } else {
        required_neverland_collateral_base(
            projected_debt_base,
            cfg.neverland.target_health_factor,
            cfg.borrow_headroom_buffer_bps,
            nv,
        )?
    };
    let add_base = req_col_base.saturating_sub(nv.total_collateral_base);
    if add_base == 0 {
        return None;
    }
    let add_usd = base_to_usd(add_base);
    if !below_warning && add_usd < cfg.min_collateral_delta_usd {
        return None;
    }

    let want_raw = base_to_raw_ceil(add_base, nv.collateral.decimals, nv.collateral.price_base);
    let min_idle_raw = usd_to_raw_ceil(cfg.min_idle_collateral_usd, nv.collateral.decimals, nv.collateral.price_base);
    let idle_spendable = nv.collateral.wallet_balance.saturating_sub(min_idle_raw);
    let cap_headroom = supply_cap_headroom(&nv.collateral);
    let deposit = want_raw.min(idle_spendable).min(cap_headroom);

    if deposit > 0 && (below_warning || base_to_usd(raw_to_base(deposit, nv.collateral.decimals, nv.collateral.price_base)) >= cfg.min_collateral_delta_usd) {
        return Some(LendingPlan {
            actions: vec![LendingAction::NeverlandSupplyCollateral {
                amount: deposit,
                use_as_collateral: true,
                reason: if below_warning {
                    "neverland_warning_hf_collateral"
                } else {
                    "neverland_pre_borrow_collateral"
                },
            }],
            needs_resync_followup: true,
        });
    }

    // Idle collateral is short -> try cross-venue reallocation from an over-collateralized Euler vault
    // sharing the exact same collateral asset (skipping donors with pending borrows of their own
    // so two venues never ping-pong collateral back and forth)!
    if cfg.allow_cross_venue_reallocation && cap_headroom > 0 {
        let shortfall_raw = want_raw.saturating_sub(idle_spendable).min(cap_headroom);
        if let Some(donor_act) = find_euler_collateral_donor(
            cfg,
            euler_vaults,
            None,
            nv.collateral.asset,
            shortfall_raw,
            cfg.min_collateral_delta_usd,
            false,
        ) {
            return Some(LendingPlan {
                actions: vec![donor_act],
                needs_resync_followup: true,
            });
        }
    }
    None
}

fn plan_neverland_target_borrows(cfg: &LendingConfig, nv: &NeverlandState) -> Option<LendingAction> {
    let hf = neverland_health_factor(nv);
    if nv.total_debt_base > 0 && hf <= cfg.neverland.hard_stop_health_factor {
        return None;
    }
    let (ltv_bps, lt_bps) = neverland_effective_ltv_lt(nv);
    if ltv_bps == 0 || lt_bps == 0 || nv.total_collateral_base == 0 {
        return None;
    }
    // Strict live onchain headroom:
    // 1. LTV cap with headroom buffer
    let ltv_cap_base = mul_div_floor(nv.total_collateral_base, u128::from(ltv_bps), BPS_DENOM)
        .saturating_sub(nv.total_debt_base);
    let raw_avail = nv.available_borrows_base.min(ltv_cap_base);
    let ltv_safe_add = mul_div_floor(
        raw_avail,
        BPS_DENOM.saturating_sub(u128::from(cfg.borrow_headroom_buffer_bps)),
        BPS_DENOM,
    );
    // 2. Never push post-borrow HF below warning_health_factor
    let warn_hf_bps = f64_to_bps(cfg.neverland.warning_health_factor);
    let max_debt_for_hf = mul_div_floor(nv.total_collateral_base, u128::from(lt_bps), warn_hf_bps);
    let hf_safe_add = max_debt_for_hf.saturating_sub(nv.total_debt_base);

    let mut remaining_headroom_base = ltv_safe_add.min(hf_safe_add);
    if remaining_headroom_base == 0 {
        return None;
    }

    let mut assets = Vec::new();
    let mut amounts = Vec::new();
    for res in &nv.reserves {
        if remaining_headroom_base == 0 {
            break;
        }
        if !res.borrow_allowed_onchain
            || !res.is_active
            || res.is_frozen
            || !res.borrowing_enabled
            || res.price_base == 0
            || res.target_borrow_usd.unwrap_or_default() <= 0.0
        {
            continue;
        }
        let cur_base = raw_to_base(res.current_variable_debt, res.decimals, res.price_base);
        let tgt_base = usd_to_base(res.target_borrow_usd.unwrap_or_default());
        let want_add_base = tgt_base
            .saturating_sub(cur_base)
            .min(remaining_headroom_base);
        if base_to_usd(want_add_base) < cfg.min_debt_delta_usd {
            continue;
        }
        let want_raw = base_to_raw_floor(want_add_base, res.decimals, res.price_base);
        let capped_raw = want_raw.min(neverland_reserve_borrow_cap_and_liq(res));
        let capped_base = raw_to_base(capped_raw, res.decimals, res.price_base);
        if capped_raw > 0 && base_to_usd(capped_base) >= cfg.min_debt_delta_usd {
            assets.push(res.asset);
            amounts.push(capped_raw);
            remaining_headroom_base = remaining_headroom_base.saturating_sub(capped_base);
        }
    }

    if assets.is_empty() {
        None
    } else {
        Some(LendingAction::NeverlandBorrowMany {
            assets,
            amounts,
            reason: "neverland_target_borrow",
        })
    }
}

// Collateral is shared across Neverland reserves. A target on another
// reserve does not authorize routine withdrawals against unmanaged debt.
fn managed_neverland_collateral(nv: &NeverlandState) -> bool {
    nv.reserves.iter().any(|r| r.target_borrow_usd.is_some())
        && !nv
            .reserves
            .iter()
            .any(|r| r.current_variable_debt > 0 && r.target_borrow_usd.is_none())
}

fn plan_neverland_excess_withdraw(
    cfg: &LendingConfig,
    nv: &NeverlandState,
) -> Option<LendingAction> {
    if nv.collateral.a_token_balance == 0 || nv.collateral.price_base == 0 {
        return None;
    }
    // Never withdraw while any reserve still wants to borrow more!
    if !managed_neverland_collateral(nv) || neverland_desired_additional_debt_base(cfg, nv) > 0 {
        return None;
    }
    let any_target_borrow = nv
        .reserves
        .iter()
        .any(|r| r.target_borrow_usd.unwrap_or_default() > 0.0);
    if nv.total_debt_base == 0 && !any_target_borrow {
        return Some(LendingAction::NeverlandWithdrawCollateral {
            amount: LendingAmount::Max,
            reason: "neverland_full_unwind_collateral",
        });
    }
    let excess_raw = neverland_excess_collateral_raw(cfg, nv);
    let excess_usd = base_to_usd(raw_to_base(excess_raw, nv.collateral.decimals, nv.collateral.price_base));
    if excess_raw > 0 && excess_usd >= cfg.min_collateral_delta_usd {
        Some(LendingAction::NeverlandWithdrawCollateral {
            amount: LendingAmount::Exact(excess_raw),
            reason: "neverland_excess_collateral_withdraw",
        })
    } else {
        None
    }
}

fn neverland_excess_collateral_raw(cfg: &LendingConfig, nv: &NeverlandState) -> u128 {
    if nv.collateral.a_token_balance == 0 || nv.collateral.price_base == 0 {
        return 0;
    }
    if nv.total_debt_base == 0 {
        let any_target = nv
            .reserves
            .iter()
            .any(|r| r.target_borrow_usd.unwrap_or_default() > 0.0);
        return if any_target {
            0
        } else {
            nv.collateral.a_token_balance
        };
    }
    let hf = neverland_health_factor(nv);
    if hf <= cfg.neverland.excess_withdraw_health_factor {
        return 0;
    }
    let Some(keep_base) = required_neverland_collateral_base(
        nv.total_debt_base,
        cfg.neverland.target_health_factor,
        cfg.borrow_headroom_buffer_bps,
        nv,
    ) else {
        return 0;
    };
    let surplus_base = nv.total_collateral_base.saturating_sub(keep_base);
    if surplus_base == 0 {
        return 0;
    }
    base_to_raw_floor(surplus_base, nv.collateral.decimals, nv.collateral.price_base)
        .min(nv.collateral.a_token_balance)
}

fn required_neverland_collateral_base(
    post_debt_base: u128,
    target_hf: f64,
    headroom_bps: u16,
    nv: &NeverlandState,
) -> Option<u128> {
    if post_debt_base == 0 {
        return Some(0);
    }
    let (ltv_bps, lt_bps) = neverland_effective_ltv_lt(nv);
    if ltv_bps == 0 || lt_bps == 0 {
        return None;
    }
    let eff_borrow_bps = mul_div_floor(
        u128::from(ltv_bps),
        BPS_DENOM.saturating_sub(u128::from(headroom_bps)),
        BPS_DENOM,
    );
    if eff_borrow_bps == 0 {
        return None;
    }
    let hf_bps = f64_to_bps(target_hf);
    let req_hf = mul_div_ceil(post_debt_base, hf_bps, u128::from(lt_bps));
    let req_ltv = mul_div_ceil(post_debt_base, BPS_DENOM, eff_borrow_bps);
    Some(req_hf.max(req_ltv))
}

fn neverland_reserve_borrow_cap_and_liq(res: &NeverlandReserveState) -> u128 {
    let cap_rem = if res.borrow_cap_raw > 0 {
        res.borrow_cap_raw.saturating_sub(res.total_protocol_debt)
    } else {
        u128::MAX
    };
    res.available_liquidity.min(cap_rem)
}

fn supply_cap_headroom(col: &NeverlandCollateralState) -> u128 {
    if col.supply_cap_raw > 0 {
        col.supply_cap_raw.saturating_sub(col.total_a_token_supply)
    } else {
        u128::MAX
    }
}

// =============================================================================
// Euler EVK Planning Logic
// =============================================================================

fn euler_coverage(v: &EulerVaultState) -> f64 {
    if v.liability_value == 0 {
        f64::INFINITY
    } else {
        (v.collateral_value as f64) / (v.liability_value as f64)
    }
}

fn plan_euler_emergency(
    cfg: &LendingConfig,
    v: &EulerVaultState,
    vault_idx: usize,
    snap: &LendingSnapshot,
) -> Option<LendingPlan> {
    if v.debt_assets == 0 || v.liability_value == 0 {
        return None;
    }
    let cov = euler_coverage(v);
    if cov > cfg.euler.critical_coverage {
        return None;
    }

    // 1. Repay debt from idle wallet balance to restore warning_coverage
    if v.debt_wallet_balance > 0 {
        let warn_bps = f64_to_bps(cfg.euler.warning_coverage);
        let max_liab = mul_div_floor(v.collateral_value, BPS_DENOM, warn_bps);
        let repay_liab = v.liability_value.saturating_sub(max_liab);
        if repay_liab > 0 {
            let want_raw = mul_div_ceil(v.debt_assets, repay_liab, v.liability_value);
            let amt = choose_repay_amount(
                v.debt_assets,
                v.debt_wallet_balance,
                want_raw,
                want_raw >= v.debt_assets,
            );
            if !is_zero_amount(amt) {
                return Some(LendingPlan {
                    actions: vec![LendingAction::EulerRepay {
                        liability_vault: v.liability_vault,
                        amount: amt,
                        reason: "euler_critical_coverage_repay",
                    }],
                    needs_resync_followup: true,
                });
            }
        }
    }

    // 2. Emergency collateral top-up (uses full idle balance to prevent liquidation!)
    let want_raw = euler_required_additional_collateral_raw(v, v.debt_assets, cfg.euler.target_coverage);
    if v.collateral_wallet_balance > 0 {
        let deposit = want_raw.min(v.collateral_wallet_balance);
        if deposit > 0 {
            return Some(LendingPlan {
                actions: vec![LendingAction::EulerDepositCollateral {
                    liability_vault: v.liability_vault,
                    amount: deposit,
                    enable_account: true,
                    reason: "euler_critical_coverage_collateral",
                }],
                needs_resync_followup: true,
            });
        }
    }
    // 3. Emergency cross-venue reallocation from Neverland or another Euler vault!
    if cfg.allow_cross_venue_reallocation && want_raw > 0 {
        if cfg.neverland.enabled
            && let Some(nv) = snap.neverland.as_ref()
            && nv.collateral.asset == v.collateral_asset
        {
            let donor_excess = neverland_excess_collateral_raw(cfg, nv);
            let take = want_raw.min(donor_excess);
            if take > 0 {
                let amt = if nv.total_debt_base == 0 && take >= nv.collateral.a_token_balance {
                    LendingAmount::Max
                } else {
                    LendingAmount::Exact(take)
                };
                return Some(LendingPlan {
                    actions: vec![LendingAction::NeverlandWithdrawCollateral {
                        amount: amt,
                        reason: "euler_critical_reallocate_from_neverland",
                    }],
                    needs_resync_followup: true,
                });
            }
        }
        if let Some(donor_act) = find_euler_collateral_donor(
            cfg,
            &snap.euler,
            Some(vault_idx),
            v.collateral_asset,
            want_raw,
            0.0,
            true,
        ) {
            return Some(LendingPlan {
                actions: vec![donor_act],
                needs_resync_followup: true,
            });
        }
    }
    None
}

fn plan_euler_target_repay(cfg: &LendingConfig, v: &EulerVaultState) -> Option<LendingAction> {
    if v.debt_assets == 0 || v.debt_wallet_balance == 0 || v.debt_price_usd <= 0.0 {
        return None;
    }
    let current_usd = raw_to_usd_f64(v.debt_assets, v.debt_decimals, v.debt_price_usd);
    let target = v.target_borrow_usd?;
    let full_unwind = target == 0.0;
    let excess_usd = current_usd - target;
    if !full_unwind && excess_usd < cfg.min_debt_delta_usd {
        return None;
    }
    if excess_usd <= 0.0 {
        return None;
    }
    let want_raw = if full_unwind {
        v.debt_assets
    } else {
        usd_to_raw_f64_floor(excess_usd, v.debt_decimals, v.debt_price_usd)
    };
    let amt = choose_repay_amount(v.debt_assets, v.debt_wallet_balance, want_raw, full_unwind);
    if is_zero_amount(amt) {
        None
    } else {
        Some(LendingAction::EulerRepay {
            liability_vault: v.liability_vault,
            amount: amt,
            reason: "euler_target_repay",
        })
    }
}

fn euler_desired_add_debt_raw(cfg: &LendingConfig, v: &EulerVaultState) -> u128 {
    if v.borrow_paused
        || v.target_borrow_usd.unwrap_or_default() <= 0.0
        || v.debt_price_usd <= 0.0
        || v.vault_cash_available == 0
    {
        return 0;
    }
    let cur_usd = raw_to_usd_f64(v.debt_assets, v.debt_decimals, v.debt_price_usd);
    let shortfall_usd = v.target_borrow_usd.unwrap_or_default() - cur_usd;
    if shortfall_usd < cfg.min_debt_delta_usd {
        return 0;
    }
    usd_to_raw_f64_floor(shortfall_usd, v.debt_decimals, v.debt_price_usd).min(v.vault_cash_available)
}

fn plan_euler_collateral_topup(
    cfg: &LendingConfig,
    v: &EulerVaultState,
    vault_idx: usize,
    snap: &LendingSnapshot,
    protective_only: bool,
) -> Option<LendingPlan> {
    if v.collateral_price_usd <= 0.0 {
        return None;
    }
    let cov = euler_coverage(v);
    let below_warning = v.debt_assets > 0 && cov <= cfg.euler.warning_coverage;
    let add_debt_raw = if protective_only {
        0
    } else {
        euler_desired_add_debt_raw(cfg, v)
    };
    if !below_warning && add_debt_raw == 0 {
        return None;
    }
    let post_debt_raw = v.debt_assets.saturating_add(add_debt_raw);
    let want_raw = euler_required_additional_collateral_raw(v, post_debt_raw, cfg.euler.target_coverage);
    if want_raw == 0 {
        return None;
    }
    let want_usd = raw_to_usd_f64(want_raw, v.collateral_decimals, v.collateral_price_usd);
    if !below_warning && want_usd < cfg.min_collateral_delta_usd {
        return None;
    }

    let min_idle_raw = usd_to_raw_f64_ceil(cfg.min_idle_collateral_usd, v.collateral_decimals, v.collateral_price_usd);
    let idle_spendable = v.collateral_wallet_balance.saturating_sub(min_idle_raw);
    let deposit = want_raw.min(idle_spendable);
    let deposit_usd = raw_to_usd_f64(deposit, v.collateral_decimals, v.collateral_price_usd);

    if deposit > 0 && (below_warning || deposit_usd >= cfg.min_collateral_delta_usd) {
        return Some(LendingPlan {
            actions: vec![LendingAction::EulerDepositCollateral {
                liability_vault: v.liability_vault,
                amount: deposit,
                enable_account: true,
                reason: if below_warning {
                    "euler_warning_coverage_collateral"
                } else {
                    "euler_pre_borrow_collateral"
                },
            }],
            needs_resync_followup: true,
        });
    }

    // Idle collateral short -> try cross-venue reallocation from Neverland or another Euler vault
    // (skipping donors that themselves have pending target borrows so venues never ping-pong)!
    if cfg.allow_cross_venue_reallocation {
        let shortfall_raw = want_raw.saturating_sub(idle_spendable);
        if cfg.neverland.enabled
            && let Some(nv) = snap.neverland.as_ref()
            && nv.collateral.asset == v.collateral_asset
            && managed_neverland_collateral(nv)
            && neverland_desired_additional_debt_base(cfg, nv) == 0
        {
            let donor_excess = neverland_excess_collateral_raw(cfg, nv);
            let take = shortfall_raw.min(donor_excess);
            let take_usd = raw_to_usd_f64(take, v.collateral_decimals, v.collateral_price_usd);
            if take > 0 && take_usd >= cfg.min_collateral_delta_usd {
                let amt = if nv.total_debt_base == 0 && take >= nv.collateral.a_token_balance {
                    LendingAmount::Max
                } else {
                    LendingAmount::Exact(take)
                };
                return Some(LendingPlan {
                    actions: vec![LendingAction::NeverlandWithdrawCollateral {
                        amount: amt,
                        reason: "cross_venue_reallocate_to_euler",
                    }],
                    needs_resync_followup: true,
                });
            }
        }
        if let Some(donor_act) = find_euler_collateral_donor(
            cfg,
            &snap.euler,
            Some(vault_idx),
            v.collateral_asset,
            shortfall_raw,
            cfg.min_collateral_delta_usd,
            false,
        ) {
            return Some(LendingPlan {
                actions: vec![donor_act],
                needs_resync_followup: true,
            });
        }
    }
    None
}

fn plan_euler_target_borrow(cfg: &LendingConfig, v: &EulerVaultState) -> Option<LendingAction> {
    if v.borrow_paused || v.collateral_assets == 0 || v.collateral_value == 0 {
        return None;
    }
    let cov = euler_coverage(v);
    if v.debt_assets > 0 && cov <= cfg.euler.hard_stop_coverage {
        return None;
    }
    let want_add_raw = euler_desired_add_debt_raw(cfg, v);
    if want_add_raw == 0 {
        return None;
    }

    // Strict live onchain headroom: post-borrow coverage MUST remain >= warning_coverage!
    let warn_bps = f64_to_bps(cfg.euler.warning_coverage);
    let max_liab_value = mul_div_floor(v.collateral_value, BPS_DENOM, warn_bps);
    let safe_add_liab_value = max_liab_value.saturating_sub(v.liability_value);
    if safe_add_liab_value == 0 {
        return None;
    }

    let safe_add_raw = if v.debt_assets > 0 && v.liability_value > 0 {
        // Unit-of-account invariant linear scaling from live `liability_value / debt_assets`!
        mul_div_floor(v.debt_assets, safe_add_liab_value, v.liability_value)
    } else {
        // First borrow uses the vault’s LTV for the selected collateral.
        let col_usd = raw_to_usd_f64(
            v.collateral_assets,
            v.collateral_decimals,
            v.collateral_price_usd,
        );
        let safe_usd =
            col_usd * (f64::from(v.borrow_ltv_bps) / 10_000.) / cfg.euler.warning_coverage;
        usd_to_raw_f64_floor(safe_usd, v.debt_decimals, v.debt_price_usd)
    };

    let borrow_raw = want_add_raw.min(safe_add_raw).min(v.vault_cash_available);
    let borrow_usd = raw_to_usd_f64(borrow_raw, v.debt_decimals, v.debt_price_usd);
    if borrow_raw > 0 && borrow_usd >= cfg.min_debt_delta_usd {
        Some(LendingAction::EulerBorrow {
            liability_vault: v.liability_vault,
            amount: borrow_raw,
            reason: "euler_target_borrow",
        })
    } else {
        None
    }
}

fn plan_euler_excess_withdraw(cfg: &LendingConfig, v: &EulerVaultState) -> Option<LendingAction> {
    if v.collateral_shares == 0 || v.collateral_assets == 0 {
        return None;
    }
    if euler_desired_add_debt_raw(cfg, v) > 0 {
        return None;
    }
    v.target_borrow_usd?;
    if v.debt_assets == 0 && v.target_borrow_usd == Some(0.0) {
        return Some(LendingAction::EulerWithdrawCollateral {
            liability_vault: v.liability_vault,
            amount: LendingAmount::Max,
            reason: "euler_full_unwind_collateral",
        });
    }
    let excess_raw = euler_excess_collateral_raw(cfg, v);
    let excess_usd = raw_to_usd_f64(excess_raw, v.collateral_decimals, v.collateral_price_usd);
    if excess_raw > 0 && excess_usd >= cfg.min_collateral_delta_usd {
        Some(LendingAction::EulerWithdrawCollateral {
            liability_vault: v.liability_vault,
            amount: LendingAmount::Exact(excess_raw),
            reason: "euler_excess_collateral_withdraw",
        })
    } else {
        None
    }
}

fn euler_excess_collateral_raw(cfg: &LendingConfig, v: &EulerVaultState) -> u128 {
    if v.collateral_shares == 0 || v.collateral_assets == 0 {
        return 0;
    }
    if v.debt_assets == 0 {
        return if v.target_borrow_usd.unwrap_or_default() > 0.0 {
            0
        } else {
            v.collateral_assets
        };
    }
    let cov = euler_coverage(v);
    if cov <= cfg.euler.excess_withdraw_coverage || v.collateral_value == 0 {
        return 0;
    }
    let target_bps = f64_to_bps(cfg.euler.target_coverage);
    let keep_col_val = mul_div_ceil(v.liability_value, target_bps, BPS_DENOM);
    let surplus_val = v.collateral_value.saturating_sub(keep_col_val);
    if surplus_val == 0 {
        return 0;
    }
    mul_div_floor(v.collateral_assets, surplus_val, v.collateral_value).min(v.collateral_assets)
}

fn find_euler_collateral_donor(
    cfg: &LendingConfig,
    vaults: &[EulerVaultState],
    exclude_idx: Option<usize>,
    collateral_asset: [u8; 20],
    need_raw: u128,
    min_delta_usd: f64,
    allow_donor_with_pending_borrow: bool,
) -> Option<LendingAction> {
    if need_raw == 0 {
        return None;
    }
    for (i, donor) in vaults.iter().enumerate() {
        if exclude_idx == Some(i) || donor.collateral_asset != collateral_asset {
            continue;
        }
        if !allow_donor_with_pending_borrow
            && (donor.target_borrow_usd.is_none() || euler_desired_add_debt_raw(cfg, donor) > 0)
        {
            continue;
        }
        let excess = euler_excess_collateral_raw(cfg, donor);
        let take = need_raw.min(excess);
        let take_usd = raw_to_usd_f64(take, donor.collateral_decimals, donor.collateral_price_usd);
        if take > 0 && take_usd >= min_delta_usd {
            let amt = if donor.debt_assets == 0
                && donor.target_borrow_usd.unwrap_or_default() <= 0.0
                && take >= donor.collateral_assets
            {
                LendingAmount::Max
            } else {
                LendingAmount::Exact(take)
            };
            return Some(LendingAction::EulerWithdrawCollateral {
                liability_vault: donor.liability_vault,
                amount: amt,
                reason: "cross_venue_reallocate_from_euler",
            });
        }
    }
    None
}

fn euler_required_additional_collateral_raw(
    v: &EulerVaultState,
    post_debt_raw: u128,
    target_coverage: f64,
) -> u128 {
    if post_debt_raw == 0 || v.collateral_price_usd <= 0.0 {
        return 0;
    }
    // If both live collateral_value and liability_value are positive, compute exact unit-of-account-
    // invariant required collateral assets via ceiling math!
    if v.collateral_assets > 0 && v.collateral_value > 0 && v.debt_assets > 0 && v.liability_value > 0 {
        let post_liab_val = mul_div_ceil(v.liability_value, post_debt_raw, v.debt_assets);
        let target_bps = f64_to_bps(target_coverage);
        let req_col_val = mul_div_ceil(post_liab_val, target_bps, BPS_DENOM);
        if req_col_val <= v.collateral_value {
            return 0;
        }
        let add_col_val = req_col_val - v.collateral_value;
        return mul_div_ceil(v.collateral_assets, add_col_val, v.collateral_value);
    }
    if v.borrow_ltv_bps == 0 || v.debt_price_usd <= 0.0 {
        return 0;
    }
    let post_debt_usd = raw_to_usd_f64(post_debt_raw, v.debt_decimals, v.debt_price_usd);
    let req_col_usd = post_debt_usd * target_coverage / (f64::from(v.borrow_ltv_bps) / 10_000.);
    let cur_col_usd = raw_to_usd_f64(
        v.collateral_assets,
        v.collateral_decimals,
        v.collateral_price_usd,
    );
    if req_col_usd <= cur_col_usd {
        return 0;
    }
    usd_to_raw_f64_ceil(req_col_usd - cur_col_usd, v.collateral_decimals, v.collateral_price_usd)
}

// =============================================================================
// Exact Integer & Dust-Safe Arithmetic Helpers
// =============================================================================

/// Full repayment is clamped to the debt and wallet by PropAMMLending.
fn choose_repay_amount(
    current_debt: u128,
    wallet_balance: u128,
    want_raw: u128,
    full_unwind: bool,
) -> LendingAmount {
    if current_debt == 0 || wallet_balance == 0 || want_raw == 0 {
        return LendingAmount::Exact(0);
    }
    if full_unwind {
        return LendingAmount::Max;
    }
    LendingAmount::Exact(want_raw.min(current_debt).min(wallet_balance))
}

fn is_zero_amount(amt: LendingAmount) -> bool {
    matches!(amt, LendingAmount::Exact(0))
}

fn f64_to_bps(v: f64) -> u128 {
    (v * (BPS_DENOM as f64)).ceil().max(1.0) as u128
}

fn pow10_u128(decimals: u8) -> u128 {
    10u128.pow(u32::from(decimals))
}

fn mul_div_floor(a: u128, b: u128, denom: u128) -> u128 {
    mul_div_u128(a, b, denom)
}

fn mul_div_ceil(a: u128, b: u128, denom: u128) -> u128 {
    mul_div_ceil_u128(a, b, denom)
}

fn raw_to_base(raw: u128, decimals: u8, price_base: u128) -> u128 {
    mul_div_floor(raw, price_base, pow10_u128(decimals))
}

fn base_to_raw_floor(base: u128, decimals: u8, price_base: u128) -> u128 {
    mul_div_floor(base, pow10_u128(decimals), price_base)
}

fn base_to_raw_ceil(base: u128, decimals: u8, price_base: u128) -> u128 {
    mul_div_ceil(base, pow10_u128(decimals), price_base)
}

fn base_to_usd(base: u128) -> f64 {
    (base as f64) / (BASE_UNIT_8 as f64)
}

fn usd_to_base(usd: f64) -> u128 {
    if !usd.is_finite() || usd <= 0.0 {
        0
    } else {
        (usd * (BASE_UNIT_8 as f64)).round() as u128
    }
}

fn usd_to_raw_floor(usd: f64, decimals: u8, price_base: u128) -> u128 {
    base_to_raw_floor(usd_to_base(usd), decimals, price_base)
}

fn usd_to_raw_ceil(usd: f64, decimals: u8, price_base: u128) -> u128 {
    base_to_raw_ceil(usd_to_base(usd), decimals, price_base)
}

fn raw_to_usd_f64(raw: u128, decimals: u8, price_usd: f64) -> f64 {
    if raw == 0 || !price_usd.is_finite() || price_usd <= 0.0 {
        0.0
    } else {
        (raw as f64) / (pow10_u128(decimals) as f64) * price_usd
    }
}

fn usd_to_raw_f64_floor(usd: f64, decimals: u8, price_usd: f64) -> u128 {
    if !usd.is_finite() || usd <= 0.0 || !price_usd.is_finite() || price_usd <= 0.0 {
        0
    } else {
        ((usd / price_usd) * (pow10_u128(decimals) as f64)).floor() as u128
    }
}

fn usd_to_raw_f64_ceil(usd: f64, decimals: u8, price_usd: f64) -> u128 {
    if !usd.is_finite() || usd <= 0.0 || !price_usd.is_finite() || price_usd <= 0.0 {
        0
    } else {
        ((usd / price_usd) * (pow10_u128(decimals) as f64)).ceil() as u128
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enabled_cfg() -> LendingConfig {
        let mut cfg = LendingConfig {
            enabled: true,
            min_idle_collateral_usd: 5_000.0,
            min_debt_delta_usd: 100.0,
            min_collateral_delta_usd: 250.0,
            ..Default::default()
        };
        cfg.neverland.enabled = true;
        cfg.euler.enabled = true;
        cfg
    }

    fn base_neverland() -> NeverlandState {
        NeverlandState {
            total_collateral_base: 0,
            total_debt_base: 0,
            available_borrows_base: 0,
            current_lt_bps: 0, // cold-start account: 0 until first deposit!
            account_ltv_bps: 0,
            health_factor_wad: u128::MAX,
            collateral: NeverlandCollateralState {
                asset: [0x01; 20],
                decimals: 6,
                price_base: BASE_UNIT_8, // $1 USDC
                a_token_balance: 0,
                usage_as_collateral: true,
                wallet_balance: 100_000_000_000, // $100k USDC idle
                ltv_bps: 8000,
                liquidation_threshold_bps: 8500,
                is_active: true,
                is_frozen: false,
                supply_cap_raw: 0,
                total_a_token_supply: 0,
            },
            reserves: vec![NeverlandReserveState {
                asset: [0x02; 20],
                symbol: "WETH".into(),
                decimals: 18,
                borrow_allowed_onchain: true,
                is_active: true,
                is_frozen: false,
                borrowing_enabled: true,
                price_base: 2_000 * BASE_UNIT_8, // $2000 WETH
                current_variable_debt: 0,
                wallet_balance: 0,
                available_liquidity: 1_000 * WAD_18,
                total_protocol_debt: 0,
                borrow_cap_raw: 0,
                target_borrow_usd: Some(10_000.0),
            }],
        }
    }

    #[test]
    fn cold_start_neverland_deposits_collateral_first_and_requires_resync_before_borrow() {
        let cfg = enabled_cfg();
        let nv = base_neverland();
        let plan = plan_lending_step(&cfg, &LendingSnapshot { neverland: Some(nv), euler: vec![] });

        // Must deposit collateral using reserve's own LT=8500 / LTV=8000 (NOT panic on 0 account LTV!)
        // and MUST NOT emit a borrow in the same pass!
        assert!(plan.needs_resync_followup);
        assert_eq!(plan.actions.len(), 1);
        match &plan.actions[0] {
            LendingAction::NeverlandSupplyCollateral { amount, use_as_collateral, .. } => {
                assert!(*use_as_collateral);
                // Required for $10k debt at HF=1.60, LT=0.85 -> ceil(10000 * 16000 / 8500) = $18,823.529412 USDC!
                assert_eq!(*amount, 18_823_529_412);
            }
            other => panic!("expected collateral supply, got {other:?}"),
        }
    }

    #[test]
    fn critical_health_factor_repays_before_any_borrow_or_deposit() {
        let cfg = enabled_cfg();
        let mut nv = base_neverland();
        nv.total_collateral_base = 15_000 * BASE_UNIT_8;
        nv.total_debt_base = 10_500 * BASE_UNIT_8;
        nv.current_lt_bps = 8500;
        nv.account_ltv_bps = 8000;
        // HF = 15000 * 0.85 / 10500 = 1.214 <= critical (1.30)
        nv.health_factor_wad = 1_214_285_714_285_714_285;
        nv.reserves[0].current_variable_debt = 5_250_000_000_000_000_000; // 5.25 WETH = $10,500
        nv.reserves[0].wallet_balance = 2 * WAD_18; // 2 WETH idle in PropAMM
        nv.reserves[0].target_borrow_usd = Some(20_000.0); // even if operator wants MORE borrow!

        let plan = plan_lending_step(&cfg, &LendingSnapshot { neverland: Some(nv), euler: vec![] });
        assert!(plan.needs_resync_followup);
        assert_eq!(plan.actions.len(), 1);
        assert!(matches!(
            &plan.actions[0],
            LendingAction::NeverlandRepayMany { reason: "neverland_critical_hf_repay", .. }
        ));
    }

    #[test]
    fn neverland_borrow_caps_to_liquidity_and_borrow_cap_and_respects_frozen() {
        let cfg = enabled_cfg();
        let mut nv = base_neverland();
        nv.total_collateral_base = 50_000 * BASE_UNIT_8;
        nv.available_borrows_base = 40_000 * BASE_UNIT_8;
        nv.current_lt_bps = 8500;
        nv.account_ltv_bps = 8000;
        nv.reserves[0].target_borrow_usd = Some(20_000.0); // wants 10 WETH
        nv.reserves[0].available_liquidity = 3 * WAD_18; // only 3 WETH available in pool!
        nv.reserves[0].borrow_cap_raw = 100 * WAD_18;
        nv.reserves[0].total_protocol_debt = 98 * WAD_18; // only 2 WETH left under borrow cap!

        let plan = plan_lending_step(&cfg, &LendingSnapshot { neverland: Some(nv.clone()), euler: vec![] });
        match &plan.actions[0] {
            LendingAction::NeverlandBorrowMany { amounts, .. } => {
                assert_eq!(amounts[0], 2 * WAD_18, "must cap strictly to min(liquidity=3, borrowCapRem=2)");
            }
            other => panic!("expected borrow, got {other:?}"),
        }

        // Frozen reserve produces NO borrow action!
        nv.reserves[0].is_frozen = true;
        let frozen_plan = plan_lending_step(&cfg, &LendingSnapshot { neverland: Some(nv), euler: vec![] });
        assert!(frozen_plan.actions.is_empty());
    }

    #[test]
    fn euler_paused_blocks_borrow_but_allows_dust_free_full_unwind() {
        let cfg = enabled_cfg();
        let vault = EulerVaultState {
            borrow_ltv_bps: 7000,
            liability_vault: [0xaa; 20],
            collateral_vault: [0xbb; 20],
            collateral_asset: [0x01; 20],
            collateral_decimals: 6,
            collateral_price_usd: 1.0,
            collateral_wallet_balance: 50_000_000_000,
            debt_asset: [0x02; 20],
            debt_decimals: 18,
            debt_price_usd: 2_000.0,
            debt_wallet_balance: 2 * WAD_18, // Exact balance suffices for an authorized full repayment.
            vault_cash_available: 100 * WAD_18,
            borrow_paused: true,
            collateral_assets: 10_000_000_000,
            collateral_shares: 10_000_000_000,
            debt_assets: 2 * WAD_18,
            collateral_value: 6_400 * WAD_18, // 1.60x coverage (between target 1.50 and excess 1.85)
            liability_value: 4_000 * WAD_18,
            target_borrow_usd: Some(10_000.0), // wants more borrow, but borrow_paused!
        };

        // While paused with target > current, MUST NOT borrow!
        let p_paused = plan_lending_step(&cfg, &LendingSnapshot { neverland: None, euler: vec![vault.clone()] });
        assert!(p_paused.actions.is_empty());

        // Even with excess collateral (> 1.85x), paused vault only frees excess collateral and NEVER borrows!
        let mut paused_excess = vault.clone();
        paused_excess.collateral_value = 8_000 * WAD_18; // 2.00x coverage > 1.85x
        let p_excess = plan_lending_step(&cfg, &LendingSnapshot { neverland: None, euler: vec![paused_excess] });
        assert!(matches!(
            p_excess.actions.as_slice(),
            [LendingAction::EulerWithdrawCollateral { reason: "euler_excess_collateral_withdraw", .. }]
        ));

        let mut unmanaged = vault.clone();
        unmanaged.target_borrow_usd = None;
        let unchanged = plan_lending_step(
            &cfg,
            &LendingSnapshot {
                neverland: None,
                euler: vec![unmanaged],
            },
        );
        assert!(unchanged.actions.is_empty());
        assert_eq!(choose_repay_amount(100, 100, 100, true), LendingAmount::Max);
        assert_eq!(
            choose_repay_amount(100, 0, 100, true),
            LendingAmount::Exact(0)
        );
        assert_eq!(
            choose_repay_amount(100, 90, 60, false),
            LendingAmount::Exact(60)
        );
        // An explicit zero authorizes full repayment.
        let mut unwind = vault.clone();
        unwind.target_borrow_usd = Some(0.0);
        let p_repay = plan_lending_step(
            &cfg,
            &LendingSnapshot {
                neverland: None,
                euler: vec![unwind.clone()],
            },
        );
        assert_eq!(
            p_repay.actions,
            vec![LendingAction::EulerRepay {
                liability_vault: [0xaa; 20],
                amount: LendingAmount::Max,
                reason: "euler_target_repay",
            }]
        );

        // Once debt is 0, withdraws ALL collateral shares using Max!
        unwind.debt_assets = 0;
        unwind.liability_value = 0;
        let p_col = plan_lending_step(&cfg, &LendingSnapshot { neverland: None, euler: vec![unwind] });
        assert_eq!(
            p_col.actions,
            vec![LendingAction::EulerWithdrawCollateral {
                liability_vault: [0xaa; 20],
                amount: LendingAmount::Max,
                reason: "euler_full_unwind_collateral",
            }]
        );
    }

    #[test]
    fn cross_venue_reallocation_withdraws_excess_from_neverland_for_needy_euler_vault() {
        let cfg = enabled_cfg();
        let mut nv = base_neverland();
        nv.collateral.wallet_balance = 5_000_000_000; // only equals min_idle_collateral_usd -> 0 spendable idle!
        nv.collateral.a_token_balance = 40_000_000_000; // $40k sitting idle in Neverland with 0 debt & 0 target!
        nv.total_collateral_base = 40_000 * BASE_UNIT_8;
        nv.reserves[0].target_borrow_usd = Some(0.0);

        let euler = EulerVaultState {
            borrow_ltv_bps: 7000,
            liability_vault: [0xaa; 20],
            collateral_vault: [0xbb; 20],
            collateral_asset: [0x01; 20], // SAME USDC collateral asset!
            collateral_decimals: 6,
            collateral_price_usd: 1.0,
            collateral_wallet_balance: 5_000_000_000, // 0 spendable idle above $5k floor
            debt_asset: [0x02; 20],
            debt_decimals: 18,
            debt_price_usd: 2_000.0,
            debt_wallet_balance: 0,
            vault_cash_available: 100 * WAD_18,
            borrow_paused: false,
            collateral_assets: 0,
            collateral_shares: 0,
            debt_assets: 0,
            collateral_value: 0,
            liability_value: 0,
            target_borrow_usd: Some(10_000.0), // needs ~$21,429 USDC collateral!
        };

        let mut unset = nv.clone();
        unset.reserves[0].target_borrow_usd = None;
        assert!(
            plan_lending_step(
                &cfg,
                &LendingSnapshot {
                    neverland: Some(unset),
                    euler: vec![euler.clone()]
                }
            )
            .actions
            .is_empty()
        );
        let mut donor = euler.clone();
        donor.target_borrow_usd = None;
        donor.collateral_assets = 10_000_000_000;
        donor.collateral_shares = donor.collateral_assets;
        let mut borrower = base_neverland();
        borrower.collateral.wallet_balance = 0;
        assert!(
            plan_lending_step(
                &cfg,
                &LendingSnapshot {
                    neverland: Some(borrower.clone()),
                    euler: vec![donor.clone()]
                }
            )
            .actions
            .is_empty()
        );
        donor.target_borrow_usd = Some(0.0);
        assert!(matches!(
            plan_lending_step(
                &cfg,
                &LendingSnapshot {
                    neverland: Some(borrower),
                    euler: vec![donor]
                }
            )
            .actions
            .first(),
            Some(LendingAction::EulerWithdrawCollateral { .. })
        ));
        let plan = plan_lending_step(
            &cfg,
            &LendingSnapshot {
                neverland: Some(nv),
                euler: vec![euler],
            },
        );
        assert!(plan.needs_resync_followup);
        assert!(matches!(
            &plan.actions[0],
            LendingAction::NeverlandWithdrawCollateral { reason: "cross_venue_reallocate_to_euler", .. }
        ));
    }

    #[test]
    fn protective_step_blocks_new_borrows_and_uses_cross_venue_donor_in_critical_hf() {
        let cfg = enabled_cfg();

        // 1. Healthy Neverland vault wanting a new borrow MUST emit zero actions in protective_only mode!
        let mut healthy = base_neverland();
        healthy.total_collateral_base = 50_000 * BASE_UNIT_8;
        healthy.available_borrows_base = 40_000 * BASE_UNIT_8;
        healthy.current_lt_bps = 8500;
        healthy.account_ltv_bps = 8000;
        healthy.reserves[0].target_borrow_usd = Some(20_000.0);
        let prot_healthy = plan_lending_protective_step(
            &cfg,
            &LendingSnapshot { neverland: Some(healthy), euler: vec![] },
        );
        assert!(
            prot_healthy.actions.is_empty(),
            "protective_only mode must never open new borrows"
        );

        // 2. Critical Neverland HF with ZERO idle debt tokens AND ZERO idle collateral must pull
        //    excess collateral from an Euler donor vault even in protective_only mode!
        let mut crit_nv = base_neverland();
        crit_nv.total_collateral_base = 15_000 * BASE_UNIT_8;
        crit_nv.total_debt_base = 10_500 * BASE_UNIT_8;
        crit_nv.current_lt_bps = 8500;
        crit_nv.account_ltv_bps = 8000;
        crit_nv.health_factor_wad = 1_214_285_714_285_714_285; // 1.214 <= critical 1.30
        crit_nv.collateral.wallet_balance = 0; // zero idle USDC
        crit_nv.reserves[0].current_variable_debt = 5_250_000_000_000_000_000;
        crit_nv.reserves[0].wallet_balance = 0; // zero idle WETH (borrowed & sold!)

        let donor_euler = EulerVaultState {
            borrow_ltv_bps: 7000,
            liability_vault: [0xaa; 20],
            collateral_vault: [0xbb; 20],
            collateral_asset: [0x01; 20], // same USDC collateral
            collateral_decimals: 6,
            collateral_price_usd: 1.0,
            collateral_wallet_balance: 0,
            debt_asset: [0x02; 20],
            debt_decimals: 18,
            debt_price_usd: 2_000.0,
            debt_wallet_balance: 0,
            vault_cash_available: 0,
            borrow_paused: false,
            collateral_assets: 20_000_000_000, // $20k USDC sitting idle in Euler with 0 debt
            collateral_shares: 20_000_000_000,
            debt_assets: 0,
            collateral_value: 20_000 * WAD_18,
            liability_value: 0,
            target_borrow_usd: Some(0.0),
        };

        let prot_crit = plan_lending_protective_step(
            &cfg,
            &LendingSnapshot { neverland: Some(crit_nv), euler: vec![donor_euler.clone()] },
        );
        assert!(prot_crit.needs_resync_followup);
        assert!(matches!(
            prot_crit.actions.as_slice(),
            [LendingAction::EulerWithdrawCollateral { reason: "cross_venue_reallocate_from_euler", .. }]
        ));

        // 3. Phase 1 emergency Euler donor MUST bypass routine `min_collateral_delta_usd` ($250)!
        //    With $100 debt and $140 collateral (HF = 140 * 0.85 / 100 = 1.19 <= 1.30),
        //    needed top-up to target HF 1.60 is only ~$48.24 (< $250), yet MUST still trigger donor!
        let mut small_crit_nv = base_neverland();
        small_crit_nv.total_collateral_base = 140 * BASE_UNIT_8;
        small_crit_nv.total_debt_base = 100 * BASE_UNIT_8;
        small_crit_nv.current_lt_bps = 8500;
        small_crit_nv.account_ltv_bps = 8000;
        small_crit_nv.health_factor_wad = 1_190_000_000_000_000_000; // 1.19 <= 1.30
        small_crit_nv.collateral.wallet_balance = 0;
        small_crit_nv.reserves[0].current_variable_debt = 50_000_000_000_000_000; // 0.05 WETH = $100
        small_crit_nv.reserves[0].wallet_balance = 0;
        let small_crit = plan_lending_protective_step(
            &cfg,
            &LendingSnapshot { neverland: Some(small_crit_nv), euler: vec![donor_euler] },
        );
        assert!(
            matches!(
                small_crit.actions.as_slice(),
                [LendingAction::EulerWithdrawCollateral { reason: "cross_venue_reallocate_from_euler", .. }]
            ),
            "Phase 1 emergency donor must bypass routine $250 min_collateral_delta_usd"
        );
    }

    #[test]
    fn cross_venue_reallocation_skips_donor_with_pending_borrow_unless_emergency() {
        let cfg = enabled_cfg();
        // Donor Euler vault currently has $40k collateral and $10k debt (coverage = 4.0x > 2.20x),
        // so it looks like it has excess collateral, EXCEPT its target_borrow_usd is $20k (pending
        // additional borrow = $10k!). Routine cross-venue topup must NOT drain it and cause ping-pong.
        let donor_with_pending_borrow = EulerVaultState {
            borrow_ltv_bps: 7000,
            liability_vault: [0xaa; 20],
            collateral_vault: [0xbb; 20],
            collateral_asset: [0x01; 20],
            collateral_decimals: 6,
            collateral_price_usd: 1.0,
            collateral_wallet_balance: 0,
            debt_asset: [0x02; 20],
            debt_decimals: 18,
            debt_price_usd: 2_000.0,
            debt_wallet_balance: 0,
            vault_cash_available: 100_000_000_000_000_000_000,
            borrow_paused: false,
            collateral_assets: 40_000_000_000,
            collateral_shares: 40_000_000_000,
            debt_assets: 5_000_000_000_000_000_000, // 5 WETH = $10k
            collateral_value: 40_000 * WAD_18,
            liability_value: 10_000 * WAD_18,
            target_borrow_usd: Some(20_000.0),
        };

        // Non-emergency Neverland top-up (HF = 1.45, between critical 1.30 and low 1.50), zero wallet.
        let mut low_nv = base_neverland();
        low_nv.total_collateral_base = 17_060 * BASE_UNIT_8;
        low_nv.total_debt_base = 10_000 * BASE_UNIT_8;
        low_nv.health_factor_wad = 1_450_000_000_000_000_000;
        low_nv.collateral.wallet_balance = 0;
        low_nv.reserves[0].current_variable_debt = 5_000_000_000_000_000_000;
        low_nv.reserves[0].target_borrow_usd = Some(10_000.0);

        let routine = plan_lending_protective_step(
            &cfg,
            &LendingSnapshot {
                neverland: Some(low_nv),
                euler: vec![donor_with_pending_borrow.clone()],
            },
        );
        assert!(
            !routine.actions.iter().any(|a| matches!(
                a,
                LendingAction::EulerWithdrawCollateral {
                    reason: "cross_venue_reallocate_from_euler",
                    ..
                }
            )),
            "routine top-up must not pull collateral from a donor with pending additional borrow: {:?}",
            routine.actions
        );

        // Emergency critical Neverland rescue (HF = 1.20 <= 1.30) MUST still be allowed to rescue!
        let mut crit_nv = base_neverland();
        crit_nv.total_collateral_base = 14_118 * BASE_UNIT_8;
        crit_nv.total_debt_base = 10_000 * BASE_UNIT_8;
        crit_nv.health_factor_wad = 1_200_000_000_000_000_000;
        crit_nv.collateral.wallet_balance = 0;
        crit_nv.reserves[0].current_variable_debt = 5_000_000_000_000_000_000;
        crit_nv.reserves[0].wallet_balance = 0;

        let emergency = plan_lending_protective_step(
            &cfg,
            &LendingSnapshot {
                neverland: Some(crit_nv),
                euler: vec![donor_with_pending_borrow],
            },
        );
        assert!(matches!(
            emergency.actions.as_slice(),
            [LendingAction::EulerWithdrawCollateral {
                reason: "cross_venue_reallocate_from_euler",
                ..
            }]
        ));
    }

    #[test]
    fn borrowing_buffer_does_not_disable_health_recovery() {
        let mut cfg = enabled_cfg();
        let mut nv = base_neverland();
        nv.total_collateral_base = 15_000 * BASE_UNIT_8;
        nv.total_debt_base = 10_500 * BASE_UNIT_8;
        nv.current_lt_bps = 8500;
        nv.account_ltv_bps = 8000;
        nv.health_factor_wad = 1_214_285_714_285_714_285;
        nv.reserves[0].current_variable_debt = 5 * WAD_18 + WAD_18 / 4;
        let snap = LendingSnapshot {
            neverland: Some(nv),
            euler: vec![],
        };
        let counts = [0, 9900, 9999, 10000].map(|b| {
            cfg.borrow_headroom_buffer_bps = b;
            plan_lending_protective_step(&cfg, &snap).actions.len()
        });
        assert_eq!(counts, [1, 1, 1, 1]);
    }
    #[test]
    fn unmanaged_neverland_debt_keeps_its_collateral() {
        let cfg = enabled_cfg();
        let mut nv = base_neverland();
        nv.total_collateral_base = 40_000 * BASE_UNIT_8;
        nv.collateral.a_token_balance = 40_000_000_000;
        nv.total_debt_base = 2_000 * BASE_UNIT_8;
        nv.current_lt_bps = 8500;
        nv.account_ltv_bps = 8000;
        nv.health_factor_wad = 17 * WAD_18;
        nv.reserves[0].current_variable_debt = WAD_18;
        nv.reserves[0].target_borrow_usd = None;
        assert!(plan_neverland_excess_withdraw(&cfg, &nv).is_none());
        let mut other = nv.reserves[0].clone();
        other.asset = [3; 20];
        other.current_variable_debt = 0;
        other.target_borrow_usd = Some(0.0);
        nv.reserves.push(other);
        assert!(plan_neverland_excess_withdraw(&cfg, &nv).is_none());
        nv.reserves[0].target_borrow_usd = Some(2_000.0);
        assert!(plan_neverland_excess_withdraw(&cfg, &nv).is_some());
        nv.available_borrows_base = 30_000 * BASE_UNIT_8;
        nv.reserves[0].target_borrow_usd = Some(4_000.0);
        let mut blocked = cfg;
        blocked.borrow_headroom_buffer_bps = 10_000;
        assert!(plan_neverland_target_borrows(&blocked, &nv).is_none());
    }
}
