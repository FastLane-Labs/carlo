//! Durable EOA gas-refill planner & WMON/MON reserve coordinator.
//!
//! Mirrors ThogAMM's owner-first refill strategy:
//! 1. Identify any updater EOA whose MON balance dropped below `trigger_wei`.
//! 2. Compute total top-up needed to restore each underfunded EOA to `target_wei`.
//! 3. Fund from:
//!    (a) Admin EOA's spendable native MON (above `owner_gas_reserve_wei`),
//!    (b) PropAMM's excess native MON above `nativeBidReserveFloor` (`withdrawEth`),
//!    (c) PropAMM's WMON balance (`withdrawToken(WMON, ...)` + `WMON.withdraw(...)`).
//! 4. Persist attempt state atomically to disk so crashes/restarts never double-send refills.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug)]
pub struct RefillInputs {
    pub trigger_wei: u128,
    pub target_wei: u128,
    pub owner_gas_reserve_wei: u128,
    pub owner_native_wei: u128,
    pub contract_native_wei: u128,
    pub contract_native_floor_wei: u128,
    pub contract_wmon_wei: u128,
    pub updaters: Vec<([u8; 20], u128)>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefillTransfer {
    pub to_hex: String,
    pub amount_wei: String,
    pub tx_hash: Option<String>,
    pub done: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefillPlan {
    pub attempt_id: String,
    pub withdraw_native_wei: String,
    pub withdraw_native_done: bool,
    pub withdraw_wmon_wei: String,
    pub withdraw_wmon_done: bool,
    pub unwrap_wmon_wei: String,
    pub unwrap_wmon_done: bool,
    pub transfers: Vec<RefillTransfer>,
    pub completed: bool,
}

impl RefillPlan {
    pub fn load(path: &Path) -> Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)?;
        Ok(Some(serde_json::from_str(&raw)?))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

/// Build a refill plan if any updater EOA is below `trigger_wei`. Returns `None` if all
/// updaters are adequately funded or no funding source is available.
pub fn build_refill_plan(attempt_id: String, input: &RefillInputs) -> Option<RefillPlan> {
    let mut needy: Vec<([u8; 20], u128)> = input
        .updaters
        .iter()
        .filter(|(_, bal)| *bal < input.trigger_wei)
        .map(|(addr, bal)| (*addr, input.target_wei.saturating_sub(*bal)))
        .filter(|(_, need)| *need > 0)
        .collect();

    if needy.is_empty() {
        return None;
    }
    // Prioritize most-underfunded EOAs first (largest deficit).
    needy.sort_by(|a, b| b.1.cmp(&a.1));

    let owner_spendable = input.owner_native_wei.saturating_sub(input.owner_gas_reserve_wei);
    let contract_native_avail = input.contract_native_wei.saturating_sub(input.contract_native_floor_wei);
    let total_available = owner_spendable
        .saturating_add(contract_native_avail)
        .saturating_add(input.contract_wmon_wei);

    if total_available == 0 {
        return None;
    }

    // Allocate available funding across needy EOAs (partial refill allowed if tight).
    let mut remaining_budget = total_available;
    let mut total_funded = 0u128;
    let mut transfers = Vec::new();
    for (addr, need) in needy {
        if remaining_budget == 0 {
            break;
        }
        let grant = need.min(remaining_budget);
        remaining_budget -= grant;
        total_funded += grant;
        transfers.push(RefillTransfer {
            to_hex: format!("0x{}", hex::encode(addr)),
            amount_wei: grant.to_string(),
            tx_hash: None,
            done: false,
        });
    }

    if transfers.is_empty() || total_funded == 0 {
        return None;
    }

    // Funding waterfall: owner spendable -> contract excess native -> contract WMON unwrap.
    let shortfall_after_owner = total_funded.saturating_sub(owner_spendable);
    let withdraw_native = shortfall_after_owner.min(contract_native_avail);
    let shortfall_after_native = shortfall_after_owner.saturating_sub(withdraw_native);
    let withdraw_wmon = shortfall_after_native.min(input.contract_wmon_wei);

    Some(RefillPlan {
        attempt_id,
        withdraw_native_wei: withdraw_native.to_string(),
        withdraw_native_done: withdraw_native == 0,
        withdraw_wmon_wei: withdraw_wmon.to_string(),
        withdraw_wmon_done: withdraw_wmon == 0,
        unwrap_wmon_wei: withdraw_wmon.to_string(),
        unwrap_wmon_done: withdraw_wmon == 0,
        transfers,
        completed: false,
    })
}

pub fn mon_to_wei(mon: f64) -> u128 {
    if !mon.is_finite() || mon <= 0.0 {
        return 0;
    }
    (mon * 1e18).round() as u128
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refill_waterfall_respects_native_floor_and_uses_wmon() {
        let mon = 1_000_000_000_000_000_000u128;
        let plan = build_refill_plan(
            "attempt-1".to_owned(),
            &RefillInputs {
                trigger_wei: 24 * mon,
                target_wei: 44 * mon,
                owner_gas_reserve_wei: 25 * mon,
                owner_native_wei: 35 * mon, // 10 MON spendable
                contract_native_wei: 30 * mon,
                contract_native_floor_wei: 20 * mon, // 10 MON excess native
                contract_wmon_wei: 100 * mon,
                updaters: vec![([1u8; 20], 14 * mon), ([2u8; 20], 40 * mon)], // updater 0 needs 30 MON
            },
        )
        .unwrap();

        assert_eq!(plan.transfers.len(), 1);
        assert_eq!(plan.transfers[0].amount_wei, (30 * mon).to_string());
        // 10 MON from owner, 10 MON from contract native, 10 MON from contract WMON!
        assert_eq!(plan.withdraw_native_wei, (10 * mon).to_string());
        assert_eq!(plan.withdraw_wmon_wei, (10 * mon).to_string());
        assert_eq!(plan.unwrap_wmon_wei, (10 * mon).to_string());
        assert!(!plan.withdraw_native_done);
        assert!(!plan.withdraw_wmon_done);
    }
}
