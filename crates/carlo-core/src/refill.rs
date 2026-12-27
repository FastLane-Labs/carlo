//! Durable least-privilege `gasRefiller` EOA-refill planner & WMON/MON reserve coordinator.
//!
//! Executes updater refills atomically in a SINGLE `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)`
//! transaction signed by the dedicated `gasRefiller` EOA (keeping the root `admin` / beacon-owner
//! private key completely off hot bot servers!):
//! 1. Identify any updater EOA whose MON balance dropped below `trigger_wei`.
//! 2. Compute total top-up needed to restore each underfunded EOA to `target_wei`.
//! 3. Fund atomically in one transaction from:
//!    (a) `gasRefiller` EOA's spendable native MON above `refiller_gas_reserve_wei` (passed as `msg.value`),
//!    (b) `PropAMM`'s excess native MON above `nativeBidReserveFloor`,
//!    (c) `PropAMM`'s WMON balance (unwrapped inside `PropAMM.refillUpdaters`).
//! 4. Persist write-ahead attempt state (including exact nonce & signed tx) atomically to disk
//!    BEFORE broadcast so crashes/restarts never double-fund updaters and baseFee spikes can
//!    safely replace the exact same nonce with bumped fees.

use crate::wire::addr_matches_hex;
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug)]
pub struct RefillInputs {
    pub chain_id: u64,
    pub prop_amm: [u8; 20],
    pub refiller: [u8; 20],
    pub trigger_wei: u128,
    pub target_wei: u128,
    pub refiller_gas_reserve_wei: u128,
    pub refiller_native_wei: u128,
    pub contract_native_wei: u128,
    pub contract_native_floor_wei: u128,
    pub contract_wmon_wei: u128,
    pub updaters: Vec<([u8; 20], u128)>,
}

fn default_broadcast_accepted() -> bool {
    true
}

/// Write-ahead pending `gasRefiller` transaction persisted BEFORE broadcast so restarts after a
/// lost receipt/network error reconcile the exact nonce & tx hash (and can replace the exact same
/// nonce with bumped fees if baseFee spiked) without ever sending a duplicate payment.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingRefillTx {
    pub nonce: u64,
    pub tx_hash: String,
    pub raw_tx_hex: String,
    pub max_fee_per_gas: String,
    pub max_priority_fee_per_gas: String,
    pub submitted_at_unix: i64,
    /// `true` once the RPC accepted the transaction into mempool (or returned `already known`);
    /// `false` while persisted pre-broadcast so rejected sends (e.g. temporary insufficient funds)
    /// do not compound replacement fees without limit across cycles.
    #[serde(default = "default_broadcast_accepted")]
    pub broadcast_accepted: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefillRecipient {
    pub to_hex: String,
    pub amount_wei: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RefillPlan {
    pub attempt_id: String,
    #[serde(default)]
    pub chain_id: u64,
    #[serde(default)]
    pub prop_amm_hex: String,
    #[serde(default)]
    pub refiller_hex: String,
    pub msg_value_wei: String,
    pub unwrap_wmon_wei: String,
    pub recipients: Vec<RefillRecipient>,
    #[serde(default)]
    pub pending_tx: Option<PendingRefillTx>,
    #[serde(default)]
    pub confirmed_tx_hash: Option<String>,
    pub completed: bool,
}

impl RefillPlan {
    pub fn matches_scope(&self, chain_id: u64, prop_amm: &[u8; 20], refiller: &[u8; 20]) -> bool {
        self.chain_id == chain_id
            && addr_matches_hex(prop_amm, &self.prop_amm_hex)
            && addr_matches_hex(refiller, &self.refiller_hex)
    }

    pub fn load(path: &Path) -> Result<Option<Self>> {
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read_to_string(path)?;
        Ok(Some(serde_json::from_str(&raw)?))
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        let tmp = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(self)?;
        let mut f = std::fs::File::create(&tmp)?;
        use std::io::Write;
        f.write_all(&bytes)?;
        f.sync_all()?;
        drop(f);
        std::fs::rename(&tmp, path)?;
        Ok(())
    }
}

/// Build an atomic single-transaction `PropAMM.refillUpdaters(...)` plan if any updater EOA is
/// below `trigger_wei`. Returns `None` if all updaters are adequately funded or no funding source
/// is available.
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
    needy.sort_by_key(|a| std::cmp::Reverse(a.1));

    let refiller_spendable = input
        .refiller_native_wei
        .saturating_sub(input.refiller_gas_reserve_wei);
    let contract_native_avail = input
        .contract_native_wei
        .saturating_sub(input.contract_native_floor_wei);
    let total_available = refiller_spendable
        .saturating_add(contract_native_avail)
        .saturating_add(input.contract_wmon_wei);

    if total_available == 0 {
        return None;
    }

    // Allocate available funding across needy EOAs (partial refill allowed if tight).
    let mut remaining_budget = total_available;
    let mut total_funded = 0u128;
    let mut recipients = Vec::new();
    for (addr, need) in needy {
        if remaining_budget == 0 {
            break;
        }
        let grant = need.min(remaining_budget);
        remaining_budget -= grant;
        total_funded += grant;
        recipients.push(RefillRecipient {
            to_hex: format!("0x{}", hex::encode(addr)),
            amount_wei: grant.to_string(),
        });
    }

    if recipients.is_empty() || total_funded == 0 {
        return None;
    }

    // Funding waterfall (all settled atomically inside PropAMM.refillUpdaters):
    // 1. refiller spendable MON via msg.value
    // 2. PropAMM excess native MON above nativeBidReserveFloor
    // 3. PropAMM WMON unwrapped inside refillUpdaters
    let msg_value = total_funded.min(refiller_spendable);
    let after_refiller = total_funded.saturating_sub(msg_value);
    let from_contract_native = after_refiller.min(contract_native_avail);
    let after_native = after_refiller.saturating_sub(from_contract_native);
    let unwrap_wmon = after_native.min(input.contract_wmon_wei);

    Some(RefillPlan {
        attempt_id,
        chain_id: input.chain_id,
        prop_amm_hex: format!("0x{}", hex::encode(input.prop_amm)),
        refiller_hex: format!("0x{}", hex::encode(input.refiller)),
        msg_value_wei: msg_value.to_string(),
        unwrap_wmon_wei: unwrap_wmon.to_string(),
        recipients,
        pending_tx: None,
        confirmed_tx_hash: None,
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
    fn atomic_refill_waterfall_respects_native_floor_and_unwraps_exact_wmon() {
        let mon = 1_000_000_000_000_000_000u128;
        let plan = build_refill_plan(
            "attempt-1".to_owned(),
            &RefillInputs {
                chain_id: 143,
                prop_amm: [0xaa; 20],
                refiller: [0xbb; 20],
                trigger_wei: 24 * mon,
                target_wei: 44 * mon,
                refiller_gas_reserve_wei: 5 * mon,
                refiller_native_wei: 15 * mon, // 10 MON spendable
                contract_native_wei: 30 * mon,
                contract_native_floor_wei: 20 * mon, // 10 MON excess native
                contract_wmon_wei: 100 * mon,
                updaters: vec![([1u8; 20], 14 * mon), ([2u8; 20], 40 * mon)], // updater 0 needs 30 MON
            },
        )
        .unwrap();
        assert!(plan.matches_scope(143, &[0xaa; 20], &[0xbb; 20]));
        assert!(!plan.matches_scope(1, &[0xaa; 20], &[0xbb; 20]));

        assert_eq!(plan.recipients.len(), 1);
        assert_eq!(plan.recipients[0].amount_wei, (30 * mon).to_string());
        // 10 MON from refiller msg.value, 10 MON from contract excess native, 10 MON from contract WMON unwrap!
        assert_eq!(plan.msg_value_wei, (10 * mon).to_string());
        assert_eq!(plan.unwrap_wmon_wei, (10 * mon).to_string());
        assert!(plan.pending_tx.is_none());
        assert!(!plan.completed);
    }

    #[test]
    fn refill_works_with_zero_refiller_spendable_purely_from_contract_wmon() {
        let mon = 1_000_000_000_000_000_000u128;
        let plan = build_refill_plan(
            "attempt-2".to_owned(),
            &RefillInputs {
                chain_id: 143,
                prop_amm: [0xaa; 20],
                refiller: [0xbb; 20],
                trigger_wei: 24 * mon,
                target_wei: 44 * mon,
                refiller_gas_reserve_wei: 5 * mon,
                refiller_native_wei: 3 * mon, // 0 spendable; only gas float!
                contract_native_wei: 20 * mon,
                contract_native_floor_wei: 20 * mon, // 0 excess
                contract_wmon_wei: 50 * mon,
                updaters: vec![([1u8; 20], 14 * mon), ([2u8; 20], 20 * mon)], // need 30 + 24 = 54, capped to 50!
            },
        )
        .unwrap();
        assert_eq!(plan.msg_value_wei, "0");
        assert_eq!(plan.unwrap_wmon_wei, (50 * mon).to_string());
        // Sorted by deficit: updater 1 (30 MON) funded full, updater 2 (24 MON) funded 20 MON partial.
        assert_eq!(plan.recipients.len(), 2);
        assert_eq!(plan.recipients[0].amount_wei, (30 * mon).to_string());
        assert_eq!(plan.recipients[1].amount_wei, (20 * mon).to_string());
    }
}
