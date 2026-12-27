//! Durable write-ahead `gasRefiller` EOA refill and native-bid-reserve maintenance worker.
//!
//! Runs off the hot Core thread on Tokio so slow refill receipt waits never stall trading.

use crate::rpc::{BlockHead, RpcClient};
use anyhow::{Result, bail};
use carlo_core::config::BotConfig;
use carlo_core::execution::{compute_fee_cap, compute_priority_fee};
use carlo_core::refill::{PendingRefillTx, RefillInputs, RefillPlan, build_refill_plan, mon_to_wei};
use carlo_core::signer::{Eip1559Tx, LocalSigner};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{
    encode_maintain_native_reserve_call, encode_refill_updaters_call, format_address, parse_address,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tracing::{info, warn};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefillReceiptOutcome {
    Confirmed,
    Reverted,
    TimedOut,
}

fn abandon_refill_plan(plan: &mut RefillPlan, state_path: &Path, reason: &str) -> Result<()> {
    warn!(
        attempt = %plan.attempt_id,
        reason = %reason,
        "abandoning stuck/reverted refill plan; next cycle will re-plan from live balances"
    );
    plan.completed = true;
    plan.save(state_path)
}

fn is_already_known_error(err: &anyhow::Error) -> bool {
    let lower = err.to_string().to_ascii_lowercase();
    lower.contains("already known") || lower.contains("known transaction")
}

/// Runs one write-ahead durable `gasRefiller` EOA refill & native-reserve maintenance cycle.
#[allow(clippy::too_many_arguments)]
pub async fn run_refill_cycle(
    cfg: &BotConfig,
    rpc: &RpcClient,
    refiller: &LocalSigner,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
    updater_addrs: &[[u8; 20]],
) -> Result<()> {
    let state_path = PathBuf::from(&cfg.senders.refill.state_file);
    let block_tag = head.block_tag();

    let refiller_native_wei = rpc.get_balance_at(refiller.address(), &block_tag).await?;
    let low_warn_wei = mon_to_wei(cfg.runtime.maintenance_low_balance_warn_mon);
    if refiller_native_wei < low_warn_wei {
        warn!(
            gas_refiller = %format_address(&refiller.address()),
            balance_mon = (refiller_native_wei as f64) / 1e18,
            warn_mon = cfg.runtime.maintenance_low_balance_warn_mon,
            "gasRefiller EOA MON balance is low; top up so refills and reserve maintenance can execute"
        );
    }

    let (native_floor_wei, native_target_wei) = rpc
        .read_native_reserve_config_at(prop_amm, &block_tag)
        .await?;
    let contract_wmon_wei = if wmon != [0u8; 20] {
        rpc.read_erc20_balance_at(wmon, prop_amm, &block_tag).await?
    } else {
        0
    };

    let mut plan = match RefillPlan::load(&state_path)? {
        Some(existing) if !existing.completed => {
            if !existing.matches_scope(cfg.chain.chain_id, &prop_amm, &refiller.address()) {
                bail!(
                    "refill state file {} belongs to another chain/pool/refiller; refusing to resume",
                    state_path.display()
                );
            }
            existing
        }
        _ => {
            // Read fresh balances for EVERY updater before planning to prevent double-funding.
            let mut updaters = Vec::with_capacity(updater_addrs.len());
            for &addr in updater_addrs {
                let bal = rpc.get_balance_at(addr, &block_tag).await?;
                updaters.push((addr, bal));
            }
            let attempt_id = format!(
                "refill-{}-{}",
                head.block_number,
                chrono::Utc::now().timestamp()
            );
            let Some(new_plan) = build_refill_plan(
                attempt_id,
                &RefillInputs {
                    chain_id: cfg.chain.chain_id,
                    prop_amm,
                    refiller: refiller.address(),
                    trigger_wei: mon_to_wei(cfg.senders.refill.trigger_mon),
                    target_wei: mon_to_wei(cfg.senders.refill.target_mon),
                    refiller_gas_reserve_wei: mon_to_wei(
                        cfg.senders.refill.refiller_gas_reserve_mon,
                    ),
                    refiller_native_wei,
                    contract_native_wei: snap.native_balance_wei,
                    contract_native_floor_wei: native_floor_wei,
                    contract_wmon_wei,
                    updaters,
                },
            ) else {
                if cfg.senders.refill.maintain_native_reserve
                    && native_target_wei > 0
                    && snap.native_balance_wei < native_target_wei
                    && contract_wmon_wei > 0
                {
                    maybe_maintain_native_reserve(cfg, rpc, refiller, prop_amm, head).await?;
                }
                return Ok(());
            };
            new_plan.save(&state_path)?;
            new_plan
        }
    };

    let mut recipient_addrs = Vec::with_capacity(plan.recipients.len());
    let mut recipient_amts = Vec::with_capacity(plan.recipients.len());
    for r in &plan.recipients {
        recipient_addrs.push(parse_address(&r.to_hex)?);
        recipient_amts.push(r.amount_wei.parse::<u128>().unwrap_or(0));
    }
    let msg_value_wei: u128 = plan.msg_value_wei.parse().unwrap_or(0);
    let unwrap_wmon_wei: u128 = plan.unwrap_wmon_wei.parse().unwrap_or(0);
    let calldata = encode_refill_updaters_call(&recipient_addrs, &recipient_amts, unwrap_wmon_wei)?;

    let fallback_gas =
        140_000u64.saturating_add((recipient_addrs.len() as u64).saturating_mul(35_000));
    let gas_limit = match rpc
        .estimate_gas(refiller.address(), prop_amm, &calldata, msg_value_wei, &[])
        .await
    {
        Ok(est) => (((est as f64) * 1.25).ceil() as u64).max(120_000),
        Err(err) => {
            if plan.pending_tx.is_none() {
                bail!("refillUpdaters preflight estimate_gas failed before broadcast: {err}");
            }
            fallback_gas
        }
    };

    let acct = rpc
        .get_account_snapshot(refiller.address(), head.block_number)
        .await?;

    if let Some(pending) = plan.pending_tx.clone() {
        if let Ok(tx_hash) = parse_bytes32(&pending.tx_hash)
            && let Ok(Some(rcpt)) = rpc.get_receipt(tx_hash).await
        {
            if rcpt.status {
                plan.completed = true;
                plan.save(&state_path)?;
                info!(attempt = %plan.attempt_id, "previous refillUpdaters tx confirmed");
                return Ok(());
            }
            abandon_refill_plan(&mut plan, &state_path, "previous refill tx reverted")?;
            return Ok(());
        }
        if acct.latest_nonce > pending.nonce {
            abandon_refill_plan(&mut plan, &state_path, "refiller nonce advanced past pending")?;
            return Ok(());
        }
    }

    let bump_pct = u128::from(cfg.senders.replacement_bump_pct.max(15));
    let base_tip = compute_priority_fee(
        head.base_fee_wei,
        cfg.gas.priority_fee_pct_of_base_fee,
        cfg.gas.min_priority_fee_gwei,
    );
    let base_fee = compute_fee_cap(head.base_fee_wei, cfg.gas.base_fee_headroom_blocks, base_tip);
    let (nonce, tip_wei, fee_cap_wei) = select_refill_nonce_and_fees(
        plan.pending_tx.as_ref(),
        acct.latest_nonce,
        base_tip,
        base_fee,
        bump_pct,
    );

    let signed = refiller.sign_eip1559(&Eip1559Tx {
        chain_id: cfg.chain.chain_id,
        nonce,
        max_priority_fee_per_gas: tip_wei,
        max_fee_per_gas: fee_cap_wei,
        gas_limit,
        to: prop_amm,
        value: msg_value_wei,
        data: calldata,
        access_list: Vec::new(),
    })?;

    plan.pending_tx = Some(PendingRefillTx {
        nonce,
        tx_hash: format!("0x{}", hex::encode(signed.tx_hash)),
        raw_tx_hex: format!("0x{}", hex::encode(&signed.raw_tx)),
        max_fee_per_gas: fee_cap_wei.to_string(),
        max_priority_fee_per_gas: tip_wei.to_string(),
        submitted_at_unix: chrono::Utc::now().timestamp(),
        broadcast_accepted: false,
    });
    plan.save(&state_path)?;

    if let Err(err) = rpc.send_raw_transaction(&signed.raw_tx).await
        && !is_already_known_error(&err)
    {
        // If a prior mid-send crash actually placed a tx into mempool at this nonce, mark it
        // accepted so the next cycle bumps replacement fees once.
        let msg = err.to_string().to_ascii_lowercase();
        if (msg.contains("replacement transaction underpriced") || msg.contains("underpriced"))
            && let Some(p) = plan.pending_tx.as_mut()
        {
            p.broadcast_accepted = true;
            let _ = plan.save(&state_path);
        }
        return Err(err);
    }

    if let Some(p) = plan.pending_tx.as_mut() {
        p.broadcast_accepted = true;
        plan.save(&state_path)?;
    }

    match wait_for_refill_receipt(rpc, signed.tx_hash, Duration::from_secs(15)).await {
        RefillReceiptOutcome::Confirmed => {
            plan.completed = true;
            plan.save(&state_path)?;
            info!(
                attempt = %plan.attempt_id,
                recipients = plan.recipients.len(),
                "atomic refillUpdaters confirmed"
            );
        }
        RefillReceiptOutcome::Reverted => {
            abandon_refill_plan(&mut plan, &state_path, "refillUpdaters reverted onchain")?;
        }
        RefillReceiptOutcome::TimedOut => {
            warn!(attempt = %plan.attempt_id, "refillUpdaters pending; will check/replace next cycle");
        }
    }
    Ok(())
}

async fn maybe_maintain_native_reserve(
    cfg: &BotConfig,
    rpc: &RpcClient,
    refiller: &LocalSigner,
    prop_amm: [u8; 20],
    head: &BlockHead,
) -> Result<()> {
    let calldata = encode_maintain_native_reserve_call();
    let gas_limit = match rpc
        .estimate_gas(refiller.address(), prop_amm, &calldata, 0, &[])
        .await
    {
        Ok(est) => (((est as f64) * 1.25).ceil() as u64).max(100_000),
        Err(_) => return Ok(()),
    };
    let acct = rpc
        .get_account_snapshot(refiller.address(), head.block_number)
        .await?;
    let tip = compute_priority_fee(
        head.base_fee_wei,
        cfg.gas.priority_fee_pct_of_base_fee,
        cfg.gas.min_priority_fee_gwei,
    );
    let fee_cap = compute_fee_cap(head.base_fee_wei, cfg.gas.base_fee_headroom_blocks, tip);
    let signed = refiller.sign_eip1559(&Eip1559Tx {
        chain_id: cfg.chain.chain_id,
        nonce: acct.latest_nonce,
        max_priority_fee_per_gas: tip,
        max_fee_per_gas: fee_cap,
        gas_limit,
        to: prop_amm,
        value: 0,
        data: calldata,
        access_list: Vec::new(),
    })?;
    let _ = rpc.send_raw_transaction(&signed.raw_tx).await?;
    let _ = wait_for_refill_receipt(rpc, signed.tx_hash, Duration::from_secs(12)).await;
    Ok(())
}

async fn wait_for_refill_receipt(
    rpc: &RpcClient,
    tx_hash: [u8; 32],
    timeout: Duration,
) -> RefillReceiptOutcome {
    let start = Instant::now();
    while start.elapsed() < timeout {
        tokio::time::sleep(Duration::from_millis(400)).await;
        if let Ok(Some(rcpt)) = rpc.get_receipt(tx_hash).await {
            return if rcpt.status {
                RefillReceiptOutcome::Confirmed
            } else {
                RefillReceiptOutcome::Reverted
            };
        }
    }
    RefillReceiptOutcome::TimedOut
}

fn parse_bytes32(hex_str: &str) -> Result<[u8; 32]> {
    let stripped = hex_str.trim().strip_prefix("0x").unwrap_or(hex_str.trim());
    let bytes = hex::decode(stripped)?;
    if bytes.len() != 32 {
        bail!("expected 32-byte hex hash");
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    Ok(out)
}

fn select_refill_nonce_and_fees(
    pending: Option<&PendingRefillTx>,
    latest_nonce: u64,
    base_tip: u128,
    base_fee: u128,
    bump_pct: u128,
) -> (u64, u128, u128) {
    const MAX_REFILL_FEE_MULTIPLIER: u128 = 20;
    let max_tip_cap = base_tip.saturating_mul(MAX_REFILL_FEE_MULTIPLIER).max(base_tip);
    let max_fee_cap = base_fee
        .saturating_mul(MAX_REFILL_FEE_MULTIPLIER)
        .max(max_tip_cap);

    if let Some(pending) = pending {
        if pending.broadcast_accepted {
            let prev_tip: u128 = pending.max_priority_fee_per_gas.parse().unwrap_or(0);
            let prev_fee: u128 = pending.max_fee_per_gas.parse().unwrap_or(0);
            let bumped_tip = prev_tip
                .saturating_mul(100 + bump_pct)
                .div_ceil(100)
                .max(base_tip)
                .min(max_tip_cap);
            let bumped_fee = prev_fee
                .saturating_mul(100 + bump_pct)
                .div_ceil(100)
                .max(base_fee)
                .min(max_fee_cap)
                .max(bumped_tip);
            (pending.nonce, bumped_tip, bumped_fee)
        } else {
            // Previous attempt was never confirmed accepted by the RPC (e.g. rejected for
            // insufficient funds or crashed pre-send); reuse the exact persisted nonce at fresh
            // base fees instead of compounding fees on every failed cycle.
            (pending.nonce, base_tip, base_fee)
        }
    } else {
        (latest_nonce, base_tip, base_fee)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejected_refill_broadcast_never_compounds_fees_and_accepted_replacements_are_capped() {
        let base_tip = 2_000_000_000u128; // 2 gwei
        let base_fee = 60_000_000_000u128; // 60 gwei

        // Unaccepted pending tx (e.g. RPC rejected for insufficient funds) must keep the exact
        // same nonce and reset to fresh base fees rather than compounding 15% per retry cycle.
        let rejected_pending = PendingRefillTx {
            nonce: 7,
            tx_hash: "0x00".to_owned(),
            raw_tx_hex: "0x00".to_owned(),
            max_fee_per_gas: (base_fee * 5).to_string(),
            max_priority_fee_per_gas: (base_tip * 5).to_string(),
            submitted_at_unix: 0,
            broadcast_accepted: false,
        };
        let (nonce, tip, fee) =
            select_refill_nonce_and_fees(Some(&rejected_pending), 7, base_tip, base_fee, 15);
        assert_eq!(nonce, 7);
        assert_eq!(tip, base_tip);
        assert_eq!(fee, base_fee);

        // Accepted pending tx bumps by 15% and caps strictly at 20x base fee / tip.
        let mut accepted = PendingRefillTx {
            broadcast_accepted: true,
            max_fee_per_gas: base_fee.to_string(),
            max_priority_fee_per_gas: base_tip.to_string(),
            ..rejected_pending
        };
        for _ in 0..50 {
            let (n, t, f) =
                select_refill_nonce_and_fees(Some(&accepted), 7, base_tip, base_fee, 15);
            assert_eq!(n, 7);
            assert!(t <= base_tip * 20);
            assert!(f <= base_fee * 20);
            accepted.max_priority_fee_per_gas = t.to_string();
            accepted.max_fee_per_gas = f.to_string();
        }
        assert_eq!(accepted.max_priority_fee_per_gas.parse::<u128>().unwrap(), base_tip * 20);
        assert_eq!(accepted.max_fee_per_gas.parse::<u128>().unwrap(), base_fee * 20);
    }
}
