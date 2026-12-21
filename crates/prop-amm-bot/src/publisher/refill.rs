//! Write-ahead durable `gasRefiller` EOA refill and native-bid-reserve maintenance subsystem.
//!
//! Runs in a non-blocking single-flight background task off `SharedRuntime` so slow refill
//! receipt waits (up to 15s) never stall the main block/price cadence loop.

use super::SharedRuntime;
use crate::rpc::BlockHead;
use anyhow::{Result, bail};
use prop_amm_core::modules::DefaultExecutionPricingModule;
use prop_amm_core::refill::{PendingRefillTx, RefillInputs, RefillPlan, build_refill_plan, mon_to_wei};
use prop_amm_core::signer::{Eip1559Tx, LocalSigner, base_fee_cap};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::{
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

impl SharedRuntime {
    /// Write-ahead durable least-privilege `gasRefiller` refill & native-reserve maintenance cycle.
    ///
    /// Executes updater top-ups in ONE atomic `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)`
    /// transaction signed by `gasRefiller` (keeping the root `admin` key off hot servers).
    /// Persists the exact signed tx + nonce to disk BEFORE broadcast, and if baseFee spikes or the
    /// tx stalls unmined at the same nonce, replaces that EXACT nonce with >=15% bumped fees so a
    /// pending refill can neither wedge nor double-fund updaters.
    pub(super) async fn maybe_run_refill(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let Some(refiller) = self.gas_refiller_signer.as_ref() else {
            return Ok(());
        };
        let state_path = PathBuf::from(&self.cfg.senders.refill.state_file);
        let block_tag = head.block_tag();

        let refiller_native_wei = self.rpc.get_balance_at(refiller.address(), &block_tag).await?;
        if refiller_native_wei < 500_000_000_000_000_000 {
            warn!(
                gas_refiller = %format_address(&refiller.address()),
                balance_mon = (refiller_native_wei as f64) / 1e18,
                "gasRefiller EOA MON balance is low (< 0.5 MON); top up so refills and reserve maintenance can execute"
            );
        }

        let (native_floor_wei, native_target_wei) = self
            .rpc
            .read_native_reserve_config_at(self.prop_amm, &block_tag)
            .await?;
        let contract_wmon_wei = if self.wmon != [0u8; 20] {
            self.rpc
                .read_erc20_balance_at(self.wmon, self.prop_amm, &block_tag)
                .await?
        } else {
            0
        };

        let mut plan = match RefillPlan::load(&state_path)? {
            Some(existing) if !existing.completed => {
                if !existing.matches_scope(self.cfg.chain.chain_id, &self.prop_amm, &refiller.address()) {
                    bail!(
                        "refill state file {} belongs to another chain/pool/refiller (chain={}, pool={}, refiller={}); refusing to resume",
                        state_path.display(),
                        existing.chain_id,
                        existing.prop_amm_hex,
                        existing.refiller_hex
                    );
                }
                existing
            }
            _ => {
                // Require EVERY updater EOA snapshot to succeed before planning!
                if !self.poll_senders_rpc(head.block_number, true, true).await {
                    bail!("skipping refill planning: one or more updater EOA RPC snapshots failed");
                }
                let Some(pool_arc) = self.sender_pool.as_ref() else {
                    return Ok(());
                };
                let statuses = {
                    let pool = pool_arc.lock().expect("sender pool lock");
                    pool.statuses()
                };
                let updaters: Vec<([u8; 20], u128)> =
                    statuses.iter().map(|s| (s.address, s.balance_wei)).collect();
                let attempt_id = format!("refill-{}-{}", head.block_number, chrono::Utc::now().timestamp());

                let Some(new_plan) = build_refill_plan(
                    attempt_id,
                    &RefillInputs {
                        chain_id: self.cfg.chain.chain_id,
                        prop_amm: self.prop_amm,
                        refiller: refiller.address(),
                        trigger_wei: mon_to_wei(self.cfg.senders.refill.trigger_mon),
                        target_wei: mon_to_wei(self.cfg.senders.refill.target_mon),
                        refiller_gas_reserve_wei: mon_to_wei(
                            self.cfg.senders.refill.refiller_gas_reserve_mon,
                        ),
                        refiller_native_wei,
                        contract_native_wei: snap.native_balance_wei,
                        contract_native_floor_wei: native_floor_wei,
                        contract_wmon_wei,
                        updaters,
                    },
                ) else {
                    // No updater needs a refill -> check if PropAMM native bid reserve needs topping up via WMON unwrap!
                    if self.cfg.senders.refill.maintain_native_reserve
                        && native_target_wei > 0
                        && snap.native_balance_wei < native_target_wei
                        && contract_wmon_wei > 0
                    {
                        self.maybe_maintain_native_reserve(refiller, head).await?;
                    }
                    return Ok(());
                };
                new_plan.save(&state_path)?;
                new_plan
            }
        };

        // Build exact atomic `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)` calldata.
        let mut recipient_addrs = Vec::with_capacity(plan.recipients.len());
        let mut recipient_amts = Vec::with_capacity(plan.recipients.len());
        for r in &plan.recipients {
            recipient_addrs.push(parse_address(&r.to_hex)?);
            recipient_amts.push(r.amount_wei.parse::<u128>().unwrap_or(0));
        }
        let msg_value_wei: u128 = plan.msg_value_wei.parse().unwrap_or(0);
        let unwrap_wmon_wei: u128 = plan.unwrap_wmon_wei.parse().unwrap_or(0);
        let calldata = encode_refill_updaters_call(&recipient_addrs, &recipient_amts, unwrap_wmon_wei)?;

        // Dynamic gas limit from preflight estimate (fallback conservative formula scales with recipient count).
        let fallback_gas = 140_000u64.saturating_add((recipient_addrs.len() as u64).saturating_mul(35_000));
        let gas_limit = match self
            .rpc
            .estimate_gas(refiller.address(), self.prop_amm, &calldata, msg_value_wei, &[])
            .await
        {
            Ok(est) => (((est as f64) * 1.25).ceil() as u64).max(120_000),
            Err(err) => {
                if plan.pending_tx.is_none() {
                    // Fresh plan fails preflight -> abandon cleanly with ZERO gas spent!
                    abandon_refill_plan(
                        &mut plan,
                        &state_path,
                        &format!("refillUpdaters preflight estimateGas failed: {err}"),
                    )?;
                    bail!("refillUpdaters preflight failed (plan cleared): {err}");
                }
                fallback_gas
            }
        };

        let tx_hash = self
            .execute_durable_refill_tx(
                refiller,
                head,
                &state_path,
                &mut plan,
                calldata,
                msg_value_wei,
                gas_limit,
            )
            .await?;

        plan.pending_tx = None;
        plan.confirmed_tx_hash = Some(format!("0x{}", hex::encode(tx_hash)));
        plan.completed = true;
        plan.save(&state_path)?;

        // Refresh every funded updater EOA in SenderPool so newly funded updaters become usable immediately!
        if let Some(pool_arc) = self.sender_pool.as_ref() {
            for addr in &recipient_addrs {
                if let Ok(acct) = self.rpc.get_account_snapshot(*addr, head.block_number).await {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.reconcile_rpc_snapshot(acct);
                } else {
                    let mut pool = pool_arc.lock().expect("sender pool lock");
                    pool.mark_needs_balance_refresh(*addr);
                }
            }
        }
        info!(
            attempt = %plan.attempt_id,
            recipients = recipient_addrs.len(),
            unwrap_wmon_mon = (unwrap_wmon_wei as f64) / 1e18,
            tx = %format!("0x{}", hex::encode(tx_hash)),
            "completed atomic durable gasRefiller updater refill"
        );
        Ok(())
    }

    /// Calls `PropAMM.maintainNativeReserve()` via `gasRefiller` to unwrap WMON up to
    /// `nativeBidReserveTarget` inside `PropAMM` (zero funds leave the contract).
    async fn maybe_maintain_native_reserve(&self, refiller: &LocalSigner, head: &BlockHead) -> Result<()> {
        let calldata = encode_maintain_native_reserve_call();
        let est = match self
            .rpc
            .estimate_gas(refiller.address(), self.prop_amm, &calldata, 0, &[])
            .await
        {
            Ok(g) => g,
            Err(err) => {
                warn!(error = %err, "maintainNativeReserve preflight failed; skipping");
                return Ok(());
            }
        };
        let gas_limit = (((est as f64) * 1.25).ceil() as u64).max(100_000);
        let nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
        let tip = DefaultExecutionPricingModule::compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            1.0,
        );
        let fee_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks)
            .saturating_add(tip)
            .max(tip);
        let signed = refiller.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce,
            max_priority_fee_per_gas: tip,
            max_fee_per_gas: fee_cap,
            gas_limit,
            to: self.prop_amm,
            value: 0,
            data: calldata,
            access_list: Vec::new(),
        })?;
        let tx_hash = self.rpc.send_raw_transaction(&signed.raw_tx).await?;
        match self.wait_refill_receipt(tx_hash).await? {
            RefillReceiptOutcome::Confirmed => {
                info!(
                    tx = %format!("0x{}", hex::encode(tx_hash)),
                    "maintained PropAMM native bid reserve via maintainNativeReserve()"
                );
            }
            RefillReceiptOutcome::Reverted => {
                warn!(tx = %format!("0x{}", hex::encode(tx_hash)), "maintainNativeReserve() reverted");
            }
            RefillReceiptOutcome::TimedOut => {
                warn!(tx = %format!("0x{}", hex::encode(tx_hash)), "maintainNativeReserve() receipt timed out");
            }
        }
        Ok(())
    }

    /// Executes the atomic `refillUpdaters` transaction with write-ahead persistence BEFORE broadcast,
    /// exact receipt/nonce reconciliation on resume, AND same-nonce >=15% fee-bump replacement if
    /// baseFee spiked or the previous tx stalled unmined (preventing both double-sends and fee wedges).
    #[allow(clippy::too_many_arguments)]
    async fn execute_durable_refill_tx(
        &self,
        refiller: &LocalSigner,
        head: &BlockHead,
        state_path: &Path,
        plan: &mut RefillPlan,
        calldata: Vec<u8>,
        value_wei: u128,
        gas_limit: u64,
    ) -> Result<[u8; 32]> {
        let now_unix = chrono::Utc::now().timestamp();
        let desired_tip = DefaultExecutionPricingModule::compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            1.0,
        );
        let desired_fee_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks)
            .saturating_add(desired_tip)
            .max(desired_tip);

        // Case A: Reconcile an already-persisted pending refill tx from an earlier run/timeout!
        if let Some(existing) = plan.pending_tx.clone() {
            let hash_bytes = hex::decode(existing.tx_hash.trim_start_matches("0x"))?;
            if hash_bytes.len() == 32 {
                let mut hash = [0u8; 32];
                hash.copy_from_slice(&hash_bytes);
                if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                    if rcpt.status {
                        return Ok(hash);
                    }
                    plan.pending_tx = None;
                    abandon_refill_plan(
                        plan,
                        state_path,
                        &format!("pending refill tx reverted: {}", existing.tx_hash),
                    )?;
                    bail!(
                        "pending refill tx reverted (plan cleared for re-planning): {}",
                        existing.tx_hash
                    );
                }
                let latest_nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
                if latest_nonce > existing.nonce {
                    if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                        if rcpt.status {
                            return Ok(hash);
                        }
                        plan.pending_tx = None;
                        abandon_refill_plan(
                            plan,
                            state_path,
                            &format!("refill tx reverted after nonce advance: {}", existing.tx_hash),
                        )?;
                        bail!("pending refill tx reverted (plan cleared): {}", existing.tx_hash);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    if let Some(rcpt) = self.rpc.get_receipt(hash).await?
                        && rcpt.status
                    {
                        return Ok(hash);
                    }
                    // Another tx consumed this refiller nonce so our signed tx can never mine -> abandon safely!
                    plan.pending_tx = None;
                    abandon_refill_plan(
                        plan,
                        state_path,
                        &format!(
                            "gasRefiller nonce {} consumed externally (latest={latest_nonce}) without receipt for {}",
                            existing.nonce, existing.tx_hash
                        ),
                    )?;
                    bail!(
                        "gasRefiller nonce {} consumed externally (latest={latest_nonce}); cleared stale refill plan",
                        existing.nonce
                    );
                }

                // Nonce still unmined (`latest_nonce <= existing.nonce`)!
                // If baseFee spiked above saved max_fee_per_gas OR the tx stalled > 20s unmined,
                // replace the EXACT SAME NONCE with >=15% bumped fees (persisted to disk BEFORE broadcast)!
                let saved_fee: u128 = existing.max_fee_per_gas.parse().unwrap_or(0);
                let saved_tip: u128 = existing.max_priority_fee_per_gas.parse().unwrap_or(0);
                let fee_stale = saved_fee < desired_fee_cap;
                let tx_stalled = now_unix.saturating_sub(existing.submitted_at_unix) >= 20;

                if fee_stale || tx_stalled {
                    let bump_15 = |v: u128| v.saturating_mul(115).div_ceil(100).max(v.saturating_add(1));
                    let new_tip = desired_tip.max(bump_15(saved_tip));
                    let new_fee = desired_fee_cap.max(bump_15(saved_fee)).max(new_tip);
                    warn!(
                        nonce = existing.nonce,
                        old_tx = %existing.tx_hash,
                        fee_stale,
                        tx_stalled,
                        "replacing unmined refill tx at exact same nonce with bumped fees"
                    );
                    return self
                        .sign_persist_and_broadcast_refill(
                            refiller,
                            state_path,
                            plan,
                            existing.nonce,
                            new_tip,
                            new_fee,
                            gas_limit,
                            value_wei,
                            calldata,
                            now_unix,
                        )
                        .await;
                }

                // Saved fees are still competitive & fresh -> idempotently rebroadcast exact signed tx!
                let raw_tx = hex::decode(existing.raw_tx_hex.trim_start_matches("0x"))?;
                if let Err(err) = self.rpc.send_raw_transaction(&raw_tx).await
                    && !is_already_known_error(&err)
                {
                    warn!(
                        error = %err,
                        tx = %existing.tx_hash,
                        "rebroadcast of pending refill tx returned error; polling receipt"
                    );
                }
                return self
                    .await_refill_outcome(plan, state_path, hash, &existing.tx_hash)
                    .await;
            }
        }

        // Case B: Fresh refill tx -> sign, PERSIST TO DISK FIRST, then broadcast!
        let nonce = self.rpc.get_nonce(refiller.address(), "latest").await?;
        self.sign_persist_and_broadcast_refill(
            refiller,
            state_path,
            plan,
            nonce,
            desired_tip,
            desired_fee_cap,
            gas_limit,
            value_wei,
            calldata,
            now_unix,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn sign_persist_and_broadcast_refill(
        &self,
        refiller: &LocalSigner,
        state_path: &Path,
        plan: &mut RefillPlan,
        nonce: u64,
        tip: u128,
        fee_cap: u128,
        gas_limit: u64,
        value_wei: u128,
        calldata: Vec<u8>,
        now_unix: i64,
    ) -> Result<[u8; 32]> {
        let signed = refiller.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce,
            max_priority_fee_per_gas: tip,
            max_fee_per_gas: fee_cap,
            gas_limit,
            to: self.prop_amm,
            value: value_wei,
            data: calldata,
            access_list: Vec::new(),
        })?;
        let tx_hex = format!("0x{}", hex::encode(signed.tx_hash));
        plan.pending_tx = Some(PendingRefillTx {
            nonce,
            tx_hash: tx_hex.clone(),
            raw_tx_hex: format!("0x{}", hex::encode(&signed.raw_tx)),
            max_fee_per_gas: fee_cap.to_string(),
            max_priority_fee_per_gas: tip.to_string(),
            submitted_at_unix: now_unix,
        });
        plan.save(state_path)?;

        let hash = match self.rpc.send_raw_transaction(&signed.raw_tx).await {
            Ok(h) => h,
            Err(err) if is_already_known_error(&err) => signed.tx_hash,
            Err(err) => return Err(err),
        };
        self.await_refill_outcome(plan, state_path, hash, &tx_hex).await
    }

    async fn await_refill_outcome(
        &self,
        plan: &mut RefillPlan,
        state_path: &Path,
        hash: [u8; 32],
        tx_hex: &str,
    ) -> Result<[u8; 32]> {
        match self.wait_refill_receipt(hash).await? {
            RefillReceiptOutcome::Confirmed => Ok(hash),
            RefillReceiptOutcome::Reverted => {
                plan.pending_tx = None;
                abandon_refill_plan(plan, state_path, &format!("refill tx reverted: {tx_hex}"))?;
                bail!("refill tx reverted (plan cleared for re-planning): {tx_hex}")
            }
            RefillReceiptOutcome::TimedOut => {
                bail!("refill tx confirmation timed out: {tx_hex}")
            }
        }
    }

    async fn wait_refill_receipt(&self, hash: [u8; 32]) -> Result<RefillReceiptOutcome> {
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                return Ok(if rcpt.status {
                    RefillReceiptOutcome::Confirmed
                } else {
                    RefillReceiptOutcome::Reverted
                });
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Ok(RefillReceiptOutcome::TimedOut)
    }
}
