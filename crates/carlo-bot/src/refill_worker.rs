//! Durable write-ahead `gasRefiller` EOA refill and native-bid-reserve maintenance worker.
//!
//! Runs off the hot Core thread on Tokio so slow refill receipt waits never stall trading.

use crate::rpc::{BlockHead, RpcClient};
use anyhow::{Result, anyhow, bail};
use carlo_core::config::BotConfig;
use carlo_core::execution::{TxSubmitOutcome, compute_fee_cap, compute_priority_fee};
use carlo_core::refill::{
    PendingRefillTx, RefillInputs, RefillPlan, build_refill_plan, mon_to_wei,
};
use carlo_core::signer::{Eip1559Tx, LocalSigner, SignedTx};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{
    encode_maintain_native_reserve_call, encode_refill_updaters_call, format_address, parse_address,
};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{info, warn};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RefillReceiptOutcome {
    Confirmed,
    Reverted,
    TimedOut,
}

async fn load_refill_plan_async(state_path: &Path) -> Result<Option<RefillPlan>> {
    let path = state_path.to_path_buf();
    tokio::task::spawn_blocking(move || RefillPlan::load(&path))
        .await
        .map_err(|e| anyhow!("refill state load task panicked: {e}"))?
}

async fn save_refill_plan_async(plan: &RefillPlan, state_path: &Path) -> Result<()> {
    let plan = plan.clone();
    let path = state_path.to_path_buf();
    tokio::task::spawn_blocking(move || plan.save(&path))
        .await
        .map_err(|e| anyhow!("refill state save task panicked: {e}"))?
}

async fn abandon_refill_plan(plan: &mut RefillPlan, state_path: &Path, reason: &str) -> Result<()> {
    warn!(
        attempt = %plan.attempt_id,
        reason = %reason,
        "abandoning stuck/reverted refill plan; next cycle will re-plan from live balances"
    );
    plan.completed = true;
    save_refill_plan_async(plan, state_path).await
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

    let (refiller_native_wei, (native_floor_wei, native_target_wei), contract_wmon_wei) =
        tokio::try_join!(
            rpc.get_balance_at(refiller.address(), &block_tag),
            rpc.read_native_reserve_config_at(prop_amm, &block_tag),
            async {
                if wmon != [0u8; 20] {
                    rpc.read_erc20_balance_at(wmon, prop_amm, &block_tag).await
                } else {
                    Ok(0)
                }
            },
        )?;
    let low_warn_wei = mon_to_wei(cfg.runtime.maintenance_low_balance_warn_mon);
    if refiller_native_wei < low_warn_wei {
        warn!(
            gas_refiller = %format_address(&refiller.address()),
            balance_mon = (refiller_native_wei as f64) / 1e18,
            warn_mon = cfg.runtime.maintenance_low_balance_warn_mon,
            "gasRefiller EOA MON balance is low; top up so refills and reserve maintenance can execute"
        );
    }

    let existing = load_refill_plan_async(&state_path)
        .await?
        .filter(|p| !p.completed);
    if let Some(p) = &existing
        && !p.matches_scope(cfg.chain.chain_id, &prop_amm, &refiller.address())
    {
        bail!(
            "refill state file {} belongs to another chain/pool/refiller; refusing to resume",
            state_path.display()
        );
    }
    // Older files can contain an unsigned plan from before gas estimation.
    // Only a signed transaction binds us to the old funding assumptions.
    let mut plan = match existing {
        Some(p) if p.pending_tx.is_some() => p,
        _ => {
            // Read fresh balances for EVERY updater concurrently before planning to prevent double-funding.
            let mut set: JoinSet<Result<(usize, [u8; 20], u128)>> = JoinSet::new();
            for (idx, &addr) in updater_addrs.iter().enumerate() {
                let rpc_c = rpc.clone();
                let tag = block_tag.clone();
                set.spawn(async move {
                    let bal = rpc_c.get_balance_at(addr, &tag).await?;
                    Ok((idx, addr, bal))
                });
            }
            let mut indexed = Vec::with_capacity(updater_addrs.len());
            while let Some(joined) = set.join_next().await {
                indexed.push(joined.map_err(|e| anyhow!("updater balance task panicked: {e}"))??);
            }
            indexed.sort_by_key(|(idx, _, _)| *idx);
            let updaters: Vec<([u8; 20], u128)> =
                indexed.into_iter().map(|(_, addr, bal)| (addr, bal)).collect();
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
            new_plan
        }
    };

    if let Some(pending) = &plan.pending_tx {
        let tx_hash = parse_bytes32(&pending.tx_hash)?;
        if let Some(rcpt) = rpc.get_receipt(tx_hash).await? {
            if rcpt.status {
                plan.completed = true;
                save_refill_plan_async(&plan, &state_path).await?;
                info!(attempt = %plan.attempt_id, "previous refillUpdaters tx confirmed");
                return Ok(());
            }
            abandon_refill_plan(&mut plan, &state_path, "previous refill tx reverted").await?;
            return Ok(());
        }
    }

    let acct = rpc
        .get_account_snapshot(refiller.address(), head.block_number)
        .await?;

    if let Some(pending) = &plan.pending_tx {
        let tx_hash = parse_bytes32(&pending.tx_hash)?;
        if acct.latest_nonce > pending.nonce {
            abandon_refill_plan(&mut plan, &state_path, "refiller nonce advanced past pending")
                .await?;
            return Ok(());
        }
        if !pending.broadcast_accepted {
            // A lost acknowledgement can mean the transaction is already
            // live. Retry its exact bytes, without another estimate or signature.
            let raw_tx = hex::decode(pending.raw_tx_hex.trim_start_matches("0x"))?;
            return broadcast_refill(
                cfg,
                rpc,
                &mut plan,
                &state_path,
                SignedTx { raw_tx, tx_hash },
            )
            .await;
        }
    }

    let mut recipient_addrs = Vec::with_capacity(plan.recipients.len());
    let mut recipient_amts = Vec::with_capacity(plan.recipients.len());
    for r in &plan.recipients {
        recipient_addrs.push(parse_address(&r.to_hex)?);
        recipient_amts.push(r.amount_wei.parse::<u128>()?);
    }
    let msg_value_wei: u128 = plan.msg_value_wei.parse()?;
    let unwrap_wmon_wei: u128 = plan.unwrap_wmon_wei.parse()?;
    let calldata = encode_refill_updaters_call(&recipient_addrs, &recipient_amts, unwrap_wmon_wei)?;

    let gas_limit = match rpc
        .estimate_gas(refiller.address(), prop_amm, &calldata, msg_value_wei, &[])
        .await
    {
        Ok(est) => ((est as f64) * (1. + cfg.gas.auto_gas_headroom_pct / 100.)).ceil() as u64,
        Err(err) => anyhow::bail!("refill estimate unavailable: {err}"),
    };

    let bump_pct = u128::from(cfg.senders.replacement_bump_pct);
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
        cfg.senders.refill.replacement_fee_multiple,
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
    save_refill_plan_async(&plan, &state_path).await?;

    broadcast_refill(cfg, rpc, &mut plan, &state_path, signed).await
}

async fn broadcast_refill(
    cfg: &BotConfig,
    rpc: &RpcClient,
    plan: &mut RefillPlan,
    state_path: &Path,
    signed: SignedTx,
) -> Result<()> {
    match rpc
        .send_raw_transaction_checked(&signed.raw_tx, signed.tx_hash)
        .await
    {
        TxSubmitOutcome::Accepted | TxSubmitOutcome::AlreadyKnown { .. } => {}
        TxSubmitOutcome::Rejected { reason } => {
            // If a prior mid-send crash actually placed a tx into mempool at this nonce, mark it
            // accepted so the next cycle bumps replacement fees once.
            let msg = reason.to_ascii_lowercase();
            if (msg.contains("replacement transaction underpriced") || msg.contains("underpriced"))
                && let Some(p) = plan.pending_tx.as_mut()
            {
                p.broadcast_accepted = true;
                let _ = save_refill_plan_async(plan, state_path).await;
            }
            return Err(anyhow!(reason));
        }
        TxSubmitOutcome::NotSent { reason } => {
            return Err(anyhow!(reason));
        }
        TxSubmitOutcome::DeliveryUnknown { reason } => {
            // Leave `broadcast_accepted = false` on disk so the next cycle checks receipt/nonce
            // first and replays the exact signed bytes if still unmined.
            warn!(
                attempt = %plan.attempt_id,
                tx = %format!("0x{}", hex::encode(signed.tx_hash)),
                reason = %reason,
                "refillUpdaters delivery uncertain; preserving pending plan for next cycle"
            );
            return Err(anyhow!(reason));
        }
    }

    if let Some(p) = plan.pending_tx.as_mut() {
        p.broadcast_accepted = true;
        save_refill_plan_async(plan, state_path).await?;
    }

    match wait_for_refill_receipt(
        rpc,
        signed.tx_hash,
        Duration::from_secs(cfg.runtime.receipt_timeout_secs),
    )
    .await
    {
        RefillReceiptOutcome::Confirmed => {
            plan.completed = true;
            save_refill_plan_async(plan, state_path).await?;
            info!(
                attempt = %plan.attempt_id,
                recipients = plan.recipients.len(),
                "atomic refillUpdaters confirmed"
            );
        }
        RefillReceiptOutcome::Reverted => {
            abandon_refill_plan(plan, state_path, "refillUpdaters reverted onchain").await?;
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
    let (est_res, acct_res) = tokio::join!(
        rpc.estimate_gas(refiller.address(), prop_amm, &calldata, 0, &[]),
        rpc.get_account_snapshot(refiller.address(), head.block_number),
    );
    let gas_limit = match est_res {
        Ok(est) => ((est as f64) * (1. + cfg.gas.auto_gas_headroom_pct / 100.)).ceil() as u64,
        Err(err) => anyhow::bail!("reserve estimate unavailable: {err}"),
    };
    let acct = acct_res?;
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
    match rpc
        .send_raw_transaction_checked(&signed.raw_tx, signed.tx_hash)
        .await
    {
        TxSubmitOutcome::Accepted | TxSubmitOutcome::AlreadyKnown { .. } => {}
        TxSubmitOutcome::DeliveryUnknown { reason } => {
            warn!(
                tx = %format!("0x{}", hex::encode(signed.tx_hash)),
                reason = %reason,
                "maintainNativeReserve delivery uncertain; waiting for receipt confirmation"
            );
        }
        TxSubmitOutcome::NotSent { reason } | TxSubmitOutcome::Rejected { reason } => {
            return Err(anyhow!(reason));
        }
    }
    let _ = wait_for_refill_receipt(
        rpc,
        signed.tx_hash,
        Duration::from_secs(cfg.runtime.receipt_timeout_secs),
    )
    .await;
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
    fee_multiple: u64,
) -> (u64, u128, u128) {
    let max_tip_cap = base_tip.saturating_mul(u128::from(fee_multiple));
    let max_fee_cap = base_fee
        .saturating_mul(u128::from(fee_multiple))
        .max(max_tip_cap);

    if let Some(pending) = pending {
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
        (latest_nonce, base_tip, base_fee)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn refill_replans_unsigned_amounts_and_replays_only_the_signed_transaction() {
        use serde_json::{Value, json};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut cfg = BotConfig::load_with_options(
            &PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml"),
            true,
        )
        .unwrap();
        let path = std::env::temp_dir().join(format!(
            "carlo-refill-{}-{}.json",
            std::process::id(),
            chrono::Utc::now().timestamp_micros()
        ));
        cfg.senders.refill.state_file = path.display().to_string();
        cfg.senders.refill.trigger_mon = 1.;
        cfg.senders.refill.target_mon = 2.;
        cfg.runtime.receipt_timeout_secs = 0;
        let signer = LocalSigner::from_hex(&format!("{:064x}", 1)).unwrap();
        let mut snap = DecodedPoolSnapshot::empty_placeholder(1);
        snap.native_balance_wei = mon_to_wei(2.);
        let head = BlockHead {
            block_number: 1,
            block_hash: [1; 32],
            base_fee_wei: 1,
            timestamp: None,
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rpc =
            RpcClient::new(vec![format!("http://{}", listener.local_addr().unwrap())]).unwrap();
        let server = tokio::spawn(async move {
            let mut attempts = vec![];
            let mut estimates = 0;
            loop {
                let (mut conn, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut chunk = [0u8; 4096];
                let req: Value = loop {
                    let n = conn.read(&mut chunk).await.unwrap();
                    assert!(n > 0);
                    request.extend_from_slice(&chunk[..n]);
                    if let Some(i) = request.iter().position(|b| *b == b'{')
                        && let Ok(v) = serde_json::from_slice(&request[i..])
                    {
                        break v;
                    }
                };
                let mut done = false;
                let result = match req["method"].as_str().unwrap() {
                    "eth_getBalance" | "eth_getStorageAt" => json!({"result":"0x00"}),
                    "eth_getTransactionCount" => json!({"result":"0x7"}),
                    "eth_estimateGas" => {
                        estimates += 1;
                        if estimates == 1 { json!({"error":{"code":3,"message":"estimate failed"}}) }
                        else { json!({"result":"0x30000"}) }
                    }
                    "eth_sendRawTransaction" => {
                        attempts.push(req["params"][0].clone());
                        if attempts.len() == 1 {
                            json!({"jsonrpc": "2.0", "id": req["id"], "error": {"code": 3, "message": "ack lost"}})
                        } else {
                            let raw_hex = req["params"][0].as_str().unwrap().trim_start_matches("0x");
                            let raw = hex::decode(raw_hex).unwrap();
                            let hash = carlo_core::wire::keccak256(&raw);
                            json!({"jsonrpc": "2.0", "id": req["id"], "result": format!("0x{}", hex::encode(hash))})
                        }
                    }
                    "eth_getTransactionReceipt" if attempts.len() == 1 => json!({"result":null}),
                    "eth_getTransactionReceipt" => {
                        done = true;
                        json!({"result":{"status":"0x1","blockNumber":"0x2","gasUsed":"0x1","effectiveGasPrice":"0x1","logs":[]}})
                    }
                    other => panic!("unexpected {other}"),
                }.to_string();
                conn.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",result.len(),result).as_bytes()).await.unwrap();
                if done {
                    break (estimates, attempts);
                }
            }
        });
        let cycle = || {
            run_refill_cycle(
                &cfg,
                &rpc,
                &signer,
                [2; 20],
                [0; 20],
                &head,
                &snap,
                &[[3; 20]],
            )
        };
        assert!(
            cycle()
                .await
                .unwrap_err()
                .to_string()
                .contains("estimate failed")
        );
        assert!(!path.exists());
        // Simulate a restart with an unsigned plan from an older version.
        let old = build_refill_plan(
            "old".into(),
            &RefillInputs {
                chain_id: cfg.chain.chain_id,
                prop_amm: [2; 20],
                refiller: signer.address(),
                trigger_wei: 1,
                target_wei: 2,
                refiller_gas_reserve_wei: 0,
                refiller_native_wei: 2,
                contract_native_wei: 0,
                contract_native_floor_wei: 0,
                contract_wmon_wei: 0,
                updaters: vec![([3; 20], 0)],
            },
        )
        .unwrap();
        old.save(&path).unwrap();
        assert!(cycle().await.unwrap_err().to_string().contains("ack lost"));
        let pending = RefillPlan::load(&path).unwrap().unwrap();
        assert_eq!(pending.recipients[0].amount_wei, mon_to_wei(2.).to_string());
        assert_eq!(pending.msg_value_wei, "0");
        let signed = pending.pending_tx.unwrap();
        assert_eq!(signed.nonce, 7);
        assert!(!signed.broadcast_accepted);
        cycle().await.unwrap();
        assert!(
            RefillPlan::load(&path)
                .unwrap()
                .unwrap()
                .pending_tx
                .unwrap()
                .broadcast_accepted
        );
        cycle().await.unwrap();
        assert!(RefillPlan::load(&path).unwrap().unwrap().completed);
        let (estimates, attempts) = server.await.unwrap();
        assert_eq!(estimates, 2);
        assert_eq!(
            attempts,
            [json!(signed.raw_tx_hex), json!(signed.raw_tx_hex)]
        );
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn accepted_refill_replacements_keep_nonce_and_respect_current_fee_budget() {
        let base_tip = 2_000_000_000u128; // 2 gwei
        let base_fee = 60_000_000_000u128; // 60 gwei

        let mut accepted = PendingRefillTx {
            nonce: 7,
            tx_hash: "0x00".to_owned(),
            raw_tx_hex: "0x00".to_owned(),
            max_fee_per_gas: base_fee.to_string(),
            max_priority_fee_per_gas: base_tip.to_string(),
            submitted_at_unix: 0,
            broadcast_accepted: true,
        };
        for _ in 0..50 {
            let (n, t, f) =
                select_refill_nonce_and_fees(Some(&accepted), 7, base_tip, base_fee, 15, 20);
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
