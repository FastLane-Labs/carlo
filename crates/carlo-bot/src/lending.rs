//! Automated Neverland & Euler borrow and collateral maintenance executor.
//!
//! Runs in a non-blocking single-flight background task driven by the least-privilege
//! `lendingManager` EOA (never requiring the root `admin` key on the hot bot server).
//!
//! Safety invariants enforced on every cycle:
//! - All reads for a planning pass are pinned to one exact `head.block_tag()`.
//! - Every action runs `eth_estimateGas` + `eth_call` preflight from `lendingManager` BEFORE signing.
//! - After any confirmed repay/deposit/withdrawal, the executor refreshes `latest_block_head` and
//!   re-reads pinned canonical onchain state BEFORE computing any follow-up borrow step.
//! - Whenever at least one lending tx lands onchain, callers immediately trigger `publish_risk`
//!   so `lendingSequence` and updated debt exposure propagate without waiting for the 15s timer.

use crate::rpc::{BlockHead, RpcClient};
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::config::BotConfig;
use carlo_core::execution::{TxSubmitOutcome, compute_priority_fee};
use carlo_core::lending::{
    EulerVaultState, LendingAction, LendingSnapshot, NeverlandCollateralState,
    NeverlandReserveState, NeverlandState, WAD_18, plan_lending_protective_step, plan_lending_step,
};
use carlo_core::refill::mon_to_wei;
use carlo_core::signer::{Eip1559Tx, LocalSigner, base_fee_cap};
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{
    addr_matches_hex, encode_euler_borrow_call, encode_euler_deposit_collateral_call,
    encode_euler_repay_call, encode_euler_withdraw_collateral_call,
    encode_neverland_borrow_many_call, encode_neverland_repay_many_call,
    encode_neverland_supply_collateral_call, encode_neverland_withdraw_collateral_call,
    format_address,
};
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

#[derive(Clone, Debug)]
pub struct LendingCycleOutcome {
    pub executed_any: bool,
    pub had_error: bool,
    pub critical_unrecoverable: bool,
    pub latest_head: BlockHead,
    pub latest_snapshot: DecodedPoolSnapshot,
}

/// Runs up to `cfg.runtime.lending_max_phases_per_cycle` strictly ordered lending maintenance
/// phases, re-reading pinned canonical onchain state between every phase.
#[allow(clippy::too_many_arguments)]
pub async fn run_lending_cycle(
    cfg: &BotConfig,
    rpc: &RpcClient,
    lending_manager: &LocalSigner,
    prop_amm: [u8; 20],
    token_prices_usd: &[Option<f64>],
    initial_head: &BlockHead,
    initial_snap: &DecodedPoolSnapshot,
    protective_only: bool,
) -> Result<LendingCycleOutcome> {
    if !cfg.lending.enabled {
        return Ok(LendingCycleOutcome {
            executed_any: false,
            had_error: false,
            critical_unrecoverable: false,
            latest_head: initial_head.clone(),
            latest_snapshot: initial_snap.clone(),
        });
    }

    let mgr_addr = lending_manager.address();
    let low_gas_wei = mon_to_wei(cfg.runtime.maintenance_low_balance_warn_mon);
    if let Ok(bal) = rpc.get_balance_at(mgr_addr, &initial_head.block_tag()).await
        && bal < low_gas_wei
    {
        warn!(
            lending_manager = %format_address(&mgr_addr),
            balance_mon = (bal as f64) / 1e18,
            warn_mon = cfg.runtime.maintenance_low_balance_warn_mon,
            "lendingManager EOA MON gas balance is low; top up to avoid missed maintenance"
        );
    }

    let mut head = initial_head.clone();
    let mut snap = initial_snap.clone();
    let mut executed_any = false;
    let mut critical_unrecoverable = false;
    let max_phases = cfg.runtime.lending_max_phases_per_cycle.max(1);

    for phase in 0..max_phases {
        let phase_protective_only = protective_only || snap.paused || snap.shadow_mode;
        let lending_snap =
            read_lending_snapshot(cfg, rpc, prop_amm, token_prices_usd, &head, &snap).await?;
        let plan = if phase_protective_only {
            plan_lending_protective_step(&cfg.lending, &lending_snap)
        } else {
            plan_lending_step(&cfg.lending, &lending_snap)
        };
        if plan.actions.is_empty() {
            // Surface unrecoverable critical health / coverage immediately so operators get paged!
            if let Some(nv) = lending_snap.neverland.as_ref()
                && nv.total_debt_base > 0
                && nv.health_factor_wad != u128::MAX
            {
                let hf = (nv.health_factor_wad as f64) / (WAD_18 as f64);
                if hf <= cfg.lending.neverland.critical_health_factor {
                    critical_unrecoverable = true;
                    error!(
                        health_factor = format!("{hf:.3}"),
                        critical_hf = cfg.lending.neverland.critical_health_factor,
                        debt_usd = (nv.total_debt_base as f64) / 1e8,
                        collateral_usd = (nv.total_collateral_base as f64) / 1e8,
                        "CRITICAL: Neverland health factor at/below critical threshold with NO idle debt tokens, NO idle collateral, and NO cross-venue donor available — manual collateral/repay required immediately!"
                    );
                }
            }
            for v in &lending_snap.euler {
                if v.debt_assets > 0 && v.liability_value > 0 {
                    let cov = (v.collateral_value as f64) / (v.liability_value as f64);
                    if cov <= cfg.lending.euler.critical_coverage {
                        critical_unrecoverable = true;
                        error!(
                            liability_vault = %format_address(&v.liability_vault),
                            coverage = format!("{cov:.3}"),
                            critical_coverage = cfg.lending.euler.critical_coverage,
                            "CRITICAL: Euler vault coverage at/below critical threshold with NO idle debt tokens, NO idle collateral, and NO cross-venue donor available — manual collateral/repay required immediately!"
                        );
                    }
                }
            }
            break;
        }

        let mut phase_executed = false;
        for action in &plan.actions {
            match execute_lending_action(cfg, rpc, lending_manager, prop_amm, &head, action).await {
                Ok(true) => {
                    executed_any = true;
                    phase_executed = true;
                }
                Ok(false) => {
                    // Preflight rejected or skipped cleanly with zero gas spent.
                }
                Err(err) => {
                    warn!(phase, action = ?action, error = %err, "lending maintenance action failed");
                    // Refresh snapshot if an earlier action in this phase already mutated lendingSequence!
                    if phase_executed
                        && let Ok(next_head) = rpc.latest_block_head().await
                        && let Ok(next_snap) = rpc.read_prop_amm_state_at(prop_amm, &next_head.block_tag()).await
                    {
                        head = next_head;
                        snap = next_snap;
                    }
                    // Stop this cycle safely; next tick re-reads canonical state from scratch.
                    return Ok(LendingCycleOutcome {
                        executed_any,
                        had_error: true,
                        critical_unrecoverable,
                        latest_head: head,
                        latest_snapshot: snap,
                    });
                }
            }
        }

        if !phase_executed {
            break;
        }

        // Always re-read canonical head + atomic Page 0 snapshot after any confirmed lending
        // mutation (including terminal Phase 5 collateral withdrawals!) so `latest_snapshot`
        // carries the updated `lendingSequence` for the immediate post-capital `pushRiskParams`.
        head = rpc.latest_block_head().await?;
        snap = rpc.read_prop_amm_state_at(prop_amm, &head.block_tag()).await?;
        if !plan.needs_resync_followup {
            break;
        }
    }

    Ok(LendingCycleOutcome {
        executed_any,
        had_error: false,
        critical_unrecoverable,
        latest_head: head,
        latest_snapshot: snap,
    })
}

async fn read_lending_snapshot(
    cfg: &BotConfig,
    rpc: &RpcClient,
    prop_amm: [u8; 20],
    token_prices_usd: &[Option<f64>],
    head: &BlockHead,
    snap: &DecodedPoolSnapshot,
) -> Result<LendingSnapshot> {
    let block_tag = head.block_tag();
    let run_neverland = cfg.lending.neverland.enabled
        && snap.neverland_pool != [0u8; 20]
        && snap.neverland_provider != [0u8; 20]
        && snap.neverland_oracle != [0u8; 20]
        && snap.neverland_collateral != [0u8; 20];
    let run_euler = cfg.lending.euler.enabled && snap.euler_evc != [0u8; 20];

    let (neverland, euler) = tokio::try_join!(
        async {
            if run_neverland {
                Ok(Some(
                    read_neverland_state(cfg, rpc, prop_amm, snap, &block_tag).await?,
                ))
            } else {
                Ok(None)
            }
        },
        async {
            if run_euler {
                read_euler_states(cfg, rpc, prop_amm, token_prices_usd, snap, &block_tag).await
            } else {
                Ok(Vec::new())
            }
        },
    )?;

    let mut state = LendingSnapshot { neverland, euler };
    isolate_invalid_targets(&cfg.lending, &mut state);
    Ok(state)
}

// Validate routine requests against the actual reserves and vaults. Keep the
// pinned positions available to independently authorized protective actions.
fn isolate_invalid_targets(cfg: &carlo_core::config::LendingConfig, state: &mut LendingSnapshot) {
    if cfg.neverland.enabled
        && let Some(key) = cfg.neverland.target_borrows_usd.keys().find(|key| {
            !state.neverland.as_ref().is_some_and(|nv| {
                nv.reserves
                    .iter()
                    .any(|r| r.symbol.eq_ignore_ascii_case(key) || addr_matches_hex(&r.asset, key))
            })
        })
    {
        error!(target = %key, "unknown Neverland reserve, skipping routine Neverland targets");
        if let Some(nv) = &mut state.neverland {
            for reserve in &mut nv.reserves {
                reserve.target_borrow_usd = None;
            }
        }
    }
    if cfg.euler.enabled
        && let Some(key) = cfg.euler.target_borrows_usd.keys().find(|key| {
            !state
                .euler
                .iter()
                .any(|vault| addr_matches_hex(&vault.liability_vault, key))
        })
    {
        error!(target = %key, "unknown Euler vault, skipping routine Euler targets");
        for vault in &mut state.euler {
            vault.target_borrow_usd = None;
        }
    }
}

async fn read_neverland_state(
    cfg: &BotConfig,
    rpc: &RpcClient,
    prop_amm: [u8; 20],
    snap: &DecodedPoolSnapshot,
    block_tag: &str,
) -> Result<NeverlandState> {
    let provider = snap.neverland_provider;
    let col_asset = snap.neverland_collateral;
    let col_tok = snap
        .tokens
        .iter()
        .find(|t| t.address == col_asset)
        .ok_or_else(|| {
            anyhow!(
                "Neverland collateral {} is not in active PropAMM token registry",
                format_address(&col_asset)
            )
        })?;

    let collateral_fut = async {
        let (acct, col_pos, col_price, col_cfg, col_caps, col_tokens, col_wallet) = tokio::try_join!(
            rpc.read_neverland_account_data_at(prop_amm, block_tag),
            rpc.read_neverland_reserve_position_at(prop_amm, col_asset, block_tag),
            rpc.read_neverland_asset_price_at(prop_amm, col_asset, block_tag),
            rpc.read_neverland_reserve_config_at(provider, col_asset, block_tag),
            rpc.read_neverland_reserve_caps_at(provider, col_asset, block_tag),
            rpc.read_neverland_reserve_tokens_at(provider, col_asset, block_tag),
            rpc.read_erc20_balance_at(col_asset, prop_amm, block_tag),
        )?;
        if col_cfg.decimals != col_tok.decimals {
            bail!(
                "Neverland collateral decimals mismatch for {}: provider={} registry={}",
                format_address(&col_asset),
                col_cfg.decimals,
                col_tok.decimals
            );
        }
        let total_a_token_supply = if col_tokens.0 != [0u8; 20] {
            rpc.read_erc20_total_supply_at(col_tokens.0, block_tag).await?
        } else {
            0
        };
        Ok::<_, anyhow::Error>((
            acct,
            col_pos,
            col_price,
            col_cfg,
            col_caps,
            col_wallet,
            total_a_token_supply,
        ))
    };

    // Read every Neverland-listed reserve in parallel concurrently with collateral queries.
    let reserves_fut = async {
        let mut set: JoinSet<Result<Option<NeverlandReserveState>>> = JoinSet::new();
        for tok in &snap.tokens {
            let borrow_allowed = ((snap.neverland_borrow_mask >> tok.index) & 1) != 0;
            let tok_addr = tok.address;
            let tok_dec = tok.decimals;
            let sym = cfg
                .find_token_by_address(&tok_addr)
                .map(|t| t.symbol.clone())
                .unwrap_or_else(|| format_address(&tok_addr));
            let target_usd = lookup_neverland_target_usd(cfg, &sym, &tok_addr);

            // Always inspect allowed borrow assets, configured targets, or any non-collateral asset that might carry debt.
            let rpc_c = rpc.clone();
            let tag = block_tag.to_owned();
            set.spawn(async move {
                let (a_tok, s_debt, v_debt) = rpc_c
                    .read_neverland_reserve_tokens_at(provider, tok_addr, &tag)
                    .await?;
                if a_tok == [0u8; 20] && s_debt == [0u8; 20] && v_debt == [0u8; 20] {
                    return Ok(None);
                }
                let (pos, price_base, r_cfg, r_caps, wallet, avail_liq, v_sup, s_sup) = tokio::try_join!(
                    rpc_c.read_neverland_reserve_position_at(prop_amm, tok_addr, &tag),
                    rpc_c.read_neverland_asset_price_at(prop_amm, tok_addr, &tag),
                    rpc_c.read_neverland_reserve_config_at(provider, tok_addr, &tag),
                    rpc_c.read_neverland_reserve_caps_at(provider, tok_addr, &tag),
                    rpc_c.read_erc20_balance_at(tok_addr, prop_amm, &tag),
                    async {
                        if a_tok != [0u8; 20] {
                            rpc_c.read_erc20_balance_at(tok_addr, a_tok, &tag).await
                        } else {
                            Ok(0)
                        }
                    },
                    async {
                        if v_debt != [0u8; 20] {
                            rpc_c.read_erc20_total_supply_at(v_debt, &tag).await
                        } else {
                            Ok(0)
                        }
                    },
                    async {
                        if s_debt != [0u8; 20] {
                            rpc_c.read_erc20_total_supply_at(s_debt, &tag).await
                        } else {
                            Ok(0)
                        }
                    },
                )?;
                if r_cfg.decimals != tok_dec {
                    bail!(
                        "Neverland reserve decimals mismatch for {sym}: provider={} registry={tok_dec}",
                        r_cfg.decimals
                    );
                }
                if !borrow_allowed && pos.current_variable_debt == 0 && target_usd.is_none() {
                    return Ok(None);
                }
                let scale = 10u128.pow(u32::from(tok_dec));
                Ok(Some(NeverlandReserveState {
                    asset: tok_addr,
                    symbol: sym,
                    decimals: tok_dec,
                    borrow_allowed_onchain: borrow_allowed,
                    is_active: r_cfg.is_active,
                    is_frozen: r_cfg.is_frozen,
                    borrowing_enabled: r_cfg.borrowing_enabled,
                    price_base,
                    current_variable_debt: pos.current_variable_debt,
                    wallet_balance: wallet,
                    available_liquidity: avail_liq,
                    total_protocol_debt: v_sup.saturating_add(s_sup),
                    borrow_cap_raw: r_caps.borrow_cap_whole.saturating_mul(scale),
                    target_borrow_usd: target_usd,
                }))
            });
        }

        let mut reserves = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Some(res) = joined.context("Neverland reserve reader panicked")?? {
                reserves.push(res);
            }
        }
        reserves.sort_by_key(|r| r.asset);
        Ok::<_, anyhow::Error>(reserves)
    };

    let (
        (acct, col_pos, col_price, col_cfg, col_caps, col_wallet, total_a_token_supply),
        reserves,
    ) = tokio::try_join!(collateral_fut, reserves_fut)?;
    let col_scale = 10u128.pow(u32::from(col_tok.decimals));
    let supply_cap_raw = col_caps.supply_cap_whole.saturating_mul(col_scale);

    Ok(NeverlandState {
        total_collateral_base: acct.total_collateral_base,
        total_debt_base: acct.total_debt_base,
        available_borrows_base: acct.available_borrows_base,
        current_lt_bps: acct.current_liquidation_threshold_bps,
        account_ltv_bps: acct.ltv_bps,
        health_factor_wad: acct.health_factor_wad,
        collateral: NeverlandCollateralState {
            asset: col_asset,
            decimals: col_tok.decimals,
            price_base: col_price,
            a_token_balance: col_pos.current_a_token_balance,
            usage_as_collateral: col_pos.usage_as_collateral_enabled,
            wallet_balance: col_wallet,
            ltv_bps: col_cfg.ltv_bps,
            liquidation_threshold_bps: col_cfg.liquidation_threshold_bps,
            is_active: col_cfg.is_active,
            is_frozen: col_cfg.is_frozen,
            supply_cap_raw,
            total_a_token_supply,
        },
        reserves,
    })
}

async fn read_euler_states(
    cfg: &BotConfig,
    rpc: &RpcClient,
    prop_amm: [u8; 20],
    token_prices_usd: &[Option<f64>],
    snap: &DecodedPoolSnapshot,
    block_tag: &str,
) -> Result<Vec<EulerVaultState>> {
    let vaults = rpc.read_euler_vaults_at(prop_amm, block_tag).await?;
    let mut set: JoinSet<Result<EulerVaultState>> = JoinSet::new();
    for vault in vaults {
        let rpc_c = rpc.clone();
        let tag = block_tag.to_owned();
        let target_usd = lookup_euler_target_usd(cfg, &vault);
        let tokens_clone = snap.tokens.clone();
        let prices_clone = token_prices_usd.to_vec();

        set.spawn(async move {
            let (pos, paused) = tokio::try_join!(
                rpc_c.read_euler_vault_position_at(prop_amm, vault, &tag),
                rpc_c.read_euler_vault_borrow_paused_at(prop_amm, vault, &tag),
            )?;
            let (borrow_ltv_bps, vault_cash, debt_wallet, col_wallet) = tokio::try_join!(
                async {
                    // With live coverage, sizing already uses the vault's observed ratio.
                    if (pos.debt_assets > 0
                        && pos.liability_value > 0
                        && pos.collateral_assets > 0
                        && pos.collateral_value > 0)
                        || (target_usd.unwrap_or_default() <= 0.0 && pos.debt_assets == 0)
                    {
                        return Ok(0u16);
                    }
                    let data = carlo_core::wire::encode_address_arg_call(
                        "LTVBorrow(address)",
                        pos.collateral_vault,
                    );
                    let result = rpc_c.eth_call_at(vault, &data, &tag).await?;
                    if result.len() < 32 || result[..30].iter().any(|b| *b != 0) {
                        anyhow::bail!("invalid Euler LTVBorrow result");
                    }
                    Ok(u16::from_be_bytes([result[30], result[31]]))
                },
                rpc_c.read_erc20_balance_at(pos.debt_asset, vault, &tag),
                rpc_c.read_erc20_balance_at(pos.debt_asset, prop_amm, &tag),
                rpc_c.read_erc20_balance_at(pos.collateral_asset, prop_amm, &tag),
            )?;

            let resolve_dec_px = |asset: [u8; 20]| -> Result<(u8, f64)> {
                let (idx, tok) = tokens_clone
                    .iter()
                    .enumerate()
                    .find(|(_, t)| t.address == asset)
                    .ok_or_else(|| {
                        anyhow!(
                            "Euler vault {} asset {} not in PropAMM token registry",
                            format_address(&vault),
                            format_address(&asset)
                        )
                    })?;
                let px = prices_clone
                    .get(idx)
                    .copied()
                    .flatten()
                    .or(tok.price_usd)
                    .ok_or_else(|| {
                        anyhow!(
                            "missing USD price for Euler asset {} on vault {}",
                            format_address(&asset),
                            format_address(&vault)
                        )
                    })?;
                Ok((tok.decimals, px))
            };

            let (col_dec, col_px) = resolve_dec_px(pos.collateral_asset)?;
            let (debt_dec, debt_px) = resolve_dec_px(pos.debt_asset)?;

            Ok(EulerVaultState {
                borrow_ltv_bps,
                liability_vault: vault,
                collateral_vault: pos.collateral_vault,
                collateral_asset: pos.collateral_asset,
                collateral_decimals: col_dec,
                collateral_price_usd: col_px,
                collateral_wallet_balance: col_wallet,
                debt_asset: pos.debt_asset,
                debt_decimals: debt_dec,
                debt_price_usd: debt_px,
                debt_wallet_balance: debt_wallet,
                vault_cash_available: vault_cash,
                borrow_paused: paused,
                collateral_assets: pos.collateral_assets,
                collateral_shares: pos.collateral_shares,
                debt_assets: pos.debt_assets,
                collateral_value: pos.collateral_value,
                liability_value: pos.liability_value,
                target_borrow_usd: target_usd,
            })
        });
    }

    let mut out = Vec::new();
    while let Some(joined) = set.join_next().await {
        out.push(joined.context("Euler vault reader panicked")??);
    }
    out.sort_by_key(|v| v.liability_vault);
    Ok(out)
}

async fn execute_lending_action(
    cfg: &BotConfig,
    rpc: &RpcClient,
    lending_manager: &LocalSigner,
    prop_amm: [u8; 20],
    head: &BlockHead,
    action: &LendingAction,
) -> Result<bool> {
    let (calldata, reason) = encode_lending_action(action)?;
    let from = lending_manager.address();

    // 1. Mandatory preflight: estimateGas + eth_call simulation BEFORE spending gas!
    let est_gas = match rpc.estimate_gas(from, prop_amm, &calldata, 0, &[]).await {
        Ok(g) => g,
        Err(err) => {
            warn!(reason, error = %err, "lending preflight eth_estimateGas failed; skipping tx (zero gas spent)");
            return Ok(false);
        }
    };
    let factor = 1.0 + cfg.gas.auto_gas_headroom_pct / 100.0;
    let gas_limit = ((est_gas as f64) * factor).ceil() as u64;
    let (preflight_res, nonce_res) = tokio::join!(
        rpc.eth_call_from_at(from, prop_amm, &calldata, 0, Some(gas_limit), "latest"),
        rpc.get_nonce(from, "latest"),
    );
    if let Err(err) = preflight_res {
        warn!(reason, error = %err, "lending preflight eth_call reverted; skipping tx (zero gas spent)");
        return Ok(false);
    }

    // 2. Sign & broadcast from `lendingManager`
    let nonce = nonce_res?;
    let tip = compute_priority_fee(
        head.base_fee_wei,
        cfg.gas.priority_fee_pct_of_base_fee,
        cfg.gas.min_priority_fee_gwei,
    );
    let fee_cap = base_fee_cap(head.base_fee_wei, cfg.gas.base_fee_headroom_blocks)
        .saturating_add(tip)
        .max(tip);
    let signed = lending_manager.sign_eip1559(&Eip1559Tx {
        chain_id: cfg.chain.chain_id,
        nonce,
        max_priority_fee_per_gas: tip,
        max_fee_per_gas: fee_cap,
        gas_limit,
        to: prop_amm,
        value: 0,
        data: calldata,
        access_list: Vec::new(),
    })?;

    let tx_hash = signed.tx_hash;
    let delivery_unknown = match rpc
        .send_raw_transaction_checked(&signed.raw_tx, tx_hash)
        .await
    {
        TxSubmitOutcome::Accepted | TxSubmitOutcome::AlreadyKnown { .. } => None,
        TxSubmitOutcome::DeliveryUnknown { reason } => {
            warn!(
                reason,
                nonce,
                gas_limit,
                tx = %format!("0x{}", hex::encode(tx_hash)),
                error = %reason,
                "PropAMM lending maintenance tx delivery uncertain; polling signed tx receipt"
            );
            Some(reason)
        }
        TxSubmitOutcome::NotSent { reason } | TxSubmitOutcome::Rejected { reason } => {
            bail!("lending maintenance tx submission failed ({reason})");
        }
    };
    info!(
        reason,
        nonce,
        gas_limit,
        tx = %format!("0x{}", hex::encode(tx_hash)),
        "submitted PropAMM lending maintenance transaction"
    );

    // 3. Wait for receipt before continuing to next phase!
    let deadline = Instant::now() + Duration::from_secs(cfg.runtime.receipt_timeout_secs);
    while Instant::now() < deadline {
        if let Some(rcpt) = rpc.get_receipt(tx_hash).await? {
            if rcpt.status {
                info!(
                    reason,
                    block = rcpt.block_number,
                    gas_used = rcpt.gas_used,
                    tx = %format!("0x{}", hex::encode(tx_hash)),
                    "confirmed PropAMM lending maintenance transaction"
                );
                return Ok(true);
            }
            bail!(
                "lending maintenance tx reverted onchain (reason={reason}, tx=0x{})",
                hex::encode(tx_hash)
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    if let Some(err) = delivery_unknown {
        bail!(
            "lending maintenance tx delivery uncertain ({err}) and timed out waiting for receipt (reason={reason}, tx=0x{})",
            hex::encode(tx_hash)
        );
    }
    bail!(
        "lending maintenance tx timed out waiting for receipt (reason={reason}, tx=0x{})",
        hex::encode(tx_hash)
    )
}

fn encode_lending_action(action: &LendingAction) -> Result<(Vec<u8>, &'static str)> {
    match action {
        LendingAction::NeverlandRepayMany { assets, amounts, reason } => {
            let words: Vec<_> = amounts.iter().map(|a| a.to_word()).collect();
            Ok((encode_neverland_repay_many_call(assets, &words)?, *reason))
        }
        LendingAction::NeverlandSupplyCollateral {
            amount,
            use_as_collateral,
            reason,
        } => Ok((
            encode_neverland_supply_collateral_call(*amount, *use_as_collateral),
            *reason,
        )),
        LendingAction::NeverlandWithdrawCollateral { amount, reason } => {
            Ok((encode_neverland_withdraw_collateral_call(amount.to_word()), *reason))
        }
        LendingAction::NeverlandBorrowMany { assets, amounts, reason } => {
            Ok((encode_neverland_borrow_many_call(assets, amounts)?, *reason))
        }
        LendingAction::EulerRepay {
            liability_vault,
            amount,
            reason,
        } => Ok((encode_euler_repay_call(*liability_vault, amount.to_word()), *reason)),
        LendingAction::EulerDepositCollateral {
            liability_vault,
            amount,
            enable_account,
            reason,
        } => Ok((
            encode_euler_deposit_collateral_call(*liability_vault, *amount, *enable_account),
            *reason,
        )),
        LendingAction::EulerWithdrawCollateral {
            liability_vault,
            amount,
            reason,
        } => Ok((
            encode_euler_withdraw_collateral_call(*liability_vault, amount.to_word()),
            *reason,
        )),
        LendingAction::EulerBorrow {
            liability_vault,
            amount,
            reason,
        } => Ok((encode_euler_borrow_call(*liability_vault, *amount), *reason)),
    }
}

fn lookup_neverland_target_usd(cfg: &BotConfig, symbol: &str, addr: &[u8; 20]) -> Option<f64> {
    for (k, &v) in &cfg.lending.neverland.target_borrows_usd {
        if k.eq_ignore_ascii_case(symbol) || addr_matches_hex(addr, k) {
            return Some(v);
        }
    }
    None
}

fn lookup_euler_target_usd(cfg: &BotConfig, vault: &[u8; 20]) -> Option<f64> {
    for (k, &v) in &cfg.lending.euler.target_borrows_usd {
        if addr_matches_hex(vault, k) {
            return Some(v);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use carlo_core::{config::LendingConfig, lending::BASE_UNIT_8};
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
    fn stale_routine_targets_leave_emergency_repays_available() {
        let mut cfg = LendingConfig {
            enabled: true,
            ..Default::default()
        };
        cfg.neverland.enabled = true;
        cfg.euler.enabled = true;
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
            target_borrow_usd: Some(10_000.0),
        };
        let mut nv = base_neverland();
        nv.reserves[0].current_variable_debt = WAD_18;
        nv.reserves[0].wallet_balance = WAD_18;
        nv.total_debt_base = 2_000 * BASE_UNIT_8;
        nv.health_factor_wad = WAD_18;
        cfg.euler
            .target_borrows_usd
            .insert(format_address(&[0xdd; 20]), 1.0);
        let mut snap = LendingSnapshot {
            neverland: Some(nv),
            euler: vec![euler],
        };
        isolate_invalid_targets(&cfg, &mut snap);
        assert_eq!(snap.euler[0].target_borrow_usd, None);
        assert!(matches!(
            plan_lending_step(&cfg, &snap).actions.first(),
            Some(LendingAction::NeverlandRepayMany { .. })
        ));
        cfg.euler.target_borrows_usd.clear();
        cfg.neverland
            .target_borrows_usd
            .insert("missing".into(), 0.);
        snap.neverland = Some(base_neverland());
        let v = &mut snap.euler[0];
        v.debt_assets = WAD_18;
        v.debt_wallet_balance = WAD_18;
        v.liability_value = WAD_18;
        v.collateral_value = WAD_18;
        isolate_invalid_targets(&cfg, &mut snap);
        assert_eq!(
            snap.neverland.as_ref().unwrap().reserves[0].target_borrow_usd,
            None
        );
        assert!(matches!(
            plan_lending_step(&cfg, &snap).actions.first(),
            Some(LendingAction::EulerRepay { .. })
        ));
    }
}
