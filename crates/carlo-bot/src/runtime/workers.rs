//! Cold-path async edge workers (`AsyncWorkers`), pluggable [`CapitalManager`], and pluggable
//! [`EffectHandler`].
//!
//! All slow HTTP/RPC I/O — recovery resnapshots, Moose depth/quote HTTP calls, Neverland/Euler
//! lending RPC reads, xStock issuer checks, durable EOA refills, onchain shadow swap probes, and
//! overdue receipt queries — executes strictly off Core's pinned thread and returns typed
//! [`Event`]s into Core's ingress channel.

use crate::lending::run_lending_cycle;
use crate::moose::{MooseClient, estimate_signed_baseline_human, extract_depth_lanes};
use crate::planning::{build_risk_input_from_slices, token_symbol_for_addr};
use crate::protocol::{
    BoxFuture, Command, Event, MooseQuoteData, MooseQuoteRequest, MooseQuoteResponse,
};
use crate::refill_worker::run_refill_cycle;
use crate::rpc::{BlockHead, RpcClient, TxReceipt};
use crate::runtime::EventSender;
use crate::telemetry::TelemetrySink;
use anyhow::{Context, Result, anyhow};
use carlo_core::chain_feed::{ChainBlockHead, ChainLog, ChainTxInclusion};
use carlo_core::config::{BorrowsMode, BotConfig, ShadowMode};
use carlo_core::signer::LocalSigner;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::taker::{
    estimate_moose_surplus_fee_human, moose_modeled_output_human,
    quantize_xstock_representable_amount,
};
use carlo_core::wire::{
    decode_moose_taker_sizing_result, encode_moose_taker_estimate_volume_call,
    encode_moose_taker_swap_calldata, format_address, pack_risk_params_payload, parse_address,
};
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tokio::task::JoinSet;
use tracing::{info, warn};

/// Result of one [`CapitalManager`] cycle.
#[derive(Clone, Debug, Default)]
pub struct CapitalCycleOutcome {
    pub actions_executed: usize,
    pub trigger_risk_republish: bool,
}

/// Input snapshot passed to [`CapitalManager::run_cycle`].
pub struct CapitalCycleInput<'a> {
    pub cfg: &'a BotConfig,
    pub rpc: &'a RpcClient,
    pub prop_amm: [u8; 20],
    pub head: &'a BlockHead,
    pub snap: &'a DecodedPoolSnapshot,
    pub token_prices_usd: &'a [Option<f64>],
    pub protective_only: bool,
}

/// Pluggable async capital / rebalancing / lending manager (default: Neverland & Euler lending;
/// replace with CEX hedgers, Hyperliquid/Binance rebalancers, or custom treasury managers).
pub trait CapitalManager: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn run_cycle<'a>(
        &'a self,
        input: CapitalCycleInput<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>>;
}

/// No-op capital manager (disables lending/rebalancing cycles cleanly).
pub struct NoopCapitalManager;

impl CapitalManager for NoopCapitalManager {
    fn name(&self) -> &'static str {
        "noop-capital"
    }

    fn run_cycle<'a>(
        &'a self,
        _input: CapitalCycleInput<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async { Ok(CapitalCycleOutcome::default()) })
    }
}

/// Default Neverland & Euler automated lending maintenance capital manager.
pub struct DefaultLendingCapitalManager {
    signer: Option<LocalSigner>,
}

impl DefaultLendingCapitalManager {
    pub fn from_config(cfg: &BotConfig, shadow_mode: ShadowMode) -> Result<Self> {
        if shadow_mode != ShadowMode::Off || !cfg.lending.enabled {
            return Ok(Self { signer: None });
        }
        let signer = std::env::var(&cfg.lending.lending_manager_key_env)
            .ok()
            .filter(|s| !s.trim().is_empty())
            .map(|raw| LocalSigner::from_hex(raw.trim()))
            .transpose()
            .context("invalid lending manager private key")?;
        Ok(Self { signer })
    }
}

impl CapitalManager for DefaultLendingCapitalManager {
    fn name(&self) -> &'static str {
        "default-lending-capital"
    }

    fn run_cycle<'a>(
        &'a self,
        input: CapitalCycleInput<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async move {
            let Some(signer) = self.signer.as_ref() else {
                return Ok(CapitalCycleOutcome::default());
            };
            let out = run_lending_cycle(
                input.cfg,
                input.rpc,
                signer,
                input.prop_amm,
                input.token_prices_usd,
                input.head,
                input.snap,
                input.protective_only,
            )
            .await?;
            Ok(CapitalCycleOutcome {
                actions_executed: usize::from(out.executed_any),
                trigger_risk_republish: out.executed_any,
            })
        })
    }
}

/// Pluggable async handler for `Command::Custom(Box<dyn Any + Send>)` effects emitted by custom
/// strategies (e.g., bespoke venue quote fetchers, CEX order placement, offchain alerts).
pub trait EffectHandler: Send + Sync + 'static {
    fn handle(&self, payload: Box<dyn Any + Send>, event_tx: EventSender);
}

pub struct NoopEffectHandler;

impl EffectHandler for NoopEffectHandler {
    fn handle(&self, _payload: Box<dyn Any + Send>, _event_tx: EventSender) {}
}

/// Shared handle to all cold-path async worker dependencies.
#[derive(Clone)]
pub struct AsyncWorkers {
    pub cfg: Arc<BotConfig>,
    pub rpc: RpcClient,
    pub moose: Option<MooseClient>,
    pub prop_amm: [u8; 20],
    pub wmon: [u8; 20],
    pub gas_refiller: Option<LocalSigner>,
    pub updater_addrs: Vec<[u8; 20]>,
    pub capital: Arc<dyn CapitalManager>,
    pub telemetry: Arc<dyn TelemetrySink>,
    pub custom_effects: Arc<dyn EffectHandler>,
    pub event_tx: EventSender,
    pub rt_handle: tokio::runtime::Handle,
}

impl AsyncWorkers {
    /// Dispatches a cold-path [`Command`] onto the Tokio runtime (non-blocking for Core!).
    pub fn dispatch(&self, cmd: Command) {
        let w = self.clone();
        match cmd {
            Command::Resnapshot {
                epoch,
                target_head,
                from_fallback,
                refresh_senders,
                allow_lower_height,
                reason,
            } => {
                self.rt_handle.spawn(async move {
                    let res = async {
                        let head = match target_head {
                            Some(h) => h,
                            None => w.rpc.latest_block_head().await?.into(),
                        };
                        let snap = w
                            .rpc
                            .read_prop_amm_state_at(w.prop_amm, &head.block_tag())
                            .await?;
                        Ok::<_, anyhow::Error>((head, snap))
                    }
                    .await;
                    match res {
                        Ok((head, snap)) => {
                            let _ = w.event_tx.send(Event::ResnapshotLoaded {
                                epoch,
                                head,
                                snap: Arc::new(snap),
                                from_fallback,
                                refresh_senders,
                                allow_lower_height,
                            });
                        }
                        Err(err) => {
                            let _ = w.event_tx.send(Event::ResnapshotFailed {
                                epoch,
                                reason: format!("{reason}: {err}"),
                            });
                        }
                    }
                });
            }

            Command::PollSenders {
                targets,
                block_number,
            } => {
                self.rt_handle.spawn(async move {
                    let mut set = JoinSet::new();
                    for (addr, obs_id) in targets {
                        let rpc = w.rpc.clone();
                        set.spawn(async move {
                            rpc.get_account_snapshot(addr, block_number)
                                .await
                                .map(|s| (s, obs_id))
                        });
                    }
                    let mut snapshots = Vec::new();
                    while let Some(joined) = set.join_next().await {
                        if let Ok(Ok(item)) = joined {
                            snapshots.push(item);
                        }
                    }
                    if !snapshots.is_empty() {
                        let _ = w.event_tx.send(Event::SendersPolled { snapshots });
                    }
                });
            }

            Command::CheckReceipt {
                tx_hash,
                sender,
                nonce,
                timed_out,
            } => {
                self.rt_handle.spawn(async move {
                    let inclusion = match w.rpc.get_receipt(tx_hash).await {
                        Ok(Some(rcpt)) => Some(rpc_receipt_to_inclusion(tx_hash, sender, nonce, rcpt)),
                        _ => None,
                    };
                    let _ = w.event_tx.send(Event::RpcReceiptResolved {
                        tx_hash,
                        sender,
                        nonce,
                        inclusion,
                        timed_out,
                    });
                });
            }

            Command::BuildRiskPayload {
                epoch,
                head,
                snap,
                risk_sequence,
                shorts_rev,
                clears_capital_refresh,
                token_prices_usd,
                offchain_shorts,
            } => {
                self.rt_handle.spawn(async move {
                    let res = async {
                        let (debts, collaterals) = read_onchain_lending_exposures_rpc(
                            &w.cfg,
                            &w.rpc,
                            &head,
                            &snap,
                            w.prop_amm,
                        )
                        .await?;
                        let input = build_risk_input_from_slices(
                            &w.cfg,
                            &snap,
                            &token_prices_usd,
                            &offchain_shorts,
                            &debts,
                            &collaterals,
                            risk_sequence,
                        )?;
                        let payload = pack_risk_params_payload(&input)?;
                        Ok::<Vec<u8>, anyhow::Error>(payload)
                    }
                    .await;
                    match res {
                        Ok(payload) => {
                            let _ = w.event_tx.send(Event::RiskPayloadReady {
                                epoch,
                                registry_generation: snap.registry_generation,
                                risk_sequence,
                                payload,
                                shorts_rev: Some(shorts_rev),
                                clears_capital_refresh,
                            });
                        }
                        Err(err) => {
                            let _ = w.event_tx.send(Event::RiskBuildFailed {
                                epoch,
                                error: err.to_string(),
                            });
                        }
                    }
                });
            }

            Command::CheckStaleXStocks { head, snap } => {
                self.rt_handle.spawn(async move {
                    let tokens = read_stale_xstock_multipliers_rpc(&w.rpc, &head, &snap)
                        .await
                        .unwrap_or_default();
                    let _ = w.event_tx.send(Event::StaleXStocksFound { tokens });
                });
            }

            Command::RunCapitalCycle {
                head,
                snap,
                token_prices_usd,
                protective_only,
            } => {
                self.rt_handle.spawn(async move {
                    let bh = BlockHead::from(&head);
                    let module = w.capital.name();
                    match w
                        .capital
                        .run_cycle(CapitalCycleInput {
                            cfg: &w.cfg,
                            rpc: &w.rpc,
                            prop_amm: w.prop_amm,
                            head: &bh,
                            snap: &snap,
                            token_prices_usd: &token_prices_usd,
                            protective_only,
                        })
                        .await
                    {
                        Ok(out) => {
                            let _ = w.event_tx.send(Event::CapitalCycleDone {
                                module,
                                actions_executed: out.actions_executed,
                                trigger_risk_republish: out.trigger_risk_republish,
                                ok: true,
                            });
                        }
                        Err(err) => {
                            warn!(module, error = %err, "capital cycle failed");
                            let _ = w.event_tx.send(Event::CapitalCycleDone {
                                module,
                                actions_executed: 0,
                                trigger_risk_republish: false,
                                ok: false,
                            });
                        }
                    }
                });
            }

            Command::RunRefillCycle { head, snap, .. } => {
                self.rt_handle.spawn(async move {
                    let ok = if let Some(refiller) = w.gas_refiller.as_ref() {
                        let bh = BlockHead::from(&head);
                        match run_refill_cycle(
                            &w.cfg,
                            &w.rpc,
                            refiller,
                            w.prop_amm,
                            w.wmon,
                            &bh,
                            &snap,
                            &w.updater_addrs,
                        )
                        .await
                        {
                            Ok(()) => true,
                            Err(err) => {
                                warn!(error = %err, "gasRefiller cycle failed");
                                false
                            }
                        }
                    } else {
                        true
                    };
                    let _ = w.event_tx.send(Event::RefillCycleDone { ok });
                });
            }

            Command::RunShadowProbes { head, snap } => {
                self.rt_handle.spawn(async move {
                    run_onchain_shadow_probes(&w.cfg, &w.rpc, w.prop_amm, &head, &snap, &w.telemetry)
                        .await;
                    let _ = w.event_tx.send(Event::ShadowProbesDone);
                });
            }

            Command::RefreshMooseDepths { head: _, snap } => {
                self.rt_handle.spawn(async move {
                    let Some(moose) = w.moose.as_ref() else {
                        let _ = w.event_tx.send(Event::MooseDepthRefreshDone);
                        return;
                    };
                    for pair_cfg in &w.cfg.taker.pairs {
                        let Some(tin) = w.cfg.find_token_config(&pair_cfg.token_in) else {
                            continue;
                        };
                        let Some(tout) = w.cfg.find_token_config(&pair_cfg.token_out) else {
                            continue;
                        };
                        let (Ok(addr_in), Ok(addr_out)) =
                            (parse_address(&tin.address), parse_address(&tout.address))
                        else {
                            continue;
                        };
                        let Some(st_in) = snap.tokens.iter().find(|t| t.address == addr_in) else {
                            continue;
                        };
                        let px_in = st_in.price_usd.or(tin.fixed_price_usd).unwrap_or(1.0);
                        let probe_raw = ((w.cfg.taker.depth_probe_usd / px_in)
                            * 10f64.powi(i32::from(tin.decimals)))
                        .round()
                        .clamp(1.0, u128::MAX as f64) as u128;
                        let Ok(resp) = moose
                            .fetch_quote(
                                addr_in,
                                addr_out,
                                probe_raw,
                                w.cfg.taker.moose_slippage_bps,
                            )
                            .await
                        else {
                            continue;
                        };
                        let lanes = extract_depth_lanes(&resp.routes, tin.decimals, w.prop_amm);
                        if lanes.is_empty() {
                            continue;
                        }
                        let est_tx_gas = if resp.tx_gas > 0 {
                            resp.tx_gas
                        } else {
                            w.cfg.runtime.moose_fallback_tx_gas
                        };
                        let est_exec_gas = if resp.execution_gas > 0 {
                            resp.execution_gas
                        } else {
                            w.cfg.runtime.moose_fallback_exec_gas
                        };
                        let _ = w.event_tx.send(Event::MooseDepthUpdated {
                            pair: (addr_in, addr_out),
                            lanes,
                            est_tx_gas,
                            est_execution_gas: est_exec_gas,
                        });
                    }
                    let _ = w.event_tx.send(Event::MooseDepthRefreshDone);
                });
            }

            Command::FetchMooseQuote(req) => {
                self.rt_handle.spawn(async move {
                    let resp = execute_moose_quote_request(&w, req).await;
                    let _ = w.event_tx.send(Event::MooseQuoteReady(resp));
                });
            }

            Command::Custom(payload) => {
                self.custom_effects.handle(payload, self.event_tx.clone());
            }

            Command::SubmitTx(_) | Command::SubmitBatch(_) | Command::BumpEpoch(_) => {}
        }
    }
}

async fn execute_moose_quote_request(
    w: &AsyncWorkers,
    req: MooseQuoteRequest,
) -> MooseQuoteResponse {
    let make_err = |msg: String| MooseQuoteResponse {
        request_id: req.request_id,
        epoch: req.epoch,
        pair_label: req.pair_label.clone(),
        pair_key: req.pair_key,
        in_idx: req.in_idx,
        out_idx: req.out_idx,
        result: Err(msg),
    };
    let Some(moose) = w.moose.as_ref() else {
        return make_err("Moose client not initialized".to_owned());
    };
    let tin = &req.snap.tokens[req.in_idx];
    let tout = &req.snap.tokens[req.out_idx];

    // Step 1: Fetch quote at locally-sized amount (and refresh depth lanes).
    let mut amount_in_raw = req.amount_in_raw;
    let first_quote = match moose
        .fetch_quote(
            req.pair_key.0,
            req.pair_key.1,
            amount_in_raw,
            w.cfg.taker.moose_slippage_bps,
        )
        .await
    {
        Ok(q) => q,
        Err(err) => return make_err(format!("Moose /v1/quote failed: {err}")),
    };
    let refreshed_lanes = extract_depth_lanes(&first_quote.routes, tin.decimals, w.prop_amm);
    let mut used_onchain_sizing = false;
    let mut planned_min_out_raw = 0u128;

    // Step 2: Optional onchain `PropAMMMooseTaker.estimateIdealVolume` verification.
    let mut final_quote = first_quote;
    let extra_spread_units = (req.extra_edge_bps * 100.0).round().clamp(0.0, u64::MAX as f64) as u64;
    if req.use_onchain_sizing && !refreshed_lanes.is_empty() {
        let rate_wad = (req.market_rate * 1e18).round().clamp(1.0, u128::MAX as f64) as u128;
        let max_in_raw = req
            .live_prices
            .get(req.in_idx)
            .copied()
            .flatten()
            .filter(|p| *p > 0.0)
            .map(|px_in| {
                ((req.max_trade_usd / px_in) * 10f64.powi(i32::from(tin.decimals)))
                    .round()
                    .clamp(1.0, u128::MAX as f64) as u128
            })
            .unwrap_or(amount_in_raw);
        let lane_tuples: Vec<(u128, u128, u128, u128)> = refreshed_lanes
            .iter()
            .map(|l| {
                (
                    l.max_input_raw,
                    l.start_offset_wad,
                    l.slope_wad_per_input,
                    l.quad_wad_per_input2,
                )
            })
            .collect();
        let buffer_bps = (req.taker_volume_buffer * 10_000.0).round().clamp(0.0, 9500.0) as u16;
        let est_call = encode_moose_taker_estimate_volume_call(
            req.pair_key.0,
            req.pair_key.1,
            rate_wad,
            &lane_tuples,
            buffer_bps,
            max_in_raw,
            extra_spread_units,
        );
        if let Ok(ret) = w
            .rpc
            .eth_call_at(req.snap.taker_contract, &est_call, &req.head.block_tag())
            .await
            && let Ok(sized) = decode_moose_taker_sizing_result(&ret)
            && sized.ideal_amount_in > 0
        {
            used_onchain_sizing = true;
            let buffered = sized.buffered_amount_in;
            let quantized = quantize_xstock_representable_amount(
                buffered,
                tin.is_rebasing,
                tin.stored_multiplier,
            );
            if quantized > 0 {
                planned_min_out_raw = sized.min_amount_out;
                if quantized != amount_in_raw {
                    amount_in_raw = quantized;
                    if let Ok(q2) = moose
                        .fetch_quote(
                            req.pair_key.0,
                            req.pair_key.1,
                            amount_in_raw,
                            w.cfg.taker.moose_slippage_bps,
                        )
                        .await
                    {
                        final_quote = q2;
                    }
                }
            }
        }
    }

    if final_quote.tx_data.is_empty() {
        return make_err("Moose /v1/quote omitted swapDirect calldata".to_owned());
    }
    let in_scale = 10f64.powi(i32::from(tin.decimals));
    let out_scale = 10f64.powi(i32::from(tout.decimals));
    let in_human = (amount_in_raw as f64) / in_scale;
    let expected_gross_out_human = if !refreshed_lanes.is_empty() {
        moose_modeled_output_human(in_scale, req.market_rate, &refreshed_lanes, in_human)
    } else {
        (final_quote.min_amount_out_raw as f64) / out_scale
    };
    let baseline_human =
        estimate_signed_baseline_human(&final_quote.routes, tout.decimals, amount_in_raw)
            .unwrap_or(expected_gross_out_human);
    let trade_min_out_human = (final_quote.min_amount_out_raw as f64) / out_scale;
    let (surplus_fee_bps, surplus_fee_cap_bps) = moose.surplus_fee_params();
    let surplus_fee_human = estimate_moose_surplus_fee_human(
        expected_gross_out_human,
        baseline_human,
        trade_min_out_human,
        surplus_fee_bps,
        surplus_fee_cap_bps,
    );
    let expected_net_out_human = (expected_gross_out_human - surplus_fee_human).max(0.0);
    let px_out = req
        .live_prices
        .get(req.out_idx)
        .copied()
        .flatten()
        .unwrap_or(0.0);
    let protocol_fee_usd = surplus_fee_human * px_out;

    let taker_calldata = encode_moose_taker_swap_calldata(
        &final_quote.tx_data,
        extra_spread_units,
        planned_min_out_raw,
    );

    MooseQuoteResponse {
        request_id: req.request_id,
        epoch: req.epoch,
        pair_label: req.pair_label,
        pair_key: req.pair_key,
        in_idx: req.in_idx,
        out_idx: req.out_idx,
        result: Ok(MooseQuoteData {
            amount_in_raw,
            planned_min_amount_out_raw: planned_min_out_raw,
            expected_gross_out_human,
            expected_net_out_human,
            protocol_fee_usd,
            taker_calldata,
            est_tx_gas: if final_quote.tx_gas > 0 {
                final_quote.tx_gas
            } else {
                w.cfg.runtime.moose_fallback_tx_gas
            },
            est_execution_gas: if final_quote.execution_gas > 0 {
                final_quote.execution_gas
            } else {
                w.cfg.runtime.moose_fallback_exec_gas
            },
            used_onchain_sizing,
            refreshed_lanes: (!refreshed_lanes.is_empty()).then_some(refreshed_lanes),
        }),
    }
}

/// Concurrent pinned-block RPC helper reading Neverland variable debt/collateral and Euler vault
/// balances for Lane 2 (`pushRiskParams`).
pub async fn read_onchain_lending_exposures_rpc(
    cfg: &BotConfig,
    rpc: &RpcClient,
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
) -> Result<(HashMap<[u8; 20], f64>, HashMap<[u8; 20], f64>)> {
    let block_tag = head.block_tag();
    let mut debts: HashMap<[u8; 20], f64> = HashMap::new();
    let mut collaterals: HashMap<[u8; 20], f64> = HashMap::new();

    if !matches!(cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
        return Ok((debts, collaterals));
    }

    if cfg.risk.neverland_enabled && snap.neverland_provider != [0u8; 20] {
        let mut set: JoinSet<Result<([u8; 20], u8, u128)>> = JoinSet::new();
        for tok in &snap.tokens {
            let rpc_c = rpc.clone();
            let provider = snap.neverland_provider;
            let asset = tok.address;
            let dec = tok.decimals;
            let tag = block_tag.clone();
            set.spawn(async move {
                let raw = rpc_c
                    .read_neverland_variable_debt_at(provider, asset, prop_amm, &tag)
                    .await?;
                Ok((asset, dec, raw))
            });
        }
        let col_task = if snap.neverland_collateral != [0u8; 20]
            && let Some(col_tok) = snap
                .tokens
                .iter()
                .find(|t| t.address == snap.neverland_collateral)
        {
            let rpc_c = rpc.clone();
            let col_asset = col_tok.address;
            let col_dec = col_tok.decimals;
            let tag = block_tag.clone();
            Some(tokio::spawn(async move {
                let pos = rpc_c
                    .read_neverland_reserve_position_at(prop_amm, col_asset, &tag)
                    .await?;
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
            let (asset, dec, raw) = joined.context("Neverland debt task panicked")??;
            if raw > 0 {
                *debts.entry(asset).or_default() += (raw as f64) / 10f64.powi(i32::from(dec));
            }
        }
        if let Some(ct) = col_task {
            let (asset, dec, raw) = ct.await.context("Neverland collateral task panicked")??;
            if raw > 0 {
                *collaterals.entry(asset).or_default() +=
                    (raw as f64) / 10f64.powi(i32::from(dec));
            }
        }
    }

    if cfg.risk.euler_enabled && snap.euler_evc != [0u8; 20] {
        let vaults = rpc.read_euler_vaults_at(prop_amm, &block_tag).await?;
        let mut set: JoinSet<Result<([u8; 20], crate::rpc::EulerVaultBalances)>> = JoinSet::new();
        for vault in vaults {
            let rpc_c = rpc.clone();
            let tag = block_tag.clone();
            set.spawn(async move {
                let bal = rpc_c
                    .read_euler_vault_balances_at(prop_amm, vault, &tag)
                    .await?;
                Ok((vault, bal))
            });
        }
        let mut seen_col: HashSet<[u8; 20]> = HashSet::new();
        while let Some(joined) = set.join_next().await {
            let (vault, bal) = joined.context("Euler balances task panicked")??;
            let debt_tok = snap
                .tokens
                .iter()
                .find(|t| t.address == bal.debt_asset)
                .ok_or_else(|| {
                    anyhow!(
                        "Euler vault {} debt asset {} not in registry",
                        format_address(&vault),
                        format_address(&bal.debt_asset)
                    )
                })?;
            if bal.debt_assets > 0 {
                *debts.entry(bal.debt_asset).or_default() +=
                    (bal.debt_assets as f64) / 10f64.powi(i32::from(debt_tok.decimals));
            }
            if bal.collateral_assets > 0
                && seen_col.insert(bal.collateral_vault)
                && let Some(col_tok) = snap.tokens.iter().find(|t| t.address == bal.collateral_asset)
            {
                *collaterals.entry(bal.collateral_asset).or_default() +=
                    (bal.collateral_assets as f64) / 10f64.powi(i32::from(col_tok.decimals));
            }
        }
    }

    Ok((debts, collaterals))
}

/// Checks rebasing xStock issuer multipliers against `snap.tokens`.
pub async fn read_stale_xstock_multipliers_rpc(
    rpc: &RpcClient,
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
) -> Result<Vec<[u8; 20]>> {
    let block_tag = head.block_tag();
    let mut stale = Vec::new();
    for tok in &snap.tokens {
        if !tok.is_rebasing {
            continue;
        }
        if let Ok(issuer) = rpc
            .read_xstock_issuer_multiplier_at(tok.address, &block_tag)
            .await
            && issuer != 0
            && issuer != tok.stored_multiplier
        {
            stale.push(tok.address);
        }
    }
    Ok(stale)
}

async fn run_onchain_shadow_probes(
    cfg: &BotConfig,
    rpc: &RpcClient,
    prop_amm: [u8; 20],
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    telemetry: &Arc<dyn TelemetrySink>,
) {
    let max_pairs = cfg.runtime.shadow_max_probe_pairs.max(1);
    let probe_usd = cfg.shadow.probe_usd;
    let mut pairs: Vec<(usize, usize)> = Vec::new();
    for tp in &cfg.taker.pairs {
        let i_opt = cfg
            .find_token_config(&tp.token_in)
            .and_then(|t| parse_address(&t.address).ok())
            .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
        let o_opt = cfg
            .find_token_config(&tp.token_out)
            .and_then(|t| parse_address(&t.address).ok())
            .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
        if let (Some(i), Some(o)) = (i_opt, o_opt)
            && i != o
            && !pairs.contains(&(i, o))
        {
            pairs.push((i, o));
        }
    }
    if pairs.is_empty() && snap.token_count >= 2 {
        for j in 1..snap.token_count.min(4) {
            pairs.push((0, j));
            pairs.push((j, 0));
        }
    }
    pairs.truncate(max_pairs);

    let block_tag = head.block_tag();
    for (in_idx, out_idx) in pairs {
        let tok_in = &snap.tokens[in_idx];
        let tok_out = &snap.tokens[out_idx];
        let (Some(px_in), Some(px_out)) = (
            tok_in.price_usd.filter(|p| p.is_finite() && *p > 0.0),
            tok_out.price_usd.filter(|p| p.is_finite() && *p > 0.0),
        ) else {
            continue;
        };
        let amount_in_raw = ((probe_usd / px_in) * 10f64.powi(i32::from(tok_in.decimals)))
            .floor()
            .clamp(1.0, u128::MAX as f64) as u128;
        let sym_in = token_symbol_for_addr(cfg, tok_in.address);
        let sym_out = token_symbol_for_addr(cfg, tok_out.address);
        if let Ok(sim) = rpc
            .read_shadow_simulate_swap_at(
                prop_amm,
                tok_in.address,
                tok_out.address,
                amount_in_raw,
                &block_tag,
            )
            .await
        {
            let out_human = (sim.amount_out as f64) / 10f64.powi(i32::from(tok_out.decimals));
            let eff_spread_bps = ((probe_usd - out_human * px_out) / probe_usd) * 10_000.0;
            let pair_label = format!("{sym_in}->{sym_out}");
            let caps_ok = sim.passes_quote_caps && sim.passes_settle_caps;
            telemetry.on_shadow_swap_probe(&pair_label, probe_usd, eff_spread_bps, caps_ok);
            info!(
                mode = "onchain",
                pair = %pair_label,
                probe_usd,
                eff_spread_bps = format!("{eff_spread_bps:.2}"),
                caps_ok,
                "[SHADOW-ONCHAIN] simulated Maker swap"
            );
        }
    }
}

pub fn rpc_receipt_to_inclusion(
    tx_hash: [u8; 32],
    sender: [u8; 20],
    nonce: u64,
    rcpt: TxReceipt,
) -> ChainTxInclusion {
    ChainTxInclusion {
        tx_hash,
        sender,
        nonce,
        status: rcpt.status,
        block_number: rcpt.block_number,
        proposal_id: None,
        gas_used: rcpt.gas_used,
        effective_gas_price: rcpt.effective_gas_price,
        logs: rcpt
            .logs
            .into_iter()
            .map(|l| ChainLog {
                address: l.address,
                topics: l.topics,
                data: l.data,
            })
            .collect(),
    }
}
