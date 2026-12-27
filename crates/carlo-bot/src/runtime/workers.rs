//! Cold-path async edge workers (`AsyncWorkers`), pluggable [`CapitalManager`], and pluggable
//! [`EffectHandler`].
//!
//! All slow HTTP/RPC I/O — recovery resnapshots, Moose depth/quote HTTP calls, Neverland/Euler
//! lending RPC reads, durable EOA refills, onchain shadow swap probes, and overdue receipt
//! queries — executes strictly off Core's pinned thread and returns typed [`Event`]s into Core's
//! ingress channel.

use crate::lending::run_lending_cycle;
use crate::moose::{
    MooseClient, MooseDepthSnapshot, estimate_signed_baseline_human, extract_depth_lanes,
};
use crate::planning::{build_risk_input_from_slices, token_symbol_for_addr};
use crate::protocol::{
    BoxFuture, Command, Event, MooseQuoteData, MooseQuoteRequest, MooseQuoteResponse,
    VenueRpcUpdate,
};
use crate::refill_worker::run_refill_cycle;
use crate::rpc::{BlockHead, RpcClient, TxReceipt};
use crate::runtime::{EventSender, RuntimeContext};
use crate::telemetry::TelemetrySink;
use crate::venues::VenueRpcPoller;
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
    encode_moose_taker_swap_calldata, format_address, pack_risk_params_payload_with_rounding,
    parse_address,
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
        let raw = std::env::var(&cfg.lending.lending_manager_key_env)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "lending.enabled = true in live mode requires {} to be set (or provide a custom CapitalManager)",
                    cfg.lending.lending_manager_key_env
                )
            })?;
        let signer = LocalSigner::from_hex(&raw).context("invalid lending manager private key")?;
        Ok(Self {
            signer: Some(signer),
        })
    }
}

#[derive(Debug)]
struct LendingPartialFailure {
    actions_executed: usize,
    trigger_risk_republish: bool,
    reason: &'static str,
}

impl std::fmt::Display for LendingPartialFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.reason)
    }
}

impl std::error::Error for LendingPartialFailure {}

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
            if out.had_error || out.critical_unrecoverable {
                return Err(anyhow::Error::new(LendingPartialFailure {
                    actions_executed: usize::from(out.executed_any),
                    trigger_risk_republish: out.executed_any,
                    reason: if out.had_error {
                        "lending maintenance action failed during cycle"
                    } else {
                        "unrecoverable critical lending health/coverage"
                    },
                }));
            }
            Ok(CapitalCycleOutcome {
                actions_executed: usize::from(out.executed_any),
                trigger_risk_republish: out.executed_any,
            })
        })
    }
}

/// Pluggable async handler for `Command::Custom(Box<dyn Any + Send>)` effects emitted by custom
/// strategies (e.g., bespoke venue quote fetchers, background searchers, offchain alerts).
pub trait EffectHandler: Send + Sync + 'static {
    /// Optional startup hook receiving Carlo's shared [`RuntimeContext`] (gated read `rpc`,
    /// dedicated `submit_rpc`, `prop_amm`, `updater_addrs`, `active_epoch`, `quiet_window`,
    /// `shutdown`, and `event_tx`) so handlers reuse Carlo's exact infrastructure without
    /// duplicating setup.
    fn init(&self, _ctx: RuntimeContext) {}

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
    pub prop_amm_bootstrap: bool,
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
                        if !w.prop_amm_bootstrap {
                            let placeholder =
                                DecodedPoolSnapshot::empty_placeholder(head.block_number);
                            return Ok::<_, anyhow::Error>((head, placeholder, Vec::new()));
                        }
                        let snap = w
                            .rpc
                            .read_prop_amm_state_at(w.prop_amm, &head.block_tag())
                            .await?;
                        let rebasing: Vec<[u8; 20]> = snap
                            .tokens
                            .iter()
                            .filter(|t| t.is_rebasing)
                            .map(|t| t.address)
                            .collect();
                        let xstock_schedules = if rebasing.is_empty() {
                            Vec::new()
                        } else {
                            w.rpc
                                .read_xstock_schedules_at(
                                    &rebasing,
                                    &head.block_tag(),
                                    head.timestamp,
                                )
                                .await
                        };
                        Ok::<_, anyhow::Error>((head, snap, xstock_schedules))
                    }
                    .await;
                    match res {
                        Ok((head, snap, xstock_schedules)) => {
                            let _ = w.event_tx.send_high(Event::ResnapshotLoaded {
                                epoch,
                                head,
                                snap: Arc::new(snap),
                                from_fallback,
                                refresh_senders,
                                allow_lower_height,
                            });
                            if !xstock_schedules.is_empty() {
                                let _ = w.event_tx.send_high(Event::XStockSchedulesSeeded {
                                    epoch,
                                    schedules: xstock_schedules,
                                });
                            }
                        }
                        Err(err) => {
                            let _ = w.event_tx.send_high(Event::ResnapshotFailed {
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
                    let _ = w.event_tx.send_high(Event::RpcReceiptResolved {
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
                        let payload = pack_risk_params_payload_with_rounding(
                            &input,
                            w.cfg.risk.round_up_spreads,
                        )?;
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

            Command::RefreshLendingExposures { epoch, head, snap } => {
                self.rt_handle.spawn(async move {
                    if !matches!(
                        w.cfg.risk.borrows_mode,
                        BorrowsMode::Onchain | BorrowsMode::Both
                    ) {
                        let _ = w.event_tx.send(Event::LendingExposuresFailed {
                            epoch,
                            error:
                                "onchain borrows disabled (risk.borrows_mode is not onchain/both)"
                                    .to_owned(),
                        });
                        return;
                    }
                    match read_onchain_lending_exposures_rpc(
                        &w.cfg,
                        &w.rpc,
                        &head,
                        &snap,
                        w.prop_amm,
                    )
                    .await
                    {
                        Ok((debts, collaterals)) => {
                            let _ = w.event_tx.send(Event::LendingExposuresLoaded {
                                epoch,
                                registry_generation: snap.registry_generation,
                                block_number: head.block_number,
                                debts,
                                collaterals,
                            });
                        }
                        Err(err) => {
                            let _ = w.event_tx.send(Event::LendingExposuresFailed {
                                epoch,
                                error: err.to_string(),
                            });
                        }
                    }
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
                            let (actions_executed, trigger_risk_republish) = err
                                .downcast_ref::<LendingPartialFailure>()
                                .map(|pf| (pf.actions_executed, pf.trigger_risk_republish))
                                .unwrap_or((0, false));
                            warn!(module, error = %err, "capital cycle failed");
                            let _ = w.event_tx.send(Event::CapitalCycleDone {
                                module,
                                actions_executed,
                                trigger_risk_republish,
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

            Command::RefreshMooseDepths {
                epoch,
                head: _,
                snap,
            } => {
                self.rt_handle.spawn(async move {
                    let Some(moose) = w.moose.as_ref() else {
                        let _ = w.event_tx.send(Event::MooseDepthRefreshDone);
                        return;
                    };
                    if !moose.is_config_verified()
                        && let Err(err) = moose.verify_config().await
                    {
                        warn!(error = %err, "Moose /v1/config verification pending; skipping depth refresh");
                        let _ = w.event_tx.send(Event::MooseDepthRefreshDone);
                        return;
                    }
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
                        let depth_probe_usd =
                            pair_cfg.depth_probe_usd.unwrap_or(w.cfg.taker.depth_probe_usd);
                        let probe_raw = ((depth_probe_usd / px_in)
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
                        let depth = Arc::new(MooseDepthSnapshot {
                            lanes,
                            routes: resp.routes,
                            simulation_block: resp.simulation_block,
                            est_tx_gas,
                            est_execution_gas: est_exec_gas,
                            stream: None,
                        });
                        let _ = w.event_tx.send(Event::MooseDepthUpdated {
                            pair: (addr_in, addr_out),
                            epoch,
                            depth,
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

            Command::PollVenues {
                block_number,
                block_timestamp,
                block_hash,
                block_tag,
                proposal_key,
                requests,
            } => {
                self.rt_handle.spawn(async move {
                    let poller = VenueRpcPoller::default()
                        .with_batch_size(w.cfg.chain.venue_rpc_batch_size);
                    let outputs = poller
                        .poll_batch_at_hash(&w.rpc, block_hash, &block_tag, requests)
                        .await;
                    for item in outputs {
                        let _ = w.event_tx.send(Event::VenueRpcUpdated(Box::new(
                            VenueRpcUpdate {
                                pool_key: item.pool_key,
                                block_number,
                                block_timestamp,
                                proposal_key,
                                responses: item.responses,
                            },
                        )));
                    }
                    let _ = w.event_tx.send(Event::VenuePollDone);
                });
            }

            Command::Custom(payload) => {
                let handler = Arc::clone(&self.custom_effects);
                let tx = self.event_tx.clone();
                self.rt_handle.spawn(async move {
                    handler.handle(payload, tx);
                });
            }

            Command::SubmitTx(_) | Command::SubmitBatch(_) | Command::BumpEpoch(_) => {}
        }
    }
}

async fn execute_moose_quote_request(
    w: &AsyncWorkers,
    req: MooseQuoteRequest,
) -> MooseQuoteResponse {
    let make_err = |msg: String, http_status: Option<u16>, retry_after_ms: Option<u64>| {
        MooseQuoteResponse {
            request_id: req.request_id,
            epoch: req.epoch,
            pair_label: req.pair_label.clone(),
            pair_key: req.pair_key,
            in_idx: req.in_idx,
            out_idx: req.out_idx,
            result: Err(msg),
            http_status,
            retry_after_ms,
        }
    };
    let extract_http_err = |err: &anyhow::Error| -> (Option<u16>, Option<u64>) {
        err.downcast_ref::<crate::moose::MooseQuoteHttpError>()
            .map(|e| (Some(e.status), e.retry_after.map(|d| d.as_millis() as u64)))
            .unwrap_or((None, None))
    };
    let Some(moose) = w.moose.as_ref() else {
        return make_err("Moose client not initialized".to_owned(), None, None);
    };
    if !moose.is_config_verified()
        && let Err(err) = moose.verify_config().await
    {
        return make_err(format!("Moose /v1/config unverified: {err}"), None, None);
    }
    let tin = &req.snap.tokens[req.in_idx];
    let tout = &req.snap.tokens[req.out_idx];

    // Step 1: Fetch quote at locally-sized amount (strictly bounded by direction maxInput).
    let mut amount_in_raw = req
        .direction_max_input_raw
        .map_or(req.amount_in_raw, |cap| req.amount_in_raw.min(cap));
    if amount_in_raw < 20 {
        return make_err(
            format!("capped amountIn {amount_in_raw} below Moose minimum 20"),
            None,
            None,
        );
    }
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
        Err(err) => {
            let (http_status, retry_after_ms) = extract_http_err(&err);
            return make_err(
                format!("Moose /v1/quote failed: {err}"),
                http_status,
                retry_after_ms,
            );
        }
    };
    let mut final_lanes = extract_depth_lanes(&first_quote.routes, tin.decimals, w.prop_amm);
    let mut used_onchain_sizing = false;
    let mut planned_min_out_raw = 0u128;

    // Step 2: Optional onchain `PropAMMMooseTaker.estimateIdealVolume` verification.
    let mut final_quote = first_quote;
    let extra_spread_units = (req.extra_edge_bps * 100.0).round().clamp(0.0, u64::MAX as f64) as u64;
    if req.use_onchain_sizing && !final_lanes.is_empty() {
        let rate_wad = (req.market_rate * 1e18).round().clamp(1.0, u128::MAX as f64) as u128;
        let max_in_raw = req
            .live_prices
            .get(req.in_idx)
            .copied()
            .flatten()
            .filter(|p| *p > 0.0)
            .map(|px_in| {
                ((req.max_trade_usd / px_in) * 10f64.powi(i32::from(tin.decimals)))
                    .floor()
                    .clamp(1.0, u128::MAX as f64) as u128
            })
            .unwrap_or(amount_in_raw);
        let max_in_raw = req
            .direction_max_input_raw
            .map_or(max_in_raw, |cap| max_in_raw.min(cap));
        let lane_tuples: Vec<(u128, u128, u128, u128)> = final_lanes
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
        {
            used_onchain_sizing = true;
            if sized.ideal_amount_in == 0 || sized.buffered_amount_in == 0 {
                return make_err(
                    "onchain estimateIdealVolume returned zero profitable size".to_owned(),
                    None,
                    None,
                );
            }
            let bounded_buffered = req
                .direction_max_input_raw
                .map_or(sized.buffered_amount_in, |cap| {
                    sized.buffered_amount_in.min(cap)
                });
            let quantized = quantize_xstock_representable_amount(
                bounded_buffered,
                tin.is_rebasing,
                tin.stored_multiplier,
            );
            if quantized == 0 {
                return make_err("quantized onchain trade size is zero".to_owned(), None, None);
            }
            planned_min_out_raw = sized.min_amount_out;
            if quantized != amount_in_raw {
                let q2 = match moose
                    .fetch_quote(
                        req.pair_key.0,
                        req.pair_key.1,
                        quantized,
                        w.cfg.taker.moose_slippage_bps,
                    )
                    .await
                {
                    Ok(q) => q,
                    Err(err) => {
                        let (http_status, retry_after_ms) = extract_http_err(&err);
                        return make_err(
                            format!("Moose requote at onchain-sized amount failed: {err}"),
                            http_status,
                            retry_after_ms,
                        );
                    }
                };
                let lanes2 = extract_depth_lanes(&q2.routes, tin.decimals, w.prop_amm);
                if lanes2.is_empty() {
                    return make_err(
                        "Moose requote at onchain-sized amount has no external liquidity"
                            .to_owned(),
                        None,
                        None,
                    );
                }
                amount_in_raw = quantized;
                final_quote = q2;
                final_lanes = lanes2;
            }
        }
    }

    if final_quote.tx_data.is_empty() {
        return make_err(
            "Moose /v1/quote omitted swapDirect calldata".to_owned(),
            None,
            None,
        );
    }
    if final_lanes.is_empty() {
        return make_err(
            "Moose /v1/quote has no external liquidity".to_owned(),
            None,
            None,
        );
    }
    let in_scale = 10f64.powi(i32::from(tin.decimals));
    let out_scale = 10f64.powi(i32::from(tout.decimals));
    let in_human = (amount_in_raw as f64) / in_scale;
    let expected_gross_out_human = if !final_lanes.is_empty() {
        moose_modeled_output_human(in_scale, req.market_rate, &final_lanes, in_human)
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

    let est_tx_gas = if final_quote.tx_gas > 0 {
        final_quote.tx_gas
    } else {
        w.cfg.runtime.moose_fallback_tx_gas
    };
    let est_execution_gas = if final_quote.execution_gas > 0 {
        final_quote.execution_gas
    } else {
        w.cfg.runtime.moose_fallback_exec_gas
    };
    let depth = Some(Arc::new(MooseDepthSnapshot {
        lanes: final_lanes,
        routes: final_quote.routes,
        simulation_block: final_quote.simulation_block,
        est_tx_gas,
        est_execution_gas,
        stream: None,
    }));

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
            est_tx_gas,
            est_execution_gas,
            used_onchain_sizing,
            depth,
        }),
        http_status: None,
        retry_after_ms: None,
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
        tx_index: rcpt.tx_index,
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
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_channel;
    use crate::telemetry::NoopTelemetry;
    use carlo_core::config::{BotConfig, ShadowMode};
    use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
    use carlo_core::wire::{encode_price_usd, parse_address};
    use std::path::Path;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn sample_cfg(rpc_url: String, moose_url: String) -> BotConfig {
        let mut cfg = BotConfig::load_with_options(
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../config/quickstart.toml"
            )),
            true,
        )
        .unwrap();
        cfg.chain.rpc_urls = vec![rpc_url];
        cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
        cfg.contract.fastlane_auction_address =
            "0x2222222222222222222222222222222222222222".to_owned();
        cfg.taker.enabled = true;
        cfg.taker.moose_api_url = moose_url;
        cfg.taker.moose_aggregator_address =
            "0xd1b844a2443704bcb2f737a7434513437438b65e".to_owned();
        cfg
    }

    fn sample_snap() -> DecodedPoolSnapshot {
        let mut snap = DecodedPoolSnapshot::empty_placeholder(100);
        snap.enabled = true;
        snap.risk_ready = true;
        snap.wrapper_ready = true;
        snap.token_count = 2;
        snap.category_count = 2;
        snap.registry_generation = 1;
        snap.taker_contract = [0x33; 20];
        let usdc = parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap();
        let wmon = parse_address("0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A").unwrap();
        snap.tokens = vec![
            DecodedTokenRecord {
                index: 0,
                address: usdc,
                decimals: 6,
                category: 0,
                is_rebasing: false,
                bid_spread_units: 10,
                ask_spread_units: 10,
                volume_rate_units: 0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff_wad: 0,
                enabled: true,
                risk_ready: true,
                wrapper_ready: true,
                packed_price: encode_price_usd(1.0).unwrap(),
                price_usd: Some(1.0),
                accounted_units: 1_000_000_000,
                physical_balance: 1_000_000_000,
                stored_multiplier: 1_000_000_000_000_000_000,
            },
            DecodedTokenRecord {
                index: 1,
                address: wmon,
                decimals: 18,
                category: 1,
                is_rebasing: false,
                bid_spread_units: 10,
                ask_spread_units: 10,
                volume_rate_units: 0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff_wad: 0,
                enabled: true,
                risk_ready: true,
                wrapper_ready: true,
                packed_price: encode_price_usd(0.05).unwrap(),
                price_usd: Some(0.05),
                accounted_units: 1_000_000_000_000_000_000_000,
                physical_balance: 1_000_000_000_000_000_000_000,
                stored_multiplier: 1_000_000_000_000_000_000,
            },
        ];
        snap.categories = vec![
            DecodedCategoryRecord {
                category: 0,
                external_offset_micro: 0,
                category_spread_units: 0,
                anchor_token_index: 0,
                wrapper_target_micro_usd: 0,
            },
            DecodedCategoryRecord {
                category: 1,
                external_offset_micro: 0,
                category_spread_units: 0,
                anchor_token_index: 1,
                wrapper_target_micro_usd: 0,
            },
        ];
        snap.covariance_ticks = vec![vec![0, 0], vec![0, 0]];
        snap
    }

    fn encode_sizing_result_hex(ideal: u128, buffered: u128, min_out: u128) -> String {
        let mut out = [0u8; 160];
        out[16..32].copy_from_slice(&ideal.to_be_bytes());
        out[48..64].copy_from_slice(&buffered.to_be_bytes());
        out[80..96].copy_from_slice(&min_out.to_be_bytes());
        out[112..128].copy_from_slice(&min_out.to_be_bytes());
        out[144..160].copy_from_slice(&1_000_000_000_000_000_000u128.to_be_bytes());
        format!("0x{}", hex::encode(out))
    }

    #[test]
    fn live_lending_enabled_fails_when_signer_env_missing() {
        let mut cfg = sample_cfg(
            "http://127.0.0.1:1".to_owned(),
            "http://127.0.0.1:1".to_owned(),
        );
        cfg.lending.enabled = true;
        cfg.lending.lending_manager_key_env = "CARLO_TEST_UNSET_LENDING_SIGNER_999".to_owned();
        let err = DefaultLendingCapitalManager::from_config(&cfg, ShadowMode::Off)
            .err()
            .expect("live lending.enabled without signer env must fail startup");
        assert!(
            err.to_string()
                .contains("CARLO_TEST_UNSET_LENDING_SIGNER_999"),
            "unexpected error: {err}"
        );
        // Shadow mode may run without a lending signer.
        assert!(DefaultLendingCapitalManager::from_config(&cfg, ShadowMode::Local).is_ok());
    }

    #[test]
    fn moose_worker_aborts_when_resized_requote_fails_or_ideal_volume_is_zero() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let run_case = |ideal: u128, buffered: u128, fail_second_quote: bool| async move {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let quote_hits = Arc::new(AtomicUsize::new(0));
                let hits_srv = Arc::clone(&quote_hits);
                let rpc_result_hex = encode_sizing_result_hex(ideal, buffered, 1_000_000);

                let srv = tokio::spawn(async move {
                    for _ in 0..8 {
                        let Ok((mut sock, _)) = listener.accept().await else {
                            break;
                        };
                        let mut buf = vec![0u8; 8192];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            continue;
                        }
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        let first_line = req_str.lines().next().unwrap_or("");
                        let (status, body) = if first_line.starts_with("GET /v1/config") {
                            (
                                "200 OK",
                                r#"{"chainId":143,"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","aggregator":{"address":"0xd1b844a2443704bcb2f737a7434513437438b65e"},"surplusFeeBps":0,"surplusFeeCapBps":0}"#.to_owned(),
                            )
                        } else if first_line.starts_with("POST /v1/quote") {
                            let call_num = hits_srv.fetch_add(1, Ordering::SeqCst);
                            if call_num >= 1 && fail_second_quote {
                                ("500 Internal Server Error", r#"{"error":"upstream failed"}"#.to_owned())
                            } else {
                                let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
                                (
                                    "200 OK",
                                    format!(
                                        r#"{{"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","trade":{{"tokenIn":"0x754704bc059f8c67012fed69bc8a327a5aafb603","tokenOut":"0x3bd359c1119da7da1d913d1c4d2b7c461115433a","amountIn":"100000000","minAmountOut":"1900000000000000000000","executionGas":200000,"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}},"hops":[{{"pools":[{{"pool":"0x9999999999999999999999999999999999999999","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}}}}]}}]}}]}},"transaction":{{"chainId":143,"to":"0xd1b844a2443704bcb2f737a7434513437438b65e","data":"{fake_data}","value":"0x0","gas":"0x50000"}}}}"#
                                    ),
                                )
                            }
                        } else {
                            (
                                "200 OK",
                                format!(r#"{{"jsonrpc":"2.0","id":1,"result":"{rpc_result_hex}"}}"#),
                            )
                        };
                        let resp = format!(
                            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });

                let base_url = format!("http://{addr}");
                let cfg = Arc::new(sample_cfg(base_url.clone(), base_url));
                let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
                let moose = MooseClient::new(
                    cfg.taker.moose_api_url.clone(),
                    parse_address(&cfg.taker.moose_aggregator_address).unwrap(),
                    cfg.chain.chain_id,
                )
                .unwrap();
                let (ev_tx, _ev_rx) = event_channel(16);
                let workers = AsyncWorkers {
                    cfg,
                    rpc,
                    moose: Some(moose),
                    prop_amm: [0x11; 20],
                    prop_amm_bootstrap: true,
                    wmon: [0x22; 20],
                    gas_refiller: None,
                    updater_addrs: vec![],
                    capital: Arc::new(NoopCapitalManager),
                    telemetry: Arc::new(NoopTelemetry),
                    custom_effects: Arc::new(NoopEffectHandler),
                    event_tx: ev_tx,
                    rt_handle: tokio::runtime::Handle::current(),
                };
                let snap = Arc::new(sample_snap());
                let req = MooseQuoteRequest {
                    request_id: 1,
                    epoch: 1,
                    registry_generation: 1,
                    head: ChainBlockHead::new(100, [0x10; 32], None, 50_000_000_000),
                    snap: Arc::clone(&snap),
                    pair_label: "USDC->WMON".to_owned(),
                    pair_key: (snap.tokens[0].address, snap.tokens[1].address),
                    in_idx: 0,
                    out_idx: 1,
                    amount_in_raw: 100_000_000,
                    direction_max_input_raw: None,
                    market_rate: 21.0,
                    extra_edge_bps: 0.0,
                    allow_risk_credit: false,
                    max_risk_credit_bps: 0,
                    min_trade_usd: 10.0,
                    max_trade_usd: 500.0,
                    taker_volume_buffer: 0.1,
                    use_onchain_sizing: true,
                    live_prices: vec![Some(1.0), Some(0.05)],
                };
                let resp = execute_moose_quote_request(&workers, req).await;
                srv.abort();
                (resp, quote_hits.load(Ordering::SeqCst))
            };

            // Case 1: Onchain sizing changes 100M -> 50M and second Moose quote fails -> MUST return Err!
            let (resp1, hits1) = run_case(60_000_000, 50_000_000, true).await;
            assert!(
                resp1.result.is_err(),
                "failed requote after onchain resize must NEVER reuse original calldata"
            );
            assert_eq!(hits1, 2, "must attempt second Moose quote at resized amount");

            // Case 2: Onchain sizing returns 0 -> MUST abort immediately with Err (no second quote)!
            let (resp2, hits2) = run_case(0, 0, false).await;
            assert!(
                resp2.result.is_err(),
                "zero estimateIdealVolume must abort taker quote immediately"
            );
            assert_eq!(hits2, 1, "zero ideal volume must not issue a second quote");
        });
    }

    #[test]
    fn moose_depth_refresh_and_quote_worker_preserve_routes_and_simulation_block() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                for _ in 0..4 {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        continue;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_str.lines().next().unwrap_or("");
                    let body = if first_line.starts_with("GET /v1/config") {
                        r#"{"chainId":143,"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","aggregator":{"address":"0xd1b844a2443704bcb2f737a7434513437438b65e"},"surplusFeeBps":0,"surplusFeeCapBps":0}"#.to_owned()
                    } else {
                        let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
                        format!(
                            r#"{{"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","simulationBlock":{{"blockNumber":42123}},"trade":{{"tokenIn":"0x754704bc059f8c67012fed69bc8a327a5aafb603","tokenOut":"0x3bd359c1119da7da1d913d1c4d2b7c461115433a","amountIn":"100000000","minAmountOut":"1900000000000000000000","executionGas":200000,"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}},"hops":[{{"tokenIn":"0x754704bc059f8c67012fed69bc8a327a5aafb603","tokenOut":"0x3bd359c1119da7da1d913d1c4d2b7c461115433a","pools":[{{"pool":"0x9999999999999999999999999999999999999999","dex":"0x8888888888888888888888888888888888888888","inputTarget":"0x7777777777777777777777777777777777777777","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}}}}]}}]}}]}},"transaction":{{"chainId":143,"to":"0xd1b844a2443704bcb2f737a7434513437438b65e","data":"{fake_data}","value":"0x0","gas":"0x50000"}}}}"#
                        )
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });

            let base_url = format!("http://{addr}");
            let mut cfg = sample_cfg(base_url.clone(), base_url);
            cfg.taker.pairs = vec![carlo_core::config::TakerPairConfig {
                token_in: "USDC".to_owned(),
                token_out: "WMON".to_owned(),
                monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
                monte_onchain_price_in_key: None,
                monte_onchain_price_out_key: None,
                invert_rate: false,
                monte_strategy_id: None,
                taker_volume_buffer: Some(0.0),
                min_trade_usd: Some(10.0),
                max_trade_usd: Some(500.0),
                depth_probe_usd: Some(100.0),
            }];
            let cfg = Arc::new(cfg);
            let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
            let moose = MooseClient::new(
                cfg.taker.moose_api_url.clone(),
                parse_address(&cfg.taker.moose_aggregator_address).unwrap(),
                cfg.chain.chain_id,
            )
            .unwrap();
            let (ev_tx, mut ev_rx) = event_channel(16);
            let workers = AsyncWorkers {
                cfg,
                rpc,
                moose: Some(moose),
                prop_amm: [0x11; 20],
                prop_amm_bootstrap: true,
                wmon: [0x22; 20],
                gas_refiller: None,
                updater_addrs: vec![],
                capital: Arc::new(NoopCapitalManager),
                telemetry: Arc::new(NoopTelemetry),
                custom_effects: Arc::new(NoopEffectHandler),
                event_tx: ev_tx,
                rt_handle: tokio::runtime::Handle::current(),
            };
            let snap = Arc::new(sample_snap());

            // 1. RefreshMooseDepths emits Event::MooseDepthUpdated with coherent Arc<MooseDepthSnapshot>.
            workers.dispatch(Command::RefreshMooseDepths {
                epoch: 7,
                head: ChainBlockHead::new(100, [0x10; 32], None, 50_000_000_000),
                snap: Arc::clone(&snap),
            });
            let mut got_depth = false;
            for _ in 0..2 {
                let ev = tokio::task::spawn_blocking(move || {
                    let res = ev_rx.recv_timeout(std::time::Duration::from_secs(2));
                    (ev_rx, res)
                })
                .await
                .unwrap();
                ev_rx = ev.0;
                match ev.1.unwrap() {
                    Event::MooseDepthUpdated {
                        epoch,
                        depth,
                        ..
                    } => {
                        assert_eq!(epoch, 7);
                        assert!(!depth.lanes.is_empty());
                        assert_eq!(depth.simulation_block, 42_123);
                        assert_eq!(depth.routes.len(), 1);
                        let hop = &depth.routes[0].hops[0];
                        assert_eq!(hop.token_in, Some(snap.tokens[0].address));
                        assert_eq!(hop.token_out, Some(snap.tokens[1].address));
                        assert_eq!(hop.pools[0].pool, [0x99; 20]);
                        assert_eq!(hop.pools[0].dex, Some([0x88; 20]));
                        assert_eq!(hop.pools[0].input_target, Some([0x77; 20]));
                        got_depth = true;
                    }
                    Event::MooseDepthRefreshDone => {}
                    _ => panic!("unexpected event from RefreshMooseDepths"),
                }
            }
            assert!(got_depth, "RefreshMooseDepth must emit MooseDepthUpdated");

            // 2. execute_moose_quote_request also preserves coherent Arc<MooseDepthSnapshot>.
            let req = MooseQuoteRequest {
                request_id: 2,
                epoch: 1,
                registry_generation: 1,
                head: ChainBlockHead::new(100, [0x10; 32], None, 50_000_000_000),
                snap: Arc::clone(&snap),
                pair_label: "USDC->WMON".to_owned(),
                pair_key: (snap.tokens[0].address, snap.tokens[1].address),
                in_idx: 0,
                out_idx: 1,
                amount_in_raw: 100_000_000,
                direction_max_input_raw: None,
                market_rate: 21.0,
                extra_edge_bps: 0.0,
                allow_risk_credit: false,
                max_risk_credit_bps: 0,
                min_trade_usd: 10.0,
                max_trade_usd: 500.0,
                taker_volume_buffer: 0.0,
                use_onchain_sizing: false,
                live_prices: vec![Some(1.0), Some(0.05)],
            };
            let quote_resp = execute_moose_quote_request(&workers, req).await;
            let q = quote_resp.result.expect("quote must succeed");
            let d = q.depth.expect("quote must include coherent depth snapshot");
            assert_eq!(d.simulation_block, 42_123);
            assert_eq!(d.routes.len(), 1);
            let qhop = &d.routes[0].hops[0];
            assert_eq!(qhop.token_in, Some(snap.tokens[0].address));
            assert_eq!(qhop.token_out, Some(snap.tokens[1].address));
            assert_eq!(qhop.pools[0].pool, [0x99; 20]);
            assert_eq!(qhop.pools[0].dex, Some([0x88; 20]));
            assert_eq!(qhop.pools[0].input_target, Some([0x77; 20]));

            srv.abort();
        });
    }

    #[test]
    fn moose_worker_rejects_resized_own_pool_only_quote_instead_of_mixing_depth() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let quote_hits = Arc::new(AtomicUsize::new(0));
            let hits_srv = Arc::clone(&quote_hits);
            let rpc_result_hex = encode_sizing_result_hex(60_000_000, 50_000_000, 1_000_000);
            let own_pool = "0x1111111111111111111111111111111111111111";

            let srv = tokio::spawn(async move {
                for _ in 0..8 {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        continue;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let first_line = req_str.lines().next().unwrap_or("");
                    let body = if first_line.starts_with("GET /v1/config") {
                        r#"{"chainId":143,"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","aggregator":{"address":"0xd1b844a2443704bcb2f737a7434513437438b65e"},"surplusFeeBps":0,"surplusFeeCapBps":0}"#.to_owned()
                    } else if first_line.starts_with("POST /v1/quote") {
                        let call_num = hits_srv.fetch_add(1, Ordering::SeqCst);
                        let (pool, amount_in) = if call_num == 0 {
                            ("0x9999999999999999999999999999999999999999", "100000000")
                        } else {
                            (own_pool, "50000000")
                        };
                        let sim_blk = 42_000 + call_num;
                        let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
                        format!(
                            r#"{{"spender":"0xd1b844a2443704bcb2f737a7434513437438b65e","simulationBlock":{{"blockNumber":{sim_blk}}},"trade":{{"tokenIn":"0x754704bc059f8c67012fed69bc8a327a5aafb603","tokenOut":"0x3bd359c1119da7da1d913d1c4d2b7c461115433a","amountIn":"{amount_in}","minAmountOut":"1900000000000000000000","executionGas":200000,"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}},"hops":[{{"pools":[{{"pool":"{pool}","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"21000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"500000000"}}}}]}}]}}]}},"transaction":{{"chainId":143,"to":"0xd1b844a2443704bcb2f737a7434513437438b65e","data":"{fake_data}","value":"0x0","gas":"0x50000"}}}}"#
                        )
                    } else {
                        format!(r#"{{"jsonrpc":"2.0","id":1,"result":"{rpc_result_hex}"}}"#)
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                }
            });

            let base_url = format!("http://{addr}");
            let cfg = Arc::new(sample_cfg(base_url.clone(), base_url));
            let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
            let moose = MooseClient::new(
                cfg.taker.moose_api_url.clone(),
                parse_address(&cfg.taker.moose_aggregator_address).unwrap(),
                cfg.chain.chain_id,
            )
            .unwrap();
            let (ev_tx, _ev_rx) = event_channel(16);
            let workers = AsyncWorkers {
                cfg,
                rpc,
                moose: Some(moose),
                prop_amm: [0x11; 20],
                prop_amm_bootstrap: true,
                wmon: [0x22; 20],
                gas_refiller: None,
                updater_addrs: vec![],
                capital: Arc::new(NoopCapitalManager),
                telemetry: Arc::new(NoopTelemetry),
                custom_effects: Arc::new(NoopEffectHandler),
                event_tx: ev_tx,
                rt_handle: tokio::runtime::Handle::current(),
            };
            let snap = Arc::new(sample_snap());
            let req = MooseQuoteRequest {
                request_id: 3,
                epoch: 1,
                registry_generation: 1,
                head: ChainBlockHead::new(100, [0x10; 32], None, 50_000_000_000),
                snap: Arc::clone(&snap),
                pair_label: "USDC->WMON".to_owned(),
                pair_key: (snap.tokens[0].address, snap.tokens[1].address),
                in_idx: 0,
                out_idx: 1,
                amount_in_raw: 100_000_000,
                direction_max_input_raw: None,
                market_rate: 21.0,
                extra_edge_bps: 0.0,
                allow_risk_credit: false,
                max_risk_credit_bps: 0,
                min_trade_usd: 10.0,
                max_trade_usd: 500.0,
                taker_volume_buffer: 0.0,
                use_onchain_sizing: true,
                live_prices: vec![Some(1.0), Some(0.05)],
            };
            let resp = execute_moose_quote_request(&workers, req).await;
            let err = resp
                .result
                .expect_err("resized quote containing only PropAMM must error rather than mixing q1 lanes with q2 routes");
            assert!(
                err.contains("no external liquidity"),
                "expected no-external-liquidity error, got: {err}"
            );
            assert_eq!(quote_hits.load(Ordering::SeqCst), 2);
            srv.abort();
        });
    }

    #[test]
    fn poll_venues_worker_uses_configured_batch_size_emits_poll_done_on_failure_and_keeps_provenance() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let batch_hits = Arc::new(AtomicUsize::new(0));
            let batch_hits_srv = Arc::clone(&batch_hits);
            let fail_all = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fail_all_srv = Arc::clone(&fail_all);

            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let bh = Arc::clone(&batch_hits_srv);
                    let fa = Arc::clone(&fail_all_srv);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 8192];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                        let parsed: serde_json::Value = serde_json::from_str(body).unwrap();
                        if parsed.is_array() {
                            bh.fetch_add(1, Ordering::SeqCst);
                        }
                        let resp_body = if fa.load(Ordering::SeqCst) {
                            r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch rejected"}}"#.to_owned()
                        } else if let Some(items) = parsed.as_array() {
                            let arr: Vec<serde_json::Value> = items
                                .iter()
                                .map(|it| {
                                    serde_json::json!({
                                        "jsonrpc": "2.0",
                                        "id": it["id"],
                                        "result": format!("0x{:064x}{:064x}{:064x}", 1_000u64, 5_000u64, 101u64),
                                    })
                                })
                                .collect();
                            serde_json::Value::Array(arr).to_string()
                        } else {
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": parsed["id"],
                                "result": format!("0x{:064x}{:064x}{:064x}", 1_000u64, 5_000u64, 101u64),
                            })
                            .to_string()
                        };
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{resp_body}",
                            resp_body.len()
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    });
                }
            });

            let base_url = format!("http://{addr}");
            let mut cfg = sample_cfg(base_url.clone(), base_url);
            cfg.chain.venue_rpc_batch_size = 2;
            let cfg = Arc::new(cfg);
            let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
            let (ev_tx, mut ev_rx) = event_channel(16);
            let workers = AsyncWorkers {
                cfg,
                rpc,
                moose: None,
                prop_amm: [0x11; 20],
                prop_amm_bootstrap: false,
                wmon: [0x22; 20],
                gas_refiller: None,
                updater_addrs: vec![],
                capital: Arc::new(NoopCapitalManager),
                telemetry: Arc::new(NoopTelemetry),
                custom_effects: Arc::new(NoopEffectHandler),
                event_tx: ev_tx,
                rt_handle: tokio::runtime::Handle::current(),
            };

            let pool_addr = [0x55; 20];
            let pool_key = carlo_venues::PoolKey::Address(pool_addr);
            let req = carlo_venues::PoolPollRequest {
                pool_idx: carlo_venues::PoolIdx(0),
                pool_key,
                calls: vec![
                    carlo_venues::RpcCallSpec {
                        tag: carlo_venues::models::v2::RPC_TAG_GET_RESERVES,
                        to: pool_addr,
                        calldata: vec![0x01; 4],
                    },
                    carlo_venues::RpcCallSpec {
                        tag: 99,
                        to: pool_addr,
                        calldata: vec![0x02; 4],
                    },
                ],
            };
            let mut head_100 = ChainBlockHead::new(100, [0x01; 32], None, 1);
            head_100.proposal_id = Some([0x01; 32]);
            let mut head_101 = ChainBlockHead::new(101, [0xaa; 32], Some([0x01; 32]), 1);
            head_101.proposal_id = Some([0xaa; 32]);
            let pkey = carlo_core::proposal_tree::ProposalKey::from_head(&head_101);

            // 1. Success path batches both calls into one HTTP batch and preserves proposal_key.
            workers.dispatch(Command::PollVenues {
                block_number: 101,
                block_timestamp: 1_234,
                block_hash: [0xaa; 32],
                block_tag: "0x65".to_owned(),
                proposal_key: Some(pkey),
                requests: vec![req.clone()],
            });
            let mut received_upd = None;
            let mut saw_done = false;
            for _ in 0..2 {
                let (rx2, ev) = tokio::task::spawn_blocking(move || {
                    let r = ev_rx.recv_timeout(std::time::Duration::from_secs(2));
                    (ev_rx, r)
                })
                .await
                .unwrap();
                ev_rx = rx2;
                match ev.unwrap() {
                    Event::VenueRpcUpdated(upd) => {
                        assert_eq!(upd.pool_key, pool_key);
                        assert_eq!(upd.block_number, 101);
                        assert_eq!(upd.block_timestamp, 1_234);
                        assert_eq!(upd.proposal_key, Some(pkey));
                        assert_eq!(upd.responses.len(), 2);
                        received_upd = Some(upd);
                    }
                    Event::VenuePollDone => saw_done = true,
                    _ => panic!("unexpected event from PollVenues"),
                }
            }
            assert!(saw_done);
            let upd = received_upd.expect("expected VenueRpcUpdated");
            assert_eq!(batch_hits.load(Ordering::SeqCst), 1);

            // Verify a late batched update from a rejected branch remains ineffective in VenueStore.
            let mut store = carlo_venues::VenueStore::default();
            let v2 = carlo_venues::ConstantProductV2Pool::new(
                pool_addr,
                "v2-batch",
                carlo_venues::TokenInfo::new([0x01; 20], 6),
                carlo_venues::TokenInfo::new([0x02; 20], 6),
                0,
                carlo_venues::UpdateMode::EventsOnly,
            )
            .with_reserves(1_000, 2_000, 100);
            store.register_pool(Box::new(v2)).unwrap();
            store.seed_canonical(&head_100);
            store.apply_block(&head_101, &[]);
            store.reject_proposal(pkey);
            let applied = store
                .apply_rpc_responses(
                    upd.pool_key,
                    &carlo_venues::BlockContext {
                        block_number: upd.block_number,
                        proposal_key: upd.proposal_key,
                        timestamp: upd.block_timestamp,
                        base_fee_wei: 0,
                    },
                    &upd.responses,
                    2_000,
                )
                .unwrap();
            assert!(!applied, "late batched update from rejected branch must be ignored");
            assert_eq!(
                store
                    .quote(
                        pool_key,
                        &carlo_venues::QuoteRequest::new(
                            [0x01; 20],
                            [0x02; 20],
                            100,
                            carlo_venues::QuoteContext::direct()
                        )
                    )
                    .unwrap()
                    .amount_out_raw,
                181
            );

            // 2. Failure path (all reads fail) still emits VenuePollDone exactly once!
            fail_all.store(true, Ordering::SeqCst);
            workers.dispatch(Command::PollVenues {
                block_number: 102,
                block_timestamp: 1_235,
                block_hash: [0xbb; 32],
                block_tag: "0x66".to_owned(),
                proposal_key: Some(carlo_core::proposal_tree::ProposalKey([0xbb; 32])),
                requests: vec![req],
            });
            let (_, ev) = tokio::task::spawn_blocking(move || {
                let r = ev_rx.recv_timeout(std::time::Duration::from_secs(2));
                (ev_rx, r)
            })
            .await
            .unwrap();
            assert!(matches!(ev.unwrap(), Event::VenuePollDone));

            srv.abort();
        });
    }
}
