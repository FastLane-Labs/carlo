//! Cold-path async edge workers (`AsyncWorkers`), pluggable [`CapitalManager`], and pluggable
//! [`EffectHandler`].
//!
//! All slow HTTP/RPC I/O — recovery resnapshots, Neverland/Euler lending RPC reads, durable EOA
//! refills, onchain shadow swap probes, venue RPC polling, and overdue receipt queries — executes
//! strictly off Core's pinned thread and returns typed [`Event`]s into Core's ingress channel.

use crate::lending::run_lending_cycle;
use crate::planning::{build_risk_input_from_slices, token_symbol_for_addr};
use crate::protocol::{
    BoxFuture, Command, Event, LendingExposureCoverage, ProviderReadStatus, VenueRpcBatchUpdate,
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
use carlo_core::wire::{format_address, pack_risk_params_payload_with_rounding};
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::{Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tracing::{info, warn};

/// Default bounded mailbox capacity for [`WorkerActorHandle`].
pub const DEFAULT_WORKER_MAILBOX_CAPACITY: usize = 128;

/// Default maximum number of concurrent cold-path async worker tasks executed by the worker actor.
pub const DEFAULT_WORKER_MAX_IN_FLIGHT: usize = 32;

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

/// Non-blocking bounded message-passing handle to the cold-path worker actor.
///
/// Decouples Core's pinned OS thread from cold-path cloning and Tokio task spawning: dispatching
/// a cold-path [`Command`] is a single lock-free `mpsc::Sender::try_send`, while two isolated
/// actor lanes — **priority** (`Resnapshot`, `CheckReceipt`, `PollSenders`) and **normal**
/// (capital, refill, risk builds, lending reads, shadow probes, venue polls, custom effects) —
/// enforce independent bounded mailboxes and bounded concurrency (`Semaphore`) so maintenance or
/// custom-effect bursts can never starve recovery or receipt resolution. Saturated lanes emit
/// explicit fail-closed completion/failure notifications back to Core on its wait-free outcome
/// lane.
#[derive(Clone)]
pub struct WorkerActorHandle {
    priority_tx: mpsc::Sender<Command>,
    normal_tx: mpsc::Sender<Command>,
    event_tx: EventSender,
    capital_name: &'static str,
    rejected: Arc<AtomicU64>,
}

#[inline]
fn is_priority_worker_command(cmd: &Command) -> bool {
    matches!(
        cmd,
        Command::Resnapshot { .. }
            | Command::CheckReceipt { .. }
            | Command::PollSenders { .. }
    )
}

impl WorkerActorHandle {
    /// Non-blocking bounded dispatch from Core's OS thread into the cold-path worker actor.
    ///
    /// Routes recovery/receipt commands (`Resnapshot`, `CheckReceipt`, `PollSenders`) to the
    /// isolated priority lane and routine/custom commands to the normal lane. If the target lane
    /// mailbox is saturated or closed, increments [`Self::rejected_count`] and emits the matching
    /// fail-closed completion/failure [`Event`] on Core's wait-free outcome lane so single-flight
    /// in-flight flags in `EngineCore` can never leak.
    #[inline]
    pub fn dispatch(&self, cmd: Command) {
        if matches!(
            cmd,
            Command::SubmitTx(_) | Command::SubmitBatch(_) | Command::BumpEpoch(_)
        ) {
            return;
        }
        let target_tx = if is_priority_worker_command(&cmd) {
            &self.priority_tx
        } else {
            &self.normal_tx
        };
        if let Err(err) = target_tx.try_send(cmd) {
            let dropped_cmd = match err {
                mpsc::error::TrySendError::Full(c) => c,
                mpsc::error::TrySendError::Closed(c) => c,
            };
            let count = self.rejected.fetch_add(1, Ordering::Relaxed) + 1;
            warn!(
                rejected = count,
                priority_lane = is_priority_worker_command(&dropped_cmd),
                "cold-path worker actor mailbox saturated or closed; failing command closed"
            );
            self.emit_backpressure_failure(dropped_cmd);
        }
    }

    /// Number of cold-path commands rejected due to worker actor mailbox backpressure.
    #[inline]
    pub fn rejected_count(&self) -> u64 {
        self.rejected.load(Ordering::Relaxed)
    }

    fn emit_backpressure_failure(&self, cmd: Command) {
        let ev = match cmd {
            Command::Resnapshot { epoch, reason, .. } => Event::ResnapshotFailed {
                epoch,
                reason: format!("{reason}: worker actor mailbox saturated"),
            },
            Command::CheckReceipt {
                tx_hash,
                sender,
                nonce,
                ..
            } => Event::RpcReceiptResolved {
                tx_hash,
                sender,
                nonce,
                inclusion: None,
                // No receipt RPC ran; clear `receipt_poll_in_flight` so the sweeper retries
                // instead of retiring a potentially live transaction.
                timed_out: false,
            },
            Command::BuildRiskPayload { epoch, .. } => Event::RiskBuildFailed {
                epoch,
                error: "worker actor mailbox saturated".to_owned(),
            },
            Command::RefreshLendingExposures { epoch, .. } => Event::LendingExposuresFailed {
                epoch,
                error: "worker actor mailbox saturated".to_owned(),
            },
            Command::RunCapitalCycle { .. } => Event::CapitalCycleDone {
                module: self.capital_name,
                actions_executed: 0,
                trigger_risk_republish: false,
                ok: false,
            },
            Command::RunRefillCycle { .. } => Event::RefillCycleDone { ok: false },
            Command::RunShadowProbes { .. } => Event::ShadowProbesDone,
            Command::PollVenues { .. } => Event::VenuePollDone,
            Command::PollSenders { .. }
            | Command::Custom(_)
            | Command::SubmitTx(_)
            | Command::SubmitBatch(_)
            | Command::BumpEpoch(_) => return,
        };
        self.event_tx.send_outcome(ev);
    }
}

impl AsyncWorkers {
    /// Spawns a two-lane bounded message-passing worker actor on `self.rt_handle` with
    /// independent priority (`Resnapshot`, `CheckReceipt`, `PollSenders`) and normal mailboxes
    /// (`mailbox_capacity` each) and independent concurrency bounds (`max_in_flight` each),
    /// returning a lightweight lock-free [`WorkerActorHandle`] for Core's pinned OS thread.
    pub fn spawn_actor(
        self,
        mailbox_capacity: usize,
        max_in_flight: usize,
        shutdown: watch::Receiver<bool>,
    ) -> WorkerActorHandle {
        let cap = mailbox_capacity.max(1);
        let concurrency = max_in_flight.max(1);
        let (priority_tx, priority_rx) = mpsc::channel::<Command>(cap);
        let (normal_tx, normal_rx) = mpsc::channel::<Command>(cap);
        let event_tx = self.event_tx.clone();
        let capital_name = self.capital.name();
        let rt_handle = self.rt_handle.clone();
        let workers = Arc::new(self);

        spawn_worker_lane_actor(
            &rt_handle,
            Arc::clone(&workers),
            priority_rx,
            concurrency,
            shutdown.clone(),
        );
        spawn_worker_lane_actor(&rt_handle, workers, normal_rx, concurrency, shutdown);

        WorkerActorHandle {
            priority_tx,
            normal_tx,
            event_tx,
            capital_name,
            rejected: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Dispatches a cold-path [`Command`] onto the Tokio runtime (non-blocking for Core!).
    pub fn dispatch(&self, cmd: Command) {
        if matches!(
            cmd,
            Command::SubmitTx(_) | Command::SubmitBatch(_) | Command::BumpEpoch(_)
        ) {
            return;
        }
        let w = Arc::new(self.clone());
        self.rt_handle.spawn(execute_worker_command(w, cmd));
    }
}

fn spawn_worker_lane_actor(
    rt_handle: &tokio::runtime::Handle,
    workers: Arc<AsyncWorkers>,
    mut rx: mpsc::Receiver<Command>,
    concurrency: usize,
    mut shutdown: watch::Receiver<bool>,
) {
    let sem = Arc::new(Semaphore::new(concurrency));
    rt_handle.spawn(async move {
        loop {
            let cmd = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => break,
                maybe_cmd = rx.recv() => match maybe_cmd {
                    Some(cmd) => cmd,
                    None => break,
                },
            };
            let permit = tokio::select! {
                biased;
                _ = shutdown.wait_for(|stop| *stop) => break,
                p = Arc::clone(&sem).acquire_owned() => match p {
                    Ok(p) => p,
                    Err(_) => break,
                },
            };
            let w = Arc::clone(&workers);
            tokio::spawn(async move {
                let _permit = permit;
                execute_worker_command(w, cmd).await;
            });
        }
    });
}

async fn execute_worker_command(w: Arc<AsyncWorkers>, cmd: Command) {
    match cmd {
        Command::Resnapshot {
            epoch,
            target_head,
            from_fallback,
            refresh_senders,
            allow_lower_height,
            reason,
        } => {
            let res = async {
                let head = match target_head {
                    Some(h) => h,
                    None => w.rpc.latest_block_head().await?.into(),
                };
                if !w.prop_amm_bootstrap {
                    let placeholder = DecodedPoolSnapshot::empty_placeholder(head.block_number);
                    return Ok::<_, anyhow::Error>((head, placeholder, None));
                }
                let block_tag = head.block_tag();
                let mut snap = w
                    .rpc
                    .read_prop_amm_state_at(w.prop_amm, &block_tag)
                    .await?;
                let rebasing: Vec<[u8; 20]> = snap
                    .tokens
                    .iter()
                    .filter(|t| t.is_rebasing)
                    .map(|t| t.address)
                    .collect();
                let fetch_spread = w.cfg.taker.enabled && !w.cfg.taker.pairs.is_empty();
                let taker_contract = snap.taker_contract;
                let (spread_units, xstock_schedules) = tokio::join!(
                    async {
                        if fetch_spread {
                            w.rpc.read_taker_spread_at(taker_contract, &block_tag).await
                        } else {
                            None
                        }
                    },
                    async {
                        w.rpc
                            .read_xstock_schedules_at(&rebasing, &block_tag, head.timestamp)
                            .await
                            .inspect_err(|err| {
                                tracing::warn!(
                                    error = %err,
                                    "preserving known issuer schedules during recovery"
                                )
                            })
                            .map(crate::rpc::XStockScheduleReads::into_observed)
                            .ok()
                    }
                );
                if let Some(units) = spread_units {
                    snap.taker_default_spread_units = Some(units);
                }
                Ok::<_, anyhow::Error>((head, snap, xstock_schedules))
            }
            .await;
            match res {
                Ok((head, snap, xstock_schedules)) => {
                    let _ = w
                        .event_tx
                        .send_high_async(Event::ResnapshotLoaded {
                            epoch,
                            head,
                            snap: Arc::new(snap),
                            from_fallback,
                            refresh_senders,
                            allow_lower_height,
                        })
                        .await;
                    if let Some(xstock_schedules) =
                        xstock_schedules.filter(|updates| !updates.is_empty())
                    {
                        let _ = w
                            .event_tx
                            .send_high_async(Event::XStockSchedulesSeeded {
                                epoch,
                                schedules: xstock_schedules,
                            })
                            .await;
                    }
                }
                Err(err) => {
                    let _ = w
                        .event_tx
                        .send_high_async(Event::ResnapshotFailed {
                            epoch,
                            reason: format!("{reason}: {err}"),
                        })
                        .await;
                }
            }
        }

        Command::PollSenders {
            targets,
            block_number,
        } => {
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
                let _ = w.event_tx.send_async(Event::SendersPolled { snapshots }).await;
            }
        }

        Command::CheckReceipt {
            tx_hash,
            sender,
            nonce,
            timed_out,
        } => {
            let inclusion = match w.rpc.get_receipt(tx_hash).await {
                Ok(Some(rcpt)) => Some(rpc_receipt_to_inclusion(tx_hash, sender, nonce, rcpt)),
                _ => None,
            };
            let _ = w
                .event_tx
                .send_high_async(Event::RpcReceiptResolved {
                    tx_hash,
                    sender,
                    nonce,
                    inclusion,
                    timed_out,
                })
                .await;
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
                    let _ = w
                        .event_tx
                        .send_async(Event::RiskPayloadReady {
                            epoch,
                            registry_generation: snap.registry_generation,
                            risk_sequence,
                            payload,
                            shorts_rev: Some(shorts_rev),
                            clears_capital_refresh,
                        })
                        .await;
                }
                Err(err) => {
                    let _ = w
                        .event_tx
                        .send_async(Event::RiskBuildFailed {
                            epoch,
                            error: err.to_string(),
                        })
                        .await;
                }
            }
        }

        Command::RefreshLendingExposures { epoch, head, snap } => {
            if !matches!(
                w.cfg.risk.borrows_mode,
                BorrowsMode::Onchain | BorrowsMode::Both
            ) {
                let _ = w
                    .event_tx
                    .send_async(Event::LendingExposuresFailed {
                        epoch,
                        error:
                            "onchain borrows disabled (risk.borrows_mode is not onchain/both)"
                                .to_owned(),
                    })
                    .await;
                return;
            }
            match read_onchain_lending_exposures_with_coverage_rpc(
                &w.cfg,
                &w.rpc,
                &head,
                &snap,
                w.prop_amm,
            )
            .await
            {
                Ok(res) => {
                    let _ = w
                        .event_tx
                        .send_async(Event::LendingExposuresLoaded {
                            epoch,
                            registry_generation: snap.registry_generation,
                            block_number: head.block_number,
                            coverage: res.coverage,
                            debts: res.debts,
                            collaterals: res.collaterals,
                        })
                        .await;
                }
                Err(err) => {
                    let _ = w
                        .event_tx
                        .send_async(Event::LendingExposuresFailed {
                            epoch,
                            error: err.to_string(),
                        })
                        .await;
                }
            }
        }

        Command::RunCapitalCycle {
            head,
            snap,
            token_prices_usd,
            protective_only,
        } => {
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
                    let _ = w
                        .event_tx
                        .send_async(Event::CapitalCycleDone {
                            module,
                            actions_executed: out.actions_executed,
                            trigger_risk_republish: out.trigger_risk_republish,
                            ok: true,
                        })
                        .await;
                }
                Err(err) => {
                    let (actions_executed, trigger_risk_republish) = err
                        .downcast_ref::<LendingPartialFailure>()
                        .map(|pf| (pf.actions_executed, pf.trigger_risk_republish))
                        .unwrap_or((0, false));
                    warn!(module, error = %err, "capital cycle failed");
                    let _ = w
                        .event_tx
                        .send_async(Event::CapitalCycleDone {
                            module,
                            actions_executed,
                            trigger_risk_republish,
                            ok: false,
                        })
                        .await;
                }
            }
        }

        Command::RunRefillCycle { head, snap, .. } => {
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
            let _ = w.event_tx.send_async(Event::RefillCycleDone { ok }).await;
        }

        Command::RunShadowProbes { head, snap } => {
            run_onchain_shadow_probes(&w.cfg, &w.rpc, w.prop_amm, &head, &snap, &w.telemetry)
                .await;
            let _ = w.event_tx.send_async(Event::ShadowProbesDone).await;
        }

        Command::PollVenues {
            block_number,
            block_timestamp,
            block_hash,
            block_tag,
            proposal_key,
            requests,
        } => {
            let poller =
                VenueRpcPoller::default().with_batch_size(w.cfg.chain.venue_rpc_batch_size);
            let mut outputs = poller
                .poll_batch_at_hash(&w.rpc, block_hash, &block_tag, requests)
                .await;
            if outputs.len() == 1 {
                let item = outputs.pop().unwrap();
                let _ = w
                    .event_tx
                    .send_async(Event::VenueRpcUpdated(Box::new(VenueRpcUpdate {
                        pool_key: item.pool_key,
                        block_number,
                        block_timestamp,
                        proposal_key,
                        responses: item.responses,
                    })))
                    .await;
            } else if outputs.len() > 1 {
                let updates = outputs
                    .into_iter()
                    .map(|item| (item.pool_key, item.responses))
                    .collect();
                let _ = w
                    .event_tx
                    .send_async(Event::VenueRpcBatchUpdated(Box::new(
                        VenueRpcBatchUpdate {
                            block_number,
                            block_timestamp,
                            proposal_key,
                            updates,
                        },
                    )))
                    .await;
            }
            let _ = w.event_tx.send_async(Event::VenuePollDone).await;
        }

        Command::Custom(payload) => {
            let handler = Arc::clone(&w.custom_effects);
            let tx = w.event_tx.clone();
            // `EffectHandler::handle` is synchronous and downstream implementations may perform
            // CPU work or blocking I/O; execute on Tokio's blocking pool (preserving the Tokio
            // runtime context so `Handle::current()` / `tokio::spawn` inside handlers still work).
            if let Err(err) = tokio::task::spawn_blocking(move || {
                handler.handle(payload, tx);
            })
            .await
            {
                warn!(error = %err, "custom EffectHandler task panicked");
            }
        }

        Command::SubmitTx(_) | Command::SubmitBatch(_) | Command::BumpEpoch(_) => {}
    }
}

/// Pinned-block Neverland/Euler debt & collateral maps paired with explicit per-provider
/// [`LendingExposureCoverage`].
#[derive(Clone, Debug)]
pub struct OnchainLendingExposures {
    pub debts: HashMap<[u8; 20], f64>,
    pub collaterals: HashMap<[u8; 20], f64>,
    pub coverage: LendingExposureCoverage,
}

/// Concurrent pinned-block RPC helper reading Neverland variable debt/collateral and Euler vault
/// balances for Lane 2 (`pushRiskParams`), returning explicit [`LendingExposureCoverage`]
/// alongside the non-zero exposure maps.
pub async fn read_onchain_lending_exposures_with_coverage_rpc(
    cfg: &BotConfig,
    rpc: &RpcClient,
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
) -> Result<OnchainLendingExposures> {
    let block_tag = head.block_tag();

    if !matches!(cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
        return Ok(OnchainLendingExposures {
            debts: HashMap::new(),
            collaterals: HashMap::new(),
            coverage: LendingExposureCoverage::all_disabled(),
        });
    }

    let neverland_fut = async {
        let mut nv_debts: HashMap<[u8; 20], f64> = HashMap::new();
        let mut nv_collaterals: HashMap<[u8; 20], f64> = HashMap::new();
        if !cfg.risk.neverland_enabled {
            return Ok::<_, anyhow::Error>((ProviderReadStatus::Disabled, nv_debts, nv_collaterals));
        }
        if snap.neverland_provider == [0u8; 20] {
            return Ok((ProviderReadStatus::Unconfigured, nv_debts, nv_collaterals));
        }
        let col_tok = if snap.neverland_collateral != [0u8; 20] {
            let tok = snap
                .tokens
                .iter()
                .find(|t| t.address == snap.neverland_collateral)
                .ok_or_else(|| {
                    anyhow!(
                        "Neverland collateral {} is not in active PropAMM token registry",
                        format_address(&snap.neverland_collateral)
                    )
                })?;
            Some((tok.address, tok.decimals))
        } else {
            None
        };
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
        let col_task = col_tok.map(|(col_asset, col_dec)| {
            let rpc_c = rpc.clone();
            let tag = block_tag.clone();
            tokio::spawn(async move {
                let pos = rpc_c
                    .read_neverland_reserve_position_at(prop_amm, col_asset, &tag)
                    .await?;
                Ok::<([u8; 20], u8, u128), anyhow::Error>((
                    col_asset,
                    col_dec,
                    pos.current_a_token_balance,
                ))
            })
        });

        while let Some(joined) = set.join_next().await {
            let (asset, dec, raw) = joined.context("Neverland debt task panicked")??;
            if raw > 0 {
                *nv_debts.entry(asset).or_default() += (raw as f64) / 10f64.powi(i32::from(dec));
            }
        }
        if let Some(ct) = col_task {
            let (asset, dec, raw) = ct.await.context("Neverland collateral task panicked")??;
            if raw > 0 {
                *nv_collaterals.entry(asset).or_default() +=
                    (raw as f64) / 10f64.powi(i32::from(dec));
            }
        }
        Ok((ProviderReadStatus::Loaded, nv_debts, nv_collaterals))
    };

    let euler_fut = async {
        let mut eu_debts: HashMap<[u8; 20], f64> = HashMap::new();
        let mut eu_collaterals: HashMap<[u8; 20], f64> = HashMap::new();
        if !cfg.risk.euler_enabled {
            return Ok::<_, anyhow::Error>((ProviderReadStatus::Disabled, eu_debts, eu_collaterals));
        }
        if snap.euler_evc == [0u8; 20] {
            return Ok((ProviderReadStatus::Unconfigured, eu_debts, eu_collaterals));
        }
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
                *eu_debts.entry(bal.debt_asset).or_default() +=
                    (bal.debt_assets as f64) / 10f64.powi(i32::from(debt_tok.decimals));
            }
            if bal.collateral_assets > 0 && seen_col.insert(bal.collateral_vault) {
                let col_tok = snap
                    .tokens
                    .iter()
                    .find(|t| t.address == bal.collateral_asset)
                    .ok_or_else(|| {
                        anyhow!(
                            "Euler vault {} collateral asset {} not in registry",
                            format_address(&vault),
                            format_address(&bal.collateral_asset)
                        )
                    })?;
                *eu_collaterals.entry(bal.collateral_asset).or_default() +=
                    (bal.collateral_assets as f64) / 10f64.powi(i32::from(col_tok.decimals));
            }
        }
        Ok((ProviderReadStatus::Loaded, eu_debts, eu_collaterals))
    };

    let ((neverland_status, mut debts, mut collaterals), (euler_status, eu_debts, eu_collaterals)) =
        tokio::try_join!(neverland_fut, euler_fut)?;
    for (asset, val) in eu_debts {
        *debts.entry(asset).or_default() += val;
    }
    for (asset, val) in eu_collaterals {
        *collaterals.entry(asset).or_default() += val;
    }

    Ok(OnchainLendingExposures {
        debts,
        collaterals,
        coverage: LendingExposureCoverage {
            neverland: neverland_status,
            euler: euler_status,
        },
    })
}

/// Concurrent pinned-block RPC helper reading Neverland variable debt/collateral and Euler vault
/// balances for Lane 2 (`pushRiskParams`).
///
/// For explicit per-provider [`LendingExposureCoverage`], use
/// [`read_onchain_lending_exposures_with_coverage_rpc`].
pub async fn read_onchain_lending_exposures_rpc(
    cfg: &BotConfig,
    rpc: &RpcClient,
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    prop_amm: [u8; 20],
) -> Result<(HashMap<[u8; 20], f64>, HashMap<[u8; 20], f64>)> {
    let res = read_onchain_lending_exposures_with_coverage_rpc(cfg, rpc, head, snap, prop_amm)
        .await?;
    Ok((res.debts, res.collaterals))
}

async fn run_onchain_shadow_probes(
    cfg: &BotConfig,
    rpc: &RpcClient,
    prop_amm: [u8; 20],
    head: &ChainBlockHead,
    snap: &DecodedPoolSnapshot,
    telemetry: &Arc<dyn TelemetrySink>,
) {
    let pairs = crate::planning::probe_pairs(cfg, snap);
    let probe_usd = cfg.shadow.probe_usd;
    let block_tag = head.block_tag();
    let mut set = JoinSet::new();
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
        let pair_label = format!("{sym_in}->{sym_out}");
        let rpc_c = rpc.clone();
        let tag = block_tag.clone();
        let addr_in = tok_in.address;
        let addr_out = tok_out.address;
        let dec_out = tok_out.decimals;
        set.spawn(async move {
            let sim = rpc_c
                .read_shadow_simulate_swap_at(prop_amm, addr_in, addr_out, amount_in_raw, &tag)
                .await
                .ok()?;
            Some((pair_label, dec_out, px_out, sim))
        });
    }
    while let Some(joined) = set.join_next().await {
        if let Ok(Some((pair_label, dec_out, px_out, sim))) = joined {
            let out_human = (sim.amount_out as f64) / 10f64.powi(i32::from(dec_out));
            let eff_spread_bps = ((probe_usd - out_human * px_out) / probe_usd) * 10_000.0;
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

    #[test]
    fn lending_exposures_report_explicit_provider_coverage_and_propagate_failures() {
        use carlo_core::snapshot::DecodedTokenRecord;
        use std::sync::atomic::AtomicBool;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let fail_rpc = Arc::new(AtomicBool::new(false));
            let euler_unregistered_col = Arc::new(AtomicBool::new(false));
            let rpc_hits = Arc::new(AtomicUsize::new(0));
            let fail_c = Arc::clone(&fail_rpc);
            let euler_unreg_c = Arc::clone(&euler_unregistered_col);
            let hits_c = Arc::clone(&rpc_hits);

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                loop {
                    let Ok((mut sock, _)) = listener.accept().await else {
                        break;
                    };
                    let fail = Arc::clone(&fail_c);
                    let euler_unreg = Arc::clone(&euler_unreg_c);
                    let hits = Arc::clone(&hits_c);
                    tokio::spawn(async move {
                        let mut buf = vec![0u8; 8192];
                        let n = sock.read(&mut buf).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        hits.fetch_add(1, Ordering::SeqCst);
                        let req_str = String::from_utf8_lossy(&buf[..n]);
                        let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                        let parsed: serde_json::Value =
                            serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
                        let id = parsed.get("id").cloned().unwrap_or(serde_json::json!(1));
                        let resp_body = if fail.load(Ordering::SeqCst) {
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "error": {"code": -32000, "message": "rpc read failed"}
                            })
                            .to_string()
                        } else {
                            // 9 zero 32-byte words covers Neverland getUserReserveData (9 words),
                            // Neverland reserve position (5 words), and Euler getEulerVaults (offset 0x20, len 0).
                            let mut words = vec![0u8; 9 * 32];
                            let call_data = parsed["params"][0]["data"].as_str().unwrap_or("");
                            let euler_sel = format!(
                                "0x{}",
                                hex::encode(carlo_core::wire::function_selector("getEulerVaults()"))
                            );
                            let euler_bal_sel = format!(
                                "0x{}",
                                hex::encode(carlo_core::wire::function_selector(
                                    "getEulerVaultBalances(address)"
                                ))
                            );
                            if call_data.starts_with(&euler_sel) {
                                words[31] = 32;
                                if euler_unreg.load(Ordering::SeqCst) {
                                    // 1 vault address: 0x55..55
                                    words[63] = 1;
                                    words[64 + 12..64 + 32].fill(0x55);
                                }
                            } else if call_data.starts_with(&euler_bal_sel)
                                && euler_unreg.load(Ordering::SeqCst)
                            {
                                // word 0: collateral_vault = 0x66..66
                                words[12..32].fill(0x66);
                                // word 1: collateral_asset = 0x99..99 (unregistered!)
                                words[32 + 12..32 + 32].fill(0x99);
                                // word 2: debt_asset = 0x22..22 (registered tok_addr)
                                words[64 + 12..64 + 32].fill(0x22);
                                // word 3: collateral_assets = 1000 (> 0)
                                words[96 + 30..96 + 32].copy_from_slice(&1000u16.to_be_bytes());
                            }
                            serde_json::json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": format!("0x{}", hex::encode(&words))
                            })
                            .to_string()
                        };
                        let http = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            resp_body.len(),
                            resp_body
                        );
                        let _ = sock.write_all(http.as_bytes()).await;
                    });
                }
            });

            let rpc = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
            let prop_amm = [0x11; 20];
            let tok_addr = [0x22; 20];
            let head = ChainBlockHead::new(105, [0xaa; 32], None, 1);

            let make_snap = |neverland_provider: [u8; 20], euler_evc: [u8; 20]| {
                let mut snap = DecodedPoolSnapshot::empty_placeholder(105);
                snap.registry_generation = 7;
                snap.neverland_provider = neverland_provider;
                snap.neverland_collateral = [0u8; 20];
                snap.euler_evc = euler_evc;
                snap.token_count = 1;
                snap.tokens = vec![DecodedTokenRecord {
                    index: 0,
                    address: tok_addr,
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
                    packed_price: 0,
                    price_usd: Some(1.0),
                    accounted_units: 1_000_000,
                    physical_balance: 1_000_000,
                    stored_multiplier: 1_000_000_000_000_000_000,
                }];
                snap
            };

            let mut cfg = sample_cfg(format!("http://{addr}"), "http://127.0.0.1:1".to_owned());
            cfg.risk.borrows_mode = BorrowsMode::Onchain;

            // 1. Both providers enabled and configured returning zero balances -> empty maps + Loaded/Loaded!
            cfg.risk.neverland_enabled = true;
            cfg.risk.euler_enabled = true;
            let snap_both = make_snap([0x33; 20], [0x44; 20]);
            let loaded_zero = read_onchain_lending_exposures_with_coverage_rpc(
                &cfg, &rpc, &head, &snap_both, prop_amm,
            )
            .await
            .unwrap();
            assert!(loaded_zero.debts.is_empty());
            assert!(loaded_zero.collaterals.is_empty());
            assert_eq!(
                loaded_zero.coverage,
                LendingExposureCoverage {
                    neverland: ProviderReadStatus::Loaded,
                    euler: ProviderReadStatus::Loaded,
                }
            );
            assert!(rpc_hits.load(Ordering::SeqCst) >= 2);

            // 2. Neverland disabled + Euler enabled with unset registry -> Disabled / Unconfigured, 0 RPC calls!
            rpc_hits.store(0, Ordering::SeqCst);
            cfg.risk.neverland_enabled = false;
            cfg.risk.euler_enabled = true;
            let snap_unset = make_snap([0x33; 20], [0u8; 20]);
            let skipped = read_onchain_lending_exposures_with_coverage_rpc(
                &cfg, &rpc, &head, &snap_unset, prop_amm,
            )
            .await
            .unwrap();
            assert!(skipped.debts.is_empty());
            assert_eq!(
                skipped.coverage,
                LendingExposureCoverage {
                    neverland: ProviderReadStatus::Disabled,
                    euler: ProviderReadStatus::Unconfigured,
                }
            );
            assert_eq!(rpc_hits.load(Ordering::SeqCst), 0);

            // 3. Neverland enabled with unset registry + Euler enabled & configured -> Unconfigured / Loaded.
            cfg.risk.neverland_enabled = true;
            cfg.risk.euler_enabled = true;
            let snap_euler_only = make_snap([0u8; 20], [0x44; 20]);
            let (ev_tx, mut ev_rx) = event_channel(16);
            let workers = AsyncWorkers {
                cfg: Arc::new(cfg.clone()),
                rpc: rpc.clone(),
                prop_amm,
                prop_amm_bootstrap: false,
                wmon: [0u8; 20],
                gas_refiller: None,
                updater_addrs: vec![],
                capital: Arc::new(NoopCapitalManager),
                telemetry: Arc::new(NoopTelemetry),
                custom_effects: Arc::new(NoopEffectHandler),
                event_tx: ev_tx,
                rt_handle: tokio::runtime::Handle::current(),
            };
            workers.dispatch(Command::RefreshLendingExposures {
                epoch: 9,
                head: head.clone(),
                snap: Arc::new(snap_euler_only.clone()),
            });
            let (rx2, ev) = tokio::task::spawn_blocking(move || {
                let r = ev_rx.recv_timeout(std::time::Duration::from_secs(2));
                (ev_rx, r)
            })
            .await
            .unwrap();
            ev_rx = rx2;
            match ev.unwrap() {
                Event::LendingExposuresLoaded {
                    epoch,
                    registry_generation,
                    block_number,
                    coverage,
                    debts,
                    collaterals,
                } => {
                    assert_eq!(epoch, 9);
                    assert_eq!(registry_generation, 7);
                    assert_eq!(block_number, 105);
                    assert!(debts.is_empty());
                    assert!(collaterals.is_empty());
                    assert_eq!(
                        coverage,
                        LendingExposureCoverage {
                            neverland: ProviderReadStatus::Unconfigured,
                            euler: ProviderReadStatus::Loaded,
                        }
                    );
                }
                _ => panic!("expected LendingExposuresLoaded"),
            }

            // 4. Configured Neverland collateral absent from token registry MUST fail explicitly
            //    rather than silently skipping collateral and reporting Loaded.
            let mut snap_unreg_nv_col = make_snap([0x33; 20], [0u8; 20]);
            snap_unreg_nv_col.neverland_collateral = [0x88; 20];
            let err_nv = read_onchain_lending_exposures_with_coverage_rpc(
                &cfg,
                &rpc,
                &head,
                &snap_unreg_nv_col,
                prop_amm,
            )
            .await
            .expect_err("unregistered Neverland collateral must fail instead of returning Loaded");
            assert!(
                err_nv.to_string().contains("Neverland collateral"),
                "unexpected error: {err_nv}"
            );

            // 5. Positive Euler collateral absent from token registry MUST fail explicitly rather
            //    than silently omitting collateral and reporting Loaded.
            euler_unregistered_col.store(true, Ordering::SeqCst);
            let err_euler = read_onchain_lending_exposures_with_coverage_rpc(
                &cfg,
                &rpc,
                &head,
                &snap_euler_only,
                prop_amm,
            )
            .await
            .expect_err("unregistered positive Euler collateral must fail instead of returning Loaded");
            assert!(
                err_euler.to_string().contains("collateral asset"),
                "unexpected error: {err_euler}"
            );
            euler_unregistered_col.store(false, Ordering::SeqCst);

            // 6. Failed read on an enabled & configured provider emits LendingExposuresFailed explicitly!
            fail_rpc.store(true, Ordering::SeqCst);
            workers.dispatch(Command::RefreshLendingExposures {
                epoch: 10,
                head,
                snap: Arc::new(snap_both),
            });
            let (_, ev_fail) = tokio::task::spawn_blocking(move || {
                let r = ev_rx.recv_timeout(std::time::Duration::from_secs(2));
                (ev_rx, r)
            })
            .await
            .unwrap();
            assert!(matches!(
                ev_fail.unwrap(),
                Event::LendingExposuresFailed { epoch: 10, .. }
            ));

            srv.abort();
        });
    }

    #[tokio::test]
    async fn worker_actor_enforces_bounded_backpressure_and_fails_closed_on_saturation() {
        use tokio::sync::Barrier;

        struct BlockingCapital {
            gate: Arc<Barrier>,
        }
        impl CapitalManager for BlockingCapital {
            fn name(&self) -> &'static str {
                "blocking-capital"
            }
            fn run_cycle<'a>(
                &'a self,
                _input: CapitalCycleInput<'a>,
            ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
                let gate = Arc::clone(&self.gate);
                Box::pin(async move {
                    gate.wait().await;
                    Ok(CapitalCycleOutcome::default())
                })
            }
        }

        let gate = Arc::new(Barrier::new(2));
        let cfg = Arc::new(sample_cfg(
            "http://127.0.0.1:1".to_owned(),
            "http://127.0.0.1:1".to_owned(),
        ));
        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
        let (ev_tx, mut ev_rx) = event_channel(32);
        let (sd_tx, sd_rx) = watch::channel(false);

        let workers = AsyncWorkers {
            cfg,
            rpc,
            prop_amm: [0x11; 20],
            prop_amm_bootstrap: false,
            wmon: [0x22; 20],
            gas_refiller: None,
            updater_addrs: vec![],
            capital: Arc::new(BlockingCapital {
                gate: Arc::clone(&gate),
            }),
            telemetry: Arc::new(NoopTelemetry),
            custom_effects: Arc::new(NoopEffectHandler),
            event_tx: ev_tx,
            rt_handle: tokio::runtime::Handle::current(),
        };

        // Mailbox capacity = 1, concurrency = 1 -> 1st occupies worker permit, 2nd occupies
        // semaphore wait inside actor loop, 3rd fills the 1-slot mailbox, 4th+ MUST hit backpressure
        // and emit fail-closed completion events on Core's outcome lane!
        let handle = workers.spawn_actor(1, 1, sd_rx);
        let head = ChainBlockHead::new(50, [0xaa; 32], None, 1);
        let snap = Arc::new(DecodedPoolSnapshot::empty_placeholder(50));

        // Occupy the single in-flight slot.
        handle.dispatch(Command::RunCapitalCycle {
            head: head.clone(),
            snap: Arc::clone(&snap),
            token_prices_usd: vec![],
            protective_only: false,
        });
        tokio::task::yield_now().await;
        // Occupy the actor's pending permit acquisition + the 1-slot mailbox.
        handle.dispatch(Command::RunShadowProbes {
            head: head.clone(),
            snap: Arc::clone(&snap),
        });
        tokio::task::yield_now().await;
        handle.dispatch(Command::RunShadowProbes {
            head: head.clone(),
            snap: Arc::clone(&snap),
        });

        // Now the normal lane is saturated: additional normal commands must fail closed
        // synchronously while priority commands (`Resnapshot`) STILL execute immediately on the
        // isolated priority lane without starvation!
        handle.dispatch(Command::Resnapshot {
            epoch: 77,
            target_head: Some(head.clone()),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: false,
            reason: "test",
        });
        handle.dispatch(Command::PollVenues {
            block_number: 50,
            block_timestamp: 1,
            block_hash: [0xaa; 32],
            block_tag: "0x32".to_owned(),
            proposal_key: None,
            requests: vec![],
        });
        handle.dispatch(Command::RefreshLendingExposures {
            epoch: 78,
            head: head.clone(),
            snap: Arc::clone(&snap),
        });

        assert_eq!(handle.rejected_count(), 2);
        let mut saw_resnap_loaded = false;
        let mut saw_venue_done = false;
        let mut saw_lending_fail = false;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !(saw_resnap_loaded && saw_venue_done && saw_lending_fail) {
            assert!(
                std::time::Instant::now() < deadline,
                "expected priority ResnapshotLoaded and fail-closed normal completions"
            );
            while let Ok(ev) = ev_rx.try_recv() {
                match ev {
                    Event::ResnapshotLoaded { epoch: 77, .. } => saw_resnap_loaded = true,
                    Event::VenuePollDone => saw_venue_done = true,
                    Event::LendingExposuresFailed { epoch: 78, .. } => saw_lending_fail = true,
                    _ => {}
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(saw_resnap_loaded && saw_venue_done && saw_lending_fail);

        // Release blocked worker and shut down cleanly.
        let _ = sd_tx.send(true);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), gate.wait()).await;
    }

    #[tokio::test]
    async fn custom_effect_handler_runs_on_blocking_pool_without_stalling_single_threaded_tokio() {
        use std::sync::Barrier;
        use std::sync::atomic::AtomicBool;

        struct BlockingEffect {
            entered: Arc<AtomicBool>,
            had_tokio_handle: Arc<AtomicBool>,
            gate: Arc<Barrier>,
        }

        impl EffectHandler for BlockingEffect {
            fn handle(&self, _payload: Box<dyn Any + Send>, event_tx: EventSender) {
                self.had_tokio_handle
                    .store(tokio::runtime::Handle::try_current().is_ok(), Ordering::Release);
                self.entered.store(true, Ordering::Release);
                self.gate.wait();
                let _ = event_tx.try_send_custom(99u32);
            }
        }

        let entered = Arc::new(AtomicBool::new(false));
        let had_tokio_handle = Arc::new(AtomicBool::new(false));
        let gate = Arc::new(Barrier::new(2));
        let cfg = Arc::new(sample_cfg(
            "http://127.0.0.1:1".to_owned(),
            "http://127.0.0.1:1".to_owned(),
        ));
        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone()).unwrap();
        let (ev_tx, mut ev_rx) = event_channel(16);
        let (sd_tx, sd_rx) = watch::channel(false);

        let workers = AsyncWorkers {
            cfg,
            rpc,
            prop_amm: [0x11; 20],
            prop_amm_bootstrap: false,
            wmon: [0x22; 20],
            gas_refiller: None,
            updater_addrs: vec![],
            capital: Arc::new(NoopCapitalManager),
            telemetry: Arc::new(NoopTelemetry),
            custom_effects: Arc::new(BlockingEffect {
                entered: Arc::clone(&entered),
                had_tokio_handle: Arc::clone(&had_tokio_handle),
                gate: Arc::clone(&gate),
            }),
            event_tx: ev_tx,
            rt_handle: tokio::runtime::Handle::current(),
        };
        let handle = workers.spawn_actor(4, 2, sd_rx);
        handle.dispatch(Command::Custom(Box::new(1u8)));

        // This test runs on Tokio's default single-threaded runtime: if `EffectHandler::handle`
        // ran inline on the async worker thread, this loop would deadlock immediately.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !entered.load(Ordering::Acquire) {
            assert!(
                std::time::Instant::now() < deadline,
                "custom effect handler never started"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        assert!(
            had_tokio_handle.load(Ordering::Acquire),
            "spawn_blocking must preserve Tokio runtime context for EffectHandler::handle"
        );

        let gate_c = Arc::clone(&gate);
        std::thread::spawn(move || {
            gate_c.wait();
        });

        let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let mut saw_custom = false;
        while !saw_custom {
            assert!(std::time::Instant::now() < wait_deadline);
            while let Ok(ev) = ev_rx.try_recv() {
                if let Event::Custom(b) = ev
                    && b.downcast_ref::<u32>() == Some(&99)
                {
                    saw_custom = true;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let _ = sd_tx.send(true);
    }

    #[tokio::test]
    async fn lending_exposures_reads_neverland_and_euler_concurrently() {
        use carlo_core::snapshot::DecodedTokenRecord;
        use tokio::sync::Barrier;

        // A 2-party barrier inside the mock RPC server proves Neverland and Euler reads are
        // genuinely in-flight concurrently via `tokio::try_join!` (sequential calls would time out).
        let barrier = Arc::new(Barrier::new(2));
        let barrier_srv = Arc::clone(&barrier);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let bar = Arc::clone(&barrier_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: serde_json::Value =
                        serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
                    let id = parsed.get("id").cloned().unwrap_or(serde_json::json!(1));
                    let call_data = parsed["params"][0]["data"].as_str().unwrap_or("");
                    let euler_sel = format!(
                        "0x{}",
                        hex::encode(carlo_core::wire::function_selector("getEulerVaults()"))
                    );
                    let nv_sel = format!(
                        "0x{}",
                        hex::encode(carlo_core::wire::function_selector(
                            "getReserveTokensAddresses(address)"
                        ))
                    );
                    if call_data.starts_with(&euler_sel) || call_data.starts_with(&nv_sel) {
                        bar.wait().await;
                    }
                    let mut words = vec![0u8; 9 * 32];
                    if call_data.starts_with(&euler_sel) {
                        words[31] = 32;
                    }
                    let resp_body = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": format!("0x{}", hex::encode(&words))
                    })
                    .to_string();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let mut cfg = sample_cfg(format!("http://{addr}"), "http://127.0.0.1:1".to_owned());
        cfg.risk.borrows_mode = BorrowsMode::Onchain;
        cfg.risk.neverland_enabled = true;
        cfg.risk.euler_enabled = true;
        let rpc = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        let head = ChainBlockHead::new(110, [0xbb; 32], None, 1);
        let mut snap = DecodedPoolSnapshot::empty_placeholder(110);
        snap.neverland_provider = [0x33; 20];
        snap.euler_evc = [0x44; 20];
        snap.token_count = 1;
        snap.tokens = vec![DecodedTokenRecord {
            index: 0,
            address: [0x22; 20],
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
            packed_price: 0,
            price_usd: Some(1.0),
            accounted_units: 1_000_000,
            physical_balance: 1_000_000,
            stored_multiplier: 1_000_000_000_000_000_000,
        }];

        let res = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            read_onchain_lending_exposures_with_coverage_rpc(&cfg, &rpc, &head, &snap, [0x11; 20]),
        )
        .await
        .expect("Neverland and Euler reads must overlap concurrently")
        .unwrap();
        assert_eq!(res.coverage.neverland, ProviderReadStatus::Loaded);
        assert_eq!(res.coverage.euler, ProviderReadStatus::Loaded);
        srv.abort();
    }

    #[tokio::test]
    async fn saturated_priority_check_receipt_clears_poll_flag_without_retiring_live_tx() {
        let (ev_tx, mut ev_rx) = event_channel(16);
        let (prio_tx, _prio_rx) = mpsc::channel::<Command>(1);
        let (norm_tx, _norm_rx) = mpsc::channel::<Command>(1);
        // Saturate the single-slot priority mailbox so the CheckReceipt command is rejected.
        prio_tx
            .try_send(Command::PollSenders {
                targets: Vec::new(),
                block_number: 100,
            })
            .unwrap();
        let actor = WorkerActorHandle {
            priority_tx: prio_tx,
            normal_tx: norm_tx,
            event_tx: ev_tx,
            capital_name: "noop",
            rejected: Arc::new(AtomicU64::new(0)),
        };

        let tx_hash = [0xab; 32];
        let sender = [0xcd; 20];
        actor.dispatch(Command::CheckReceipt {
            tx_hash,
            sender,
            nonce: 7,
            timed_out: true,
        });
        assert_eq!(actor.rejected_count(), 1);
        match ev_rx.try_recv().expect("backpressure event emitted") {
            Event::RpcReceiptResolved {
                tx_hash: h,
                sender: s,
                nonce: n,
                inclusion,
                timed_out,
            } => {
                assert_eq!(h, tx_hash);
                assert_eq!(s, sender);
                assert_eq!(n, 7);
                assert!(inclusion.is_none());
                assert!(
                    !timed_out,
                    "mailbox rejection must NOT set timed_out=true and retire a live transaction"
                );
            }
            _ => panic!("unexpected backpressure event"),
        }
    }

    #[tokio::test]
    async fn venue_rpc_poller_enforces_max_concurrency_across_multi_chunk_pools() {
        use carlo_venues::{PoolIdx, PoolKey, PoolPollRequest, RpcCallSpec};
        use std::sync::atomic::AtomicUsize;

        let in_flight = Arc::new(AtomicUsize::new(0));
        let max_seen = Arc::new(AtomicUsize::new(0));
        let in_flight_srv = Arc::clone(&in_flight);
        let max_seen_srv = Arc::clone(&max_seen);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let inf = Arc::clone(&in_flight_srv);
                let mx = Arc::clone(&max_seen_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    if n == 0 {
                        return;
                    }
                    let cur = inf.fetch_add(1, Ordering::SeqCst) + 1;
                    mx.fetch_max(cur, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: serde_json::Value =
                        serde_json::from_str(body).unwrap_or(serde_json::Value::Null);
                    let id = parsed.get("id").cloned().unwrap_or(serde_json::json!(1));
                    let resp_body = serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": "0x0000000000000000000000000000000000000000000000000000000000000001"
                    })
                    .to_string();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                    inf.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        let rpc = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        // batch_size = 1 forces 3 distinct chunks for one pool while max_concurrency = 1!
        let poller = crate::venues::VenueRpcPoller::new(1).with_batch_size(1);
        let req = PoolPollRequest {
            pool_idx: PoolIdx(0),
            pool_key: PoolKey::Address([0x55; 20]),
            calls: vec![
                RpcCallSpec {
                    tag: 1,
                    to: [0x55; 20],
                    calldata: vec![0xaa, 0xbb, 0xcc, 0xdd],
                },
                RpcCallSpec {
                    tag: 2,
                    to: [0x55; 20],
                    calldata: vec![0xaa, 0xbb, 0xcc, 0xde],
                },
                RpcCallSpec {
                    tag: 3,
                    to: [0x55; 20],
                    calldata: vec![0xaa, 0xbb, 0xcc, 0xdf],
                },
            ],
        };
        let outs = poller
            .poll_batch_at_hash(&rpc, [0x11; 32], "latest", vec![req])
            .await;
        assert_eq!(outs.len(), 1);
        assert_eq!(outs[0].responses.len(), 3);
        assert_eq!(
            outs[0].responses.iter().map(|(t, _)| *t).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(
            max_seen.load(Ordering::SeqCst),
            1,
            "multi-chunk pool polling must not exceed max_concurrency"
        );
        srv.abort();
    }

    #[tokio::test]
    async fn broadcaster_drop_without_shutdown_exits_release_thread_and_releases_transport() {
        use crate::protocol::{SignedTxEnvelope, TxSubmitOutcome};
        use crate::runtime::broadcaster::{TxBroadcaster, TxTransport};

        struct HoldTransport;
        impl TxTransport for HoldTransport {
            fn name(&self) -> &'static str {
                "hold-transport"
            }
            fn send_raw_tx<'a>(
                &'a self,
                _envelope: &'a SignedTxEnvelope,
            ) -> std::pin::Pin<Box<dyn std::future::Future<Output = TxSubmitOutcome> + Send + 'a>>
            {
                Box::pin(async { TxSubmitOutcome::Accepted })
            }
        }

        let transport: Arc<dyn TxTransport> = Arc::new(HoldTransport);
        let weak_transport = Arc::downgrade(&transport);
        let (ev_tx, _ev_rx) = event_channel(8);
        let broadcaster = TxBroadcaster::spawn(
            1,
            std::time::Duration::from_micros(50),
            Arc::new(AtomicU64::new(1)),
            transport,
            ev_tx,
            tokio::runtime::Handle::current(),
        );
        // Drop WITHOUT calling `.shutdown()`.
        drop(broadcaster);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while weak_transport.strong_count() > 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "carlo-tx-release thread leaked and retained TxTransport after TxBroadcaster drop"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}
