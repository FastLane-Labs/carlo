//! Transaction Execution / Routing Module (`TxExecutionModule`).
//!
//! Default implementation: [`DefaultTxExecutionModule`] — wraps the transaction into either a
//! FastLane `flashExecutionBid` (EOA-funded or contract-funded via `bid_funded_by_contract`) or a
//! direct all-pay Priority Gas Auction (PGA) transaction, acquires a rotating tier-aware updater
//! EOA from `SenderPool` (with configurable replacement fee-bump enforcement), pre-signs EIP-1559
//! immediately, optionally holds wire release until `send_at` while watching `reorg_fence`,
//! broadcasts via `RpcClient::send_raw_transaction`, and handles `AlreadyKnown` / nonce-desync
//! recovery.
//!
//! Custom implementations can override `execute` and/or `execute_batch` for multi-RPC fanout,
//! pre-allocated signing scratch buffers, private relays, or custom batch dispatch.

use super::BoxFuture;
use crate::rpc::RpcClient;
use anyhow::{Result, anyhow};
use prop_amm_core::modules::{
    TxExecutionRequest, TxRouteIntent, TxSubmissionReceipt, spin_until_send_at,
};
use prop_amm_core::sender_pool::{RpcErrorAction, SenderPool};
use prop_amm_core::signer::Eip1559Tx;
use prop_amm_core::wire::{encode_fastlane_flash_bid, format_address};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::{Duration, Instant};
use tracing::{error, info};

/// Default final busy-spin window for [`wait_until_send_at`] (500 µs before exact release).
const DEFAULT_PRECISION_SPIN_WINDOW: Duration = Duration::from_micros(500);

/// Hybrid coarse-sleep + busy-spin precision release timer that aborts immediately if
/// `reorg_fence` advances from `expected_gen` (when `expected_gen != 0`).
///
/// Returns `true` when `send_at` is reached cleanly, or `false` if aborted by a reorg/fence bump.
pub async fn wait_until_send_at(
    send_at: Instant,
    spin_window: Duration,
    reorg_fence: &AtomicU64,
    expected_gen: u64,
) -> bool {
    const COARSE_CHECK_SLICE: Duration = Duration::from_millis(5);
    loop {
        if expected_gen != 0 && reorg_fence.load(Ordering::Acquire) != expected_gen {
            return false;
        }
        let now = Instant::now();
        if now >= send_at {
            return true;
        }
        let Some(coarse_until) = send_at.checked_sub(spin_window) else {
            break;
        };
        if now >= coarse_until {
            break;
        }
        let next_wake = (now + COARSE_CHECK_SLICE).min(coarse_until);
        tokio::time::sleep_until(tokio::time::Instant::from_std(next_wake)).await;
    }
    spin_until_send_at(send_at, reorg_fence, expected_gen)
}

type TxLegFuture<'a> = BoxFuture<'a, Result<TxSubmissionReceipt>>;

/// Polls a batch of boxed futures concurrently within the current task, preserving exact index
/// order and firing `ctx.notify_submitted(idx, rcpt, Instant::now())` immediately as each leg
/// completes (never waiting for slower sibling legs before registering a completed broadcast).
async fn join_all_boxed_with_notify<'a>(
    ctx: &'a TxExecutionContext,
    futs: Vec<TxLegFuture<'a>>,
) -> Vec<Result<TxSubmissionReceipt>> {
    let mut slots: Vec<(Option<TxLegFuture<'a>>, Option<Result<TxSubmissionReceipt>>)> =
        futs.into_iter().map(|f| (Some(f), None)).collect();
    std::future::poll_fn(|cx| {
        let mut pending = false;
        for (idx, (fut_slot, out_slot)) in slots.iter_mut().enumerate() {
            if let Some(fut) = fut_slot.as_mut() {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(val) => {
                        if let Ok(ref rcpt) = val {
                            ctx.notify_submitted(idx, rcpt, Instant::now());
                        }
                        *out_slot = Some(val);
                        *fut_slot = None;
                    }
                    Poll::Pending => pending = true,
                }
            }
        }
        if pending {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    })
    .await;
    slots
        .into_iter()
        .map(|(_, out)| out.expect("future completed before join_all_boxed_with_notify resolved"))
        .collect()
}

/// Callback invoked right before `send_raw_transaction` hits the wire with the pre-signed tx
/// identity and true raw-RPC-start timestamp (`leg_idx, tx_hash, sender, nonce, used_fastlane, sent_at`).
pub type OnLegPreBroadcastFn =
    Arc<dyn Fn(usize, [u8; 32], [u8; 20], u64, bool, Instant) + Send + Sync>;

/// Callback invoked immediately as each leg completes broadcast (`leg_idx, receipt, sent_at`),
/// before slower siblings in `execute_batch` finish.
pub type OnLegSubmittedFn = Arc<dyn Fn(usize, &TxSubmissionReceipt, Instant) + Send + Sync>;

/// Callback invoked if `send_raw_transaction` fails after `on_leg_pre_broadcast` registered a hash.
pub type OnLegBroadcastFailedFn = Arc<dyn Fn(usize, [u8; 32]) + Send + Sync>;

/// Runtime handles available to a `TxExecutionModule` during transaction construction & broadcast.
#[derive(Clone)]
pub struct TxExecutionContext {
    pub chain_id: u64,
    pub rpc: RpcClient,
    pub sender_pool: Arc<Mutex<SenderPool>>,
    /// Monotonic reorg/invalidation fence incremented on `ProposalRejected`, reorgs, or resyncs.
    /// Executors check this against `req.claim_generation` before releasing bytes onto the wire.
    pub reorg_fence: Arc<AtomicU64>,
    /// Optional pre-broadcast registration hook fired right before bytes hit the wire.
    pub on_leg_pre_broadcast: Option<OnLegPreBroadcastFn>,
    /// Optional per-leg submission hook fired immediately when a leg finishes broadcast.
    pub on_leg_submitted: Option<OnLegSubmittedFn>,
    /// Optional cleanup hook fired if broadcast fails after `on_leg_pre_broadcast`.
    pub on_leg_broadcast_failed: Option<OnLegBroadcastFailedFn>,
}

impl TxExecutionContext {
    #[inline]
    pub fn notify_pre_broadcast(
        &self,
        leg_idx: usize,
        tx_hash: [u8; 32],
        sender: [u8; 20],
        nonce: u64,
        used_fastlane: bool,
        sent_at: Instant,
    ) {
        if let Some(cb) = self.on_leg_pre_broadcast.as_ref() {
            cb(leg_idx, tx_hash, sender, nonce, used_fastlane, sent_at);
        }
    }

    #[inline]
    pub fn notify_submitted(
        &self,
        leg_idx: usize,
        receipt: &TxSubmissionReceipt,
        sent_at: Instant,
    ) {
        if let Some(cb) = self.on_leg_submitted.as_ref() {
            cb(leg_idx, receipt, sent_at);
        }
    }

    #[inline]
    pub fn notify_broadcast_failed(&self, leg_idx: usize, tx_hash: [u8; 32]) {
        if let Some(cb) = self.on_leg_broadcast_failed.as_ref() {
            cb(leg_idx, tx_hash);
        }
    }
}

/// Pluggable transaction creation, relay/auction routing, signing, and broadcast module.
pub trait TxExecutionModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>>;

    /// Dispatches a batch of independent transactions concurrently (e.g. parallel conflict-free
    /// taker trades on distinct EOAs). Preserves request ordering in the returned `Vec` and
    /// notifies `ctx.on_leg_submitted` as each individual leg finishes.
    fn execute_batch<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        mut reqs: Vec<TxExecutionRequest>,
    ) -> BoxFuture<'a, Vec<Result<TxSubmissionReceipt>>> {
        Box::pin(async move {
            if reqs.is_empty() {
                return Vec::new();
            }
            if reqs.len() == 1 {
                let res = self.execute(ctx, reqs.pop().unwrap()).await;
                if let Ok(ref rcpt) = res {
                    ctx.notify_submitted(0, rcpt, Instant::now());
                }
                return vec![res];
            }
            let futs: Vec<BoxFuture<'_, Result<TxSubmissionReceipt>>> = reqs
                .into_iter()
                .map(|req| self.execute(ctx, req))
                .collect();
            join_all_boxed_with_notify(ctx, futs).await
        })
    }
}

/// Default transaction execution module choosing between FastLane `flashExecutionBid` and direct
/// all-pay Priority Gas Auction (PGA) over HTTP JSON-RPC.
#[derive(Clone, Debug, Default)]
pub struct DefaultTxExecutionModule;

impl DefaultTxExecutionModule {
    async fn execute_leg(
        ctx: &TxExecutionContext,
        leg_idx: usize,
        req: TxExecutionRequest,
    ) -> Result<TxSubmissionReceipt> {
        if req.claim_generation != 0
            && ctx.reorg_fence.load(Ordering::Acquire) != req.claim_generation
        {
            return Err(anyhow!(
                "aborted broadcast before EOA acquisition: reorg fence advanced"
            ));
        }

        let (to, data, value_wei, used_fastlane) = match req.route {
            TxRouteIntent::FastLaneBid {
                auction_address,
                bid_wei,
                expiry_block,
            } => {
                let fl_data = encode_fastlane_flash_bid(
                    bid_wei,
                    expiry_block,
                    req.target_contract,
                    &req.calldata,
                );
                let tx_val = if req.bid_funded_by_contract {
                    req.value_wei
                } else {
                    bid_wei.saturating_add(req.value_wei)
                };
                (auction_address, fl_data, tx_val, true)
            }
            TxRouteIntent::DirectPga => (req.target_contract, req.calldata, req.value_wei, false),
        };

        let desired_fee_cap = req.max_fee_per_gas_wei.max(req.priority_fee_wei);
        let assignment = {
            let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
            pool.acquire_for_tx_tiered(
                req.gas_limit,
                desired_fee_cap,
                req.priority_fee_wei,
                value_wei,
                req.max_effective_tip_cap,
                req.sender_tier,
            )?
        };

        let final_tip = assignment.effective_tip_cap;
        let final_fee_cap = assignment.effective_fee_cap;

        // Pre-sign immediately so ECDSA signing latency is never paid after `send_at`!
        let signed = match assignment.signer.sign_eip1559(&Eip1559Tx {
            chain_id: ctx.chain_id,
            nonce: assignment.nonce,
            max_priority_fee_per_gas: final_tip,
            max_fee_per_gas: final_fee_cap,
            gas_limit: req.gas_limit,
            to,
            value: value_wei,
            data,
            access_list: req.access_list,
        }) {
            Ok(s) => s,
            Err(err) => {
                let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                pool.cancel_assignment(&assignment);
                return Err(err);
            }
        };

        // Precision release hold (with live reorg-fence abort before wire release).
        if let Some(send_at) = req.send_at {
            if !wait_until_send_at(
                send_at,
                DEFAULT_PRECISION_SPIN_WINDOW,
                &ctx.reorg_fence,
                req.claim_generation,
            )
            .await
            {
                let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                pool.cancel_assignment(&assignment);
                return Err(anyhow!(
                    "aborted scheduled broadcast: reorg fence advanced before send_at"
                ));
            }
        } else if req.claim_generation != 0
            && ctx.reorg_fence.load(Ordering::Acquire) != req.claim_generation
        {
            let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
            pool.cancel_assignment(&assignment);
            return Err(anyhow!(
                "aborted broadcast after signing: reorg fence advanced"
            ));
        }

        // Capture the true raw-RPC-start timestamp and pre-register the signed hash BEFORE
        // bytes hit the wire so sub-ms colocated execution-event receipts can never outrun tracking.
        let sent_at = Instant::now();
        ctx.notify_pre_broadcast(
            leg_idx,
            signed.tx_hash,
            assignment.address,
            assignment.nonce,
            used_fastlane,
            sent_at,
        );

        let tx_hash = match ctx.rpc.send_raw_transaction(&signed.raw_tx).await {
            Ok(h) => h,
            Err(err) => {
                let err_str = err.to_string();
                let action = {
                    let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                    pool.on_rpc_send_error(&assignment, &err_str, final_fee_cap, final_tip)
                };
                if action == RpcErrorAction::AlreadyKnown {
                    info!(
                        sender = %format_address(&assignment.address),
                        nonce = assignment.nonce,
                        tx = %format!("0x{}", hex::encode(signed.tx_hash)),
                        "sendRawTransaction reported already known; tracking live in-flight tx"
                    );
                    signed.tx_hash
                } else {
                    ctx.notify_broadcast_failed(leg_idx, signed.tx_hash);
                    if action == RpcErrorAction::NeedsNonceResync
                        || action == RpcErrorAction::InsufficientFunds
                    {
                        error!(
                            sender = %format_address(&assignment.address),
                            nonce = assignment.nonce,
                            action = ?action,
                            error = %err_str,
                            "updater EOA nonce/balance desync detected; triggering immediate RPC resync"
                        );
                        if let Ok(snap) = ctx
                            .rpc
                            .get_account_snapshot(assignment.address, req.head_block)
                            .await
                        {
                            let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
                            pool.reconcile_rpc_snapshot(snap);
                        }
                    }
                    return Err(anyhow!("sendRawTransaction failed ({action:?}): {err_str}"));
                }
            }
        };

        {
            let mut pool = ctx.sender_pool.lock().expect("sender pool lock");
            pool.mark_submitted(
                &assignment,
                tx_hash,
                req.target_block,
                final_fee_cap,
                final_tip,
            );
        }

        let receipt = TxSubmissionReceipt {
            tx_hash,
            sender: assignment.address,
            nonce: assignment.nonce,
            effective_priority_fee_wei: final_tip,
            effective_max_fee_wei: final_fee_cap,
            used_fastlane,
        };
        ctx.notify_submitted(leg_idx, &receipt, sent_at);
        Ok(receipt)
    }
}

impl TxExecutionModule for DefaultTxExecutionModule {
    fn name(&self) -> &'static str {
        "default-fastlane-or-pga-rpc"
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>> {
        Box::pin(Self::execute_leg(ctx, 0, req))
    }

    /// Executes multi-leg batches on independent Tokio tasks (leg 0 inline, legs `1..N` spawned)
    /// so ECDSA signing, precision `wait_until_send_at` spinning, and RPC dispatch run in true
    /// parallel across cores without one leg ever delaying a sibling.
    fn execute_batch<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        mut reqs: Vec<TxExecutionRequest>,
    ) -> BoxFuture<'a, Vec<Result<TxSubmissionReceipt>>> {
        Box::pin(async move {
            if reqs.is_empty() {
                return Vec::new();
            }
            if reqs.len() == 1 {
                return vec![Self::execute_leg(ctx, 0, reqs.pop().unwrap()).await];
            }
            let mut iter = reqs.into_iter().enumerate();
            let (_, first_req) = iter.next().expect("non-empty batch");
            let mut handles = Vec::with_capacity(iter.len());
            for (idx, req) in iter {
                let ctx_bg = ctx.clone();
                handles.push(tokio::spawn(async move {
                    Self::execute_leg(&ctx_bg, idx, req).await
                }));
            }
            let first_res = Self::execute_leg(ctx, 0, first_req).await;
            let mut out = Vec::with_capacity(handles.len() + 1);
            out.push(first_res);
            for handle in handles {
                match handle.await {
                    Ok(res) => out.push(res),
                    Err(err) => out.push(Err(anyhow!("tx execution task panicked: {err}"))),
                }
            }
            out
        })
    }
}
