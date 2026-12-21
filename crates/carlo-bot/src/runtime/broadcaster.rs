//! Parallel OS-thread [`TxBroadcaster`] pool with pluggable [`TxTransport`].
//!
//! Each transaction leg signs EIP-1559 (secp256k1) concurrently on a dedicated worker thread,
//! optionally spin-waits to `send_at` while watching Core's `AtomicU64` `active_epoch` (aborting
//! immediately on reorg/fork with zero network I/O), stamps true pre-send `sent_at`, and dispatches
//! through [`TxTransport`] (default: pre-warmed HTTP JSON-RPC; swap in any custom relay/bundler).

use crate::protocol::{BoxFuture, Event, SignedTxEnvelope, TxDispatch};
use crate::rpc::RpcClient;
use crate::runtime::EventSender;
use anyhow::Result;
use carlo_core::execution::{TxRouteIntent, wait_until_send_at_blocking};
use carlo_core::signer::Eip1559Tx;
use carlo_core::wire::encode_fastlane_flash_bid;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, SyncSender};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

/// Pluggable raw transaction transport (default: [`RpcTxTransport`]).
///
/// Implement this single-method trait to route signed transactions through a custom Monad private
/// relay, multi-RPC spray client, or raw TCP/IPC socket without reimplementing `SenderPool`,
/// parallel signing, or precision `send_at` release.
pub trait TxTransport: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, Result<()>>;
}

/// Default HTTP JSON-RPC transport backed by pre-warmed [`RpcClient`].
pub struct RpcTxTransport {
    rpc: RpcClient,
}

impl RpcTxTransport {
    pub fn new(rpc: RpcClient) -> Self {
        Self { rpc }
    }
}

impl TxTransport for RpcTxTransport {
    fn name(&self) -> &'static str {
        "rpc-tx-transport"
    }

    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let _ = self.rpc.send_raw_transaction(&env.raw_tx).await?;
            Ok(())
        })
    }
}

/// Dedicated multi-threaded signing + precision-release + broadcast worker pool.
pub struct TxBroadcaster {
    workers: Vec<SyncSender<TxDispatch>>,
    handles: Vec<JoinHandle<()>>,
    cursor: usize,
    active_epoch: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    event_tx: EventSender,
}

impl TxBroadcaster {
    pub fn spawn(
        worker_count: usize,
        spin_window: Duration,
        active_epoch: Arc<AtomicU64>,
        transport: Arc<dyn TxTransport>,
        event_tx: EventSender,
        rt_handle: tokio::runtime::Handle,
    ) -> Self {
        let count = worker_count.clamp(1, 32);
        let mut workers = Vec::with_capacity(count);
        let mut handles = Vec::with_capacity(count);
        let shutdown = Arc::new(AtomicBool::new(false));

        for idx in 0..count {
            let (tx, rx) = mpsc::sync_channel::<TxDispatch>(128);
            let epoch = Arc::clone(&active_epoch);
            let shutdown_c = Arc::clone(&shutdown);
            let transport_c = Arc::clone(&transport);
            let events_c = event_tx.clone();
            let handle_c = rt_handle.clone();

            let jh = std::thread::Builder::new()
                .name(format!("carlo-tx-worker-{idx}"))
                .spawn(move || {
                    while let Ok(job) = rx.recv() {
                        run_single_dispatch(
                            job,
                            &epoch,
                            &shutdown_c,
                            spin_window,
                            transport_c.as_ref(),
                            &events_c,
                            &handle_c,
                        );
                    }
                })
                .expect("failed spawning carlo tx broadcast worker thread");

            workers.push(tx);
            handles.push(jh);
        }

        Self {
            workers,
            handles,
            cursor: 0,
            active_epoch,
            shutdown,
            event_tx,
        }
    }

    /// Publishes a new monotonic epoch so any spin-waiting workers abort stale jobs immediately.
    #[inline]
    pub fn bump_epoch(&self, epoch: u64) {
        self.active_epoch.store(epoch, Ordering::Release);
    }

    /// Dispatches a single transaction to the next available worker thread (round-robin, lock-free).
    /// If every worker queue is saturated (or shutting down), emits an immediate
    /// [`Event::TxBroadcastFailed`] so Core never leaks a reserved EOA or publication entry!
    pub fn submit(&mut self, mut job: TxDispatch) {
        let n = self.workers.len();
        let start = self.cursor % n;
        self.cursor = self.cursor.wrapping_add(1);
        for offset in 0..n {
            let idx = (start + offset) % n;
            match self.workers[idx].try_send(job) {
                Ok(()) => return,
                Err(mpsc::TrySendError::Full(j)) => job = j,
                Err(mpsc::TrySendError::Disconnected(j)) => {
                    job = j;
                    break;
                }
            }
        }
        warn!(
            dispatch_id = job.dispatch_id,
            "tx broadcaster worker queues saturated; reporting failure to Core"
        );
        let _ = self.event_tx.try_send(Event::TxBroadcastFailed {
            dispatch_id: job.dispatch_id,
            sender: job.assignment.address,
            nonce: job.assignment.nonce,
            aborted_by_epoch: false,
            error: "tx broadcaster worker queue saturated".to_owned(),
            fee_cap: job.assignment.effective_fee_cap,
            tip_cap: job.assignment.effective_tip_cap,
            tx_hash: None,
            sent_at: None,
        });
    }

    /// Fans out a multi-leg batch concurrently across distinct worker threads.
    pub fn submit_batch(&mut self, batch: Vec<TxDispatch>) {
        for job in batch {
            self.submit(job);
        }
    }

    /// Aborts all queued / `send_at`-held transactions immediately (bumping epoch to `u64::MAX`
    /// and setting the shutdown flag so zero delayed sends can fire during a safety stop), closes
    /// worker channels, and joins all worker threads cleanly without deadlocking.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.active_epoch.store(u64::MAX, Ordering::Release);
        self.workers.clear();
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

#[inline]
fn deliver_worker_event(event_tx: &EventSender, shutdown: &AtomicBool, ev: Event) {
    if shutdown.load(Ordering::Acquire) {
        let _ = event_tx.try_send(ev);
    } else {
        let _ = event_tx.send(ev);
    }
}

fn run_single_dispatch(
    job: TxDispatch,
    active_epoch: &AtomicU64,
    shutdown: &AtomicBool,
    spin_window: Duration,
    transport: &dyn TxTransport,
    event_tx: &EventSender,
    rt_handle: &tokio::runtime::Handle,
) {
    let sender = job.assignment.address;
    let nonce = job.assignment.nonce;
    let eff_fee = job.assignment.effective_fee_cap;
    let eff_tip = job.assignment.effective_tip_cap;

    // 1. Pre-sign shutdown & epoch check.
    if shutdown.load(Ordering::Acquire) || active_epoch.load(Ordering::Acquire) != job.epoch {
        deliver_worker_event(
            event_tx,
            shutdown,
            Event::TxBroadcastFailed {
                dispatch_id: job.dispatch_id,
                sender,
                nonce,
                aborted_by_epoch: true,
                error: "aborted before signing: chain epoch advanced or shutting down".to_owned(),
                fee_cap: eff_fee,
                tip_cap: eff_tip,
                tx_hash: None,
                sent_at: None,
            },
        );
        return;
    }

    // 2. Wrap into FastLane `flashExecutionBid` if requested.
    let (to, data, value, is_fastlane) = match job.route {
        TxRouteIntent::DirectPga => (job.to, job.calldata, job.value_wei, false),
        TxRouteIntent::FastLaneBid {
            fastlane_auction,
            bid_wei,
            target_block,
            bid_funded_by_contract,
        } => {
            let wrapped =
                encode_fastlane_flash_bid(bid_wei, target_block, job.to, &job.calldata);
            let msg_val = if bid_funded_by_contract { 0 } else { bid_wei };
            (fastlane_auction, wrapped, msg_val, true)
        }
    };

    // 3. Sign EIP-1559 transaction on this OS worker thread (parallel across batch legs!).
    let signed = match job.assignment.signer.sign_eip1559(&Eip1559Tx {
        chain_id: job.chain_id,
        nonce,
        max_priority_fee_per_gas: eff_tip,
        max_fee_per_gas: eff_fee,
        gas_limit: job.gas_limit,
        to,
        value,
        data,
        access_list: job.access_list,
    }) {
        Ok(s) => s,
        Err(err) => {
            deliver_worker_event(
                event_tx,
                shutdown,
                Event::TxBroadcastFailed {
                    dispatch_id: job.dispatch_id,
                    sender,
                    nonce,
                    aborted_by_epoch: false,
                    error: format!("signing failed: {err}"),
                    fee_cap: eff_fee,
                    tip_cap: eff_tip,
                    tx_hash: None,
                    sent_at: None,
                },
            );
            return;
        }
    };

    // 4. Optional precision `send_at` wait/spin guarded by `active_epoch` & `shutdown`.
    if let Some(deadline) = job.send_at {
        if !wait_until_send_at_blocking(deadline, active_epoch, job.epoch, spin_window)
            || shutdown.load(Ordering::Acquire)
        {
            deliver_worker_event(
                event_tx,
                shutdown,
                Event::TxBroadcastFailed {
                    dispatch_id: job.dispatch_id,
                    sender,
                    nonce,
                    aborted_by_epoch: true,
                    error: "aborted during send_at wait: chain epoch advanced or shutting down"
                        .to_owned(),
                    fee_cap: eff_fee,
                    tip_cap: eff_tip,
                    tx_hash: Some(signed.tx_hash),
                    sent_at: None,
                },
            );
            return;
        }
    } else if shutdown.load(Ordering::Acquire) || active_epoch.load(Ordering::Acquire) != job.epoch
    {
        deliver_worker_event(
            event_tx,
            shutdown,
            Event::TxBroadcastFailed {
                dispatch_id: job.dispatch_id,
                sender,
                nonce,
                aborted_by_epoch: true,
                error: "aborted before broadcast: chain epoch advanced or shutting down".to_owned(),
                fee_cap: eff_fee,
                tip_cap: eff_tip,
                tx_hash: Some(signed.tx_hash),
                sent_at: None,
            },
        );
        return;
    }

    // 5. Capture true pre-send timestamp right at the transport boundary and fire!
    let envelope = SignedTxEnvelope {
        dispatch_id: job.dispatch_id,
        kind: job.kind,
        label: job.label,
        sender,
        nonce,
        tx_hash: signed.tx_hash,
        raw_tx: signed.raw_tx,
        target_block: job.target_block,
        effective_fee_cap: eff_fee,
        effective_tip_cap: eff_tip,
        is_fastlane,
    };
    let sent_at = Instant::now();
    match rt_handle.block_on(transport.send_raw_tx(&envelope)) {
        Ok(()) => {
            debug!(
                dispatch_id = job.dispatch_id,
                sender = %carlo_core::wire::format_address(&sender),
                nonce,
                "broadcast tx succeeded"
            );
            deliver_worker_event(
                event_tx,
                shutdown,
                Event::TxBroadcast {
                    dispatch_id: job.dispatch_id,
                    sender,
                    nonce,
                    tx_hash: signed.tx_hash,
                    sent_at,
                    effective_fee_cap: eff_fee,
                    effective_tip_cap: eff_tip,
                },
            );
        }
        Err(err) => {
            deliver_worker_event(
                event_tx,
                shutdown,
                Event::TxBroadcastFailed {
                    dispatch_id: job.dispatch_id,
                    sender,
                    nonce,
                    aborted_by_epoch: false,
                    error: err.to_string(),
                    fee_cap: eff_fee,
                    tip_cap: eff_tip,
                    tx_hash: Some(signed.tx_hash),
                    sent_at: Some(sent_at),
                },
            );
        }
    }
}
