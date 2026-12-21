//! Parallel OS-thread [`TxBroadcaster`] pool with work-stealing lock-free dispatch, thread-local
//! RLP signing scratch buffers, non-blocking async or synchronous [`TxTransport`], per-dispatch
//! cancellation & mutual-exclusion claim tokens, and an optional post-send [`TxJournalSink`].

use crate::protocol::{BoxFuture, Event, SignedTxEnvelope, TxDispatch};
use crate::rpc::RpcClient;
use crate::runtime::{EventSender, pin_current_thread};
use anyhow::Result;
use carlo_core::execution::{TxRouteIntent, wait_until_send_at_cancellable};
use carlo_core::signer::Eip1559Tx;
use carlo_core::wire::encode_fastlane_flash_bid_with_flags;
use crossbeam_channel::{Receiver, Sender, TrySendError};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::{debug, warn};

/// Pluggable raw transaction transport (default: [`RpcTxTransport`]).
///
/// Implement [`Self::send_raw_tx`] for async HTTP/WebSocket relays (dispatched off the OS signer
/// thread onto Tokio so workers never stall on network responses), or additionally override
/// [`Self::send_raw_tx_sync`] for raw TCP/IPC socket transports that execute synchronously without
/// a Tokio hop.
pub trait TxTransport: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, Result<()>>;

    /// Optional synchronous fast path executed directly on the broadcaster OS thread. Return
    /// `None` (default) to dispatch [`Self::send_raw_tx`] asynchronously onto Tokio.
    fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> Option<Result<()>> {
        None
    }
}

/// Optional asynchronous/non-blocking transaction lifecycle observer (e.g., crash-recovery journal
/// writer or structured send-timing telemetry).
///
/// [`Self::on_tx_dispatched`] is invoked right at transport entry (after final epoch/cancel/claim
/// authorization and before awaiting the network response, so crash-recovery sinks observe
/// in-flight sends immediately without waiting for HTTP RTT). Keep implementations non-blocking.
pub trait TxJournalSink: Send + Sync + 'static {
    /// Invoked right as `sent_at` is stamped and the raw transport call is entered.
    fn on_tx_dispatched(&self, _env: &SignedTxEnvelope, _sent_at: Instant) {}

    /// Invoked once the raw transport call completes (with `error = None` on success).
    fn on_tx_result(
        &self,
        _env: &SignedTxEnvelope,
        _sent_at: Instant,
        _returned_at: Instant,
        _error: Option<&str>,
    ) {
    }
}

/// Zero-overhead default no-op journal sink.
pub struct NoopJournalSink;

impl TxJournalSink for NoopJournalSink {}

/// Default HTTP JSON-RPC transport backed by a dedicated, gate-free [`RpcClient`].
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

/// Dedicated multi-threaded signing, precision-release, and broadcast worker pool backed by a
/// shared lock-free work-stealing queue (no blind round-robin head-of-line blocking, and future
/// `send_at` sleeps are offloaded after signing so OS signer workers are never starved!).
pub struct TxBroadcaster {
    queue_tx: Option<Sender<TxDispatch>>,
    handles: Vec<JoinHandle<()>>,
    active_epoch: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    shutdown_notify: Arc<Notify>,
    in_flight_async: Arc<AtomicUsize>,
    event_tx: EventSender,
}

const SYNC_HINT_UNKNOWN: u8 = 0;
const SYNC_HINT_SYNC: u8 = 1;
const SYNC_HINT_ASYNC: u8 = 2;

impl TxBroadcaster {
    pub fn spawn(
        worker_count: usize,
        spin_window: Duration,
        active_epoch: Arc<AtomicU64>,
        transport: Arc<dyn TxTransport>,
        event_tx: EventSender,
        rt_handle: tokio::runtime::Handle,
    ) -> Self {
        Self::spawn_with_options(
            worker_count,
            &[],
            spin_window,
            active_epoch,
            transport,
            Arc::new(NoopJournalSink),
            event_tx,
            rt_handle,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn spawn_with_options(
        worker_count: usize,
        pin_cpus: &[usize],
        spin_window: Duration,
        active_epoch: Arc<AtomicU64>,
        transport: Arc<dyn TxTransport>,
        journal: Arc<dyn TxJournalSink>,
        event_tx: EventSender,
        rt_handle: tokio::runtime::Handle,
    ) -> Self {
        let count = worker_count.clamp(1, 32);
        let queue_cap = count.saturating_mul(128).max(128);
        let (queue_tx, queue_rx): (Sender<TxDispatch>, Receiver<TxDispatch>) =
            crossbeam_channel::bounded(queue_cap);
        let mut handles = Vec::with_capacity(count);
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_notify = Arc::new(Notify::new());
        let in_flight_async = Arc::new(AtomicUsize::new(0));
        let sync_hint = Arc::new(AtomicU8::new(SYNC_HINT_UNKNOWN));

        for idx in 0..count {
            let rx = queue_rx.clone();
            let epoch = Arc::clone(&active_epoch);
            let shutdown_c = Arc::clone(&shutdown);
            let shutdown_notify_c = Arc::clone(&shutdown_notify);
            let in_flight_c = Arc::clone(&in_flight_async);
            let sync_hint_c = Arc::clone(&sync_hint);
            let transport_c = Arc::clone(&transport);
            let journal_c = Arc::clone(&journal);
            let events_c = event_tx.clone();
            let handle_c = rt_handle.clone();
            let pin_cpu = pin_cpus.get(idx).copied();

            let jh = std::thread::Builder::new()
                .name(format!("carlo-tx-worker-{idx}"))
                .spawn(move || {
                    if let Some(cpu) = pin_cpu
                        && let Err(err) = pin_current_thread(cpu)
                    {
                        warn!(worker = idx, cpu, error = %err, "failed pinning tx worker CPU");
                    }
                    let mut rlp_scratch = Vec::with_capacity(1024);
                    while let Ok(job) = rx.recv() {
                        run_single_dispatch(
                            job,
                            &mut rlp_scratch,
                            &epoch,
                            &shutdown_c,
                            &shutdown_notify_c,
                            &in_flight_c,
                            &sync_hint_c,
                            spin_window,
                            &transport_c,
                            &journal_c,
                            &events_c,
                            &handle_c,
                        );
                    }
                })
                .expect("failed spawning carlo tx broadcast worker thread");

            handles.push(jh);
        }

        Self {
            queue_tx: Some(queue_tx),
            handles,
            active_epoch,
            shutdown,
            shutdown_notify,
            in_flight_async,
            event_tx,
        }
    }

    /// Publishes a new monotonic epoch so any spin-waiting or queued tasks abort stale jobs immediately.
    #[inline]
    pub fn bump_epoch(&self, epoch: u64) {
        self.active_epoch.store(epoch, Ordering::Release);
    }

    /// Dispatches a single transaction onto the shared lock-free work-stealing worker queue.
    /// If the queue is saturated (or shutting down), emits an immediate wait-free
    /// [`Event::TxBroadcastFailed`] on Core's dedicated internal outcome lane so Core never leaks
    /// a reserved EOA or loses a rejection even when external ingress lanes are full.
    pub fn submit(&mut self, job: TxDispatch) {
        let rejected = match self.queue_tx.as_ref() {
            Some(tx) => match tx.try_send(job) {
                Ok(()) => return,
                Err(TrySendError::Full(j)) | Err(TrySendError::Disconnected(j)) => j,
            },
            None => job,
        };
        warn!(
            dispatch_id = rejected.dispatch_id,
            "tx broadcaster queue saturated; reporting failure to Core"
        );
        self.event_tx.send_outcome(Event::TxBroadcastFailed {
            dispatch_id: rejected.dispatch_id,
            client_tag: rejected.client_tag,
            sender: rejected.assignment.address,
            nonce: rejected.assignment.nonce,
            aborted_by_epoch: false,
            error: "tx broadcaster worker queue saturated".to_owned(),
            fee_cap: rejected.assignment.effective_fee_cap,
            tip_cap: rejected.assignment.effective_tip_cap,
            tx_hash: None,
            sent_at: None,
            returned_at: None,
        });
    }

    /// Fans out a multi-leg batch concurrently across worker threads.
    pub fn submit_batch(&mut self, batch: Vec<TxDispatch>) {
        for job in batch {
            self.submit(job);
        }
    }

    /// Aborts all queued / `send_at`-held transactions immediately (bumping epoch to `u64::MAX`,
    /// setting the shutdown flag, and waking sleeping `send_at` tasks), closes the queue, joins all
    /// worker OS threads (never blocking on full external ingress queues), and drains any
    /// already-started async sends cleanly.
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.active_epoch.store(u64::MAX, Ordering::Release);
        self.shutdown_notify.notify_waiters();
        self.queue_tx.take();
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
        // Wait briefly for any already-spawned transport futures to finish emitting their outcomes.
        let wait_deadline = Instant::now() + Duration::from_secs(2);
        while self.in_flight_async.load(Ordering::Acquire) > 0 && Instant::now() < wait_deadline {
            self.shutdown_notify.notify_waiters();
            std::thread::sleep(Duration::from_millis(1));
        }
    }
}

#[inline]
fn is_aborted_flags(
    job_epoch: u64,
    active_epoch: &AtomicU64,
    cancel: Option<&AtomicBool>,
    shutdown: &AtomicBool,
) -> bool {
    shutdown.load(Ordering::Acquire)
        || active_epoch.load(Ordering::Acquire) != job_epoch
        || cancel.is_some_and(|c| c.load(Ordering::Acquire))
}

#[inline]
#[allow(clippy::too_many_arguments)]
fn emit_abort(
    event_tx: &EventSender,
    dispatch_id: u64,
    client_tag: u64,
    sender: [u8; 20],
    nonce: u64,
    fee_cap: u128,
    tip_cap: u128,
    tx_hash: Option<[u8; 32]>,
    msg: &'static str,
) {
    event_tx.send_outcome(Event::TxBroadcastFailed {
        dispatch_id,
        client_tag,
        sender,
        nonce,
        aborted_by_epoch: true,
        error: msg.to_owned(),
        fee_cap,
        tip_cap,
        tx_hash,
        sent_at: None,
        returned_at: None,
    });
}

#[allow(clippy::too_many_arguments)]
fn run_single_dispatch(
    job: TxDispatch,
    rlp_scratch: &mut Vec<u8>,
    active_epoch: &Arc<AtomicU64>,
    shutdown: &Arc<AtomicBool>,
    shutdown_notify: &Arc<Notify>,
    in_flight_async: &Arc<AtomicUsize>,
    sync_hint: &Arc<AtomicU8>,
    spin_window: Duration,
    transport: &Arc<dyn TxTransport>,
    journal: &Arc<dyn TxJournalSink>,
    event_tx: &EventSender,
    rt_handle: &tokio::runtime::Handle,
) {
    let sender = job.assignment.address;
    let nonce = job.assignment.nonce;
    let eff_fee = job.assignment.effective_fee_cap;
    let eff_tip = job.assignment.effective_tip_cap;
    let client_tag = job.client_tag;
    let job_epoch = job.epoch;

    // 1. Pre-sign shutdown, epoch, and per-dispatch cancel check.
    if is_aborted_flags(job_epoch, active_epoch, job.cancel.as_deref(), shutdown) {
        emit_abort(
            event_tx,
            job.dispatch_id,
            client_tag,
            sender,
            nonce,
            eff_fee,
            eff_tip,
            None,
            "aborted before signing: epoch advanced, cancelled, or shutting down",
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
            execute_on_loss,
            pay_bid_on_fail,
        } => {
            let wrapped = encode_fastlane_flash_bid_with_flags(
                bid_wei,
                target_block,
                job.to,
                &job.calldata,
                execute_on_loss,
                pay_bid_on_fail,
            );
            let msg_val = if bid_funded_by_contract { 0 } else { bid_wei };
            (fastlane_auction, wrapped, msg_val, true)
        }
    };

    // 3. Sign EIP-1559 transaction on this OS worker thread reusing thread-local RLP scratch!
    let signed = match job.assignment.signer.sign_eip1559_into(
        &Eip1559Tx {
            chain_id: job.chain_id,
            nonce,
            max_priority_fee_per_gas: eff_tip,
            max_fee_per_gas: eff_fee,
            gas_limit: job.gas_limit,
            to,
            value,
            data,
            access_list: job.access_list,
        },
        rlp_scratch,
    ) {
        Ok(s) => s,
        Err(err) => {
            event_tx.send_outcome(Event::TxBroadcastFailed {
                dispatch_id: job.dispatch_id,
                client_tag,
                sender,
                nonce,
                aborted_by_epoch: false,
                error: format!("signing failed: {err}"),
                fee_cap: eff_fee,
                tip_cap: eff_tip,
                tx_hash: None,
                sent_at: None,
                returned_at: None,
            });
            return;
        }
    };

    let envelope = SignedTxEnvelope {
        dispatch_id: job.dispatch_id,
        client_tag,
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

    let cancel = job.cancel;
    let exclusive_claim = job.exclusive_claim;

    // 4. If `send_at` lies beyond `spin_window`, offload waiting onto Tokio immediately so this OS
    //    signer worker is FREE to sign urgent immediate transactions without ever being starved!
    let is_future_wait = job
        .send_at
        .is_some_and(|dl| dl.saturating_duration_since(Instant::now()) > spin_window);
    if is_future_wait {
        let deadline = job.send_at.unwrap();
        let epoch_c = Arc::clone(active_epoch);
        let shutdown_c = Arc::clone(shutdown);
        let notify_c = Arc::clone(shutdown_notify);
        let in_flight_c = Arc::clone(in_flight_async);
        let sync_hint_c = Arc::clone(sync_hint);
        let transport_c = Arc::clone(transport);
        let journal_c = Arc::clone(journal);
        let event_tx_c = event_tx.clone();
        in_flight_c.fetch_add(1, Ordering::AcqRel);
        rt_handle.spawn(async move {
            // Coarse cancellable sleep until within `spin_window` of deadline.
            loop {
                if is_aborted_flags(job_epoch, &epoch_c, cancel.as_deref(), &shutdown_c) {
                    emit_abort(
                        &event_tx_c,
                        envelope.dispatch_id,
                        envelope.client_tag,
                        envelope.sender,
                        envelope.nonce,
                        envelope.effective_fee_cap,
                        envelope.effective_tip_cap,
                        Some(envelope.tx_hash),
                        "aborted during send_at wait: epoch advanced, cancelled, or shutting down",
                    );
                    in_flight_c.fetch_sub(1, Ordering::AcqRel);
                    return;
                }
                let rem = deadline.saturating_duration_since(Instant::now());
                if rem <= spin_window {
                    break;
                }
                let slice = rem.saturating_sub(spin_window).min(Duration::from_millis(2));
                tokio::select! {
                    biased;
                    _ = notify_c.notified() => {}
                    _ = tokio::time::sleep(slice) => {}
                }
            }
            // Tight spin for the final `<= spin_window` followed immediately (zero `.await`!) by
            // final authorization, exclusive claim, true entry timestamp, and transport entry.
            if !wait_until_send_at_cancellable(
                deadline,
                &epoch_c,
                job_epoch,
                cancel.as_deref(),
                Some(&shutdown_c),
                spin_window,
            ) {
                emit_abort(
                    &event_tx_c,
                    envelope.dispatch_id,
                    envelope.client_tag,
                    envelope.sender,
                    envelope.nonce,
                    envelope.effective_fee_cap,
                    envelope.effective_tip_cap,
                    Some(envelope.tx_hash),
                    "aborted during send_at spin: epoch advanced, cancelled, or shutting down",
                );
                in_flight_c.fetch_sub(1, Ordering::AcqRel);
                return;
            }
            execute_guarded_transport_async(
                envelope,
                job_epoch,
                &epoch_c,
                cancel.as_deref(),
                exclusive_claim.as_deref(),
                &shutdown_c,
                &sync_hint_c,
                &transport_c,
                &journal_c,
                &event_tx_c,
            )
            .await;
            in_flight_c.fetch_sub(1, Ordering::AcqRel);
        });
        return;
    }

    // 5. Immediate or short-spin (`<= spin_window`) release on this OS worker thread.
    if let Some(deadline) = job.send_at {
        if !wait_until_send_at_cancellable(
            deadline,
            active_epoch,
            job_epoch,
            cancel.as_deref(),
            Some(shutdown),
            spin_window,
        ) {
            emit_abort(
                event_tx,
                envelope.dispatch_id,
                envelope.client_tag,
                envelope.sender,
                envelope.nonce,
                envelope.effective_fee_cap,
                envelope.effective_tip_cap,
                Some(envelope.tx_hash),
                "aborted during send_at spin: epoch advanced, cancelled, or shutting down",
            );
            return;
        }
    } else if is_aborted_flags(job_epoch, active_epoch, cancel.as_deref(), shutdown) {
        emit_abort(
            event_tx,
            envelope.dispatch_id,
            envelope.client_tag,
            envelope.sender,
            envelope.nonce,
            envelope.effective_fee_cap,
            envelope.effective_tip_cap,
            Some(envelope.tx_hash),
            "aborted before broadcast: epoch advanced, cancelled, or shutting down",
        );
        return;
    }

    // 6. Fast path for synchronous transports (zero Tokio hop):
    //    - Non-exclusive: probe sync directly unless already known async.
    //    - Exclusive pair: run inline only once transport is known sync (otherwise check & claim
    //      atomically right at Tokio transport entry so an aborted claim is never burned!).
    let hint = sync_hint.load(Ordering::Relaxed);
    let try_inline_sync = if exclusive_claim.is_some() {
        hint == SYNC_HINT_SYNC
    } else {
        hint != SYNC_HINT_ASYNC
    };
    if try_inline_sync {
        if let Some(claim) = exclusive_claim.as_deref()
            && claim
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            emit_abort(
                event_tx,
                envelope.dispatch_id,
                envelope.client_tag,
                envelope.sender,
                envelope.nonce,
                envelope.effective_fee_cap,
                envelope.effective_tip_cap,
                Some(envelope.tx_hash),
                "aborted before broadcast: exclusive sibling already claimed send",
            );
            return;
        }
        let sent_at = Instant::now();
        if hint == SYNC_HINT_SYNC {
            journal.on_tx_dispatched(&envelope, sent_at);
        }
        if let Some(sync_res) = transport.send_raw_tx_sync(&envelope) {
            let returned_at = Instant::now();
            if hint != SYNC_HINT_SYNC {
                sync_hint.store(SYNC_HINT_SYNC, Ordering::Relaxed);
                journal.on_tx_dispatched(&envelope, sent_at);
            }
            emit_broadcast_outcome(
                sync_res,
                &envelope,
                sent_at,
                returned_at,
                journal.as_ref(),
                event_tx,
            );
            return;
        }
        // Transport is async; remember hint and release any tentative exclusive claim so the
        // spawned task re-checks and claims atomically right at transport entry!
        sync_hint.store(SYNC_HINT_ASYNC, Ordering::Relaxed);
        if let Some(claim) = exclusive_claim.as_deref() {
            claim.store(false, Ordering::Release);
        }
    }

    // 7. Non-blocking async transport path: spawn onto Tokio so this OS signer worker is
    //    IMMEDIATELY free. All final invalidation guards (epoch, cancel, shutdown), exclusive
    //    claim, `sent_at` timestamp, and `journal.on_tx_dispatched` execute INSIDE the spawned
    //    task with ZERO `.await` between authorization and transport entry!
    let epoch_c = Arc::clone(active_epoch);
    let shutdown_c = Arc::clone(shutdown);
    let in_flight_c = Arc::clone(in_flight_async);
    let sync_hint_c = Arc::clone(sync_hint);
    let transport_c = Arc::clone(transport);
    let journal_c = Arc::clone(journal);
    let event_tx_c = event_tx.clone();
    in_flight_c.fetch_add(1, Ordering::AcqRel);
    rt_handle.spawn(async move {
        execute_guarded_transport_async(
            envelope,
            job_epoch,
            &epoch_c,
            cancel.as_deref(),
            exclusive_claim.as_deref(),
            &shutdown_c,
            &sync_hint_c,
            &transport_c,
            &journal_c,
            &event_tx_c,
        )
        .await;
        in_flight_c.fetch_sub(1, Ordering::AcqRel);
    });
}

/// Final authorization + claim + timestamp + dispatch boundary executed with ZERO `.await`
/// between the final epoch/cancel/shutdown guard and transport entry!
#[allow(clippy::too_many_arguments)]
async fn execute_guarded_transport_async(
    envelope: SignedTxEnvelope,
    job_epoch: u64,
    active_epoch: &AtomicU64,
    cancel: Option<&AtomicBool>,
    exclusive_claim: Option<&AtomicBool>,
    shutdown: &AtomicBool,
    sync_hint: &AtomicU8,
    transport: &Arc<dyn TxTransport>,
    journal: &Arc<dyn TxJournalSink>,
    event_tx: &EventSender,
) {
    if is_aborted_flags(job_epoch, active_epoch, cancel, shutdown) {
        emit_abort(
            event_tx,
            envelope.dispatch_id,
            envelope.client_tag,
            envelope.sender,
            envelope.nonce,
            envelope.effective_fee_cap,
            envelope.effective_tip_cap,
            Some(envelope.tx_hash),
            "aborted at transport boundary: epoch advanced, cancelled, or shutting down",
        );
        return;
    }
    if let Some(claim) = exclusive_claim
        && claim
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
    {
        emit_abort(
            event_tx,
            envelope.dispatch_id,
            envelope.client_tag,
            envelope.sender,
            envelope.nonce,
            envelope.effective_fee_cap,
            envelope.effective_tip_cap,
            Some(envelope.tx_hash),
            "aborted at transport boundary: exclusive sibling already claimed send",
        );
        return;
    }
    let sent_at = Instant::now();
    journal.on_tx_dispatched(&envelope, sent_at);
    let res = if let Some(sync_res) = transport.send_raw_tx_sync(&envelope) {
        sync_hint.store(SYNC_HINT_SYNC, Ordering::Relaxed);
        sync_res
    } else {
        sync_hint.store(SYNC_HINT_ASYNC, Ordering::Relaxed);
        transport.send_raw_tx(&envelope).await
    };
    let returned_at = Instant::now();
    emit_broadcast_outcome(
        res,
        &envelope,
        sent_at,
        returned_at,
        journal.as_ref(),
        event_tx,
    );
}

fn emit_broadcast_outcome(
    res: Result<()>,
    env: &SignedTxEnvelope,
    sent_at: Instant,
    returned_at: Instant,
    journal: &dyn TxJournalSink,
    event_tx: &EventSender,
) {
    match res {
        Ok(()) => {
            journal.on_tx_result(env, sent_at, returned_at, None);
            debug!(
                dispatch_id = env.dispatch_id,
                sender = %carlo_core::wire::format_address(&env.sender),
                nonce = env.nonce,
                "broadcast tx succeeded"
            );
            event_tx.send_outcome(Event::TxBroadcast {
                dispatch_id: env.dispatch_id,
                client_tag: env.client_tag,
                sender: env.sender,
                nonce: env.nonce,
                tx_hash: env.tx_hash,
                sent_at,
                returned_at,
                effective_fee_cap: env.effective_fee_cap,
                effective_tip_cap: env.effective_tip_cap,
            });
        }
        Err(err) => {
            let err_str = err.to_string();
            journal.on_tx_result(env, sent_at, returned_at, Some(&err_str));
            event_tx.send_outcome(Event::TxBroadcastFailed {
                dispatch_id: env.dispatch_id,
                client_tag: env.client_tag,
                sender: env.sender,
                nonce: env.nonce,
                aborted_by_epoch: false,
                error: err_str,
                fee_cap: env.effective_fee_cap,
                tip_cap: env.effective_tip_cap,
                tx_hash: Some(env.tx_hash),
                sent_at: Some(sent_at),
                returned_at: Some(returned_at),
            });
        }
    }
}
