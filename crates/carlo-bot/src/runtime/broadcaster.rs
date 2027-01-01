//! Parallel OS-thread [`TxBroadcaster`] pool with work-stealing lock-free dispatch, thread-local
//! RLP signing scratch buffers, non-blocking async or synchronous [`TxTransport`], per-dispatch
//! cancellation & mutual-exclusion claim tokens, and an optional post-send [`TxJournalSink`].

use crate::protocol::{BoxFuture, Event, SignedTxEnvelope, TxDispatch, TxFailureKind, TxSubmitOutcome};
use crate::rpc::RpcClient;
use crate::runtime::{EventSender, pin_current_thread};
use carlo_core::execution::{TxRouteIntent, wait_until_send_at_cancellable};
use carlo_core::signer::Eip1559Tx;
use carlo_core::wire::encode_fastlane_flash_bid_with_flags;
use crossbeam_channel::{Receiver, Sender, TrySendError};
use std::any::Any;
use std::borrow::Cow;
use std::cmp::Ordering as CmpOrdering;
use std::collections::BinaryHeap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

struct AtomicSlotGuard(Arc<AtomicUsize>);

impl Drop for AtomicSlotGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

enum PermitInner {
    None,
    AtomicDec { _guard: AtomicSlotGuard },
    Guard(Box<dyn Any + Send>),
}

/// Nonblocking RAII capacity reservation returned by [`TxTransport::try_reserve_submit`].
///
/// Unlimited transports return [`Self::none`] with zero heap allocation and zero drop overhead.
/// Bounded transports return [`Self::from_atomic_slot`] (zero heap allocation, decrementing a
/// shared in-flight counter on drop) or [`Self::from_guard`] (wrapping any `Send + 'static` guard
/// such as `tokio::sync::OwnedSemaphorePermit` or a connection-pool ticket), ensuring reserved
/// capacity is returned automatically on every abort, exclusive-claim loss, or completion.
pub struct TxSubmitPermit(PermitInner);

impl TxSubmitPermit {
    /// Zero-allocation no-op permit for transports without explicit submission limits.
    #[inline]
    pub const fn none() -> Self {
        Self(PermitInner::None)
    }

    /// Returns `true` if this is a zero-cost [`Self::none`] no-op permit.
    #[inline]
    pub const fn is_none(&self) -> bool {
        matches!(self.0, PermitInner::None)
    }

    /// Zero-allocation permit that decrements `counter` (`fetch_sub(1, Ordering::AcqRel)`) on drop.
    #[inline]
    pub fn from_atomic_slot(counter: Arc<AtomicUsize>) -> Self {
        Self(PermitInner::AtomicDec {
            _guard: AtomicSlotGuard(counter),
        })
    }

    /// Wraps any `Send + 'static` RAII guard whose `Drop` returns reserved transport capacity.
    #[inline]
    pub fn from_guard<G: Send + 'static>(guard: G) -> Self {
        Self(PermitInner::Guard(Box::new(guard)))
    }

    /// Unwraps a typed guard previously stored via [`Self::from_guard`], returning `None` (and
    /// preserving the permit's drop behavior) if the stored permit has a different type.
    #[inline]
    pub fn into_guard<G: Send + 'static>(mut self) -> Option<G> {
        match std::mem::replace(&mut self.0, PermitInner::None) {
            PermitInner::Guard(boxed) => match boxed.downcast::<G>() {
                Ok(g) => Some(*g),
                Err(orig) => {
                    self.0 = PermitInner::Guard(orig);
                    None
                }
            },
            other => {
                self.0 = other;
                None
            }
        }
    }
}

/// Result of entering a split-phase transport via [`TxTransport::begin_send_raw_tx`].
///
/// Separates immediate socket/relay writes (capturing optional `written_at`) from asynchronous
/// acknowledgment reads so neither OS signing workers nor scheduled release tasks block waiting on
/// network replies.
pub enum TxWriteStage {
    /// Submission completed inline (e.g. immediate write error or fire-and-forget write).
    Completed {
        written_at: Option<Instant>,
        outcome: TxSubmitOutcome,
    },
    /// Write initiated / flushed; broadcaster awaits `ack` asynchronously without stalling workers.
    PendingAck {
        written_at: Option<Instant>,
        ack: BoxFuture<'static, TxSubmitOutcome>,
    },
}

/// Opt-in per-stage timing breakdown delivered to [`TxJournalSink::on_tx_result_with_timings`]
/// when [`TxJournalSink::wants_timings`] returns `true`.
///
/// Stack-allocated `Copy` value (zero heap allocations). When `wants_timings()` is `false` (the
/// default), [`TxBroadcaster`] skips capturing pre-dispatch timestamps entirely.
#[derive(Clone, Copy, Debug)]
pub struct TxBroadcastTimings {
    /// When [`TxBroadcaster::submit`] accepted the dispatch into the worker queue.
    pub queued_at: Option<Instant>,
    /// When an OS signer worker picked up the dispatch to begin encoding and signing.
    pub sign_started_at: Option<Instant>,
    /// When EIP-1559 signing completed on the OS worker thread.
    pub signed_at: Option<Instant>,
    /// Scheduled release target when the dispatch specified `send_at: Some(...)`.
    pub scheduled_send_at: Option<Instant>,
    /// True transport entry timestamp (matches `sent_at` passed to `on_tx_dispatched`).
    pub dispatched_at: Instant,
    /// Optional socket/transport write completion timestamp reported by split-phase transports.
    pub written_at: Option<Instant>,
    /// When the transport call or asynchronous acknowledgment completed.
    pub returned_at: Instant,
}

impl TxBroadcastTimings {
    /// Queue entry to signing start (worker saturation).
    #[inline]
    pub fn queue_wait(&self) -> Option<Duration> {
        Some(self.sign_started_at?.saturating_duration_since(self.queued_at?))
    }

    /// Signing start to signing completion (signing overhead).
    #[inline]
    pub fn sign_duration(&self) -> Option<Duration> {
        Some(self.signed_at?.saturating_duration_since(self.sign_started_at?))
    }

    /// Scheduled release target to transport entry (scheduling accuracy).
    #[inline]
    pub fn release_to_dispatch(&self) -> Option<Duration> {
        Some(self.dispatched_at.saturating_duration_since(self.scheduled_send_at?))
    }

    /// Transport entry to socket write completion (connection, serialization, and write overhead).
    #[inline]
    pub fn dispatch_to_write(&self) -> Option<Duration> {
        Some(self.written_at?.saturating_duration_since(self.dispatched_at))
    }

    /// Socket write completion to acknowledgment (RPC response latency).
    #[inline]
    pub fn write_to_ack(&self) -> Option<Duration> {
        Some(self.returned_at.saturating_duration_since(self.written_at?))
    }

    /// End-to-end transport entry to acknowledgment duration.
    #[inline]
    pub fn dispatch_to_ack(&self) -> Duration {
        self.returned_at.saturating_duration_since(self.dispatched_at)
    }
}

/// Pluggable raw transaction transport (default: [`RpcTxTransport`]).
///
/// Implement [`Self::send_raw_tx`] for async HTTP/WebSocket relays (dispatched off the OS signer
/// thread onto Tokio so workers never stall on network responses), override
/// [`Self::supports_sync`] + [`Self::send_raw_tx_sync`] for fully synchronous socket transports,
/// or override [`Self::supports_split_send`] + [`Self::begin_send_raw_tx`] to perform immediate
/// writes while awaiting RPC acknowledgments asynchronously.
///
/// Bounded transports may additionally override [`Self::try_reserve_submit`] to admit capacity at
/// release time BEFORE final cancellation checks, `exclusive_claim`, `sent_at`, and
/// [`TxJournalSink::on_tx_dispatched`].
pub trait TxTransport: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, TxSubmitOutcome>;

    /// Optional nonblocking capacity admission checked right at release time, BEFORE final
    /// epoch/cancel checks, `exclusive_claim`, `sent_at`, and [`TxJournalSink::on_tx_dispatched`].
    ///
    /// Parked future `send_at` sends do not hold permits while waiting. Returning `Err` rejects
    /// this leg locally (`sent_at = None`) without consuming `exclusive_claim`, leaving any viable
    /// exclusive sibling eligible to send. Returning `Ok(permit)` ties capacity lifetime to this
    /// send attempt so every abort or completion releases it automatically.
    fn try_reserve_submit(
        &self,
        _env: &SignedTxEnvelope,
    ) -> std::result::Result<TxSubmitPermit, Cow<'static, str>> {
        Ok(TxSubmitPermit::none())
    }

    /// Pure mode selector checked BEFORE any dispatch side effects (`exclusive_claim`, `sent_at`,
    /// and [`TxJournalSink::on_tx_dispatched`]). Override to return `true` when implementing
    /// [`Self::send_raw_tx_sync`]. Default `false` dispatches [`Self::send_raw_tx`] onto Tokio.
    fn supports_sync(&self, _env: &SignedTxEnvelope) -> bool {
        false
    }

    /// Synchronous fast path executed directly on the broadcaster OS thread (or inline on a
    /// scheduled-send task) when [`Self::supports_sync`] returns `true`.
    fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> TxSubmitOutcome {
        TxSubmitOutcome::not_sent(
            "TxTransport::supports_sync returned true without overriding send_raw_tx_sync",
        )
    }

    /// Pure mode selector for split-phase transports that write bytes immediately and process
    /// acknowledgments asynchronously via [`Self::begin_send_raw_tx`]. Checked BEFORE dispatch
    /// side effects; takes precedence over [`Self::supports_sync`] when `true`.
    fn supports_split_send(&self, _env: &SignedTxEnvelope) -> bool {
        false
    }

    /// Split-phase submission path entered immediately after final authorization and exclusive
    /// claim (with zero Tokio hop on the immediate worker path, and zero `.await` between claim
    /// and transport entry on scheduled sends). Receives the [`TxSubmitPermit`] acquired from
    /// [`Self::try_reserve_submit`].
    fn begin_send_raw_tx(
        &self,
        _env: &SignedTxEnvelope,
        _permit: TxSubmitPermit,
    ) -> TxWriteStage {
        TxWriteStage::Completed {
            written_at: None,
            outcome: TxSubmitOutcome::not_sent(
                "TxTransport::supports_split_send returned true without overriding begin_send_raw_tx",
            ),
        }
    }
}

/// Optional asynchronous/non-blocking transaction lifecycle observer (e.g., crash-recovery journal
/// writer or structured send-timing telemetry).
///
/// [`Self::on_tx_dispatched`] is invoked right at transport entry (after final epoch/cancel/claim
/// authorization and before awaiting the network response, so crash-recovery sinks observe
/// in-flight sends immediately without waiting for HTTP RTT). Keep implementations non-blocking.
pub trait TxJournalSink: Send + Sync + 'static {
    /// Return `true` to opt into capturing per-stage queue/signing/scheduling/write timings and
    /// receiving [`Self::on_tx_result_with_timings`]. Default `false` incurs zero extra clock
    /// reads on the default path.
    fn wants_timings(&self) -> bool {
        false
    }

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

    /// Invoked instead of [`Self::on_tx_result`] when [`Self::wants_timings`] returns `true`.
    /// Defaults to forwarding to [`Self::on_tx_result`].
    fn on_tx_result_with_timings(
        &self,
        env: &SignedTxEnvelope,
        timings: &TxBroadcastTimings,
        error: Option<&str>,
    ) {
        self.on_tx_result(env, timings.dispatched_at, timings.returned_at, error);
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

    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, TxSubmitOutcome> {
        Box::pin(async move {
            self.rpc
                .send_raw_transaction_checked(&env.raw_tx, env.tx_hash)
                .await
        })
    }
}

struct QueuedDispatch {
    job: TxDispatch,
    queued_at: Option<Instant>,
}

#[derive(Clone, Copy, Default)]
struct PreDispatchTimings {
    queued_at: Option<Instant>,
    sign_started_at: Option<Instant>,
    signed_at: Option<Instant>,
    scheduled_send_at: Option<Instant>,
}

impl PreDispatchTimings {
    #[inline]
    fn finish(
        self,
        dispatched_at: Instant,
        written_at: Option<Instant>,
        returned_at: Instant,
    ) -> TxBroadcastTimings {
        TxBroadcastTimings {
            queued_at: self.queued_at,
            sign_started_at: self.sign_started_at,
            signed_at: self.signed_at,
            scheduled_send_at: self.scheduled_send_at,
            dispatched_at,
            written_at,
            returned_at,
        }
    }
}

struct ScheduledRelease {
    deadline: Instant,
    seq: u64,
    envelope: SignedTxEnvelope,
    pre_timings: PreDispatchTimings,
    job_epoch: u64,
    cancel: Option<Arc<AtomicBool>>,
    exclusive_claim: Option<Arc<AtomicBool>>,
}

impl PartialEq for ScheduledRelease {
    fn eq(&self, other: &Self) -> bool {
        self.deadline == other.deadline && self.seq == other.seq
    }
}

impl Eq for ScheduledRelease {}

impl PartialOrd for ScheduledRelease {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduledRelease {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        // Min-heap ordering: earliest deadline (then lowest sequence) pops first.
        other
            .deadline
            .cmp(&self.deadline)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

#[derive(Default)]
struct ReleaseQueueState {
    heap: BinaryHeap<ScheduledRelease>,
    next_seq: u64,
    closed: bool,
}

struct ReleaseQueue {
    state: Mutex<ReleaseQueueState>,
    cv: Condvar,
    pending_count: AtomicUsize,
}

impl ReleaseQueue {
    fn new() -> Self {
        Self {
            state: Mutex::new(ReleaseQueueState::default()),
            cv: Condvar::new(),
            pending_count: AtomicUsize::new(0),
        }
    }

    fn push(&self, mut item: ScheduledRelease) {
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        item.seq = st.next_seq;
        st.next_seq = st.next_seq.wrapping_add(1);
        st.heap.push(item);
        self.pending_count.store(st.heap.len(), Ordering::Release);
        self.cv.notify_one();
    }

    #[inline]
    fn wake_if_non_empty(&self) {
        if self.pending_count.load(Ordering::Acquire) > 0 {
            let _g = self.state.lock().unwrap_or_else(|p| p.into_inner());
            self.cv.notify_all();
        }
    }

    fn close(&self) {
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        st.closed = true;
        self.cv.notify_all();
    }
}

struct InFlightTracker {
    count: AtomicUsize,
    done_lock: Mutex<()>,
    done_cv: Condvar,
}

impl InFlightTracker {
    fn new() -> Self {
        Self {
            count: AtomicUsize::new(0),
            done_lock: Mutex::new(()),
            done_cv: Condvar::new(),
        }
    }

    #[inline]
    fn inc(&self) {
        self.count.fetch_add(1, Ordering::AcqRel);
    }

    #[inline]
    fn dec(&self) {
        if self.count.fetch_sub(1, Ordering::AcqRel) == 1 {
            let _g = self.done_lock.lock().unwrap_or_else(|p| p.into_inner());
            self.done_cv.notify_all();
        }
    }

    fn wait_zero(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        let mut guard = self.done_lock.lock().unwrap_or_else(|p| p.into_inner());
        while self.count.load(Ordering::Acquire) > 0 {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let (next_guard, wait_res) = self
                .done_cv
                .wait_timeout(guard, rem)
                .unwrap_or_else(|p| p.into_inner());
            guard = next_guard;
            if wait_res.timed_out() {
                break;
            }
        }
    }
}

struct InFlightGuard(Arc<InFlightTracker>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.dec();
    }
}

/// Dedicated multi-threaded signing, precision-release, and broadcast worker pool backed by a
/// shared lock-free work-stealing queue (no blind round-robin head-of-line blocking; future
/// `send_at` sleeps and tight release spins execute on a dedicated OS release thread so neither OS
/// signer workers nor Tokio async worker threads are ever starved!).
pub struct TxBroadcaster {
    queue_tx: Option<Sender<QueuedDispatch>>,
    handles: Vec<JoinHandle<()>>,
    release_handle: Option<JoinHandle<()>>,
    release_queue: Arc<ReleaseQueue>,
    active_epoch: Arc<AtomicU64>,
    shutdown: Arc<AtomicBool>,
    in_flight: Arc<InFlightTracker>,
    capture_timings: bool,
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
        let (queue_tx, queue_rx): (Sender<QueuedDispatch>, Receiver<QueuedDispatch>) =
            crossbeam_channel::bounded(queue_cap);
        let mut handles = Vec::with_capacity(count);
        let shutdown = Arc::new(AtomicBool::new(false));
        let release_queue = Arc::new(ReleaseQueue::new());
        let in_flight = Arc::new(InFlightTracker::new());
        let capture_timings = journal.wants_timings();

        // Dedicated OS precision-release thread owning future `send_at` waits and tight spins
        // so Tokio async worker threads never busy-spin or block on synchronous transports.
        let release_handle = {
            let rq = Arc::clone(&release_queue);
            let epoch = Arc::clone(&active_epoch);
            let shutdown_c = Arc::clone(&shutdown);
            let in_flight_c = Arc::clone(&in_flight);
            let transport_c = Arc::clone(&transport);
            let journal_c = Arc::clone(&journal);
            let events_c = event_tx.clone();
            let handle_c = rt_handle.clone();
            std::thread::Builder::new()
                .name("carlo-tx-release".to_owned())
                .spawn(move || {
                    run_release_scheduler(
                        &rq,
                        &epoch,
                        &shutdown_c,
                        spin_window,
                        capture_timings,
                        &in_flight_c,
                        &transport_c,
                        &journal_c,
                        &events_c,
                        &handle_c,
                    );
                })
                .expect("failed spawning carlo tx release thread")
        };

        for idx in 0..count {
            let rx = queue_rx.clone();
            let epoch = Arc::clone(&active_epoch);
            let shutdown_c = Arc::clone(&shutdown);
            let release_q_c = Arc::clone(&release_queue);
            let in_flight_c = Arc::clone(&in_flight);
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
                    while let Ok(queued) = rx.recv() {
                        run_single_dispatch(
                            queued.job,
                            queued.queued_at,
                            capture_timings,
                            &mut rlp_scratch,
                            &epoch,
                            &shutdown_c,
                            &release_q_c,
                            &in_flight_c,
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
            release_handle: Some(release_handle),
            release_queue,
            active_epoch,
            shutdown,
            in_flight,
            capture_timings,
            event_tx,
        }
    }

    /// Publishes a new monotonic epoch so any spin-waiting or queued tasks abort stale jobs immediately.
    #[inline]
    pub fn bump_epoch(&self, epoch: u64) {
        self.active_epoch.store(epoch, Ordering::Release);
        self.release_queue.wake_if_non_empty();
    }

    /// Dispatches a single transaction onto the shared lock-free work-stealing worker queue.
    /// If the queue is saturated (or shutting down), emits an immediate wait-free
    /// [`Event::TxBroadcastFailed`] on Core's dedicated internal outcome lane so Core never leaks
    /// a reserved EOA or loses a rejection even when external ingress lanes are full.
    pub fn submit(&mut self, job: TxDispatch) {
        let queued = QueuedDispatch {
            job,
            queued_at: self.capture_timings.then(Instant::now),
        };
        let rejected = match self.queue_tx.as_ref() {
            Some(tx) => match tx.try_send(queued) {
                Ok(()) => return,
                Err(TrySendError::Full(q)) | Err(TrySendError::Disconnected(q)) => q.job,
            },
            None => queued.job,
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
            failure_kind: TxFailureKind::NotSent,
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
    /// setting the shutdown flag, and waking the dedicated release thread), closes the queue,
    /// joins all worker and release OS threads, and awaits completion of already-started async
    /// sends via a `Condvar` (zero sleep-polling).
    pub fn shutdown(mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.active_epoch.store(u64::MAX, Ordering::Release);
        self.release_queue.wake_if_non_empty();
        self.queue_tx.take();
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
        self.release_queue.close();
        if let Some(rh) = self.release_handle.take() {
            let _ = rh.join();
        }
        self.in_flight.wait_zero(Duration::from_secs(2));
    }
}

impl Drop for TxBroadcaster {
    fn drop(&mut self) {
        // Ensure the dedicated `carlo-tx-release` thread and signer workers always wake, abort
        // pending work, and exit cleanly even if a caller drops `TxBroadcaster` without calling
        // `shutdown()`. Explicit joins remain in `shutdown()` to avoid blocking `Drop` on
        // slow/mock transports.
        self.shutdown.store(true, Ordering::Release);
        self.active_epoch.store(u64::MAX, Ordering::Release);
        self.queue_tx.take();
        self.release_queue.close();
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
        failure_kind: TxFailureKind::NotSent,
        error: msg.to_owned(),
        fee_cap,
        tip_cap,
        tx_hash,
        sent_at: None,
        returned_at: None,
    });
}

#[inline]
fn emit_capacity_rejected(event_tx: &EventSender, env: &SignedTxEnvelope, reason: Cow<'static, str>) {
    event_tx.send_outcome(Event::TxBroadcastFailed {
        dispatch_id: env.dispatch_id,
        client_tag: env.client_tag,
        sender: env.sender,
        nonce: env.nonce,
        aborted_by_epoch: false,
        failure_kind: TxFailureKind::NotSent,
        error: reason.into_owned(),
        fee_cap: env.effective_fee_cap,
        tip_cap: env.effective_tip_cap,
        tx_hash: Some(env.tx_hash),
        sent_at: None,
        returned_at: None,
    });
}

#[allow(clippy::too_many_arguments)]
fn run_release_scheduler(
    release_queue: &ReleaseQueue,
    active_epoch: &Arc<AtomicU64>,
    shutdown: &Arc<AtomicBool>,
    spin_window: Duration,
    capture_timings: bool,
    in_flight: &Arc<InFlightTracker>,
    transport: &Arc<dyn TxTransport>,
    journal: &Arc<dyn TxJournalSink>,
    event_tx: &EventSender,
    rt_handle: &tokio::runtime::Handle,
) {
    const CANCEL_SWEEP_SLICE: Duration = Duration::from_millis(2);
    let mut due_buf: Vec<ScheduledRelease> = Vec::with_capacity(8);
    let mut aborted_buf: Vec<ScheduledRelease> = Vec::with_capacity(8);

    loop {
        due_buf.clear();
        aborted_buf.clear();
        let spin_target: Option<(Instant, u64, usize, Option<Arc<AtomicBool>>)>;

        {
            let mut st = release_queue
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            loop {
                // Sweep any aborted/cancelled/shutdown items so callers see prompt aborts.
                if !st.heap.is_empty() {
                    let is_sd = shutdown.load(Ordering::Acquire);
                    let cur_epoch = active_epoch.load(Ordering::Acquire);
                    let top_aborted = st.heap.peek().is_some_and(|top| {
                        is_sd
                            || top.job_epoch != cur_epoch
                            || top.cancel.as_deref().is_some_and(|c| c.load(Ordering::Acquire))
                    });
                    if is_sd {
                        while let Some(item) = st.heap.pop() {
                            aborted_buf.push(item);
                        }
                        release_queue.pending_count.store(0, Ordering::Release);
                    } else if top_aborted {
                        while let Some(top) = st.heap.peek() {
                            if top.job_epoch != cur_epoch
                                || top.cancel.as_deref().is_some_and(|c| c.load(Ordering::Acquire))
                            {
                                aborted_buf.push(st.heap.pop().unwrap());
                            } else {
                                break;
                            }
                        }
                        release_queue
                            .pending_count
                            .store(st.heap.len(), Ordering::Release);
                    } else {
                        // Also check non-head entries for per-dispatch cancel or stale epoch.
                        let any_stale = st.heap.iter().any(|item| {
                            item.job_epoch != cur_epoch
                                || item
                                    .cancel
                                    .as_deref()
                                    .is_some_and(|c| c.load(Ordering::Acquire))
                        });
                        if any_stale {
                            let mut kept = BinaryHeap::with_capacity(st.heap.len());
                            while let Some(item) = st.heap.pop() {
                                if item.job_epoch != cur_epoch
                                    || item
                                        .cancel
                                        .as_deref()
                                        .is_some_and(|c| c.load(Ordering::Acquire))
                                {
                                    aborted_buf.push(item);
                                } else {
                                    kept.push(item);
                                }
                            }
                            st.heap = kept;
                            release_queue
                                .pending_count
                                .store(st.heap.len(), Ordering::Release);
                        }
                    }
                }
                if !aborted_buf.is_empty() {
                    spin_target = None;
                    break;
                }

                let Some(top) = st.heap.peek() else {
                    if st.closed {
                        return;
                    }
                    st = release_queue
                        .cv
                        .wait(st)
                        .unwrap_or_else(|p| p.into_inner());
                    continue;
                };

                let now = Instant::now();
                if now >= top.deadline {
                    while let Some(top) = st.heap.peek() {
                        if top.deadline <= now {
                            due_buf.push(st.heap.pop().unwrap());
                        } else {
                            break;
                        }
                    }
                    release_queue
                        .pending_count
                        .store(st.heap.len(), Ordering::Release);
                    spin_target = None;
                    break;
                }

                let rem = top.deadline.saturating_duration_since(now);
                if rem > spin_window {
                    let wait = rem.saturating_sub(spin_window).min(CANCEL_SWEEP_SLICE);
                    let (next_st, _) = release_queue
                        .cv
                        .wait_timeout(st, wait)
                        .unwrap_or_else(|p| p.into_inner());
                    st = next_st;
                    continue;
                }

                // Within `spin_window`: drop the queue lock and precision-spin on this OS thread.
                spin_target = Some((top.deadline, top.job_epoch, st.heap.len(), top.cancel.clone()));
                break;
            }
        }

        for item in aborted_buf.drain(..) {
            emit_abort(
                event_tx,
                item.envelope.dispatch_id,
                item.envelope.client_tag,
                item.envelope.sender,
                item.envelope.nonce,
                item.envelope.effective_fee_cap,
                item.envelope.effective_tip_cap,
                Some(item.envelope.tx_hash),
                "aborted during send_at wait: epoch advanced, cancelled, or shutting down",
            );
        }

        if let Some((deadline, expected_epoch, observed_len, cancel)) = spin_target {
            while Instant::now() < deadline {
                if shutdown.load(Ordering::Acquire)
                    || active_epoch.load(Ordering::Acquire) != expected_epoch
                    || release_queue.pending_count.load(Ordering::Acquire) != observed_len
                    || cancel.as_deref().is_some_and(|c| c.load(Ordering::Acquire))
                {
                    break;
                }
                std::hint::spin_loop();
            }
            continue;
        }

        for item in due_buf.drain(..) {
            dispatch_due_envelope(
                item.envelope,
                item.pre_timings,
                capture_timings,
                item.job_epoch,
                active_epoch,
                item.cancel,
                item.exclusive_claim,
                shutdown,
                in_flight,
                transport,
                journal,
                event_tx,
                rt_handle,
                false,
            );
        }
    }
}

/// Dispatches an envelope whose `send_at` release deadline has arrived.
///
/// - Split-phase (`supports_split_send`): executes capacity admission, final guards, exclusive
///   claim, and `begin_send_raw_tx` inline on the calling OS thread (zero Tokio hop before socket
///   write!), offloading only any `PendingAck` future onto Tokio.
/// - Synchronous (`supports_sync`): runs inline when called from a dedicated signer worker
///   (`allow_inline_sync = true`), or via `rt_handle.spawn_blocking` when called from the shared
///   `carlo-tx-release` thread so blocking socket I/O never stalls Tokio async workers or other
///   due scheduled releases.
/// - Async: spawns `execute_guarded_transport_async` onto Tokio with zero spin or blocking.
#[allow(clippy::too_many_arguments)]
fn dispatch_due_envelope(
    envelope: SignedTxEnvelope,
    pre_timings: PreDispatchTimings,
    capture_timings: bool,
    job_epoch: u64,
    active_epoch: &Arc<AtomicU64>,
    cancel: Option<Arc<AtomicBool>>,
    exclusive_claim: Option<Arc<AtomicBool>>,
    shutdown: &Arc<AtomicBool>,
    in_flight: &Arc<InFlightTracker>,
    transport: &Arc<dyn TxTransport>,
    journal: &Arc<dyn TxJournalSink>,
    event_tx: &EventSender,
    rt_handle: &tokio::runtime::Handle,
    allow_inline_sync: bool,
) {
    if is_aborted_flags(job_epoch, active_epoch, cancel.as_deref(), shutdown) {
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

    let split = transport.supports_split_send(&envelope);
    let sync = !split && transport.supports_sync(&envelope);
    if split || (sync && allow_inline_sync) {
        let permit = match transport.try_reserve_submit(&envelope) {
            Ok(p) => p,
            Err(reason) => {
                emit_capacity_rejected(event_tx, &envelope, reason);
                return;
            }
        };
        if !permit.is_none()
            && is_aborted_flags(job_epoch, active_epoch, cancel.as_deref(), shutdown)
        {
            drop(permit);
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
        if let Some(claim) = exclusive_claim.as_deref()
            && claim
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
        {
            drop(permit);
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
        journal.on_tx_dispatched(&envelope, sent_at);
        if split {
            match transport.begin_send_raw_tx(&envelope, permit) {
                TxWriteStage::Completed {
                    written_at,
                    outcome,
                } => {
                    let returned_at = Instant::now();
                    emit_broadcast_outcome(
                        outcome,
                        &envelope,
                        pre_timings.finish(sent_at, written_at, returned_at),
                        capture_timings,
                        journal.as_ref(),
                        event_tx,
                    );
                }
                TxWriteStage::PendingAck { written_at, ack } => {
                    let tracker = Arc::clone(in_flight);
                    let journal_c = Arc::clone(journal);
                    let event_tx_c = event_tx.clone();
                    tracker.inc();
                    rt_handle.spawn(async move {
                        let _guard = InFlightGuard(tracker);
                        let res = ack.await;
                        let returned_at = Instant::now();
                        emit_broadcast_outcome(
                            res,
                            &envelope,
                            pre_timings.finish(sent_at, written_at, returned_at),
                            capture_timings,
                            journal_c.as_ref(),
                            &event_tx_c,
                        );
                    });
                }
            }
        } else {
            let sync_res = transport.send_raw_tx_sync(&envelope);
            drop(permit);
            let returned_at = Instant::now();
            emit_broadcast_outcome(
                sync_res,
                &envelope,
                pre_timings.finish(sent_at, None, returned_at),
                capture_timings,
                journal.as_ref(),
                event_tx,
            );
        }
        return;
    }

    if sync {
        // Offload blocking synchronous transport onto Tokio's blocking pool (never Tokio async
        // worker threads, and never stalling other due items on `carlo-tx-release`).
        let epoch_c = Arc::clone(active_epoch);
        let shutdown_c = Arc::clone(shutdown);
        let tracker = Arc::clone(in_flight);
        let transport_c = Arc::clone(transport);
        let journal_c = Arc::clone(journal);
        let event_tx_c = event_tx.clone();
        tracker.inc();
        rt_handle.spawn_blocking(move || {
            let _guard = InFlightGuard(tracker);
            execute_guarded_transport_sync(
                envelope,
                pre_timings,
                capture_timings,
                job_epoch,
                &epoch_c,
                cancel.as_deref(),
                exclusive_claim.as_deref(),
                &shutdown_c,
                &transport_c,
                &journal_c,
                &event_tx_c,
            );
        });
        return;
    }

    let epoch_c = Arc::clone(active_epoch);
    let shutdown_c = Arc::clone(shutdown);
    let tracker = Arc::clone(in_flight);
    let transport_c = Arc::clone(transport);
    let journal_c = Arc::clone(journal);
    let event_tx_c = event_tx.clone();
    tracker.inc();
    rt_handle.spawn(async move {
        let _guard = InFlightGuard(tracker);
        execute_guarded_transport_async(
            envelope,
            pre_timings,
            capture_timings,
            job_epoch,
            &epoch_c,
            cancel.as_deref(),
            exclusive_claim.as_deref(),
            &shutdown_c,
            &transport_c,
            &journal_c,
            &event_tx_c,
        )
        .await;
    });
}

#[allow(clippy::too_many_arguments)]
fn run_single_dispatch(
    job: TxDispatch,
    queued_at: Option<Instant>,
    capture_timings: bool,
    rlp_scratch: &mut Vec<u8>,
    active_epoch: &Arc<AtomicU64>,
    shutdown: &Arc<AtomicBool>,
    release_queue: &Arc<ReleaseQueue>,
    in_flight: &Arc<InFlightTracker>,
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

    let sign_started_at = capture_timings.then(Instant::now);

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
            let msg_val = if bid_funded_by_contract {
                job.value_wei
            } else {
                job.value_wei.saturating_add(bid_wei)
            };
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
                failure_kind: TxFailureKind::NotSent,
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

    let signed_at = capture_timings.then(Instant::now);
    let pre_timings = PreDispatchTimings {
        queued_at,
        sign_started_at,
        signed_at,
        scheduled_send_at: job.send_at,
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

    // 4. If `send_at` lies beyond `spin_window`, hand off to the dedicated `carlo-tx-release` OS
    //    thread so neither this OS signer worker nor Tokio async worker threads are ever stalled
    //    by waiting or precision-spinning, and no capacity permit is held while parked!
    let is_future_wait = job
        .send_at
        .is_some_and(|dl| dl.saturating_duration_since(Instant::now()) > spin_window);
    if is_future_wait {
        release_queue.push(ScheduledRelease {
            deadline: job.send_at.unwrap(),
            seq: 0,
            envelope,
            pre_timings,
            job_epoch,
            cancel,
            exclusive_claim,
        });
        return;
    }

    // 5. Immediate or short-spin (`<= spin_window`) release on this dedicated OS signer thread.
    if let Some(deadline) = job.send_at
        && !wait_until_send_at_cancellable(
            deadline,
            active_epoch,
            job_epoch,
            cancel.as_deref(),
            Some(shutdown),
            spin_window,
        )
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
            "aborted during send_at spin: epoch advanced, cancelled, or shutting down",
        );
        return;
    }

    // 6. Dispatch via split-send / inline sync (safe on this OS signer thread) or async Tokio task.
    dispatch_due_envelope(
        envelope,
        pre_timings,
        capture_timings,
        job_epoch,
        active_epoch,
        cancel,
        exclusive_claim,
        shutdown,
        in_flight,
        transport,
        journal,
        event_tx,
        rt_handle,
        true,
    );
}

#[allow(clippy::too_many_arguments)]
fn execute_guarded_transport_sync(
    envelope: SignedTxEnvelope,
    pre_timings: PreDispatchTimings,
    capture_timings: bool,
    job_epoch: u64,
    active_epoch: &AtomicU64,
    cancel: Option<&AtomicBool>,
    exclusive_claim: Option<&AtomicBool>,
    shutdown: &AtomicBool,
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
    let permit = match transport.try_reserve_submit(&envelope) {
        Ok(p) => p,
        Err(reason) => {
            emit_capacity_rejected(event_tx, &envelope, reason);
            return;
        }
    };
    if !permit.is_none() && is_aborted_flags(job_epoch, active_epoch, cancel, shutdown) {
        drop(permit);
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
        drop(permit);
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
    let outcome = transport.send_raw_tx_sync(&envelope);
    drop(permit);
    let returned_at = Instant::now();
    emit_broadcast_outcome(
        outcome,
        &envelope,
        pre_timings.finish(sent_at, None, returned_at),
        capture_timings,
        journal.as_ref(),
        event_tx,
    );
}

/// Capacity admission + final authorization + claim + timestamp + dispatch boundary executed with
/// ZERO `.await` between admission, final guards, exclusive claim, and transport entry!
#[allow(clippy::too_many_arguments)]
async fn execute_guarded_transport_async(
    envelope: SignedTxEnvelope,
    pre_timings: PreDispatchTimings,
    capture_timings: bool,
    job_epoch: u64,
    active_epoch: &AtomicU64,
    cancel: Option<&AtomicBool>,
    exclusive_claim: Option<&AtomicBool>,
    shutdown: &AtomicBool,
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
    let permit = match transport.try_reserve_submit(&envelope) {
        Ok(p) => p,
        Err(reason) => {
            emit_capacity_rejected(event_tx, &envelope, reason);
            return;
        }
    };
    if !permit.is_none() && is_aborted_flags(job_epoch, active_epoch, cancel, shutdown) {
        drop(permit);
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
        drop(permit);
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
    let (written_at, outcome) = if transport.supports_split_send(&envelope) {
        match transport.begin_send_raw_tx(&envelope, permit) {
            TxWriteStage::Completed {
                written_at,
                outcome,
            } => (written_at, outcome),
            TxWriteStage::PendingAck { written_at, ack } => (written_at, ack.await),
        }
    } else if transport.supports_sync(&envelope) {
        let transport_c = Arc::clone(transport);
        let env_c = envelope.clone();
        let out = tokio::task::spawn_blocking(move || {
            let res = transport_c.send_raw_tx_sync(&env_c);
            drop(permit);
            res
        })
        .await
        .unwrap_or_else(|err| {
            TxSubmitOutcome::not_sent(format!("sync transport blocking task failed: {err}"))
        });
        (None, out)
    } else {
        let out = transport.send_raw_tx(&envelope).await;
        drop(permit);
        (None, out)
    };
    let returned_at = Instant::now();
    emit_broadcast_outcome(
        outcome,
        &envelope,
        pre_timings.finish(sent_at, written_at, returned_at),
        capture_timings,
        journal.as_ref(),
        event_tx,
    );
}

/// Submits a signed transaction through `transport` honoring the full [`TxTransport`] contract:
/// nonblocking capacity admission via [`TxTransport::try_reserve_submit`], split-phase
/// [`TxTransport::begin_send_raw_tx`] (awaiting any asynchronous acknowledgment), synchronous
/// [`TxTransport::send_raw_tx_sync`], or standard asynchronous [`TxTransport::send_raw_tx`].
pub async fn send_signed_envelope(
    transport: &dyn TxTransport,
    env: &SignedTxEnvelope,
) -> TxSubmitOutcome {
    let permit = match transport.try_reserve_submit(env) {
        Ok(p) => p,
        Err(reason) => {
            return TxSubmitOutcome::NotSent {
                reason: format!("transport capacity exhausted: {reason}"),
            };
        }
    };
    if transport.supports_split_send(env) {
        match transport.begin_send_raw_tx(env, permit) {
            TxWriteStage::Completed { outcome, .. } => outcome,
            TxWriteStage::PendingAck { ack, .. } => ack.await,
        }
    } else if transport.supports_sync(env) {
        let out = transport.send_raw_tx_sync(env);
        drop(permit);
        out
    } else {
        let out = transport.send_raw_tx(env).await;
        drop(permit);
        out
    }
}

fn emit_broadcast_outcome(
    outcome: TxSubmitOutcome,
    env: &SignedTxEnvelope,
    timings: TxBroadcastTimings,
    capture_timings: bool,
    journal: &dyn TxJournalSink,
    event_tx: &EventSender,
) {
    let sent_at = timings.dispatched_at;
    let returned_at = timings.returned_at;
    match outcome {
        TxSubmitOutcome::Accepted => {
            if capture_timings {
                journal.on_tx_result_with_timings(env, &timings, None);
            } else {
                journal.on_tx_result(env, sent_at, returned_at, None);
            }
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
        other => {
            let failure_kind = other
                .failure_kind()
                .expect("non-Accepted TxSubmitOutcome always has a failure kind");
            let err_str = match other {
                TxSubmitOutcome::NotSent { reason }
                | TxSubmitOutcome::Rejected { reason }
                | TxSubmitOutcome::AlreadyKnown { reason }
                | TxSubmitOutcome::DeliveryUnknown { reason } => reason,
                TxSubmitOutcome::Accepted => unreachable!(),
            };
            if capture_timings {
                journal.on_tx_result_with_timings(env, &timings, Some(&err_str));
            } else {
                journal.on_tx_result(env, sent_at, returned_at, Some(&err_str));
            }
            event_tx.send_outcome(Event::TxBroadcastFailed {
                dispatch_id: env.dispatch_id,
                client_tag: env.client_tag,
                sender: env.sender,
                nonce: env.nonce,
                aborted_by_epoch: false,
                failure_kind,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_channel;
    use carlo_core::execution::TxKind;
    use carlo_core::sender_pool::SenderAssignment;
    use carlo_core::signer::LocalSigner;
    use std::sync::Barrier;

    struct BlockingSyncTransport {
        entered: Arc<AtomicBool>,
        release_barrier: Arc<Barrier>,
    }

    impl TxTransport for BlockingSyncTransport {
        fn name(&self) -> &'static str {
            "blocking-sync-test"
        }

        fn send_raw_tx<'a>(&'a self, _env: &'a SignedTxEnvelope) -> BoxFuture<'a, TxSubmitOutcome> {
            Box::pin(async { TxSubmitOutcome::not_sent("async path unused") })
        }

        fn supports_sync(&self, _env: &SignedTxEnvelope) -> bool {
            true
        }

        fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> TxSubmitOutcome {
            self.entered.store(true, Ordering::Release);
            self.release_barrier.wait();
            TxSubmitOutcome::Accepted
        }
    }

    #[test]
    fn scheduled_send_at_spin_and_sync_transport_do_not_block_single_threaded_tokio() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let (ev_tx, mut ev_rx) = event_channel(32);
            let active_epoch = Arc::new(AtomicU64::new(1));
            let entered = Arc::new(AtomicBool::new(false));
            let release_barrier = Arc::new(Barrier::new(2));
            let transport = Arc::new(BlockingSyncTransport {
                entered: Arc::clone(&entered),
                release_barrier: Arc::clone(&release_barrier),
            });

            // Deliberately wide 25ms spin window + 55ms future send_at so BOTH the precision spin
            // and the blocking synchronous transport run off Tokio's single worker thread.
            let mut broadcaster = TxBroadcaster::spawn(
                1,
                Duration::from_millis(25),
                Arc::clone(&active_epoch),
                transport,
                ev_tx,
                tokio::runtime::Handle::current(),
            );

            let signer = LocalSigner::from_hex(&format!("0x{:064x}", 7u64)).unwrap();
            let addr = signer.address();
            let send_at = Instant::now() + Duration::from_millis(55);
            broadcaster.submit(TxDispatch {
                dispatch_id: 42,
                client_tag: 0,
                epoch: 1,
                kind: TxKind::MakerPrices,
                label: Cow::Borrowed("scheduled-sync-test"),
                chain_id: 143,
                assignment: SenderAssignment {
                    assignment_id: 1,
                    address: addr,
                    signer,
                    nonce: 0,
                    balance_wei: 10_000_000_000_000_000_000,
                    effective_fee_cap: 100_000_000_000,
                    effective_tip_cap: 1_000_000_000,
                    min_replacement_fee_cap: 0,
                    min_replacement_tip_cap: 0,
                },
                to: [0x11; 20],
                calldata: vec![0xde, 0xad, 0xbe, 0xef],
                value_wei: 0,
                gas_limit: 210_000,
                access_list: Vec::new(),
                route: TxRouteIntent::DirectPga,
                head_block: 99,
                target_block: 100,
                send_at: Some(send_at),
                cancel: None,
                exclusive_claim: None,
            });

            // Keep polling timers on the SINGLE Tokio thread until the blocking sync transport has
            // entered its barrier. If either `spin_window` or `send_raw_tx_sync` ran on Tokio's
            // worker thread, this async task would stall / deadlock and never advance ticks!
            let mut ticks = 0usize;
            let wait_deadline = Instant::now() + Duration::from_secs(3);
            while !entered.load(Ordering::Acquire) {
                assert!(
                    Instant::now() < wait_deadline,
                    "scheduled sync transport never entered"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
                ticks += 1;
            }
            assert!(
                ticks >= 3,
                "single-threaded Tokio runtime must keep ticking during send_at wait & spin (ticks={ticks})"
            );

            // Even while `send_raw_tx_sync` is blocked inside `release_barrier.wait()`, a sibling
            // Tokio task on this single-threaded runtime completes immediately.
            let sibling_done = tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                true
            })
            .await
            .unwrap();
            assert!(sibling_done);

            // Release the blocking sync transport on a helper thread so this async task stays free,
            // wait for the outcome event, then exercise Condvar-backed shutdown.
            let b_c = Arc::clone(&release_barrier);
            std::thread::spawn(move || {
                b_c.wait();
            });

            let ev = tokio::task::spawn_blocking(move || {
                ev_rx.recv_timeout(Duration::from_secs(2)).unwrap()
            })
            .await
            .unwrap();
            assert!(matches!(ev, Event::TxBroadcast { dispatch_id: 42, .. }));

            tokio::task::spawn_blocking(move || broadcaster.shutdown())
                .await
                .unwrap();
        });
    }
}
