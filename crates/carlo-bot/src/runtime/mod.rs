//! Single-threaded pinned Core runner (`CarloRuntime` / `RuntimeBuilder`), lock-free two-lane
//! priority `EventSender` ingress, shared [`RuntimeContext`], and inline signal-processor hook
//! (`InlineEventProcessor`).

pub mod broadcaster;
pub mod workers;

pub use crate::protocol::{LendingExposureCoverage, ProviderReadStatus};
pub use broadcaster::{
    NoopJournalSink, RpcTxTransport, TxBroadcastTimings, TxBroadcaster, TxJournalSink,
    TxSubmitPermit, TxTransport, TxWriteStage,
};
pub use carlo_core::execution::{TxFailureKind, TxSubmitOutcome};
pub use workers::{
    AsyncWorkers, CapitalCycleInput, CapitalCycleOutcome, CapitalManager,
    DEFAULT_WORKER_MAILBOX_CAPACITY, DEFAULT_WORKER_MAX_IN_FLIGHT, DefaultLendingCapitalManager,
    EffectHandler, NoopCapitalManager, NoopEffectHandler, OnchainLendingExposures,
    WorkerActorHandle, read_onchain_lending_exposures_rpc,
    read_onchain_lending_exposures_with_coverage_rpc, rpc_receipt_to_inclusion,
};

use crate::chain_feed::{
    ChainFeed, ChainFeedContext, NatsExecEventsFeed, RpcPollingChainFeed, XStockRpcLogFilter,
};
use crate::core::EngineCore;
use crate::leader::FastLaneLeaderClient;
use crate::maker_shutdown::{MakerShutdownConfig, MakerShutdownController};
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::moose::MooseClient;
use crate::moose_stream::{
    MooseDepthMailbox, MooseDepthStreamConfig, normalize_depth_stream_pairs,
    spawn_moose_depth_stream_into_mailbox,
};
use crate::planning::{build_synthetic_local_snapshot, validate_shadow_mode_snapshot};
use crate::protocol::{Command, Event};
use crate::rpc::{PoolStateDecoder, RpcClient, RpcClientConfig};
use crate::signals::{SignalDelta, unix_now_ns};
use crate::strategy::{StandardStrategy, Strategy};
use crate::telemetry::{PrometheusTelemetry, TelemetrySink, spawn_metrics_http_server};
use crate::world::{InFlightTx, WorldState};
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent};
use carlo_core::compute::{ComputePool, ComputePoolConfig};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::sender_pool::SenderPool;
use carlo_core::signer::LocalSigner;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::parse_address;
use carlo_venues::VenueStore;
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError, TrySendError};
use std::any::Any;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU16, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};
use tokio::task::JoinSet;
use tracing::{error, info, warn};

/// Returns `true` if a [`SignalDelta`] carries a risk halt, side-control change, or signal
/// invalidation that MUST NOT be overtaken by a later chain head on the high-priority lane.
#[inline]
fn is_urgent_risk_delta(delta: &SignalDelta) -> bool {
    match delta {
        SignalDelta::SideControl { .. }
        | SignalDelta::ClearSideControl { .. }
        | SignalDelta::InvalidateSourcePrefix { .. }
        | SignalDelta::InvalidateAllNats => true,
        SignalDelta::Valuation { valid, .. }
        | SignalDelta::Aux { valid, .. }
        | SignalDelta::MarketRate { valid, .. }
        | SignalDelta::Short { valid, .. } => !valid,
        SignalDelta::ValuationBatch(items) => items.iter().any(|(_, _, valid, _)| !valid),
        SignalDelta::Batch(items) => items.iter().any(is_urgent_risk_delta),
    }
}

#[inline]
fn is_urgent_risk_event(ev: &Event) -> bool {
    matches!(ev, Event::SignalDelta(d) if is_urgent_risk_delta(d))
}

/// Internal channel envelope tagging `Event::SignalDelta` with a monotonic producer ingress
/// sequence so urgent invalidations promoted onto the high-priority lane can NEVER be reversed
/// when an older valid delta later drains out of the normal lane.
struct QueuedEvent {
    seq: u64,
    ev: Event,
}

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum SignalKind {
    Valuation = 0,
    Aux = 1,
    MarketRate = 2,
    Short = 3,
    SideControl = 4,
}

// A queued recovery supersedes older samples, but cannot cancel a control
// that must be delivered before it. Only delivered updates supersede controls.
#[derive(Default, Clone, Copy)]
struct SignalSequence {
    delivered: u64,
    deferred: u64,
}

/// Priority signals can overtake any number of older keys in a batch. Retire a
/// sequence checkpoint only after both queues have drained past its tail.
///
/// On the steady-state fast path (`seq == 0 || seq > max_seq`), checking the fence is a single
/// integer comparison with zero hash lookups and zero allocations.
#[derive(Default)]
struct SignalFence {
    retention: usize,
    checkpoint: Option<(u64, usize, usize)>,
    max_seq: u64,
    global_seq: u64,
    prefix_seqs: Vec<(String, u64)>,
    /// Keyed by signal store key -> `[Valuation, Aux, MarketRate, Short, SideControl]` max seqs.
    /// Using `String` keys lets normal-lane lookups borrow `&str` with zero heap allocation.
    by_key: HashMap<String, [SignalSequence; 5]>,
}

impl SignalFence {
    fn advance(&mut self, high: bool) {
        if let Some((_, high_left, normal_left)) = &mut self.checkpoint {
            let left = if high { high_left } else { normal_left };
            *left = left.saturating_sub(1);
        }
    }

    fn checkpoint(&mut self, high: &Receiver<QueuedEvent>, normal: &Receiver<QueuedEvent>) {
        if let Some((through, 0, 0)) = self.checkpoint {
            self.by_key.retain(|_, slots| {
                slots
                    .iter()
                    .any(|s| s.delivered > through || s.deferred > through)
            });
            self.prefix_seqs.retain(|(_, s)| *s > through);
            self.checkpoint = None;
        }
        if self.checkpoint.is_none() && self.by_key.len() + self.prefix_seqs.len() >= self.retention
        {
            self.checkpoint = Some((self.max_seq, high.len(), normal.len()));
        }
    }

    fn record(&mut self, seq: u64, delta: &SignalDelta, deferred: bool) {
        if seq == 0 {
            return;
        }
        if seq > self.max_seq {
            self.max_seq = seq;
        }
        let mut record_key = |kind: SignalKind, key: &str| {
            let slots = match self.by_key.get_mut(key) {
                Some(slots) => slots,
                None => self.by_key.entry(key.to_owned()).or_default(),
            };
            let order = &mut slots[kind as usize];
            let latest = if deferred {
                &mut order.deferred
            } else {
                &mut order.delivered
            };
            *latest = (*latest).max(seq);
        };
        match delta {
            SignalDelta::InvalidateAllNats => {
                self.global_seq = self.global_seq.max(seq);
            }
            SignalDelta::InvalidateSourcePrefix { prefix } => {
                if let Some((_, existing)) = self.prefix_seqs.iter_mut().find(|(p, _)| p == prefix)
                {
                    *existing = (*existing).max(seq);
                } else {
                    self.prefix_seqs.push((prefix.clone(), seq));
                }
            }
            SignalDelta::Valuation { key, .. } => record_key(SignalKind::Valuation, key),
            SignalDelta::ValuationBatch(items) => {
                for (key, _, _, _) in items {
                    record_key(SignalKind::Valuation, key);
                }
            }
            SignalDelta::Aux { key, .. } => record_key(SignalKind::Aux, key),
            SignalDelta::MarketRate { key, .. } => record_key(SignalKind::MarketRate, key),
            SignalDelta::Short { key, .. } => record_key(SignalKind::Short, key),
            SignalDelta::SideControl { key, .. } | SignalDelta::ClearSideControl { key } => {
                record_key(SignalKind::SideControl, key);
            }
            SignalDelta::Batch(items) => {
                for item in items {
                    self.record(seq, item, deferred);
                }
            }
        }
    }

    #[inline]
    fn is_superseded(&self, seq: u64, kind: SignalKind, key: &str, sample: bool) -> bool {
        if !matches!(kind, SignalKind::SideControl) {
            if seq < self.global_seq {
                return true;
            }
            if self
                .prefix_seqs
                .iter()
                .any(|(p, pseq)| seq < *pseq && key.starts_with(p.as_str()))
            {
                return true;
            }
        }
        self.by_key.get(key).is_some_and(|slots| {
            let order = &slots[kind as usize];
            seq < order.delivered || (sample && seq < order.deferred)
        })
    }

    fn retain_signal(&self, seq: u64, delta: &mut SignalDelta) -> bool {
        match delta {
            SignalDelta::Valuation { key, valid, .. } => {
                !self.is_superseded(seq, SignalKind::Valuation, key, *valid)
            }
            SignalDelta::ValuationBatch(items) => {
                items.retain(|(key, _, valid, _)| {
                    !self.is_superseded(seq, SignalKind::Valuation, key, *valid)
                });
                !items.is_empty()
            }
            SignalDelta::Aux { key, valid, .. } => {
                !self.is_superseded(seq, SignalKind::Aux, key, *valid)
            }
            SignalDelta::MarketRate { key, valid, .. } => {
                !self.is_superseded(seq, SignalKind::MarketRate, key, *valid)
            }
            SignalDelta::Short { key, valid, .. } => {
                !self.is_superseded(seq, SignalKind::Short, key, *valid)
            }
            SignalDelta::SideControl { key, .. } | SignalDelta::ClearSideControl { key } => {
                !self.is_superseded(seq, SignalKind::SideControl, key, false)
            }
            SignalDelta::InvalidateSourcePrefix { .. } | SignalDelta::InvalidateAllNats => true,
            SignalDelta::Batch(items) => {
                items.retain_mut(|item| self.retain_signal(seq, item));
                !items.is_empty()
            }
        }
    }
}

// Only the current owner may take or republish the single bounded batch.
// While merging, its invalidation history must survive even though the slot is empty.
const OVERFLOW_EMPTY: u8 = 0;
const OVERFLOW_OWNED: u8 = 1;
const OVERFLOW_READY: u8 = 2;

#[derive(Default)]
struct SignalOverflow {
    latest: HashMap<(SignalKind, String), (u64, SignalDelta)>,
}

impl SignalOverflow {
    fn insert(&mut self, seq: u64, delta: SignalDelta, capacity: usize) -> bool {
        if !matches!(
            delta,
            SignalDelta::ValuationBatch(_) | SignalDelta::Batch(_)
        ) {
            return self.collect(seq, delta, capacity);
        }
        // Stage a coherent envelope before replacing any pending samples.
        let mut batch = Self::default();
        if !batch.collect(seq, delta, capacity) {
            return false;
        }
        let free = capacity - self.latest.len();
        if batch.latest.len() > free
            && batch
                .latest
                .keys()
                .filter(|k| !self.latest.contains_key(*k))
                .count()
                > free
        {
            return false;
        }
        self.latest.extend(batch.latest);
        true
    }

    fn collect(&mut self, seq: u64, delta: SignalDelta, capacity: usize) -> bool {
        let (kind, key) = match delta {
            SignalDelta::Valuation { ref key, .. } => (SignalKind::Valuation, key),
            SignalDelta::MarketRate { ref key, .. } => (SignalKind::MarketRate, key),
            SignalDelta::Aux { ref key, .. } => (SignalKind::Aux, key),
            SignalDelta::Short { ref key, .. } => (SignalKind::Short, key),
            SignalDelta::ValuationBatch(items) => {
                return items
                    .into_iter()
                    .all(|(key, price_usd, valid, source_timestamp_ns)| {
                        self.collect(
                            seq,
                            SignalDelta::Valuation {
                                key,
                                price_usd,
                                valid,
                                source_timestamp_ns,
                            },
                            capacity,
                        )
                    });
            }
            SignalDelta::Batch(items) => {
                return items
                    .into_iter()
                    .all(|item| self.collect(seq, item, capacity));
            }
            _ => unreachable!("controls always use priority delivery"),
        };
        let key = (kind, key.clone());
        if self.latest.len() >= capacity && !self.latest.contains_key(&key) {
            return false;
        }
        self.latest.insert(key, (seq, delta));
        true
    }
}

/// Error returned by recoverable non-blocking custom-event senders without dropping the payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CustomSendError<T> {
    Full(T),
    Disconnected(T),
}

/// Cloneable priority sender pushing [`Event`]s into Core's ingress.
///
/// - **Internal outcome lane**: reliable broadcaster completions only. Saturated
///   external queues cannot drop a transaction outcome.
/// - **High-priority lane** (`send_high` / `try_send_high` / `send_custom_high` /
///   `try_send_custom_high` / `try_send_custom_high_result`): chain heads, block starts, reorgs,
///   resnapshots, RPC receipt resolutions, latency-critical custom events, and **risk halts / side
///   controls / invalidations** (automatically promoted by `send`/`try_send` so a later block can
///   never overtake an earlier risk halt, with monotonic ingress sequencing ensuring older queued
///   normal-lane deltas can never revive an invalidated signal!).
///   FIFO ordering holds among successfully enqueued events on the same lane, subject to the
///   receiver's fairness yield (1 normal event after 32 consecutive high-priority drains). Note
///   that ordinary `send`/`try_send` do **not** auto-promote [`Event::Chain`].
/// - **Normal-priority lane** (`send` / `try_send` / `send_custom` / `try_send_custom` /
///   `try_send_custom_result`): routine valid market-data deltas, leader schedule refreshes,
///   background worker completions, and routine custom events.
///
/// **Warning:** Do not call blocking `send*` methods from `Strategy` callbacks, startup hooks,
/// or Tokio worker threads, as a saturated bounded lane will block the calling OS thread.
struct SpaceWaiterGuard<'a>(&'a AtomicUsize);

impl Drop for SpaceWaiterGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Event-driven async backpressure helper pushing `item` onto a bounded `crossbeam_channel` lane
/// without blocking a Tokio worker OS thread or busy-spinning `yield_now()`.
async fn send_lane_async(
    lane: &Sender<QueuedEvent>,
    mut item: QueuedEvent,
    waiters: &AtomicUsize,
    notify: &Notify,
    closed: &AtomicBool,
    enqueued: &AtomicU64,
) -> bool {
    // Fast path: zero Notify / waiter-counter overhead when capacity is available.
    match lane.try_send(item) {
        Ok(()) => {
            enqueued.fetch_add(1, Ordering::Release);
            return true;
        }
        Err(TrySendError::Disconnected(_)) => return false,
        Err(TrySendError::Full(ev)) => item = ev,
    }
    loop {
        if closed.load(Ordering::Acquire) {
            return false;
        }
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        waiters.fetch_add(1, Ordering::AcqRel);
        let _guard = SpaceWaiterGuard(waiters);
        match lane.try_send(item) {
            Ok(()) => {
                enqueued.fetch_add(1, Ordering::Release);
                return true;
            }
            Err(TrySendError::Disconnected(_)) => return false,
            Err(TrySendError::Full(ev)) => item = ev,
        }
        if closed.load(Ordering::Acquire) {
            return false;
        }
        // Core wakes us in sub-microseconds via `notify_waiters()`; the 1ms ceiling avoids any
        // store-buffer reorder lost wakeup without placing an `mfence` on Core's hot path.
        let _ = tokio::time::timeout(Duration::from_millis(1), notified).await;
    }
}

#[derive(Clone)]
pub struct EventSender {
    outcome_tx: Sender<Event>,
    overflow_tx: Sender<SignalOverflow>,
    overflow_rx: Receiver<SignalOverflow>,
    overflow_state: Arc<AtomicU8>,
    high_tx: Sender<QueuedEvent>,
    normal_tx: Sender<QueuedEvent>,
    high_space_waiters: Arc<AtomicUsize>,
    high_space_notify: Arc<Notify>,
    normal_space_waiters: Arc<AtomicUsize>,
    normal_space_notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
    signal_seq: Arc<AtomicU64>,
    enqueued: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

impl EventSender {
    #[inline]
    fn wrap(&self, ev: Event) -> QueuedEvent {
        let seq = if matches!(ev, Event::SignalDelta(_)) {
            self.signal_seq.fetch_add(1, Ordering::Relaxed) + 1
        } else {
            0
        };
        QueuedEvent { seq, ev }
    }

    /// Wait-free delivery for internal `TxBroadcaster` outcomes (`TxBroadcast`/`TxBroadcastFailed`).
    #[inline]
    pub(crate) fn send_outcome(&self, ev: Event) {
        if self.outcome_tx.send(ev).is_ok() {
            self.enqueued.fetch_add(1, Ordering::Release);
        }
    }

    /// Non-blocking async delivery onto Core's high-priority lane with event-driven backpressure
    /// (never blocks a Tokio runtime worker thread).
    pub async fn send_high_async(&self, ev: Event) -> bool {
        let item = self.wrap(ev);
        send_lane_async(
            &self.high_tx,
            item,
            &self.high_space_waiters,
            &self.high_space_notify,
            &self.closed,
            &self.enqueued,
        )
        .await
    }

    /// Non-blocking async delivery onto Core's normal-priority lane (auto-promoting urgent risk
    /// events onto the high-priority lane) with event-driven backpressure.
    pub async fn send_async(&self, ev: Event) -> bool {
        if is_urgent_risk_event(&ev) {
            return self.send_high_async(ev).await;
        }
        let item = self.wrap(ev);
        send_lane_async(
            &self.normal_tx,
            item,
            &self.normal_space_waiters,
            &self.normal_space_notify,
            &self.closed,
            &self.enqueued,
        )
        .await
    }

    /// Routine samples never take space from chain events or shutdown.
    /// The listener polls this future inside its shutdown select.
    pub(crate) async fn deliver_signal(&self, delta: SignalDelta) -> bool {
        let urgent = is_urgent_risk_delta(&delta);
        let item = self.wrap(Event::SignalDelta(delta));
        if urgent {
            return send_lane_async(
                &self.high_tx,
                item,
                &self.high_space_waiters,
                &self.high_space_notify,
                &self.closed,
                &self.enqueued,
            )
            .await;
        }
        match self.normal_tx.try_send(item) {
            Ok(()) => {
                self.enqueued.fetch_add(1, Ordering::Release);
                true
            }
            Err(TrySendError::Disconnected(_)) => false,
            Err(TrySendError::Full(ev)) => {
                let Event::SignalDelta(delta) = ev.ev else {
                    unreachable!()
                };
                self.coalesce_signal(ev.seq, delta)
            }
        }
    }

    fn coalesce_signal(&self, seq: u64, delta: SignalDelta) -> bool {
        let previous = self.overflow_state.swap(OVERFLOW_OWNED, Ordering::AcqRel);
        if previous == OVERFLOW_OWNED {
            // Another writer or Core already owns the batch. Count just this envelope.
            self.dropped.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        let mut pending = if previous == OVERFLOW_READY {
            self.overflow_rx
                .try_recv()
                .expect("exclusive overflow owner")
        } else {
            SignalOverflow::default()
        };
        if !pending.insert(seq, delta, self.normal_tx.capacity().unwrap()) {
            self.dropped.fetch_add(1, Ordering::Relaxed);
        }
        if pending.latest.is_empty() {
            self.overflow_state.store(OVERFLOW_EMPTY, Ordering::Release);
            return true;
        }
        if previous == OVERFLOW_EMPTY {
            self.enqueued.fetch_add(1, Ordering::Release);
        }
        assert!(
            self.overflow_tx.try_send(pending).is_ok(),
            "exclusive overflow slot"
        );
        self.overflow_state.store(OVERFLOW_READY, Ordering::Release);
        true
    }

    #[inline]
    pub fn try_send_high(&self, ev: Event) -> bool {
        let queued = self.wrap(ev);
        match self.high_tx.try_send(queued) {
            Ok(()) => {
                self.enqueued.fetch_add(1, Ordering::Release);
                true
            }
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    #[inline]
    pub fn send_high(&self, ev: Event) -> bool {
        let queued = self.wrap(ev);
        if self.high_tx.send(queued).is_ok() {
            self.enqueued.fetch_add(1, Ordering::Release);
            true
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    #[inline]
    pub fn try_send(&self, ev: Event) -> bool {
        if is_urgent_risk_event(&ev) {
            return self.try_send_high(ev);
        }
        let queued = self.wrap(ev);
        match self.normal_tx.try_send(queued) {
            Ok(()) => {
                self.enqueued.fetch_add(1, Ordering::Release);
                true
            }
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    #[inline]
    pub fn send(&self, ev: Event) -> bool {
        if is_urgent_risk_event(&ev) {
            return self.send_high(ev);
        }
        let queued = self.wrap(ev);
        if self.normal_tx.send(queued).is_ok() {
            self.enqueued.fetch_add(1, Ordering::Release);
            true
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    /// Non-blocking send of a typed [`Event::Custom`] payload on the normal-priority lane.
    #[inline]
    pub fn try_send_custom<T: Any + Send + 'static>(&self, payload: T) -> bool {
        self.try_send(Event::Custom(Box::new(payload)))
    }

    /// Recoverable non-blocking send of a typed [`Event::Custom`] payload on the normal-priority
    /// lane, returning `payload` intact if the queue is full or disconnected.
    #[inline]
    pub fn try_send_custom_result<T: Any + Send + 'static>(
        &self,
        payload: T,
    ) -> Result<(), CustomSendError<T>> {
        let queued = self.wrap(Event::Custom(Box::new(payload)));
        match self.normal_tx.try_send(queued) {
            Ok(()) => {
                self.enqueued.fetch_add(1, Ordering::Release);
                Ok(())
            }
            Err(TrySendError::Full(q)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                let Event::Custom(b) = q.ev else { unreachable!() };
                Err(CustomSendError::Full(*b.downcast::<T>().unwrap()))
            }
            Err(TrySendError::Disconnected(q)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                let Event::Custom(b) = q.ev else { unreachable!() };
                Err(CustomSendError::Disconnected(*b.downcast::<T>().unwrap()))
            }
        }
    }

    /// Blocking send of a typed [`Event::Custom`] payload on the normal-priority lane.
    #[inline]
    pub fn send_custom<T: Any + Send + 'static>(&self, payload: T) -> bool {
        self.send(Event::Custom(Box::new(payload)))
    }

    /// Non-blocking send of a typed [`Event::Custom`] payload on the high-priority lane.
    ///
    /// Preserves FIFO ordering among successfully enqueued events on the high-priority lane
    /// (subject to the receiver's 32-event fairness yield to normal traffic).
    #[inline]
    pub fn try_send_custom_high<T: Any + Send + 'static>(&self, payload: T) -> bool {
        self.try_send_high(Event::Custom(Box::new(payload)))
    }

    /// Recoverable non-blocking send of a typed [`Event::Custom`] payload on the high-priority
    /// lane, returning `payload` intact if the queue is full or disconnected.
    #[inline]
    pub fn try_send_custom_high_result<T: Any + Send + 'static>(
        &self,
        payload: T,
    ) -> Result<(), CustomSendError<T>> {
        let queued = self.wrap(Event::Custom(Box::new(payload)));
        match self.high_tx.try_send(queued) {
            Ok(()) => {
                self.enqueued.fetch_add(1, Ordering::Release);
                Ok(())
            }
            Err(TrySendError::Full(q)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                let Event::Custom(b) = q.ev else { unreachable!() };
                Err(CustomSendError::Full(*b.downcast::<T>().unwrap()))
            }
            Err(TrySendError::Disconnected(q)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                let Event::Custom(b) = q.ev else { unreachable!() };
                Err(CustomSendError::Disconnected(*b.downcast::<T>().unwrap()))
            }
        }
    }

    /// Blocking send of a typed [`Event::Custom`] payload on the high-priority lane.
    ///
    /// Preserves FIFO ordering among successfully enqueued events on the high-priority lane
    /// (subject to the receiver's 32-event fairness yield to normal traffic).
    #[inline]
    pub fn send_custom_high<T: Any + Send + 'static>(&self, payload: T) -> bool {
        self.send_high(Event::Custom(Box::new(payload)))
    }

    /// Non-blocking zero-payload wakeup for pairing an external signal thread / lock-free ring
    /// with [`InlineEventProcessor::poll_direct`] on a sleeping Core thread.
    #[inline]
    pub fn send_wake(&self) -> bool {
        self.try_send_high(Event::Wake)
    }

    #[inline]
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

pub struct EventReceiver {
    outcome_rx: Receiver<Event>,
    overflow_rx: Receiver<SignalOverflow>,
    overflow_state: Arc<AtomicU8>,
    high_rx: Receiver<QueuedEvent>,
    normal_rx: Receiver<QueuedEvent>,
    high_space_waiters: Arc<AtomicUsize>,
    high_space_notify: Arc<Notify>,
    normal_space_waiters: Arc<AtomicUsize>,
    normal_space_notify: Arc<Notify>,
    closed: Arc<AtomicBool>,
    enqueued: Arc<AtomicU64>,
    dequeued: u64,
    consecutive_high: u8,
    priority_drained: usize,
    deferred_normal: Option<(usize, QueuedEvent)>,
    deferred_overflow: Option<(usize, SignalOverflow)>,
    signal_fence: SignalFence,
}

impl Drop for EventReceiver {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.high_space_notify.notify_waiters();
        self.normal_space_notify.notify_waiters();
    }
}

impl EventReceiver {
    #[inline]
    fn notify_high_space(&self) {
        if self.high_space_waiters.load(Ordering::Relaxed) != 0 {
            self.high_space_notify.notify_waiters();
        }
    }

    #[inline]
    fn notify_normal_space(&self) {
        if self.normal_space_waiters.load(Ordering::Relaxed) != 0 {
            self.normal_space_notify.notify_waiters();
        }
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.enqueued.load(Ordering::Acquire) != self.dequeued
    }

    fn checkpoint_signals(&mut self) {
        // A sample taken for a fairness turn may still be behind its controls.
        // Queue lengths alone no longer include it until it is delivered.
        if self.deferred_normal.is_none()
            && self.deferred_overflow.is_none()
            && self.overflow_state.load(Ordering::Acquire) == OVERFLOW_EMPTY
        {
            self.signal_fence.checkpoint(&self.high_rx, &self.normal_rx);
        }
    }

    fn accept_overflow(&mut self, pending: SignalOverflow) -> Event {
        // A constantly refilled slot must give the priority lane its turn.
        self.consecutive_high = self.consecutive_high.saturating_add(1);
        self.dequeued = self.dequeued.wrapping_add(1);
        let pending = pending.latest;
        let mut items = Vec::with_capacity(pending.len());
        for (seq, mut delta) in pending.into_values() {
            if self.signal_fence.retain_signal(seq, &mut delta) {
                self.signal_fence.record(seq, &delta, false);
                items.push(delta);
            }
        }
        self.checkpoint_signals();
        match items.len() {
            0 => Event::Wake,
            1 => Event::SignalDelta(items.pop().unwrap()),
            _ => Event::SignalDelta(SignalDelta::Batch(items)),
        }
    }

    #[inline]
    fn accept_high(&mut self, q: QueuedEvent) -> Option<Event> {
        self.dequeued = self.dequeued.wrapping_add(1);
        self.consecutive_high = self.consecutive_high.saturating_add(1);
        self.priority_drained += 1;
        self.signal_fence.advance(true);
        if let Event::SignalDelta(mut delta) = q.ev {
            if q.seq < self.signal_fence.max_seq
                && !self.signal_fence.retain_signal(q.seq, &mut delta)
            {
                return None;
            }
            self.signal_fence.record(q.seq, &delta, false);
            self.checkpoint_signals();
            return Some(Event::SignalDelta(delta));
        }
        Some(q.ev)
    }

    #[inline]
    fn accept_normal(&mut self, q: QueuedEvent, deferred: bool) -> Option<Event> {
        // Wait only for the priority prefix already visible at dequeue. This
        // includes controls even when their producer has not resumed after send.
        if q.seq != 0 && !deferred {
            let ahead = self.high_rx.len();
            if ahead > 0 {
                if let Event::SignalDelta(delta) = &q.ev {
                    self.signal_fence.record(q.seq, delta, true);
                }
                self.deferred_normal = Some((self.priority_drained + ahead, q));
                return None;
            }
        }
        self.dequeued = self.dequeued.wrapping_add(1);
        self.consecutive_high = 0;
        self.signal_fence.advance(false);
        if q.seq == 0 {
            return Some(q.ev);
        }
        let Event::SignalDelta(mut delta) = q.ev else {
            return Some(q.ev);
        };
        if q.seq < self.signal_fence.max_seq && !self.signal_fence.retain_signal(q.seq, &mut delta)
        {
            return None;
        }
        if deferred {
            self.signal_fence.record(q.seq, &delta, false);
        }
        Some(Event::SignalDelta(delta))
    }

    /// Drains internal broadcaster outcomes first, then high-priority chain/risk events, then
    /// normal events (yielding once to normal after 32 consecutive high-lane drains to prevent
    /// starvation under sustained receipt/chain bursts, while discarding any older normal-lane
    /// signal deltas superseded by an already-processed high-lane invalidation/update).
    #[inline]
    pub fn try_recv(&mut self) -> Result<Event, TryRecvError> {
        self.try_recv_with_priority().map(|(ev, _)| ev)
    }

    /// Same as [`Self::try_recv`], also returning `true` when the event came from the internal
    /// outcome or high-priority lane (so callers can flush urgent risk/disconnect updates
    /// immediately rather than coalescing them behind normal-lane traffic).
    #[inline]
    pub(crate) fn try_recv_with_priority(&mut self) -> Result<(Event, bool), TryRecvError> {
        loop {
            match self.outcome_rx.try_recv() {
                Ok(ev) => {
                    self.dequeued = self.dequeued.wrapping_add(1);
                    return Ok((ev, true));
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => return Err(TryRecvError::Disconnected),
            }
            if self.deferred_overflow.is_none()
                && self.overflow_state.load(Ordering::Acquire) == OVERFLOW_READY
                && (self.consecutive_high == 0 || self.high_rx.is_empty())
                && self
                    .overflow_state
                    .compare_exchange(
                        OVERFLOW_READY,
                        OVERFLOW_OWNED,
                        Ordering::Acquire,
                        Ordering::Relaxed,
                    )
                    .is_ok()
            {
                let pending = self.overflow_rx.try_recv().expect("published overflow");
                self.overflow_state.store(OVERFLOW_EMPTY, Ordering::Release);
                let ahead = self.high_rx.len();
                if ahead > 0 {
                    // Supersede older samples, but always deliver priority controls first.
                    for (seq, delta) in pending.latest.values() {
                        self.signal_fence.record(*seq, delta, true);
                    }
                }
                self.deferred_overflow = Some((self.priority_drained + ahead, pending));
            }
            if let Some((through, _)) = &self.deferred_overflow
                && self.priority_drained >= *through
            {
                let (_, pending) = self.deferred_overflow.take().unwrap();
                return Ok((self.accept_overflow(pending), false));
            }
            if let Some((through, _)) = &self.deferred_normal {
                if self.priority_drained >= *through {
                    let (_, q) = self.deferred_normal.take().unwrap();
                    if let Some(ev) = self.accept_normal(q, true) {
                        return Ok((ev, false));
                    }
                    continue;
                }
            } else if self.consecutive_high >= 32 {
                self.consecutive_high = 0;
                if let Ok(q) = self.normal_rx.try_recv() {
                    self.notify_normal_space();
                    if let Some(ev) = self.accept_normal(q, false) {
                        return Ok((ev, false));
                    }
                    continue;
                }
            }
            match self.high_rx.try_recv() {
                Ok(q) => {
                    self.notify_high_space();
                    if let Some(ev) = self.accept_high(q) {
                        return Ok((ev, true));
                    }
                    continue;
                }
                Err(TryRecvError::Empty) => {}
                Err(TryRecvError::Disconnected) => return Err(TryRecvError::Disconnected),
            }
            self.consecutive_high = 0;
            let q = self.normal_rx.try_recv()?;
            self.notify_normal_space();
            if let Some(ev) = self.accept_normal(q, false) {
                return Ok((ev, false));
            }
        }
    }

    #[inline]
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Event, RecvTimeoutError> {
        let deadline = Instant::now() + timeout;
        loop {
            match self.try_recv() {
                Ok(ev) => return Ok(ev),
                Err(TryRecvError::Disconnected) => return Err(RecvTimeoutError::Disconnected),
                Err(TryRecvError::Empty) => {}
            }
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                return match self.try_recv() {
                    Ok(ev) => Ok(ev),
                    Err(TryRecvError::Empty) => Err(RecvTimeoutError::Timeout),
                    Err(TryRecvError::Disconnected) => Err(RecvTimeoutError::Disconnected),
                };
            }
            // Re-enter the priority scheduler after waking. Selecting and
            // consuming one ready channel here could bypass an earlier control.
            let mut sel = crossbeam_channel::Select::new();
            sel.recv(&self.outcome_rx);
            sel.recv(&self.high_rx);
            sel.recv(&self.normal_rx);
            sel.recv(&self.overflow_rx);
            if sel.ready_timeout(rem).is_err() {
                return Err(RecvTimeoutError::Timeout);
            }
        }
    }
}

pub fn event_channel(capacity: usize) -> (EventSender, EventReceiver) {
    let cap = capacity.max(64);
    let (outcome_tx, outcome_rx) = crossbeam_channel::unbounded();
    let (overflow_tx, overflow_rx) = crossbeam_channel::bounded(1);
    let overflow_state = Arc::new(AtomicU8::new(OVERFLOW_EMPTY));
    let (high_tx, high_rx) = crossbeam_channel::bounded(cap.clamp(256, 4096));
    let (normal_tx, normal_rx) = crossbeam_channel::bounded(cap);
    let high_space_waiters = Arc::new(AtomicUsize::new(0));
    let high_space_notify = Arc::new(Notify::new());
    let normal_space_waiters = Arc::new(AtomicUsize::new(0));
    let normal_space_notify = Arc::new(Notify::new());
    let closed = Arc::new(AtomicBool::new(false));
    let signal_seq = Arc::new(AtomicU64::new(0));
    let enqueued = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    (
        EventSender {
            outcome_tx,
            overflow_tx,
            overflow_rx: overflow_rx.clone(),
            overflow_state: Arc::clone(&overflow_state),
            high_tx,
            normal_tx,
            high_space_waiters: Arc::clone(&high_space_waiters),
            high_space_notify: Arc::clone(&high_space_notify),
            normal_space_waiters: Arc::clone(&normal_space_waiters),
            normal_space_notify: Arc::clone(&normal_space_notify),
            closed: Arc::clone(&closed),
            signal_seq,
            enqueued: Arc::clone(&enqueued),
            dropped,
        },
        EventReceiver {
            outcome_rx,
            overflow_rx,
            overflow_state,
            priority_drained: 0,
            deferred_normal: None,
            deferred_overflow: None,
            high_rx,
            normal_rx,
            high_space_waiters,
            high_space_notify,
            normal_space_waiters,
            normal_space_notify,
            closed,
            enqueued,
            dequeued: 0,
            consecutive_high: 0,
            signal_fence: SignalFence {
                retention: cap,
                ..Default::default()
            },
        },
    )
}

/// Shared infrastructure bundle handed to downstream startup hooks (`with_on_started_ctx`) and
/// custom [`EffectHandler::init`] implementations so external adapters reuse Carlo's exact RPC
/// scheduler, dedicated submit client, epoch fence, quiet-window gate, tracked EOAs, and shutdown
/// signal with zero duplicated plumbing.
#[derive(Clone)]
pub struct RuntimeContext {
    pub event_tx: EventSender,
    /// Concurrency- & quiet-window-gated read/state RPC client.
    pub rpc: RpcClient,
    /// Dedicated gate-free RPC client reserved exclusively for raw transaction broadcasts.
    pub submit_rpc: RpcClient,
    pub prop_amm: [u8; 20],
    pub updater_addrs: Vec<[u8; 20]>,
    pub active_epoch: Arc<AtomicU64>,
    pub quiet_window: Arc<AtomicBool>,
    pub shutdown: watch::Receiver<bool>,
    pub rt_handle: tokio::runtime::Handle,
    prepare_shutdown_tx: watch::Sender<bool>,
}

impl RuntimeContext {
    /// Irreversibly requests confirmed on-chain Maker disable (`pushPrices(enabled=false, sides=0)`
    /// verified in both `latest` and `finalized`) while leaving the runtime process alive for
    /// independent operator checks before full shutdown.
    pub fn request_maker_shutdown_prepare(&self) {
        let _ = self.prepare_shutdown_tx.send(true);
    }
}

/// Result of draining a direct inline market-data ring via [`InlineEventProcessor::poll_direct`].
///
/// Separates `consumed` (packets drained from the ring — used to ensure Core never parks while
/// unprocessed backlog remains behind unchanged packets!) from `dirty` (watched/observed signals
/// whose values changed — used to wake `Strategy::on_event`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DirectPollResult {
    pub consumed: usize,
    pub dirty: usize,
}

/// Optional synchronous event preprocessor executed **inline on Core's pinned OS thread** before
/// [`EngineCore::step_into`].
///
/// Used by `carlo-inprocess` to drive Monte's `!Send` `MarketDataEngine` + `SignalGraph` directly
/// on Core's thread with zero seqlocks, zero locks, and zero cross-thread hops.
pub trait InlineEventProcessor: 'static {
    /// Inspects an incoming [`Event`]. If it consumes & transforms the event (e.g. a market-data
    /// packet mutating `world.signals` directly), return `Some(Event::SignalsUpdated { .. })`
    /// (or `None` to suppress stepping the strategy when nothing changed). To pass the event
    /// through untouched, return `Some(event)`.
    fn preprocess(&mut self, world: &mut WorldState, event: Event) -> Option<Event>;

    /// Optional zero-allocation direct-ring poller draining up to `max_coalesce` pending packets
    /// into `world.signals` in one coherent micro-batch before Core invokes `Strategy::on_event`
    /// ONCE with `Event::SignalsUpdated`.
    fn poll_direct(&mut self, _world: &mut WorldState, _max_coalesce: usize) -> DirectPollResult {
        DirectPollResult::default()
    }

    /// Arms or disarms wakeup notifications for a direct inline ring right before/after Core
    /// blocks in `recv_timeout` (zero overhead in `--busy-poll` or active bursts).
    fn arm_wake(&self, _armed: bool) {}

    /// Periodic tick for internal clocks/heartbeats (returns `true` if `world.signals` changed).
    fn on_tick(&mut self, _world: &mut WorldState) -> bool {
        false
    }

    /// Optional next internal clock/heartbeat deadline.
    fn next_deadline(&self) -> Option<Instant> {
        None
    }
}

/// Factory creating an [`InlineEventProcessor`] inside Core's owning OS thread (so `!Send` engines
/// like Monte's `MarketDataEngine` can be constructed right on the thread that runs them!).
pub type InlineProcessorFactory =
    Box<dyn FnOnce(&mut WorldState) -> Result<Box<dyn InlineEventProcessor>> + Send>;

/// Factory creating a [`Strategy`] inside Core's owning OS thread (so `!Send` strategy state works
/// seamlessly with zero `Send + Sync` or `Mutex` overhead!).
pub type StrategyFactory<S> = Box<dyn FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send>;

type StartupHook = Box<dyn FnOnce(RuntimeContext) -> Result<()> + Send>;

/// Builder assembling and launching a complete Carlo node (single-threaded deterministic Core +
/// parallel `TxBroadcaster` + async I/O edges).
pub struct RuntimeBuilder<S: Strategy> {
    cfg: BotConfig,
    shadow_mode: ShadowMode,
    strategy_factory: StrategyFactory<S>,
    chain_feed: Option<Box<dyn ChainFeed>>,
    transport: Option<Arc<dyn TxTransport>>,
    journal: Option<Arc<dyn TxJournalSink>>,
    capital: Option<Arc<dyn CapitalManager>>,
    telemetry: Option<Arc<dyn TelemetrySink>>,
    custom_effects: Option<Arc<dyn EffectHandler>>,
    inline_processor: Option<InlineProcessorFactory>,
    pool_state_decoder: Option<PoolStateDecoder>,
    prop_amm_bootstrap: bool,
    venue_store: Option<VenueStore>,
    venue_mid_block_tx_logs: bool,
    extra_moose_depth_pairs: Vec<([u8; 20], [u8; 20])>,
    initial_in_flight: Vec<InFlightTx>,
    accept_nats_valuations: bool,
    disable_nats_listener: bool,
    pin_cpu_override: Option<usize>,
    busy_poll_override: Option<bool>,
    compute_workers_override: Option<usize>,
    compute_pool_override: Option<ComputePool>,
    confirm_maker_disable_on_shutdown_override: Option<bool>,
    confirm_maker_disable_on_startup_override: Option<bool>,
    prepare_shutdown_rx: Option<watch::Receiver<bool>>,
    force_cancel_rx: Option<watch::Receiver<bool>>,
    updater_signers_override: Option<Vec<LocalSigner>>,
    on_started: Vec<StartupHook>,
}

impl RuntimeBuilder<StandardStrategy> {
    /// Starts a builder using [`StandardStrategy::defaults`] (Maker + Moose Taker + default Risk,
    /// Pricing, and Scheduling).
    pub fn standard(cfg: BotConfig, shadow_override: Option<ShadowMode>) -> Self {
        let shadow_mode = shadow_override.unwrap_or(cfg.shadow.mode);
        Self::with_strategy_factory(cfg, shadow_mode, |c, _| Ok(StandardStrategy::defaults(c)))
    }
}

impl<S: Strategy> RuntimeBuilder<S> {
    /// Starts a builder with a custom [`Strategy`] factory constructed directly on Core's thread.
    pub fn with_strategy_factory<F>(cfg: BotConfig, shadow_mode: ShadowMode, factory: F) -> Self
    where
        F: FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send + 'static,
    {
        Self {
            cfg,
            shadow_mode,
            strategy_factory: Box::new(factory),
            chain_feed: None,
            transport: None,
            journal: None,
            capital: None,
            telemetry: None,
            custom_effects: None,
            inline_processor: None,
            pool_state_decoder: None,
            prop_amm_bootstrap: true,
            venue_store: None,
            venue_mid_block_tx_logs: false,
            extra_moose_depth_pairs: Vec::new(),
            initial_in_flight: Vec::new(),
            accept_nats_valuations: true,
            disable_nats_listener: false,
            pin_cpu_override: None,
            busy_poll_override: None,
            compute_workers_override: None,
            compute_pool_override: None,
            confirm_maker_disable_on_shutdown_override: None,
            confirm_maker_disable_on_startup_override: None,
            prepare_shutdown_rx: None,
            force_cancel_rx: None,
            updater_signers_override: None,
            on_started: Vec::new(),
        }
    }

    pub fn with_chain_feed(mut self, feed: Box<dyn ChainFeed>) -> Self {
        self.chain_feed = Some(feed);
        self
    }

    pub fn with_transport(mut self, transport: Arc<dyn TxTransport>) -> Self {
        self.transport = Some(transport);
        self
    }

    pub fn with_journal_sink(mut self, journal: Arc<dyn TxJournalSink>) -> Self {
        self.journal = Some(journal);
        self
    }

    pub fn with_capital_manager(mut self, capital: Arc<dyn CapitalManager>) -> Self {
        self.capital = Some(capital);
        self
    }

    pub fn with_telemetry(mut self, telemetry: Arc<dyn TelemetrySink>) -> Self {
        self.telemetry = Some(telemetry);
        self
    }

    pub fn with_effect_handler(mut self, handler: Arc<dyn EffectHandler>) -> Self {
        self.custom_effects = Some(handler);
        self
    }

    pub fn with_inline_processor<F>(mut self, factory: F) -> Self
    where
        F: FnOnce(&mut WorldState) -> Result<Box<dyn InlineEventProcessor>> + Send + 'static,
    {
        self.inline_processor = Some(Box::new(factory));
        self
    }

    /// Overrides the default Wire-v9 `getPoolData(0, 20)` ABI decoder on Carlo's RPC client so
    /// deployments with a custom onchain pool layout can populate [`DecodedPoolSnapshot`] cleanly.
    pub fn with_pool_state_decoder(mut self, decoder: PoolStateDecoder) -> Self {
        self.pool_state_decoder = Some(decoder);
        self
    }

    /// Disables cold-start `PropAMM.getPoolData(0, 20)` bootstrapping, onchain `PropAMM` shadow
    /// checks, and Maker-only resnapshot stalls — enabling non-`PropAMM`, external-venue, or
    /// custom-contract strategies to use Carlo's fork-safe `ProposalTree`, `SenderPool`,
    /// `TxBroadcaster`, and optional [`VenueStore`] directly.
    pub fn without_prop_amm_bootstrap(mut self) -> Self {
        self.prop_amm_bootstrap = false;
        self
    }

    /// Explicitly toggles `PropAMM` `getPoolData(0, 20)` bootstrapping (default: `true`).
    pub fn with_prop_amm_bootstrap(mut self, enabled: bool) -> Self {
        self.prop_amm_bootstrap = enabled;
        self
    }

    /// Attaches a deterministic, Copy-on-Write, fork-safe [`VenueStore`] kept automatically in
    /// lockstep with `ProposalTree` across blocks, storage updates, reorgs, and `eth_call` polls.
    pub fn with_venue_store(mut self, store: VenueStore) -> Self {
        self.venue_store = Some(store);
        self
    }

    /// Enables opt-in mid-block transaction log overlays inside `WorldState.venues` (default:
    /// `false`, zero overhead when disabled).
    ///
    /// When enabled, `ChainEvent::BlockStart` anchors the in-progress proposal and succeeded
    /// `ChainEvent::TxIncluded` (`TxnEnd`) logs update `venues.mid_block_view(proposal_key)` right
    /// before `Strategy::on_tx_observed` without mutating completed-block state or double-applying
    /// logs on `BlockEnd`.
    pub fn with_venue_mid_block_tx_logs(mut self, enabled: bool) -> Self {
        self.venue_mid_block_tx_logs = enabled;
        self
    }

    /// Appends additional directed pairs `(token_in, token_out)` to Carlo's single managed Moose
    /// `POST /v1/depth/stream` subscription alongside any pairs configured under `[[taker.pairs]]`
    /// (normalized, deduplicated, up to 1,024 total directions on one connection).
    pub fn with_moose_depth_pairs(mut self, pairs: Vec<([u8; 20], [u8; 20])>) -> Self {
        self.extra_moose_depth_pairs.extend(pairs);
        self
    }

    /// Seeds previously submitted pending transactions into `WorldState.in_flight` at startup
    /// (e.g., restored from a durable crash-recovery journal before entering the live loop).
    pub fn with_initial_in_flight(mut self, txs: Vec<InFlightTx>) -> Self {
        self.initial_in_flight = txs;
        self
    }

    pub fn with_accept_nats_valuations(mut self, accept: bool) -> Self {
        self.accept_nats_valuations = accept;
        self
    }

    pub fn with_disable_nats_listener(mut self, disable: bool) -> Self {
        self.disable_nats_listener = disable;
        self
    }

    pub fn with_pin_cpu(mut self, cpu: Option<usize>) -> Self {
        self.pin_cpu_override = cpu;
        self
    }

    pub fn with_busy_poll(mut self, busy_poll: Option<bool>) -> Self {
        self.busy_poll_override = busy_poll;
        self
    }

    /// Overrides `runtime.compute_workers` (`0` = auto cores, `1` = inline, `2..=64` = parallel
    /// compute workers shared by `VenueStore`, `MooseTakerPlanner`, and custom strategies).
    pub fn with_compute_workers(mut self, workers: usize) -> Self {
        self.compute_workers_override = Some(workers);
        self
    }

    /// Injects a pre-configured [`ComputePool`] directly (supersedes `runtime.compute_workers`).
    pub fn with_compute_pool(mut self, pool: ComputePool) -> Self {
        self.compute_pool_override = Some(pool);
        self
    }

    /// Overrides `runtime.confirm_maker_disable_on_shutdown` for this runtime instance.
    pub fn with_confirm_maker_disable_on_shutdown(mut self, enabled: bool) -> Self {
        self.confirm_maker_disable_on_shutdown_override = Some(enabled);
        self
    }

    /// Overrides `runtime.confirm_maker_disable_on_startup` for this runtime instance.
    pub fn with_confirm_maker_disable_on_startup(mut self, enabled: bool) -> Self {
        self.confirm_maker_disable_on_startup_override = Some(enabled);
        self
    }

    /// Attaches a two-phase prepare-shutdown watch receiver (e.g. from Unix `SIGUSR1`) that
    /// irreversibly disables Maker quoting onchain and confirms finalization without exiting.
    pub fn with_prepare_shutdown(mut self, rx: watch::Receiver<bool>) -> Self {
        self.prepare_shutdown_rx = Some(rx);
        self
    }

    /// A separate, latched stop request can abandon a pending disable confirmation.
    pub fn with_shutdown_cancellation(mut self, rx: watch::Receiver<bool>) -> Self {
        self.force_cancel_rx = Some(rx);
        self
    }

    /// Injects updater [`LocalSigner`] instances directly instead of reading private keys from
    /// `cfg.senders.updater_keys_env` (useful for secrets managers and isolated integration tests).
    pub fn with_updater_signers(mut self, signers: Vec<LocalSigner>) -> Self {
        self.updater_signers_override = Some(signers);
        self
    }

    /// Convenience startup hook receiving only [`EventSender`].
    ///
    /// Additive: hooks execute in registration order before Core enters its live loop.
    pub fn with_on_started<F>(self, hook: F) -> Self
    where
        F: FnOnce(EventSender) -> Result<()> + Send + 'static,
    {
        self.with_on_started_ctx(move |ctx| hook(ctx.event_tx))
    }

    /// Full startup hook receiving [`RuntimeContext`] (event sender, gated read RPC, dedicated
    /// submit RPC, `prop_amm`, `updater_addrs`, `active_epoch`, `quiet_window`, and `shutdown`).
    ///
    /// Additive: multiple registrations (e.g., an inline feed starter plus a custom adapter hook)
    /// execute in registration order before Core enters its live loop. The first error aborts
    /// startup, skips subsequent hooks, and cleanly shuts down Core and all background tasks.
    /// Avoid blocking on full event channels inside startup hooks since Core is held until all
    /// hooks return.
    pub fn with_on_started_ctx<F>(mut self, hook: F) -> Self
    where
        F: FnOnce(RuntimeContext) -> Result<()> + Send + 'static,
    {
        self.on_started.push(Box::new(hook));
        self
    }

    /// Runs the Carlo node until `shutdown` signals `true` or a fail-closed safety violation exits.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        // Fast-exit if the caller's shutdown watch is already `true` or already closed.
        let already_stopped = tokio::select! {
            biased;
            _ = wait_for_shutdown(&mut shutdown) => true,
            _ = std::future::ready(()) => false,
        };
        if already_stopped {
            return Ok(());
        }

        let cfg = Arc::new(self.cfg);
        let shadow_mode = self.shadow_mode;
        let prop_amm = parse_address(&cfg.contract.prop_amm_address).unwrap_or([0u8; 20]);
        let wmon = parse_address(&cfg.contract.wmon_address).unwrap_or([0u8; 20]);
        let prop_amm_bootstrap = self.prop_amm_bootstrap;
        let synthetic_local =
            prop_amm_bootstrap && shadow_mode == ShadowMode::Local && prop_amm == [0u8; 20];
        let use_depth = cfg.taker.enabled
            && !synthetic_local
            && (!cfg.taker.pairs.is_empty() || !self.extra_moose_depth_pairs.is_empty());
        if use_depth {
            cfg.validate_moose_client()?;
        }
        let primary_rpc = self
            .chain_feed
            .as_ref()
            .map_or(!cfg.chain.exec_events.enabled, |feed| feed.is_rpc_primary());
        let builtin_poll = self.chain_feed.is_none() && primary_rpc;
        cfg.validate_runtime_settings(builtin_poll || (!synthetic_local && !primary_rpc))?;
        if !synthetic_local && !primary_rpc && cfg.chain.exec_events.fallback_timeout_ms == 0 {
            anyhow::bail!(
                "active RPC fallback requires a positive chain.exec_events.fallback_timeout_ms"
            );
        }
        let quiet_window = Arc::new(AtomicBool::new(false));
        let quiet_window_notify = Arc::new(Notify::new());

        // Internal shutdown watch + RAII drop guard so normal shutdown, closed watch, startup
        // failure, fail-closed Core exit, or host future cancellation/abort ALL cleanly terminate
        // Core's OS thread and every runtime-owned background task. External shutdown signals are
        // coordinated directly by `run()` below so confirmed on-chain Maker disable completes
        // before Core, ChainFeed, and TxBroadcaster tear down.
        let (internal_sd_tx, internal_sd_rx) = watch::channel(*shutdown.borrow());
        let (internal_prepare_tx, mut internal_prepare_rx) = watch::channel(false);
        let mut ext_prepare_rx = self.prepare_shutdown_rx;
        let force_cancel = self
            .force_cancel_rx
            .unwrap_or_else(|| watch::channel(false).1);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let mut stop_guard = RuntimeStopGuard {
            internal_sd_tx: internal_sd_tx.clone(),
            stop_flag: Arc::clone(&stop_flag),
            event_tx: None,
            start_tx: None,
        };

        let mut rpc = RpcClient::with_config(
            cfg.chain.rpc_urls.clone(),
            RpcClientConfig {
                tcp_nodelay: cfg.chain.rpc_tcp_nodelay,
                timeout: Duration::from_millis(cfg.runtime.rpc_timeout_ms),
                max_concurrent_calls: cfg.chain.max_concurrent_rpc_calls,
                max_concurrent_high_gas_calls: cfg.chain.max_concurrent_high_gas_calls,
                high_gas_threshold: cfg.chain.high_gas_eth_call_threshold,
                quiet_window: Some(Arc::clone(&quiet_window)),
                max_quiet_defer: Duration::from_millis(120),
            },
        )?
        .with_quiet_window_notify(Arc::clone(&quiet_window_notify));
        if let Some(decoder) = self.pool_state_decoder {
            rpc = rpc.with_pool_state_decoder(decoder);
        }
        let submit_urls = if cfg.chain.submit_rpc_urls.is_empty() {
            cfg.chain.rpc_urls.clone()
        } else {
            cfg.chain.submit_rpc_urls.clone()
        };
        let submit_rpc = RpcClient::with_config(
            submit_urls,
            RpcClientConfig {
                tcp_nodelay: cfg.chain.rpc_tcp_nodelay,
                timeout: Duration::from_millis(cfg.runtime.rpc_timeout_ms),
                max_concurrent_calls: 0,
                max_concurrent_high_gas_calls: 0,
                high_gas_threshold: u64::MAX,
                quiet_window: None,
                max_quiet_defer: Duration::ZERO,
            },
        )?;

        // 1. Load hot keys (never needed in ShadowMode::Local!).
        let (sender_pool, updater_addrs, shutdown_signers, gas_refiller) =
            if shadow_mode == ShadowMode::Local {
                (None, Vec::new(), Vec::new(), None)
            } else {
                let signers = match self.updater_signers_override {
                    Some(s) if !s.is_empty() => s,
                    Some(_) => bail!("with_updater_signers requires at least one signer"),
                    None => load_updater_signers(&cfg.senders.updater_keys_env)?,
                };
                let shutdown_signers = signers.clone();
                let addrs: Vec<[u8; 20]> = signers.iter().map(LocalSigner::address).collect();
                let mut pool = SenderPool::new_with_idle_poll(
                    signers,
                    cfg.senders.reuse_after_blocks,
                    cfg.senders.idle_poll_interval_blocks,
                )?
                .with_replacement_bump_pct(u128::from(cfg.senders.replacement_bump_pct))
                .with_proportional_replacement_tip(cfg.senders.proportional_replacement_tip);
                if !cfg.senders.high_balance_senders.is_empty() {
                    let mut hb = Vec::with_capacity(cfg.senders.high_balance_senders.len());
                    for s in &cfg.senders.high_balance_senders {
                        hb.push(parse_address(s)?);
                    }
                    pool = pool.with_high_balance_senders(&hb);
                }
                let refiller = if prop_amm_bootstrap && cfg.senders.refill.enabled {
                    let raw = std::env::var(&cfg.senders.gas_refiller_key_env)
                        .ok()
                        .map(|s| s.trim().to_owned())
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            anyhow!(
                                "senders.refill.enabled = true requires {} to be set",
                                cfg.senders.gas_refiller_key_env
                            )
                        })?;
                    Some(LocalSigner::from_hex(&raw).context("invalid gasRefiller private key")?)
                } else {
                    None
                };
                (Some(pool), addrs, shutdown_signers, refiller)
            };

        let transport: Arc<dyn TxTransport> = self
            .transport
            .unwrap_or_else(|| Arc::new(RpcTxTransport::new(submit_rpc.clone())));

        let confirm_on_shutdown = self
            .confirm_maker_disable_on_shutdown_override
            .unwrap_or(cfg.runtime.confirm_maker_disable_on_shutdown);
        let confirm_on_startup = self
            .confirm_maker_disable_on_startup_override
            .unwrap_or(cfg.runtime.confirm_maker_disable_on_startup);
        let maker_shutdown_ctrl: Option<MakerShutdownController> = if prop_amm_bootstrap
            && shadow_mode != ShadowMode::Local
            && !synthetic_local
            && prop_amm != [0u8; 20]
            && !shutdown_signers.is_empty()
            && (confirm_on_shutdown || confirm_on_startup)
        {
            // Dedicated gate-free read client on `rpc_urls` so a strategy's quiet window can
            // never delay shutdown verification reads.
            let shutdown_rpc = RpcClient::with_config(
                cfg.chain.rpc_urls.clone(),
                RpcClientConfig {
                    tcp_nodelay: cfg.chain.rpc_tcp_nodelay,
                    timeout: Duration::from_millis(cfg.runtime.rpc_timeout_ms),
                    max_concurrent_calls: 0,
                    max_concurrent_high_gas_calls: 0,
                    high_gas_threshold: u64::MAX,
                    quiet_window: None,
                    max_quiet_defer: Duration::ZERO,
                },
            )?;
            Some(MakerShutdownController::new(
                shutdown_rpc,
                Arc::clone(&transport),
                shutdown_signers,
                MakerShutdownConfig::from_bot_config(&cfg, prop_amm),
            ))
        } else {
            None
        };

        // 2. Cold-start initial head + canonical Page-0 snapshot (or non-PropAMM / synthetic local).
        let (mut initial_head, mut initial_snap, offline_clock) = if !prop_amm_bootstrap {
            match rpc.latest_block_head().await {
                Ok(h) => {
                    let ch = ChainBlockHead::from(h);
                    let snap = DecodedPoolSnapshot::empty_placeholder(ch.block_number);
                    (ch, Arc::new(snap), false)
                }
                Err(_) if shadow_mode == ShadowMode::Local => {
                    let ch = ChainBlockHead::new(1, [0u8; 32], None, 50_000_000_000);
                    let snap = DecodedPoolSnapshot::empty_placeholder(ch.block_number);
                    (ch, Arc::new(snap), true)
                }
                Err(err) => return Err(err),
            }
        } else if synthetic_local {
            match rpc.latest_block_head().await {
                Ok(h) => {
                    let ch = ChainBlockHead::from(h);
                    let snap = build_synthetic_local_snapshot(&cfg, &ch)?;
                    (ch, Arc::new(snap), false)
                }
                Err(_) => {
                    let ch = ChainBlockHead::new(1, [0u8; 32], None, 50_000_000_000);
                    let snap = build_synthetic_local_snapshot(&cfg, &ch)?;
                    (ch, Arc::new(snap), true)
                }
            }
        } else {
            let h = rpc.latest_block_head().await?;
            let ch = ChainBlockHead::from(h);
            let snap = rpc
                .read_prop_amm_state_at(prop_amm, &ch.block_tag())
                .await?;
            validate_shadow_mode_snapshot(shadow_mode, prop_amm, &snap, &cfg.chain.rpc_urls)?;
            (ch, Arc::new(snap), false)
        };

        // 2b. Startup unclean-exit recovery: confirm PropAMM Maker quoting is disabled in both
        //     `latest` and `finalized` before starting Strategy / feed warmup.
        if confirm_on_startup && let Some(ctrl) = maker_shutdown_ctrl.as_ref() {
            let confirmed = ctrl
                .confirm_disabled_until_cancelled("startup", 0, force_cancel.clone())
                .await?;
            if *shutdown.borrow() {
                return Ok(());
            }
            if confirmed.submitted_txs > 0 {
                // Re-read canonical head and Page 0 snapshot so Core starts at the post-disable
                // price sequence and refreshed EOA nonces.
                let h = rpc.latest_block_head().await?;
                let ch = ChainBlockHead::from(h);
                let snap = rpc
                    .read_prop_amm_state_at(prop_amm, &ch.block_tag())
                    .await?;
                validate_shadow_mode_snapshot(shadow_mode, prop_amm, &snap, &cfg.chain.rpc_urls)?;
                initial_head = ch;
                initial_snap = Arc::new(snap);
            }
        }

        // Collect actively tracked rebasing xStocks and build the optional Moose client up front so
        // every independent cold-start RPC/HTTP hydration check executes in ONE concurrent wave.
        let mut tracked_xstocks: Vec<[u8; 20]> = Vec::new();
        for tok in &initial_snap.tokens {
            if tok.is_rebasing && !tracked_xstocks.contains(&tok.address) {
                tracked_xstocks.push(tok.address);
            }
        }
        for ct in &cfg.monte.tokens {
            if ct.is_rebasing
                && let Ok(addr) = parse_address(&ct.address)
                && !tracked_xstocks.contains(&addr)
            {
                tracked_xstocks.push(addr);
            }
        }

        let moose = if use_depth {
            let agg = parse_address(&cfg.taker.moose_aggregator_address)?;
            Some(MooseClient::with_timeout(
                cfg.taker.moose_api_url.clone(),
                agg,
                cfg.chain.chain_id,
                Duration::from_millis(cfg.taker.moose_timeout_ms),
            )?)
        } else {
            None
        };

        let init_block_tag = initial_head.block_tag();
        let fetch_spread = use_depth && !cfg.taker.pairs.is_empty() && prop_amm_bootstrap;
        let taker_contract = initial_snap.taker_contract;
        let mut seeded_pool = sender_pool;
        let seed_senders = seeded_pool.is_some() && !updater_addrs.is_empty();
        let fetch_xstocks =
            prop_amm_bootstrap && !synthetic_local && !tracked_xstocks.is_empty();

        let (spread_units, updater_snapshots, (), initial_xstock_schedules) = tokio::join!(
            async {
                if fetch_spread {
                    rpc.read_taker_spread_at(taker_contract, &init_block_tag)
                        .await
                } else {
                    None
                }
            },
            async {
                let mut snapshots = Vec::new();
                if !seed_senders {
                    return snapshots;
                }
                let mut set = JoinSet::new();
                for &addr in &updater_addrs {
                    let rpc_c = rpc.clone();
                    let block_num = initial_head.block_number;
                    set.spawn(async move { rpc_c.get_account_snapshot(addr, block_num).await });
                }
                while let Some(joined) = set.join_next().await {
                    if let Ok(Ok(acct)) = joined {
                        snapshots.push(acct);
                    }
                }
                snapshots
            },
            async {
                if let Some(client) = moose.as_ref()
                    && let Err(err) = client.verify_config().await
                {
                    warn!(
                        error = %err,
                        "Moose /v1/config check failed at startup; depth stream supervisor will retry before publishing executable plans"
                    );
                }
            },
            async {
                if fetch_xstocks {
                    rpc.read_xstock_schedules_at(
                        &tracked_xstocks,
                        &init_block_tag,
                        initial_head.timestamp,
                    )
                    .await
                    .inspect_err(|err| {
                        tracing::warn!(error = %err, "initial issuer schedules unavailable")
                    })
                    .map(crate::rpc::XStockScheduleReads::into_observed)
                    .ok()
                } else {
                    None
                }
            },
        );

        if let Some(units) = spread_units {
            Arc::make_mut(&mut initial_snap).taker_default_spread_units = Some(units);
        }
        if let Some(pool) = seeded_pool.as_mut() {
            for acct in updater_snapshots {
                pool.reconcile_rpc_snapshot(acct);
            }
        }

        // 3. Assemble telemetry, journal, capital manager, and ChainFeed.
        let telemetry: Arc<dyn TelemetrySink> = self.telemetry.unwrap_or_else(|| {
            if cfg.metrics.enabled {
                Arc::new(PrometheusTelemetry::new())
            } else {
                Arc::new(crate::telemetry::NoopTelemetry)
            }
        });
        if cfg.metrics.enabled {
            let bind = cfg.metrics.bind_addr.clone();
            let sink = Arc::clone(&telemetry);
            let sd = internal_sd_rx.clone();
            tokio::spawn(async move {
                spawn_metrics_http_server(bind, sink, sd).await;
            });
        }

        let journal: Arc<dyn TxJournalSink> =
            self.journal.unwrap_or_else(|| Arc::new(NoopJournalSink));
        let capital: Arc<dyn CapitalManager> = match self.capital {
            Some(c) => c,
            None if !prop_amm_bootstrap => Arc::new(NoopCapitalManager),
            None => Arc::new(DefaultLendingCapitalManager::from_config(
                &cfg,
                shadow_mode,
            )?),
        };
        let custom_effects: Arc<dyn EffectHandler> = self
            .custom_effects
            .unwrap_or_else(|| Arc::new(NoopEffectHandler));
        let extra_moose_depth_pairs = self.extra_moose_depth_pairs;

        let chain_feed: Box<dyn ChainFeed> = match self.chain_feed {
            Some(f) => f,
            None if cfg.chain.exec_events.enabled => {
                let ee = &cfg.chain.exec_events;
                let nats_addr = ee
                    .nats_addr
                    .as_deref()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(&cfg.monte.nats_addr)
                    .to_owned();
                let caps = carlo_core::chain_feed::ChainFeedCapabilities {
                    provides_heads: true,
                    provides_pool_events: ee.provides_pool_events,
                    provides_tx_receipts: ee.provides_tx_receipts,
                    provides_account_updates: ee.provides_account_updates,
                };
                Box::new(NatsExecEventsFeed::new(nats_addr, ee.subjects.clone(), caps))
            }
            None => Box::new(
                RpcPollingChainFeed::new(rpc.clone(), cfg.chain.head_poll_ms)?
                    .with_prop_amm_bootstrap(prop_amm_bootstrap),
            ),
        };
        let feed_name = chain_feed.name();
        let is_rpc_primary = chain_feed.is_rpc_primary();
        let feed_caps = chain_feed.capabilities();

        // 4. Create Core's two-lane lock-free ingress, work-stealing TxBroadcaster, and AsyncWorkers.
        let (event_tx, mut event_rx) = event_channel(cfg.runtime.event_queue_capacity);
        stop_guard.event_tx = Some(event_tx.clone());
        let active_epoch = Arc::new(AtomicU64::new(1));
        let rt_handle = tokio::runtime::Handle::current();

        let runtime_ctx = RuntimeContext {
            event_tx: event_tx.clone(),
            rpc: rpc.clone(),
            submit_rpc: submit_rpc.clone(),
            prop_amm,
            updater_addrs: updater_addrs.clone(),
            active_epoch: Arc::clone(&active_epoch),
            quiet_window: Arc::clone(&quiet_window),
            shutdown: internal_sd_rx.clone(),
            rt_handle: rt_handle.clone(),
            prepare_shutdown_tx: internal_prepare_tx,
        };
        custom_effects.init(runtime_ctx.clone());

        let mut broadcaster = TxBroadcaster::spawn_with_options(
            cfg.runtime.broadcast_workers,
            &cfg.runtime.broadcast_pin_cpus,
            Duration::from_micros(cfg.runtime.precision_spin_window_us),
            Arc::clone(&active_epoch),
            transport,
            journal,
            event_tx.clone(),
            rt_handle.clone(),
        );
        let workers = AsyncWorkers {
            cfg: Arc::clone(&cfg),
            rpc: rpc.clone(),
            prop_amm,
            prop_amm_bootstrap,
            wmon,
            gas_refiller,
            updater_addrs: updater_addrs.clone(),
            capital,
            telemetry: Arc::clone(&telemetry),
            custom_effects,
            event_tx: event_tx.clone(),
            rt_handle: rt_handle.clone(),
        }
        .spawn_actor(
            DEFAULT_WORKER_MAILBOX_CAPACITY,
            DEFAULT_WORKER_MAX_IN_FLIGHT,
            internal_sd_rx.clone(),
        );

        // 5. Spawn FastLane leader schedule poller (pushes full LeaderBlockInfo into Core).
        if cfg.cadence.fastlane.enabled {
            let leader = FastLaneLeaderClient::new(cfg.cadence.fastlane.leader_api_url.clone())?;
            let poll_ms = cfg.cadence.fastlane.leader_poll_ms;
            let tx_c = event_tx.clone();
            let mut sd = internal_sd_rx.clone();
            tokio::spawn(async move {
                loop {
                    if let Ok(entries) = leader.fetch_entries().await {
                        let _ = tx_c.try_send(Event::LeaderScheduleUpdated {
                            entries,
                            fetched_at: Instant::now(),
                        });
                    }
                    tokio::select! {
                        _ = wait_for_shutdown(&mut sd) => break,
                        _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                    }
                }
            });
        }

        // 5b. Spawn Moose `POST /v1/depth/stream` executable push subscriber (up to 1,024 directed
        //     pairs on one gzip-compressed NDJSON connection streaming signed, size-independent
        //     `DirectPlan` payloads directly executable on `MooseAggregator.swapDirect`).
        //     Uses a bounded latest-state `MooseDepthMailbox` so Tokio workers never block on
        //     event-queue backpressure and withdrawals supersede obsolete books immediately.
        let mut moose_depth_mailbox: Option<MooseDepthMailbox> = None;
        if let Some(moose_client) = moose {
            let mut raw_pairs: Vec<([u8; 20], [u8; 20])> =
                Vec::with_capacity(cfg.taker.pairs.len() + extra_moose_depth_pairs.len());
            let mut token_decimals: HashMap<[u8; 20], u8> = HashMap::new();
            for tok in &initial_snap.tokens {
                token_decimals.insert(tok.address, tok.decimals);
            }
            for tok in &cfg.monte.tokens {
                if let Ok(addr) = parse_address(&tok.address) {
                    token_decimals.insert(addr, tok.decimals);
                }
            }
            let effective_wmon = if wmon != [0u8; 20] {
                wmon
            } else {
                moose_client.wrapped_native().unwrap_or([0u8; 20])
            };
            for pair_cfg in &cfg.taker.pairs {
                if let (Some(ti), Some(to)) = (
                    cfg.find_token_config(&pair_cfg.token_in),
                    cfg.find_token_config(&pair_cfg.token_out),
                ) && let (Ok(ai), Ok(ao)) = (parse_address(&ti.address), parse_address(&to.address))
                {
                    let norm_in = if ai == [0u8; 20] { effective_wmon } else { ai };
                    let norm_out = if ao == [0u8; 20] { effective_wmon } else { ao };
                    raw_pairs.push((norm_in, norm_out));
                }
            }
            raw_pairs.extend(extra_moose_depth_pairs);
            if !raw_pairs.is_empty() {
                let normalized_pairs = normalize_depth_stream_pairs(&raw_pairs, effective_wmon)?;
                let mailbox = MooseDepthMailbox::new();
                moose_depth_mailbox = Some(mailbox.clone());
                drop(spawn_moose_depth_stream_into_mailbox(
                    moose_client,
                    MooseDepthStreamConfig {
                        pairs: normalized_pairs,
                        wmon: effective_wmon,
                        exclude_pool: prop_amm,
                        token_decimals,
                        ..MooseDepthStreamConfig::default()
                    },
                    mailbox,
                    event_tx.clone(),
                    internal_sd_rx.clone(),
                ));
            }
        }

        // 6. Spawn optional Monte NATS listener (valuations, offchain shorts, taker rates, side controls).
        // Embedded consumers can use rate subjects without the built-in depth planner.
        let taker_rate_subjects = if self.accept_nats_valuations {
            cfg.taker.rate_subjects()
        } else {
            Vec::new()
        };
        let has_nats_subjects = !cfg.monte.strategy_status_subjects.is_empty()
            || (self.accept_nats_valuations && !cfg.monte.valuation_subjects.is_empty())
            || !cfg.monte.offchain_short_subjects.is_empty()
            || !taker_rate_subjects.is_empty()
            || !cfg.monte.side_control_subjects.is_empty();
        if !self.disable_nats_listener && has_nats_subjects {
            let known_keys: HashSet<String> = cfg
                .monte
                .tokens
                .iter()
                .filter_map(|t| t.monte_valuation_key.clone())
                .chain(cfg.taker.mon_valuation_key.iter().cloned())
                .collect();
            let nats_cfg = MonteNatsConfig {
                nats_addr: cfg.monte.nats_addr.clone(),
                strategy_status_subjects: cfg.monte.strategy_status_subjects.clone(),
                valuation_subjects: cfg.monte.valuation_subjects.clone(),
                offchain_short_subjects: cfg.monte.offchain_short_subjects.clone(),
                taker_rate_subjects,
                side_control_subjects: cfg.monte.side_control_subjects.clone(),
                allowed_strategy_ids: cfg.monte.allowed_strategy_ids.clone(),
                known_valuation_keys: known_keys,
                accept_valuations: self.accept_nats_valuations,
            };
            drop(spawn_monte_nats_listener(
                nats_cfg,
                event_tx.clone(),
                internal_sd_rx.clone(),
            ));
        }

        // 7. Spawn primary ChainFeed + automatic RPC fallback watchdog.
        let last_block_ms = Arc::new(AtomicU64::new(0));
        let primary_disconnected = Arc::new(AtomicBool::new(false));
        chain_feed.spawn_direct(
            ChainFeedContext {
                chain_id: cfg.chain.chain_id,
                prop_amm,
                tracked_senders: updater_addrs.clone(),
                tracked_xstocks: tracked_xstocks.clone(),
                initial_head: initial_head.clone(),
                synthetic_local,
                offline_clock,
                block_time_ms: cfg.chain.block_time_ms,
            },
            event_tx.clone(),
            Arc::clone(&last_block_ms),
            Arc::clone(&primary_disconnected),
            internal_sd_rx.clone(),
        );
        if !is_rpc_primary && !synthetic_local {
            let tx_c = event_tx.clone();
            let rpc_c = rpc.clone();
            let fallback_timeout_ms = cfg.chain.exec_events.fallback_timeout_ms;
            let poll_interval = Duration::from_millis(cfg.chain.head_poll_ms);
            let mut sd = internal_sd_rx.clone();
            let origin = Instant::now();
            tokio::spawn(async move {
                let mut last_fallback_block = initial_head.block_number;
                let mut xstock_filter = XStockRpcLogFilter::new(tracked_xstocks);
                let mut ticker = tokio::time::interval(poll_interval);
                loop {
                    tokio::select! {
                        _ = wait_for_shutdown(&mut sd) => break,
                        _ = ticker.tick() => {
                            let now_ms = origin.elapsed().as_millis() as u64;
                            let last_ms = last_block_ms.load(Ordering::Acquire);
                            let silent = now_ms.saturating_sub(last_ms) > fallback_timeout_ms;
                            if (primary_disconnected.load(Ordering::Acquire) || silent)
                                && let Ok(h) = rpc_c.latest_block_head().await
                                && h.block_number > last_fallback_block
                            {
                                if prop_amm_bootstrap {
                                    if let Ok(snap) =
                                        rpc_c.read_prop_amm_state_at(prop_amm, &h.block_tag()).await
                                    {
                                        let from_block = last_fallback_block.saturating_add(1);
                                        xstock_filter.sync_addresses_from_snapshot(&snap);
                                        let logs = xstock_filter
                                            .poll_range(&rpc_c, from_block, h.block_number)
                                            .await;
                                        last_fallback_block = h.block_number;
                                        tokio::select! {
                                            biased;
                                            _ = wait_for_shutdown(&mut sd) => break,
                                            sent = tx_c.send_high_async(Event::Chain {
                                                event: ChainEvent::Block {
                                                    head: ChainBlockHead::from(h),
                                                    logs,
                                                    snapshot: Some(Box::new(snap)),
                                                },
                                                from_fallback: true,
                                            }) => if !sent { break; },
                                        }
                                    }
                                } else {
                                    last_fallback_block = h.block_number;
                                    tokio::select! {
                                        biased;
                                        _ = wait_for_shutdown(&mut sd) => break,
                                        sent = tx_c.send_high_async(Event::Chain {
                                            event: ChainEvent::Block {
                                                head: ChainBlockHead::from(h),
                                                logs: Vec::new(),
                                                snapshot: None,
                                            },
                                            from_fallback: true,
                                        }) => if !sent { break; },
                                    }
                                }
                            }
                        }
                    }
                }
            });
        }

        // 8. Spawn Core's dedicated pinned OS thread!
        let stop_flag_c = Arc::clone(&stop_flag);
        let pin_cpu = self.pin_cpu_override.or(cfg.runtime.pin_cpu);
        let busy_poll = self.busy_poll_override.unwrap_or(cfg.runtime.busy_poll);
        let max_drain = cfg.runtime.max_events_per_turn;
        let max_coalesce = cfg.runtime.max_signal_coalesce.max(1);
        let spin_before_timer = Duration::from_micros(cfg.runtime.spin_before_timer_us);
        let strategy_factory = self.strategy_factory;
        let inline_factory = self.inline_processor;
        let venue_store = self.venue_store;
        let venue_mid_block_tx_logs = self.venue_mid_block_tx_logs;
        let compute_pool = if let Some(pool) = self.compute_pool_override {
            pool
        } else {
            let workers = self
                .compute_workers_override
                .unwrap_or(cfg.runtime.compute_workers);
            let pin_cpus = cfg.runtime.compute_pin_cpus.clone();
            let pin_hook: Option<Arc<dyn Fn(usize) + Send + Sync>> = (!pin_cpus.is_empty()).then(
                || {
                    Arc::new(move |idx: usize| {
                        if let Some(&cpu) = pin_cpus.get(idx)
                            && let Err(err) = pin_current_thread(cpu)
                        {
                            warn!(worker = idx, cpu, error = %err, "failed pinning compute worker CPU");
                        }
                    }) as Arc<dyn Fn(usize) + Send + Sync>
                },
            );
            ComputePool::with_worker_start_hook(
                ComputePoolConfig {
                    workers,
                    min_batch: cfg.runtime.parallel_min_batch,
                    spin_window: Duration::from_micros(cfg.runtime.compute_spin_us),
                    thread_name_prefix: "carlo-compute".to_owned(),
                },
                pin_hook,
            )
        };
        let compute_workers_active = compute_pool.num_workers();
        let initial_in_flight = self.initial_in_flight;
        let cfg_core = Arc::clone(&cfg);
        let telemetry_core = Arc::clone(&telemetry);
        let quiet_core = Arc::clone(&quiet_window);
        let quiet_notify_core = Arc::clone(&quiet_window_notify);
        let issued_price_seq = Arc::new(AtomicU16::new(0));
        let issued_price_seq_core = Arc::clone(&issued_price_seq);
        let maker_shutdown_acked = Arc::new(AtomicBool::new(false));
        let maker_shutdown_acked_core = Arc::clone(&maker_shutdown_acked);
        let core_exited = Arc::new(AtomicBool::new(false));
        let core_exited_core = Arc::clone(&core_exited);
        let shutdown_ack_notify = Arc::new(Notify::new());
        let shutdown_ack_notify_core = Arc::clone(&shutdown_ack_notify);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<()>>();
        let (start_tx, start_rx) = std::sync::mpsc::sync_channel::<bool>(1);
        stop_guard.start_tx = Some(start_tx);

        info!(
            chain_feed = feed_name,
            shadow_mode = %shadow_mode,
            pin_cpu = ?pin_cpu,
            busy_poll,
            broadcast_workers = cfg.runtime.broadcast_workers,
            compute_workers = compute_workers_active,
            "starting Carlo Core OS thread"
        );

        let core_thread = std::thread::Builder::new()
            .name("carlo-core".to_owned())
            .spawn(move || -> Result<()> {
                let _core_exit_guard = CoreExitNotifyGuard {
                    exited: core_exited_core,
                    notify: Arc::clone(&shutdown_ack_notify_core),
                };
                let mut last_quiet = false;
                type CoreInit<St> = (EngineCore<St>, Option<Box<dyn InlineEventProcessor>>);
                let init_res = (|| -> Result<CoreInit<S>> {
                    let now = Instant::now();
                    let mut world = WorldState::new(
                        Arc::clone(&cfg_core),
                        shadow_mode,
                        seeded_pool,
                        feed_caps,
                        Some(telemetry_core),
                        now,
                        unix_now_ns(),
                    )?;
                    world.prop_amm_bootstrap = prop_amm_bootstrap;
                    world.venues = venue_store.map(|v| v.with_compute_pool(compute_pool.clone()));
                    world.compute = compute_pool;
                    let inline_proc = match inline_factory {
                        Some(f) => Some(f(&mut world)?),
                        None => None,
                    };
                    let strategy = strategy_factory(&cfg_core, shadow_mode)?;
                    // Pin `carlo-core` AFTER `inline_factory` and `strategy_factory` so any helper
                    // threads they spawn (e.g. sharded signal workers without explicit
                    // `signal_pin_cpus`) inherit the process affinity mask instead of colliding on
                    // Core's dedicated single CPU.
                    if let Some(cpu) = pin_cpu {
                        pin_current_thread(cpu)?;
                        info!(cpu, "pinned carlo-core OS thread");
                    }
                    let mut core = EngineCore::new(world, strategy)
                        .with_venue_mid_block_tx_logs(venue_mid_block_tx_logs)
                        .with_issued_price_seq_tracker(issued_price_seq_core);
                    if !initial_in_flight.is_empty() {
                        core.restore_in_flight(initial_in_flight)?;
                    }
                    core.seed_initial_state(initial_head, initial_snap)
                        .map_err(|e| anyhow!(e))?;
                    if let Some(schedules) = initial_xstock_schedules {
                        core.world
                            .xstock_multipliers
                            .seed_rpc_schedules(&schedules);
                    }
                    sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                    Ok((core, inline_proc))
                })();

                let (mut core, mut inline_proc) = match init_res {
                    Ok(pair) => {
                        let _ = ready_tx.send(Ok(()));
                        pair
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        let _ = ready_tx.send(Err(anyhow!(msg)));
                        broadcaster.shutdown();
                        return Err(err);
                    }
                };

                // Hold event execution until required startup hooks (`on_started` /
                // `with_on_started_ctx`) succeed; if startup fails, abort cleanly before trading!
                match start_rx.recv() {
                    Ok(true) => {}
                    _ => {
                        broadcaster.shutdown();
                        return Ok(());
                    }
                }

                let mut cmds_buf: Vec<Command> = Vec::with_capacity(16);
                let mut depth_events_buf: Vec<Event> = Vec::new();
                let mut last_timer = Instant::now();
                let fallback_tick = Duration::from_millis(cfg_core.runtime.idle_tick_ms);

                while !stop_flag_c.load(Ordering::Acquire) {
                    // 1. Drain up to `max_drain` queued events (outcomes -> high -> normal),
                    //    coalescing bursts of normal-lane `Event::SignalsUpdated` (up to
                    //    `max_coalesce`) into one strategy pass while flushing immediately before
                    //    any non-signal or high-priority event.
                    let mut drained = 0usize;
                    let mut coalesced_sig_dirty = 0usize;
                    let mut coalesced_sig_events = 0usize;
                    let mut coalesced_sig_at = Instant::now();
                    let mut coalesced_sig_unix_ns = 0u64;
                    while drained < max_drain && !stop_flag_c.load(Ordering::Acquire) {
                        let (ev, is_high) = match event_rx.try_recv_with_priority() {
                            Ok((Event::Wake, _)) => continue,
                            Ok(pair) => pair,
                            Err(TryRecvError::Empty) => break,
                            Err(TryRecvError::Disconnected) => {
                                stop_flag_c.store(true, Ordering::Release);
                                break;
                            }
                        };
                        if stop_flag_c.load(Ordering::Acquire) {
                            break;
                        }
                        drained += 1;
                        let now_inst = Instant::now();
                        let now_u = unix_now_ns();
                        let ev_to_step = if matches!(ev, Event::BeginMakerShutdown) {
                            Some(ev)
                        } else if let Some(proc) = inline_proc.as_mut() {
                            core.world.now = now_inst;
                            core.world.now_unix_ns = now_u;
                            core.world.signals.set_clock_unix_ns(now_u);
                            proc.preprocess(&mut core.world, ev)
                        } else {
                            Some(ev)
                        };
                        if let Some(ev_step) = ev_to_step {
                            if !is_high
                                && let Event::SignalsUpdated { dirty_count, .. } = ev_step
                            {
                                coalesced_sig_dirty = coalesced_sig_dirty.saturating_add(dirty_count);
                                coalesced_sig_events += 1;
                                coalesced_sig_at = now_inst;
                                coalesced_sig_unix_ns = now_u;
                                if coalesced_sig_events < max_coalesce {
                                    continue;
                                }
                                let generation = core.world.signals.generation();
                                let dirty = coalesced_sig_dirty;
                                coalesced_sig_dirty = 0;
                                coalesced_sig_events = 0;
                                core.step_into(
                                    Event::SignalsUpdated {
                                        generation,
                                        dirty_count: dirty,
                                    },
                                    coalesced_sig_at,
                                    coalesced_sig_unix_ns,
                                    &mut cmds_buf,
                                );
                                sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                                dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                                if let Some(err) = core.fatal_error() {
                                    error!(error = %err, "carlo-core exiting on fail-closed violation");
                                    broadcaster.shutdown();
                                    bail!("{err}");
                                }
                                continue;
                            }
                            if coalesced_sig_dirty > 0 {
                                let generation = core.world.signals.generation();
                                let dirty = coalesced_sig_dirty;
                                coalesced_sig_dirty = 0;
                                coalesced_sig_events = 0;
                                core.step_into(
                                    Event::SignalsUpdated {
                                        generation,
                                        dirty_count: dirty,
                                    },
                                    coalesced_sig_at,
                                    coalesced_sig_unix_ns,
                                    &mut cmds_buf,
                                );
                                sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                                dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                                if let Some(err) = core.fatal_error() {
                                    error!(error = %err, "carlo-core exiting on fail-closed violation");
                                    broadcaster.shutdown();
                                    bail!("{err}");
                                }
                            }
                            let is_begin_shutdown = matches!(ev_step, Event::BeginMakerShutdown);
                            core.step_into(ev_step, now_inst, now_u, &mut cmds_buf);
                            sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                            dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                            if is_begin_shutdown {
                                maker_shutdown_acked_core.store(true, Ordering::Release);
                                shutdown_ack_notify_core.notify_waiters();
                            }
                            if let Some(err) = core.fatal_error() {
                                error!(error = %err, "carlo-core exiting on fail-closed violation");
                                broadcaster.shutdown();
                                bail!("{err}");
                            }
                        }
                    }
                    if coalesced_sig_dirty > 0 && !stop_flag_c.load(Ordering::Acquire) {
                        let generation = core.world.signals.generation();
                        core.step_into(
                            Event::SignalsUpdated {
                                generation,
                                dirty_count: coalesced_sig_dirty,
                            },
                            coalesced_sig_at,
                            coalesced_sig_unix_ns,
                            &mut cmds_buf,
                        );
                        sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                        dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                        if let Some(err) = core.fatal_error() {
                            error!(error = %err, "carlo-core exiting on fail-closed violation");
                            broadcaster.shutdown();
                            bail!("{err}");
                        }
                    }

                    if stop_flag_c.load(Ordering::Acquire) {
                        break;
                    }

                    // 2. Drain zero-alloc direct inline packet ring (coalescing up to `max_coalesce`
                    //    consecutive packets into ONE coherent SignalsUpdated strategy wakeup!).
                    if let Some(proc) = inline_proc.as_mut() {
                        let now_inst = Instant::now();
                        let now_u = unix_now_ns();
                        core.world.now = now_inst;
                        core.world.now_unix_ns = now_u;
                        core.world.signals.set_clock_unix_ns(now_u);
                        let res = proc.poll_direct(&mut core.world, max_coalesce);
                        if res.consumed > 0 {
                            drained += res.consumed;
                        }
                        if res.dirty > 0 {
                            let generation = core.world.signals.generation();
                            core.step_into(
                                Event::SignalsUpdated {
                                    generation,
                                    dirty_count: res.dirty,
                                },
                                now_inst,
                                now_u,
                                &mut cmds_buf,
                            );
                            sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                            dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                            if let Some(err) = core.fatal_error() {
                                broadcaster.shutdown();
                                bail!("{err}");
                            }
                        }
                        if !stop_flag_c.load(Ordering::Acquire) && proc.on_tick(&mut core.world) {
                            let generation = core.world.signals.generation();
                            core.step_into(
                                Event::SignalsUpdated {
                                    generation,
                                    dirty_count: 1,
                                },
                                core.world.now,
                                core.world.now_unix_ns,
                                &mut cmds_buf,
                            );
                            sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                            dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                            if let Some(err) = core.fatal_error() {
                                broadcaster.shutdown();
                                bail!("{err}");
                            }
                        }
                    }

                    if stop_flag_c.load(Ordering::Acquire) {
                        break;
                    }

                    // 2b. Drain bounded latest-state Moose depth mailbox (reset -> withdrawals ->
                    //     anchors/books, with zero Tokio backpressure).
                    if let Some(mb) = moose_depth_mailbox.as_ref() {
                        let depth_n = mb.drain_into(&mut depth_events_buf);
                        if depth_n > 0 {
                            drained += depth_n;
                            let now_inst = Instant::now();
                            let now_u = unix_now_ns();
                            for ev in depth_events_buf.drain(..) {
                                if stop_flag_c.load(Ordering::Acquire) {
                                    break;
                                }
                                let ev_to_step = if let Some(proc) = inline_proc.as_mut() {
                                    core.world.now = now_inst;
                                    core.world.now_unix_ns = now_u;
                                    core.world.signals.set_clock_unix_ns(now_u);
                                    proc.preprocess(&mut core.world, ev)
                                } else {
                                    Some(ev)
                                };
                                if let Some(ev_step) = ev_to_step {
                                    core.step_into(ev_step, now_inst, now_u, &mut cmds_buf);
                                    sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                                    dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                                    if let Some(err) = core.fatal_error() {
                                        error!(error = %err, "carlo-core exiting on fail-closed violation");
                                        broadcaster.shutdown();
                                        bail!("{err}");
                                    }
                                }
                            }
                        }
                    }

                    if stop_flag_c.load(Ordering::Acquire) {
                        break;
                    }

                    // 3. Run Strategy/Core deadline timer when due.
                    let now_tick = Instant::now();
                    let next_dl = earliest_deadline(
                        core.next_deadline(),
                        inline_proc.as_ref().and_then(|p| p.next_deadline()),
                        last_timer + fallback_tick,
                    );
                    if now_tick >= next_dl {
                        last_timer = now_tick;
                        let now_u = unix_now_ns();
                        core.step_into(Event::TimerTick, now_tick, now_u, &mut cmds_buf);
                        sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                        dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                        if let Some(err) = core.fatal_error() {
                            broadcaster.shutdown();
                            bail!("{err}");
                        }
                        continue;
                    }

                    // 4. Wait for the next event or deadline (supporting optional sub-ms timer spin).
                    if drained == 0 {
                        let wait = next_dl.saturating_duration_since(now_tick);
                        if busy_poll || (!spin_before_timer.is_zero() && wait <= spin_before_timer) {
                            std::hint::spin_loop();
                        } else {
                            let sleep_for = wait.saturating_sub(spin_before_timer);
                            if let Some(proc) = inline_proc.as_mut() {
                                proc.arm_wake(true);
                                // Recheck direct ring after arming wake so a packet arriving
                                // between `poll_direct` and `arm_wake(true)` — or a backlog
                                // behind unchanged packets — can NEVER let Core park!
                                let now_inst = Instant::now();
                                let now_u = unix_now_ns();
                                core.world.now = now_inst;
                                core.world.now_unix_ns = now_u;
                                core.world.signals.set_clock_unix_ns(now_u);
                                let res = proc.poll_direct(&mut core.world, max_coalesce);
                                if res.consumed > 0 {
                                    proc.arm_wake(false);
                                    if res.dirty > 0 && !stop_flag_c.load(Ordering::Acquire) {
                                        let generation = core.world.signals.generation();
                                        core.step_into(
                                            Event::SignalsUpdated {
                                                generation,
                                                dirty_count: res.dirty,
                                            },
                                            now_inst,
                                            now_u,
                                            &mut cmds_buf,
                                        );
                                        sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                                        dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                                        if let Some(err) = core.fatal_error() {
                                            broadcaster.shutdown();
                                            bail!("{err}");
                                        }
                                    }
                                    continue;
                                }
                            }
                            if stop_flag_c.load(Ordering::Acquire) {
                                if let Some(proc) = inline_proc.as_ref() {
                                    proc.arm_wake(false);
                                }
                                break;
                            }
                            if moose_depth_mailbox
                                .as_ref()
                                .is_some_and(MooseDepthMailbox::has_pending)
                            {
                                if let Some(proc) = inline_proc.as_ref() {
                                    proc.arm_wake(false);
                                }
                                continue;
                            }
                            let recv_res = event_rx.recv_timeout(sleep_for);
                            if let Some(proc) = inline_proc.as_ref() {
                                proc.arm_wake(false);
                            }
                            if stop_flag_c.load(Ordering::Acquire) {
                                break;
                            }
                            match recv_res {
                                Ok(Event::Wake) => {}
                                Ok(ev) => {
                                    let now_inst = Instant::now();
                                    let now_u = unix_now_ns();
                                    let ev_to_step = if matches!(ev, Event::BeginMakerShutdown) {
                                        Some(ev)
                                    } else if let Some(proc) = inline_proc.as_mut() {
                                        core.world.now = now_inst;
                                        core.world.now_unix_ns = now_u;
                                        core.world.signals.set_clock_unix_ns(now_u);
                                        proc.preprocess(&mut core.world, ev)
                                    } else {
                                        Some(ev)
                                    };
                                    if let Some(ev_step) = ev_to_step {
                                        let is_begin_shutdown =
                                            matches!(ev_step, Event::BeginMakerShutdown);
                                        core.step_into(ev_step, now_inst, now_u, &mut cmds_buf);
                                        sync_quiet_window(&quiet_core, &quiet_notify_core, &mut last_quiet, core.is_quiet_window());
                                        dispatch_commands(&mut cmds_buf, &mut broadcaster, &workers);
                                        if is_begin_shutdown {
                                            maker_shutdown_acked_core.store(true, Ordering::Release);
                                            shutdown_ack_notify_core.notify_waiters();
                                        }
                                        if let Some(err) = core.fatal_error() {
                                            broadcaster.shutdown();
                                            bail!("{err}");
                                        }
                                    }
                                }
                                Err(RecvTimeoutError::Timeout) => {}
                                Err(RecvTimeoutError::Disconnected) => break,
                            }
                        }
                    }
                }

                broadcaster.shutdown();
                Ok(())
            })
            .context("failed spawning carlo-core OS thread")?;

        // Wait for Core initialization before firing optional downstream startup hooks.
        if let Err(err) = ready_rx
            .await
            .context("carlo-core terminated before ready")
            .and_then(|inner| inner)
        {
            stop_guard.trigger();
            let _ = tokio::task::spawn_blocking(move || core_thread.join()).await;
            return Err(err);
        }
        if *shutdown.borrow() || stop_flag.load(Ordering::Acquire) {
            stop_guard.trigger();
            let _ = tokio::task::spawn_blocking(move || core_thread.join()).await;
            return Ok(());
        }
        if let Err(err) = self
            .on_started
            .into_iter()
            .try_for_each(|hook| hook(runtime_ctx.clone()))
        {
            stop_guard.trigger();
            let _ = tokio::task::spawn_blocking(move || core_thread.join()).await;
            return Err(err);
        }
        if *shutdown.borrow() || stop_flag.load(Ordering::Acquire) {
            stop_guard.trigger();
            let _ = tokio::task::spawn_blocking(move || core_thread.join()).await;
            return Ok(());
        }
        if let Some(tx) = stop_guard.start_tx.take() {
            let _ = tx.send(true);
        }

        // Wait for prepare-shutdown (`SIGUSR1` / `RuntimeContext`), full shutdown (`SIGTERM` /
        // `SIGINT` / closed watch), or Core thread exit. When `confirm_on_shutdown` is active,
        // keep Core, ChainFeed, RPC, and TxTransport alive until finalized on-chain Maker disable
        // is confirmed before tearing down.
        let mut ext_prepare_initial_pending =
            ext_prepare_rx.as_ref().is_some_and(|rx| *rx.borrow());
        let join_fut = tokio::task::spawn_blocking(move || core_thread.join());
        tokio::pin!(join_fut);
        let res = loop {
            tokio::select! {
                _ = wait_for_shutdown(&mut shutdown) => {
                    let disable_res = if confirm_on_shutdown && let Some(ctrl) = maker_shutdown_ctrl.as_ref() {
                        let issued_through = halt_core_for_maker_shutdown(
                            &event_tx,
                            &maker_shutdown_acked,
                            &core_exited,
                            &shutdown_ack_notify,
                            &issued_price_seq,
                        )
                        .await;
                        ctrl.confirm_disabled_until_cancelled("shutdown", issued_through, force_cancel.clone()).await.map(|_| ())
                    } else {
                        Ok(())
                    };
                    stop_guard.trigger();
                    let core_res = match join_fut.await {
                        Ok(Ok(res)) => res,
                        Ok(Err(_)) => Err(anyhow!("carlo-core OS thread panicked")),
                        Err(e) => Err(e.into()),
                    };
                    break disable_res.and(core_res);
                }
                _ = wait_for_prepare_signal(
                    &mut internal_prepare_rx,
                    &mut ext_prepare_rx,
                    &mut ext_prepare_initial_pending,
                ) => {
                    let issued_through = halt_core_for_maker_shutdown(
                        &event_tx,
                        &maker_shutdown_acked,
                        &core_exited,
                        &shutdown_ack_notify,
                        &issued_price_seq,
                    )
                    .await;
                    if let Some(ctrl) = maker_shutdown_ctrl.as_ref() {
                        let preparation = ctrl.confirm_disabled_until_cancelled("prepare", issued_through, force_cancel.clone()).await;
                        match preparation {
                            Ok(confirmed) => {
                                info!(
                                    finalized_block = confirmed.finalized_block,
                                    sequence = confirmed.sequence,
                                    "maker prepare-shutdown confirmed; process remains alive for verification until shutdown signal"
                                );
                            }
                            Err(err) => {
                                error!(
                                    error = %err,
                                    "maker prepare-shutdown confirmation failed; process remains alive"
                                );
                            }
                        }
                    } else {
                        info!("maker prepare-shutdown halted Core trading actions (onchain disable not active in this mode)");
                    }
                }
                res = &mut join_fut => {
                    let core_res = match res {
                        Ok(Ok(inner)) => inner,
                        Ok(Err(_)) => Err(anyhow!("carlo-core OS thread panicked")),
                        Err(e) => Err(e.into()),
                    };
                    let disable_res = if confirm_on_shutdown && let Some(ctrl) = maker_shutdown_ctrl.as_ref() {
                        let issued_through = issued_price_seq.load(Ordering::Acquire);
                        ctrl.confirm_disabled_until_cancelled("core-exit", issued_through, force_cancel.clone()).await.map(|_| ())
                    } else {
                        Ok(())
                    };
                    stop_guard.trigger();
                    break match (core_res, disable_res) {
                        (Ok(()), Ok(())) => Ok(()),
                        (Err(e), Ok(())) => Err(e),
                        (Ok(()), Err(d)) => Err(d),
                        (Err(e), Err(d)) => Err(anyhow!("{e}; additionally maker disable failed: {d}")),
                    };
                }
            }
        };
        stop_guard.trigger();
        res
    }
}

/// Sends `Event::BeginMakerShutdown` on Core's high-priority lane and awaits Core's
/// acknowledgement (after `TxBroadcaster::bump_epoch` has run) or Core exit, returning the exact
/// `highest_issued_price_seq` frozen by the barrier.
async fn halt_core_for_maker_shutdown(
    event_tx: &EventSender,
    acked: &Arc<AtomicBool>,
    core_exited: &Arc<AtomicBool>,
    notify: &Arc<Notify>,
    issued_price_seq: &Arc<AtomicU16>,
) -> u16 {
    if !acked.load(Ordering::Acquire) && !core_exited.load(Ordering::Acquire) {
        let _ = event_tx.try_send_high(Event::BeginMakerShutdown);
        loop {
            let notified = notify.notified();
            if acked.load(Ordering::Acquire) || core_exited.load(Ordering::Acquire) {
                break;
            }
            if tokio::time::timeout(Duration::from_millis(50), notified)
                .await
                .is_err()
                && !acked.load(Ordering::Acquire)
                && !core_exited.load(Ordering::Acquire)
            {
                let _ = event_tx.try_send_high(Event::BeginMakerShutdown);
            }
        }
    }
    issued_price_seq.load(Ordering::Acquire)
}

async fn wait_for_prepare_signal(
    internal: &mut watch::Receiver<bool>,
    external: &mut Option<watch::Receiver<bool>>,
    ext_initial_pending: &mut bool,
) {
    if *ext_initial_pending {
        *ext_initial_pending = false;
        return;
    }
    if internal.has_changed().unwrap_or(false) && *internal.borrow_and_update() {
        return;
    }
    if let Some(ext) = external.as_mut()
        && ext.has_changed().unwrap_or(false)
        && *ext.borrow_and_update()
    {
        return;
    }
    tokio::select! {
        _ = async {
            while internal.changed().await.is_ok() {
                if *internal.borrow_and_update() {
                    return;
                }
            }
            std::future::pending::<()>().await;
        } => {}
        _ = async {
            if let Some(ext) = external.as_mut() {
                while ext.changed().await.is_ok() {
                    if *ext.borrow_and_update() {
                        return;
                    }
                }
            }
            std::future::pending::<()>().await;
        } => {}
    }
}

struct CoreExitNotifyGuard {
    exited: Arc<AtomicBool>,
    notify: Arc<Notify>,
}

impl Drop for CoreExitNotifyGuard {
    fn drop(&mut self) {
        self.exited.store(true, Ordering::Release);
        self.notify.notify_waiters();
    }
}

/// Resolves when a shutdown `watch::Receiver<bool>` becomes `true` OR when all senders are dropped
/// (ignoring redundant `false` updates and succeeding immediately if already `true`).
async fn wait_for_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow_and_update() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

/// RAII teardown guard ensuring normal exit, startup failure, or dropped/aborted host futures
/// immediately stop Core's OS thread and every runtime-owned background task.
struct RuntimeStopGuard {
    internal_sd_tx: watch::Sender<bool>,
    stop_flag: Arc<AtomicBool>,
    event_tx: Option<EventSender>,
    start_tx: Option<std::sync::mpsc::SyncSender<bool>>,
}

impl RuntimeStopGuard {
    fn trigger(&mut self) {
        let _ = self.internal_sd_tx.send(true);
        self.stop_flag.store(true, Ordering::Release);
        if let Some(tx) = self.start_tx.take() {
            let _ = tx.send(false);
        }
        if let Some(tx) = &self.event_tx {
            let _ = tx.try_send_high(Event::Wake);
        }
    }
}

impl Drop for RuntimeStopGuard {
    fn drop(&mut self) {
        self.trigger();
    }
}

#[inline]
fn sync_quiet_window(
    flag: &AtomicBool,
    notify: &Notify,
    last_quiet: &mut bool,
    now_quiet: bool,
) {
    if *last_quiet != now_quiet {
        *last_quiet = now_quiet;
        flag.store(now_quiet, Ordering::Release);
        if !now_quiet {
            notify.notify_waiters();
        }
    }
}

fn dispatch_commands(
    cmds: &mut Vec<Command>,
    broadcaster: &mut TxBroadcaster,
    workers: &WorkerActorHandle,
) {
    for cmd in cmds.drain(..) {
        match cmd {
            Command::BumpEpoch(epoch) => broadcaster.bump_epoch(epoch),
            Command::SubmitTx(job) => broadcaster.submit(*job),
            Command::SubmitBatch(batch) => broadcaster.submit_batch(batch),
            other => workers.dispatch(other),
        }
    }
}

#[inline]
fn earliest_deadline(a: Option<Instant>, b: Option<Instant>, fallback: Instant) -> Instant {
    let mut best = fallback;
    if let Some(t) = a {
        best = best.min(t);
    }
    if let Some(t) = b {
        best = best.min(t);
    }
    best
}

fn load_updater_signers(env_var: &str) -> Result<Vec<LocalSigner>> {
    let raw = std::env::var(env_var)
        .with_context(|| format!("missing updater private keys env var '{env_var}'"))?;
    let mut signers = Vec::new();
    for part in raw.split(',') {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        signers.push(LocalSigner::from_hex(trimmed)?);
    }
    if signers.is_empty() {
        bail!("env var '{env_var}' contained no private keys");
    }
    Ok(signers)
}

#[cfg(target_os = "linux")]
pub fn pin_current_thread(cpu: usize) -> Result<()> {
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        libc::CPU_ZERO(&mut set);
        libc::CPU_SET(cpu, &mut set);
        let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
        if rc != 0 {
            bail!(
                "sched_setaffinity(cpu={cpu}) failed: {}",
                std::io::Error::last_os_error()
            );
        }
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
pub fn pin_current_thread(cpu: usize) -> Result<()> {
    warn!(cpu, "CPU pinning is only supported on Linux; continuing unpinned");
    Ok(())
}

#[cfg(test)]
mod ingress_tests {
    use super::*;

    fn rate(key: &str, valid: bool) -> SignalDelta {
        SignalDelta::MarketRate {
            key: key.into(),
            rate: 1.,
            valid,
            source_timestamp_ns: None,
        }
    }

    #[tokio::test]
    async fn delayed_priority_batch_filters_superseded_members_in_place() {
        let (tx, mut rx) = event_channel(64);
        for _ in 0..tx.high_tx.capacity().unwrap() {
            assert!(tx.try_send_high(Event::Wake));
        }
        let batch = tx.deliver_signal(SignalDelta::Batch(vec![
            rate("a", true),
            rate("b", false),
            SignalDelta::ValuationBatch(vec![
                ("a".into(), 10., true, None),
                ("c".into(), 0., false, None),
            ]),
            SignalDelta::ClearSideControl { key: "d".into() },
        ]));
        tokio::pin!(batch);
        tokio::select! {
            biased;
            _ = &mut batch => panic!("priority queue is full"),
            _ = std::future::ready(()) => {}
        }
        assert!(matches!(rx.try_recv(), Ok(Event::Wake)));
        assert!(tx.try_send(Event::SignalDelta(SignalDelta::Batch(vec![
            rate("a", false),
            SignalDelta::Valuation {
                key: "a".into(),
                price_usd: 0.,
                valid: false,
                source_timestamp_ns: None
            },
        ]))));
        assert!(matches!(rx.try_recv(), Ok(Event::Wake)));
        assert!(batch.await);
        let mut delivered = std::iter::from_fn(|| rx.try_recv().ok()).filter_map(|ev| match ev {
            Event::SignalDelta(SignalDelta::Batch(items)) => Some(items),
            _ => None,
        });
        assert_eq!(delivered.next().unwrap().len(), 2);
        let late = delivered.next().unwrap();
        assert!(matches!(&late[..], [
            SignalDelta::MarketRate { key, valid: false, .. },
            SignalDelta::ValuationBatch(items),
            SignalDelta::ClearSideControl { key: cleared },
        ] if key == "b" && matches!(&items[..], [(k, _, false, _)] if k == "c") && cleared == "d"));
        assert!(delivered.next().is_none());
        assert!(!rx.has_pending());
    }

    #[tokio::test]
    async fn invalidation_precedes_deferred_recovery_on_both_paths() {
        for overflow in [false, true] {
            let (tx, mut rx) = event_channel(64);
            if overflow {
                for _ in 0..64 {
                    assert!(tx.try_send(Event::TimerTick));
                }
            } else {
                // Give the normal queue a fairness turn ahead of the invalidation.
                for _ in 0..32 {
                    assert!(tx.try_send_high(Event::Wake));
                }
            }
            assert!(tx.deliver_signal(rate("a", false)).await);
            assert!(tx.deliver_signal(rate("a", true)).await);
            let mut seen = vec![];
            while let Ok(ev) = rx.try_recv() {
                if let Event::SignalDelta(SignalDelta::MarketRate { valid, .. }) = ev {
                    seen.push(valid);
                }
            }
            assert_eq!(seen, [false, true]);
            assert!(!rx.has_pending());
        }
    }

    #[tokio::test]
    async fn overflow_merge_owns_one_pending_batch_until_republication() {
        for prefix in [false, true] {
            let (tx, mut rx) = event_channel(64);
            for _ in 0..64 {
                assert!(tx.try_send(Event::TimerTick));
            }
            assert!(tx.deliver_signal(rate("src:A", true)).await);
            // Pause the writer after it has claimed the only batch. A second
            // producer cannot replace it or publish an extra notification.
            assert_eq!(
                tx.overflow_state.swap(OVERFLOW_OWNED, Ordering::AcqRel),
                OVERFLOW_READY
            );
            let held = tx.overflow_rx.try_recv().unwrap();
            assert!(tx.clone().deliver_signal(rate("other", true)).await);
            assert_eq!(tx.dropped_count(), 1);
            while rx.try_recv().is_ok() {}
            assert!(rx.has_pending());
            let invalidation = if prefix {
                SignalDelta::InvalidateSourcePrefix {
                    prefix: "src:".into(),
                }
            } else {
                rate("src:A", false)
            };
            assert!(tx.try_send(Event::SignalDelta(invalidation)));
            assert!(rx.try_recv().is_ok());
            for i in 0..65 {
                assert!(tx.try_send(Event::SignalDelta(rate(&format!("k{i}"), false))));
                assert!(rx.try_recv().is_ok());
            }
            assert!(tx.overflow_tx.try_send(held).is_ok());
            tx.overflow_state.store(OVERFLOW_READY, Ordering::Release);
            assert!(matches!(rx.try_recv(), Ok(Event::Wake)));
            assert!(!rx.has_pending());
            assert!(tx.deliver_signal(rate("src:A", true)).await);
            assert!(matches!(
                rx.try_recv(),
                Ok(Event::SignalDelta(SignalDelta::MarketRate {
                    valid: true,
                    ..
                }))
            ));
        }
    }

    #[tokio::test]
    async fn saturated_routine_samples_leave_priority_open_for_shutdown() {
        let (tx, mut rx) = event_channel(64);
        for _ in 0..64 {
            assert!(tx.try_send(Event::TimerTick));
        }
        assert!(tx.deliver_signal(rate("a", true)).await);
        assert!(tx.try_send_high(Event::BeginMakerShutdown));
        for _ in 0..255 {
            assert!(tx.try_send_high(Event::Wake));
        }
        assert!(tx.deliver_signal(rate("b", true)).await);
        assert!(matches!(rx.try_recv(), Ok(Event::BeginMakerShutdown)));
    }

    #[tokio::test]
    async fn full_priority_send_can_be_cancelled_by_session_shutdown() {
        let (tx, mut rx) = event_channel(64);
        for _ in 0..256 {
            assert!(tx.try_send_high(Event::Wake));
        }
        let (stop, mut shutdown) = watch::channel(false);
        let listener = async {
            tokio::select! {
                biased;
                _=shutdown.wait_for(|value|*value)=>{},
                _=tx.deliver_signal(rate("halt",false))=>panic!("full priority lane"),
            }
        };
        tokio::join!(listener, async {
            tokio::task::yield_now().await;
            stop.send(true).unwrap();
        });
        while rx.try_recv().is_ok() {}
        assert!(!rx.has_pending());
    }

    #[test]
    fn priority_order_is_independent_of_post_send_accounting() {
        let (tx, mut rx) = event_channel(64);
        let halt = || {
            Event::SignalDelta(SignalDelta::SideControl {
                key: "a".into(),
                bid: false,
                ask: false,
                valid: true,
                source_timestamp_ns: None,
            })
        };
        tx.high_tx.try_send(tx.wrap(halt())).ok().unwrap();
        assert!(rx.try_recv().is_ok());
        for _ in 0..31 {
            assert!(tx.try_send_high(Event::Wake));
            assert!(rx.try_recv().is_ok());
        }
        assert!(tx.try_send_high(halt()));
        assert!(tx.try_send(Event::SignalDelta(rate("a", true))));
        assert!(matches!(
            rx.try_recv(),
            Ok(Event::SignalDelta(SignalDelta::SideControl { .. }))
        ));
        tx.enqueued.fetch_add(1, Ordering::Release);
        assert!(matches!(
            rx.try_recv(),
            Ok(Event::SignalDelta(SignalDelta::MarketRate { .. }))
        ));
        assert!(!rx.has_pending());
    }

    #[tokio::test]
    async fn invalid_runtime_budgets_fail_before_workers_start() {
        let path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        for field in ["max_events_per_turn", "head_poll_ms"] {
            let mut cfg = BotConfig::load_with_options(&path, true).unwrap();
            if field == "max_events_per_turn" {
                cfg.runtime.max_events_per_turn = 0;
            } else {
                cfg.chain.head_poll_ms = 0;
            }
            let (_sender, stop) = watch::channel(false);
            let err = RuntimeBuilder::standard(cfg, Some(ShadowMode::Off))
                .run(stop)
                .await
                .unwrap_err();
            assert!(err.to_string().contains(field), "{err}");
        }
        assert!(
            RpcPollingChainFeed::new(RpcClient::new(vec!["http://localhost".into()]).unwrap(), 0)
                .is_err()
        );
    }

    #[tokio::test]
    async fn event_sender_async_backpressure_wakes_on_drain_and_receiver_drop() {
        // Runs on a single-threaded Tokio runtime: blocking `send()` here would deadlock the test!
        let (tx, mut rx) = event_channel(64);
        let high_cap = tx.high_tx.capacity().unwrap();
        let normal_cap = tx.normal_tx.capacity().unwrap();

        // 1. Saturate normal lane and verify `send_async` parks cleanly and wakes on drain.
        for _ in 0..normal_cap {
            assert!(tx.try_send(Event::TimerTick));
        }
        let tx_norm = tx.clone();
        let norm_task = tokio::spawn(async move { tx_norm.send_async(Event::TimerTick).await });
        tokio::task::yield_now().await;
        assert!(!norm_task.is_finished(), "send_async must wait under backpressure");
        assert!(matches!(rx.try_recv(), Ok(Event::TimerTick)));
        let delivered = tokio::time::timeout(Duration::from_secs(1), norm_task)
            .await
            .expect("send_async must wake once consumer frees capacity")
            .unwrap();
        assert!(delivered);

        // Drain normal lane cleanly.
        while rx.try_recv().is_ok() {}

        // 2. Saturate high lane and verify `send_high_async` wakes immediately when consumer drops.
        for _ in 0..high_cap {
            assert!(tx.try_send_high(Event::Wake));
        }
        let tx_high = tx.clone();
        let high_task = tokio::spawn(async move { tx_high.send_high_async(Event::Wake).await });
        tokio::task::yield_now().await;
        assert!(!high_task.is_finished(), "send_high_async must wait under backpressure");
        drop(rx);
        let delivered_after_drop = tokio::time::timeout(Duration::from_secs(1), high_task)
            .await
            .expect("dropping EventReceiver must wake parked async senders")
            .unwrap();
        assert!(!delivered_after_drop);
    }
}
