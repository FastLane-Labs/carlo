//! Ultra-low-latency market-data & `SignalGraph` worker loop.
//!
//! Runs Monte's non-`Send` `MarketDataEngine` + `VenueEventLoop` on a dedicated (optionally
//! CPU-pinned and busy-polled) OS thread, publishing dirty watched valuations and auxiliary
//! signals straight into lock-free atomic seqlock slots with zero hot-path allocations.

use crate::feed_guard::{
    FeedSequences, FeedSilence, is_unexpected_snapshot, update_feed_age,
    without_seeded_recorder_snapshots,
};
use anyhow::{Result, anyhow};
use monte_config::StrategyConfig;
use monte_core::{InstrumentId, SignalId};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataEngine, MarketDataPacket,
    VenueEventLoop,
};
use monte_market_data::live_consume::{NatsClient, parse_market_data_envelope};
use monte_signals::{SignalNotification, SignalRegistry, SignalSnapshot};
use prop_amm_bot::state::{
    AuxSignalSlot, AuxSignalStore, ValuationSlot, ValuationStore, monotonic_now_ns, unix_now_ns,
};
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tracing::{info, warn};

/// Heartbeat cadence for refreshing healthy quiet signals' monotonic timestamps.
pub(crate) const VALUATION_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(250);
pub(crate) const MAX_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(50);
/// Upper bound on direct packets drained in one loop iteration so a hot CEX feed can never
/// starve `TimeClock` ticks, feed-silence checks, or the 250 ms full freshness refresh.
const MAX_DIRECT_DRAIN_PER_TURN: usize = 256;

/// Callback invoked inline on the `monte-signal-graph` OS thread whenever any signal updates.
///
/// Arguments: `(&signal_id, signal_index, &snapshot, rx_unix_ns)`.
/// Must remain non-blocking and lock-free (e.g. atomic writes or lock-free ring buffer).
pub type SignalObserver =
    Arc<dyn Fn(&SignalId, usize, &SignalSnapshot, u64) + Send + Sync + 'static>;

/// Callback invoked ONCE per completed signal flush batch on the `monte-signal-graph` OS thread
/// AFTER all dirty valuations and auxiliary signals from the same market-data generation have
/// been committed to their stores.
///
/// Arguments: `(generation, rx_unix_ns)`. Downstream modules can use this boundary to observe a
/// consistent cross-store snapshot of valuations and auxiliary signals with zero overhead when unset.
pub type BatchFlushObserver = Arc<dyn Fn(u64, u64) + Send + Sync + 'static>;

/// A market-data packet injected directly into the in-process Monte `MarketDataEngine`,
/// bypassing the NATS TCP/JSON broker hop (e.g. from direct in-process CEX WebSockets or
/// an in-process Monad execution-events listener).
#[derive(Clone, Debug)]
pub struct DirectMarketPacket {
    pub packet: MarketDataPacket,
    /// Optional UNIX receipt timestamp in nanoseconds (defaults to current wall-clock time).
    pub received_ns: Option<u64>,
    /// Optional explicit stale flag override (if `None`, staleness is computed from packet age).
    pub stale_override: Option<bool>,
}

/// Non-blocking sender for injecting [`DirectMarketPacket`]s straight into the in-process
/// `monte-signal-graph` thread with zero NATS serialization latency.
#[derive(Clone)]
pub struct DirectPacketSender {
    tx: SyncSender<DirectMarketPacket>,
    /// Monotonic enqueue counter used with the single consumer's `dequeued` counter for
    /// race-free `has_pending()` detection during busy-poll loops.
    enqueued: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

impl DirectPacketSender {
    /// Enqueues a packet without blocking the caller (e.g. a CEX WebSocket reader thread).
    /// Returns `true` if queued, or `false` if the bounded ring is full (incrementing `dropped_count()`).
    #[inline]
    pub fn try_send(&self, msg: DirectMarketPacket) -> bool {
        match self.tx.try_send(msg) {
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

    /// Convenience wrapper sending a bare [`MarketDataPacket`] stamped with current receipt time.
    #[inline]
    pub fn try_send_packet(&self, packet: MarketDataPacket) -> bool {
        self.try_send(DirectMarketPacket {
            packet,
            received_ns: None,
            stale_override: None,
        })
    }

    /// Total packets dropped due to full queue or shutdown.
    #[inline]
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

pub(crate) struct DirectPacketReceiver {
    rx: Receiver<DirectMarketPacket>,
    enqueued: Arc<AtomicU64>,
    dequeued: u64,
}

impl DirectPacketReceiver {
    #[inline]
    pub(crate) fn has_pending(&self) -> bool {
        self.enqueued.load(Ordering::Acquire) != self.dequeued
    }

    #[inline]
    pub(crate) fn try_recv(&mut self) -> Result<DirectMarketPacket, TryRecvError> {
        let res = self.rx.try_recv();
        if res.is_ok() {
            self.dequeued = self.dequeued.wrapping_add(1);
        }
        res
    }

    #[inline]
    pub(crate) fn recv_timeout(
        &mut self,
        timeout: Duration,
    ) -> Result<DirectMarketPacket, mpsc::RecvTimeoutError> {
        let res = self.rx.recv_timeout(timeout);
        if res.is_ok() {
            self.dequeued = self.dequeued.wrapping_add(1);
        }
        res
    }
}

pub(crate) fn direct_packet_channel(capacity: usize) -> (DirectPacketSender, DirectPacketReceiver) {
    let (tx, rx) = mpsc::sync_channel(capacity.max(64));
    let enqueued = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    (
        DirectPacketSender {
            tx,
            enqueued: enqueued.clone(),
            dropped,
        },
        DirectPacketReceiver {
            rx,
            enqueued,
            dequeued: 0,
        },
    )
}

#[derive(Clone)]
pub(crate) struct WatchedValuationSlot {
    pub(crate) signal_index: Option<usize>,
    pub(crate) slots: Vec<ValuationSlot>,
    pub(crate) required_feeds: Vec<InstrumentId>,
}

#[derive(Clone)]
pub(crate) struct WatchedAuxSlot {
    pub(crate) signal_index: Option<usize>,
    pub(crate) slot: AuxSignalSlot,
    pub(crate) required_feeds: Vec<InstrumentId>,
}

/// Reusable, zero-allocation dirty tracker populated by `InProcessEventHandler` during each packet
/// or clock tick so steady-state sync touches ONLY signals that actually changed.
pub(crate) struct DirtySignalTracker {
    id_to_index: HashMap<SignalId, usize>,
    index_to_id: Vec<SignalId>,
    sig_to_val_entry: Vec<Option<usize>>,
    sig_to_aux_entry: Vec<Option<usize>>,
    dirty_val_flags: Vec<bool>,
    dirty_val_indices: Vec<usize>,
    dirty_aux_flags: Vec<bool>,
    dirty_aux_indices: Vec<usize>,
    dirty_obs_flags: Vec<bool>,
    dirty_obs_indices: Vec<usize>,
    track_observer: bool,
}

impl DirtySignalTracker {
    pub(crate) fn new(
        strategy_cfg: &StrategyConfig,
        engine: &MarketDataEngine,
        watched_vals: &[WatchedValuationSlot],
        watched_aux: &[WatchedAuxSlot],
        track_observer: bool,
    ) -> Self {
        let mut id_to_index = HashMap::with_capacity(strategy_cfg.signals.len());
        let mut max_idx = 0usize;
        for sig in &strategy_cfg.signals {
            if let Some(id) = sig.id.as_ref()
                && let Some(idx) = engine.signal_index(id)
            {
                id_to_index.insert(id.clone(), idx);
                max_idx = max_idx.max(idx + 1);
            }
        }
        let mut index_to_id = vec![SignalId::from(""); max_idx];
        for (id, &idx) in &id_to_index {
            index_to_id[idx] = id.clone();
        }
        let mut sig_to_val_entry = vec![None; max_idx];
        for (entry_idx, w) in watched_vals.iter().enumerate() {
            if let Some(sig_idx) = w.signal_index
                && sig_idx < max_idx
            {
                sig_to_val_entry[sig_idx] = Some(entry_idx);
            }
        }
        let mut sig_to_aux_entry = vec![None; max_idx];
        for (entry_idx, w) in watched_aux.iter().enumerate() {
            if let Some(sig_idx) = w.signal_index
                && sig_idx < max_idx
            {
                sig_to_aux_entry[sig_idx] = Some(entry_idx);
            }
        }
        Self {
            id_to_index,
            index_to_id,
            sig_to_val_entry,
            sig_to_aux_entry,
            dirty_val_flags: vec![false; watched_vals.len()],
            dirty_val_indices: Vec::with_capacity(watched_vals.len()),
            dirty_aux_flags: vec![false; watched_aux.len()],
            dirty_aux_indices: Vec::with_capacity(watched_aux.len()),
            dirty_obs_flags: if track_observer {
                vec![false; max_idx]
            } else {
                Vec::new()
            },
            dirty_obs_indices: if track_observer {
                Vec::with_capacity(max_idx)
            } else {
                Vec::new()
            },
            track_observer,
        }
    }

    #[inline]
    pub(crate) fn record_notifications(&mut self, notifications: &[SignalNotification]) {
        for n in notifications {
            let Some(&sig_idx) = self.id_to_index.get(&n.id) else {
                continue;
            };
            if let Some(val_idx) = self.sig_to_val_entry[sig_idx]
                && !self.dirty_val_flags[val_idx]
            {
                self.dirty_val_flags[val_idx] = true;
                self.dirty_val_indices.push(val_idx);
            }
            if let Some(aux_idx) = self.sig_to_aux_entry[sig_idx]
                && !self.dirty_aux_flags[aux_idx]
            {
                self.dirty_aux_flags[aux_idx] = true;
                self.dirty_aux_indices.push(aux_idx);
            }
            if self.track_observer && !self.dirty_obs_flags[sig_idx] {
                self.dirty_obs_flags[sig_idx] = true;
                self.dirty_obs_indices.push(sig_idx);
            }
        }
    }

    #[inline]
    pub(crate) fn clear(&mut self) {
        for &idx in &self.dirty_val_indices {
            self.dirty_val_flags[idx] = false;
        }
        self.dirty_val_indices.clear();
        for &idx in &self.dirty_aux_indices {
            self.dirty_aux_flags[idx] = false;
        }
        self.dirty_aux_indices.clear();
        if self.track_observer {
            for &idx in &self.dirty_obs_indices {
                self.dirty_obs_flags[idx] = false;
            }
            self.dirty_obs_indices.clear();
        }
    }
}

pub(crate) struct InProcessEventHandler<'a> {
    pub(crate) engine: &'a mut MarketDataEngine,
    pub(crate) dirty: &'a mut DirtySignalTracker,
}

impl EventLoopHandler for InProcessEventHandler<'_> {
    type Error = Infallible;

    fn on_clock_tick(&mut self, tick: ClockTick) -> std::result::Result<(), Self::Error> {
        let ts_ns = self.engine.set_live_now_ns(tick.timestamp_ns);
        if tick.has_time_clock() {
            let n1 = self
                .engine
                .on_time_clock(ts_ns, &tick.time_clock_intervals_ns);
            self.dirty.record_notifications(&n1);
            let n2 = self.engine.on_time_clock_cleanup();
            self.dirty.record_notifications(&n2);
        }
        Ok(())
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> std::result::Result<(), Self::Error> {
        let n1 = self.engine.on_packet_signal_notifications(packet);
        self.dirty.record_notifications(&n1);
        let n2 = self.engine.on_before_end_of_packet();
        self.dirty.record_notifications(&n2);
        let n3 = self.engine.on_after_packet();
        self.dirty.record_notifications(&n3);
        Ok(())
    }
}

#[inline]
fn sync_one_valuation(
    engine: &MarketDataEngine,
    w: &WatchedValuationSlot,
    now_mono_ns: u64,
    now_unix_ns: u64,
) -> bool {
    let feeds_ok = w
        .required_feeds
        .iter()
        .all(|inst| engine.feed_is_valid(inst));
    if !feeds_ok {
        let mut changed = false;
        for slot in &w.slots {
            changed |= slot.invalidate_silent(now_mono_ns);
        }
        return changed;
    }
    let snap_opt = w
        .signal_index
        .and_then(|idx| engine.signal_snapshot_by_index(idx));
    match snap_opt {
        Some(snap) if snap.is_valid => {
            if let Some(px) = snap.value.as_f64().filter(|p| p.is_finite() && *p > 0.0) {
                let mut changed = false;
                for slot in &w.slots {
                    changed |= slot.write_silent(px, true, now_mono_ns, Some(now_unix_ns));
                }
                changed
            } else {
                let mut changed = false;
                for slot in &w.slots {
                    changed |= slot.invalidate_silent(now_mono_ns);
                }
                changed
            }
        }
        _ => {
            let mut changed = false;
            for slot in &w.slots {
                changed |= slot.invalidate_silent(now_mono_ns);
            }
            changed
        }
    }
}

#[inline]
fn sync_one_aux(
    engine: &MarketDataEngine,
    w: &WatchedAuxSlot,
    now_mono_ns: u64,
    now_unix_ns: u64,
) -> bool {
    let feeds_ok = w
        .required_feeds
        .iter()
        .all(|inst| engine.feed_is_valid(inst));
    if !feeds_ok {
        return w.slot.invalidate_silent(now_mono_ns);
    }
    let snap_opt = w
        .signal_index
        .and_then(|idx| engine.signal_snapshot_by_index(idx));
    match snap_opt {
        Some(snap) if snap.is_valid => {
            if let Some(v) = snap.value.as_f64().filter(|x| x.is_finite()) {
                w.slot.write_silent(v, true, now_mono_ns, Some(now_unix_ns))
            } else {
                w.slot.invalidate_silent(now_mono_ns)
            }
        }
        _ => w.slot.invalidate_silent(now_mono_ns),
    }
}

/// Synchronizes either ONLY dirty watched signals (steady-state hot path) or ALL watched signals
/// (on startup, feed validity transition, or quiet-market heartbeat) via lock-free atomic seqlock
/// slots, returning `(any_val_changed, any_aux_changed)`.
#[allow(clippy::too_many_arguments)]
fn flush_signals_inner(
    engine: &MarketDataEngine,
    watched_vals: &[WatchedValuationSlot],
    watched_aux: &[WatchedAuxSlot],
    dirty: &mut DirtySignalTracker,
    observer: Option<&SignalObserver>,
    sync_all: bool,
    now_unix_ns: u64,
) -> (bool, bool) {
    let now_mono_ns = monotonic_now_ns();
    let mut any_val_changed = false;
    let mut any_aux_changed = false;

    if sync_all {
        for w in watched_vals {
            any_val_changed |= sync_one_valuation(engine, w, now_mono_ns, now_unix_ns);
        }
        for w in watched_aux {
            any_aux_changed |= sync_one_aux(engine, w, now_mono_ns, now_unix_ns);
        }
    } else {
        for &entry_idx in &dirty.dirty_val_indices {
            any_val_changed |=
                sync_one_valuation(engine, &watched_vals[entry_idx], now_mono_ns, now_unix_ns);
        }
        for &entry_idx in &dirty.dirty_aux_indices {
            any_aux_changed |=
                sync_one_aux(engine, &watched_aux[entry_idx], now_mono_ns, now_unix_ns);
        }
    }

    if let Some(obs) = observer {
        for &sig_idx in &dirty.dirty_obs_indices {
            if let Some(snap) = engine.signal_snapshot_by_index(sig_idx) {
                obs(&dirty.index_to_id[sig_idx], sig_idx, snap, now_unix_ns);
            }
        }
    }

    dirty.clear();
    (any_val_changed, any_aux_changed)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_signals(
    engine: &MarketDataEngine,
    watched_vals: &[WatchedValuationSlot],
    watched_aux: &[WatchedAuxSlot],
    dirty: &mut DirtySignalTracker,
    valuations: &ValuationStore,
    aux_signals: &AuxSignalStore,
    observer: Option<&SignalObserver>,
    batch_observer: Option<&BatchFlushObserver>,
    flush_generation: &mut u64,
    sync_all: bool,
    now_unix_ns: u64,
) {
    valuations.begin_batch();
    aux_signals.begin_batch();
    let (any_val, any_aux) = flush_signals_inner(
        engine,
        watched_vals,
        watched_aux,
        dirty,
        observer,
        sync_all,
        now_unix_ns,
    );
    valuations.end_batch(any_val);
    aux_signals.end_batch(any_aux);
    if any_val || any_aux || sync_all {
        *flush_generation = flush_generation.wrapping_add(1);
        if let Some(cb) = batch_observer {
            cb(*flush_generation, now_unix_ns);
        }
    }
}

pub(crate) fn pin_current_thread_to_cpu(core: usize) {
    #[cfg(target_os = "linux")]
    {
        // SAFETY: `cpu_set_t` is POD, `CPU_ZERO`/`CPU_SET` operate within bounds, and
        // `sched_setaffinity(0, ...)` targets the calling thread only.
        unsafe {
            let mut set: libc::cpu_set_t = std::mem::zeroed();
            libc::CPU_ZERO(&mut set);
            libc::CPU_SET(core, &mut set);
            let rc = libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
            if rc == 0 {
                info!(cpu_core = core, "pinned monte-signal-graph thread to CPU core");
            } else {
                warn!(
                    cpu_core = core,
                    errno = std::io::Error::last_os_error().raw_os_error(),
                    "failed to pin monte-signal-graph thread to CPU core"
                );
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        warn!(
            cpu_core = core,
            "--pin-cpu is only supported on Linux; continuing unpinned"
        );
    }
}

pub(crate) struct EngineThreadParams {
    pub(crate) strategy_cfg: StrategyConfig,
    pub(crate) registry: SignalRegistry,
    pub(crate) feed_instruments: Vec<InstrumentId>,
    pub(crate) subjects: Vec<String>,
    pub(crate) nats_addr: String,
    pub(crate) disable_nats_market_data: bool,
    pub(crate) watched_signal_keys: Vec<(SignalId, Vec<String>)>,
    pub(crate) extra_watched_signals: Vec<SignalId>,
    pub(crate) valuations: ValuationStore,
    pub(crate) aux_signals: AuxSignalStore,
    pub(crate) signal_observer: Option<SignalObserver>,
    pub(crate) batch_observer: Option<BatchFlushObserver>,
    pub(crate) direct_rx: DirectPacketReceiver,
    pub(crate) stop_flag: Arc<AtomicBool>,
    pub(crate) stale_feed_age_ns: u64,
    pub(crate) per_instrument_silence: BTreeMap<InstrumentId, f64>,
    pub(crate) track_feed_health: bool,
    pub(crate) feed_health: Arc<std::sync::Mutex<BTreeMap<String, bool>>>,
    pub(crate) pin_cpu: Option<usize>,
    pub(crate) busy_poll: bool,
    pub(crate) ready_tx: oneshot::Sender<Result<()>>,
}

/// Processes one direct packet inside an active `valuations`/`aux_signals` batch.
/// Returns `(any_val_changed, any_aux_changed, did_full_sync, rx_ns)`.
#[allow(clippy::too_many_arguments)]
fn apply_one_direct_packet(
    msg: DirectMarketPacket,
    engine: &mut MarketDataEngine,
    event_loop: &mut VenueEventLoop,
    silence: &mut FeedSilence,
    dirty: &mut DirtySignalTracker,
    watched_vals: &[WatchedValuationSlot],
    watched_aux: &[WatchedAuxSlot],
    observer: Option<&SignalObserver>,
    stale_feed_age_ns: u64,
    force_full_sync: bool,
) -> (bool, bool, bool, u64) {
    let rx_ns = engine.set_live_now_ns(msg.received_ns.unwrap_or_else(unix_now_ns));
    let inst = msg.packet.instrument().clone();
    let was_valid = engine.feed_is_valid(&inst);
    silence.heard_direct(engine, &inst, msg.packet.timestamp(), rx_ns);
    let age_changed = if let Some(stale) = msg.stale_override {
        engine.set_feed_stale(&inst, stale)
    } else {
        update_feed_age(engine, &msg.packet, None, rx_ns, stale_feed_age_ns)
    };
    {
        let mut handler = InProcessEventHandler { engine, dirty };
        let _ = event_loop.process_live_packet(msg.packet, rx_ns, &mut handler);
    }
    let valid_flipped = age_changed || (was_valid != engine.feed_is_valid(&inst));
    let sync_all = force_full_sync || valid_flipped;
    let (v, a) = flush_signals_inner(
        engine,
        watched_vals,
        watched_aux,
        dirty,
        observer,
        sync_all,
        rx_ns,
    );
    (v, a, sync_all, rx_ns)
}

pub(crate) type ComputeSignalDepsFn = fn(
    &[monte_config::SignalConfig],
    &[InstrumentId],
    &monte_signals::SignalGraph,
    &SignalRegistry,
) -> HashMap<SignalId, Vec<InstrumentId>>;

pub(crate) fn run_engine_thread(params: EngineThreadParams, compute_deps: ComputeSignalDepsFn) {
    let EngineThreadParams {
        strategy_cfg,
        registry,
        feed_instruments,
        subjects,
        nats_addr,
        disable_nats_market_data,
        watched_signal_keys,
        extra_watched_signals,
        valuations,
        aux_signals,
        signal_observer,
        batch_observer,
        mut direct_rx,
        stop_flag,
        stale_feed_age_ns,
        per_instrument_silence,
        track_feed_health,
        feed_health,
        pin_cpu,
        busy_poll,
        ready_tx,
    } = params;

    if let Some(core) = pin_cpu {
        pin_current_thread_to_cpu(core);
    }

    let clock_config = match EventLoopClockConfig::from_signal_configs(&strategy_cfg.signals) {
        Ok(c) => c,
        Err(err) => {
            let _ = ready_tx.send(Err(anyhow!("failed to build Monte clock config: {err}")));
            return;
        }
    };
    let mut engine = match MarketDataEngine::from_signal_configs_and_feeds(
        &strategy_cfg.signals,
        &strategy_cfg.feeds,
        &registry,
    ) {
        Ok(e) => e,
        Err(err) => {
            let _ = ready_tx.send(Err(anyhow!(
                "failed to build Monte MarketDataEngine: {err:?}"
            )));
            return;
        }
    };
    let feed_deps_map = compute_deps(
        &strategy_cfg.signals,
        &feed_instruments,
        &engine.signal_graph,
        &registry,
    );

    // Pre-resolve every watched valuation & auxiliary signal into O(1) index + lock-free atomic slots.
    let watched_vals: Vec<WatchedValuationSlot> = watched_signal_keys
        .into_iter()
        .map(|(signal_id, valuation_keys)| {
            let signal_index = engine.signal_index(&signal_id);
            let slots = valuation_keys
                .iter()
                .map(|k| {
                    valuations.set_slot_source(k, "monte-inprocess");
                    valuations.register_slot(k)
                })
                .collect();
            let required_feeds = feed_deps_map
                .get(&signal_id)
                .cloned()
                .unwrap_or_else(|| feed_instruments.clone());
            WatchedValuationSlot {
                signal_index,
                slots,
                required_feeds,
            }
        })
        .collect();

    let watched_aux: Vec<WatchedAuxSlot> = extra_watched_signals
        .into_iter()
        .map(|signal_id| {
            let signal_index = engine.signal_index(&signal_id);
            aux_signals.set_slot_source(signal_id.as_str(), "monte-inprocess");
            let slot = aux_signals.register_slot(signal_id.as_str());
            let required_feeds = feed_deps_map
                .get(&signal_id)
                .cloned()
                .unwrap_or_else(|| feed_instruments.clone());
            WatchedAuxSlot {
                signal_index,
                slot,
                required_feeds,
            }
        })
        .collect();

    let mut dirty = DirtySignalTracker::new(
        &strategy_cfg,
        &engine,
        &watched_vals,
        &watched_aux,
        signal_observer.is_some(),
    );

    let mut flush_generation: u64 = 0;

    // Publish any immediately-valid (e.g. Constant / feed-independent) signals before signaling ready.
    flush_signals(
        &engine,
        &watched_vals,
        &watched_aux,
        &mut dirty,
        &valuations,
        &aux_signals,
        signal_observer.as_ref(),
        batch_observer.as_ref(),
        &mut flush_generation,
        true,
        unix_now_ns(),
    );

    let _ = ready_tx.send(Ok(()));

    let mut event_loop = VenueEventLoop::live(clock_config);
    let mut sequences = FeedSequences::default();
    let mut silence = FeedSilence::new(stale_feed_age_ns, &per_instrument_silence);
    // Track the last FULL refresh independently from partial dirty flushes so an active CEX feed
    // can never starve quiet valuations or auxiliary signals past their freshness TTL!
    let mut last_full_refresh = Instant::now();

    let update_doctor_health = |engine: &MarketDataEngine| {
        if track_feed_health && let Ok(mut fh) = feed_health.lock() {
            for inst in &feed_instruments {
                fh.insert(inst.as_str().to_owned(), engine.feed_is_valid(inst));
            }
        }
    };

    // Drains up to `MAX_DIRECT_DRAIN_PER_TURN` queued direct packets (optionally starting with an
    // already-received packet `first_msg`) inside one coherent batch boundary.
    // Returns `(processed_any, did_full_refresh)`.
    let drain_direct_packets = |first_msg: Option<DirectMarketPacket>,
                                direct_rx: &mut DirectPacketReceiver,
                                engine: &mut MarketDataEngine,
                                event_loop: &mut VenueEventLoop,
                                silence: &mut FeedSilence,
                                dirty: &mut DirtySignalTracker,
                                flush_generation: &mut u64,
                                force_full_refresh: bool|
     -> (bool, bool) {
        let mut first = match first_msg {
            Some(m) => Some(m),
            None => match direct_rx.try_recv() {
                Ok(m) => Some(m),
                Err(_) => return (false, false),
            },
        };
        let mut any_val = false;
        let mut any_aux = false;
        let mut did_full = false;
        let mut last_rx_ns = 0u64;
        let mut count = 0usize;

        valuations.begin_batch();
        aux_signals.begin_batch();
        while count < MAX_DIRECT_DRAIN_PER_TURN {
            let msg = match first.take() {
                Some(m) => m,
                None => match direct_rx.try_recv() {
                    Ok(m) => m,
                    Err(_) => break,
                },
            };
            count += 1;
            let (v, a, full, rx_ns) = apply_one_direct_packet(
                msg,
                engine,
                event_loop,
                silence,
                dirty,
                &watched_vals,
                &watched_aux,
                signal_observer.as_ref(),
                stale_feed_age_ns,
                false,
            );
            any_val |= v;
            any_aux |= a;
            did_full |= full;
            last_rx_ns = rx_ns;
        }
        // If a feed validity transition occurred or the 250ms full freshness heartbeat is due,
        // execute one full pass before committing the batch so quiet signals never expire and
        // silence transitions are never dropped on an early `continue`.
        if force_full_refresh && !did_full {
            let (v, a) = flush_signals_inner(
                engine,
                &watched_vals,
                &watched_aux,
                dirty,
                signal_observer.as_ref(),
                true,
                last_rx_ns,
            );
            any_val |= v;
            any_aux |= a;
            did_full = true;
        }
        valuations.end_batch(any_val);
        aux_signals.end_batch(any_aux);
        if any_val || any_aux || did_full {
            *flush_generation = flush_generation.wrapping_add(1);
            if let Some(cb) = batch_observer.as_ref() {
                cb(*flush_generation, last_rx_ns);
            }
        }
        update_doctor_health(engine);
        (true, did_full)
    };

    // Pure direct in-process packet mode (zero NATS TCP hop).
    if disable_nats_market_data {
        info!(
            feeds = feed_instruments.len(),
            watched_signals = watched_vals.len(),
            aux_signals = watched_aux.len(),
            busy_poll,
            "in-process Monte SignalGraph running in direct packet mode (NATS disabled)"
        );
        while !stop_flag.load(Ordering::Relaxed) {
            let now_ns = engine.set_live_now_ns(unix_now_ns());
            let mut state_changed = silence.hold_silent(&mut engine, now_ns);
            let full_due =
                state_changed || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
            let (processed_direct, did_full) = drain_direct_packets(
                None,
                &mut direct_rx,
                &mut engine,
                &mut event_loop,
                &mut silence,
                &mut dirty,
                &mut flush_generation,
                full_due,
            );
            if did_full {
                last_full_refresh = Instant::now();
                state_changed = false;
            }
            if processed_direct {
                continue;
            }
            let clock_due = event_loop
                .next_live_clock_ns()
                .is_some_and(|next| next <= now_ns);
            if clock_due {
                let mut handler = InProcessEventHandler {
                    engine: &mut engine,
                    dirty: &mut dirty,
                };
                let _ = event_loop.process_live_clock(now_ns, &mut handler);
                let do_full =
                    state_changed || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
                flush_signals(
                    &engine,
                    &watched_vals,
                    &watched_aux,
                    &mut dirty,
                    &valuations,
                    &aux_signals,
                    signal_observer.as_ref(),
                    batch_observer.as_ref(),
                    &mut flush_generation,
                    do_full,
                    now_ns,
                );
                if do_full {
                    last_full_refresh = Instant::now();
                }
                continue;
            }
            if state_changed || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL {
                flush_signals(
                    &engine,
                    &watched_vals,
                    &watched_aux,
                    &mut dirty,
                    &valuations,
                    &aux_signals,
                    signal_observer.as_ref(),
                    batch_observer.as_ref(),
                    &mut flush_generation,
                    true,
                    now_ns,
                );
                last_full_refresh = Instant::now();
            }
            if busy_poll {
                std::hint::spin_loop();
            } else {
                let next_wakeup_ns = [event_loop.next_live_clock_ns(), silence.next_check_ns()]
                    .into_iter()
                    .flatten()
                    .min();
                let timeout = match next_wakeup_ns {
                    Some(target_ns) => Duration::from_nanos(target_ns.saturating_sub(now_ns))
                        .clamp(Duration::from_micros(250), MAX_NATS_POLL_TIMEOUT),
                    None => MAX_NATS_POLL_TIMEOUT,
                };
                if let Ok(msg) = direct_rx.recv_timeout(timeout) {
                    let do_full = last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
                    let (_, did_full) = drain_direct_packets(
                        Some(msg),
                        &mut direct_rx,
                        &mut engine,
                        &mut event_loop,
                        &mut silence,
                        &mut dirty,
                        &mut flush_generation,
                        do_full,
                    );
                    if did_full {
                        last_full_refresh = Instant::now();
                    }
                }
            }
        }
        return;
    }

    // Standard NATS (+ optional hybrid DirectPacketSender) loop.
    while !stop_flag.load(Ordering::Relaxed) {
        match NatsClient::connect(&nats_addr, "monte-prop-amm-inprocess", &subjects) {
            Ok(mut client) => {
                info!(
                    addr = %nats_addr,
                    feeds = subjects.len(),
                    watched_signals = watched_vals.len(),
                    aux_signals = watched_aux.len(),
                    busy_poll,
                    "in-process Monte SignalGraph connected to NATS"
                );
                while !stop_flag.load(Ordering::Relaxed) {
                    let now_ns = engine.set_live_now_ns(unix_now_ns());
                    let mut state_changed = false;

                    if silence.hold_silent(&mut engine, now_ns) {
                        state_changed = true;
                    }
                    if sequences.release_expired_holds(&mut engine, now_ns) {
                        state_changed = true;
                    }

                    // Always drain any directly injected in-process packets first.
                    let full_due = state_changed
                        || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
                    let (processed_direct, did_full) = drain_direct_packets(
                        None,
                        &mut direct_rx,
                        &mut engine,
                        &mut event_loop,
                        &mut silence,
                        &mut dirty,
                        &mut flush_generation,
                        full_due,
                    );
                    if did_full {
                        last_full_refresh = Instant::now();
                        state_changed = false;
                    }
                    if processed_direct {
                        continue;
                    }

                    // Fire due TimeClock ticks only once no NATS packet is waiting (packets go first).
                    let clock_due = event_loop
                        .next_live_clock_ns()
                        .is_some_and(|next| next <= now_ns)
                        && !client.has_pending_data().unwrap_or(false);
                    if clock_due {
                        let mut handler = InProcessEventHandler {
                            engine: &mut engine,
                            dirty: &mut dirty,
                        };
                        let _ = event_loop.process_live_clock(now_ns, &mut handler);
                        let do_full = state_changed
                            || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
                        flush_signals(
                            &engine,
                            &watched_vals,
                            &watched_aux,
                            &mut dirty,
                            &valuations,
                            &aux_signals,
                            signal_observer.as_ref(),
                            batch_observer.as_ref(),
                            &mut flush_generation,
                            do_full,
                            now_ns,
                        );
                        if do_full {
                            last_full_refresh = Instant::now();
                        }
                        continue;
                    }

                    if state_changed || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL {
                        flush_signals(
                            &engine,
                            &watched_vals,
                            &watched_aux,
                            &mut dirty,
                            &valuations,
                            &aux_signals,
                            signal_observer.as_ref(),
                            batch_observer.as_ref(),
                            &mut flush_generation,
                            true,
                            now_ns,
                        );
                        last_full_refresh = Instant::now();
                    }

                    let next_wakeup_ns = [
                        event_loop.next_live_clock_ns(),
                        silence.next_check_ns(),
                        sequences.next_release_ns(),
                    ]
                    .into_iter()
                    .flatten()
                    .min();
                    let timeout = match next_wakeup_ns {
                        Some(target_ns) => {
                            let wait_ns = target_ns.saturating_sub(now_ns);
                            Duration::from_nanos(wait_ns)
                                .clamp(Duration::from_millis(1), MAX_NATS_POLL_TIMEOUT)
                        }
                        None => MAX_NATS_POLL_TIMEOUT,
                    };

                    let next_msg = if busy_poll {
                        let deadline = Instant::now() + timeout;
                        client.next_message_busy_poll_until(deadline, || {
                            stop_flag.load(Ordering::Relaxed) || direct_rx.has_pending()
                        })
                    } else {
                        client.next_message_timeout(timeout)
                    };

                    match next_msg {
                        Ok(Some(msg)) => {
                            if let Ok(Some(env)) = parse_market_data_envelope(&msg.payload) {
                                let rx_ns = engine.set_live_now_ns(unix_now_ns());
                                let inst = env.meta.instrument.clone();
                                let was_valid = engine.feed_is_valid(&inst);
                                let mut validity_changed =
                                    sequences.observe(&mut engine, &env.meta, rx_ns);
                                silence.heard_envelope(&engine, &env, rx_ns);
                                if let Some(packet) = env.packet {
                                    let skip_age = !silence.last_envelope_was_new(packet.instrument())
                                        || is_unexpected_snapshot(&packet, &engine);
                                    if !skip_age {
                                        validity_changed |= update_feed_age(
                                            &mut engine,
                                            &packet,
                                            env.meta.event_ts_ns,
                                            rx_ns,
                                            stale_feed_age_ns,
                                        );
                                    }
                                    if let Some(filtered) = without_seeded_recorder_snapshots(
                                        packet,
                                        &engine,
                                        &mut sequences,
                                    ) {
                                        let mut handler = InProcessEventHandler {
                                            engine: &mut engine,
                                            dirty: &mut dirty,
                                        };
                                        let _ = event_loop.process_live_packet(
                                            filtered,
                                            rx_ns,
                                            &mut handler,
                                        );
                                    }
                                }
                                validity_changed |= was_valid != engine.feed_is_valid(&inst);
                                let do_full = validity_changed
                                    || last_full_refresh.elapsed() >= VALUATION_HEARTBEAT_INTERVAL;
                                flush_signals(
                                    &engine,
                                    &watched_vals,
                                    &watched_aux,
                                    &mut dirty,
                                    &valuations,
                                    &aux_signals,
                                    signal_observer.as_ref(),
                                    batch_observer.as_ref(),
                                    &mut flush_generation,
                                    do_full,
                                    rx_ns,
                                );
                                update_doctor_health(&engine);
                                if do_full {
                                    last_full_refresh = Instant::now();
                                }
                            }
                        }
                        Ok(None) => continue,
                        Err(err) => {
                            warn!(
                                error = %err,
                                "Monte NATS read failed; invalidating watched marks and reconnecting"
                            );
                            let now_mono_ns = monotonic_now_ns();
                            let now_unix = unix_now_ns();
                            for inst in &feed_instruments {
                                engine.set_feed_stale(inst, true);
                            }
                            valuations.begin_batch();
                            aux_signals.begin_batch();
                            let mut any_val = false;
                            for w in &watched_vals {
                                for slot in &w.slots {
                                    any_val |= slot.invalidate_silent(now_mono_ns);
                                }
                            }
                            let mut any_aux = false;
                            for w in &watched_aux {
                                any_aux |= w.slot.invalidate_silent(now_mono_ns);
                            }
                            valuations.end_batch(any_val);
                            aux_signals.end_batch(any_aux);
                            if any_val || any_aux {
                                flush_generation = flush_generation.wrapping_add(1);
                                if let Some(cb) = batch_observer.as_ref() {
                                    cb(flush_generation, now_unix);
                                }
                            }
                            sequences.on_reconnect(&feed_instruments);
                            silence = FeedSilence::new(stale_feed_age_ns, &per_instrument_silence);
                            last_full_refresh = Instant::now();
                            break;
                        }
                    }
                }
            }
            Err(err) => {
                warn!(
                    error = %err,
                    addr = %nats_addr,
                    "failed to connect Monte NATS; retrying in 1s"
                );
                std::thread::sleep(Duration::from_secs(1));
            }
        }
    }
}
