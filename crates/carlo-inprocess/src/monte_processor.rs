//! Zero-hop inline Monte [`MarketDataEngine`] + `SignalGraph` processor running **directly on
//! Carlo Core's single pinned OS thread**.
//!
//! Eliminates cross-thread signal hops, seqlocks, and `Notify` wakeups:
//! - Market-data packets (either direct in-process CEX packets via [`DirectPacketSender`] or
//!   parsed NATS envelopes from a lightweight reader thread) enter Core's ONE ingress channel.
//! - [`MonteSignalProcessor::preprocess`] feeds each packet into Monte's `!Send`
//!   `MarketDataEngine` inline using recycled notification buffers, pre-resolved `FeedIndex`
//!   validity checks, optional terminal valuation formula batching, and deferred Binance recorder
//!   image decoding, syncing ONLY dirty pre-resolved signals directly into `WorldState.signals` in
//!   ~1 ns (zero locks, zero atomics).
//! - Tracks `last_full_refresh` independently from dirty updates so healthy quiet signals never
//!   expire under continuous busy market data.

use crate::feed_guard::{FeedAgePolicy, FeedSequences, FeedSilence, prepare_packet};
#[cfg(feature = "nats-market-data")]
use crate::feed_guard::{complete_deferred_packet, fail_deferred_packet, prepare_deferred_preview};
use crate::plan::{DoctorReport, FeedHealthStatus, SignalHealthStatus, SignalReadiness};
use anyhow::{Result, anyhow};
use carlo_bot::protocol::Event;
use carlo_bot::runtime::{DirectPollResult, EventSender, InlineEventProcessor};
use carlo_bot::signals::{AuxSlot, RateSlot, ValSlot, unix_now_ns};
use carlo_bot::world::WorldState;
use monte_config::{FeedRuntimeOverride, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, FeedIndex, MarketDataEngine,
    MarketDataPacket, VenueEventLoop, feed_policy_overrides_from_runtime,
    feed_policy_overrides_from_settings, max_book_depth_bps_from_settings,
    merge_feed_policy_overrides,
};
#[cfg(feature = "nats-market-data")]
use monte_core::nats_auth::redact_nats_url;
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::{
    NatsClient, ParsedEnvelope, PermissionsViolation, parse_market_data_envelope,
    recorder_image_preview,
};
use monte_signals::{OwnRestingOrders, SignalNotification, SignalRegistry, SignalSnapshot};
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
#[cfg(feature = "nats-market-data")]
use tracing::info;
use tracing::warn;

/// Callback invoked inline on Core's OS thread whenever a watched or dirty signal updates.
/// Receives `&mut WorldState` so downstream bots can write directly into `world.extensions` with
/// zero locks, zero atomics, and zero allocations.
/// Arguments: `(&mut world, &signal_id, signal_index, &snapshot, rx_unix_ns)`.
pub type SignalObserver =
    Arc<dyn Fn(&mut WorldState, &SignalId, usize, &SignalSnapshot, u64) + Send + Sync + 'static>;

/// Callback invoked ONCE per completed signal flush batch on Core's OS thread after all dirty
/// valuations, aux signals, and market rates from the same micro-batch have committed.
/// Arguments: `(&mut world, signal_generation, rx_unix_ns)`.
pub type BatchFlushObserver = Arc<dyn Fn(&mut WorldState, u64, u64) + Send + Sync + 'static>;

/// A market-data packet injected directly into the inline Monte `MarketDataEngine`, bypassing NATS.
#[derive(Clone, Debug)]
pub struct DirectMarketPacket {
    pub packet: MarketDataPacket,
    /// Optional UNIX receipt timestamp in nanoseconds (defaults to current wall-clock time).
    pub received_ns: Option<u64>,
    /// Optional explicit stale override (`None` = compute staleness from packet age).
    pub stale_override: Option<bool>,
}

#[derive(Clone)]
enum DirectPacketTarget {
    Inline {
        direct_tx: crossbeam_channel::Sender<DirectMarketPacket>,
        event_tx: EventSender,
        wake_armed: Arc<AtomicBool>,
        dropped: Arc<AtomicU64>,
    },
    Sharded(Arc<crate::sharded_processor::ShardedDirectRouter>),
}

/// Zero-allocation, lock-free sender pushing [`DirectMarketPacket`]s straight into Core's inline
/// Monte ring buffer or directly into the owning [`crate::ShardedMonteSignalProcessor`] shard
/// thread(s) (no `Box<dyn Any>` allocation per packet, micro-batch coalesced).
#[derive(Clone)]
pub struct DirectPacketSender {
    target: DirectPacketTarget,
}

impl DirectPacketSender {
    pub(crate) fn from_parts(
        direct_tx: crossbeam_channel::Sender<DirectMarketPacket>,
        event_tx: EventSender,
        wake_armed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            target: DirectPacketTarget::Inline {
                direct_tx,
                event_tx,
                wake_armed,
                dropped: Arc::new(AtomicU64::new(0)),
            },
        }
    }

    pub(crate) fn from_sharded(
        router: Arc<crate::sharded_processor::ShardedDirectRouter>,
    ) -> Self {
        Self {
            target: DirectPacketTarget::Sharded(router),
        }
    }

    /// Enqueues a packet without blocking or heap-boxing (e.g. from a direct CEX WebSocket reader
    /// thread). Only sends an `Event::Wake` signal when Core is actively sleeping in `recv_timeout`.
    ///
    /// Returns `false` and increments [`Self::dropped_count`] if the bounded ring is full (or the
    /// receiver has closed). Producers feeding incremental order-book deltas must handle `false`
    /// by triggering feed-appropriate recovery (e.g. marking the feed stale or requesting a fresh
    /// book snapshot).
    #[inline]
    pub fn try_send(&self, msg: DirectMarketPacket) -> bool {
        match &self.target {
            DirectPacketTarget::Inline {
                direct_tx,
                event_tx,
                wake_armed,
                dropped,
            } => match direct_tx.try_send(msg) {
                Ok(()) => {
                    if wake_armed.load(Ordering::SeqCst) && wake_armed.swap(false, Ordering::SeqCst)
                    {
                        let _ = event_tx.try_send(Event::Wake);
                    }
                    true
                }
                Err(_) => {
                    dropped.fetch_add(1, Ordering::Relaxed);
                    false
                }
            },
            DirectPacketTarget::Sharded(router) => router.route_direct(msg),
        }
    }

    #[inline]
    pub fn try_send_packet(&self, packet: MarketDataPacket) -> bool {
        self.try_send(DirectMarketPacket {
            packet,
            received_ns: None,
            stale_override: None,
        })
    }

    #[inline]
    pub fn dropped_count(&self) -> u64 {
        match &self.target {
            DirectPacketTarget::Inline { dropped, .. } => dropped.load(Ordering::Relaxed),
            DirectPacketTarget::Sharded(router) => router.dropped_count(),
        }
    }
}

/// Internal NATS message envelope carried over Core's `Event::Custom` channel.
/// Always heap-allocated once via `Event::Custom(Box::new(...))`; keeping `ParsedEnvelope` inline
/// avoids a redundant second allocation on every market-data envelope while `Disconnected` and
/// `Reconnected` are rare.
#[cfg(feature = "nats-market-data")]
#[allow(clippy::large_enum_variant)]
pub(crate) enum MonteInbound {
    Envelope {
        /// Monotonic reader disconnect/stream generation so high-priority `Disconnected`
        /// notifications fence off older normal-priority envelopes already queued before disconnect.
        generation: u64,
        env: ParsedEnvelope,
        /// Raw NATS payload retained only when `env` is a lightweight Binance
        /// `recorder_image_preview`; decoded in full ONLY if `prepare_packet` keeps the image
        /// (e.g., initial seeding or reseeding).
        deferred_payload: Option<Vec<u8>>,
        received_ns: u64,
    },
    Disconnected {
        generation: u64,
    },
    Reconnected {
        generation: u64,
    },
}

/// Role determining validation & slot storage semantics for a watched Monte signal.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WatchedRole {
    /// Positive finite USD valuation (`> 0.0`) written to a `ValSlot`.
    Valuation,
    /// Positive finite external market rate (`> 0.0`) written to a `RateSlot`.
    MarketRate,
    /// Arbitrary finite `f64` auxiliary signal (including `0.0` and negative) written to an `AuxSlot`.
    Aux,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum ResolvedSlot {
    Valuation(ValSlot),
    MarketRate(RateSlot),
    Aux(AuxSlot),
}

/// Specification binding one Monte `SignalId` to one or more keys in `WorldState.signals`.
#[derive(Clone, Debug)]
pub struct WatchedOutputSpec {
    pub signal_id: SignalId,
    /// Primary store key registered in `WorldState.signals`.
    pub store_key: String,
    /// Additional aliases bound to the exact same slot (e.g. raw `signal_id` alongside a stable
    /// application alias, zero duplicate writes or storage!).
    pub alias_keys: Vec<String>,
    pub role: WatchedRole,
    pub feed_deps: Vec<InstrumentId>,
    /// Whether `--doctor` / readiness diagnostics require this output to be valid & fresh.
    pub required: bool,
    /// Optional per-signal freshness threshold for diagnostics (defaults to stale_valuation_ms).
    pub max_age: Option<Duration>,
}

struct ResolvedOutput {
    signal_id: SignalId,
    store_key: String,
    role: WatchedRole,
    signal_index: usize,
    slot: ResolvedSlot,
    feed_deps: Vec<InstrumentId>,
    /// Pre-resolved `(FeedIndex, requires_book)` pairs for O(1) zero-hash dependency checks.
    feed_dep_indices: Vec<(FeedIndex, bool)>,
    /// Set if any configured dependency instrument was missing from `engine.feeds` (fail closed).
    has_missing_feed_dep: bool,
    required: bool,
    max_age: Option<Duration>,
}

/// Configuration constructing [`MonteSignalProcessor`] directly inside Core's owning OS thread.
pub struct MonteProcessorConfig {
    pub strategy: StrategyConfig,
    pub registry: SignalRegistry,
    pub feed_instruments: Vec<InstrumentId>,
    pub watched_outputs: Vec<WatchedOutputSpec>,
    pub per_instrument_silence_secs: BTreeMap<InstrumentId, f64>,
    pub feed_overrides: BTreeMap<InstrumentId, FeedRuntimeOverride>,
    pub default_max_book_depth_bps: Option<f64>,
    pub default_stale_age_secs: Option<f64>,
    pub default_silence_secs: f64,
    pub gap_hold_ns: u64,
    pub fresh_feed_age_ns: u64,
    pub heartbeat_interval: Duration,
    /// Enables Monte's end-of-packet batching of pure terminal valuation formulas
    /// (`LinearCombination` / `Expression`). `None` defaults to `signal_observer.is_none()`.
    pub batch_packet_valuations: Option<bool>,
    pub signal_observer: Option<SignalObserver>,
    pub batch_observer: Option<BatchFlushObserver>,
    pub direct_rx: Option<crossbeam_channel::Receiver<DirectMarketPacket>>,
    pub wake_armed: Arc<AtomicBool>,
}

/// O(1) bitset deduplicator + dense list of dirty signal indices (zero linear scans, O(dirty) clear).
struct DirtyTracker {
    bits: Vec<u64>,
    indices: Vec<usize>,
}

impl DirtyTracker {
    fn new(num_signals: usize) -> Self {
        Self {
            bits: vec![0u64; num_signals.div_ceil(64).max(1)],
            indices: Vec::with_capacity(32),
        }
    }

    #[inline]
    fn mark(&mut self, idx: usize) {
        let word = idx >> 6;
        let mask = 1u64 << (idx & 63);
        if word >= self.bits.len() {
            self.bits.resize(word + 1, 0);
        }
        if (self.bits[word] & mask) == 0 {
            self.bits[word] |= mask;
            self.indices.push(idx);
        }
    }

    #[inline]
    fn contains(&self, idx: usize) -> bool {
        let word = idx >> 6;
        self.bits
            .get(word)
            .is_some_and(|w| (*w & (1u64 << (idx & 63))) != 0)
    }

    #[inline]
    fn clear(&mut self) {
        for &idx in &self.indices {
            self.bits[idx >> 6] = 0;
        }
        self.indices.clear();
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.indices.is_empty()
    }
}

#[inline]
fn feed_healthy_in_engine(engine: &MarketDataEngine, idx: FeedIndex, requires_book: bool) -> bool {
    if requires_book {
        engine.feeds.is_valid_at(idx)
    } else {
        !engine.feeds.is_stale_at(idx) && !engine.feeds.is_gapped_at(idx)
    }
}

#[inline]
fn deps_valid_in_engine(engine: &MarketDataEngine, out: &ResolvedOutput) -> bool {
    if out.has_missing_feed_dep {
        return false;
    }
    out.feed_dep_indices
        .iter()
        .all(|&(idx, req_book)| feed_healthy_in_engine(engine, idx, req_book))
}

#[inline]
fn sync_output_in_engine(
    engine: &MarketDataEngine,
    out: &ResolvedOutput,
    snap: Option<&SignalSnapshot>,
    world: &mut WorldState,
    now: Instant,
    now_ns: u64,
    from_heartbeat: bool,
) -> bool {
    let deps_ok = deps_valid_in_engine(engine, out);
    match out.slot {
        ResolvedSlot::Valuation(slot) => {
            if from_heartbeat
                && deps_ok
                && world.signals.is_valuation_awaiting_fresh_update(slot)
            {
                return false;
            }
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                        Some(px) => (px, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if !ok
                && world
                    .signals
                    .get_valuation_entry(slot)
                    .is_none_or(|e| e.updated_at.is_none())
            {
                return false;
            }
            world
                .signals
                .set_valuation_slot(slot, val, ok, now, Some(now_ns))
        }
        ResolvedSlot::MarketRate(slot) => {
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                        Some(px) => (px, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if !ok
                && world
                    .signals
                    .get_rate_entry(slot)
                    .is_none_or(|e| e.updated_at.is_none())
            {
                return false;
            }
            world
                .signals
                .set_rate_slot(slot, val, ok, now, Some(now_ns))
        }
        ResolvedSlot::Aux(slot) => {
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite()) {
                        Some(x) => (x, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if !ok
                && world
                    .signals
                    .get_aux_entry(slot)
                    .is_none_or(|e| e.updated_at.is_none())
            {
                return false;
            }
            world
                .signals
                .set_aux_slot(slot, val, ok, now, Some(now_ns))
        }
    }
}

/// Per-output sync provenance flags recorded by [`MonteSignalProcessor`] so sharded workers
/// preserve exact per-slot genuine-update, heartbeat, and repeated-impulse semantics.
pub(crate) const OUT_FLAG_GENUINE: u8 = 1 << 0;
pub(crate) const OUT_FLAG_IMPULSE_REPEAT: u8 = 1 << 1;
pub(crate) const OUT_FLAG_HEARTBEAT: u8 = 1 << 2;

struct GraphApplyHandler<'a> {
    engine: &'a mut MarketDataEngine,
    world: &'a mut WorldState,
    outputs: &'a [ResolvedOutput],
    outputs_by_sig_idx: &'a [Vec<usize>],
    output_sync_flags: &'a mut [u8],
    step_dirty: &'a mut DirtyTracker,
    batch_synced: &'a mut DirtyTracker,
    batch_obs_dirty: &'a mut DirtyTracker,
    batch_obs_snaps: &'a mut [Option<(SignalSnapshot, u64)>],
    reset_after_cleanup: &'a mut [bool],
    notif_scratch: &'a mut Vec<SignalNotification>,
    packet_now_ns: u64,
    changed: usize,
    obs_queued: usize,
}

impl GraphApplyHandler<'_> {
    fn flush_step_dirty(&mut self, ts_ns: u64) {
        if self.step_dirty.is_empty() {
            return;
        }
        let now = self.world.now;
        let record_obs = !self.batch_obs_snaps.is_empty();
        for &sig_idx in &self.step_dirty.indices {
            let Some(snap) = self.engine.signal_snapshot_by_index(sig_idx) else {
                continue;
            };
            let was_reset = self
                .reset_after_cleanup
                .get_mut(sig_idx)
                .map(std::mem::take)
                .unwrap_or(false);
            if let Some(positions) = self.outputs_by_sig_idx.get(sig_idx) {
                for &p in positions {
                    let out = &self.outputs[p];
                    let wrote = sync_output_in_engine(
                        self.engine,
                        out,
                        Some(snap),
                        self.world,
                        now,
                        ts_ns,
                        false,
                    );
                    self.output_sync_flags[p] |= OUT_FLAG_GENUINE;
                    let impulse_repeat =
                        was_reset && snap.is_valid && deps_valid_in_engine(self.engine, out);
                    if impulse_repeat {
                        self.output_sync_flags[p] |= OUT_FLAG_IMPULSE_REPEAT;
                    }
                    if wrote || impulse_repeat {
                        self.changed += 1;
                    }
                }
                if !positions.is_empty() {
                    self.batch_synced.mark(sig_idx);
                }
            }
            if record_obs && let Some(slot) = self.batch_obs_snaps.get_mut(sig_idx) {
                *slot = Some((snap.clone(), ts_ns));
                self.batch_obs_dirty.mark(sig_idx);
                self.obs_queued += 1;
            }
        }
        self.step_dirty.clear();
    }

    #[inline]
    fn mark_cleanup_resets(&mut self, notifs: &[SignalNotification]) {
        for n in notifs {
            if let Some(idx) = self.engine.signal_index(&n.id)
                && let Some(flag) = self.reset_after_cleanup.get_mut(idx)
            {
                *flag = true;
            }
        }
    }
}

impl EventLoopHandler for GraphApplyHandler<'_> {
    type Error = Infallible;

    fn on_clock_tick(&mut self, tick: ClockTick) -> std::result::Result<(), Self::Error> {
        let ts_ns = self.engine.set_live_now_ns(tick.timestamp_ns);
        if tick.has_time_clock() {
            self.notif_scratch.clear();
            let n1 = self
                .engine
                .on_time_clock(ts_ns, &tick.time_clock_intervals_ns);
            collect_dirty_indices(self.engine, &n1, self.step_dirty);
            self.engine.on_before_end_of_packet_into(self.notif_scratch);
            collect_dirty_indices(self.engine, self.notif_scratch, self.step_dirty);
            // Sample watched outputs & observers BEFORE `on_time_clock_cleanup` / `on_after_packet`
            // reset impulse-style signals (matching Monte's `SignalRunnerCore`).
            self.flush_step_dirty(ts_ns);
            let cleanup_notifs = self.engine.on_time_clock_cleanup();
            self.mark_cleanup_resets(&cleanup_notifs);
            self.notif_scratch.clear();
            self.engine.on_after_packet_into(self.notif_scratch);
            for i in 0..self.notif_scratch.len() {
                let id = &self.notif_scratch[i].id;
                if let Some(idx) = self.engine.signal_index(id)
                    && let Some(flag) = self.reset_after_cleanup.get_mut(idx)
                {
                    *flag = true;
                }
            }
        }
        Ok(())
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> std::result::Result<(), Self::Error> {
        self.notif_scratch.clear();
        self.engine
            .on_packet_signal_notifications_into(packet, self.notif_scratch);
        self.engine.on_before_end_of_packet_into(self.notif_scratch);
        collect_dirty_indices(self.engine, self.notif_scratch, self.step_dirty);
        // Sample watched outputs & observers BEFORE `on_after_packet` resets impulse signals.
        self.flush_step_dirty(self.packet_now_ns);
        self.notif_scratch.clear();
        self.engine.on_after_packet_into(self.notif_scratch);
        for i in 0..self.notif_scratch.len() {
            let id = &self.notif_scratch[i].id;
            if let Some(idx) = self.engine.signal_index(id)
                && let Some(flag) = self.reset_after_cleanup.get_mut(idx)
            {
                *flag = true;
            }
        }
        Ok(())
    }
}

#[inline]
fn collect_dirty_indices(
    engine: &MarketDataEngine,
    notifs: &[SignalNotification],
    dirty: &mut DirtyTracker,
) {
    for n in notifs {
        if let Some(idx) = engine.signal_index(&n.id) {
            dirty.mark(idx);
        }
    }
}

/// Inline Monte engine owned directly by Core's single OS thread.
pub struct MonteSignalProcessor {
    engine: MarketDataEngine,
    event_loop: VenueEventLoop,
    sequences: FeedSequences,
    silence: FeedSilence,
    feed_instruments: Vec<InstrumentId>,
    /// Pre-resolved `(FeedIndex, requires_book)` parallel to `feed_instruments`.
    feed_health_indices: Vec<(Option<FeedIndex>, bool)>,
    heartbeat_interval: Duration,
    last_full_refresh: Instant,
    /// Unified table of all watched outputs (valuations, market rates, and auxiliary signals).
    outputs: Vec<ResolvedOutput>,
    /// Per-output provenance bitflags (`OUT_FLAG_*`) accumulated since the last
    /// [`Self::take_output_sync_flags`] drain.
    output_sync_flags: Vec<u8>,
    /// Dense `signal_index -> output indices` table replacing 3 separate per-role HashMaps with
    /// a single O(1) array lookup on every dirty signal notification.
    outputs_by_sig_idx: Vec<Vec<usize>>,
    /// Index -> SignalId table for zero-allocation `SignalObserver` delivery across all signals.
    index_to_id: Vec<Option<SignalId>>,
    dirty: DirtyTracker,
    /// Signals synced pre-cleanup during the current packet/batch turn so a subsequent
    /// `sync_all` refresh does not clobber impulse outputs with their post-`on_after_packet` state.
    batch_synced: DirtyTracker,
    /// Unique signals with a staged pre-cleanup snapshot waiting for coalesced `signal_observer`
    /// delivery at the end of the current batch (empty when `signal_observer` is `None`).
    batch_obs_dirty: DirtyTracker,
    batch_obs_snaps: Vec<Option<(SignalSnapshot, u64)>>,
    /// Per-signal flag set whenever `on_time_clock_cleanup` / `on_after_packet_into` resets a
    /// signal after pre-cleanup sampling, so a consecutive identical impulse value in a later
    /// independent batch still advances signal generation and emits `Event::SignalsUpdated`.
    reset_after_cleanup: Vec<bool>,
    /// Minimum accepted NATS reader generation; bumped on high-priority `Disconnected` events so
    /// older queued normal-priority envelopes cannot undo a disconnect and revive stale books.
    #[cfg(feature = "nats-market-data")]
    min_nats_generation: u64,
    /// Recycled notification scratch buffer reused across packets/clocks (zero per-packet Vec allocs).
    notif_scratch: Vec<SignalNotification>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
    direct_rx: Option<crossbeam_channel::Receiver<DirectMarketPacket>>,
    wake_armed: Arc<AtomicBool>,
}

impl MonteSignalProcessor {
    pub fn build(cfg: MonteProcessorConfig, world: &mut WorldState) -> Result<Self> {
        let mut engine = MarketDataEngine::from_signal_configs_and_feeds(
            &cfg.strategy.signals,
            &cfg.strategy.feeds,
            &cfg.registry,
        )
        .map_err(|e| anyhow!("failed building Monte MarketDataEngine: {e:?}"))?;

        let mut depth_caps = max_book_depth_bps_from_settings(&cfg.strategy.feed_settings);
        if let Some(default_bps) = cfg.default_max_book_depth_bps {
            let default_limit = (default_bps > 0.0).then_some(default_bps);
            for inst in &cfg.feed_instruments {
                depth_caps.entry(inst.clone()).or_insert(default_limit);
            }
        }
        engine.set_max_book_depth_bps(depth_caps);

        let merged_policies = merge_feed_policy_overrides(
            feed_policy_overrides_from_settings(&cfg.strategy.feed_settings),
            feed_policy_overrides_from_runtime(&cfg.feed_overrides),
        );
        if !merged_policies.is_empty() {
            engine.set_feed_policy_overrides(merged_policies);
        }
        engine.record_stale_order_removals();

        let clock_cfg = EventLoopClockConfig::from_signal_configs(&cfg.strategy.signals)
            .map_err(|e| anyhow!("failed building Monte EventLoopClockConfig: {e}"))?;
        let event_loop = VenueEventLoop::live(clock_cfg);

        let mut index_to_id: Vec<Option<SignalId>> = Vec::new();
        for sc in &cfg.strategy.signals {
            if let Some(id) = sc.id.as_ref()
                && let Some(idx) = engine.signal_index(id)
            {
                if index_to_id.len() <= idx {
                    index_to_id.resize(idx + 1, None);
                }
                index_to_id[idx] = Some(id.clone());
            }
        }

        // Pass 1: resolve every signal_id and register all canonical store_key slots first,
        // rejecting any two outputs that map different Monte signals to the same (role, store_key).
        let mut canonical_owners: HashMap<(WatchedRole, String), SignalId> = HashMap::new();
        let mut staged: Vec<(usize, ResolvedSlot, WatchedOutputSpec)> =
            Vec::with_capacity(cfg.watched_outputs.len());
        for spec in cfg.watched_outputs {
            let role_label = match spec.role {
                WatchedRole::Valuation => "valuation",
                WatchedRole::MarketRate => "market-rate",
                WatchedRole::Aux => "auxiliary",
            };
            let sig_idx = engine.signal_index(&spec.signal_id).ok_or_else(|| {
                anyhow!(
                    "configured {role_label} signal '{}' not found in Monte SignalGraph",
                    spec.signal_id
                )
            })?;
            if let Some(prev) = canonical_owners.get(&(spec.role, spec.store_key.clone()))
                && prev != &spec.signal_id
            {
                anyhow::bail!(
                    "conflicting {role_label} destination key '{}': mapped to both '{}' and '{}'",
                    spec.store_key,
                    prev,
                    spec.signal_id
                );
            }
            canonical_owners.insert((spec.role, spec.store_key.clone()), spec.signal_id.clone());
            let slot = match spec.role {
                WatchedRole::Valuation => ResolvedSlot::Valuation(
                    world.signals.register_valuation_slot(spec.store_key.clone()),
                ),
                WatchedRole::MarketRate => {
                    ResolvedSlot::MarketRate(world.signals.register_rate_slot(spec.store_key.clone()))
                }
                WatchedRole::Aux => {
                    ResolvedSlot::Aux(world.signals.register_aux_slot(spec.store_key.clone()))
                }
            };
            staged.push((sig_idx, slot, spec));
        }

        // Pass 2: register all aliases AFTER canonical slots so declaration order cannot let an
        // alias shadow or overwrite another output's canonical key.
        let mut outputs = Vec::with_capacity(staged.len());
        let mut outputs_by_sig_idx: Vec<Vec<usize>> =
            vec![Vec::new(); index_to_id.len().max(cfg.strategy.signals.len())];
        for (sig_idx, slot, spec) in staged {
            for alias in spec.alias_keys {
                match slot {
                    ResolvedSlot::Valuation(s) => {
                        world.signals.register_valuation_alias(alias, s)?;
                    }
                    ResolvedSlot::MarketRate(s) => {
                        world.signals.register_rate_alias(alias, s)?;
                    }
                    ResolvedSlot::Aux(s) => {
                        world.signals.register_aux_alias(alias, s)?;
                    }
                }
            }
            let mut feed_dep_indices = Vec::with_capacity(spec.feed_deps.len());
            let mut has_missing_feed_dep = false;
            for dep in &spec.feed_deps {
                let requires_book = cfg
                    .strategy
                    .feed_settings
                    .get(dep)
                    .is_none_or(|fs| fs.requires_book);
                match engine.feeds.index_of(dep) {
                    Some(idx) => feed_dep_indices.push((idx, requires_book)),
                    None => has_missing_feed_dep = true,
                }
            }
            let pos = outputs.len();
            outputs.push(ResolvedOutput {
                signal_id: spec.signal_id,
                store_key: spec.store_key,
                role: spec.role,
                signal_index: sig_idx,
                slot,
                feed_deps: spec.feed_deps,
                feed_dep_indices,
                has_missing_feed_dep,
                required: spec.required,
                max_age: spec.max_age,
            });
            if outputs_by_sig_idx.len() <= sig_idx {
                outputs_by_sig_idx.resize_with(sig_idx + 1, Vec::new);
            }
            outputs_by_sig_idx[sig_idx].push(pos);
        }

        // Enable Monte v0.4's end-of-packet batching of pure terminal valuation formulas
        // (`LinearCombination` / `Expression`) whenever no raw `SignalObserver` needs intermediate
        // updates, eliminating redundant recomputations across multi-update packets.
        if cfg
            .batch_packet_valuations
            .unwrap_or(cfg.signal_observer.is_none())
            && !outputs.is_empty()
        {
            let target_ids: Vec<&SignalId> = outputs.iter().map(|o| &o.signal_id).collect();
            engine
                .signal_graph
                .configure_packet_valuations(target_ids.into_iter(), std::iter::empty());
        }

        let feed_health_indices: Vec<(Option<FeedIndex>, bool)> = cfg
            .feed_instruments
            .iter()
            .map(|inst| {
                let req_book = cfg
                    .strategy
                    .feed_settings
                    .get(inst)
                    .is_none_or(|fs| fs.requires_book);
                (engine.feeds.index_of(inst), req_book)
            })
            .collect();

        let default_stale_secs = cfg
            .default_stale_age_secs
            .unwrap_or(cfg.default_silence_secs);
        let default_stale_ns = ((default_stale_secs * 1e9).round() as u64).max(1);
        let per_feed_stale_secs: BTreeMap<InstrumentId, f64> = cfg
            .feed_overrides
            .iter()
            .filter_map(|(inst, ov)| ov.stale_age_seconds.map(|s| (inst.clone(), s)))
            .collect();
        let age_policy =
            FeedAgePolicy::from_seconds(default_stale_ns, cfg.fresh_feed_age_ns, &per_feed_stale_secs);
        let silence = FeedSilence::with_age_policy(age_policy, &cfg.per_instrument_silence_secs);
        let sequences = FeedSequences::with_gap_hold_ns(cfg.gap_hold_ns);

        let num_signals = outputs_by_sig_idx.len().max(index_to_id.len());
        let batch_obs_snaps = if cfg.signal_observer.is_some() {
            vec![None; num_signals]
        } else {
            Vec::new()
        };
        let mut processor = Self {
            engine,
            event_loop,
            sequences,
            silence,
            feed_instruments: cfg.feed_instruments,
            feed_health_indices,
            heartbeat_interval: cfg.heartbeat_interval,
            last_full_refresh: world.now,
            output_sync_flags: vec![0u8; outputs.len()],
            outputs,
            outputs_by_sig_idx,
            index_to_id,
            dirty: DirtyTracker::new(num_signals),
            batch_synced: DirtyTracker::new(num_signals),
            batch_obs_dirty: DirtyTracker::new(num_signals),
            batch_obs_snaps,
            reset_after_cleanup: vec![false; num_signals],
            #[cfg(feature = "nats-market-data")]
            min_nats_generation: 0,
            notif_scratch: Vec::with_capacity(32),
            signal_observer: cfg.signal_observer,
            batch_observer: cfg.batch_observer,
            direct_rx: cfg.direct_rx,
            wake_armed: cfg.wake_armed,
        };
        // Publish any immediately-valid feed-independent signals (e.g. `Constant`) at startup.
        processor.sync_all(world, world.now_unix_ns);
        Ok(processor)
    }

    /// Copies and resets per-output sync provenance flags (`OUT_FLAG_*`) for sharded runners.
    pub(crate) fn take_output_sync_flags(&mut self, dst: &mut [u8]) {
        debug_assert_eq!(dst.len(), self.output_sync_flags.len());
        dst.copy_from_slice(&self.output_sync_flags);
        self.output_sync_flags.fill(0);
    }

    /// Read-only access to the underlying inline Monte [`MarketDataEngine`].
    #[inline]
    pub fn engine(&self) -> &MarketDataEngine {
        &self.engine
    }

    /// Mutable access to the underlying inline Monte [`MarketDataEngine`].
    #[inline]
    pub fn engine_mut(&mut self) -> &mut MarketDataEngine {
        &mut self.engine
    }

    /// Updates this strategy's own resting orders shown on `instrument`'s book so Monte's
    /// `exclude_own_orders` signals (`Midpoint`, `Microprice`, `BookField`) exclude self-quotes,
    /// flushing any dirty watched outputs into `world.signals`.
    pub fn set_own_resting_orders(
        &mut self,
        world: &mut WorldState,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> usize {
        self.dirty.clear();
        let notifs = self.engine.set_own_resting_orders(instrument, orders);
        collect_dirty_indices(&self.engine, &notifs, &mut self.dirty);
        if self.dirty.is_empty() {
            0
        } else {
            self.sync_dirty(world, world.now_unix_ns)
        }
    }

    /// Updates this strategy's own resting orders on `instrument` without notifying subscribers
    /// immediately (for batching before the next packet).
    #[inline]
    pub fn set_own_resting_orders_without_notify(
        &mut self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) -> bool {
        self.engine
            .set_own_resting_orders_without_notify(instrument, orders)
    }

    #[cfg(feature = "profiling")]
    pub fn set_profiling_enabled(&mut self, enabled: bool) {
        self.engine.set_profiling_enabled(enabled);
    }

    #[cfg(feature = "profiling")]
    pub fn reset_profile(&mut self) {
        self.engine.reset_profile();
    }

    #[cfg(feature = "profiling")]
    pub fn profiling_summary(&self) -> String {
        self.engine.profiling_summary()
    }

    #[inline]
    fn feed_healthy_at(&self, idx: FeedIndex, requires_book: bool) -> bool {
        feed_healthy_in_engine(&self.engine, idx, requires_book)
    }

    pub(crate) fn output_local_slots(&self) -> Vec<ResolvedSlot> {
        self.outputs.iter().map(|o| o.slot).collect()
    }

    pub(crate) fn feed_healthy_by_pos(&self, pos: usize) -> Option<bool> {
        let &(idx_opt, req_book) = self.feed_health_indices.get(pos)?;
        Some(idx_opt.is_some_and(|idx| self.feed_healthy_at(idx, req_book)))
    }

    #[inline]
    fn deps_valid(&self, out: &ResolvedOutput) -> bool {
        deps_valid_in_engine(&self.engine, out)
    }

    fn drain_stale_order_removals(&mut self) {
        for removal in self.engine.take_stale_order_removals() {
            warn!(removal = %removal.message(), "evicted crossed stale order from Monte OBO feed");
        }
    }

    /// Evaluates feed health and every watched output's readiness (distinguishing never-updated,
    /// invalid, stale, and ready, with exact unhealthy upstream feed dependencies).
    pub fn evaluate_readiness(
        &self,
        world: &WorldState,
        default_val_max_age: Duration,
        default_rate_max_age: Duration,
    ) -> DoctorReport {
        let now = world.now;
        let feeds = self
            .feed_instruments
            .iter()
            .zip(&self.feed_health_indices)
            .map(|(inst, &(idx_opt, req_book))| FeedHealthStatus {
                instrument: inst.clone(),
                valid: idx_opt.is_some_and(|idx| self.feed_healthy_at(idx, req_book)),
            })
            .collect();

        let signals = self
            .outputs
            .iter()
            .map(|out| {
                let role_default = match out.role {
                    WatchedRole::MarketRate => default_rate_max_age,
                    WatchedRole::Valuation | WatchedRole::Aux => default_val_max_age,
                };
                let max_age = out.max_age.unwrap_or(role_default);
                let (entry, fresh_val) = match out.slot {
                    ResolvedSlot::Valuation(slot) => (
                        world.signals.get_valuation_entry(slot),
                        world.signals.get_valuation_slot(slot, now, max_age),
                    ),
                    ResolvedSlot::MarketRate(slot) => (
                        world.signals.get_rate_entry(slot),
                        world.signals.get_rate_slot(slot, now, max_age),
                    ),
                    ResolvedSlot::Aux(slot) => (
                        world.signals.get_aux_entry(slot),
                        world.signals.get_aux_slot(slot, now, max_age),
                    ),
                };
                let status = match (entry, fresh_val) {
                    (Some(e), Some(val)) => {
                        let age_ms = e
                            .updated_at
                            .map(|t| now.saturating_duration_since(t).as_millis() as u64)
                            .unwrap_or(0);
                        SignalReadiness::Ready { value: val, age_ms }
                    }
                    (None, _) => SignalReadiness::NeverUpdated,
                    (Some(e), None) => match e.updated_at {
                        None => SignalReadiness::NeverUpdated,
                        Some(_) if !e.valid || !e.value.is_finite() => SignalReadiness::Invalid,
                        Some(updated) => {
                            let age_ms = now.saturating_duration_since(updated).as_millis() as u64;
                            SignalReadiness::Stale {
                                age_ms,
                                max_age_ms: max_age.as_millis() as u64,
                            }
                        }
                    },
                };
                let unhealthy_feeds = out
                    .feed_deps
                    .iter()
                    .enumerate()
                    .filter(|&(i, _)| {
                        out.feed_dep_indices
                            .get(i)
                            .is_none_or(|&(idx, req_book)| !self.feed_healthy_at(idx, req_book))
                    })
                    .map(|(_, inst)| inst.clone())
                    .collect();
                SignalHealthStatus {
                    store_key: out.store_key.clone(),
                    signal_id: out.signal_id.clone(),
                    role: out.role,
                    required: out.required,
                    status,
                    unhealthy_feeds,
                }
            })
            .collect();

        DoctorReport { feeds, signals }
    }

    /// Advances all due Monte internal signal clocks up to `now_ns`, syncing outputs before each
    /// clock's cleanup, releases expired sequence-gap holds, and enforces per-feed silence timeouts.
    /// Returns `(validity_changed, synced_count)`.
    fn advance_live_clocks_and_guards(
        &mut self,
        world: &mut WorldState,
        now_ns: u64,
    ) -> (bool, usize) {
        let now_ns = self.engine.set_live_now_ns(now_ns);
        let synced = self.drain_due_live_clocks(world, now_ns);
        let mut validity_changed = self
            .sequences
            .release_expired_holds(&mut self.engine, now_ns);
        validity_changed |= self.silence.hold_silent(&mut self.engine, now_ns);
        (validity_changed, synced)
    }

    fn clear_batch_state(&mut self) {
        self.dirty.clear();
        self.batch_synced.clear();
        for &sig_idx in &self.batch_obs_dirty.indices {
            if let Some(slot) = self.batch_obs_snaps.get_mut(sig_idx) {
                *slot = None;
            }
        }
        self.batch_obs_dirty.clear();
    }

    fn flush_batch_observers(&mut self, world: &mut WorldState) -> usize {
        if self.batch_obs_dirty.is_empty() {
            return 0;
        }
        let mut notified = 0usize;
        if let Some(obs) = &self.signal_observer {
            for &sig_idx in &self.batch_obs_dirty.indices {
                if let Some((snap, ts_ns)) = self
                    .batch_obs_snaps
                    .get_mut(sig_idx)
                    .and_then(Option::take)
                    && let Some(Some(sig_id)) = self.index_to_id.get(sig_idx)
                {
                    obs(world, sig_id, sig_idx, &snap, ts_ns);
                    notified += 1;
                }
            }
        } else {
            for &sig_idx in &self.batch_obs_dirty.indices {
                if let Some(slot) = self.batch_obs_snaps.get_mut(sig_idx) {
                    *slot = None;
                }
            }
        }
        self.batch_obs_dirty.clear();
        notified
    }

    fn drain_due_live_clocks(&mut self, world: &mut WorldState, now_ns: u64) -> usize {
        if self
            .event_loop
            .next_live_clock_ns()
            .is_none_or(|next| next > now_ns)
        {
            return 0;
        }
        let mut handler = GraphApplyHandler {
            engine: &mut self.engine,
            world,
            outputs: &self.outputs,
            outputs_by_sig_idx: &self.outputs_by_sig_idx,
            output_sync_flags: &mut self.output_sync_flags,
            step_dirty: &mut self.dirty,
            batch_synced: &mut self.batch_synced,
            batch_obs_dirty: &mut self.batch_obs_dirty,
            batch_obs_snaps: &mut self.batch_obs_snaps,
            reset_after_cleanup: &mut self.reset_after_cleanup,
            notif_scratch: &mut self.notif_scratch,
            packet_now_ns: now_ns,
            changed: 0,
            obs_queued: 0,
        };
        while self
            .event_loop
            .next_live_clock_ns()
            .is_some_and(|next| next <= now_ns)
        {
            if !self
                .event_loop
                .process_live_clock(now_ns, &mut handler)
                .unwrap_or(false)
            {
                break;
            }
        }
        handler.changed.max(handler.obs_queued)
    }

    /// Ingests an iterator of [`DirectMarketPacket`]s inline and flushes dirty (or all, on validity
    /// transition / heartbeat) outputs into `world.signals` in one coherent batch. Shared by both
    /// live `poll_direct` and deterministic [`crate::InProcessReplayRunner`].
    pub fn ingest_and_flush_direct(
        &mut self,
        world: &mut WorldState,
        packets: impl IntoIterator<Item = DirectMarketPacket>,
    ) -> usize {
        let mut processed = 0usize;
        let mut any_validity_changed = false;
        let mut latest_now_ns = world.now_unix_ns;
        let mut step_synced = 0usize;
        self.clear_batch_state();

        for msg in packets {
            let (vc, ts_ns, synced) = self.ingest_direct(world, msg);
            any_validity_changed |= vc;
            latest_now_ns = ts_ns;
            step_synced = step_synced.saturating_add(synced);
            processed += 1;
        }
        if processed == 0 {
            return 0;
        }
        let (vc_after, clock_synced) = self.advance_live_clocks_and_guards(world, latest_now_ns);
        any_validity_changed |= vc_after;
        step_synced = step_synced.saturating_add(clock_synced);
        let heartbeat_due =
            world.now.saturating_duration_since(self.last_full_refresh) >= self.heartbeat_interval;
        if any_validity_changed || heartbeat_due {
            let full = self.sync_all_inner(world, latest_now_ns, true);
            step_synced.max(full)
        } else {
            self.finish_batch_flush(world, latest_now_ns, step_synced)
        }
    }

    /// Applies one [`DirectMarketPacket`] into `self.engine`, firing any clocks due at or before
    /// the packet's timestamp first and syncing dirty outputs before `on_after_packet` cleanup.
    fn ingest_direct(
        &mut self,
        world: &mut WorldState,
        msg: DirectMarketPacket,
    ) -> (bool, u64, usize) {
        let now_ns = self
            .engine
            .set_live_now_ns(msg.received_ns.unwrap_or_else(unix_now_ns));
        let inst = msg.packet.instrument().clone();
        if !self.engine.feeds.contains_key(&inst) {
            return (false, now_ns, 0);
        }
        let mut synced = self.drain_due_live_clocks(world, now_ns);
        let was_valid = self.engine.feed_is_valid(&inst);
        self.silence
            .heard_direct(&self.engine, &inst, &msg.packet, now_ns);

        let prepared = prepare_packet(
            &mut self.engine,
            msg.packet,
            None,
            msg.stale_override,
            now_ns,
            &mut self.sequences,
            &mut self.silence,
            None,
        );
        let mut validity_changed = prepared.validity_changed;
        let Some(packet) = prepared.packet else {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            return (validity_changed, now_ns, synced);
        };

        {
            let mut handler = GraphApplyHandler {
                engine: &mut self.engine,
                world,
                outputs: &self.outputs,
                outputs_by_sig_idx: &self.outputs_by_sig_idx,
                output_sync_flags: &mut self.output_sync_flags,
                step_dirty: &mut self.dirty,
                batch_synced: &mut self.batch_synced,
                batch_obs_dirty: &mut self.batch_obs_dirty,
                batch_obs_snaps: &mut self.batch_obs_snaps,
                reset_after_cleanup: &mut self.reset_after_cleanup,
                notif_scratch: &mut self.notif_scratch,
                packet_now_ns: now_ns,
                changed: 0,
                obs_queued: 0,
            };
            let _ = self
                .event_loop
                .process_live_packet(packet, now_ns, &mut handler);
            synced = synced.saturating_add(handler.changed.max(handler.obs_queued));
        }
        self.drain_stale_order_removals();
        validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
        validity_changed |= self
            .sequences
            .release_expired_holds(&mut self.engine, now_ns);
        (validity_changed, now_ns, synced)
    }

    #[cfg(feature = "nats-market-data")]
    pub(crate) fn apply_nats_envelope(
        &mut self,
        world: &mut WorldState,
        env: ParsedEnvelope,
        deferred_payload: Option<Vec<u8>>,
        now_ns: u64,
    ) -> usize {
        let now_ns = self.engine.set_live_now_ns(now_ns);
        let inst = env.meta.instrument.clone();
        if !self.engine.feeds.contains_key(&inst) {
            return 0;
        }
        if env
            .packet
            .as_ref()
            .is_some_and(|p| p.updates().iter().any(|u| u.instrument() != &inst))
        {
            warn!(
                instrument = %inst,
                "dropping malformed Monte NATS envelope containing cross-instrument updates"
            );
            return 0;
        }

        let was_valid = self.engine.feed_is_valid(&inst);
        let mut validity_changed = self.sequences.observe(&mut self.engine, &env.meta, now_ns);
        self.silence.heard_envelope(&self.engine, &env, now_ns);

        let Some(packet) = env.packet else {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            return if validity_changed {
                self.sync_all(world, now_ns)
            } else {
                0
            };
        };

        let packet = if let Some(raw) = deferred_payload {
            // Phase 1: pre-check the 1-level Binance preview without mutating reseeding,
            // restart-gap, or post-gap book-repair holds.
            let pre = prepare_deferred_preview(
                &mut self.engine,
                &packet,
                Some(env.meta.as_feed_health_ref()),
                now_ns,
                &mut self.sequences,
                &mut self.silence,
            );
            validity_changed |= pre.validity_changed;
            let Some(token) = pre.token else {
                validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
                return if validity_changed {
                    self.sync_all(world, now_ns)
                } else {
                    0
                };
            };
            // Decode the full payload — NEVER apply the 1-level preview! If decoding fails,
            // `fail_deferred_packet` treats the observed sequence as lost and holds the feed
            // gapped while preserving stale / reseeding / book-repair holds.
            let full_packet = match parse_market_data_envelope(&raw) {
                Ok(Some(ParsedEnvelope {
                    packet: Some(full), ..
                })) if full.updates().iter().all(|u| u.instrument() == &inst) => full,
                Ok(_) => {
                    warn!(
                        instrument = %inst,
                        "deferred full decode of Binance recorder image produced empty or mismatched packet"
                    );
                    validity_changed |= fail_deferred_packet(
                        &mut self.engine,
                        Some(env.meta.as_feed_health_ref()),
                        token,
                        now_ns,
                        &mut self.sequences,
                    );
                    validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
                    return if validity_changed {
                        self.sync_all(world, now_ns)
                    } else {
                        0
                    };
                }
                Err(err) => {
                    warn!(
                        instrument = %inst,
                        error = %err,
                        "failed deferred full decode of Binance recorder image"
                    );
                    validity_changed |= fail_deferred_packet(
                        &mut self.engine,
                        Some(env.meta.as_feed_health_ref()),
                        token,
                        now_ns,
                        &mut self.sequences,
                    );
                    validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
                    return if validity_changed {
                        self.sync_all(world, now_ns)
                    } else {
                        0
                    };
                }
            };
            // Phase 2: commit deferred stale recovery, snapshot filtering, reseeding release,
            // and guarded gap recovery.
            let completed = complete_deferred_packet(
                &mut self.engine,
                full_packet,
                Some(env.meta.as_feed_health_ref()),
                token,
                &mut self.sequences,
                &mut self.silence,
            );
            validity_changed |= completed.validity_changed;
            let Some(kept) = completed.packet else {
                validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
                return if validity_changed {
                    self.sync_all(world, now_ns)
                } else {
                    0
                };
            };
            kept
        } else {
            let prepared = prepare_packet(
                &mut self.engine,
                packet,
                env.meta.event_ts_ns,
                None,
                now_ns,
                &mut self.sequences,
                &mut self.silence,
                Some((
                    &env.meta.instrument,
                    env.meta.publisher_session_id.as_deref(),
                    env.meta.publisher_sequence,
                )),
            );
            validity_changed |= prepared.validity_changed;
            let Some(kept) = prepared.packet else {
                validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
                return if validity_changed {
                    self.sync_all(world, now_ns)
                } else {
                    0
                };
            };
            kept
        };

        self.clear_batch_state();
        let mut step_synced = self.drain_due_live_clocks(world, now_ns);
        {
            let mut handler = GraphApplyHandler {
                engine: &mut self.engine,
                world,
                outputs: &self.outputs,
                outputs_by_sig_idx: &self.outputs_by_sig_idx,
                output_sync_flags: &mut self.output_sync_flags,
                step_dirty: &mut self.dirty,
                batch_synced: &mut self.batch_synced,
                batch_obs_dirty: &mut self.batch_obs_dirty,
                batch_obs_snaps: &mut self.batch_obs_snaps,
                reset_after_cleanup: &mut self.reset_after_cleanup,
                notif_scratch: &mut self.notif_scratch,
                packet_now_ns: now_ns,
                changed: 0,
                obs_queued: 0,
            };
            let _ = self
                .event_loop
                .process_live_packet(packet, now_ns, &mut handler);
            step_synced = step_synced.saturating_add(handler.changed.max(handler.obs_queued));
        }
        self.drain_stale_order_removals();
        validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
        let (vc_after, clock_synced) = self.advance_live_clocks_and_guards(world, now_ns);
        validity_changed |= vc_after;
        step_synced = step_synced.saturating_add(clock_synced);
        let heartbeat_due =
            world.now.saturating_duration_since(self.last_full_refresh) >= self.heartbeat_interval;
        if validity_changed || heartbeat_due {
            let full = self.sync_all_inner(world, now_ns, true);
            step_synced.max(full)
        } else {
            self.finish_batch_flush(world, now_ns, step_synced)
        }
    }

    fn sync_dirty(&mut self, world: &mut WorldState, now_ns: u64) -> usize {
        if self.dirty.is_empty() {
            return 0;
        }
        let now = world.now;
        let mut changed = 0usize;
        let mut obs_notified = 0usize;
        for &sig_idx in &self.dirty.indices {
            let Some(snap) = self.engine.signal_snapshot_by_index(sig_idx) else {
                continue;
            };
            if let Some(positions) = self.outputs_by_sig_idx.get(sig_idx) {
                for &p in positions {
                    if sync_output_in_engine(
                        &self.engine,
                        &self.outputs[p],
                        Some(snap),
                        world,
                        now,
                        now_ns,
                        false,
                    ) {
                        changed += 1;
                    }
                    self.output_sync_flags[p] |= OUT_FLAG_GENUINE;
                }
            }
            if let Some(obs) = &self.signal_observer
                && let Some(Some(sig_id)) = self.index_to_id.get(sig_idx)
            {
                obs(world, sig_id, sig_idx, snap, now_ns);
                obs_notified += 1;
            }
        }
        self.finish_batch_flush(world, now_ns, changed.max(obs_notified))
    }

    fn finish_batch_flush(
        &mut self,
        world: &mut WorldState,
        now_ns: u64,
        synced: usize,
    ) -> usize {
        let obs_notified = self.flush_batch_observers(world);
        self.dirty.clear();
        self.batch_synced.clear();
        let total = synced.max(obs_notified);
        if total == 0 {
            return 0;
        }
        let generation = world.signals.advance_generation();
        if let Some(batch_obs) = &self.batch_observer {
            batch_obs(world, generation, now_ns);
        }
        total
    }

    /// Full freshness & validity sync across all watched signals (updates monotonic timestamps for
    /// quiet healthy signals independently of partial dirty traffic!).
    pub fn sync_all(&mut self, world: &mut WorldState, now_ns: u64) -> usize {
        self.clear_batch_state();
        self.sync_all_inner(world, now_ns, false)
    }

    fn sync_all_inner(
        &mut self,
        world: &mut WorldState,
        now_ns: u64,
        preserve_batch_synced: bool,
    ) -> usize {
        self.last_full_refresh = world.now;
        let now = world.now;
        let mut changed = 0usize;

        for (p, out) in self.outputs.iter().enumerate() {
            if preserve_batch_synced
                && self.batch_synced.contains(out.signal_index)
                && self.deps_valid(out)
            {
                continue;
            }
            let snap = self.engine.signal_snapshot_by_index(out.signal_index);
            if sync_output_in_engine(&self.engine, out, snap, world, now, now_ns, true) {
                changed += 1;
            }
            self.output_sync_flags[p] |= OUT_FLAG_HEARTBEAT;
        }

        let obs_notified = if preserve_batch_synced {
            self.flush_batch_observers(world)
        } else {
            0
        };
        self.clear_batch_state();

        let generation = world.signals.advance_generation();
        if let Some(batch_obs) = &self.batch_observer {
            batch_obs(world, generation, now_ns);
        }
        changed.max(obs_notified)
    }
}

impl InlineEventProcessor for MonteSignalProcessor {
    #[cfg(feature = "nats-market-data")]
    fn preprocess(&mut self, world: &mut WorldState, event: Event) -> Option<Event> {
        let Event::Custom(payload) = event else {
            return Some(event);
        };
        let inbound = match payload.downcast::<MonteInbound>() {
            Ok(b) => *b,
            Err(orig) => return Some(Event::Custom(orig)),
        };

        let dirty = match inbound {
            MonteInbound::Envelope {
                generation,
                env,
                deferred_payload,
                received_ns,
            } => {
                if generation < self.min_nats_generation {
                    return None;
                }
                self.apply_nats_envelope(world, env, deferred_payload, received_ns)
            }
            MonteInbound::Disconnected { generation } => {
                if generation < self.min_nats_generation {
                    return None;
                }
                self.min_nats_generation = generation;
                for inst in &self.feed_instruments {
                    self.engine.set_feed_stale(inst, true);
                }
                self.sequences.on_reconnect(&self.feed_instruments);
                self.sync_all(world, world.now_unix_ns)
            }
            MonteInbound::Reconnected { generation } => {
                if generation < self.min_nats_generation {
                    return None;
                }
                self.sequences.on_reconnect(&self.feed_instruments);
                0
            }
        };

        // Always keep quiet healthy signals fresh on the independent heartbeat even under heavy
        // continuous packet flow.
        let now_ns = world.now_unix_ns;
        let full_dirty = if world.now.saturating_duration_since(self.last_full_refresh)
            >= self.heartbeat_interval
        {
            self.sync_all(world, now_ns)
        } else {
            0
        };

        let total = dirty + full_dirty;
        if total > 0 {
            Some(Event::SignalsUpdated {
                generation: world.signals.generation(),
                dirty_count: total,
            })
        } else {
            None
        }
    }

    #[cfg(not(feature = "nats-market-data"))]
    fn preprocess(&mut self, _world: &mut WorldState, event: Event) -> Option<Event> {
        Some(event)
    }

    fn poll_direct(&mut self, world: &mut WorldState, max_coalesce: usize) -> DirectPollResult {
        let Some(rx) = self.direct_rx.take() else {
            return DirectPollResult::default();
        };
        let limit = max_coalesce.max(1);
        let mut processed = 0usize;
        let mut any_validity_changed = false;
        let mut latest_now_ns = world.now_unix_ns;
        let mut step_synced = 0usize;
        self.clear_batch_state();

        while processed < limit {
            match rx.try_recv() {
                Ok(msg) => {
                    let (vc, ts_ns, synced) = self.ingest_direct(world, msg);
                    any_validity_changed |= vc;
                    latest_now_ns = ts_ns;
                    step_synced = step_synced.saturating_add(synced);
                    processed += 1;
                }
                Err(_) => break,
            }
        }
        self.direct_rx = Some(rx);

        if processed == 0 {
            return DirectPollResult::default();
        }
        let (vc_after, clock_synced) = self.advance_live_clocks_and_guards(world, latest_now_ns);
        any_validity_changed |= vc_after;
        step_synced = step_synced.saturating_add(clock_synced);
        let heartbeat_due =
            world.now.saturating_duration_since(self.last_full_refresh) >= self.heartbeat_interval;
        let dirty = if any_validity_changed || heartbeat_due {
            let full = self.sync_all_inner(world, latest_now_ns, true);
            step_synced.max(full)
        } else {
            self.finish_batch_flush(world, latest_now_ns, step_synced)
        };
        DirectPollResult {
            consumed: processed,
            dirty,
        }
    }

    fn arm_wake(&self, armed: bool) {
        self.wake_armed.store(armed, Ordering::SeqCst);
    }

    fn on_tick(&mut self, world: &mut WorldState) -> bool {
        self.clear_batch_state();
        let now_ns = world.now_unix_ns;
        let (validity_changed, clock_synced) = self.advance_live_clocks_and_guards(world, now_ns);

        if validity_changed
            || world.now.saturating_duration_since(self.last_full_refresh)
                >= self.heartbeat_interval
        {
            return self.sync_all_inner(world, now_ns, true).max(clock_synced) > 0;
        }
        if clock_synced > 0 {
            return self.finish_batch_flush(world, now_ns, clock_synced) > 0;
        }
        false
    }

    fn next_deadline(&self) -> Option<Instant> {
        let mut deadline = self.last_full_refresh + self.heartbeat_interval;
        let now_ns = unix_now_ns();
        let next_event_ns = [
            self.event_loop.next_live_clock_ns(),
            self.silence.next_check_ns(),
            self.sequences.next_release_ns(),
        ]
        .into_iter()
        .flatten()
        .min();
        if let Some(target_ns) = next_event_ns {
            let wait = Duration::from_nanos(target_ns.saturating_sub(now_ns));
            let candidate = Instant::now() + wait;
            if candidate < deadline {
                deadline = candidate;
            }
        }
        Some(deadline)
    }
}

/// Defense-in-depth concrete subject filter matching `monte_signal_runner::accepts_subject`:
/// returns `false` if `instrument` has a concrete expected subject that differs from `subject`.
#[cfg(feature = "nats-market-data")]
#[inline]
pub(crate) fn accepts_expected_subject(
    expected_subjects: &BTreeMap<InstrumentId, String>,
    instrument: &InstrumentId,
    subject: &str,
) -> bool {
    expected_subjects
        .get(instrument)
        .is_none_or(|expected| expected == subject)
}

/// Spawns a thin dedicated OS thread reading Monte `md.*` NATS subjects and pushing parsed
/// envelopes straight into Core's single ingress channel (skipped when `disable_nats_market_data`).
///
/// Uses Monte's `recorder_image_preview` to avoid decoding periodic multi-hundred-KB Binance
/// recorder snapshots on already-seeded feeds, filters envelopes against `expected_subjects`,
/// and redacts any NATS credentials from logs.
#[cfg(feature = "nats-market-data")]
fn send_high_until_stop<T: std::any::Any + Send + 'static>(
    event_tx: &EventSender,
    mut payload: T,
    stop_flag: &AtomicBool,
) -> bool {
    loop {
        match event_tx.try_send_custom_high_result(payload) {
            Ok(()) => return true,
            Err(carlo_bot::runtime::CustomSendError::Disconnected(_)) => return false,
            Err(carlo_bot::runtime::CustomSendError::Full(returned)) => {
                if stop_flag.load(Ordering::Acquire) {
                    return false;
                }
                payload = returned;
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

#[cfg(feature = "nats-market-data")]
pub(crate) fn spawn_monte_nats_reader(
    nats_addr: String,
    subjects: Vec<String>,
    expected_subjects: BTreeMap<InstrumentId, String>,
    busy_poll: bool,
    event_tx: EventSender,
    stop_flag: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    const NATS_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
    const NATS_IO_TIMEOUT: Duration = Duration::from_secs(5);

    std::thread::Builder::new()
        .name("carlo-monte-nats".to_owned())
        .spawn(move || {
            let redacted_addr = redact_nats_url(&nats_addr);
            let mut connected_once = false;
            let mut stream_gen: u64 = 1;
            while !stop_flag.load(Ordering::Acquire) {
                match NatsClient::connect_with_timeouts(
                    &nats_addr,
                    "carlo-inprocess",
                    &subjects,
                    NATS_CONNECT_TIMEOUT,
                    NATS_IO_TIMEOUT,
                ) {
                    Ok(mut client) => {
                        info!(addr = %redacted_addr, subjects = subjects.len(), "connected to Monte NATS market data");
                        if connected_once {
                            let _ = send_high_until_stop(
                                &event_tx,
                                MonteInbound::Reconnected {
                                    generation: stream_gen,
                                },
                                &stop_flag,
                            );
                        }
                        connected_once = true;
                        let mut decode_errors: u64 = 0;
                        let mut last_decode_warn: Option<Instant> = None;
                        let mut queue_drops: u64 = 0;
                        let mut last_drop_warn: Option<Instant> = None;
                        while !stop_flag.load(Ordering::Acquire) {
                            let wait = Duration::from_millis(25);
                            let res = if busy_poll {
                                client.next_message_busy_poll_until(Instant::now() + wait, || {
                                    stop_flag.load(Ordering::Relaxed)
                                })
                            } else {
                                client.next_message_timeout(wait)
                            };
                            match res {
                                Ok(Some(msg)) => {
                                    let received_ns = unix_now_ns();
                                    let (env_res, deferred_payload) =
                                        match recorder_image_preview(&msg.payload) {
                                            Some(preview) => {
                                                (Ok(Some(preview)), Some(msg.payload))
                                            }
                                            None => (parse_market_data_envelope(&msg.payload), None),
                                        };
                                    match env_res {
                                        Ok(Some(env)) => {
                                            if !accepts_expected_subject(
                                                &expected_subjects,
                                                &env.meta.instrument,
                                                &msg.subject,
                                            ) {
                                                continue;
                                            }
                                            if !event_tx.try_send(Event::Custom(Box::new(
                                                MonteInbound::Envelope {
                                                    generation: stream_gen,
                                                    env,
                                                    deferred_payload,
                                                    received_ns,
                                                },
                                            ))) {
                                                queue_drops = queue_drops.saturating_add(1);
                                                let now = Instant::now();
                                                if last_drop_warn.is_none_or(|t| {
                                                    now.saturating_duration_since(t)
                                                        >= Duration::from_secs(10)
                                                }) {
                                                    warn!(
                                                        addr = %redacted_addr,
                                                        subject = %msg.subject,
                                                        dropped = queue_drops,
                                                        "Core event queue saturated dropping inline Monte NATS envelope; marking feeds stale"
                                                    );
                                                    last_drop_warn = Some(now);
                                                }
                                                stream_gen = stream_gen.saturating_add(1);
                                                let _ = send_high_until_stop(
                                                    &event_tx,
                                                    MonteInbound::Disconnected {
                                                        generation: stream_gen,
                                                    },
                                                    &stop_flag,
                                                );
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(err) => {
                                            decode_errors = decode_errors.saturating_add(1);
                                            let now = Instant::now();
                                            if last_decode_warn.is_none_or(|t| {
                                                now.saturating_duration_since(t)
                                                    >= Duration::from_secs(10)
                                            }) {
                                                warn!(
                                                    addr = %redacted_addr,
                                                    subject = %msg.subject,
                                                    decode_errors,
                                                    error = %err,
                                                    "failed decoding inline Monte NATS market-data envelope"
                                                );
                                                last_decode_warn = Some(now);
                                            }
                                        }
                                    }
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    if let Some(violation) =
                                        err.downcast_ref::<PermissionsViolation>()
                                    {
                                        warn!(
                                            addr = %redacted_addr,
                                            violation = %violation,
                                            "Monte NATS subscription rejected by server permissions; marking feeds stale and retrying in 1s"
                                        );
                                    } else {
                                        warn!(
                                            addr = %redacted_addr,
                                            error = %err,
                                            "Monte NATS read error; marking feeds stale and reconnecting in 1s"
                                        );
                                    }
                                    stream_gen = stream_gen.saturating_add(1);
                                    let _ = send_high_until_stop(
                                        &event_tx,
                                        MonteInbound::Disconnected {
                                            generation: stream_gen,
                                        },
                                        &stop_flag,
                                    );
                                    break;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, addr = %redacted_addr, "Monte NATS connect failed; retrying in 1s");
                    }
                }
                let retry_deadline = Instant::now() + Duration::from_secs(1);
                while !stop_flag.load(Ordering::Acquire) && Instant::now() < retry_deadline {
                    let rem = retry_deadline.saturating_duration_since(Instant::now());
                    std::thread::sleep(rem.min(Duration::from_millis(20)));
                }
            }
        })
        .expect("failed spawning carlo-monte-nats reader thread")
}

#[cfg(all(test, feature = "nats-market-data"))]
mod nats_reader_tests {
    use super::*;
    use carlo_bot::runtime::event_channel;

    #[test]
    fn send_high_until_stop_exits_promptly_when_queue_saturated() {
        let (tx, _rx) = event_channel(2);
        // Saturate the high-priority lane completely.
        while tx.try_send_custom_high(0u32) {}

        let stop = Arc::new(AtomicBool::new(false));
        let stop_c = Arc::clone(&stop);
        let tx_c = tx.clone();
        let started = Instant::now();
        let handle = std::thread::spawn(move || send_high_until_stop(&tx_c, 123u32, &stop_c));

        std::thread::sleep(Duration::from_millis(15));
        stop.store(true, Ordering::Release);
        let sent = handle.join().unwrap();
        assert!(!sent, "must abort when stop_flag flips on saturated high lane");
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "reader thread must exit promptly on stop_flag"
        );
    }
}
