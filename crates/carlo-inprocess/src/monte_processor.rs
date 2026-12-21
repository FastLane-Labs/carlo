//! Zero-hop inline Monte [`MarketDataEngine`] + `SignalGraph` processor running **directly on
//! Carlo Core's single pinned OS thread**.
//!
//! Eliminates cross-thread signal hops, seqlocks, and `Notify` wakeups:
//! - Market-data packets (either direct in-process CEX packets via [`DirectPacketSender`] or
//!   parsed NATS envelopes from a lightweight reader thread) enter Core's ONE ingress channel.
//! - [`MonteSignalProcessor::preprocess`] feeds each packet into Monte's `!Send`
//!   `MarketDataEngine` inline, syncs ONLY dirty pre-resolved signals directly into
//!   `WorldState.signals` in ~1 ns (zero locks, zero atomics), and returns
//!   `Some(Event::SignalsUpdated { .. })` so `Strategy::on_event` executes immediately in L1 cache.
//! - Tracks `last_full_refresh` independently from dirty updates so healthy quiet signals never
//!   expire under continuous busy market data.

use crate::feed_guard::{
    FeedSequences, FeedSilence, is_unexpected_snapshot, update_feed_age,
    without_seeded_recorder_snapshots,
};
use anyhow::{Result, anyhow};
use carlo_bot::protocol::Event;
use carlo_bot::runtime::{EventSender, InlineEventProcessor};
use carlo_bot::signals::{AuxSlot, RateSlot, ValSlot, unix_now_ns};
use carlo_bot::world::WorldState;
use monte_config::StrategyConfig;
use monte_core::{InstrumentId, SignalId};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataEngine, MarketDataPacket,
    VenueEventLoop,
};
use monte_market_data::live_consume::{NatsClient, ParsedEnvelope, parse_market_data_envelope};
use monte_signals::{SignalNotification, SignalRegistry, SignalSnapshot};
use std::collections::{BTreeMap, HashMap};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Callback invoked inline on Core's OS thread whenever a watched signal updates.
/// Arguments: `(&signal_id, signal_index, &snapshot, rx_unix_ns)`.
pub type SignalObserver =
    Arc<dyn Fn(&SignalId, usize, &SignalSnapshot, u64) + Send + Sync + 'static>;

/// Callback invoked ONCE per completed signal flush batch on Core's OS thread after all dirty
/// valuations, aux signals, and market rates from the same market-data generation have committed.
/// Arguments: `(signal_generation, rx_unix_ns)`.
pub type BatchFlushObserver = Arc<dyn Fn(u64, u64) + Send + Sync + 'static>;

/// A market-data packet injected directly into the inline Monte `MarketDataEngine`, bypassing NATS.
#[derive(Clone, Debug)]
pub struct DirectMarketPacket {
    pub packet: MarketDataPacket,
    /// Optional UNIX receipt timestamp in nanoseconds (defaults to current wall-clock time).
    pub received_ns: Option<u64>,
    /// Optional explicit stale override (`None` = compute staleness from packet age).
    pub stale_override: Option<bool>,
}

/// Non-blocking sender pushing [`DirectMarketPacket`]s straight into Core's single ingress channel.
#[derive(Clone)]
pub struct DirectPacketSender {
    event_tx: EventSender,
}

impl DirectPacketSender {
    pub fn new(event_tx: EventSender) -> Self {
        Self { event_tx }
    }

    /// Enqueues a packet without blocking (e.g. from a direct CEX WebSocket reader thread).
    #[inline]
    pub fn try_send(&self, msg: DirectMarketPacket) -> bool {
        self.event_tx
            .try_send(Event::Custom(Box::new(MonteInbound::Direct(msg))))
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
        self.event_tx.dropped_count()
    }
}

/// Internal message envelope carried over Core's single `Event::Custom` channel.
pub(crate) enum MonteInbound {
    Direct(DirectMarketPacket),
    NatsEnvelope {
        env: Box<ParsedEnvelope>,
        received_ns: u64,
    },
    NatsDisconnected,
    NatsReconnected,
}

#[derive(Clone, Debug)]
pub(crate) struct WatchedValuationSpec {
    pub signal_id: SignalId,
    pub store_key: String,
    pub feed_deps: Vec<InstrumentId>,
}

#[derive(Clone, Debug)]
pub(crate) struct WatchedRateSpec {
    pub signal_id: SignalId,
    pub store_key: String,
    pub feed_deps: Vec<InstrumentId>,
}

#[derive(Clone, Debug)]
pub(crate) struct WatchedAuxSpec {
    pub signal_id: SignalId,
    pub store_key: String,
    pub feed_deps: Vec<InstrumentId>,
}

struct ResolvedValuation {
    signal_index: usize,
    slot: ValSlot,
    feed_deps: Vec<InstrumentId>,
}

struct ResolvedRate {
    signal_index: usize,
    slot: RateSlot,
    feed_deps: Vec<InstrumentId>,
}

struct ResolvedAux {
    signal_index: usize,
    slot: AuxSlot,
    feed_deps: Vec<InstrumentId>,
}

/// Configuration constructing [`MonteSignalProcessor`] directly inside Core's owning OS thread.
pub(crate) struct MonteProcessorConfig {
    pub strategy: StrategyConfig,
    pub registry: SignalRegistry,
    pub feed_instruments: Vec<InstrumentId>,
    pub watched_valuations: Vec<WatchedValuationSpec>,
    pub watched_rates: Vec<WatchedRateSpec>,
    pub watched_aux: Vec<WatchedAuxSpec>,
    pub per_instrument_silence_secs: BTreeMap<InstrumentId, f64>,
    pub default_silence_secs: f64,
    pub gap_hold_ns: u64,
    pub fresh_feed_age_ns: u64,
    pub heartbeat_interval: Duration,
    pub signal_observer: Option<SignalObserver>,
    pub batch_observer: Option<BatchFlushObserver>,
}

struct GraphApplyHandler<'a> {
    engine: &'a mut MarketDataEngine,
    dirty_indices: &'a mut Vec<usize>,
}

impl EventLoopHandler for GraphApplyHandler<'_> {
    type Error = Infallible;

    fn on_clock_tick(&mut self, tick: ClockTick) -> std::result::Result<(), Self::Error> {
        let ts_ns = self.engine.set_live_now_ns(tick.timestamp_ns);
        if tick.has_time_clock() {
            let n1 = self
                .engine
                .on_time_clock(ts_ns, &tick.time_clock_intervals_ns);
            collect_dirty_indices(self.engine, &n1, self.dirty_indices);
            let n2 = self.engine.on_time_clock_cleanup();
            collect_dirty_indices(self.engine, &n2, self.dirty_indices);
        }
        Ok(())
    }

    fn on_market_data_packet(
        &mut self,
        packet: MarketDataPacket,
    ) -> std::result::Result<(), Self::Error> {
        let n1 = self.engine.on_packet_signal_notifications(packet);
        collect_dirty_indices(self.engine, &n1, self.dirty_indices);
        let n2 = self.engine.on_before_end_of_packet();
        collect_dirty_indices(self.engine, &n2, self.dirty_indices);
        let n3 = self.engine.on_after_packet();
        collect_dirty_indices(self.engine, &n3, self.dirty_indices);
        Ok(())
    }
}

fn collect_dirty_indices(
    engine: &MarketDataEngine,
    notifs: &[SignalNotification],
    out: &mut Vec<usize>,
) {
    for n in notifs {
        if let Some(idx) = engine.signal_index(&n.id)
            && !out.contains(&idx)
        {
            out.push(idx);
        }
    }
}

/// Inline Monte engine owned directly by Core's single OS thread.
pub(crate) struct MonteSignalProcessor {
    engine: MarketDataEngine,
    event_loop: VenueEventLoop,
    sequences: FeedSequences,
    silence: FeedSilence,
    feed_instruments: Vec<InstrumentId>,
    stale_age_ns: u64,
    fresh_age_ns: u64,
    heartbeat_interval: Duration,
    last_full_refresh: Instant,
    valuations: Vec<ResolvedValuation>,
    rates: Vec<ResolvedRate>,
    aux: Vec<ResolvedAux>,
    /// Fast `signal_index -> positions` maps for O(1) dirty-only synchronization.
    val_by_sig_idx: HashMap<usize, Vec<usize>>,
    rate_by_sig_idx: HashMap<usize, Vec<usize>>,
    aux_by_sig_idx: HashMap<usize, Vec<usize>>,
    /// Index -> SignalId table for zero-allocation `SignalObserver` delivery across all signals.
    index_to_id: Vec<Option<SignalId>>,
    dirty_scratch: Vec<usize>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
}

impl MonteSignalProcessor {
    pub(crate) fn build(cfg: MonteProcessorConfig, world: &mut WorldState) -> Result<Self> {
        let engine = MarketDataEngine::from_signal_configs_and_feeds(
            &cfg.strategy.signals,
            &cfg.strategy.feeds,
            &cfg.registry,
        )
        .map_err(|e| anyhow!("failed building Monte MarketDataEngine: {e:?}"))?;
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

        let mut valuations = Vec::with_capacity(cfg.watched_valuations.len());
        let mut val_by_sig_idx: HashMap<usize, Vec<usize>> = HashMap::new();
        for spec in cfg.watched_valuations {
            let sig_idx = engine.signal_index(&spec.signal_id).ok_or_else(|| {
                anyhow!(
                    "configured valuation signal '{}' not found in Monte SignalGraph",
                    spec.signal_id
                )
            })?;
            let slot = world.signals.register_valuation_slot(spec.store_key);
            let pos = valuations.len();
            valuations.push(ResolvedValuation {
                signal_index: sig_idx,
                slot,
                feed_deps: spec.feed_deps,
            });
            val_by_sig_idx.entry(sig_idx).or_default().push(pos);
        }

        let mut rates = Vec::with_capacity(cfg.watched_rates.len());
        let mut rate_by_sig_idx: HashMap<usize, Vec<usize>> = HashMap::new();
        for spec in cfg.watched_rates {
            let sig_idx = engine.signal_index(&spec.signal_id).ok_or_else(|| {
                anyhow!(
                    "configured market-rate signal '{}' not found in Monte SignalGraph",
                    spec.signal_id
                )
            })?;
            let slot = world.signals.register_rate_slot(spec.store_key);
            let pos = rates.len();
            rates.push(ResolvedRate {
                signal_index: sig_idx,
                slot,
                feed_deps: spec.feed_deps,
            });
            rate_by_sig_idx.entry(sig_idx).or_default().push(pos);
        }

        let mut aux = Vec::with_capacity(cfg.watched_aux.len());
        let mut aux_by_sig_idx: HashMap<usize, Vec<usize>> = HashMap::new();
        for spec in cfg.watched_aux {
            let sig_idx = engine.signal_index(&spec.signal_id).ok_or_else(|| {
                anyhow!(
                    "configured auxiliary signal '{}' not found in Monte SignalGraph",
                    spec.signal_id
                )
            })?;
            let slot = world.signals.register_aux_slot(spec.store_key);
            let pos = aux.len();
            aux.push(ResolvedAux {
                signal_index: sig_idx,
                slot,
                feed_deps: spec.feed_deps,
            });
            aux_by_sig_idx.entry(sig_idx).or_default().push(pos);
        }

        let stale_age_ns = (cfg.default_silence_secs.max(1.0) * 1e9) as u64;
        let silence = FeedSilence::new(stale_age_ns, &cfg.per_instrument_silence_secs);
        let sequences = FeedSequences::with_gap_hold_ns(cfg.gap_hold_ns);

        let mut processor = Self {
            engine,
            event_loop,
            sequences,
            silence,
            feed_instruments: cfg.feed_instruments,
            stale_age_ns,
            fresh_age_ns: cfg.fresh_feed_age_ns,
            heartbeat_interval: cfg.heartbeat_interval.max(Duration::from_millis(10)),
            last_full_refresh: world.now,
            valuations,
            rates,
            aux,
            val_by_sig_idx,
            rate_by_sig_idx,
            aux_by_sig_idx,
            index_to_id,
            dirty_scratch: Vec::with_capacity(32),
            signal_observer: cfg.signal_observer,
            batch_observer: cfg.batch_observer,
        };
        // Publish any immediately-valid feed-independent signals (e.g. `Constant`) at startup.
        processor.sync_all(world, world.now_unix_ns);
        Ok(processor)
    }

    pub(crate) fn feed_instruments(&self) -> &[InstrumentId] {
        &self.feed_instruments
    }

    pub(crate) fn feed_is_valid(&self, inst: &InstrumentId) -> bool {
        self.engine.feed_is_valid(inst)
    }

    fn deps_valid(&self, deps: &[InstrumentId]) -> bool {
        deps.iter().all(|inst| self.engine.feed_is_valid(inst))
    }

    fn apply_direct(&mut self, world: &mut WorldState, msg: DirectMarketPacket) -> usize {
        let now_ns = self
            .engine
            .set_live_now_ns(msg.received_ns.unwrap_or_else(unix_now_ns));
        let inst = msg.packet.instrument().clone();
        let was_valid = self.engine.feed_is_valid(&inst);
        self.silence
            .heard_direct(&self.engine, &inst, msg.packet.timestamp(), now_ns);

        let mut validity_changed = match msg.stale_override {
            Some(stale) => self.engine.set_feed_stale(&inst, stale),
            None => {
                if self.silence.last_envelope_was_new(&inst) {
                    update_feed_age(
                        &mut self.engine,
                        &msg.packet,
                        None,
                        now_ns,
                        self.stale_age_ns,
                        self.fresh_age_ns,
                    )
                } else {
                    false
                }
            }
        };

        if is_unexpected_snapshot(&msg.packet, &self.engine) {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            if validity_changed {
                return self.sync_all(world, now_ns);
            }
            return 0;
        }
        let Some(packet) =
            without_seeded_recorder_snapshots(msg.packet, &self.engine, &mut self.sequences)
        else {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            if validity_changed {
                return self.sync_all(world, now_ns);
            }
            return 0;
        };

        self.dirty_scratch.clear();
        {
            let mut handler = GraphApplyHandler {
                engine: &mut self.engine,
                dirty_indices: &mut self.dirty_scratch,
            };
            let _ = self
                .event_loop
                .process_live_packet(packet, now_ns, &mut handler);
        }
        validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
        validity_changed |= self
            .sequences
            .release_expired_holds(&mut self.engine, now_ns);
        if validity_changed {
            self.sync_all(world, now_ns)
        } else {
            self.sync_dirty(world, now_ns)
        }
    }

    fn apply_nats_envelope(
        &mut self,
        world: &mut WorldState,
        env: ParsedEnvelope,
        now_ns: u64,
    ) -> usize {
        let now_ns = self.engine.set_live_now_ns(now_ns);
        let inst = env.meta.instrument.clone();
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
        if self.silence.last_envelope_was_new(&env.meta.instrument)
            && !is_unexpected_snapshot(&packet, &self.engine)
        {
            validity_changed |= update_feed_age(
                &mut self.engine,
                &packet,
                env.meta.event_ts_ns,
                now_ns,
                self.stale_age_ns,
                self.fresh_age_ns,
            );
        }
        if is_unexpected_snapshot(&packet, &self.engine) {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            return if validity_changed {
                self.sync_all(world, now_ns)
            } else {
                0
            };
        }
        let Some(packet) =
            without_seeded_recorder_snapshots(packet, &self.engine, &mut self.sequences)
        else {
            validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
            return if validity_changed {
                self.sync_all(world, now_ns)
            } else {
                0
            };
        };

        self.dirty_scratch.clear();
        {
            let mut handler = GraphApplyHandler {
                engine: &mut self.engine,
                dirty_indices: &mut self.dirty_scratch,
            };
            let _ = self
                .event_loop
                .process_live_packet(packet, now_ns, &mut handler);
        }
        validity_changed |= was_valid != self.engine.feed_is_valid(&inst);
        if validity_changed {
            self.sync_all(world, now_ns)
        } else {
            self.sync_dirty(world, now_ns)
        }
    }

    fn sync_dirty(&mut self, world: &mut WorldState, now_ns: u64) -> usize {
        if self.dirty_scratch.is_empty() {
            return 0;
        }
        let now = world.now;
        let mut changed = 0usize;
        let indices = std::mem::take(&mut self.dirty_scratch);

        for &sig_idx in &indices {
            let Some(snap) = self.engine.signal_snapshot_by_index(sig_idx) else {
                continue;
            };
            if let Some(positions) = self.val_by_sig_idx.get(&sig_idx) {
                for &p in positions {
                    let v = &self.valuations[p];
                    let deps_ok = self.deps_valid(&v.feed_deps);
                    let (val, ok) = if deps_ok && snap.is_valid {
                        match snap.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                            Some(px) => (px, true),
                            None => (0.0, false),
                        }
                    } else {
                        (0.0, false)
                    };
                    if world
                        .signals
                        .set_valuation_slot(v.slot, val, ok, now, Some(now_ns))
                    {
                        changed += 1;
                    }
                }
            }
            if let Some(positions) = self.rate_by_sig_idx.get(&sig_idx) {
                for &p in positions {
                    let r = &self.rates[p];
                    let deps_ok = self.deps_valid(&r.feed_deps);
                    let (val, ok) = if deps_ok && snap.is_valid {
                        match snap.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                            Some(px) => (px, true),
                            None => (0.0, false),
                        }
                    } else {
                        (0.0, false)
                    };
                    if world
                        .signals
                        .set_rate_slot(r.slot, val, ok, now, Some(now_ns))
                    {
                        changed += 1;
                    }
                }
            }
            if let Some(positions) = self.aux_by_sig_idx.get(&sig_idx) {
                for &p in positions {
                    let a = &self.aux[p];
                    let deps_ok = self.deps_valid(&a.feed_deps);
                    let (val, ok) = if deps_ok && snap.is_valid {
                        match snap.value.as_f64().filter(|x| x.is_finite()) {
                            Some(x) => (x, true),
                            None => (0.0, false),
                        }
                    } else {
                        (0.0, false)
                    };
                    if world
                        .signals
                        .set_aux_slot(a.slot, val, ok, now, Some(now_ns))
                    {
                        changed += 1;
                    }
                }
            }
            if let Some(obs) = &self.signal_observer
                && let Some(Some(sig_id)) = self.index_to_id.get(sig_idx)
            {
                obs(sig_id, sig_idx, snap, now_ns);
            }
        }

        self.dirty_scratch = indices;
        self.dirty_scratch.clear();

        let generation = world.signals.advance_generation();
        if let Some(batch_obs) = &self.batch_observer {
            batch_obs(generation, now_ns);
        }
        changed
    }

    /// Full freshness & validity sync across all watched signals (updates monotonic timestamps for
    /// quiet healthy signals independently of partial dirty traffic!).
    pub(crate) fn sync_all(&mut self, world: &mut WorldState, now_ns: u64) -> usize {
        self.last_full_refresh = world.now;
        let now = world.now;
        let mut changed = 0usize;

        for v in &self.valuations {
            let deps_ok = self.deps_valid(&v.feed_deps);
            let snap = self.engine.signal_snapshot_by_index(v.signal_index);
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                        Some(px) => (px, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if world
                .signals
                .set_valuation_slot(v.slot, val, ok, now, Some(now_ns))
            {
                changed += 1;
            }
        }
        for r in &self.rates {
            let deps_ok = self.deps_valid(&r.feed_deps);
            let snap = self.engine.signal_snapshot_by_index(r.signal_index);
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite() && *x > 0.0) {
                        Some(px) => (px, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if world
                .signals
                .set_rate_slot(r.slot, val, ok, now, Some(now_ns))
            {
                changed += 1;
            }
        }
        for a in &self.aux {
            let deps_ok = self.deps_valid(&a.feed_deps);
            let snap = self.engine.signal_snapshot_by_index(a.signal_index);
            let (val, ok) = match snap {
                Some(s) if deps_ok && s.is_valid => {
                    match s.value.as_f64().filter(|x| x.is_finite()) {
                        Some(x) => (x, true),
                        None => (0.0, false),
                    }
                }
                _ => (0.0, false),
            };
            if world
                .signals
                .set_aux_slot(a.slot, val, ok, now, Some(now_ns))
            {
                changed += 1;
            }
        }

        if let Some(obs) = &self.signal_observer {
            for &sig_idx in &self.dirty_scratch {
                if let Some(snap) = self.engine.signal_snapshot_by_index(sig_idx)
                    && let Some(Some(sig_id)) = self.index_to_id.get(sig_idx)
                {
                    obs(sig_id, sig_idx, snap, now_ns);
                }
            }
        }
        self.dirty_scratch.clear();

        let generation = world.signals.advance_generation();
        if let Some(batch_obs) = &self.batch_observer {
            batch_obs(generation, now_ns);
        }
        changed
    }
}

impl InlineEventProcessor for MonteSignalProcessor {
    fn preprocess(&mut self, world: &mut WorldState, event: Event) -> Option<Event> {
        let Event::Custom(payload) = event else {
            return Some(event);
        };
        let inbound = match payload.downcast::<MonteInbound>() {
            Ok(b) => *b,
            Err(orig) => return Some(Event::Custom(orig)),
        };

        let dirty = match inbound {
            MonteInbound::Direct(msg) => self.apply_direct(world, msg),
            MonteInbound::NatsEnvelope { env, received_ns } => {
                self.apply_nats_envelope(world, *env, received_ns)
            }
            MonteInbound::NatsDisconnected => {
                for inst in &self.feed_instruments {
                    self.engine.set_feed_stale(inst, true);
                }
                self.sequences.on_reconnect(&self.feed_instruments);
                self.sync_all(world, world.now_unix_ns)
            }
            MonteInbound::NatsReconnected => {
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

    fn on_tick(&mut self, world: &mut WorldState) -> bool {
        let now_ns = self.engine.set_live_now_ns(world.now_unix_ns);
        self.dirty_scratch.clear();
        if self
            .event_loop
            .next_live_clock_ns()
            .is_some_and(|next| next <= now_ns)
        {
            let mut handler = GraphApplyHandler {
                engine: &mut self.engine,
                dirty_indices: &mut self.dirty_scratch,
            };
            let _ = self.event_loop.process_live_clock(now_ns, &mut handler);
        }
        let mut validity_changed = self
            .sequences
            .release_expired_holds(&mut self.engine, now_ns);
        validity_changed |= self.silence.hold_silent(&mut self.engine, now_ns);

        if validity_changed
            || world.now.saturating_duration_since(self.last_full_refresh)
                >= self.heartbeat_interval
        {
            return self.sync_all(world, now_ns) > 0;
        }
        if !self.dirty_scratch.is_empty() {
            return self.sync_dirty(world, now_ns) > 0;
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

/// Spawns a thin dedicated OS thread reading Monte `md.*` NATS subjects and pushing parsed
/// envelopes straight into Core's single ingress channel (skipped when `disable_nats_market_data`).
pub(crate) fn spawn_monte_nats_reader(
    nats_addr: String,
    subjects: Vec<String>,
    busy_poll: bool,
    event_tx: EventSender,
    stop_flag: Arc<AtomicBool>,
) -> std::thread::JoinHandle<()> {
    std::thread::Builder::new()
        .name("carlo-monte-nats".to_owned())
        .spawn(move || {
            let mut connected_once = false;
            while !stop_flag.load(Ordering::Acquire) {
                match NatsClient::connect(&nats_addr, "carlo-inprocess", &subjects) {
                    Ok(mut client) => {
                        info!(addr = %nats_addr, subjects = subjects.len(), "connected to Monte NATS market data");
                        if connected_once {
                            let _ = event_tx.try_send(Event::Custom(Box::new(
                                MonteInbound::NatsReconnected,
                            )));
                        }
                        connected_once = true;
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
                                    if let Ok(Some(env)) = parse_market_data_envelope(&msg.payload)
                                    {
                                        let _ = event_tx.try_send(Event::Custom(Box::new(
                                            MonteInbound::NatsEnvelope {
                                                env: Box::new(env),
                                                received_ns,
                                            },
                                        )));
                                    }
                                }
                                Ok(None) => {}
                                Err(err) => {
                                    warn!(error = %err, "Monte NATS read error; marking feeds stale and reconnecting in 1s");
                                    let _ = event_tx.try_send(Event::Custom(Box::new(
                                        MonteInbound::NatsDisconnected,
                                    )));
                                    break;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, addr = %nats_addr, "Monte NATS connect failed; retrying in 1s");
                    }
                }
                if !stop_flag.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_secs(1));
                }
            }
        })
        .expect("failed spawning carlo-monte-nats reader thread")
}
