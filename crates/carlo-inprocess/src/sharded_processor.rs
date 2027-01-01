//! Elastic multi-threaded sharded Monte signal/valuation actor engine (`ShardedMonteSignalProcessor`).
//!
//! Partitions a heavy Monte `SignalGraph` and its upstream market-data feeds across `2..=64`
//! dedicated OS actor threads (`carlo-monte-shard-{i}`), each running its own pruned
//! `MonteSignalProcessor` + `MarketDataEngine` concurrently with Carlo Core:
//! - Independent asset/feed clusters land on separate shards with zero packet duplication.
//! - Subgraphs sharing common hub feeds replicate only those hub feeds while keeping terminal
//!   watched outputs disjoint across shards.
//! - Each shard streams compact dirty `SlotUpdate` batches back to Core's lock-free `output_rx`,
//!   which Core applies directly into `WorldState.signals` in nanoseconds (~2 ns per scalar),
//!   completely eliminating orderbook & valuation-graph CPU from Core's thread.
//!
//! When `signal_workers <= 1` (the default) or when the graph has only a single output group,
//! [`ShardedSignalTopology::plan`] returns `Err(proc_cfg)` so the caller stays on the zero-hop
//! inline [`MonteSignalProcessor`] with zero extra threads or channels.

use crate::monte_processor::{
    BatchFlushObserver, DirectMarketPacket, DirectPacketSender, MonteProcessorConfig,
    MonteSignalProcessor, OUT_FLAG_GENUINE, OUT_FLAG_HEARTBEAT, OUT_FLAG_IMPULSE_REPEAT,
    ResolvedSlot, SignalObserver, WatchedOutputSpec, WatchedRole,
};
#[cfg(feature = "nats-market-data")]
use crate::monte_processor::MonteInbound;
use crate::plan::{DoctorReport, FeedHealthStatus, SignalHealthStatus, SignalReadiness};
use anyhow::{Result, anyhow};
use carlo_bot::protocol::Event;
use carlo_bot::runtime::{DirectPollResult, EventSender, InlineEventProcessor, pin_current_thread};
use carlo_bot::signals::{SignalEntry, unix_now_ns};
use carlo_bot::world::WorldState;
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::compute::resolve_worker_count;
use carlo_core::config::{BotConfig, ShadowMode};
use crossbeam_channel::{Receiver, Sender, TryRecvError};
use monte_config::{FeedConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::ParsedEnvelope;
use monte_signals::{OwnRestingOrders, SignalGraph, SignalSnapshot};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Reliable lock-free NATS disconnect/reconnect control plane shared between Core and all shard
/// threads so control transitions are never dropped by a saturated data mailbox and pre-disconnect
/// shard output batches are strictly fenced by `disconnect_seq`.
#[cfg(feature = "nats-market-data")]
#[derive(Default)]
struct NatsControlState {
    disconnect_seq: AtomicU64,
    disconnect_gen: AtomicU64,
    reconnect_seq: AtomicU64,
    reconnect_gen: AtomicU64,
}

/// Message routed from feed producers or Core into a dedicated signal shard OS thread.
#[allow(clippy::large_enum_variant)]
pub(crate) enum ShardInbound {
    Direct {
        pkt: DirectMarketPacket,
        enqueued_at: Instant,
    },
    #[cfg(feature = "nats-market-data")]
    NatsEnvelope {
        generation: u64,
        env: ParsedEnvelope,
        deferred_payload: Option<Vec<u8>>,
        received_ns: u64,
        enqueued_at: Instant,
    },
    #[cfg(feature = "nats-market-data")]
    NatsControlWake,
    SetOwnRestingOrders {
        instrument: InstrumentId,
        orders: OwnRestingOrders,
    },
    Shutdown,
}

#[derive(Clone, Debug)]
enum ShardRoute {
    Single(usize),
    Multi(Vec<usize>),
}

/// Lock-free O(1) packet router backing sharded [`DirectPacketSender`] and NATS fan-out.
pub(crate) struct ShardedDirectRouter {
    shards: Vec<Sender<ShardInbound>>,
    routes: HashMap<InstrumentId, ShardRoute>,
    dropped: AtomicU64,
}

impl ShardedDirectRouter {
    pub(crate) fn route_direct(&self, msg: DirectMarketPacket) -> bool {
        let Some(route) = self.routes.get(msg.packet.instrument()) else {
            return true;
        };
        let enqueued_at = Instant::now();
        match route {
            ShardRoute::Single(idx) => {
                if self.shards[*idx]
                    .try_send(ShardInbound::Direct {
                        pkt: msg,
                        enqueued_at,
                    })
                    .is_ok()
                {
                    true
                } else {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                    false
                }
            }
            ShardRoute::Multi(indices) => {
                let mut ok = true;
                if let Some((&last, rest)) = indices.split_last() {
                    for &idx in rest {
                        if self.shards[idx]
                            .try_send(ShardInbound::Direct {
                                pkt: msg.clone(),
                                enqueued_at,
                            })
                            .is_err()
                        {
                            self.dropped.fetch_add(1, Ordering::Relaxed);
                            ok = false;
                        }
                    }
                    if self.shards[last]
                        .try_send(ShardInbound::Direct {
                            pkt: msg,
                            enqueued_at,
                        })
                        .is_err()
                    {
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                        ok = false;
                    }
                }
                ok
            }
        }
    }

    #[cfg(feature = "nats-market-data")]
    fn route_nats_envelope(
        &self,
        generation: u64,
        env: ParsedEnvelope,
        deferred_payload: Option<Vec<u8>>,
        received_ns: u64,
        enqueued_at: Instant,
    ) {
        let Some(route) = self.routes.get(&env.meta.instrument) else {
            return;
        };
        match route {
            ShardRoute::Single(idx) => {
                if self.shards[*idx]
                    .try_send(ShardInbound::NatsEnvelope {
                        generation,
                        env,
                        deferred_payload,
                        received_ns,
                        enqueued_at,
                    })
                    .is_err()
                {
                    self.dropped.fetch_add(1, Ordering::Relaxed);
                }
            }
            ShardRoute::Multi(indices) => {
                if let Some((&last, rest)) = indices.split_last() {
                    for &idx in rest {
                        if self.shards[idx]
                            .try_send(ShardInbound::NatsEnvelope {
                                generation,
                                env: env.clone(),
                                deferred_payload: deferred_payload.clone(),
                                received_ns,
                                enqueued_at,
                            })
                            .is_err()
                        {
                            self.dropped.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                    if self.shards[last]
                        .try_send(ShardInbound::NatsEnvelope {
                            generation,
                            env,
                            deferred_payload,
                            received_ns,
                            enqueued_at,
                        })
                        .is_err()
                    {
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
        }
    }

    #[cfg(feature = "nats-market-data")]
    fn wake_all_for_nats_control(&self) {
        for tx in &self.shards {
            let _ = tx.try_send(ShardInbound::NatsControlWake);
        }
    }

    fn route_own_resting_orders(&self, instrument: &InstrumentId, orders: OwnRestingOrders) {
        let Some(route) = self.routes.get(instrument) else {
            return;
        };
        match route {
            ShardRoute::Single(idx) => {
                let _ = self.shards[*idx].try_send(ShardInbound::SetOwnRestingOrders {
                    instrument: instrument.clone(),
                    orders,
                });
            }
            ShardRoute::Multi(indices) => {
                for &idx in indices {
                    let _ = self.shards[idx].try_send(ShardInbound::SetOwnRestingOrders {
                        instrument: instrument.clone(),
                        orders: orders.clone(),
                    });
                }
            }
        }
    }

    #[inline]
    pub(crate) fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

#[derive(Clone, Copy, Debug)]
struct SlotUpdate {
    target: ResolvedSlot,
    value: f64,
    valid: bool,
    source_ts_ns: Option<u64>,
    from_heartbeat: bool,
    force_dirty: bool,
    event_at: Instant,
}

struct ObserverEntry {
    signal_id: SignalId,
    signal_index: usize,
    snapshot: SignalSnapshot,
    rx_unix_ns: u64,
}

struct ShardOutputBatch {
    updates: Vec<SlotUpdate>,
    observers: Vec<ObserverEntry>,
    rx_unix_ns: u64,
    #[cfg(feature = "nats-market-data")]
    disconnect_seq: u64,
}

struct ShardPlanSpec {
    shard_idx: usize,
    rx: Receiver<ShardInbound>,
    strategy: StrategyConfig,
    feed_instruments: Vec<InstrumentId>,
    /// Global index in `all_feed_instruments` for each entry in `feed_instruments`.
    global_feed_indices: Vec<usize>,
    watched_outputs: Vec<WatchedOutputSpec>,
    per_instrument_silence_secs: BTreeMap<InstrumentId, f64>,
    feed_overrides: BTreeMap<InstrumentId, monte_config::FeedRuntimeOverride>,
    /// Subset of global `SignalId`s owned by this shard for `SignalObserver` delivery so shared
    /// replicated signals invoke observers at most once per update.
    owned_observer_signals: HashSet<SignalId>,
}

/// Pre-partitioned topology for [`ShardedMonteSignalProcessor`] allowing [`DirectPacketSender`]
/// handles to be handed to feed starters before Core spawns the shard threads.
pub struct ShardedSignalTopology {
    cfg: Arc<BotConfig>,
    registry: monte_signals::SignalRegistry,
    all_feed_instruments: Vec<InstrumentId>,
    all_outputs: Vec<WatchedOutputSpec>,
    default_max_book_depth_bps: Option<f64>,
    default_stale_age_secs: Option<f64>,
    default_silence_secs: f64,
    gap_hold_ns: u64,
    fresh_feed_age_ns: u64,
    heartbeat_interval: Duration,
    batch_packet_valuations: Option<bool>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
    signal_index_map: HashMap<SignalId, usize>,
    shards: Vec<ShardPlanSpec>,
    router: Arc<ShardedDirectRouter>,
    wake_armed: Arc<AtomicBool>,
    wake_tx: Arc<OnceLock<EventSender>>,
    max_coalesce: usize,
}

impl ShardedSignalTopology {
    /// Attempts to partition `proc_cfg` across up to `requested_shards` independent shards.
    ///
    /// Returns:
    /// - `Ok(Ok(topology))` when `>= 2` shards were formed,
    /// - `Ok(Err(proc_cfg))` when `requested_shards == 1` or the graph has `<= 1` output group
    ///   (caller should stay on zero-hop inline [`MonteSignalProcessor`]).
    #[allow(clippy::type_complexity)]
    pub fn plan(
        proc_cfg: MonteProcessorConfig,
        cfg: Arc<BotConfig>,
        requested_shards: usize,
        queue_capacity: usize,
    ) -> Result<std::result::Result<Self, MonteProcessorConfig>> {
        let effective = resolve_worker_count(requested_shards);
        if effective <= 1 || proc_cfg.watched_outputs.len() <= 1 {
            return Ok(Err(proc_cfg));
        }

        // Group watched outputs sharing the exact same SignalId so aliases/multi-role outputs stay
        // co-located on one shard.
        let mut group_idx_by_sig: HashMap<SignalId, usize> = HashMap::new();
        let mut groups: Vec<Vec<usize>> = Vec::new();
        for (pos, out) in proc_cfg.watched_outputs.iter().enumerate() {
            if let Some(&g) = group_idx_by_sig.get(&out.signal_id) {
                groups[g].push(pos);
            } else {
                let g = groups.len();
                group_idx_by_sig.insert(out.signal_id.clone(), g);
                groups.push(vec![pos]);
            }
        }
        if groups.len() <= 1 {
            return Ok(Err(proc_cfg));
        }

        let actual_shards = effective.min(groups.len());
        let deps_graph = build_signal_dependency_map(&proc_cfg.strategy.signals);

        // Compute transitive upstream signal count + feed set per output group.
        let mut group_feeds: Vec<BTreeSet<InstrumentId>> = Vec::with_capacity(groups.len());
        let mut group_weights: Vec<usize> = Vec::with_capacity(groups.len());
        for g in &groups {
            let mut feeds = BTreeSet::new();
            let mut roots = Vec::with_capacity(g.len());
            for &pos in g {
                let out = &proc_cfg.watched_outputs[pos];
                roots.push(out.signal_id.clone());
                feeds.extend(out.feed_deps.iter().cloned());
            }
            let closure = transitive_closure(&roots, &deps_graph);
            group_weights.push(closure.len().max(1) + g.len());
            group_feeds.push(feeds);
        }

        // Group output groups into connected components on shared feeds (zero feed duplication
        // when components >= actual_shards).
        let components = connected_components_by_feeds(&group_feeds);
        let shard_group_bins = assign_groups_to_shards(
            &components,
            &group_weights,
            actual_shards,
        );

        let all_feed_index: HashMap<InstrumentId, usize> = proc_cfg
            .feed_instruments
            .iter()
            .enumerate()
            .map(|(i, inst)| (inst.clone(), i))
            .collect();

        // Preserve global signal_index ordering from full StrategyConfig for SignalObserver parity.
        let mut signal_index_map: HashMap<SignalId, usize> = HashMap::new();
        if let Ok(full_graph) =
            SignalGraph::from_configs(&proc_cfg.strategy.signals, &proc_cfg.registry)
        {
            for (idx, sig_id) in full_graph.topological_order().iter().enumerate() {
                signal_index_map.insert(sig_id.clone(), idx);
            }
        }

        let chan_cap = queue_capacity.max(256);
        let mut shard_txs: Vec<Sender<ShardInbound>> = Vec::with_capacity(shard_group_bins.len());
        let mut shard_specs: Vec<ShardPlanSpec> = Vec::with_capacity(shard_group_bins.len());
        let mut inst_to_shards: HashMap<InstrumentId, Vec<usize>> = HashMap::new();

        for (shard_idx, bin) in shard_group_bins.into_iter().enumerate() {
            let mut shard_outputs = Vec::new();
            let mut root_ids = Vec::new();
            let mut required_feeds: BTreeSet<InstrumentId> = BTreeSet::new();
            for g_idx in bin {
                for &pos in &groups[g_idx] {
                    let out = proc_cfg.watched_outputs[pos].clone();
                    root_ids.push(out.signal_id.clone());
                    required_feeds.extend(out.feed_deps.iter().cloned());
                    shard_outputs.push(out);
                }
            }

            let (shard_strategy, shard_feeds) = build_pruned_shard_strategy(
                &proc_cfg.strategy,
                &proc_cfg.registry,
                &root_ids,
                &required_feeds,
                &deps_graph,
                &proc_cfg.feed_instruments,
            );

            let mut global_feed_indices = Vec::with_capacity(shard_feeds.len());
            for inst in &shard_feeds {
                inst_to_shards.entry(inst.clone()).or_default().push(shard_idx);
                if let Some(&gi) = all_feed_index.get(inst) {
                    global_feed_indices.push(gi);
                }
            }

            let shard_feed_set: HashSet<&InstrumentId> = shard_feeds.iter().collect();
            let per_instrument_silence_secs: BTreeMap<InstrumentId, f64> = proc_cfg
                .per_instrument_silence_secs
                .iter()
                .filter(|(k, _)| shard_feed_set.contains(k))
                .map(|(k, &v)| (k.clone(), v))
                .collect();
            let feed_overrides: BTreeMap<InstrumentId, monte_config::FeedRuntimeOverride> =
                proc_cfg
                    .feed_overrides
                    .iter()
                    .filter(|(k, _)| shard_feed_set.contains(k))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();

            let (tx, rx) = crossbeam_channel::bounded(chan_cap);
            shard_txs.push(tx);
            shard_specs.push(ShardPlanSpec {
                shard_idx,
                rx,
                strategy: shard_strategy,
                feed_instruments: shard_feeds,
                global_feed_indices,
                watched_outputs: shard_outputs,
                per_instrument_silence_secs,
                feed_overrides,
                owned_observer_signals: HashSet::new(),
            });
        }

        // Assign each global signal a single observer owner shard (preferring the shard that owns
        // it as a watched output, else the first shard whose pruned subgraph includes it).
        if proc_cfg.signal_observer.is_some() {
            let mut owner_by_sig: HashMap<SignalId, usize> = HashMap::new();
            for spec in &shard_specs {
                for out in &spec.watched_outputs {
                    owner_by_sig
                        .entry(out.signal_id.clone())
                        .or_insert(spec.shard_idx);
                }
            }
            for spec in &shard_specs {
                for sig in &spec.strategy.signals {
                    if let Some(id) = &sig.id {
                        owner_by_sig.entry(id.clone()).or_insert(spec.shard_idx);
                    }
                }
            }
            for (sig_id, owner_shard) in owner_by_sig {
                shard_specs[owner_shard].owned_observer_signals.insert(sig_id);
            }
        }

        let routes: HashMap<InstrumentId, ShardRoute> = inst_to_shards
            .into_iter()
            .map(|(inst, mut list)| {
                list.sort_unstable();
                list.dedup();
                let r = if list.len() == 1 {
                    ShardRoute::Single(list[0])
                } else {
                    ShardRoute::Multi(list)
                };
                (inst, r)
            })
            .collect();

        let router = Arc::new(ShardedDirectRouter {
            shards: shard_txs,
            routes,
            dropped: AtomicU64::new(0),
        });

        let max_coalesce = cfg.runtime.max_signal_coalesce.max(1);
        Ok(Ok(Self {
            cfg,
            registry: proc_cfg.registry,
            all_feed_instruments: proc_cfg.feed_instruments,
            all_outputs: proc_cfg.watched_outputs,
            default_max_book_depth_bps: proc_cfg.default_max_book_depth_bps,
            default_stale_age_secs: proc_cfg.default_stale_age_secs,
            default_silence_secs: proc_cfg.default_silence_secs,
            gap_hold_ns: proc_cfg.gap_hold_ns,
            fresh_feed_age_ns: proc_cfg.fresh_feed_age_ns,
            heartbeat_interval: proc_cfg.heartbeat_interval,
            batch_packet_valuations: proc_cfg.batch_packet_valuations,
            signal_observer: proc_cfg.signal_observer,
            batch_observer: proc_cfg.batch_observer,
            signal_index_map,
            shards: shard_specs,
            router,
            wake_armed: proc_cfg.wake_armed,
            wake_tx: Arc::new(OnceLock::new()),
            max_coalesce,
        }))
    }

    /// Number of dedicated signal shard OS threads that will be spawned.
    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Returns a [`DirectPacketSender`] that routes packets straight to each owning shard thread.
    pub fn direct_sender(&self) -> DirectPacketSender {
        DirectPacketSender::from_sharded(Arc::clone(&self.router))
    }

    /// Returns the shared `OnceLock<EventSender>` populated once Core's ingress `EventSender` is
    /// available so shard threads can send `Event::Wake` when Core is sleeping.
    pub(crate) fn wake_tx_slot(&self) -> Arc<OnceLock<EventSender>> {
        Arc::clone(&self.wake_tx)
    }
}

struct RegisteredGlobalOutput {
    spec: WatchedOutputSpec,
    slot: ResolvedSlot,
    feed_dep_global_indices: Vec<usize>,
}

/// Multi-threaded sharded Monte signal processor implementing [`InlineEventProcessor`].
///
/// Runs `K >= 2` dedicated OS shard threads concurrently with Core and applies compact scalar
/// `SlotUpdate` deltas into `WorldState.signals` in nanoseconds with zero locks on Core.
pub struct ShardedMonteSignalProcessor {
    router: Arc<ShardedDirectRouter>,
    output_rx: Receiver<ShardOutputBatch>,
    wake_armed: Arc<AtomicBool>,
    stop_flag: Arc<AtomicBool>,
    handles: Vec<JoinHandle<()>>,
    all_feed_instruments: Vec<InstrumentId>,
    feed_health: Arc<Vec<AtomicBool>>,
    outputs: Vec<RegisteredGlobalOutput>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
    shard_count: usize,
    #[cfg(feature = "nats-market-data")]
    nats_control: Arc<NatsControlState>,
    #[cfg(feature = "nats-market-data")]
    min_nats_gen: u64,
    #[cfg(feature = "nats-market-data")]
    min_disconnect_seq: u64,
}

impl ShardedMonteSignalProcessor {
    /// Registers all global signal slots & aliases on Core's `world.signals`, spawns all shard OS
    /// threads (verifying each shard's `MarketDataEngine` builds cleanly before returning), and
    /// applies initial feed-independent signal values (e.g. `Constant`).
    pub fn start(
        topology: ShardedSignalTopology,
        pin_cpus: Vec<usize>,
        world: &mut WorldState,
    ) -> Result<Self> {
        let shard_count = topology.shards.len();
        let mut global_slot_by_key: HashMap<(WatchedRole, String), ResolvedSlot> =
            HashMap::with_capacity(topology.all_outputs.len());
        let feed_index_map: HashMap<&InstrumentId, usize> = topology
            .all_feed_instruments
            .iter()
            .enumerate()
            .map(|(i, inst)| (inst, i))
            .collect();

        // Pass 1: register canonical slots on Core's `world.signals`.
        let mut registered: Vec<RegisteredGlobalOutput> =
            Vec::with_capacity(topology.all_outputs.len());
        for spec in &topology.all_outputs {
            let slot = match spec.role {
                WatchedRole::Valuation => ResolvedSlot::Valuation(
                    world.signals.register_valuation_slot(spec.store_key.clone()),
                ),
                WatchedRole::MarketRate => ResolvedSlot::MarketRate(
                    world.signals.register_rate_slot(spec.store_key.clone()),
                ),
                WatchedRole::Aux => {
                    ResolvedSlot::Aux(world.signals.register_aux_slot(spec.store_key.clone()))
                }
            };
            global_slot_by_key.insert((spec.role, spec.store_key.clone()), slot);
            let feed_dep_global_indices: Vec<usize> = spec
                .feed_deps
                .iter()
                .filter_map(|dep| feed_index_map.get(dep).copied())
                .collect();
            registered.push(RegisteredGlobalOutput {
                spec: spec.clone(),
                slot,
                feed_dep_global_indices,
            });
        }
        // Pass 2: register aliases after canonical slots.
        for item in &registered {
            for alias in &item.spec.alias_keys {
                match item.slot {
                    ResolvedSlot::Valuation(s) => {
                        world.signals.register_valuation_alias(alias.clone(), s)?;
                    }
                    ResolvedSlot::MarketRate(s) => {
                        world.signals.register_rate_alias(alias.clone(), s)?;
                    }
                    ResolvedSlot::Aux(s) => {
                        world.signals.register_aux_alias(alias.clone(), s)?;
                    }
                }
            }
        }

        let feed_health: Arc<Vec<AtomicBool>> = Arc::new(
            (0..topology.all_feed_instruments.len())
                .map(|_| AtomicBool::new(false))
                .collect(),
        );
        let (output_tx, output_rx) =
            crossbeam_channel::bounded::<ShardOutputBatch>(shard_count.saturating_mul(256).max(512));
        let stop_flag = Arc::new(AtomicBool::new(false));
        let has_signal_observer = topology.signal_observer.is_some();
        #[cfg(feature = "nats-market-data")]
        let nats_control = Arc::new(NatsControlState::default());

        let mut ready_rxs = Vec::with_capacity(shard_count);
        let mut handles = Vec::with_capacity(shard_count);

        for spec in topology.shards {
            let shard_idx = spec.shard_idx;
            let (ready_tx, ready_rx) = crossbeam_channel::bounded::<Result<()>>(1);
            ready_rxs.push(ready_rx);

            let global_targets: Vec<ResolvedSlot> = spec
                .watched_outputs
                .iter()
                .map(|o| {
                    *global_slot_by_key
                        .get(&(o.role, o.store_key.clone()))
                        .expect("global output slot registered")
                })
                .collect();

            let cfg_c = Arc::clone(&topology.cfg);
            let registry_c = topology.registry.clone();
            let output_tx_c = output_tx.clone();
            let feed_health_c = Arc::clone(&feed_health);
            let wake_armed_c = Arc::clone(&topology.wake_armed);
            let wake_tx_c = Arc::clone(&topology.wake_tx);
            let stop_c = Arc::clone(&stop_flag);
            #[cfg(feature = "nats-market-data")]
            let nats_control_c = Arc::clone(&nats_control);
            let pin_cpu = pin_cpus.get(shard_idx).copied();
            let max_coalesce = topology.max_coalesce;
            let default_max_book_depth_bps = topology.default_max_book_depth_bps;
            let default_stale_age_secs = topology.default_stale_age_secs;
            let default_silence_secs = topology.default_silence_secs;
            let gap_hold_ns = topology.gap_hold_ns;
            let fresh_feed_age_ns = topology.fresh_feed_age_ns;
            let heartbeat_interval = topology.heartbeat_interval;
            let batch_packet_valuations = topology.batch_packet_valuations;
            let signal_index_map = if has_signal_observer {
                Some(topology.signal_index_map.clone())
            } else {
                None
            };

            let jh = std::thread::Builder::new()
                .name(format!("carlo-monte-shard-{shard_idx}"))
                .spawn(move || {
                    run_signal_shard_thread(
                        shard_idx,
                        pin_cpu,
                        cfg_c,
                        registry_c,
                        spec,
                        global_targets,
                        default_max_book_depth_bps,
                        default_stale_age_secs,
                        default_silence_secs,
                        gap_hold_ns,
                        fresh_feed_age_ns,
                        heartbeat_interval,
                        batch_packet_valuations,
                        signal_index_map,
                        max_coalesce,
                        output_tx_c,
                        feed_health_c,
                        wake_armed_c,
                        wake_tx_c,
                        stop_c,
                        #[cfg(feature = "nats-market-data")]
                        nats_control_c,
                        ready_tx,
                    );
                })
                .expect("failed spawning carlo-monte-shard OS thread");
            handles.push(jh);
        }

        // Wait for every shard's local `MarketDataEngine` to initialize cleanly.
        let mut init_err: Option<anyhow::Error> = None;
        for rx in ready_rxs {
            match rx.recv() {
                Ok(Ok(())) => {}
                Ok(Err(err)) if init_err.is_none() => init_err = Some(err),
                Err(_) if init_err.is_none() => {
                    init_err = Some(anyhow!("signal shard exited before initialization"));
                }
                _ => {}
            }
        }
        if let Some(err) = init_err {
            stop_flag.store(true, Ordering::Release);
            for tx in &topology.router.shards {
                let _ = tx.try_send(ShardInbound::Shutdown);
            }
            for h in handles {
                let _ = h.join();
            }
            return Err(err);
        }

        let mut proc = Self {
            router: topology.router,
            output_rx,
            wake_armed: topology.wake_armed,
            stop_flag,
            handles,
            all_feed_instruments: topology.all_feed_instruments,
            feed_health,
            outputs: registered,
            signal_observer: topology.signal_observer,
            batch_observer: topology.batch_observer,
            shard_count,
            #[cfg(feature = "nats-market-data")]
            nats_control,
            #[cfg(feature = "nats-market-data")]
            min_nats_gen: 0,
            #[cfg(feature = "nats-market-data")]
            min_disconnect_seq: 0,
        };
        // Apply any initial feed-independent signal values (e.g. `Constant`) emitted on build.
        let _ = proc.drain_shard_outputs(world, shard_count.saturating_mul(2));
        info!(
            shards = shard_count,
            outputs = proc.outputs.len(),
            feeds = proc.all_feed_instruments.len(),
            "started multi-threaded sharded Monte signal processor"
        );
        Ok(proc)
    }

    /// Number of active OS signal shard threads.
    #[inline]
    pub fn shard_count(&self) -> usize {
        self.shard_count
    }

    /// Forwards `set_own_resting_orders` asynchronously to the shard(s) owning `instrument`.
    pub fn set_own_resting_orders(
        &self,
        instrument: &InstrumentId,
        orders: OwnRestingOrders,
    ) {
        self.router.route_own_resting_orders(instrument, orders);
    }

    /// Evaluates feed health (from lock-free atomic mirrors) and watched output readiness from
    /// Core's `WorldState.signals`.
    pub fn evaluate_readiness(
        &self,
        world: &WorldState,
        default_val_max_age: Duration,
        default_rate_max_age: Duration,
    ) -> DoctorReport {
        let now = world.now;
        let feeds: Vec<FeedHealthStatus> = self
            .all_feed_instruments
            .iter()
            .enumerate()
            .map(|(i, inst)| FeedHealthStatus {
                instrument: inst.clone(),
                valid: self.feed_health[i].load(Ordering::Acquire),
            })
            .collect();

        let signals: Vec<SignalHealthStatus> = self
            .outputs
            .iter()
            .map(|item| {
                let role_default = match item.spec.role {
                    WatchedRole::MarketRate => default_rate_max_age,
                    WatchedRole::Valuation | WatchedRole::Aux => default_val_max_age,
                };
                let max_age = item.spec.max_age.unwrap_or(role_default);
                let (entry, fresh_val) = match item.slot {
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
                let unhealthy_feeds = item
                    .spec
                    .feed_deps
                    .iter()
                    .enumerate()
                    .filter(|&(i, _)| {
                        item.feed_dep_global_indices
                            .get(i)
                            .is_none_or(|&gi| !self.feed_health[gi].load(Ordering::Acquire))
                    })
                    .map(|(_, inst)| inst.clone())
                    .collect();
                SignalHealthStatus {
                    store_key: item.spec.store_key.clone(),
                    signal_id: item.spec.signal_id.clone(),
                    role: item.spec.role,
                    required: item.spec.required,
                    status,
                    unhealthy_feeds,
                }
            })
            .collect();

        DoctorReport { feeds, signals }
    }

    fn drain_shard_outputs(&mut self, world: &mut WorldState, max_batches: usize) -> DirectPollResult {
        let limit = max_batches.max(1);
        let mut consumed = 0usize;
        let mut dirty = 0usize;
        let mut latest_ns = world.now_unix_ns;
        let now = world.now;

        while consumed < limit {
            let batch = match self.output_rx.try_recv() {
                Ok(b) => b,
                Err(TryRecvError::Empty) | Err(TryRecvError::Disconnected) => break,
            };
            consumed += 1;
            #[cfg(feature = "nats-market-data")]
            if batch.disconnect_seq < self.min_disconnect_seq {
                // Fence out pre-disconnect shard batches that were computed before Core observed
                // the newer NATS disconnect.
                continue;
            }
            if batch.rx_unix_ns > latest_ns {
                latest_ns = batch.rx_unix_ns;
            }
            for upd in batch.updates {
                let changed = match upd.target {
                    ResolvedSlot::Valuation(slot) => {
                        if upd.valid && world.signals.is_valuation_awaiting_fresh_update(slot) {
                            let stale_pre_invalidation = upd.from_heartbeat
                                || world
                                    .signals
                                    .valuation_invalidated_at(slot)
                                    .is_some_and(|inv_at| upd.event_at <= inv_at);
                            if stale_pre_invalidation {
                                false
                            } else {
                                world.signals.set_valuation_slot(
                                    slot,
                                    upd.value,
                                    upd.valid,
                                    now,
                                    upd.source_ts_ns,
                                ) || upd.force_dirty
                            }
                        } else {
                            world.signals.set_valuation_slot(
                                slot,
                                upd.value,
                                upd.valid,
                                now,
                                upd.source_ts_ns,
                            ) || upd.force_dirty
                        }
                    }
                    ResolvedSlot::MarketRate(slot) => {
                        world.signals.set_rate_slot(
                            slot,
                            upd.value,
                            upd.valid,
                            now,
                            upd.source_ts_ns,
                        ) || upd.force_dirty
                    }
                    ResolvedSlot::Aux(slot) => {
                        world.signals.set_aux_slot(
                            slot,
                            upd.value,
                            upd.valid,
                            now,
                            upd.source_ts_ns,
                        ) || upd.force_dirty
                    }
                };
                if changed {
                    dirty += 1;
                }
            }
            if let Some(obs) = &self.signal_observer {
                for ev in batch.observers {
                    obs(world, &ev.signal_id, ev.signal_index, &ev.snapshot, ev.rx_unix_ns);
                    dirty += 1;
                }
            }
        }

        if dirty > 0 {
            let generation = world.signals.advance_generation();
            if let Some(batch_obs) = &self.batch_observer {
                batch_obs(world, generation, latest_ns);
            }
        }
        DirectPollResult { consumed, dirty }
    }
}

impl Drop for ShardedMonteSignalProcessor {
    fn drop(&mut self) {
        self.stop_flag.store(true, Ordering::Release);
        for tx in &self.router.shards {
            let _ = tx.try_send(ShardInbound::Shutdown);
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

impl InlineEventProcessor for ShardedMonteSignalProcessor {
    #[cfg(feature = "nats-market-data")]
    fn preprocess(&mut self, world: &mut WorldState, event: Event) -> Option<Event> {
        let Event::Custom(payload) = event else {
            return Some(event);
        };
        let inbound = match payload.downcast::<MonteInbound>() {
            Ok(b) => *b,
            Err(orig) => return Some(Event::Custom(orig)),
        };
        let mut disconnect_dirty = 0usize;
        match inbound {
            MonteInbound::Envelope {
                generation,
                env,
                deferred_payload,
                received_ns,
            } => {
                if generation < self.min_nats_gen {
                    return None;
                }
                self.router.route_nats_envelope(
                    generation,
                    env,
                    deferred_payload,
                    received_ns,
                    Instant::now(),
                );
            }
            MonteInbound::Disconnected { generation } => {
                if generation < self.min_nats_gen {
                    return None;
                }
                self.min_nats_gen = generation;
                self.nats_control
                    .disconnect_gen
                    .fetch_max(generation, Ordering::Release);
                let seq = self
                    .nats_control
                    .disconnect_seq
                    .fetch_add(1, Ordering::SeqCst)
                    + 1;
                self.min_disconnect_seq = seq;
                for h in self.feed_health.iter() {
                    h.store(false, Ordering::Release);
                }
                // Immediately invalidate all feed-dependent slots on Core (preserving constants),
                // matching inline `MonteSignalProcessor::preprocess(Disconnected)`.
                let now = world.now;
                let now_ns = world.now_unix_ns;
                for item in &self.outputs {
                    if item.spec.feed_deps.is_empty() {
                        continue;
                    }
                    let changed = match item.slot {
                        ResolvedSlot::Valuation(slot) => {
                            if world
                                .signals
                                .get_valuation_entry(slot)
                                .is_some_and(|e| e.updated_at.is_some())
                            {
                                world
                                    .signals
                                    .set_valuation_slot(slot, 0.0, false, now, Some(now_ns))
                            } else {
                                false
                            }
                        }
                        ResolvedSlot::MarketRate(slot) => {
                            if world
                                .signals
                                .get_rate_entry(slot)
                                .is_some_and(|e| e.updated_at.is_some())
                            {
                                world
                                    .signals
                                    .set_rate_slot(slot, 0.0, false, now, Some(now_ns))
                            } else {
                                false
                            }
                        }
                        ResolvedSlot::Aux(slot) => {
                            if world
                                .signals
                                .get_aux_entry(slot)
                                .is_some_and(|e| e.updated_at.is_some())
                            {
                                world
                                    .signals
                                    .set_aux_slot(slot, 0.0, false, now, Some(now_ns))
                            } else {
                                false
                            }
                        }
                    };
                    if changed {
                        disconnect_dirty += 1;
                    }
                }
                self.router.wake_all_for_nats_control();
                if disconnect_dirty > 0 {
                    let generation = world.signals.advance_generation();
                    if let Some(batch_obs) = &self.batch_observer {
                        batch_obs(world, generation, now_ns);
                    }
                }
            }
            MonteInbound::Reconnected { generation } => {
                if generation < self.min_nats_gen {
                    return None;
                }
                self.nats_control
                    .reconnect_gen
                    .fetch_max(generation, Ordering::Release);
                self.nats_control
                    .reconnect_seq
                    .fetch_add(1, Ordering::SeqCst);
                self.router.wake_all_for_nats_control();
            }
        }
        let res = self.drain_shard_outputs(world, 64);
        let total_dirty = disconnect_dirty + res.dirty;
        if total_dirty > 0 {
            Some(Event::SignalsUpdated {
                generation: world.signals.generation(),
                dirty_count: total_dirty,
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
        self.drain_shard_outputs(world, max_coalesce.max(16))
    }

    fn arm_wake(&self, armed: bool) {
        self.wake_armed.store(armed, Ordering::SeqCst);
    }

    fn on_tick(&mut self, world: &mut WorldState) -> bool {
        self.drain_shard_outputs(world, 64).dirty > 0
    }

    fn next_deadline(&self) -> Option<Instant> {
        None
    }
}

#[allow(clippy::too_many_arguments)]
fn run_signal_shard_thread(
    shard_idx: usize,
    pin_cpu: Option<usize>,
    cfg: Arc<BotConfig>,
    registry: monte_signals::SignalRegistry,
    spec: ShardPlanSpec,
    global_targets: Vec<ResolvedSlot>,
    default_max_book_depth_bps: Option<f64>,
    default_stale_age_secs: Option<f64>,
    default_silence_secs: f64,
    gap_hold_ns: u64,
    fresh_feed_age_ns: u64,
    heartbeat_interval: Duration,
    batch_packet_valuations: Option<bool>,
    signal_index_map: Option<HashMap<SignalId, usize>>,
    max_coalesce: usize,
    output_tx: Sender<ShardOutputBatch>,
    feed_health: Arc<Vec<AtomicBool>>,
    wake_armed: Arc<AtomicBool>,
    wake_tx: Arc<OnceLock<EventSender>>,
    stop_flag: Arc<AtomicBool>,
    #[cfg(feature = "nats-market-data")]
    nats_control: Arc<NatsControlState>,
    ready_tx: Sender<Result<()>>,
) {
    if let Some(cpu) = pin_cpu
        && let Err(err) = pin_current_thread(cpu)
    {
        warn!(shard = shard_idx, cpu, error = %err, "failed pinning Monte signal shard CPU");
    }

    let now = Instant::now();
    let now_ns = unix_now_ns();
    let mut shard_world = match WorldState::new(
        cfg,
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        now,
        now_ns,
    ) {
        Ok(w) => w,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };

    let local_feed_pos: HashMap<InstrumentId, usize> = spec
        .feed_instruments
        .iter()
        .enumerate()
        .map(|(i, inst)| (inst.clone(), i))
        .collect();
    let output_local_feed_deps: Vec<Vec<usize>> = spec
        .watched_outputs
        .iter()
        .map(|o| {
            o.feed_deps
                .iter()
                .filter_map(|inst| local_feed_pos.get(inst).copied())
                .collect()
        })
        .collect();
    let mut feed_enqueued_at: Vec<Instant> = vec![now; spec.feed_instruments.len()];

    let staged_observers: Arc<Mutex<Vec<ObserverEntry>>> = Arc::new(Mutex::new(Vec::new()));
    let owned_observer_signals = spec.owned_observer_signals;
    let shard_signal_observer: Option<SignalObserver> = signal_index_map.map(|idx_map| {
        let staged = Arc::clone(&staged_observers);
        Arc::new(
            move |_w: &mut WorldState,
                  sig_id: &SignalId,
                  local_idx: usize,
                  snap: &SignalSnapshot,
                  ts_ns: u64| {
                if !owned_observer_signals.contains(sig_id) {
                    return;
                }
                let global_idx = idx_map.get(sig_id).copied().unwrap_or(local_idx);
                staged
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .push(ObserverEntry {
                        signal_id: sig_id.clone(),
                        signal_index: global_idx,
                        snapshot: snap.clone(),
                        rx_unix_ns: ts_ns,
                    });
            },
        ) as SignalObserver
    });

    let shard_proc_cfg = MonteProcessorConfig {
        strategy: spec.strategy,
        registry,
        feed_instruments: spec.feed_instruments,
        watched_outputs: spec.watched_outputs,
        per_instrument_silence_secs: spec.per_instrument_silence_secs,
        feed_overrides: spec.feed_overrides,
        default_max_book_depth_bps,
        default_stale_age_secs,
        default_silence_secs,
        gap_hold_ns,
        fresh_feed_age_ns,
        heartbeat_interval,
        batch_packet_valuations,
        signal_observer: shard_signal_observer,
        batch_observer: None,
        direct_rx: None,
        wake_armed: Arc::new(AtomicBool::new(false)),
    };

    let mut proc = match MonteSignalProcessor::build(shard_proc_cfg, &mut shard_world) {
        Ok(p) => p,
        Err(err) => {
            let _ = ready_tx.send(Err(err));
            return;
        }
    };
    let local_slots = proc.output_local_slots();
    debug_assert_eq!(local_slots.len(), global_targets.len());
    let slot_pairs: Vec<(ResolvedSlot, ResolvedSlot)> = local_slots
        .into_iter()
        .zip(global_targets)
        .collect();
    let mut prev_entries: Vec<SignalEntry> = vec![SignalEntry::default(); slot_pairs.len()];
    let mut sync_flags_buf: Vec<u8> = vec![0u8; slot_pairs.len()];
    #[cfg(feature = "nats-market-data")]
    let mut local_disconnect_seq: u64 = 0;
    #[cfg(feature = "nats-market-data")]
    let mut local_disconnect_gen: u64 = 0;
    #[cfg(feature = "nats-market-data")]
    let mut local_reconnect_seq: u64 = 0;

    #[cfg(feature = "nats-market-data")]
    let sync_nats_control = |shard_world: &mut WorldState,
                             proc: &mut MonteSignalProcessor,
                             staged_observers: &Mutex<Vec<ObserverEntry>>,
                             local_disconnect_seq: &mut u64,
                             local_disconnect_gen: &mut u64,
                             local_reconnect_seq: &mut u64| {
        let dseq = nats_control.disconnect_seq.load(Ordering::Acquire);
        if dseq > *local_disconnect_seq {
            let dgen = nats_control.disconnect_gen.load(Ordering::Acquire);
            *local_disconnect_seq = dseq;
            *local_disconnect_gen = (*local_disconnect_gen).max(dgen);
            staged_observers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .clear();
            let _ = proc.preprocess(
                shard_world,
                Event::Custom(Box::new(MonteInbound::Disconnected { generation: dgen })),
            );
        }
        let rseq = nats_control.reconnect_seq.load(Ordering::Acquire);
        if rseq > *local_reconnect_seq {
            let rgen = nats_control.reconnect_gen.load(Ordering::Acquire);
            *local_reconnect_seq = rseq;
            if rgen >= *local_disconnect_gen {
                let _ = proc.preprocess(
                    shard_world,
                    Event::Custom(Box::new(MonteInbound::Reconnected { generation: rgen })),
                );
            }
        }
    };

    let emit_changes = |shard_world: &WorldState,
                        proc: &mut MonteSignalProcessor,
                        prev_entries: &mut [SignalEntry],
                        sync_flags_buf: &mut [u8],
                        feed_enqueued_at: &[Instant],
                        staged_observers: &Mutex<Vec<ObserverEntry>>,
                        rx_unix_ns: u64,
                        #[cfg(feature = "nats-market-data")] disconnect_seq: u64| {
        proc.take_output_sync_flags(sync_flags_buf);
        let turn_now = shard_world.now;
        // Mirror feed health lock-free (guarded by disconnect_seq on Core; skip stale overwrites
        // if a newer disconnect arrived concurrently).
        #[cfg(feature = "nats-market-data")]
        let mirror_health = nats_control.disconnect_seq.load(Ordering::Acquire) == disconnect_seq;
        #[cfg(not(feature = "nats-market-data"))]
        let mirror_health = true;
        if mirror_health {
            for (local_f, &global_f) in spec.global_feed_indices.iter().enumerate() {
                if let Some(valid) = proc.feed_healthy_by_pos(local_f) {
                    feed_health[global_f].store(valid, Ordering::Release);
                }
            }
        }
        let mut updates = Vec::new();
        for (i, &(local_slot, global_slot)) in slot_pairs.iter().enumerate() {
            let entry = read_signal_entry(&shard_world.signals, local_slot);
            let prev = prev_entries[i];
            let flags = sync_flags_buf[i];
            let genuine = (flags & OUT_FLAG_GENUINE) != 0;
            let impulse_repeat = (flags & OUT_FLAG_IMPULSE_REPEAT) != 0;
            let heartbeat = (flags & OUT_FLAG_HEARTBEAT) != 0;
            let val_or_valid_changed =
                entry.valid != prev.valid || entry.value.to_bits() != prev.value.to_bits();
            if genuine
                || impulse_repeat
                || val_or_valid_changed
                || (heartbeat && entry.updated_at != prev.updated_at)
            {
                let deps = &output_local_feed_deps[i];
                let event_at = if deps.is_empty() {
                    turn_now
                } else {
                    deps.iter()
                        .map(|&fi| feed_enqueued_at[fi])
                        .max()
                        .unwrap_or(turn_now)
                };
                updates.push(SlotUpdate {
                    target: global_slot,
                    value: entry.value,
                    valid: entry.valid,
                    source_ts_ns: entry.source_timestamp_ns,
                    from_heartbeat: !genuine,
                    force_dirty: impulse_repeat,
                    event_at,
                });
                prev_entries[i] = entry;
            }
        }
        let observers = {
            let mut g = staged_observers.lock().unwrap_or_else(|p| p.into_inner());
            if g.is_empty() {
                Vec::new()
            } else {
                std::mem::take(&mut *g)
            }
        };
        if updates.is_empty() && observers.is_empty() {
            return;
        }
        let mut batch = ShardOutputBatch {
            updates,
            observers,
            rx_unix_ns,
            #[cfg(feature = "nats-market-data")]
            disconnect_seq,
        };
        // Never silently drop a valuation/signal update unless shutting down.
        loop {
            match output_tx.try_send(batch) {
                Ok(()) => {
                    if wake_armed.load(Ordering::SeqCst)
                        && wake_armed.swap(false, Ordering::SeqCst)
                        && let Some(tx) = wake_tx.get()
                    {
                        let _ = tx.try_send(Event::Wake);
                    }
                    break;
                }
                Err(crossbeam_channel::TrySendError::Disconnected(_)) => break,
                Err(crossbeam_channel::TrySendError::Full(returned)) => {
                    if stop_flag.load(Ordering::Acquire) {
                        break;
                    }
                    batch = returned;
                    std::thread::sleep(Duration::from_micros(200));
                }
            }
        }
    };

    // Emit initial startup snapshot (captures feed-independent `Constant` signals).
    emit_changes(
        &shard_world,
        &mut proc,
        &mut prev_entries,
        &mut sync_flags_buf,
        &feed_enqueued_at,
        &staged_observers,
        shard_world.now_unix_ns,
        #[cfg(feature = "nats-market-data")]
        local_disconnect_seq,
    );
    let _ = ready_tx.send(Ok(()));

    let mut direct_batch: Vec<DirectMarketPacket> = Vec::with_capacity(max_coalesce);

    while !stop_flag.load(Ordering::Acquire) {
        let now_inst = Instant::now();
        let wait = proc
            .next_deadline()
            .map(|dl| dl.saturating_duration_since(now_inst))
            .unwrap_or(Duration::from_millis(25))
            .min(Duration::from_millis(25));

        let first = match spec.rx.recv_timeout(wait) {
            Ok(msg) => Some(msg),
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => None,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        };

        if stop_flag.load(Ordering::Acquire) {
            break;
        }

        let turn_now = Instant::now();
        let turn_ns = unix_now_ns();
        shard_world.now = turn_now;
        shard_world.now_unix_ns = turn_ns;
        shard_world.signals.set_clock_unix_ns(turn_ns);

        #[cfg(feature = "nats-market-data")]
        sync_nats_control(
            &mut shard_world,
            &mut proc,
            &staged_observers,
            &mut local_disconnect_seq,
            &mut local_disconnect_gen,
            &mut local_reconnect_seq,
        );

        if let Some(first_msg) = first {
            let mut should_exit = false;
            let mut pending = Some(first_msg);
            let mut processed = 0usize;

            while processed < max_coalesce {
                let msg = match pending.take() {
                    Some(m) => m,
                    None => match spec.rx.try_recv() {
                        Ok(m) => m,
                        Err(_) => break,
                    },
                };
                processed += 1;
                #[cfg(feature = "nats-market-data")]
                sync_nats_control(
                    &mut shard_world,
                    &mut proc,
                    &staged_observers,
                    &mut local_disconnect_seq,
                    &mut local_disconnect_gen,
                    &mut local_reconnect_seq,
                );
                match msg {
                    ShardInbound::Shutdown => {
                        should_exit = true;
                        break;
                    }
                    ShardInbound::Direct { pkt, enqueued_at } => {
                        if let Some(&fi) = local_feed_pos.get(pkt.packet.instrument()) {
                            feed_enqueued_at[fi] = feed_enqueued_at[fi].max(enqueued_at);
                        }
                        direct_batch.push(pkt);
                    }
                    #[cfg(feature = "nats-market-data")]
                    ShardInbound::NatsEnvelope {
                        generation,
                        env,
                        deferred_payload,
                        received_ns,
                        enqueued_at,
                    } => {
                        if generation < local_disconnect_gen {
                            continue;
                        }
                        if !direct_batch.is_empty() {
                            let _ = proc.ingest_and_flush_direct(
                                &mut shard_world,
                                direct_batch.drain(..),
                            );
                        }
                        if let Some(&fi) = local_feed_pos.get(&env.meta.instrument) {
                            feed_enqueued_at[fi] = feed_enqueued_at[fi].max(enqueued_at);
                        }
                        let _ = proc.preprocess(
                            &mut shard_world,
                            Event::Custom(Box::new(MonteInbound::Envelope {
                                generation,
                                env,
                                deferred_payload,
                                received_ns,
                            })),
                        );
                    }
                    #[cfg(feature = "nats-market-data")]
                    ShardInbound::NatsControlWake => {}
                    ShardInbound::SetOwnRestingOrders { instrument, orders } => {
                        if !direct_batch.is_empty() {
                            let _ = proc.ingest_and_flush_direct(
                                &mut shard_world,
                                direct_batch.drain(..),
                            );
                        }
                        let _ = proc.set_own_resting_orders(&mut shard_world, &instrument, orders);
                    }
                }
            }
            if !direct_batch.is_empty() {
                let _ = proc.ingest_and_flush_direct(&mut shard_world, direct_batch.drain(..));
            }
            #[cfg(feature = "nats-market-data")]
            sync_nats_control(
                &mut shard_world,
                &mut proc,
                &staged_observers,
                &mut local_disconnect_seq,
                &mut local_disconnect_gen,
                &mut local_reconnect_seq,
            );
            emit_changes(
                &shard_world,
                &mut proc,
                &mut prev_entries,
                &mut sync_flags_buf,
                &feed_enqueued_at,
                &staged_observers,
                turn_ns,
                #[cfg(feature = "nats-market-data")]
                local_disconnect_seq,
            );
            if should_exit {
                break;
            }
        } else {
            let _ = proc.on_tick(&mut shard_world);
            emit_changes(
                &shard_world,
                &mut proc,
                &mut prev_entries,
                &mut sync_flags_buf,
                &feed_enqueued_at,
                &staged_observers,
                turn_ns,
                #[cfg(feature = "nats-market-data")]
                local_disconnect_seq,
            );
        }
    }
}

#[inline]
fn read_signal_entry(signals: &carlo_bot::signals::SignalState, slot: ResolvedSlot) -> SignalEntry {
    match slot {
        ResolvedSlot::Valuation(s) => signals.get_valuation_entry(s).unwrap_or_default(),
        ResolvedSlot::MarketRate(s) => signals.get_rate_entry(s).unwrap_or_default(),
        ResolvedSlot::Aux(s) => signals.get_aux_entry(s).unwrap_or_default(),
    }
}

fn build_signal_dependency_map(signals: &[SignalConfig]) -> HashMap<SignalId, Vec<SignalId>> {
    let all_ids: HashSet<&str> = signals
        .iter()
        .filter_map(|s| s.id.as_ref().map(|id| id.as_str()))
        .collect();
    let mut deps_map: HashMap<SignalId, Vec<SignalId>> = HashMap::with_capacity(signals.len());
    for sig in signals {
        let Some(id) = sig.id.as_ref() else {
            continue;
        };
        let mut found: BTreeSet<SignalId> = BTreeSet::new();
        for val in sig.params.values() {
            collect_referenced_signal_ids(val, id.as_str(), &all_ids, &mut found);
        }
        deps_map.insert(id.clone(), found.into_iter().collect());
    }
    deps_map
}

fn collect_referenced_signal_ids(
    val: &Value,
    self_id: &str,
    all_ids: &HashSet<&str>,
    out: &mut BTreeSet<SignalId>,
) {
    match val {
        Value::String(s) => {
            let trimmed = s.trim();
            if trimmed != self_id && all_ids.contains(trimmed) {
                out.insert(SignalId::from(trimmed));
            }
            // Also extract identifier-like tokens inside formula/expression strings.
            for token in trimmed.split(|c: char| {
                !(c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-' | '/'))
            }) {
                if !token.is_empty() && token != self_id && all_ids.contains(token) {
                    out.insert(SignalId::from(token));
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_referenced_signal_ids(item, self_id, all_ids, out);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                if k != self_id && all_ids.contains(k.as_str()) {
                    out.insert(SignalId::from(k.as_str()));
                }
                collect_referenced_signal_ids(v, self_id, all_ids, out);
            }
        }
        _ => {}
    }
}

fn transitive_closure(
    roots: &[SignalId],
    deps: &HashMap<SignalId, Vec<SignalId>>,
) -> HashSet<SignalId> {
    let mut visited: HashSet<SignalId> = HashSet::new();
    let mut stack: Vec<SignalId> = Vec::with_capacity(roots.len());
    for r in roots {
        if visited.insert(r.clone()) {
            stack.push(r.clone());
        }
    }
    while let Some(cur) = stack.pop() {
        if let Some(upstreams) = deps.get(&cur) {
            for dep in upstreams {
                if visited.insert(dep.clone()) {
                    stack.push(dep.clone());
                }
            }
        }
    }
    visited
}

fn connected_components_by_feeds(group_feeds: &[BTreeSet<InstrumentId>]) -> Vec<Vec<usize>> {
    let n = group_feeds.len();
    let mut feed_to_groups: HashMap<&InstrumentId, Vec<usize>> = HashMap::new();
    for (g, feeds) in group_feeds.iter().enumerate() {
        for f in feeds {
            feed_to_groups.entry(f).or_default().push(g);
        }
    }
    let mut visited = vec![false; n];
    let mut components = Vec::new();
    for start in 0..n {
        if visited[start] {
            continue;
        }
        let mut comp = Vec::new();
        let mut stack = vec![start];
        visited[start] = true;
        while let Some(u) = stack.pop() {
            comp.push(u);
            for f in &group_feeds[u] {
                if let Some(neighbors) = feed_to_groups.get(f) {
                    for &v in neighbors {
                        if !visited[v] {
                            visited[v] = true;
                            stack.push(v);
                        }
                    }
                }
            }
        }
        comp.sort_unstable();
        components.push(comp);
    }
    components
}

fn assign_groups_to_shards(
    components: &[Vec<usize>],
    group_weights: &[usize],
    actual_shards: usize,
) -> Vec<Vec<usize>> {
    if components.len() >= actual_shards {
        // Greedy LPT bin-packing of whole connected components -> zero feed duplication!
        let mut comp_with_weight: Vec<(usize, &Vec<usize>)> = components
            .iter()
            .map(|c| {
                let w: usize = c.iter().map(|&g| group_weights[g]).sum();
                (w, c)
            })
            .collect();
        comp_with_weight.sort_by_key(|a| std::cmp::Reverse(a.0));
        let mut bins: Vec<Vec<usize>> = vec![Vec::new(); actual_shards];
        let mut bin_weights: Vec<usize> = vec![0; actual_shards];
        for (w, comp) in comp_with_weight {
            let best_bin = bin_weights
                .iter()
                .enumerate()
                .min_by_key(|&(_, &bw)| bw)
                .map(|(i, _)| i)
                .unwrap_or(0);
            bins[best_bin].extend(comp.iter().copied());
            bin_weights[best_bin] = bin_weights[best_bin].saturating_add(w);
        }
        bins.retain(|b| !b.is_empty());
        return bins;
    }

    // Fewer connected components than requested shards (e.g. shared hub feed): seed one shard per
    // component, then split the heaviest multi-group shard across remaining shards so valuation
    // adjustments still parallelize across all requested shards!
    let mut bins: Vec<Vec<usize>> = components.to_vec();
    while bins.len() < actual_shards {
        let Some((split_idx, _)) = bins
            .iter()
            .enumerate()
            .filter(|(_, b)| b.len() > 1)
            .max_by_key(|(_, b)| b.iter().map(|&g| group_weights[g]).sum::<usize>())
        else {
            break;
        };
        let mut groups_to_split = std::mem::take(&mut bins[split_idx]);
        groups_to_split.sort_by(|&a, &b| group_weights[b].cmp(&group_weights[a]));
        let mut left = Vec::new();
        let mut right = Vec::new();
        let mut w_left = 0usize;
        let mut w_right = 0usize;
        for g in groups_to_split {
            if w_left <= w_right {
                left.push(g);
                w_left += group_weights[g];
            } else {
                right.push(g);
                w_right += group_weights[g];
            }
        }
        bins[split_idx] = left;
        if !right.is_empty() {
            bins.push(right);
        }
    }
    bins
}

fn build_pruned_shard_strategy(
    full: &StrategyConfig,
    registry: &monte_signals::SignalRegistry,
    root_ids: &[SignalId],
    required_feeds: &BTreeSet<InstrumentId>,
    deps_graph: &HashMap<SignalId, Vec<SignalId>>,
    all_feeds: &[InstrumentId],
) -> (StrategyConfig, Vec<InstrumentId>) {
    let closure = transitive_closure(root_ids, deps_graph);
    let pruned_signals: Vec<SignalConfig> = full
        .signals
        .iter()
        .filter(|s| s.id.as_ref().is_some_and(|id| closure.contains(id)))
        .cloned()
        .collect();

    if let Ok(validated) = SignalGraph::from_configs(&pruned_signals, registry) {
        let mut needed_feeds: BTreeSet<InstrumentId> = required_feeds.clone();
        needed_feeds.extend(validated.subscribed_instruments());
        let shard_feeds: Vec<InstrumentId> = all_feeds
            .iter()
            .filter(|inst| needed_feeds.contains(*inst))
            .cloned()
            .collect();
        let feed_set: HashSet<&InstrumentId> = shard_feeds.iter().collect();
        let mut shard_strategy = full.clone();
        shard_strategy.signals = pruned_signals;
        shard_strategy.feeds = full
            .feeds
            .iter()
            .filter(|f: &&FeedConfig| {
                f.params
                    .get("instrument")
                    .and_then(|v| v.as_str())
                    .is_some_and(|s| feed_set.contains(&InstrumentId::from(s)))
            })
            .cloned()
            .collect();
        shard_strategy
            .feed_settings
            .retain(|inst, _| feed_set.contains(inst));
        return (shard_strategy, shard_feeds);
    }

    // Fallback: if a custom signal encodes dependencies outside standard JSON string fields, keep
    // the full signal list for correctness while still executing this shard's outputs on its own
    // dedicated thread.
    (full.clone(), all_feeds.to_vec())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{InProcessApp, MontePlan};
    use monte_core::BookLevel;
    use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
    use monte_signals::SignalRegistry;
    use std::path::Path;

    fn test_cfg_four_tokens() -> BotConfig {
        let mut cfg = BotConfig::load_with_options(
            Path::new(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../config/quickstart.toml"
            )),
            true,
        )
        .unwrap();
        cfg.metrics.enabled = false;
        cfg.cadence.fastlane.enabled = false;
        cfg.taker.enabled = false;
        cfg.contract.prop_amm_address = "0x0000000000000000000000000000000000000000".to_owned();
        cfg.monte.tokens.clear();
        for (i, (sym, key)) in [
            ("BTC", "btc_fair"),
            ("ETH", "eth_fair"),
            ("SOL", "sol_fair"),
            ("MON", "mon_fair"),
        ]
        .into_iter()
        .enumerate()
        {
            cfg.monte.tokens.push(carlo_core::config::TokenConfig {
                symbol: sym.to_owned(),
                address: format!("0x{:040x}", i + 1),
                decimals: 18,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: None,
                monte_valuation_key: Some(key.to_owned()),
                monte_strategy_id: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                bid_spread_bps: 10.0,
                ask_spread_bps: 10.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff: 0.0,
            });
        }
        cfg
    }

    fn send_book(sender: &DirectPacketSender, inst: &str, bid: f64, ask: f64) {
        let snap = BookSnapshot::new(
            unix_now_ns(),
            InstrumentId::from(inst),
            vec![BookLevel::new(bid, 100.0)],
            vec![BookLevel::new(ask, 100.0)],
        );
        assert!(sender.try_send(DirectMarketPacket {
            packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
            received_ns: None,
            stale_override: Some(false),
        }));
    }

    #[test]
    fn sharded_signal_processor_independent_clusters_zero_feed_duplication() {
        let cfg = test_cfg_four_tokens();
        let json = r#"{
            "feeds": [
                {"instrument": "BINANCE.BTCUSD"},
                {"instrument": "BINANCE.ETHUSD"},
                {"instrument": "BINANCE.SOLUSD"},
                {"instrument": "BINANCE.MONUSD"}
            ],
            "signals": [
                {"id": "btc_mid", "type": "Midpoint", "instrument": "BINANCE.BTCUSD"},
                {"id": "btc_fair", "type": "LinearCombination", "signals": ["btc_mid"], "weights": [1.01]},
                {"id": "eth_mid", "type": "Midpoint", "instrument": "BINANCE.ETHUSD"},
                {"id": "eth_fair", "type": "LinearCombination", "signals": ["eth_mid"], "weights": [1.02]},
                {"id": "sol_mid", "type": "Midpoint", "instrument": "BINANCE.SOLUSD"},
                {"id": "sol_fair", "type": "LinearCombination", "signals": ["sol_mid"], "weights": [1.03]},
                {"id": "mon_mid", "type": "Midpoint", "instrument": "BINANCE.MONUSD"},
                {"id": "mon_fair", "type": "LinearCombination", "signals": ["mon_mid"], "weights": [1.04]}
            ]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let (_, proc_cfg) = plan.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        let topo = ShardedSignalTopology::plan(proc_cfg, Arc::new(cfg.clone()), 4, 256)
            .unwrap()
            .ok()
            .expect("4 independent clusters must form 4 shards");
        assert_eq!(topo.shard_count(), 4);
        // Verify ZERO feed duplication across shards (every feed routes to exactly 1 shard!).
        assert!(
            topo.router
                .routes
                .values()
                .all(|r| matches!(r, ShardRoute::Single(_))),
            "independent feed clusters must not replicate feeds across shards"
        );

        let direct = topo.direct_sender();
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            Instant::now(),
            unix_now_ns(),
        )
        .unwrap();
        let mut proc = ShardedMonteSignalProcessor::start(topo, Vec::new(), &mut world).unwrap();
        assert_eq!(proc.shard_count(), 4);

        send_book(&direct, "BINANCE.BTCUSD", 99_999.0, 100_001.0);
        send_book(&direct, "BINANCE.ETHUSD", 2_999.0, 3_001.0);
        send_book(&direct, "BINANCE.SOLUSD", 199.0, 201.0);
        send_book(&direct, "BINANCE.MONUSD", 0.99, 1.01);

        let deadline = Instant::now() + Duration::from_secs(2);
        let max_age = Duration::from_secs(5);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            let all_ready = ["btc_fair", "eth_fair", "sol_fair", "mon_fair"]
                .iter()
                .all(|k| {
                    world
                        .signals
                        .get_valuation_scoped(None, k, world.now, max_age)
                        .is_some()
                });
            if all_ready {
                break;
            }
            assert!(Instant::now() < deadline, "timed out waiting for sharded valuations");
            std::thread::sleep(Duration::from_millis(2));
        }

        assert!(
            (world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .unwrap()
                - 101_000.0)
                .abs()
                < 1e-6
        );
        assert!(
            (world
                .signals
                .get_valuation_scoped(None, "eth_fair", world.now, max_age)
                .unwrap()
                - 3_060.0)
                .abs()
                < 1e-6
        );
        assert!(
            (world
                .signals
                .get_valuation_scoped(None, "sol_fair", world.now, max_age)
                .unwrap()
                - 206.0)
                .abs()
                < 1e-6
        );
        assert!(
            (world
                .signals
                .get_valuation_scoped(None, "mon_fair", world.now, max_age)
                .unwrap()
                - 1.04)
                .abs()
                < 1e-6
        );

        let report = proc.evaluate_readiness(&world, max_age, max_age);
        assert!(report.is_healthy(), "sharded doctor report must be healthy: {report:?}");
    }

    #[test]
    fn sharded_signal_processor_splits_shared_hub_feed_and_runs_doctor_end_to_end() {
        let cfg = test_cfg_four_tokens();
        let json = r#"{
            "feeds": [
                {"instrument": "BINANCE.REFUSD"},
                {"instrument": "BINANCE.BTCUSD"},
                {"instrument": "BINANCE.ETHUSD"},
                {"instrument": "BINANCE.SOLUSD"},
                {"instrument": "BINANCE.MONUSD"}
            ],
            "signals": [
                {"id": "ref_mid", "type": "Midpoint", "instrument": "BINANCE.REFUSD"},
                {"id": "btc_mid", "type": "Midpoint", "instrument": "BINANCE.BTCUSD"},
                {"id": "btc_fair", "type": "LinearCombination", "signals": ["btc_mid", "ref_mid"], "weights": [1.0, 10.0]},
                {"id": "eth_mid", "type": "Midpoint", "instrument": "BINANCE.ETHUSD"},
                {"id": "eth_fair", "type": "LinearCombination", "signals": ["eth_mid", "ref_mid"], "weights": [1.0, 2.0]},
                {"id": "sol_mid", "type": "Midpoint", "instrument": "BINANCE.SOLUSD"},
                {"id": "sol_fair", "type": "LinearCombination", "signals": ["sol_mid", "ref_mid"], "weights": [1.0, 0.5]},
                {"id": "mon_mid", "type": "Midpoint", "instrument": "BINANCE.MONUSD"},
                {"id": "mon_fair", "type": "LinearCombination", "signals": ["mon_mid", "ref_mid"], "weights": [1.0, 0.1]}
            ]
        }"#;

        let obs_hits = Arc::new(AtomicU64::new(0));
        let batch_hits = Arc::new(AtomicU64::new(0));
        let obs_c = Arc::clone(&obs_hits);
        let batch_c = Arc::clone(&batch_hits);

        let report = InProcessApp::standard(SignalRegistry::with_builtins())
            .with_disable_nats_market_data(true)
            .with_signal_workers(2)
            .with_signal_observer(Arc::new(move |_, _, _, _, _| {
                obs_c.fetch_add(1, Ordering::Relaxed);
            }))
            .with_batch_observer(Arc::new(move |_, _, _| {
                batch_c.fetch_add(1, Ordering::Relaxed);
            }))
            .with_feed_starter(|_, h| {
                send_book(&h.direct_packets, "BINANCE.REFUSD", 0.99, 1.01);
                send_book(&h.direct_packets, "BINANCE.BTCUSD", 99_999.0, 100_001.0);
                send_book(&h.direct_packets, "BINANCE.ETHUSD", 2_999.0, 3_001.0);
                send_book(&h.direct_packets, "BINANCE.SOLUSD", 199.0, 201.0);
                send_book(&h.direct_packets, "BINANCE.MONUSD", 0.99, 1.01);
                Ok(())
            })
            .run_doctor_with_json(cfg, json, Duration::from_millis(120))
            .unwrap();

        assert!(
            report.is_healthy(),
            "shared-hub 2-shard doctor report must be healthy: {report:?}"
        );
        assert!(obs_hits.load(Ordering::Relaxed) >= 4);
        assert!(batch_hits.load(Ordering::Relaxed) >= 1);
        for (key, expected) in [
            ("btc_fair", 100_010.0),
            ("eth_fair", 3_002.0),
            ("sol_fair", 200.5),
            ("mon_fair", 1.1),
        ] {
            let st = report
                .signals
                .iter()
                .find(|s| s.store_key == key)
                .unwrap();
            match st.status {
                SignalReadiness::Ready { value, .. } => {
                    assert!(
                        (value - expected).abs() < 1e-6,
                        "expected {key}={expected}, got {value}"
                    );
                }
                ref other => panic!("expected {key} Ready, got {other:?}"),
            }
        }
    }

    #[cfg(feature = "nats-market-data")]
    #[test]
    fn sharded_nats_disconnect_invalidates_immediately_and_fences_stale_batches_under_full_inbox() {
        use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};

        let mut cfg = test_cfg_four_tokens();
        cfg.monte.tokens.truncate(2);
        let json = r#"{
            "feeds": [
                {"instrument": "BINANCE.BTCUSD"},
                {"instrument": "BINANCE.ETHUSD"}
            ],
            "signals": [
                {"id": "btc_fair", "type": "Midpoint", "instrument": "BINANCE.BTCUSD"},
                {"id": "eth_fair", "type": "Midpoint", "instrument": "BINANCE.ETHUSD"}
            ]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let (_, proc_cfg) = plan.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        // Tiny inbox capacity (2) so we can deliberately saturate the shard inbox.
        let topo = ShardedSignalTopology::plan(proc_cfg, Arc::new(cfg.clone()), 2, 2)
            .unwrap()
            .ok()
            .expect("2 independent clusters must form 2 shards");
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            Instant::now(),
            unix_now_ns(),
        )
        .unwrap();
        let mut proc = ShardedMonteSignalProcessor::start(topo, Vec::new(), &mut world).unwrap();

        let make_env = |inst: &str, seq: u64, mid: f64, ts_ns: u64| ParsedEnvelope {
            meta: EnvelopeMeta {
                feed_id: format!("{inst}.default"),
                exchange: "BINANCE".to_owned(),
                instrument: InstrumentId::from(inst),
                channel: "default".to_owned(),
                market_type: None,
                source_sequence: None,
                publisher_sequence: Some(seq),
                publisher_session_id: Some("sess-1".to_owned()),
                event_ts_ns: Some(ts_ns),
                received_ts_ns: Some(ts_ns),
                normalized_ts_ns: Some(ts_ns),
                published_ts_ns: Some(ts_ns),
            },
            packet: Some(MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(
                    ts_ns,
                    InstrumentId::from(inst),
                    vec![BookLevel::new(mid - 1.0, 100.0)],
                    vec![BookLevel::new(mid + 1.0, 100.0)],
                ),
            )])),
        };

        let max_age = Duration::from_secs(5);
        // 1. Seed a valid gen-1 BTC valuation = 101.0 and confirm Core sees it.
        let ts1 = unix_now_ns();
        let _ = proc.preprocess(
            &mut world,
            Event::Custom(Box::new(MonteInbound::Envelope {
                generation: 1,
                env: make_env("BINANCE.BTCUSD", 1, 101.0, ts1),
                deferred_payload: None,
                received_ns: ts1,
            })),
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            if world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .is_some()
            {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }

        // 2. Flood gen-1 envelopes to saturate shard inbox & queue gen-1 output batches, then
        //    deliver a gen-2 Disconnected event on Core WITHOUT draining first!
        for seq in 2..=12u64 {
            let ts = unix_now_ns();
            let _ = proc.preprocess(
                &mut world,
                Event::Custom(Box::new(MonteInbound::Envelope {
                    generation: 1,
                    env: make_env("BINANCE.BTCUSD", seq, 101.0 + seq as f64, ts),
                    deferred_payload: None,
                    received_ns: ts,
                })),
            );
        }
        world.now = Instant::now();
        world.now_unix_ns = unix_now_ns();
        world.signals.set_clock_unix_ns(world.now_unix_ns);
        let ev = proc.preprocess(
            &mut world,
            Event::Custom(Box::new(MonteInbound::Disconnected { generation: 2 })),
        );
        assert!(
            matches!(ev, Some(Event::SignalsUpdated { .. })),
            "disconnect must immediately emit SignalsUpdated invalidating stale prices"
        );
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .is_none(),
            "BTC valuation must be invalidated immediately on disconnect"
        );

        // Give shards time to finish any already-in-flight gen-1 work and drain Core repeatedly:
        // stale gen-1 batches MUST NEVER resurrect the pre-disconnect valuation!
        for _ in 0..20 {
            std::thread::sleep(Duration::from_millis(5));
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            assert!(
                world
                    .signals
                    .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                    .is_none(),
                "stale pre-disconnect shard output must never resurrect invalidated valuation"
            );
        }

        // 3. Reconnect + fresh gen-2 envelope cleanly restores BTC valuation to 202.0.
        let _ = proc.preprocess(
            &mut world,
            Event::Custom(Box::new(MonteInbound::Reconnected { generation: 2 })),
        );
        let ts2 = unix_now_ns();
        let _ = proc.preprocess(
            &mut world,
            Event::Custom(Box::new(MonteInbound::Envelope {
                generation: 2,
                env: make_env("BINANCE.BTCUSD", 1, 202.0, ts2),
                deferred_payload: None,
                received_ns: ts2,
            })),
        );
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            if let Some(v) = world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
            {
                assert!((v - 202.0).abs() < 1e-6);
                break;
            }
            assert!(Instant::now() < deadline, "gen-2 reconnect update did not restore valuation");
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn sharded_cross_instrument_refresh_cannot_resurrect_invalidated_valuation() {
        let cfg = test_cfg_four_tokens();
        // 4 tokens across 2 shards -> each shard owns 2 distinct instruments (so a first packet on
        // the sibling instrument triggers `sync_all_inner` on the same shard!).
        let json = r#"{
            "feeds": [
                {"instrument": "BINANCE.BTCUSD"},
                {"instrument": "BINANCE.ETHUSD"},
                {"instrument": "BINANCE.SOLUSD"},
                {"instrument": "BINANCE.MONUSD"}
            ],
            "signals": [
                {"id": "btc_fair", "type": "Midpoint", "instrument": "BINANCE.BTCUSD"},
                {"id": "eth_fair", "type": "Midpoint", "instrument": "BINANCE.ETHUSD"},
                {"id": "sol_fair", "type": "Midpoint", "instrument": "BINANCE.SOLUSD"},
                {"id": "mon_fair", "type": "Midpoint", "instrument": "BINANCE.MONUSD"}
            ]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let (_, proc_cfg) = plan.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        let topo = ShardedSignalTopology::plan(proc_cfg, Arc::new(cfg.clone()), 2, 256)
            .unwrap()
            .ok()
            .expect("4 outputs on 2 shards");
        let direct = topo.direct_sender();
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            Instant::now(),
            unix_now_ns(),
        )
        .unwrap();
        let mut proc = ShardedMonteSignalProcessor::start(topo, Vec::new(), &mut world).unwrap();

        let max_age = Duration::from_secs(5);
        // 1. BTC gets valid valuation 101.0.
        send_book(&direct, "BINANCE.BTCUSD", 100.0, 102.0);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            if world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .is_some()
            {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }

        // 2. Core invalidates BTC (e.g. post-rebase multiplier change).
        std::thread::sleep(Duration::from_millis(2));
        world.now = Instant::now();
        let btc_addr = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1];
        world.invalidate_token_valuation(btc_addr);
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .is_none()
        );

        // 3. All 3 OTHER instruments receive their first book update (triggering `sync_all_inner`
        //    on whichever shard shares BTC). BTC MUST remain invalidated!
        send_book(&direct, "BINANCE.ETHUSD", 2999.0, 3001.0);
        send_book(&direct, "BINANCE.SOLUSD", 199.0, 201.0);
        send_book(&direct, "BINANCE.MONUSD", 0.99, 1.01);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            let others_ready = ["eth_fair", "sol_fair", "mon_fair"].iter().all(|k| {
                world
                    .signals
                    .get_valuation_scoped(None, k, world.now, max_age)
                    .is_some()
            });
            if others_ready {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
                .is_none(),
            "cross-instrument refresh on the same shard must NOT resurrect invalidated BTC valuation"
        );

        // 4. Genuine post-invalidation BTC update restores BTC cleanly.
        send_book(&direct, "BINANCE.BTCUSD", 49.0, 51.0);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            if let Some(v) = world
                .signals
                .get_valuation_scoped(None, "btc_fair", world.now, max_age)
            {
                assert!((v - 50.0).abs() < 1e-6);
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn sharded_repeated_identical_impulse_and_shared_signal_observer_single_delivery() {
        use monte_core::Side;
        use monte_feed::TradeUpdate;

        let mut cfg = test_cfg_four_tokens();
        cfg.monte.tokens.truncate(2);
        let json = r#"{
            "feeds": [
                {"instrument": "BINANCE.REFUSD"},
                {"instrument": "BINANCE.BTCUSD"},
                {"instrument": "BINANCE.ETHUSD"}
            ],
            "signals": [
                {"id": "ref_mid", "type": "Midpoint", "instrument": "BINANCE.REFUSD"},
                {"id": "btc_mid", "type": "Midpoint", "instrument": "BINANCE.BTCUSD"},
                {"id": "btc_fair", "type": "LinearCombination", "signals": ["btc_mid", "ref_mid"], "weights": [1.0, 1.0]},
                {"id": "eth_mid", "type": "Midpoint", "instrument": "BINANCE.ETHUSD"},
                {"id": "eth_fair", "type": "LinearCombination", "signals": ["eth_mid", "ref_mid"], "weights": [1.0, 1.0]},
                {"id": "btc_trade_qty", "type": "TradeAttrImpulse", "instrument": "BINANCE.BTCUSD", "attr": "quantity"}
            ]
        }"#;

        let ref_obs_hits = Arc::new(AtomicU64::new(0));
        let ref_obs_c = Arc::clone(&ref_obs_hits);
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .bind_aux("btc_trade_qty", "btc_trade_qty")
            .validate()
            .unwrap();
        let (_, mut proc_cfg) = plan.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        proc_cfg.signal_observer = Some(Arc::new(move |_w, sig_id, _idx, _snap, _ts| {
            if sig_id.as_str() == "ref_mid" {
                ref_obs_c.fetch_add(1, Ordering::Relaxed);
            }
        }));
        let topo = ShardedSignalTopology::plan(proc_cfg, Arc::new(cfg.clone()), 2, 256)
            .unwrap()
            .ok()
            .expect("shared hub splits across 2 shards");
        assert_eq!(topo.shard_count(), 2);
        let direct = topo.direct_sender();
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            Instant::now(),
            unix_now_ns(),
        )
        .unwrap();
        let mut proc = ShardedMonteSignalProcessor::start(topo, Vec::new(), &mut world).unwrap();

        // 1. One shared `ref_mid` update replicated to both shards must invoke SignalObserver ONCE!
        send_book(&direct, "BINANCE.REFUSD", 9.0, 11.0);
        let deadline = Instant::now() + Duration::from_secs(2);
        while ref_obs_hits.load(Ordering::Relaxed) == 0 {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        // Drain a bit more to prove the second shard does NOT deliver a duplicate callback.
        for _ in 0..10 {
            std::thread::sleep(Duration::from_millis(5));
            let _ = proc.poll_direct(&mut world, 64);
        }
        assert_eq!(
            ref_obs_hits.load(Ordering::Relaxed),
            1,
            "shared replicated signal must invoke SignalObserver exactly once per update"
        );

        // 2. Two distinct trade impulses with IDENTICAL quantity must BOTH advance generation!
        send_book(&direct, "BINANCE.BTCUSD", 99.0, 101.0);
        let send_trade = |qty: f64| {
            let tu = TradeUpdate::new(unix_now_ns(), Side::Buy, 100.0, qty);
            assert!(direct.try_send(DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                    InstrumentId::from("BINANCE.BTCUSD"),
                    tu,
                )]),
                received_ns: None,
                stale_override: Some(false),
            }));
        };

        // First trade impulse (qty = 42.0).
        send_trade(42.0);
        let max_age = Duration::from_secs(5);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let _ = proc.poll_direct(&mut world, 64);
            if world
                .signals
                .get_aux("btc_trade_qty", world.now, max_age)
                .is_some_and(|v| (v - 42.0).abs() < 1e-6)
            {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        let gen_after_first = world.signals.generation();

        // Second distinct trade impulse with the EXACT SAME quantity (42.0)!
        send_trade(42.0);
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            let res = proc.poll_direct(&mut world, 64);
            if res.dirty > 0 && world.signals.generation() > gen_after_first {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "second identical trade impulse must still emit dirty update and advance generation"
            );
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(world.signals.generation() > gen_after_first);
    }
}
