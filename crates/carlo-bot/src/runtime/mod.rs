//! Single-threaded pinned Core runner (`CarloRuntime` / `RuntimeBuilder`), lock-free-friendly
//! `EventSender` ingress, and inline signal-processor hook (`InlineEventProcessor`).

pub mod broadcaster;
pub mod workers;

pub use broadcaster::{RpcTxTransport, TxBroadcaster, TxTransport};
pub use workers::{
    AsyncWorkers, CapitalCycleInput, CapitalCycleOutcome, CapitalManager,
    DefaultLendingCapitalManager, EffectHandler, NoopCapitalManager, NoopEffectHandler,
    read_onchain_lending_exposures_rpc, read_stale_xstock_multipliers_rpc,
    rpc_receipt_to_inclusion,
};

use crate::chain_feed::{ChainFeed, ChainFeedContext, NatsExecEventsFeed, RpcPollingChainFeed};
use crate::core::EngineCore;
use crate::leader::FastLaneLeaderClient;
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::moose::MooseClient;
use crate::planning::{build_synthetic_local_snapshot, validate_shadow_mode_snapshot};
use crate::protocol::{Command, Event};
use crate::rpc::RpcClient;
use crate::signals::unix_now_ns;
use crate::strategy::{StandardStrategy, Strategy};
use crate::telemetry::{PrometheusTelemetry, TelemetrySink, spawn_metrics_http_server};
use crate::world::WorldState;
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::sender_pool::SenderPool;
use carlo_core::signer::LocalSigner;
use carlo_core::wire::parse_address;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender, TryRecvError, TrySendError};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{error, info, warn};

/// Non-blocking, cloneable sender pushing [`Event`]s into Core's single ingress channel.
///
/// Tracks an atomic `enqueued` counter paired with Core's single-consumer `dequeued` counter for
/// race-free `has_pending()` checks during `--busy-poll` spinning.
#[derive(Clone)]
pub struct EventSender {
    tx: SyncSender<Event>,
    enqueued: Arc<AtomicU64>,
    dropped: Arc<AtomicU64>,
}

impl EventSender {
    #[inline]
    pub fn try_send(&self, ev: Event) -> bool {
        match self.tx.try_send(ev) {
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
        if self.tx.send(ev).is_ok() {
            self.enqueued.fetch_add(1, Ordering::Release);
            true
        } else {
            self.dropped.fetch_add(1, Ordering::Relaxed);
            false
        }
    }

    #[inline]
    pub fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

pub struct EventReceiver {
    rx: Receiver<Event>,
    enqueued: Arc<AtomicU64>,
    dequeued: u64,
}

impl EventReceiver {
    #[inline]
    pub fn has_pending(&self) -> bool {
        self.enqueued.load(Ordering::Acquire) != self.dequeued
    }

    #[inline]
    pub fn try_recv(&mut self) -> Result<Event, TryRecvError> {
        let res = self.rx.try_recv();
        if res.is_ok() {
            self.dequeued = self.dequeued.wrapping_add(1);
        }
        res
    }

    #[inline]
    pub fn recv_timeout(&mut self, timeout: Duration) -> Result<Event, mpsc::RecvTimeoutError> {
        let res = self.rx.recv_timeout(timeout);
        if res.is_ok() {
            self.dequeued = self.dequeued.wrapping_add(1);
        }
        res
    }
}

pub fn event_channel(capacity: usize) -> (EventSender, EventReceiver) {
    let (tx, rx) = mpsc::sync_channel(capacity.max(64));
    let enqueued = Arc::new(AtomicU64::new(0));
    let dropped = Arc::new(AtomicU64::new(0));
    (
        EventSender {
            tx,
            enqueued: Arc::clone(&enqueued),
            dropped,
        },
        EventReceiver {
            rx,
            enqueued,
            dequeued: 0,
        },
    )
}

/// Optional synchronous event preprocessor executed **inline on Core's pinned OS thread** before
/// [`EngineCore::step`].
///
/// Used by `carlo-inprocess` to drive Monte's `!Send` `MarketDataEngine` + `SignalGraph` directly
/// on Core's thread with zero seqlocks, zero locks, and zero cross-thread hops.
pub trait InlineEventProcessor: 'static {
    /// Inspects an incoming [`Event`]. If it consumes & transforms the event (e.g. a market-data
    /// packet mutating `world.signals` directly), return `Some(Event::SignalsUpdated { .. })`
    /// (or `None` to suppress stepping the strategy when nothing changed). To pass the event
    /// through untouched, return `Some(event)`.
    fn preprocess(&mut self, world: &mut WorldState, event: Event) -> Option<Event>;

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

/// Builder assembling and launching a complete Carlo node (single-threaded deterministic Core +
/// parallel `TxBroadcaster` + async I/O edges).
pub struct RuntimeBuilder<S: Strategy> {
    cfg: BotConfig,
    shadow_mode: ShadowMode,
    strategy_factory: StrategyFactory<S>,
    chain_feed: Option<Box<dyn ChainFeed>>,
    transport: Option<Arc<dyn TxTransport>>,
    capital: Option<Arc<dyn CapitalManager>>,
    telemetry: Option<Arc<dyn TelemetrySink>>,
    custom_effects: Option<Arc<dyn EffectHandler>>,
    inline_processor: Option<InlineProcessorFactory>,
    accept_nats_valuations: bool,
    disable_nats_listener: bool,
    pin_cpu_override: Option<usize>,
    busy_poll_override: Option<bool>,
    on_started: Option<Box<dyn FnOnce(EventSender) -> Result<()> + Send>>,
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
            capital: None,
            telemetry: None,
            custom_effects: None,
            inline_processor: None,
            accept_nats_valuations: true,
            disable_nats_listener: false,
            pin_cpu_override: None,
            busy_poll_override: None,
            on_started: None,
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

    /// Invoked right after Core's thread initializes, receiving a clone of [`EventSender`] so
    /// downstream producers (direct CEX WebSockets, custom execution-events listeners, etc.) can
    /// inject events straight into Core.
    pub fn with_on_started<F>(mut self, hook: F) -> Self
    where
        F: FnOnce(EventSender) -> Result<()> + Send + 'static,
    {
        self.on_started = Some(Box::new(hook));
        self
    }

    /// Runs the Carlo node until `shutdown` signals `true` or a fail-closed safety violation exits.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        let cfg = Arc::new(self.cfg);
        let shadow_mode = self.shadow_mode;
        let prop_amm = parse_address(&cfg.contract.prop_amm_address).unwrap_or([0u8; 20]);
        let wmon = parse_address(&cfg.contract.wmon_address).unwrap_or([0u8; 20]);
        let synthetic_local = shadow_mode == ShadowMode::Local && prop_amm == [0u8; 20];
        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;

        // 1. Load hot keys (never needed in ShadowMode::Local!).
        let (sender_pool, updater_addrs, gas_refiller) = if shadow_mode == ShadowMode::Local {
            (None, Vec::new(), None)
        } else {
            let signers = load_updater_signers(&cfg.senders.updater_keys_env)?;
            let addrs: Vec<[u8; 20]> = signers.iter().map(LocalSigner::address).collect();
            let mut pool = SenderPool::new_with_idle_poll(
                signers,
                cfg.senders.reuse_after_blocks,
                cfg.senders.idle_poll_interval_blocks,
            )?
            .with_replacement_bump_pct(u128::from(cfg.senders.replacement_bump_pct));
            if !cfg.senders.high_balance_senders.is_empty() {
                let mut hb = Vec::with_capacity(cfg.senders.high_balance_senders.len());
                for s in &cfg.senders.high_balance_senders {
                    hb.push(parse_address(s)?);
                }
                pool = pool.with_high_balance_senders(&hb);
            }
            let refiller = if cfg.senders.refill.enabled {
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
            (Some(pool), addrs, refiller)
        };

        // 2. Cold-start initial head + canonical Page-0 snapshot (or synthetic local sandbox).
        let (initial_head, initial_snap, offline_clock) = if synthetic_local {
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

        // Seed updater nonces/balances before starting Core.
        let mut seeded_pool = sender_pool;
        if let Some(pool) = seeded_pool.as_mut() {
            for &addr in &updater_addrs {
                if let Ok(acct) = rpc.get_account_snapshot(addr, initial_head.block_number).await {
                    pool.reconcile_rpc_snapshot(acct);
                }
            }
        }

        // 3. Assemble telemetry, transport, capital manager, Moose client, and ChainFeed.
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
            let sd = shutdown.clone();
            tokio::spawn(async move {
                spawn_metrics_http_server(bind, sink, sd).await;
            });
        }

        let transport: Arc<dyn TxTransport> = self
            .transport
            .unwrap_or_else(|| Arc::new(RpcTxTransport::new(rpc.clone())));
        let capital: Arc<dyn CapitalManager> = match self.capital {
            Some(c) => c,
            None => Arc::new(DefaultLendingCapitalManager::from_config(&cfg, shadow_mode)?),
        };
        let custom_effects: Arc<dyn EffectHandler> = self
            .custom_effects
            .unwrap_or_else(|| Arc::new(NoopEffectHandler));
        let moose = if cfg.taker.enabled && !cfg.taker.pairs.is_empty() {
            let agg = parse_address(&cfg.taker.moose_aggregator_address)?;
            let client = MooseClient::new(cfg.taker.moose_api_url.clone(), agg, cfg.chain.chain_id)?;
            if let Err(err) = client.verify_config().await {
                warn!(
                    error = %err,
                    "Moose /v1/config check failed at startup; gating Moose quotes until verified"
                );
            }
            Some(client)
        } else {
            None
        };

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
            None => Box::new(RpcPollingChainFeed::new(
                rpc.clone(),
                cfg.chain.head_poll_ms.max(20),
            )),
        };
        let feed_name = chain_feed.name();
        let feed_caps = chain_feed.capabilities();

        // 4. Create Core's single ingress channel, parallel TxBroadcaster, and AsyncWorkers.
        let (event_tx, mut event_rx) = event_channel(cfg.runtime.event_queue_capacity);
        let active_epoch = Arc::new(AtomicU64::new(1));
        let rt_handle = tokio::runtime::Handle::current();

        let mut broadcaster = TxBroadcaster::spawn(
            cfg.runtime.broadcast_workers,
            Duration::from_micros(cfg.runtime.precision_spin_window_us),
            Arc::clone(&active_epoch),
            transport,
            event_tx.clone(),
            rt_handle.clone(),
        );
        let workers = AsyncWorkers {
            cfg: Arc::clone(&cfg),
            rpc: rpc.clone(),
            moose,
            prop_amm,
            wmon,
            gas_refiller,
            updater_addrs: updater_addrs.clone(),
            capital,
            telemetry: Arc::clone(&telemetry),
            custom_effects,
            event_tx: event_tx.clone(),
            rt_handle: rt_handle.clone(),
        };

        // 5. Spawn FastLane leader schedule poller (pushes Event::LeaderScheduleUpdated into Core).
        if cfg.cadence.fastlane.enabled {
            let leader = FastLaneLeaderClient::new(cfg.cadence.fastlane.leader_api_url.clone())?;
            let poll_ms = cfg.cadence.fastlane.leader_poll_ms.max(100);
            let tx_c = event_tx.clone();
            let mut sd = shutdown.clone();
            tokio::spawn(async move {
                loop {
                    if let Ok(entries) = leader.fetch_entries().await {
                        let _ = tx_c.try_send(Event::LeaderScheduleUpdated {
                            entries,
                            fetched_at: Instant::now(),
                        });
                    }
                    tokio::select! {
                        _ = sd.changed() => if *sd.borrow() { break; },
                        _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                    }
                }
            });
        }

        // 6. Spawn Monte NATS subscriber edge (for `carlo-bot` NATS mode, or side-control/shorts in
        //    `carlo-inprocess` whenever relevant control/short/valuation subjects are configured).
        let has_nats_subjects = !cfg.monte.strategy_status_subjects.is_empty()
            || (self.accept_nats_valuations && !cfg.monte.valuation_subjects.is_empty())
            || !cfg.monte.offchain_short_subjects.is_empty()
            || !cfg.monte.side_control_subjects.is_empty()
            || (self.accept_nats_valuations && cfg.taker.enabled && !cfg.taker.rate_subjects.is_empty());
        if !self.disable_nats_listener && has_nats_subjects {
            let known_keys: HashSet<String> = cfg
                .monte
                .tokens
                .iter()
                .filter_map(|t| t.monte_valuation_key.clone())
                .collect();
            let nats_cfg = MonteNatsConfig {
                nats_addr: cfg.monte.nats_addr.clone(),
                strategy_status_subjects: cfg.monte.strategy_status_subjects.clone(),
                valuation_subjects: if self.accept_nats_valuations {
                    cfg.monte.valuation_subjects.clone()
                } else {
                    Vec::new()
                },
                offchain_short_subjects: cfg.monte.offchain_short_subjects.clone(),
                taker_rate_subjects: if self.accept_nats_valuations && cfg.taker.enabled {
                    cfg.taker.rate_subjects.clone()
                } else {
                    Vec::new()
                },
                side_control_subjects: cfg.monte.side_control_subjects.clone(),
                allowed_strategy_ids: cfg.monte.allowed_strategy_ids.clone(),
                known_valuation_keys: known_keys,
                accept_valuations: self.accept_nats_valuations,
            };
            drop(spawn_monte_nats_listener(
                nats_cfg,
                event_tx.clone(),
                shutdown.clone(),
            ));
        }

        // 7. Spawn primary ChainFeed + automatic HTTP RPC fallback bridge into Core's ingress.
        let mut primary_rx = Some(chain_feed.spawn(
            ChainFeedContext {
                chain_id: cfg.chain.chain_id,
                prop_amm,
                tracked_senders: updater_addrs.clone(),
                initial_head: initial_head.clone(),
                synthetic_local,
                offline_clock,
                block_time_ms: cfg.chain.block_time_ms,
            },
            shutdown.clone(),
        ));
        {
            let tx_c = event_tx.clone();
            let rpc_c = rpc.clone();
            let fallback_timeout =
                Duration::from_millis(cfg.chain.exec_events.fallback_timeout_ms.max(500));
            let poll_interval = Duration::from_millis(cfg.chain.head_poll_ms.max(50));
            let is_rpc_primary = feed_name == "rpc-polling";
            let mut sd = shutdown.clone();
            tokio::spawn(async move {
                let mut last_primary_head = Instant::now();
                let mut in_fallback = false;
                let mut last_fallback_block = initial_head.block_number;
                let mut ticker = tokio::time::interval(poll_interval);
                loop {
                    tokio::select! {
                        _ = sd.changed() => if *sd.borrow() { break; },
                        maybe_ev = async {
                            match primary_rx.as_mut() {
                                Some(rx) => rx.recv().await,
                                None => std::future::pending().await,
                            }
                        } => {
                            match maybe_ev {
                                Some(ev) => {
                                    if matches!(ev, ChainEvent::Block { .. }) {
                                        last_primary_head = Instant::now();
                                        in_fallback = false;
                                    } else if matches!(ev, ChainEvent::Disconnected { .. }) {
                                        in_fallback = true;
                                    }
                                    let _ = tx_c.send(Event::Chain { event: ev, from_fallback: false });
                                }
                                None => {
                                    // Disable closed primary branch so fallback polling continues cleanly
                                    // without spamming repeated Disconnected events!
                                    primary_rx = None;
                                    if !is_rpc_primary {
                                        in_fallback = true;
                                        let _ = tx_c.send(Event::Chain {
                                            event: ChainEvent::Disconnected {
                                                reason: "primary chain feed channel closed".to_owned(),
                                            },
                                            from_fallback: true,
                                        });
                                    } else {
                                        break;
                                    }
                                }
                            }
                        }
                        _ = ticker.tick() => {
                            if !is_rpc_primary
                                && !synthetic_local
                                && (in_fallback || last_primary_head.elapsed() > fallback_timeout)
                            {
                                in_fallback = true;
                                if let Ok(h) = rpc_c.latest_block_head().await
                                    && h.block_number > last_fallback_block
                                    && let Ok(snap) = rpc_c.read_prop_amm_state_at(prop_amm, &h.block_tag()).await
                                {
                                    last_fallback_block = h.block_number;
                                    let _ = tx_c.send(Event::Chain {
                                        event: ChainEvent::Block {
                                            head: ChainBlockHead::from(h),
                                            logs: Vec::new(),
                                            snapshot: Some(Box::new(snap)),
                                        },
                                        from_fallback: true,
                                    });
                                }
                            }
                        }
                    }
                }
            });
        }

        // 8. Spawn Core's dedicated pinned OS thread!
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stop_flag_c = Arc::clone(&stop_flag);
        let pin_cpu = self.pin_cpu_override.or(cfg.runtime.pin_cpu);
        let busy_poll = self.busy_poll_override.unwrap_or(cfg.runtime.busy_poll);
        let max_drain = cfg.runtime.max_events_per_turn.max(1);
        let strategy_factory = self.strategy_factory;
        let inline_factory = self.inline_processor;
        let cfg_core = Arc::clone(&cfg);
        let telemetry_core = Arc::clone(&telemetry);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<Result<()>>();

        info!(
            chain_feed = feed_name,
            shadow_mode = %shadow_mode,
            pin_cpu = ?pin_cpu,
            busy_poll,
            broadcast_workers = cfg.runtime.broadcast_workers,
            "starting Carlo deterministic Core OS thread"
        );

        let core_thread = std::thread::Builder::new()
            .name("carlo-core".to_owned())
            .spawn(move || -> Result<()> {
                if let Some(cpu) = pin_cpu {
                    pin_current_thread(cpu)?;
                    info!(cpu, "pinned carlo-core OS thread");
                }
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
                let mut inline_proc = match inline_factory {
                    Some(f) => Some(f(&mut world)?),
                    None => None,
                };
                let strategy = strategy_factory(&cfg_core, shadow_mode)?;
                let mut core = EngineCore::new(world, strategy);
                core.seed_initial_state(initial_head, initial_snap)
                    .map_err(|e| anyhow!(e))?;
                let _ = ready_tx.send(Ok(()));

                let mut last_timer = Instant::now();
                let fallback_tick = Duration::from_millis(100);

                while !stop_flag_c.load(Ordering::Acquire) {
                    // Drain up to `max_drain` queued events per turn so timers/clocks never starve.
                    let mut drained = 0usize;
                    while drained < max_drain {
                        let ev = match event_rx.try_recv() {
                            Ok(ev) => ev,
                            Err(TryRecvError::Empty) => break,
                            Err(TryRecvError::Disconnected) => {
                                stop_flag_c.store(true, Ordering::Release);
                                break;
                            }
                        };
                        drained += 1;
                        let ev_to_step = if let Some(proc) = inline_proc.as_mut() {
                            let now_inst = Instant::now();
                            let now_u = unix_now_ns();
                            core.world.now = now_inst;
                            core.world.now_unix_ns = now_u;
                            core.world.signals.set_clock_unix_ns(now_u);
                            proc.preprocess(&mut core.world, ev)
                        } else {
                            Some(ev)
                        };
                        if let Some(ev_step) = ev_to_step {
                            let cmds = core.step(ev_step, Instant::now(), unix_now_ns());
                            dispatch_commands(cmds, &mut broadcaster, &workers);
                            if let Some(err) = core.fatal_error() {
                                error!(error = %err, "carlo-core exiting on fail-closed violation");
                                broadcaster.shutdown();
                                bail!("{err}");
                            }
                        }
                    }

                    // Run inline processor clock/heartbeat ticks (e.g. Monte TimeClock + 250ms refresh).
                    if let Some(proc) = inline_proc.as_mut() {
                        let now_inst = Instant::now();
                        let now_u = unix_now_ns();
                        core.world.now = now_inst;
                        core.world.now_unix_ns = now_u;
                        core.world.signals.set_clock_unix_ns(now_u);
                        if proc.on_tick(&mut core.world) {
                            let generation = core.world.signals.generation();
                            let cmds = core.step(
                                Event::SignalsUpdated {
                                    generation,
                                    dirty_count: 1,
                                },
                                core.world.now,
                                core.world.now_unix_ns,
                            );
                            dispatch_commands(cmds, &mut broadcaster, &workers);
                        }
                    }

                    // Run Strategy/Core deadline timer when due.
                    let now_tick = Instant::now();
                    let next_dl = earliest_deadline(
                        core.next_deadline(),
                        inline_proc.as_ref().and_then(|p| p.next_deadline()),
                        last_timer + fallback_tick,
                    );
                    if now_tick >= next_dl {
                        last_timer = now_tick;
                        let cmds = core.step(Event::TimerTick, now_tick, unix_now_ns());
                        dispatch_commands(cmds, &mut broadcaster, &workers);
                        if let Some(err) = core.fatal_error() {
                            broadcaster.shutdown();
                            bail!("{err}");
                        }
                        continue;
                    }

                    // Wait for the next event or deadline.
                    if drained == 0 {
                        if busy_poll {
                            std::hint::spin_loop();
                        } else {
                            let wait = next_dl.saturating_duration_since(now_tick);
                            match event_rx.recv_timeout(wait) {
                                Ok(ev) => {
                                    let ev_to_step = if let Some(proc) = inline_proc.as_mut() {
                                        core.world.now = Instant::now();
                                        core.world.now_unix_ns = unix_now_ns();
                                        proc.preprocess(&mut core.world, ev)
                                    } else {
                                        Some(ev)
                                    };
                                    if let Some(ev_step) = ev_to_step {
                                        let cmds =
                                            core.step(ev_step, Instant::now(), unix_now_ns());
                                        dispatch_commands(cmds, &mut broadcaster, &workers);
                                        if let Some(err) = core.fatal_error() {
                                            broadcaster.shutdown();
                                            bail!("{err}");
                                        }
                                    }
                                }
                                Err(mpsc::RecvTimeoutError::Timeout) => {}
                                Err(mpsc::RecvTimeoutError::Disconnected) => break,
                            }
                        }
                    }
                }

                broadcaster.shutdown();
                Ok(())
            })
            .context("failed spawning carlo-core OS thread")?;

        // Wait for Core initialization before firing optional downstream feed starter hook.
        ready_rx
            .await
            .context("carlo-core terminated before ready")??;
        if let Some(hook) = self.on_started {
            hook(event_tx.clone())?;
        }

        // Wait for shutdown signal or Core thread exit.
        let join_fut = tokio::task::spawn_blocking(move || core_thread.join());
        tokio::pin!(join_fut);
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    stop_flag.store(true, Ordering::Release);
                    let _ = event_tx.try_send(Event::TimerTick);
                }
                match join_fut.await {
                    Ok(Ok(res)) => res,
                    Ok(Err(_)) => bail!("carlo-core OS thread panicked"),
                    Err(e) => Err(e.into()),
                }
            }
            res = &mut join_fut => {
                match res {
                    Ok(Ok(inner)) => inner,
                    Ok(Err(_)) => bail!("carlo-core OS thread panicked"),
                    Err(e) => Err(e.into()),
                }
            }
        }
    }
}

fn dispatch_commands(
    cmds: Vec<Command>,
    broadcaster: &mut TxBroadcaster,
    workers: &AsyncWorkers,
) {
    for cmd in cmds {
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
