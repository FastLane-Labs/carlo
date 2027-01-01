//! Inline Monte `MarketDataEngine` + `SignalGraph` runner executing **directly on Carlo Core's
//! single pinned OS thread** (`carlo-inprocess`).
//!
//! Downstream crates with custom Rust Monte `Signal` types, custom strategies, or direct
//! in-process CEX WebSocket feeds can either:
//! - Embed Carlo programmatically inside their own Tokio runtime via [`MontePlan`] +
//!   [`InProcessApp::from_plan`] + [`InProcessApp::run`] (supporting multiple independent instances
//!   under one runtime, host-owned shutdown, and structured [`DoctorReport`] checks),
//! - Drive deterministic offline packet replay via [`InProcessReplayRunner`] using the exact same
//!   inline Monte engine and strategy logic as live/shadow mode, or
//! - Launch a standalone binary via the thin [`InProcessApp::run_cli`] adapter.

pub mod feed_guard;
mod monte_processor;
pub mod plan;
pub mod replay;
pub mod sharded_processor;

pub use monte_processor::{
    BatchFlushObserver, DirectMarketPacket, DirectPacketSender, MonteProcessorConfig,
    MonteSignalProcessor, SignalObserver, WatchedOutputSpec, WatchedRole,
};
pub use plan::{
    DoctorReport, FeedHealthStatus, MontePlan, ROOT_VALUATION_SENTINEL, SignalHealthStatus,
    SignalReadiness, ValidatedMontePlan,
};
pub use replay::{InProcessReplayRunner, ReplayStepInput, ReplaySummary};
pub use sharded_processor::{ShardedMonteSignalProcessor, ShardedSignalTopology};

use anyhow::{Result, anyhow, bail};
use carlo_bot::runtime::{
    EventSender, InlineEventProcessor, RuntimeBuilder, RuntimeContext, event_channel,
};
use carlo_bot::signals::unix_now_ns;
use carlo_bot::strategy::{StandardStrategy, Strategy};
use carlo_bot::world::WorldState;
use carlo_bot::{
    load_config_for_run_with_diagnostics, load_dotenv_file, spawn_process_shutdown_signals,
    warn_ignored_config_keys,
};
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::config::{BotConfig, ShadowMode};
use clap::Parser;
use monte_config::FeedRuntimeOverride;
use monte_core::{InstrumentId, SignalId};
use monte_signals::SignalRegistry;
#[cfg(feature = "nats-market-data")]
use monte_processor::spawn_monte_nats_reader;
use plan::AuxBindingSpec;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{info, warn};

/// Handles exposed to [`InProcessApp::with_feed_starter`] in BOTH `--doctor` and live modes.
#[derive(Clone)]
pub struct FeedHandles {
    /// Zero-allocation, lock-free sender injecting [`DirectMarketPacket`]s directly into Core's
    /// inline Monte ring buffer.
    pub direct_packets: DirectPacketSender,
    /// General Core ingress sender (for injecting `Event::Custom`, `Event::SignalDelta`, etc.).
    pub events: EventSender,
    /// Full shared [`RuntimeContext`] (`rpc`, `submit_rpc`, `prop_amm`, `updater_addrs`,
    /// `active_epoch`, `quiet_window`, `shutdown`, `rt_handle`) in live/shadow mode (`None` in
    /// standalone `--doctor` diagnostics mode).
    pub runtime: Option<RuntimeContext>,
}

pub type StrategyFactory<S> = Box<dyn FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send>;
pub type FeedStarterHook = Box<dyn FnOnce(&BotConfig, &FeedHandles) -> Result<()> + Send>;
pub type RuntimeCustomizer<S> =
    Box<dyn FnOnce(RuntimeBuilder<S>) -> Result<RuntimeBuilder<S>> + Send>;

enum MonteSource {
    Registry(SignalRegistry),
    Validated(Box<ValidatedMontePlan>),
}

/// Clean builder launching Carlo with Monte's `MarketDataEngine` + `SignalGraph` inline on Core's
/// pinned OS thread — programmatically via [`Self::run`] / [`Self::run_doctor`] or via
/// [`Self::run_cli`].
pub struct InProcessApp<S: Strategy> {
    monte: MonteSource,
    strategy_factory: StrategyFactory<S>,
    customize_runtime: Option<RuntimeCustomizer<S>>,
    feed_starters: Vec<FeedStarterHook>,
    valuation_bindings: BTreeMap<String, SignalId>,
    aux_bindings: Vec<AuxBindingSpec>,
    feed_overrides: BTreeMap<InstrumentId, FeedRuntimeOverride>,
    batch_packet_valuations: Option<bool>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
    disable_nats_market_data: bool,
    disable_control_nats: bool,
    channel_override: Option<String>,
    max_feed_silence_override: Option<f64>,
    pin_cpu_override: Option<usize>,
    busy_poll_override: Option<bool>,
    compute_workers_override: Option<usize>,
    signal_workers_override: Option<usize>,
    prepare_shutdown_rx: Option<watch::Receiver<bool>>,
}

impl InProcessApp<StandardStrategy> {
    /// Starts with Monte's `registry` and Carlo's default [`StandardStrategy`].
    pub fn standard(registry: SignalRegistry) -> Self {
        Self::with_strategy(registry, |cfg, _| Ok(StandardStrategy::defaults(cfg)))
    }

    /// Starts with a pre-validated [`ValidatedMontePlan`] and Carlo's default [`StandardStrategy`].
    pub fn standard_from_plan(plan: ValidatedMontePlan) -> Self {
        Self::from_plan(plan, |cfg, _| Ok(StandardStrategy::defaults(cfg)))
    }
}

impl<S: Strategy> InProcessApp<S> {
    /// Starts with Monte's `registry` and a custom [`Strategy`] factory built on Core's OS thread.
    pub fn with_strategy<F>(registry: SignalRegistry, factory: F) -> Self
    where
        F: FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send + 'static,
    {
        Self {
            monte: MonteSource::Registry(registry),
            strategy_factory: Box::new(factory),
            customize_runtime: None,
            feed_starters: Vec::new(),
            valuation_bindings: BTreeMap::new(),
            aux_bindings: Vec::new(),
            feed_overrides: BTreeMap::new(),
            batch_packet_valuations: None,
            signal_observer: None,
            batch_observer: None,
            disable_nats_market_data: false,
            disable_control_nats: false,
            channel_override: None,
            max_feed_silence_override: None,
            pin_cpu_override: None,
            busy_poll_override: None,
            compute_workers_override: None,
            signal_workers_override: None,
            prepare_shutdown_rx: None,
        }
    }

    /// Starts with an already-validated [`ValidatedMontePlan`] and a custom [`Strategy`] factory
    /// (ideal for programmatic embedding via [`Self::run`] or [`Self::run_doctor`]).
    pub fn from_plan<F>(plan: ValidatedMontePlan, factory: F) -> Self
    where
        F: FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send + 'static,
    {
        Self {
            monte: MonteSource::Validated(Box::new(plan)),
            strategy_factory: Box::new(factory),
            customize_runtime: None,
            feed_starters: Vec::new(),
            valuation_bindings: BTreeMap::new(),
            aux_bindings: Vec::new(),
            feed_overrides: BTreeMap::new(),
            batch_packet_valuations: None,
            signal_observer: None,
            batch_observer: None,
            disable_nats_market_data: false,
            disable_control_nats: false,
            channel_override: None,
            max_feed_silence_override: None,
            pin_cpu_override: None,
            busy_poll_override: None,
            compute_workers_override: None,
            signal_workers_override: None,
            prepare_shutdown_rx: None,
        }
    }

    /// Customizes the underlying [`RuntimeBuilder`] (e.g. `.with_chain_feed(...)`,
    /// `.with_transport(...)`, `.with_capital_manager(...)`, `.with_telemetry(...)`,
    /// `.with_effect_handler(...)`). Startup hooks added inside the customizer compose additively
    /// after Carlo's built-in Monte feed startup.
    pub fn with_runtime_customizer<F>(mut self, f: F) -> Self
    where
        F: FnOnce(RuntimeBuilder<S>) -> Result<RuntimeBuilder<S>> + Send + 'static,
    {
        self.customize_runtime = Some(Box::new(f));
        self
    }

    /// Additive hook invoked right after Monte's engine is ready in BOTH `--doctor` and live
    /// modes so direct-only bots (with NATS disabled) can start one or more in-process market-data
    /// feeds cleanly in registration order.
    pub fn with_feed_starter<F>(mut self, f: F) -> Self
    where
        F: FnOnce(&BotConfig, &FeedHandles) -> Result<()> + Send + 'static,
    {
        self.feed_starters.push(Box::new(f));
        self
    }

    /// Binds a configured token valuation key (or token symbol) to a specific Monte `SignalId`
    /// (or [`ROOT_VALUATION_SENTINEL`] `"@root"`). Applied when building a plan from registry/JSON.
    pub fn with_valuation_binding(
        mut self,
        store_key: impl Into<String>,
        signal_id: impl Into<SignalId>,
    ) -> Self {
        self.valuation_bindings
            .insert(store_key.into(), signal_id.into());
        self
    }

    /// Registers an optional auxiliary signal exposed under stable `alias` (and raw `signal_id`).
    pub fn with_aux_binding(
        mut self,
        alias: impl Into<String>,
        signal_id: impl Into<SignalId>,
    ) -> Self {
        self.aux_bindings.push(AuxBindingSpec {
            alias: alias.into(),
            signal_id: signal_id.into(),
            required: false,
            max_age: None,
        });
        self
    }

    /// Registers a **required** auxiliary signal exposed under stable `alias` (failing `--doctor`
    /// and [`DoctorReport::is_healthy`] if missing, invalid, or older than `max_age`).
    pub fn with_required_aux_binding(
        mut self,
        alias: impl Into<String>,
        signal_id: impl Into<SignalId>,
        max_age: Option<Duration>,
    ) -> Self {
        self.aux_bindings.push(AuxBindingSpec {
            alias: alias.into(),
            signal_id: signal_id.into(),
            required: true,
            max_age,
        });
        self
    }

    /// Exports additional optional `SignalGraph` signals into `WorldState.signals` as O(1)
    /// auxiliary slots under their raw `SignalId`s (accepting `0.0` and negative finite values).
    pub fn with_extra_watched_signals(
        mut self,
        signals: impl IntoIterator<Item = impl Into<SignalId>>,
    ) -> Self {
        for sig in signals {
            let sid: SignalId = sig.into();
            self.aux_bindings.push(AuxBindingSpec {
                alias: sid.as_str().to_owned(),
                signal_id: sid,
                required: false,
                max_age: None,
            });
        }
        self
    }

    /// Exports additional **required** `SignalGraph` signals into `WorldState.signals` as O(1)
    /// auxiliary slots that must be healthy for `--doctor` / [`DoctorReport::is_healthy`] to pass.
    pub fn with_required_watched_signals(
        mut self,
        signals: impl IntoIterator<Item = impl Into<SignalId>>,
    ) -> Self {
        for sig in signals {
            let sid: SignalId = sig.into();
            self.aux_bindings.push(AuxBindingSpec {
                alias: sid.as_str().to_owned(),
                signal_id: sid,
                required: true,
                max_age: None,
            });
        }
        self
    }

    pub fn with_signal_observer(mut self, observer: SignalObserver) -> Self {
        self.signal_observer = Some(observer);
        self
    }

    pub fn with_batch_observer(mut self, observer: BatchFlushObserver) -> Self {
        self.batch_observer = Some(observer);
        self
    }

    /// Attaches a per-instrument Monte [`FeedRuntimeOverride`] (channel/subject routing, seeding
    /// mode, trade-impact policy, depth cap toggle, staleness age, or silence timeout).
    pub fn with_feed_override(
        mut self,
        instrument: impl Into<InstrumentId>,
        override_cfg: FeedRuntimeOverride,
    ) -> Self {
        self.feed_overrides.insert(instrument.into(), override_cfg);
        self
    }

    /// Overrides whether Monte's terminal valuation formula batching
    /// (`SignalGraph::configure_packet_valuations`) is enabled on multi-update packets.
    pub fn with_packet_valuation_batching(mut self, enabled: bool) -> Self {
        self.batch_packet_valuations = Some(enabled);
        self
    }

    /// Disables the Monte NATS `md.*` market-data reader so `MarketDataEngine` runs purely on
    /// direct in-process packets sent via [`FeedHandles::direct_packets`], while keeping external
    /// NATS side-control and offchain-short subscriptions intact unless [`Self::with_disable_control_nats`]
    /// is also enabled.
    pub fn with_disable_nats_market_data(mut self, disable: bool) -> Self {
        self.disable_nats_market_data = disable;
        self
    }

    /// Also disables the NATS subscriber for offchain shorts and side-control risk halts.
    pub fn with_disable_control_nats(mut self, disable: bool) -> Self {
        self.disable_control_nats = disable;
        self
    }

    pub fn with_channel(mut self, channel: impl Into<String>) -> Self {
        self.channel_override = Some(channel.into());
        self
    }

    pub fn with_max_feed_silence_secs(mut self, secs: f64) -> Self {
        self.max_feed_silence_override = Some(secs);
        self
    }

    pub fn with_pin_cpu(mut self, cpu: Option<usize>) -> Self {
        self.pin_cpu_override = cpu;
        self
    }

    pub fn with_busy_poll(mut self, busy_poll: bool) -> Self {
        self.busy_poll_override = Some(busy_poll);
        self
    }

    /// Overrides `runtime.compute_workers` forwarded to [`RuntimeBuilder::with_compute_workers`]
    /// (`0` = auto cores, `1` = inline, `2..=64` = parallel DeFi/strategy compute pool).
    pub fn with_compute_workers(mut self, workers: usize) -> Self {
        self.compute_workers_override = Some(workers);
        self
    }

    /// Overrides `runtime.signal_workers` (`0` = auto cores, `1` = inline zero-hop on Core,
    /// `2..=64` = partition Monte's `SignalGraph` across parallel OS shard actor threads).
    pub fn with_signal_workers(mut self, workers: usize) -> Self {
        self.signal_workers_override = Some(workers);
        self
    }

    /// Attaches a two-phase prepare-shutdown receiver (e.g. from Unix `SIGUSR1`) forwarded to
    /// [`RuntimeBuilder::with_prepare_shutdown`].
    pub fn with_prepare_shutdown(mut self, rx: watch::Receiver<bool>) -> Self {
        self.prepare_shutdown_rx = Some(rx);
        self
    }

    #[allow(clippy::too_many_arguments)]
    fn resolve_plan(
        monte: MonteSource,
        cfg: &BotConfig,
        raw_json: Option<&str>,
        monte_path: Option<&Path>,
        valuation_bindings: BTreeMap<String, SignalId>,
        aux_bindings: Vec<AuxBindingSpec>,
        feed_overrides: BTreeMap<InstrumentId, FeedRuntimeOverride>,
        batch_packet_valuations: Option<bool>,
        channel_override: Option<String>,
        max_feed_silence_override: Option<f64>,
    ) -> Result<ValidatedMontePlan> {
        match monte {
            MonteSource::Validated(plan) => {
                if raw_json.is_some() || monte_path.is_some() {
                    bail!(
                        "InProcessApp::from_plan already owns a ValidatedMontePlan and cannot accept replacement Monte JSON or --monte-strategy"
                    );
                }
                if !valuation_bindings.is_empty()
                    || !aux_bindings.is_empty()
                    || !feed_overrides.is_empty()
                    || batch_packet_valuations.is_some()
                    || channel_override.is_some()
                    || max_feed_silence_override.is_some()
                {
                    bail!(
                        "graph bindings, feed overrides, channel, or feed-silence overrides cannot be added after MontePlan::validate(); configure them on MontePlan before calling .validate()"
                    );
                }
                plan.validate_config_compatibility(cfg)?;
                Ok(*plan)
            }
            MonteSource::Registry(registry) => {
                let mut plan = if let Some(json) = raw_json {
                    MontePlan::from_json(cfg, json, registry)?
                } else {
                    let path = monte_path
                        .map(Path::to_path_buf)
                        .or_else(|| cfg.monte.monte_strategy_json.as_ref().map(PathBuf::from))
                        .ok_or_else(|| {
                            anyhow!(
                                "missing Monte config path: pass --monte-strategy, call run_with_json / from_plan, or set [monte].monte_strategy_json"
                            )
                        })?;
                    MontePlan::from_file(cfg, &path, registry)?
                };
                for (k, sid) in valuation_bindings {
                    plan = plan.bind_valuation(k, sid);
                }
                for aux in aux_bindings {
                    if aux.required {
                        plan = plan.require_aux(aux.alias, aux.signal_id, aux.max_age);
                    } else {
                        plan = plan.bind_aux(aux.alias, aux.signal_id);
                    }
                }
                for (inst, ov) in feed_overrides {
                    plan = plan.with_feed_override(inst, ov);
                }
                if let Some(enabled) = batch_packet_valuations {
                    plan = plan.with_packet_valuation_batching(enabled);
                }
                if let Some(ch) = channel_override {
                    plan = plan.with_channel(ch);
                }
                if let Some(secs) = max_feed_silence_override {
                    plan = plan.with_max_feed_silence_secs(secs);
                }
                plan.validate()
            }
        }
    }

    /// Programmatic async launch inside the caller's existing Tokio runtime (no CLI parsing, no
    /// `.env` mutation, no global logger init, no Ctrl-C handler override).
    ///
    /// Supports running multiple independent `InProcessApp` instances concurrently under one Tokio
    /// runtime with separate `shutdown` watches.
    pub async fn run(
        self,
        cfg: BotConfig,
        shadow_mode: ShadowMode,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let plan = Self::resolve_plan(
            self.monte,
            &cfg,
            None,
            None,
            self.valuation_bindings,
            self.aux_bindings,
            self.feed_overrides,
            self.batch_packet_valuations,
            self.channel_override,
            self.max_feed_silence_override,
        )?;
        Self::run_validated(
            cfg,
            plan,
            shadow_mode,
            shutdown,
            self.strategy_factory,
            self.customize_runtime,
            self.feed_starters,
            self.signal_observer,
            self.batch_observer,
            self.disable_nats_market_data,
            self.disable_control_nats,
            self.pin_cpu_override,
            self.busy_poll_override,
            self.compute_workers_override,
            self.signal_workers_override,
            self.prepare_shutdown_rx,
            None,
        )
        .await
    }

    /// Programmatic async launch parsing `monte_json` against `cfg` and running inside the
    /// caller's existing Tokio runtime.
    pub async fn run_with_json(
        self,
        cfg: BotConfig,
        monte_json: &str,
        shadow_mode: ShadowMode,
        shutdown: watch::Receiver<bool>,
    ) -> Result<()> {
        let plan = Self::resolve_plan(
            self.monte,
            &cfg,
            Some(monte_json),
            None,
            self.valuation_bindings,
            self.aux_bindings,
            self.feed_overrides,
            self.batch_packet_valuations,
            self.channel_override,
            self.max_feed_silence_override,
        )?;
        Self::run_validated(
            cfg,
            plan,
            shadow_mode,
            shutdown,
            self.strategy_factory,
            self.customize_runtime,
            self.feed_starters,
            self.signal_observer,
            self.batch_observer,
            self.disable_nats_market_data,
            self.disable_control_nats,
            self.pin_cpu_override,
            self.busy_poll_override,
            self.compute_workers_override,
            self.signal_workers_override,
            self.prepare_shutdown_rx,
            None,
        )
        .await
    }

    /// Runs programmatic readiness diagnostics over all upstream feeds, configured token
    /// valuations, and declared auxiliary signals (returning a structured [`DoctorReport`]).
    pub fn run_doctor(self, cfg: BotConfig, listen_dur: Duration) -> Result<DoctorReport> {
        let plan = Self::resolve_plan(
            self.monte,
            &cfg,
            None,
            None,
            self.valuation_bindings,
            self.aux_bindings,
            self.feed_overrides,
            self.batch_packet_valuations,
            self.channel_override,
            self.max_feed_silence_override,
        )?;
        Self::run_doctor_validated(
            cfg,
            plan,
            listen_dur,
            self.feed_starters,
            self.signal_observer,
            self.batch_observer,
            self.disable_nats_market_data,
            self.busy_poll_override.unwrap_or(false),
            self.signal_workers_override,
        )
    }

    /// Runs programmatic readiness diagnostics using an in-memory Monte JSON string.
    pub fn run_doctor_with_json(
        self,
        cfg: BotConfig,
        monte_json: &str,
        listen_dur: Duration,
    ) -> Result<DoctorReport> {
        let plan = Self::resolve_plan(
            self.monte,
            &cfg,
            Some(monte_json),
            None,
            self.valuation_bindings,
            self.aux_bindings,
            self.feed_overrides,
            self.batch_packet_valuations,
            self.channel_override,
            self.max_feed_silence_override,
        )?;
        Self::run_doctor_validated(
            cfg,
            plan,
            listen_dur,
            self.feed_starters,
            self.signal_observer,
            self.batch_observer,
            self.disable_nats_market_data,
            self.busy_poll_override.unwrap_or(false),
            self.signal_workers_override,
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_validated(
        cfg: BotConfig,
        plan: ValidatedMontePlan,
        shadow_mode: ShadowMode,
        shutdown: watch::Receiver<bool>,
        strategy_factory: StrategyFactory<S>,
        customize_runtime: Option<RuntimeCustomizer<S>>,
        feed_starters: Vec<FeedStarterHook>,
        signal_observer: Option<SignalObserver>,
        batch_observer: Option<BatchFlushObserver>,
        disable_nats_market_data: bool,
        disable_control_nats: bool,
        pin_cpu_override: Option<usize>,
        busy_poll_override: Option<bool>,
        compute_workers_override: Option<usize>,
        signal_workers_override: Option<usize>,
        prepare_shutdown_rx: Option<watch::Receiver<bool>>,
        force_cancel_rx: Option<watch::Receiver<bool>>,
    ) -> Result<()> {
        let pin_cpu = pin_cpu_override.or(cfg.runtime.pin_cpu);
        let busy_poll = busy_poll_override.unwrap_or(cfg.runtime.busy_poll);
        let signal_workers = signal_workers_override.unwrap_or(cfg.runtime.signal_workers);
        let signal_pin_cpus = cfg.runtime.signal_pin_cpus.clone();

        info!(
            source = plan.source_kind,
            feeds = plan.feed_instruments.len(),
            valuations = plan.valuation_count(),
            rates = plan.rate_count(),
            aux = plan.aux_count(),
            channel = %plan.channel,
            nats_enabled = !disable_nats_market_data,
            signal_workers,
            "configured Monte SignalGraph"
        );

        #[cfg(not(feature = "nats-market-data"))]
        if !disable_nats_market_data && !plan.feed_instruments.is_empty() {
            bail!(
                "carlo-inprocess was compiled without the `nats-market-data` feature; enable it or call .with_disable_nats_market_data(true) for direct packet ingestion"
            );
        }

        let queue_cap = cfg.runtime.event_queue_capacity.max(256);
        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(queue_cap);
        let wake_armed = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "nats-market-data")]
        let expected_subjects = plan.expected_subjects().clone();
        let (nats_subjects, proc_cfg) = plan.into_processor_config(
            &cfg,
            signal_observer,
            batch_observer,
            Some(direct_rx),
            Arc::clone(&wake_armed),
        );

        let sharded_or_inline = ShardedSignalTopology::plan(
            proc_cfg,
            Arc::new(cfg.clone()),
            signal_workers,
            queue_cap,
        )?;
        let (sharded_direct, sharded_wake_slot) = match &sharded_or_inline {
            Ok(topo) => (Some(topo.direct_sender()), Some(topo.wake_tx_slot())),
            Err(_) => (None, None),
        };

        let stop_nats = Arc::new(AtomicBool::new(false));
        let _stop_nats_guard = StopAtomicGuard(Arc::clone(&stop_nats));
        let stop_nats_c = Arc::clone(&stop_nats);
        #[cfg(feature = "nats-market-data")]
        let nats_addr = cfg.monte.nats_addr.clone();
        let cfg_for_hook = cfg.clone();

        let mut builder = RuntimeBuilder::with_strategy_factory(cfg, shadow_mode, strategy_factory)
            .with_accept_nats_valuations(false)
            .with_disable_nats_listener(disable_control_nats)
            .with_pin_cpu(pin_cpu)
            .with_busy_poll(Some(busy_poll))
            .with_inline_processor(move |world| match sharded_or_inline {
                Ok(topo) => {
                    let proc = ShardedMonteSignalProcessor::start(topo, signal_pin_cpus, world)?;
                    Ok(Box::new(proc) as Box<dyn InlineEventProcessor>)
                }
                Err(inline_cfg) => {
                    let proc = MonteSignalProcessor::build(inline_cfg, world)?;
                    Ok(Box::new(proc) as Box<dyn InlineEventProcessor>)
                }
            })
            .with_on_started_ctx(move |ctx| {
                if let Some(slot) = sharded_wake_slot {
                    let _ = slot.set(ctx.event_tx.clone());
                }
                #[cfg(feature = "nats-market-data")]
                let mut nats_handle = if !disable_nats_market_data && !nats_subjects.is_empty() {
                    Some(spawn_monte_nats_reader(
                        nats_addr,
                        nats_subjects,
                        expected_subjects,
                        busy_poll,
                        ctx.event_tx.clone(),
                        Arc::clone(&stop_nats_c),
                    ))
                } else {
                    None
                };
                #[cfg(not(feature = "nats-market-data"))]
                let _ = (&nats_subjects, disable_nats_market_data, &stop_nats_c);
                if !feed_starters.is_empty() {
                    let direct_packets = sharded_direct.unwrap_or_else(|| {
                        DirectPacketSender::from_parts(direct_tx, ctx.event_tx.clone(), wake_armed)
                    });
                    let handles = FeedHandles {
                        direct_packets,
                        events: ctx.event_tx.clone(),
                        runtime: Some(ctx),
                    };
                    for starter in feed_starters {
                        if let Err(err) = starter(&cfg_for_hook, &handles) {
                            stop_nats_c.store(true, Ordering::Release);
                            #[cfg(feature = "nats-market-data")]
                            if let Some(h) = nats_handle.take() {
                                let _ = h.join();
                            }
                            return Err(err);
                        }
                    }
                }
                Ok(())
            });

        if let Some(cw) = compute_workers_override {
            builder = builder.with_compute_workers(cw);
        }
        if let Some(rx) = force_cancel_rx {
            builder = builder.with_shutdown_cancellation(rx);
        }
        if let Some(prep_rx) = prepare_shutdown_rx {
            builder = builder.with_prepare_shutdown(prep_rx);
        }
        if let Some(customizer) = customize_runtime {
            builder = customizer(builder)?;
        }

        builder.run(shutdown).await
    }

    #[allow(clippy::too_many_arguments)]
    fn run_doctor_validated(
        cfg: BotConfig,
        plan: ValidatedMontePlan,
        listen_dur: Duration,
        feed_starters: Vec<FeedStarterHook>,
        signal_observer: Option<SignalObserver>,
        batch_observer: Option<BatchFlushObserver>,
        disable_nats: bool,
        busy_poll: bool,
        signal_workers_override: Option<usize>,
    ) -> Result<DoctorReport> {
        #[cfg(not(feature = "nats-market-data"))]
        if !disable_nats && !plan.feed_instruments.is_empty() {
            bail!(
                "carlo-inprocess was compiled without the `nats-market-data` feature; enable it or call .with_disable_nats_market_data(true) for direct packet ingestion"
            );
        }

        let queue_cap = cfg.runtime.event_queue_capacity.max(256);
        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(queue_cap);
        let wake_armed = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "nats-market-data")]
        let expected_subjects = plan.expected_subjects().clone();
        let (nats_subjects, proc_cfg) = plan.into_processor_config(
            &cfg,
            signal_observer,
            batch_observer,
            Some(direct_rx),
            Arc::clone(&wake_armed),
        );

        let (ev_tx, mut ev_rx) = event_channel(cfg.runtime.event_queue_capacity);
        let stop = Arc::new(AtomicBool::new(false));
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            Instant::now(),
            unix_now_ns(),
        )?;

        let signal_workers = signal_workers_override.unwrap_or(cfg.runtime.signal_workers);
        enum DoctorProc {
            Inline(Box<MonteSignalProcessor>),
            Sharded(ShardedMonteSignalProcessor),
        }
        impl DoctorProc {
            fn as_inline_mut(&mut self) -> &mut dyn InlineEventProcessor {
                match self {
                    Self::Inline(p) => p.as_mut(),
                    Self::Sharded(p) => p,
                }
            }
            fn evaluate_readiness(
                &self,
                world: &WorldState,
                val_max_age: Duration,
                rate_max_age: Duration,
            ) -> DoctorReport {
                match self {
                    Self::Inline(p) => p.evaluate_readiness(world, val_max_age, rate_max_age),
                    Self::Sharded(p) => p.evaluate_readiness(world, val_max_age, rate_max_age),
                }
            }
        }

        let (mut proc, direct_sender) = match ShardedSignalTopology::plan(
            proc_cfg,
            Arc::new(cfg.clone()),
            signal_workers,
            queue_cap,
        )? {
            Ok(topo) => {
                let sender = topo.direct_sender();
                let _ = topo.wake_tx_slot().set(ev_tx.clone());
                let sharded = ShardedMonteSignalProcessor::start(
                    topo,
                    cfg.runtime.signal_pin_cpus.clone(),
                    &mut world,
                )?;
                (DoctorProc::Sharded(sharded), sender)
            }
            Err(inline_cfg) => {
                let inline = MonteSignalProcessor::build(inline_cfg, &mut world)?;
                let sender =
                    DirectPacketSender::from_parts(direct_tx, ev_tx.clone(), wake_armed);
                (DoctorProc::Inline(Box::new(inline)), sender)
            }
        };
        let max_coalesce = cfg.runtime.max_signal_coalesce.max(1);

        #[cfg(feature = "nats-market-data")]
        let mut nats_guard = NatsReaderGuard {
            stop: Arc::clone(&stop),
            handle: if !disable_nats && !nats_subjects.is_empty() {
                Some(spawn_monte_nats_reader(
                    cfg.monte.nats_addr.clone(),
                    nats_subjects,
                    expected_subjects,
                    busy_poll,
                    ev_tx.clone(),
                    Arc::clone(&stop),
                ))
            } else {
                None
            },
        };
        #[cfg(not(feature = "nats-market-data"))]
        let _ = (&nats_subjects, disable_nats, busy_poll, &stop);
        if !feed_starters.is_empty() {
            let handles = FeedHandles {
                direct_packets: direct_sender,
                events: ev_tx.clone(),
                runtime: None,
            };
            for starter in feed_starters {
                starter(&cfg, &handles)?;
            }
        }

        let deadline = Instant::now() + listen_dur;
        while Instant::now() < deadline {
            world.now = Instant::now();
            world.now_unix_ns = unix_now_ns();
            world.signals.set_clock_unix_ns(world.now_unix_ns);
            if proc.as_inline_mut().poll_direct(&mut world, max_coalesce).consumed > 0 {
                continue;
            }
            if let Ok(ev) = ev_rx.try_recv() {
                let _ = proc.as_inline_mut().preprocess(&mut world, ev);
                continue;
            }
            let _ = proc.as_inline_mut().on_tick(&mut world);
            proc.as_inline_mut().arm_wake(true);
            if proc.as_inline_mut().poll_direct(&mut world, max_coalesce).consumed > 0 {
                proc.as_inline_mut().arm_wake(false);
                continue;
            }
            let rem = deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_millis(50));
            if let Ok(ev) = ev_rx.recv_timeout(rem) {
                proc.as_inline_mut().arm_wake(false);
                world.now = Instant::now();
                world.now_unix_ns = unix_now_ns();
                world.signals.set_clock_unix_ns(world.now_unix_ns);
                let _ = proc.as_inline_mut().preprocess(&mut world, ev);
            } else {
                proc.as_inline_mut().arm_wake(false);
            }
        }
        #[cfg(feature = "nats-market-data")]
        nats_guard.stop_and_join();

        world.now = Instant::now();
        world.now_unix_ns = unix_now_ns();
        world.signals.set_clock_unix_ns(world.now_unix_ns);
        let _ = proc.as_inline_mut().on_tick(&mut world);
        let val_max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
        let rate_max_age = Duration::from_millis(cfg.taker.stale_market_rate_ms);
        Ok(proc.evaluate_readiness(&world, val_max_age, rate_max_age))
    }

    /// Thin CLI adapter parsing standard `carlo-inprocess` arguments and running `--doctor` or
    /// live/shadow mode via [`Self::run_doctor`] / [`Self::run`].
    pub fn run_cli<I, T>(mut self, args: I) -> Result<()>
    where
        I: IntoIterator<Item = T>,
        T: Into<OsString> + Clone,
    {
        let cli = Cli::parse_from(args);
        // SAFETY: Called at single-threaded process startup before spawning threads.
        unsafe {
            load_dotenv_file(Path::new(".env"));
        }
        let _ = tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| "info".into()),
            )
            .try_init();

        let effective_shadow = if cli.doctor {
            Some(ShadowMode::Local)
        } else {
            cli.shadow_mode
        };
        let (cfg, ignored) = load_config_for_run_with_diagnostics(&cli.config, effective_shadow)?;
        warn_ignored_config_keys(&cli.config, &ignored);
        let shadow_mode = cli.shadow_mode.unwrap_or(cfg.shadow.mode);

        if let Some(ch) = cli.channel {
            self.channel_override = Some(ch);
        }
        if let Some(secs) = cli.max_feed_silence_secs {
            self.max_feed_silence_override = Some(secs);
        }
        if let Some(cpu) = cli.pin_cpu {
            self.pin_cpu_override = Some(cpu);
        }
        if cli.busy_poll {
            self.busy_poll_override = Some(true);
        }

        let plan = Self::resolve_plan(
            self.monte,
            &cfg,
            None,
            cli.monte_strategy.as_deref(),
            self.valuation_bindings,
            self.aux_bindings,
            self.feed_overrides,
            self.batch_packet_valuations,
            self.channel_override,
            self.max_feed_silence_override,
        )?;

        if cli.doctor {
            let report = Self::run_doctor_validated(
                cfg.clone(),
                plan,
                Duration::from_secs(cli.listen_secs.max(1)),
                self.feed_starters,
                self.signal_observer,
                self.batch_observer,
                self.disable_nats_market_data,
                self.busy_poll_override.unwrap_or(cfg.runtime.busy_poll),
                self.signal_workers_override,
            )?;
            print_doctor_report(&cfg, &report);
            if !report.is_healthy() {
                bail!(
                    "in-process doctor reported {} unhealthy feed(s) and {} unhealthy required signal(s)",
                    report.unhealthy_feed_count(),
                    report.unhealthy_required_signal_count()
                );
            }
            return Ok(());
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        rt.block_on(async move {
            let (shutdown_rx, prepare_rx, force_rx) = spawn_process_shutdown_signals();
            Self::run_validated(
                cfg,
                plan,
                shadow_mode,
                shutdown_rx,
                self.strategy_factory,
                self.customize_runtime,
                self.feed_starters,
                self.signal_observer,
                self.batch_observer,
                self.disable_nats_market_data,
                self.disable_control_nats,
                self.pin_cpu_override,
                self.busy_poll_override,
                self.compute_workers_override,
                self.signal_workers_override,
                Some(prepare_rx),
                Some(force_rx),
            )
            .await
        })
    }
}

struct StopAtomicGuard(Arc<AtomicBool>);

impl Drop for StopAtomicGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[cfg(feature = "nats-market-data")]
struct NatsReaderGuard {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

#[cfg(feature = "nats-market-data")]
impl NatsReaderGuard {
    fn stop_and_join(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[cfg(feature = "nats-market-data")]
impl Drop for NatsReaderGuard {
    fn drop(&mut self) {
        self.stop_and_join();
    }
}

fn print_doctor_report(cfg: &BotConfig, report: &DoctorReport) {
    println!("In-process Monte doctor summary:");
    for feed in &report.feeds {
        println!("  feed {:<28} valid={}", feed.instrument.as_str(), feed.valid);
    }
    for tok in &cfg.monte.tokens {
        if let Some(fixed) = tok.fixed_price_usd {
            println!("  valuation {:<12} FIXED ${fixed:.6}", tok.symbol);
        }
    }
    for sig in &report.signals {
        let role = match sig.role {
            WatchedRole::Valuation => "valuation",
            WatchedRole::MarketRate => "rate",
            WatchedRole::Aux => "aux",
        };
        let req = if sig.required { "required" } else { "optional" };
        match sig.status {
            SignalReadiness::Ready { value, age_ms } => {
                println!(
                    "  {role:<9} {:<16} (id='{}', {req}) = {value:.6} [OK, age={age_ms}ms]",
                    sig.store_key,
                    sig.signal_id.as_str()
                );
            }
            SignalReadiness::NeverUpdated => {
                let deps: Vec<&str> = sig.unhealthy_feeds.iter().map(|i| i.as_str()).collect();
                let tag = if sig.required { "FAIL" } else { "WARN" };
                println!(
                    "  {role:<9} {:<16} (id='{}', {req}) = NEVER_UPDATED [{tag}, unhealthy_feeds={deps:?}]",
                    sig.store_key,
                    sig.signal_id.as_str()
                );
                if !sig.required {
                    warn!(key = %sig.store_key, id = %sig.signal_id, "optional signal never updated");
                }
            }
            SignalReadiness::Invalid => {
                let deps: Vec<&str> = sig.unhealthy_feeds.iter().map(|i| i.as_str()).collect();
                let tag = if sig.required { "FAIL" } else { "WARN" };
                println!(
                    "  {role:<9} {:<16} (id='{}', {req}) = INVALID [{tag}, unhealthy_feeds={deps:?}]",
                    sig.store_key,
                    sig.signal_id.as_str()
                );
                if !sig.required {
                    warn!(key = %sig.store_key, id = %sig.signal_id, "optional signal invalid");
                }
            }
            SignalReadiness::Stale { age_ms, max_age_ms } => {
                let tag = if sig.required { "FAIL" } else { "WARN" };
                println!(
                    "  {role:<9} {:<16} (id='{}', {req}) = STALE [{tag}, age={age_ms}ms > {max_age_ms}ms]",
                    sig.store_key,
                    sig.signal_id.as_str()
                );
            }
        }
    }
}

/// Runs the stock `carlo-inprocess` binary with Monte's built-in signals and [`StandardStrategy`].
pub fn run_cli() -> Result<()> {
    InProcessApp::standard(SignalRegistry::with_builtins()).run_cli(std::env::args_os())
}

#[derive(Parser)]
#[command(
    name = "carlo-inprocess",
    about = "Run Monte's MarketDataEngine + SignalGraph inline on Carlo Core's OS thread"
)]
struct Cli {
    #[arg(short, long)]
    config: PathBuf,
    #[arg(short, long)]
    monte_strategy: Option<PathBuf>,
    #[arg(long)]
    channel: Option<String>,
    #[arg(long)]
    shadow_mode: Option<ShadowMode>,
    #[arg(long)]
    doctor: bool,
    #[arg(long, default_value_t = 5)]
    listen_secs: u64,
    #[arg(long)]
    max_feed_silence_secs: Option<f64>,
    #[arg(long)]
    pin_cpu: Option<usize>,
    #[arg(long)]
    busy_poll: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::monte_processor::{MonteProcessorConfig, WatchedOutputSpec};
    use crate::plan::load_monte_config;
    use carlo_bot::protocol::Event;
    use carlo_bot::{AuxSlot, DefaultRiskPolicy, RiskPolicy};
    use carlo_core::chain_feed::{ChainBlockHead, ChainEvent};
    use carlo_core::config::BotConfig;
    use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
    use carlo_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word, encode_price_usd, parse_address};
    use monte_config::OnchainBlocks;
    use monte_core::{BookLevel, InstrumentId};
    use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
    use std::sync::Mutex;

    fn quickstart_cfg() -> BotConfig {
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
        cfg
    }

    fn make_two_token_snap(block_number: u64) -> DecodedPoolSnapshot {
        let mut snap = DecodedPoolSnapshot::empty_placeholder(block_number);
        snap.paused = false;
        snap.enabled = true;
        snap.risk_ready = true;
        snap.wrapper_ready = true;
        snap.shadow_mode = false;
        snap.token_count = 2;
        snap.category_count = 2;
        snap.price_sequence = 1;
        snap.posted_block = block_number as u32;
        snap.sides_mask = 0b1111;
        snap.max_age = 20;
        snap.registry_generation = 1;
        snap.risk_sequence = 1;
        snap.wrapper_sequence = 1;
        snap.token_enabled_mask = 0b11;
        snap.token_risk_ready_mask = 0b11;
        snap.token_wrapper_ready_mask = 0b11;
        snap.base_fee_per_gas = 50_000_000_000;
        snap.tokens = vec![
            DecodedTokenRecord {
                index: 0,
                address: parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap(),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                bid_spread_units: 100,
                ask_spread_units: 100,
                volume_rate_units: 0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff_wad: 0,
                enabled: true,
                risk_ready: true,
                wrapper_ready: true,
                packed_price: encode_price_usd(1.0).unwrap(),
                price_usd: Some(1.0),
                physical_balance: 1_000_000,
                accounted_units: 1_000_000,
                stored_multiplier: 1_000_000_000_000_000_000,
            },
            DecodedTokenRecord {
                index: 1,
                address: parse_address("0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A").unwrap(),
                decimals: 18,
                category: 1,
                is_rebasing: false,
                bid_spread_units: 100,
                ask_spread_units: 100,
                volume_rate_units: 0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff_wad: 0,
                enabled: true,
                risk_ready: true,
                wrapper_ready: true,
                packed_price: encode_price_usd(0.05).unwrap(),
                price_usd: Some(0.05),
                physical_balance: 1_000_000_000_000_000_000,
                accounted_units: 1_000_000_000_000_000_000,
                stored_multiplier: 1_000_000_000_000_000_000,
            },
        ];
        snap.categories = vec![
            DecodedCategoryRecord {
                category: 0,
                external_offset_micro: 0,
                category_spread_units: 0,
                anchor_token_index: 0,
                wrapper_target_micro_usd: 0,
            },
            DecodedCategoryRecord {
                category: 1,
                external_offset_micro: 0,
                category_spread_units: 0,
                anchor_token_index: 1,
                wrapper_target_micro_usd: 0,
            },
        ];
        snap.covariance_ticks = vec![vec![0, 0], vec![0, 0]];
        for slot in [
            SLOT_TOKEN_CAP,
            SLOT_TOKEN_CAP + 1,
            SLOT_CATEGORY_CAP,
            SLOT_CATEGORY_CAP + 1,
        ] {
            snap.page_words[usize::from(slot)] = Word([0xff; 32]);
        }
        snap
    }

    #[test]
    fn loads_runtime_and_valuation_json_formats() {
        let rt_json = r#"{
            "strategy_id": "test_strat",
            "venue": { "type": "Kuru2", "instrument": "KURU2.MONUSDC" },
            "onchain_blocks": "proposed",
            "max_feed_silence_seconds": { "COINBASE.MONUSD": 45.0 },
            "strategy": {
                "feeds": [{"instrument": "COINBASE.MONUSD"}],
                "signals": [{"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}]
            }
        }"#;
        let loaded = load_monte_config(rt_json).unwrap();
        assert_eq!(loaded.source_kind, "RuntimeConfig");
        assert_eq!(loaded.onchain_blocks, Some(OnchainBlocks::Proposed));
        assert_eq!(
            loaded
                .max_feed_silence_seconds
                .get(&InstrumentId::from("COINBASE.MONUSD")),
            Some(&45.0)
        );

        let val_json = r#"{
            "valuation_id": "expr_generated_root_42",
            "signals": [{"id": "expr_generated_root_42", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}]
        }"#;
        let loaded_v = load_monte_config(val_json).unwrap();
        assert_eq!(loaded_v.source_kind, "ValuationSignal");
        assert_eq!(
            loaded_v.valuation_root_id.as_ref().map(|s| s.as_str()),
            Some("expr_generated_root_42")
        );
        assert_eq!(loaded_v.strategy.feeds.len(), 1);

        let example_path = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/monte_signals.example.json"
        ));
        let example_raw = std::fs::read_to_string(example_path).unwrap();
        // Must pass Monte's own semantic `SignalRunnerConfig` validator (including qualified
        // `SignalName:identifier` IDs) so `monte_signal_runner --validate-only` succeeds verbatim.
        let validated_sr = monte_config::SignalRunnerConfig::from_json(&example_raw)
            .expect("config/monte_signals.example.json must pass Monte SignalRunnerConfig::from_json");
        assert_eq!(validated_sr.stale_feed_age_seconds, Some(10.0));
        let example = load_monte_config(&example_raw).unwrap();
        assert_eq!(example.source_kind, "SignalRunnerConfig");
        assert_eq!(example.strategy.feeds.len(), 3);
        assert_eq!(
            example.named_outputs.get("mon_fair_usd").map(SignalId::as_str),
            Some("LinearCombination:mon_fair_usd")
        );
        // Must also validate cleanly with quickstart.toml in inline `carlo-inprocess` mode,
        // including both taker pairs (enabled explicitly here).
        let mut qs_cfg = quickstart_cfg();
        qs_cfg.taker.enabled = true;
        let qs_plan = MontePlan::from_json(&qs_cfg, &example_raw, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .expect("quickstart.toml + config/monte_signals.example.json must validate cleanly");
        assert_eq!(qs_plan.valuation_count(), 1);
        assert_eq!(qs_plan.rate_count(), 2);
    }

    #[test]
    fn monte_plan_root_auto_binding_aliases_and_required_aux_doctor() {
        let mut cfg = quickstart_cfg();
        // Bind WMON token to `@root` so changing generated `valuation_id` never requires config edits!
        cfg.monte.tokens[1].monte_valuation_key = Some(ROOT_VALUATION_SENTINEL.to_owned());

        let val_json = r#"{
            "valuation_id": "generated_expr_9a8b",
            "signals": [
                {"id": "raw_micro_77", "type": "Microprice", "instrument": "COINBASE.MONUSD"},
                {"id": "raw_mid_88", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "generated_expr_9a8b", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "never_valid_opt", "type": "Midpoint", "instrument": "BINANCE.MONUSD"}
            ]
        }"#;

        // 1. Validate `@root` + stable aliases ("micro", "mid") + optional unseeded aux -> doctor fails
        //    if a REQUIRED aux signal never becomes valid!
        let plan_req_fail = MontePlan::from_json(&cfg, val_json, SignalRegistry::with_builtins())
            .unwrap()
            .require_aux("bad_req", "never_valid_opt", None)
            .validate()
            .unwrap();
        assert_eq!(
            plan_req_fail.valuation_root_id().map(|s| s.as_str()),
            Some("generated_expr_9a8b")
        );
        let report_fail = InProcessApp::standard_from_plan(plan_req_fail)
            .with_disable_nats_market_data(true)
            .with_feed_starter(|_, h| {
                let snap = BookSnapshot::new(
                    unix_now_ns(),
                    InstrumentId::from("COINBASE.MONUSD"),
                    vec![BookLevel::new(0.99, 100.0)],
                    vec![BookLevel::new(1.01, 100.0)],
                );
                let _ = h.direct_packets.try_send(DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                    received_ns: None,
                    stale_override: Some(false),
                });
                Ok(())
            })
            .run_doctor(cfg.clone(), Duration::from_millis(80))
            .unwrap();
        assert!(
            !report_fail.is_healthy(),
            "doctor MUST fail when a required auxiliary signal stays invalid"
        );
        let bad = report_fail
            .signals
            .iter()
            .find(|s| s.store_key == "bad_req")
            .unwrap();
        assert!(bad.required);
        assert!(!bad.status.is_ready());
        assert_eq!(bad.unhealthy_feeds, vec![InstrumentId::from("BINANCE.MONUSD")]);

        // 2. Same graph with only COINBASE.MONUSD + required stable aliases ("micro", "mid") +
        //    optional invalid aux (feed healthy, signal optional): doctor succeeds!
        let single_feed_json = r#"{
            "valuation_id": "generated_expr_v2_ff00",
            "signals": [
                {"id": "raw_micro_77", "type": "Microprice", "instrument": "COINBASE.MONUSD"},
                {"id": "raw_mid_88", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "generated_expr_v2_ff00", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "zero_const", "type": "Constant", "value": -1.5}
            ]
        }"#;
        let plan_ok =
            MontePlan::from_json(&cfg, single_feed_json, SignalRegistry::with_builtins())
                .unwrap()
                .require_aux("micro", "raw_micro_77", None)
                .require_aux("mid", "raw_mid_88", None)
                .bind_aux("offset", "zero_const")
                .validate()
                .unwrap();
        let report_ok = InProcessApp::standard_from_plan(plan_ok)
            .with_disable_nats_market_data(true)
            .with_feed_starter(|_, h| {
                let snap = BookSnapshot::new(
                    unix_now_ns(),
                    InstrumentId::from("COINBASE.MONUSD"),
                    vec![BookLevel::new(0.99, 100.0)],
                    vec![BookLevel::new(1.01, 100.0)],
                );
                let _ = h.direct_packets.try_send(DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                    received_ns: None,
                    stale_override: Some(false),
                });
                Ok(())
            })
            .run_doctor(cfg.clone(), Duration::from_millis(80))
            .unwrap();
        assert!(report_ok.is_healthy(), "report={report_ok:?}");
        assert!(report_ok
            .signals
            .iter()
            .any(|s| s.store_key == "@root" && s.status.is_ready()));
        assert!(report_ok
            .signals
            .iter()
            .any(|s| s.store_key == "micro" && s.status.is_ready()));

        // 3. Multiple tokens using `@root` must be rejected explicitly!
        let mut multi_cfg = cfg.clone();
        multi_cfg.monte.tokens[0].fixed_price_usd = None;
        multi_cfg.monte.tokens[0].monte_valuation_key = Some(ROOT_VALUATION_SENTINEL.to_owned());
        assert!(
            MontePlan::from_json(&multi_cfg, single_feed_json, SignalRegistry::with_builtins())
                .unwrap()
                .validate()
                .is_err()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_programmatic_inprocess_apps_coexist_and_stop_independently() {
        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some(ROOT_VALUATION_SENTINEL.to_owned());
        let val_json = r#"{
            "valuation_id": "root_mid",
            "signals": [
                {"id": "root_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ]
        }"#;

        let seen_a = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let seen_b = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let tx_a_holder: Arc<Mutex<Option<DirectPacketSender>>> = Arc::new(Mutex::new(None));
        let tx_b_holder: Arc<Mutex<Option<DirectPacketSender>>> = Arc::new(Mutex::new(None));

        let plan_a = MontePlan::from_json(&cfg, val_json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let plan_b = MontePlan::from_json(&cfg, val_json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();

        let (sd_a_tx, sd_a_rx) = watch::channel(false);
        let (sd_b_tx, sd_b_rx) = watch::channel(false);

        let tx_a_c = Arc::clone(&tx_a_holder);
        let seen_a_c = Arc::clone(&seen_a);
        let app_a = InProcessApp::standard_from_plan(plan_a)
            .with_disable_nats_market_data(true)
            .with_disable_control_nats(true)
            .with_feed_starter(move |_, h| {
                *tx_a_c.lock().unwrap() = Some(h.direct_packets.clone());
                Ok(())
            })
            .with_batch_observer(Arc::new(move |w, _, _| {
                if w.signals
                    .get_valuation_scoped(None, ROOT_VALUATION_SENTINEL, w.now, Duration::from_secs(5))
                    .is_some()
                {
                    seen_a_c.fetch_add(1, Ordering::AcqRel);
                }
            }));

        let tx_b_c = Arc::clone(&tx_b_holder);
        let seen_b_c = Arc::clone(&seen_b);
        let app_b = InProcessApp::standard_from_plan(plan_b)
            .with_disable_nats_market_data(true)
            .with_disable_control_nats(true)
            .with_feed_starter(move |_, h| {
                *tx_b_c.lock().unwrap() = Some(h.direct_packets.clone());
                Ok(())
            })
            .with_batch_observer(Arc::new(move |w, _, _| {
                if w.signals
                    .get_valuation_scoped(None, ROOT_VALUATION_SENTINEL, w.now, Duration::from_secs(5))
                    .is_some()
                {
                    seen_b_c.fetch_add(1, Ordering::AcqRel);
                }
            }));

        let cfg_a = cfg.clone();
        let cfg_b = cfg.clone();
        let handle_a = tokio::spawn(async move { app_a.run(cfg_a, ShadowMode::Local, sd_a_rx).await });
        let handle_b = tokio::spawn(async move { app_b.run(cfg_b, ShadowMode::Local, sd_b_rx).await });

        // Wait until both apps have started their direct feeds.
        for _ in 0..100 {
            if tx_a_holder.lock().unwrap().is_some() && tx_b_holder.lock().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let tx_a = tx_a_holder.lock().unwrap().clone().expect("app A started");
        let tx_b = tx_b_holder.lock().unwrap().clone().expect("app B started");

        let push = |tx: &DirectPacketSender, px: f64| {
            let snap = BookSnapshot::new(
                unix_now_ns(),
                InstrumentId::from("COINBASE.MONUSD"),
                vec![BookLevel::new(px - 0.001, 100.0)],
                vec![BookLevel::new(px + 0.001, 100.0)],
            );
            assert!(tx.try_send(DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                received_ns: None,
                stale_override: Some(false),
            }));
        };
        push(&tx_a, 1.00);
        push(&tx_b, 2.00);
        for _ in 0..50 {
            if seen_a.load(Ordering::Acquire) > 0 && seen_b.load(Ordering::Acquire) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(seen_a.load(Ordering::Acquire) > 0);
        assert!(seen_b.load(Ordering::Acquire) > 0);

        // Stop app A cleanly while app B continues processing new packets!
        let _ = sd_a_tx.send(true);
        handle_a.await.unwrap().unwrap();

        let before_b = seen_b.load(Ordering::Acquire);
        push(&tx_b, 2.50);
        for _ in 0..50 {
            if seen_b.load(Ordering::Acquire) > before_b {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            seen_b.load(Ordering::Acquire) > before_b,
            "app B must continue receiving packets after app A stops"
        );

        let _ = sd_b_tx.send(true);
        handle_b.await.unwrap().unwrap();
    }

    #[test]
    fn packet_level_replay_runner_drives_custom_policy_deterministically() {
        #[derive(Default)]
        struct SkewGuard {
            defaults: DefaultRiskPolicy,
            slots: Option<(AuxSlot, AuxSlot)>,
        }
        impl RiskPolicy for SkewGuard {
            fn name(&self) -> &'static str {
                "skew-guard"
            }
            fn compute_compromised_categories(&mut self, w: &WorldState) -> Vec<bool> {
                let mut blocked = self.defaults.compute_compromised_categories(w);
                let (micro, mid) = match self.slots {
                    Some(s) => s,
                    None => {
                        let Some(m) = w.signals.aux_slot("micro") else {
                            return blocked;
                        };
                        let Some(p) = w.signals.aux_slot("mid") else {
                            return blocked;
                        };
                        self.slots = Some((m, p));
                        (m, p)
                    }
                };
                let ttl = Duration::from_millis(w.cfg.risk.stale_valuation_ms);
                let tilt_bps = w
                    .signals
                    .get_aux_slot(micro, w.now, ttl)
                    .zip(w.signals.get_aux_slot(mid, w.now, ttl))
                    .filter(|(_, p)| *p > 0.0)
                    .map(|(m, p)| 10_000.0 * (m / p - 1.0));
                if tilt_bps.is_none_or(|v| !v.is_finite() || v.abs() > 30.0)
                    && let Some(cat1) = blocked.get_mut(1)
                {
                    *cat1 = true;
                }
                blocked
            }
        }

        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some(ROOT_VALUATION_SENTINEL.to_owned());
        cfg.cadence.regular.price_move_bps = Some(1.0);
        let val_json = r#"{
            "valuation_id": "expr_root_v1",
            "signals": [
                {"id": "s_micro", "type": "Microprice", "instrument": "COINBASE.MONUSD"},
                {"id": "s_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "expr_root_v1", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ]
        }"#;

        let run_once = || -> Vec<u64> {
            let plan = MontePlan::from_json(&cfg, val_json, SignalRegistry::with_builtins())
                .unwrap()
                .require_aux("micro", "s_micro", None)
                .require_aux("mid", "s_mid", None)
                .validate()
                .unwrap();
            let t0 = Instant::now();
            let base_ns = 1_750_000_000_000_000_000u64;
            let strat = StandardStrategy::defaults(&cfg).with_risk_policy(SkewGuard::default());
            let mut runner = InProcessReplayRunner::new(
                cfg.clone(),
                plan,
                ShadowMode::Local,
                None,
                ChainFeedCapabilities::rpc_polling(),
                strat,
                t0,
                base_ns,
                None,
                None,
            )
            .unwrap();
            let head = ChainBlockHead {
                block_number: 100,
                block_hash: [0x10; 32],
                parent_hash: Some([0x09; 32]),
                proposal_id: Some([0x10; 32]),
                base_fee_wei: 50_000_000_000,
                timestamp: Some(1_750_000_000),
                round: Some(100),
                proposer: None,
                proposal_epoch_ns: Some(base_ns),
                received_at: Some(t0),
            };
            runner
                .core
                .seed_initial_state(head, Arc::new(make_two_token_snap(100)))
                .unwrap();

            let mk_pkt = |i: u64, bid_sz: f64, ask_sz: f64| {
                let ts = base_ns + i * 50_000_000;
                let snap = BookSnapshot::new(
                    ts,
                    InstrumentId::from("COINBASE.MONUSD"),
                    vec![BookLevel::new(0.99, bid_sz)],
                    vec![BookLevel::new(1.01, ask_sz)],
                );
                ReplayStepInput::MarketPacket {
                    at: t0 + Duration::from_millis(i * 50),
                    unix_ns: ts,
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                    stale_override: Some(false),
                }
            };
            let inputs = vec![
                mk_pkt(1, 100.0, 100.0), // balanced -> open (15)
                ReplayStepInput::core_event(
                    t0 + Duration::from_millis(60),
                    base_ns + 60_000_000,
                    Event::Chain {
                        event: ChainEvent::Block {
                            head: ChainBlockHead {
                                block_number: 101,
                                block_hash: [0x11; 32],
                                parent_hash: Some([0x10; 32]),
                                proposal_id: Some([0x11; 32]),
                                base_fee_wei: 50_000_000_000,
                                timestamp: Some(1_750_000_001),
                                round: Some(101),
                                proposer: None,
                                proposal_epoch_ns: Some(base_ns + 60_000_000),
                                received_at: Some(t0 + Duration::from_millis(60)),
                            },
                            logs: vec![],
                            snapshot: Some(Box::new(make_two_token_snap(101))),
                        },
                        from_fallback: false,
                    },
                ),
                mk_pkt(2, 900.0, 100.0), // skewed -> hold cat 1 (3)
                mk_pkt(3, 100.0, 100.0), // balanced again -> reopen (15)
            ];
            let mut masks = Vec::new();
            let summary = runner.run_streaming(inputs, |_, w, _| {
                if let Some(m) = w.virtual_shadow.sides_mask
                    && masks.last().copied() != Some(m)
                {
                    masks.push(m);
                }
            });
            assert_eq!(summary.market_packets_processed, 3);
            assert!(runner.evaluate_readiness().is_healthy());
            masks
        };

        let first = run_once();
        let second = run_once();
        assert_eq!(first, vec![15, 3, 15], "expected open -> hold -> open masks");
        assert_eq!(first, second, "replay must be bit-for-bit deterministic");
    }

    #[test]
    fn inline_monte_processor_updates_valuations_aux_and_keeps_quiet_signals_fresh() {
        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "const_val", "type": "Constant", "value": 1.0},
                {"id": "neg_aux", "type": "Constant", "value": -2.5}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            unix_now_ns(),
        )
        .unwrap();

        let (ev_tx, _ev_rx) = event_channel(64);
        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(64);
        let wake_armed = Arc::new(AtomicBool::new(false));
        let direct_sender =
            DirectPacketSender::from_parts(direct_tx, ev_tx, Arc::clone(&wake_armed));

        let batch_hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let bh_c = Arc::clone(&batch_hits);
        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![
                WatchedOutputSpec {
                    signal_id: SignalId::from("mon_mid"),
                    store_key: "mon_mid".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Valuation,
                    feed_deps: vec![inst.clone()],
                    required: true,
                    max_age: None,
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("const_val"),
                    store_key: "const_val".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Valuation,
                    feed_deps: vec![],
                    required: true,
                    max_age: None,
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("neg_aux"),
                    store_key: "neg_aux".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Aux,
                    feed_deps: vec![],
                    required: false,
                    max_age: None,
                },
            ],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_millis(50),
            batch_packet_valuations: None,
            signal_observer: None,
            batch_observer: Some(Arc::new(move |_world, _gen, _ts| {
                bh_c.fetch_add(1, Ordering::Relaxed);
            })),
            direct_rx: Some(direct_rx),
            wake_armed,
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
        let now_ns = unix_now_ns();
        let _ = proc.sync_all(&mut world, now_ns);

        let mut t = t0;
        for step in 1..=6u64 {
            t += Duration::from_millis(20);
            world.now = t;
            world.now_unix_ns = now_ns + step * 20_000_000;
            let px = 0.050 + (step as f64) * 0.001;
            let snap = BookSnapshot::new(
                world.now_unix_ns,
                inst.clone(),
                vec![BookLevel::new(px - 0.0005, 1000.0)],
                vec![BookLevel::new(px + 0.0005, 1000.0)],
            );
            let pkt = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]);
            assert!(direct_sender.try_send(DirectMarketPacket {
                packet: pkt,
                received_ns: Some(world.now_unix_ns),
                stale_override: Some(false),
            }));
            let res = proc.poll_direct(&mut world, 16);
            assert!(res.dirty > 0);
        }

        let short_age = Duration::from_millis(60);
        let mid = world.signals.get_valuation_scoped(None, "mon_mid", t, short_age);
        let cval = world.signals.get_valuation_scoped(None, "const_val", t, short_age);
        let aux = world.signals.get_aux("neg_aux", t, short_age);
        assert!(mid.is_some_and(|v| (v - 0.056).abs() < 1e-6));
        assert_eq!(cval, Some(1.0));
        assert_eq!(aux, Some(-2.5));
        assert!(batch_hits.load(Ordering::Relaxed) >= 6);
    }

    #[test]
    fn direct_ring_micro_batch_coalesces_and_observers_mutate_world_extensions() {
        #[derive(Default)]
        struct ObservedStats {
            signal_updates: usize,
            batch_flushes: usize,
            last_mid: f64,
        }

        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let now_ns = unix_now_ns();
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        world.extensions.insert(ObservedStats::default());

        let (ev_tx, mut ev_rx) = event_channel(64);
        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(64);
        let wake_armed = Arc::new(AtomicBool::new(false));
        let direct_sender =
            DirectPacketSender::from_parts(direct_tx, ev_tx, Arc::clone(&wake_armed));

        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![WatchedOutputSpec {
                signal_id: SignalId::from("mon_mid"),
                store_key: "mon_mid".to_owned(),
                alias_keys: vec![],
                role: WatchedRole::Valuation,
                feed_deps: vec![inst.clone()],
                required: true,
                max_age: None,
            }],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(10),
            batch_packet_valuations: None,
            signal_observer: Some(Arc::new(|world, id, _idx, snap, _ts| {
                if id.as_str() == "mon_mid"
                    && let Some(px) = snap.value.as_f64()
                    && let Some(stats) = world.extensions.get_mut::<ObservedStats>()
                {
                    stats.signal_updates += 1;
                    stats.last_mid = px;
                }
            })),
            batch_observer: Some(Arc::new(|world, _gen, _ts| {
                if let Some(stats) = world.extensions.get_mut::<ObservedStats>() {
                    stats.batch_flushes += 1;
                }
            })),
            direct_rx: Some(direct_rx),
            wake_armed,
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
        world.extensions.get_mut::<ObservedStats>().unwrap().batch_flushes = 0;

        proc.arm_wake(true);
        for step in 1..=10u64 {
            let ts = now_ns + step * 1_000_000;
            let px = 1.00 + (step as f64) * 0.01;
            let snap = BookSnapshot::new(
                ts,
                inst.clone(),
                vec![BookLevel::new(px - 0.001, 100.0)],
                vec![BookLevel::new(px + 0.001, 100.0)],
            );
            assert!(direct_sender.try_send(DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                received_ns: Some(ts),
                stale_override: Some(false),
            }));
        }
        assert!(matches!(ev_rx.try_recv(), Ok(Event::Wake)));
        assert!(ev_rx.try_recv().is_err());

        world.now = t0 + Duration::from_millis(15);
        world.now_unix_ns = now_ns + 15_000_000;
        let res = proc.poll_direct(&mut world, 16);
        assert_eq!(res.consumed, 10);
        assert!(res.dirty > 0);
        let mid = world
            .signals
            .get_valuation_scoped(None, "mon_mid", world.now, Duration::from_secs(5))
            .unwrap();
        assert!((mid - 1.10).abs() < 1e-6);
        let stats = world.extensions.get::<ObservedStats>().unwrap();
        assert_eq!(stats.batch_flushes, 1);
        assert_eq!(stats.signal_updates, 1);
        assert!((stats.last_mid - 1.10).abs() < 1e-6);
    }

    #[test]
    fn direct_ring_unchanged_batches_report_consumed_so_core_never_parks() {
        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let now_ns = unix_now_ns();
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            now_ns,
        )
        .unwrap();

        let (ev_tx, _ev_rx) = event_channel(64);
        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(256);
        let wake_armed = Arc::new(AtomicBool::new(false));
        let sender = DirectPacketSender::from_parts(direct_tx, ev_tx, Arc::clone(&wake_armed));

        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![WatchedOutputSpec {
                signal_id: SignalId::from("mon_mid"),
                store_key: "mon_mid".to_owned(),
                alias_keys: vec![],
                role: WatchedRole::Valuation,
                feed_deps: vec![inst.clone()],
                required: true,
                max_age: None,
            }],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(10),
            batch_packet_valuations: None,
            signal_observer: None,
            batch_observer: None,
            direct_rx: Some(direct_rx),
            wake_armed,
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();

        let push_px = |px: f64, ts: u64| {
            let snap = BookSnapshot::new(
                ts,
                inst.clone(),
                vec![BookLevel::new(px - 0.001, 100.0)],
                vec![BookLevel::new(px + 0.001, 100.0)],
            );
            assert!(sender.try_send(DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                received_ns: Some(ts),
                stale_override: Some(false),
            }));
        };

        push_px(1.00, now_ns + 1);
        let seed_res = proc.poll_direct(&mut world, 64);
        assert_eq!(seed_res.consumed, 1);
        assert!(seed_res.dirty > 0);

        for i in 1..=128u64 {
            push_px(1.00, now_ns + 100 + i);
        }
        push_px(1.25, now_ns + 500);

        let r1 = proc.poll_direct(&mut world, 64);
        assert_eq!(r1.consumed, 64);
        let r2 = proc.poll_direct(&mut world, 64);
        assert_eq!(r2.consumed, 64);
        let r3 = proc.poll_direct(&mut world, 64);
        assert_eq!(r3.consumed, 1);
        assert!(r3.dirty > 0);
        let mid = world
            .signals
            .get_valuation_scoped(None, "mon_mid", world.now, Duration::from_secs(5))
            .unwrap();
        assert!((mid - 1.25).abs() < 1e-6);
    }

    #[test]
    fn monte_plan_namespace_conflicts_crossed_aliases_and_unused_overrides() {
        const GRAPH: &str = r#"{
            "valuation_id":"root",
            "signals":[
                {"type":"Constant","id":"root","value":1.25},
                {"type":"Constant","id":"A","value":2.5},
                {"type":"Constant","id":"B","value":7.0},
                {"type":"Invalid","id":"bad"}
            ]
        }"#;
        let two_keys = |u: &str, v: &str| {
            let mut c = quickstart_cfg();
            c.taker.enabled = false;
            c.taker.pairs.clear();
            c.monte.tokens[0].fixed_price_usd = None;
            c.monte.tokens[0].monte_valuation_key = Some(u.into());
            c.monte.tokens[1].monte_valuation_key = Some(v.into());
            c.validate_with_options(true).unwrap();
            c
        };
        let read_prices = |w: &WorldState| -> Vec<Option<f64>> {
            let b = w.signal_bindings();
            w.cfg
                .monte
                .tokens
                .iter()
                .map(|tc| {
                    let addr = carlo_core::wire::parse_address(&tc.address).unwrap();
                    b.resolve_token_binding(
                        b.token_binding(&addr).unwrap(),
                        &w.signals,
                        w.now,
                        Duration::from_secs(1),
                    )
                })
                .collect()
        };

        // 1. Two tokens sharing destination `@root` with distinct overrides MUST be rejected.
        let c_dup_root = two_keys("@root", "@root");
        assert!(
            MontePlan::from_json(&c_dup_root, GRAPH, SignalRegistry::with_builtins())
                .unwrap()
                .bind_valuation("USDC", "A")
                .bind_valuation("WMON", "B")
                .validate()
                .is_err()
        );

        // 2. Distinct destination keys ("usd", "A") mapped to ("A", "B"): raw ID "A" must NOT
        //    overwrite token 1's canonical key "A".
        let c_cross_val = two_keys("usd", "A");
        let p_cross_val = MontePlan::from_json(&c_cross_val, GRAPH, SignalRegistry::with_builtins())
            .unwrap()
            .bind_valuation("USDC", "A")
            .bind_valuation("WMON", "B")
            .validate()
            .unwrap();
        let t0 = Instant::now();
        let r = InProcessReplayRunner::new(
            c_cross_val,
            p_cross_val,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            StandardStrategy::defaults(&quickstart_cfg()),
            t0,
            1_750_000_000_000_000_000,
            None,
            None,
        )
        .unwrap();
        assert_eq!(read_prices(&r.core.world), vec![Some(2.5), Some(7.0)]);
        assert!(r.evaluate_readiness().is_healthy());

        // 3. Crossed aux aliases ("gate" -> "bad", "bad" -> "B"): "gate" stays invalid/unhealthy.
        let mut c_single = quickstart_cfg();
        c_single.taker.enabled = false;
        c_single.taker.pairs.clear();
        c_single.monte.tokens[1].monte_valuation_key = Some("root".into());
        let p_cross_aux = MontePlan::from_json(&c_single, GRAPH, SignalRegistry::with_builtins())
            .unwrap()
            .require_aux("gate", "bad", None)
            .require_aux("bad", "B", None)
            .validate()
            .unwrap();
        let r_aux = InProcessReplayRunner::new(
            c_single.clone(),
            p_cross_aux,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            StandardStrategy::defaults(&c_single),
            t0,
            1_750_000_000_000_000_000,
            None,
            None,
        )
        .unwrap();
        assert!(!r_aux.evaluate_readiness().is_healthy());

        // 4. Typo in valuation override fails loudly at validate().
        assert!(
            MontePlan::from_json(&c_single, GRAPH, SignalRegistry::with_builtins())
                .unwrap()
                .bind_valuation("WMOX", "B")
                .validate()
                .is_err()
        );

        // 5. from_plan rejects post-validation overrides, replacement JSON, and mismatched configs.
        let valid_plan = MontePlan::from_json(&c_single, GRAPH, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        assert!(
            InProcessApp::standard_from_plan(valid_plan)
                .with_disable_nats_market_data(true)
                .with_required_aux_binding("gate", "bad", None)
                .run_doctor(c_single.clone(), Duration::from_millis(5))
                .is_err()
        );
        let valid_plan2 = MontePlan::from_json(&c_single, GRAPH, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        assert!(
            InProcessApp::standard_from_plan(valid_plan2)
                .with_disable_nats_market_data(true)
                .run_doctor_with_json(c_single.clone(), "not valid json", Duration::from_millis(5))
                .is_err()
        );
        let valid_plan3 = MontePlan::from_json(&c_single, GRAPH, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let mut c_mismatch = c_single.clone();
        c_mismatch.monte.tokens[1].monte_valuation_key = Some("missing".into());
        assert!(
            InProcessApp::standard_from_plan(valid_plan3)
                .with_disable_nats_market_data(true)
                .run_doctor(c_mismatch, Duration::from_millis(5))
                .is_err()
        );
    }

    #[test]
    fn replay_preserves_multi_event_commands_detects_cross_feed_silence_and_stops_on_fatal() {
        use carlo_bot::{Action, ActionBuf, Command, Strategy};

        #[derive(Default)]
        struct EchoStrategy(Vec<&'static str>);
        impl Strategy for EchoStrategy {
            fn name(&self) -> &'static str {
                "echo"
            }
            fn on_event(&mut self, _: &WorldState, ev: &Event, out: &mut ActionBuf) {
                let tag = match ev {
                    Event::SignalsUpdated { .. } => "signals",
                    Event::TimerTick => "timer",
                    _ => return,
                };
                self.0.push(tag);
                out.push(Action::CustomEffect(Box::new(tag)));
            }
        }
        let custom_tags = |cmds: &[Command]| -> Vec<&'static str> {
            cmds.iter()
                .filter_map(|c| match c {
                    Command::Custom(v) => v.downcast_ref::<&'static str>().copied(),
                    _ => None,
                })
                .collect()
        };

        let mut cfg = quickstart_cfg();
        cfg.taker.enabled = false;
        cfg.taker.pairs.clear();
        cfg.runtime.valuation_heartbeat_ms = 100;
        cfg.monte.tokens[1].monte_valuation_key = Some("root".into());

        const TWO: &str = r#"{
            "valuation_id":"root",
            "signals":[
                {"type":"Midpoint","id":"root","instrument":"COINBASE.MONUSD"},
                {"type":"Midpoint","id":"other","instrument":"BINANCE.MONUSD"}
            ]
        }"#;
        let t0 = Instant::now();
        let wall = 1_750_000_000_000_000_000u64;
        let mk_pkt = |sec: u64, inst: &str| {
            let ns = wall + sec * 1_000_000_000;
            let p = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(
                    ns,
                    InstrumentId::from(inst),
                    vec![BookLevel::new(1.0, 100.0)],
                    vec![BookLevel::new(1.2, 100.0)],
                ),
            )]);
            ReplayStepInput::market_packet(t0 + Duration::from_secs(sec), ns, p, None)
        };

        // 1. Unseeded Midpoint is NeverUpdated; TimerTick triggering SignalsUpdated preserves BOTH
        //    emitted commands AND appends to caller's pre-existing buffer.
        let plan = MontePlan::from_json(&cfg, TWO, SignalRegistry::with_builtins())
            .unwrap()
            .with_max_feed_silence_secs(1.0)
            .validate()
            .unwrap();
        let mut runner = InProcessReplayRunner::new(
            cfg.clone(),
            plan,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            EchoStrategy::default(),
            t0,
            wall,
            None,
            None,
        )
        .unwrap();
        assert_eq!(
            runner.evaluate_readiness().signals[0].status,
            SignalReadiness::NeverUpdated
        );
        runner.run_collect([mk_pkt(0, "COINBASE.MONUSD")]);
        runner.core.strategy.0.clear();
        let mut caller_buf = vec![Command::Custom(Box::new("existing"))];
        runner.step(
            ReplayStepInput::core_event(t0 + Duration::from_secs(5), wall + 5_000_000_000, Event::TimerTick),
            &mut caller_buf,
        );
        assert_eq!(runner.core.strategy.0, vec!["signals", "timer"]);
        assert_eq!(custom_tags(&caller_buf), vec!["existing", "signals", "timer"]);

        // 2. Market-only replay detects silence on feed A when only feed B receives packets.
        let plan2 = MontePlan::from_json(&cfg, TWO, SignalRegistry::with_builtins())
            .unwrap()
            .with_max_feed_silence_secs(1.0)
            .validate()
            .unwrap();
        let mut runner2 = InProcessReplayRunner::new(
            cfg.clone(),
            plan2,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            EchoStrategy::default(),
            t0,
            wall,
            None,
            None,
        )
        .unwrap();
        runner2.run_collect([mk_pkt(0, "COINBASE.MONUSD"), mk_pkt(5, "BINANCE.MONUSD")]);
        assert!(!runner2.evaluate_readiness().is_healthy());

        // 3. Fatal Core error halts replay immediately.
        let plan3 = MontePlan::from_json(&cfg, TWO, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let mut runner3 = InProcessReplayRunner::new(
            cfg,
            plan3,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            EchoStrategy::default(),
            t0,
            wall,
            None,
            None,
        )
        .unwrap();
        runner3.core.world.shadow_mode = ShadowMode::Onchain;
        let fatal_ev = Event::ResnapshotLoaded {
            epoch: runner3.core.world.chain.chain_epoch(),
            head: carlo_core::chain_feed::ChainBlockHead::new(42, [1; 32], None, 0),
            snap: Arc::new(carlo_core::snapshot::DecodedPoolSnapshot::empty_placeholder(42)),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: false,
        };
        let summary = runner3.run_streaming(
            [
                ReplayStepInput::core_event(t0, wall, fatal_ev),
                mk_pkt(1, "COINBASE.MONUSD"),
            ],
            |_, _, _| {},
        );
        assert!(runner3.core.fatal_error().is_some());
        assert_eq!(summary.inputs_processed, 1);
    }

    #[test]
    fn doctor_checks_silence_rate_ttl_constant_expr_deps_and_cleans_up_nats_on_error() {
        // 1. Expression of two Constants has zero feed dependencies even when unrelated feed exists.
        let mut cfg = quickstart_cfg();
        cfg.taker.enabled = false;
        cfg.taker.pairs.clear();
        cfg.monte.tokens[1].monte_valuation_key = Some("root".into());
        let expr_graph = r#"{
            "valuation_id":"root",
            "signals":[
                {"type":"Constant","id":"A","value":2.5},
                {"type":"Constant","id":"B","value":7.0},
                {"type":"Expression","id":"root","expression":"s0+s1","signals":["A","B"]},
                {"type":"Midpoint","id":"mid","instrument":"BINANCE.MONUSD"}
            ]
        }"#;
        let p_expr = MontePlan::from_json(&cfg, expr_graph, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let r_expr = InProcessReplayRunner::new(
            cfg.clone(),
            p_expr,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            StandardStrategy::defaults(&cfg),
            Instant::now(),
            unix_now_ns(),
            None,
            None,
        )
        .unwrap();
        assert!(r_expr.evaluate_readiness().signals[0].unhealthy_feeds.is_empty());

        // 2. MarketRate uses taker.stale_market_rate_ms rather than risk.stale_valuation_ms.
        let mut cfg_rate = quickstart_cfg();
        cfg_rate.taker.enabled = true;
        cfg_rate.monte.tokens[1].monte_valuation_key = Some("root".into());
        cfg_rate.taker.pairs.truncate(1);
        cfg_rate.taker.pairs[0].monte_onchain_price_out_key = Some("A".into());
        cfg_rate.taker.stale_market_rate_ms = 50;
        cfg_rate.risk.stale_valuation_ms = 5000;
        let t0 = Instant::now();
        let wall = 1_750_000_000_000_000_000u64;
        let p_rate = MontePlan::from_json(&cfg_rate, expr_graph, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let mut r_rate = InProcessReplayRunner::new(
            cfg_rate.clone(),
            p_rate,
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            StandardStrategy::defaults(&cfg_rate),
            t0,
            wall,
            None,
            None,
        )
        .unwrap();
        r_rate.run_collect([ReplayStepInput::core_event(
            t0 + Duration::from_millis(100),
            wall + 100_000_000,
            Event::Custom(Box::new(1u32)),
        )]);
        let rep_rate = r_rate.evaluate_readiness();
        assert!(
            !rep_rate
                .signals
                .iter()
                .find(|s| s.store_key == "A")
                .unwrap()
                .status
                .is_ready()
        );

        // 3. Doctor runs final silence tick before returning.
        const FEED: &str = r#"{"valuation_id":"root","signals":[{"type":"Midpoint","id":"root","instrument":"COINBASE.MONUSD"}]}"#;
        let p_sil = MontePlan::from_json(&cfg, FEED, SignalRegistry::with_builtins())
            .unwrap()
            .with_max_feed_silence_secs(1.0)
            .validate()
            .unwrap();
        let rep_sil = InProcessApp::standard_from_plan(p_sil)
            .with_disable_nats_market_data(true)
            .with_feed_starter(|_, h| {
                let ts = unix_now_ns() - 975_000_000;
                let snap = BookSnapshot::new(
                    ts,
                    InstrumentId::from("COINBASE.MONUSD"),
                    vec![BookLevel::new(1.0, 10.0)],
                    vec![BookLevel::new(1.2, 10.0)],
                );
                assert!(h.direct_packets.try_send_packet(MarketDataPacket::new(vec![
                    MarketDataUpdate::book_snapshot(snap)
                ])));
                Ok(())
            })
            .run_doctor(cfg.clone(), Duration::from_millis(45))
            .unwrap();
        assert!(!rep_sil.is_healthy(), "feed crossed silence threshold: {rep_sil:?}");

        // 4. Doctor starter error stops and joins the NATS reader thread cleanly (no reconnects).
        #[cfg(feature = "nats-market-data")]
        {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let tap = listener.try_clone().unwrap();
            let saw_connect = |l: &std::net::TcpListener, wait: Duration| {
                let start = Instant::now();
                while start.elapsed() < wait {
                    if l.accept().is_ok() {
                        return true;
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                false
            };
            let mut c_nats = cfg;
            c_nats.monte.nats_addr = listener.local_addr().unwrap().to_string();
            let p_nats = MontePlan::from_json(&c_nats, FEED, SignalRegistry::with_builtins())
                .unwrap()
                .validate()
                .unwrap();
            let err = InProcessApp::standard_from_plan(p_nats)
                .with_feed_starter(move |_, _| {
                    let _ = saw_connect(&tap, Duration::from_millis(125));
                    bail!("intentional starter failure")
                })
                .run_doctor(c_nats, Duration::from_millis(10))
                .unwrap_err();
            assert!(err.to_string().contains("intentional starter failure"));
            assert!(
                !saw_connect(&listener, Duration::from_millis(1300)),
                "NATS reader thread reconnected after doctor returned an error"
            );
        }
        #[cfg(not(feature = "nats-market-data"))]
        {
            let p_nats = MontePlan::from_json(&cfg, FEED, SignalRegistry::with_builtins())
                .unwrap()
                .validate()
                .unwrap();
            let err = InProcessApp::standard_from_plan(p_nats)
                .run_doctor(cfg, Duration::from_millis(10))
                .unwrap_err();
            assert!(err.to_string().contains("nats-market-data"));
        }
    }

    #[test]
    fn embedded_app_stops_cleanly_across_all_shutdown_and_cancellation_modes() {
        use carlo_bot::{ActionBuf, Strategy};
        use std::sync::atomic::AtomicUsize;

        struct CountingStrategy(Arc<AtomicUsize>);
        impl Strategy for CountingStrategy {
            fn name(&self) -> &'static str {
                "counting"
            }
            fn on_event(&mut self, _: &WorldState, ev: &Event, _: &mut ActionBuf) {
                if matches!(ev, Event::Custom(_)) {
                    self.0.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        #[derive(Clone, Copy, Debug)]
        enum StopMode {
            Normal,
            AlreadyStopped,
            RedundantFalse,
            ClosedWatch,
            AbortFuture,
        }

        const FEED: &str = r#"{"valuation_id":"root","signals":[{"type":"Midpoint","id":"root","instrument":"COINBASE.MONUSD"}]}"#;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();

        for mode in [
            StopMode::Normal,
            StopMode::AlreadyStopped,
            StopMode::RedundantFalse,
            StopMode::ClosedWatch,
            StopMode::AbortFuture,
        ] {
            let (processed, finished) = rt.block_on(async {
                let mut c = quickstart_cfg();
                c.taker.enabled = false;
                c.taker.pairs.clear();
                c.metrics.enabled = false;
                c.cadence.fastlane.enabled = false;
                c.chain.rpc_urls = vec!["http://127.0.0.1:1".into()];
                c.chain.submit_rpc_urls.clear();
                c.monte.tokens[1].monte_valuation_key = Some("root".into());

                let p = MontePlan::from_json(&c, FEED, SignalRegistry::with_builtins())
                    .unwrap()
                    .validate()
                    .unwrap();
                let count = Arc::new(AtomicUsize::new(0));
                let count_c = Arc::clone(&count);
                let (tx, rx) = tokio::sync::oneshot::channel();
                let app = InProcessApp::from_plan(p, move |_, _| Ok(CountingStrategy(count_c)))
                    .with_disable_nats_market_data(true)
                    .with_disable_control_nats(true)
                    .with_feed_starter(move |_, h| {
                        let _ = tx.send(h.events.clone());
                        Ok(())
                    });
                let (sd, sd_rx) = watch::channel(matches!(mode, StopMode::AlreadyStopped));
                let handle =
                    tokio::spawn(async move { app.run(c, ShadowMode::Local, sd_rx).await });

                let events = match tokio::time::timeout(Duration::from_secs(3), rx)
                    .await
                    .expect("startup timeout")
                {
                    Ok(ev) => ev,
                    Err(_) if matches!(mode, StopMode::AlreadyStopped) => {
                        let _ = handle.await;
                        return (0, true);
                    }
                    Err(e) => panic!("unexpected startup failure for {mode:?}: {e:?}"),
                };
                tokio::time::sleep(Duration::from_millis(30)).await;
                match mode {
                    StopMode::AlreadyStopped => {}
                    StopMode::Normal => {
                        sd.send(true).unwrap();
                    }
                    StopMode::RedundantFalse => {
                        sd.send(false).unwrap();
                        tokio::time::sleep(Duration::from_millis(40)).await;
                        sd.send(true).unwrap();
                    }
                    StopMode::ClosedWatch => drop(sd),
                    StopMode::AbortFuture => {
                        handle.abort();
                    }
                }
                tokio::time::sleep(Duration::from_millis(180)).await;
                let done = handle.is_finished();
                let _ = events.try_send(Event::Custom(Box::new(1u32)));
                tokio::time::sleep(Duration::from_millis(80)).await;
                let _ = handle.await;
                (count.load(Ordering::SeqCst), done)
            });
            assert!(
                processed == 0 && finished,
                "{mode:?}: finished={finished}, processed_after_stop={processed}"
            );
        }
    }

    #[test]
    fn validated_plan_into_processor_config_and_direct_sequence_gap_guard() {
        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("wmon_mid".to_owned());
        let json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [{"id": "wmon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let (_subjects, proc_cfg) =
            plan.into_processor_config(&cfg, None, None, None, Arc::new(AtomicBool::new(false)));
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
        let proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
        let inst = InstrumentId::from("COINBASE.MONUSD");
        assert!(proc.engine().feeds.contains_key(&inst));

        // Direct sequence-gap detection works identically with or without `nats-market-data`.
        let loaded = load_monte_config(json).unwrap();
        let mut engine = monte_engine::MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &SignalRegistry::with_builtins(),
        )
        .unwrap();
        let mut seqs = feed_guard::FeedSequences::with_gap_hold_ns(500_000_000);
        let t0 = 10_000_000_000u64;
        let snap = BookSnapshot::new(
            t0,
            inst.clone(),
            vec![BookLevel::new(0.99, 10.0)],
            vec![BookLevel::new(1.01, 10.0)],
        );
        let _ = engine.on_packet_signal_notifications(MarketDataPacket::new(vec![
            MarketDataUpdate::book_snapshot(snap),
        ]));
        assert!(engine.feed_is_valid(&inst));
        assert!(!seqs.observe_sequence(&mut engine, &inst, Some("s1"), 1, t0));
        assert!(seqs.observe_sequence(&mut engine, &inst, Some("s1"), 3, t0 + 10));
        assert!(!engine.feed_is_valid(&inst));
        // Monte v0.4 book-repair requirement: timer alone cannot release a book feed gap hold
        // until an accepted post-gap book update (or non-empty snapshot on the gap envelope) arrives!
        assert_eq!(seqs.next_release_ns(), None);
        assert!(!seqs.release_expired_holds(&mut engine, t0 + 10 + 500_000_000));
        assert!(!engine.feed_is_valid(&inst));

        // Next in-order envelope carrying a book update repairs the gap and arms the hold expiry.
        assert!(!seqs.observe_sequence(&mut engine, &inst, Some("s1"), 4, t0 + 20));
        let repair_pkt = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                t0 + 20,
                inst.clone(),
                vec![BookLevel::new(0.995, 12.0)],
                vec![BookLevel::new(1.005, 12.0)],
            ),
        )]);
        seqs.note_packet_for_sequence(&repair_pkt, &inst, Some("s1"), Some(4));
        assert_eq!(seqs.next_release_ns(), Some(t0 + 10 + 500_000_000));
        assert!(seqs.release_expired_holds(&mut engine, t0 + 10 + 500_000_000));
        assert!(engine.feed_is_valid(&inst));
    }

    #[test]
    fn monte_v04_signal_runner_config_feed_overrides_policies_and_subject_routing() {
        use monte_core::Side;
        use monte_feed::{BookUpdate, ScalarUpdate, TradeUpdate};

        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("mon_fair_usd".to_owned());

        // Monte v0.4 SignalRunnerConfig with `onchain_blocks = "proposed"`, per-feed `feed_settings`
        // (immediate seeding, trades_lead_the_book=false, requires_book=false), per-feed
        // `feed_overrides` (channel="bbo", stale_age_seconds, max_feed_silence_seconds), omitted
        // `feeds` (inferred from SignalGraph::subscribed_instruments including ExternalScalar), and
        // named output auto-binding (`mon_fair_usd -> expr_fair`).
        let sr_json = r#"{
            "group": "fair_values",
            "onchain_blocks": "proposed",
            "stale_feed_age_seconds": 15.0,
            "max_book_depth_bps": 250.0,
            "feed_settings": {
                "BINANCE.MONUSDTP": {
                    "seeding_mode": "immediate",
                    "trades_lead_the_book": false,
                    "max_book_depth_bps": 500.0
                },
                "KURU2.MONUSDC": {
                    "requires_book": false
                }
            },
            "feed_overrides": {
                "BINANCE.MONUSDTP": {
                    "channel": "bbo",
                    "stale_age_seconds": 1.5,
                    "max_feed_silence_seconds": 5.0
                }
            },
            "signals": [
                {"id": "bin_mid", "type": "Midpoint", "instrument": "BINANCE.MONUSDTP"},
                {"id": "kuru_mid", "type": "Midpoint", "instrument": "KURU2.MONUSDC"},
                {"id": "ext_adj", "type": "ExternalScalar", "instrument": "EXT.MONADJ", "key": "adj"},
                {
                    "id": "expr_fair",
                    "type": "Expression",
                    "signals": ["bin_mid", "ext_adj"],
                    "expression": "s0 * (1 + s1)"
                }
            ],
            "outputs": [
                {"name": "mon_fair_usd", "signal_id": "expr_fair"}
            ],
            "sink": {"type": "nats"}
        }"#;

        let plan = MontePlan::from_json(&cfg, sr_json, SignalRegistry::with_builtins())
            .unwrap()
            .bind_aux("kuru_opt", "kuru_mid")
            .validate()
            .unwrap();
        assert_eq!(plan.source_kind(), "SignalRunnerConfig");
        assert_eq!(
            plan.named_outputs().get("mon_fair_usd").map(SignalId::as_str),
            Some("expr_fair")
        );

        // Subject routing: onchain_blocks="proposed" ONLY affects on-chain feeds (KURU2),
        // feed_overrides.channel="bbo" routes BINANCE to `.bbo`, and off-chain EXT stays `.default`!
        #[cfg(feature = "nats-market-data")]
        {
            let subjects = plan.nats_subjects();
            assert!(
                subjects.iter().any(|s| s == "md.binance.monusdtp.bbo"),
                "expected bbo override subject, got {subjects:?}"
            );
            assert!(
                subjects.iter().any(|s| s == "md.kuru2.monusdc.proposed"),
                "expected proposed on-chain subject, got {subjects:?}"
            );
            assert!(
                subjects.iter().any(|s| s == "md.ext.monadj.default"),
                "off-chain feed must stay on default channel even with onchain_blocks=proposed, got {subjects:?}"
            );

            // Multi-channel wildcard explicit subjects must be rejected by Monte's `resolve_subjects`.
            let bad_wild_json = r#"{
                "group": "fair_values",
                "subjects": ["md.>"],
                "signals": [{"id": "mon_fair_usd", "type": "Midpoint", "instrument": "BINANCE.MONUSDTP"}],
                "outputs": [{"name": "mon_fair_usd", "signal_id": "mon_fair_usd"}],
                "sink": {"type": "nats"}
            }"#;
            let err = MontePlan::from_json(&cfg, bad_wild_json, SignalRegistry::with_builtins())
                .unwrap()
                .validate()
                .err()
                .expect("multi-channel wildcard subject must fail Monte subject validation");
            assert!(
                err.to_string().contains("more than one channel"),
                "unexpected error: {err}"
            );
        }

        let (_, proc_cfg) =
            plan.into_processor_config(&cfg, None, None, None, Arc::new(AtomicBool::new(false)));
        let t0 = Instant::now();
        let now_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();

        let bin = InstrumentId::from("BINANCE.MONUSDTP");
        let ext = InstrumentId::from("EXT.MONADJ");
        let kuru = InstrumentId::from("KURU2.MONUSDC");

        // 1. Immediate seeding: a single bid + ask BookUpdate seeds BINANCE without waiting for snapshot!
        assert!(!proc.engine().feed_is_valid(&bin));
        let pkt = MarketDataPacket::new(vec![
            MarketDataUpdate::book_update(bin.clone(), BookUpdate::new(now_ns, Side::Buy, 0.049, 0.0, 100.0)),
            MarketDataUpdate::book_update(bin.clone(), BookUpdate::new(now_ns, Side::Sell, 0.051, 0.0, 100.0)),
        ]);
        proc.ingest_and_flush_direct(
            &mut world,
            std::iter::once(DirectMarketPacket {
                packet: pkt,
                received_ns: Some(now_ns),
                stale_override: Some(false),
            }),
        );
        assert!(proc.engine().feed_is_valid(&bin), "seeding_mode=immediate must seed on book updates");

        // 2. trades_lead_the_book=false: trade on ask does NOT deduct ask resting qty (stays 100.0)!
        let trade_pkt = MarketDataPacket::trade_update(
            bin.clone(),
            TradeUpdate::new(now_ns + 1_000_000, Side::Buy, 0.051, 40.0),
        );
        proc.ingest_and_flush_direct(
            &mut world,
            std::iter::once(DirectMarketPacket {
                packet: trade_pkt,
                received_ns: Some(now_ns + 1_000_000),
                stale_override: Some(false),
            }),
        );
        assert_eq!(
            proc.engine()
                .feeds
                .get(&bin)
                .unwrap()
                .sell_book()
                .quantity_at(0.051),
            100.0,
            "trades_lead_the_book=false must preserve resting ask quantity"
        );

        // 3. ExternalScalar seeds automatically via seed_on_scalar, making named `mon_fair_usd` ready!
        let scalar_pkt = MarketDataPacket::scalar_update(ScalarUpdate::new(
            now_ns + 2_000_000,
            ext.clone(),
            "adj",
            Some(0.10),
        ));
        proc.ingest_and_flush_direct(
            &mut world,
            std::iter::once(DirectMarketPacket {
                packet: scalar_pkt,
                received_ns: Some(now_ns + 2_000_000),
                stale_override: Some(false),
            }),
        );
        assert!(proc.engine().feed_is_valid(&ext));
        let fair = world
            .signals
            .get_valuation_scoped(None, "mon_fair_usd", t0, Duration::from_secs(5))
            .expect("named SignalRunner output must populate mon_fair_usd");
        assert!((fair - 0.055).abs() < 1e-9, "got {fair}");

        // 4. `requires_book = false` on KURU2: doctor considers KURU2 healthy even while unseeded,
        //    until it is explicitly marked stale!
        let report_unseeded =
            proc.evaluate_readiness(&world, Duration::from_secs(5), Duration::from_secs(5));
        assert!(
            report_unseeded
                .feeds
                .iter()
                .find(|f| f.instrument == kuru)
                .unwrap()
                .valid,
            "requires_book=false feed should not report unhealthy solely from being unseeded"
        );
        proc.engine_mut().set_feed_stale(&kuru, true);
        let report_stale =
            proc.evaluate_readiness(&world, Duration::from_secs(5), Duration::from_secs(5));
        assert!(
            !report_stale
                .feeds
                .iter()
                .find(|f| f.instrument == kuru)
                .unwrap()
                .valid,
            "stale feed must still report unhealthy even with requires_book=false"
        );
    }

    #[test]
    fn monte_v04_packet_valuation_batching_own_resting_orders_and_signal_factory() {
        use monte_core::Side;
        use monte_signals::{
            BuildError, Dependency, MutableSignalState, OwnRestingOrders, Signal, SignalContext,
            SignalFactory, SignalUpdate, SignalValue, required_id, required_signal_id_param,
        };
        use std::sync::atomic::AtomicUsize;

        struct SharedScaleFactory {
            built: Arc<AtomicUsize>,
        }
        impl Default for SharedScaleFactory {
            fn default() -> Self {
                Self {
                    built: Arc::new(AtomicUsize::new(0)),
                }
            }
        }
        struct ScaleSig {
            id: SignalId,
            dep: Dependency,
            deps: Vec<SignalId>,
            val: SignalValue,
            valid: bool,
            _shared: Arc<AtomicUsize>,
        }
        impl MutableSignalState for ScaleSig {
            fn value_mut(&mut self) -> &mut SignalValue {
                &mut self.val
            }
            fn valid_mut(&mut self) -> &mut bool {
                &mut self.valid
            }
        }
        impl Signal for ScaleSig {
            fn id(&self) -> &SignalId {
                &self.id
            }
            fn dependencies(&self) -> &[SignalId] {
                &self.deps
            }
            fn resolve_dependencies(&mut self, ctx: &SignalContext) {
                self.dep.resolve(ctx);
            }
            fn on_signal_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
                self.set_number_and_validity(ctx.valid_finite_number(&self.dep).map(|v| v * 2.0))
            }
            fn on_signal_valid_update(&mut self, ctx: &SignalContext) -> SignalUpdate {
                self.on_signal_update(ctx)
            }
            fn value(&self) -> SignalValue {
                self.val.clone()
            }
            fn is_valid(&self) -> bool {
                self.valid
            }
        }
        impl SignalFactory for SharedScaleFactory {
            fn build(&mut self, config: &monte_config::SignalConfig) -> std::result::Result<Box<dyn Signal>, BuildError> {
                self.built.fetch_add(1, Ordering::Relaxed);
                let id = required_id(config)?;
                let input = required_signal_id_param(config, "input_signal")?;
                Ok(Box::new(ScaleSig {
                    id,
                    deps: vec![input.clone()],
                    dep: Dependency::new(input),
                    val: SignalValue::Number(0.0),
                    valid: false,
                    _shared: Arc::clone(&self.built),
                }))
            }
        }

        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("expr_fair".to_owned());

        let json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {
                    "id": "mid_ex_own",
                    "type": "Midpoint",
                    "instrument": "COINBASE.MONUSD",
                    "exclude_own_orders": true
                },
                {
                    "id": "scaled",
                    "type": "FactoryDouble",
                    "input_signal": "mid_ex_own"
                },
                {
                    "id": "lin_sum",
                    "type": "LinearCombination",
                    "signals": ["mid_ex_own"],
                    "weights": [1.0]
                },
                {
                    "id": "expr_fair",
                    "type": "Expression",
                    "signals": ["lin_sum"],
                    "expression": "s0 + 0.0"
                }
            ]
        }"#;

        let make_reg = || {
            let mut reg = SignalRegistry::with_builtins();
            reg.register_factory::<SharedScaleFactory>("FactoryDouble");
            reg
        };

        let run_case = |batching: bool| -> (f64, f64, f64) {
            let plan = MontePlan::from_json(&cfg, json, make_reg())
                .unwrap()
                .bind_aux("scaled_aux", "scaled")
                .with_packet_valuation_batching(batching)
                .validate()
                .unwrap();
            let (_, proc_cfg) =
                plan.into_processor_config(&cfg, None, None, None, Arc::new(AtomicBool::new(false)));
            let t0 = Instant::now();
            let now_ns = 1_750_000_000_000_000_000u64;
            let mut world = WorldState::new(
                Arc::new(cfg.clone()),
                ShadowMode::Local,
                None,
                ChainFeedCapabilities::rpc_polling(),
                None,
                t0,
                now_ns,
            )
            .unwrap();
            let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
            let inst = InstrumentId::from("COINBASE.MONUSD");

            // Multi-update packet exercises terminal LinearCombination -> Expression batching.
            let multi_pkt = MarketDataPacket::new(vec![
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    now_ns,
                    inst.clone(),
                    vec![BookLevel::new(0.98, 10.0), BookLevel::new(0.96, 20.0)],
                    vec![BookLevel::new(1.02, 10.0), BookLevel::new(1.04, 20.0)],
                )),
                MarketDataUpdate::book_snapshot(BookSnapshot::new(
                    now_ns,
                    inst.clone(),
                    vec![BookLevel::new(1.00, 10.0), BookLevel::new(0.90, 20.0)],
                    vec![BookLevel::new(1.10, 10.0), BookLevel::new(1.20, 20.0)],
                )),
            ]);
            proc.ingest_and_flush_direct(
                &mut world,
                std::iter::once(DirectMarketPacket {
                    packet: multi_pkt,
                    received_ns: Some(now_ns),
                    stale_override: Some(false),
                }),
            );
            let before_own = world
                .signals
                .get_valuation_scoped(None, "expr_fair", t0, Duration::from_secs(5))
                .unwrap();
            let scaled_before = world
                .signals
                .get_aux("scaled_aux", t0, Duration::from_secs(5))
                .unwrap();

            // Mark the top bid (1.00 x 10) as our own resting order -> Midpoint excluding own orders
            // moves from (1.00 + 1.10)/2 = 1.05 to (0.90 + 1.10)/2 = 1.00!
            let dirty = proc.set_own_resting_orders(
                &mut world,
                &inst,
                OwnRestingOrders::from_orders([(Side::Buy, 1.00, 10.0)]),
            );
            assert!(dirty > 0);
            let after_own = world
                .signals
                .get_valuation_scoped(None, "expr_fair", t0, Duration::from_secs(5))
                .unwrap();
            (before_own, scaled_before, after_own)
        };

        let eager = run_case(false);
        let batched = run_case(true);
        assert_eq!(eager, batched, "batched packet valuations must match eager bit-for-bit");
        assert!((batched.0 - 1.05).abs() < 1e-9);
        assert!((batched.1 - 2.10).abs() < 1e-9);
        assert!((batched.2 - 1.00).abs() < 1e-9);
    }

    #[test]
    fn monte_v04_out_of_order_snapshot_drop_and_scalar_only_gap_hold() {
        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("ext_s".to_owned());
        let json = r#"{
            "signals": [
                {"id": "mid_c", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "ext_s", "type": "ExternalScalar", "instrument": "EXT.MARK", "key": "px"}
            ]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .bind_aux("mid_c", "mid_c")
            .validate()
            .unwrap();
        let (_, proc_cfg) =
            plan.into_processor_config(&cfg, None, None, None, Arc::new(AtomicBool::new(false)));
        let t0 = Instant::now();
        let base_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            base_ns,
        )
        .unwrap();
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
        let cb = InstrumentId::from("COINBASE.MONUSD");
        let ext = InstrumentId::from("EXT.MARK");

        // 1. Seed COINBASE at t=100ms with mid=2.00, then send strictly older snapshot at t=50ms with mid=9.00.
        //    Out-of-order guard MUST drop the older snapshot before mutating the live book!
        let newer = BookSnapshot::new(
            base_ns + 100_000_000,
            cb.clone(),
            vec![BookLevel::new(1.99, 10.0)],
            vec![BookLevel::new(2.01, 10.0)],
        );
        let older = BookSnapshot::new(
            base_ns + 50_000_000,
            cb.clone(),
            vec![BookLevel::new(8.99, 10.0)],
            vec![BookLevel::new(9.01, 10.0)],
        );
        proc.ingest_and_flush_direct(
            &mut world,
            [
                DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(newer)]),
                    received_ns: Some(base_ns + 100_000_000),
                    stale_override: Some(false),
                },
                DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(older)]),
                    received_ns: Some(base_ns + 110_000_000),
                    stale_override: Some(false),
                },
            ],
        );
        let mid = world
            .signals
            .get_aux("mid_c", t0, Duration::from_secs(5))
            .unwrap();
        assert!(
            (mid - 2.00).abs() < 1e-9,
            "strictly older off-chain snapshot must not overwrite newer book (got {mid})"
        );

        // 2. Scalar-only ExternalScalar feed releases gap holds on timer alone (no book needed).
        let scalar_pkt = MarketDataPacket::scalar_update(monte_feed::ScalarUpdate::new(
            base_ns,
            ext.clone(),
            "px",
            Some(1.25),
        ));
        proc.ingest_and_flush_direct(
            &mut world,
            std::iter::once(DirectMarketPacket {
                packet: scalar_pkt,
                received_ns: Some(base_ns),
                stale_override: Some(false),
            }),
        );
        assert!(proc.engine().feed_is_valid(&ext));
        let mut seqs = feed_guard::FeedSequences::with_gap_hold_ns(500_000_000);
        assert!(!seqs.observe_sequence(proc.engine_mut(), &ext, Some("s1"), 1, base_ns));
        assert!(seqs.observe_sequence(proc.engine_mut(), &ext, Some("s1"), 4, base_ns + 10));
        assert!(!proc.engine().feed_is_valid(&ext));
        assert_eq!(seqs.next_release_ns(), Some(base_ns + 10 + 500_000_000));
        assert!(seqs.release_expired_holds(proc.engine_mut(), base_ns + 10 + 500_000_000));
        assert!(proc.engine().feed_is_valid(&ext));
    }

    #[cfg(feature = "nats-market-data")]
    #[test]
    fn monte_v04_deferred_binance_recorder_image_and_unknown_envelope_safety() {
        use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope, recorder_image_preview};
        use monte_market_data::live_publish::{
            LiveEnvelopeMeta, LiveMarketDataUpdate, encode_envelope_payload,
        };

        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("bin_mid".to_owned());
        cfg.runtime.feed_gap_hold_ms = 500;
        let json = r#"{
            "feeds": [{"instrument": "BINANCE.MONUSDTP"}],
            "signals": [{"id": "bin_mid", "type": "Midpoint", "instrument": "BINANCE.MONUSDTP"}]
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();
        let (_, proc_cfg) =
            plan.into_processor_config(&cfg, None, None, None, Arc::new(AtomicBool::new(false)));
        let t0 = Instant::now();
        let base_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            base_ns,
        )
        .unwrap();
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();
        let id = InstrumentId::from("BINANCE.MONUSDTP");

        let make_image = |seq: u64, ts: u64, mid: f64| -> Vec<u8> {
            let bids: Vec<BookLevel> = (1..=500)
                .map(|n| BookLevel::new(mid - n as f64 * 0.0001, 100.0))
                .collect();
            let asks: Vec<BookLevel> = (1..=500)
                .map(|n| BookLevel::new(mid + n as f64 * 0.0001, 100.0))
                .collect();
            let snap = BookSnapshot::new(ts, id.clone(), bids, asks);
            encode_envelope_payload(
                &LiveEnvelopeMeta::new("binance", "MONUSDTP", seq as i64, "sess1", ts as i64, ts as i64),
                &[LiveMarketDataUpdate::Update(Box::new(
                    MarketDataUpdate::recorder_book_snapshot(snap),
                ))],
                ts,
            )
            .unwrap()
        };

        // 1. Initial unseeded Binance recorder image (>32 KiB): preview returns 1 level per side,
        //    processor MUST decode full payload and seed the full depth book (>1 bid level)!
        let bytes1 = make_image(1, base_ns, 0.0500);
        assert!(bytes1.len() >= 32 * 1024);
        let preview1 = recorder_image_preview(&bytes1).expect("Binance >32KiB image must preview");
        assert_eq!(
            preview1.packet.as_ref().unwrap().updates()[0]
                .as_book_snapshot()
                .unwrap()
                .bids
                .len(),
            1
        );
        let dirty1 = proc.apply_nats_envelope(&mut world, preview1, Some(bytes1), base_ns + 1_000);
        assert!(dirty1 > 0);
        assert!(proc.engine().feed_is_valid(&id));
        assert!(
            proc.engine()
                .feeds
                .get(&id)
                .unwrap()
                .buy_book()
                .levels()
                .len()
                > 1,
            "unseeded Binance image must decode full book, never apply 1-level preview"
        );
        let px1 = world
            .signals
            .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
            .unwrap();
        assert!((px1 - 0.0500).abs() < 1e-6);

        // 2. Subsequent minute recorder image while feed is ALREADY seeded & valid:
        //    pass INVALID JSON as deferred_payload to prove full decode is NEVER invoked!
        let bytes2 = make_image(2, base_ns + 60_000_000, 0.0900);
        let preview2 = recorder_image_preview(&bytes2).unwrap();
        let dirty2 = proc.apply_nats_envelope(
            &mut world,
            preview2,
            Some(b"{not-valid-json-must-not-be-parsed}".to_vec()),
            base_ns + 60_001_000,
        );
        assert_eq!(dirty2, 0);
        let px2 = world
            .signals
            .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
            .unwrap();
        assert!(
            (px2 - 0.0500).abs() < 1e-6,
            "seeded Binance feed must skip periodic recorder snapshot without decoding or overwriting book"
        );

        // 2b. Publisher session restart where the first deferred image fails full JSON decode:
        //     `fail_deferred_packet` must hold the feed gapped (invalidating valuations
        //     immediately) AND preserve `reseeding`, so the next valid recorder image in the new
        //     session decodes, reseeds the book to 0.0750, and recovers once the gap hold expires!
        let make_image_sess = |sess: &str, seq: u64, ts: u64, mid: f64| -> Vec<u8> {
            let bids: Vec<BookLevel> = (1..=500)
                .map(|n| BookLevel::new(mid - n as f64 * 0.0001, 100.0))
                .collect();
            let asks: Vec<BookLevel> = (1..=500)
                .map(|n| BookLevel::new(mid + n as f64 * 0.0001, 100.0))
                .collect();
            let snap = BookSnapshot::new(ts, id.clone(), bids, asks);
            encode_envelope_payload(
                &LiveEnvelopeMeta::new("binance", "MONUSDTP", seq as i64, sess, ts as i64, ts as i64),
                &[LiveMarketDataUpdate::Update(Box::new(
                    MarketDataUpdate::recorder_book_snapshot(snap),
                ))],
                ts,
            )
            .unwrap()
        };
        let gap_hold_ns = cfg.runtime.feed_gap_hold_ms.saturating_mul(1_000_000);
        let restart_bad_ts = base_ns + 65_000_000;
        let restart_bad_bytes = make_image_sess("sess2", 0, restart_bad_ts, 0.0700);
        let restart_bad_preview = recorder_image_preview(&restart_bad_bytes).unwrap();
        let dirty_bad = proc.apply_nats_envelope(
            &mut world,
            restart_bad_preview,
            Some(b"{corrupt-full-payload".to_vec()),
            restart_bad_ts + 1_000,
        );
        assert!(
            dirty_bad > 0,
            "failed deferred decode must hold feed gapped and invalidate valuations immediately"
        );
        assert!(proc.engine().feed_is_gapped(&id));
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
                .is_none(),
            "valuation must fail closed after corrupt deferred decode"
        );

        let restart_ok_ts = base_ns + 66_000_000;
        let restart_ok_bytes = make_image_sess("sess2", 1, restart_ok_ts, 0.0750);
        let restart_ok_preview = recorder_image_preview(&restart_ok_bytes).unwrap();
        let _ = proc.apply_nats_envelope(
            &mut world,
            restart_ok_preview,
            Some(restart_ok_bytes),
            restart_ok_ts + 1_000,
        );
        // Book is reseeded to 0.0750; once the gap hold expires on the next tick, feed recovers.
        world.now_unix_ns = restart_bad_ts + gap_hold_ns + 5_000_000;
        world.signals.set_clock_unix_ns(world.now_unix_ns);
        assert!(
            proc.on_tick(&mut world),
            "expiring gap hold after valid reseed must publish recovered valuation"
        );
        assert!(proc.engine().feed_is_valid(&id));
        let px_reseeded = world
            .signals
            .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
            .unwrap();
        assert!(
            (px_reseeded - 0.0750).abs() < 1e-6,
            "reseeded Binance feed must reflect new session book 0.0750 (got {px_reseeded})"
        );

        // 2c. Deferred stale recovery on a restarted session (where the snapshot MUST be decoded):
        //     a failing deferred decode must NOT clear staleness (Monte defers `Fresh` until
        //     `complete_deferred_packet`), whereas a succeeding deferred decode commits stale
        //     recovery via `complete_deferred_packet` and restores quoting once the gap hold clears.
        let silence_ns = ((cfg.monte.max_feed_silence_secs.max(1.0) * 1e9).round() as u64) + 5_000_000_000;
        let stale_ts = world.now_unix_ns + silence_ns;
        world.now_unix_ns = stale_ts;
        world.signals.set_clock_unix_ns(world.now_unix_ns);
        assert!(proc.on_tick(&mut world));
        assert!(proc.engine().feed_is_stale(&id));
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
                .is_none()
        );

        let fresh_bad_ts = stale_ts + 1_000_000;
        let fresh_bad_bytes = make_image_sess("sess3", 0, fresh_bad_ts, 0.0800);
        let fresh_bad_preview = recorder_image_preview(&fresh_bad_bytes).unwrap();
        let _ = proc.apply_nats_envelope(
            &mut world,
            fresh_bad_preview,
            Some(b"{corrupt-stale-recovery".to_vec()),
            fresh_bad_ts + 1_000,
        );
        assert!(
            proc.engine().feed_is_stale(&id),
            "corrupt deferred decode must NOT clear stale flag prematurely"
        );
        assert!(proc.engine().feed_is_gapped(&id));

        let fresh_ok_ts = fresh_bad_ts + 1_000_000;
        let fresh_ok_bytes = make_image_sess("sess3", 1, fresh_ok_ts, 0.0825);
        let fresh_ok_preview = recorder_image_preview(&fresh_ok_bytes).unwrap();
        let _ = proc.apply_nats_envelope(
            &mut world,
            fresh_ok_preview,
            Some(fresh_ok_bytes),
            fresh_ok_ts + 1_000,
        );
        assert!(
            !proc.engine().feed_is_stale(&id),
            "completing valid deferred image must commit deferred stale recovery"
        );
        world.now_unix_ns = fresh_bad_ts + gap_hold_ns + 5_000_000;
        world.signals.set_clock_unix_ns(world.now_unix_ns);
        assert!(proc.on_tick(&mut world));
        assert!(proc.engine().feed_is_valid(&id));
        let px_recovered = world
            .signals
            .get_valuation_scoped(None, "bin_mid", t0, Duration::from_secs(5))
            .unwrap();
        assert!(
            (px_recovered - 0.0825).abs() < 1e-6,
            "recovered Binance feed must reflect 0.0825 (got {px_recovered})"
        );

        // 3. Unknown instrument & cross-instrument envelope defense (must not panic!).
        let unknown_env = ParsedEnvelope {
            meta: EnvelopeMeta {
                feed_id: "UNKNOWN.FOO.default".to_owned(),
                exchange: "UNKNOWN".to_owned(),
                instrument: InstrumentId::from("UNKNOWN.FOO"),
                channel: "default".to_owned(),
                market_type: None,
                source_sequence: None,
                publisher_sequence: Some(1),
                publisher_session_id: Some("s".to_owned()),
                event_ts_ns: Some(base_ns),
                received_ts_ns: Some(base_ns),
                normalized_ts_ns: Some(base_ns),
                published_ts_ns: Some(base_ns),
            },
            packet: Some(MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(
                    base_ns,
                    InstrumentId::from("UNKNOWN.FOO"),
                    vec![BookLevel::new(1.0, 1.0)],
                    vec![BookLevel::new(2.0, 1.0)],
                ),
            )])),
        };
        assert_eq!(
            proc.apply_nats_envelope(&mut world, unknown_env, None, base_ns + 70_000_000),
            0
        );

        let mismatched_env = ParsedEnvelope {
            meta: EnvelopeMeta {
                feed_id: "BINANCE.MONUSDTP.default".to_owned(),
                exchange: "BINANCE".to_owned(),
                instrument: id.clone(),
                channel: "default".to_owned(),
                market_type: None,
                source_sequence: None,
                publisher_sequence: Some(3),
                publisher_session_id: Some("sess1".to_owned()),
                event_ts_ns: Some(base_ns + 80_000_000),
                received_ts_ns: Some(base_ns + 80_000_000),
                normalized_ts_ns: Some(base_ns + 80_000_000),
                published_ts_ns: Some(base_ns + 80_000_000),
            },
            packet: Some(MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                BookSnapshot::new(
                    base_ns + 80_000_000,
                    InstrumentId::from("OTHER.INST"),
                    vec![BookLevel::new(1.0, 1.0)],
                    vec![BookLevel::new(2.0, 1.0)],
                ),
            )])),
        };
        assert_eq!(
            proc.apply_nats_envelope(&mut world, mismatched_env, None, base_ns + 80_000_000),
            0
        );
    }

    #[cfg(feature = "nats-market-data")]
    #[test]
    fn plan_expected_subjects_isolate_cross_channel_messages() {
        let mut cfg = quickstart_cfg();
        cfg.monte.tokens[1].monte_valuation_key = Some("btc_mid".to_owned());
        let json = r#"{
            "group": "subject_isolation",
            "feeds": [
                { "instrument": "BINANCE.BTCUSDT" },
                { "instrument": "COINBASE.ETH-USD" },
                { "instrument": "BYBIT.MONUSDT" }
            ],
            "feed_overrides": {
                "COINBASE.ETH-USD": { "channel": "bbo" },
                "BYBIT.MONUSDT": { "subject": "md.custom.mon" }
            },
            "signals": [
                { "id": "Midpoint:btc", "type": "Midpoint", "instrument": "BINANCE.BTCUSDT" },
                { "id": "Midpoint:eth", "type": "Midpoint", "instrument": "COINBASE.ETH-USD" },
                { "id": "Midpoint:mon", "type": "Midpoint", "instrument": "BYBIT.MONUSDT" }
            ],
            "outputs": [
                { "name": "btc_mid", "signal_id": "Midpoint:btc" }
            ],
            "sink": { "type": "stdout" }
        }"#;
        let plan = MontePlan::from_json(&cfg, json, SignalRegistry::with_builtins())
            .unwrap()
            .validate()
            .unwrap();

        let expected = plan.expected_subjects();
        let btc = InstrumentId::from("BINANCE.BTCUSDT");
        let eth = InstrumentId::from("COINBASE.ETH-USD");
        let mon = InstrumentId::from("BYBIT.MONUSDT");
        assert_eq!(
            expected.get(&btc).map(String::as_str),
            Some("md.binance.btcusdt.default")
        );
        assert_eq!(
            expected.get(&eth).map(String::as_str),
            Some("md.coinbase.eth_usd.bbo")
        );
        assert_eq!(expected.get(&mon).map(String::as_str), Some("md.custom.mon"));

        assert!(crate::monte_processor::accepts_expected_subject(
            expected,
            &eth,
            "md.coinbase.eth_usd.bbo"
        ));
        assert!(
            !crate::monte_processor::accepts_expected_subject(
                expected,
                &eth,
                "md.coinbase.eth_usd.default"
            ),
            "wrong channel for an instrument with concrete expected subject must be rejected"
        );
        assert!(crate::monte_processor::accepts_expected_subject(
            expected,
            &mon,
            "md.custom.mon"
        ));
        assert!(!crate::monte_processor::accepts_expected_subject(
            expected,
            &mon,
            "md.bybit.monusdt.default"
        ));
    }

    #[test]
    fn impulse_signal_pre_cleanup_invalidation_heartbeat_and_multi_tick_clock_catchup() {
        use monte_core::Side;
        use monte_feed::TradeUpdate;

        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "trade_qty", "type": "TradeAttrImpulse", "instrument": "COINBASE.MONUSD", "attr": "quantity"},
                {"id": "clk", "type": "TimeClock", "interval_seconds": 1.0},
                {"id": "tick_count", "type": "Accumulator", "input_signal": "clk", "snap_signal": "clk"}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let base_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            base_ns,
        )
        .unwrap();

        let observed_impulses: Arc<std::sync::Mutex<Vec<f64>>> =
            Arc::new(std::sync::Mutex::new(Vec::new()));
        let obs_clone = Arc::clone(&observed_impulses);
        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![
                WatchedOutputSpec {
                    signal_id: SignalId::from("mon_mid"),
                    store_key: "mon_mid".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Valuation,
                    feed_deps: vec![inst.clone()],
                    required: true,
                    max_age: None,
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("trade_qty"),
                    store_key: "trade_qty".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Aux,
                    feed_deps: vec![inst.clone()],
                    required: false,
                    max_age: None,
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("tick_count"),
                    store_key: "tick_count".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Aux,
                    feed_deps: vec![],
                    required: false,
                    max_age: None,
                },
            ],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 60.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(10),
            batch_packet_valuations: Some(false),
            signal_observer: Some(Arc::new(move |_w, id, _idx, snap, _ts| {
                if id.as_str() == "trade_qty"
                    && let Some(v) = snap.value.as_f64()
                {
                    obs_clone.lock().unwrap().push(v);
                }
            })),
            batch_observer: None,
            direct_rx: None,
            wake_armed: Arc::new(AtomicBool::new(false)),
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();

        // 1. Seed book + send a trade update of size 12.5: BOTH watched Aux AND SignalObserver
        //    must observe the pre-`on_after_packet` impulse value `12.5` (not reset `0.0`)!
        let seed_book = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                base_ns,
                inst.clone(),
                vec![BookLevel::new(0.99, 100.0)],
                vec![BookLevel::new(1.01, 100.0)],
            ),
        )]);
        let trade_pkt = MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
            inst.clone(),
            TradeUpdate::new(base_ns + 10_000_000, Side::Buy, 1.00, 12.5),
        )]);
        proc.ingest_and_flush_direct(
            &mut world,
            [
                DirectMarketPacket {
                    packet: seed_book,
                    received_ns: Some(base_ns),
                    stale_override: Some(false),
                },
                DirectMarketPacket {
                    packet: trade_pkt,
                    received_ns: Some(base_ns + 10_000_000),
                    stale_override: Some(false),
                },
            ],
        );
        let aux_impulse = world
            .signals
            .get_aux("trade_qty", t0, Duration::from_secs(5))
            .expect("watched impulse aux must be valid");
        assert!(
            (aux_impulse - 12.5).abs() < 1e-9,
            "watched TradeAttrImpulse must see pre-cleanup 12.5, got {aux_impulse}"
        );
        assert_eq!(
            *observed_impulses.lock().unwrap(),
            vec![12.5],
            "SignalObserver must observe pre-cleanup impulse value 12.5"
        );

        // 2. Deliberate valuation invalidation (e.g. rebasing token multiplier change) MUST NOT
        //    be resurrected by a periodic heartbeat `sync_all` — even across an intervening
        //    invalid write — until a genuine fresh packet arrives!
        let mid_before = world
            .signals
            .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5));
        assert_eq!(mid_before, Some(1.0));
        world
            .signals
            .invalidate_valuation_until_update("mon_mid", t0);
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5))
                .is_none()
        );
        // Simulate an intervening feed-gap invalidation write before heartbeat recovery:
        if let Some(slot) = world.signals.valuation_slot("mon_mid") {
            let _ = world
                .signals
                .set_valuation_slot(slot, 0.0, false, t0, Some(base_ns + 25_000_000));
        }
        proc.sync_all(&mut world, base_ns + 50_000_000);
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5))
                .is_none(),
            "heartbeat sync_all must not resurrect a deliberately invalidated valuation"
        );
        // Genuine fresh book packet clears the hold and restores the valuation!
        let fresh_book = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                base_ns + 100_000_000,
                inst.clone(),
                vec![BookLevel::new(1.04, 100.0)],
                vec![BookLevel::new(1.06, 100.0)],
            ),
        )]);
        proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: fresh_book,
                received_ns: Some(base_ns + 100_000_000),
                stale_override: Some(false),
            }],
        );
        let mid_after = world
            .signals
            .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5))
            .expect("fresh packet must restore valuation");
        assert!((mid_after - 1.05).abs() < 1e-9);

        // 3. Multi-tick clock catchup: jumping forward 3.5 seconds in one step must fire ALL 3
        //    elapsed 1s TimeClock ticks, not just 1!
        let t_jump = t0 + Duration::from_millis(3_500);
        world.now = t_jump;
        world.now_unix_ns = base_ns + 3_500_000_000;
        let jump_book = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
            BookSnapshot::new(
                base_ns + 3_500_000_000,
                inst,
                vec![BookLevel::new(1.04, 100.0)],
                vec![BookLevel::new(1.06, 100.0)],
            ),
        )]);
        proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: jump_book,
                received_ns: Some(base_ns + 3_500_000_000),
                stale_override: Some(false),
            }],
        );
        let ticks = world
            .signals
            .get_aux("tick_count", t_jump, Duration::from_secs(5))
            .expect("tick_count must be valid");
        assert!(
            ticks >= 3.0,
            "multi-tick clock catchup must fire all 3 elapsed 1s ticks, got {ticks}"
        );
    }

    #[test]
    fn explicit_max_feed_silence_secs_overrides_monte_json_stale_age() {
        let json_with_stale = r#"{
            "group": "fair_values",
            "stale_feed_age_seconds": 120.0,
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ],
            "outputs": [
                {"name": "mon_fair_usd", "signal_id": "mon_mid"}
            ],
            "sink": {"type": "nats"}
        }"#;
        let mut cfg = quickstart_cfg();
        cfg.taker.enabled = false;
        cfg.taker.pairs.clear();
        cfg.monte.max_feed_silence_secs = 15.0;

        // Without explicit override, Monte SignalRunnerConfig's stale_feed_age_seconds (120.0) is honored.
        let plan_default =
            MontePlan::from_json(&cfg, json_with_stale, SignalRegistry::with_builtins())
                .unwrap()
                .validate()
                .unwrap();
        let (_, proc_default) = plan_default.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        assert_eq!(proc_default.default_stale_age_secs, Some(120.0));

        // Explicit `.with_max_feed_silence_secs(7.0)` (CLI / builder override) takes precedence!
        let plan_override =
            MontePlan::from_json(&cfg, json_with_stale, SignalRegistry::with_builtins())
                .unwrap()
                .with_max_feed_silence_secs(7.0)
                .validate()
                .unwrap();
        let (_, proc_override) = plan_override.into_processor_config(
            &cfg,
            None,
            None,
            None,
            Arc::new(AtomicBool::new(false)),
        );
        assert_eq!(proc_override.default_stale_age_secs, Some(7.0));
        assert_eq!(proc_override.default_silence_secs, 7.0);
    }

    #[test]
    fn consecutive_identical_impulse_batches_emit_updates_without_observer() {
        use monte_core::Side;
        use monte_feed::TradeUpdate;

        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
                {"id": "trade_qty", "type": "TradeAttrImpulse", "instrument": "COINBASE.MONUSD", "attr": "quantity"}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let base_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            base_ns,
        )
        .unwrap();
        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![
                WatchedOutputSpec {
                    signal_id: SignalId::from("mon_mid"),
                    store_key: "mon_mid".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Valuation,
                    feed_deps: vec![inst.clone()],
                    required: true,
                    max_age: None,
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("trade_qty"),
                    store_key: "trade_qty".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Aux,
                    feed_deps: vec![inst.clone()],
                    required: false,
                    max_age: None,
                },
            ],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 60.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(60),
            batch_packet_valuations: Some(false),
            signal_observer: None, // explicitly NO observer
            batch_observer: None,
            direct_rx: None,
            wake_armed: Arc::new(AtomicBool::new(false)),
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();

        // Seed book.
        proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                    BookSnapshot::new(
                        base_ns,
                        inst.clone(),
                        vec![BookLevel::new(0.99, 100.0)],
                        vec![BookLevel::new(1.01, 100.0)],
                    ),
                )]),
                received_ns: Some(base_ns),
                stale_override: Some(false),
            }],
        );
        let gen0 = world.signals.generation();

        // Batch 1: impulse quantity 12.5 -> must advance generation and report dirty > 0.
        let d1 = proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                    inst.clone(),
                    TradeUpdate::new(base_ns + 10_000_000, Side::Buy, 1.0, 12.5),
                )]),
                received_ns: Some(base_ns + 10_000_000),
                stale_override: Some(false),
            }],
        );
        assert!(d1 > 0);
        let gen1 = world.signals.generation();
        assert!(gen1 > gen0);

        // Batch 2: second independent impulse with IDENTICAL quantity 12.5 -> MUST ALSO advance
        // generation and report dirty > 0 (not suppressed by stale value in world.signals)!
        let d2 = proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::trade_update(
                    inst.clone(),
                    TradeUpdate::new(base_ns + 20_000_000, Side::Buy, 1.0, 12.5),
                )]),
                received_ns: Some(base_ns + 20_000_000),
                stale_override: Some(false),
            }],
        );
        assert!(
            d2 > 0,
            "second identical impulse batch must report dirty > 0 even without SignalObserver"
        );
        let gen2 = world.signals.generation();
        assert!(gen2 > gen1);

        // Batch 3: unrelated identical book snapshot -> persistent Midpoint deduplicates (dirty == 0).
        let d3 = proc.ingest_and_flush_direct(
            &mut world,
            [DirectMarketPacket {
                packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(
                    BookSnapshot::new(
                        base_ns + 30_000_000,
                        inst,
                        vec![BookLevel::new(0.99, 100.0)],
                        vec![BookLevel::new(1.01, 100.0)],
                    ),
                )]),
                received_ns: Some(base_ns + 30_000_000),
                stale_override: Some(false),
            }],
        );
        assert_eq!(d3, 0, "persistent identical book snapshot must stay deduplicated");
        assert_eq!(world.signals.generation(), gen2);
    }

    #[cfg(feature = "nats-market-data")]
    #[test]
    fn high_priority_disconnect_fences_older_queued_normal_envelopes() {
        use crate::monte_processor::MonteInbound;
        use carlo_bot::runtime::InlineEventProcessor;
        use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};

        let strat_json = r#"{
            "feeds": [{"instrument": "COINBASE.MONUSD"}],
            "signals": [
                {"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}
            ]
        }"#;
        let loaded = load_monte_config(strat_json).unwrap();
        let cfg = quickstart_cfg();
        let t0 = Instant::now();
        let base_ns = 1_750_000_000_000_000_000u64;
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            base_ns,
        )
        .unwrap();
        let inst = InstrumentId::from("COINBASE.MONUSD");
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments: vec![inst.clone()],
            watched_outputs: vec![WatchedOutputSpec {
                signal_id: SignalId::from("mon_mid"),
                store_key: "mon_mid".to_owned(),
                alias_keys: vec![],
                role: WatchedRole::Valuation,
                feed_deps: vec![inst.clone()],
                required: true,
                max_age: None,
            }],
            per_instrument_silence_secs: BTreeMap::new(),
            feed_overrides: BTreeMap::new(),
            default_max_book_depth_bps: None,
            default_stale_age_secs: None,
            default_silence_secs: 60.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(60),
            batch_packet_valuations: Some(false),
            signal_observer: None,
            batch_observer: None,
            direct_rx: None,
            wake_armed: Arc::new(AtomicBool::new(false)),
        };
        let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world).unwrap();

        let make_env = |seq: u64, mid: f64, ts_ns: u64| ParsedEnvelope {
            meta: EnvelopeMeta {
                feed_id: "COINBASE.MONUSD.default".to_owned(),
                exchange: "COINBASE".to_owned(),
                instrument: inst.clone(),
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
                    inst.clone(),
                    vec![BookLevel::new(mid - 0.001, 100.0)],
                    vec![BookLevel::new(mid + 0.001, 100.0)],
                ),
            )])),
        };

        let (tx, mut rx) = event_channel(16);
        // 1. Valid book snapshot (gen 1) enters normal lane.
        assert!(tx.try_send(Event::Custom(Box::new(MonteInbound::Envelope {
            generation: 1,
            env: make_env(1, 0.09, base_ns),
            deferred_payload: None,
            received_ns: base_ns,
        }))));
        // 2. Disconnect bumps generation to 2 on high-priority lane (overtaking the normal lane!).
        assert!(tx.send_high(Event::Custom(Box::new(MonteInbound::Disconnected {
            generation: 2,
        }))));

        // Drain via EventReceiver: Disconnected arrives FIRST, then the older gen-1 snapshot.
        while let Ok(ev) = rx.try_recv() {
            let _ = proc.preprocess(&mut world, ev);
        }
        assert!(
            world
                .signals
                .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5))
                .is_none(),
            "older gen-1 envelope must not undo high-priority gen-2 Disconnected"
        );

        // 3. A post-reconnect gen-2 snapshot cleanly restores the valuation.
        let _ = proc.preprocess(
            &mut world,
            Event::Custom(Box::new(MonteInbound::Envelope {
                generation: 2,
                env: make_env(2, 0.11, base_ns + 10_000_000),
                deferred_payload: None,
                received_ns: base_ns + 10_000_000,
            })),
        );
        let restored = world
            .signals
            .get_valuation_scoped(None, "mon_mid", t0, Duration::from_secs(5))
            .expect("gen-2 envelope after reconnect must restore valuation");
        assert!((restored - 0.11).abs() < 1e-9);
    }
}
