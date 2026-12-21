//! Inline Monte `MarketDataEngine` + `SignalGraph` runner executing **directly on Carlo Core's
//! single pinned OS thread** (`carlo-inprocess`).
//!
//! Downstream crates with custom Rust Monte `Signal` types, custom strategies, or direct
//! in-process CEX WebSocket feeds call [`InProcessApp`] instead of forking:
//! - Monte's `!Send` `MarketDataEngine` + `VenueEventLoop` live directly inside Core's OS thread
//!   with zero seqlocks, zero locks, and zero cross-thread signal hops.
//! - Supports `runtime.json` (`RuntimeConfig`), `strategy.json` (`StrategyConfig`), and
//!   `valuation.json` (`monte.fitting.save_signal()` output).
//! - Supports `--doctor` diagnostics for BOTH NATS-fed and direct-only feeds (via
//!   [`InProcessApp::with_feed_starter`]).

mod feed_guard;
mod monte_processor;

pub use monte_processor::{
    BatchFlushObserver, DirectMarketPacket, DirectPacketSender, SignalObserver, WatchedRole,
};

use anyhow::{Context, Result, anyhow, bail};
use carlo_bot::protocol::Event;
use carlo_bot::runtime::{
    EventSender, InlineEventProcessor, RuntimeBuilder, RuntimeContext, event_channel,
};
use carlo_bot::signals::{scoped_key, unix_now_ns};
use carlo_bot::strategy::{StandardStrategy, Strategy};
use carlo_bot::world::WorldState;
use carlo_bot::{load_config_for_run, load_dotenv_file};
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::config::{BotConfig, ShadowMode};
use clap::Parser;
use monte_config::{FeedConfig, OnchainBlocks, RuntimeConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use monte_market_data::live_consume::market_data_subject_for_instrument;
use monte_signals::{BuildError, SignalGraph, SignalRegistry};
use monte_processor::{
    MonteProcessorConfig, MonteSignalProcessor, WatchedOutputSpec, spawn_monte_nats_reader,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::info;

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

/// Clean builder launching Carlo with Monte's `MarketDataEngine` + `SignalGraph` inline on Core's
/// pinned OS thread.
pub struct InProcessApp<S: Strategy> {
    registry: SignalRegistry,
    strategy_factory: StrategyFactory<S>,
    customize_runtime: Option<RuntimeCustomizer<S>>,
    feed_starters: Vec<FeedStarterHook>,
    extra_watched_signals: Vec<SignalId>,
    signal_observer: Option<SignalObserver>,
    batch_observer: Option<BatchFlushObserver>,
    disable_nats_market_data: bool,
    disable_control_nats: bool,
}

impl InProcessApp<StandardStrategy> {
    /// Starts with Monte's `registry` and Carlo's default [`StandardStrategy`].
    pub fn standard(registry: SignalRegistry) -> Self {
        Self::with_strategy(registry, |cfg, _| Ok(StandardStrategy::defaults(cfg)))
    }
}

impl<S: Strategy> InProcessApp<S> {
    /// Starts with Monte's `registry` and a custom [`Strategy`] factory built on Core's OS thread.
    pub fn with_strategy<F>(registry: SignalRegistry, factory: F) -> Self
    where
        F: FnOnce(&BotConfig, ShadowMode) -> Result<S> + Send + 'static,
    {
        Self {
            registry,
            strategy_factory: Box::new(factory),
            customize_runtime: None,
            feed_starters: Vec::new(),
            extra_watched_signals: Vec::new(),
            signal_observer: None,
            batch_observer: None,
            disable_nats_market_data: false,
            disable_control_nats: false,
        }
    }

    /// Customizes the underlying [`RuntimeBuilder`] (e.g. `.with_chain_feed(...)`,
    /// `.with_transport(...)`, `.with_capital_manager(...)`, `.with_telemetry(...)`,
    /// `.with_effect_handler(...)`).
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

    /// Exports additional `SignalGraph` signals into `WorldState.signals` as O(1) auxiliary slots
    /// (accepting `0.0` and negative finite values).
    pub fn with_extra_watched_signals(
        mut self,
        signals: impl IntoIterator<Item = impl Into<SignalId>>,
    ) -> Self {
        self.extra_watched_signals
            .extend(signals.into_iter().map(Into::into));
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

    /// Parses standard `carlo-inprocess` CLI arguments and runs `--doctor` or live/shadow mode.
    pub fn run_cli<I, T>(self, args: I) -> Result<()>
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
        let cfg = load_config_for_run(&cli.config, effective_shadow)?;
        let shadow_mode = cli.shadow_mode.unwrap_or(cfg.shadow.mode);

        let monte_path = cli
            .monte_strategy
            .or_else(|| cfg.monte.monte_strategy_json.as_ref().map(PathBuf::from))
            .ok_or_else(|| {
                anyhow!("missing Monte config path: pass --monte-strategy or set [monte].monte_strategy_json")
            })?;
        let raw_json = std::fs::read_to_string(&monte_path)
            .with_context(|| format!("failed reading Monte JSON {}", monte_path.display()))?;
        let loaded = load_monte_config(&raw_json)?;
        let feed_instruments = extract_feed_instruments(&loaded.strategy);

        // Pre-build a throwaway SignalGraph on the startup thread to validate config and resolve
        // exact transitive signal -> feed dependencies before launching Core.
        let temp_graph = SignalGraph::from_configs(&loaded.strategy.signals, &self.registry)
            .map_err(|e| anyhow!("invalid Monte SignalGraph: {e:?}"))?;
        let feed_deps_map = compute_signal_feed_dependencies(
            &loaded.strategy.signals,
            &feed_instruments,
            &temp_graph,
            &self.registry,
        );
        drop(temp_graph);

        let watched_outputs = build_watched_specs(
            &cfg,
            &feed_deps_map,
            &feed_instruments,
            &self.extra_watched_signals,
        );
        let n_val = watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::Valuation)
            .count();
        let n_rate = watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::MarketRate)
            .count();
        let n_aux = watched_outputs
            .iter()
            .filter(|o| o.role == WatchedRole::Aux)
            .count();

        let channel = cli.channel.unwrap_or_else(|| match loaded.onchain_blocks {
            Some(OnchainBlocks::Proposed) => "proposed".to_owned(),
            _ => "default".to_owned(),
        });
        let nats_subjects: Vec<String> = feed_instruments
            .iter()
            .map(|inst| market_data_subject_for_instrument(inst, &channel))
            .collect();
        let default_silence = cli
            .max_feed_silence_secs
            .unwrap_or(cfg.monte.max_feed_silence_secs);
        let pin_cpu = cli.pin_cpu.or(cfg.runtime.pin_cpu);
        let busy_poll = cli.busy_poll || cfg.runtime.busy_poll;

        info!(
            source = loaded.source_kind,
            feeds = feed_instruments.len(),
            valuations = n_val,
            rates = n_rate,
            aux = n_aux,
            channel = %channel,
            nats_enabled = !self.disable_nats_market_data,
            "configured inline Monte SignalGraph"
        );

        let (direct_tx, direct_rx) = crossbeam_channel::bounded::<DirectMarketPacket>(
            cfg.runtime.event_queue_capacity.max(256),
        );
        let wake_armed = Arc::new(AtomicBool::new(false));
        let proc_cfg = MonteProcessorConfig {
            strategy: loaded.strategy,
            registry: self.registry,
            feed_instruments: feed_instruments.clone(),
            watched_outputs,
            per_instrument_silence_secs: loaded.max_feed_silence_seconds,
            default_silence_secs: default_silence,
            gap_hold_ns: cfg.runtime.feed_gap_hold_ms.saturating_mul(1_000_000),
            fresh_feed_age_ns: cfg.runtime.fresh_feed_age_ms.saturating_mul(1_000_000),
            heartbeat_interval: Duration::from_millis(cfg.runtime.valuation_heartbeat_ms),
            signal_observer: self.signal_observer,
            batch_observer: self.batch_observer,
            direct_rx: Some(direct_rx),
            wake_armed: Arc::clone(&wake_armed),
        };

        if cli.doctor {
            return run_inprocess_doctor(
                cfg,
                proc_cfg,
                direct_tx,
                wake_armed,
                nats_subjects,
                self.disable_nats_market_data,
                busy_poll,
                Duration::from_secs(cli.listen_secs.max(1)),
                self.feed_starters,
            );
        }

        let stop_nats = Arc::new(AtomicBool::new(false));
        let stop_nats_c = Arc::clone(&stop_nats);
        let disable_nats_md = self.disable_nats_market_data;
        let nats_addr = cfg.monte.nats_addr.clone();
        let feed_starters = self.feed_starters;
        let cfg_for_hook = cfg.clone();

        let mut builder = RuntimeBuilder::with_strategy_factory(
            cfg,
            shadow_mode,
            self.strategy_factory,
        )
        .with_accept_nats_valuations(false)
        .with_disable_nats_listener(self.disable_control_nats)
        .with_pin_cpu(pin_cpu)
        .with_busy_poll(Some(busy_poll))
        .with_inline_processor(move |world| {
            let proc = MonteSignalProcessor::build(proc_cfg, world)?;
            Ok(Box::new(proc) as Box<dyn InlineEventProcessor>)
        })
        .with_on_started_ctx(move |ctx| {
            if !disable_nats_md && !nats_subjects.is_empty() {
                let _ = spawn_monte_nats_reader(
                    nats_addr,
                    nats_subjects,
                    busy_poll,
                    ctx.event_tx.clone(),
                    stop_nats_c,
                );
            }
            if !feed_starters.is_empty() {
                let handles = FeedHandles {
                    direct_packets: DirectPacketSender::from_parts(
                        direct_tx,
                        ctx.event_tx.clone(),
                        wake_armed,
                    ),
                    events: ctx.event_tx.clone(),
                    runtime: Some(ctx),
                };
                for starter in feed_starters {
                    starter(&cfg_for_hook, &handles)?;
                }
            }
            Ok(())
        });

        if let Some(customizer) = self.customize_runtime {
            builder = customizer(builder)?;
        }

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()?;
        let res = rt.block_on(async move {
            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            builder.run(rx).await
        });
        stop_nats.store(true, Ordering::Release);
        res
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

#[allow(clippy::too_many_arguments)]
fn run_inprocess_doctor(
    cfg: BotConfig,
    proc_cfg: MonteProcessorConfig,
    direct_tx: crossbeam_channel::Sender<DirectMarketPacket>,
    wake_armed: Arc<AtomicBool>,
    nats_subjects: Vec<String>,
    disable_nats: bool,
    busy_poll: bool,
    listen_dur: Duration,
    feed_starters: Vec<FeedStarterHook>,
) -> Result<()> {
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
    let mut proc = MonteSignalProcessor::build(proc_cfg, &mut world)?;
    let max_coalesce = cfg.runtime.max_signal_coalesce.max(1);

    let nats_handle = if !disable_nats && !nats_subjects.is_empty() {
        Some(spawn_monte_nats_reader(
            cfg.monte.nats_addr.clone(),
            nats_subjects,
            busy_poll,
            ev_tx.clone(),
            Arc::clone(&stop),
        ))
    } else {
        None
    };
    if !feed_starters.is_empty() {
        let handles = FeedHandles {
            direct_packets: DirectPacketSender::from_parts(direct_tx, ev_tx.clone(), wake_armed),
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
        if proc.poll_direct(&mut world, max_coalesce).consumed > 0 {
            continue;
        }
        proc.arm_wake(true);
        if proc.poll_direct(&mut world, max_coalesce).consumed > 0 {
            proc.arm_wake(false);
            continue;
        }
        let rem = deadline.saturating_duration_since(Instant::now());
        let recv_res = ev_rx.recv_timeout(rem.min(Duration::from_millis(50)));
        proc.arm_wake(false);
        match recv_res {
            Ok(Event::Wake) => {}
            Ok(ev) => {
                world.now = Instant::now();
                world.now_unix_ns = unix_now_ns();
                let _ = proc.preprocess(&mut world, ev);
            }
            Err(_) => {
                world.now = Instant::now();
                world.now_unix_ns = unix_now_ns();
                let _ = proc.on_tick(&mut world);
            }
        }
    }
    stop.store(true, Ordering::Release);
    if let Some(h) = nats_handle {
        let _ = h.join();
    }

    let now = Instant::now();
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let mut missing = 0usize;
    println!("=== Carlo In-Process Signal Doctor ({:.1}s) ===", listen_dur.as_secs_f64());
    for inst in proc.feed_instruments() {
        let valid = proc.feed_is_valid(inst);
        println!("  feed {:<28} valid={valid}", inst.as_str());
        if !valid {
            missing += 1;
        }
    }
    for tok in &cfg.monte.tokens {
        if let Some(fixed) = tok.fixed_price_usd {
            println!("  valuation {:<12} FIXED ${fixed:.6}", tok.symbol);
        } else if let Some(key) = tok.monte_valuation_key.as_deref() {
            match world
                .signals
                .get_valuation_scoped(tok.monte_strategy_id.as_deref(), key, now, max_age)
            {
                Some(px) => println!("  valuation {:<12} '{}' = ${px:.6} [OK]", tok.symbol, key),
                None => {
                    println!("  valuation {:<12} '{}' = MISSING/STALE", tok.symbol, key);
                    missing += 1;
                }
            }
        }
    }
    if missing > 0 {
        bail!("in-process doctor reported {missing} unseeded feed(s)/signal(s)");
    }
    Ok(())
}

fn build_watched_specs(
    cfg: &BotConfig,
    feed_deps_map: &HashMap<SignalId, Vec<InstrumentId>>,
    all_feeds: &[InstrumentId],
    extra_aux: &[SignalId],
) -> Vec<WatchedOutputSpec> {
    let mut outputs = Vec::new();
    for tok in &cfg.monte.tokens {
        if tok.fixed_price_usd.is_some() {
            continue;
        }
        if let Some(key) = tok.monte_valuation_key.as_deref() {
            let sid = SignalId::from(key);
            let deps = feed_deps_map
                .get(&sid)
                .cloned()
                .unwrap_or_else(|| all_feeds.to_vec());
            outputs.push(WatchedOutputSpec {
                signal_id: sid,
                store_key: scoped_key(tok.monte_strategy_id.as_deref(), key),
                alias_keys: Vec::new(),
                role: WatchedRole::Valuation,
                feed_deps: deps,
            });
        }
    }

    let mut seen_rates = HashSet::new();
    if cfg.taker.enabled {
        for pair in &cfg.taker.pairs {
            for maybe_key in [
                pair.monte_market_rate_key.as_deref(),
                pair.monte_onchain_price_in_key.as_deref(),
                pair.monte_onchain_price_out_key.as_deref(),
            ] {
                if let Some(k) = maybe_key.filter(|s| !s.trim().is_empty())
                    && seen_rates.insert(k.to_owned())
                {
                    let sid = SignalId::from(k);
                    let deps = feed_deps_map
                        .get(&sid)
                        .cloned()
                        .unwrap_or_else(|| all_feeds.to_vec());
                    outputs.push(WatchedOutputSpec {
                        signal_id: sid,
                        store_key: k.to_owned(),
                        alias_keys: Vec::new(),
                        role: WatchedRole::MarketRate,
                        feed_deps: deps,
                    });
                }
            }
        }
    }

    let mut seen_aux = HashSet::new();
    for sid in extra_aux {
        if seen_aux.insert(sid.as_str().to_owned()) {
            let deps = feed_deps_map
                .get(sid)
                .cloned()
                .unwrap_or_else(|| all_feeds.to_vec());
            outputs.push(WatchedOutputSpec {
                signal_id: sid.clone(),
                store_key: sid.as_str().to_owned(),
                alias_keys: Vec::new(),
                role: WatchedRole::Aux,
                feed_deps: deps,
            });
        }
    }

    outputs
}

#[derive(Clone, Debug)]
struct LoadedMonteConfig {
    strategy: StrategyConfig,
    source_kind: &'static str,
    onchain_blocks: Option<OnchainBlocks>,
    max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
}

fn load_monte_config(raw: &str) -> Result<LoadedMonteConfig> {
    let mut val: Value = serde_json::from_str(raw).context("invalid JSON in Monte config file")?;
    let obj = val
        .as_object_mut()
        .ok_or_else(|| anyhow!("Monte config JSON root must be an object"))?;

    if obj.contains_key("strategy") {
        if let Some(strat_obj) = obj.get_mut("strategy").and_then(Value::as_object_mut)
            && !strat_obj.contains_key("pnl_monitor_params")
        {
            strat_obj.insert(
                "pnl_monitor_params".to_owned(),
                Value::Object(serde_json::Map::new()),
            );
        }
        let rt: RuntimeConfig =
            serde_json::from_value(val).context("failed to parse Monte RuntimeConfig JSON")?;
        return Ok(LoadedMonteConfig {
            strategy: rt.strategy,
            source_kind: "RuntimeConfig",
            onchain_blocks: Some(rt.onchain_blocks),
            max_feed_silence_seconds: rt.max_feed_silence_seconds,
        });
    }

    if (obj.contains_key("valuation_id") || obj.contains_key("valuation_signal_id"))
        && !obj.contains_key("feeds")
    {
        let signals_val = obj
            .get("signals")
            .cloned()
            .ok_or_else(|| anyhow!("valuation JSON is missing `signals` array"))?;
        let signals: Vec<SignalConfig> = serde_json::from_value(signals_val)
            .context("failed to parse `signals` in valuation JSON")?;
        let feeds = synthesize_feeds_from_signals(&signals);
        let strategy: StrategyConfig = serde_json::from_value(serde_json::json!({
            "pnl_monitor_params": {},
            "feeds": feeds.iter().map(|f| Value::Object(f.params.clone())).collect::<Vec<_>>(),
            "signals": obj.get("signals").cloned().unwrap_or(Value::Array(vec![])),
        }))
        .context("failed to build StrategyConfig from valuation JSON")?;
        return Ok(LoadedMonteConfig {
            strategy,
            source_kind: "ValuationSignal",
            onchain_blocks: None,
            max_feed_silence_seconds: BTreeMap::new(),
        });
    }

    if !obj.contains_key("pnl_monitor_params") {
        obj.insert(
            "pnl_monitor_params".to_owned(),
            Value::Object(serde_json::Map::new()),
        );
    }
    let mut strategy: StrategyConfig =
        serde_json::from_value(val).context("failed to parse Monte StrategyConfig JSON")?;
    if strategy.feeds.is_empty() && !strategy.signals.is_empty() {
        strategy.feeds = synthesize_feeds_from_signals(&strategy.signals);
    }
    Ok(LoadedMonteConfig {
        strategy,
        source_kind: "StrategyConfig",
        onchain_blocks: None,
        max_feed_silence_seconds: BTreeMap::new(),
    })
}

fn synthesize_feeds_from_signals(signals: &[SignalConfig]) -> Vec<FeedConfig> {
    let mut seen = BTreeSet::new();
    let mut feeds = Vec::new();
    for sig in signals {
        if let Some(inst) = sig.params.get("instrument").and_then(|v| v.as_str())
            && !inst.trim().is_empty()
            && seen.insert(inst.to_owned())
        {
            let mut params = serde_json::Map::new();
            params.insert("instrument".to_owned(), Value::String(inst.to_owned()));
            feeds.push(FeedConfig { params });
        }
    }
    feeds
}

fn extract_feed_instruments(strategy_cfg: &StrategyConfig) -> Vec<InstrumentId> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for feed in &strategy_cfg.feeds {
        if let Some(inst_str) = feed.params.get("instrument").and_then(|v| v.as_str()) {
            let inst = InstrumentId::from(inst_str);
            if seen.insert(inst.clone()) {
                out.push(inst);
            }
        }
    }
    out
}

fn compute_signal_feed_dependencies(
    signals: &[SignalConfig],
    feed_instruments: &[InstrumentId],
    signal_graph: &SignalGraph,
    registry: &SignalRegistry,
) -> HashMap<SignalId, Vec<InstrumentId>> {
    let feed_set: HashSet<&str> = feed_instruments.iter().map(|i| i.as_str()).collect();
    let sig_set: HashSet<&str> = signals
        .iter()
        .filter_map(|s| s.id.as_ref().map(|id| id.as_str()))
        .collect();
    let cfg_by_id: HashMap<SignalId, &SignalConfig> = signals
        .iter()
        .filter_map(|s| s.id.clone().map(|id| (id, s)))
        .collect();

    let mut direct_feeds: HashMap<SignalId, BTreeSet<InstrumentId>> = HashMap::new();
    let mut direct_sigs: HashMap<SignalId, BTreeSet<SignalId>> = HashMap::new();
    let mut sig_types: HashMap<SignalId, String> = HashMap::new();
    let mut fallback_all_feeds: HashSet<SignalId> = HashSet::new();

    for inst in feed_instruments {
        let subs = signal_graph.feed_subscriptions(inst);
        for sig_id in subs
            .book_update_subscribers()
            .iter()
            .chain(subs.trade_update_subscribers().iter())
        {
            direct_feeds
                .entry(sig_id.clone())
                .or_default()
                .insert(inst.clone());
        }
    }

    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        if let Some(st) = sig.signal_type.as_deref() {
            sig_types.insert(id.clone(), st.to_owned());
        }
        let mut feeds = direct_feeds.remove(&id).unwrap_or_default();
        let mut deps = Vec::new();
        collect_json_refs(
            &Value::Object(sig.params.clone()),
            &feed_set,
            &sig_set,
            &id,
            &mut feeds,
            &mut deps,
        );
        direct_feeds.insert(id.clone(), feeds);
        direct_sigs.entry(id).or_default().extend(deps);
    }

    let builtin_types: HashSet<String> = SignalRegistry::with_builtins()
        .signal_types()
        .map(str::to_owned)
        .collect();
    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        let is_custom = sig
            .signal_type
            .as_deref()
            .is_none_or(|st| !builtin_types.contains(st));
        if !is_custom {
            continue;
        }
        let mut included: BTreeSet<SignalId> = BTreeSet::new();
        let mut seed_stack = vec![id.clone()];
        while let Some(cur) = seed_stack.pop() {
            if !included.insert(cur.clone()) {
                continue;
            }
            if let Some(ds) = direct_sigs.get(&cur) {
                for d in ds {
                    if cfg_by_id.contains_key(d) && !included.contains(d) {
                        seed_stack.push(d.clone());
                    }
                }
            }
        }
        let max_iters = signals.len().saturating_add(1);
        let mut resolved_cleanly = false;
        for _ in 0..max_iters {
            let subset: Vec<SignalConfig> = included
                .iter()
                .filter_map(|sid| cfg_by_id.get(sid).map(|c| (*c).clone()))
                .collect();
            match SignalGraph::from_configs(&subset, registry) {
                Ok(_) => {
                    resolved_cleanly = true;
                    break;
                }
                Err(BuildError::UnknownDependency { signal, dependency }) => {
                    direct_sigs
                        .entry(signal)
                        .or_default()
                        .insert(dependency.clone());
                    if !cfg_by_id.contains_key(&dependency) || !included.insert(dependency) {
                        break;
                    }
                }
                Err(_) => break,
            }
        }
        if !resolved_cleanly {
            fallback_all_feeds.insert(id);
        }
    }

    let mut resolved = HashMap::new();
    for sig in signals {
        let Some(id) = sig.id.clone() else { continue };
        let mut visited_sigs: HashSet<SignalId> = HashSet::new();
        let mut stack = vec![id.clone()];
        let mut feeds: BTreeSet<InstrumentId> = BTreeSet::new();
        let mut force_all = false;
        while let Some(cur) = stack.pop() {
            if !visited_sigs.insert(cur.clone()) {
                continue;
            }
            if fallback_all_feeds.contains(&cur) {
                force_all = true;
                break;
            }
            if let Some(f) = direct_feeds.get(&cur) {
                feeds.extend(f.iter().cloned());
            }
            if let Some(ds) = direct_sigs.get(&cur) {
                for dep in ds {
                    if !visited_sigs.contains(dep) {
                        stack.push(dep.clone());
                    }
                }
            }
        }
        let is_constant = sig_types
            .get(&id)
            .is_some_and(|t| t.eq_ignore_ascii_case("Constant"));
        let final_feeds = if force_all || (feeds.is_empty() && !is_constant) {
            feed_instruments.to_vec()
        } else {
            feeds.into_iter().collect()
        };
        resolved.insert(id, final_feeds);
    }
    resolved
}

fn collect_json_refs(
    val: &Value,
    feed_set: &HashSet<&str>,
    sig_set: &HashSet<&str>,
    self_id: &SignalId,
    out_feeds: &mut BTreeSet<InstrumentId>,
    out_sigs: &mut Vec<SignalId>,
) {
    match val {
        Value::String(s) => {
            if feed_set.contains(s.as_str()) {
                out_feeds.insert(InstrumentId::from(s.as_str()));
            }
            if sig_set.contains(s.as_str()) && s.as_str() != self_id.as_str() {
                out_sigs.push(SignalId::from(s.as_str()));
            }
            for token in
                s.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-'))
            {
                if token.is_empty() || token == s {
                    continue;
                }
                if feed_set.contains(token) {
                    out_feeds.insert(InstrumentId::from(token));
                }
                if sig_set.contains(token) && token != self_id.as_str() {
                    out_sigs.push(SignalId::from(token));
                }
            }
        }
        Value::Array(arr) => {
            for item in arr {
                collect_json_refs(item, feed_set, sig_set, self_id, out_feeds, out_sigs);
            }
        }
        Value::Object(map) => {
            for (k, v) in map {
                if feed_set.contains(k.as_str()) {
                    out_feeds.insert(InstrumentId::from(k.as_str()));
                }
                if sig_set.contains(k.as_str()) && k.as_str() != self_id.as_str() {
                    out_sigs.push(SignalId::from(k.as_str()));
                }
                collect_json_refs(v, feed_set, sig_set, self_id, out_feeds, out_sigs);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use carlo_core::config::BotConfig;
    use monte_core::BookLevel;
    use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};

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
            "valuation_id": "mon_mid",
            "signals": [{"id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD"}]
        }"#;
        let loaded_v = load_monte_config(val_json).unwrap();
        assert_eq!(loaded_v.source_kind, "ValuationSignal");
        assert_eq!(loaded_v.strategy.feeds.len(), 1);

        let example_path = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/monte_signals.example.json"
        ));
        let example_raw = std::fs::read_to_string(example_path).unwrap();
        let example = load_monte_config(&example_raw).unwrap();
        assert_eq!(example.source_kind, "StrategyConfig");
        assert_eq!(example.strategy.feeds.len(), 3);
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
        let cfg = BotConfig::load_with_options(
            Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/quickstart.toml")),
            true,
        )
        .unwrap();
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
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("const_val"),
                    store_key: "const_val".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Valuation,
                    feed_deps: vec![],
                },
                WatchedOutputSpec {
                    signal_id: SignalId::from("neg_aux"),
                    store_key: "neg_aux".to_owned(),
                    alias_keys: vec![],
                    role: WatchedRole::Aux,
                    feed_deps: vec![],
                },
            ],
            per_instrument_silence_secs: BTreeMap::new(),
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_millis(50),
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

        // Drive continuous busy packets through the zero-alloc direct ring past the 50ms heartbeat;
        // quiet constant valuation & negative aux signal must stay fresh with ZERO expiry!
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
        let cfg = BotConfig::load_with_options(
            Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/quickstart.toml")),
            true,
        )
        .unwrap();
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
            }],
            per_instrument_silence_secs: BTreeMap::new(),
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(10),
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
        // Reset startup sync_all counter before testing micro-batch coalescing.
        world.extensions.get_mut::<ObservedStats>().unwrap().batch_flushes = 0;

        // Arm wake before pushing burst -> exactly ONE Event::Wake must be sent!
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
        assert!(ev_rx.try_recv().is_err(), "burst must coalesce to at most one Event::Wake");

        // ONE poll_direct drains all 10 packets and flushes ONCE into WorldState & extensions!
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
        assert_eq!(stats.batch_flushes, 1, "10 packets must coalesce into 1 batch flush");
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
        let cfg = BotConfig::load_with_options(
            Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/../../config/quickstart.toml")),
            true,
        )
        .unwrap();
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
            }],
            per_instrument_silence_secs: BTreeMap::new(),
            default_silence_secs: 10.0,
            gap_hold_ns: 10_000_000_000,
            fresh_feed_age_ns: 2_000_000_000,
            heartbeat_interval: Duration::from_secs(10),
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

        // Seed initial price 1.00.
        push_px(1.00, now_ns + 1);
        let seed_res = proc.poll_direct(&mut world, 64);
        assert_eq!(seed_res.consumed, 1);
        assert!(seed_res.dirty > 0);

        // Queue 128 unchanged packets followed by 1 genuine price move to 1.25.
        for i in 1..=128u64 {
            push_px(1.00, now_ns + 100 + i);
        }
        push_px(1.25, now_ns + 500);

        // With max_coalesce = 64, polls 1 and 2 MUST report consumed == 64 (even with dirty == 0)
        // so Core's loop does not park while packet #129 is still queued!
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
}
