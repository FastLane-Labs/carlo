//! In-process Monte `MarketDataEngine` + `SignalGraph` + PropAMM publisher.
//!
//! This crate is both the `monte-prop-amm-inprocess` binary and a library. A downstream crate
//! with its own Monte signals or its own [`BotModules`] calls [`run_cli_with_extension`] (or
//! [`run_cli_with_inprocess_extension`] for lock-free [`InProcessHandles`], auxiliary signals,
//! inline [`SignalObserver`] hooks, and direct in-process [`DirectPacketSender`] ingestion) from a
//! small `main` of its own instead of forking this one (see `examples/custom_signal.rs`).
//!
//! Runs Monte's exact `MarketDataEngine`, `SignalGraph`, and `VenueEventLoop` directly inside the
//! PropAMM publisher process on a dedicated (optionally CPU-pinned and busy-polled) market-data
//! OS thread, enforcing Monte's live feed validity and clock rules:
//! - Constructs `MarketDataEngine` and `EventLoopClockConfig` inside their owning
//!   thread (`Box<dyn Signal>` is `!Send`), propagating startup errors back.
//! - Subscribes to Monte's live NATS market-data subjects for all feeds in `StrategyConfig.feeds`
//!   and/or ingests packets directly in-process via [`DirectPacketSender`] (zero NATS hop).
//! - Pre-resolves every watched signal into O(1) `SignalGraph` indices and cache-line-aligned
//!   lock-free atomic seqlock slots (`ValuationSlot` / `AuxSignalSlot`), syncing ONLY dirty
//!   signals per packet with zero hot-path locks or allocations.
//! - Enforces Monte's live feed-validity checks on every envelope:
//!   * Publisher sequence gap detection & 10s gap holds (`set_feed_gapped`)
//!   * Publisher session-change reseeding & dropping redundant recorder snapshots once seeded
//!   * Packet wall-clock staleness (`age_ns > stale_feed_age_ns`, recovering only under `2s`)
//!   * Per-feed silence detection ignoring repeated off-chain minute-image timestamps
//!   * Per-signal transitive feed-validity gating (`engine.feed_is_valid`: seeded, fresh, ungapped, uncrossed)
//! - Drives Monte's `VenueEventLoop::live` clocks (`on_time_clock` + `on_time_clock_cleanup`) so
//!   `TimeClock`-driven signals (e.g. EMAs) tick and become valid.
//! - Refreshes valid watched valuations on a 250ms heartbeat so quiet prices on healthy live feeds
//!   stay fresh while dead/stale/unseeded feeds invalidate dependent signals immediately.
//! - Respects per-token `monte_strategy_id` scoping when writing into `ValuationStore`.

mod engine_loop;
mod feed_guard;

pub use engine_loop::{
    BatchFlushObserver, DirectMarketPacket, DirectPacketSender, SignalObserver,
};

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use engine_loop::{EngineThreadParams, direct_packet_channel, run_engine_thread};
use monte_config::{FeedConfig, OnchainBlocks, RuntimeConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use monte_market_data::live_consume::market_data_subject_for_instrument;
use monte_signals::{BuildError, SignalGraph, SignalRegistry};
use prop_amm_bot::BotModules;
use prop_amm_bot::load_dotenv_file;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{
    AuxSignalStore, MarketRateStore, OffchainShortStore, ValuationStore, scoped_key,
};
use prop_amm_bot::taker::resolve_pair_market_rate;
use prop_amm_core::config::{BotConfig, ShadowMode};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tracing::{info, warn};

const DEFAULT_DIRECT_PACKET_CAPACITY: usize = 4096;

/// Live shared stores and zero-hop packet injection handle handed to downstream `build_modules`
/// closures via [`InProcessExtension`] / [`run_cli_with_inprocess_extension`].
#[derive(Clone)]
pub struct InProcessHandles {
    /// Positive USD valuation store (supports pre-resolved lock-free `register_slot` + `update_side_control`).
    pub valuations: ValuationStore,
    /// Offchain hedge / short positions store.
    pub shorts: OffchainShortStore,
    /// Onchain market-rate store shared directly with `PublisherService` and `TakerModule`.
    pub market_rates: MarketRateStore,
    /// Lock-free store for arbitrary finite `f64` auxiliary Monte signals (including `0.0` and
    /// negative values).
    pub aux_signals: AuxSignalStore,
    /// Non-blocking sender for injecting [`DirectMarketPacket`]s directly into the in-process
    /// `MarketDataEngine` (bypassing NATS TCP/JSON serialization).
    pub direct_packets: DirectPacketSender,
}

/// Optional feed-startup hook invoked in BOTH `--doctor` and live modes right after the
/// `monte-signal-graph` thread reports readiness, allowing direct-only bots (with NATS disabled)
/// to start their in-process CEX WebSockets / packet producers without constructing order-entry modules.
pub type StartFeedsHook = Box<dyn FnOnce(&BotConfig, &InProcessHandles) -> Result<()> + Send>;

/// Extension configuration for [`run_cli_with_inprocess_extension`].
///
/// Lets downstream crates register custom Rust Monte `Signal` types, export extra non-price
/// signals into [`AuxSignalStore`], attach an inline zero-copy [`SignalObserver`] or
/// [`BatchFlushObserver`], bypass NATS for direct in-process CEX WebSockets (including in
/// `--doctor` mode via [`Self::with_feed_starter`]), and build custom [`BotModules`] with direct
/// access to [`InProcessHandles`].
pub struct InProcessExtension<M> {
    pub registry: SignalRegistry,
    pub build_modules: M,
    pub on_start_feeds: Option<StartFeedsHook>,
    pub extra_watched_signals: Vec<SignalId>,
    pub signal_observer: Option<SignalObserver>,
    pub batch_observer: Option<BatchFlushObserver>,
    pub disable_nats_market_data: bool,
    pub direct_packet_capacity: usize,
}

impl<M> InProcessExtension<M>
where
    M: FnOnce(&BotConfig, ShadowMode, &InProcessHandles) -> Result<BotModules>,
{
    pub fn new(registry: SignalRegistry, build_modules: M) -> Self {
        Self {
            registry,
            build_modules,
            on_start_feeds: None,
            extra_watched_signals: Vec::new(),
            signal_observer: None,
            batch_observer: None,
            disable_nats_market_data: false,
            direct_packet_capacity: DEFAULT_DIRECT_PACKET_CAPACITY,
        }
    }

    /// Registers a feed-startup hook invoked in BOTH `--doctor` and live modes right after
    /// `MarketDataEngine` is ready (before building order-entry modules in live mode).
    pub fn with_feed_starter<F>(mut self, starter: F) -> Self
    where
        F: FnOnce(&BotConfig, &InProcessHandles) -> Result<()> + Send + 'static,
    {
        self.on_start_feeds = Some(Box::new(starter));
        self
    }

    /// Exports additional `SignalGraph` signals into [`InProcessHandles::aux_signals`] as
    /// lock-free atomic slots (accepting zero and negative finite values).
    pub fn with_extra_watched_signals(
        mut self,
        signals: impl IntoIterator<Item = impl Into<SignalId>>,
    ) -> Self {
        self.extra_watched_signals
            .extend(signals.into_iter().map(Into::into));
        self
    }

    /// Installs an inline zero-copy callback invoked on the `monte-signal-graph` thread for every
    /// dirty signal update (must remain non-blocking).
    pub fn with_signal_observer(mut self, observer: SignalObserver) -> Self {
        self.signal_observer = Some(observer);
        self
    }

    /// Installs an inline callback invoked ONCE per completed flush batch after both watched
    /// valuations and auxiliary signals from the same market-data generation have committed.
    pub fn with_batch_observer(mut self, observer: BatchFlushObserver) -> Self {
        self.batch_observer = Some(observer);
        self
    }

    /// Disables the NATS market-data subscriber so `MarketDataEngine` is driven exclusively by
    /// direct in-process packets sent via [`InProcessHandles::direct_packets`].
    pub fn with_disable_nats_market_data(mut self, disable: bool) -> Self {
        self.disable_nats_market_data = disable;
        self
    }

    /// Sets the bounded queue capacity for [`InProcessHandles::direct_packets`] (default: 4096).
    pub fn with_direct_packet_capacity(mut self, capacity: usize) -> Self {
        self.direct_packet_capacity = capacity.max(64);
        self
    }
}

#[derive(Parser)]
#[command(
    name = "monte-prop-amm-inprocess",
    about = "Run Monte's MarketDataEngine + SignalGraph in-process to drive PropAMM Maker + Moose Taker"
)]
struct Cli {
    /// Path to PropAMM bot configuration (TOML or JSON).
    #[arg(short, long)]
    config: PathBuf,
    /// Path to Monte JSON file: accepts `runtime.json` (`RuntimeConfig`), `strategy.json`
    /// (`StrategyConfig`), OR `valuation.json` (`monte.fitting.save_signal()` output).
    #[arg(short, long)]
    monte_strategy: Option<PathBuf>,
    /// Market-data NATS channel ("default" for finalized onchain blocks, or "proposed").
    /// When omitted, auto-detected from `RuntimeConfig.onchain_blocks` (or defaults to "default").
    #[arg(long)]
    channel: Option<String>,
    /// Override `[shadow].mode`: `off` (live), `local` (zero txs, no keys needed), or
    /// `onchain` (real valuation/risk updates against a `shadowMode == true` PropAMM + simulated swaps,
    /// with all real external & taker trades disabled).
    #[arg(long)]
    shadow_mode: Option<ShadowMode>,
    /// Run a live in-process SignalGraph diagnostic check for `--listen-secs` seconds and exit
    /// (verifies every feed seeds and every configured Maker & Taker signal emits valid prices).
    #[arg(long)]
    doctor: bool,
    /// Seconds to listen to live Monte NATS feeds in `--doctor` mode (default: 5s).
    #[arg(long, default_value_t = 5)]
    listen_secs: u64,
    /// Override seconds of feed silence or packet age before marking an off-chain feed stale
    /// (defaults to `[monte].max_feed_silence_secs` = 10s; per-instrument limits in Monte
    /// `RuntimeConfig.max_feed_silence_seconds` take precedence).
    #[arg(long)]
    max_feed_silence_secs: Option<f64>,
    /// Pin the dedicated `monte-signal-graph` OS thread to a specific Linux CPU core (matches `monte_bot`).
    #[arg(long)]
    pin_cpu: Option<usize>,
    /// Busy-poll the NATS socket and direct packet channel instead of sleeping in the kernel.
    /// Eliminates OS wake jitter on CEX valuation updates at the cost of one dedicated CPU core.
    #[arg(long)]
    busy_poll: bool,
}

#[derive(Clone, Debug)]
struct LoadedMonteConfig {
    strategy: StrategyConfig,
    source_kind: &'static str,
    onchain_blocks: Option<OnchainBlocks>,
    max_feed_silence_seconds: BTreeMap<InstrumentId, f64>,
}

/// Transparently loads any of Monte's three JSON config formats:
/// 1. `RuntimeConfig` (`runtime.json`, containing `strategy` + `onchain_blocks`)
/// 2. `StrategyConfig` (`strategy.json`, containing `feeds` and `signals`, with or without `pnl_monitor_params`)
/// 3. `valuation.json` (saved by `monte.fitting.save_signal()`, containing `valuation_id` + `signals`
///    with no `feeds` list — feeds are synthesized automatically from every signal's `instrument` param).
fn load_monte_config(raw: &str) -> Result<LoadedMonteConfig> {
    let mut val: Value = serde_json::from_str(raw).context("invalid JSON in Monte config file")?;
    let obj = val
        .as_object_mut()
        .ok_or_else(|| anyhow!("Monte config JSON root must be an object"))?;

    // 1. RuntimeConfig (`runtime.json`)
    if obj.contains_key("strategy") {
        if let Some(strat_obj) = obj.get_mut("strategy").and_then(Value::as_object_mut)
            && !strat_obj.contains_key("pnl_monitor_params")
        {
            strat_obj.insert("pnl_monitor_params".to_owned(), Value::Object(serde_json::Map::new()));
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

    // 2. valuation.json (`save_signal()` output: has `valuation_id` / `signals` and no `feeds`)
    if (obj.contains_key("valuation_id") || obj.contains_key("valuation_signal_id"))
        && !obj.contains_key("feeds")
    {
        let signals_val = obj
            .get("signals")
            .cloned()
            .ok_or_else(|| anyhow!("valuation JSON is missing `signals` array"))?;
        let signals: Vec<SignalConfig> =
            serde_json::from_value(signals_val).context("failed to parse `signals` in valuation JSON")?;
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

    // 3. Standard StrategyConfig (`strategy.json`, defaulting `pnl_monitor_params` if omitted)
    if !obj.contains_key("pnl_monitor_params") {
        obj.insert("pnl_monitor_params".to_owned(), Value::Object(serde_json::Map::new()));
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

/// Computes each watched signal's transitive market-data feed dependencies using BOTH the live
/// constructed `SignalGraph::feed_subscriptions` (exact ground truth for built-in and custom Rust
/// `Signal`s), authoritative transitive `Signal::dependencies()` edges discovered via
/// `SignalGraph::from_configs` subset closure, and config-level JSON references. Falls back
/// conservatively to all configured `feed_instruments` for non-`Constant` signals whose dependencies
/// cannot be statically isolated.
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
            for token in s.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.' || c == '-')) {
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

/// Runs the in-process CLI with Monte's built-in signals and the default [`BotModules`].
pub fn run_cli() -> Result<()> {
    run_cli_with_extension(std::env::args_os(), SignalRegistry::with_builtins(), BotModules::defaults)
}

/// Runs the in-process CLI with the caller's signal registry and module assembly.
///
/// Backward-compatible wrapper around [`run_cli_with_inprocess_extension`] for downstream crates
/// that do not need direct [`InProcessHandles`], auxiliary signals, or direct packet injection.
pub fn run_cli_with_extension<I, T, M>(args: I, registry: SignalRegistry, build_modules: M) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
    M: FnOnce(&BotConfig, ShadowMode) -> Result<BotModules>,
{
    let ext = InProcessExtension::new(registry, move |cfg, shadow, _handles| {
        build_modules(cfg, shadow)
    });
    run_cli_with_inprocess_extension(args, ext)
}

/// Runs the in-process CLI with full ultra-low-latency extension hooks: custom `SignalRegistry`,
/// lock-free [`InProcessHandles`] (including [`ValuationStore`], [`OffchainShortStore`],
/// [`MarketRateStore`], [`AuxSignalStore`], and [`DirectPacketSender`]), extra watched signals,
/// inline [`SignalObserver`], and optional NATS bypass for direct in-process CEX feeds.
pub fn run_cli_with_inprocess_extension<I, T, M>(args: I, ext: InProcessExtension<M>) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
    M: FnOnce(&BotConfig, ShadowMode, &InProcessHandles) -> Result<BotModules>,
{
    let cli = Cli::parse_from(args);

    // Load `.env` BEFORE building Tokio runtime so `set_var` executes single-threaded.
    // SAFETY: Callers invoke this from `main` before spawning threads.
    unsafe {
        load_dotenv_file(Path::new(".env"));
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(run(cli, ext))
}

async fn run<M>(cli: Cli, ext: InProcessExtension<M>) -> Result<()>
where
    M: FnOnce(&BotConfig, ShadowMode, &InProcessHandles) -> Result<BotModules>,
{
    let allow_zero = cli.doctor || cli.shadow_mode == Some(ShadowMode::Local);
    let cfg = BotConfig::load_with_options(&cli.config, allow_zero).or_else(|e| {
        if cli.shadow_mode.is_none() {
            let tmp = BotConfig::load_with_options(&cli.config, true)?;
            if tmp.shadow.mode == ShadowMode::Local {
                return Ok(tmp);
            }
        }
        Err(e)
    })?;
    let effective_shadow = cli.shadow_mode.unwrap_or(cfg.shadow.mode);

    let strategy_path = cli
        .monte_strategy
        .or_else(|| cfg.monte.monte_strategy_json.as_ref().map(PathBuf::from))
        .context("provide --monte-strategy or set monte.monte_strategy_json in config")?;

    let raw_strategy = std::fs::read_to_string(&strategy_path)
        .with_context(|| format!("failed to read Monte strategy file {}", strategy_path.display()))?;
    let loaded = load_monte_config(&raw_strategy)?;
    let strategy_cfg = loaded.strategy;
    let per_instrument_silence = loaded.max_feed_silence_seconds;

    let channel = cli
        .channel
        .clone()
        .or_else(|| loaded.onchain_blocks.map(|ob| ob.channel().to_owned()))
        .unwrap_or_else(|| "default".to_owned());

    let feed_instruments = extract_feed_instruments(&strategy_cfg);
    if feed_instruments.is_empty() {
        bail!("Monte config defines zero market-data feeds (expected feeds[*].instrument or signals[*].instrument)");
    }
    let subjects: Vec<String> = feed_instruments
        .iter()
        .map(|inst| market_data_subject_for_instrument(inst, &channel))
        .collect();

    info!(
        monte_file = %strategy_path.display(),
        format = loaded.source_kind,
        channel = %channel,
        feeds = feed_instruments.len(),
        signals = strategy_cfg.signals.len(),
        extra_aux_signals = ext.extra_watched_signals.len(),
        shadow_mode = %effective_shadow,
        doctor = cli.doctor,
        busy_poll = cli.busy_poll,
        pin_cpu = ?cli.pin_cpu,
        nats_disabled = ext.disable_nats_market_data,
        "loaded Monte signal graph for in-process runner"
    );

    let defined_signals: HashSet<&str> = strategy_cfg
        .signals
        .iter()
        .filter_map(|s| s.id.as_ref().map(|id| id.as_str()))
        .collect();
    let mut keys_by_signal: BTreeMap<SignalId, BTreeSet<String>> = BTreeMap::new();
    for tok in &cfg.monte.tokens {
        if let Some(key) = tok.monte_valuation_key.as_deref() {
            let entry = keys_by_signal.entry(SignalId::from(key)).or_default();
            entry.insert(scoped_key(tok.monte_strategy_id.as_deref(), key));
            if tok.monte_strategy_id.is_some() {
                entry.insert(key.to_owned());
            }
        }
    }
    if cfg.taker.enabled {
        let mut register_if_defined = |sid: Option<&str>, key: &str| {
            if defined_signals.contains(key) {
                let entry = keys_by_signal.entry(SignalId::from(key)).or_default();
                entry.insert(scoped_key(sid, key));
                if sid.is_some() {
                    entry.insert(key.to_owned());
                }
            } else {
                warn!(
                    signal_key = %key,
                    "configured [taker] signal key is not defined in Monte strategy JSON; it will only populate if published over taker.rate_subjects NATS"
                );
            }
        };
        if let Some(mon_key) = cfg.taker.mon_valuation_key.as_deref() {
            register_if_defined(None, mon_key);
        }
        for pair in &cfg.taker.pairs {
            let sid = pair.monte_strategy_id.as_deref();
            if let Some(k) = pair.monte_market_rate_key.as_deref() {
                register_if_defined(sid, k);
            }
            if let Some(k) = pair.monte_onchain_price_in_key.as_deref() {
                register_if_defined(sid, k);
            }
            if let Some(k) = pair.monte_onchain_price_out_key.as_deref() {
                register_if_defined(sid, k);
            }
        }
    }
    let watched_signal_keys: Vec<(SignalId, Vec<String>)> = keys_by_signal
        .into_iter()
        .map(|(signal_id, keys)| (signal_id, keys.into_iter().collect()))
        .collect();

    let valuations = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    let market_rates = MarketRateStore::new();
    let aux_signals = AuxSignalStore::new_aux();
    let (direct_tx, direct_rx) = direct_packet_channel(ext.direct_packet_capacity);

    let handles = InProcessHandles {
        valuations: valuations.clone(),
        shorts: shorts.clone(),
        market_rates: market_rates.clone(),
        aux_signals: aux_signals.clone(),
        direct_packets: direct_tx,
    };

    let service = if cli.doctor {
        None
    } else {
        let modules = (ext.build_modules)(&cfg, effective_shadow, &handles)?;
        Some(
            PublisherService::new_with_modules(
                cfg.clone(),
                valuations.clone(),
                shorts,
                false,
                cli.shadow_mode,
                modules,
            )?
            .with_market_rates(market_rates),
        )
    };

    let stop_flag = Arc::new(AtomicBool::new(false));
    let effective_silence_secs = cli
        .max_feed_silence_secs
        .unwrap_or(cfg.monte.max_feed_silence_secs);
    let stale_feed_age_ns = (effective_silence_secs.max(1.0) * 1e9) as u64;
    let feed_health: Arc<std::sync::Mutex<BTreeMap<String, bool>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();

    let thread_params = EngineThreadParams {
        strategy_cfg,
        registry: ext.registry,
        feed_instruments,
        subjects,
        nats_addr: cfg.monte.nats_addr.clone(),
        disable_nats_market_data: ext.disable_nats_market_data,
        watched_signal_keys,
        extra_watched_signals: ext.extra_watched_signals,
        valuations: valuations.clone(),
        aux_signals,
        signal_observer: ext.signal_observer,
        batch_observer: ext.batch_observer,
        direct_rx,
        stop_flag: stop_flag.clone(),
        stale_feed_age_ns,
        per_instrument_silence,
        track_feed_health: cli.doctor,
        feed_health: feed_health.clone(),
        pin_cpu: cli.pin_cpu,
        busy_poll: cli.busy_poll,
        ready_tx,
    };

    let engine_thread = std::thread::Builder::new()
        .name("monte-signal-graph".to_owned())
        .spawn(move || run_engine_thread(thread_params, compute_signal_feed_dependencies))?;

    ready_rx
        .await
        .context("Monte engine worker exited before reporting readiness")??;

    if let Some(start_feeds) = ext.on_start_feeds
        && let Err(err) = start_feeds(&cfg, &handles)
    {
        stop_flag.store(true, Ordering::Relaxed);
        let _ = engine_thread.join();
        return Err(err);
    }

    if cli.doctor {
        let transport_label = if ext.disable_nats_market_data {
            "direct in-process"
        } else {
            cfg.monte.nats_addr.as_str()
        };
        println!(
            "=== Monte In-Process Signal Doctor ({}s on {}, channel={}) ===",
            cli.listen_secs, transport_label, channel
        );
        tokio::time::sleep(Duration::from_secs(cli.listen_secs.max(1))).await;
        stop_flag.store(true, Ordering::Relaxed);
        let _ = engine_thread.join();

        let fh = feed_health.lock().expect("feed_health lock").clone();
        let mut failures = 0usize;
        println!("\nFeeds:");
        for (inst, ok) in &fh {
            if *ok {
                println!("  [PASS] {inst} seeded & valid");
            } else {
                failures += 1;
                println!("  [FAIL] {inst} NOT valid (check Monte recorder & --channel {channel})");
            }
        }
        if fh.is_empty() {
            failures += 1;
            println!(
                "  [FAIL] Zero market-data packets received on {} (is `../monte/docker/docker-compose.yml` or your Monte recorder running?)",
                cfg.monte.nats_addr
            );
        }

        let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms.max(cli.listen_secs * 1000 + 2000));
        let empty_rates = MarketRateStore::new();
        println!("\nMaker Valuations:");
        for tok in &cfg.monte.tokens {
            if let Some(fixed) = tok.fixed_price_usd {
                println!("  [PASS] {} fixed_price_usd = ${fixed:.4}", tok.symbol);
            } else if let Some(key) = tok.monte_valuation_key.as_deref() {
                if let Some(px) = valuations.get_fresh_scoped(tok.monte_strategy_id.as_deref(), key, max_age) {
                    println!("  [PASS] {} valuation '{}' = ${px:.6}", tok.symbol, key);
                } else {
                    failures += 1;
                    println!("  [FAIL] {} valuation '{}' missing/invalid", tok.symbol, key);
                }
            }
        }
        if cfg.taker.enabled {
            println!("\nMoose Taker Onchain Rates:");
            for pair in &cfg.taker.pairs {
                if let Some(rate) = resolve_pair_market_rate(&cfg, pair, &valuations, &empty_rates, max_age) {
                    println!(
                        "  [PASS] {}->{} market_rate = {:.6} {}/{}",
                        pair.token_in, pair.token_out, rate, pair.token_out, pair.token_in
                    );
                } else {
                    failures += 1;
                    println!(
                        "  [FAIL] {}->{} market_rate missing/invalid",
                        pair.token_in, pair.token_out
                    );
                }
            }
        }
        if failures > 0 {
            bail!("monte-inprocess --doctor found {failures} issue(s)");
        }
        println!("\nAll in-process Monte feeds & signals are LIVE and VALID!");
        return Ok(());
    }

    let (tx, rx) = watch::channel(false);
    let stop_for_sig = stop_flag.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        stop_for_sig.store(true, Ordering::Relaxed);
        let _ = tx.send(true);
    });

    let res = service.expect("service constructed in non-doctor mode").run(rx).await;
    stop_flag.store(true, Ordering::Relaxed);
    let _ = engine_thread.join();
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feed_guard::FeedSequences;
    use monte_core::BookLevel;
    use monte_engine::{BookSnapshot, MarketDataEngine, MarketDataPacket, MarketDataUpdate};
    use monte_market_data::live_consume::EnvelopeMeta;
    use prop_amm_bot::state::unix_now_ns;

    #[test]
    fn loads_example_monte_signals_and_builds_real_market_data_engine() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/monte_signals.example.json");
        let raw = std::fs::read_to_string(&path).expect("read config/monte_signals.example.json");
        let loaded = load_monte_config(&raw).expect("parse monte_signals.example.json");
        assert_eq!(loaded.source_kind, "StrategyConfig");
        assert_eq!(loaded.strategy.feeds.len(), 3);
        assert_eq!(loaded.strategy.signals.len(), 5);

        let registry = SignalRegistry::with_builtins();
        monte_engine::EventLoopClockConfig::from_signal_configs(&loaded.strategy.signals)
            .expect("clock config must succeed");
        let engine = MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &registry,
        )
        .expect("MarketDataEngine must build cleanly against real Monte SignalRegistry");
        assert!(engine.feeds.contains_key(&InstrumentId::from("COINBASE.MONUSD")));
        assert!(engine.feeds.contains_key(&InstrumentId::from("HYPERLIQUID.MONUSDCP")));
        assert!(engine.feeds.contains_key(&InstrumentId::from("KURU2.MONUSDC")));
    }

    #[test]
    fn loads_save_signal_valuation_json_and_synthesizes_feeds() {
        let valuation_json = r#"{
            "valuation_id": "mon_mid",
            "signals": [
                { "id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD" }
            ],
            "metadata": { "fit": "unit_test" }
        }"#;
        let loaded = load_monte_config(valuation_json).expect("parse valuation.json");
        assert_eq!(loaded.source_kind, "ValuationSignal");
        assert_eq!(extract_feed_instruments(&loaded.strategy), vec![InstrumentId::from("COINBASE.MONUSD")]);

        let registry = SignalRegistry::with_builtins();
        MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &registry,
        )
        .expect("valuation.json must build real MarketDataEngine");
    }

    #[test]
    fn loads_runtime_config_and_detects_proposed_onchain_channel() {
        let runtime_json = r#"{
            "strategy_id": "mon_mm_1",
            "venue": { "type": "Kuru2", "instrument": "KURU2.MONUSDC" },
            "onchain_blocks": "proposed",
            "max_feed_silence_seconds": { "COINBASE.MONUSD": 45.0 },
            "strategy": {
                "feeds": [
                    { "instrument": "COINBASE.MONUSD" },
                    { "instrument": "KURU2.MONUSDC" }
                ],
                "signals": [
                    { "id": "mon_fair_usd", "type": "Midpoint", "instrument": "COINBASE.MONUSD" }
                ]
            }
        }"#;
        let loaded = load_monte_config(runtime_json).expect("parse runtime.json");
        assert_eq!(loaded.source_kind, "RuntimeConfig");
        assert_eq!(loaded.onchain_blocks, Some(OnchainBlocks::Proposed));
        assert_eq!(loaded.onchain_blocks.unwrap().channel(), "proposed");
        assert_eq!(
            loaded.max_feed_silence_seconds.get(&InstrumentId::from("COINBASE.MONUSD")),
            Some(&45.0)
        );
    }

    #[test]
    fn feed_sequences_handles_session_restart_and_reconnect_gaps_like_monte() {
        let cfg_json = r#"{
            "feeds": [{ "instrument": "COINBASE.MONUSD" }],
            "signals": [{ "id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD" }]
        }"#;
        let loaded = load_monte_config(cfg_json).unwrap();
        let registry = SignalRegistry::with_builtins();
        let mut engine = MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &registry,
        )
        .unwrap();
        let inst = InstrumentId::from("COINBASE.MONUSD");
        let meta = |session: &str, seq: u64| EnvelopeMeta {
            feed_id: "test-feed".to_owned(),
            exchange: "COINBASE".to_owned(),
            instrument: inst.clone(),
            channel: "default".to_owned(),
            publisher_session_id: Some(session.to_owned()),
            publisher_sequence: Some(seq),
            event_ts_ns: None,
            received_ts_ns: None,
            normalized_ts_ns: None,
            published_ts_ns: None,
        };

        let mut seqs = FeedSequences::default();
        seqs.observe(&mut engine, &meta("s1", 0), 1_000_000_000);
        assert!(!engine.feed_is_gapped(&inst));

        seqs.on_reconnect(std::slice::from_ref(&inst));
        seqs.observe(&mut engine, &meta("s1", 5), 2_000_000_000);
        assert!(engine.feed_is_gapped(&inst), "gap across NATS reconnect must hold feed gapped");

        seqs.observe(&mut engine, &meta("s2", 0), 3_000_000_000);
        assert!(engine.feed_is_gapped(&inst), "session change at seq 0 must not clear active hold");

        seqs.release_expired_holds(&mut engine, 13_000_000_000);
        assert!(!engine.feed_is_gapped(&inst));
        seqs.observe(&mut engine, &meta("s3", 3), 14_000_000_000);
        assert!(engine.feed_is_gapped(&inst), "new session starting at seq > 0 must hold gapped");
    }

    #[test]
    fn signal_feed_dependencies_discovers_custom_rust_signal_subscriptions() {
        use monte_signals::{BuildError, Signal, SignalValue, required_id};

        struct HiddenFeedSignal {
            id: SignalId,
            feeds: Vec<InstrumentId>,
        }
        impl Signal for HiddenFeedSignal {
            fn id(&self) -> &SignalId { &self.id }
            fn dependencies(&self) -> &[SignalId] { &[] }
            fn book_update_subscriptions(&self) -> &[InstrumentId] { &self.feeds }
            fn value(&self) -> SignalValue { SignalValue::Number(1.0) }
            fn is_valid(&self) -> bool { true }
        }

        let mut registry = SignalRegistry::with_builtins();
        registry.register("HiddenFeed", |cfg| -> Result<Box<dyn Signal>, BuildError> {
            Ok(Box::new(HiddenFeedSignal {
                id: required_id(cfg)?,
                feeds: vec![InstrumentId::from("COINBASE.MONUSD")],
            }))
        });

        let cfg_json = r#"{
            "feeds": [
                { "instrument": "COINBASE.MONUSD" },
                { "instrument": "HYPERLIQUID.MONUSDCP" }
            ],
            "signals": [
                { "id": "custom_px", "type": "HiddenFeed" }
            ]
        }"#;
        let loaded = load_monte_config(cfg_json).unwrap();
        let feed_instruments = extract_feed_instruments(&loaded.strategy);
        let engine = MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &registry,
        )
        .unwrap();
        let deps = compute_signal_feed_dependencies(
            &loaded.strategy.signals,
            &feed_instruments,
            &engine.signal_graph,
            &registry,
        );
        assert_eq!(
            deps.get(&SignalId::from("custom_px")),
            Some(&vec![InstrumentId::from("COINBASE.MONUSD")]),
            "SignalGraph::feed_subscriptions must capture custom Rust feed deps absent from JSON"
        );
    }

    #[test]
    fn custom_rust_signal_discovers_both_direct_and_transitive_signal_dependencies() {
        use monte_signals::{BuildError, Signal, SignalValue, required_id};

        struct CustomComposite {
            id: SignalId,
            feeds: Vec<InstrumentId>,
            deps: Vec<SignalId>,
        }
        impl Signal for CustomComposite {
            fn id(&self) -> &SignalId { &self.id }
            fn dependencies(&self) -> &[SignalId] { &self.deps }
            fn book_update_subscriptions(&self) -> &[InstrumentId] { &self.feeds }
            fn value(&self) -> SignalValue { SignalValue::Number(1.0) }
            fn is_valid(&self) -> bool { true }
        }

        let mut registry = SignalRegistry::with_builtins();
        registry.register("CustomComposite", |cfg| -> Result<Box<dyn Signal>, BuildError> {
            Ok(Box::new(CustomComposite {
                id: required_id(cfg)?,
                feeds: vec![InstrumentId::from("COINBASE.MONUSD")],
                deps: vec![SignalId::from("hl_mid")],
            }))
        });

        let cfg_json = r#"{
            "feeds": [
                { "instrument": "COINBASE.MONUSD" },
                { "instrument": "HYPERLIQUID.MONUSDCP" },
                { "instrument": "KURU2.MONUSDC" }
            ],
            "signals": [
                { "id": "hl_mid", "type": "Midpoint", "instrument": "HYPERLIQUID.MONUSDCP" },
                { "id": "kuru_mid", "type": "Midpoint", "instrument": "KURU2.MONUSDC" },
                { "id": "custom_blend", "type": "CustomComposite" }
            ]
        }"#;
        let loaded = load_monte_config(cfg_json).unwrap();
        let feed_instruments = extract_feed_instruments(&loaded.strategy);
        let engine = MarketDataEngine::from_signal_configs_and_feeds(
            &loaded.strategy.signals,
            &loaded.strategy.feeds,
            &registry,
        )
        .unwrap();
        let deps = compute_signal_feed_dependencies(
            &loaded.strategy.signals,
            &feed_instruments,
            &engine.signal_graph,
            &registry,
        );
        assert_eq!(
            deps.get(&SignalId::from("custom_blend")),
            Some(&vec![
                InstrumentId::from("COINBASE.MONUSD"),
                InstrumentId::from("HYPERLIQUID.MONUSDCP"),
            ]),
            "custom signal must capture BOTH direct Rust feed subscriptions AND transitive Signal::dependencies() while excluding unrelated feeds"
        );
    }

    #[test]
    fn direct_packet_mode_updates_lock_free_valuation_aux_and_observer_without_nats() {
        let cfg_json = r#"{
            "feeds": [
                { "instrument": "COINBASE.MONUSD" }
            ],
            "signals": [
                { "id": "mon_mid", "type": "Midpoint", "instrument": "COINBASE.MONUSD" },
                { "id": "neg_const", "type": "Constant", "value": -2.5 }
            ]
        }"#;
        let loaded = load_monte_config(cfg_json).unwrap();
        let feed_instruments = extract_feed_instruments(&loaded.strategy);

        let valuations = ValuationStore::new();
        let aux_signals = AuxSignalStore::new_aux();
        let mon_slot = valuations.register_slot("mon_mid");
        let aux_slot = aux_signals.register_slot("neg_const");
        let (direct_tx, direct_rx) = direct_packet_channel(64);
        let stop_flag = Arc::new(AtomicBool::new(false));
        let observed = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let observed_ref = observed.clone();
        let observer: SignalObserver = Arc::new(move |id, _idx, snap, _ts| {
            if id.as_str() == "mon_mid" && snap.is_valid {
                observed_ref.fetch_add(1, Ordering::Relaxed);
            }
        });
        let (ready_tx, ready_rx) = oneshot::channel();
        let params = EngineThreadParams {
            strategy_cfg: loaded.strategy,
            registry: SignalRegistry::with_builtins(),
            feed_instruments,
            subjects: Vec::new(),
            nats_addr: String::new(),
            disable_nats_market_data: true,
            watched_signal_keys: vec![(SignalId::from("mon_mid"), vec!["mon_mid".to_owned()])],
            extra_watched_signals: vec![SignalId::from("neg_const")],
            valuations: valuations.clone(),
            aux_signals: aux_signals.clone(),
            signal_observer: Some(observer),
            batch_observer: None,
            direct_rx,
            stop_flag: stop_flag.clone(),
            stale_feed_age_ns: 10_000_000_000,
            per_instrument_silence: BTreeMap::new(),
            track_feed_health: false,
            feed_health: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            pin_cpu: None,
            busy_poll: false,
            ready_tx,
        };
        let handle = std::thread::spawn(move || {
            run_engine_thread(params, compute_signal_feed_dependencies);
        });
        ready_rx.blocking_recv().unwrap().unwrap();

        let now = unix_now_ns();
        let snap = BookSnapshot::new(
            now,
            "COINBASE.MONUSD",
            vec![BookLevel::new(0.24, 1000.0)],
            vec![BookLevel::new(0.26, 1000.0)],
        );
        let pkt = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]);
        assert!(direct_tx.try_send_packet(pkt));

        // Wait briefly for the dedicated engine thread to process the direct packet.
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while mon_slot.get_fresh(Duration::from_secs(5)).is_none()
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(2));
        }

        let px = mon_slot
            .get_fresh(Duration::from_secs(5))
            .expect("mon_mid must populate via lock-free slot");
        assert!((px - 0.25).abs() < 1e-9);
        assert!(valuations.version() >= 1);
        assert!(observed.load(Ordering::Relaxed) >= 1);

        // Constant negative auxiliary signal must also populate on heartbeat or sync!
        let deadline_aux = std::time::Instant::now() + Duration::from_secs(1);
        while aux_slot.get_fresh(Duration::from_secs(5)).is_none()
            && std::time::Instant::now() < deadline_aux
        {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(aux_slot.get_fresh(Duration::from_secs(5)), Some(-2.5));

        stop_flag.store(true, Ordering::Relaxed);
        handle.join().unwrap();
    }

    #[test]
    fn busy_direct_feed_keeps_quiet_valuations_and_aux_fresh_and_fires_batch_observer() {
        let raw = r#"{
            "feeds": [{"instrument":"COINBASE.MONUSD"}],
            "signals": [
                {"id":"moving","type":"Midpoint","instrument":"COINBASE.MONUSD"},
                {"id":"quiet","type":"Constant","value":1.0},
                {"id":"basis","type":"Constant","value":-2.5}
            ]
        }"#;
        let strategy_cfg = load_monte_config(raw).unwrap().strategy;
        let valuations = ValuationStore::new();
        let aux = AuxSignalStore::new_aux();
        let (tx, direct_rx) = direct_packet_channel(64);
        let (ready_tx, ready_rx) = oneshot::channel();
        let stop_flag = Arc::new(AtomicBool::new(false));
        let batch_gens = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let batch_gens_cb = batch_gens.clone();
        let batch_observer: BatchFlushObserver = Arc::new(move |batch_gen, _ts| {
            batch_gens_cb.store(batch_gen, Ordering::Release);
        });
        let params = EngineThreadParams {
            feed_instruments: extract_feed_instruments(&strategy_cfg),
            strategy_cfg,
            registry: SignalRegistry::with_builtins(),
            subjects: Vec::new(),
            nats_addr: String::new(),
            disable_nats_market_data: true,
            watched_signal_keys: ["moving", "quiet"]
                .map(|key| (SignalId::from(key), vec![key.to_owned()]))
                .to_vec(),
            extra_watched_signals: vec![SignalId::from("basis")],
            valuations: valuations.clone(),
            aux_signals: aux.clone(),
            signal_observer: None,
            batch_observer: Some(batch_observer),
            direct_rx,
            stop_flag: stop_flag.clone(),
            stale_feed_age_ns: 10_000_000_000,
            per_instrument_silence: BTreeMap::new(),
            track_feed_health: false,
            feed_health: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            pin_cpu: None,
            busy_poll: false,
            ready_tx,
        };
        let handle =
            std::thread::spawn(move || run_engine_thread(params, compute_signal_feed_dependencies));
        ready_rx.blocking_recv().unwrap().unwrap();

        let max_age = Duration::from_millis(500);
        for step in 1..=35 {
            let bid = 0.24 + (step as f64) / 100.0;
            let book = BookSnapshot::new(
                unix_now_ns(),
                "COINBASE.MONUSD",
                vec![BookLevel::new(bid, 1000.0)],
                vec![BookLevel::new(bid + 0.02, 1000.0)],
            );
            let packet = MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(book)]);
            assert!(tx.try_send_packet(packet));
            std::thread::sleep(Duration::from_millis(20));
        }

        let quiet = (
            valuations.get_fresh("quiet", max_age),
            aux.get_fresh("basis", max_age),
        );
        let moving = valuations.get_fresh("moving", max_age);
        stop_flag.store(true, Ordering::Release);
        handle.join().unwrap();

        assert!(moving.unwrap() > 0.5);
        assert_eq!(quiet, (Some(1.0), Some(-2.5)));
        assert!(batch_gens.load(Ordering::Acquire) >= 2);
    }
}
