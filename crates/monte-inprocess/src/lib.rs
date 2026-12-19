//! In-process Monte MarketDataEngine + SignalGraph + PropAMM publisher.
//!
//! This crate is both the `monte-prop-amm-inprocess` binary and a library. A downstream crate
//! with its own Monte signals or its own [`BotModules`] calls [`run_cli_with_extension`] from a
//! small `main` of its own instead of forking this one (see `examples/custom_signal.rs`).
//!
//! Runs Monte's exact `MarketDataEngine`, `SignalGraph`, and `VenueEventLoop` directly inside the
//! PropAMM publisher process on a dedicated market-data OS thread, enforcing Monte's live feed
//! validity and clock rules:
//! - Constructs `MarketDataEngine` and `EventLoopClockConfig` inside their owning
//!   thread (`Box<dyn Signal>` is `!Send`), propagating startup errors back.
//! - Subscribes to Monte's live NATS market-data subjects for all feeds in `StrategyConfig.feeds`.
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

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use monte_config::{FeedConfig, OnchainBlocks, RuntimeConfig, SignalConfig, StrategyConfig};
use monte_core::{InstrumentId, SignalId};
use monte_engine::{
    ClockTick, EventLoopClockConfig, EventLoopHandler, MarketDataEngine, MarketDataPacket,
    MarketDataUpdate, SourceExchange, VenueEventLoop,
};
use monte_market_data::live_consume::{
    EnvelopeMeta, NatsClient, ParsedEnvelope, market_data_subject_for_instrument,
    parse_market_data_envelope,
};
use monte_signals::{BuildError, SignalGraph, SignalRegistry};
use prop_amm_bot::BotModules;
use prop_amm_bot::load_dotenv_file;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{MarketRateStore, OffchainShortStore, ValuationStore, scoped_key};
use prop_amm_bot::taker::resolve_pair_market_rate;
use prop_amm_core::config::{BotConfig, ShadowMode};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::convert::Infallible;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{oneshot, watch};
use tracing::{info, warn};

/// A stale feed recovers only once data arrives younger than 2 seconds (matching Monte's live runtime).
const FRESH_FEED_AGE_NS: u64 = 2_000_000_000;
/// Hold duration after a publisher sequence gap (matching Monte's live runtime).
const FEED_GAP_HOLD_NS: u64 = 10_000_000_000;
/// On-chain recorders publish whole-book snapshots every minute, so silence allowance adds 60s.
const ONCHAIN_SNAPSHOT_INTERVAL_NS: u64 = 60_000_000_000;
/// Heartbeat cadence for refreshing healthy quiet signals into `ValuationStore`.
const VALUATION_HEARTBEAT_INTERVAL: Duration = Duration::from_millis(250);
const MAX_NATS_POLL_TIMEOUT: Duration = Duration::from_millis(50);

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
        // Default `pnl_monitor_params` inside embedded strategy if omitted in minimal configs.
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

fn now_unix_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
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

#[derive(Clone, Debug)]
struct WatchedSignal {
    signal_id: SignalId,
    valuation_keys: Vec<String>,
    required_feeds: Vec<InstrumentId>,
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

    // 1. Authoritative feed subscriptions straight from the constructed SignalGraph
    //    (covers custom Rust Signal types even when their JSON omits instrument strings!).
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

    // 2. Discover authoritative Rust `Signal::dependencies()` edges for custom Rust signals
    //    (whose JSON may omit upstream signal IDs!) via startup-only `SignalGraph::from_configs` closure.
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
            // Also scan expression/formula tokens so Expression signals capture upstream signal refs.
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

#[derive(Default)]
struct FeedSequences {
    feeds: BTreeMap<InstrumentId, FeedSequence>,
    reseeding: BTreeSet<InstrumentId>,
}

struct FeedSequence {
    session: Option<String>,
    last_sequence: u64,
    hold_until_ns: Option<u64>,
}

impl FeedSequences {
    /// Marks all feeds for book reseeding on NATS reconnect WITHOUT wiping tracked sequence numbers
    /// or active gap holds, so messages dropped during the disconnect still trigger a real gap hold!
    fn on_reconnect(&mut self, instruments: &[InstrumentId]) {
        for inst in instruments {
            self.reseeding.insert(inst.clone());
        }
    }

    fn observe(&mut self, engine: &mut MarketDataEngine, meta: &EnvelopeMeta, now_ns: u64) -> bool {
        let inst = &meta.instrument;
        if !engine.feeds.contains_key(inst) {
            return false;
        }
        let Some(seq) = meta.publisher_sequence else {
            return false;
        };
        let session = meta.publisher_session_id.as_deref();
        match self.feeds.get_mut(inst) {
            Some(entry) => {
                let restarted = entry.session.as_deref() != session;
                let last_seq = entry.last_sequence;
                if restarted {
                    entry.session = session.map(str::to_owned);
                    entry.last_sequence = seq;
                    self.reseeding.insert(inst.clone());
                } else if seq > last_seq {
                    entry.last_sequence = seq;
                }
                // Match Monte's `crates/runtime/src/bot/mod.rs` exactly:
                // - A new session starting at `seq > 0` missed `0..seq` (including its initial snapshot!)
                //   -> hold gapped for 10s.
                // - A new session starting cleanly at `seq == 0` does NOT prematurely clear an already-active gap hold!
                let missing = if restarted {
                    seq
                } else if seq <= last_seq {
                    return false;
                } else {
                    seq - last_seq - 1
                };
                if missing == 0 {
                    if restarted {
                        warn!(instrument = %inst, "Monte feed publisher session changed at seq 0; reseeding book");
                    }
                    return false;
                }
                entry.hold_until_ns = Some(now_ns.saturating_add(FEED_GAP_HOLD_NS));
                let changed = engine.set_feed_gapped(inst, true);
                warn!(
                    instrument = %inst,
                    restarted,
                    missing,
                    seq,
                    "Monte NATS feed sequence gap detected; holding feed invalid for 10s"
                );
                changed
            }
            None => {
                self.feeds.insert(
                    inst.clone(),
                    FeedSequence {
                        session: session.map(str::to_owned),
                        last_sequence: seq,
                        hold_until_ns: None,
                    },
                );
                false
            }
        }
    }

    fn next_release_ns(&self) -> Option<u64> {
        self.feeds.values().filter_map(|f| f.hold_until_ns).min()
    }

    fn release_expired_holds(&mut self, engine: &mut MarketDataEngine, now_ns: u64) -> bool {
        let mut changed = false;
        for (inst, entry) in &mut self.feeds {
            if let Some(until) = entry.hold_until_ns
                && now_ns >= until {
                    entry.hold_until_ns = None;
                    if engine.set_feed_gapped(inst, false) {
                        info!(instrument = %inst, "Monte feed gap hold expired");
                        changed = true;
                    }
                }
        }
        changed
    }
}

struct HeardFeed {
    last_heard_ns: u64,
    session: Option<String>,
    last_packet_ts_ns: Option<u64>,
    last_envelope_was_new: bool,
    limit_ns: u64,
    silent: bool,
}

struct FeedSilence {
    offchain_limit_ns: u64,
    per_instrument_limits_ns: BTreeMap<InstrumentId, u64>,
    feeds: BTreeMap<InstrumentId, HeardFeed>,
}

impl FeedSilence {
    fn new(offchain_limit_ns: u64, per_instrument_secs: &BTreeMap<InstrumentId, f64>) -> Self {
        let per_instrument_limits_ns = per_instrument_secs
            .iter()
            .filter_map(|(k, &secs)| {
                (secs.is_finite() && secs > 0.0).then_some((k.clone(), (secs * 1e9) as u64))
            })
            .collect();
        Self {
            offchain_limit_ns,
            per_instrument_limits_ns,
            feeds: BTreeMap::new(),
        }
    }

    fn limit_for(&self, inst: &InstrumentId) -> u64 {
        if let Some(&override_ns) = self.per_instrument_limits_ns.get(inst) {
            return override_ns;
        }
        if SourceExchange::from_instrument(inst).is_onchain() {
            ONCHAIN_SNAPSHOT_INTERVAL_NS.saturating_add(self.offchain_limit_ns)
        } else {
            self.offchain_limit_ns
        }
    }

    fn last_envelope_was_new(&self, inst: &InstrumentId) -> bool {
        self.feeds.get(inst).is_none_or(|f| f.last_envelope_was_new)
    }

    fn heard_envelope(&mut self, engine: &MarketDataEngine, env: &ParsedEnvelope, now_ns: u64) {
        let inst = &env.meta.instrument;
        let session = env.meta.publisher_session_id.as_deref();
        let packet_ts_ns = env
            .packet
            .as_ref()
            .filter(|_| !SourceExchange::from_instrument(inst).is_onchain())
            .map(MarketDataPacket::timestamp);

        if let Some(feed) = self.feeds.get_mut(inst) {
            if feed.session.as_deref() != session {
                feed.session = session.map(str::to_owned);
                feed.last_packet_ts_ns = None;
            }
            if let Some(ts) = packet_ts_ns {
                if feed.last_packet_ts_ns.is_some_and(|prev| ts <= prev) {
                    // Synthetic minute image repeating an old off-chain receive timestamp MUST NOT reset silence!
                    feed.last_envelope_was_new = false;
                    return;
                }
                feed.last_packet_ts_ns = Some(ts);
            }
            feed.last_envelope_was_new = true;
            feed.last_heard_ns = now_ns;
            feed.silent = false;
            return;
        }
        if !engine.feeds.contains_key(inst) {
            return;
        }
        let limit_ns = self.limit_for(inst);
        let initial_heard_ns = packet_ts_ns.map_or(now_ns, |ts| now_ns.min(ts));
        self.feeds.insert(
            inst.clone(),
            HeardFeed {
                last_heard_ns: initial_heard_ns,
                session: session.map(str::to_owned),
                last_packet_ts_ns: packet_ts_ns,
                last_envelope_was_new: true,
                limit_ns,
                silent: false,
            },
        );
    }

    fn next_check_ns(&self) -> Option<u64> {
        self.feeds
            .values()
            .filter(|f| !f.silent)
            .map(|f| f.last_heard_ns.saturating_add(f.limit_ns).saturating_add(1))
            .min()
    }

    fn hold_silent(&mut self, engine: &mut MarketDataEngine, now_ns: u64) -> bool {
        let mut changed = false;
        for (inst, feed) in &mut self.feeds {
            let silence_ns = now_ns.saturating_sub(feed.last_heard_ns);
            if feed.silent || silence_ns <= feed.limit_ns {
                continue;
            }
            feed.silent = true;
            if engine.set_feed_stale(inst, true) {
                warn!(
                    instrument = %inst,
                    silence_secs = silence_ns as f64 / 1e9,
                    limit_secs = feed.limit_ns as f64 / 1e9,
                    "Monte feed silent past limit; marking stale and invalidating dependent valuations"
                );
                changed = true;
            }
        }
        changed
    }
}

fn is_unexpected_snapshot(packet: &MarketDataPacket, engine: &MarketDataEngine) -> bool {
    let Some(first) = packet.updates().first() else {
        return false;
    };
    first.as_book_snapshot().is_some()
        && !first.is_recorder_book_snapshot()
        && SourceExchange::instrument_is_order_by_order(first.instrument())
        && engine.feed_is_seeded_order_by_order(first.instrument())
}

fn update_feed_age(
    engine: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    meta: &EnvelopeMeta,
    now_ns: u64,
    stale_age_ns: u64,
) -> bool {
    let inst = packet.instrument().clone();
    let block_ns = SourceExchange::from_instrument(&inst)
        .is_onchain()
        .then_some(meta.event_ts_ns)
        .flatten();
    let age_ns = now_ns.saturating_sub(block_ns.unwrap_or(packet.timestamp()));
    let stale = if engine.feed_is_stale(&inst) {
        age_ns >= FRESH_FEED_AGE_NS
    } else {
        age_ns > stale_age_ns
    };
    if engine.set_feed_stale(&inst, stale) {
        if stale {
            warn!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
                "Monte feed data arrived stale; invalidating dependent valuations until fresh"
            );
        } else {
            info!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
                "Monte feed fresh again"
            );
        }
        true
    } else {
        false
    }
}

fn without_seeded_recorder_snapshots(
    packet: MarketDataPacket,
    engine: &MarketDataEngine,
    sequences: &mut FeedSequences,
) -> Option<MarketDataPacket> {
    let needs_check = |u: &MarketDataUpdate| {
        u.is_recorder_book_snapshot()
            || (u.as_book_snapshot().is_some() && SourceExchange::instrument_is_order_by_order(u.instrument()))
    };
    if !packet.updates().iter().any(needs_check) {
        return Some(packet);
    }
    let mut reseeded = Vec::new();
    let mut kept = Vec::with_capacity(packet.updates().len());
    for update in packet.into_updates() {
        if update.is_recorder_book_snapshot() {
            let inst = update.instrument();
            if sequences.reseeding.contains(inst) {
                reseeded.push(inst.clone());
            } else if engine.feed_is_valid(inst) {
                continue;
            }
        } else if update.as_book_snapshot().is_some() && engine.feed_is_seeded_order_by_order(update.instrument()) {
            continue;
        }
        kept.push(update);
    }
    for inst in reseeded {
        sequences.reseeding.remove(&inst);
    }
    (!kept.is_empty()).then(|| MarketDataPacket::new(kept))
}

struct InProcessEventHandler<'a> {
    engine: &'a mut MarketDataEngine,
}

impl EventLoopHandler for InProcessEventHandler<'_> {
    type Error = Infallible;

    fn on_clock_tick(&mut self, tick: ClockTick) -> std::result::Result<(), Self::Error> {
        let ts_ns = self.engine.set_live_now_ns(tick.timestamp_ns);
        if tick.has_time_clock() {
            let _ = self.engine.on_time_clock(ts_ns, &tick.time_clock_intervals_ns);
            let _ = self.engine.on_time_clock_cleanup();
        }
        Ok(())
    }

    fn on_market_data_packet(&mut self, packet: MarketDataPacket) -> std::result::Result<(), Self::Error> {
        let _ = self.engine.on_packet_signal_notifications(packet);
        let _ = self.engine.on_before_end_of_packet();
        let _ = self.engine.on_after_packet();
        Ok(())
    }
}

/// Synchronizes all watched signals into `ValuationStore`, strictly gating every signal on BOTH
/// `snap.is_valid` AND `engine.feed_is_valid(inst)` across all transitive feed dependencies.
fn sync_watched_valuations(
    engine: &MarketDataEngine,
    watched: &[WatchedSignal],
    valuations: &ValuationStore,
    now_ns: u64,
) {
    for w in watched {
        let feeds_ok = w.required_feeds.iter().all(|inst| engine.feed_is_valid(inst));
        if !feeds_ok {
            for k in &w.valuation_keys {
                valuations.invalidate(k.clone(), "monte-inprocess:feed-invalid");
            }
            continue;
        }
        match engine.signal_snapshot(&w.signal_id) {
            Some(snap) if snap.is_valid => {
                if let Some(px) = snap.value.as_f64().filter(|p| p.is_finite() && *p > 0.0) {
                    for k in &w.valuation_keys {
                        valuations.update_with_timestamp(
                            k.clone(),
                            px,
                            true,
                            Some(now_ns),
                            "monte-inprocess",
                        );
                    }
                } else {
                    for k in &w.valuation_keys {
                        valuations.invalidate(k.clone(), "monte-inprocess:non-numeric");
                    }
                }
            }
            _ => {
                for k in &w.valuation_keys {
                    valuations.invalidate(k.clone(), "monte-inprocess:signal-invalid");
                }
            }
        }
    }
}

/// Runs the in-process CLI with Monte's built-in signals and the default [`BotModules`].
///
/// This is all the `monte-prop-amm-inprocess` binary does.
pub fn run_cli() -> Result<()> {
    run_cli_with_extension(std::env::args_os(), SignalRegistry::with_builtins(), BotModules::defaults)
}

/// Runs the in-process CLI with the caller's signal registry and module assembly.
///
/// The counterpart of Monte's `run_cli_with_extension` entrypoints, for downstream crates that
/// register their own Rust signals, replace [`BotModules`], or both:
///
/// - `args` is the full argument list including the program name (`std::env::args_os()`).
/// - `registry` builds the `SignalGraph`. Start from `SignalRegistry::with_builtins()` and
///   `register` your own signal types on top.
/// - `build_modules` receives the loaded config and the effective shadow mode. Return
///   `BotModules::defaults(cfg, shadow_mode)` with any `.with_*()` overrides. It is not called
///   in `--doctor` mode, which builds no publisher.
///
/// Call it from `main` before any thread exists: it loads `.env` into the process environment,
/// installs the global `tracing` subscriber, and builds its own Tokio runtime.
pub fn run_cli_with_extension<I, T, M>(args: I, registry: SignalRegistry, build_modules: M) -> Result<()>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
    M: FnOnce(&BotConfig, ShadowMode) -> Result<BotModules>,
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
    rt.block_on(run(cli, registry, build_modules))
}

async fn run<M>(cli: Cli, registry: SignalRegistry, build_modules: M) -> Result<()>
where
    M: FnOnce(&BotConfig, ShadowMode) -> Result<BotModules>,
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
        shadow_mode = %effective_shadow,
        doctor = cli.doctor,
        "loaded Monte signal graph for in-process runner"
    );

    // Map each watched SignalId -> deduplicated scoped/unscoped ValuationStore keys.
    // Feed dependencies are resolved inside the engine thread against the real constructed `SignalGraph`!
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
                // Also allow unscoped inspection if no strategy collision exists.
                entry.insert(key.to_owned());
            }
        }
    }
    // Also watch any optional Moose taker onchain market-rate / MON signals defined in the Monte StrategyConfig!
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
    // In `--doctor` mode we don't construct `PublisherService` (no keys or RPC required to verify live Monte feeds!).
    let service = if cli.doctor {
        None
    } else {
        // Disable NATS valuation ingestion in PublisherService so NATS and in-process SignalGraph never collide.
        let modules = build_modules(&cfg, effective_shadow)?;
        Some(PublisherService::new_with_modules(
            cfg.clone(),
            valuations.clone(),
            shorts,
            false,
            cli.shadow_mode,
            modules,
        )?)
    };

    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_for_thread = stop_flag.clone();
    let nats_addr = cfg.monte.nats_addr.clone();
    let valuations_for_thread = valuations.clone();
    let effective_silence_secs = cli
        .max_feed_silence_secs
        .unwrap_or(cfg.monte.max_feed_silence_secs);
    let stale_feed_age_ns = (effective_silence_secs.max(1.0) * 1e9) as u64;
    let feed_health: Arc<std::sync::Mutex<BTreeMap<String, bool>>> =
        Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let feed_health_for_thread = feed_health.clone();
    let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();

    // Dedicated OS thread owns the non-Send `MarketDataEngine` + `SignalGraph` + `VenueEventLoop`.
    let engine_thread = std::thread::Builder::new()
        .name("monte-signal-graph".to_owned())
        .spawn(move || {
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
                    let _ = ready_tx.send(Err(anyhow!("failed to build Monte MarketDataEngine: {err:?}")));
                    return;
                }
            };
            let feed_deps_map = compute_signal_feed_dependencies(
                &strategy_cfg.signals,
                &feed_instruments,
                &engine.signal_graph,
                &registry,
            );
            let watched_signals: Vec<WatchedSignal> = watched_signal_keys
                .into_iter()
                .map(|(signal_id, valuation_keys)| {
                    let required_feeds = feed_deps_map
                        .get(&signal_id)
                        .cloned()
                        .unwrap_or_else(|| feed_instruments.clone());
                    WatchedSignal {
                        signal_id,
                        valuation_keys,
                        required_feeds,
                    }
                })
                .collect();
            let _ = ready_tx.send(Ok(()));

            let mut event_loop = VenueEventLoop::live(clock_config);
            let mut sequences = FeedSequences::default();
            let mut silence = FeedSilence::new(stale_feed_age_ns, &per_instrument_silence);
            let mut last_heartbeat = Instant::now();

            while !stop_for_thread.load(Ordering::Relaxed) {
                match NatsClient::connect(&nats_addr, "monte-prop-amm-inprocess", &subjects) {
                    Ok(mut client) => {
                        info!(
                            addr = %nats_addr,
                            feeds = subjects.len(),
                            watched_signals = watched_signals.len(),
                            "in-process Monte SignalGraph connected to NATS"
                        );
                        while !stop_for_thread.load(Ordering::Relaxed) {
                            let now_ns = engine.set_live_now_ns(now_unix_ns());
                            let mut state_changed = false;

                            if silence.hold_silent(&mut engine, now_ns) {
                                state_changed = true;
                            }
                            if sequences.release_expired_holds(&mut engine, now_ns) {
                                state_changed = true;
                            }

                            // Fire due TimeClock ticks only once no NATS packet is waiting (packets go first).
                            let clock_due = event_loop
                                .next_live_clock_ns()
                                .is_some_and(|next| next <= now_ns)
                                && !client.has_pending_data().unwrap_or(false);
                            if clock_due {
                                let mut handler = InProcessEventHandler { engine: &mut engine };
                                let _ = event_loop.process_live_clock(now_ns, &mut handler);
                                sync_watched_valuations(&engine, &watched_signals, &valuations_for_thread, now_ns);
                                last_heartbeat = Instant::now();
                                continue;
                            }

                            if state_changed || last_heartbeat.elapsed() >= VALUATION_HEARTBEAT_INTERVAL {
                                sync_watched_valuations(&engine, &watched_signals, &valuations_for_thread, now_ns);
                                last_heartbeat = Instant::now();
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
                                    Duration::from_nanos(wait_ns).clamp(Duration::from_millis(1), MAX_NATS_POLL_TIMEOUT)
                                }
                                None => MAX_NATS_POLL_TIMEOUT,
                            };

                            match client.next_message_timeout(timeout) {
                                Ok(Some(msg)) => {
                                    if let Ok(Some(env)) = parse_market_data_envelope(&msg.payload) {
                                        let rx_ns = engine.set_live_now_ns(now_unix_ns());
                                        sequences.observe(&mut engine, &env.meta, rx_ns);
                                        silence.heard_envelope(&engine, &env, rx_ns);
                                        if let Some(packet) = env.packet {
                                            let skip_age = !silence.last_envelope_was_new(packet.instrument())
                                                || is_unexpected_snapshot(&packet, &engine);
                                            if !skip_age {
                                                update_feed_age(
                                                    &mut engine,
                                                    &packet,
                                                    &env.meta,
                                                    rx_ns,
                                                    stale_feed_age_ns,
                                                );
                                            }
                                            if let Some(filtered) =
                                                without_seeded_recorder_snapshots(packet, &engine, &mut sequences)
                                            {
                                                let mut handler = InProcessEventHandler { engine: &mut engine };
                                                let _ = event_loop.process_live_packet(filtered, rx_ns, &mut handler);
                                            }
                                        }
                                        sync_watched_valuations(
                                            &engine,
                                            &watched_signals,
                                            &valuations_for_thread,
                                            rx_ns,
                                        );
                                        if let Ok(mut fh) = feed_health_for_thread.lock() {
                                            for inst in &feed_instruments {
                                                fh.insert(inst.as_str().to_owned(), engine.feed_is_valid(inst));
                                            }
                                        }
                                        last_heartbeat = Instant::now();
                                    }
                                }
                                Ok(None) => continue,
                                Err(err) => {
                                    warn!(error = %err, "Monte NATS read failed; invalidating watched marks and reconnecting");
                                    for inst in &feed_instruments {
                                        engine.set_feed_stale(inst, true);
                                    }
                                    for w in &watched_signals {
                                        for k in &w.valuation_keys {
                                            valuations_for_thread.invalidate(k.clone(), "monte-inprocess:disconnect");
                                        }
                                    }
                                    // Preserve tracked sequences & active gap holds across NATS reconnect so
                                    // any messages dropped during the outage still trigger a real 10s gap hold!
                                    sequences.on_reconnect(&feed_instruments);
                                    silence = FeedSilence::new(stale_feed_age_ns, &per_instrument_silence);
                                    break;
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, addr = %nats_addr, "failed to connect Monte NATS; retrying in 1s");
                        std::thread::sleep(Duration::from_secs(1));
                    }
                }
            }
        })?;

    // Fail fast if Monte SignalGraph / MarketDataEngine construction failed inside worker thread.
    ready_rx
        .await
        .context("Monte engine worker exited before reporting readiness")??;

    if cli.doctor {
        println!(
            "=== Monte In-Process Signal Doctor ({}s on {}, channel={}) ===",
            cli.listen_secs, cfg.monte.nats_addr, channel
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

    #[test]
    fn loads_example_monte_signals_and_builds_real_market_data_engine() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/monte_signals.example.json");
        let raw = std::fs::read_to_string(&path).expect("read config/monte_signals.example.json");
        let loaded = load_monte_config(&raw).expect("parse monte_signals.example.json");
        assert_eq!(loaded.source_kind, "StrategyConfig");
        assert_eq!(loaded.strategy.feeds.len(), 3);
        assert_eq!(loaded.strategy.signals.len(), 5);

        let registry = SignalRegistry::with_builtins();
        EventLoopClockConfig::from_signal_configs(&loaded.strategy.signals)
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
        // 1. Clean initial message on s1 seq=0 -> not gapped
        seqs.observe(&mut engine, &meta("s1", 0), 1_000_000_000);
        assert!(!engine.feed_is_gapped(&inst));

        // 2. NATS reconnect MUST preserve sequence tracking and catch gap seq 0 -> 5!
        seqs.on_reconnect(std::slice::from_ref(&inst));
        seqs.observe(&mut engine, &meta("s1", 5), 2_000_000_000);
        assert!(engine.feed_is_gapped(&inst), "gap across NATS reconnect must hold feed gapped");

        // 3. Session change at seq=0 while inside 10s hold MUST NOT prematurely clear the gap hold!
        seqs.observe(&mut engine, &meta("s2", 0), 3_000_000_000);
        assert!(engine.feed_is_gapped(&inst), "session change at seq 0 must not clear active hold");

        // 4. After 10s hold expires cleanly, a new session starting mid-stream at seq=3 (> 0)
        //    MUST immediately re-enter the 10s gap hold!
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
                // Hardcoded feed subscription absent from the signal JSON!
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
                // Hardcoded direct feed AND hardcoded upstream signal dep, both absent from JSON!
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
}
