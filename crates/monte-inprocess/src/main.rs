//! In-process Monte SignalGraph + PropAMM publisher binary.
//!
//! Runs Monte's exact `MarketDataEngine` and `SignalGraph` directly inside the
//! PropAMM publisher process on a dedicated market-data OS thread:
//! - Constructs `SignalRegistry` and `MarketDataEngine::from_signal_configs_and_feeds`
//!   inside its owning thread (`Box<dyn Signal>` is `!Send`), propagating startup errors back.
//! - Subscribes to Monte's live NATS market-data subjects for all feeds extracted from
//!   `StrategyConfig.feeds[*].params["instrument"]`.
//! - Executes Monte's full packet lifecycle (`set_live_now_ns`, `on_packet_signal_notifications`,
//!   `on_before_end_of_packet`, `on_after_packet`) and updates ONLY watched signals that actually
//!   emitted notifications — ensuring quiet feeds expire rather than getting refreshed by busy feeds.
//! - Runs `PublisherService` with `accept_nats_valuations = false` so NATS never races with the
//!   in-process `MarketDataEngine` (while still consuming NATS offchain short positions if configured).

use anyhow::{Context, Result, anyhow, bail};
use clap::Parser;
use monte_config::StrategyConfig;
use monte_core::{InstrumentId, SignalId};
use monte_engine::MarketDataEngine;
use monte_market_data::live_consume::{
    NatsClient, market_data_subject_for_instrument, parse_market_data_envelope,
};
use monte_signals::SignalRegistry;
use prop_amm_bot::load_dotenv_file;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::config::BotConfig;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::{oneshot, watch};
use tracing::{info, warn};

#[derive(Parser)]
#[command(
    name = "monte-prop-amm-inprocess",
    about = "Run Monte's MarketDataEngine + SignalGraph in-process to drive PropAMM price updates"
)]
struct Cli {
    /// Path to PropAMM bot configuration (TOML or JSON).
    #[arg(short, long)]
    config: PathBuf,
    /// Path to Monte strategy/valuation JSON defining feeds and valuation signals.
    #[arg(short, long)]
    monte_strategy: Option<PathBuf>,
    /// Market-data NATS channel ("default" for finalized onchain blocks, or "proposed").
    #[arg(long, default_value = "default")]
    channel: String,
    /// Seconds of feed silence before marking a feed stale in `MarketDataEngine`.
    #[arg(long, default_value_t = 5.0)]
    max_feed_silence_secs: f64,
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

fn main() -> Result<()> {
    // Load `.env` BEFORE building Tokio runtime so `set_var` executes single-threaded.
    // SAFETY: No threads have been spawned yet.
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
    rt.block_on(async_main())
}

async fn async_main() -> Result<()> {
    let cli = Cli::parse();
    let cfg = BotConfig::load(&cli.config)?;
    let strategy_path = cli
        .monte_strategy
        .or_else(|| cfg.monte.monte_strategy_json.as_ref().map(PathBuf::from))
        .context("provide --monte-strategy or set monte.monte_strategy_json in config")?;

    let raw_strategy = std::fs::read_to_string(&strategy_path)
        .with_context(|| format!("failed to read Monte strategy file {}", strategy_path.display()))?;
    let strategy_cfg: StrategyConfig =
        serde_json::from_str(&raw_strategy).context("failed to parse Monte StrategyConfig JSON")?;

    let feed_instruments = extract_feed_instruments(&strategy_cfg);
    if feed_instruments.is_empty() {
        bail!("Monte strategy config defines zero market-data feeds (expected feeds[*].instrument)");
    }
    let subjects: Vec<String> = feed_instruments
        .iter()
        .map(|inst| market_data_subject_for_instrument(inst, &cli.channel))
        .collect();

    // Map Monte SignalIds -> configured token valuation key(s).
    let mut watched_by_signal: HashMap<SignalId, Vec<String>> = HashMap::new();
    for tok in &cfg.monte.tokens {
        if let Some(key) = tok.monte_valuation_key.clone() {
            watched_by_signal
                .entry(SignalId::from(key.as_str()))
                .or_default()
                .push(key);
        }
    }

    let valuations = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    // Disable NATS valuation ingestion in PublisherService so NATS and in-process SignalGraph never collide!
    let service = PublisherService::new_with_nats_options(cfg.clone(), valuations.clone(), shorts, false)?;

    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_for_thread = stop_flag.clone();
    let nats_addr = cfg.monte.nats_addr.clone();
    let valuations_for_thread = valuations.clone();
    let silence_limit = Duration::from_secs_f64(cli.max_feed_silence_secs.max(0.5));
    let (ready_tx, ready_rx) = oneshot::channel::<Result<()>>();

    // Dedicated OS thread owns the non-Send `MarketDataEngine` + `SignalGraph`.
    let engine_thread = std::thread::Builder::new()
        .name("monte-signal-graph".to_owned())
        .spawn(move || {
            let registry = SignalRegistry::with_builtins();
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
            let _ = ready_tx.send(Ok(()));

            let mut last_feed_seen: HashMap<InstrumentId, Instant> = HashMap::new();
            let mut feed_marked_stale: HashSet<InstrumentId> = HashSet::new();
            let watched_ids: Vec<SignalId> = watched_by_signal.keys().cloned().collect();

            while !stop_for_thread.load(Ordering::Relaxed) {
                match NatsClient::connect(&nats_addr, "monte-prop-amm-inprocess", &subjects) {
                    Ok(mut client) => {
                        info!(
                            addr = %nats_addr,
                            feeds = subjects.len(),
                            watched_signals = watched_ids.len(),
                            "in-process Monte SignalGraph connected to NATS"
                        );
                        while !stop_for_thread.load(Ordering::Relaxed) {
                            // Check per-feed silence and mark silent feeds stale independently!
                            let now_inst = Instant::now();
                            let live_ns = now_unix_ns();
                            for inst in &feed_instruments {
                                if let Some(seen) = last_feed_seen.get(inst) {
                                    if now_inst.duration_since(*seen) > silence_limit
                                        && feed_marked_stale.insert(inst.clone())
                                    {
                                        engine.set_feed_stale(inst, true);
                                        let notifs = engine.set_now_ns(live_ns);
                                        apply_signal_notifications(
                                            &engine,
                                            &notifs,
                                            &watched_by_signal,
                                            &valuations_for_thread,
                                            live_ns,
                                        );
                                    }
                                }
                            }

                            match client.next_message_timeout(Duration::from_millis(50)) {
                                Ok(Some(msg)) => {
                                    if let Ok(Some(env)) = parse_market_data_envelope(&msg.payload) {
                                        let inst = env.meta.instrument.clone();
                                        last_feed_seen.insert(inst.clone(), Instant::now());
                                        if feed_marked_stale.remove(&inst) {
                                            engine.set_feed_stale(&inst, false);
                                        }
                                        if let Some(packet) = env.packet {
                                            let ts_ns = engine.set_live_now_ns(now_unix_ns());
                                            let mut notifs = engine.on_packet_signal_notifications(packet);
                                            notifs.extend(engine.on_before_end_of_packet());
                                            notifs.extend(engine.on_after_packet());
                                            apply_signal_notifications(
                                                &engine,
                                                &notifs,
                                                &watched_by_signal,
                                                &valuations_for_thread,
                                                ts_ns,
                                            );
                                        }
                                    }
                                }
                                Ok(None) => continue,
                                Err(err) => {
                                    warn!(error = %err, "Monte NATS read failed; invalidating watched marks and reconnecting");
                                    for keys in watched_by_signal.values() {
                                        for k in keys {
                                            valuations_for_thread.invalidate(k.clone(), "monte-inprocess:disconnect");
                                        }
                                    }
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

    let (tx, rx) = watch::channel(false);
    let stop_for_sig = stop_flag.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        stop_for_sig.store(true, Ordering::Relaxed);
        let _ = tx.send(true);
    });

    let res = service.run(rx).await;
    stop_flag.store(true, Ordering::Relaxed);
    let _ = engine_thread.join();
    res
}

/// Applies ONLY signals that actually emitted a notification in this cycle so quiet feeds
/// properly age out rather than having their timestamps refreshed by unrelated busy feeds.
fn apply_signal_notifications(
    engine: &MarketDataEngine,
    notifications: &[monte_signals::SignalNotification],
    watched_by_signal: &HashMap<SignalId, Vec<String>>,
    valuations: &ValuationStore,
    timestamp_ns: u64,
) {
    let mut updated_ids: HashSet<&SignalId> = HashSet::new();
    for n in notifications {
        if watched_by_signal.contains_key(&n.id) {
            updated_ids.insert(&n.id);
        }
    }
    for sig_id in updated_ids {
        let Some(keys) = watched_by_signal.get(sig_id) else {
            continue;
        };
        match engine.signal_snapshot(sig_id) {
            Some(snap) if snap.is_valid => {
                if let Some(px) = snap.value.as_f64() {
                    for k in keys {
                        valuations.update_with_timestamp(
                            k.clone(),
                            px,
                            true,
                            Some(timestamp_ns),
                            "monte-inprocess",
                        );
                    }
                } else {
                    for k in keys {
                        valuations.invalidate(k.clone(), "monte-inprocess");
                    }
                }
            }
            _ => {
                for k in keys {
                    valuations.invalidate(k.clone(), "monte-inprocess");
                }
            }
        }
    }
}
