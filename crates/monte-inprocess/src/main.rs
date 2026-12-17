//! In-process Monte SignalGraph + PropAMM publisher binary.
//!
//! Runs Monte's exact `MarketDataEngine` and `SignalGraph` directly inside the
//! PropAMM publisher process on a dedicated market-data thread:
//! - Subscribes to Monte's live NATS market-data subjects for all feeds in your
//!   Monte `strategy.json` / `valuation.json`.
//! - Evaluates your configured Monte signals on every tick and writes fresh USD
//!   valuations straight into `ValuationStore` in memory (zero extra network hop).
//! - Simultaneously runs `PublisherService` (which also listens to Monte
//!   `strategy.*.status` NATS subjects for offchain short positions).

use anyhow::{Context, Result, bail};
use clap::Parser;
use monte_config::StrategyConfig;
use monte_core::SignalId;
use monte_engine::MarketDataEngine;
use monte_market_data::live_consume::{
    NatsClient, market_data_subject_for_instrument, parse_market_data_envelope,
};
use monte_signals::{SignalGraph, SignalRegistry};
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::config::BotConfig;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::watch;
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
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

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

    let registry = SignalRegistry::with_builtins();
    let signal_graph = SignalGraph::from_configs(&strategy_cfg.signals, &registry)
        .map_err(|e| anyhow::anyhow!("failed to build Monte SignalGraph: {e:?}"))?;

    let feed_instruments: Vec<_> = strategy_cfg.feeds.iter().map(|f| f.instrument.clone()).collect();
    if feed_instruments.is_empty() {
        bail!("Monte strategy config defines zero market-data feeds");
    }
    let subjects: Vec<String> = feed_instruments
        .iter()
        .map(|inst| market_data_subject_for_instrument(inst, &cli.channel))
        .collect();

    // Map configured token valuation keys to Monte SignalIds.
    let watched_signals: Vec<(String, SignalId)> = cfg
        .monte
        .tokens
        .iter()
        .filter_map(|tok| {
            let key = tok.monte_valuation_key.clone()?;
            Some((key.clone(), SignalId::from(key)))
        })
        .collect();

    let valuations = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    let service = PublisherService::new(cfg.clone(), valuations.clone(), shorts)?;

    let stop_flag = Arc::new(AtomicBool::new(false));
    let stop_for_thread = stop_flag.clone();
    let nats_addr = cfg.monte.nats_addr.clone();
    let valuations_for_thread = valuations.clone();

    // Dedicated OS thread for deterministic Monte MarketDataEngine + SignalGraph processing.
    let engine_thread = std::thread::Builder::new()
        .name("monte-signal-graph".to_owned())
        .spawn(move || {
            let mut engine = MarketDataEngine::new(signal_graph, feed_instruments);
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
                            match client.next_message_timeout(Duration::from_millis(100)) {
                                Ok(Some(msg)) => {
                                    if let Ok(Some(env)) = parse_market_data_envelope(&msg.payload) {
                                        if let Some(packet) = env.packet {
                                            let _ = engine.on_packet(packet);
                                            for (key, sig_id) in &watched_signals {
                                                if let Some(snap) = engine.signal_snapshot(sig_id) {
                                                    if let Some(px) = snap.value.as_f64() {
                                                        valuations_for_thread.update(
                                                            key.clone(),
                                                            px,
                                                            snap.is_valid,
                                                            "monte-inprocess",
                                                        );
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                Ok(None) => continue,
                                Err(err) => {
                                    warn!(error = %err, "Monte NATS read failed; reconnecting");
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
