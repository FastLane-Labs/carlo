use anyhow::Result;
use clap::{Parser, Subcommand};
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::rpc::RpcClient;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::config::BotConfig;
use prop_amm_core::gas_scaler::GasScaler;
use prop_amm_core::wire::{format_address, parse_address};
use std::path::PathBuf;
use tokio::sync::watch;

#[derive(Parser)]
#[command(name = "prop-amm-bot", about = "Monte-fed PropAMM price/risk publisher for Monad")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate a TOML or JSON configuration file and print auto-scaled gas estimates.
    CheckConfig {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Inspect onchain MIP-8 Page 0 state, defenses, listed tokens, and auto-scaled gas limits.
    Inspect {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Run the live PropAMM publisher connected to Monte NATS and Monad RPC.
    Run {
        #[arg(short, long)]
        config: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Command::CheckConfig { config } => {
            let cfg = BotConfig::load(&config)?;
            let scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);
            let n = cfg.monte.tokens.len().max(1);
            let c = cfg.monte.categories.len().max(1);
            let scaled = scaler.compute(1, n, c);
            println!("Config OK: {}", config.display());
            println!("  PropAMM:             {}", cfg.contract.prop_amm_address);
            println!("  Configured tokens:   {} / 20", cfg.monte.tokens.len());
            println!("  Regular cadence:     max_blocks={:?} move_bps={:?} spread_pct={:?}",
                cfg.cadence.regular.max_blocks,
                cfg.cadence.regular.price_move_bps,
                cfg.cadence.regular.spread_move_pct
            );
            println!("  FastLane enabled:    {} (bid={} MON, triggers: max_blocks={:?} move_bps={:?} spread_pct={:?})",
                cfg.cadence.fastlane.enabled,
                cfg.cadence.fastlane.bid_mon,
                cfg.cadence.fastlane.triggers.max_blocks,
                cfg.cadence.fastlane.triggers.price_move_bps,
                cfg.cadence.fastlane.triggers.spread_move_pct
            );
            println!("  Auto-scaled gas:     price_direct={} price_al={} price_fastlane={} risk={} wrapper={}",
                scaled.price_push_direct,
                scaled.price_push_access_list,
                scaled.price_push_fastlane,
                scaled.risk_push,
                scaled.wrapper_push
            );
            Ok(())
        }
        Command::Inspect { config } => {
            let cfg = BotConfig::load(&config)?;
            let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
            let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
            let head = rpc.latest_block_head().await?;
            let state = rpc.read_prop_amm_state(prop_amm).await?;
            let scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);
            let scaled = scaler.compute(state.registry_generation, state.token_count, state.category_count);

            println!("=== Onchain PropAMM State ({}) ===", format_address(&prop_amm));
            println!("Block: {}  BaseFee: {:.2} gwei", head.block_number, (head.base_fee_wei as f64) / 1e9);
            println!(
                "Layout v{}  Gen={}  Tokens={}/20  Categories={}  PriceSeq={}  PostedBlock={}",
                state.layout_version,
                state.registry_generation,
                state.token_count,
                state.category_count,
                state.price_sequence,
                state.posted_block
            );
            println!(
                "Paused={}  Enabled={}  RiskReady={}  WrapperReady={}  MaxAge={}  WidenPerBlock={:.2}bp",
                state.paused,
                state.enabled,
                state.risk_ready,
                state.wrapper_ready,
                state.max_age,
                f64::from(state.widen_per_block_units) / 100.0
            );
            println!("TakerContract: {}", format_address(&state.taker_contract));
            println!("DefenseConfig: {:?}", state.defense);
            println!(
                "Auto-scaled gas limits: price_direct={} price_al={} price_fastlane={} risk={} wrapper={}",
                scaled.price_push_direct,
                scaled.price_push_access_list,
                scaled.price_push_fastlane,
                scaled.risk_push,
                scaled.wrapper_push
            );
            for tok in &state.tokens {
                println!(
                    "  [{}] {}  dec={} cat={} rebasing={} enabled={} bid={:.2}bp ask={:.2}bp",
                    tok.index,
                    format_address(&tok.address),
                    tok.decimals,
                    tok.category,
                    tok.is_rebasing,
                    tok.enabled,
                    f64::from(tok.bid_spread_units) / 100.0,
                    f64::from(tok.ask_spread_units) / 100.0
                );
            }
            Ok(())
        }
        Command::Run { config } => {
            let cfg = BotConfig::load(&config)?;
            let valuations = ValuationStore::new();
            let shorts = OffchainShortStore::new();
            let service = PublisherService::new(cfg, valuations, shorts)?;

            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            service.run(rx).await
        }
    }
}
