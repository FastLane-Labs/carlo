use anyhow::Result;
use clap::{Parser, Subcommand};
use prop_amm_bot::load_dotenv_file;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::rpc::RpcClient;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::config::BotConfig;
use prop_amm_core::gas_scaler::GasScaler;
use prop_amm_core::wire::{format_address, parse_address};
use std::path::{Path, PathBuf};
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
        /// Permit placeholder zero PropAMM address when validating example templates.
        #[arg(long)]
        allow_template: bool,
    },
    /// Inspect onchain MIP-8 Page 0 state atomically via `getPoolData(0, 20)` and compare against config.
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

fn main() -> Result<()> {
    // Load `.env` BEFORE building the Tokio runtime so `set_var` runs single-threaded.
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
    match cli.command {
        Command::CheckConfig { config, allow_template } => {
            let cfg = BotConfig::load_with_options(&config, allow_template)?;
            let scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);
            let n = cfg.monte.tokens.len().max(1);
            let c = cfg.monte.categories.len().max(1);
            let scaled = scaler.compute(1, n, c);
            println!("Config OK: {}", config.display());
            println!("  PropAMM:             {}", cfg.contract.prop_amm_address);
            println!("  Configured tokens:   {} / 20", cfg.monte.tokens.len());
            println!(
                "  Regular cadence:     max_blocks={:?} move_bps={:?} spread_pct={:?} tx_valid_blocks={}",
                cfg.cadence.regular.max_blocks,
                cfg.cadence.regular.price_move_bps,
                cfg.cadence.regular.spread_move_pct,
                cfg.cadence.max_price_tx_age_blocks,
            );
            println!(
                "  FastLane enabled:    {} (bid={} MON, triggers: max_blocks={:?} move_bps={:?} spread_pct={:?})",
                cfg.cadence.fastlane.enabled,
                cfg.cadence.fastlane.bid_mon,
                cfg.cadence.fastlane.triggers.max_blocks,
                cfg.cadence.fastlane.triggers.price_move_bps,
                cfg.cadence.fastlane.triggers.spread_move_pct
            );
            println!(
                "  Auto-scaled gas:     price_direct={} price_al={} price_fastlane={} price_fastlane_al={} risk={} wrapper={} xstock_sync_1={}",
                scaled.price_push_direct,
                scaled.price_push_access_list,
                scaled.price_push_fastlane,
                scaled.price_push_fastlane_access_list,
                scaled.risk_push,
                scaled.wrapper_push,
                scaled.xstock_sync_base + scaled.xstock_sync_per_token,
            );
            println!(
                "  Lending maintenance: enabled={} (neverland={} targets={}, euler={} targets={})",
                cfg.lending.enabled,
                cfg.lending.neverland.enabled,
                cfg.lending.neverland.target_borrows_usd.len(),
                cfg.lending.euler.enabled,
                cfg.lending.euler.target_borrows_usd.len(),
            );
            println!(
                "  Moose taker:         enabled={} (pairs={}, buffer={:.0}%, gas_mult={:.2}x, slippage={}bp, api={})",
                cfg.taker.enabled,
                cfg.taker.pairs.len(),
                cfg.taker.taker_volume_buffer * 100.0,
                cfg.taker.required_surplus_gas_multiplier,
                cfg.taker.moose_slippage_bps,
                cfg.taker.moose_api_url,
            );
            Ok(())
        }
        Command::Inspect { config } => {
            let cfg = BotConfig::load(&config)?;
            let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
            let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
            let head = rpc.latest_block_head().await?;
            let tag = head.block_tag();
            let (snap, (native_floor_wei, native_target_wei)) = tokio::try_join!(
                rpc.read_prop_amm_state_at(prop_amm, &tag),
                rpc.read_native_reserve_config_at(prop_amm, &tag),
            )?;
            let scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);
            let scaled = scaler.compute(snap.registry_generation, snap.token_count, snap.category_count);

            println!("=== Onchain PropAMM State ({}) ===", format_address(&prop_amm));
            println!(
                "Block: {}  BaseFee: {:.2} gwei  NativeBalance: {:.4} MON (floor={:.4}, target={:.4})",
                snap.block_number,
                (snap.base_fee_per_gas as f64) / 1e9,
                (snap.native_balance_wei as f64) / 1e18,
                (native_floor_wei as f64) / 1e18,
                (native_target_wei as f64) / 1e18,
            );
            println!(
                "Layout v{}  Schema v{}  Gen={}  Tokens={}/20  Categories={}  PriceSeq={}  RiskSeq={}  WrapSeq={}  LendSeq={}",
                snap.layout_version,
                snap.schema_version,
                snap.registry_generation,
                snap.token_count,
                snap.category_count,
                snap.price_sequence,
                snap.risk_sequence,
                snap.wrapper_sequence,
                snap.lending_sequence,
            );
            println!(
                "Paused={}  Enabled={}  RiskReady={}  WrapperReady={}  AllTokensReady={}  PostedBlock={}  MaxAge={}  Widen={:.2}bp",
                snap.paused,
                snap.enabled,
                snap.risk_ready,
                snap.wrapper_ready,
                snap.all_tokens_policy_ready(),
                snap.posted_block,
                snap.max_age,
                f64::from(snap.widen_per_block_units) / 100.0
            );
            println!("Admin: {}", format_address(&snap.admin));
            println!("TakerContract: {}", format_address(&snap.taker_contract));
            println!("DefenseConfig: {:?}", snap.defense);
            println!(
                "Auto-scaled gas limits: price_direct={} price_al={} price_fastlane={} risk={} wrapper={} xstock_sync_1={}",
                scaled.price_push_direct,
                scaled.price_push_access_list,
                scaled.price_push_fastlane,
                scaled.risk_push,
                scaled.wrapper_push,
                scaled.xstock_sync_base + scaled.xstock_sync_per_token,
            );
            for tok in &snap.tokens {
                let addr_hex = format_address(&tok.address);
                let cfg_sym = cfg
                    .monte
                    .tokens
                    .iter()
                    .find(|t| t.address.eq_ignore_ascii_case(&addr_hex))
                    .map(|t| t.symbol.as_str())
                    .unwrap_or("<UNCONFIGURED>");
                let drift = if !tok.is_rebasing && tok.physical_balance != tok.accounted_units {
                    " [INVENTORY DRIFT: call syncInventory]"
                } else {
                    ""
                };
                println!(
                    "  [{}] {} ({}) dec={} cat={} rebasing={} en={} risk_ok={} wrap_ok={} mark={:?} phys={} acct={}{drift}",
                    tok.index,
                    addr_hex,
                    cfg_sym,
                    tok.decimals,
                    tok.category,
                    tok.is_rebasing,
                    tok.enabled,
                    tok.risk_ready,
                    tok.wrapper_ready,
                    tok.price_usd,
                    tok.physical_balance,
                    tok.accounted_units,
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
