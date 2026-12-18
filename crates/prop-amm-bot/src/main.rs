use anyhow::Result;
use clap::{Parser, Subcommand};
use prop_amm_bot::cli_tools::{
    SetupPlanOptions, cmd_doctor, cmd_init_keys, cmd_inspect, cmd_plan_setup, cmd_plan_upgrade,
    cmd_shadow_swap,
};
use prop_amm_bot::{load_config_for_run, load_dotenv_file};
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::config::{BotConfig, ShadowMode};
use prop_amm_core::gas_scaler::GasScaler;
use std::path::{Path, PathBuf};
use tokio::sync::watch;

#[derive(Parser)]
#[command(name = "prop-amm-bot", about = "Monte-fed PropAMM price/risk publisher & Moose taker for Monad")]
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
    /// Inspect onchain MIP-8 Page 0 state atomically via `getPoolData(0, 20)` plus roles, factory, caps & pairs.
    Inspect {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Run live pre-flight diagnostics across RPC, Factory, PropAMM state/caps/pairs, .env hot keys,
    /// FastLane, Moose API, and live Monte NATS feeds.
    Doctor {
        #[arg(short, long)]
        config: PathBuf,
        /// Seconds to listen for live Monte NATS valuations, offchain shorts, and taker rates.
        #[arg(long, default_value_t = 5)]
        listen_secs: u64,
        /// Permit placeholder zero PropAMM address when testing pre-deploy templates.
        #[arg(long)]
        allow_template: bool,
    },
    /// Simulate a Maker swap onchain via `PropAMM.shadowSimulateSwap` (works with shadowMode on or off).
    ShadowSwap {
        #[arg(short, long)]
        config: PathBuf,
        /// Input token symbol (from `[[monte.tokens]]`) or `0x` address.
        #[arg(long)]
        token_in: String,
        /// Output token symbol (from `[[monte.tokens]]`) or `0x` address.
        #[arg(long)]
        token_out: String,
        /// Human-readable input amount (e.g. `1000` for 1000 USDC).
        #[arg(long)]
        amount: f64,
    },
    /// Generate fresh least-privilege hot bot keys into `.env` (chmod 0600) and print ONLY public addresses.
    /// NEVER puts a cold PropAMM `admin` key into `.env`.
    InitKeys {
        /// Number of rotating updater EOAs to generate (1..=16).
        #[arg(long, default_value_t = 3)]
        updaters: usize,
        /// Omit generating a dedicated `PROP_AMM_GAS_REFILLER_KEY`.
        #[arg(long)]
        no_refiller: bool,
        /// Also generate a dedicated `PROP_AMM_LENDING_MANAGER_KEY` for automated Neverland/Euler maintenance.
        #[arg(long)]
        with_lending: bool,
        /// Output file path (default: `.env`).
        #[arg(short, long, default_value = ".env")]
        out: PathBuf,
        /// Overwrite output file if it already exists.
        #[arg(long)]
        force: bool,
    },
    /// Diff config & `.env` public addresses against chain state and print exact copy-paste `cast send`
    /// admin commands (keeping your cold `admin` key offline).
    PlanSetup {
        #[arg(short, long)]
        config: PathBuf,
        /// Do not include `setShadowMode(true)` first (default enables onchain shadow mode before going live).
        #[arg(long)]
        no_shadow_first: bool,
        /// Default per-token inventory cap in USD for tokens currently at cap 0.
        #[arg(long, default_value_t = 100_000.0)]
        token_cap_usd: f64,
        /// Default per-category inventory cap in USD for categories currently at cap 0.
        #[arg(long, default_value_t = 100_000.0)]
        category_cap_usd: f64,
        /// Optional already-deployed `PropAMMMooseTaker` address to include in `setTakerContract`.
        #[arg(long)]
        taker_address: Option<String>,
        /// Optional reference USD price(s) for dynamically priced tokens (repeatable, e.g. `--price WMON=0.05 --price WETH=2500`).
        /// Used for `tokenCap` raw-unit sizing and initial `addNewToken` marks when onchain marks are not yet live.
        #[arg(long = "price", value_name = "SYMBOL=USD")]
        ref_prices: Vec<String>,
        /// Permit placeholder zero PropAMM address (emits full fresh-deploy setup script).
        #[arg(long)]
        allow_template: bool,
        /// Skip live RPC diffing and emit the complete setup script offline.
        #[arg(long)]
        offline: bool,
    },
    /// Check `PropAMMFactory.getLatestImpl()` vs your pool's dedicated beacon and print the voluntary
    /// admin `upgradeTo` command if a newer official implementation is available.
    PlanUpgrade {
        #[arg(short, long)]
        config: PathBuf,
        /// Optional override for `contract.factory_address`.
        #[arg(long)]
        factory: Option<String>,
    },
    /// Run the PropAMM publisher connected to Monte NATS and Monad RPC.
    /// Supports `--shadow-mode local` (zero onchain txs, no keys needed) and
    /// `--shadow-mode onchain` (real valuation/risk updates against a `shadowMode == true` PropAMM
    /// + live onchain simulated swaps, with all real external & taker trades disabled).
    Run {
        #[arg(short, long)]
        config: PathBuf,
        /// Override `[shadow].mode`: `off` (live), `local` (zero txs), or `onchain` (real updates + simulated swaps, trades disabled).
        #[arg(long)]
        shadow_mode: Option<ShadowMode>,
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
            println!("  Shadow mode default: {} (probe=${:.0} every {}s)", cfg.shadow.mode, cfg.shadow.probe_usd, cfg.shadow.probe_interval_secs);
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
            let taker_status = if !cfg.taker.enabled {
                "disabled"
            } else if cfg.taker.pairs.is_empty() {
                "active-idle (default Moose module, 0 pairs configured)"
            } else {
                "active (default Moose module)"
            };
            println!(
                "  Taker module:        {} (pairs={}, buffer={:.0}%, gas_mult={:.2}x, slippage={}bp, api={})",
                taker_status,
                cfg.taker.pairs.len(),
                cfg.taker.taker_volume_buffer * 100.0,
                cfg.taker.required_surplus_gas_multiplier,
                cfg.taker.moose_slippage_bps,
                cfg.taker.moose_api_url,
            );
            println!(
                "  Metrics exporter:    enabled={} (Prometheus/Grafana endpoint http://{}/metrics)",
                cfg.metrics.enabled,
                cfg.metrics.bind_addr,
            );
            Ok(())
        }
        Command::Inspect { config } => cmd_inspect(&config).await,
        Command::Doctor {
            config,
            listen_secs,
            allow_template,
        } => cmd_doctor(&config, listen_secs, allow_template).await,
        Command::ShadowSwap {
            config,
            token_in,
            token_out,
            amount,
        } => cmd_shadow_swap(&config, &token_in, &token_out, amount).await,
        Command::InitKeys {
            updaters,
            no_refiller,
            with_lending,
            out,
            force,
        } => cmd_init_keys(updaters, !no_refiller, with_lending, &out, force),
        Command::PlanSetup {
            config,
            no_shadow_first,
            token_cap_usd,
            category_cap_usd,
            taker_address,
            ref_prices,
            allow_template,
            offline,
        } => {
            let mut parsed_prices = std::collections::BTreeMap::new();
            for entry in &ref_prices {
                let (sym, px_str) = entry.split_once('=').ok_or_else(|| {
                    anyhow::anyhow!("invalid --price '{entry}'; expected SYMBOL=USD (e.g. --price WMON=0.05)")
                })?;
                let px: f64 = px_str.trim().parse().map_err(|_| {
                    anyhow::anyhow!("invalid USD price in --price '{entry}'")
                })?;
                if !px.is_finite() || px <= 0.0 {
                    anyhow::bail!("--price '{entry}' must be a finite positive USD price");
                }
                parsed_prices.insert(sym.trim().to_ascii_uppercase(), px);
            }
            cmd_plan_setup(
                &config,
                SetupPlanOptions {
                    enable_shadow_first: !no_shadow_first,
                    token_cap_usd,
                    category_cap_usd,
                    taker_address,
                    ref_prices_usd: parsed_prices,
                    allow_template,
                    offline,
                },
            )
            .await
        }
        Command::PlanUpgrade { config, factory } => cmd_plan_upgrade(&config, factory.as_deref()).await,
        Command::Run { config, shadow_mode } => {
            let cfg = load_config_for_run(&config, shadow_mode)?;
            let valuations = ValuationStore::new();
            let shorts = OffchainShortStore::new();
            let service = PublisherService::new_with_options(cfg, valuations, shorts, true, shadow_mode)?;

            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            service.run(rx).await
        }
    }
}
