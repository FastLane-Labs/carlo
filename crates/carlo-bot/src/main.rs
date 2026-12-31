use anyhow::Result;
use carlo_bot::cli_tools::{
    SetupPlanOptions, cmd_check_maker_off, cmd_disable_maker, cmd_doctor, cmd_init_keys,
    cmd_inspect, cmd_plan_setup, cmd_plan_upgrade, cmd_shadow_swap,
};
use carlo_bot::{
    RuntimeBuilder, load_config_for_run_with_diagnostics, load_dotenv_file,
    spawn_process_shutdown_signals, warn_ignored_config_keys,
};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::gas_scaler::GasScaler;
use clap::{Parser, Subcommand};
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(name = "carlo-bot", about = "Carlo — Monte-fed Maker + Taker execution bot for Monad")]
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
        /// Fail with a nonzero exit code if the file contains any ignored unknown keys.
        #[arg(long)]
        strict: bool,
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
        #[arg(long, default_value_t = 5)]
        listen_secs: u64,
        #[arg(long)]
        allow_template: bool,
    },
    /// Simulate a Maker swap onchain via `PropAMM.shadowSimulateSwap` (works with shadowMode on or off).
    ShadowSwap {
        #[arg(short, long)]
        config: PathBuf,
        #[arg(long)]
        token_in: String,
        #[arg(long)]
        token_out: String,
        #[arg(long)]
        amount: f64,
    },
    /// Generate fresh least-privilege hot bot keys into `.env` (chmod 0600) and print ONLY public addresses.
    InitKeys {
        #[arg(long, default_value_t = 3)]
        updaters: usize,
        #[arg(long)]
        no_refiller: bool,
        #[arg(long)]
        with_lending: bool,
        #[arg(short, long, default_value = ".env")]
        out: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// Diff config & `.env` public addresses against chain state and print copy-paste `cast send` commands.
    PlanSetup {
        #[arg(short, long)]
        config: PathBuf,
        #[arg(long)]
        no_shadow_first: bool,
        #[arg(long, default_value_t = 100_000.0)]
        token_cap_usd: f64,
        /// Enable only the named token (repeatable).
        #[arg(long = "enable-token", value_name = "SYMBOL")]
        enable_tokens: Vec<String>,
        /// Enable one direction of a pair (repeatable).
        #[arg(long = "enable-pair", value_name = "IN/OUT")]
        enable_pairs: Vec<String>,
        #[arg(long, default_value_t = 100_000.0)]
        category_cap_usd: f64,
        #[arg(long)]
        taker_address: Option<String>,
        #[arg(long = "price", value_name = "SYMBOL=USD")]
        ref_prices: Vec<String>,
        #[arg(long)]
        allow_template: bool,
        #[arg(long)]
        offline: bool,
    },
    /// Check `PropAMMFactory.getLatestImpl()` vs your pool's beacon and print the upgrade command.
    PlanUpgrade {
        #[arg(short, long)]
        config: PathBuf,
        #[arg(long)]
        factory: Option<String>,
    },
    /// Verify via block-hash-pinned RPC reads that `PropAMM` Maker quoting is disabled (`enabled=false`)
    /// in BOTH `finalized` and `latest` (exits non-zero if quoting is still active or inconsistent).
    CheckMakerOff {
        #[arg(short, long)]
        config: PathBuf,
        /// Also accept an admin-paused pool (`paused=true` in both `finalized` and `latest`).
        #[arg(long)]
        accept_paused: bool,
    },
    /// Submit `pushPrices(enabled=false, sides=0)` using configured updater keys and wait until BOTH
    /// `latest` and `finalized` confirm Maker quoting is disabled on chain.
    DisableMaker {
        #[arg(short, long)]
        config: PathBuf,
        /// Optional confirmation timeout in seconds (`0` = wait until finalized confirmation).
        #[arg(long, default_value_t = 0)]
        timeout_secs: u64,
    },
    /// Run the Carlo Maker + Taker daemon connected to Monte NATS and Monad RPC / execution events.
    Run {
        #[arg(short, long)]
        config: PathBuf,
        /// Override `[shadow].mode`: `off` (live), `local` (zero txs), or `onchain`.
        #[arg(long)]
        shadow_mode: Option<ShadowMode>,
        /// Pin the single-threaded Core OS thread to a specific Linux CPU core.
        #[arg(long)]
        pin_cpu: Option<usize>,
        /// Busy-poll the Core ingress event ring instead of parking in the kernel.
        #[arg(long)]
        busy_poll: bool,
    },
}

fn main() -> Result<()> {
    // SAFETY: Single-threaded process startup before Tokio threads spawn.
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
        Command::CheckConfig {
            config,
            allow_template,
            strict,
        } => {
            let (cfg, ignored) = BotConfig::load_with_diagnostics(&config, allow_template)?;
            for key in &ignored {
                eprintln!(
                    "warning: ignored unknown config key in {}: {key}",
                    config.display()
                );
            }
            if strict && !ignored.is_empty() {
                anyhow::bail!(
                    "config {} contains {} ignored unknown key(s)",
                    config.display(),
                    ignored.len()
                );
            }
            let scaler = GasScaler::new(
                cfg.gas.auto_gas_headroom_pct,
                cfg.cadence.fastlane.gas_overhead,
            );
            let n = cfg.monte.tokens.len().max(1);
            let c = cfg.monte.categories.len().max(1);
            let scaled = scaler.compute(1, n, c);
            println!("Config OK: {}", config.display());
            println!("  PropAMM:             {}", cfg.contract.prop_amm_address);
            println!(
                "  Shadow mode default: {} (probe=${:.0} every {}s)",
                cfg.shadow.mode, cfg.shadow.probe_usd, cfg.shadow.probe_interval_secs
            );
            println!("  Configured tokens:   {} / 20", cfg.monte.tokens.len());
            println!(
                "  Auto-scaled gas:     price_direct={} price_al={} price_fastlane={} price_fastlane_al={} risk={} wrapper={}",
                scaled.price_push_direct,
                scaled.price_push_access_list,
                scaled.price_push_fastlane,
                scaled.price_push_fastlane_access_list,
                scaled.risk_push,
                scaled.wrapper_push,
            );
            println!(
                "  Runtime tuning:      workers={} proposal_tree={} spin_us={} busy_poll={} pin_cpu={:?}",
                cfg.runtime.broadcast_workers,
                cfg.runtime.proposal_tree_capacity,
                cfg.runtime.precision_spin_window_us,
                cfg.runtime.busy_poll,
                cfg.runtime.pin_cpu,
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
            enable_tokens,
            enable_pairs,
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
                    anyhow::anyhow!("invalid --price '{entry}'; expected SYMBOL=USD")
                })?;
                let px: f64 = px_str
                    .trim()
                    .parse()
                    .map_err(|_| anyhow::anyhow!("invalid USD price in --price '{entry}'"))?;
                if !px.is_finite() || px <= 0.0 {
                    anyhow::bail!("--price '{entry}' must be a finite positive USD price");
                }
                parsed_prices.insert(sym.trim().to_ascii_uppercase(), px);
            }
            cmd_plan_setup(
                &config,
                SetupPlanOptions {
                    enable_shadow_first: !no_shadow_first,
                    enable_tokens,
                    enable_pairs,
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
        Command::PlanUpgrade { config, factory } => {
            cmd_plan_upgrade(&config, factory.as_deref()).await
        }
        Command::CheckMakerOff {
            config,
            accept_paused,
        } => cmd_check_maker_off(&config, accept_paused).await,
        Command::DisableMaker {
            config,
            timeout_secs,
        } => cmd_disable_maker(&config, timeout_secs).await,
        Command::Run {
            config,
            shadow_mode,
            pin_cpu,
            busy_poll,
        } => {
            let (shutdown_rx, prepare_rx, force_rx) = spawn_process_shutdown_signals();
            let (cfg, ignored) = load_config_for_run_with_diagnostics(&config, shadow_mode)?;
            warn_ignored_config_keys(&config, &ignored);
            let mut builder = RuntimeBuilder::standard(cfg, shadow_mode)
                .with_pin_cpu(pin_cpu)
                .with_prepare_shutdown(prepare_rx)
                .with_shutdown_cancellation(force_rx);
            if busy_poll {
                builder = builder.with_busy_poll(Some(true));
            }
            builder.run(shutdown_rx).await
        }
    }
}
