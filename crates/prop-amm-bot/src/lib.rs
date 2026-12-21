pub mod chain_feed;
pub mod cli_tools;
pub mod leader;
pub mod lending;
pub mod modules;
pub mod monte_nats;
pub mod moose;
pub mod publisher;
pub mod rpc;
pub mod state;
pub mod taker;

pub use modules::BotModules;
pub use prop_amm_core;

/// Loads a `BotConfig` for running the bot, automatically permitting a placeholder zero
/// `prop_amm_address` when running in `ShadowMode::Local` (either via CLI override or `[shadow].mode`).
pub fn load_config_for_run(
    config_path: &std::path::Path,
    shadow_mode: Option<prop_amm_core::config::ShadowMode>,
) -> anyhow::Result<prop_amm_core::config::BotConfig> {
    use prop_amm_core::config::{BotConfig, ShadowMode};
    let allow_zero = shadow_mode == Some(ShadowMode::Local);
    BotConfig::load_with_options(config_path, allow_zero).or_else(|e| {
        if shadow_mode.is_none() {
            let tmp = BotConfig::load_with_options(config_path, true)?;
            if tmp.shadow.mode == ShadowMode::Local {
                return Ok(tmp);
            }
        }
        Err(e)
    })
}

/// Zero-fork library entrypoint for downstream Rust binaries that customize one or more
/// subsystems via [`BotModules`].
///
/// Start from `BotModules::defaults(&cfg, effective_shadow)?`, replace only the module(s) you want
/// via `.with_*()`, and call this function. Hot-path module overrides (`PolicyModule`,
/// `ExecutionPricingModule`, `SendTimingModule`, `MetricsPublisherModule`) execute as direct
/// synchronous trait calls with nanosecond overhead — no IPC, no sidecar serialization, and no
/// fork of `carlo`.
pub async fn run_bot_with_modules(
    cfg: prop_amm_core::config::BotConfig,
    shadow_mode: Option<prop_amm_core::config::ShadowMode>,
    modules: BotModules,
    shutdown: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let valuations = state::ValuationStore::new();
    let shorts = state::OffchainShortStore::new();
    let service = publisher::PublisherService::new_with_modules(
        cfg,
        valuations,
        shorts,
        true,
        shadow_mode,
        modules,
    )?;
    service.run(shutdown).await
}

/// Minimal `.env` loader called once at process startup BEFORE spawning worker threads.
/// Does not overwrite variables already present in the process environment.
///
/// # Safety
/// Must only be called while the process is single-threaded (before starting Tokio/OS threads).
pub unsafe fn load_dotenv_file(path: &std::path::Path) {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let stripped = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((k, v)) = stripped.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() || std::env::var_os(key).is_some() {
            continue;
        }
        let mut val = v.trim();
        if (val.starts_with('"') && val.ends_with('"') && val.len() >= 2)
            || (val.starts_with('\'') && val.ends_with('\'') && val.len() >= 2)
        {
            val = &val[1..val.len() - 1];
        }
        // SAFETY: Caller guarantees single-threaded process startup before thread creation.
        unsafe {
            std::env::set_var(key, val);
        }
    }
}
