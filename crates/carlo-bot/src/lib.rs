//! Carlo execution bot & deterministic Core library (`carlo-bot`).
//!
//! Architecture:
//! 1. **Single-threaded deterministic Core (`EngineCore`)**: owns [`WorldState`] (including the
//!    first-class [`carlo_core::proposal_tree::ProposalTree`] DAG and zero-lock [`SignalState`])
//!    and one [`Strategy`] exclusively on a single optionally pinned & busy-polled OS thread.
//! 2. **1 unified [`Strategy`] trait + composable [`StandardStrategy`]**: drop-in users swap any
//!    of 4 pure `&mut self` sub-traits (`RiskPolicy`, `ExecutionPricer`, `SendScheduler`,
//!    `TakerPlanner`), while bespoke HFT teams implement [`Strategy`] directly with zero locks.
//! 3. **Parallel [`runtime::TxBroadcaster`] pool + async edges**: parallel secp256k1 signing,
//!    precision `send_at` spin release guarded by `AtomicU64` epoch, pluggable [`TxTransport`],
//!    pluggable [`chain_feed::ChainFeed`], pluggable [`CapitalManager`], and pluggable
//!    [`TelemetrySink`].
//! 4. **Deterministic offline [`ReplayRunner`]**: replays recorded `Event` streams through the
//!    exact production `EngineCore` & `Strategy` with zero Tokio runtime and zero network I/O.

pub mod chain_feed;
pub mod cli_tools;
pub mod core;
#[cfg(test)]
mod core_regression_tests;
#[cfg(test)]
mod core_tests;
pub mod leader;
pub mod lending;
pub mod maker_shutdown;
pub mod monte_nats;
pub mod moose;
pub mod moose_stream;
pub mod planning;
pub mod protocol;
pub mod refill_worker;
pub mod replay;
pub mod rpc;
pub mod runtime;
pub mod signals;
pub mod strategy;
pub mod telemetry;
pub mod tracker;
pub mod venues;
pub mod world;

pub use carlo_core;
pub use carlo_venues;
pub use carlo_venues::{PoolStateDecoder, VenueSnapshotReader, VenueStore, VenueTriggerEvent};
pub use core::EngineCore;
pub use leader::LeaderBlockInfo;
pub use maker_shutdown::{
    ConfirmedMakerDisable, MakerShutdownConfig, MakerShutdownController, MakerShutdownStatus,
    inspect_maker_control_pair, spawn_process_shutdown_signals,
};
pub use moose::{
    MooseClient, MooseDepthAnchor, MooseDepthSnapshot, MooseDepthStreamMeta, MooseExecutablePlan,
    MooseGasBand, MooseRoute, MooseRouteHop, MooseRoutePool, compute_moose_pre_engine_buffer,
    compute_shared_depth_trigger,
};
pub use moose_stream::{
    MOOSE_DEPTH_LIFETIME_MS, MOOSE_DEPTH_MAX_FUTURE_SKEW_MS, MOOSE_DEPTH_SILENCE_TIMEOUT,
    MOOSE_DEPTH_STREAM_MAX_PAIRS, MooseDepthBook, MooseDepthMailbox, MooseDepthStream,
    MooseDepthStreamConfig, MooseDepthStreamEvent, MooseDepthStreamOpenError,
    is_anchor_fresh_unix_ms, is_depth_version_fresh_unix_ms, normalize_depth_stream_pairs,
    parse_depth_stream_line, spawn_moose_depth_stream, spawn_moose_depth_stream_into_mailbox,
};
pub use protocol::{
    Action, ActionBuf, CancelSelector, Command, Event, LendingExposureCoverage,
    MooseDepthAnchorUpdate, ProviderReadStatus, SignedTxEnvelope, TxDispatch, VenueRpcUpdate,
};
pub use replay::ReplayRunner;
pub use rpc::{RpcBatchRequest, RpcClient, RpcClientConfig};
pub use runtime::{
    CapitalCycleInput, CapitalCycleOutcome, CapitalManager, CustomSendError,
    DefaultLendingCapitalManager, DirectPollResult, EffectHandler, EventSender,
    InlineEventProcessor, NoopCapitalManager, NoopEffectHandler, NoopJournalSink,
    OnchainLendingExposures, RpcTxTransport, RuntimeBuilder, RuntimeContext, TxJournalSink,
    TxTransport,
};
pub use signals::{AuxSlot, RateSlot, SIDE_ASK, SIDE_BID, SIDES_BOTH, SignalDelta, SignalState, ValSlot, scoped_key};
pub use strategy::{
    DefaultExecutionPricer, DefaultRiskPolicy, DefaultSendScheduler, ExecutionPricer,
    MooseTakerPlanner, NoopTakerPlanner, RiskPolicy, RiskPushDecision, SendScheduler,
    StandardStrategy, Strategy, TakerPlanner, TakerPolicyOverlay,
};
pub use telemetry::{NoopTelemetry, PrometheusTelemetry, TelemetrySink};
pub use world::{CachedPairDepth, PairRateBinding, SignalBindings, TokenSignalBinding, WorldState};

/// Loads a `BotConfig` for running the bot, automatically permitting a placeholder zero
/// `prop_amm_address` when running in `ShadowMode::Local`.
pub fn load_config_for_run(
    config_path: &std::path::Path,
    shadow_mode: Option<carlo_core::config::ShadowMode>,
) -> anyhow::Result<carlo_core::config::BotConfig> {
    load_config_for_run_with_diagnostics(config_path, shadow_mode).map(|(cfg, _)| cfg)
}

/// Loads a `BotConfig` for running the bot (preserving `ShadowMode::Local` fallback when
/// `shadow_mode` is `None`) and returns sorted, deduplicated ignored key paths from the selected
/// successful load attempt.
pub fn load_config_for_run_with_diagnostics(
    config_path: &std::path::Path,
    shadow_mode: Option<carlo_core::config::ShadowMode>,
) -> anyhow::Result<(carlo_core::config::BotConfig, Vec<String>)> {
    use carlo_core::config::{BotConfig, ShadowMode};
    let allow_zero = shadow_mode == Some(ShadowMode::Local);
    BotConfig::load_with_diagnostics(config_path, allow_zero).or_else(|e| {
        if shadow_mode.is_none() {
            let (tmp, ignored) = BotConfig::load_with_diagnostics(config_path, true)?;
            if tmp.shadow.mode == ShadowMode::Local {
                return Ok((tmp, ignored));
            }
        }
        Err(e)
    })
}

/// Emits one `tracing::warn!` per ignored configuration key path (reporting only file and key path).
pub fn warn_ignored_config_keys(config_path: &std::path::Path, ignored: &[String]) {
    for key in ignored {
        tracing::warn!(
            config = %config_path.display(),
            key = %key,
            "ignored unknown configuration key"
        );
    }
}

/// Loads `KEY=VALUE` lines from a `.env` file into the process environment if not already set.
///
/// # Safety
/// Must only be called while the process is single-threaded (at startup before spawning worker
/// threads or creating a multi-threaded Tokio runtime).
pub unsafe fn load_dotenv_file(path: &std::path::Path) {
    let Ok(contents) = std::fs::read_to_string(path) else {
        return;
    };
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").map(str::trim).unwrap_or(line);
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() || std::env::var_os(key).is_some() {
            continue;
        }
        let mut val = v.trim();
        if ((val.starts_with('"') && val.ends_with('"'))
            || (val.starts_with('\'') && val.ends_with('\'')))
            && val.len() >= 2
        {
            val = &val[1..val.len() - 1];
        }
        // SAFETY: Caller upholds single-threaded startup precondition.
        unsafe {
            std::env::set_var(key, val);
        }
    }
}
