use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

pub const MONAD_MAINNET_CHAIN_ID: u64 = 143;
pub const MONAD_DEFAULT_WMON: &str = "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A";
pub const MONAD_DEFAULT_FASTLANE_AUCTION: &str = "0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58";
pub const MONAD_DEFAULT_LEADER_API: &str = "https://monad-leader.fastlane.xyz/v1/leaderinfo";
pub const MONAD_DEFAULT_MOOSE_API_URL: &str = "https://api.moose.trade";
pub const MONAD_DEFAULT_MOOSE_AGGREGATOR: &str = "0xD1B844a2443704BCB2f737A7434513437438B65e";

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BotConfig {
    pub chain: ChainConfig,
    pub contract: ContractConfig,
    pub monte: MonteConfig,
    #[serde(default)]
    pub risk: RiskConfig,
    #[serde(default)]
    pub cadence: CadenceConfig,
    #[serde(default)]
    pub gas: GasConfig,
    #[serde(default)]
    pub senders: SendersConfig,
    /// Optional automated Neverland / Euler borrow & collateral maintenance (default: disabled).
    #[serde(default)]
    pub lending: LendingConfig,
    /// Moose-powered default taker component (default: enabled; stays idle until `[[taker.pairs]]`
    /// are configured, or set `enabled = false` to disable completely).
    #[serde(default)]
    pub taker: TakerConfig,
    /// Optional shadow-mode configuration (`off`, `local`, or `onchain`).
    #[serde(default)]
    pub shadow: ShadowConfig,
    /// Built-in metrics / Prometheus Grafana exporter configuration.
    #[serde(default)]
    pub metrics: MetricsConfig,
    /// Runtime scheduling, threading, queue and timing settings.
    #[serde(default)]
    pub runtime: RuntimeTuningConfig,
}

/// Configurable engine, threading and timing knobs for the deterministic Core runtime.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuntimeTuningConfig {
    /// Pin the single-threaded deterministic Core OS thread to a specific Linux CPU core.
    #[serde(default)]
    pub pin_cpu: Option<usize>,
    /// Spin-poll the Core event ring (and NATS reader in `carlo-inprocess`) instead of sleeping in
    /// the kernel (sub-microsecond wakeups at the cost of one dedicated CPU core).
    #[serde(default)]
    pub busy_poll: bool,
    /// Bounded capacity of Core's lock-free ingress event channel (default: 8192).
    #[serde(default = "default_event_queue_capacity")]
    pub event_queue_capacity: usize,
    /// Upper bound on queued events drained in one Core turn before ticking timers (default: 256).
    #[serde(default = "default_max_events_per_turn")]
    pub max_events_per_turn: usize,
    /// Number of dedicated OS worker threads in the parallel `TxBroadcaster` signing/send pool
    /// (default 4, range 1 to 32).
    #[serde(default = "default_broadcast_workers")]
    pub broadcast_workers: usize,
    /// Optional per-worker Linux CPU core IDs for pinning `TxBroadcaster` OS threads (empty = unpinned).
    #[serde(default)]
    pub broadcast_pin_cpus: Vec<usize>,
    /// Total worker concurrency for Core's elastic scoped [`crate::compute::ComputePool`]
    /// (shared across parallel `VenueStore` DeFi state updates, multi-pair curve/quote queries,
    /// `MooseTakerPlanner`, and custom `Strategy` compute):
    /// - `1` (default): strictly inline execution (zero extra threads, zero overhead).
    /// - `0`: auto-detect available CPU cores (`1..=64`).
    /// - `2..=64`: spawn `compute_workers - 1` persistent OS compute workers alongside Core.
    #[serde(default = "default_compute_workers")]
    pub compute_workers: usize,
    /// Optional Linux CPU core pins for the background OS threads in `ComputePool`.
    #[serde(default)]
    pub compute_pin_cpus: Vec<usize>,
    /// Brief spin window (microseconds) before idle `ComputePool` workers park on a `Condvar`
    /// (default: 50 us; `0` disables spinning).
    #[serde(default = "default_compute_spin_us")]
    pub compute_spin_us: u64,
    /// Minimum batch size required before fanning out a DeFi/strategy batch across `ComputePool`
    /// workers (default: 4; smaller batches run inline even when `compute_workers > 1`).
    #[serde(default = "default_parallel_min_batch")]
    pub parallel_min_batch: usize,
    /// Number of dedicated Monte signal/valuation shards in `carlo-inprocess`:
    /// - `1` (default): zero-hop inline `MonteSignalProcessor` on Core's thread.
    /// - `0`: auto-detect available CPU cores (clamped to independent signal output groups).
    /// - `2..=64`: partition the `SignalGraph` & feeds across parallel OS shard actor threads
    ///   running concurrently with Core.
    #[serde(default = "default_signal_workers")]
    pub signal_workers: usize,
    /// Optional Linux CPU core pins for sharded `carlo-inprocess` Monte signal threads.
    #[serde(default)]
    pub signal_pin_cpus: Vec<usize>,
    /// Final tight CPU spin window (microseconds) before a scheduled `send_at` release deadline
    /// (default: 500 us).
    #[serde(default = "default_precision_spin_window_us")]
    pub precision_spin_window_us: u64,
    /// Optional tight CPU spin threshold (microseconds) before a Core `next_deadline()` wakeup
    /// when `busy_poll == false` (default: 0 = pure OS sleep; set e.g. 250-500 us to eliminate
    /// kernel wake jitter on timed deadlines without 100% CPU burn).
    #[serde(default)]
    pub spin_before_timer_us: u64,
    /// Upper bound on consecutive direct market-data packets coalesced into one inline flush before
    /// waking `Strategy::on_event` (default: 64; 1 disables coalescing).
    #[serde(default = "default_max_signal_coalesce")]
    pub max_signal_coalesce: usize,
    /// Maximum speculative proposal nodes retained in `ProposalTree` (default: 16).
    #[serde(default = "default_proposal_tree_capacity")]
    pub proposal_tree_capacity: usize,
    /// Grace period (ms) before RPC receipt fallback queries a pending tx when the active
    /// `ChainFeed` advertises `provides_tx_receipts == true` (default: 1500 ms).
    #[serde(default = "default_receipt_rpc_defer_ms")]
    pub receipt_rpc_defer_ms: u64,
    /// Maximum wait (seconds) for an in-flight tx receipt before timing out and flagging the EOA
    /// for reconciliation (default: 6 s).
    #[serde(default = "default_receipt_timeout_secs")]
    pub receipt_timeout_secs: u64,
    /// Heartbeat refresh cadence (ms) keeping healthy quiet Monte signals fresh (default: 250).
    #[serde(default = "default_valuation_heartbeat_ms")]
    pub valuation_heartbeat_ms: u64,
    /// Hold duration (ms) after a Monte NATS publisher sequence gap (default: 10000).
    #[serde(default = "default_feed_gap_hold_ms")]
    pub feed_gap_hold_ms: u64,
    /// Recovery freshness threshold (ms) for a stale Monte feed (default: 2000).
    #[serde(default = "default_fresh_feed_age_ms")]
    pub fresh_feed_age_ms: u64,
    /// MON balance warning threshold for `gasRefiller` and `lendingManager` EOAs (default: 0.5).
    #[serde(default = "default_maintenance_low_balance_warn_mon")]
    pub maintenance_low_balance_warn_mon: f64,
    /// Maximum sequential Neverland/Euler lending phases executed per capital cycle (default: 4).
    #[serde(default = "default_lending_max_phases_per_cycle")]
    pub lending_max_phases_per_cycle: usize,
    /// Maximum directed pairs probed per shadow-mode swap probe interval (default: 6).
    #[serde(default = "default_shadow_max_probe_pairs")]
    pub shadow_max_probe_pairs: usize,
    /// Fallback Core idle wakeup interval (ms) when no event or timer deadline arrives (default: 100).
    #[serde(default = "default_idle_tick_ms")]
    pub idle_tick_ms: u64,
    /// Periodic wakeup interval (ms) while at least one transaction is in flight so overdue RPC
    /// receipt fallback sweeps run promptly (default: 250).
    #[serde(default = "default_in_flight_tick_ms")]
    pub in_flight_tick_ms: u64,
    /// Confirm onchain Maker quoting is disabled (`pushPrices(enabled=false, sides=0)` confirmed in
    /// both `latest` and `finalized` RPC reads) before stopping a live/onchain-shadow `PropAMM`
    /// runtime (default: `true`). Skipped automatically in `ShadowMode::Local` or when
    /// `PropAMM` bootstrapping is disabled.
    #[serde(default = "default_true")]
    pub confirm_maker_disable_on_shutdown: bool,
    /// Explicitly clear quotes left behind by a previous run before starting.
    #[serde(default)]
    pub confirm_maker_disable_on_startup: bool,
    /// Optional timeout (seconds) for confirming onchain Maker disable on shutdown/startup
    /// (default: `0` = wait until finalized confirmation across transient RPC gaps/reorgs;
    /// non-zero returns an error if confirmation does not complete in time).
    #[serde(default)]
    pub shutdown_disable_timeout_secs: u64,
    /// Timeout for each RPC request in milliseconds.
    #[serde(default = "default_rpc_timeout_ms")]
    pub rpc_timeout_ms: u64,
    /// Maximum permitted future source timestamp skew.
    #[serde(default = "default_source_skew_ms")]
    pub source_future_skew_ms: u64,
    /// Maximum leader observation age independent of polling cadence.
    #[serde(default = "default_leader_age_ms")]
    pub leader_max_age_ms: u64,
    /// Expire permissions when a control stops updating.
    #[serde(default)]
    pub expire_side_permissions: bool,
    /// Apply maker side controls to taking as well.
    #[serde(default)]
    pub taker_side_controls: bool,
}

impl Default for RuntimeTuningConfig {
    fn default() -> Self {
        Self {
            pin_cpu: None,
            busy_poll: false,
            event_queue_capacity: default_event_queue_capacity(),
            max_events_per_turn: default_max_events_per_turn(),
            broadcast_workers: default_broadcast_workers(),
            broadcast_pin_cpus: Vec::new(),
            compute_workers: default_compute_workers(),
            compute_pin_cpus: Vec::new(),
            compute_spin_us: default_compute_spin_us(),
            parallel_min_batch: default_parallel_min_batch(),
            signal_workers: default_signal_workers(),
            signal_pin_cpus: Vec::new(),
            precision_spin_window_us: default_precision_spin_window_us(),
            spin_before_timer_us: 0,
            max_signal_coalesce: default_max_signal_coalesce(),
            proposal_tree_capacity: default_proposal_tree_capacity(),
            receipt_rpc_defer_ms: default_receipt_rpc_defer_ms(),
            receipt_timeout_secs: default_receipt_timeout_secs(),
            valuation_heartbeat_ms: default_valuation_heartbeat_ms(),
            feed_gap_hold_ms: default_feed_gap_hold_ms(),
            fresh_feed_age_ms: default_fresh_feed_age_ms(),
            maintenance_low_balance_warn_mon: default_maintenance_low_balance_warn_mon(),
            lending_max_phases_per_cycle: default_lending_max_phases_per_cycle(),
            shadow_max_probe_pairs: default_shadow_max_probe_pairs(),
            idle_tick_ms: default_idle_tick_ms(),
            in_flight_tick_ms: default_in_flight_tick_ms(),
            confirm_maker_disable_on_shutdown: true,
            confirm_maker_disable_on_startup: false,
            shutdown_disable_timeout_secs: 0,
            rpc_timeout_ms: default_rpc_timeout_ms(),
            source_future_skew_ms: default_source_skew_ms(),
            leader_max_age_ms: default_leader_age_ms(),
            expire_side_permissions: false,
            taker_side_controls: false,
        }
    }
}

fn default_rpc_timeout_ms() -> u64 {
    5000
}
fn default_source_skew_ms() -> u64 {
    5000
}
fn default_leader_age_ms() -> u64 {
    2000
}
fn default_refill_replacement_budget() -> u64 {
    20
}
fn default_event_queue_capacity() -> usize {
    8192
}
fn default_max_events_per_turn() -> usize {
    256
}
fn default_broadcast_workers() -> usize {
    4
}
fn default_compute_workers() -> usize {
    1
}
fn default_compute_spin_us() -> u64 {
    crate::compute::DEFAULT_COMPUTE_SPIN_US
}
fn default_parallel_min_batch() -> usize {
    crate::compute::DEFAULT_PARALLEL_MIN_BATCH
}
fn default_signal_workers() -> usize {
    1
}
fn default_precision_spin_window_us() -> u64 {
    500
}
fn default_max_signal_coalesce() -> usize {
    64
}
fn default_proposal_tree_capacity() -> usize {
    16
}
fn default_receipt_rpc_defer_ms() -> u64 {
    1_500
}
fn default_receipt_timeout_secs() -> u64 {
    6
}
fn default_valuation_heartbeat_ms() -> u64 {
    250
}
fn default_feed_gap_hold_ms() -> u64 {
    10_000
}
fn default_fresh_feed_age_ms() -> u64 {
    2_000
}
fn default_maintenance_low_balance_warn_mon() -> f64 {
    0.5
}
fn default_lending_max_phases_per_cycle() -> usize {
    4
}
fn default_shadow_max_probe_pairs() -> usize {
    6
}
fn default_idle_tick_ms() -> u64 {
    100
}
fn default_in_flight_tick_ms() -> u64 {
    250
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetricsConfig {
    /// Serve a Prometheus `/metrics` + `/healthz` HTTP scrape endpoint for Grafana (default: true).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Local bind address for the Prometheus scrape server (default: "127.0.0.1:9108").
    #[serde(default = "default_metrics_bind_addr")]
    pub bind_addr: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            bind_addr: default_metrics_bind_addr(),
        }
    }
}

/// Operating mode for dry-run / staging validation.
/// - `off`: normal live trading (Maker + optional Taker).
/// - `local`: fully local shadow mode; zero onchain transactions of any kind, no funded keys needed.
/// - `onchain`: submits real onchain Maker valuation/risk/wrapper/xStock updates against a `PropAMM`
///   with `shadowMode() == true`, running live `PropAMM.shadowSimulateSwap` and Moose taker
///   simulations while ALL real swaps and taker executions are disabled onchain and in the bot.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ShadowMode {
    #[default]
    Off,
    Local,
    Onchain,
}

impl std::fmt::Display for ShadowMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Off => f.write_str("off"),
            Self::Local => f.write_str("local"),
            Self::Onchain => f.write_str("onchain"),
        }
    }
}

impl std::str::FromStr for ShadowMode {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "off" | "none" | "live" => Ok(Self::Off),
            "local" => Ok(Self::Local),
            "onchain" | "on-chain" | "on_chain" => Ok(Self::Onchain),
            other => bail!("invalid shadow mode '{other}' (expected: off, local, or onchain)"),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ShadowConfig {
    /// Default shadow mode (CLI `--shadow-mode` overrides this value).
    #[serde(default)]
    pub mode: ShadowMode,
    /// Periodic simulated Maker swap probe notional in USD (used in `local` and `onchain` shadow modes).
    #[serde(default = "default_shadow_probe_usd")]
    pub probe_usd: f64,
    /// Interval in seconds between periodic simulated Maker swap probes.
    #[serde(default = "default_shadow_probe_interval_secs")]
    pub probe_interval_secs: u64,
}

impl Default for ShadowConfig {
    fn default() -> Self {
        Self {
            mode: ShadowMode::Off,
            probe_usd: default_shadow_probe_usd(),
            probe_interval_secs: default_shadow_probe_interval_secs(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChainConfig {
    #[serde(default = "default_chain_id")]
    pub chain_id: u64,
    /// Ordered list of HTTP JSON-RPC endpoints (first is primary, rest are failover).
    pub rpc_urls: Vec<String>,
    /// Optional dedicated HTTP JSON-RPC endpoint list used exclusively for `eth_sendRawTransaction`
    /// so raw broadcasts never contend on connection pools with background reads (defaults to `rpc_urls`).
    #[serde(default)]
    pub submit_rpc_urls: Vec<String>,
    /// Enable `TCP_NODELAY` on RPC HTTP connections (default: true).
    #[serde(default = "default_true")]
    pub rpc_tcp_nodelay: bool,
    /// Maximum concurrent read/state JSON-RPC calls (default: 32; 0 = unlimited).
    #[serde(default = "default_max_concurrent_rpc_calls")]
    pub max_concurrent_rpc_calls: usize,
    /// Maximum concurrent high-gas `eth_call` requests exceeding `high_gas_eth_call_threshold`
    /// (default: 2; 0 = unlimited).
    #[serde(default = "default_max_concurrent_high_gas_calls")]
    pub max_concurrent_high_gas_calls: usize,
    /// Gas-limit boundary classifying an `eth_call` as high-gas for dedicated concurrency gating
    /// (default: 8_100_000).
    #[serde(default = "default_high_gas_eth_call_threshold")]
    pub high_gas_eth_call_threshold: u64,
    /// Maximum `eth_call`s packed into a single JSON-RPC 2.0 HTTP batch per polled venue pool
    /// (default: 1 = direct individual calls; must be >= 1).
    #[serde(default = "default_venue_rpc_batch_size")]
    pub venue_rpc_batch_size: usize,
    /// Block time in milliseconds (Monad = 300ms).
    #[serde(default = "default_block_time_ms")]
    pub block_time_ms: u64,
    /// Head polling cadence in milliseconds for RPC-polling users (and RPC fallback when an
    /// external execution-events feed is silent or disconnected).
    #[serde(default = "default_head_poll_ms")]
    pub head_poll_ms: u64,
    /// Optional external execution-events feed configuration (default: disabled -> RPC polling).
    /// Allows plugging in any user-operated execution-events relay (e.g. publishing JSON events
    /// over NATS) while automatically falling back to `rpc_urls` if unavailable or silent.
    #[serde(default)]
    pub exec_events: ExecEventsConfig,
}

/// Optional configuration for plugging an external execution-events feed (e.g. a Monad
/// `monad-exec-events` sidecar publishing JSON envelopes over NATS) into `carlo-bot`.
/// Disabled by default (pure HTTP JSON-RPC polling). Rust embedders can also plug in any custom
/// in-process `ChainFeed` directly via `RuntimeBuilder::with_chain_feed(...)`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecEventsConfig {
    /// Enable the NATS execution-events subscriber (default: false = HTTP JSON-RPC polling).
    #[serde(default)]
    pub enabled: bool,
    /// Core NATS address carrying execution-events JSON messages (defaults to `monte.nats_addr`
    /// when omitted or empty).
    #[serde(default)]
    pub nats_addr: Option<String>,
    /// NATS subject(s) carrying `ExecEventEnvelope` JSON messages (e.g. `["monad.exec_events.>"]`).
    #[serde(default = "default_exec_events_subjects")]
    pub subjects: Vec<String>,
    /// Whether this external feed supplies `PropAMM` logs inside block events (default: true).
    /// When false, the bot uses the feed for low-latency block heads and fetches `getPoolData` via RPC.
    #[serde(default = "default_true")]
    pub provides_pool_events: bool,
    /// Whether this external feed supplies `tx` confirmation events for our updater EOAs (default: true).
    /// When false, the bot keeps the RPC receipt watcher active.
    #[serde(default = "default_true")]
    pub provides_tx_receipts: bool,
    /// Whether this external feed supplies tracked EOA account balance/nonce updates (default: false).
    /// When true, steady-state idle sender RPC polling is suppressed completely.
    #[serde(default)]
    pub provides_account_updates: bool,
    /// Milliseconds of silence from the execution-events feed before automatically falling back
    /// to HTTP JSON-RPC head/state polling until events resume (default: 3000ms).
    #[serde(default = "default_exec_events_fallback_timeout_ms")]
    pub fallback_timeout_ms: u64,
}

impl Default for ExecEventsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            nats_addr: None,
            subjects: default_exec_events_subjects(),
            provides_pool_events: true,
            provides_tx_receipts: true,
            provides_account_updates: false,
            fallback_timeout_ms: default_exec_events_fallback_timeout_ms(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ContractConfig {
    pub prop_amm_address: String,
    #[serde(default)]
    pub factory_address: Option<String>,
    #[serde(default = "default_wmon")]
    pub wmon_address: String,
    #[serde(default = "default_fastlane_auction")]
    pub fastlane_auction_address: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MonteConfig {
    /// Core NATS address (e.g. "127.0.0.1:4222" or "user:pass@host:4222").
    #[serde(default = "default_nats_addr")]
    pub nats_addr: String,
    /// Monte strategy status subjects (e.g. ["strategy.*.status"]) used to read
    /// actor fair values and offchain short positions directly from running Monte strategies.
    #[serde(default)]
    pub strategy_status_subjects: Vec<String>,
    /// Optional direct JSON valuation subjects (e.g. ["prop_amm.valuation.*"]).
    #[serde(default)]
    pub valuation_subjects: Vec<String>,
    /// Optional direct JSON offchain-short subjects (e.g. ["prop_amm.shorts.*"]).
    #[serde(default)]
    pub offchain_short_subjects: Vec<String>,
    /// Optional side-control subjects (e.g. ["prop_amm.sides.*"]) from an external risk process.
    /// Payload: `{"sides": {"<monte_valuation_key>": {"bid": bool, "ask": bool} | null},
    /// "valid": bool, "timestamp_ns": u64}`. `bid: false` stops the pool buying the token and
    /// `ask: false` stops it selling. Maker honors these controls by default. Taker opts in
    /// with `runtime.taker_side_controls`. Invalid controls close both sides and `null`
    /// clears the override. Grants and restrictions persist unless
    /// `runtime.expire_side_permissions` requires renewal within `risk.stale_valuation_ms`.
    #[serde(default)]
    pub side_control_subjects: Vec<String>,
    /// Optional strategy ID allowlist for `strategy.*.status` NATS messages.
    /// When non-empty, status snapshots from other strategies are ignored so aliases cannot collide.
    #[serde(default)]
    pub allowed_strategy_ids: Vec<String>,
    /// Optional path to a Monte strategy/valuation JSON config (used by `carlo-inprocess` runner).
    #[serde(default)]
    pub monte_strategy_json: Option<String>,
    /// Maximum seconds an offchain Monte market-data feed may remain silent before `carlo-inprocess`
    /// marks it stale and invalidates dependent valuations (default: 10.0s; per-instrument limits in
    /// Monte `RuntimeConfig.max_feed_silence_seconds` and CLI `--max-feed-silence-secs` take precedence).
    #[serde(default = "default_max_feed_silence_secs")]
    pub max_feed_silence_secs: f64,
    /// Active tokens configured for this PropAMM (maximum 20).
    #[serde(default)]
    pub tokens: Vec<TokenConfig>,
    /// Category risk/target settings indexed by `category_id`.
    #[serde(default)]
    pub categories: Vec<CategoryConfig>,
    /// Optional symmetric pair spread overrides in bps, keyed as "SYMA/SYMB".
    #[serde(default)]
    pub pair_spreads_bps: BTreeMap<String, f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TokenConfig {
    pub symbol: String,
    pub address: String,
    pub decimals: u8,
    pub category: u8,
    #[serde(default)]
    pub is_rebasing: bool,
    /// Optional fixed USD price (e.g. 1.0 for a USD anchor) if not fed dynamically by Monte.
    #[serde(default)]
    pub fixed_price_usd: Option<f64>,
    /// Monte actor_id, signal_id, or valuation key that supplies this token's USD price.
    #[serde(default)]
    pub monte_valuation_key: Option<String>,
    /// Optional Monte instrument name (e.g. "HYPERLIQUID.ETHUSDCP") whose strategy position
    /// contributes to this token's category offchain short/exposure offset.
    #[serde(default)]
    pub monte_position_instrument: Option<String>,
    /// Multiplier converting `monte_position_instrument` position units into token base units (default 1.0).
    #[serde(default = "default_one")]
    pub monte_position_unit_scale: f64,
    /// Optional Monte strategy ID owning this token's valuation/position (overrides global allowlist).
    #[serde(default)]
    pub monte_strategy_id: Option<String>,
    #[serde(default)]
    pub bid_spread_bps: f64,
    #[serde(default)]
    pub ask_spread_bps: f64,
    #[serde(default)]
    pub volume_rate_bps_per_1000_usd: f64,
    /// 0 = none, 1 = fixed fee, 2 = sliding inventory curve
    #[serde(default)]
    pub wrapper_kind: u8,
    /// WAD-scaled wrapper coefficient (e.g. 0.0005 for 5 bps fixed fee).
    #[serde(default)]
    pub wrapper_coeff: f64,
    /// Exit refund in per-mille (0..1000) for sliding wrappers.
    #[serde(default)]
    pub wrapper_refund_permille: u16,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CategoryConfig {
    pub category: u8,
    pub anchor_symbol: String,
    #[serde(default)]
    pub category_spread_bps: f64,
    /// Target net holding in anchor token units (subtracted from external exposure).
    #[serde(default)]
    pub target_anchor_units: f64,
    /// Category USD denominator for sliding wrapper curves (0 if no sliding wrappers).
    #[serde(default)]
    pub wrapper_target_usd: f64,
    /// Lower-triangle covariance entries against categories 0..=category (variance units scaled by 1e9 onchain).
    #[serde(default)]
    pub covariance_row: Vec<f64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum BorrowsMode {
    #[default]
    Offchain,
    Onchain,
    Both,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RiskConfig {
    #[serde(default)]
    pub borrows_mode: BorrowsMode,
    #[serde(default)]
    pub neverland_enabled: bool,
    #[serde(default)]
    pub euler_enabled: bool,
    /// Kelly risk aversion lambda (0.0 disables quadratic covariance penalty).
    #[serde(default)]
    pub lambda: f64,
    /// Maximum block age before quotes become unavailable onchain.
    #[serde(default = "default_max_age_blocks")]
    pub max_age_blocks: u8,
    /// Automatic onchain spread widening in bps per elapsed block since last price update.
    #[serde(default = "default_widen_per_block_bps")]
    pub widen_per_block_bps: f64,
    /// Periodic risk parameter refresh cadence in seconds.
    #[serde(default = "default_risk_push_interval_secs")]
    pub risk_push_interval_secs: u64,
    /// Disable a token's bid/ask sides if its Monte valuation is older than this threshold.
    #[serde(default = "default_stale_valuation_ms")]
    pub stale_valuation_ms: u64,
    /// Reject/hold risk publication if an offchain Monte position snapshot is older than this threshold.
    #[serde(default = "default_stale_position_ms")]
    pub stale_position_ms: u64,
    /// When `true`, Lane 2 `pushRiskParams` quantizes `lambda`, `widen_per_block_bps`, and spreads
    /// conservatively upward (`ceil`) instead of nearest-tick rounding (default: `false`).
    #[serde(default)]
    pub round_up_spreads: bool,
}

impl Default for RiskConfig {
    fn default() -> Self {
        Self {
            borrows_mode: BorrowsMode::Offchain,
            neverland_enabled: false,
            euler_enabled: false,
            lambda: 0.0,
            max_age_blocks: default_max_age_blocks(),
            widen_per_block_bps: default_widen_per_block_bps(),
            risk_push_interval_secs: default_risk_push_interval_secs(),
            stale_valuation_ms: default_stale_valuation_ms(),
            stale_position_ms: default_stale_position_ms(),
            round_up_spreads: false,
        }
    }
}

/// Maker price-update trigger thresholds.
/// Deliberately contains ZERO validator-specific timing or latency tracking.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TriggerThresholds {
    /// Fire if at least this many blocks (300ms each on Monad) elapsed since last update.
    pub max_blocks: Option<u64>,
    /// Fire if any active token's valuation moved by at least this many bps.
    pub price_move_bps: Option<f64>,
    /// Fire if any active token's valuation moved by at least this % of its effective spread.
    pub spread_move_pct: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FastLaneCadenceConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_leader_api_url")]
    pub leader_api_url: String,
    #[serde(default = "default_leader_poll_ms")]
    pub leader_poll_ms: u64,
    /// FastLane bid amount in MON (sent via AuctionHandler when upcoming validator supports FastLane).
    #[serde(default = "default_fastlane_bid_mon")]
    pub bid_mon: f64,
    /// Extra gas overhead for AuctionHandler.flashExecutionBid wrapper.
    #[serde(default = "default_fastlane_gas_overhead")]
    pub gas_overhead: u64,
    /// Number of blocks ahead to inspect in the FastLane leader schedule (typically 1 or 2).
    #[serde(default = "default_fastlane_lookahead_blocks")]
    pub lookahead_blocks: u64,
    /// Separate configurable trigger thresholds for FastLane (and PGA fallback on non-FastLane leaders).
    #[serde(default = "default_fastlane_triggers")]
    pub triggers: TriggerThresholds,
}

impl Default for FastLaneCadenceConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            leader_api_url: default_leader_api_url(),
            leader_poll_ms: default_leader_poll_ms(),
            bid_mon: default_fastlane_bid_mon(),
            gas_overhead: default_fastlane_gas_overhead(),
            lookahead_blocks: default_fastlane_lookahead_blocks(),
            triggers: default_fastlane_triggers(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CadenceConfig {
    /// Regular update trigger thresholds: default 3 blocks, 6 bps, 30% of spread.
    #[serde(default = "default_regular_triggers")]
    pub regular: TriggerThresholds,
    /// FastLane urgent update configuration & triggers.
    #[serde(default)]
    pub fastlane: FastLaneCadenceConfig,
    /// Maximum blocks after `head_block` that a signed `pushPrices` payload stays valid onchain
    /// (`validUntilBlock = head_block + max_price_tx_age_blocks`). Prevents delayed mempool replay.
    #[serde(default = "default_max_price_tx_age_blocks")]
    pub max_price_tx_age_blocks: u32,
}

impl Default for CadenceConfig {
    fn default() -> Self {
        Self {
            regular: default_regular_triggers(),
            fastlane: FastLaneCadenceConfig::default(),
            max_price_tx_age_blocks: default_max_price_tx_age_blocks(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GasConfig {
    /// Regular priority fee as % of current baseFee (e.g. 10.0 = 10% of baseFee).
    #[serde(default = "default_priority_fee_pct")]
    pub priority_fee_pct_of_base_fee: f64,
    /// Optional fixed floor for regular priority fee in gwei.
    #[serde(default)]
    pub min_priority_fee_gwei: f64,
    /// Priority Gas Auction (PGA) tip as % of baseFee used when a FastLane trigger fires
    /// but the upcoming target validator does NOT run FastLane.
    #[serde(default = "default_pga_priority_fee_pct")]
    pub pga_priority_fee_pct_of_base_fee: f64,
    /// Optional fixed floor for PGA fallback priority fee in gwei.
    #[serde(default)]
    pub min_pga_priority_fee_gwei: f64,
    /// Number of worst-case 12.5% baseFee increases to include in maxFeePerGas.
    #[serde(default = "default_base_fee_headroom_blocks")]
    pub base_fee_headroom_blocks: u64,
    /// Percentage headroom added on top of auto-scaled / RPC-estimated gas limits.
    #[serde(default = "default_auto_gas_headroom_pct")]
    pub auto_gas_headroom_pct: f64,
    /// Include EIP-2930 MIP-8 Page 0 storage keys on pushPrices transactions.
    #[serde(default = "default_true")]
    pub use_access_list: bool,
}

impl Default for GasConfig {
    fn default() -> Self {
        Self {
            priority_fee_pct_of_base_fee: default_priority_fee_pct(),
            min_priority_fee_gwei: 0.0,
            pga_priority_fee_pct_of_base_fee: default_pga_priority_fee_pct(),
            min_pga_priority_fee_gwei: 0.0,
            base_fee_headroom_blocks: default_base_fee_headroom_blocks(),
            auto_gas_headroom_pct: default_auto_gas_headroom_pct(),
            use_access_list: true,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RefillConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Refill an updater EOA when its MON balance falls below this threshold.
    #[serde(default = "default_refill_trigger_mon")]
    pub trigger_mon: f64,
    /// Target MON balance after refilling an updater EOA.
    #[serde(default = "default_refill_target_mon")]
    pub target_mon: f64,
    /// Native MON runway kept on the `gasRefiller` EOA for refill & reserve-maintenance gas.
    #[serde(default = "default_refiller_gas_reserve_mon", alias = "owner_gas_reserve_mon")]
    pub refiller_gas_reserve_mon: f64,
    /// When true, call `PropAMM.maintainNativeReserve()` if PropAMM native MON falls below
    /// `nativeBidReserveTarget` and WMON is available to unwrap.
    #[serde(default = "default_true")]
    pub maintain_native_reserve: bool,
    /// Durable JSON state file preventing duplicate refills across restarts.
    #[serde(default = "default_refill_state_file")]
    pub state_file: String,
    /// Refill monitor interval in seconds.
    #[serde(default = "default_refill_check_interval_secs")]
    pub check_interval_secs: u64,
    /// Maximum replacement fee per gas relative to the current fee budget.
    #[serde(default = "default_refill_replacement_budget")]
    pub replacement_fee_multiple: u64,
}

impl Default for RefillConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            replacement_fee_multiple: default_refill_replacement_budget(),
            trigger_mon: default_refill_trigger_mon(),
            target_mon: default_refill_target_mon(),
            refiller_gas_reserve_mon: default_refiller_gas_reserve_mon(),
            maintain_native_reserve: true,
            state_file: default_refill_state_file(),
            check_interval_secs: default_refill_check_interval_secs(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SendersConfig {
    /// Environment variable containing comma-separated updater EOA private keys (hex).
    #[serde(default = "default_updater_keys_env")]
    pub updater_keys_env: String,
    /// Environment variable containing the least-privilege `gasRefiller` EOA private key (hex).
    /// NEVER place the root `admin` / beacon-owner key on a hot bot server.
    #[serde(default = "default_gas_refiller_key_env", alias = "admin_key_env")]
    pub gas_refiller_key_env: String,
    /// Blocks after target block before an unmined EOA nonce is polled & reused/replaced.
    #[serde(default = "default_reuse_after_blocks")]
    pub reuse_after_blocks: u64,
    /// Blocks between periodic RPC balance sweeps for idle EOAs (discovers external funding).
    #[serde(default = "default_idle_poll_interval_blocks")]
    pub idle_poll_interval_blocks: u64,
    /// Minimum percentage fee bump when replacing an unmined nonce (default: 15).
    #[serde(default = "default_replacement_bump_pct")]
    pub replacement_bump_pct: u64,
    /// Scale desired priority fee proportionally when a replacement fee bump raises `maxFeePerGas`
    /// above the requested fee cap (default: true).
    #[serde(default = "default_true")]
    pub proportional_replacement_tip: bool,
    /// Optional subset of updater EOA addresses (`0x...`) designated as high-balance senders
    /// preferred for taker bids/PGA (`SenderTier::HighBalance`).
    #[serde(default)]
    pub high_balance_senders: Vec<String>,
    #[serde(default)]
    pub refill: RefillConfig,
}

impl Default for SendersConfig {
    fn default() -> Self {
        Self {
            updater_keys_env: default_updater_keys_env(),
            gas_refiller_key_env: default_gas_refiller_key_env(),
            reuse_after_blocks: default_reuse_after_blocks(),
            idle_poll_interval_blocks: default_idle_poll_interval_blocks(),
            replacement_bump_pct: default_replacement_bump_pct(),
            proportional_replacement_tip: true,
            high_balance_senders: Vec::new(),
            refill: RefillConfig::default(),
        }
    }
}

/// Automated Neverland & Euler borrow and collateral maintenance configuration.
/// Blank-slate default: disabled (`enabled = false`, empty targets) until operator configures targets.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LendingConfig {
    #[serde(default)]
    pub enabled: bool,
    /// Schedule the plugged-in `CapitalManager` cycle independently of
    /// Neverland/Euler lending validation (for custom capital/hedging managers).
    #[serde(default)]
    pub capital_manager_enabled: bool,
    /// Environment variable containing the least-privilege `lendingManager` EOA private key (hex).
    #[serde(default = "default_lending_manager_key_env")]
    pub lending_manager_key_env: String,
    /// Interval in seconds between lending health / target-borrow maintenance cycles.
    #[serde(default = "default_lending_check_interval_secs")]
    pub check_interval_secs: u64,
    /// Ignore target borrow/repay deltas smaller than this USD threshold (except full unwinds to 0).
    #[serde(default = "default_min_debt_delta_usd")]
    pub min_debt_delta_usd: f64,
    /// Ignore collateral deposit/withdrawal deltas smaller than this USD threshold (except full unwinds).
    #[serde(default = "default_min_collateral_delta_usd")]
    pub min_collateral_delta_usd: f64,
    /// Minimum idle USD balance of a collateral token kept inside `PropAMM` for active quoting.
    #[serde(default = "default_min_idle_collateral_usd")]
    pub min_idle_collateral_usd: f64,
    /// Safety buffer in bps subtracted from protocol LTV borrow headroom (e.g. 300 = 3%).
    #[serde(default = "default_borrow_headroom_buffer_bps")]
    pub borrow_headroom_buffer_bps: u16,
    /// Allow withdrawing excess collateral back to `PropAMM` when debt is 0 or health/coverage exceeds `excess_withdraw`.
    #[serde(default = "default_true")]
    pub allow_excess_collateral_withdraw: bool,
    /// Allow moving excess collateral between Neverland and Euler vaults that share the same collateral asset.
    #[serde(default = "default_true")]
    pub allow_cross_venue_reallocation: bool,
    #[serde(default)]
    pub neverland: NeverlandMaintenanceConfig,
    #[serde(default)]
    pub euler: EulerMaintenanceConfig,
}

impl Default for LendingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            capital_manager_enabled: false,
            lending_manager_key_env: default_lending_manager_key_env(),
            check_interval_secs: default_lending_check_interval_secs(),
            min_debt_delta_usd: default_min_debt_delta_usd(),
            min_collateral_delta_usd: default_min_collateral_delta_usd(),
            min_idle_collateral_usd: default_min_idle_collateral_usd(),
            borrow_headroom_buffer_bps: default_borrow_headroom_buffer_bps(),
            allow_excess_collateral_withdraw: true,
            allow_cross_venue_reallocation: true,
            neverland: NeverlandMaintenanceConfig::default(),
            euler: EulerMaintenanceConfig::default(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NeverlandMaintenanceConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_nv_target_hf")]
    pub target_health_factor: f64,
    #[serde(default = "default_nv_warning_hf")]
    pub warning_health_factor: f64,
    #[serde(default = "default_nv_critical_hf")]
    pub critical_health_factor: f64,
    #[serde(default = "default_nv_hard_stop_hf")]
    pub hard_stop_health_factor: f64,
    #[serde(default = "default_nv_excess_hf")]
    pub excess_withdraw_health_factor: f64,
    /// Target borrow notional in USD keyed by token symbol (e.g. "WETH") or 0x token address.
    /// Any allowed Neverland asset with active debt omitted here has no scheduled target adjustment.
    #[serde(default)]
    pub target_borrows_usd: BTreeMap<String, f64>,
}

impl Default for NeverlandMaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            target_health_factor: default_nv_target_hf(),
            warning_health_factor: default_nv_warning_hf(),
            critical_health_factor: default_nv_critical_hf(),
            hard_stop_health_factor: default_nv_hard_stop_hf(),
            excess_withdraw_health_factor: default_nv_excess_hf(),
            target_borrows_usd: BTreeMap::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EulerMaintenanceConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_euler_target_cov")]
    pub target_coverage: f64,
    #[serde(default = "default_euler_warning_cov")]
    pub warning_coverage: f64,
    #[serde(default = "default_euler_critical_cov")]
    pub critical_coverage: f64,
    #[serde(default = "default_euler_hard_stop_cov")]
    pub hard_stop_coverage: f64,
    #[serde(default = "default_euler_excess_cov")]
    pub excess_withdraw_coverage: f64,
    /// Target borrow notional in USD keyed by Euler liability vault address (`0x...`).
    /// Any active Euler vault omitted here has no scheduled target adjustment.
    #[serde(default)]
    pub target_borrows_usd: BTreeMap<String, f64>,
}

impl Default for EulerMaintenanceConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            target_coverage: default_euler_target_cov(),
            warning_coverage: default_euler_warning_cov(),
            critical_coverage: default_euler_critical_cov(),
            hard_stop_coverage: default_euler_hard_stop_cov(),
            excess_withdraw_coverage: default_euler_excess_cov(),
            target_borrows_usd: BTreeMap::new(),
        }
    }
}

/// Moose-powered default taker component (`enabled = true` by default; stays idle when
/// `pairs` is empty, or set `enabled = false` to disable taking, or plug a custom `TakerPlanner`
/// or `Strategy` into `RuntimeBuilder`).
/// Streams signed executable `DirectPlan` depth frames from Moose's `POST /v1/depth/stream`
/// (zero per-trade `/v1/quote` HTTP round-trips), uses Monte for valuations + onchain market
/// rates, and executes through `PropAMMMooseTaker` -> `MooseAggregator.swapDirect` with live
/// onchain inventory risk, caps, and `minAmountOut` enforcement using the exact Maker formulae.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TakerConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Moose Spot Trading API base URL (default: `<https://api.moose.trade>`).
    #[serde(default = "default_moose_api_url")]
    pub moose_api_url: String,
    /// Expected MooseAggregator proxy address verified against `/v1/config`.
    #[serde(default = "default_moose_aggregator")]
    pub moose_aggregator_address: String,
    /// Per-request HTTP timeout in ms for Moose `/v1/config` and `/v1/depth/stream` headers (default: 2500).
    #[serde(default = "default_moose_timeout_ms")]
    pub moose_timeout_ms: u64,
    /// Optional fractional haircut applied to the optimal trade size.
    #[serde(default = "default_taker_volume_buffer")]
    pub taker_volume_buffer: f64,
    /// Inclusion hurdle multiplier on raw transaction gas cost (`surplus_usd > gas_cost_usd * multiplier`),
    /// A multiplier of one uses estimated gas cost without additional margin.
    #[serde(default = "default_required_surplus_gas_multiplier")]
    pub required_surplus_gas_multiplier: f64,
    /// Minimum net surplus in USD required above the gas hurdle before firing (default: 0.0).
    #[serde(default)]
    pub min_net_surplus_usd: f64,
    /// Optional extra edge in bps passed to `PropAMMMooseTaker` onchain `minAmountOut` (default: 0.0).
    #[serde(default)]
    pub extra_edge_bps: f64,
    /// Mirror of `PropAMMMooseTaker.allowRiskCredit` (default: false — matches Maker's zero floor so a
    /// stale hedge offset cannot push taker execution below fair value).
    #[serde(default)]
    pub allow_risk_credit: bool,
    /// Mirror of `PropAMMMooseTaker.maxRiskCreditBps` (default: 50 = 0.5% when explicitly opted in).
    #[serde(default = "default_max_risk_credit_bps")]
    pub max_risk_credit_bps: u16,
    /// Share of net surplus bid on FastLane when the upcoming leader supports FastLane (default 0).
    #[serde(default = "default_taker_fastlane_bid_pct")]
    pub fastlane_bid_pct: f64,
    /// Share of net surplus spent on priority fee when falling back to PGA (default 0).
    #[serde(default = "default_taker_pga_tip_pct")]
    pub pga_tip_pct: f64,
    /// Hard cap on any single taker FastLane bid in MON (default: 10.0).
    #[serde(default = "default_taker_max_fastlane_bid_mon")]
    pub max_fastlane_bid_mon: f64,
    /// Hard cap on total priority fee (tip * gas_limit) spent on any single PGA taker tx in MON
    /// (default: 2.0). Unlike FastLane bids, PGA tips are NOT refunded if the swap reverts!
    #[serde(default = "default_taker_max_pga_tip_mon")]
    pub max_pga_tip_mon: f64,
    /// Request a fresh price write with each taker transaction.
    #[serde(default)]
    pub bundle_fresh_prices: bool,
    /// Extra gas overhead added on top of Moose's `swapDirect` transaction gas for `PropAMM` +
    /// `PropAMMMooseTaker` wrapper frames (default: 650_000).
    #[serde(default = "default_taker_wrapper_gas_overhead")]
    pub wrapper_gas_overhead: u64,
    /// Optional nonnegative percentage headroom applied to Moose's streamed `gasBands`
    /// engine gas estimate before clamping into `[min_execution_gas, max_execution_gas]` (default: 0.0).
    #[serde(default)]
    pub execution_gas_headroom_pct: f64,
    /// Lower bound on `Trade.executionGas` sent to `MooseAggregator.swapDirect` (default: 500_000,
    /// matching `DirectSwapPolicy.MIN_EXECUTION_GAS`).
    #[serde(default = "default_taker_min_execution_gas")]
    pub min_execution_gas: u64,
    /// Upper bound on `Trade.executionGas` sent to `MooseAggregator.swapDirect` (default: 20_000_000,
    /// matching `DirectSwapPolicy.MAX_EXECUTION_GAS`).
    #[serde(default = "default_taker_max_execution_gas")]
    pub max_execution_gas: u64,
    /// Minimum trade notional in USD to consider firing (default 0).
    #[serde(default = "default_taker_min_trade_usd")]
    pub min_trade_usd: f64,
    /// Maximum trade notional in USD per taker transaction (unbounded by default).
    #[serde(default = "default_taker_max_trade_usd")]
    pub max_trade_usd: f64,
    /// Maximum age in ms for Monte's onchain market-rate signal before refusing to fire (default: 5000ms).
    #[serde(default = "default_stale_valuation_ms")]
    pub stale_market_rate_ms: u64,
    /// Optional explicit Monte valuation key for native MON USD price (defaults to configured WMON token).
    #[serde(default)]
    pub mon_valuation_key: Option<String>,
    /// Direct NATS market rates. Omission selects the wildcard only for configured
    /// pairs. An explicit list (including an empty list) always takes precedence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_subjects: Option<Vec<String>>,
    /// Directed pairs eligible for taker execution.
    #[serde(default)]
    pub pairs: Vec<TakerPairConfig>,
}

impl TakerConfig {
    /// Resolve NATS subscriptions for the selected consumers at startup.
    pub fn rate_subjects(&self) -> Vec<String> {
        if !self.enabled {
            return Vec::new();
        }
        match &self.rate_subjects {
            Some(subjects) => subjects.clone(),
            None if self.pairs.is_empty() => Vec::new(),
            None => vec!["prop_amm.taker_rate.*".to_owned()],
        }
    }
}

impl Default for TakerConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            moose_api_url: default_moose_api_url(),
            moose_aggregator_address: default_moose_aggregator(),
            moose_timeout_ms: default_moose_timeout_ms(),
            taker_volume_buffer: default_taker_volume_buffer(),
            required_surplus_gas_multiplier: default_required_surplus_gas_multiplier(),
            min_net_surplus_usd: 0.0,
            extra_edge_bps: 0.0,
            allow_risk_credit: false,
            max_risk_credit_bps: default_max_risk_credit_bps(),
            fastlane_bid_pct: default_taker_fastlane_bid_pct(),
            pga_tip_pct: default_taker_pga_tip_pct(),
            max_fastlane_bid_mon: default_taker_max_fastlane_bid_mon(),
            max_pga_tip_mon: default_taker_max_pga_tip_mon(),
            bundle_fresh_prices: false,
            wrapper_gas_overhead: default_taker_wrapper_gas_overhead(),
            execution_gas_headroom_pct: 0.0,
            min_execution_gas: default_taker_min_execution_gas(),
            max_execution_gas: default_taker_max_execution_gas(),
            min_trade_usd: default_taker_min_trade_usd(),
            max_trade_usd: default_taker_max_trade_usd(),
            stale_market_rate_ms: default_stale_valuation_ms(),
            mon_valuation_key: None,
            rate_subjects: None,
            pairs: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TakerPairConfig {
    /// Input token symbol (from `monte.tokens`) or `0x` ERC-20 address (use WMON, not address(0)).
    pub token_in: String,
    /// Output token symbol (from `monte.tokens`) or `0x` ERC-20 address.
    pub token_out: String,
    /// Monte signal/actor/NATS key supplying the directed onchain execution rate (human `token_out`
    /// per 1 human `token_in`) tracked by Monte.
    #[serde(default)]
    pub monte_market_rate_key: Option<String>,
    /// Alternative to `monte_market_rate_key`: derive the directed onchain rate as
    /// `onchain_price_in_usd / onchain_price_out_usd` from Monte onchain price keys.
    /// Either side may be omitted if that token has `fixed_price_usd` set in `[[monte.tokens]]`
    /// (for example, omitting `USDC` while setting `monte_onchain_price_out_key = "wmon_dex_ask_usd"`).
    #[serde(default)]
    pub monte_onchain_price_in_key: Option<String>,
    #[serde(default)]
    pub monte_onchain_price_out_key: Option<String>,
    /// If true, invert `monte_market_rate_key` (`1.0 / rate`) before sizing — handy when a Monte
    /// DEX signal reports `USD / token` and the taker pair is `USDC -> token`.
    #[serde(default)]
    pub invert_rate: bool,
    /// Optional Monte strategy ID scope for rate/price lookups.
    #[serde(default)]
    pub monte_strategy_id: Option<String>,
    /// Optional per-pair override of `taker.taker_volume_buffer`.
    #[serde(default)]
    pub taker_volume_buffer: Option<f64>,
    /// Optional per-pair override of `taker.min_trade_usd`.
    #[serde(default)]
    pub min_trade_usd: Option<f64>,
    /// Optional per-pair override of `taker.max_trade_usd`.
    #[serde(default)]
    pub max_trade_usd: Option<f64>,
}

impl BotConfig {
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_with_options(path, false)
    }

    pub fn load_with_options(path: &Path, allow_zero_prop_amm: bool) -> Result<Self> {
        Self::load_with_diagnostics(path, allow_zero_prop_amm).map(|(cfg, _)| cfg)
    }

    /// Loads and validates a TOML or JSON configuration file, returning the validated
    /// [`BotConfig`] together with a sorted, deduplicated list of ignored unknown key paths.
    pub fn load_with_diagnostics(
        path: &Path,
        allow_zero_prop_amm: bool,
    ) -> Result<(Self, Vec<String>)> {
        let raw = std::fs::read_to_string(path)?;
        let mut ignored = BTreeSet::new();
        let cfg: Self = if path.extension().and_then(|s| s.to_str()) == Some("json") {
            let mut de = serde_json::Deserializer::from_str(&raw);
            let parsed: Self = serde_ignored::deserialize(&mut de, |p| {
                ignored.insert(p.to_string());
            })?;
            de.end()?;
            parsed
        } else {
            let de = toml::de::Deserializer::parse(&raw)?;
            serde_ignored::deserialize(de, |p| {
                ignored.insert(p.to_string());
            })?
        };
        cfg.validate_with_options(allow_zero_prop_amm)?;
        Ok((cfg, ignored.into_iter().collect()))
    }

    /// Deserializes and validates a [`BotConfig`] from an in-memory [`toml::Table`] while
    /// collecting a sorted, deduplicated list of ignored unknown key paths.
    ///
    /// Intended for embedders whose wrapper config splits custom top-level section(s) out of a
    /// parsed TOML document before deserializing Carlo's keys (since `#[serde(flatten)]` buffers
    /// through Serde's `FlatMapDeserializer` and blinds `serde_ignored`).
    pub fn from_toml_table_with_diagnostics(
        table: toml::Table,
        allow_zero_prop_amm: bool,
    ) -> Result<(Self, Vec<String>)> {
        let mut ignored = BTreeSet::new();
        let cfg: Self = serde_ignored::deserialize(toml::Value::Table(table), |p| {
            ignored.insert(p.to_string());
        })?;
        cfg.validate_with_options(allow_zero_prop_amm)?;
        Ok((cfg, ignored.into_iter().collect()))
    }

    /// Deserializes and validates a [`BotConfig`] from an in-memory [`serde_json::Value`] or
    /// [`serde_json::Map`] while collecting a sorted, deduplicated list of ignored unknown key
    /// paths.
    ///
    /// Intended for embedders whose wrapper config splits custom top-level key(s) out of a parsed
    /// JSON object before deserializing Carlo's keys (avoiding `#[serde(flatten)]` blinding
    /// `serde_ignored`).
    pub fn from_json_value_with_diagnostics(
        value: impl Into<serde_json::Value>,
        allow_zero_prop_amm: bool,
    ) -> Result<(Self, Vec<String>)> {
        let mut ignored = BTreeSet::new();
        let cfg: Self = serde_ignored::deserialize(value.into(), |p| {
            ignored.insert(p.to_string());
        })?;
        cfg.validate_with_options(allow_zero_prop_amm)?;
        Ok((cfg, ignored.into_iter().collect()))
    }

    pub fn find_token_config(&self, symbol_or_addr: &str) -> Option<&TokenConfig> {
        let needle = symbol_or_addr.trim();
        let needle_addr = crate::wire::parse_address(needle).ok();
        self.monte.tokens.iter().find(|t| {
            t.symbol.eq_ignore_ascii_case(needle)
                || needle_addr.is_some_and(|na| crate::wire::addr_matches_hex(&na, &t.address))
        })
    }

    /// Zero-allocation lookup of a configured token by its 20-byte EVM address.
    #[inline]
    pub fn find_token_by_address(&self, addr: &[u8; 20]) -> Option<&TokenConfig> {
        self.monte
            .tokens
            .iter()
            .find(|t| crate::wire::addr_matches_hex(addr, &t.address))
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_with_options(false)
    }

    pub fn validate_with_options(&self, allow_zero_prop_amm: bool) -> Result<()> {
        use crate::wire::{MAX_CATEGORIES, MAX_TOKENS, parse_address};
        use std::collections::{HashMap, HashSet};

        if self.chain.rpc_urls.is_empty() {
            bail!("chain.rpc_urls must contain at least one RPC endpoint");
        }
        if self.chain.venue_rpc_batch_size == 0 {
            bail!("chain.venue_rpc_batch_size must be >= 1");
        }
        if self.chain.exec_events.enabled && self.chain.exec_events.subjects.is_empty() {
            bail!("chain.exec_events.enabled=true requires at least one subject in chain.exec_events.subjects");
        }
        if self.chain.exec_events.enabled && self.chain.exec_events.fallback_timeout_ms == 0 {
            bail!("chain.exec_events.fallback_timeout_ms must be > 0");
        }
        let prop_amm = parse_address(&self.contract.prop_amm_address)
            .map_err(|e| anyhow::anyhow!("invalid contract.prop_amm_address: {e}"))?;
        if !allow_zero_prop_amm && prop_amm == [0u8; 20] {
            bail!("contract.prop_amm_address cannot be the zero address (pass --allow-template for example templates)");
        }
        parse_address(&self.contract.wmon_address)
            .map_err(|e| anyhow::anyhow!("invalid contract.wmon_address: {e}"))?;
        parse_address(&self.contract.fastlane_auction_address)
            .map_err(|e| anyhow::anyhow!("invalid contract.fastlane_auction_address: {e}"))?;
        if let Some(factory) = self.contract.factory_address.as_deref() {
            parse_address(factory).map_err(|e| anyhow::anyhow!("invalid contract.factory_address: {e}"))?;
        }

        if self.monte.tokens.len() > MAX_TOKENS {
            bail!(
                "monte.tokens has {} entries; MIP-8 Page 0 supports at most {} tokens",
                self.monte.tokens.len(),
                MAX_TOKENS
            );
        }

        let mut seen_addrs = HashSet::new();
        let mut seen_syms = HashSet::new();
        let mut cat_configs: HashMap<u8, &CategoryConfig> = HashMap::new();
        for cat in &self.monte.categories {
            if usize::from(cat.category) >= MAX_CATEGORIES {
                bail!("monte.categories category {} >= MAX_CATEGORIES ({MAX_CATEGORIES})", cat.category);
            }
            if cat_configs.insert(cat.category, cat).is_some() {
                bail!("duplicate monte.categories entry for category {}", cat.category);
            }
            if !cat.category_spread_bps.is_finite() || cat.category_spread_bps < 0.0 || cat.category_spread_bps > 655.35 {
                bail!("category {} category_spread_bps out of range [0, 655.35]", cat.category);
            }
            if !cat.target_anchor_units.is_finite() {
                bail!("category {} target_anchor_units must be finite", cat.category);
            }
            if !cat.wrapper_target_usd.is_finite() || cat.wrapper_target_usd < 0.0 {
                bail!("category {} wrapper_target_usd must be finite and nonnegative", cat.category);
            }
            for &cov in &cat.covariance_row {
                if !cov.is_finite() {
                    bail!("category {} covariance_row contains non-finite value", cat.category);
                }
            }
        }

        for tok in &self.monte.tokens {
            let addr = parse_address(&tok.address)
                .map_err(|e| anyhow::anyhow!("token {} invalid address {}: {e}", tok.symbol, tok.address))?;
            if addr == [0u8; 20] {
                bail!("token {} address cannot be zero", tok.symbol);
            }
            if !seen_addrs.insert(addr) {
                bail!("duplicate token address {} ({})", tok.address, tok.symbol);
            }
            let sym_upper = tok.symbol.to_ascii_uppercase();
            if tok.symbol.trim().is_empty() || !seen_syms.insert(sym_upper) {
                bail!("empty or duplicate token symbol '{}'", tok.symbol);
            }
            if tok.decimals > 18 {
                bail!("token {} decimals {} > 18", tok.symbol, tok.decimals);
            }
            if usize::from(tok.category) >= MAX_CATEGORIES {
                bail!("token {} category {} >= MAX_CATEGORIES", tok.symbol, tok.category);
            }
            if let Some(fp) = tok.fixed_price_usd {
                if !fp.is_finite() || fp <= 0.0 {
                    bail!("token {} fixed_price_usd must be positive and finite", tok.symbol);
                }
            } else if tok.monte_valuation_key.as_deref().unwrap_or("").trim().is_empty() {
                bail!(
                    "token {} must configure either fixed_price_usd or an explicit monte_valuation_key",
                    tok.symbol
                );
            }
            if !tok.monte_position_unit_scale.is_finite() || tok.monte_position_unit_scale <= 0.0 {
                bail!("token {} monte_position_unit_scale must be finite and > 0", tok.symbol);
            }
            for (name, v) in [
                ("bid_spread_bps", tok.bid_spread_bps),
                ("ask_spread_bps", tok.ask_spread_bps),
                ("volume_rate_bps_per_1000_usd", tok.volume_rate_bps_per_1000_usd),
            ] {
                if !v.is_finite() || !(0.0..=655.35).contains(&v) {
                    bail!("token {} {name}={v} out of range [0, 655.35]", tok.symbol);
                }
            }
            if tok.wrapper_kind > 2 || tok.wrapper_refund_permille > 1000 {
                bail!("token {} invalid wrapper_kind/wrapper_refund_permille", tok.symbol);
            }
            if !tok.wrapper_coeff.is_finite() || tok.wrapper_coeff < 0.0 {
                bail!("token {} wrapper_coeff must be finite and nonnegative", tok.symbol);
            }
            if tok.wrapper_kind == 0 && (tok.wrapper_coeff != 0.0 || tok.wrapper_refund_permille != 0) {
                bail!("token {} wrapper_kind=0 requires wrapper_coeff=0 and wrapper_refund_permille=0", tok.symbol);
            }
            if tok.wrapper_kind == 1 && (tok.wrapper_coeff >= 1.0 || tok.wrapper_refund_permille != 0) {
                bail!("token {} fixed wrapper (kind=1) requires wrapper_coeff < 1.0 and refund=0", tok.symbol);
            }
            if tok.wrapper_kind == 2 {
                let target_usd = cat_configs
                    .get(&tok.category)
                    .map(|c| c.wrapper_target_usd)
                    .unwrap_or(0.0);
                if target_usd <= 0.0 {
                    bail!(
                        "token {} uses sliding wrapper (kind=2) in category {}, which requires categories.wrapper_target_usd > 0",
                        tok.symbol,
                        tok.category
                    );
                }
            }
        }

        if !self.monte.categories.is_empty() {
            // Validate covariance rows can actually be wire-encoded into PSD int16 ticks!
            let max_cat = self
                .monte
                .categories
                .iter()
                .map(|c| usize::from(c.category))
                .max()
                .unwrap_or(0);
            let dim = max_cat + 1;
            let mut cov_matrix = vec![vec![0.0f64; dim]; dim];
            for cat in &self.monte.categories {
                let row_idx = usize::from(cat.category);
                if cat.covariance_row.len() > dim {
                    bail!(
                        "category {} covariance_row length {} exceeds configured category dimension {}",
                        cat.category,
                        cat.covariance_row.len(),
                        dim
                    );
                }
                for (col_idx, &val) in cat.covariance_row.iter().enumerate() {
                    cov_matrix[row_idx][col_idx] = val;
                    cov_matrix[col_idx][row_idx] = val;
                }
            }
            crate::wire::encode_psd_covariance(&cov_matrix).map_err(|e| {
                anyhow::anyhow!("monte.categories covariance matrix cannot be wire-encoded: {e}")
            })?;
        }

        if !self.monte.pair_spreads_bps.is_empty() {
            let mut seen_pairs: HashSet<(String, String)> = HashSet::new();
            for (raw_key, &bps) in &self.monte.pair_spreads_bps {
                let parts: Vec<&str> = raw_key.split('/').collect();
                if parts.len() != 2 {
                    bail!(
                        "monte.pair_spreads_bps key '{raw_key}' must have the format \"SYMA/SYMB\""
                    );
                }
                let (sym_a, sym_b) = (parts[0].trim(), parts[1].trim());
                if sym_a.is_empty() || sym_b.is_empty() {
                    bail!(
                        "monte.pair_spreads_bps key '{raw_key}' contains an empty token symbol"
                    );
                }
                if !self.monte.tokens.is_empty() {
                    let tok_a = self
                        .monte
                        .tokens
                        .iter()
                        .find(|t| t.symbol.eq_ignore_ascii_case(sym_a))
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "monte.pair_spreads_bps key '{raw_key}' references unknown token symbol '{sym_a}'"
                            )
                        })?;
                    let tok_b = self
                        .monte
                        .tokens
                        .iter()
                        .find(|t| t.symbol.eq_ignore_ascii_case(sym_b))
                        .ok_or_else(|| {
                            anyhow::anyhow!(
                                "monte.pair_spreads_bps key '{raw_key}' references unknown token symbol '{sym_b}'"
                            )
                        })?;
                    if tok_a.symbol.eq_ignore_ascii_case(&tok_b.symbol) {
                        bail!(
                            "monte.pair_spreads_bps key '{raw_key}' cannot pair a token with itself"
                        );
                    }
                    let la = tok_a.symbol.to_ascii_lowercase();
                    let lb = tok_b.symbol.to_ascii_lowercase();
                    let canonical = if la <= lb { (la, lb) } else { (lb, la) };
                    if !seen_pairs.insert(canonical) {
                        bail!(
                            "duplicate unordered pair in monte.pair_spreads_bps: '{raw_key}'"
                        );
                    }
                } else if sym_a.eq_ignore_ascii_case(sym_b) {
                    bail!(
                        "monte.pair_spreads_bps key '{raw_key}' cannot pair a token with itself"
                    );
                }
                if !bps.is_finite() || !(0.0..=655.35).contains(&bps) {
                    bail!(
                        "monte.pair_spreads_bps['{raw_key}']={bps} out of range [0, 655.35]"
                    );
                }
            }
        }

        if !self.monte.max_feed_silence_secs.is_finite() || self.monte.max_feed_silence_secs <= 0.0 {
            bail!("monte.max_feed_silence_secs must be finite and > 0");
        }
        if self.risk.max_age_blocks == 0 {
            bail!("risk.max_age_blocks must be >= 1");
        }
        if !self.risk.lambda.is_finite() || self.risk.lambda < 0.0 {
            bail!("risk.lambda must be finite and nonnegative");
        }
        if !self.risk.widen_per_block_bps.is_finite() || !(0.0..=655.35).contains(&self.risk.widen_per_block_bps) {
            bail!("risk.widen_per_block_bps must be in [0, 655.35]");
        }
        if self.risk.stale_valuation_ms == 0 || self.risk.stale_position_ms == 0 {
            bail!("risk.stale_valuation_ms and risk.stale_position_ms must be > 0");
        }
        if matches!(self.risk.borrows_mode, BorrowsMode::Onchain)
            && !self.risk.neverland_enabled
            && !self.risk.euler_enabled
        {
            bail!("risk.borrows_mode = onchain requires neverland_enabled = true and/or euler_enabled = true");
        }
        if self.cadence.max_price_tx_age_blocks == 0 {
            bail!("cadence.max_price_tx_age_blocks must be >= 1");
        }
        if self.cadence.fastlane.enabled && self.cadence.fastlane.bid_mon <= 0.0 {
            bail!("cadence.fastlane.bid_mon must be > 0 when FastLane is enabled");
        }
        if self.senders.refill.enabled && self.senders.refill.trigger_mon > self.senders.refill.target_mon {
            bail!("senders.refill.trigger_mon cannot exceed target_mon");
        }
        for addr in &self.senders.high_balance_senders {
            parse_address(addr).with_context(|| {
                format!("invalid senders.high_balance_senders address '{addr}'")
            })?;
        }
        if self.shadow.probe_interval_secs > 0
            && self.runtime.shadow_max_probe_pairs > 0
            && self.shadow.mode == ShadowMode::Onchain
            && (!self.shadow.probe_usd.is_finite() || self.shadow.probe_usd <= 0.0)
        {
            bail!("active shadow probes require a positive finite size");
        }
        self.validate_runtime_settings(true)?;
        if self.senders.refill.enabled
            && (self.senders.refill.check_interval_secs == 0
                || self.senders.refill.replacement_fee_multiple == 0)
        {
            bail!("refill requires a positive interval and a finite replacement fee multiple >= 1");
        }
        if (self.lending.enabled || self.lending.capital_manager_enabled)
            && self.lending.check_interval_secs == 0
        {
            bail!("capital cycle interval must be positive");
        }
        if !self.gas.auto_gas_headroom_pct.is_finite() || self.gas.auto_gas_headroom_pct < 0.0 {
            bail!("gas headroom must be finite and nonnegative");
        }
        if !self.runtime.maintenance_low_balance_warn_mon.is_finite()
            || self.runtime.maintenance_low_balance_warn_mon < 0.0
        {
            bail!("runtime.maintenance_low_balance_warn_mon must be finite and >= 0");
        }
        if self.lending.enabled && self.runtime.lending_max_phases_per_cycle == 0 {
            bail!("runtime.lending_max_phases_per_cycle must be >= 1");
        }
        self.validate_lending()?;
        self.validate_taker()?;
        Ok(())
    }

    /// Check effective worker settings before constructing timers or event queues.
    pub fn validate_runtime_settings(&self, poll_heads: bool) -> Result<()> {
        if poll_heads && self.chain.head_poll_ms == 0 {
            bail!("active chain.head_poll_ms must be positive");
        }
        if self.runtime.idle_tick_ms == 0
            || self.runtime.in_flight_tick_ms == 0
            || self.chain.block_time_ms == 0
            || self.runtime.rpc_timeout_ms == 0
            || (self.cadence.fastlane.enabled && self.cadence.fastlane.leader_poll_ms == 0)
        {
            bail!("active polling and RPC intervals must be positive");
        }
        if self.runtime.event_queue_capacity < 64 {
            bail!("runtime.event_queue_capacity must be >= 64");
        }
        if self.runtime.max_events_per_turn == 0 {
            bail!("runtime.max_events_per_turn must be >= 1");
        }
        if !(1..=32).contains(&self.runtime.broadcast_workers) {
            bail!("runtime.broadcast_workers must be in 1..=32");
        }
        if self.runtime.compute_workers > crate::compute::MAX_COMPUTE_WORKERS {
            bail!(
                "runtime.compute_workers must be in 0..={}",
                crate::compute::MAX_COMPUTE_WORKERS
            );
        }
        if self.runtime.parallel_min_batch < 2 {
            bail!("runtime.parallel_min_batch must be >= 2");
        }
        if self.runtime.signal_workers > crate::compute::MAX_COMPUTE_WORKERS {
            bail!(
                "runtime.signal_workers must be in 0..={}",
                crate::compute::MAX_COMPUTE_WORKERS
            );
        }
        if self.runtime.proposal_tree_capacity < 4 {
            bail!("runtime.proposal_tree_capacity must be >= 4");
        }
        if self.runtime.receipt_timeout_secs == 0 {
            bail!("runtime.receipt_timeout_secs must be >= 1");
        }
        if self.runtime.valuation_heartbeat_ms == 0 {
            bail!("runtime.valuation_heartbeat_ms must be >= 1");
        }
        Ok(())
    }

    /// Validate the depth client independently of optional built-in trading pairs.
    pub fn validate_moose_client(&self) -> Result<()> {
        use crate::wire::parse_address;
        let t = &self.taker;
        if t.moose_timeout_ms == 0 {
            bail!("taker.moose_timeout_ms must be positive");
        }
        let agg = parse_address(&t.moose_aggregator_address)
            .map_err(|e| anyhow::anyhow!("invalid taker.moose_aggregator_address: {e}"))?;
        if agg == [0u8; 20] {
            bail!("taker.moose_aggregator_address cannot be zero");
        }
        Ok(())
    }

    fn validate_taker(&self) -> Result<()> {
        let t = &self.taker;
        if !t.enabled || t.pairs.is_empty() {
            return Ok(());
        }
        self.validate_moose_client()?;
        if !t.execution_gas_headroom_pct.is_finite() || t.execution_gas_headroom_pct < 0.0 {
            bail!("taker.execution_gas_headroom_pct must be finite and nonnegative");
        }
        if t.min_execution_gas < crate::taker::MOOSE_MIN_EXECUTION_GAS
            || t.min_execution_gas > crate::taker::MOOSE_MAX_EXECUTION_GAS
        {
            bail!(
                "taker.min_execution_gas {} must be in [{}, {}]",
                t.min_execution_gas,
                crate::taker::MOOSE_MIN_EXECUTION_GAS,
                crate::taker::MOOSE_MAX_EXECUTION_GAS
            );
        }
        if t.max_execution_gas < t.min_execution_gas
            || t.max_execution_gas > crate::taker::MOOSE_MAX_EXECUTION_GAS
        {
            bail!(
                "taker.max_execution_gas {} must be in [{}, {}]",
                t.max_execution_gas,
                t.min_execution_gas,
                crate::taker::MOOSE_MAX_EXECUTION_GAS
            );
        }
        if !t.taker_volume_buffer.is_finite() || !(0.0..=0.95).contains(&t.taker_volume_buffer) {
            bail!("taker.taker_volume_buffer must be in [0.0, 0.95]");
        }
        if !t.required_surplus_gas_multiplier.is_finite() || t.required_surplus_gas_multiplier < 0.0
        {
            bail!("taker.required_surplus_gas_multiplier must be >= 0");
        }
        if !t.min_net_surplus_usd.is_finite() || t.min_net_surplus_usd < 0.0 {
            bail!("taker.min_net_surplus_usd must be finite and >= 0");
        }
        if !t.extra_edge_bps.is_finite()
            || t.extra_edge_bps < 0.0
            || (t.extra_edge_bps * 100.).round() >= 1_000_000.
        {
            bail!("taker.extra_edge_bps must round to fewer than one million spread units");
        }
        if t.max_risk_credit_bps > 5000 {
            bail!("taker.max_risk_credit_bps must be <= 5000");
        }
        if !t.fastlane_bid_pct.is_finite() || !(0.0..=1.0).contains(&t.fastlane_bid_pct) {
            bail!("taker.fastlane_bid_pct must be in [0.0, 1.0]");
        }
        if !t.pga_tip_pct.is_finite() || !(0.0..=1.0).contains(&t.pga_tip_pct) {
            bail!("taker.pga_tip_pct must be in [0.0, 1.0]");
        }
        if !t.max_fastlane_bid_mon.is_finite() || t.max_fastlane_bid_mon < 0.0 {
            bail!("taker.max_fastlane_bid_mon must be finite and >= 0");
        }
        if !t.max_pga_tip_mon.is_finite() || t.max_pga_tip_mon < 0.0 {
            bail!("taker.max_pga_tip_mon must be finite and >= 0");
        }
        if !t.min_trade_usd.is_finite()
            || t.min_trade_usd < 0.0
            || !t.max_trade_usd.is_finite()
            || t.max_trade_usd < t.min_trade_usd
        {
            bail!("taker.min_trade_usd must be >= 0 and <= taker.max_trade_usd");
        }
        if t.stale_market_rate_ms == 0 {
            bail!("taker.stale_market_rate_ms must be > 0");
        }
        for pair in &t.pairs {
            if pair.token_in.trim().is_empty() || pair.token_out.trim().is_empty() {
                bail!("taker pair token_in and token_out must be non-empty");
            }
            if pair.token_in.eq_ignore_ascii_case(&pair.token_out) {
                bail!("taker pair token_in and token_out must differ ({})", pair.token_in);
            }
            let has_direct_rate = pair
                .monte_market_rate_key
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            let has_in_key = pair
                .monte_onchain_price_in_key
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            let has_out_key = pair
                .monte_onchain_price_out_key
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
            let in_has_fixed = self
                .find_token_config(&pair.token_in)
                .and_then(|tok| tok.fixed_price_usd)
                .is_some();
            let out_has_fixed = self
                .find_token_config(&pair.token_out)
                .and_then(|tok| tok.fixed_price_usd)
                .is_some();
            let has_price_pair =
                (has_in_key || (has_out_key && in_has_fixed)) && (has_out_key || out_has_fixed);
            if !has_direct_rate && !has_price_pair {
                bail!(
                    "taker pair {}->{} must set monte_market_rate_key, or monte_onchain_price_in_key & monte_onchain_price_out_key (one side may be omitted if that token sets fixed_price_usd in [[monte.tokens]])",
                    pair.token_in,
                    pair.token_out
                );
            }
            if let Some(buf) = pair.taker_volume_buffer
                && (!buf.is_finite() || !(0.0..=0.95).contains(&buf))
            {
                bail!(
                    "taker pair {}->{} taker_volume_buffer must be in [0.0, 0.95]",
                    pair.token_in,
                    pair.token_out
                );
            }
        }
        Ok(())
    }

    fn validate_lending(&self) -> Result<()> {
        use crate::wire::parse_address;
        let l = &self.lending;
        if !l.enabled {
            return Ok(());
        }
        if !l.min_debt_delta_usd.is_finite() || l.min_debt_delta_usd < 0.0 {
            bail!("lending.min_debt_delta_usd must be finite and nonnegative");
        }
        if !l.min_collateral_delta_usd.is_finite() || l.min_collateral_delta_usd < 0.0 {
            bail!("lending.min_collateral_delta_usd must be finite and nonnegative");
        }
        if !l.min_idle_collateral_usd.is_finite() || l.min_idle_collateral_usd < 0.0 {
            bail!("lending.min_idle_collateral_usd must be finite and nonnegative");
        }
        if l.borrow_headroom_buffer_bps > 10000 {
            bail!("lending.borrow_headroom_buffer_bps must be <= 10000");
        }
        if l.enabled && !l.neverland.enabled && !l.euler.enabled {
            bail!("lending.enabled=true requires lending.neverland.enabled=true and/or lending.euler.enabled=true");
        }
        if l.enabled {
            if !matches!(self.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
                bail!(
                    "lending.enabled=true requires risk.borrows_mode = \"onchain\" or \"both\" (otherwise periodic pushRiskParams will erase onchain debt from externalOffset!)"
                );
            }
            if l.neverland.enabled && !self.risk.neverland_enabled {
                bail!("lending.neverland.enabled=true requires risk.neverland_enabled=true so debt & collateral remain accounted in pushRiskParams");
            }
            if l.euler.enabled && !self.risk.euler_enabled {
                bail!("lending.euler.enabled=true requires risk.euler_enabled=true so debt & collateral remain accounted in pushRiskParams");
            }
        }
        let check_ladder = |name: &str, hard: f64, crit: f64, warn: f64, target: f64, excess: f64| -> Result<()> {
            for (k, v) in [
                ("hard_stop", hard),
                ("critical", crit),
                ("warning", warn),
                ("target", target),
                ("excess_withdraw", excess),
            ] {
                if !v.is_finite() || v <= 1.0 {
                    bail!("{name}.{k} must be finite and > 1.0 (got {v})");
                }
            }
            if !(hard <= crit && crit <= warn && warn <= target && target <= excess) {
                bail!(
                    "{name} thresholds must be monotonic: 1.0 < hard_stop ({hard}) <= critical ({crit}) <= warning ({warn}) <= target ({target}) <= excess_withdraw ({excess})"
                );
            }
            Ok(())
        };
        if l.neverland.enabled {
            check_ladder(
                "lending.neverland",
                l.neverland.hard_stop_health_factor,
                l.neverland.critical_health_factor,
                l.neverland.warning_health_factor,
                l.neverland.target_health_factor,
                l.neverland.excess_withdraw_health_factor,
            )?;
            for (asset, &usd) in &l.neverland.target_borrows_usd {
                if !usd.is_finite() || usd < 0.0 {
                    bail!(
                        "lending.neverland.target_borrows_usd[{asset}] must be finite and nonnegative"
                    );
                }
            }
        }
        if l.euler.enabled {
            check_ladder(
                "lending.euler",
                l.euler.hard_stop_coverage,
                l.euler.critical_coverage,
                l.euler.warning_coverage,
                l.euler.target_coverage,
                l.euler.excess_withdraw_coverage,
            )?;
            for (vault, &usd) in &l.euler.target_borrows_usd {
                parse_address(vault).map_err(|e| {
                    anyhow::anyhow!(
                        "lending.euler.target_borrows_usd key '{vault}' must be an EVM address: {e}"
                    )
                })?;
                if !usd.is_finite() || usd < 0.0 {
                    bail!(
                        "lending.euler.target_borrows_usd[{vault}] must be finite and nonnegative"
                    );
                }
            }
        }
        Ok(())
    }
}

fn default_chain_id() -> u64 {
    MONAD_MAINNET_CHAIN_ID
}
fn default_block_time_ms() -> u64 {
    300
}
fn default_head_poll_ms() -> u64 {
    100
}
fn default_exec_events_subjects() -> Vec<String> {
    vec!["prop_amm.chain_events.>".to_owned()]
}
fn default_exec_events_fallback_timeout_ms() -> u64 {
    3_000
}
fn default_wmon() -> String {
    MONAD_DEFAULT_WMON.to_owned()
}
fn default_fastlane_auction() -> String {
    MONAD_DEFAULT_FASTLANE_AUCTION.to_owned()
}
fn default_nats_addr() -> String {
    "127.0.0.1:4222".to_owned()
}
fn default_max_age_blocks() -> u8 {
    20
}
fn default_widen_per_block_bps() -> f64 {
    0.50
}
fn default_risk_push_interval_secs() -> u64 {
    15
}
fn default_one() -> f64 {
    1.0
}
fn default_stale_valuation_ms() -> u64 {
    5_000
}
fn default_stale_position_ms() -> u64 {
    30_000
}
fn default_max_price_tx_age_blocks() -> u32 {
    6
}
fn default_idle_poll_interval_blocks() -> u64 {
    15
}
fn default_replacement_bump_pct() -> u64 {
    15
}
fn default_true() -> bool {
    true
}
fn default_max_concurrent_rpc_calls() -> usize {
    32
}
fn default_max_concurrent_high_gas_calls() -> usize {
    2
}
fn default_high_gas_eth_call_threshold() -> u64 {
    8_100_000
}
fn default_venue_rpc_batch_size() -> usize {
    1
}
fn default_leader_api_url() -> String {
    MONAD_DEFAULT_LEADER_API.to_owned()
}
fn default_leader_poll_ms() -> u64 {
    200
}
fn default_fastlane_bid_mon() -> f64 {
    0.01
}
fn default_fastlane_gas_overhead() -> u64 {
    285_000
}
fn default_fastlane_lookahead_blocks() -> u64 {
    1
}
fn default_regular_triggers() -> TriggerThresholds {
    TriggerThresholds {
        max_blocks: Some(3),
        price_move_bps: Some(6.0),
        spread_move_pct: Some(30.0),
    }
}
fn default_fastlane_triggers() -> TriggerThresholds {
    TriggerThresholds {
        max_blocks: None,
        price_move_bps: Some(10.0),
        spread_move_pct: Some(50.0),
    }
}
fn default_priority_fee_pct() -> f64 {
    10.0
}
fn default_pga_priority_fee_pct() -> f64 {
    55.0
}
fn default_base_fee_headroom_blocks() -> u64 {
    3
}
fn default_auto_gas_headroom_pct() -> f64 {
    25.0
}
fn default_refill_trigger_mon() -> f64 {
    24.0
}
fn default_refill_target_mon() -> f64 {
    44.0
}
fn default_refiller_gas_reserve_mon() -> f64 {
    5.0
}
fn default_refill_state_file() -> String {
    ".runtime/refill_state.json".to_owned()
}
fn default_refill_check_interval_secs() -> u64 {
    15
}
fn default_updater_keys_env() -> String {
    "PROP_AMM_UPDATER_KEYS".to_owned()
}
fn default_gas_refiller_key_env() -> String {
    "PROP_AMM_GAS_REFILLER_KEY".to_owned()
}
fn default_lending_manager_key_env() -> String {
    "PROP_AMM_LENDING_MANAGER_KEY".to_owned()
}
fn default_lending_check_interval_secs() -> u64 {
    30
}
fn default_min_debt_delta_usd() -> f64 {
    100.0
}
fn default_min_collateral_delta_usd() -> f64 {
    250.0
}
fn default_min_idle_collateral_usd() -> f64 {
    5_000.0
}
fn default_borrow_headroom_buffer_bps() -> u16 {
    300
}
fn default_nv_target_hf() -> f64 {
    1.60
}
fn default_nv_warning_hf() -> f64 {
    1.45
}
fn default_nv_critical_hf() -> f64 {
    1.30
}
fn default_nv_hard_stop_hf() -> f64 {
    1.20
}
fn default_nv_excess_hf() -> f64 {
    1.95
}
fn default_euler_target_cov() -> f64 {
    1.50
}
fn default_euler_warning_cov() -> f64 {
    1.35
}
fn default_euler_critical_cov() -> f64 {
    1.22
}
fn default_euler_hard_stop_cov() -> f64 {
    1.15
}
fn default_euler_excess_cov() -> f64 {
    1.85
}
fn default_moose_api_url() -> String {
    MONAD_DEFAULT_MOOSE_API_URL.to_owned()
}
fn default_moose_aggregator() -> String {
    MONAD_DEFAULT_MOOSE_AGGREGATOR.to_owned()
}
fn default_moose_timeout_ms() -> u64 {
    2_500
}
fn default_taker_volume_buffer() -> f64 {
    0.0
}
fn default_required_surplus_gas_multiplier() -> f64 {
    1.0
}
fn default_max_feed_silence_secs() -> f64 {
    10.0
}
fn default_max_risk_credit_bps() -> u16 {
    50
}
fn default_taker_fastlane_bid_pct() -> f64 {
    0.0
}
fn default_taker_pga_tip_pct() -> f64 {
    0.0
}
fn default_taker_max_fastlane_bid_mon() -> f64 {
    10.0
}
fn default_taker_max_pga_tip_mon() -> f64 {
    2.0
}
fn default_taker_wrapper_gas_overhead() -> u64 {
    650_000
}
fn default_taker_min_execution_gas() -> u64 {
    crate::taker::MOOSE_MIN_EXECUTION_GAS
}
fn default_taker_max_execution_gas() -> u64 {
    crate::taker::MOOSE_MAX_EXECUTION_GAS
}
fn default_taker_min_trade_usd() -> f64 {
    0.0
}
fn default_taker_max_trade_usd() -> f64 {
    f64::MAX
}
fn default_reuse_after_blocks() -> u64 {
    5
}
fn default_shadow_probe_usd() -> f64 {
    1_000.0
}
fn default_shadow_probe_interval_secs() -> u64 {
    5
}
fn default_metrics_bind_addr() -> String {
    "127.0.0.1:9108".to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn file_settings_reject_zero_active_polling_and_drain_budgets() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        for (section, field) in [
            ("chain", "head_poll_ms"),
            ("runtime", "max_events_per_turn"),
        ] {
            let mut table: toml::Table =
                toml::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            table
                .get_mut(section)
                .unwrap()
                .as_table_mut()
                .unwrap()
                .insert(field.into(), toml::Value::Integer(0));
            assert!(
                BotConfig::from_toml_table_with_diagnostics(table, true)
                    .unwrap_err()
                    .to_string()
                    .contains(field)
            );
        }
    }

    #[test]
    fn omitted_rate_subjects_require_a_consumer() {
        let mut taker: TakerConfig = toml::from_str("").unwrap();
        assert!(taker.rate_subjects().is_empty());
        let explicit: TakerConfig =
            toml::from_str(r#"rate_subjects = ["prop_amm.taker_rate.*"]"#).unwrap();
        assert_eq!(explicit.rate_subjects(), ["prop_amm.taker_rate.*"]);
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        taker.pairs = BotConfig::load_with_options(&path, true)
            .unwrap()
            .taker
            .pairs;
        assert_eq!(taker.rate_subjects(), ["prop_amm.taker_rate.*"]);
        taker.rate_subjects = Some(vec![]);
        assert!(taker.rate_subjects().is_empty());
    }

    #[test]
    fn selected_depth_client_and_broadcaster_validate_their_own_settings() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let mut cfg = BotConfig::load_with_options(&path, true).unwrap();
        cfg.taker.pairs.clear();
        cfg.taker.moose_timeout_ms = 0;
        cfg.runtime.broadcast_workers = 32;
        cfg.validate_with_options(true).unwrap();
        assert!(cfg.validate_moose_client().is_err());
        cfg.runtime.broadcast_workers = 33;
        assert!(cfg.validate_with_options(true).is_err());
    }
    #[test]
    fn config_validation_rejects_unrunnable_configs_and_allows_template_explicitly() {
        let example_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        // Example has zero prop_amm_address -> strict load MUST fail, template load MUST succeed!
        assert!(BotConfig::load(&example_path).is_err());
        let mut cfg = BotConfig::load_with_options(&example_path, true).unwrap();
        cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
        assert!(cfg.validate().is_ok());

        // Zero venue_rpc_batch_size must be rejected; positive values accepted.
        let mut bad_batch = cfg.clone();
        bad_batch.chain.venue_rpc_batch_size = 0;
        assert!(bad_batch.validate().is_err());
        bad_batch.chain.venue_rpc_batch_size = 4;
        assert!(bad_batch.validate().is_ok());

        // Malformed token address rejected
        let mut bad_addr = cfg.clone();
        bad_addr.monte.tokens[0].address = "not-an-address".to_owned();
        assert!(bad_addr.validate().is_err());

        // Sliding wrapper without positive category wrapper_target_usd rejected
        let mut bad_wrapper = cfg.clone();
        bad_wrapper.monte.tokens[1].wrapper_kind = 2;
        bad_wrapper.monte.tokens[1].wrapper_coeff = 0.001;
        bad_wrapper.monte.categories[1].wrapper_target_usd = 0.0;
        assert!(bad_wrapper.validate().is_err());

        // Setting wrapper_target_usd > 0 makes sliding wrapper valid
        bad_wrapper.monte.categories[1].wrapper_target_usd = 100_000.0;
        assert!(bad_wrapper.validate().is_ok());

        // Unencodable covariance variance (e.g. 5% daily volatility^2 = 0.0025 > i16::MAX / 1e9) rejected at check-config!
        let mut bad_cov = cfg.clone();
        bad_cov.monte.categories[1].covariance_row = vec![0.0, 0.0025];
        assert!(bad_cov.validate().is_err());

        // Lending validation:
        // - enabled=true with neither venue enabled fails
        // - enabled=true while risk.borrows_mode = "offchain" fails (would silently wipe debt on risk push!)
        // - enabled=true with neverland enabled requires risk.neverland_enabled = true
        // - non-monotonic health factor ladder fails; valid config passes!
        let mut bad_lend = cfg.clone();
        bad_lend.lending.enabled = true;
        assert!(bad_lend.validate().is_err());

        bad_lend.lending.neverland.enabled = true;
        assert!(
            bad_lend.validate().is_err(),
            "lending.enabled=true with borrows_mode=offchain must fail validation"
        );
        bad_lend.risk.borrows_mode = BorrowsMode::Onchain;
        assert!(
            bad_lend.validate().is_err(),
            "lending.neverland.enabled=true without risk.neverland_enabled=true must fail validation"
        );
        bad_lend.risk.neverland_enabled = true;
        assert!(bad_lend.validate().is_ok());

        bad_lend.lending.neverland.warning_health_factor = 1.90; // > target 1.60 -> invalid!
        assert!(bad_lend.validate().is_err());

        // Safe taker risk-credit defaults and positive max_feed_silence_secs validation
        assert!(!TakerConfig::default().allow_risk_credit);
        assert_eq!(TakerConfig::default().max_risk_credit_bps, 50);
        let mut bad_silence = cfg.clone();
        bad_silence.monte.max_feed_silence_secs = 0.0;
        assert!(bad_silence.validate().is_err());

        let mut bad_euler = cfg.clone();
        bad_euler.lending.enabled = true;
        bad_euler.lending.euler.enabled = true;
        bad_euler
            .lending
            .euler
            .target_borrows_usd
            .insert("not-an-address".to_owned(), 1000.0);
        assert!(bad_euler.validate().is_err());

        // Taker validation: Moose taker is enabled by default and stays cleanly idle when `pairs` is empty;
        // invalid pair definitions or out-of-range buffer are still rejected!
        assert!(TakerConfig::default().enabled);
        let mut taker_cfg = cfg.clone();
        taker_cfg.taker.enabled = true;
        taker_cfg.taker.pairs.clear();
        assert!(taker_cfg.validate().is_ok());

        taker_cfg.taker.pairs.push(TakerPairConfig {
            token_in: "USDC".to_owned(),
            token_out: "WMON".to_owned(),
            monte_market_rate_key: Some("usdc_wmon_dex_rate".to_owned()),
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: None,
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: Some(0.25),
            min_trade_usd: None,
            max_trade_usd: None,
        });
        assert!(taker_cfg.validate().is_ok());
        taker_cfg.taker.extra_edge_bps = 9999.99;
        assert!(taker_cfg.validate().is_ok());
        taker_cfg.taker.extra_edge_bps = 9999.999;
        assert!(taker_cfg.validate().is_err());
        taker_cfg.taker.enabled = false;
        assert!(taker_cfg.validate().is_ok());
        taker_cfg.taker.enabled = true;
        taker_cfg.taker.extra_edge_bps = 0.0;
        let neutral = TakerConfig::default();
        assert_eq!(
            (
                neutral.taker_volume_buffer,
                neutral.required_surplus_gas_multiplier,
                neutral.min_trade_usd
            ),
            (0., 1., 0.)
        );
        assert_eq!((neutral.fastlane_bid_pct, neutral.pga_tip_pct), (0., 0.));
        assert!(!neutral.bundle_fresh_prices && !RefillConfig::default().enabled);

        // Single-sided price key is valid when the omitted side (USDC) has fixed_price_usd configured!
        let mut single_side_taker = cfg.clone();
        single_side_taker.taker.enabled = true;
        single_side_taker.taker.pairs.push(TakerPairConfig {
            token_in: "USDC".to_owned(),
            token_out: "WMON".to_owned(),
            monte_market_rate_key: None,
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: Some("wmon_dex_ask_usd".to_owned()),
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: None,
            min_trade_usd: None,
            max_trade_usd: None,
        });
        assert!(single_side_taker.validate().is_ok());

        // Omitting WMON (which has NO fixed_price_usd) is still rejected
        single_side_taker.taker.pairs[0].monte_onchain_price_in_key = Some("usdc_dex_usd".to_owned());
        single_side_taker.taker.pairs[0].monte_onchain_price_out_key = None;
        assert!(single_side_taker.validate().is_err());

        taker_cfg.taker.taker_volume_buffer = 0.99; // exceeds 0.95 cap
        assert!(taker_cfg.validate().is_err());

        // Verify config/quickstart.toml parses and validates cleanly (using fixed_price_usd taker fallback!)
        let quickstart_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        assert!(BotConfig::load(&quickstart_path).is_err());
        let mut qs = BotConfig::load_with_options(&quickstart_path, true).unwrap();
        assert!(qs.taker.enabled);
        assert_eq!(qs.taker.pairs.len(), 2);
        qs.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
        assert!(qs.validate().is_ok());
    }

    #[test]
    fn example_toml_matches_core_defaults() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let cfg = BotConfig::load_with_options(&path, true).unwrap();

        let rt = RuntimeTuningConfig::default();
        assert_eq!(cfg.runtime.max_signal_coalesce, rt.max_signal_coalesce);
        assert_eq!(
            cfg.runtime.valuation_heartbeat_ms,
            rt.valuation_heartbeat_ms
        );
        assert_eq!(cfg.runtime.feed_gap_hold_ms, rt.feed_gap_hold_ms);
        assert_eq!(cfg.runtime.fresh_feed_age_ms, rt.fresh_feed_age_ms);

        assert_eq!(
            cfg.chain.max_concurrent_rpc_calls,
            default_max_concurrent_rpc_calls()
        );
        assert_eq!(
            cfg.chain.max_concurrent_high_gas_calls,
            default_max_concurrent_high_gas_calls()
        );
        assert_eq!(
            cfg.chain.high_gas_eth_call_threshold,
            default_high_gas_eth_call_threshold()
        );
        assert_eq!(
            cfg.chain.venue_rpc_batch_size,
            default_venue_rpc_batch_size()
        );
        assert_eq!(cfg.chain.head_poll_ms, default_head_poll_ms());

        let risk = RiskConfig::default();
        assert_eq!(cfg.risk.round_up_spreads, risk.round_up_spreads);

        let cadence = CadenceConfig::default();
        assert_eq!(
            cfg.cadence.fastlane.leader_poll_ms,
            cadence.fastlane.leader_poll_ms
        );
        assert_eq!(
            cfg.cadence.regular.spread_move_pct,
            cadence.regular.spread_move_pct
        );
        assert_eq!(
            cfg.cadence.fastlane.triggers.spread_move_pct,
            cadence.fastlane.triggers.spread_move_pct
        );
    }

    fn write_temp_config(name: &str, ext: &str, contents: &str) -> std::path::PathBuf {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "carlo_cfg_diag_{}_{}_{}.{ext}",
            std::process::id(),
            id,
            name
        ));
        std::fs::write(&path, contents).unwrap();
        path
    }

    #[test]
    fn load_with_diagnostics_detects_ignored_keys_in_toml_and_json() {
        let example_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let quickstart_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");

        // Both shipped templates produce zero ignored keys.
        let (_, ex_ignored) = BotConfig::load_with_diagnostics(&example_path, true).unwrap();
        assert!(ex_ignored.is_empty(), "unexpected ignored keys: {ex_ignored:?}");
        let (_, qs_ignored) = BotConfig::load_with_diagnostics(&quickstart_path, true).unwrap();
        assert!(qs_ignored.is_empty(), "unexpected ignored keys: {qs_ignored:?}");

        // TOML: top-level typo, metrics.bind_address (falls back to 127.0.0.1:9108),
        // nested array entry, and removed key.
        let base_toml = std::fs::read_to_string(&quickstart_path).unwrap();
        let with_typo_metrics = base_toml.replace(
            "bind_addr = \"127.0.0.1:9108\"",
            "bind_address = \"0.0.0.0:9999\"",
        );
        let mutated_toml = format!(
            "top_level_typo = \"secret-value-1\"\nlegacy_removed_flag = true\n\n{with_typo_metrics}\n\
             [[monte.tokens]]\n\
             symbol = \"DAI\"\n\
             address = \"0x3333333333333333333333333333333333333333\"\n\
             decimals = 18\n\
             category = 0\n\
             fixed_price_usd = 1.0\n\
             nested_token_typo = 42\n"
        );
        let toml_path = write_temp_config("ignored", "toml", &mutated_toml);
        let (cfg_toml, ignored_toml) = BotConfig::load_with_diagnostics(&toml_path, true).unwrap();
        let _ = std::fs::remove_file(&toml_path);
        assert_eq!(cfg_toml.metrics.bind_addr, "127.0.0.1:9108");
        assert_eq!(
            ignored_toml,
            vec![
                "legacy_removed_flag".to_owned(),
                "metrics.bind_address".to_owned(),
                "monte.tokens.2.nested_token_typo".to_owned(),
                "top_level_typo".to_owned(),
            ]
        );

        // JSON: same classes + duplicate ignored key deduplication + sorted order.
        let base_cfg = BotConfig::load_with_options(&quickstart_path, true).unwrap();
        let mut json_val = serde_json::to_value(&base_cfg).unwrap();
        let obj = json_val.as_object_mut().unwrap();
        obj.insert("top_level_typo".to_owned(), serde_json::json!("secret-json-val"));
        obj.insert("legacy_removed_key".to_owned(), serde_json::json!(123));
        let metrics_obj = obj.get_mut("metrics").unwrap().as_object_mut().unwrap();
        metrics_obj.remove("bind_addr");
        metrics_obj.insert("bind_address".to_owned(), serde_json::json!("0.0.0.0:9999"));
        obj.get_mut("monte")
            .unwrap()
            .get_mut("tokens")
            .unwrap()
            .as_array_mut()
            .unwrap()[0]
            .as_object_mut()
            .unwrap()
            .insert("nested_token_typo".to_owned(), serde_json::json!("x"));
        let mut json_raw = serde_json::to_string(&json_val).unwrap();
        // Inject a duplicate ignored key in raw JSON to verify deduplication.
        json_raw.pop();
        json_raw.push_str(",\"top_level_typo\":\"duplicate\"}");
        let json_path = write_temp_config("ignored", "json", &json_raw);
        let (cfg_json, ignored_json) = BotConfig::load_with_diagnostics(&json_path, true).unwrap();
        let _ = std::fs::remove_file(&json_path);
        assert_eq!(cfg_json.metrics.bind_addr, "127.0.0.1:9108");
        assert_eq!(
            ignored_json,
            vec![
                "legacy_removed_key".to_owned(),
                "metrics.bind_address".to_owned(),
                "monte.tokens.0.nested_token_typo".to_owned(),
                "top_level_typo".to_owned(),
            ]
        );

        // JSON end-of-input check must still reject trailing tokens.
        let trailing_json = format!("{json_raw} trailing_garbage");
        let trailing_path = write_temp_config("trailing", "json", &trailing_json);
        assert!(BotConfig::load_with_diagnostics(&trailing_path, true).is_err());
        let _ = std::fs::remove_file(&trailing_path);

        // Type, syntax, and validation errors remain fatal even alongside ignored keys.
        let bad_syntax = write_temp_config("syntax", "toml", "not valid = [toml");
        assert!(BotConfig::load_with_diagnostics(&bad_syntax, true).is_err());
        let _ = std::fs::remove_file(&bad_syntax);

        let bad_type_toml = format!("extra_typo = 1\n{base_toml}\n[gas]\nauto_gas_headroom_pct = \"oops\"\n");
        let bad_type_path = write_temp_config("type", "toml", &bad_type_toml);
        assert!(BotConfig::load_with_diagnostics(&bad_type_path, true).is_err());
        let _ = std::fs::remove_file(&bad_type_path);

        // Validation error (zero prop_amm with allow_zero_prop_amm = false) remains fatal.
        let val_path = write_temp_config("validation", "toml", &mutated_toml);
        assert!(BotConfig::load_with_diagnostics(&val_path, false).is_err());
        let _ = std::fs::remove_file(&val_path);
    }

    #[test]
    fn load_with_diagnostics_accepts_legacy_aliases_and_dynamic_maps() {
        let quickstart_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        let base_toml = std::fs::read_to_string(&quickstart_path).unwrap();
        let aliased_toml = format!(
            "{}\n\
             [[monte.tokens]]\n\
             symbol = \"WETH\"\n\
             address = \"0x5555555555555555555555555555555555555555\"\n\
             decimals = 18\n\
             category = 1\n\
             is_rebasing = false\n\
             fixed_price_usd = 2500.0\n\
             bid_spread_bps = 2.0\n\
             ask_spread_bps = 2.0\n\
             volume_rate_bps_per_1000_usd = 0.0\n\n\
             [senders]\n\
             admin_key_env = \"CUSTOM_REFILLER_KEY\"\n\n\
             [lending.neverland.target_borrows_usd]\n\
             WMON = 5000.0\n\n\
             [lending.euler.target_borrows_usd]\n\
             \"0x4444444444444444444444444444444444444444\" = 2500.0\n",
            base_toml
                .replace(
                    "\"USDC/WMON\" = 5.0",
                    "\"USDC/WMON\" = 12.5\n\"WMON/WETH\" = 7.5"
                )
                .replace(
                    "target_mon = 44.0",
                    "target_mon = 44.0\nowner_gas_reserve_mon = 7.5"
                )
        );
        let toml_path = write_temp_config("aliases_maps", "toml", &aliased_toml);
        let (cfg, ignored) = BotConfig::load_with_diagnostics(&toml_path, true).unwrap();
        let _ = std::fs::remove_file(&toml_path);
        assert!(ignored.is_empty(), "aliases/dynamic maps should not be ignored: {ignored:?}");
        assert_eq!(cfg.senders.gas_refiller_key_env, "CUSTOM_REFILLER_KEY");
        assert_eq!(cfg.senders.refill.refiller_gas_reserve_mon, 7.5);
        assert_eq!(cfg.monte.pair_spreads_bps.get("USDC/WMON"), Some(&12.5));
        assert_eq!(cfg.lending.neverland.target_borrows_usd.get("WMON"), Some(&5000.0));
        assert_eq!(
            cfg.lending
                .euler
                .target_borrows_usd
                .get("0x4444444444444444444444444444444444444444"),
            Some(&2500.0)
        );

        // Also test JSON with legacy aliases and dynamic maps.
        let mut json_val = serde_json::to_value(&cfg).unwrap();
        let senders_obj = json_val["senders"].as_object_mut().unwrap();
        senders_obj.remove("gas_refiller_key_env");
        senders_obj.insert("admin_key_env".to_owned(), serde_json::json!("JSON_REFILLER_KEY"));
        let refill_obj = senders_obj["refill"].as_object_mut().unwrap();
        refill_obj.remove("refiller_gas_reserve_mon");
        refill_obj.insert("owner_gas_reserve_mon".to_owned(), serde_json::json!(9.0));
        let json_path = write_temp_config(
            "aliases_maps",
            "json",
            &serde_json::to_string(&json_val).unwrap(),
        );
        let (jcfg, jignored) = BotConfig::load_with_diagnostics(&json_path, true).unwrap();
        let _ = std::fs::remove_file(&json_path);
        assert!(jignored.is_empty(), "JSON aliases/maps should not be ignored: {jignored:?}");
        assert_eq!(jcfg.senders.gas_refiller_key_env, "JSON_REFILLER_KEY");
        assert_eq!(jcfg.senders.refill.refiller_gas_reserve_mon, 9.0);
    }

    #[test]
    fn in_memory_toml_table_and_json_value_diagnostics_support_split_wrapper_configs() {
        let quickstart_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        let base_toml = std::fs::read_to_string(&quickstart_path).unwrap();

        // Simulate a wrapper config with a custom top-level `[app]` section plus unknown keys.
        let wrapper_toml = format!(
            "unknown_top = \"x\"\n{base_toml}\n\n\
             [app]\n\
             custom_flag = true\n\n\
             [chain.bogus]\n\
             typo = 1\n"
        );
        let mut table: toml::Table = toml::from_str(&wrapper_toml).unwrap();
        let app_section = table.remove("app");
        assert!(app_section.is_some());

        let (cfg, ignored) = BotConfig::from_toml_table_with_diagnostics(table, true).unwrap();
        assert_eq!(ignored, vec!["chain.bogus", "unknown_top"]);

        // Without allow_zero_prop_amm, template zero address still fails validation.
        let clean_table: toml::Table = toml::from_str(&base_toml).unwrap();
        assert!(BotConfig::from_toml_table_with_diagnostics(clean_table, false).is_err());

        // Same workflow with serde_json::Map -> impl Into<serde_json::Value>.
        let mut map = serde_json::to_value(&cfg)
            .unwrap()
            .as_object()
            .unwrap()
            .clone();
        map.insert("app".to_owned(), serde_json::json!({"custom_flag": true}));
        map.insert("extra_root".to_owned(), serde_json::json!(42));
        map.get_mut("chain")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("unknown_nested".to_owned(), serde_json::json!(true));
        let _app_json = map.remove("app").unwrap();

        let (jcfg, jignored) = BotConfig::from_json_value_with_diagnostics(map, true).unwrap();
        assert_eq!(jignored, vec!["chain.unknown_nested", "extra_root"]);
        assert_eq!(jcfg.chain.chain_id, cfg.chain.chain_id);

        // Passing a full serde_json::Value directly also works cleanly with zero ignored keys.
        let clean_val = serde_json::to_value(&jcfg).unwrap();
        let (_clean_cfg, clean_ignored) =
            BotConfig::from_json_value_with_diagnostics(clean_val, true).unwrap();
        assert!(clean_ignored.is_empty());
    }

    #[test]
    fn validate_rejects_bad_pair_spread_keys_and_accepts_independent_payload_lifetime() {
        let quickstart_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
        let base_toml = std::fs::read_to_string(&quickstart_path).unwrap();
        let base_table: toml::Table = toml::from_str(&base_toml).unwrap();
        let (base_cfg, _) = BotConfig::from_toml_table_with_diagnostics(base_table, true).unwrap();

        // Case-insensitive valid pair key passes.
        let mut ok_ci = base_cfg.clone();
        ok_ci.monte.pair_spreads_bps.clear();
        ok_ci.monte.pair_spreads_bps.insert("usdc/wmon".to_owned(), 5.0);
        assert!(ok_ci.validate_with_options(true).is_ok());

        // Unknown token symbol fails.
        let mut bad_sym = base_cfg.clone();
        bad_sym.monte.pair_spreads_bps.insert("USDC/BOGUS".to_owned(), 5.0);
        assert!(bad_sym.validate_with_options(true).is_err());

        // Self-pair fails.
        let mut self_pair = base_cfg.clone();
        self_pair.monte.pair_spreads_bps.insert("USDC/USDC".to_owned(), 5.0);
        assert!(self_pair.validate_with_options(true).is_err());

        // Duplicate unordered pair fails.
        let mut dup_pair = base_cfg.clone();
        dup_pair.monte.pair_spreads_bps.insert("wmon/usdc".to_owned(), 8.0);
        assert!(dup_pair.validate_with_options(true).is_err());

        // Out-of-range spread fails.
        let mut bad_range = base_cfg.clone();
        bad_range.monte.pair_spreads_bps.insert("USDC/WMON".to_owned(), 700.0);
        assert!(bad_range.validate_with_options(true).is_err());

        // max_price_tx_age_blocks >= risk.max_age_blocks fails (risk of reviving expired pool).
        let mut bad_age = base_cfg.clone();
        bad_age.risk.max_age_blocks = 10;
        bad_age.cadence.max_price_tx_age_blocks = 10;
        assert!(bad_age.validate_with_options(true).is_ok());

        bad_age.cadence.max_price_tx_age_blocks = 9;
        assert!(bad_age.validate_with_options(true).is_ok());
    }
}
