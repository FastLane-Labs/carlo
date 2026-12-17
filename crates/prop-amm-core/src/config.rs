use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::Path;

pub const MONAD_MAINNET_CHAIN_ID: u64 = 143;
pub const MONAD_DEFAULT_WMON: &str = "0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A";
pub const MONAD_DEFAULT_FASTLANE_AUCTION: &str = "0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58";
pub const MONAD_DEFAULT_LEADER_API: &str = "https://monad-leader.fastlane.xyz/v1/leaderinfo";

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
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChainConfig {
    #[serde(default = "default_chain_id")]
    pub chain_id: u64,
    /// Ordered list of HTTP JSON-RPC endpoints (first is primary, rest are failover).
    pub rpc_urls: Vec<String>,
    /// Block time in milliseconds (Monad = 300ms).
    #[serde(default = "default_block_time_ms")]
    pub block_time_ms: u64,
    /// Head polling cadence in milliseconds for RPC-polling users.
    #[serde(default = "default_head_poll_ms")]
    pub head_poll_ms: u64,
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
    /// Optional strategy ID allowlist for `strategy.*.status` NATS messages.
    /// When non-empty, status snapshots from other strategies are ignored so aliases cannot collide.
    #[serde(default)]
    pub allowed_strategy_ids: Vec<String>,
    /// Optional path to a Monte strategy/valuation JSON config (used by `monte-inprocess` runner).
    #[serde(default)]
    pub monte_strategy_json: Option<String>,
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
    /// Interval in seconds to check xStock issuer multipliers and call syncMultipliers if changed.
    #[serde(default = "default_xstock_sync_interval_secs")]
    pub xstock_sync_interval_secs: u64,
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
            xstock_sync_interval_secs: default_xstock_sync_interval_secs(),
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
    /// Minimum interval in ms between consecutive price update evaluations.
    #[serde(default = "default_eval_interval_ms")]
    pub eval_interval_ms: u64,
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
            eval_interval_ms: default_eval_interval_ms(),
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
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Refill an updater EOA when its MON balance falls below this threshold.
    #[serde(default = "default_refill_trigger_mon")]
    pub trigger_mon: f64,
    /// Target MON balance after refilling an updater EOA.
    #[serde(default = "default_refill_target_mon")]
    pub target_mon: f64,
    /// Native MON runway kept on the admin EOA for maintenance & refill gas.
    #[serde(default = "default_owner_gas_reserve_mon")]
    pub owner_gas_reserve_mon: f64,
    /// Durable JSON state file preventing duplicate refills across restarts.
    #[serde(default = "default_refill_state_file")]
    pub state_file: String,
    /// Refill monitor interval in seconds.
    #[serde(default = "default_refill_check_interval_secs")]
    pub check_interval_secs: u64,
}

impl Default for RefillConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            trigger_mon: default_refill_trigger_mon(),
            target_mon: default_refill_target_mon(),
            owner_gas_reserve_mon: default_owner_gas_reserve_mon(),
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
    /// Environment variable containing the admin EOA private key (used for refills / admin ops).
    #[serde(default = "default_admin_key_env")]
    pub admin_key_env: String,
    /// Blocks after target block before an unmined EOA nonce is polled & reused/replaced.
    #[serde(default = "default_reuse_after_blocks")]
    pub reuse_after_blocks: u64,
    /// Background RPC nonce & balance polling interval in milliseconds.
    #[serde(default = "default_sender_poll_ms")]
    pub rpc_poll_interval_ms: u64,
    /// Blocks between periodic RPC balance sweeps for idle EOAs (discovers external funding).
    #[serde(default = "default_idle_poll_interval_blocks")]
    pub idle_poll_interval_blocks: u64,
    #[serde(default)]
    pub refill: RefillConfig,
}

impl Default for SendersConfig {
    fn default() -> Self {
        Self {
            updater_keys_env: default_updater_keys_env(),
            admin_key_env: default_admin_key_env(),
            reuse_after_blocks: default_reuse_after_blocks(),
            rpc_poll_interval_ms: default_sender_poll_ms(),
            idle_poll_interval_blocks: default_idle_poll_interval_blocks(),
            refill: RefillConfig::default(),
        }
    }
}

impl BotConfig {
    pub fn load(path: &Path) -> Result<Self> {
        Self::load_with_options(path, false)
    }

    pub fn load_with_options(path: &Path, allow_zero_prop_amm: bool) -> Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let cfg: Self = if path.extension().and_then(|s| s.to_str()) == Some("json") {
            serde_json::from_str(&raw)?
        } else {
            toml::from_str(&raw)?
        };
        cfg.validate_with_options(allow_zero_prop_amm)?;
        Ok(cfg)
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
fn default_xstock_sync_interval_secs() -> u64 {
    5
}
fn default_true() -> bool {
    true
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
fn default_eval_interval_ms() -> u64 {
    50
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
fn default_owner_gas_reserve_mon() -> f64 {
    25.0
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
fn default_admin_key_env() -> String {
    "PROP_AMM_ADMIN_KEY".to_owned()
}
fn default_reuse_after_blocks() -> u64 {
    5
}
fn default_sender_poll_ms() -> u64 {
    300
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::Path;

    #[test]
    fn config_validation_rejects_unrunnable_configs_and_allows_template_explicitly() {
        let example_path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        // Example has zero prop_amm_address -> strict load MUST fail, template load MUST succeed!
        assert!(BotConfig::load(&example_path).is_err());
        let mut cfg = BotConfig::load_with_options(&example_path, true).unwrap();
        cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
        assert!(cfg.validate().is_ok());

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
    }
}
