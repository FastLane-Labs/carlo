//! Resilient JSON-RPC client with endpoint failover and block-pinned atomic reads.
//!
//! Uses a SINGLE `eth_call` (`getPoolData(0, 20)`) pinned to an exact block tag/hash
//! so registry metadata, token addresses, prices, inventory, and multipliers are ALWAYS
//! read atomically from one consistent state (eliminating multi-call torn-read races
//! and reducing 30 sequential round trips down to 1).

use anyhow::{Context, Result, anyhow, bail};
use carlo_core::chain_feed::ChainLog;
use carlo_core::execution::TxSubmitOutcome;
use carlo_core::sender_pool::{SenderAccountSnapshot, is_already_known_error_message};
use carlo_core::signer::AccessListEntry;
use carlo_core::snapshot::{DecodedPoolSnapshot, decode_pool_data_return};
pub use carlo_venues::PoolStateDecoder;
use carlo_core::wire::{
    MAX_TOKENS, SLOT_NATIVE, ShadowSwapResult, Word, decode_address_return, decode_bool_return,
    decode_shadow_simulate_swap_result, encode_address_arg_call, encode_get_pool_data_call,
    encode_shadow_simulate_swap_call, format_address, function_selector, parse_address,
};
use carlo_core::xstock::XStockTokenSchedule;
use serde_json::{Value, json};
use std::sync::{Arc, LazyLock};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, Semaphore};

static SEL_BALANCE_OF: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("balanceOf(address)"));
static SEL_TOTAL_SUPPLY: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("totalSupply()"));
static SEL_GET_CURRENT_MULTIPLIER: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getCurrentMultiplier()"));
static SEL_GET_RESERVE_TOKENS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getReserveTokensAddresses(address)"));
static SEL_GET_USER_RESERVE_DATA: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getUserReserveData(address,address)"));
static SEL_GET_EULER_VAULTS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getEulerVaults()"));
static SEL_DEBT_OF: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("debtOf(address)"));
static SEL_ASSET: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("asset()"));
static SEL_GET_NEVERLAND_ACCT: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getNeverlandAccountData()"));
static SEL_GET_NEVERLAND_RESERVE_POS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getNeverlandReservePositionV2(address)"));
static SEL_GET_NEVERLAND_PRICE: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getNeverlandAssetPrice(address)"));
static SEL_GET_RESERVE_CONFIG: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getReserveConfigurationData(address)"));
static SEL_GET_RESERVE_CAPS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getReserveCaps(address)"));
static SEL_GET_EULER_VAULT_POS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getEulerVaultPositionV2(address)"));
static SEL_GET_EULER_VAULT_BALANCES: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getEulerVaultBalances(address)"));
static SEL_EULER_BORROW_PAUSED: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("eulerVaultBorrowPaused(address)"));

#[inline]
fn encode_sel_addr(sel: [u8; 4], addr: [u8; 20]) -> [u8; 36] {
    let mut out = [0u8; 36];
    out[0..4].copy_from_slice(&sel);
    out[16..36].copy_from_slice(&addr);
    out
}

#[inline]
fn encode_sel_addr2(sel: [u8; 4], a: [u8; 20], b: [u8; 20]) -> [u8; 68] {
    let mut out = [0u8; 68];
    out[0..4].copy_from_slice(&sel);
    out[16..36].copy_from_slice(&a);
    out[48..68].copy_from_slice(&b);
    out
}

const ZERO_MARKER_TOP_BYTE: u8 = 0x80;

/// Hard upper bound (in bytes) on HTTP response bodies accepted from `eth_sendRawTransaction`.
/// Enforced incrementally while streaming response chunks so oversized replies cannot cause
/// unbounded memory allocation.
pub const MAX_TX_SUBMIT_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
pub struct BlockHead {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    pub base_fee_wei: u128,
    pub timestamp: Option<u64>,
}

impl BlockHead {
    pub fn block_tag(&self) -> String {
        format!("0x{:x}", self.block_number)
    }
}

impl From<BlockHead> for carlo_core::chain_feed::ChainBlockHead {
    fn from(h: BlockHead) -> Self {
        let mut head = Self::new(h.block_number, h.block_hash, None, h.base_fee_wei);
        head.timestamp = h.timestamp;
        head
    }
}

impl From<&carlo_core::chain_feed::ChainBlockHead> for BlockHead {
    fn from(h: &carlo_core::chain_feed::ChainBlockHead) -> Self {
        Self {
            block_number: h.block_number,
            block_hash: h.block_hash,
            base_fee_wei: h.base_fee_wei,
            timestamp: h.timestamp,
        }
    }
}

#[derive(Clone, Debug)]
pub struct ReceiptLog {
    pub address: [u8; 20],
    pub topics: Vec<[u8; 32]>,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct TxReceipt {
    pub status: bool,
    pub block_number: u64,
    pub tx_index: Option<u32>,
    pub gas_used: u64,
    pub effective_gas_price: u128,
    pub logs: Vec<ReceiptLog>,
}

#[derive(Clone, Debug)]
pub struct EulerVaultBalances {
    pub collateral_vault: [u8; 20],
    pub collateral_asset: [u8; 20],
    pub debt_asset: [u8; 20],
    pub collateral_assets: u128,
    pub debt_assets: u128,
}

#[derive(Clone, Debug)]
pub struct NeverlandAccountData {
    pub total_collateral_base: u128,
    pub total_debt_base: u128,
    pub available_borrows_base: u128,
    pub current_liquidation_threshold_bps: u64,
    pub ltv_bps: u64,
    /// 1e18-scaled health factor (or `u128::MAX` when total_debt_base == 0).
    pub health_factor_wad: u128,
}

#[derive(Clone, Debug)]
pub struct NeverlandReservePosition {
    pub current_a_token_balance: u128,
    pub current_variable_debt: u128,
    pub scaled_a_token_balance: u128,
    pub scaled_variable_debt: u128,
    pub usage_as_collateral_enabled: bool,
}

#[derive(Clone, Debug)]
pub struct NeverlandReserveConfig {
    pub decimals: u8,
    pub ltv_bps: u64,
    pub liquidation_threshold_bps: u64,
    pub usage_as_collateral_enabled: bool,
    pub borrowing_enabled: bool,
    pub is_active: bool,
    pub is_frozen: bool,
}

#[derive(Clone, Debug)]
pub struct NeverlandReserveCaps {
    /// Whole-token borrow cap (0 means uncapped).
    pub borrow_cap_whole: u128,
    /// Whole-token supply cap (0 means uncapped).
    pub supply_cap_whole: u128,
}

#[derive(Clone, Debug)]
pub struct EulerVaultPosition {
    pub collateral_vault: [u8; 20],
    pub collateral_asset: [u8; 20],
    pub debt_asset: [u8; 20],
    pub unit_of_account: [u8; 20],
    pub collateral_assets: u128,
    pub debt_assets: u128,
    pub collateral_value: u128,
    pub liability_value: u128,
    pub collateral_shares: u128,
    pub debt_exact: u128,
    pub debt_interest_accumulator: u128,
}

#[derive(Clone, Debug)]
pub struct FactoryPoolStatus {
    pub is_valid: bool,
    pub has_used_unsupported_impl: bool,
    pub beacon: [u8; 20],
    pub deployed_impl: [u8; 20],
    pub current_impl: [u8; 20],
    pub current_impl_version: u64,
    pub latest_impl: [u8; 20],
    pub latest_impl_version: u64,
    pub is_current_supported: bool,
    pub is_current_latest: bool,
}

impl FactoryPoolStatus {
    /// Returns true iff an untainted pool has a known, strictly newer official implementation
    /// available on `PropAMMFactory`. Refuses unknown/zero versions and factory rollbacks so
    /// CLI tools never recommend a downgrade that would permanently set `hasUsedUnsupportedImpl`.
    pub fn has_valid_forward_upgrade(&self) -> bool {
        !self.has_used_unsupported_impl
            && !self.is_current_latest
            && self.latest_impl != [0u8; 20]
            && self.current_impl_version > 0
            && self.latest_impl_version > self.current_impl_version
    }
}

/// Configurable transport, concurrency, high-gas `eth_call` lane, and quiet-window gating options
/// for [`RpcClient`].
#[derive(Clone, Debug)]
pub struct RpcClientConfig {
    pub tcp_nodelay: bool,
    pub timeout: Duration,
    /// Maximum concurrent read/state RPC calls (`0` = unlimited).
    pub max_concurrent_calls: usize,
    /// Maximum concurrent high-gas `eth_call`s above `high_gas_threshold` (`0` = unlimited).
    pub max_concurrent_high_gas_calls: usize,
    /// Gas limit above which an `eth_call` additionally acquires a high-gas permit.
    pub high_gas_threshold: u64,
    /// Optional shared quiet-window flag (driven by Core's `Strategy::is_quiet_window`); while
    /// `true`, gated background read calls pause briefly so colocated RPC capacity stays free for
    /// transaction broadcasts. `send_raw_transaction` always bypasses this gate!
    pub quiet_window: Option<Arc<AtomicBool>>,
    /// Maximum time a gated read call will defer while `quiet_window` stays true before proceeding.
    pub max_quiet_defer: Duration,
}

impl Default for RpcClientConfig {
    fn default() -> Self {
        Self {
            tcp_nodelay: true,
            timeout: Duration::from_secs(5),
            max_concurrent_calls: 0,
            max_concurrent_high_gas_calls: 0,
            high_gas_threshold: 8_100_000,
            quiet_window: None,
            max_quiet_defer: Duration::from_millis(120),
        }
    }
}

/// Redacts embedded credentials (`user:pass@`), path segments (e.g. API keys like `/v2/<key>`),
/// and query parameters from an HTTP/HTTPS RPC URL before writing it to logs or error strings.
pub fn redact_rpc_url(url: &str) -> String {
    let trimmed = url.trim();
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return "<redacted-rpc-url>".to_owned();
    };
    let (authority, tail) = match rest.find(['/', '?', '#']) {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, ""),
    };
    let host_port = match authority.rsplit_once('@') {
        Some((_, hp)) => hp,
        None => authority,
    };
    let has_sensitive_tail = tail.len() > 1 && tail != "/";
    if has_sensitive_tail {
        format!("{scheme}://{host_port}/<redacted>")
    } else if tail == "/" {
        format!("{scheme}://{host_port}/")
    } else {
        format!("{scheme}://{host_port}")
    }
}

/// Single entry inside a JSON-RPC 2.0 batch submitted via [`RpcClient::call_batch`].
#[derive(Clone, Debug)]
pub struct RpcBatchRequest {
    pub method: String,
    pub params: Value,
}

impl RpcBatchRequest {
    pub fn new(method: impl Into<String>, params: Value) -> Self {
        Self {
            method: method.into(),
            params,
        }
    }
}

/// Per-asset results for the pinned issuer snapshot. Missing reads never replace known schedules.
#[derive(Default, Debug)]
pub struct XStockScheduleReads {
    pub observed: Vec<([u8; 20], XStockTokenSchedule)>,
    pub unavailable: Vec<[u8; 20]>,
}

impl XStockScheduleReads {
    pub(crate) fn into_observed(self) -> Vec<([u8; 20], XStockTokenSchedule)> {
        for token in self.unavailable {
            tracing::warn!(token = %format_address(&token), "issuer schedule unavailable, preserving prior observation");
        }
        self.observed
    }
}
fn decode_taker_spread(word: &[u8]) -> Result<u64> {
    if word.len() != 32 || word[..24].iter().any(|&b| b != 0) {
        bail!("invalid defaultExtraSpreadUnits response");
    }
    let units = u64::from_be_bytes(word[24..].try_into().unwrap());
    if units >= 1_000_000 {
        bail!("invalid defaultExtraSpreadUnits value");
    }
    Ok(units)
}

#[derive(Clone)]
pub struct RpcClient {
    urls: Vec<String>,
    http: reqwest::Client,
    submit_http: reqwest::Client,
    next_id: Arc<AtomicUsize>,
    read_sem: Option<Arc<Semaphore>>,
    high_gas_sem: Option<Arc<Semaphore>>,
    high_gas_threshold: u64,
    quiet_window: Option<Arc<AtomicBool>>,
    quiet_window_notify: Option<Arc<Notify>>,
    max_quiet_defer: Duration,
    pool_state_decoder: Option<PoolStateDecoder>,
}

impl RpcClient {
    pub fn new(urls: Vec<String>) -> Result<Self> {
        Self::with_config(urls, RpcClientConfig::default())
    }

    pub fn with_config(urls: Vec<String>, cfg: RpcClientConfig) -> Result<Self> {
        if urls.is_empty() {
            bail!("at least one RPC URL is required");
        }
        let http = reqwest::Client::builder()
            .tcp_nodelay(cfg.tcp_nodelay)
            .pool_max_idle_per_host(16)
            .timeout(cfg.timeout)
            .build()?;
        let submit_http = reqwest::Client::builder()
            .tcp_nodelay(cfg.tcp_nodelay)
            .pool_max_idle_per_host(16)
            .timeout(cfg.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self {
            urls,
            http,
            submit_http,
            next_id: Arc::new(AtomicUsize::new(1)),
            read_sem: (cfg.max_concurrent_calls > 0)
                .then(|| Arc::new(Semaphore::new(cfg.max_concurrent_calls))),
            high_gas_sem: (cfg.max_concurrent_high_gas_calls > 0)
                .then(|| Arc::new(Semaphore::new(cfg.max_concurrent_high_gas_calls))),
            high_gas_threshold: cfg.high_gas_threshold,
            quiet_window: cfg.quiet_window,
            quiet_window_notify: None,
            max_quiet_defer: cfg.max_quiet_defer,
            pool_state_decoder: None,
        })
    }

    /// Attaches a custom [`PoolStateDecoder`] overriding the default Wire-v9
    /// [`decode_pool_data_return`] ABI decoder in [`Self::read_prop_amm_state_at`].
    pub fn with_pool_state_decoder(mut self, decoder: PoolStateDecoder) -> Self {
        self.pool_state_decoder = Some(decoder);
        self
    }

    /// Attaches an optional [`tokio::sync::Notify`] woken whenever `quiet_window` transitions
    /// from `true` to `false`, allowing deferred read RPCs to resume immediately without polling.
    pub fn with_quiet_window_notify(mut self, notify: Arc<Notify>) -> Self {
        self.quiet_window_notify = Some(notify);
        self
    }

    /// Returns a clone of this client's configured URL list.
    pub fn urls(&self) -> &[String] {
        &self.urls
    }

    async fn wait_quiet_window_if_needed(&self) {
        let Some(flag) = self.quiet_window.as_ref() else {
            return;
        };
        if !flag.load(Ordering::Acquire) {
            return;
        }
        let deadline = Instant::now() + self.max_quiet_defer;
        if let Some(notify) = self.quiet_window_notify.as_ref() {
            loop {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if !flag.load(Ordering::Acquire) {
                    return;
                }
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    return;
                };
                if rem.is_zero() {
                    return;
                }
                if tokio::time::timeout(rem, notified).await.is_err() {
                    return;
                }
            }
        } else {
            while flag.load(Ordering::Acquire) && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    }
}

/// Extracts an explicit `gas` hint from standard EVM JSON-RPC call objects (`eth_call`,
/// `eth_estimateGas`, `debug_traceCall`) so generic [`RpcClient::call`] and
/// [`RpcClient::call_batch`] requests honor `high_gas_eth_call_threshold` consistently with typed
/// helpers.
fn infer_call_gas_hint(method: &str, params: &Value) -> Option<u64> {
    if !matches!(method, "eth_call" | "eth_estimateGas" | "debug_traceCall") {
        return None;
    }
    let gas_val = params.as_array()?.first()?.get("gas")?;
    if let Some(n) = gas_val.as_u64() {
        return Some(n);
    }
    let s = gas_val.as_str()?.trim();
    if let Some(hex) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u64::from_str_radix(hex, 16).ok()
    } else {
        s.parse::<u64>().ok()
    }
}

impl RpcClient {

    async fn call_inner(&self, method: &str, params: Value, gas_hint: Option<u64>, bypass_gate: bool) -> Result<Value> {
        let effective_gas = gas_hint.or_else(|| infer_call_gas_hint(method, &params));
        // Acquire specialized high-gas capacity BEFORE general read capacity so a waiting
        // high-gas call can NEVER hold a general read permit and starve ordinary RPC reads!
        let _high_gas_permit = if !bypass_gate
            && effective_gas.is_some_and(|g| g > self.high_gas_threshold)
            && let Some(sem) = self.high_gas_sem.as_ref()
        {
            Some(
                sem.acquire()
                    .await
                    .map_err(|_| anyhow!("high-gas rpc semaphore closed"))?,
            )
        } else {
            None
        };
        let _read_permit = if !bypass_gate {
            self.wait_quiet_window_if_needed().await;
            let permit = match self.read_sem.as_ref() {
                Some(sem) => Some(sem.acquire().await.map_err(|_| anyhow!("rpc semaphore closed"))?),
                None => None,
            };
            self.wait_quiet_window_if_needed().await;
            permit
        } else {
            None
        };

        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let mut last_err = None;
        for url in &self.urls {
            let safe_url = redact_rpc_url(url);
            match self.http.post(url).json(&body).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let parsed: Value = match resp.json().await {
                        Ok(v) => v,
                        Err(e) => {
                            last_err = Some(anyhow!("{safe_url} HTTP {status} decode error: {e}"));
                            continue;
                        }
                    };
                    if let Some(err_obj) = parsed.get("error") {
                        let code = err_obj.get("code").and_then(|v| v.as_i64());
                        let msg = err_obj
                            .get("message")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown rpc error");
                        if is_failover_rpc_error(status, code, msg) {
                            last_err = Some(anyhow!(
                                "{safe_url} rpc {method} (HTTP {status}, code={code:?}): {msg}"
                            ));
                            continue;
                        }
                        if matches!(code, Some(-32602..=-32600))
                            || matches!(status.as_u16(), 401 | 403)
                        {
                            bail!("RPC request rejected permanently for {method}: {msg}");
                        }
                        return Err(anyhow!("rpc {method}: {msg}"));
                    }
                    if status.as_u16() == 429 || status.is_server_error() {
                        last_err = Some(anyhow!("{safe_url} HTTP {status} for {method}"));
                        continue;
                    }
                    if let Some(res) = parsed.get("result") {
                        return Ok(res.clone());
                    }
                    last_err = Some(anyhow!("{safe_url}: missing result field"));
                }
                Err(e) => {
                    last_err = Some(anyhow!("{safe_url} transport error: {}", e.without_url()));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("all RPC endpoints failed for {method}")))
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let bypass = method == "eth_sendRawTransaction";
        self.call_inner(method, params, None, bypass).await
    }

    /// Executes a JSON-RPC 2.0 batch in a single HTTP round trip (acquiring a high-gas permit
    /// first if any entry in the batch declares gas above `high_gas_threshold`, then one read
    /// permit), returning per-request results aligned with `requests`.
    pub async fn call_batch(&self, requests: &[RpcBatchRequest]) -> Result<Vec<Result<Value>>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let max_gas_hint = requests
            .iter()
            .filter_map(|r| infer_call_gas_hint(&r.method, &r.params))
            .max();
        let _high_gas_permit = if max_gas_hint.is_some_and(|g| g > self.high_gas_threshold)
            && let Some(sem) = self.high_gas_sem.as_ref()
        {
            Some(
                sem.acquire()
                    .await
                    .map_err(|_| anyhow!("high-gas rpc semaphore closed"))?,
            )
        } else {
            None
        };
        self.wait_quiet_window_if_needed().await;
        let _read_permit = match self.read_sem.as_ref() {
            Some(sem) => Some(sem.acquire().await.map_err(|_| anyhow!("rpc semaphore closed"))?),
            None => None,
        };
        self.wait_quiet_window_if_needed().await;
        let mut ids = Vec::with_capacity(requests.len());
        let mut batch = Vec::with_capacity(requests.len());
        for req in requests {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            ids.push(id);
            batch.push(json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": req.method,
                "params": req.params,
            }));
        }
        let mut last_err = None;
        'peers: for (peer, url) in self.urls.iter().enumerate() {
            let safe_url = redact_rpc_url(url);
            match self.http.post(url).json(&batch).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if !status.is_success() {
                        last_err = Some(anyhow!("{safe_url} HTTP {status} for batch"));
                        continue;
                    }
                    let items: Vec<Value> = match resp.json().await {
                        Ok(v) => v,
                        Err(e) => {
                            last_err = Some(anyhow!("{safe_url} batch decode error: {e}"));
                            continue;
                        }
                    };
                    let mut by_id: std::collections::HashMap<usize, Result<Value>> =
                        std::collections::HashMap::with_capacity(items.len());
                    for item in items {
                        let Some(id) = item.get("id").and_then(|v| v.as_u64()).map(|n| n as usize)
                        else {
                            continue;
                        };
                        let item_res =
                            if let Some(err_obj) = item.get("error").filter(|v| !v.is_null()) {
                                let msg = err_obj
                                    .get("message")
                                    .and_then(|v| v.as_str())
                                    .unwrap_or("unknown rpc error");
                                let code = err_obj.get("code").and_then(Value::as_i64);
                                // Retry only a pinned, read-only storage batch on another peer.
                                if peer + 1 < self.urls.len()
                                    && is_failover_rpc_error(status, code, msg)
                                    && requests.iter().all(|r| {
                                        r.method == "eth_getStorageAt"
                                            && r.params[2]["blockHash"].is_string()
                                    })
                                {
                                    continue 'peers;
                                }
                                Err(anyhow!("rpc batch error: {msg}"))
                            } else if let Some(res) = item.get("result") {
                                Ok(res.clone())
                            } else {
                                Err(anyhow!("missing result in rpc batch item"))
                            };
                        match by_id.entry(id) {
                            std::collections::hash_map::Entry::Occupied(mut occ) => {
                                *occ.get_mut() =
                                    Err(anyhow!("duplicate id {id} in rpc batch response"));
                            }
                            std::collections::hash_map::Entry::Vacant(vac) => {
                                vac.insert(item_res);
                            }
                        }
                    }
                    let out = ids
                        .into_iter()
                        .map(|id| {
                            by_id
                                .remove(&id)
                                .unwrap_or_else(|| Err(anyhow!("missing id {id} in rpc batch response")))
                        })
                        .collect();
                    return Ok(out);
                }
                Err(e) => {
                    last_err = Some(anyhow!(
                        "{safe_url} batch transport error: {}",
                        e.without_url()
                    ));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("all RPC endpoints failed for batch")))
    }

    pub async fn chain_id(&self) -> Result<u64> {
        let res = self.call("eth_chainId", json!([])).await?;
        parse_hex_u64(res.as_str().ok_or_else(|| anyhow!("bad chainId result"))?)
    }

    pub async fn latest_block_head(&self) -> Result<BlockHead> {
        self.block_head_at("latest").await
    }

    /// Reads the block header for an explicit block tag (`"latest"`, `"finalized"`, or `"0x..."`).
    pub async fn block_head_at(&self, tag: &str) -> Result<BlockHead> {
        let blk = self.call("eth_getBlockByNumber", json!([tag, false])).await?;
        if blk.is_null() {
            bail!("RPC returned null block header for tag {tag}");
        }
        let num_hex = blk
            .get("number")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("missing block number for tag {tag}"))?;
        let hash_hex = blk
            .get("hash")
            .and_then(Value::as_str)
            .context("missing block hash")?;
        let base_hex = blk
            .get("baseFeePerGas")
            .and_then(|v| v.as_str())
            .context("missing base fee")?;
        let timestamp = blk
            .get("timestamp")
            .and_then(|v| v.as_str())
            .map(parse_hex_u64)
            .transpose()?;
        let block_hash: [u8; 32] = parse_hex_data_bytes(hash_hex)?
            .try_into()
            .map_err(|_| anyhow!("invalid block hash length"))?;
        Ok(BlockHead {
            block_number: parse_hex_u64(num_hex)?,
            block_hash,
            base_fee_wei: parse_hex_u128(base_hex)?,
            timestamp,
        })
    }

    pub async fn get_balance(&self, address: [u8; 20]) -> Result<u128> {
        self.get_balance_at(address, "latest").await
    }

    pub async fn get_balance_at(&self, address: [u8; 20], block_tag: &str) -> Result<u128> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getBalance", json!([hex_addr, block_tag])).await?;
        parse_hex_u128(res.as_str().ok_or_else(|| anyhow!("bad balance result"))?)
    }

    /// Reads deployed runtime bytecode at `address` pinned to `block_tag` via `eth_getCode`.
    pub async fn get_code_at(&self, address: [u8; 20], block_tag: &str) -> Result<Vec<u8>> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getCode", json!([hex_addr, block_tag])).await?;
        parse_hex_data_bytes(res.as_str().ok_or_else(|| anyhow!("bad eth_getCode result"))?)
    }

    pub async fn get_nonce(&self, address: [u8; 20], tag: &str) -> Result<u64> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getTransactionCount", json!([hex_addr, tag])).await?;
        parse_hex_u64(res.as_str().ok_or_else(|| anyhow!("bad nonce result"))?)
    }

    /// Resolve confirmed nonce and balance at the requested height, plus the pending nonce.
    pub async fn get_account_snapshot(
        &self,
        address: [u8; 20],
        head_block: u64,
    ) -> Result<SenderAccountSnapshot> {
        let block_tag = format!("0x{head_block:x}");
        let (latest_res, pending_res, bal_res) = tokio::join!(
            self.get_nonce(address, &block_tag),
            self.get_nonce(address, "pending"),
            self.get_balance_at(address, &block_tag),
        );
        let latest_nonce = latest_res?;
        let pending_nonce = pending_res?;
        let balance_wei = bal_res?;
        Ok(SenderAccountSnapshot {
            address,
            latest_nonce,
            pending_nonce,
            balance_wei,
            block_number: head_block,
        })
    }

    pub async fn get_storage_word_at(&self, contract: [u8; 20], slot: u16, block_tag: &str) -> Result<Word> {
        let hex_addr = format_address(&contract);
        let slot_hex = format!("0x{slot:x}");
        let res = self
            .call("eth_getStorageAt", json!([hex_addr, slot_hex, block_tag]))
            .await?;
        let raw = parse_hex_word(res.as_str().ok_or_else(|| anyhow!("bad storage result"))?)?;
        Ok(decode_logical_word(raw))
    }

    /// Reads one MIP-8 Page 0 logical storage word pinned strictly to an EIP-1898 `blockHash`.
    pub async fn get_storage_word_at_block_hash(
        &self,
        contract: [u8; 20],
        slot: u16,
        block_hash: [u8; 32],
    ) -> Result<Word> {
        if block_hash == [0u8; 32] {
            bail!("non-zero block_hash required for pinned storage read");
        }
        let hex_addr = format_address(&contract);
        let slot_hex = format!("0x{slot:x}");
        let block_param = json!({ "blockHash": format!("0x{}", hex::encode(block_hash)) });
        let res = self
            .call("eth_getStorageAt", json!([hex_addr, slot_hex, block_param]))
            .await?;
        let raw = parse_hex_word(res.as_str().ok_or_else(|| anyhow!("bad storage result"))?)?;
        Ok(decode_logical_word(raw))
    }

    /// Reads multiple MIP-8 Page 0 logical storage words in one JSON-RPC batch pinned strictly to
    /// an EIP-1898 `blockHash`.
    pub async fn get_storage_words_at_block_hash(
        &self,
        contract: [u8; 20],
        slots: &[u16],
        block_hash: [u8; 32],
    ) -> Result<Vec<Word>> {
        if slots.is_empty() {
            return Ok(Vec::new());
        }
        if block_hash == [0u8; 32] {
            bail!("non-zero block_hash required for pinned storage batch read");
        }
        let hex_addr = format_address(&contract);
        let block_param = json!({ "blockHash": format!("0x{}", hex::encode(block_hash)) });
        let reqs: Vec<RpcBatchRequest> = slots
            .iter()
            .map(|&slot| {
                RpcBatchRequest::new(
                    "eth_getStorageAt",
                    json!([hex_addr, format!("0x{slot:x}"), block_param]),
                )
            })
            .collect();
        let results = self.call_batch(&reqs).await?;
        let mut out = Vec::with_capacity(results.len());
        for res in results {
            let val = res?;
            let raw = parse_hex_word(val.as_str().ok_or_else(|| anyhow!("bad storage result"))?)?;
            out.push(decode_logical_word(raw));
        }
        Ok(out)
    }

    /// Reads `PropAMM` Page 0 `SLOT_CONTROL` (slot 2) at `tag` (`"latest"`, `"finalized"`, or
    /// `"0x..."`), pinned by block hash and re-verified against the canonical header at that height
    /// so moving tags and mid-read reorgs cannot produce a torn or orphaned reading.
    pub async fn read_verified_maker_control_at(
        &self,
        prop_amm: [u8; 20],
        tag: &str,
    ) -> Result<(BlockHead, carlo_core::wire::MakerControlState)> {
        let head = self.block_head_at(tag).await?;
        if head.block_number == 0 || head.block_hash == [0u8; 32] {
            bail!(
                "PropAMM control block {tag} returned invalid height={} or zero hash",
                head.block_number
            );
        }
        let control_word = self
            .get_storage_word_at_block_hash(prop_amm, carlo_core::wire::SLOT_CONTROL, head.block_hash)
            .await?;
        let control = carlo_core::wire::decode_control_word(control_word)?;
        let canonical = self
            .block_head_at(&format!("0x{:x}", head.block_number))
            .await?;
        if canonical.block_number != head.block_number || canonical.block_hash != head.block_hash {
            bail!(
                "PropAMM control block {} changed during verified read",
                head.block_number
            );
        }
        Ok((head, control))
    }

    /// Reads the inherited taker spread for `taker_contract` at `tag` without mutating a snapshot.
    pub(crate) async fn read_taker_spread_at(
        &self,
        taker_contract: [u8; 20],
        tag: &str,
    ) -> Option<u64> {
        if taker_contract == [0; 20] {
            return None;
        }
        match self
            .eth_call_at(
                taker_contract,
                &function_selector("defaultExtraSpreadUnits()"),
                tag,
            )
            .await
            .and_then(|word| decode_taker_spread(&word))
        {
            Ok(units) => Some(units),
            Err(err) => {
                tracing::warn!(error=%err, "inherited taker spread unavailable at snapshot");
                None
            }
        }
    }

    pub async fn read_moose_taker_risk_policy_at(
        &self,
        taker_contract: [u8; 20],
        block_tag: &str,
    ) -> Result<(bool, u16, u64)> {
        let allow_sel = function_selector("allowRiskCredit()");
        let cap_sel = function_selector("maxRiskCreditBps()");
        let spread_sel = function_selector("defaultExtraSpreadUnits()");
        let (allow_ret, cap_ret, spread_ret) = tokio::try_join!(
            self.eth_call_at(taker_contract, &allow_sel, block_tag),
            self.eth_call_at(taker_contract, &cap_sel, block_tag),
            self.eth_call_at(taker_contract, &spread_sel, block_tag),
        )?;
        if allow_ret.len() < 32 || cap_ret.len() < 32 || spread_ret.len() < 32 {
            bail!("short PropAMMMooseTaker risk policy response");
        }
        let allow = allow_ret[31] != 0;
        let max_cap = u16::from_be_bytes([cap_ret[30], cap_ret[31]]);
        let default_spread = decode_taker_spread(&spread_ret)?;
        Ok((allow, max_cap, default_spread))
    }

    pub async fn eth_call_at(&self, to: [u8; 20], data: &[u8], block_tag: &str) -> Result<Vec<u8>> {
        let res = self
            .call(
                "eth_call",
                json!([{
                    "to": format_address(&to),
                    "data": format!("0x{}", hex::encode(data)),
                    "gasPrice": "0x1",
                }, block_tag]),
            )
            .await?;
        parse_hex_bytes(res.as_str().ok_or_else(|| anyhow!("bad eth_call result"))?)
    }

    /// Constructs `eth_call` JSON-RPC parameters pinned strictly to an EIP-1898 `blockHash` object
    /// when `block_hash` is non-zero, falling back to `fallback_block_tag` only for a zero hash.
    pub(crate) fn eth_call_params_at_block_hash(
        to: [u8; 20],
        data: &[u8],
        block_hash: [u8; 32],
        fallback_block_tag: &str,
    ) -> Value {
        let call_obj = json!({
            "to": format_address(&to),
            "data": format!("0x{}", hex::encode(data)),
            "gasPrice": "0x1",
        });
        let block_param = if block_hash == [0u8; 32] {
            json!(fallback_block_tag)
        } else {
            json!({
                "blockHash": format!("0x{}", hex::encode(block_hash)),
            })
        };
        json!([call_obj, block_param])
    }

    /// Executes `eth_call` pinned strictly to an EIP-1898 `blockHash` object (`{"blockHash": "0x..."}`)
    /// when `block_hash` is non-zero. Never silently falls back to an unverified numeric height tag
    /// when a hash was requested, preventing data from a competing block at the same height from
    /// being attributed to the pinned proposal.
    pub async fn eth_call_at_block_hash(
        &self,
        to: [u8; 20],
        data: &[u8],
        block_hash: [u8; 32],
        fallback_block_tag: &str,
    ) -> Result<Vec<u8>> {
        let params = Self::eth_call_params_at_block_hash(to, data, block_hash, fallback_block_tag);
        let res = self.call("eth_call", params).await?;
        parse_hex_data_bytes(res.as_str().ok_or_else(|| anyhow!("bad eth_call result"))?)
    }

    /// Executes a batch of `eth_call`s in one JSON-RPC 2.0 HTTP request using the exact same
    /// EIP-1898 `blockHash` / fallback-tag parameter construction as [`Self::eth_call_at_block_hash`].
    ///
    /// Preserves quiet-window and read concurrency gates, reassembles out-of-order batch replies
    /// by JSON-RPC request ID, and never retries an unavailable block hash at a different height
    /// or `"latest"`.
    pub async fn eth_call_batch_at_block_hash(
        &self,
        calls: &[([u8; 20], &[u8])],
        block_hash: [u8; 32],
        fallback_block_tag: &str,
    ) -> Result<Vec<Result<Vec<u8>>>> {
        if calls.is_empty() {
            return Ok(Vec::new());
        }
        let reqs: Vec<RpcBatchRequest> = calls
            .iter()
            .map(|&(to, data)| {
                RpcBatchRequest::new(
                    "eth_call",
                    Self::eth_call_params_at_block_hash(to, data, block_hash, fallback_block_tag),
                )
            })
            .collect();
        let raw_results = self.call_batch(&reqs).await?;
        Ok(raw_results
            .into_iter()
            .map(|res| {
                let val = res?;
                parse_hex_data_bytes(
                    val.as_str()
                        .ok_or_else(|| anyhow!("bad eth_call batch result"))?,
                )
            })
            .collect())
    }

    /// Runs `eth_call` with explicit `from`, `value`, and optional `gas` for transaction preflight
    /// simulation before signing and broadcasting.
    pub async fn eth_call_from_at(
        &self,
        from: [u8; 20],
        to: [u8; 20],
        data: &[u8],
        value_wei: u128,
        gas_limit: Option<u64>,
        block_tag: &str,
    ) -> Result<Vec<u8>> {
        let mut obj = json!({
            "from": format_address(&from),
            "to": format_address(&to),
            "data": format!("0x{}", hex::encode(data)),
            "value": format!("0x{value_wei:x}"),
        });
        if let Some(gas) = gas_limit {
            obj["gas"] = json!(format!("0x{gas:x}"));
        }
        let res = self
            .call_inner("eth_call", json!([obj, block_tag]), gas_limit, false)
            .await?;
        parse_hex_bytes(res.as_str().ok_or_else(|| anyhow!("bad eth_call result"))?)
    }

    pub async fn estimate_gas(
        &self,
        from: [u8; 20],
        to: [u8; 20],
        data: &[u8],
        value_wei: u128,
        access_list: &[AccessListEntry],
    ) -> Result<u64> {
        let mut tx_obj = json!({
            "from": format_address(&from),
            "to": format_address(&to),
            "data": format!("0x{}", hex::encode(data)),
            "value": format!("0x{value_wei:x}"),
        });
        if !access_list.is_empty() {
            let al_json: Vec<Value> = access_list
                .iter()
                .map(|e| {
                    let keys: Vec<String> = e
                        .storage_keys
                        .iter()
                        .map(|k| format!("0x{}", hex::encode(k)))
                        .collect();
                    json!({
                        "address": format_address(&e.address),
                        "storageKeys": keys,
                    })
                })
                .collect();
            tx_obj["accessList"] = Value::Array(al_json);
        }
        let res = self.call("eth_estimateGas", json!([tx_obj])).await?;
        parse_hex_u64(res.as_str().ok_or_else(|| anyhow!("bad estimateGas result"))?)
    }

    /// Submits a signed raw transaction via `eth_sendRawTransaction` with strict acknowledgment
    /// validation against `expected_tx_hash` and typed delivery classification across endpoint
    /// failover.
    ///
    /// Always bypasses quiet-window and read concurrency gates. Validates:
    /// - HTTP 2xx success status for positive acknowledgments;
    /// - bounded response body size ([`MAX_TX_SUBMIT_RESPONSE_BYTES`], enforced while reading);
    /// - JSON-RPC `"2.0"` structure and exact request `id` correlation;
    /// - mutually exclusive `result` vs `error` fields;
    /// - strict 32-byte `0x`-prefixed hex hash equal to `expected_tx_hash`.
    ///
    /// Any transport failure after request write, timeout, truncated/oversized body, or
    /// malformed/mismatched acknowledgment yields [`TxSubmitOutcome::DeliveryUnknown`]. Once any
    /// earlier endpoint enters `DeliveryUnknown`, later endpoint rejections never downgrade that
    /// uncertainty; only a validated matching [`TxSubmitOutcome::Accepted`] or correlated
    /// [`TxSubmitOutcome::AlreadyKnown`] reply resolves it.
    pub async fn send_raw_transaction_checked(
        &self,
        raw_tx: &[u8],
        expected_tx_hash: [u8; 32],
    ) -> TxSubmitOutcome {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) as u64;
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "eth_sendRawTransaction",
            "params": [format!("0x{}", hex::encode(raw_tx))],
        });

        let mut prior_delivery_unknown: Option<String> = None;
        let mut last_rate_limited: Option<String> = None;
        let mut last_not_sent: Option<String> = None;

        for url in &self.urls {
            let safe_url = redact_rpc_url(url);
            let mut resp = match self.submit_http.post(url).json(&body).send().await {
                Ok(r) => r,
                Err(e) => {
                    let pre_send = is_pre_send_reqwest_error(&e);
                    let msg = format!("{safe_url} transport error: {}", e.without_url());
                    if pre_send {
                        last_not_sent = Some(msg);
                    } else {
                        prior_delivery_unknown.get_or_insert(msg);
                    }
                    continue;
                }
            };

            let status = resp.status();
            if status.is_redirection() {
                prior_delivery_unknown.get_or_insert_with(|| {
                    format!(
                        "{safe_url} HTTP {status}: unexpected redirect after eth_sendRawTransaction"
                    )
                });
                continue;
            }
            if let Some(cl) = resp.content_length()
                && cl > MAX_TX_SUBMIT_RESPONSE_BYTES as u64
            {
                prior_delivery_unknown.get_or_insert_with(|| {
                    format!(
                        "{safe_url} HTTP {status}: tx submit response Content-Length {cl} exceeds limit {MAX_TX_SUBMIT_RESPONSE_BYTES}"
                    )
                });
                continue;
            }

            let mut buf = Vec::with_capacity(
                resp.content_length()
                    .map(|cl| (cl as usize).min(4096))
                    .unwrap_or(256),
            );
            let mut body_err: Option<String> = None;
            loop {
                match resp.chunk().await {
                    Ok(Some(chunk)) => {
                        if buf.len().saturating_add(chunk.len()) > MAX_TX_SUBMIT_RESPONSE_BYTES {
                            body_err = Some(format!(
                                "{safe_url} HTTP {status}: tx submit response body exceeded limit {MAX_TX_SUBMIT_RESPONSE_BYTES}"
                            ));
                            break;
                        }
                        buf.extend_from_slice(&chunk);
                    }
                    Ok(None) => break,
                    Err(e) => {
                        body_err = Some(format!(
                            "{safe_url} HTTP {status} body read error: {}",
                            e.without_url()
                        ));
                        break;
                    }
                }
            }
            if let Some(reason) = body_err {
                prior_delivery_unknown.get_or_insert(reason);
                continue;
            }

            match validate_tx_submit_response(status, &buf, id, expected_tx_hash, &safe_url) {
                EndpointSubmitOutcome::Accepted => return TxSubmitOutcome::Accepted,
                EndpointSubmitOutcome::AlreadyKnown(reason) => {
                    return TxSubmitOutcome::AlreadyKnown { reason };
                }
                EndpointSubmitOutcome::DefinitiveRejected(reason) => {
                    if prior_delivery_unknown.is_some() {
                        // Preserve uncertainty from an earlier endpoint that may have accepted
                        // the tx; continue checking any remaining endpoints for AlreadyKnown.
                        continue;
                    }
                    return TxSubmitOutcome::Rejected { reason };
                }
                EndpointSubmitOutcome::RateLimited(reason) => {
                    last_rate_limited = Some(reason);
                    continue;
                }
                EndpointSubmitOutcome::DeliveryUnknown(reason) => {
                    prior_delivery_unknown.get_or_insert(reason);
                    continue;
                }
            }
        }

        if let Some(reason) = prior_delivery_unknown {
            TxSubmitOutcome::DeliveryUnknown { reason }
        } else if let Some(reason) = last_rate_limited {
            TxSubmitOutcome::Rejected { reason }
        } else {
            TxSubmitOutcome::NotSent {
                reason: last_not_sent.unwrap_or_else(|| {
                    "all RPC endpoints failed before sending eth_sendRawTransaction".to_owned()
                }),
            }
        }
    }

    pub async fn send_raw_transaction(&self, raw_tx: &[u8]) -> Result<[u8; 32]> {
        let expected_tx_hash = carlo_core::wire::keccak256(raw_tx);
        match self
            .send_raw_transaction_checked(raw_tx, expected_tx_hash)
            .await
        {
            TxSubmitOutcome::Accepted => Ok(expected_tx_hash),
            TxSubmitOutcome::NotSent { reason }
            | TxSubmitOutcome::Rejected { reason }
            | TxSubmitOutcome::AlreadyKnown { reason }
            | TxSubmitOutcome::DeliveryUnknown { reason } => {
                Err(anyhow!("rpc eth_sendRawTransaction: {reason}"))
            }
        }
    }

    pub async fn get_receipt(&self, tx_hash: [u8; 32]) -> Result<Option<TxReceipt>> {
        let res = self
            .call(
                "eth_getTransactionReceipt",
                json!([format!("0x{}", hex::encode(tx_hash))]),
            )
            .await?;
        if res.is_null() {
            return Ok(None);
        }
        let field = |name: &str| {
            res.get(name)
                .and_then(Value::as_str)
                .with_context(|| format!("missing receipt {name}"))
        };
        let status = match parse_hex_u64(field("status")?)? {
            0 => false,
            1 => true,
            _ => bail!("invalid receipt status"),
        };
        let block_number = parse_hex_u64(field("blockNumber")?)?;
        let tx_index = res
            .get("transactionIndex")
            .and_then(Value::as_str)
            .map(parse_hex_u64)
            .transpose()?
            .map(u32::try_from)
            .transpose()?;
        // Used for sender balance reconciliation, so a missing cost is not a zero-cost inclusion.
        let gas_used = parse_hex_u64(field("gasUsed")?)?;
        let effective_gas_price = parse_hex_u128(field("effectiveGasPrice")?)?;
        let logs = parse_rpc_chain_logs(res.get("logs").context("receipt missing logs")?)?
            .into_iter()
            .map(|l| ReceiptLog {
                address: l.address,
                topics: l.topics,
                data: l.data,
            })
            .collect();
        Ok(Some(TxReceipt {
            status,
            block_number,
            tx_index,
            gas_used,
            effective_gas_price,
            logs,
        }))
    }

    pub async fn read_erc20_balance_at(
        &self,
        token: [u8; 20],
        holder: [u8; 20],
        block_tag: &str,
    ) -> Result<u128> {
        let data = encode_sel_addr(*SEL_BALANCE_OF, holder);
        let ret = self.eth_call_at(token, &data, block_tag).await?;
        if ret.len() < 32 {
            bail!("short balanceOf response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    pub async fn read_erc20_total_supply_at(&self, token: [u8; 20], block_tag: &str) -> Result<u128> {
        let sel = *SEL_TOTAL_SUPPLY;
        let ret = self.eth_call_at(token, &sel, block_tag).await?;
        if ret.len() < 32 {
            bail!("short totalSupply response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads an xStock issuer's `getCurrentMultiplier()` (first return word) at `block_tag`.
    pub async fn read_xstock_issuer_multiplier_at(&self, token: [u8; 20], block_tag: &str) -> Result<u128> {
        let sel = *SEL_GET_CURRENT_MULTIPLIER;
        let ret = self.eth_call_at(token, &sel, block_tag).await?;
        decode_multiplier(&ret).context("invalid getCurrentMultiplier tuple")
    }

    /// Reads initial Backed xStock multiplier schedules (`getCurrentMultiplier()` + raw slots
    /// `0x106`, `0x10b`, `0x10c`) for `tokens` in ONE batched JSON-RPC round-trip. Used strictly
    /// at cold start and explicit recovery resnapshot (zero periodic polling).
    pub async fn read_xstock_schedules_at(
        &self,
        tokens: &[[u8; 20]],
        block_tag: &str,
        block_timestamp: Option<u64>,
    ) -> Result<XStockScheduleReads> {
        if tokens.is_empty() {
            return Ok(XStockScheduleReads::default());
        }
        let call_data = format!("0x{}", hex::encode(*SEL_GET_CURRENT_MULTIPLIER));
        let mut reqs = Vec::with_capacity(tokens.len() * 4);
        for tok in tokens {
            let addr_hex = format_address(tok);
            reqs.push(RpcBatchRequest::new(
                "eth_call",
                json!([{ "to": addr_hex, "data": call_data, "gasPrice": "0x1" }, block_tag]),
            ));
            reqs.push(RpcBatchRequest::new(
                "eth_getStorageAt",
                json!([addr_hex, "0x106", block_tag]),
            ));
            reqs.push(RpcBatchRequest::new(
                "eth_getStorageAt",
                json!([addr_hex, "0x10b", block_tag]),
            ));
            reqs.push(RpcBatchRequest::new(
                "eth_getStorageAt",
                json!([addr_hex, "0x10c", block_tag]),
            ));
        }
        let results = self.call_batch(&reqs).await?;
        let mut out = XStockScheduleReads::default();
        for (i, &tok) in tokens.iter().enumerate() {
            let base = i * 4;
            let word = |idx: usize| {
                results
                    .get(base + idx)?
                    .as_ref()
                    .ok()?
                    .as_str()
                    .and_then(|s| parse_hex_word(s).ok())
                    .map(|w| w.0)
            };
            let live = results
                .get(base)
                .and_then(|r| r.as_ref().ok())
                .and_then(Value::as_str)
                .and_then(|s| parse_hex_bytes(s).ok())
                .and_then(|data| decode_multiplier(&data));
            let (Some(live_mult), Some(last), Some(new), Some(activation)) =
                (live, word(1), word(2), word(3))
            else {
                out.unavailable.push(tok);
                continue;
            };
            let last_mult = u128_from_word(&last);
            let new_mult = u128_from_word(&new);
            let act_time = u64::from_be_bytes(activation[24..].try_into().unwrap());

            let sched = if new_mult != 0 && last_mult != 0 {
                let consistent = if live_mult == 0 {
                    true
                } else if let Some(ts) = block_timestamp {
                    let eff = if ts >= act_time { new_mult } else { last_mult };
                    eff == live_mult
                } else {
                    live_mult == new_mult || live_mult == last_mult
                };
                if consistent {
                    Some(XStockTokenSchedule {
                        last_multiplier: last_mult,
                        scheduled_multiplier: new_mult,
                        activation_time: act_time,
                        observed_event: true,
                        pending_block_commit: false,
                    })
                } else if live_mult != 0 {
                    Some(XStockTokenSchedule {
                        last_multiplier: live_mult,
                        scheduled_multiplier: live_mult,
                        activation_time: 0,
                        observed_event: true,
                        pending_block_commit: false,
                    })
                } else {
                    None
                }
            } else if live_mult != 0 {
                Some(XStockTokenSchedule {
                    last_multiplier: live_mult,
                    scheduled_multiplier: live_mult,
                    activation_time: 0,
                    observed_event: true,
                    pending_block_commit: false,
                })
            } else {
                None
            };
            if let Some(s) = sched {
                out.observed.push((tok, s));
            } else {
                out.unavailable.push(tok);
            }
        }
        Ok(out)
    }

    /// Installs a stateful EVM log filter (`eth_newFilter`) matching `addresses` and any topic0 in `topics0`.
    pub async fn new_log_filter(
        &self,
        addresses: &[[u8; 20]],
        topics0: &[[u8; 32]],
        from_block: u64,
    ) -> Result<String> {
        let addr_list: Vec<String> = addresses.iter().map(format_address).collect();
        let topic0_list: Vec<String> = topics0
            .iter()
            .map(|t| format!("0x{}", hex::encode(t)))
            .collect();
        let res = self
            .call(
                "eth_newFilter",
                json!([{
                    "fromBlock": format!("0x{from_block:x}"),
                    "address": addr_list,
                    "topics": [topic0_list],
                }]),
            )
            .await?;
        res.as_str()
            .map(ToOwned::to_owned)
            .ok_or_else(|| anyhow!("bad eth_newFilter result"))
    }

    /// Polls new logs from a previously installed `eth_newFilter` (`eth_getFilterChanges`).
    pub async fn get_filter_changes(&self, filter_id: &str) -> Result<Vec<ChainLog>> {
        let res = self.call("eth_getFilterChanges", json!([filter_id])).await?;
        parse_rpc_chain_logs(&res)
    }

    /// Queries EVM logs over an inclusive `[from_block, to_block]` range (`eth_getLogs`).
    pub async fn get_logs_range(
        &self,
        addresses: &[[u8; 20]],
        topics0: &[[u8; 32]],
        from_block: u64,
        to_block: u64,
    ) -> Result<Vec<ChainLog>> {
        let addr_list: Vec<String> = addresses.iter().map(format_address).collect();
        let topic0_list: Vec<String> = topics0
            .iter()
            .map(|t| format!("0x{}", hex::encode(t)))
            .collect();
        let res = self
            .call(
                "eth_getLogs",
                json!([{
                    "fromBlock": format!("0x{from_block:x}"),
                    "toBlock": format!("0x{to_block:x}"),
                    "address": addr_list,
                    "topics": [topic0_list],
                }]),
            )
            .await?;
        parse_rpc_chain_logs(&res)
    }

    /// Reads Neverland reserve token addresses `(aToken, stableDebtToken, variableDebtToken)` at `block_tag`.
    /// Unlisted assets (e.g. xStocks like SPYx) return `(0, 0, 0)` on Neverland's PoolDataProvider.
    pub async fn read_neverland_reserve_tokens_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<([u8; 20], [u8; 20], [u8; 20])> {
        let data = encode_sel_addr(*SEL_GET_RESERVE_TOKENS, asset);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 96 {
            bail!("short Neverland getReserveTokensAddresses response ({} bytes)", ret.len());
        }
        let mut a_tok = [0u8; 20];
        let mut s_debt = [0u8; 20];
        let mut v_debt = [0u8; 20];
        a_tok.copy_from_slice(&ret[12..32]);
        s_debt.copy_from_slice(&ret[44..64]);
        v_debt.copy_from_slice(&ret[76..96]);
        Ok((a_tok, s_debt, v_debt))
    }

    /// Reads Neverland variable debt for `(asset, prop_amm)` at `block_tag`, skipping assets that are
    /// not listed on Neverland (`getReserveTokensAddresses(asset) == (0, 0, 0)`) so unlisted tokens
    /// (such as xStocks) never revert `getUserReserveData` and halt risk publication.
    /// Actual RPC/transport errors still fail closed.
    pub async fn read_neverland_variable_debt_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        user: [u8; 20],
        block_tag: &str,
    ) -> Result<u128> {
        let (a_tok, s_debt, v_debt) = self
            .read_neverland_reserve_tokens_at(data_provider, asset, block_tag)
            .await?;
        if a_tok == [0u8; 20] && s_debt == [0u8; 20] && v_debt == [0u8; 20] {
            return Ok(0);
        }
        let data = encode_sel_addr2(*SEL_GET_USER_RESERVE_DATA, asset, user);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 96 {
            bail!("short Neverland getUserReserveData response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[64..96]))
    }

    /// Reads active Euler liability vaults registered on `PropAMM.getEulerVaults()` at `block_tag`.
    /// Rejects truncated/malformed ABI payloads so unavailable debt is never mistaken for zero.
    pub async fn read_euler_vaults_at(&self, prop_amm: [u8; 20], block_tag: &str) -> Result<Vec<[u8; 20]>> {
        let sel = *SEL_GET_EULER_VAULTS;
        let ret = self.eth_call_at(prop_amm, &sel, block_tag).await?;
        if ret.len() < 64 {
            bail!("truncated getEulerVaults() response ({} bytes)", ret.len());
        }
        let offset = u128_from_word(&ret[0..32]) as usize;
        if offset + 32 > ret.len() {
            bail!("invalid getEulerVaults() ABI offset {offset}");
        }
        let len = u128_from_word(&ret[offset..offset + 32]) as usize;
        let needed = offset
            .checked_add(32)
            .and_then(|v| v.checked_add(len.saturating_mul(32)))
            .ok_or_else(|| anyhow!("getEulerVaults() length overflow"))?;
        if needed > ret.len() {
            bail!(
                "truncated getEulerVaults() array: declared {len} entries needing {needed} bytes, got {}",
                ret.len()
            );
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let start = offset + 32 + i * 32;
            let mut addr = [0u8; 20];
            addr.copy_from_slice(&ret[start + 12..start + 32]);
            out.push(addr);
        }
        Ok(out)
    }

    /// Reads Euler liability vault `(asset, debtOf(prop_amm))` at `block_tag`.
    pub async fn read_euler_vault_debt_at(
        &self,
        vault: [u8; 20],
        account: [u8; 20],
        block_tag: &str,
    ) -> Result<([u8; 20], u128)> {
        let debt_call = encode_sel_addr(*SEL_DEBT_OF, account);
        let asset_sel = *SEL_ASSET;
        let (asset_ret, debt_ret) = tokio::try_join!(
            self.eth_call_at(vault, &asset_sel, block_tag),
            self.eth_call_at(vault, &debt_call, block_tag),
        )?;
        if asset_ret.len() < 32 {
            bail!("short Euler vault asset() response");
        }
        if debt_ret.len() < 32 {
            bail!("short Euler vault debtOf() response");
        }
        let mut asset = [0u8; 20];
        asset.copy_from_slice(&asset_ret[12..32]);
        Ok((asset, u128_from_word(&debt_ret[0..32])))
    }

    /// Atomically reads the complete PropAMM MIP-8 Page 0 state at `block_tag` via a SINGLE
    /// `getPoolData(0, 20)` `eth_call` (1 RPC call per block on the hot loop!), decoding with the
    /// configured [`PoolStateDecoder`] or the default Wire-v9 [`decode_pool_data_return`].
    pub async fn read_prop_amm_state_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<DecodedPoolSnapshot> {
        let call_data = encode_get_pool_data_call(0, MAX_TOKENS as u8);
        let pool_ret = self.eth_call_at(prop_amm, &call_data, block_tag).await?;
        match &self.pool_state_decoder {
            Some(dec) => dec(&pool_ret),
            None => decode_pool_data_return(&pool_ret),
        }
    }

    /// Reads `(nativeBidReserveFloor, nativeBidReserveTarget)` from `SLOT_NATIVE` at `block_tag`.
    /// Called only on the slow refill timer and in `inspect` (never on the 300ms hot loop).
    pub async fn read_native_reserve_config_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<(u128, u128)> {
        let native_word = self.get_storage_word_at(prop_amm, SLOT_NATIVE, block_tag).await?;
        Ok((native_word.get_u128(8, 120), native_word.get_u128(128, 120)))
    }

    /// Reads `PropAMM.getNeverlandAccountData()` at `block_tag`.
    pub async fn read_neverland_account_data_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<NeverlandAccountData> {
        let sel = *SEL_GET_NEVERLAND_ACCT;
        let ret = self.eth_call_at(prop_amm, &sel, block_tag).await?;
        if ret.len() < 6 * 32 {
            bail!("short getNeverlandAccountData response ({} bytes)", ret.len());
        }
        // Saturate 256-bit health factor (type(uint256).max when debt == 0) to u128::MAX.
        let hf = if ret[5 * 32..5 * 32 + 16].iter().any(|&b| b != 0) {
            u128::MAX
        } else {
            u128_from_word(&ret[5 * 32..6 * 32])
        };
        Ok(NeverlandAccountData {
            total_collateral_base: u128_from_word(&ret[0..32]),
            total_debt_base: u128_from_word(&ret[32..64]),
            available_borrows_base: u128_from_word(&ret[64..96]),
            current_liquidation_threshold_bps: u128_from_word(&ret[96..128]) as u64,
            ltv_bps: u128_from_word(&ret[128..160]) as u64,
            health_factor_wad: hf,
        })
    }

    /// Reads `PropAMM.getNeverlandReservePositionV2(asset)` at `block_tag`.
    pub async fn read_neverland_reserve_position_at(
        &self,
        prop_amm: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<NeverlandReservePosition> {
        let data = encode_sel_addr(*SEL_GET_NEVERLAND_RESERVE_POS, asset);
        let ret = self.eth_call_at(prop_amm, &data, block_tag).await?;
        if ret.len() < 5 * 32 {
            bail!("short getNeverlandReservePositionV2 response ({} bytes)", ret.len());
        }
        Ok(NeverlandReservePosition {
            current_a_token_balance: u128_from_word(&ret[0..32]),
            current_variable_debt: u128_from_word(&ret[32..64]),
            scaled_a_token_balance: u128_from_word(&ret[64..96]),
            scaled_variable_debt: u128_from_word(&ret[96..128]),
            usage_as_collateral_enabled: u128_from_word(&ret[128..160]) != 0,
        })
    }

    /// Reads `PropAMM.getNeverlandAssetPrice(asset)` (8-decimal base currency) at `block_tag`.
    pub async fn read_neverland_asset_price_at(
        &self,
        prop_amm: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<u128> {
        let data = encode_sel_addr(*SEL_GET_NEVERLAND_PRICE, asset);
        let ret = self.eth_call_at(prop_amm, &data, block_tag).await?;
        if ret.len() < 32 {
            bail!("short getNeverlandAssetPrice response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads Neverland `PoolDataProvider.getReserveConfigurationData(asset)` at `block_tag`.
    pub async fn read_neverland_reserve_config_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<NeverlandReserveConfig> {
        let data = encode_sel_addr(*SEL_GET_RESERVE_CONFIG, asset);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 10 * 32 {
            bail!("short getReserveConfigurationData response ({} bytes)", ret.len());
        }
        Ok(NeverlandReserveConfig {
            decimals: u128_from_word(&ret[0..32]) as u8,
            ltv_bps: u128_from_word(&ret[32..64]) as u64,
            liquidation_threshold_bps: u128_from_word(&ret[64..96]) as u64,
            usage_as_collateral_enabled: u128_from_word(&ret[5 * 32..6 * 32]) != 0,
            borrowing_enabled: u128_from_word(&ret[6 * 32..7 * 32]) != 0,
            is_active: u128_from_word(&ret[8 * 32..9 * 32]) != 0,
            is_frozen: u128_from_word(&ret[9 * 32..10 * 32]) != 0,
        })
    }

    /// Reads Neverland `PoolDataProvider.getReserveCaps(asset)` at `block_tag`.
    pub async fn read_neverland_reserve_caps_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<NeverlandReserveCaps> {
        let data = encode_sel_addr(*SEL_GET_RESERVE_CAPS, asset);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 64 {
            bail!("short getReserveCaps response ({} bytes)", ret.len());
        }
        Ok(NeverlandReserveCaps {
            borrow_cap_whole: u128_from_word(&ret[0..32]),
            supply_cap_whole: u128_from_word(&ret[32..64]),
        })
    }

    /// Reads lightweight `PropAMM.getEulerVaultBalances(liabilityVault)` at `block_tag` without
    /// invoking `accountLiquidity` or Euler oracles (safe for `publish_risk` even on un-enabled
    /// controllers or multi-vault setups).
    pub async fn read_euler_vault_balances_at(
        &self,
        prop_amm: [u8; 20],
        liability_vault: [u8; 20],
        block_tag: &str,
    ) -> Result<EulerVaultBalances> {
        let data = encode_sel_addr(*SEL_GET_EULER_VAULT_BALANCES, liability_vault);
        let ret = self.eth_call_at(prop_amm, &data, block_tag).await?;
        if ret.len() < 5 * 32 {
            bail!("short getEulerVaultBalances response ({} bytes)", ret.len());
        }
        let addr_at = |idx: usize| -> [u8; 20] {
            let mut a = [0u8; 20];
            a.copy_from_slice(&ret[idx * 32 + 12..idx * 32 + 32]);
            a
        };
        Ok(EulerVaultBalances {
            collateral_vault: addr_at(0),
            collateral_asset: addr_at(1),
            debt_asset: addr_at(2),
            collateral_assets: u128_from_word(&ret[3 * 32..4 * 32]),
            debt_assets: u128_from_word(&ret[4 * 32..5 * 32]),
        })
    }

    /// Reads `PropAMM.getEulerVaultPositionV2(liabilityVault)` at `block_tag`.
    pub async fn read_euler_vault_position_at(
        &self,
        prop_amm: [u8; 20],
        liability_vault: [u8; 20],
        block_tag: &str,
    ) -> Result<EulerVaultPosition> {
        let data = encode_sel_addr(*SEL_GET_EULER_VAULT_POS, liability_vault);
        let ret = self.eth_call_at(prop_amm, &data, block_tag).await?;
        if ret.len() < 11 * 32 {
            bail!("short getEulerVaultPositionV2 response ({} bytes)", ret.len());
        }
        let addr_at = |idx: usize| -> [u8; 20] {
            let mut a = [0u8; 20];
            a.copy_from_slice(&ret[idx * 32 + 12..idx * 32 + 32]);
            a
        };
        Ok(EulerVaultPosition {
            collateral_vault: addr_at(0),
            collateral_asset: addr_at(1),
            debt_asset: addr_at(2),
            unit_of_account: addr_at(3),
            collateral_assets: u128_from_word(&ret[4 * 32..5 * 32]),
            debt_assets: u128_from_word(&ret[5 * 32..6 * 32]),
            collateral_value: u128_from_word(&ret[6 * 32..7 * 32]),
            liability_value: u128_from_word(&ret[7 * 32..8 * 32]),
            collateral_shares: u128_from_word(&ret[8 * 32..9 * 32]),
            debt_exact: u128_from_word(&ret[9 * 32..10 * 32]),
            debt_interest_accumulator: u128_from_word(&ret[10 * 32..11 * 32]),
        })
    }

    /// Reads `PropAMM.eulerVaultBorrowPaused(liabilityVault)` at `block_tag`.
    pub async fn read_euler_vault_borrow_paused_at(
        &self,
        prop_amm: [u8; 20],
        liability_vault: [u8; 20],
        block_tag: &str,
    ) -> Result<bool> {
        let data = encode_sel_addr(*SEL_EULER_BORROW_PAUSED, liability_vault);
        let ret = self.eth_call_at(prop_amm, &data, block_tag).await?;
        if ret.len() < 32 {
            bail!("short eulerVaultBorrowPaused response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]) != 0)
    }

    /// Calls `PropAMM.shadowSimulateSwap(tokenIn, tokenOut, amountIn)` via read-only `eth_call`
    /// pinned to `block_tag`. Works whether `shadowMode` is true or false.
    pub async fn read_shadow_simulate_swap_at(
        &self,
        prop_amm: [u8; 20],
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in: u128,
        block_tag: &str,
    ) -> Result<ShadowSwapResult> {
        let cd = encode_shadow_simulate_swap_call(token_in, token_out, amount_in);
        let ret = self.eth_call_at(prop_amm, &cd, block_tag).await?;
        decode_shadow_simulate_swap_result(&ret)
    }

    /// Reads `(gasRefiller, lendingManager)` from `PropAMM` at `block_tag`.
    pub async fn read_prop_amm_roles_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<([u8; 20], [u8; 20])> {
        tokio::try_join!(
            self.read_role_at(prop_amm, "gasRefiller()", block_tag),
            self.read_role_at(prop_amm, "lendingManager()", block_tag),
        )
    }

    pub(crate) async fn read_role_at(
        &self,
        prop_amm: [u8; 20],
        method: &str,
        tag: &str,
    ) -> Result<[u8; 20]> {
        decode_address_return(
            &self
                .eth_call_at(prop_amm, &function_selector(method), tag)
                .await?,
        )
    }

    /// Reads `PropAMM.isApprovedUpdater(account)` at `block_tag`.
    pub async fn read_is_approved_updater_at(
        &self,
        prop_amm: [u8; 20],
        account: [u8; 20],
        block_tag: &str,
    ) -> Result<bool> {
        let cd = encode_address_arg_call("isApprovedUpdater(address)", account);
        let ret = self.eth_call_at(prop_amm, &cd, block_tag).await?;
        decode_bool_return(&ret)
    }

    /// Reads canonical factory validation, permanent unsupported-upgrade flag, and beacon
    /// implementation status for `prop_amm`.
    pub async fn read_factory_pool_status_at(
        &self,
        factory: [u8; 20],
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<FactoryPoolStatus> {
        let valid_cd = encode_address_arg_call("isValidPropAMM(address)", prop_amm);
        let tainted_cd = encode_address_arg_call("hasUsedUnsupportedImpl(address)", prop_amm);
        let beacon_cd = encode_address_arg_call("beaconOf(address)", prop_amm);
        let deployed_cd = encode_address_arg_call("deployedImplementationOf(address)", prop_amm);
        let latest_sel = function_selector("getLatestImpl()");
        let (valid_ret, tainted_ret, beacon_ret, deployed_ret, latest_ret) = tokio::try_join!(
            self.eth_call_at(factory, &valid_cd, block_tag),
            self.eth_call_at(factory, &tainted_cd, block_tag),
            self.eth_call_at(factory, &beacon_cd, block_tag),
            self.eth_call_at(factory, &deployed_cd, block_tag),
            self.eth_call_at(factory, &latest_sel, block_tag),
        )?;
        let is_valid = decode_bool_return(&valid_ret)?;
        let has_used_unsupported_impl = decode_bool_return(&tainted_ret)?;
        let beacon = decode_address_return(&beacon_ret)?;
        let deployed_impl = decode_address_return(&deployed_ret)?;
        let latest_impl = decode_address_return(&latest_ret)?;
        let current_impl = if beacon != [0u8; 20] {
            let impl_sel = function_selector("implementation()");
            let impl_ret = self.eth_call_at(beacon, &impl_sel, block_tag).await?;
            decode_address_return(&impl_ret)?
        } else {
            [0u8; 20]
        };
        let (is_current_supported, is_current_latest, current_impl_version, latest_impl_version) =
            if current_impl != [0u8; 20] {
                let sup_cd = encode_address_arg_call("isSupportedImpl(address)", current_impl);
                let lat_cd = encode_address_arg_call("isLatestImpl(address)", current_impl);
                let cur_ver_cd = encode_address_arg_call("implementationVersion(address)", current_impl);
                let lat_ver_cd = encode_address_arg_call("implementationVersion(address)", latest_impl);
                let (sup_ret, lat_ret, cur_ver_ret, lat_ver_ret) = tokio::try_join!(
                    self.eth_call_at(factory, &sup_cd, block_tag),
                    self.eth_call_at(factory, &lat_cd, block_tag),
                    self.eth_call_at(factory, &cur_ver_cd, block_tag),
                    self.eth_call_at(factory, &lat_ver_cd, block_tag),
                )?;
                let cur_ver = decode_u64_return(&cur_ver_ret)
                    .context("malformed implementationVersion(currentImpl) response")?;
                let lat_ver = decode_u64_return(&lat_ver_ret)
                    .context("malformed implementationVersion(latestImpl) response")?;
                (
                    decode_bool_return(&sup_ret)?,
                    decode_bool_return(&lat_ret)?,
                    cur_ver,
                    lat_ver,
                )
            } else {
                (false, false, 0, 0)
            };
        Ok(FactoryPoolStatus {
            is_valid,
            has_used_unsupported_impl,
            beacon,
            deployed_impl,
            current_impl,
            current_impl_version,
            latest_impl,
            latest_impl_version,
            is_current_supported,
            is_current_latest,
        })
    }

    /// Reads the immutable UTF-8 pool name directly from `prop_amm`'s deployed runtime bytecode
    /// via `eth_getCode` (independent of the proxy's current implementation or upgrades; returns
    /// `""` when no `PROP_AMM_NAME_V1` bytecode footer is present).
    pub async fn read_prop_amm_name_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<String> {
        let code = self.get_code_at(prop_amm, block_tag).await?;
        Ok(carlo_core::wire::decode_prop_amm_bytecode_name(&code).unwrap_or_default())
    }
}

enum EndpointSubmitOutcome {
    Accepted,
    AlreadyKnown(String),
    DefinitiveRejected(String),
    RateLimited(String),
    DeliveryUnknown(String),
}

/// Returns `true` only when a `reqwest::Error` definitively occurred before any HTTP request bytes
/// could be written to a remote socket (invalid request builder or TCP/TLS connect failure).
fn is_pre_send_reqwest_error(err: &reqwest::Error) -> bool {
    err.is_builder() || (err.is_connect() && !err.is_body())
}

fn is_rate_limit_rpc_error(status: reqwest::StatusCode, code: i64, msg: &str) -> bool {
    if status.as_u16() == 429 || matches!(code, -32005 | 429) {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("rate limit")
        || lower.contains("too many requests")
        || lower.contains("limit exceeded")
        || lower.contains("compute units")
        || lower.contains("quota")
        || lower.contains("throttl")
}

fn parse_strict_tx_hash(s: &str) -> Option<[u8; 32]> {
    let hex_str = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X"))?;
    if hex_str.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(hex_str, &mut out).ok()?;
    Some(out)
}

fn deserialize_present<'de, D, T>(deserializer: D) -> std::result::Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: serde::Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

#[derive(serde::Deserialize)]
struct RawSubmitError {
    #[serde(default, deserialize_with = "deserialize_present")]
    code: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present")]
    message: Option<Value>,
}

#[derive(serde::Deserialize)]
struct RawSubmitReply {
    #[serde(default, deserialize_with = "deserialize_present")]
    jsonrpc: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present")]
    id: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present")]
    result: Option<Value>,
    #[serde(default, deserialize_with = "deserialize_present")]
    error: Option<Option<RawSubmitError>>,
}

/// Returns `true` only when a correlated JSON-RPC error provides positive evidence that the node
/// definitively rejected the transaction without accepting or ambiguously forwarding it.
/// Unknown provider/upstream/timeout/IO errors return `false` so callers treat them as
/// [`TxSubmitOutcome::DeliveryUnknown`].
fn is_definitive_tx_rejection(status: reqwest::StatusCode, code: i64, msg: &str) -> bool {
    if matches!(status.as_u16(), 401 | 403) {
        return true;
    }
    // Standard JSON-RPC request/param/method errors (never -32603 Internal Error or -32000).
    if matches!(code, -32700 | -32600 | -32601 | -32602) {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    // Nonce rejections.
    lower.contains("nonce too low")
        || lower.contains("nonce too high")
        || lower.contains("nonce is too low")
        || lower.contains("nonce is too high")
        || lower.contains("future nonce")
        || lower.contains("invalid nonce")
        || lower.contains("incorrect nonce")
        || lower.contains("stale nonce")
        || lower.contains("nonce gap")
        || lower.contains("nonce has already been used")
        // Fee, gas, and cap rejections.
        || lower.contains("underpriced")
        || lower.contains("fee too low")
        || lower.contains("gas price too low")
        || lower.contains("max fee per gas less than block base fee")
        || lower.contains("fee cap less than block base fee")
        || lower.contains("max priority fee per gas higher than max fee per gas")
        || lower.contains("priority fee higher than max fee")
        || lower.contains("priority fee greater than max fee")
        || lower.contains("exceeds the configured cap")
        || lower.contains("intrinsic gas too low")
        || lower.contains("exceeds block gas limit")
        || lower.contains("gas limit too high")
        || lower.contains("gas limit reached")
        || lower.contains("tx gas limit")
        // Balance / funds rejections.
        || lower.contains("insufficient funds")
        || lower.contains("insufficient balance")
        || lower.contains("not enough funds")
        // Encoding, signature, chain ID, tx-type, sender, and size rejections.
        || lower.contains("invalid sender")
        || lower.contains("invalid signature")
        || lower.contains("invalid chain id")
        || lower.contains("wrong chain id")
        || lower.contains("chain id mismatch")
        || lower.contains("invalid transaction")
        || lower.contains("invalid rlp")
        || lower.contains("rlp:")
        || lower.contains("failed to decode")
        || lower.contains("decode error")
        || lower.contains("typed transaction")
        || lower.contains("transaction type not supported")
        || lower.contains("unknown transaction type")
        || lower.contains("unsupported transaction type")
        || lower.contains("sender not an eoa")
        || lower.contains("eip-3607")
        || lower.contains("oversized data")
        || lower.contains("transaction too large")
        || lower.contains("exceeds max size")
        || lower.contains("max initcode size exceeded")
        || lower.contains("negative value")
        // Mempool admission / execution simulation rejections.
        || lower.contains("execution reverted")
        || lower.contains("txpool is full")
        || lower.contains("transaction pool is full")
        || lower.contains("mempool is full")
        || lower.contains("too many transactions for account")
        || lower.contains("per-account limit")
        || lower.contains("account slots")
}

fn validate_tx_submit_response(
    status: reqwest::StatusCode,
    body: &[u8],
    expected_id: u64,
    expected_tx_hash: [u8; 32],
    safe_url: &str,
) -> EndpointSubmitOutcome {
    let reply: RawSubmitReply = match serde_json::from_slice(body) {
        Ok(v) => v,
        Err(e) => {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} HTTP {status} invalid JSON-RPC reply: {e}"
            ));
        }
    };
    if reply.jsonrpc.as_ref().and_then(Value::as_str) != Some("2.0") {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: missing or invalid jsonrpc version"
        ));
    }
    if reply.id.as_ref().and_then(Value::as_u64) != Some(expected_id) {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: mismatched JSON-RPC response id (expected {expected_id})"
        ));
    }
    let has_result = reply.result.is_some();
    let has_error = reply.error.is_some();
    if has_result == has_error {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: JSON-RPC reply must contain exactly one of result or error"
        ));
    }

    if let Some(maybe_err) = reply.error {
        let Some(err_obj) = maybe_err else {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} HTTP {status}: JSON-RPC error field is null"
            ));
        };
        let Some(code) = err_obj.code.as_ref().and_then(Value::as_i64) else {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} HTTP {status}: JSON-RPC error missing integer code"
            ));
        };
        let Some(msg) = err_obj.message.as_ref().and_then(Value::as_str) else {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} HTTP {status}: JSON-RPC error missing string message"
            ));
        };
        if status.is_server_error() {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} rpc eth_sendRawTransaction (HTTP {status}, code={code}): {msg}"
            ));
        }
        if is_already_known_error_message(msg) {
            return EndpointSubmitOutcome::AlreadyKnown(format!(
                "rpc eth_sendRawTransaction: {msg}"
            ));
        }
        if is_rate_limit_rpc_error(status, code, msg) {
            return EndpointSubmitOutcome::RateLimited(format!(
                "{safe_url} rpc eth_sendRawTransaction (HTTP {status}, code={code}): {msg}"
            ));
        }
        if is_failover_rpc_error(status, Some(code), msg) {
            return EndpointSubmitOutcome::DeliveryUnknown(format!(
                "{safe_url} rpc eth_sendRawTransaction (HTTP {status}, code={code}): {msg}"
            ));
        }
        if is_definitive_tx_rejection(status, code, msg) {
            return EndpointSubmitOutcome::DefinitiveRejected(format!(
                "rpc eth_sendRawTransaction: {msg}"
            ));
        }
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} rpc eth_sendRawTransaction (HTTP {status}, code={code}): {msg}"
        ));
    }

    // Positive acknowledgment (`result` present, `error` absent).
    if !status.is_success() {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} non-success HTTP {status} with JSON-RPC result"
        ));
    }
    let Some(hash_str) = reply.result.as_ref().and_then(Value::as_str) else {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: JSON-RPC result is not a transaction hash string"
        ));
    };
    let Some(returned_hash) = parse_strict_tx_hash(hash_str) else {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: JSON-RPC result is not a valid 32-byte hex hash"
        ));
    };
    if returned_hash != expected_tx_hash {
        return EndpointSubmitOutcome::DeliveryUnknown(format!(
            "{safe_url} HTTP {status}: returned tx hash 0x{} does not match signed tx hash 0x{}",
            hex::encode(returned_hash),
            hex::encode(expected_tx_hash)
        ));
    }
    EndpointSubmitOutcome::Accepted
}

/// Returns true if an HTTP/JSON-RPC error indicates rate-limiting, node overload, or a
/// transient backend failure that should fail over to the next configured RPC endpoint
/// rather than short-circuiting immediately.
pub(crate) fn is_failover_rpc_error(status: reqwest::StatusCode, code: Option<i64>, msg: &str) -> bool {
    if status.as_u16() == 429 || status.is_server_error() {
        return true;
    }
    if matches!(
        code,
        Some(-32005 | -32016 | -32097 | -32098 | -32603 | 429 | 502 | 503 | 504)
    ) {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("rate limit")
        || lower.contains("too many requests")
        || lower.contains("limit exceeded")
        || lower.contains("compute units")
        || lower.contains("quota")
        || lower.contains("throttl")
        || lower.contains("timeout")
        || lower.contains("timed out")
        || lower.contains("temporarily unavailable")
        || lower.contains("service unavailable")
        || lower.contains("overloaded")
        || lower.contains("try again")
        || lower.contains("bad gateway")
        || lower.contains("unknown block")
        || lower.contains("header not found")
        || lower.contains("block not found")
        || lower.contains("block hash not found")
        || lower.contains("missing trie node")
        || lower.contains("internal error")
}

/// Decode PropAMMStorage's `ZERO = 1 << 255` sentinel to logical zero.
fn decode_logical_word(w: Word) -> Word {
    if w.0[0] == ZERO_MARKER_TOP_BYTE && w.0[1..].iter().all(|&b| b == 0) {
        Word::zero()
    } else {
        w
    }
}

fn decode_u64_return(ret: &[u8]) -> Result<u64> {
    if ret.len() < 32 {
        bail!("short uint256 return ({} bytes)", ret.len());
    }
    if ret[0..24].iter().any(|&b| b != 0) {
        bail!("uint256 return overflows u64");
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&ret[24..32]);
    Ok(u64::from_be_bytes(b))
}

fn u128_from_word(word: &[u8]) -> u128 {
    let mut b = [0u8; 16];
    b.copy_from_slice(&word[16..32]);
    u128::from_be_bytes(b)
}

fn parse_hex_u64(s: &str) -> Result<u64> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        bail!("empty RPC quantity");
    }
    u64::from_str_radix(stripped, 16).with_context(|| format!("invalid hex u64: {s}"))
}

fn parse_hex_u128(s: &str) -> Result<u128> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        bail!("empty RPC quantity");
    }
    u128::from_str_radix(stripped, 16).with_context(|| format!("invalid hex u128: {s}"))
}

fn parse_hex_data_bytes(s: &str) -> Result<Vec<u8>> {
    let stripped = s
        .strip_prefix("0x")
        .or_else(|| s.strip_prefix("0X"))
        .ok_or_else(|| anyhow!("missing 0x prefix in hex data: {s}"))?;
    if stripped.is_empty() {
        return Ok(Vec::new());
    }
    if !stripped.len().is_multiple_of(2) {
        bail!("odd-length hex data ({} hex digits): {s}", stripped.len());
    }
    hex::decode(stripped).with_context(|| format!("invalid hex data: {s}"))
}

fn parse_hex_bytes(s: &str) -> Result<Vec<u8>> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        return Ok(Vec::new());
    }
    let normalized = if stripped.len() % 2 == 1 {
        format!("0{stripped}")
    } else {
        stripped.to_owned()
    };
    hex::decode(normalized).with_context(|| format!("invalid hex bytes: {s}"))
}

fn parse_rpc_chain_logs(val: &Value) -> Result<Vec<ChainLog>> {
    let arr = val
        .as_array()
        .ok_or_else(|| anyhow!("expected JSON array of RPC logs"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        if item.get("removed").and_then(Value::as_bool) == Some(true) {
            continue;
        }
        let address = parse_address(
            item.get("address")
                .and_then(Value::as_str)
                .context("missing log address")?,
        )?;
        let topics = item
            .get("topics")
            .and_then(Value::as_array)
            .context("missing log topics")?
            .iter()
            .map(|t| {
                let bytes = parse_hex_data_bytes(t.as_str().context("invalid log topic")?)?;
                bytes
                    .try_into()
                    .map_err(|_| anyhow!("expected 32-byte log topic"))
            })
            .collect::<Result<Vec<_>>>()?;
        let data = parse_hex_data_bytes(
            item.get("data")
                .and_then(Value::as_str)
                .context("missing log data")?,
        )?;
        out.push(ChainLog {
            address,
            topics,
            data,
        });
    }
    Ok(out)
}

// IXStock.getCurrentMultiplier returns three uint256 words. Only the first
// enters the local schedule, whose multiplier is represented as u128.
fn decode_multiplier(data: &[u8]) -> Option<u128> {
    (data.len() == 96 && data[..16] == [0; 16]).then(|| u128_from_word(&data[..32]))
}

fn parse_hex_word(s: &str) -> Result<Word> {
    let raw = parse_hex_bytes(s)?;
    if raw.is_empty() {
        bail!("missing RPC word");
    }
    if raw.len() > 32 {
        bail!("storage word longer than 32 bytes");
    }
    let mut b = [0u8; 32];
    b[32 - raw.len()..].copy_from_slice(&raw);
    Ok(Word(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_rpc_values_are_not_zeroes() {
        assert!(parse_hex_u64("0x").is_err());
        assert!(parse_hex_u128("").is_err());
        assert_eq!(parse_hex_u128("0x0").unwrap(), 0);
        let mut logs = json!([{"address":format_address(&[1;20]),"topics":[]}]);
        assert!(parse_rpc_chain_logs(&logs).is_err());
        logs[0]["data"] = json!("0x");
        assert!(parse_rpc_chain_logs(&logs).is_ok());
        logs[0]["topics"] = json!(["0x01"]);
        assert!(parse_rpc_chain_logs(&logs).is_err());
    }
    #[test]
    fn failover_classifies_rate_limits_and_preserves_deterministic_reverts() {
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            Some(-32005),
            "request limit exceeded"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32005),
            "daily request count exceeded"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "Too many requests, please slow down"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "header not found"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            None,
            "backend busy"
        ));

        // Deterministic contract/mempool errors MUST NOT fail over blindly
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(3),
            "execution reverted: propamm: not updater"
        ));
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "nonce too low"
        ));
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "already known"
        ));
    }

    #[test]
    fn decode_u64_return_rejects_short_and_overflowing_words() {
        assert!(decode_u64_return(&[]).is_err());
        assert!(decode_u64_return(&[0u8; 31]).is_err());

        let mut valid = [0u8; 32];
        valid[31] = 3;
        assert_eq!(decode_u64_return(&valid).unwrap(), 3);

        let mut overflow = [0u8; 32];
        overflow[23] = 1;
        assert!(decode_u64_return(&overflow).is_err());
    }

    #[test]
    fn factory_pool_status_only_recommends_strict_forward_upgrades() {
        let base = FactoryPoolStatus {
            is_valid: true,
            has_used_unsupported_impl: false,
            beacon: [0x11; 20],
            deployed_impl: [0x01; 20],
            current_impl: [0x02; 20],
            current_impl_version: 2,
            latest_impl: [0x03; 20],
            latest_impl_version: 3,
            is_current_supported: true,
            is_current_latest: false,
        };
        assert!(base.has_valid_forward_upgrade());

        // Factory rolled back latest to v1: must NOT recommend downgrade.
        let mut rollback = base.clone();
        rollback.latest_impl = [0x01; 20];
        rollback.latest_impl_version = 1;
        assert!(!rollback.has_valid_forward_upgrade());

        // Unknown / unregistered current or latest version (0): must NOT recommend upgrade.
        let mut unknown_cur = base.clone();
        unknown_cur.current_impl_version = 0;
        assert!(!unknown_cur.has_valid_forward_upgrade());

        let mut unknown_latest = base.clone();
        unknown_latest.latest_impl_version = 0;
        assert!(!unknown_latest.has_valid_forward_upgrade());

        // Already on latest or permanently tainted: must NOT recommend upgrade.
        let mut already_latest = base.clone();
        already_latest.is_current_latest = true;
        assert!(!already_latest.has_valid_forward_upgrade());

        let mut tainted = base;
        tainted.has_used_unsupported_impl = true;
        assert!(!tainted.has_valid_forward_upgrade());
    }

    #[tokio::test]
    async fn rpc_batch_call_and_quiet_window_gate_bypass_for_send_raw_tx() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let resp_body = if let Some(arr) = parsed.as_array() {
                        // Return batch elements in REVERSE order to prove `call_batch` aligns by id!
                        let out: Vec<Value> = arr
                            .iter()
                            .rev()
                            .map(|item| {
                                let id = item.get("id").cloned().unwrap_or(json!(0));
                                let method = item.get("method").and_then(Value::as_str).unwrap_or("");
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": id,
                                    "result": format!("0x{}", hex::encode(method.as_bytes()))
                                })
                            })
                            .collect();
                        serde_json::to_string(&out).unwrap()
                    } else {
                        let id = parsed.get("id").cloned().unwrap_or(json!(1));
                        let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
                        let result = if method == "eth_sendRawTransaction" {
                            let raw_hex = parsed
                                .get("params")
                                .and_then(|p| p.get(0))
                                .and_then(Value::as_str)
                                .unwrap_or("0x");
                            let raw = parse_hex_bytes(raw_hex).unwrap_or_default();
                            json!(format!("0x{}", hex::encode(carlo_core::wire::keccak256(&raw))))
                        } else {
                            json!("0x000000000000000000000000000000000000000000000000000000000000002a")
                        };
                        json!({"jsonrpc": "2.0", "id": id, "result": result}).to_string()
                    };
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let quiet = Arc::new(AtomicBool::new(false));
        let client = RpcClient::with_config(
            vec![format!("http://{addr}")],
            RpcClientConfig {
                tcp_nodelay: true,
                timeout: Duration::from_secs(2),
                max_concurrent_calls: 4,
                max_concurrent_high_gas_calls: 1,
                high_gas_threshold: 1_000_000,
                quiet_window: Some(Arc::clone(&quiet)),
                max_quiet_defer: Duration::from_millis(80),
            },
        )
        .unwrap();

        // 1. JSON-RPC batch aligns out-of-order responses back to caller order!
        let batch_res = client
            .call_batch(&[
                RpcBatchRequest::new("eth_blockNumber", json!([])),
                RpcBatchRequest::new("eth_gasPrice", json!([])),
            ])
            .await
            .unwrap();
        assert_eq!(batch_res.len(), 2);
        assert_eq!(
            batch_res[0].as_ref().unwrap().as_str().unwrap(),
            format!("0x{}", hex::encode("eth_blockNumber"))
        );
        assert_eq!(
            batch_res[1].as_ref().unwrap().as_str().unwrap(),
            format!("0x{}", hex::encode("eth_gasPrice"))
        );

        // 2. While quiet_window is active, send_raw_transaction bypasses it immediately, while
        //    eth_call_at defers up to `max_quiet_defer`!
        quiet.store(true, Ordering::Release);
        let t_send = Instant::now();
        let tx_hash = client.send_raw_transaction(&[0x02, 0xc0]).await.unwrap();
        let send_elapsed = t_send.elapsed();
        assert_eq!(tx_hash, carlo_core::wire::keccak256(&[0x02, 0xc0]));
        assert!(
            send_elapsed < Duration::from_millis(50),
            "send_raw_transaction must bypass quiet_window immediately (took {send_elapsed:?})"
        );

        let t_call = Instant::now();
        let out = client.eth_call_at([0xaa; 20], &[0xde, 0xad], "latest").await.unwrap();
        let call_elapsed = t_call.elapsed();
        assert_eq!(out[31], 0x2a);
        assert!(
            call_elapsed >= Duration::from_millis(65),
            "eth_call_at must defer during quiet_window (took {call_elapsed:?})"
        );
        quiet.store(false, Ordering::Release);
        server.abort();
    }

    #[tokio::test]
    async fn rpc_generic_and_batch_respect_high_gas_gate_without_starving_ordinary_reads() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        use tokio::sync::Notify;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let release_slow = Arc::new(Notify::new());
        let slow_entered = Arc::new(Notify::new());
        let release_c = Arc::clone(&release_slow);
        let entered_c = Arc::clone(&slow_entered);
        let high_gas_hits = Arc::new(AtomicUsize::new(0));
        let hits_c = Arc::clone(&high_gas_hits);

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let rel = Arc::clone(&release_c);
                let ent = Arc::clone(&entered_c);
                let hits = Arc::clone(&hits_c);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let resp_body = if let Some(arr) = parsed.as_array() {
                        if arr.iter().any(|it| {
                            infer_call_gas_hint(
                                it.get("method").and_then(Value::as_str).unwrap_or(""),
                                it.get("params").unwrap_or(&Value::Null),
                            )
                            .is_some_and(|g| g > 5_000_000)
                        }) {
                            hits.fetch_add(1, Ordering::AcqRel);
                        }
                        let out: Vec<Value> = arr
                            .iter()
                            .map(|it| json!({"jsonrpc":"2.0","id":it["id"],"result":"0x1"}))
                            .collect();
                        serde_json::to_string(&out).unwrap()
                    } else {
                        let method = parsed.get("method").and_then(Value::as_str).unwrap_or("");
                        let gas = infer_call_gas_hint(
                            method,
                            parsed.get("params").unwrap_or(&Value::Null),
                        );
                        if gas.is_some_and(|g| g > 5_000_000) {
                            let prev = hits.fetch_add(1, Ordering::AcqRel);
                            if prev == 0 {
                                ent.notify_waiters();
                                rel.notified().await;
                            }
                        }
                        json!({"jsonrpc":"2.0","id":parsed["id"],"result":"0x10"}).to_string()
                    };
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let client = RpcClient::with_config(
            vec![format!("http://{addr}")],
            RpcClientConfig {
                tcp_nodelay: true,
                timeout: Duration::from_secs(2),
                max_concurrent_calls: 2,
                max_concurrent_high_gas_calls: 1,
                high_gas_threshold: 5_000_000,
                quiet_window: None,
                max_quiet_defer: Duration::ZERO,
            },
        )
        .unwrap();

        // 1. Occupy the sole high-gas permit via a slow high-gas eth_call.
        let c1 = client.clone();
        let slow_fut = tokio::spawn(async move {
            c1.call(
                "eth_call",
                json!([{"to": "0x0000000000000000000000000000000000000001", "data": "0x", "gas": "0x895440"}, "latest"]),
            )
            .await
            .unwrap()
        });
        slow_entered.notified().await;

        // 2. Start BOTH a generic high-gas `call` AND a high-gas `call_batch` while permit is held.
        let c2 = client.clone();
        let generic_waiter = tokio::spawn(async move {
            c2.call(
                "eth_call",
                json!([{"to": "0x0000000000000000000000000000000000000001", "data": "0x", "gas": "0x895440"}, "latest"]),
            )
            .await
            .unwrap()
        });
        let c3 = client.clone();
        let batch_waiter = tokio::spawn(async move {
            c3.call_batch(&[RpcBatchRequest::new(
                "eth_call",
                json!([{"to": "0x0000000000000000000000000000000000000001", "data": "0x", "gas": "0x895440"}, "latest"]),
            )])
            .await
            .unwrap()
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(
            high_gas_hits.load(Ordering::Acquire),
            1,
            "generic high-gas call and high-gas call_batch must wait on high_gas_sem"
        );

        // 3. Ordinary read MUST NOT be starved by waiting high-gas callers!
        let ord = tokio::time::timeout(
            Duration::from_millis(100),
            client.call("eth_blockNumber", json!([])),
        )
        .await
        .expect("waiting high-gas calls must NOT hold general read_sem permits")
        .unwrap();
        assert_eq!(ord.as_str().unwrap(), "0x10");

        // Release slow call and verify both queued high-gas calls complete.
        release_slow.notify_waiters();
        let _ = slow_fut.await.unwrap();
        let _ = generic_waiter.await.unwrap();
        let _ = batch_waiter.await.unwrap();
        assert_eq!(high_gas_hits.load(Ordering::Acquire), 3);
        server.abort();
    }

    #[tokio::test]
    async fn xstock_rpc_log_filter_installs_polls_filter_and_seeds_schedules() {
        use crate::chain_feed::XStockRpcLogFilter;
        use carlo_core::wire::topics;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let spyx = [0x99u8; 20];
        let m_old = 1_050_000_000_000_000_000u128;
        let m_new = 4_200_000_000_000_000_000u128;
        let act_ts = 1_700_000_500u64;
        let topic_sched = format!("0x{}", hex::encode(*topics::XSTOCK_MULTIPLIER_SCHEDULED));
        let mut sched_data = Vec::with_capacity(64);
        sched_data.extend_from_slice(&Word::from_u128(m_new).0);
        sched_data.extend_from_slice(&Word::from_u64(act_ts).0);
        let sched_data_hex = format!("0x{}", hex::encode(&sched_data));
        let spyx_hex = format_address(&spyx);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let filter_changes_hits = Arc::new(AtomicUsize::new(0));
        let fc_hits = Arc::clone(&filter_changes_hits);

        let server = tokio::spawn(async move {
            for _ in 0..8 {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let fc = Arc::clone(&fc_hits);
                let topic_c = topic_sched.clone();
                let data_c = sched_data_hex.clone();
                let spyx_c = spyx_hex.clone();
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let parsed: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let resp_body = if let Some(arr) = parsed.as_array() {
                        // Batched read_xstock_schedules_at: [eth_call, slot 0x106, slot 0x10b, slot 0x10c]
                        let out: Vec<Value> = arr
                            .iter()
                            .map(|it| {
                                let id = it["id"].clone();
                                if it["params"][0].as_str() == Some(&format_address(&[0x98;20])) && it["params"][1] == "0x10b" {
                                    return json!({"jsonrpc":"2.0","id":id,"error":{"code":-32000,"message":"missing slot"}});
                                }
                                let method = it["method"].as_str().unwrap_or("");
                                let result = if method == "eth_call" {
                                    let mut tuple = hex::encode(Word::from_u128(m_old).0);
                                    if it["params"][0]["to"] != format_address(&[0x97; 20]) {
                                        tuple.push_str(&hex::encode(Word::from_u128(m_new).0));
                                        tuple.push_str(&hex::encode(Word::from_u64(act_ts).0));
                                    }
                                    format!("0x{tuple}")
                                } else {
                                    let slot = it["params"][1].as_str().unwrap_or("");
                                    match slot {
                                        "0x106" => format!("0x{}", hex::encode(Word::from_u128(m_old).0)),
                                        "0x10b" => format!("0x{}", hex::encode(Word::from_u128(m_new).0)),
                                        "0x10c" => format!("0x{}", hex::encode(Word::from_u64(act_ts).0)),
                                        _ => "0x0".to_owned(),
                                    }
                                };
                                json!({"jsonrpc":"2.0","id":id,"result":result})
                            })
                            .collect();
                        serde_json::to_string(&out).unwrap()
                    } else {
                        let id = parsed["id"].clone();
                        let method = parsed["method"].as_str().unwrap_or("");
                        let result = match method {
                            "eth_getLogs" => json!([]),
                            "eth_newFilter" => json!("0xf1"),
                            "eth_getFilterChanges" => {
                                fc.fetch_add(1, Ordering::SeqCst);
                                json!([{
                                    "address": spyx_c,
                                    "topics": [topic_c],
                                    "data": data_c,
                                    "removed": false
                                }])
                            }
                            _ => json!(null),
                        };
                        json!({"jsonrpc":"2.0","id":id,"result":result}).to_string()
                    };
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let client = RpcClient::new(vec![format!("http://{addr}")]).unwrap();

        // 1. Cold-start batched schedule read captures pending future split from slots 0x106/0x10b/0x10c.
        let seeded = client
            .read_xstock_schedules_at(&[spyx, [0x97; 20], [0x98; 20]], "0x64", Some(act_ts - 60))
            .await
            .unwrap();
        assert_eq!(seeded.unavailable, vec![[0x97; 20], [0x98; 20]]);
        let seeded = seeded.observed;
        assert_eq!(seeded.len(), 1);
        assert_eq!(seeded[0].0, spyx);
        assert_eq!(seeded[0].1.last_multiplier, m_old);
        assert_eq!(seeded[0].1.scheduled_multiplier, m_new);
        assert_eq!(seeded[0].1.activation_time, act_ts);
        assert!(seeded[0].1.observed_event);

        // 2. XStockRpcLogFilter installs eth_newFilter on block 101 and polls eth_getFilterChanges on block 102.
        let mut filter = XStockRpcLogFilter::new(vec![spyx]);
        let logs101 = filter.poll_range(&client, 101, 101).await;
        assert!(logs101.is_empty());
        let logs102 = filter.poll_range(&client, 102, 102).await;
        assert_eq!(logs102.len(), 1);
        assert_eq!(logs102[0].address, spyx);
        assert_eq!(logs102[0].topics, vec![*topics::XSTOCK_MULTIPLIER_SCHEDULED]);
        assert_eq!(filter_changes_hits.load(Ordering::SeqCst), 1);
        server.abort();
    }

    #[test]
    fn redact_rpc_url_strips_userinfo_api_paths_and_query_strings() {
        assert_eq!(
            redact_rpc_url("https://user:secret@rpc.example.com:8545/v2/my-api-key?token=abc"),
            "https://rpc.example.com:8545/<redacted>"
        );
        assert_eq!(
            redact_rpc_url("https://rpc.monad.xyz"),
            "https://rpc.monad.xyz"
        );
        assert_eq!(
            redact_rpc_url("http://127.0.0.1:8545/"),
            "http://127.0.0.1:8545/"
        );
        assert_eq!(
            redact_rpc_url("https://rpc.example.com?key=secret"),
            "https://rpc.example.com/<redacted>"
        );
    }

    #[tokio::test]
    async fn read_prop_amm_name_at_decodes_eth_get_code_without_eth_call() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let prop_amm = [0x33u8; 20];
        let legacy_amm = [0x44u8; 20];
        let beacon = [0x55u8; 20];
        let expected_name = "Alpha Monad PropAMM";

        let mut runtime = vec![0x60, 0x80, 0x60, 0x40, 0x52];
        runtime.extend_from_slice(expected_name.as_bytes());
        runtime.extend_from_slice(&(expected_name.len() as u16).to_be_bytes());
        runtime.extend_from_slice(&*carlo_core::wire::PROP_AMM_BYTECODE_NAME_MAGIC);
        runtime.extend_from_slice(&beacon);
        let named_hex = format!("0x{}", hex::encode(&runtime));
        let legacy_hex = "0x6080604052".to_owned();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let eth_call_hits = Arc::new(AtomicUsize::new(0));
        let eth_call_hits_s = Arc::clone(&eth_call_hits);
        let named_addr_hex = format_address(&prop_amm).to_ascii_lowercase();

        let server = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let named_hex = named_hex.clone();
                let legacy_hex = legacy_hex.clone();
                let named_addr_hex = named_addr_hex.clone();
                let eth_call_hits_s = Arc::clone(&eth_call_hits_s);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 8192];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req_str = String::from_utf8_lossy(&buf[..n]);
                    let body = req_str.split("\r\n\r\n").nth(1).unwrap_or("");
                    let v: Value = serde_json::from_str(body).unwrap_or(Value::Null);
                    let id = v.get("id").cloned().unwrap_or(json!(1));
                    let method = v.get("method").and_then(|m| m.as_str()).unwrap_or("");
                    let result = match method {
                        "eth_getCode" => {
                            let target = v["params"][0]
                                .as_str()
                                .unwrap_or("")
                                .to_ascii_lowercase();
                            if target == named_addr_hex {
                                json!(named_hex)
                            } else {
                                json!(legacy_hex)
                            }
                        }
                        "eth_call" => {
                            eth_call_hits_s.fetch_add(1, Ordering::SeqCst);
                            json!("0x")
                        }
                        _ => json!(null),
                    };
                    let resp_body =
                        json!({"jsonrpc":"2.0","id":id,"result":result}).to_string();
                    let http = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        resp_body.len(),
                        resp_body
                    );
                    let _ = sock.write_all(http.as_bytes()).await;
                });
            }
        });

        let client = RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        let name = client.read_prop_amm_name_at(prop_amm, "latest").await.unwrap();
        assert_eq!(name, expected_name);
        let empty = client.read_prop_amm_name_at(legacy_amm, "latest").await.unwrap();
        assert_eq!(empty, "");
        assert_eq!(
            eth_call_hits.load(Ordering::SeqCst),
            0,
            "read_prop_amm_name_at must read immutable bytecode via eth_getCode, not eth_call"
        );
        server.abort();
    }

    async fn pinned_read_peers(first_error: &'static str) -> RpcClient {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;
        let mut urls = vec![];
        for first in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            urls.push(format!("http://{}", listener.local_addr().unwrap()));
            tokio::spawn(async move {
                let (mut c, _) = listener.accept().await.unwrap();
                let mut buf = vec![];
                let request: Value = loop {
                    assert_ne!(c.read_buf(&mut buf).await.unwrap(), 0);
                    if let Some(end) = buf.windows(4).position(|b| b == b"\r\n\r\n")
                        && let Ok(body) = serde_json::from_slice(&buf[end + 4..])
                    {
                        break body;
                    }
                };
                let reply = |call: &Value| {
                    assert_eq!(
                        call["params"].as_array().unwrap().last().unwrap()["blockHash"],
                        format!("0x{}", "02".repeat(32))
                    );
                    if first {
                        json!({"id":call["id"],"error":{"code":-32602,"message":first_error}})
                    } else {
                        json!({"id":call["id"],"result":"0x10"})
                    }
                };
                let body = match request.as_array() {
                    Some(items) => Value::Array(items.iter().map(reply).collect()),
                    None => reply(&request),
                }
                .to_string();
                c.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",body.len(),body).as_bytes()).await.unwrap();
            });
        }
        RpcClient::new(urls).unwrap()
    }

    #[tokio::test]
    async fn pinned_storage_reads_retry_missing_hashes_but_reject_malformed_params() {
        for message in [
            "unknown block",
            "block hash not found",
            "invalid params: malformed block hash",
        ] {
            let single = pinned_read_peers(message)
                .await
                .get_storage_word_at_block_hash([1; 20], 2, [2; 32])
                .await;
            let batch = pinned_read_peers(message)
                .await
                .get_storage_words_at_block_hash([1; 20], &[2, 3], [2; 32])
                .await;
            if message.starts_with("invalid params") {
                assert!(single.unwrap_err().to_string().contains(message));
                assert!(batch.unwrap_err().to_string().contains(message));
            } else {
                assert_eq!(single.unwrap(), Word::from_u64(16));
                assert_eq!(batch.unwrap(), vec![Word::from_u64(16); 2]);
            }
        }
    }

    #[tokio::test]
    async fn unknown_block_retries_same_hash_on_another_endpoint() {
        let rpc = pinned_read_peers("unknown block").await;
        let v = rpc
            .call_inner(
                "eth_getBalance",
                json!([format_address(&[1;20]),{"blockHash":format!("0x{}","02".repeat(32))}]),
                None,
                false,
            )
            .await
            .unwrap();
        assert_eq!(v, "0x10");
    }

    async fn read_http_json_request(sock: &mut tokio::net::TcpStream) -> Value {
        use tokio::io::AsyncReadExt;
        let mut buf = Vec::new();
        loop {
            let n = sock.read_buf(&mut buf).await.unwrap();
            assert!(n > 0, "client closed before sending full JSON-RPC request");
            if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&buf[..end]);
                let content_len = headers
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                let body = &buf[end + 4..];
                if body.len() >= content_len
                    && let Ok(v) = serde_json::from_slice(&body[..content_len])
                {
                    return v;
                }
            }
        }
    }

    async fn spawn_one_shot_raw_http<F, Fut>(handler: F) -> String
    where
        F: FnOnce(tokio::net::TcpStream, Value) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send,
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let req = read_http_json_request(&mut sock).await;
            handler(sock, req).await;
        });
        url
    }

    #[tokio::test]
    async fn send_raw_transaction_checked_validates_acks_limits_and_failover() {
        use tokio::io::AsyncWriteExt;

        let raw_tx = b"\x02\xf8\x01\x02\x03\x04";
        let expected_hash = carlo_core::wire::keccak256(raw_tx);
        let expected_hex = format!("0x{}", hex::encode(expected_hash));
        let other_hex = format!("0x{}", hex::encode([0x5a; 32]));

        // 1. Valid JSON-RPC 2.0 acknowledgment matching id and signed hash -> Accepted.
        let ok_hex = expected_hex.clone();
        let url = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": ok_hex,
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        assert_eq!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash)
                .await,
            TxSubmitOutcome::Accepted
        );

        // 2. Fragmented chunked HTTP response assembling to valid matching reply -> Accepted.
        let frag_hex = expected_hex.clone();
        let url = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": frag_hex,
            })
            .to_string();
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                )
                .await;
            for piece in body.as_bytes().chunks(7) {
                let header = format!("{:x}\r\n", piece.len());
                let _ = sock.write_all(header.as_bytes()).await;
                let _ = sock.write_all(piece).await;
                let _ = sock.write_all(b"\r\n").await;
                let _ = sock.flush().await;
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let _ = sock.write_all(b"0\r\n\r\n").await;
        })
        .await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        assert_eq!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash)
                .await,
            TxSubmitOutcome::Accepted
        );

        // 3. Invalid / untrustworthy acknowledgment matrix -> DeliveryUnknown.
        let bad_cases: Vec<(&str, String, &'static str)> = vec![
            (
                "different well-formed hash",
                json!({"jsonrpc": "2.0", "id": 1, "result": other_hex}).to_string(),
                "200 OK",
            ),
            (
                "wrong request id",
                json!({"jsonrpc": "2.0", "id": 9999, "result": expected_hex}).to_string(),
                "200 OK",
            ),
            (
                "wrong jsonrpc version",
                json!({"jsonrpc": "1.0", "id": 1, "result": expected_hex}).to_string(),
                "200 OK",
            ),
            (
                "null result",
                json!({"jsonrpc": "2.0", "id": 1, "result": null}).to_string(),
                "200 OK",
            ),
            (
                "invalid json",
                "{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":\"0x".to_owned(),
                "200 OK",
            ),
            (
                "contradictory result and error object",
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": expected_hex,
                    "error": {"code": -32000, "message": "nonce too low"}
                })
                .to_string(),
                "200 OK",
            ),
            (
                "contradictory result and null error",
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": expected_hex,
                    "error": null
                })
                .to_string(),
                "200 OK",
            ),
            (
                "non-success HTTP status with matching result",
                json!({"jsonrpc": "2.0", "id": 1, "result": expected_hex}).to_string(),
                "400 Bad Request",
            ),
            (
                "wrong id on error reply",
                json!({
                    "jsonrpc": "2.0",
                    "id": 9999,
                    "error": {"code": -32000, "message": "nonce too low"}
                })
                .to_string(),
                "200 OK",
            ),
            (
                "500 server error with jsonrpc error",
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {"code": -32000, "message": "nonce too low"}
                })
                .to_string(),
                "500 Internal Server Error",
            ),
            (
                "upstream context deadline exceeded",
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {"code": -32000, "message": "upstream: context deadline exceeded"}
                })
                .to_string(),
                "200 OK",
            ),
            (
                "unrecognized provider error defaults to delivery unknown",
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "error": {"code": -32000, "message": "upstream stream closed before ack"}
                })
                .to_string(),
                "200 OK",
            ),
            (
                "duplicate conflicting response ids",
                format!(r#"{{"jsonrpc":"2.0","id":999,"id":1,"result":"{expected_hex}"}}"#),
                "200 OK",
            ),
            (
                "duplicate result fields",
                format!(r#"{{"jsonrpc":"2.0","id":1,"result":"{other_hex}","result":"{expected_hex}"}}"#),
                "200 OK",
            ),
            (
                "duplicate code field inside error object",
                r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"code":-32602,"message":"nonce too low"}}"#.to_owned(),
                "200 OK",
            ),
        ];

        for (label, template_body, status_line) in bad_cases {
            let url = spawn_one_shot_raw_http(move |mut sock, req| async move {
                let req_id = req["id"].as_u64().unwrap();
                let body = if template_body.contains("\"id\":1") {
                    template_body.replace("\"id\":1", &format!("\"id\":{req_id}"))
                } else {
                    template_body
                };
                let resp = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            })
            .await;
            let rpc = RpcClient::new(vec![url]).unwrap();
            let out = rpc
                .send_raw_transaction_checked(raw_tx, expected_hash)
                .await;
            assert!(
                matches!(out, TxSubmitOutcome::DeliveryUnknown { .. }),
                "case '{label}' must classify as DeliveryUnknown, got {out:?}"
            );
        }

        // 4. Oversized chunked response (no Content-Length) enforced while streaming -> DeliveryUnknown.
        let url = spawn_one_shot_raw_http(move |mut sock, _req| async move {
            let _ = sock
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n",
                )
                .await;
            let chunk = vec![b'a'; 8192];
            let chunk_hdr = format!("{:x}\r\n", chunk.len());
            for _ in 0..16 {
                if sock.write_all(chunk_hdr.as_bytes()).await.is_err()
                    || sock.write_all(&chunk).await.is_err()
                    || sock.write_all(b"\r\n").await.is_err()
                {
                    break;
                }
            }
            let _ = sock.write_all(b"0\r\n\r\n").await;
        })
        .await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::DeliveryUnknown { .. }
        ));

        // 5. Truncated response (Content-Length promises more bytes than written before EOF) -> DeliveryUnknown.
        let url = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let partial = format!("{{\"jsonrpc\":\"2.0\",\"id\":{},\"result\":\"0x", req["id"]);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                partial.len() + 64,
                partial
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            drop(sock);
        })
        .await;
        let rpc = RpcClient::new(vec![url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::DeliveryUnknown { .. }
        ));

        // 6. Connection dropped immediately after request bytes accepted -> DeliveryUnknown.
        let drop_url = spawn_one_shot_raw_http(move |sock, _req| async move {
            drop(sock);
        })
        .await;
        let rpc = RpcClient::new(vec![drop_url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::DeliveryUnknown { .. }
        ));

        // 7. Failover: endpoint 1 drops after receiving bytes, endpoint 2 rejects -> MUST remain DeliveryUnknown!
        let ep1 = spawn_one_shot_raw_http(move |sock, _req| async move {
            drop(sock);
        })
        .await;
        let ep2 = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32000, "message": "replacement transaction underpriced"}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![ep1, ep2]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::DeliveryUnknown { .. }
        ));

        // 8. Failover: endpoint 1 drops after receiving bytes, endpoint 2 confirms AlreadyKnown -> AlreadyKnown!
        let ep1 = spawn_one_shot_raw_http(move |sock, _req| async move {
            drop(sock);
        })
        .await;
        let ep2 = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32000, "message": "already known"}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![ep1, ep2]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::AlreadyKnown { .. }
        ));

        // 9. Failover: endpoint 1 drops after receiving bytes, endpoint 2 returns matching hash -> Accepted!
        let ep1 = spawn_one_shot_raw_http(move |sock, _req| async move {
            drop(sock);
        })
        .await;
        let ok_hex2 = expected_hex.clone();
        let ep2 = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "result": ok_hex2
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![ep1, ep2]).unwrap();
        assert_eq!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::Accepted
        );

        // 10. Pre-connect failure (closed loopback port) -> NotSent; definitive JSON-RPC rejection -> Rejected.
        let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let closed_addr = closed_listener.local_addr().unwrap();
        drop(closed_listener);
        let rpc = RpcClient::new(vec![format!("http://{closed_addr}")]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::NotSent { .. }
        ));

        let rej_url = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32000, "message": "nonce too low"}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![format!("http://{closed_addr}"), rej_url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::Rejected { .. }
        ));

        // 11. HTTP 307 redirect pointing to a closed loopback port MUST return DeliveryUnknown
        //     (never follow the redirect and turn a completed POST into NotSent!).
        let redir_target = format!("http://{closed_addr}/rpc");
        let redir_url = spawn_one_shot_raw_http(move |mut sock, _req| async move {
            let resp = format!(
                "HTTP/1.1 307 Temporary Redirect\r\nLocation: {redir_target}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![redir_url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::DeliveryUnknown { .. }
        ));

        // 12. "unknown transaction type" MUST be classified as Rejected, NEVER AlreadyKnown!
        let unknown_type_url = spawn_one_shot_raw_http(move |mut sock, req| async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": req["id"],
                "error": {"code": -32000, "message": "unknown transaction type"}
            })
            .to_string();
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = sock.write_all(resp.as_bytes()).await;
        })
        .await;
        let rpc = RpcClient::new(vec![unknown_type_url]).unwrap();
        assert!(matches!(
            rpc.send_raw_transaction_checked(raw_tx, expected_hash).await,
            TxSubmitOutcome::Rejected { .. }
        ));
    }

    #[tokio::test]
    async fn quiet_window_notify_wakes_deferred_rpc_immediately() {
        let quiet = Arc::new(AtomicBool::new(true));
        let notify = Arc::new(Notify::new());
        let rpc = RpcClient::with_config(
            vec!["http://127.0.0.1:1".to_owned()],
            RpcClientConfig {
                quiet_window: Some(Arc::clone(&quiet)),
                max_quiet_defer: Duration::from_millis(600),
                ..RpcClientConfig::default()
            },
        )
        .unwrap()
        .with_quiet_window_notify(Arc::clone(&notify));

        let rpc_c = rpc.clone();
        let waiter = tokio::spawn(async move {
            let start = Instant::now();
            rpc_c.wait_quiet_window_if_needed().await;
            start.elapsed()
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        quiet.store(false, Ordering::Release);
        notify.notify_waiters();

        let elapsed = tokio::time::timeout(Duration::from_millis(250), waiter)
            .await
            .expect("quiet-window waiter must wake immediately on notify")
            .unwrap();
        assert!(
            elapsed < Duration::from_millis(150),
            "expected prompt wake well below max_quiet_defer, got {elapsed:?}"
        );
    }
}
