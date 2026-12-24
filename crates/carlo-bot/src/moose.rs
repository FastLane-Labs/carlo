//! Moose Spot Trading API client (`https://api.moose.trade`).
//!
//! Uses Moose strictly for:
//! 1. Verifying the expected `MooseAggregator` proxy and chain ID via `GET /v1/config`.
//! 2. Extracting route liquidity depth (`maxInput`, normalized `-r1/r0`, `-r2/r0`) stripped of
//!    Moose's stale `r0Wad` spot quote and filtering out the operator's own `PropAMM`.
//! 3. Obtaining verbatim EIP-191 signed `MooseAggregator.swapDirect(Trade, bytes)` execution
//!    calldata for a buffered `amountIn` sized against Monte's own market rate & onchain risk.

use anyhow::{Context, Result, anyhow, bail};
use carlo_core::taker::{MooseCurveRaw, MooseLaneDepth, extract_depth_lane_with_offset};
use carlo_core::wire::{format_address, function_selector, parse_address};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone)]
pub struct MooseClient {
    base_url: String,
    expected_aggregator: [u8; 20],
    expected_chain_id: u64,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    header_timeout: Duration,
    surplus_fee_bps: Arc<AtomicU16>,
    surplus_fee_cap_bps: Arc<AtomicU16>,
    wrapped_native: Arc<Mutex<Option<[u8; 20]>>>,
    config_verified: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MooseConfigResponse {
    pub chain_id: u64,
    pub spender: String,
    pub aggregator: MooseContractRef,
    #[serde(default)]
    pub wrapped_native: Option<MooseContractRef>,
    #[serde(default)]
    pub max_transaction_gas: Option<u64>,
    #[serde(default)]
    pub surplus_fee_bps: Option<u16>,
    #[serde(default)]
    pub surplus_fee_cap_bps: Option<u16>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MooseContractRef {
    pub address: String,
}

/// Exact 4-field request body accepted by `POST /v1/quote` (unknown fields return HTTP 400).
#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct MooseQuoteRequest {
    token_in: String,
    token_out: String,
    amount_in: String,
    slippage_bps: u16,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMooseQuoteResponse {
    spender: String,
    trade: RawMooseTrade,
    transaction: RawMooseTransaction,
    #[serde(default)]
    simulation_block: Option<RawSimulationBlock>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawSimulationBlock {
    #[serde(default)]
    block_number: u64,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMooseTrade {
    token_in: String,
    token_out: String,
    amount_in: Value,
    #[serde(default)]
    min_amount_out: Value,
    #[serde(default)]
    deadline: Value,
    #[serde(default)]
    execution_gas: Value,
    #[serde(default)]
    routes: Vec<RawMooseRoute>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawMooseTransaction {
    chain_id: u64,
    to: String,
    data: String,
    #[serde(default)]
    value: Value,
    #[serde(default)]
    gas: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseRoute {
    pub(crate) curve: RawMooseCurve,
    #[serde(default)]
    pub(crate) hops: Vec<RawMooseHop>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseHop {
    #[serde(default)]
    pub(crate) token_in: Value,
    #[serde(default)]
    pub(crate) token_out: Value,
    #[serde(default)]
    pub(crate) pools: Vec<RawMoosePool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMoosePool {
    pub(crate) pool: String,
    pub(crate) curve: RawMooseCurve,
    #[serde(default)]
    pub(crate) dex: Value,
    #[serde(default)]
    pub(crate) input_target: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseCurve {
    pub(crate) input_scale: Value,
    #[serde(default)]
    pub(crate) output_scale: Option<Value>,
    pub(crate) r0_wad: Value,
    pub(crate) r1_wad: Value,
    pub(crate) r2_wad: Value,
    pub(crate) max_input: Value,
}

/// Single pool entry inside a [`MooseRouteHop`].
///
/// `dex` and `input_target` are optional informational metadata annotations decoded from the
/// Moose quote payload (`None` when omitted, null, or malformed); they carry no routing authority.
#[derive(Clone, Debug)]
pub struct MooseRoutePool {
    pub pool: [u8; 20],
    pub curve: MooseCurveRaw,
    pub dex: Option<[u8; 20]>,
    pub input_target: Option<[u8; 20]>,
}

/// Single hop inside a [`MooseRoute`].
///
/// `token_in` and `token_out` are optional informational metadata annotations decoded from the
/// Moose quote payload (`None` when omitted, null, or malformed); they carry no routing authority.
#[derive(Clone, Debug)]
pub struct MooseRouteHop {
    pub token_in: Option<[u8; 20]>,
    pub token_out: Option<[u8; 20]>,
    pub pools: Vec<MooseRoutePool>,
}

#[derive(Clone, Debug)]
pub struct MooseRoute {
    pub curve: MooseCurveRaw,
    pub hops: Vec<MooseRouteHop>,
}

/// Indicative engine gas band from Moose `POST /v1/depth/stream`.
///
/// Select the first band with `max_input_raw >= amount_in_raw` for an indicative engine budget.
/// Excludes proxy, settlement, forwarding, and calldata overhead (always use `transaction.gas`
/// from a fresh `POST /v1/quote` for signing and final gas cost checks).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MooseGasBand {
    pub max_input_raw: u128,
    pub gas_limit: u64,
}

/// Source block anchor delivered by Moose `POST /v1/depth/stream` (`depth` and `anchor` events).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MooseDepthAnchor {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    /// Block timestamp in Unix milliseconds (not API response time). Direction expires at
    /// `head_time_unix_ms + 12_000`.
    pub head_time_unix_ms: u64,
}

/// Provenance, freshness, and indicative gas-band metadata attached to [`MooseDepthSnapshot`]s
/// received over `POST /v1/depth/stream` (`None` for `/v1/quote`-derived depth snapshots).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MooseDepthStreamMeta {
    pub material_id: [u8; 32],
    pub routes_hash: [u8; 32],
    pub anchor_block_hash: [u8; 32],
    pub anchor_head_time_unix_ms: u64,
    /// Block number at which the underlying routes/curves (`material_id`) were received on a full
    /// `depth` event. Held steady across `anchor`-only block refreshes so in-flight `/v1/quote`
    /// responses simulated against the same unchanged book are not spuriously discarded.
    pub book_block: u64,
    pub max_input_raw: u128,
    pub gas_bands: Vec<MooseGasBand>,
}

/// Immutable, shared Moose liquidity-depth snapshot constructed once on the async worker.
///
/// Bundles depth lanes, raw routes, gas estimates, and `simulation_block` into a single coherent
/// object so `EngineCore` caches updates with one `Arc::clone` (zero nested `Vec` cloning on the
/// hot thread).
#[derive(Clone, Debug, Default)]
pub struct MooseDepthSnapshot {
    pub lanes: Vec<MooseLaneDepth>,
    /// Raw Moose routes (with per-hop `[u8; 20]` pool addresses and per-pool curves) preserved from
    /// `/v1/depth/stream` or `/v1/quote`. May contain duplicate addresses across routes and pools
    /// excluded from sizing (such as the operator's own `PropAMM`).
    pub routes: Vec<MooseRoute>,
    /// Block number at which Moose simulated or anchored this snapshot (`0` if omitted by the API).
    pub simulation_block: u64,
    pub est_tx_gas: u64,
    pub est_execution_gas: u64,
    /// Optional stream metadata when populated from `POST /v1/depth/stream` (`None` for `/v1/quote`).
    pub stream: Option<MooseDepthStreamMeta>,
}

impl MooseDepthSnapshot {
    /// Zero-allocation iterator over every `[u8; 20]` pool address appearing across all raw routes
    /// and hops in this quote (may yield duplicates and includes pools excluded from sizing).
    #[inline]
    pub fn pool_addresses(&self) -> impl Iterator<Item = [u8; 20]> + '_ {
        self.routes
            .iter()
            .flat_map(|r| r.hops.iter())
            .flat_map(|h| h.pools.iter())
            .map(|p| p.pool)
    }

    /// Block number at which the underlying routes/curves last changed (`stream.book_block` for
    /// depth-stream updates, or `simulation_block` for `/v1/quote`-derived snapshots).
    #[inline]
    pub fn book_block(&self) -> u64 {
        self.stream
            .as_ref()
            .map_or(self.simulation_block, |s| s.book_block)
    }

    /// Returns the streamed anchor block timestamp in Unix milliseconds (`None` if not streamed).
    #[inline]
    pub fn anchor_head_time_unix_ms(&self) -> Option<u64> {
        self.stream
            .as_ref()
            .map(|s| s.anchor_head_time_unix_ms)
            .filter(|&ts| ts > 0)
    }

    /// Returns Moose's advertised direction-wide raw input capacity (`maxInput`) when this
    /// snapshot came from `POST /v1/depth/stream` (`None` for `/v1/quote` or unset capacity).
    #[inline]
    pub fn direction_max_input_raw(&self) -> Option<u128> {
        self.stream
            .as_ref()
            .map(|s| s.max_input_raw)
            .filter(|&m| m > 0)
    }

    /// Selects the indicative engine gas limit for `amount_in_raw` from streamed `gasBands`
    /// (first band covering `amount_in_raw`). Returns `None` if `amount_in_raw` exceeds the
    /// direction's advertised `max_input_raw` or exceeds every available gas band.
    #[inline]
    pub fn estimate_engine_gas_for(&self, amount_in_raw: u128) -> Option<u64> {
        let meta = self.stream.as_ref()?;
        if meta.max_input_raw > 0 && amount_in_raw > meta.max_input_raw {
            return None;
        }
        meta.gas_bands
            .iter()
            .find(|b| b.max_input_raw >= amount_in_raw)
            .map(|b| b.gas_limit)
    }
}

/// Structured HTTP error returned by [`MooseClient::fetch_quote`] when `POST /v1/quote` responds
/// with a non-2xx status code (preserving `status` and parsed `Retry-After` deadline).
#[derive(Clone, Debug)]
pub struct MooseQuoteHttpError {
    pub status: u16,
    pub retry_after: Option<Duration>,
    pub body: String,
}

impl std::fmt::Display for MooseQuoteHttpError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.status == 429 {
            write!(
                f,
                "Moose /v1/quote rate-limited (HTTP 429): {}",
                self.body
            )
        } else {
            write!(
                f,
                "Moose /v1/quote returned HTTP {}: {}",
                self.status, self.body
            )
        }
    }
}

impl std::error::Error for MooseQuoteHttpError {}

/// Verified Moose `/v1/quote` execution payload & depth routes (intentionally omitting Moose's
/// stale `quote.amountOut` so callers can never accidentally treat Moose as a price oracle).
#[derive(Clone, Debug)]
pub struct MooseQuoteData {
    pub tx_data: Vec<u8>,
    pub tx_gas: u64,
    pub execution_gas: u64,
    pub deadline: u64,
    pub simulation_block: u64,
    pub min_amount_out_raw: u128,
    pub routes: Vec<MooseRoute>,
}

impl MooseClient {
    pub fn new(base_url: String, expected_aggregator: [u8; 20], expected_chain_id: u64) -> Result<Self> {
        Self::with_timeout(
            base_url,
            expected_aggregator,
            expected_chain_id,
            Duration::from_millis(2500),
        )
    }

    /// Creates a `MooseClient` with an explicit per-request HTTP timeout.
    pub fn with_timeout(
        base_url: String,
        expected_aggregator: [u8; 20],
        expected_chain_id: u64,
        timeout: Duration,
    ) -> Result<Self> {
        let trimmed = base_url.trim().trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            bail!("taker.moose_api_url cannot be empty");
        }
        let http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .gzip(true)
            .timeout(timeout)
            .build()?;
        let header_timeout = timeout.max(Duration::from_secs(5));
        let stream_http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .gzip(true)
            .connect_timeout(header_timeout)
            .build()?;
        Ok(Self {
            base_url: trimmed,
            expected_aggregator,
            expected_chain_id,
            http,
            stream_http,
            header_timeout,
            surplus_fee_bps: Arc::new(AtomicU16::new(0)),
            surplus_fee_cap_bps: Arc::new(AtomicU16::new(0)),
            wrapped_native: Arc::new(Mutex::new(None)),
            config_verified: Arc::new(AtomicBool::new(false)),
        })
    }

    #[inline]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    #[inline]
    pub(crate) fn stream_http(&self) -> &reqwest::Client {
        &self.stream_http
    }

    #[inline]
    pub(crate) fn header_timeout(&self) -> Duration {
        self.header_timeout
    }

    /// Returns the wrapped native token address (WMON) learned from `GET /v1/config`, if available.
    pub fn wrapped_native(&self) -> Option<[u8; 20]> {
        *self
            .wrapped_native
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Returns live `(surplus_fee_bps, surplus_fee_cap_bps)` populated from `GET /v1/config`.
    pub fn surplus_fee_params(&self) -> (u16, u16) {
        (
            self.surplus_fee_bps.load(Ordering::Relaxed),
            self.surplus_fee_cap_bps.load(Ordering::Relaxed),
        )
    }

    pub fn is_config_verified(&self) -> bool {
        self.config_verified.load(Ordering::Relaxed)
    }

    pub fn set_surplus_fee_params(&self, fee_bps: u16, cap_bps: u16) {
        self.surplus_fee_bps.store(fee_bps, Ordering::Relaxed);
        self.surplus_fee_cap_bps.store(cap_bps, Ordering::Relaxed);
        self.config_verified.store(true, Ordering::Relaxed);
    }

    /// Calls `GET /v1/config` and verifies that the live Moose API matches our configured
    /// `chain_id` and `moose_aggregator_address`.
    pub async fn verify_config(&self) -> Result<MooseConfigResponse> {
        let url = format!("{}/v1/config", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("Moose GET {url} transport error"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("Moose GET {url} returned HTTP {status}: {body}");
        }
        let cfg: MooseConfigResponse = resp.json().await.context("failed to parse Moose /v1/config")?;
        if cfg.chain_id != self.expected_chain_id {
            bail!(
                "Moose /v1/config chainId {} != configured chain_id {}",
                cfg.chain_id,
                self.expected_chain_id
            );
        }
        let agg = parse_address(&cfg.aggregator.address)?;
        let spender = parse_address(&cfg.spender)?;
        if agg != self.expected_aggregator || spender != self.expected_aggregator {
            bail!(
                "Moose /v1/config aggregator/spender ({}, {}) != configured taker.moose_aggregator_address {}",
                cfg.aggregator.address,
                cfg.spender,
                format_address(&self.expected_aggregator)
            );
        }
        if let Some(fee_bps) = cfg.surplus_fee_bps {
            self.surplus_fee_bps.store(fee_bps, Ordering::Relaxed);
        }
        if let Some(cap_bps) = cfg.surplus_fee_cap_bps {
            self.surplus_fee_cap_bps.store(cap_bps, Ordering::Relaxed);
        }
        if let Some(wn) = cfg.wrapped_native.as_ref()
            && let Ok(addr) = parse_address(&wn.address)
            && addr != [0u8; 20]
        {
            *self
                .wrapped_native
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(addr);
        }
        self.config_verified.store(true, Ordering::Relaxed);
        Ok(cfg)
    }

    /// Calls `POST /v1/quote` with exact 4-field JSON and validates the returned signed `swapDirect`
    /// transaction against expected aggregator, chain ID, token addresses, and `amountIn`.
    pub async fn fetch_quote(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        amount_in: u128,
        slippage_bps: u16,
    ) -> Result<MooseQuoteData> {
        if amount_in < 20 {
            bail!("Moose /v1/quote requires amountIn >= 20 (got {amount_in})");
        }
        if slippage_bps > 5000 {
            bail!("Moose /v1/quote requires slippageBps <= 5000 (got {slippage_bps})");
        }
        let url = format!("{}/v1/quote", self.base_url);
        let req_body = MooseQuoteRequest {
            token_in: format_address(&token_in),
            token_out: format_address(&token_out),
            amount_in: amount_in.to_string(),
            slippage_bps,
        };
        let resp = self
            .http
            .post(&url)
            .json(&req_body)
            .send()
            .await
            .with_context(|| format!("Moose POST {url} transport error"))?;
        let status = resp.status();
        let retry_after = crate::moose_stream::parse_retry_after_header(resp.headers());
        let body = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow::Error::new(MooseQuoteHttpError {
                status: status.as_u16(),
                retry_after,
                body,
            }));
        }
        parse_and_verify_quote_json(
            &body,
            self.expected_chain_id,
            self.expected_aggregator,
            token_in,
            token_out,
            amount_in,
        )
    }
}

pub fn parse_and_verify_quote_json(
    raw_json: &str,
    expected_chain_id: u64,
    expected_aggregator: [u8; 20],
    expected_token_in: [u8; 20],
    expected_token_out: [u8; 20],
    expected_amount_in: u128,
) -> Result<MooseQuoteData> {
    let parsed: RawMooseQuoteResponse =
        serde_json::from_str(raw_json).context("failed to decode Moose /v1/quote JSON")?;

    if parsed.transaction.chain_id != expected_chain_id {
        bail!(
            "Moose quote chainId {} != expected {}",
            parsed.transaction.chain_id,
            expected_chain_id
        );
    }
    let tx_to = parse_address(&parsed.transaction.to)?;
    let spender = parse_address(&parsed.spender)?;
    if tx_to != expected_aggregator || spender != expected_aggregator {
        bail!(
            "Moose quote target mismatch: to={}, spender={}, expected={}",
            parsed.transaction.to,
            parsed.spender,
            format_address(&expected_aggregator)
        );
    }

    let trade_in = parse_address(&parsed.trade.token_in)?;
    let trade_out = parse_address(&parsed.trade.token_out)?;
    let trade_amt = parse_u128_value(&parsed.trade.amount_in)?;
    if trade_in != expected_token_in || trade_out != expected_token_out || trade_amt != expected_amount_in {
        bail!(
            "Moose quote trade mismatch: ({}, {}, {}) != expected ({}, {}, {})",
            parsed.trade.token_in,
            parsed.trade.token_out,
            trade_amt,
            format_address(&expected_token_in),
            format_address(&expected_token_out),
            expected_amount_in
        );
    }

    let tx_val = parse_u128_value(&parsed.transaction.value).unwrap_or(0);
    if tx_val != 0 {
        bail!("Moose quote unexpected non-zero tx.value={tx_val}; use ERC-20 WMON");
    }

    let tx_data = parse_hex_bytes(&parsed.transaction.data)?;
    let expected_sel = swap_direct_selector();
    if tx_data.len() < 4 + 128 || tx_data[0..4] != expected_sel {
        bail!("Moose quote tx.data missing swapDirect selector");
    }

    let tx_gas = parse_u64_value(&parsed.transaction.gas).unwrap_or(0);
    let execution_gas = parse_u64_value(&parsed.trade.execution_gas).unwrap_or(0);
    let deadline = parse_u64_value(&parsed.trade.deadline).unwrap_or(0);
    let min_amount_out_raw = parse_u128_value(&parsed.trade.min_amount_out).unwrap_or(0);
    let simulation_block = parsed
        .simulation_block
        .map(|b| b.block_number)
        .unwrap_or(0);

    let routes = parse_raw_routes(parsed.trade.routes)?;

    Ok(MooseQuoteData {
        tx_data,
        tx_gas,
        execution_gas,
        deadline,
        simulation_block,
        min_amount_out_raw,
        routes,
    })
}

pub(crate) fn parse_raw_routes(raw_routes: Vec<RawMooseRoute>) -> Result<Vec<MooseRoute>> {
    let mut routes = Vec::with_capacity(raw_routes.len());
    'route_loop: for r in raw_routes {
        let r_curve = parse_curve(&r.curve)?;
        let mut hops = Vec::with_capacity(r.hops.len());
        for h in r.hops {
            let hop_token_in = parse_optional_address(&h.token_in);
            let hop_token_out = parse_optional_address(&h.token_out);
            let mut pools = Vec::with_capacity(h.pools.len());
            for p in h.pools {
                // Skip the entire route if any hop pool fails address/curve decoding so an
                // undecodable pool (such as the operator's own PropAMM) can never be silently
                // dropped and cause a multi-hop route to masquerade as external liquidity.
                let (Ok(addr), Ok(c)) = (parse_address(&p.pool), parse_curve(&p.curve)) else {
                    continue 'route_loop;
                };
                pools.push(MooseRoutePool {
                    pool: addr,
                    curve: c,
                    dex: parse_optional_address(&p.dex),
                    input_target: parse_optional_address(&p.input_target),
                });
            }
            hops.push(MooseRouteHop {
                token_in: hop_token_in,
                token_out: hop_token_out,
                pools,
            });
        }
        routes.push(MooseRoute {
            curve: r_curve,
            hops,
        });
    }
    Ok(routes)
}

/// Extracts depth-only `MooseLaneDepth` profiles from Moose routes, stripping stale absolute `r0Wad`
/// spot prices while preserving each lane's relative starting offset below the best surviving lane
/// (`(r0_best - r0_i) / r0_best`), excluding any 1-hop pool or multi-hop route touching `exclude_pool`
/// (our own PropAMM), and sorting lanes ascending by `start_offset_wad` so top-tier depth fills first.
pub fn extract_depth_lanes(
    routes: &[MooseRoute],
    token_in_decimals: u8,
    exclude_pool: [u8; 20],
) -> Vec<MooseLaneDepth> {
    let mut raw_curves = Vec::new();
    for route in routes {
        if route.hops.len() == 1 {
            // Multiple pools inside a single 1-hop route share `route.curve.max_input_raw` onchain
            // (`AdaptiveSwapEngine` enforces the aggregate route cap). Sort external pools best-r0
            // first and allocate `rem_cap` across them so flattened capacity never exceeds route max!
            let mut ext_pools: Vec<&MooseCurveRaw> = route.hops[0]
                .pools
                .iter()
                .filter(|p| p.pool != exclude_pool && p.curve.max_input_raw > 0)
                .map(|p| &p.curve)
                .collect();
            ext_pools.sort_by(|a, b| {
                b.r0_wad
                    .partial_cmp(&a.r0_wad)
                    .unwrap_or(std::cmp::Ordering::Equal)
            });
            let mut rem_cap = route.curve.max_input_raw;
            for c in ext_pools {
                if rem_cap == 0 {
                    break;
                }
                let take = c.max_input_raw.min(rem_cap);
                if take == 0 {
                    continue;
                }
                let mut curve = c.clone();
                curve.max_input_raw = take;
                rem_cap = rem_cap.saturating_sub(take);
                raw_curves.push(curve);
            }
        } else if !route.hops.is_empty() {
            let touches_self = route
                .hops
                .iter()
                .any(|h| h.pools.iter().any(|p| p.pool == exclude_pool));
            if touches_self {
                continue;
            }
            raw_curves.push(route.curve.clone());
        }
    }

    let best_r0 = raw_curves
        .iter()
        .map(|c| c.r0_wad)
        .filter(|r| r.is_finite() && *r > 0.0)
        .fold(0.0f64, f64::max);
    if best_r0 <= 0.0 {
        return Vec::new();
    }

    let mut lanes: Vec<MooseLaneDepth> = raw_curves
        .iter()
        .filter_map(|c| extract_depth_lane_with_offset(c, token_in_decimals, best_r0))
        .collect();
    lanes.sort_by_key(|l| l.start_offset_wad);
    lanes
}

/// Evaluates Moose's canonical signed-curve baseline (`_quotedOutput(trade.routes, amountIn)`)
/// in human `token_out` units, strictly for computing Moose's `SurplusFee` protocol fee drag.
/// NEVER use this baseline as a market price signal!
pub fn estimate_signed_baseline_human(
    routes: &[MooseRoute],
    token_out_decimals: u8,
    amount_in_raw: u128,
) -> Option<f64> {
    if routes.is_empty() || amount_in_raw == 0 {
        return None;
    }
    let out_token_scale = 10f64.powi(i32::from(token_out_decimals));
    let mut curves: Vec<MooseCurveRaw> = Vec::new();
    for route in routes {
        if route.hops.len() == 1 && !route.hops[0].pools.is_empty() {
            for p in &route.hops[0].pools {
                let mut c = p.curve.clone();
                c.max_input_raw = c.max_input_raw.min(route.curve.max_input_raw);
                if c.max_input_raw > 0 && c.input_scale > 0.0 && c.r0_wad > 0.0 {
                    curves.push(c);
                }
            }
        } else if route.curve.max_input_raw > 0 && route.curve.input_scale > 0.0 && route.curve.r0_wad > 0.0 {
            curves.push(route.curve.clone());
        }
    }
    if curves.is_empty() {
        return None;
    }

    let curve_out_human = |c: &MooseCurveRaw, x_raw: f64| -> f64 {
        if x_raw <= 0.0 {
            return 0.0;
        }
        let x = x_raw / c.input_scale;
        let y_wad = x * (c.r0_wad + 0.5 * c.r1_wad * x + (1.0 / 6.0) * c.r2_wad * x * x);
        if !y_wad.is_finite() || y_wad <= 0.0 {
            return 0.0;
        }
        let c_out_scale = c.output_scale.unwrap_or(out_token_scale);
        (y_wad / 1e18) * (c_out_scale / out_token_scale)
    };

    let total_raw = amount_in_raw as f64;
    if curves.len() == 1 {
        let cap = curves[0].max_input_raw as f64;
        return Some(curve_out_human(&curves[0], total_raw.min(cap)));
    }

    // Waterfill by raw marginal rate `m(x_raw) = (r0 + r1*x + 0.5*r2*x^2) * (out_scale / in_scale)`
    let raw_r0 = |c: &MooseCurveRaw| -> f64 {
        let c_out_scale = c.output_scale.unwrap_or(out_token_scale);
        (c.r0_wad / 1e18) * (c_out_scale / c.input_scale)
    };
    let alloc_at_waterline = |c: &MooseCurveRaw, w_raw: f64| -> f64 {
        let cap = c.max_input_raw as f64;
        let c_out_scale = c.output_scale.unwrap_or(out_token_scale);
        let scale = c_out_scale / c.input_scale;
        if scale <= 0.0 {
            return 0.0;
        }
        let r_target = (w_raw / scale) * 1e18;
        if r_target >= c.r0_wad {
            return 0.0;
        }
        let drop = c.r0_wad - r_target;
        let k1 = if c.r1_wad < 0.0 { -c.r1_wad } else { 0.0 };
        let k2 = if c.r2_wad < 0.0 { -c.r2_wad } else { 0.0 };
        if k1 == 0.0 && k2 == 0.0 {
            return cap;
        }
        let x = if k2 == 0.0 {
            drop / k1
        } else {
            let disc = k1 * k1 + 2.0 * k2 * drop;
            ((disc.sqrt() - k1) / k2).max(0.0)
        };
        (x * c.input_scale).min(cap)
    };

    let max_w = curves.iter().map(raw_r0).fold(0.0f64, f64::max);
    if max_w <= 0.0 {
        return None;
    }
    let mut lo = 0.0f64;
    let mut hi = max_w;
    for _ in 0..32 {
        let mid = 0.5 * (lo + hi);
        let sum: f64 = curves.iter().map(|c| alloc_at_waterline(c, mid)).sum();
        if sum < total_raw {
            hi = mid;
        } else {
            lo = mid;
        }
    }

    let mut remaining = total_raw;
    let mut total_out_human = 0.0f64;
    // Order highest starting rate first so tie-breaking at flat waterlines fills best lanes first.
    let mut order: Vec<usize> = (0..curves.len()).collect();
    order.sort_by(|&a, &b| raw_r0(&curves[b]).total_cmp(&raw_r0(&curves[a])));
    for idx in order {
        if remaining <= 0.0 {
            break;
        }
        let c = &curves[idx];
        let alloc = alloc_at_waterline(c, lo).min(remaining);
        if alloc > 0.0 {
            remaining -= alloc;
            total_out_human += curve_out_human(c, alloc);
        }
    }
    Some(total_out_human)
}

fn swap_direct_selector() -> [u8; 4] {
    // Exact canonical signature of `IMooseAggregator.swapDirect(Trade,bytes)` (verified via `forge inspect`):
    // = 0x6bfef1b7
    static SEL: std::sync::LazyLock<[u8; 4]> = std::sync::LazyLock::new(|| {
        function_selector(
            "swapDirect((address,address,uint256,uint256,bytes32,uint64,uint64,bytes32,uint32,((address,address,(address,address,address,bytes32,bytes,(uint256,uint256,int256,int256,int256,uint256))[])[],(uint256,uint256,int256,int256,int256,uint256))[],address[]),bytes)",
        )
    });
    *SEL
}

fn parse_optional_address(v: &Value) -> Option<[u8; 20]> {
    v.as_str().and_then(|s| parse_address(s).ok())
}

fn parse_curve(raw: &RawMooseCurve) -> Result<MooseCurveRaw> {
    let output_scale = raw
        .output_scale
        .as_ref()
        .and_then(|v| parse_f64_value(v).ok())
        .filter(|s| s.is_finite() && *s > 0.0);
    Ok(MooseCurveRaw {
        input_scale: parse_f64_value(&raw.input_scale)?,
        output_scale,
        r0_wad: parse_f64_value(&raw.r0_wad)?,
        r1_wad: parse_f64_value(&raw.r1_wad)?,
        r2_wad: parse_f64_value(&raw.r2_wad)?,
        max_input_raw: parse_u128_value(&raw.max_input)?,
    })
}

fn parse_f64_value(v: &Value) -> Result<f64> {
    match v {
        Value::Number(n) => n.as_f64().ok_or_else(|| anyhow!("non-f64 JSON number")),
        Value::String(s) => {
            let t = s.trim();
            if let Some(hex_part) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
                let u = u128::from_str_radix(hex_part, 16)?;
                Ok(u as f64)
            } else {
                Ok(t.parse::<f64>()?)
            }
        }
        _ => bail!("expected number or numeric string"),
    }
}

pub(crate) fn parse_u128_value(v: &Value) -> Result<u128> {
    match v {
        Value::Number(n) => n
            .as_u64()
            .map(u128::from)
            .ok_or_else(|| anyhow!("expected unsigned integer")),
        Value::String(s) => {
            let t = s.trim();
            if let Some(hex_part) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
                if hex_part.is_empty() {
                    return Ok(0);
                }
                Ok(u128::from_str_radix(hex_part, 16)?)
            } else {
                Ok(t.parse::<u128>()?)
            }
        }
        Value::Null => Ok(0),
        _ => bail!("expected u128 JSON value"),
    }
}

pub(crate) fn parse_u64_value(v: &Value) -> Result<u64> {
    Ok(u64::try_from(parse_u128_value(v)?)?)
}

fn parse_hex_bytes(s: &str) -> Result<Vec<u8>> {
    let clean = s.trim().strip_prefix("0x").or_else(|| s.trim().strip_prefix("0X")).unwrap_or(s.trim());
    Ok(hex::decode(clean)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn swap_direct_selector_matches_live_moose_api() {
        assert_eq!(hex::encode(swap_direct_selector()), "6bfef1b7");
    }

    #[test]
    fn parses_real_moose_quote_shape_and_excludes_self_pool() {
        let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
        let raw = format!(
            r#"{{
                "spender": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                "simulationBlock": {{ "blockNumber": 131709425 }},
                "trade": {{
                    "tokenIn": "0x754704bc059f8c67012fed69bc8a327a5aafb603",
                    "tokenOut": "0x3bd359c1119da7da1d913d1c4d2b7c461115433a",
                    "amountIn": "1000000000",
                    "deadline": 1797548743,
                    "executionGas": 9808197,
                    "routes": [
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123593537699060843312","r1Wad":"0","r2Wad":"-2122907807","maxInput":"83517562068"}},
                            "hops": [{{
                                "pools": [
                                    {{
                                        "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                        "curve": {{"inputScale":"1000000","r0Wad":"123568965587029467249","r1Wad":"-14419659196258","r2Wad":"0","maxInput":"3471683793"}}
                                    }},
                                    {{
                                        "pool": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                                        "curve": {{"inputScale":"1000000","r0Wad":"123568965587029467249","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"50000000000"}}
                                    }}
                                ]
                            }}]
                        }},
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123554555043554726851","r1Wad":"-22287328764975","r2Wad":"0","maxInput":"1594367349"}},
                            "hops": [
                                {{"pools": [{{"pool": "0x942644106b073e30d72c2c5d7529d5c296ea91ab", "curve": {{"inputScale":"1000000","r0Wad":"1000000000000000000","r1Wad":"-100","r2Wad":"0","maxInput":"25000000000"}}}}]}},
                                {{"pools": [{{"pool": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "curve": {{"inputScale":"1000000","r0Wad":"123500000000000000000","r1Wad":"-100","r2Wad":"0","maxInput":"6000000000"}}}}]}}
                            ]
                        }},
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123557203396925382936","r1Wad":"-20296391573884","r2Wad":"0","maxInput":"1883234648"}},
                            "hops": [
                                {{"pools": [{{"pool": "0xe153201e40f50ebc9da7be3aa9c419f185c97f44", "curve": {{"inputScale":"1000000","r0Wad":"931925716226240215","r1Wad":"-11807406689","r2Wad":"0","maxInput":"20822286604"}}}}]}},
                                {{"pools": [{{"pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210", "curve": {{"inputScale":"1000000","r0Wad":"132582675332271763207","r1Wad":"-21569722016551","r2Wad":"0","maxInput":"6509266391"}}}}]}}
                            ]
                        }}
                    ]
                }},
                "transaction": {{
                    "chainId": 143,
                    "to": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                    "data": "{fake_data}",
                    "value": "0x0",
                    "gas": "0xaee50e"
                }}
            }}"#
        );

        let agg = parse_address("0xd1b844a2443704bcb2f737a7434513437438b65e").unwrap();
        let usdc = parse_address("0x754704bc059f8c67012fed69bc8a327a5aafb603").unwrap();
        let wmon = parse_address("0x3bd359c1119da7da1d913d1c4d2b7c461115433a").unwrap();
        let self_amm = parse_address("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();

        let quote = parse_and_verify_quote_json(&raw, 143, agg, usdc, wmon, 1_000_000_000).unwrap();
        assert_eq!(quote.tx_gas, 0xaee50e);
        assert_eq!(quote.execution_gas, 9_808_197);
        assert_eq!(quote.simulation_block, 131_709_425);

        let lanes = extract_depth_lanes(&quote.routes, 6, self_amm);
        // Must include: 1-hop pool 0x80c7... AND 2-hop Route 2; MUST exclude self_amm in Route 0 and Route 1!
        assert_eq!(lanes.len(), 2);
        // Best r0 is 1-hop pool 0x80c7 (123.56896e18) -> offset 0, sorted first; Route 2 (123.55720e18) has ~0.95 bps offset!
        assert_eq!(lanes[0].max_input_raw, 3_471_683_793);
        assert_eq!(lanes[0].start_offset_wad, 0);
        assert_eq!(lanes[1].max_input_raw, 1_883_234_648);
        assert!(lanes[1].start_offset_wad > 0 && lanes[1].start_offset_wad < 200_000_000_000_000);
        assert!(lanes[0].slope_wad_per_input > 0);
        assert!(lanes[1].slope_wad_per_input > 0);

        // Wrong aggregator rejected
        assert!(parse_and_verify_quote_json(&raw, 143, [0x99; 20], usdc, wmon, 1_000_000_000).is_err());
        // Wrong amountIn rejected
        assert!(parse_and_verify_quote_json(&raw, 143, agg, usdc, wmon, 999).is_err());
    }

    #[test]
    fn shared_one_hop_route_capacity_is_never_multiplied_across_sibling_pools() {
        let route = MooseRoute {
            curve: MooseCurveRaw {
                input_scale: 1e18,
                output_scale: Some(1e6),
                max_input_raw: 15_000_000_000_000_000_000_000, // 15,000 WMON aggregate route ceiling
                r0_wad: 0.05 * 1e18,
                r1_wad: 0.0,
                r2_wad: 0.0,
            },
            hops: vec![MooseRouteHop {
                token_in: None,
                token_out: None,
                pools: vec![
                    MooseRoutePool {
                        pool: [0x11; 20],
                        curve: MooseCurveRaw {
                            input_scale: 1e18,
                            output_scale: Some(1e6),
                            max_input_raw: 15_000_000_000_000_000_000_000,
                            r0_wad: 0.0501 * 1e18,
                            r1_wad: 0.0,
                            r2_wad: 0.0,
                        },
                        dex: None,
                        input_target: None,
                    },
                    MooseRoutePool {
                        pool: [0x22; 20],
                        curve: MooseCurveRaw {
                            input_scale: 1e18,
                            output_scale: Some(1e6),
                            max_input_raw: 15_000_000_000_000_000_000_000,
                            r0_wad: 0.0500 * 1e18,
                            r1_wad: 0.0,
                            r2_wad: 0.0,
                        },
                        dex: None,
                        input_target: None,
                    },
                ],
            }],
        };

        let lanes = extract_depth_lanes(&[route], 18, [0xaa; 20]);
        let total_cap: u128 = lanes.iter().map(|l| l.max_input_raw).sum();
        assert_eq!(
            total_cap, 15_000_000_000_000_000_000_000,
            "flattened sibling pools must never exceed shared route.curve.max_input_raw"
        );
    }

    #[test]
    fn signed_baseline_and_min_amount_out_match_moose_surplus_fee() {
        let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
        let raw = format!(
            r#"{{
                "spender": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                "trade": {{
                    "tokenIn": "0x0202020202020202020202020202020202020202",
                    "tokenOut": "0x0101010101010101010101010101010101010101",
                    "amountIn": "5000000000000000000",
                    "minAmountOut": "9000000000",
                    "executionGas": 10000000,
                    "routes": [{{
                        "curve": {{"inputScale":"1000000000000000000","outputScale":"1000000","r0Wad":"1994000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"50000000000000000000"}},
                        "hops": [{{"pools": [{{"pool":"0x2222222222222222222222222222222222222222","curve":{{"inputScale":"1000000000000000000","outputScale":"1000000","r0Wad":"1994000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"50000000000000000000"}}}}]}}]
                    }}]
                }},
                "transaction": {{
                    "chainId": 143,
                    "to": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                    "data": "{fake_data}",
                    "value": "0x0",
                    "gas": "0xb00000"
                }}
            }}"#
        );
        let agg = parse_address("0xd1b844a2443704bcb2f737a7434513437438b65e").unwrap();
        let q = parse_and_verify_quote_json(&raw, 143, agg, [0x02; 20], [0x01; 20], 5_000_000_000_000_000_000).unwrap();
        assert_eq!(q.min_amount_out_raw, 9_000_000_000);
        let baseline = estimate_signed_baseline_human(&q.routes, 6, 5_000_000_000_000_000_000).unwrap();
        assert!((baseline - 9_970.0).abs() < 1e-6, "got {baseline}");
    }

    #[test]
    fn skipped_pool_curve_drops_entire_route_instead_of_bypassing_own_pool_exclusion() {
        let fake_data = format!("0x6bfef1b7{}", "00".repeat(160));
        let own_pool = "0x1111111111111111111111111111111111111111";
        let raw = format!(
            r#"{{
                "spender": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                "trade": {{
                    "tokenIn": "0x0202020202020202020202020202020202020202",
                    "tokenOut": "0x0101010101010101010101010101010101010101",
                    "amountIn": "5000000000000000000",
                    "minAmountOut": "9000000000",
                    "executionGas": 10000000,
                    "routes": [{{
                        "curve": {{"inputScale":"1000000000000000000","outputScale":"1000000","r0Wad":"1994000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"50000000000000000000"}},
                        "hops": [
                            {{"pools": [{{"pool":"0x2222222222222222222222222222222222222222","curve":{{"inputScale":"1000000000000000000","outputScale":"1000000","r0Wad":"1994000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"50000000000000000000"}}}}]}},
                            {{"pools": [{{"pool":"{own_pool}","curve":{{"inputScale":"1000000000000000000","outputScale":"1000000","r0Wad":"1994000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"99999999999999999999999999999999999999999999"}}}}]}}
                        ]
                    }}]
                }},
                "transaction": {{
                    "chainId": 143,
                    "to": "0xd1b844a2443704bcb2f737a7434513437438b65e",
                    "data": "{fake_data}",
                    "value": "0x0",
                    "gas": "0xb00000"
                }}
            }}"#
        );
        let agg = parse_address("0xd1b844a2443704bcb2f737a7434513437438b65e").unwrap();
        let q = parse_and_verify_quote_json(
            &raw,
            143,
            agg,
            [0x02; 20],
            [0x01; 20],
            5_000_000_000_000_000_000,
        )
        .unwrap();
        assert!(
            q.routes.is_empty(),
            "route with an undecodable hop pool must be dropped completely"
        );
        assert!(extract_depth_lanes(&q.routes, 18, [0x11; 20]).is_empty());
    }

    #[test]
    fn optional_route_addresses_decode_cleanly_tolerate_malformed_and_preserve_routing_outputs() {
        let fake_data = format!("0x6bfef1b7{}", "ab".repeat(160));
        let agg_str = "0xd1b844a2443704bcb2f737a7434513437438b65e";
        let usdc_str = "0x754704bc059f8c67012fed69bc8a327a5aafb603";
        let mid_str = "0x4444444444444444444444444444444444444444";
        let wmon_str = "0x3bd359c1119da7da1d913d1c4d2b7c461115433a";
        let dex_a = "0x5555555555555555555555555555555555555555";
        let target_a = "0x6666666666666666666666666666666666666666";
        let dex_b = "0x7777777777777777777777777777777777777777";
        let target_b = "0x8888888888888888888888888888888888888888";

        let annotated = format!(
            r#"{{
                "spender": "{agg_str}",
                "simulationBlock": {{ "blockNumber": 131709425 }},
                "trade": {{
                    "tokenIn": "{usdc_str}",
                    "tokenOut": "{wmon_str}",
                    "amountIn": "1000000000",
                    "minAmountOut": "120000000000000000000000",
                    "deadline": 1797548743,
                    "executionGas": 9808197,
                    "routes": [
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123593537699060843312","r1Wad":"-1000000","r2Wad":"0","maxInput":"83517562068"}},
                            "hops": [{{
                                "tokenIn": "{usdc_str}",
                                "tokenOut": "{wmon_str}",
                                "pools": [
                                    {{
                                        "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                        "dex": "{dex_a}",
                                        "inputTarget": "{target_a}",
                                        "curve": {{"inputScale":"1000000","r0Wad":"123568965587029467249","r1Wad":"-14419659196258","r2Wad":"0","maxInput":"3471683793"}}
                                    }},
                                    {{
                                        "pool": "0x942644106b073e30d72c2c5d7529d5c296ea91ab",
                                        "dex": "not-an-address",
                                        "inputTarget": 12345,
                                        "curve": {{"inputScale":"1000000","r0Wad":"123500000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"5000000000"}}
                                    }}
                                ]
                            }}]
                        }},
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123557203396925382936","r1Wad":"-20296391573884","r2Wad":"0","maxInput":"1883234648"}},
                            "hops": [
                                {{
                                    "tokenIn": ["wrong-type"],
                                    "tokenOut": "{mid_str}",
                                    "pools": [{{
                                        "pool": "0xe153201e40f50ebc9da7be3aa9c419f185c97f44",
                                        "dex": null,
                                        "inputTarget": {{"nested": true}},
                                        "curve": {{"inputScale":"1000000","r0Wad":"931925716226240215","r1Wad":"-11807406689","r2Wad":"0","maxInput":"20822286604"}}
                                    }}]
                                }},
                                {{
                                    "tokenIn": "{mid_str}",
                                    "tokenOut": "{wmon_str}",
                                    "pools": [{{
                                        "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                        "dex": "{dex_b}",
                                        "inputTarget": "{target_b}",
                                        "curve": {{"inputScale":"1000000","r0Wad":"132582675332271763207","r1Wad":"-21569722016551","r2Wad":"0","maxInput":"6509266391"}}
                                    }}]
                                }}
                            ]
                        }},
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"100000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"1000000000"}},
                            "hops": [{{
                                "tokenIn": "{usdc_str}",
                                "tokenOut": "{wmon_str}",
                                "pools": [{{
                                    "pool": "bad-required-pool-addr",
                                    "dex": "{dex_a}",
                                    "inputTarget": "{target_a}",
                                    "curve": {{"inputScale":"1000000","r0Wad":"100000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"1000000000"}}
                                }}]
                            }}]
                        }}
                    ]
                }},
                "transaction": {{
                    "chainId": 143,
                    "to": "{agg_str}",
                    "data": "{fake_data}",
                    "value": "0x0",
                    "gas": "0xaee50e"
                }}
            }}"#
        );

        // Identical legacy response without any optional hop/pool annotations (and without the malformed third route).
        let unannotated = format!(
            r#"{{
                "spender": "{agg_str}",
                "simulationBlock": {{ "blockNumber": 131709425 }},
                "trade": {{
                    "tokenIn": "{usdc_str}",
                    "tokenOut": "{wmon_str}",
                    "amountIn": "1000000000",
                    "minAmountOut": "120000000000000000000000",
                    "deadline": 1797548743,
                    "executionGas": 9808197,
                    "routes": [
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123593537699060843312","r1Wad":"-1000000","r2Wad":"0","maxInput":"83517562068"}},
                            "hops": [{{
                                "pools": [
                                    {{
                                        "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                        "curve": {{"inputScale":"1000000","r0Wad":"123568965587029467249","r1Wad":"-14419659196258","r2Wad":"0","maxInput":"3471683793"}}
                                    }},
                                    {{
                                        "pool": "0x942644106b073e30d72c2c5d7529d5c296ea91ab",
                                        "curve": {{"inputScale":"1000000","r0Wad":"123500000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"5000000000"}}
                                    }}
                                ]
                            }}]
                        }},
                        {{
                            "curve": {{"inputScale":"1000000","r0Wad":"123557203396925382936","r1Wad":"-20296391573884","r2Wad":"0","maxInput":"1883234648"}},
                            "hops": [
                                {{"pools": [{{"pool": "0xe153201e40f50ebc9da7be3aa9c419f185c97f44", "curve": {{"inputScale":"1000000","r0Wad":"931925716226240215","r1Wad":"-11807406689","r2Wad":"0","maxInput":"20822286604"}}}}]}},
                                {{"pools": [{{"pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210", "curve": {{"inputScale":"1000000","r0Wad":"132582675332271763207","r1Wad":"-21569722016551","r2Wad":"0","maxInput":"6509266391"}}}}]}}
                            ]
                        }}
                    ]
                }},
                "transaction": {{
                    "chainId": 143,
                    "to": "{agg_str}",
                    "data": "{fake_data}",
                    "value": "0x0",
                    "gas": "0xaee50e"
                }}
            }}"#
        );

        let agg = parse_address(agg_str).unwrap();
        let usdc = parse_address(usdc_str).unwrap();
        let mid = parse_address(mid_str).unwrap();
        let wmon = parse_address(wmon_str).unwrap();

        let q_ann = parse_and_verify_quote_json(&annotated, 143, agg, usdc, wmon, 1_000_000_000).unwrap();
        let q_leg = parse_and_verify_quote_json(&unannotated, 143, agg, usdc, wmon, 1_000_000_000).unwrap();

        // Malformed required pool address still drops route 2; valid routes 0 and 1 survive.
        assert_eq!(q_ann.routes.len(), 2);
        assert_eq!(q_leg.routes.len(), 2);

        // Route 0 hop 0 annotations
        let r0h0 = &q_ann.routes[0].hops[0];
        assert_eq!(r0h0.token_in, Some(usdc));
        assert_eq!(r0h0.token_out, Some(wmon));
        assert_eq!(r0h0.pools[0].dex, Some(parse_address(dex_a).unwrap()));
        assert_eq!(r0h0.pools[0].input_target, Some(parse_address(target_a).unwrap()));
        // Invalid optional string & wrong JSON type yield None while sibling pool survives.
        assert_eq!(r0h0.pools[1].dex, None);
        assert_eq!(r0h0.pools[1].input_target, None);

        // Route 1 hop 0 & hop 1 annotations (array/null/object yield None; valid siblings survive).
        let r1h0 = &q_ann.routes[1].hops[0];
        assert_eq!(r1h0.token_in, None);
        assert_eq!(r1h0.token_out, Some(mid));
        assert_eq!(r1h0.pools[0].dex, None);
        assert_eq!(r1h0.pools[0].input_target, None);
        let r1h1 = &q_ann.routes[1].hops[1];
        assert_eq!(r1h1.token_in, Some(mid));
        assert_eq!(r1h1.token_out, Some(wmon));
        assert_eq!(r1h1.pools[0].dex, Some(parse_address(dex_b).unwrap()));
        assert_eq!(r1h1.pools[0].input_target, Some(parse_address(target_b).unwrap()));

        // Legacy unannotated response yields None everywhere.
        for r in &q_leg.routes {
            for h in &r.hops {
                assert_eq!(h.token_in, None);
                assert_eq!(h.token_out, None);
                for p in &h.pools {
                    assert_eq!(p.dex, None);
                    assert_eq!(p.input_target, None);
                }
            }
        }

        // Exact invariance of lanes, gas, simulation_block, min_amount_out, baseline, and tx_data.
        let self_amm = [0xaa; 20];
        assert_eq!(
            extract_depth_lanes(&q_ann.routes, 6, self_amm),
            extract_depth_lanes(&q_leg.routes, 6, self_amm)
        );
        assert_eq!(
            estimate_signed_baseline_human(&q_ann.routes, 18, 1_000_000_000),
            estimate_signed_baseline_human(&q_leg.routes, 18, 1_000_000_000)
        );
        assert_eq!(q_ann.tx_gas, q_leg.tx_gas);
        assert_eq!(q_ann.execution_gas, q_leg.execution_gas);
        assert_eq!(q_ann.simulation_block, q_leg.simulation_block);
        assert_eq!(q_ann.min_amount_out_raw, q_leg.min_amount_out_raw);
        assert_eq!(q_ann.tx_data, q_leg.tx_data);
    }

    #[test]
    fn fetch_quote_preserves_structured_http_429_status_and_retry_after() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let body = r#"{"error":{"code":"busy","message":"rate limited"}}"#;
                let resp = format!(
                    "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 3\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });

            let client = MooseClient::with_timeout(
                format!("http://{addr}"),
                [0xd1; 20],
                143,
                Duration::from_secs(2),
            )
            .unwrap();
            let err = client
                .fetch_quote([0x75; 20], [0x3b; 20], 1_000_000, 50)
                .await
                .expect_err("HTTP 429 must return Err");
            let http_err = err
                .downcast_ref::<MooseQuoteHttpError>()
                .expect("HTTP 429 error must downcast to MooseQuoteHttpError");
            assert_eq!(http_err.status, 429);
            assert_eq!(http_err.retry_after, Some(Duration::from_secs(3)));
            let _ = srv.await;
        });
    }
}
