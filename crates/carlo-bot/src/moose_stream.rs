//! Moose Spot Indicative Depth Stream client (`POST /v1/depth/stream`).
//!
//! Subscribes up to 1,024 directed pairs on a single long-lived `application/x-ndjson` HTTP stream
//! (with `Accept-Encoding: gzip` response compression and optional `Content-Encoding: gzip` request
//! compression for large watchlists), keeping `/v1/quote` rate limits completely dedicated to
//! execution quotes.
//!
//! Protocol invariants enforced per Moose's Spot Trading API specification:
//! - Normalizes native MON (`0x0000...0000`) to WMON, rejects self-pairs, deduplicates directions,
//!   and caps subscriptions to 1,024 directions and 192 KiB encoded/decoded request bodies.
//! - Parses only complete newline-terminated JSON records (`depth`, `anchor`, `unavailable`,
//!   `snapshot_ready`, `reset`, `heartbeat`).
//! - Enforces 12-second independent direction expiry (`anchor.headTimeUnixMs + 12_000`, allowing at
//!   most 2 seconds of positive clock skew) and a 30-second stream silence timeout.
//! - Verifies `anchor.materialId` against the live book; on mismatch, EOF, malformed line, or
//!   silence timeout, fails closed (`Event::MooseDepthReset`) and reconnects with jittered
//!   exponential backoff honoring HTTP `Retry-After`.

use crate::moose::{
    MooseClient, MooseDepthAnchor, MooseDepthSnapshot, MooseDepthStreamMeta, MooseGasBand,
    MooseRoute, RawMooseRoute, extract_depth_lanes, parse_raw_routes, parse_u64_value,
    parse_u128_value,
};
use crate::protocol::{Event, MooseDepthAnchorUpdate};
use crate::runtime::EventSender;
use crate::signals::unix_now_ns;
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::wire::{format_address, parse_address};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{debug, info, warn};

/// Maximum distinct directed pairs accepted on a single `POST /v1/depth/stream` request.
pub const MOOSE_DEPTH_STREAM_MAX_PAIRS: usize = 1_024;
/// Maximum wire and decoded request body size accepted by `POST /v1/depth/stream` (192 KiB).
pub const MOOSE_DEPTH_STREAM_MAX_BODY_BYTES: usize = 192 * 1024;
/// Threshold above which request bodies are compressed with `Content-Encoding: gzip`.
const GZIP_REQUEST_THRESHOLD_BYTES: usize = 4_096;
/// Maximum single NDJSON line buffer size (4 MiB, matching Moose's relay frame ceiling).
const MOOSE_DEPTH_MAX_LINE_BYTES: usize = 4 * 1024 * 1024;
/// Consumed prefix threshold before compacting the NDJSON receive buffer.
const MOOSE_DEPTH_BUFFER_COMPACT_BYTES: usize = 64 * 1024;
/// Moose independent consumer expiry horizon (`anchor.headTimeUnixMs + 12_000`).
pub const MOOSE_DEPTH_LIFETIME_MS: u64 = 12_000;
/// Maximum positive clock skew tolerated on `anchor.headTimeUnixMs` (2 seconds).
pub const MOOSE_DEPTH_MAX_FUTURE_SKEW_MS: u64 = 2_000;
/// Maximum stream silence before failing closed and reconnecting (heartbeats arrive every 10s).
pub const MOOSE_DEPTH_SILENCE_TIMEOUT: Duration = Duration::from_secs(30);

/// Checks whether a Moose depth anchor timestamp is fresh under Moose's 12-second lifetime and
/// 2-second positive clock-skew rules.
#[inline]
pub fn is_anchor_fresh_unix_ms(head_time_unix_ms: u64, now_unix_ms: u64) -> bool {
    if head_time_unix_ms == 0 || now_unix_ms == 0 {
        return false;
    }
    let age_ms = (now_unix_ms as i128) - (head_time_unix_ms as i128);
    age_ms >= -(MOOSE_DEPTH_MAX_FUTURE_SKEW_MS as i128)
        && age_ms < (MOOSE_DEPTH_LIFETIME_MS as i128)
}

/// Normalizes (`0x0000...0000` -> `wmon`), deduplicates (preserving order), and validates a list
/// of directed pairs for `POST /v1/depth/stream` (`1..=1024`, no self-pairs).
pub fn normalize_depth_stream_pairs(
    pairs: &[([u8; 20], [u8; 20])],
    wmon: [u8; 20],
) -> Result<Vec<([u8; 20], [u8; 20])>> {
    if pairs.is_empty() {
        bail!("Moose depth stream requires at least 1 directed pair");
    }
    let mut out = Vec::with_capacity(pairs.len().min(MOOSE_DEPTH_STREAM_MAX_PAIRS));
    let mut seen = HashSet::with_capacity(pairs.len().min(MOOSE_DEPTH_STREAM_MAX_PAIRS));
    for &(raw_in, raw_out) in pairs {
        let norm_in = if raw_in == [0u8; 20] {
            if wmon == [0u8; 20] {
                bail!("cannot normalize native MON (0x0) without a non-zero WMON address");
            }
            wmon
        } else {
            raw_in
        };
        let norm_out = if raw_out == [0u8; 20] {
            if wmon == [0u8; 20] {
                bail!("cannot normalize native MON (0x0) without a non-zero WMON address");
            }
            wmon
        } else {
            raw_out
        };
        if norm_in == norm_out {
            bail!(
                "Moose depth stream rejects self-pair ({}, {}) after MON->WMON normalization",
                format_address(&norm_in),
                format_address(&norm_out)
            );
        }
        if seen.insert((norm_in, norm_out)) {
            if out.len() >= MOOSE_DEPTH_STREAM_MAX_PAIRS {
                bail!(
                    "Moose depth stream exceeds maximum {} unique normalized directions",
                    MOOSE_DEPTH_STREAM_MAX_PAIRS
                );
            }
            out.push((norm_in, norm_out));
        }
    }
    Ok(out)
}

/// Full indicative route book delivered by a `kind: "depth"` NDJSON event.
#[derive(Clone, Debug)]
pub struct MooseDepthBook {
    pub routes_hash: [u8; 32],
    pub max_input_raw: u128,
    pub gas_bands: Vec<MooseGasBand>,
    pub routes: Vec<MooseRoute>,
}

/// Typed NDJSON event emitted by `POST /v1/depth/stream`.
#[derive(Clone, Debug)]
pub enum MooseDepthStreamEvent {
    Depth {
        pair: ([u8; 20], [u8; 20]),
        material_id: [u8; 32],
        anchor: MooseDepthAnchor,
        book: MooseDepthBook,
    },
    Anchor {
        pair: ([u8; 20], [u8; 20]),
        material_id: [u8; 32],
        anchor: MooseDepthAnchor,
    },
    Unavailable {
        pair: ([u8; 20], [u8; 20]),
    },
    SnapshotReady,
    Reset,
    Heartbeat,
}

/// Categorized error opening `POST /v1/depth/stream`.
#[derive(Debug)]
pub enum MooseDepthStreamOpenError {
    /// Non-retryable client request error (`400` or `413` or local validation failure).
    InvalidRequest(String),
    /// Retryable overload or upstream unavailability (`429`, `503`, `5xx`) with optional `Retry-After`.
    Retryable {
        status: u16,
        retry_after: Option<Duration>,
        body: String,
    },
    /// Transport, timeout, or unexpected content-type failure.
    Transport(anyhow::Error),
}

impl std::fmt::Display for MooseDepthStreamOpenError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidRequest(msg) => write!(f, "invalid depth stream request: {msg}"),
            Self::Retryable {
                status,
                retry_after,
                body,
            } => write!(
                f,
                "retryable depth stream HTTP {status} (retry_after={retry_after:?}): {body}"
            ),
            Self::Transport(err) => write!(f, "depth stream transport error: {err}"),
        }
    }
}

impl std::error::Error for MooseDepthStreamOpenError {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DepthStreamRequestBody {
    pairs: Vec<DepthDirectionWire>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DepthDirectionWire {
    token_in: String,
    token_out: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDepthPair<'a> {
    #[serde(borrow)]
    token_in: Cow<'a, str>,
    #[serde(borrow)]
    token_out: Cow<'a, str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDepthAnchor<'a> {
    block_number: u64,
    #[serde(borrow)]
    block_hash: Cow<'a, str>,
    head_time_unix_ms: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDepthGasBand {
    max_input: Value,
    gas_limit: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawDepthEvent<'a> {
    #[serde(borrow)]
    kind: Cow<'a, str>,
    #[serde(default, borrow)]
    pair: Option<RawDepthPair<'a>>,
    #[serde(default, borrow)]
    material_id: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    anchor: Option<RawDepthAnchor<'a>>,
    #[serde(default, borrow)]
    routes_hash: Option<Cow<'a, str>>,
    #[serde(default)]
    max_input: Option<Value>,
    #[serde(default)]
    gas_bands: Option<Vec<RawDepthGasBand>>,
    #[serde(default)]
    routes: Option<Vec<RawMooseRoute>>,
}

/// Active streaming reader over one `POST /v1/depth/stream` `application/x-ndjson` HTTP response.
pub struct MooseDepthStream {
    resp: reqwest::Response,
    subscribed_pairs: Vec<([u8; 20], [u8; 20])>,
    buf: Vec<u8>,
    read_pos: usize,
    scan_pos: usize,
    silence_timeout: Duration,
}

impl MooseDepthStream {
    /// Returns the normalized, deduplicated directed pairs subscribed on this stream.
    #[inline]
    pub fn subscribed_pairs(&self) -> &[([u8; 20], [u8; 20])] {
        &self.subscribed_pairs
    }

    #[inline]
    fn compact_buf(&mut self) {
        if self.read_pos >= self.buf.len() {
            self.buf.clear();
            self.read_pos = 0;
            self.scan_pos = 0;
        } else if self.read_pos > 0 {
            self.buf.drain(..self.read_pos);
            self.scan_pos = self.scan_pos.saturating_sub(self.read_pos);
            self.read_pos = 0;
        }
    }

    /// Reads and parses the next complete newline-terminated [`MooseDepthStreamEvent`].
    ///
    /// Returns `Ok(None)` on clean EOF, or `Err` on silence timeout (>30s by default), transport
    /// error, oversized line (>4 MiB), truncated trailing bytes, or malformed/unknown JSON event.
    pub async fn next_event(&mut self) -> Result<Option<MooseDepthStreamEvent>> {
        loop {
            if let Some(rel_nl) = self.buf[self.scan_pos..].iter().position(|&b| b == b'\n') {
                let nl_idx = self.scan_pos + rel_nl;
                let line_start = self.read_pos;
                let line_end = if nl_idx > line_start && self.buf[nl_idx - 1] == b'\r' {
                    nl_idx - 1
                } else {
                    nl_idx
                };
                let parsed = parse_depth_stream_line(&self.buf[line_start..line_end]);
                self.read_pos = nl_idx + 1;
                self.scan_pos = self.read_pos;
                if self.read_pos >= self.buf.len()
                    || self.read_pos >= MOOSE_DEPTH_BUFFER_COMPACT_BYTES
                {
                    self.compact_buf();
                }
                return Ok(Some(parsed?));
            }
            self.scan_pos = self.buf.len();

            let next_chunk = tokio::time::timeout(self.silence_timeout, self.resp.chunk())
                .await
                .map_err(|_| {
                    anyhow!(
                        "Moose depth stream silent for >{}ms without event or heartbeat",
                        self.silence_timeout.as_millis()
                    )
                })?
                .context("Moose depth stream chunk read failed")?;

            match next_chunk {
                Some(chunk) => {
                    let unread_len = self.buf.len().saturating_sub(self.read_pos);
                    if unread_len.saturating_add(chunk.len()) > MOOSE_DEPTH_MAX_LINE_BYTES {
                        bail!(
                            "Moose depth stream single line exceeded {} bytes",
                            MOOSE_DEPTH_MAX_LINE_BYTES
                        );
                    }
                    if self.read_pos > 0
                        && self.buf.len().saturating_add(chunk.len()) > MOOSE_DEPTH_MAX_LINE_BYTES
                    {
                        self.compact_buf();
                    }
                    self.buf.extend_from_slice(&chunk);
                }
                None => {
                    if self.buf[self.read_pos..]
                        .iter()
                        .any(|b| !b.is_ascii_whitespace())
                    {
                        bail!("Moose depth stream closed with truncated trailing JSON line");
                    }
                    return Ok(None);
                }
            }
        }
    }
}

impl MooseClient {
    /// Opens a live `POST /v1/depth/stream` NDJSON subscription for 1..=1,024 directed pairs.
    ///
    /// Native MON (`0x0000...0000`) is normalized to `wmon` (or `wrappedNative` from `/v1/config`).
    /// Large request bodies (>4 KiB) are automatically gzip-compressed (`Content-Encoding: gzip`),
    /// and responses request gzip transport (`Accept-Encoding: gzip`) via `reqwest`.
    pub async fn open_depth_stream(
        &self,
        pairs: &[([u8; 20], [u8; 20])],
        wmon: [u8; 20],
    ) -> std::result::Result<MooseDepthStream, MooseDepthStreamOpenError> {
        self.open_depth_stream_with_timeouts(
            pairs,
            wmon,
            self.header_timeout(),
            MOOSE_DEPTH_SILENCE_TIMEOUT,
        )
        .await
    }

    /// Opens a `POST /v1/depth/stream` subscription with explicit header and silence timeouts.
    pub async fn open_depth_stream_with_timeouts(
        &self,
        pairs: &[([u8; 20], [u8; 20])],
        wmon: [u8; 20],
        header_timeout: Duration,
        silence_timeout: Duration,
    ) -> std::result::Result<MooseDepthStream, MooseDepthStreamOpenError> {
        let effective_wmon = if wmon != [0u8; 20] {
            wmon
        } else {
            self.wrapped_native().unwrap_or([0u8; 20])
        };
        let normalized = normalize_depth_stream_pairs(pairs, effective_wmon)
            .map_err(|e| MooseDepthStreamOpenError::InvalidRequest(e.to_string()))?;

        let (body_bytes, gzipped) = encode_depth_stream_request(&normalized)
            .map_err(|e| MooseDepthStreamOpenError::InvalidRequest(e.to_string()))?;

        let url = format!("{}/v1/depth/stream", self.base_url());
        let mut req = self
            .stream_http()
            .post(&url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/x-ndjson");
        if gzipped {
            req = req.header(reqwest::header::CONTENT_ENCODING, "gzip");
        }
        let resp = tokio::time::timeout(header_timeout, req.body(body_bytes).send())
            .await
            .map_err(|_| {
                MooseDepthStreamOpenError::Transport(anyhow!(
                    "Moose POST {url} timed out waiting for response headers after {}ms",
                    header_timeout.as_millis()
                ))
            })?
            .with_context(|| format!("Moose POST {url} transport error"))
            .map_err(MooseDepthStreamOpenError::Transport)?;

        let status = resp.status();
        if status.is_success() {
            let ct_ok = resp
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .is_some_and(|ct| ct.to_ascii_lowercase().contains("application/x-ndjson"));
            if !ct_ok {
                return Err(MooseDepthStreamOpenError::Transport(anyhow!(
                    "Moose POST {url} returned unexpected Content-Type: {:?}",
                    resp.headers().get(reqwest::header::CONTENT_TYPE)
                )));
            }
            return Ok(MooseDepthStream {
                resp,
                subscribed_pairs: normalized,
                buf: Vec::with_capacity(16 * 1024),
                read_pos: 0,
                scan_pos: 0,
                silence_timeout,
            });
        }

        let retry_after = parse_retry_after_header(resp.headers());
        let body = tokio::time::timeout(Duration::from_secs(2), resp.text())
            .await
            .ok()
            .and_then(Result::ok)
            .unwrap_or_default();
        let code = status.as_u16();
        if code == 400 || code == 413 {
            Err(MooseDepthStreamOpenError::InvalidRequest(format!(
                "HTTP {code}: {body}"
            )))
        } else {
            Err(MooseDepthStreamOpenError::Retryable {
                status: code,
                retry_after,
                body,
            })
        }
    }
}

fn encode_depth_stream_request(pairs: &[([u8; 20], [u8; 20])]) -> Result<(Vec<u8>, bool)> {
    let payload = DepthStreamRequestBody {
        pairs: pairs
            .iter()
            .map(|(ti, to)| DepthDirectionWire {
                token_in: format_address(ti),
                token_out: format_address(to),
            })
            .collect(),
    };
    let json_bytes = serde_json::to_vec(&payload)?;
    if json_bytes.len() > MOOSE_DEPTH_STREAM_MAX_BODY_BYTES {
        bail!(
            "depth stream JSON body {} bytes exceeds {} byte limit",
            json_bytes.len(),
            MOOSE_DEPTH_STREAM_MAX_BODY_BYTES
        );
    }
    if json_bytes.len() > GZIP_REQUEST_THRESHOLD_BYTES {
        let mut enc = GzEncoder::new(Vec::with_capacity(json_bytes.len() / 3), Compression::fast());
        enc.write_all(&json_bytes)?;
        let gz = enc.finish()?;
        if gz.len() < json_bytes.len() && gz.len() <= MOOSE_DEPTH_STREAM_MAX_BODY_BYTES {
            return Ok((gz, true));
        }
    }
    Ok((json_bytes, false))
}

pub(crate) fn parse_retry_after_header(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let raw = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?.trim();
    let secs: u64 = raw.parse().ok()?;
    Some(Duration::from_secs(secs.clamp(1, 60)))
}

fn parse_hash32(s: &str) -> Result<[u8; 32]> {
    let clean = s
        .trim()
        .strip_prefix("0x")
        .or_else(|| s.trim().strip_prefix("0X"))
        .unwrap_or(s.trim());
    if clean.len() != 64 {
        bail!("invalid 32-byte hex hash length: {}", clean.len());
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(clean, &mut out)?;
    Ok(out)
}

fn parse_pair(raw: Option<RawDepthPair<'_>>) -> Result<([u8; 20], [u8; 20])> {
    let p = raw.ok_or_else(|| anyhow!("missing pair field in Moose depth event"))?;
    Ok((parse_address(&p.token_in)?, parse_address(&p.token_out)?))
}

fn parse_anchor(raw: Option<RawDepthAnchor<'_>>) -> Result<MooseDepthAnchor> {
    let a = raw.ok_or_else(|| anyhow!("missing anchor field in Moose depth event"))?;
    let block_hash = parse_hash32(&a.block_hash)?;
    if a.head_time_unix_ms == 0 {
        bail!("Moose depth anchor headTimeUnixMs must be positive");
    }
    Ok(MooseDepthAnchor {
        block_number: a.block_number,
        block_hash,
        head_time_unix_ms: a.head_time_unix_ms,
    })
}

/// Parses one complete NDJSON line emitted by `POST /v1/depth/stream`.
pub fn parse_depth_stream_line(line: &[u8]) -> Result<MooseDepthStreamEvent> {
    let raw: RawDepthEvent<'_> =
        serde_json::from_slice(line).context("failed decoding Moose depth stream JSON line")?;
    match raw.kind.as_ref() {
        "heartbeat" => Ok(MooseDepthStreamEvent::Heartbeat),
        "snapshot_ready" => Ok(MooseDepthStreamEvent::SnapshotReady),
        "reset" => Ok(MooseDepthStreamEvent::Reset),
        "unavailable" => Ok(MooseDepthStreamEvent::Unavailable {
            pair: parse_pair(raw.pair)?,
        }),
        "anchor" => {
            let pair = parse_pair(raw.pair)?;
            let material_id = parse_hash32(
                raw.material_id
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing materialId in Moose anchor event"))?,
            )?;
            if material_id == [0u8; 32] {
                bail!("zero materialId in Moose anchor event");
            }
            let anchor = parse_anchor(raw.anchor)?;
            Ok(MooseDepthStreamEvent::Anchor {
                pair,
                material_id,
                anchor,
            })
        }
        "depth" => {
            let pair = parse_pair(raw.pair)?;
            let material_id = parse_hash32(
                raw.material_id
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing materialId in Moose depth event"))?,
            )?;
            if material_id == [0u8; 32] {
                bail!("zero materialId in Moose depth event");
            }
            let anchor = parse_anchor(raw.anchor)?;
            let routes_hash = parse_hash32(
                raw.routes_hash
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing routesHash in Moose depth event"))?,
            )?;
            let max_input_raw = parse_u128_value(
                raw.max_input
                    .as_ref()
                    .ok_or_else(|| anyhow!("missing maxInput in Moose depth event"))?,
            )?;
            let raw_bands = raw
                .gas_bands
                .ok_or_else(|| anyhow!("missing gasBands in Moose depth event"))?;
            if raw_bands.is_empty() {
                bail!("empty gasBands in Moose depth event");
            }
            let mut gas_bands = Vec::with_capacity(raw_bands.len());
            for b in raw_bands {
                let max_in = parse_u128_value(&b.max_input)?;
                let gas_limit = parse_u64_value(&b.gas_limit)?;
                if gas_limit == 0 {
                    bail!("zero gasLimit in Moose depth gasBand");
                }
                gas_bands.push(MooseGasBand {
                    max_input_raw: max_in,
                    gas_limit,
                });
            }
            let raw_routes = raw
                .routes
                .ok_or_else(|| anyhow!("missing routes in Moose depth event"))?;
            if raw_routes.is_empty() {
                bail!("empty routes in Moose depth event");
            }
            let routes = parse_raw_routes(raw_routes)?;
            Ok(MooseDepthStreamEvent::Depth {
                pair,
                material_id,
                anchor,
                book: MooseDepthBook {
                    routes_hash,
                    max_input_raw,
                    gas_bands,
                    routes,
                },
            })
        }
        other => bail!("unknown Moose depth stream event kind: {other:?}"),
    }
}

/// Configuration for the managed background [`spawn_moose_depth_stream`] supervisor.
#[derive(Clone, Debug)]
pub struct MooseDepthStreamConfig {
    /// Directed pairs to stream on one connection (normalized, deduplicated, up to 1,024).
    pub pairs: Vec<([u8; 20], [u8; 20])>,
    /// Wrapped native token address (WMON) used to normalize `0x0000...0000`.
    pub wmon: [u8; 20],
    /// Operator's own `PropAMM` address excluded from external depth lane extraction.
    pub exclude_pool: [u8; 20],
    /// Known token decimals keyed by address (missing tokens fall back to `route.curve.input_scale`).
    pub token_decimals: HashMap<[u8; 20], u8>,
    /// Optional indicative input amount per pair used to select `est_execution_gas` from `gasBands`.
    pub probe_raw_by_pair: HashMap<([u8; 20], [u8; 20]), u128>,
    /// Fallback `est_tx_gas` when constructing `MooseDepthSnapshot`.
    pub fallback_tx_gas: u64,
    /// Fallback `est_execution_gas` when no gas band is available.
    pub fallback_exec_gas: u64,
    /// Stream silence deadline before fail-closed reset & reconnect (default: 30s).
    pub silence_timeout: Duration,
    /// Initial reconnect backoff (default: 250ms).
    pub initial_backoff: Duration,
    /// Maximum reconnect backoff (default: 10s).
    pub max_backoff: Duration,
    /// Verify `GET /v1/config` before opening the depth stream if not yet verified (default: true).
    pub verify_config_before_connect: bool,
}

impl Default for MooseDepthStreamConfig {
    fn default() -> Self {
        Self {
            pairs: Vec::new(),
            wmon: [0u8; 20],
            exclude_pool: [0u8; 20],
            token_decimals: HashMap::new(),
            probe_raw_by_pair: HashMap::new(),
            fallback_tx_gas: 1_500_000,
            fallback_exec_gas: 900_000,
            silence_timeout: MOOSE_DEPTH_SILENCE_TIMEOUT,
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_secs(10),
            verify_config_before_connect: true,
        }
    }
}

#[derive(Clone, Debug)]
struct TrackedStreamBook {
    material_id: [u8; 32],
    /// Whether this book is currently live in Core. Locally excluded (e.g. own-`PropAMM`-only)
    /// books have `cached_depth: None` and stay unavailable; transiently stale-anchor books retain
    /// `cached_depth: Some(...)` so a subsequent fresh `Anchor` for the same `material_id` can
    /// restore usable depth without waiting for a full book change or reconnect.
    has_usable_depth: bool,
    cached_depth: Option<Arc<MooseDepthSnapshot>>,
}

enum PendingDepthOp {
    Depth {
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    },
    Anchor(MooseDepthAnchorUpdate),
    Unavailable,
}

#[derive(Default)]
struct MooseDepthMailboxInner {
    reset: bool,
    pending: HashMap<([u8; 20], [u8; 20]), PendingDepthOp>,
}

/// Bounded, latest-state coalescing mailbox for Moose depth stream updates.
///
/// Stores at most one pending authoritative state per subscribed direction (bounded by
/// [`MOOSE_DEPTH_STREAM_MAX_PAIRS`]):
/// - Newer `depth` books replace superseded pending books or anchors for the same direction.
/// - Matching `anchor` updates refresh a pending `depth` book in place (preserving `book_block`).
/// - `unavailable` withdrawals immediately replace any pending book or anchor for that direction
///   and drain ahead of new books so withdrawals never queue behind obsolete depth waves.
/// - `reset` clears all pre-reset pending updates while preserving `Reset`-before-new-snapshot order.
#[derive(Clone, Default)]
pub struct MooseDepthMailbox {
    inner: Arc<Mutex<MooseDepthMailboxInner>>,
}

impl MooseDepthMailbox {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if any coalesced depth events are waiting to be drained.
    #[inline]
    pub fn has_pending(&self) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.reset || !inner.pending.is_empty()
    }

    /// Coalesces a full `depth` book for `pair`. Returns `true` when transitioning empty -> non-empty.
    pub fn push_depth(
        &self,
        pair: ([u8; 20], [u8; 20]),
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    ) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let was_empty = !inner.reset && inner.pending.is_empty();
        inner
            .pending
            .insert(pair, PendingDepthOp::Depth { epoch, depth });
        was_empty
    }

    /// Coalesces an `anchor` refresh for `upd.pair`. If a matching pending `depth` book is already
    /// queued, updates its anchor metadata in place without cloning; otherwise replaces the pending
    /// op with the latest anchor. Returns `true` when transitioning empty -> non-empty.
    pub fn push_anchor(&self, upd: MooseDepthAnchorUpdate) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let was_empty = !inner.reset && inner.pending.is_empty();
        match inner.pending.get_mut(&upd.pair) {
            Some(PendingDepthOp::Depth { depth, .. })
                if depth
                    .stream
                    .as_ref()
                    .is_some_and(|s| s.material_id == upd.material_id) =>
            {
                let snap_mut = Arc::make_mut(depth);
                snap_mut.simulation_block = upd.block_number;
                if let Some(meta) = snap_mut.stream.as_mut() {
                    meta.anchor_block_hash = upd.block_hash;
                    meta.anchor_head_time_unix_ms = upd.head_time_unix_ms;
                }
            }
            _ => {
                inner.pending.insert(upd.pair, PendingDepthOp::Anchor(upd));
            }
        }
        was_empty
    }

    /// Coalesces an `unavailable` withdrawal for `pair`, immediately superseding any pending book
    /// or anchor. Returns `true` when transitioning empty -> non-empty.
    pub fn push_unavailable(&self, pair: ([u8; 20], [u8; 20])) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let was_empty = !inner.reset && inner.pending.is_empty();
        inner.pending.insert(pair, PendingDepthOp::Unavailable);
        was_empty
    }

    /// Records a fail-closed stream `reset`, discarding all obsolete pre-reset pending entries.
    /// Returns `true` when transitioning empty -> non-empty.
    pub fn push_reset(&self) -> bool {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let was_empty = !inner.reset && inner.pending.is_empty();
        inner.reset = true;
        inner.pending.clear();
        was_empty
    }

    /// Drains all coalesced pending depth events into `out` (reset first, then withdrawals, then
    /// anchors/books). Returns the number of events appended.
    pub fn drain_into(&self, out: &mut Vec<Event>) -> usize {
        let start_len = out.len();
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if !inner.reset && inner.pending.is_empty() {
            return 0;
        }
        if std::mem::replace(&mut inner.reset, false) {
            out.push(Event::MooseDepthReset);
        }
        let body_start = out.len();
        out.reserve(inner.pending.len());
        for (pair, op) in inner.pending.drain() {
            match op {
                PendingDepthOp::Unavailable => out.push(Event::MooseDepthUnavailable { pair }),
                PendingDepthOp::Anchor(upd) => out.push(Event::MooseDepthAnchorUpdated(upd)),
                PendingDepthOp::Depth { epoch, depth } => {
                    out.push(Event::MooseDepthUpdated { pair, epoch, depth })
                }
            }
        }
        drop(inner);

        // Partition withdrawals ahead of anchors/books in O(N) with zero extra allocations so
        // withdrawn markets are invalidated before any new books in the same wave trigger sizing.
        let mut next_unavail = body_start;
        for i in body_start..out.len() {
            if matches!(out[i], Event::MooseDepthUnavailable { .. }) {
                out.swap(next_unavail, i);
                next_unavail += 1;
            }
        }
        out.len() - start_len
    }
}

enum DepthEventSink {
    Channel(EventSender),
    Mailbox {
        mailbox: MooseDepthMailbox,
        wake_tx: EventSender,
    },
}

impl DepthEventSink {
    #[inline]
    fn emit_depth(
        &self,
        pair: ([u8; 20], [u8; 20]),
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    ) {
        match self {
            Self::Channel(tx) => {
                let _ = tx.send(Event::MooseDepthUpdated { pair, epoch, depth });
            }
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_depth(pair, epoch, depth) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
            }
        }
    }

    #[inline]
    fn emit_anchor(&self, upd: MooseDepthAnchorUpdate) {
        match self {
            Self::Channel(tx) => {
                let _ = tx.send(Event::MooseDepthAnchorUpdated(upd));
            }
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_anchor(upd) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
            }
        }
    }

    #[inline]
    fn emit_unavailable(&self, pair: ([u8; 20], [u8; 20])) {
        match self {
            Self::Channel(tx) => {
                let _ = tx.send(Event::MooseDepthUnavailable { pair });
            }
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_unavailable(pair) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
            }
        }
    }

    #[inline]
    fn emit_reset(&self) {
        match self {
            Self::Channel(tx) => {
                let _ = tx.send(Event::MooseDepthReset);
            }
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_reset() {
                    let _ = wake_tx.try_send(Event::Wake);
                }
            }
        }
    }
}

/// Spawns a resilient, zero-polling background task maintaining one `POST /v1/depth/stream`
/// subscription and streaming `Event::MooseDepthUpdated`, `Event::MooseDepthAnchorUpdated`,
/// `Event::MooseDepthUnavailable`, and `Event::MooseDepthReset` directly into `event_tx`.
pub fn spawn_moose_depth_stream(
    client: MooseClient,
    cfg: MooseDepthStreamConfig,
    event_tx: EventSender,
    shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    spawn_moose_depth_stream_with_sink(client, cfg, DepthEventSink::Channel(event_tx), shutdown)
}

/// Spawns the `POST /v1/depth/stream` supervisor writing into a bounded, non-blocking
/// [`MooseDepthMailbox`] and waking Core via non-blocking `Event::Wake` notifications.
pub fn spawn_moose_depth_stream_into_mailbox(
    client: MooseClient,
    cfg: MooseDepthStreamConfig,
    mailbox: MooseDepthMailbox,
    wake_tx: EventSender,
    shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    spawn_moose_depth_stream_with_sink(
        client,
        cfg,
        DepthEventSink::Mailbox { mailbox, wake_tx },
        shutdown,
    )
}

fn spawn_moose_depth_stream_with_sink(
    client: MooseClient,
    cfg: MooseDepthStreamConfig,
    sink: DepthEventSink,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let initial_backoff = cfg.initial_backoff.max(Duration::from_millis(25));
        let max_backoff = cfg.max_backoff.max(initial_backoff);
        let mut backoff = initial_backoff;
        let mut live_materials: HashMap<([u8; 20], [u8; 20]), TrackedStreamBook> = HashMap::new();
        let mut published_any = false;

        loop {
            if *shutdown.borrow() {
                break;
            }

            if cfg.verify_config_before_connect && !client.is_config_verified() {
                let verify_res = tokio::select! {
                    _ = wait_shutdown(&mut shutdown) => break,
                    res = client.verify_config() => res,
                };
                if let Err(err) = verify_res {
                    warn!(
                        error = %err,
                        retry_in_ms = backoff.as_millis() as u64,
                        "Moose /v1/config verification failed before opening depth stream"
                    );
                    if sleep_or_shutdown(&mut shutdown, jittered_delay(backoff)).await {
                        break;
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    continue;
                }
            }

            let open_res = tokio::select! {
                _ = wait_shutdown(&mut shutdown) => break,
                res = client.open_depth_stream_with_timeouts(
                    &cfg.pairs,
                    cfg.wmon,
                    client.header_timeout(),
                    cfg.silence_timeout,
                ) => res,
            };

            let mut stream = match open_res {
                Ok(s) => s,
                Err(err) => {
                    let retry_after = match &err {
                        MooseDepthStreamOpenError::Retryable { retry_after, .. } => *retry_after,
                        MooseDepthStreamOpenError::InvalidRequest(_) => {
                            // Never spin tightly on non-retryable 400/413 configuration errors.
                            Some(max_backoff)
                        }
                        MooseDepthStreamOpenError::Transport(_) => None,
                    };
                    let wait = jittered_delay(retry_after.map_or(backoff, |ra| backoff.max(ra)));
                    warn!(
                        error = %err,
                        retry_in_ms = wait.as_millis() as u64,
                        pairs = cfg.pairs.len(),
                        "failed opening Moose depth stream; retrying with backoff"
                    );
                    if sleep_or_shutdown(&mut shutdown, wait).await {
                        break;
                    }
                    backoff = (backoff * 2).min(max_backoff);
                    continue;
                }
            };

            let subscribed_len = stream.subscribed_pairs().len();
            let pair_to_idx: HashMap<([u8; 20], [u8; 20]), usize> = stream
                .subscribed_pairs()
                .iter()
                .enumerate()
                .map(|(idx, &pair)| (pair, idx))
                .collect();
            let mut seen_in_snapshot = vec![false; subscribed_len];
            let mut seen_count = 0usize;

            info!(
                url = %client.base_url(),
                pairs = subscribed_len,
                "connected to Moose /v1/depth/stream"
            );
            let connected_at = Instant::now();
            let mut snapshot_ready = false;

            let disconnect_reason: Option<String> = loop {
                let next = tokio::select! {
                    _ = wait_shutdown(&mut shutdown) => break None,
                    ev = stream.next_event() => ev,
                };

                match next {
                    Ok(Some(MooseDepthStreamEvent::Heartbeat)) => {
                        if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                            backoff = initial_backoff;
                        }
                    }
                    Ok(Some(MooseDepthStreamEvent::SnapshotReady)) => {
                        if !snapshot_ready && seen_count != subscribed_len {
                            break Some(format!(
                                "incomplete initial Moose depth snapshot: received {seen_count}/{subscribed_len} directions before snapshot_ready"
                            ));
                        }
                        snapshot_ready = true;
                        debug!(
                            live_pairs = live_materials.len(),
                            subscribed_pairs = subscribed_len,
                            "Moose depth stream snapshot ready"
                        );
                    }
                    Ok(Some(MooseDepthStreamEvent::Reset)) => {
                        snapshot_ready = false;
                        seen_in_snapshot.fill(false);
                        seen_count = 0;
                        live_materials.clear();
                        if published_any {
                            sink.emit_reset();
                            published_any = false;
                        }
                    }
                    Ok(Some(MooseDepthStreamEvent::Unavailable { pair })) => {
                        let Some(&idx) = pair_to_idx.get(&pair) else {
                            break Some(format!(
                                "unsolicited unavailable direction {}->{} on Moose depth stream",
                                format_address(&pair.0),
                                format_address(&pair.1)
                            ));
                        };
                        if !snapshot_ready {
                            if seen_in_snapshot[idx] {
                                break Some(format!(
                                    "duplicate initial snapshot direction {}->{} before snapshot_ready",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            seen_in_snapshot[idx] = true;
                            seen_count += 1;
                        }
                        live_materials.remove(&pair);
                        sink.emit_unavailable(pair);
                    }
                    Ok(Some(MooseDepthStreamEvent::Depth {
                        pair,
                        material_id,
                        anchor,
                        book,
                    })) => {
                        let Some(&idx) = pair_to_idx.get(&pair) else {
                            break Some(format!(
                                "unsolicited depth direction {}->{} on Moose depth stream",
                                format_address(&pair.0),
                                format_address(&pair.1)
                            ));
                        };
                        if !snapshot_ready {
                            if seen_in_snapshot[idx] {
                                break Some(format!(
                                    "duplicate initial snapshot direction {}->{} before snapshot_ready",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            seen_in_snapshot[idx] = true;
                            seen_count += 1;
                        }
                        let in_dec = resolve_token_in_decimals(
                            pair.0,
                            &cfg.token_decimals,
                            &book.routes,
                        );
                        let lanes = extract_depth_lanes(&book.routes, in_dec, cfg.exclude_pool);
                        if lanes.is_empty() {
                            // All liquidity on this direction was locally excluded (e.g. own
                            // PropAMM only). Preserve Moose's wire `material_id` so valid anchors
                            // for this market are silently consumed instead of resetting the whole
                            // 1,024-pair stream.
                            live_materials.insert(
                                pair,
                                TrackedStreamBook {
                                    material_id,
                                    has_usable_depth: false,
                                    cached_depth: None,
                                },
                            );
                            sink.emit_unavailable(pair);
                            continue;
                        }
                        let probe_raw = cfg
                            .probe_raw_by_pair
                            .get(&pair)
                            .copied()
                            .unwrap_or(0)
                            .min(book.max_input_raw);
                        let est_exec = book
                            .gas_bands
                            .iter()
                            .find(|b| b.max_input_raw >= probe_raw)
                            .or_else(|| book.gas_bands.last())
                            .map(|b| b.gas_limit)
                            .filter(|&g| g > 0)
                            .unwrap_or(cfg.fallback_exec_gas);
                        let est_tx = cfg.fallback_tx_gas.max(est_exec);
                        let depth = Arc::new(MooseDepthSnapshot {
                            lanes,
                            routes: book.routes,
                            simulation_block: anchor.block_number,
                            est_tx_gas: est_tx,
                            est_execution_gas: est_exec,
                            stream: Some(MooseDepthStreamMeta {
                                material_id,
                                routes_hash: book.routes_hash,
                                anchor_block_hash: anchor.block_hash,
                                anchor_head_time_unix_ms: anchor.head_time_unix_ms,
                                book_block: anchor.block_number,
                                max_input_raw: book.max_input_raw,
                                gas_bands: book.gas_bands,
                            }),
                        });
                        let now_ms = unix_now_ns() / 1_000_000;
                        if !is_anchor_fresh_unix_ms(anchor.head_time_unix_ms, now_ms) {
                            // Retain the wire `material_id` + parsed depth so a subsequent fresh
                            // anchor for the same `material_id` restores usability cleanly.
                            live_materials.insert(
                                pair,
                                TrackedStreamBook {
                                    material_id,
                                    has_usable_depth: false,
                                    cached_depth: Some(depth),
                                },
                            );
                            sink.emit_unavailable(pair);
                            continue;
                        }
                        live_materials.insert(
                            pair,
                            TrackedStreamBook {
                                material_id,
                                has_usable_depth: true,
                                cached_depth: Some(Arc::clone(&depth)),
                            },
                        );
                        published_any = true;
                        sink.emit_depth(pair, 0, depth);
                    }
                    Ok(Some(MooseDepthStreamEvent::Anchor {
                        pair,
                        material_id,
                        anchor,
                    })) => {
                        if !pair_to_idx.contains_key(&pair) {
                            break Some(format!(
                                "unsolicited anchor direction {}->{} on Moose depth stream",
                                format_address(&pair.0),
                                format_address(&pair.1)
                            ));
                        }
                        let Some(tracked) = live_materials.get_mut(&pair) else {
                            break Some(format!(
                                "anchor missing prior depth book for {}->{}; reopening for fresh snapshot",
                                format_address(&pair.0),
                                format_address(&pair.1)
                            ));
                        };
                        if tracked.material_id != material_id {
                            break Some(format!(
                                "anchor materialId mismatch for {}->{}; reopening for fresh snapshot",
                                format_address(&pair.0),
                                format_address(&pair.1)
                            ));
                        }
                        let now_ms = unix_now_ns() / 1_000_000;
                        if !is_anchor_fresh_unix_ms(anchor.head_time_unix_ms, now_ms) {
                            if tracked.has_usable_depth {
                                tracked.has_usable_depth = false;
                                sink.emit_unavailable(pair);
                            }
                            continue;
                        }
                        if !tracked.has_usable_depth {
                            if let Some(cached) = tracked.cached_depth.as_ref() {
                                let mut restored = (**cached).clone();
                                restored.simulation_block = anchor.block_number;
                                if let Some(meta) = restored.stream.as_mut() {
                                    meta.anchor_block_hash = anchor.block_hash;
                                    meta.anchor_head_time_unix_ms = anchor.head_time_unix_ms;
                                }
                                let restored = Arc::new(restored);
                                tracked.cached_depth = Some(Arc::clone(&restored));
                                tracked.has_usable_depth = true;
                                published_any = true;
                                sink.emit_depth(pair, 0, restored);
                            }
                            if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                                backoff = initial_backoff;
                            }
                            continue;
                        }
                        sink.emit_anchor(MooseDepthAnchorUpdate {
                            pair,
                            epoch: 0,
                            material_id,
                            block_number: anchor.block_number,
                            block_hash: anchor.block_hash,
                            head_time_unix_ms: anchor.head_time_unix_ms,
                        });
                        if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                            backoff = initial_backoff;
                        }
                    }
                    Ok(None) => {
                        break Some("stream closed by server (EOF)".to_owned());
                    }
                    Err(err) => {
                        break Some(err.to_string());
                    }
                }
            };

            if *shutdown.borrow() {
                break;
            }

            if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                backoff = initial_backoff;
            }
            live_materials.clear();
            if published_any {
                sink.emit_reset();
                published_any = false;
            }

            if let Some(reason) = disconnect_reason {
                let wait = jittered_delay(backoff);
                warn!(
                    reason = %reason,
                    retry_in_ms = wait.as_millis() as u64,
                    "Moose depth stream disconnected; cleared cached depth and reconnecting"
                );
                if sleep_or_shutdown(&mut shutdown, wait).await {
                    break;
                }
                backoff = (backoff * 2).min(max_backoff);
            }
        }
    })
}

fn resolve_token_in_decimals(
    token_in: [u8; 20],
    known: &HashMap<[u8; 20], u8>,
    routes: &[MooseRoute],
) -> u8 {
    if let Some(&dec) = known.get(&token_in) {
        return dec;
    }
    routes
        .first()
        .map(|r| r.curve.input_scale)
        .filter(|s| s.is_finite() && *s >= 1.0)
        .map(|s| s.log10().round().clamp(0.0, 36.0) as u8)
        .unwrap_or(18)
}

fn jittered_delay(base: Duration) -> Duration {
    let mut byte = [0u8; 1];
    let _ = getrandom::fill(&mut byte);
    // Add 0%..25% positive jitter to avoid synchronized reconnect bursts across instances.
    let extra_ms = ((base.as_millis() as u64) * u64::from(byte[0])) / 1_024;
    base + Duration::from_millis(extra_ms)
}

async fn wait_shutdown(shutdown: &mut watch::Receiver<bool>) {
    while !*shutdown.borrow() {
        if shutdown.changed().await.is_err() {
            return;
        }
    }
}

async fn sleep_or_shutdown(shutdown: &mut watch::Receiver<bool>, dur: Duration) -> bool {
    tokio::select! {
        _ = wait_shutdown(shutdown) => true,
        _ = tokio::time::sleep(dur) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime::event_channel;
    use flate2::read::GzDecoder;
    use std::io::Read;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const WMON: [u8; 20] = [0x3b; 20];
    const USDC: [u8; 20] = [0x75; 20];
    const WETH: [u8; 20] = [0xee; 20];
    const AGG: [u8; 20] = [0xd1; 20];

    fn now_ms() -> u64 {
        unix_now_ns() / 1_000_000
    }

    fn depth_line(
        tin: [u8; 20],
        tout: [u8; 20],
        mat_byte: u8,
        block_number: u64,
        head_time_unix_ms: u64,
        max_input: u128,
        gas_limit: u64,
    ) -> String {
        let mat = format!("0x{}", hex::encode([mat_byte; 32]));
        let bhash = format!("0x{}", hex::encode([block_number as u8; 32]));
        let rhash = format!("0x{}", hex::encode([0x55u8; 32]));
        format!(
            r#"{{"kind":"depth","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"{}","anchor":{{"blockNumber":{},"blockHash":"{}","headTimeUnixMs":{}}},"routesHash":"{}","maxInput":"{}","gasBands":[{{"maxInput":"100000000","gasLimit":"{}"}},{{"maxInput":"{}","gasLimit":"{}"}}],"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}},"hops":[{{"tokenIn":"{}","tokenOut":"{}","pools":[{{"dex":"0x1111111111111111111111111111111111111111","pool":"0x80c74517bcc2d67ffe02d3ed886796272f647210","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}}}}]}}]}}]}}"#,
            format_address(&tin),
            format_address(&tout),
            mat,
            block_number,
            bhash,
            head_time_unix_ms,
            rhash,
            max_input,
            gas_limit,
            max_input,
            gas_limit + 120_000,
            max_input,
            format_address(&tin),
            format_address(&tout),
            max_input,
        )
    }

    fn anchor_line(
        tin: [u8; 20],
        tout: [u8; 20],
        mat_byte: u8,
        block_number: u64,
        head_time_unix_ms: u64,
    ) -> String {
        format!(
            r#"{{"kind":"anchor","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"0x{}","anchor":{{"blockNumber":{},"blockHash":"0x{}","headTimeUnixMs":{}}}}}"#,
            format_address(&tin),
            format_address(&tout),
            hex::encode([mat_byte; 32]),
            block_number,
            hex::encode([block_number as u8; 32]),
            head_time_unix_ms,
        )
    }

    #[test]
    fn normalizes_deduplicates_and_validates_depth_stream_pairs_and_gzips_large_requests() {
        // Native MON (0x0) normalizes to WMON and deduplicates with explicit WMON.
        let norm = normalize_depth_stream_pairs(
            &[([0u8; 20], USDC), (WMON, USDC), (USDC, [0u8; 20])],
            WMON,
        )
        .unwrap();
        assert_eq!(norm, vec![(WMON, USDC), (USDC, WMON)]);

        // Self-pair (including MON -> WMON) rejected.
        assert!(normalize_depth_stream_pairs(&[([0u8; 20], WMON)], WMON).is_err());
        assert!(normalize_depth_stream_pairs(&[], WMON).is_err());

        // >1024 unique pairs rejected, while 1024 unique pairs succeed and gzip request body.
        let mut many = Vec::with_capacity(1025);
        for i in 1u16..=1025 {
            let mut a = [0u8; 20];
            a[18..20].copy_from_slice(&i.to_be_bytes());
            many.push((WMON, a));
        }
        assert!(normalize_depth_stream_pairs(&many, WMON).is_err());
        let ok_1024 = normalize_depth_stream_pairs(&many[..1024], WMON).unwrap();
        assert_eq!(ok_1024.len(), 1024);

        let (encoded, gzipped) = encode_depth_stream_request(&ok_1024).unwrap();
        assert!(gzipped, "1024-pair watchlist should auto-gzip request body");
        assert!(encoded.len() <= MOOSE_DEPTH_STREAM_MAX_BODY_BYTES);
        let mut dec = GzDecoder::new(encoded.as_slice());
        let mut plain = String::new();
        dec.read_to_string(&mut plain).unwrap();
        let v: Value = serde_json::from_str(&plain).unwrap();
        assert_eq!(v["pairs"].as_array().unwrap().len(), 1024);
    }

    #[test]
    fn anchor_freshness_matches_moose_12s_lifetime_and_2s_future_skew() {
        let now = 1_750_000_000_000u64;
        assert!(is_anchor_fresh_unix_ms(now, now));
        assert!(is_anchor_fresh_unix_ms(now - 11_999, now));
        assert!(!is_anchor_fresh_unix_ms(now - 12_000, now));
        assert!(is_anchor_fresh_unix_ms(now + 2_000, now));
        assert!(!is_anchor_fresh_unix_ms(now + 2_001, now));
    }

    #[test]
    fn parses_depth_stream_events_and_drops_malformed_routes_fail_closed() {
        let ts = now_ms();
        let line = depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 220_000);
        let ev = parse_depth_stream_line(line.as_bytes()).unwrap();
        let MooseDepthStreamEvent::Depth {
            pair,
            material_id,
            anchor,
            book,
        } = ev
        else {
            panic!("expected Depth event");
        };
        assert_eq!(pair, (USDC, WMON));
        assert_eq!(material_id, [0xaa; 32]);
        assert_eq!(anchor.block_number, 100);
        assert_eq!(book.gas_bands.len(), 2);
        assert_eq!(book.routes.len(), 1);
        assert_eq!(book.routes[0].hops[0].token_in, Some(USDC));
        assert_eq!(book.routes[0].hops[0].token_out, Some(WMON));
        assert_eq!(
            book.routes[0].hops[0].pools[0].dex,
            Some(parse_address("0x1111111111111111111111111111111111111111").unwrap())
        );

        // Unknown event kind fails closed.
        assert!(parse_depth_stream_line(br#"{"kind":"unknown"}"#).is_err());

        // Malformed pool inside a route drops the entire route (never bypasses exclude_pool).
        let bad_route = format!(
            r#"{{"kind":"depth","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"0x{}","anchor":{{"blockNumber":100,"blockHash":"0x{}","headTimeUnixMs":{}}},"routesHash":"0x{}","maxInput":"1000","gasBands":[{{"maxInput":"1000","gasLimit":"200000"}}],"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000","r0Wad":"1000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"1000"}},"hops":[{{"tokenIn":"{}","tokenOut":"{}","pools":[{{"dex":"0x1111111111111111111111111111111111111111","pool":"not-an-addr","curve":{{"inputScale":"1000000","outputScale":"1000000","r0Wad":"1000000000000000000","r1Wad":"0","r2Wad":"0","maxInput":"1000"}}}}]}}]}}]}}"#,
            format_address(&USDC),
            format_address(&WMON),
            hex::encode([0xbb; 32]),
            hex::encode([0x11; 32]),
            ts,
            hex::encode([0x22; 32]),
            format_address(&USDC),
            format_address(&WMON),
        );
        let parsed_bad = parse_depth_stream_line(bad_route.as_bytes()).unwrap();
        let MooseDepthStreamEvent::Depth { book, .. } = parsed_bad else {
            panic!("expected Depth");
        };
        assert!(book.routes.is_empty());
    }

    #[test]
    fn mock_stream_handles_gzip_depth_anchor_unavailable_reset_429_mismatch_and_silence() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                // Attempt 1: HTTP 429 with Retry-After: 1
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let n = sock.read(&mut req_buf).await.unwrap();
                    let req_str = String::from_utf8_lossy(&req_buf[..n]);
                    assert!(req_str.starts_with("POST /v1/depth/stream HTTP/1.1"));
                    assert!(req_str.to_ascii_lowercase().contains("accept-encoding:"));
                    let body = r#"{"error":{"code":"busy","message":"rate limited","retryable":true}}"#;
                    let resp = format!(
                        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }

                // Attempt 2: gzip-compressed NDJSON stream with complete initial snapshot
                // (depth + unavailable -> snapshot_ready) -> anchor -> heartbeat -> unavailable
                // -> reset -> complete snapshot -> mismatched anchor (triggers reconnect!)
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let payload = format!(
                        "{}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n{{\"kind\":\"heartbeat\"}}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"reset\"}}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n",
                        depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 220_000),
                        format_address(&USDC),
                        format_address(&WETH),
                        anchor_line(USDC, WMON, 0xaa, 101, ts + 400),
                        format_address(&USDC),
                        format_address(&WMON),
                        format_address(&USDC),
                        format_address(&WMON),
                        depth_line(USDC, WETH, 0xbb, 102, ts + 800, 3_000_000_000, 250_000),
                        // Wrong materialId for USDC->WETH triggers fail-closed reset & reconnect!
                        anchor_line(USDC, WETH, 0xcc, 103, ts + 1200),
                    );
                    let mut enc = GzEncoder::new(Vec::new(), Compression::fast());
                    enc.write_all(payload.as_bytes()).unwrap();
                    let gz = enc.finish().unwrap();
                    let headers = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Encoding: gzip\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        gz.len()
                    );
                    sock.write_all(headers.as_bytes()).await.unwrap();
                    sock.write_all(&gz).await.unwrap();
                    let _ = sock.shutdown().await;
                }

                // Attempt 3: open stream, emit complete initial snapshot + snapshot_ready, then go
                // silent to test silence timeout fail-closed reset!
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let line = format!(
                        "{}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"snapshot_ready\"}}\n",
                        depth_line(USDC, WMON, 0xdd, 105, ts, 4_000_000_000, 210_000),
                        format_address(&USDC),
                        format_address(&WETH),
                    );
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
                    let chunk = format!("{:x}\r\n{}\r\n", line.len(), line);
                    sock.write_all(headers.as_bytes()).await.unwrap();
                    sock.write_all(chunk.as_bytes()).await.unwrap();
                    sock.flush().await.unwrap();
                    // Hold socket open past test silence timeout (180ms).
                    tokio::time::sleep(Duration::from_millis(600)).await;
                }
            });

            let client = MooseClient::with_timeout(
                format!("http://{addr}"),
                AGG,
                143,
                Duration::from_secs(2),
            )
            .unwrap();
            let (tx, mut rx) = event_channel(64);
            let (sd_tx, sd_rx) = watch::channel(false);
            let mut decimals = HashMap::new();
            decimals.insert(USDC, 6);
            decimals.insert(WMON, 18);
            decimals.insert(WETH, 18);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON), (USDC, WETH)],
                    wmon: WMON,
                    exclude_pool: [0x99; 20],
                    token_decimals: decimals,
                    probe_raw_by_pair: HashMap::from([((USDC, WMON), 500_000_000)]),
                    fallback_tx_gas: 1_500_000,
                    fallback_exec_gas: 900_000,
                    silence_timeout: Duration::from_millis(180),
                    initial_backoff: Duration::from_millis(30),
                    max_backoff: Duration::from_millis(100),
                    verify_config_before_connect: false,
                },
                tx,
                sd_rx,
            );

            let mut received = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(5);
            while received.len() < 11 && Instant::now() < deadline {
                if let Ok(ev) = rx.try_recv() {
                    received.push(ev);
                } else {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let _ = sd_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

            assert_eq!(received.len(), 11, "expected full sequence across reconnects");
            // 0: Depth(USDC->WMON, block 100, probe 500_000_000 selects second gas band 340_000)
            match &received[0] {
                Event::MooseDepthUpdated { pair, epoch, depth } => {
                    assert_eq!(pair, &(USDC, WMON));
                    assert_eq!(epoch, &0);
                    assert_eq!(depth.simulation_block, 100);
                    assert_eq!(depth.book_block(), 100);
                    assert_eq!(depth.est_execution_gas, 340_000);
                    assert_eq!(depth.estimate_engine_gas_for(50_000_000), Some(220_000));
                    assert_eq!(depth.estimate_engine_gas_for(500_000_000), Some(340_000));
                    assert_eq!(depth.estimate_engine_gas_for(5_000_000_001), None);
                    assert_eq!(depth.stream.as_ref().unwrap().material_id, [0xaa; 32]);
                }
                other => panic!(
                    "expected MooseDepthUpdated at [0], got different event: {:?}",
                    std::mem::discriminant(other)
                ),
            }
            // 1: Initial snapshot Unavailable(USDC->WETH)
            assert!(matches!(
                received[1],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WETH)
            ));
            // 2: Anchor(USDC->WMON, block 101, materialId 0xaa)
            match &received[2] {
                Event::MooseDepthAnchorUpdated(a) => {
                    assert_eq!(a.pair, (USDC, WMON));
                    assert_eq!(a.material_id, [0xaa; 32]);
                    assert_eq!(a.block_number, 101);
                }
                _ => panic!("expected MooseDepthAnchorUpdated at [2]"),
            }
            // 3: Unavailable(USDC->WMON)
            assert!(matches!(
                received[3],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WMON)
            ));
            // 4: Reset
            assert!(matches!(received[4], Event::MooseDepthReset));
            // 5: Post-reset Unavailable(USDC->WMON)
            assert!(matches!(
                received[5],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WMON)
            ));
            // 6: Depth(USDC->WETH, block 102)
            assert!(matches!(
                &received[6],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WETH) && depth.simulation_block == 102
            ));
            // 7: Fail-closed Reset after mismatched anchor materialId triggered reconnect
            assert!(matches!(received[7], Event::MooseDepthReset));
            // 8: Depth(USDC->WMON, block 105) on reconnect #3
            assert!(matches!(
                &received[8],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WMON) && depth.simulation_block == 105
            ));
            // 9: Reconnect #3 Unavailable(USDC->WETH)
            assert!(matches!(
                received[9],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WETH)
            ));
            // 10: Fail-closed Reset after 180ms silence timeout
            assert!(matches!(received[10], Event::MooseDepthReset));
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn depth_line_for_pool(
        tin: [u8; 20],
        tout: [u8; 20],
        pool: [u8; 20],
        mat_byte: u8,
        block_number: u64,
        head_time_unix_ms: u64,
        max_input: u128,
        gas_limit: u64,
    ) -> String {
        let mat = format!("0x{}", hex::encode([mat_byte; 32]));
        let bhash = format!("0x{}", hex::encode([block_number as u8; 32]));
        let rhash = format!("0x{}", hex::encode([0x55u8; 32]));
        format!(
            r#"{{"kind":"depth","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"{}","anchor":{{"blockNumber":{},"blockHash":"{}","headTimeUnixMs":{}}},"routesHash":"{}","maxInput":"{}","gasBands":[{{"maxInput":"{}","gasLimit":"{}"}}],"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}},"hops":[{{"tokenIn":"{}","tokenOut":"{}","pools":[{{"dex":"0x1111111111111111111111111111111111111111","pool":"{}","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}}}}]}}]}}]}}"#,
            format_address(&tin),
            format_address(&tout),
            mat,
            block_number,
            bhash,
            head_time_unix_ms,
            rhash,
            max_input,
            max_input,
            gas_limit,
            max_input,
            format_address(&tin),
            format_address(&tout),
            format_address(&pool),
            max_input,
        )
    }

    #[test]
    fn locally_excluded_direction_does_not_disconnect_stream_on_valid_anchors() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let own_pool = [0x99; 20];
            let ext_pool = [0x80; 20];
            let connects = Arc::new(AtomicUsize::new(0));
            let connects_srv = Arc::clone(&connects);

            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                connects_srv.fetch_add(1, Ordering::SeqCst);
                let mut req_buf = [0u8; 4096];
                let _ = sock.read(&mut req_buf).await.unwrap();
                let ts = now_ms();
                let body = format!(
                    "{}\n{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n{}\n{}\n",
                    // Direction A only has liquidity in operator's excluded PropAMM.
                    depth_line_for_pool(USDC, WMON, own_pool, 0xa1, 100, ts, 5_000_000_000, 220_000),
                    // Direction B has valid external liquidity.
                    depth_line_for_pool(USDC, WETH, ext_pool, 0xb2, 100, ts, 5_000_000_000, 220_000),
                    // Valid matching anchors for locally excluded Direction A must NOT reset stream!
                    anchor_line(USDC, WMON, 0xa1, 101, ts + 300),
                    anchor_line(USDC, WMON, 0xa1, 102, ts + 600),
                    // Sibling Direction B continues receiving anchors on the same connection.
                    anchor_line(USDC, WETH, 0xb2, 102, ts + 600),
                );
                let headers = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
                let chunk = format!("{:x}\r\n{}\r\n", body.len(), body);
                sock.write_all(headers.as_bytes()).await.unwrap();
                sock.write_all(chunk.as_bytes()).await.unwrap();
                sock.flush().await.unwrap();
                tokio::time::sleep(Duration::from_millis(500)).await;
            });

            let client = MooseClient::with_timeout(
                format!("http://{addr}"),
                AGG,
                143,
                Duration::from_secs(2),
            )
            .unwrap();
            let (tx, mut rx) = event_channel(64);
            let (sd_tx, sd_rx) = watch::channel(false);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON), (USDC, WETH)],
                    wmon: WMON,
                    exclude_pool: own_pool,
                    token_decimals: HashMap::from([(USDC, 6), (WMON, 18), (WETH, 18)]),
                    silence_timeout: Duration::from_secs(2),
                    initial_backoff: Duration::from_millis(25),
                    max_backoff: Duration::from_millis(100),
                    verify_config_before_connect: false,
                    ..MooseDepthStreamConfig::default()
                },
                tx,
                sd_rx,
            );

            let mut received = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(2);
            while received.len() < 3 && Instant::now() < deadline {
                if let Ok(ev) = rx.try_recv() {
                    received.push(ev);
                } else {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            while let Ok(ev) = rx.try_recv() {
                received.push(ev);
            }
            let _ = sd_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

            assert_eq!(
                connects.load(Ordering::SeqCst),
                1,
                "locally excluded direction must cause zero reconnects"
            );
            assert!(
                !received.iter().any(|e| matches!(e, Event::MooseDepthReset)),
                "valid anchors on locally excluded direction must never emit MooseDepthReset"
            );
            assert_eq!(received.len(), 3);
            assert!(matches!(
                received[0],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WMON)
            ));
            assert!(matches!(
                &received[1],
                Event::MooseDepthUpdated { pair, .. } if pair == &(USDC, WETH)
            ));
            assert!(matches!(
                &received[2],
                Event::MooseDepthAnchorUpdated(a) if a.pair == (USDC, WETH) && a.block_number == 102
            ));
        });
    }

    #[test]
    fn incomplete_initial_snapshot_triggers_reset_and_reconnect() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let server = tokio::spawn(async move {
                // Attempt 1: sends only 1 of 2 subscribed directions before snapshot_ready -> must reset!
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let body = format!(
                        "{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n",
                        depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 220_000),
                        anchor_line(USDC, WMON, 0xaa, 101, ts + 300),
                    );
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
                    let chunk = format!("{:x}\r\n{}\r\n", body.len(), body);
                    sock.write_all(headers.as_bytes()).await.unwrap();
                    sock.write_all(chunk.as_bytes()).await.unwrap();
                    sock.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                // Attempt 2: complete snapshot with both directions before snapshot_ready -> accepted!
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let body = format!(
                        "{}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n",
                        depth_line(USDC, WMON, 0xbb, 105, ts, 5_000_000_000, 220_000),
                        format_address(&USDC),
                        format_address(&WETH),
                        anchor_line(USDC, WMON, 0xbb, 106, ts + 300),
                    );
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
                    let chunk = format!("{:x}\r\n{}\r\n", body.len(), body);
                    sock.write_all(headers.as_bytes()).await.unwrap();
                    sock.write_all(chunk.as_bytes()).await.unwrap();
                    sock.flush().await.unwrap();
                    tokio::time::sleep(Duration::from_millis(300)).await;
                }
            });

            let client = MooseClient::with_timeout(
                format!("http://{addr}"),
                AGG,
                143,
                Duration::from_secs(2),
            )
            .unwrap();
            let (tx, mut rx) = event_channel(64);
            let (sd_tx, sd_rx) = watch::channel(false);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON), (USDC, WETH)],
                    wmon: WMON,
                    exclude_pool: [0x99; 20],
                    token_decimals: HashMap::from([(USDC, 6), (WMON, 18), (WETH, 18)]),
                    silence_timeout: Duration::from_secs(2),
                    initial_backoff: Duration::from_millis(25),
                    max_backoff: Duration::from_millis(100),
                    verify_config_before_connect: false,
                    ..MooseDepthStreamConfig::default()
                },
                tx,
                sd_rx,
            );

            let mut received = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(3);
            while received.len() < 5 && Instant::now() < deadline {
                if let Ok(ev) = rx.try_recv() {
                    received.push(ev);
                } else {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let _ = sd_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

            assert_eq!(received.len(), 5, "expected incomplete-snapshot reset then clean reconnect");
            // 0: initial book published immediately as it arrives
            assert!(matches!(
                &received[0],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WMON) && depth.simulation_block == 100
            ));
            // 1: snapshot_ready missed USDC->WETH -> fail-closed reset & reconnect!
            assert!(matches!(received[1], Event::MooseDepthReset));
            // 2..=4: reconnect delivers complete snapshot + anchor
            assert!(matches!(
                &received[2],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WMON) && depth.simulation_block == 105
            ));
            assert!(matches!(
                received[3],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WETH)
            ));
            assert!(matches!(
                &received[4],
                Event::MooseDepthAnchorUpdated(a) if a.pair == (USDC, WMON) && a.block_number == 106
            ));
        });
    }

    #[test]
    fn moose_depth_mailbox_coalesces_books_anchors_withdrawals_and_resets() {
        let mb = MooseDepthMailbox::new();
        let make_book = |mat_byte: u8, block: u64| {
            Arc::new(MooseDepthSnapshot {
                lanes: vec![],
                routes: vec![],
                simulation_block: block,
                est_tx_gas: 250_000,
                est_execution_gas: 180_000,
                stream: Some(MooseDepthStreamMeta {
                    material_id: [mat_byte; 32],
                    routes_hash: [0x22; 32],
                    anchor_block_hash: [block as u8; 32],
                    anchor_head_time_unix_ms: 1_750_000_000_000 + block,
                    book_block: block,
                    max_input_raw: 1_000_000,
                    gas_bands: vec![],
                }),
            })
        };

        // 1. Newer book supersedes older book; matching anchor updates pending book in place;
        //    withdrawal supersedes pending book and drains before books!
        assert!(mb.push_depth((USDC, WMON), 0, make_book(0xaa, 100)));
        assert!(!mb.push_depth((USDC, WMON), 0, make_book(0xbb, 101)));
        assert!(!mb.push_anchor(MooseDepthAnchorUpdate {
            pair: (USDC, WMON),
            epoch: 0,
            material_id: [0xbb; 32],
            block_number: 102,
            block_hash: [0x66; 32],
            head_time_unix_ms: 1_750_000_000_500,
        }));
        assert!(!mb.push_depth((USDC, WETH), 0, make_book(0xcc, 101)));
        assert!(!mb.push_unavailable((USDC, WETH)));

        let mut drained = Vec::new();
        assert_eq!(mb.drain_into(&mut drained), 2);
        assert!(matches!(
            drained[0],
            Event::MooseDepthUnavailable { pair } if pair == (USDC, WETH)
        ));
        match &drained[1] {
            Event::MooseDepthUpdated { pair, depth, .. } => {
                assert_eq!(pair, &(USDC, WMON));
                assert_eq!(depth.simulation_block, 102);
                assert_eq!(depth.book_block(), 101);
                assert_eq!(depth.stream.as_ref().unwrap().material_id, [0xbb; 32]);
            }
            _ => panic!("expected coalesced MooseDepthUpdated at [1]"),
        }
        assert!(!mb.has_pending());

        // 2. Reset discards pre-reset pending state while preserving Reset -> post-reset order.
        drained.clear();
        assert!(mb.push_depth((USDC, WMON), 0, make_book(0xaa, 200)));
        assert!(!mb.push_reset());
        assert!(!mb.push_depth((USDC, WETH), 0, make_book(0xdd, 205)));
        assert_eq!(mb.drain_into(&mut drained), 2);
        assert!(matches!(drained[0], Event::MooseDepthReset));
        assert!(matches!(
            &drained[1],
            Event::MooseDepthUpdated { pair, depth, .. }
                if pair == &(USDC, WETH) && depth.simulation_block == 205
        ));
    }

    #[test]
    fn stale_anchor_recovers_usable_depth_when_later_fresh_anchor_arrives_for_same_material() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut req_buf = [0u8; 4096];
                let _ = sock.read(&mut req_buf).await.unwrap();
                let ts = now_ms();
                let stale_ts = ts.saturating_sub(60_000); // 60s old -> fails anchor freshness
                let payload = format!(
                    "{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n{}\n",
                    depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 220_000),
                    anchor_line(USDC, WMON, 0xaa, 101, stale_ts),
                    anchor_line(USDC, WMON, 0xaa, 102, ts + 200),
                );
                let headers = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    payload.len()
                );
                sock.write_all(headers.as_bytes()).await.unwrap();
                sock.write_all(payload.as_bytes()).await.unwrap();
                let _ = sock.shutdown().await;
            });

            let client = MooseClient::with_timeout(
                format!("http://{addr}"),
                AGG,
                143,
                Duration::from_secs(2),
            )
            .unwrap();
            let (tx, mut rx) = event_channel(32);
            let (sd_tx, sd_rx) = watch::channel(false);
            let decimals = HashMap::from([(USDC, 6u8), (WMON, 18u8)]);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON)],
                    wmon: WMON,
                    exclude_pool: [0x99; 20],
                    token_decimals: decimals,
                    probe_raw_by_pair: HashMap::new(),
                    fallback_tx_gas: 1_500_000,
                    fallback_exec_gas: 900_000,
                    silence_timeout: Duration::from_secs(5),
                    initial_backoff: Duration::from_millis(200),
                    max_backoff: Duration::from_millis(500),
                    verify_config_before_connect: false,
                },
                tx,
                sd_rx,
            );

            let mut received = Vec::new();
            let deadline = Instant::now() + Duration::from_secs(3);
            while received.len() < 3 && Instant::now() < deadline {
                if let Ok(ev) = rx.try_recv() {
                    received.push(ev);
                } else {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
            let _ = sd_tx.send(true);
            let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), server).await;

            assert!(received.len() >= 3, "expected depth -> unavailable -> recovered depth, got {}", received.len());
            assert!(matches!(
                &received[0],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WMON) && depth.simulation_block == 100
            ));
            assert!(matches!(
                &received[1],
                Event::MooseDepthUnavailable { pair } if pair == &(USDC, WMON)
            ));
            assert!(matches!(
                &received[2],
                Event::MooseDepthUpdated { pair, depth, .. }
                    if pair == &(USDC, WMON)
                        && depth.simulation_block == 102
                        && depth.book_block() == 100
                        && depth.stream.as_ref().unwrap().material_id == [0xaa; 32]
            ));
        });
    }
}
