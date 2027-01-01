//! Moose Spot Executable Depth Stream client (`POST /v1/depth/stream`).
//!
//! Subscribes up to 1,024 directed pairs on a single long-lived `application/x-ndjson` HTTP stream
//! (with `Accept-Encoding: gzip` response compression and optional `Content-Encoding: gzip` request
//! compression for large watchlists). Each `depth` event carries complete executable `routes`,
//! `xStocks`, `maxInput`, `gasBands`, `quoteId`, `deadline`, canonical `anchor`, and a 97-byte
//! size-independent `DirectPlan` signature usable directly on `MooseAggregator.swapDirect` for any
//! `amountIn` in `[20, maxInput]` without per-trade `POST /v1/quote` round-trips.
//!
//! Protocol invariants enforced per Moose's Spot Trading API specification:
//! - Normalizes native MON (`0x0000...0000`) to WMON, rejects self-pairs, deduplicates directions,
//!   and caps subscriptions to 1,024 directions and 192 KiB encoded/decoded request bodies.
//! - Parses only complete newline-terminated JSON records (`depth`, `anchor`, `unavailable`,
//!   `snapshot_ready`, `reset`, `heartbeat`).
//! - Pre-encodes immutable `Route[]` and `xStocks[]` ABI tails off Core's thread, cryptographically
//!   verifying `keccak256(abi.encode(routes)) == routesHash`, `signature[0..32] == maxInput`, and
//!   (when `quoteSigner` was learned from `GET /v1/config`) EIP-191 signer recovery over
//!   `DirectSwapPolicy.planHash`.
//! - Enforces independent direction expiry (`min(anchor.headTimeUnixMs + 12_000, deadline * 1000)`,
//!   allowing at most 2 seconds of positive clock skew on `headTimeUnixMs`) and a 30-second stream
//!   silence timeout.
//! - Verifies `anchor.materialId` and `maxInput` prefix against the live book; on mismatch, EOF,
//!   malformed line, or silence timeout, fails closed (`Event::MooseDepthReset`) and reconnects
//!   with jittered exponential backoff honoring HTTP `Retry-After`.

use crate::moose::{
    MooseClient, MooseDepthAnchor, MooseDepthSnapshot, MooseDepthStreamMeta, MooseExecutablePlan,
    MooseGasBand, MooseRoute, RawMooseRoute, extract_depth_lanes, parse_executable_routes,
    parse_u64_value, parse_u128_value,
};
use crate::protocol::{Event, MooseDepthAnchorUpdate};
use crate::runtime::EventSender;
use crate::signals::unix_now_ns;
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::wire::{format_address, parse_address, parse_uint256_be, uint256_be_to_u128};
use flate2::Compression;
use flate2::write::GzEncoder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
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

/// Checks BOTH Moose's 12-second anchor freshness horizon AND the signed `deadline` (Unix seconds).
#[inline]
pub fn is_depth_version_fresh_unix_ms(
    head_time_unix_ms: u64,
    deadline_secs: u64,
    now_unix_ms: u64,
) -> bool {
    is_anchor_fresh_unix_ms(head_time_unix_ms, now_unix_ms)
        && deadline_secs > 0
        && now_unix_ms < deadline_secs.saturating_mul(1_000)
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

/// Full signed executable depth book delivered by a `kind: "depth"` NDJSON event.
#[derive(Clone, Debug)]
pub struct MooseDepthBook {
    pub routes_hash: [u8; 32],
    pub max_input_raw: u128,
    pub gas_bands: Vec<MooseGasBand>,
    pub routes: Vec<MooseRoute>,
    pub executable_plan: MooseExecutablePlan,
}

/// Typed NDJSON event emitted by `POST /v1/depth/stream`.
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)]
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
        quote_id: [u8; 32],
        deadline: u64,
        plan_signature: [u8; 97],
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
    quote_id: Option<Cow<'a, str>>,
    #[serde(default)]
    deadline: Option<u64>,
    #[serde(default, borrow)]
    signature: Option<Cow<'a, str>>,
    #[serde(default, borrow)]
    routes_hash: Option<Cow<'a, str>>,
    #[serde(default)]
    max_input: Option<Value>,
    #[serde(default)]
    gas_bands: Option<Vec<RawDepthGasBand>>,
    #[serde(default)]
    routes: Option<Vec<RawMooseRoute>>,
    #[serde(default)]
    x_stocks: Option<Vec<String>>,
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

    /// Drains up to `max_lines` already-buffered complete newline-terminated raw lines without
    /// performing I/O.
    fn drain_buffered_raw_lines(&mut self, max_lines: usize, out: &mut Vec<Vec<u8>>) {
        while out.len() < max_lines {
            let Some(rel_nl) = self.buf[self.scan_pos..].iter().position(|&b| b == b'\n') else {
                self.scan_pos = self.buf.len();
                break;
            };
            let nl_idx = self.scan_pos + rel_nl;
            let line_start = self.read_pos;
            let line_end = if nl_idx > line_start && self.buf[nl_idx - 1] == b'\r' {
                nl_idx - 1
            } else {
                nl_idx
            };
            out.push(self.buf[line_start..line_end].to_vec());
            self.read_pos = nl_idx + 1;
            self.scan_pos = self.read_pos;
            if self.read_pos >= self.buf.len() || self.read_pos >= MOOSE_DEPTH_BUFFER_COMPACT_BYTES
            {
                self.compact_buf();
            }
        }
    }

    /// Reads the next batch of 1..=`max_lines` complete raw NDJSON lines (returning an empty `Vec`
    /// on clean EOF) so multi-pair snapshot and anchor waves can be parsed, ABI-encoded, and
    /// ECDSA-verified concurrently across CPU cores off Tokio async worker threads.
    pub(crate) async fn next_raw_batch(&mut self, max_lines: usize) -> Result<Vec<Vec<u8>>> {
        let limit = max_lines.max(1);
        let mut lines = Vec::new();
        loop {
            self.drain_buffered_raw_lines(limit, &mut lines);
            if !lines.is_empty() {
                return Ok(lines);
            }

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
                    return Ok(Vec::new());
                }
            }
        }
    }

    /// Reads and parses the next complete newline-terminated [`MooseDepthStreamEvent`].
    ///
    /// Returns `Ok(None)` on clean EOF, or `Err` on silence timeout (>30s by default), transport
    /// error, oversized line (>4 MiB), truncated trailing bytes, or malformed/unknown JSON event.
    pub async fn next_event(&mut self) -> Result<Option<MooseDepthStreamEvent>> {
        let lines = self.next_raw_batch(1).await?;
        match lines.into_iter().next() {
            Some(line) => Ok(Some(parse_depth_stream_line(&line)?)),
            None => Ok(None),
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

        let (body_bytes, gzipped) = if normalized.len() > 32 {
            // Offload large JSON serialization + gzip compression off Tokio async worker threads.
            let pairs_owned = normalized.clone();
            tokio::task::spawn_blocking(move || encode_depth_stream_request(&pairs_owned))
                .await
                .map_err(|e| {
                    MooseDepthStreamOpenError::Transport(anyhow!(
                        "depth stream request encoding task failed: {e}"
                    ))
                })?
                .map_err(|e| MooseDepthStreamOpenError::InvalidRequest(e.to_string()))?
        } else {
            encode_depth_stream_request(&normalized)
                .map_err(|e| MooseDepthStreamOpenError::InvalidRequest(e.to_string()))?
        };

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

fn parse_plan_signature97(s: &str) -> Result<[u8; 97]> {
    let clean = s
        .trim()
        .strip_prefix("0x")
        .or_else(|| s.trim().strip_prefix("0X"))
        .ok_or_else(|| anyhow!("Moose plan signature must be 0x-prefixed hex"))?;
    if clean.len() != 194 {
        bail!(
            "Moose plan signature must be 97 bytes (194 hex chars), got {}",
            clean.len()
        );
    }
    let mut out = [0u8; 97];
    hex::decode_to_slice(clean, &mut out)?;
    if out.iter().all(|&b| b == 0) {
        bail!("Moose plan signature cannot be zero");
    }
    Ok(out)
}

fn parse_pair(raw: Option<RawDepthPair<'_>>) -> Result<([u8; 20], [u8; 20])> {
    let p = raw.ok_or_else(|| anyhow!("missing pair field in Moose depth event"))?;
    Ok((parse_address(&p.token_in)?, parse_address(&p.token_out)?))
}

fn parse_anchor(raw: Option<RawDepthAnchor<'_>>) -> Result<MooseDepthAnchor> {
    let a = raw.ok_or_else(|| anyhow!("missing anchor field in Moose depth event"))?;
    let block_hash = parse_hash32(&a.block_hash)?;
    if block_hash == [0u8; 32] {
        bail!("Moose depth anchor blockHash cannot be zero");
    }
    if a.head_time_unix_ms == 0 {
        bail!("Moose depth anchor headTimeUnixMs must be positive");
    }
    Ok(MooseDepthAnchor {
        block_number: a.block_number,
        block_hash,
        head_time_unix_ms: a.head_time_unix_ms,
    })
}

fn parse_max_input_be(v: &Value) -> Result<([u8; 32], u128)> {
    let text = match v {
        Value::String(s) => Cow::Borrowed(s.as_str()),
        Value::Number(n) => Cow::Owned(n.to_string()),
        _ => bail!("expected string or integer maxInput"),
    };
    let be = parse_uint256_be(&text)?;
    let raw = uint256_be_to_u128(&be).unwrap_or(u128::MAX);
    if raw < 20 {
        bail!("Moose depth plan maxInput {raw} is below minimum 20");
    }
    Ok((be, raw))
}

/// Parses and cryptographically validates one complete NDJSON line emitted by
/// `POST /v1/depth/stream`.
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
            let quote_id = parse_hash32(
                raw.quote_id
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing quoteId in Moose anchor event"))?,
            )?;
            if quote_id == [0u8; 32] {
                bail!("zero quoteId in Moose anchor event");
            }
            let deadline = raw
                .deadline
                .filter(|&d| d > 0)
                .ok_or_else(|| anyhow!("missing or zero deadline in Moose anchor event"))?;
            let plan_signature = parse_plan_signature97(
                raw.signature
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing signature in Moose anchor event"))?,
            )?;
            Ok(MooseDepthStreamEvent::Anchor {
                pair,
                material_id,
                anchor,
                quote_id,
                deadline,
                plan_signature,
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
            let quote_id = parse_hash32(
                raw.quote_id
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing quoteId in Moose depth event"))?,
            )?;
            if quote_id == [0u8; 32] {
                bail!("zero quoteId in Moose depth event");
            }
            let deadline = raw
                .deadline
                .filter(|&d| d > 0)
                .ok_or_else(|| anyhow!("missing or zero deadline in Moose depth event"))?;
            let plan_signature = parse_plan_signature97(
                raw.signature
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing signature in Moose depth event"))?,
            )?;
            let routes_hash = parse_hash32(
                raw.routes_hash
                    .as_deref()
                    .ok_or_else(|| anyhow!("missing routesHash in Moose depth event"))?,
            )?;
            if routes_hash == [0u8; 32] {
                bail!("zero routesHash in Moose depth event");
            }
            let (max_input_be, max_input_raw) = parse_max_input_be(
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
            let (routes, abi_routes) = parse_executable_routes(raw_routes)?;
            let raw_xstocks = raw
                .x_stocks
                .ok_or_else(|| anyhow!("missing xStocks in Moose depth event"))?;
            let mut xstocks = Vec::with_capacity(raw_xstocks.len());
            for xs in &raw_xstocks {
                xstocks.push(parse_address(xs)?);
            }
            let executable_plan = MooseExecutablePlan::build_verified(
                pair.0,
                pair.1,
                max_input_be,
                quote_id,
                deadline,
                anchor,
                plan_signature,
                routes_hash,
                &abi_routes,
                &xstocks,
            )?;
            Ok(MooseDepthStreamEvent::Depth {
                pair,
                material_id,
                anchor,
                book: MooseDepthBook {
                    routes_hash,
                    max_input_raw,
                    gas_bands,
                    routes,
                    executable_plan,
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
    /// Explicit input-token decimals by address. Missing metadata affects only this pair.
    pub token_decimals: HashMap<[u8; 20], u8>,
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
    max_input_be: [u8; 32],
    /// Whether this book is currently live in Core. Locally excluded (e.g. own-`PropAMM`-only)
    /// books have `cached_depth: None` and stay unavailable; transiently stale-anchor books retain
    /// `cached_depth: Some(...)` so a subsequent fresh `Anchor` for the same `material_id` can
    /// restore usable executable depth without waiting for a full book change or reconnect.
    has_usable_depth: bool,
    cached_depth: Option<Arc<MooseDepthSnapshot>>,
}

const MAILBOX_SHARDS: usize = 32;
const MAILBOX_SHARD_MASK: u64 = (1u64 << MAILBOX_SHARDS) - 1;
const MAILBOX_RESET_BIT: u64 = 1u64 << 63;

#[repr(align(64))]
struct CachePadded<T>(T);

#[inline]
fn mailbox_shard_index(pair: ([u8; 20], [u8; 20])) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in pair.0.iter().chain(pair.1.iter()) {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (MAILBOX_SHARDS - 1)
}

enum PendingDepthOp {
    Depth {
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    },
    Anchor(Box<MooseDepthAnchorUpdate>),
    Unavailable,
}

struct StampedDepthOp {
    reset_epoch: u64,
    op: PendingDepthOp,
}

#[derive(Default)]
struct MailboxShard {
    pending: HashMap<([u8; 20], [u8; 20]), StampedDepthOp>,
}

struct MooseDepthMailboxInner {
    /// Bitmask of non-empty shards (`0..MAILBOX_SHARDS`) plus `MAILBOX_RESET_BIT` (`bit 63`).
    /// Gives Core a wait-free single-load check when idle (zero mutex acquisition!).
    active_bits: CachePadded<AtomicU64>,
    /// Monotonic reset epoch stamped on every pending op while holding its shard lock.
    reset_epoch: CachePadded<AtomicU64>,
    /// Serializes only `push_reset` and reset-bit consumption in `drain_into` (never touched on
    /// steady-state depth/anchor/unavailable pushes or idle polls).
    reset_guard: Mutex<()>,
    shards: [CachePadded<Mutex<MailboxShard>>; MAILBOX_SHARDS],
}

impl Default for MooseDepthMailboxInner {
    fn default() -> Self {
        Self {
            active_bits: CachePadded(AtomicU64::new(0)),
            reset_epoch: CachePadded(AtomicU64::new(0)),
            reset_guard: Mutex::new(()),
            shards: std::array::from_fn(|_| CachePadded(Mutex::new(MailboxShard::default()))),
        }
    }
}

/// Bounded, latest-state coalescing mailbox for Moose depth stream updates.
///
/// Uses a lock-free atomic activity bitmask for zero-lock idle polling on Core's hot loop and
/// 32 cache-line-padded per-pair shards to eliminate single-lock contention during large depth
/// waves. Stores at most one pending authoritative state per subscribed direction (bounded by
/// [`MOOSE_DEPTH_STREAM_MAX_PAIRS`]):
/// - Newer `depth` books replace superseded pending books or anchors for the same direction.
/// - Matching `anchor` updates refresh a pending `depth` book's anchor and signed plan credentials
///   in place (preserving `book_block` and shared pre-encoded route tails).
/// - `unavailable` withdrawals immediately replace any pending book or anchor for that direction
///   and drain ahead of new books so withdrawals never queue behind obsolete depth waves.
/// - `reset` clears all pre-reset pending updates while preserving `Reset`-before-new-snapshot order.
#[derive(Clone, Default)]
pub struct MooseDepthMailbox {
    inner: Arc<MooseDepthMailboxInner>,
}

impl MooseDepthMailbox {
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if any coalesced depth events are waiting to be drained (100% lock-free).
    #[inline]
    pub fn has_pending(&self) -> bool {
        self.inner.active_bits.0.load(Ordering::Acquire) != 0
    }

    /// Coalesces a full `depth` book for `pair`. Returns `true` when transitioning empty -> non-empty.
    pub fn push_depth(
        &self,
        pair: ([u8; 20], [u8; 20]),
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
    ) -> bool {
        let idx = mailbox_shard_index(pair);
        let mut shard = self.inner.shards[idx]
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let reset_epoch = self.inner.reset_epoch.0.load(Ordering::Acquire);
        shard.pending.insert(
            pair,
            StampedDepthOp {
                reset_epoch,
                op: PendingDepthOp::Depth { epoch, depth },
            },
        );
        let prev = self
            .inner
            .active_bits
            .0
            .fetch_or(1u64 << idx, Ordering::AcqRel);
        prev == 0
    }

    /// Coalesces an `anchor` refresh for `upd.pair`. If a matching pending `depth` book is already
    /// queued in the current reset epoch, updates its anchor metadata and signed plan credentials
    /// in place; otherwise replaces the pending op with the latest anchor. Returns `true` when
    /// transitioning empty -> non-empty.
    pub fn push_anchor(&self, upd: MooseDepthAnchorUpdate) -> bool {
        let idx = mailbox_shard_index(upd.pair);
        let mut shard = self.inner.shards[idx]
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let reset_epoch = self.inner.reset_epoch.0.load(Ordering::Acquire);
        match shard.pending.get_mut(&upd.pair) {
            Some(StampedDepthOp {
                reset_epoch: entry_epoch,
                op: PendingDepthOp::Depth { depth, .. },
            }) if *entry_epoch == reset_epoch
                && depth
                    .stream
                    .as_ref()
                    .is_some_and(|s| s.material_id == upd.material_id) =>
            {
                let snap_mut = Arc::make_mut(depth);
                snap_mut.simulation_block = upd.block_number;
                if let Some(meta) = snap_mut.stream.as_mut() {
                    meta.anchor_block_hash = upd.block_hash;
                    meta.anchor_head_time_unix_ms = upd.head_time_unix_ms;
                    if let Some(plan) = meta.executable_plan.as_mut() {
                        plan.refresh_anchor(
                            upd.block_number,
                            upd.block_hash,
                            upd.quote_id,
                            upd.deadline,
                            upd.plan_signature,
                        );
                    }
                }
            }
            _ => {
                shard.pending.insert(
                    upd.pair,
                    StampedDepthOp {
                        reset_epoch,
                        op: PendingDepthOp::Anchor(Box::new(upd)),
                    },
                );
            }
        }
        let prev = self
            .inner
            .active_bits
            .0
            .fetch_or(1u64 << idx, Ordering::AcqRel);
        prev == 0
    }

    /// Coalesces an `unavailable` withdrawal for `pair`, immediately superseding any pending book
    /// or anchor. Returns `true` when transitioning empty -> non-empty.
    pub fn push_unavailable(&self, pair: ([u8; 20], [u8; 20])) -> bool {
        let idx = mailbox_shard_index(pair);
        let mut shard = self.inner.shards[idx]
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let reset_epoch = self.inner.reset_epoch.0.load(Ordering::Acquire);
        shard.pending.insert(
            pair,
            StampedDepthOp {
                reset_epoch,
                op: PendingDepthOp::Unavailable,
            },
        );
        let prev = self
            .inner
            .active_bits
            .0
            .fetch_or(1u64 << idx, Ordering::AcqRel);
        prev == 0
    }

    /// Records a fail-closed stream `reset`, discarding all obsolete pre-reset pending entries.
    /// Returns `true` when transitioning empty -> non-empty.
    pub fn push_reset(&self) -> bool {
        let (prev, new_epoch) = {
            let _rg = self
                .inner
                .reset_guard
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            // Set `MAILBOX_RESET_BIT` BEFORE bumping `reset_epoch` so any `drain_into` that
            // observes `new_epoch` is guaranteed to observe `MAILBOX_RESET_BIT` and emit
            // `Event::MooseDepthReset` ahead of any post-reset entries.
            let prev = self
                .inner
                .active_bits
                .0
                .fetch_or(MAILBOX_RESET_BIT, Ordering::AcqRel);
            let new_epoch = self.inner.reset_epoch.0.fetch_add(1, Ordering::AcqRel) + 1;
            (prev, new_epoch)
        };
        // Eagerly sweep obsolete pre-reset entries from dirty shards to release cached Arcs.
        let mut dirty = self.inner.active_bits.0.load(Ordering::Acquire) & MAILBOX_SHARD_MASK;
        while dirty != 0 {
            let idx = dirty.trailing_zeros() as usize;
            dirty &= dirty - 1;
            let mut shard = self.inner.shards[idx]
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            shard.pending.retain(|_, v| v.reset_epoch >= new_epoch);
            if shard.pending.is_empty() {
                self.inner
                    .active_bits
                    .0
                    .fetch_and(!(1u64 << idx), Ordering::AcqRel);
            }
        }
        prev == 0
    }

    /// Drains all coalesced pending depth events into `out` (reset first, then withdrawals, then
    /// anchors/books). Lock-free when idle; touches only dirty shards when non-empty. Returns the
    /// number of events appended.
    pub fn drain_into(&self, out: &mut Vec<Event>) -> usize {
        if self.inner.active_bits.0.load(Ordering::Acquire) == 0 {
            return 0;
        }
        let start_len = out.len();
        // Read `reset_epoch` BEFORE checking `MAILBOX_RESET_BIT`: because `push_reset` sets
        // `MAILBOX_RESET_BIT` before incrementing `reset_epoch`, observing an incremented epoch
        // guarantees we observe `MAILBOX_RESET_BIT` and emit `Event::MooseDepthReset` first.
        let mut drain_epoch = self.inner.reset_epoch.0.load(Ordering::Acquire);
        if (self.inner.active_bits.0.load(Ordering::Acquire) & MAILBOX_RESET_BIT) != 0 {
            let _rg = self
                .inner
                .reset_guard
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if (self
                .inner
                .active_bits
                .0
                .fetch_and(!MAILBOX_RESET_BIT, Ordering::AcqRel)
                & MAILBOX_RESET_BIT)
                != 0
            {
                out.push(Event::MooseDepthReset);
            }
            drain_epoch = self.inner.reset_epoch.0.load(Ordering::Acquire);
        }

        let body_start = out.len();
        let mut dirty = self.inner.active_bits.0.load(Ordering::Acquire) & MAILBOX_SHARD_MASK;
        while dirty != 0 {
            let idx = dirty.trailing_zeros() as usize;
            dirty &= dirty - 1;
            let mut shard = self.inner.shards[idx]
                .0
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if shard.pending.is_empty() {
                self.inner
                    .active_bits
                    .0
                    .fetch_and(!(1u64 << idx), Ordering::AcqRel);
                continue;
            }
            out.reserve(shard.pending.len());
            let mut future_epoch_entries = Vec::new();
            for (pair, stamped) in shard.pending.drain() {
                if stamped.reset_epoch < drain_epoch {
                    continue;
                }
                if stamped.reset_epoch > drain_epoch {
                    future_epoch_entries.push((pair, stamped));
                    continue;
                }
                match stamped.op {
                    PendingDepthOp::Unavailable => out.push(Event::MooseDepthUnavailable { pair }),
                    PendingDepthOp::Anchor(upd) => out.push(Event::MooseDepthAnchorUpdated(upd)),
                    PendingDepthOp::Depth { epoch, depth } => {
                        out.push(Event::MooseDepthUpdated { pair, epoch, depth })
                    }
                }
            }
            for (pair, stamped) in future_epoch_entries {
                shard.pending.insert(pair, stamped);
            }
            if shard.pending.is_empty() {
                self.inner
                    .active_bits
                    .0
                    .fetch_and(!(1u64 << idx), Ordering::AcqRel);
            }
        }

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
    async fn emit_depth(
        &self,
        pair: ([u8; 20], [u8; 20]),
        epoch: u64,
        depth: Arc<MooseDepthSnapshot>,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        match self {
            Self::Channel(tx) => tokio::select! {
                biased;
                _ = wait_shutdown(shutdown) => false,
                sent = tx.send_async(Event::MooseDepthUpdated { pair, epoch, depth }) => sent,
            },
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_depth(pair, epoch, depth) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
                true
            }
        }
    }

    #[inline]
    async fn emit_anchor(
        &self,
        upd: MooseDepthAnchorUpdate,
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        match self {
            Self::Channel(tx) => tokio::select! {
                biased;
                _ = wait_shutdown(shutdown) => false,
                sent = tx.send_async(Event::MooseDepthAnchorUpdated(Box::new(upd))) => sent,
            },
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_anchor(upd) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
                true
            }
        }
    }

    #[inline]
    async fn emit_unavailable(
        &self,
        pair: ([u8; 20], [u8; 20]),
        shutdown: &mut watch::Receiver<bool>,
    ) -> bool {
        match self {
            Self::Channel(tx) => tokio::select! {
                biased;
                _ = wait_shutdown(shutdown) => false,
                sent = tx.send_async(Event::MooseDepthUnavailable { pair }) => sent,
            },
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_unavailable(pair) {
                    let _ = wake_tx.try_send(Event::Wake);
                }
                true
            }
        }
    }

    #[inline]
    async fn emit_reset(&self, shutdown: &mut watch::Receiver<bool>) -> bool {
        match self {
            Self::Channel(tx) => tokio::select! {
                biased;
                _ = wait_shutdown(shutdown) => false,
                sent = tx.send_async(Event::MooseDepthReset) => sent,
            },
            Self::Mailbox { mailbox, wake_tx } => {
                if mailbox.push_reset() {
                    let _ = wake_tx.try_send(Event::Wake);
                }
                true
            }
        }
    }
}

/// Spawns a resilient, zero-polling background task maintaining one `POST /v1/depth/stream`
/// subscription and streaming signed executable `Event::MooseDepthUpdated`,
/// `Event::MooseDepthAnchorUpdated`, `Event::MooseDepthUnavailable`, and `Event::MooseDepthReset`
/// directly into `event_tx`.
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

/// Maximum raw NDJSON lines decoded together in one parallel wave before yielding back to
/// Tokio and applying state transitions in strict wire order.
const MOOSE_DEPTH_DECODE_BATCH_MAX: usize = 64;

#[derive(Clone)]
struct DepthDecodeContext {
    chain_id: u64,
    aggregator: [u8; 20],
    expected_signer: Option<[u8; 20]>,
    surplus_fees: Option<(u16, u16)>,
    exclude_pool: [u8; 20],
    token_decimals: Arc<HashMap<[u8; 20], u8>>,
}

enum PreparedDepthEvent {
    Heartbeat,
    SnapshotReady,
    Reset,
    Unavailable {
        pair: ([u8; 20], [u8; 20]),
    },
    Depth {
        pair: ([u8; 20], [u8; 20]),
        material_id: [u8; 32],
        max_input_be: [u8; 32],
        plan_deadline: u64,
        anchor_head_time_unix_ms: u64,
        snapshot: Option<Arc<MooseDepthSnapshot>>,
        signer_error: Option<String>,
    },
    Anchor {
        pair: ([u8; 20], [u8; 20]),
        material_id: [u8; 32],
        anchor: MooseDepthAnchor,
        quote_id: [u8; 32],
        deadline: u64,
        plan_signature: [u8; 97],
    },
}

fn depth_decode_parallelism() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .clamp(2, 8)
}

fn prepare_raw_depth_line(
    line: &[u8],
    ctx: &DepthDecodeContext,
) -> Result<PreparedDepthEvent> {
    match parse_depth_stream_line(line)? {
        MooseDepthStreamEvent::Heartbeat => Ok(PreparedDepthEvent::Heartbeat),
        MooseDepthStreamEvent::SnapshotReady => Ok(PreparedDepthEvent::SnapshotReady),
        MooseDepthStreamEvent::Reset => Ok(PreparedDepthEvent::Reset),
        MooseDepthStreamEvent::Unavailable { pair } => {
            Ok(PreparedDepthEvent::Unavailable { pair })
        }
        MooseDepthStreamEvent::Depth {
            pair,
            material_id,
            anchor,
            mut book,
        } => {
            book.executable_plan.surplus_fees = ctx.surplus_fees;
            let signer_error = ctx.expected_signer.and_then(|signer| {
                book.executable_plan
                    .verify_signer(ctx.chain_id, ctx.aggregator, signer)
                    .err()
                    .map(|e| e.to_string())
            });
            let max_input_be = book.executable_plan.max_input_be;
            let plan_deadline = book.executable_plan.deadline;
            let snapshot = if signer_error.is_none() {
                let lanes = if let Some(&dec) = ctx.token_decimals.get(&pair.0) {
                    extract_depth_lanes(&book.routes, dec, ctx.exclude_pool)
                } else {
                    warn!("Moose depth lacks input token decimals");
                    Vec::new()
                };
                if lanes.is_empty() {
                    None
                } else {
                    let est_exec = book
                        .gas_bands
                        .first()
                        .map(|b| b.gas_limit)
                        .unwrap_or(carlo_core::taker::MOOSE_MIN_EXECUTION_GAS);
                    let est_tx = est_exec
                        .saturating_add(book.executable_plan.pre_engine_buffer_gas);
                    Some(Arc::new(MooseDepthSnapshot {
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
                            executable_plan: Some(book.executable_plan),
                        }),
                    }))
                }
            } else {
                None
            };
            Ok(PreparedDepthEvent::Depth {
                pair,
                material_id,
                max_input_be,
                plan_deadline,
                anchor_head_time_unix_ms: anchor.head_time_unix_ms,
                snapshot,
                signer_error,
            })
        }
        MooseDepthStreamEvent::Anchor {
            pair,
            material_id,
            anchor,
            quote_id,
            deadline,
            plan_signature,
        } => Ok(PreparedDepthEvent::Anchor {
            pair,
            material_id,
            anchor,
            quote_id,
            deadline,
            plan_signature,
        }),
    }
}

/// Decodes, ABI-encodes, hashes, and ECDSA-verifies a batch of raw NDJSON lines in parallel
/// across Tokio's blocking pool (preserving exact wire order) when `raw_lines.len() >= 2`.
async fn prepare_raw_depth_batch(
    raw_lines: Vec<Vec<u8>>,
    ctx: &DepthDecodeContext,
) -> Vec<Result<PreparedDepthEvent>> {
    let total = raw_lines.len();
    if total == 0 {
        return Vec::new();
    }
    if total == 1 && raw_lines[0].len() <= 256 {
        return vec![prepare_raw_depth_line(&raw_lines[0], ctx)];
    }
    if total == 1 {
        let line = raw_lines.into_iter().next().unwrap();
        let ctx_c = ctx.clone();
        let res = match tokio::task::spawn_blocking(move || prepare_raw_depth_line(&line, &ctx_c))
            .await
        {
            Ok(r) => r,
            Err(err) => Err(anyhow!("depth decode worker panicked: {err}")),
        };
        return vec![res];
    }
    let workers = depth_decode_parallelism().min(total);
    let chunk_size = total.div_ceil(workers);
    let mut handles = Vec::with_capacity(workers);
    let mut iter = raw_lines.into_iter();
    while iter.len() > 0 {
        let chunk: Vec<Vec<u8>> = iter.by_ref().take(chunk_size).collect();
        let ctx_c = ctx.clone();
        handles.push(tokio::task::spawn_blocking(move || {
            chunk
                .iter()
                .map(|line| prepare_raw_depth_line(line, &ctx_c))
                .collect::<Vec<_>>()
        }));
    }
    let mut out = Vec::with_capacity(total);
    for h in handles {
        match h.await {
            Ok(part) => out.extend(part),
            Err(err) => out.push(Err(anyhow!("depth decode worker panicked: {err}"))),
        }
    }
    out
}

struct AnchorVerifyJob {
    run_offset: usize,
    cached_depth: Arc<MooseDepthSnapshot>,
    block_number: u64,
    block_hash: [u8; 32],
    quote_id: [u8; 32],
    deadline: u64,
    plan_signature: [u8; 97],
}

/// Parallelizes `secp256k1` ECDSA recovery across a contiguous burst of `Anchor` frames
/// (common on block boundaries across 100–1,024 pairs), returning per-offset verification results.
async fn verify_anchor_wave_parallel(
    jobs: Vec<AnchorVerifyJob>,
    run_len: usize,
    chain_id: u64,
    aggregator: [u8; 20],
    signer: [u8; 20],
) -> Vec<Option<std::result::Result<(), String>>> {
    let mut results: Vec<Option<std::result::Result<(), String>>> = vec![None; run_len];
    if jobs.is_empty() {
        return results;
    }
    let workers = depth_decode_parallelism().min(jobs.len());
    let chunk_size = jobs.len().div_ceil(workers);
    let mut handles = Vec::with_capacity(workers);
    let mut iter = jobs.into_iter();
    while iter.len() > 0 {
        let chunk: Vec<AnchorVerifyJob> = iter.by_ref().take(chunk_size).collect();
        let offsets: Vec<usize> = chunk.iter().map(|j| j.run_offset).collect();
        let h = tokio::task::spawn_blocking(move || {
            chunk
                .into_iter()
                .map(|job| {
                    let res = match job.cached_depth.executable_plan() {
                        Some(plan) => plan
                            .verify_anchor_signer(
                                chain_id,
                                aggregator,
                                signer,
                                job.block_number,
                                &job.block_hash,
                                &job.quote_id,
                                job.deadline,
                                &job.plan_signature,
                            )
                            .map_err(|e| e.to_string()),
                        None => Ok(()),
                    };
                    (job.run_offset, res)
                })
                .collect::<Vec<_>>()
        });
        handles.push((offsets, h));
    }
    for (offsets, h) in handles {
        match h.await {
            Ok(part) => {
                for (off, res) in part {
                    results[off] = Some(res);
                }
            }
            Err(err) => {
                let msg = format!("anchor verify worker panicked: {err}");
                for off in offsets {
                    results[off] = Some(Err(msg.clone()));
                }
            }
        }
    }
    results
}

fn spawn_moose_depth_stream_with_sink(
    client: MooseClient,
    cfg: MooseDepthStreamConfig,
    sink: DepthEventSink,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    let token_decimals = Arc::new(cfg.token_decimals.clone());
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

            let expected_signer = client.quote_signer();
            let surplus_fees = client.surplus_fee_params();
            let decode_ctx = DepthDecodeContext {
                chain_id: client.expected_chain_id(),
                aggregator: client.expected_aggregator(),
                expected_signer,
                surplus_fees,
                exclude_pool: cfg.exclude_pool,
                token_decimals: Arc::clone(&token_decimals),
            };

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
                        MooseDepthStreamOpenError::InvalidRequest(_) => Some(max_backoff),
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
                "connected to Moose executable /v1/depth/stream"
            );
            let connected_at = Instant::now();
            let mut snapshot_ready = false;

            let disconnect_reason: Option<String> = 'session: loop {
                let raw_batch_res = tokio::select! {
                    _ = wait_shutdown(&mut shutdown) => break 'session None,
                    batch = stream.next_raw_batch(MOOSE_DEPTH_DECODE_BATCH_MAX) => batch,
                };
                let raw_batch = match raw_batch_res {
                    Ok(lines) if lines.is_empty() => {
                        break 'session Some("stream closed by server (EOF)".to_owned());
                    }
                    Ok(lines) => lines,
                    Err(err) => break 'session Some(err.to_string()),
                };

                let prepared_batch = tokio::select! {
                    _ = wait_shutdown(&mut shutdown) => break 'session None,
                    res = prepare_raw_depth_batch(raw_batch, &decode_ctx) => res,
                };

                // Apply decoded events in strict wire order; pre-verify contiguous bursts of
                // `Anchor` signatures concurrently across blocking workers when `expected_signer`
                // is set.
                let mut anchor_preverified: Vec<Option<std::result::Result<(), String>>> =
                    Vec::new();
                let mut anchor_wave_start: usize = usize::MAX;
                let mut anchor_wave_end: usize = 0;

                for idx_in_batch in 0..prepared_batch.len() {
                    if let (Some(signer), Ok(PreparedDepthEvent::Anchor { .. })) =
                        (expected_signer, &prepared_batch[idx_in_batch])
                        && idx_in_batch >= anchor_wave_end
                    {
                        let mut end = idx_in_batch;
                        while end < prepared_batch.len()
                            && matches!(
                                &prepared_batch[end],
                                Ok(PreparedDepthEvent::Anchor { .. })
                            )
                        {
                            end += 1;
                        }
                        let run_len = end - idx_in_batch;
                        if run_len >= 2 {
                            let mut jobs = Vec::with_capacity(run_len);
                            for (offset, item) in
                                prepared_batch[idx_in_batch..end].iter().enumerate()
                            {
                                if let Ok(PreparedDepthEvent::Anchor {
                                    pair,
                                    material_id,
                                    anchor,
                                    quote_id,
                                    deadline,
                                    plan_signature,
                                }) = item
                                    && pair_to_idx.contains_key(pair)
                                    && let Some(tracked) = live_materials.get(pair)
                                    && tracked.material_id == *material_id
                                    && plan_signature[..32] == tracked.max_input_be
                                    && let Some(cached) = tracked.cached_depth.as_ref()
                                {
                                    jobs.push(AnchorVerifyJob {
                                        run_offset: offset,
                                        cached_depth: Arc::clone(cached),
                                        block_number: anchor.block_number,
                                        block_hash: anchor.block_hash,
                                        quote_id: *quote_id,
                                        deadline: *deadline,
                                        plan_signature: *plan_signature,
                                    });
                                }
                            }
                            if jobs.len() >= 2 {
                                anchor_preverified = tokio::select! {
                                    _ = wait_shutdown(&mut shutdown) => break 'session None,
                                    res = verify_anchor_wave_parallel(
                                        jobs,
                                        run_len,
                                        client.expected_chain_id(),
                                        client.expected_aggregator(),
                                        signer,
                                    ) => res,
                                };
                                anchor_wave_start = idx_in_batch;
                                anchor_wave_end = end;
                            }
                        }
                    }

                    // Take ownership via index after any wave lookahead finished reading `prepared_batch`.
                    let item = &prepared_batch[idx_in_batch];
                    match item {
                        Err(err) => break 'session Some(err.to_string()),
                        Ok(PreparedDepthEvent::Heartbeat) => {
                            if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                                backoff = initial_backoff;
                            }
                        }
                        Ok(PreparedDepthEvent::SnapshotReady) => {
                            if !snapshot_ready && seen_count != subscribed_len {
                                break 'session Some(format!(
                                    "incomplete initial Moose depth snapshot: received {seen_count}/{subscribed_len} directions before snapshot_ready"
                                ));
                            }
                            snapshot_ready = true;
                            debug!(
                                live_pairs = live_materials.len(),
                                subscribed_pairs = subscribed_len,
                                "Moose executable depth stream snapshot ready"
                            );
                        }
                        Ok(PreparedDepthEvent::Reset) => {
                            snapshot_ready = false;
                            seen_in_snapshot.fill(false);
                            seen_count = 0;
                            live_materials.clear();
                            if published_any {
                                if !sink.emit_reset(&mut shutdown).await {
                                    break 'session None;
                                }
                                published_any = false;
                            }
                        }
                        Ok(PreparedDepthEvent::Unavailable { pair }) => {
                            let pair = *pair;
                            let Some(&idx) = pair_to_idx.get(&pair) else {
                                break 'session Some(format!(
                                    "unsolicited unavailable direction {}->{} on Moose depth stream",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            };
                            if !snapshot_ready {
                                if seen_in_snapshot[idx] {
                                    break 'session Some(format!(
                                        "duplicate initial snapshot direction {}->{} before snapshot_ready",
                                        format_address(&pair.0),
                                        format_address(&pair.1)
                                    ));
                                }
                                seen_in_snapshot[idx] = true;
                                seen_count += 1;
                            }
                            live_materials.remove(&pair);
                            if !sink.emit_unavailable(pair, &mut shutdown).await {
                                break 'session None;
                            }
                        }
                        Ok(PreparedDepthEvent::Depth {
                            pair,
                            material_id,
                            max_input_be,
                            plan_deadline,
                            anchor_head_time_unix_ms,
                            snapshot,
                            signer_error,
                        }) => {
                            let pair = *pair;
                            let material_id = *material_id;
                            let max_input_be = *max_input_be;
                            let plan_deadline = *plan_deadline;
                            let anchor_head_time_unix_ms = *anchor_head_time_unix_ms;
                            let Some(&idx) = pair_to_idx.get(&pair) else {
                                break 'session Some(format!(
                                    "unsolicited depth direction {}->{} on Moose depth stream",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            };
                            if !snapshot_ready {
                                if seen_in_snapshot[idx] {
                                    break 'session Some(format!(
                                        "duplicate initial snapshot direction {}->{} before snapshot_ready",
                                        format_address(&pair.0),
                                        format_address(&pair.1)
                                    ));
                                }
                                seen_in_snapshot[idx] = true;
                                seen_count += 1;
                            }
                            if let Some(err) = signer_error {
                                client.invalidate_config_verification();
                                break 'session Some(format!(
                                    "Moose depth plan signature verification failed for {}->{}: {err}",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            let Some(depth) = snapshot.as_ref().map(Arc::clone) else {
                                live_materials.insert(
                                    pair,
                                    TrackedStreamBook {
                                        material_id,
                                        max_input_be,
                                        has_usable_depth: false,
                                        cached_depth: None,
                                    },
                                );
                                if !sink.emit_unavailable(pair, &mut shutdown).await {
                                    break 'session None;
                                }
                                continue;
                            };
                            let now_ms = unix_now_ns() / 1_000_000;
                            if !is_depth_version_fresh_unix_ms(
                                anchor_head_time_unix_ms,
                                plan_deadline,
                                now_ms,
                            ) {
                                live_materials.insert(
                                    pair,
                                    TrackedStreamBook {
                                        material_id,
                                        max_input_be,
                                        has_usable_depth: false,
                                        cached_depth: Some(depth),
                                    },
                                );
                                if !sink.emit_unavailable(pair, &mut shutdown).await {
                                    break 'session None;
                                }
                                continue;
                            }
                            live_materials.insert(
                                pair,
                                TrackedStreamBook {
                                    material_id,
                                    max_input_be,
                                    has_usable_depth: true,
                                    cached_depth: Some(Arc::clone(&depth)),
                                },
                            );
                            published_any = true;
                            if !sink.emit_depth(pair, 0, depth, &mut shutdown).await {
                                break 'session None;
                            }
                        }
                        Ok(PreparedDepthEvent::Anchor {
                            pair,
                            material_id,
                            anchor,
                            quote_id,
                            deadline,
                            plan_signature,
                        }) => {
                            let pair = *pair;
                            let material_id = *material_id;
                            let anchor = *anchor;
                            let quote_id = *quote_id;
                            let deadline = *deadline;
                            let plan_signature = *plan_signature;
                            if !pair_to_idx.contains_key(&pair) {
                                break 'session Some(format!(
                                    "unsolicited anchor direction {}->{} on Moose depth stream",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            let Some(tracked) = live_materials.get_mut(&pair) else {
                                break 'session Some(format!(
                                    "anchor missing prior depth book for {}->{}; reopening for fresh snapshot",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            };
                            if tracked.material_id != material_id {
                                break 'session Some(format!(
                                    "anchor materialId mismatch for {}->{}; reopening for fresh snapshot",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            if plan_signature[..32] != tracked.max_input_be {
                                break 'session Some(format!(
                                    "anchor signature maxInput prefix mismatch for {}->{}; reopening for fresh snapshot",
                                    format_address(&pair.0),
                                    format_address(&pair.1)
                                ));
                            }
                            if let Some(signer) = expected_signer {
                                let preverified = (idx_in_batch >= anchor_wave_start
                                    && idx_in_batch < anchor_wave_end)
                                    .then(|| {
                                        anchor_preverified
                                            .get(idx_in_batch - anchor_wave_start)
                                            .and_then(|r| r.as_ref())
                                    })
                                    .flatten();
                                let verify_err: Option<String> = match preverified {
                                    Some(Ok(())) => None,
                                    Some(Err(err)) => Some(err.clone()),
                                    None => tracked
                                        .cached_depth
                                        .as_ref()
                                        .and_then(|cached| cached.executable_plan())
                                        .and_then(|plan| {
                                            plan.verify_anchor_signer(
                                                client.expected_chain_id(),
                                                client.expected_aggregator(),
                                                signer,
                                                anchor.block_number,
                                                &anchor.block_hash,
                                                &quote_id,
                                                deadline,
                                                &plan_signature,
                                            )
                                            .err()
                                            .map(|e| e.to_string())
                                        }),
                                };
                                if let Some(err) = verify_err {
                                    client.invalidate_config_verification();
                                    break 'session Some(format!(
                                        "Moose anchor signature verification failed for {}->{}: {err}",
                                        format_address(&pair.0),
                                        format_address(&pair.1)
                                    ));
                                }
                            }
                            let now_ms = unix_now_ns() / 1_000_000;
                            if !is_depth_version_fresh_unix_ms(
                                anchor.head_time_unix_ms,
                                deadline,
                                now_ms,
                            ) {
                                if tracked.has_usable_depth {
                                    tracked.has_usable_depth = false;
                                    if !sink.emit_unavailable(pair, &mut shutdown).await {
                                        break 'session None;
                                    }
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
                                        if let Some(plan) = meta.executable_plan.as_mut() {
                                            plan.refresh_anchor(
                                                anchor.block_number,
                                                anchor.block_hash,
                                                quote_id,
                                                deadline,
                                                plan_signature,
                                            );
                                        }
                                    }
                                    let restored = Arc::new(restored);
                                    tracked.cached_depth = Some(Arc::clone(&restored));
                                    tracked.has_usable_depth = true;
                                    published_any = true;
                                    if !sink.emit_depth(pair, 0, restored, &mut shutdown).await {
                                        break 'session None;
                                    }
                                }
                                if snapshot_ready
                                    && connected_at.elapsed() >= Duration::from_secs(10)
                                {
                                    backoff = initial_backoff;
                                }
                                continue;
                            }
                            if !sink
                                .emit_anchor(
                                    MooseDepthAnchorUpdate {
                                        pair,
                                        epoch: 0,
                                        material_id,
                                        quote_id,
                                        deadline,
                                        block_number: anchor.block_number,
                                        block_hash: anchor.block_hash,
                                        head_time_unix_ms: anchor.head_time_unix_ms,
                                        plan_signature,
                                    },
                                    &mut shutdown,
                                )
                                .await
                            {
                                break 'session None;
                            }
                            if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                                backoff = initial_backoff;
                            }
                        }
                    }
                }
                // Yield cooperatively between multi-line waves so sibling tasks on the same Tokio
                // runtime remain responsive under sustained stream bursts.
                tokio::task::yield_now().await;
            };

            if *shutdown.borrow() {
                break;
            }

            if snapshot_ready && connected_at.elapsed() >= Duration::from_secs(10) {
                backoff = initial_backoff;
            }
            live_materials.clear();
            if published_any {
                if !sink.emit_reset(&mut shutdown).await {
                    break;
                }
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
    use carlo_core::wire::{
        MooseAbiCurve, MooseAbiHop, MooseAbiPool, MooseAbiRoute, compute_moose_direct_plan_hash,
        encode_moose_routes_abi_tail, encode_moose_xstocks_abi_tail, keccak256_abi_dynamic_tail,
        parse_int256_be, parse_uint256_be,
    };
    use flate2::read::GzDecoder;
    use std::io::Read;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    const WMON: [u8; 20] = [0x3b; 20];
    const USDC: [u8; 20] = [0x75; 20];
    const WETH: [u8; 20] = [0xee; 20];
    const AGG: [u8; 20] = [0xd1; 20];
    const DEX: [u8; 20] = [0x11; 20];
    const EXT_POOL: [u8; 20] = [0x80; 20];
    const CODE_HASH: [u8; 32] = [0x44; 32];

    fn now_ms() -> u64 {
        unix_now_ns() / 1_000_000
    }

    fn make_plan_sig(max_input: u128, tag_byte: u8) -> [u8; 97] {
        let mut sig = [0u8; 97];
        sig[..32].copy_from_slice(&parse_uint256_be(&max_input.to_string()).unwrap());
        sig[32..96].fill(tag_byte.max(1));
        sig[96] = 27;
        sig
    }

    fn compute_test_routes_hash(tin: [u8; 20], tout: [u8; 20], pool: [u8; 20], max_input: u128) -> [u8; 32] {
        let curve = MooseAbiCurve {
            input_scale_be: parse_uint256_be("1000000").unwrap(),
            output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
            r0_wad_be: parse_int256_be("120000000000000000000").unwrap(),
            r1_wad_be: parse_int256_be("-1000000000000").unwrap(),
            r2_wad_be: [0u8; 32],
            max_input_be: parse_uint256_be(&max_input.to_string()).unwrap(),
        };
        let routes = vec![MooseAbiRoute {
            curve,
            hops: vec![MooseAbiHop {
                token_in: tin,
                token_out: tout,
                pools: vec![MooseAbiPool {
                    dex: DEX,
                    pool,
                    input_target: pool,
                    code_hash: CODE_HASH,
                    data: vec![0x01, 0x02],
                    curve,
                }],
            }],
        }];
        keccak256_abi_dynamic_tail(&encode_moose_routes_abi_tail(&routes))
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
        let qid = format!("0x{}", hex::encode([mat_byte ^ (block_number as u8) | 1; 32]));
        let deadline = (head_time_unix_ms / 1_000) + 20;
        let rhash = format!("0x{}", hex::encode(compute_test_routes_hash(tin, tout, pool, max_input)));
        let sig = format!("0x{}", hex::encode(make_plan_sig(max_input, mat_byte)));
        format!(
            r#"{{"kind":"depth","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"{}","anchor":{{"blockNumber":{},"blockHash":"{}","headTimeUnixMs":{}}},"quoteId":"{}","deadline":{},"signature":"{}","routesHash":"{}","maxInput":"{}","gasBands":[{{"maxInput":"100000000","gasLimit":"{}"}},{{"maxInput":"{}","gasLimit":"{}"}}],"routes":[{{"curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}},"hops":[{{"tokenIn":"{}","tokenOut":"{}","pools":[{{"dex":"{}","pool":"{}","inputTarget":"{}","codeHash":"0x{}","data":"0x0102","curve":{{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"120000000000000000000","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"{}"}}}}]}}]}}],"xStocks":[]}}"#,
            format_address(&tin),
            format_address(&tout),
            mat,
            block_number,
            bhash,
            head_time_unix_ms,
            qid,
            deadline,
            sig,
            rhash,
            max_input,
            gas_limit,
            max_input,
            gas_limit + 120_000,
            max_input,
            format_address(&tin),
            format_address(&tout),
            format_address(&DEX),
            format_address(&pool),
            format_address(&pool),
            hex::encode(CODE_HASH),
            max_input,
        )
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
        depth_line_for_pool(
            tin,
            tout,
            EXT_POOL,
            mat_byte,
            block_number,
            head_time_unix_ms,
            max_input,
            gas_limit,
        )
    }

    fn anchor_line(
        tin: [u8; 20],
        tout: [u8; 20],
        mat_byte: u8,
        block_number: u64,
        head_time_unix_ms: u64,
        max_input: u128,
    ) -> String {
        let qid = format!("0x{}", hex::encode([mat_byte ^ (block_number as u8) | 1; 32]));
        let deadline = (head_time_unix_ms / 1_000) + 20;
        let sig = format!("0x{}", hex::encode(make_plan_sig(max_input, block_number as u8)));
        format!(
            r#"{{"kind":"anchor","pair":{{"tokenIn":"{}","tokenOut":"{}"}},"materialId":"0x{}","anchor":{{"blockNumber":{},"blockHash":"0x{}","headTimeUnixMs":{}}},"quoteId":"{}","deadline":{},"signature":"{}"}}"#,
            format_address(&tin),
            format_address(&tout),
            hex::encode([mat_byte; 32]),
            block_number,
            hex::encode([block_number as u8; 32]),
            head_time_unix_ms,
            qid,
            deadline,
            sig,
        )
    }

    #[test]
    fn normalizes_deduplicates_and_validates_depth_stream_pairs_and_gzips_large_requests() {
        let norm = normalize_depth_stream_pairs(
            &[([0u8; 20], USDC), (WMON, USDC), (USDC, [0u8; 20])],
            WMON,
        )
        .unwrap();
        assert_eq!(norm, vec![(WMON, USDC), (USDC, WMON)]);

        assert!(normalize_depth_stream_pairs(&[([0u8; 20], WMON)], WMON).is_err());
        assert!(normalize_depth_stream_pairs(&[], WMON).is_err());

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
    fn anchor_freshness_matches_moose_12s_lifetime_deadline_and_2s_future_skew() {
        let now = 1_750_000_000_000u64;
        assert!(is_anchor_fresh_unix_ms(now, now));
        assert!(is_anchor_fresh_unix_ms(now - 11_999, now));
        assert!(!is_anchor_fresh_unix_ms(now - 12_000, now));
        assert!(is_anchor_fresh_unix_ms(now + 2_000, now));
        assert!(!is_anchor_fresh_unix_ms(now + 2_001, now));
        assert!(is_depth_version_fresh_unix_ms(now, (now / 1_000) + 1, now));
        assert!(!is_depth_version_fresh_unix_ms(now, now / 1_000, now));
    }

    #[test]
    fn parses_executable_depth_events_and_rejects_bad_routes_hash_or_sig_prefix() {
        let ts = now_ms();
        let line = depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 600_000);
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
        assert_eq!(book.executable_plan.token_in, USDC);
        assert_eq!(book.executable_plan.token_out, WMON);
        assert_eq!(book.executable_plan.routes_hash, book.routes_hash);

        // Tampered routesHash fails closed immediately.
        let bad_hash_line = line.replace(
            &format!("0x{}", hex::encode(book.routes_hash)),
            &format!("0x{}", hex::encode([0x99u8; 32])),
        );
        assert!(parse_depth_stream_line(bad_hash_line.as_bytes()).is_err());

        // Mismatched signature maxInput prefix fails closed immediately.
        let wrong_sig = format!("0x{}", hex::encode(make_plan_sig(123_456, 0xaa)));
        let orig_sig = format!("0x{}", hex::encode(make_plan_sig(5_000_000_000, 0xaa)));
        let bad_sig_line = line.replace(&orig_sig, &wrong_sig);
        assert!(parse_depth_stream_line(bad_sig_line.as_bytes()).is_err());

        // Unknown event kind fails closed.
        assert!(parse_depth_stream_line(br#"{"kind":"unknown"}"#).is_err());
    }

    #[test]
    fn mock_stream_handles_gzip_executable_depth_anchor_unavailable_reset_429_mismatch_and_silence() {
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
                    let body = r#"{"error":{"code":"busy","message":"rate limited","retryable":true}}"#;
                    let resp = format!(
                        "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nRetry-After: 1\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }

                // Attempt 2: gzip-compressed NDJSON stream
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let payload = format!(
                        "{}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n{{\"kind\":\"heartbeat\"}}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"reset\"}}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n",
                        depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 600_000),
                        format_address(&USDC),
                        format_address(&WETH),
                        anchor_line(USDC, WMON, 0xaa, 101, ts + 400, 5_000_000_000),
                        format_address(&USDC),
                        format_address(&WMON),
                        format_address(&USDC),
                        format_address(&WMON),
                        depth_line(USDC, WETH, 0xbb, 102, ts + 800, 3_000_000_000, 750_000),
                        // Wrong materialId for USDC->WETH triggers fail-closed reset & reconnect!
                        anchor_line(USDC, WETH, 0xcc, 103, ts + 1200, 3_000_000_000),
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

                // Attempt 3: complete snapshot then silence timeout
                {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut req_buf = [0u8; 4096];
                    let _ = sock.read(&mut req_buf).await.unwrap();
                    let ts = now_ms();
                    let line = format!(
                        "{}\n{{\"kind\":\"unavailable\",\"pair\":{{\"tokenIn\":\"{}\",\"tokenOut\":\"{}\"}}}}\n{{\"kind\":\"snapshot_ready\"}}\n",
                        depth_line(USDC, WMON, 0xdd, 105, ts, 4_000_000_000, 610_000),
                        format_address(&USDC),
                        format_address(&WETH),
                    );
                    let headers = "HTTP/1.1 200 OK\r\nContent-Type: application/x-ndjson\r\nTransfer-Encoding: chunked\r\n\r\n";
                    let chunk = format!("{:x}\r\n{}\r\n", line.len(), line);
                    sock.write_all(headers.as_bytes()).await.unwrap();
                    sock.write_all(chunk.as_bytes()).await.unwrap();
                    sock.flush().await.unwrap();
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
            client.set_surplus_fee_params(0,0);
            let (tx, mut rx) = event_channel(64);
            let (sd_tx, sd_rx) = watch::channel(false);
            let decimals = HashMap::from([(USDC, 6), (WMON, 18), (WETH, 18)]);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON), (USDC, WETH)],
                    wmon: WMON,
                    exclude_pool: [0x99; 20],
                    token_decimals: decimals,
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
            match &received[0] {
                Event::MooseDepthUpdated { pair, epoch, depth } => {
                    assert_eq!(pair, &(USDC, WMON));
                    assert_eq!(epoch, &0);
                    assert_eq!(depth.simulation_block, 100);
                    assert_eq!(depth.book_block(), 100);
                    assert_eq!(depth.estimate_engine_gas_for(50_000_000), Some(600_000));
                    assert_eq!(depth.estimate_engine_gas_for(500_000_000), Some(720_000));
                    assert_eq!(depth.estimate_engine_gas_for(5_000_000_001), None);
                    assert!(depth.executable_plan().is_some());
                    assert_eq!(depth.stream.as_ref().unwrap().material_id, [0xaa; 32]);
                }
                other => panic!(
                    "expected MooseDepthUpdated at [0], got {:?}",
                    std::mem::discriminant(other)
                ),
            }
            assert!(matches!(
                received[1],
                Event::MooseDepthUnavailable { pair } if pair == (USDC, WETH)
            ));
            match &received[2] {
                Event::MooseDepthAnchorUpdated(a) => {
                    assert_eq!(a.pair, (USDC, WMON));
                    assert_eq!(a.material_id, [0xaa; 32]);
                    assert_eq!(a.block_number, 101);
                    assert_eq!(a.plan_signature, make_plan_sig(5_000_000_000, 101));
                }
                _ => panic!("expected MooseDepthAnchorUpdated at [2]"),
            }
            assert!(matches!(received[4], Event::MooseDepthReset));
            assert!(matches!(received[7], Event::MooseDepthReset));
            assert!(matches!(received[10], Event::MooseDepthReset));
        });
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
                    depth_line_for_pool(USDC, WMON, own_pool, 0xa1, 100, ts, 5_000_000_000, 600_000),
                    depth_line_for_pool(USDC, WETH, EXT_POOL, 0xb2, 100, ts, 5_000_000_000, 600_000),
                    anchor_line(USDC, WMON, 0xa1, 101, ts + 300, 5_000_000_000),
                    anchor_line(USDC, WMON, 0xa1, 102, ts + 600, 5_000_000_000),
                    anchor_line(USDC, WETH, 0xb2, 102, ts + 600, 5_000_000_000),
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
            client.set_surplus_fee_params(0,0);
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

            assert_eq!(connects.load(Ordering::SeqCst), 1);
            assert!(!received.iter().any(|e| matches!(e, Event::MooseDepthReset)));
            assert_eq!(received.len(), 3);
            assert!(matches!(
                &received[2],
                Event::MooseDepthAnchorUpdated(a) if a.pair == (USDC, WETH) && a.block_number == 102
            ));
        });
    }

    #[test]
    fn moose_depth_mailbox_coalesces_books_anchors_withdrawals_and_resets() {
        let mb = MooseDepthMailbox::new();
        let make_book = |mat_byte: u8, block: u64| {
            let max_in = 1_000_000u128;
            let max_be = parse_uint256_be(&max_in.to_string()).unwrap();
            let plan = MooseExecutablePlan {
                token_in: USDC,
                token_out: WMON,
                max_input_be: max_be,
                quote_id: [mat_byte; 32],
                deadline: 1_750_000_020,
                anchor_block_number: block,
                anchor_block_hash: [block as u8; 32],
                plan_signature: make_plan_sig(max_in, mat_byte),
                routes_abi_tail: Arc::from(vec![0u8; 32]),
                xstocks_abi_tail: Arc::from(encode_moose_xstocks_abi_tail(&[])),
                routes_hash: [0x22; 32],
                xstocks_hash: keccak256_abi_dynamic_tail(&encode_moose_xstocks_abi_tail(&[])),
                pre_engine_buffer_gas: 925_000,
                shared_depth_trigger_raw: None,
                surplus_fees: Some((0, 0)),
            };
            Arc::new(MooseDepthSnapshot {
                lanes: vec![],
                routes: vec![],
                simulation_block: block,
                est_tx_gas: 1_500_000,
                est_execution_gas: 600_000,
                stream: Some(MooseDepthStreamMeta {
                    material_id: [mat_byte; 32],
                    routes_hash: [0x22; 32],
                    anchor_block_hash: [block as u8; 32],
                    anchor_head_time_unix_ms: 1_750_000_000_000 + block,
                    book_block: block,
                    max_input_raw: max_in,
                    gas_bands: vec![],
                    executable_plan: Some(plan),
                }),
            })
        };

        let new_sig = make_plan_sig(1_000_000, 0xee);
        assert!(mb.push_depth((USDC, WMON), 0, make_book(0xaa, 100)));
        assert!(!mb.push_depth((USDC, WMON), 0, make_book(0xbb, 101)));
        assert!(!mb.push_anchor(MooseDepthAnchorUpdate {
            pair: (USDC, WMON),
            epoch: 0,
            material_id: [0xbb; 32],
            quote_id: [0x77; 32],
            deadline: 1_750_000_030,
            block_number: 102,
            block_hash: [0x66; 32],
            head_time_unix_ms: 1_750_000_000_500,
            plan_signature: new_sig,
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
                let plan = depth.executable_plan().unwrap();
                assert_eq!(plan.quote_id, [0x77; 32]);
                assert_eq!(plan.deadline, 1_750_000_030);
                assert_eq!(plan.anchor_block_number, 102);
                assert_eq!(plan.anchor_block_hash, [0x66; 32]);
                assert_eq!(plan.plan_signature, new_sig);
            }
            _ => panic!("expected coalesced MooseDepthUpdated at [1]"),
        }
        assert!(!mb.has_pending());
    }

    #[test]
    fn stale_anchor_recovers_usable_depth_with_refreshed_plan_signature_on_fresh_anchor() {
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
                let stale_ts = ts.saturating_sub(60_000);
                let payload = format!(
                    "{}\n{{\"kind\":\"snapshot_ready\"}}\n{}\n{}\n",
                    depth_line(USDC, WMON, 0xaa, 100, ts, 5_000_000_000, 600_000),
                    anchor_line(USDC, WMON, 0xaa, 101, stale_ts, 5_000_000_000),
                    anchor_line(USDC, WMON, 0xaa, 102, ts + 200, 5_000_000_000),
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
            client.set_surplus_fee_params(0,0);
            let (tx, mut rx) = event_channel(32);
            let (sd_tx, sd_rx) = watch::channel(false);
            let handle = spawn_moose_depth_stream(
                client,
                MooseDepthStreamConfig {
                    pairs: vec![(USDC, WMON)],
                    wmon: WMON,
                    exclude_pool: [0x99; 20],
                    token_decimals: HashMap::from([(USDC, 6u8), (WMON, 18u8)]),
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

            assert!(received.len() >= 3);
            match &received[2] {
                Event::MooseDepthUpdated { pair, depth, .. } => {
                    assert_eq!(pair, &(USDC, WMON));
                    assert_eq!(depth.simulation_block, 102);
                    assert_eq!(depth.book_block(), 100);
                    let plan = depth.executable_plan().unwrap();
                    assert_eq!(plan.anchor_block_number, 102);
                    assert_eq!(plan.plan_signature, make_plan_sig(5_000_000_000, 102));
                }
                _ => panic!("expected recovered MooseDepthUpdated at [2]"),
            }
        });
    }

    #[test]
    fn verifies_eip191_quote_signer_on_depth_and_anchor_frames_and_rejects_forgeries() {
        let signer = carlo_core::signer::LocalSigner::from_hex(
            "0x0000000000000000000000000000000000000000000000000000000000005151",
        )
        .unwrap();
        let signer_addr = signer.address();

        let sign_plan = |max_in: u128,
                         qid: [u8; 32],
                         dl: u64,
                         blk: u64,
                         bhash: [u8; 32],
                         rhash: [u8; 32]|
         -> [u8; 97] {
            let max_be = parse_uint256_be(&max_in.to_string()).unwrap();
            let xstocks_hash = keccak256_abi_dynamic_tail(&encode_moose_xstocks_abi_tail(&[]));
            let ph = compute_moose_direct_plan_hash(
                143,
                AGG,
                USDC,
                WMON,
                &max_be,
                &qid,
                dl,
                blk,
                &bhash,
                &rhash,
                &xstocks_hash,
            );
            let sig65 = signer.sign_eip191_hash(&ph);
            let mut sig = [0u8; 97];
            sig[..32].copy_from_slice(&max_be);
            sig[32..97].copy_from_slice(&sig65);
            sig
        };

        let ts = now_ms();
        let max_in = 5_000_000_000u128;
        let rhash = compute_test_routes_hash(USDC, WMON, EXT_POOL, max_in);
        let qid1 = [0x11; 32];
        let dl1 = (ts / 1_000) + 20;
        let bhash1 = [100u8; 32];
        let sig1 = sign_plan(max_in, qid1, dl1, 100, bhash1, rhash);

        let valid_depth = depth_line(USDC, WMON, 0xaa, 100, ts, max_in, 600_000)
            .replace(
                &format!("0x{}", hex::encode([0xaa ^ 100u8 | 1; 32])),
                &format!("0x{}", hex::encode(qid1)),
            )
            .replace(
                &format!("0x{}", hex::encode(make_plan_sig(max_in, 0xaa))),
                &format!("0x{}", hex::encode(sig1)),
            );
        let parsed = parse_depth_stream_line(valid_depth.as_bytes()).unwrap();
        let MooseDepthStreamEvent::Depth { book, .. } = parsed else {
            panic!("expected Depth");
        };
        assert!(book.executable_plan.verify_signer(143, AGG, signer_addr).is_ok());
        assert!(book.executable_plan.verify_signer(143, AGG, [0x99; 20]).is_err());

        // Also verify zero-allocation anchor signer verification on an updated block/quoteId/deadline.
        let qid2 = [0x22; 32];
        let dl2 = dl1 + 4;
        let bhash2 = [101u8; 32];
        let sig2 = sign_plan(max_in, qid2, dl2, 101, bhash2, rhash);
        assert!(
            book.executable_plan
                .verify_anchor_signer(143, AGG, signer_addr, 101, &bhash2, &qid2, dl2, &sig2)
                .is_ok()
        );
        assert!(
            book.executable_plan
                .verify_anchor_signer(143, AGG, signer_addr, 102, &bhash2, &qid2, dl2, &sig2)
                .is_err()
        );
    }

    #[test]
    fn sharded_depth_mailbox_concurrent_stress_and_reset_epoch_ordering() {
        use std::sync::atomic::AtomicBool;

        let mb = MooseDepthMailbox::new();
        assert!(!mb.has_pending());

        // Single-threaded reset ordering: pre-reset depth is discarded while post-reset depth
        // drains strictly AFTER `Event::MooseDepthReset`.
        let p_old = ([0x01; 20], [0x02; 20]);
        let p_new = ([0x03; 20], [0x04; 20]);
        let snap_template = Arc::new(MooseDepthSnapshot {
            lanes: Vec::new(),
            routes: Vec::new(),
            simulation_block: 100,
            est_tx_gas: 300_000,
            est_execution_gas: 250_000,
            stream: None,
        });
        assert!(mb.push_depth(p_old, 1, Arc::clone(&snap_template)));
        assert!(!mb.push_reset());
        assert!(!mb.push_depth(p_new, 2, Arc::clone(&snap_template)));
        assert!(mb.has_pending());
        let mut out = Vec::new();
        let drained = mb.drain_into(&mut out);
        assert_eq!(drained, 2);
        assert!(matches!(out[0], Event::MooseDepthReset));
        assert!(matches!(out[1], Event::MooseDepthUpdated { pair, epoch: 2, .. } if pair == p_new));
        assert!(!mb.has_pending());

        // Multi-threaded producer + reset stress across 64 pairs spanning all 32 shards.
        let done = Arc::new(AtomicBool::new(false));
        let mut producers = Vec::new();
        for t in 0..4u8 {
            let mb_c = mb.clone();
            let snap_c = Arc::clone(&snap_template);
            producers.push(std::thread::spawn(move || {
                for iter in 0..200u64 {
                    let pair = ([t.wrapping_mul(16).wrapping_add((iter % 16) as u8); 20], [0xee; 20]);
                    match iter % 5 {
                        0 | 1 => {
                            let _ = mb_c.push_depth(pair, iter, Arc::clone(&snap_c));
                        }
                        2 => {
                            let _ = mb_c.push_unavailable(pair);
                        }
                        3 => {
                            let _ = mb_c.push_anchor(MooseDepthAnchorUpdate {
                                pair,
                                epoch: iter,
                                material_id: [1u8; 32],
                                quote_id: [2u8; 32],
                                deadline: 9_999_999_999,
                                block_number: iter,
                                block_hash: [3u8; 32],
                                head_time_unix_ms: 0,
                                plan_signature: [0u8; 97],
                            });
                        }
                        _ => {
                            if t == 0 && iter % 25 == 4 {
                                let _ = mb_c.push_reset();
                            } else {
                                let _ = mb_c.push_depth(pair, iter, Arc::clone(&snap_c));
                            }
                        }
                    }
                }
            }));
        }

        let mb_cons = mb.clone();
        let done_c = Arc::clone(&done);
        let consumer = std::thread::spawn(move || {
            let mut buf = Vec::new();
            let mut total = 0usize;
            while !done_c.load(Ordering::Acquire) || mb_cons.has_pending() {
                buf.clear();
                let n = mb_cons.drain_into(&mut buf);
                if n > 0 {
                    // Within any drained wave, withdrawals must always precede anchors/books
                    // after any leading Reset.
                    let body_start = usize::from(matches!(buf[0], Event::MooseDepthReset));
                    let mut saw_non_unavail = false;
                    for ev in &buf[body_start..] {
                        assert!(!matches!(ev, Event::MooseDepthReset));
                        if matches!(ev, Event::MooseDepthUnavailable { .. }) {
                            assert!(
                                !saw_non_unavail,
                                "withdrawals must be partitioned ahead of books/anchors"
                            );
                        } else {
                            saw_non_unavail = true;
                        }
                    }
                    total += n;
                } else {
                    std::thread::yield_now();
                }
            }
            total
        });

        for p in producers {
            p.join().unwrap();
        }
        done.store(true, Ordering::Release);
        let total = consumer.join().unwrap();
        assert!(total > 0);
        assert!(!mb.has_pending());
    }

    #[tokio::test]
    async fn parallel_depth_and_anchor_wave_preserves_order_and_fails_closed_on_forged_sig() {
        let signer = carlo_core::signer::LocalSigner::from_hex(
            "0x0000000000000000000000000000000000000000000000000000000000005151",
        )
        .unwrap();
        let signer_addr = signer.address();

        let sign_plan = |token_in: [u8; 20],
                         token_out: [u8; 20],
                         max_in: u128,
                         qid: [u8; 32],
                         dl: u64,
                         blk: u64,
                         bhash: [u8; 32],
                         rhash: [u8; 32]|
         -> [u8; 97] {
            let max_be = parse_uint256_be(&max_in.to_string()).unwrap();
            let xstocks_hash = keccak256_abi_dynamic_tail(&encode_moose_xstocks_abi_tail(&[]));
            let ph = compute_moose_direct_plan_hash(
                143,
                AGG,
                token_in,
                token_out,
                &max_be,
                &qid,
                dl,
                blk,
                &bhash,
                &rhash,
                &xstocks_hash,
            );
            let sig65 = signer.sign_eip191_hash(&ph);
            let mut sig = [0u8; 97];
            sig[..32].copy_from_slice(&max_be);
            sig[32..97].copy_from_slice(&sig65);
            sig
        };

        let mut token_decimals = HashMap::new();
        let mut raw_lines = Vec::new();
        let mut expected_pairs = Vec::new();
        let mut rhashes = Vec::new();
        let ts = now_ms();
        let max_in = 5_000_000_000u128;
        let dl1 = (ts / 1_000) + 20;

        for idx in 0..6u8 {
            let token_in = [0x10 + idx; 20];
            let token_out = [0x80 + idx; 20];
            let mat = 0x20 + idx;
            let blk = 200 + u64::from(idx);
            let bhash = [blk as u8; 32];
            token_decimals.insert(token_in, 6);
            expected_pairs.push((token_in, token_out));

            let rhash = compute_test_routes_hash(token_in, token_out, EXT_POOL, max_in);
            rhashes.push(rhash);
            let qid = [0x40 + idx; 32];
            let sig = sign_plan(token_in, token_out, max_in, qid, dl1, blk, bhash, rhash);
            let base = depth_line(token_in, token_out, mat, blk, ts, max_in, 600_000);
            let default_qid = [mat ^ (blk as u8) | 1; 32];
            let signed_line = base
                .replace(
                    &format!("0x{}", hex::encode(default_qid)),
                    &format!("0x{}", hex::encode(qid)),
                )
                .replace(
                    &format!("0x{}", hex::encode(make_plan_sig(max_in, mat))),
                    &format!("0x{}", hex::encode(sig)),
                );
            raw_lines.push(signed_line.into_bytes());
        }

        let ctx = DepthDecodeContext {
            chain_id: 143,
            aggregator: AGG,
            expected_signer: Some(signer_addr),
            surplus_fees: None,
            exclude_pool: [0u8; 20],
            token_decimals: Arc::new(token_decimals),
        };
        let prepared = prepare_raw_depth_batch(raw_lines, &ctx).await;
        assert_eq!(prepared.len(), 6);

        let mut jobs = Vec::new();
        for (idx, item) in prepared.into_iter().enumerate() {
            let PreparedDepthEvent::Depth {
                pair,
                snapshot,
                signer_error,
                ..
            } = item.unwrap()
            else {
                panic!("expected PreparedDepthEvent::Depth");
            };
            assert_eq!(pair, expected_pairs[idx]);
            assert!(
                signer_error.is_none(),
                "unexpected signer error at {idx}: {signer_error:?}"
            );
            let snap = snapshot.expect("valid snapshot");
            let bhash = [0x70 + idx as u8; 32];
            let qid = [0x90 + idx as u8; 32];
            let dl2 = dl1 + 5;
            let mut sig2 = sign_plan(
                pair.0,
                pair.1,
                max_in,
                qid,
                dl2,
                300 + idx as u64,
                bhash,
                rhashes[idx],
            );
            if idx == 3 {
                // Corrupt signature mid-wave to verify exact per-offset fail-closed reporting.
                sig2[40] ^= 0xff;
            }
            jobs.push(AnchorVerifyJob {
                run_offset: idx,
                cached_depth: snap,
                block_number: 300 + idx as u64,
                block_hash: bhash,
                quote_id: qid,
                deadline: dl2,
                plan_signature: sig2,
            });
        }

        let anchor_res = verify_anchor_wave_parallel(jobs, 6, 143, AGG, signer_addr).await;
        for (idx, res) in anchor_res.iter().enumerate() {
            if idx == 3 {
                assert!(
                    matches!(res, Some(Err(_))),
                    "corrupted anchor at offset 3 must fail closed"
                );
            } else {
                assert!(
                    matches!(res, Some(Ok(()))),
                    "valid anchor at offset {idx} must pass"
                );
            }
        }
    }
}
