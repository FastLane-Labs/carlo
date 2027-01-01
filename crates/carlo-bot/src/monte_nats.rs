//! Lightweight Core NATS subscriber that consumes Monte's live streams and emits [`SignalDelta`]
//! events directly into [`crate::runtime::EventSender`].
//!
//! Preserves Monte source identity, session/sequence monotonicity, source timestamps,
//! wildcard collision protection, and explicit fail-closed invalidation on `null` / invalid marks.

#[cfg(test)]
use crate::protocol::Event;
use crate::runtime::EventSender;
use crate::signals::{SignalDelta, SignalState, scoped_key};
use anyhow::{Context, Result, anyhow, bail};
use monte_core::nats_auth::{self, NatsAuth};
use monte_core::signal_envelope::{SignalEnvelope, SignalOutputValue};
pub use monte_core::strategy_subjects::default_status_subject;
use monte_core::strategy_telemetry::{StrategyActorSnapshot, StrategyPositionSnapshot};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tracing::{info, warn};

#[derive(Debug, Deserialize)]
struct MonteStrategyStatus {
    #[serde(default)]
    strategy_id: String,
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    timestamp_ns: Option<u64>,
    #[serde(default)]
    sequence: Option<u64>,
    #[serde(default)]
    feeds_valid: bool,
    #[serde(default)]
    actors: Vec<StrategyActorSnapshot>,
    #[serde(default)]
    positions: Vec<StrategyPositionSnapshot>,
}

#[derive(Debug, Deserialize)]
struct DirectValuationSingle {
    #[serde(alias = "key", alias = "token")]
    symbol: String,
    #[serde(default)]
    price_usd: Option<f64>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct SideControl {
    bid: bool,
    ask: bool,
}

#[derive(Debug, Deserialize)]
struct DirectSideControlBatch {
    sides: HashMap<String, Option<SideControl>>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DirectValuationBatch {
    prices: HashMap<String, Option<f64>>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DirectShortSingle {
    #[serde(alias = "symbol", alias = "key")]
    instrument: String,
    #[serde(alias = "position_units", alias = "net_external_units")]
    position: f64,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DirectShortBatch {
    positions: HashMap<String, f64>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DirectTakerRateSingle {
    #[serde(alias = "pair", alias = "symbol")]
    key: String,
    #[serde(default, alias = "market_rate", alias = "price")]
    rate: Option<f64>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DirectTakerRateBatch {
    rates: HashMap<String, Option<f64>>,
    #[serde(default = "default_true")]
    valid: bool,
    #[serde(default)]
    timestamp_ns: Option<u64>,
}

fn default_true() -> bool {
    true
}

type UnscopedOwner = (&'static str, String);

const TRACKER_SHARDS: usize = 16;

#[repr(align(64))]
struct CachePadded<T>(T);

#[inline]
fn tracker_shard_1(a: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in a.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (TRACKER_SHARDS - 1)
}

#[inline]
fn tracker_shard_2(a: &str, b: &str) -> usize {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in a.as_bytes() {
        h ^= u64::from(byte);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h ^= 0xff;
    h = h.wrapping_mul(0x0000_0100_0000_01b3);
    for &byte in b.as_bytes() {
        h ^= u64::from(byte);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    (h as usize) & (TRACKER_SHARDS - 1)
}

type StrategySessionShard = CachePadded<Mutex<HashMap<String, (String, u64)>>>;
type SignalRunnerSessionShard =
    CachePadded<Mutex<HashMap<String, HashMap<String, (String, u64)>>>>;
type UnscopedOwnerShard =
    CachePadded<RwLock<HashMap<&'static str, HashMap<String, Option<UnscopedOwner>>>>>;

#[derive(Clone)]
pub struct StrategyStreamTracker {
    strategy_sessions: Arc<[StrategySessionShard; TRACKER_SHARDS]>,
    signal_runner_sessions: Arc<[SignalRunnerSessionShard; TRACKER_SHARDS]>,
    allowed_strategies: Arc<HashSet<String>>,
    accept_valuations: bool,
    unscoped_owners: Arc<[UnscopedOwnerShard; TRACKER_SHARDS]>,
    known_valuation_keys: Arc<HashSet<String>>,
}

impl Default for StrategyStreamTracker {
    fn default() -> Self {
        Self::new(&[], false)
    }
}

impl StrategyStreamTracker {
    pub fn new(allowed_strategy_ids: &[String], accept_valuations: bool) -> Self {
        Self::new_with_known_keys(allowed_strategy_ids, HashSet::new(), accept_valuations)
    }

    pub fn new_with_known_keys(
        allowed_strategy_ids: &[String],
        known_valuation_keys: HashSet<String>,
        accept_valuations: bool,
    ) -> Self {
        let allowed: HashSet<String> = allowed_strategy_ids
            .iter()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .collect();
        Self {
            strategy_sessions: Arc::new(std::array::from_fn(|_| {
                CachePadded(Mutex::new(HashMap::new()))
            })),
            signal_runner_sessions: Arc::new(std::array::from_fn(|_| {
                CachePadded(Mutex::new(HashMap::new()))
            })),
            allowed_strategies: Arc::new(allowed),
            accept_valuations,
            unscoped_owners: Arc::new(std::array::from_fn(|_| {
                CachePadded(RwLock::new(HashMap::new()))
            })),
            known_valuation_keys: Arc::new(known_valuation_keys),
        }
    }

    fn check_unscoped_write(
        &self,
        kind_tag: &'static str,
        key: &str,
        source_kind: &'static str,
        source_id: &str,
    ) -> std::result::Result<bool, bool> {
        if self.allowed_strategies.len() == 1 {
            return Ok(true);
        }
        if self.allowed_strategies.len() > 1 {
            return Ok(false);
        }
        let shard = &self.unscoped_owners[tracker_shard_2(kind_tag, key)].0;
        // Steady-state zero-allocation read-lock fast path.
        {
            let guard = shard.read().unwrap_or_else(|p| p.into_inner());
            if let Some(slot) = guard.get(kind_tag).and_then(|by_key| by_key.get(key)) {
                match slot {
                    Some((existing_kind, existing_id))
                        if *existing_kind == source_kind && existing_id == source_id =>
                    {
                        return Ok(true);
                    }
                    None => return Err(false),
                    Some(_) => {} // Collision: upgrade to write lock to invalidate once.
                }
            }
        }
        let mut guard = shard.write().unwrap_or_else(|p| p.into_inner());
        let by_key = guard.entry(kind_tag).or_default();
        match by_key.get_mut(key) {
            None => {
                by_key.insert(key.to_owned(), Some((source_kind, source_id.to_owned())));
                Ok(true)
            }
            Some(Some((existing_kind, existing_id)))
                if *existing_kind == source_kind && existing_id == source_id =>
            {
                Ok(true)
            }
            Some(slot @ Some(_)) => {
                let (prev_kind, prev_id) = slot.take().unwrap_or(("", String::new()));
                warn!(
                    key = %key,
                    first_source = %format!("{prev_kind}:{prev_id}"),
                    second_source = %format!("{source_kind}:{source_id}"),
                    "wildcard Monte NATS subscription saw multiple publishers for the same key; invalidating ambiguous unscoped key"
                );
                Err(true)
            }
            Some(None) => Err(false),
        }
    }

    fn accept_snapshot(&self, strategy_id: &str, session_id: &str, sequence: Option<u64>) -> bool {
        if !self.allowed_strategies.is_empty() && !self.allowed_strategies.contains(strategy_id) {
            return false;
        }
        let Some(seq) = sequence else {
            return true;
        };
        let mut guard = self.strategy_sessions[tracker_shard_1(strategy_id)]
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match guard.get_mut(strategy_id) {
            Some((prev_session, prev_seq)) => {
                if !session_id.is_empty() && prev_session != session_id {
                    prev_session.clear();
                    prev_session.push_str(session_id);
                    *prev_seq = seq;
                    true
                } else if seq > *prev_seq {
                    *prev_seq = seq;
                    true
                } else {
                    false
                }
            }
            None => {
                guard.insert(strategy_id.to_owned(), (session_id.to_owned(), seq));
                true
            }
        }
    }

    fn accept_signal_runner(
        &self,
        group: &str,
        name: &str,
        session_id: &str,
        sequence: Option<u64>,
    ) -> bool {
        if !group.is_empty()
            && !self.allowed_strategies.is_empty()
            && !self.allowed_strategies.contains(group)
        {
            return false;
        }
        let Some(seq) = sequence else {
            return true;
        };
        let mut guard = self.signal_runner_sessions[tracker_shard_2(group, name)]
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if let Some(by_name) = guard.get_mut(group)
            && let Some((prev_session, prev_seq)) = by_name.get_mut(name)
        {
            return if !session_id.is_empty() && prev_session != session_id {
                prev_session.clear();
                prev_session.push_str(session_id);
                *prev_seq = seq;
                true
            } else if seq > *prev_seq {
                *prev_seq = seq;
                true
            } else {
                false
            };
        }
        guard
            .entry(group.to_owned())
            .or_default()
            .insert(name.to_owned(), (session_id.to_owned(), seq));
        true
    }
}

#[derive(Clone)]
pub struct MonteNatsConfig {
    pub nats_addr: String,
    pub strategy_status_subjects: Vec<String>,
    pub valuation_subjects: Vec<String>,
    pub offchain_short_subjects: Vec<String>,
    pub taker_rate_subjects: Vec<String>,
    pub side_control_subjects: Vec<String>,
    pub allowed_strategy_ids: Vec<String>,
    pub known_valuation_keys: HashSet<String>,
    pub accept_valuations: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum SubjectKind {
    StrategyStatus,
    DirectValuation,
    DirectShort,
    DirectTakerRate,
    DirectSideControl,
}

/// Spawns the async Monte NATS edge task pushing [`crate::protocol::Event::SignalDelta`] directly into Core's
/// ingress [`EventSender`].
pub fn spawn_monte_nats_listener(
    cfg: MonteNatsConfig,
    event_tx: EventSender,
    mut shutdown: watch::Receiver<bool>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut subjects = Vec::new();
        for s in &cfg.strategy_status_subjects {
            subjects.push((s.clone(), SubjectKind::StrategyStatus));
        }
        if cfg.accept_valuations {
            for s in &cfg.valuation_subjects {
                subjects.push((s.clone(), SubjectKind::DirectValuation));
            }
        }
        for s in &cfg.offchain_short_subjects {
            subjects.push((s.clone(), SubjectKind::DirectShort));
        }
        for s in &cfg.taker_rate_subjects {
            subjects.push((s.clone(), SubjectKind::DirectTakerRate));
        }
        for s in &cfg.side_control_subjects {
            subjects.push((s.clone(), SubjectKind::DirectSideControl));
        }
        if subjects.is_empty() {
            info!("no Monte NATS subjects configured; NATS listener idle");
            return;
        }
        let tracker = StrategyStreamTracker::new_with_known_keys(
            &cfg.allowed_strategy_ids,
            cfg.known_valuation_keys.clone(),
            cfg.accept_valuations,
        );

        loop {
            if *shutdown.borrow() {
                break;
            }
            tokio::select! {
                biased;
                // Cancels the entire session, including a full priority-queue send.
                _ = shutdown.wait_for(|stop| *stop) => break,
                res = run_nats_session(&cfg.nats_addr, &subjects, &tracker, &event_tx) => {
                    let redacted = redact_nats_addr(&cfg.nats_addr);
                    match res {
                        Ok(()) => warn!(addr = %redacted, "Monte NATS session ended cleanly; reconnecting in 1s"),
                        Err(err) => warn!(error = %err, addr = %redacted, "Monte NATS error; reconnecting in 1s"),
                    }
                }
            }
            tokio::select! {
                _ = shutdown.changed() => if *shutdown.borrow() { break; },
                _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            }
        }
    })
}

async fn run_nats_session(
    addr: &str,
    subjects: &[(String, SubjectKind)],
    tracker: &StrategyStreamTracker,
    event_tx: &EventSender,
) -> Result<()> {
    let endpoint = parse_nats_endpoint(addr)?;
    let stream = TcpStream::connect(&endpoint.host)
        .await
        .with_context(|| format!("failed to connect to NATS at {}", endpoint.redacted))?;
    stream.set_nodelay(true)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    complete_nats_connect_handshake(&mut reader, &mut write_half, &endpoint, "carlo").await?;

    let mut sid_kinds: HashMap<u64, SubjectKind> = HashMap::new();
    for (idx, (subject, kind)) in subjects.iter().enumerate() {
        let sid = (idx as u64) + 1;
        sid_kinds.insert(sid, *kind);
        let sub_cmd = format!("SUB {subject} {sid}\r\n");
        write_half.write_all(sub_cmd.as_bytes()).await?;
    }
    write_half.write_all(b"PING\r\n").await?;
    write_half.flush().await?;
    info!(host = %endpoint.redacted, count = subjects.len(), "connected to Monte NATS");

    const NATS_IDLE_PING_SECS: u64 = 15;
    const NATS_PONG_TIMEOUT_SECS: u64 = 5;
    const NATS_PAYLOAD_TIMEOUT_SECS: u64 = 5;

    run_nats_session_loop(
        &mut reader,
        &mut write_half,
        &sid_kinds,
        tracker,
        event_tx,
        Duration::from_secs(NATS_IDLE_PING_SECS),
        Duration::from_secs(NATS_PONG_TIMEOUT_SECS),
        Duration::from_secs(NATS_PAYLOAD_TIMEOUT_SECS),
    )
    .await
}

const MAX_NATS_HEADER_LINE_BYTES: usize = 64 * 1024;

/// Cancellation-safe NATS header line reader built on `BufReader::fill_buf` + `consume`.
///
/// Unlike `AsyncBufReadExt::read_line` wrapped in `tokio::time::timeout`, any bytes already
/// received before `timeout` elapses are preserved in `line_buf` so an idle keepalive `PING`
/// never splits or silently drops a partially received `MSG` header.
pub(crate) async fn read_nats_line_preserving_partial(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    line_buf: &mut Vec<u8>,
    timeout: Duration,
) -> std::result::Result<Result<bool>, ()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let now = tokio::time::Instant::now();
        let Some(rem) = deadline.checked_duration_since(now) else {
            return Err(());
        };
        let avail = match tokio::time::timeout(rem, reader.fill_buf()).await {
            Ok(Ok(buf)) => buf,
            Ok(Err(err)) => return Ok(Err(err.into())),
            Err(_) => return Err(()),
        };
        if avail.is_empty() {
            return Ok(Ok(false));
        }
        if let Some(pos) = avail.iter().position(|&b| b == b'\n') {
            if line_buf.len().saturating_add(pos + 1) > MAX_NATS_HEADER_LINE_BYTES {
                return Ok(Err(anyhow!("NATS protocol line exceeded maximum length")));
            }
            line_buf.extend_from_slice(&avail[..=pos]);
            reader.consume(pos + 1);
            return Ok(Ok(true));
        }
        let n = avail.len();
        if line_buf.len().saturating_add(n) > MAX_NATS_HEADER_LINE_BYTES {
            return Ok(Err(anyhow!("NATS protocol line exceeded maximum length")));
        }
        line_buf.extend_from_slice(avail);
        reader.consume(n);
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_nats_session_loop(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    sid_kinds: &HashMap<u64, SubjectKind>,
    tracker: &StrategyStreamTracker,
    event_tx: &EventSender,
    idle_ping_timeout: Duration,
    pong_timeout: Duration,
    payload_timeout: Duration,
) -> Result<()> {
    let mut line_buf: Vec<u8> = Vec::with_capacity(256);
    let mut awaiting_pong = false;

    loop {
        let read_timeout = if awaiting_pong {
            pong_timeout
        } else {
            idle_ping_timeout
        };
        let got_line = match read_nats_line_preserving_partial(reader, &mut line_buf, read_timeout).await
        {
            Ok(res) => res?,
            Err(()) if !awaiting_pong => {
                awaiting_pong = true;
                tokio::time::timeout(pong_timeout, async {
                    write_half.write_all(b"PING\r\n").await?;
                    write_half.flush().await
                })
                .await
                .map_err(|_| anyhow!("NATS keepalive PING write timed out"))??;
                continue;
            }
            Err(()) => {
                bail!("NATS keepalive PONG timed out after {pong_timeout:?}");
            }
        };
        if !got_line {
            bail!("NATS EOF");
        }
        awaiting_pong = false;
        let line_str = std::str::from_utf8(&line_buf)
            .context("invalid UTF-8 in NATS protocol header line")?;
        let trimmed = line_str.trim_end_matches(&['\r', '\n'][..]);
        if trimmed == "PING" {
            line_buf.clear();
            write_half.write_all(b"PONG\r\n").await?;
            write_half.flush().await?;
            continue;
        }
        if trimmed == "PONG" || trimmed == "+OK" || trimmed.starts_with("INFO ") {
            line_buf.clear();
            continue;
        }
        if trimmed.starts_with("-ERR") {
            let err_msg = nats_auth::server_error_message(trimmed);
            line_buf.clear();
            bail!("{err_msg}");
        }
        let parsed_msg = trimmed.strip_prefix("MSG ").and_then(|rest| {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            if parts.len() < 3 {
                return None;
            }
            let subject = parts[0].to_owned();
            let sid: u64 = parts[1].parse().unwrap_or(0);
            let payload_len: usize = parts[parts.len() - 1].parse().unwrap_or(0);
            Some((subject, sid, payload_len))
        });
        line_buf.clear();

        if let Some((subject, sid, payload_len)) = parsed_msg {
            let mut payload = vec![0u8; payload_len + 2];
            tokio::time::timeout(payload_timeout, reader.read_exact(&mut payload))
                .await
                .map_err(|_| anyhow!("NATS MSG payload read timed out"))??;
            payload.truncate(payload_len);

            if let Some(&kind) = sid_kinds.get(&sid) {
                for delta in parse_nats_payload(kind, &subject, &payload, tracker) {
                    if !event_tx.deliver_signal(delta).await {
                        return Ok(());
                    }
                }
            }
        }
    }
}

/// Pure decoder translating a raw NATS message payload into zero or more [`SignalDelta`]s.
pub fn parse_nats_payload(
    kind: SubjectKind,
    subject: &str,
    payload: &[u8],
    tracker: &StrategyStreamTracker,
) -> Vec<SignalDelta> {
    let mut out = Vec::new();
    match kind {
        SubjectKind::DirectSideControl => {
            parse_side_control_payload(subject, payload, &tracker.known_valuation_keys, &mut out);
        }
        SubjectKind::StrategyStatus => {
            if let Ok(status) = serde_json::from_slice::<MonteStrategyStatus>(payload) {
                let sid = status.strategy_id.trim();
                if !tracker.accept_snapshot(sid, status.session_id.trim(), status.sequence) {
                    return out;
                }
                if tracker.accept_valuations {
                    let mut batch = Vec::new();
                    for actor in &status.actors {
                        let valid = status.feeds_valid && actor.fair_value_is_valid;
                        let keys: Vec<&str> = [
                            actor.actor_id.as_str(),
                            actor.valuation.as_str(),
                            actor.instrument.as_str(),
                        ]
                        .into_iter()
                        .filter(|k| !k.is_empty())
                        .collect();
                        for k in keys {
                            let sk = scoped_key(Some(sid), k);
                            let unscoped_perm =
                                tracker.check_unscoped_write("val", k, "strategy", sid);
                            match actor.fair_value_number {
                                Some(fv) if valid && fv.is_finite() && fv > 0.0 => {
                                    batch.push((sk, fv, true, status.timestamp_ns));
                                    match unscoped_perm {
                                        Ok(true) => {
                                            batch.push((k.to_owned(), fv, true, status.timestamp_ns))
                                        }
                                        Err(_) => batch.push((k.to_owned(), 0.0, false, None)),
                                        Ok(false) => {}
                                    }
                                }
                                _ => {
                                    batch.push((sk, 0.0, false, status.timestamp_ns));
                                    if matches!(unscoped_perm, Ok(true) | Err(_)) {
                                        batch.push((k.to_owned(), 0.0, false, status.timestamp_ns));
                                    }
                                }
                            }
                        }
                    }
                    if !batch.is_empty() {
                        out.push(SignalDelta::ValuationBatch(batch));
                    }
                }
                for pos in &status.positions {
                    if !pos.instrument.is_empty() && pos.position.is_finite() {
                        let sk = scoped_key(Some(sid), &pos.instrument);
                        out.push(SignalDelta::Short {
                            key: sk,
                            position: pos.position,
                            valid: true,
                            source_timestamp_ns: status.timestamp_ns,
                        });
                        match tracker.check_unscoped_write("pos", &pos.instrument, "strategy", sid) {
                            Ok(true) => out.push(SignalDelta::Short {
                                key: pos.instrument.clone(),
                                position: pos.position,
                                valid: true,
                                source_timestamp_ns: status.timestamp_ns,
                            }),
                            Err(_) => out.push(SignalDelta::Short {
                                key: pos.instrument.clone(),
                                position: 0.0,
                                valid: false,
                                source_timestamp_ns: None,
                            }),
                            Ok(false) => {}
                        }
                    }
                }
            }
        }
        SubjectKind::DirectValuation => {
            if !tracker.accept_valuations {
                return out;
            }
            if let Ok(env) = serde_json::from_slice::<SignalEnvelope>(payload) {
                parse_signal_runner_envelope(env, true, tracker, &mut out);
            } else if let Ok(DirectValuationBatch {
                prices,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectValuationBatch>(payload)
            {
                let batch = prices
                    .into_iter()
                    .map(|(sym, px_opt)| match px_opt {
                        Some(px) if valid && px.is_finite() && px > 0.0 => {
                            (sym, px, true, timestamp_ns)
                        }
                        _ => (sym, 0.0, false, None),
                    })
                    .collect();
                out.push(SignalDelta::ValuationBatch(batch));
            } else if let Ok(DirectValuationSingle {
                symbol,
                price_usd,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectValuationSingle>(payload)
            {
                let (px, ok) = match price_usd {
                    Some(v) if valid && v.is_finite() && v > 0.0 => (v, true),
                    _ => (0.0, false),
                };
                out.push(SignalDelta::Valuation {
                    key: symbol,
                    price_usd: px,
                    valid: ok,
                    source_timestamp_ns: timestamp_ns,
                });
            }
        }
        SubjectKind::DirectShort => {
            if let Ok(DirectShortBatch {
                positions,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectShortBatch>(payload)
            {
                for (inst, pos) in positions {
                    out.push(SignalDelta::Short {
                        key: inst,
                        position: pos,
                        valid,
                        source_timestamp_ns: timestamp_ns,
                    });
                }
            } else if let Ok(DirectShortSingle {
                instrument,
                position,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectShortSingle>(payload)
            {
                out.push(SignalDelta::Short {
                    key: instrument,
                    position,
                    valid,
                    source_timestamp_ns: timestamp_ns,
                });
            }
        }
        SubjectKind::DirectTakerRate => {
            if let Ok(env) = serde_json::from_slice::<SignalEnvelope>(payload) {
                parse_signal_runner_envelope(env, false, tracker, &mut out);
            } else if let Ok(DirectTakerRateBatch {
                rates,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectTakerRateBatch>(payload)
            {
                for (k, r_opt) in rates {
                    let (r, ok) = match r_opt {
                        Some(v) if valid && v.is_finite() && v > 0.0 => (v, true),
                        _ => (0.0, false),
                    };
                    out.push(SignalDelta::MarketRate {
                        key: k,
                        rate: r,
                        valid: ok,
                        source_timestamp_ns: timestamp_ns,
                    });
                }
            } else if let Ok(DirectTakerRateSingle {
                key,
                rate,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectTakerRateSingle>(payload)
            {
                let (r, ok) = match rate {
                    Some(v) if valid && v.is_finite() && v > 0.0 => (v, true),
                    _ => (0.0, false),
                };
                out.push(SignalDelta::MarketRate {
                    key,
                    rate: r,
                    valid: ok,
                    source_timestamp_ns: timestamp_ns,
                });
            }
        }
    }
    if out.len() > 1 {
        vec![SignalDelta::Batch(out)]
    } else {
        out
    }
}

/// Convenience helper for unit tests and CLI diagnostics.
pub fn apply_nats_payload_to_state(
    kind: SubjectKind,
    subject: &str,
    payload: &[u8],
    tracker: &StrategyStreamTracker,
    state: &mut SignalState,
    now: Instant,
) {
    for delta in parse_nats_payload(kind, subject, payload, tracker) {
        state.apply_delta(delta, now);
    }
}

fn parse_side_control_payload(
    subject: &str,
    payload: &[u8],
    known_valuation_keys: &HashSet<String>,
    out: &mut Vec<SignalDelta>,
) {
    match serde_json::from_slice::<DirectSideControlBatch>(payload) {
        Ok(DirectSideControlBatch {
            sides,
            valid,
            timestamp_ns,
        }) => {
            for (key, ctl) in sides {
                if !known_valuation_keys.is_empty() && !known_valuation_keys.contains(&key) {
                    warn!(
                        subject,
                        key = %key,
                        "side-control message references key not matching any configured token's monte_valuation_key"
                    );
                }
                match ctl {
                    Some(c) => out.push(SignalDelta::SideControl {
                        key,
                        bid: c.bid,
                        ask: c.ask,
                        valid,
                        source_timestamp_ns: timestamp_ns,
                    }),
                    None if !valid => out.push(SignalDelta::SideControl {
                        key,
                        bid: false,
                        ask: false,
                        valid: false,
                        source_timestamp_ns: timestamp_ns,
                    }),
                    None => out.push(SignalDelta::ClearSideControl { key }),
                }
            }
        }
        Err(err) => warn!(subject, error = %err, "ignoring malformed side-control payload"),
    }
}

fn parse_signal_runner_envelope(
    env: SignalEnvelope,
    is_valuation: bool,
    tracker: &StrategyStreamTracker,
    out: &mut Vec<SignalDelta>,
) {
    let name = env.name.trim();
    if name.is_empty() {
        return;
    }
    let group = env.group.trim();
    let session_id = env.session_id.trim();
    // `monte_signal_runner` numbers sequences starting at 1; 0 means omitted/unsequenced.
    let sequence = (env.sequence > 0).then_some(env.sequence);
    if !tracker.accept_signal_runner(group, name, session_id, sequence) {
        return;
    }
    let ts_ns = [env.event_ts_ns, env.received_ts_ns, env.published_ts_ns]
        .into_iter()
        .find(|&ts| ts > 0);
    let numeric = env.value.as_ref().and_then(SignalOutputValue::as_f64);
    let (val, ok) = match numeric {
        Some(v) if env.valid && v.is_finite() && v > 0.0 => (v, true),
        _ => (0.0, false),
    };
    let push_one = |out: &mut Vec<SignalDelta>, key: String, val: f64, ok: bool, ts: Option<u64>| {
        if is_valuation {
            out.push(SignalDelta::Valuation {
                key,
                price_usd: val,
                valid: ok,
                source_timestamp_ns: ts,
            });
        } else {
            out.push(SignalDelta::MarketRate {
                key,
                rate: val,
                valid: ok,
                source_timestamp_ns: ts,
            });
        }
    };

    if group.is_empty() {
        push_one(out, name.to_owned(), val, ok, ts_ns);
        return;
    }

    push_one(out, scoped_key(Some(group), name), val, ok, ts_ns);
    // Share the `"val"` unscoped namespace with `StrategyStatus` so mixed wildcard publishers
    // writing to the same valuation key fail closed instead of silently overwriting each other.
    let tag = if is_valuation { "val" } else { "rate" };
    match tracker.check_unscoped_write(tag, name, "signal_runner", group) {
        Ok(true) => push_one(out, name.to_owned(), val, ok, ts_ns),
        Err(_) => push_one(out, name.to_owned(), 0.0, false, None),
        Ok(false) => {}
    }
}

/// Parsed NATS endpoint backed by [`monte_core::nats_auth`], carrying percent-decoded credentials
/// and a credential-redacted display string safe for logs and errors.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ParsedNatsEndpoint {
    pub(crate) host: String,
    pub(crate) auth: Option<NatsAuth>,
    pub(crate) redacted: String,
}

/// Parses a NATS URL (`nats://`, `tcp://`, or bare `host:port`) via
/// [`monte_core::nats_auth::parse_nats_url`].
pub(crate) fn parse_nats_endpoint(raw: &str) -> Result<ParsedNatsEndpoint> {
    let url = nats_auth::parse_nats_url(raw).map_err(|msg| anyhow!(msg))?;
    let auth = url.auth().map_err(|msg| anyhow!(msg))?;
    Ok(ParsedNatsEndpoint {
        host: url.host.to_owned(),
        auth,
        redacted: url.redacted(),
    })
}

/// Returns `raw` with any NATS password or auth token replaced by `***` via
/// [`monte_core::nats_auth::redact_nats_url`].
pub fn redact_nats_addr(raw: &str) -> String {
    nats_auth::redact_nats_url(raw)
}

/// Reads the initial NATS `INFO` line via [`monte_core::nats_auth::read_server_info`] (refusing
/// `tls_required: true` before sending credentials), sends [`monte_core::nats_auth::connect_line`],
/// and when credentials are present or `auth_required` is advertised, sends `PING` and waits for
/// `PONG` (failing immediately on `-ERR` or closed connection before issuing subscriptions).
pub(crate) async fn complete_nats_connect_handshake(
    reader: &mut BufReader<tokio::net::tcp::OwnedReadHalf>,
    write_half: &mut tokio::net::tcp::OwnedWriteHalf,
    endpoint: &ParsedNatsEndpoint,
    client_name: &str,
) -> Result<()> {
    let mut line = String::new();
    let n = tokio::time::timeout(Duration::from_secs(5), reader.read_line(&mut line))
        .await
        .map_err(|_| anyhow!("timed out waiting for NATS INFO handshake"))??;
    if n == 0 {
        bail!("NATS server closed connection before INFO handshake");
    }
    let server = nats_auth::read_server_info(&line).map_err(|msg| anyhow!(msg))?;

    let connect_cmd = format!(
        "{}\r\n",
        nats_auth::connect_line(client_name, endpoint.auth.as_ref())
    );
    write_half.write_all(connect_cmd.as_bytes()).await?;

    if endpoint.auth.is_some() || server.auth_required {
        write_half.write_all(b"PING\r\n").await?;
        write_half.flush().await?;
        let deadline = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                line.clear();
                let read = reader.read_line(&mut line).await?;
                if read == 0 {
                    bail!("NATS server closed connection during authentication");
                }
                let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
                if trimmed == "PONG" {
                    return Ok(());
                }
                if trimmed == "PING" {
                    write_half.write_all(b"PONG\r\n").await?;
                    write_half.flush().await?;
                    continue;
                }
                if trimmed == "+OK" || trimmed.starts_with("INFO ") {
                    continue;
                }
                if trimmed.starts_with("-ERR") {
                    bail!("{}", nats_auth::server_error_message(trimmed));
                }
            }
        });
        deadline
            .await
            .map_err(|_| anyhow!("timed out waiting for NATS authentication response"))??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::signals::{SIDE_ASK, SIDE_BID, SIDES_BOTH};

    #[test]
    fn side_control_subject_restricts_clears_and_fails_closed() {
        let mut signals = SignalState::new();
        let tracker = StrategyStreamTracker::new(&[], false);
        let now = Instant::now();
        let age = Duration::from_secs(5);
        let apply = |signals: &mut SignalState, p: &str| {
            apply_nats_payload_to_state(
                SubjectKind::DirectSideControl,
                "prop_amm.sides.risk",
                p.as_bytes(),
                &tracker,
                signals,
                now,
            );
        };

        apply(&mut signals, r#"{"sides":{"weth_fv":{"bid":false,"ask":true},"wmon_fv":{"bid":true,"ask":false}},"valid":true}"#);
        assert_eq!(signals.allowed_sides_scoped(None, "weth_fv", now, age), SIDE_ASK);
        assert_eq!(signals.allowed_sides_scoped(None, "wmon_fv", now, age), SIDE_BID);

        apply(&mut signals, r#"{"sides":{"weth_fv":null}}"#);
        assert_eq!(signals.allowed_sides_scoped(None, "weth_fv", now, age), SIDES_BOTH);

        apply(&mut signals, r#"{"sides":{"weth_fv":null,"wmon_fv":{"bid":true,"ask":true}},"valid":false}"#);
        assert_eq!(signals.allowed_sides_scoped(None, "weth_fv", now, age), 0);
        assert_eq!(signals.allowed_sides_scoped(None, "wmon_fv", now, age), 0);
    }

    #[test]
    fn enforces_sequence_order_strategy_isolation_and_null_invalidation() {
        let mut signals = SignalState::new();
        let tracker = StrategyStreamTracker::new(&["strat_a".to_owned()], true);
        let now = Instant::now();
        let age = Duration::from_secs(5);

        let msg_12 = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 12,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": 2000.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": -10.0}]
        }"#;
        apply_nats_payload_to_state(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_12, &tracker, &mut signals, now);
        assert_eq!(signals.get_valuation_scoped(Some("strat_a"), "eth_fv", now, age), Some(2000.0));
        assert_eq!(signals.get_short_scoped(Some("strat_a"), "HL.ETH", now, age), Some(-10.0));

        // Stale seq 11 ignored
        let msg_11 = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 11,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": 1500.0, "fair_value_is_valid": true}]
        }"#;
        apply_nats_payload_to_state(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_11, &tracker, &mut signals, now);
        assert_eq!(signals.get_valuation_scoped(Some("strat_a"), "eth_fv", now, age), Some(2000.0));

        // Seq 13 null invalidates
        let msg_13 = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 13,
            "feeds_valid": false,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": null, "fair_value_is_valid": false}]
        }"#;
        apply_nats_payload_to_state(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_13, &tracker, &mut signals, now);
        assert_eq!(signals.get_valuation_scoped(Some("strat_a"), "eth_fv", now, age), None);
    }

    #[test]
    fn signal_runner_envelope_parses_valuations_rates_sequence_isolation_and_invalidation() {
        let mut signals = SignalState::new();
        let tracker = StrategyStreamTracker::new(&[], true);
        let now = Instant::now();
        let age = Duration::from_secs(5);

        let val_seq_5 = br#"{
            "schema_version": 1,
            "session_id": "signal-runner-a",
            "sequence": 5,
            "group": "fair_values",
            "name": "mon_fair_usd",
            "signal_id": "Expression:fair",
            "value": 0.042,
            "valid": true,
            "event_ts_ns": 1750000000000000000,
            "received_ts_ns": 1750000000000100000,
            "published_ts_ns": 1750000000000200000
        }"#;
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.fair_values.mon_fair_usd",
            val_seq_5,
            &tracker,
            &mut signals,
            now,
        );
        assert_eq!(
            signals.get_valuation_scoped(Some("fair_values"), "mon_fair_usd", now, age),
            Some(0.042)
        );
        assert_eq!(
            signals.get_valuation_scoped(None, "mon_fair_usd", now, age),
            Some(0.042)
        );

        // Stale sequence 4 in same session must be ignored!
        let val_seq_4 = br#"{
            "schema_version": 1,
            "session_id": "signal-runner-a",
            "sequence": 4,
            "group": "fair_values",
            "name": "mon_fair_usd",
            "signal_id": "Expression:fair",
            "value": 0.099,
            "valid": true,
            "event_ts_ns": 1750000000000000000
        }"#;
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.fair_values.mon_fair_usd",
            val_seq_4,
            &tracker,
            &mut signals,
            now,
        );
        assert_eq!(
            signals.get_valuation_scoped(Some("fair_values"), "mon_fair_usd", now, age),
            Some(0.042)
        );

        // New session resets sequence cleanly and invalidation (`valid: false`, `value: null`) fails closed.
        let val_invalid = br#"{
            "schema_version": 1,
            "session_id": "signal-runner-b",
            "sequence": 1,
            "group": "fair_values",
            "name": "mon_fair_usd",
            "signal_id": "Expression:fair",
            "value": null,
            "valid": false,
            "event_ts_ns": 1750000001000000000
        }"#;
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.fair_values.mon_fair_usd",
            val_invalid,
            &tracker,
            &mut signals,
            now,
        );
        assert_eq!(
            signals.get_valuation_scoped(Some("fair_values"), "mon_fair_usd", now, age),
            None
        );
        assert_eq!(signals.get_valuation_scoped(None, "mon_fair_usd", now, age), None);

        // Another group publishing the same unscoped name triggers fail-closed collision on unscoped
        // key while keeping each group's scoped key isolated.
        let val_g1 = br#"{
            "schema_version": 1,
            "session_id": "signal-runner-b",
            "sequence": 2,
            "group": "fair_values",
            "name": "mon_fair_usd",
            "signal_id": "Expression:fair",
            "value": 0.050,
            "valid": true
        }"#;
        let val_g2 = br#"{
            "schema_version": 1,
            "session_id": "signal-runner-c",
            "sequence": 1,
            "group": "other_group",
            "name": "mon_fair_usd",
            "signal_id": "Expression:alt",
            "value": 0.060,
            "valid": true
        }"#;
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.fair_values.mon_fair_usd",
            val_g1,
            &tracker,
            &mut signals,
            now,
        );
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.other_group.mon_fair_usd",
            val_g2,
            &tracker,
            &mut signals,
            now,
        );
        assert_eq!(signals.get_valuation_scoped(None, "mon_fair_usd", now, age), None);
        assert_eq!(
            signals.get_valuation_scoped(Some("fair_values"), "mon_fair_usd", now, age),
            Some(0.050)
        );
        assert_eq!(
            signals.get_valuation_scoped(Some("other_group"), "mon_fair_usd", now, age),
            Some(0.060)
        );

        // Also supports DirectTakerRate envelopes!
        let rate_msg = br#"{
            "schema_version": 1,
            "session_id": "sr-rates",
            "sequence": 1,
            "group": "rates",
            "name": "wmon_usdc",
            "signal_id": "Midpoint:cb",
            "value": 0.051,
            "valid": true
        }"#;
        apply_nats_payload_to_state(
            SubjectKind::DirectTakerRate,
            "signal.rates.wmon_usdc",
            rate_msg,
            &tracker,
            &mut signals,
            now,
        );
        assert_eq!(
            signals.get_market_rate_scoped(Some("rates"), "wmon_usdc", now, age),
            Some(0.051)
        );
        assert_eq!(
            signals.get_market_rate_scoped(None, "wmon_usdc", now, age),
            Some(0.051)
        );
    }

    #[test]
    fn nats_endpoint_parses_percent_encoded_creds_redacts_secrets_and_verifies_auth_handshake() {
        assert_eq!(
            default_status_subject("My Strategy--1"),
            "strategy.my_strategy_1.status"
        );

        let ep = parse_nats_endpoint("nats://trader:p%40ss%3A1@127.0.0.1:4222").unwrap();
        assert_eq!(ep.host, "127.0.0.1:4222");
        assert_eq!(
            ep.auth,
            Some(NatsAuth::UserPassword {
                user: "trader".to_owned(),
                password: "p@ss:1".to_owned(),
            })
        );
        assert_eq!(ep.redacted, "nats://trader:***@127.0.0.1:4222");

        let tok = parse_nats_endpoint("tcp://tok%2Fsecret@nats.internal:4222").unwrap();
        assert_eq!(tok.host, "nats.internal:4222");
        assert_eq!(tok.auth, Some(NatsAuth::Token("tok/secret".to_owned())));
        assert_eq!(tok.redacted, "tcp://***@nats.internal:4222");

        // Unencoded `@` in password and unsupported TLS scheme are rejected without leaking secrets.
        let bad_at = parse_nats_endpoint("nats://trader:my@secret@127.0.0.1:4222").unwrap_err();
        assert!(!bad_at.to_string().contains("my@secret"));
        let bad_tls = parse_nats_endpoint("tls://secret@127.0.0.1:4222").unwrap_err();
        assert!(bad_tls.to_string().contains("unsupported NATS URL scheme"));
        assert!(!bad_tls.to_string().contains("secret"));
        assert_eq!(
            redact_nats_addr("nats://trader:my@secret@127.0.0.1:4222"),
            "nats://***@127.0.0.1:4222"
        );

        // Verify live async CONNECT + PING/PONG auth handshake acceptance, -ERR rejection,
        // and refusal to transmit credentials when server advertises `tls_required: true`.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            use tokio::net::TcpListener;

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let srv = tokio::spawn(async move {
                // Connection 1: valid auth -> PONG
                let (sock1, _) = listener.accept().await.unwrap();
                let (r1, mut w1) = sock1.into_split();
                let mut r1 = BufReader::new(r1);
                w1.write_all(b"INFO {\"auth_required\":true}\r\n").await.unwrap();
                let mut connect1 = String::new();
                r1.read_line(&mut connect1).await.unwrap();
                assert!(connect1.contains(r#""user":"trader","pass":"p@ss:1""#));
                let mut ping1 = String::new();
                r1.read_line(&mut ping1).await.unwrap();
                assert_eq!(ping1.trim(), "PING");
                w1.write_all(b"PONG\r\n").await.unwrap();

                // Connection 2: invalid auth -> -ERR
                let (sock2, _) = listener.accept().await.unwrap();
                let (r2, mut w2) = sock2.into_split();
                let mut r2 = BufReader::new(r2);
                w2.write_all(b"INFO {\"auth_required\":true}\r\n").await.unwrap();
                let mut connect2 = String::new();
                r2.read_line(&mut connect2).await.unwrap();
                let mut ping2 = String::new();
                r2.read_line(&mut ping2).await.unwrap();
                w2.write_all(b"-ERR 'Authorization Violation'\r\n").await.unwrap();

                // Connection 3: server requires TLS -> client must refuse before sending CONNECT!
                let (sock3, _) = listener.accept().await.unwrap();
                let (r3, mut w3) = sock3.into_split();
                let mut r3 = BufReader::new(r3);
                w3.write_all(b"INFO {\"tls_required\":true,\"auth_required\":true}\r\n")
                    .await
                    .unwrap();
                let mut connect3 = String::new();
                let n = r3.read_line(&mut connect3).await.unwrap();
                assert_eq!(n, 0, "client must not send credentials to a tls_required server");
            });

            let ep1 = parse_nats_endpoint(&format!("nats://trader:p%40ss%3A1@{addr}")).unwrap();
            let s1 = TcpStream::connect(&ep1.host).await.unwrap();
            let (rh1, mut wh1) = s1.into_split();
            let mut br1 = BufReader::new(rh1);
            complete_nats_connect_handshake(&mut br1, &mut wh1, &ep1, "carlo-test")
                .await
                .expect("valid credentials must pass handshake");

            let ep2 = parse_nats_endpoint(&format!("nats://trader:wrong@{addr}")).unwrap();
            let s2 = TcpStream::connect(&ep2.host).await.unwrap();
            let (rh2, mut wh2) = s2.into_split();
            let mut br2 = BufReader::new(rh2);
            let err = complete_nats_connect_handshake(&mut br2, &mut wh2, &ep2, "carlo-test")
                .await
                .expect_err("rejected credentials must fail handshake immediately");
            assert!(err.to_string().contains("Authorization Violation"));

            let ep3 = parse_nats_endpoint(&format!("nats://trader:secret-pw@{addr}")).unwrap();
            let s3 = TcpStream::connect(&ep3.host).await.unwrap();
            let (rh3, mut wh3) = s3.into_split();
            let mut br3 = BufReader::new(rh3);
            let tls_err = complete_nats_connect_handshake(&mut br3, &mut wh3, &ep3, "carlo-test")
                .await
                .expect_err("tls_required server must be refused before CONNECT");
            assert!(tls_err.to_string().contains("requires TLS"));
            assert!(!tls_err.to_string().contains("secret-pw"));
            drop((br3, wh3));

            srv.await.unwrap();
        });
    }

    #[test]
    fn quickstart_out_of_process_subjects_route_valuations_and_taker_rates_disjointly() {
        use carlo_core::config::BotConfig;
        use std::path::Path;

        let path = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/quickstart.toml"
        ));
        let cfg = BotConfig::load_with_options(path, true).unwrap();

        // Valuation and taker rate subscriptions must be disjoint so each runner output routes
        // into its intended store without sequence-tracker shadowing.
        assert!(
            cfg.monte
                .valuation_subjects
                .iter()
                .any(|s| s == "signal.carlo_quickstart.mon_fair_usd")
        );
        assert!(
            !cfg.monte
                .valuation_subjects
                .iter()
                .any(|s| s == "signal.carlo_quickstart.*"),
            "valuation_subjects must not wildcard-capture taker rate outputs"
        );
        assert!(
            cfg.taker
                .rate_subjects()
                .iter()
                .any(|s| s == "signal.carlo_quickstart.wmon_dex_bid_usd")
        );
        assert!(
            cfg.taker
                .rate_subjects()
                .iter()
                .any(|s| s == "signal.carlo_quickstart.wmon_dex_ask_usd")
        );

        let tracker = StrategyStreamTracker::new(&[], true);
        let mut state = SignalState::new();
        let now = Instant::now();
        let ts = 1_750_000_000_000_000_000u64;
        state.set_clock_unix_ns(ts);

        let val_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "sr-qs",
            "sequence": 1,
            "group": "carlo_quickstart",
            "name": "mon_fair_usd",
            "signal_id": "LinearCombination:mon_fair_usd",
            "value": 0.050,
            "valid": true,
            "event_ts_ns": ts
        })
        .to_string();
        let ask_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "sr-qs",
            "sequence": 1,
            "group": "carlo_quickstart",
            "name": "wmon_dex_ask_usd",
            "signal_id": "PriceForNotional:wmon_dex_ask_usd",
            "value": 0.049,
            "valid": true,
            "event_ts_ns": ts
        })
        .to_string();
        let bid_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "sr-qs",
            "sequence": 1,
            "group": "carlo_quickstart",
            "name": "wmon_dex_bid_usd",
            "signal_id": "PriceForNotional:wmon_dex_bid_usd",
            "value": 0.051,
            "valid": true,
            "event_ts_ns": ts
        })
        .to_string();

        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.carlo_quickstart.mon_fair_usd",
            val_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        apply_nats_payload_to_state(
            SubjectKind::DirectTakerRate,
            "signal.carlo_quickstart.wmon_dex_ask_usd",
            ask_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        apply_nats_payload_to_state(
            SubjectKind::DirectTakerRate,
            "signal.carlo_quickstart.wmon_dex_bid_usd",
            bid_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );

        let ttl = Duration::from_secs(5);
        assert_eq!(
            state.get_valuation_scoped(None, "mon_fair_usd", now, ttl),
            Some(0.050)
        );
        assert_eq!(
            state.get_market_rate_scoped(None, "wmon_dex_ask_usd", now, ttl),
            Some(0.049)
        );
        assert_eq!(
            state.get_market_rate_scoped(None, "wmon_dex_bid_usd", now, ttl),
            Some(0.051)
        );
    }

    #[test]
    fn mixed_strategy_status_and_signal_runner_publishers_fail_closed_on_wildcard_collision() {
        let tracker = StrategyStreamTracker::new(&[], true);
        let mut state = SignalState::new();
        let now = Instant::now();
        let ts = 1_750_000_000_000_000_000u64;
        state.set_clock_unix_ns(ts);
        let ttl = Duration::from_secs(5);

        let status_payload = serde_json::json!({
            "strategy_id": "carlo_quickstart",
            "session_id": "bot-1",
            "sequence": 1,
            "timestamp_ns": ts,
            "feeds_valid": true,
            "actors": [{
                "actor_id": "mon_fair_usd",
                "actor_type": "Quoter",
                "instrument": "COINBASE.MONUSD",
                "valuation": "mon_fair_usd",
                "fair_value": 24.0,
                "fair_value_number": 24.0,
                "fair_value_is_valid": true
            }],
            "positions": []
        })
        .to_string();
        let runner_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "sr-1",
            "sequence": 1,
            "group": "carlo_quickstart",
            "name": "mon_fair_usd",
            "signal_id": "LinearCombination:mon_fair_usd",
            "value": 25.0,
            "valid": true,
            "event_ts_ns": ts
        })
        .to_string();

        apply_nats_payload_to_state(
            SubjectKind::StrategyStatus,
            "strategy.carlo_quickstart.status",
            status_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        assert_eq!(
            state.get_valuation_scoped(None, "mon_fair_usd", now, ttl),
            Some(24.0)
        );

        // Even when strategy_id and signal_runner group share the same name, two distinct
        // publisher sources writing the same unscoped valuation key must fail closed.
        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.carlo_quickstart.mon_fair_usd",
            runner_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        assert_eq!(
            state.get_valuation_scoped(None, "mon_fair_usd", now, ttl),
            None,
            "ambiguous unscoped valuation from mixed strategy_status and signal_runner must fail closed"
        );
    }

    #[test]
    fn unsequenced_signal_runner_envelope_with_session_id_still_delivers_invalidations() {
        let tracker = StrategyStreamTracker::new(&[], true);
        let mut state = SignalState::new();
        let now = Instant::now();
        let ts = 1_750_000_000_000_000_000u64;
        state.set_clock_unix_ns(ts);
        let ttl = Duration::from_secs(5);

        let valid_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "custom-pub-1",
            "group": "g",
            "name": "mon_fair_usd",
            "signal_id": "LinearCombination:mon_fair_usd",
            "value": 25.0,
            "valid": true,
            "event_ts_ns": ts
        })
        .to_string();
        let invalid_payload = serde_json::json!({
            "schema_version": 1,
            "session_id": "custom-pub-1",
            "group": "g",
            "name": "mon_fair_usd",
            "signal_id": "LinearCombination:mon_fair_usd",
            "value": null,
            "valid": false,
            "event_ts_ns": ts + 1_000
        })
        .to_string();

        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.g.mon_fair_usd",
            valid_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        assert_eq!(
            state.get_valuation_scoped(None, "mon_fair_usd", now, ttl),
            Some(25.0)
        );

        apply_nats_payload_to_state(
            SubjectKind::DirectValuation,
            "signal.g.mon_fair_usd",
            invalid_payload.as_bytes(),
            &tracker,
            &mut state,
            now,
        );
        assert_eq!(
            state.get_valuation_scoped(None, "mon_fair_usd", now, ttl),
            None,
            "omitted sequence with session_id must not suppress subsequent valid=false invalidations"
        );
    }

    #[test]
    fn keepalive_ping_preserves_split_msg_header_across_idle_timeout() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();

            let payload = serde_json::json!({
                "schema_version": 1,
                "session_id": "s-split",
                "sequence": 1,
                "group": "g",
                "name": "mon_fair_usd",
                "signal_id": "Midpoint:mon",
                "value": 0.088,
                "valid": true,
                "event_ts_ns": 1_750_000_000_000_000_000u64
            })
            .to_string();
            let payload_c = payload.clone();

            let server = tokio::spawn(async move {
                let (sock, _) = listener.accept().await.unwrap();
                let (r, mut w) = sock.into_split();
                let mut r = BufReader::new(r);
                // Send only the first half of the MSG header, then pause until client sends idle PING!
                w.write_all(b"MSG signal.g.mon_fair_usd 1 ").await.unwrap();
                w.flush().await.unwrap();

                let mut ping = String::new();
                r.read_line(&mut ping).await.unwrap();
                assert_eq!(ping.trim(), "PING", "client must send idle keepalive PING");

                // Finish the split MSG header + payload + PONG, then close cleanly.
                let tail = format!("{}\r\n{}\r\nPONG\r\n", payload_c.len(), payload_c);
                w.write_all(tail.as_bytes()).await.unwrap();
                w.flush().await.unwrap();
                let _ = w.shutdown().await;
            });

            let stream = TcpStream::connect(addr).await.unwrap();
            let (rh, mut wh) = stream.into_split();
            let mut reader = BufReader::new(rh);
            let sid_kinds = HashMap::from([(1u64, SubjectKind::DirectValuation)]);
            let tracker = StrategyStreamTracker::new(&[], true);
            let (tx, mut rx) = crate::runtime::event_channel(16);

            let res = run_nats_session_loop(
                &mut reader,
                &mut wh,
                &sid_kinds,
                &tracker,
                &tx,
                Duration::from_millis(60),
                Duration::from_secs(2),
                Duration::from_secs(2),
            )
            .await;
            let err_str = res.expect_err("server EOF ends loop cleanly").to_string();
            assert!(err_str.contains("NATS EOF"), "expected NATS EOF, got: {err_str}");
            server.await.unwrap();

            let mut state = SignalState::new();
            let now = Instant::now();
            state.set_clock_unix_ns(1_750_000_000_000_000_000u64);
            while let Ok(ev) = rx.try_recv() {
                if let Event::SignalDelta(d) = ev {
                    state.apply_delta(d, now);
                }
            }
            assert_eq!(
                state.get_valuation_scoped(None, "mon_fair_usd", now, Duration::from_secs(5)),
                Some(0.088),
                "split MSG header across idle keepalive PING must still deliver valuation"
            );
        });
    }

    #[test]
    fn sharded_strategy_stream_tracker_concurrent_sessions_and_collision_isolation() {
        let tracker = StrategyStreamTracker::new(&[], true);
        let mut handles = Vec::new();
        for t in 0..4usize {
            let tr = tracker.clone();
            handles.push(std::thread::spawn(move || {
                let strat = format!("strat-{t}");
                let grp = format!("group-{t}");
                for seq in 1..=200u64 {
                    assert!(tr.accept_snapshot(&strat, "sess-1", Some(seq)));
                    assert!(!tr.accept_snapshot(&strat, "sess-1", Some(seq)));
                    assert!(tr.accept_signal_runner(&grp, "mon_fair_usd", "rs-1", Some(seq)));
                    assert!(!tr.accept_signal_runner(&grp, "mon_fair_usd", "rs-1", Some(seq)));
                    let key = format!("unique_key_{t}");
                    assert_eq!(
                        tr.check_unscoped_write("val", &key, "strategy", &strat),
                        Ok(true)
                    );
                }
                // Session restart resets sequence floor cleanly.
                assert!(tr.accept_snapshot(&strat, "sess-2", Some(1)));
                assert!(tr.accept_signal_runner(&grp, "mon_fair_usd", "rs-2", Some(1)));
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Multi-publisher collision on the same unscoped key fails closed once (Err(true)) then
        // suppresses subsequent writes (Err(false)).
        assert_eq!(
            tracker.check_unscoped_write("val", "shared_key", "strategy", "alpha"),
            Ok(true)
        );
        assert_eq!(
            tracker.check_unscoped_write("val", "shared_key", "strategy", "alpha"),
            Ok(true)
        );
        assert_eq!(
            tracker.check_unscoped_write("val", "shared_key", "signal_runner", "beta"),
            Err(true)
        );
        assert_eq!(
            tracker.check_unscoped_write("val", "shared_key", "strategy", "alpha"),
            Err(false)
        );
    }
}
