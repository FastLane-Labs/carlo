//! Lightweight Core NATS subscriber that consumes Monte's live streams and emits [`SignalDelta`]
//! events directly into [`crate::runtime::EventSender`].
//!
//! Preserves Monte source identity, session/sequence monotonicity, source timestamps,
//! wildcard collision protection, and explicit fail-closed invalidation on `null` / invalid marks.

use crate::protocol::Event;
use crate::runtime::EventSender;
use crate::signals::{SignalDelta, SignalState, scoped_key};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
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
    actors: Vec<MonteActorStatus>,
    #[serde(default)]
    positions: Vec<MontePositionStatus>,
}

#[derive(Debug, Deserialize)]
struct MonteActorStatus {
    #[serde(default)]
    actor_id: String,
    #[serde(default)]
    instrument: String,
    #[serde(default)]
    valuation: String,
    #[serde(default)]
    fair_value_number: Option<f64>,
    #[serde(default)]
    fair_value_is_valid: bool,
}

#[derive(Debug, Deserialize)]
struct MontePositionStatus {
    instrument: String,
    position: f64,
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

#[derive(Clone, Default)]
pub struct StrategyStreamTracker {
    sessions: Arc<Mutex<HashMap<String, (String, u64)>>>,
    allowed_strategies: Arc<HashSet<String>>,
    accept_valuations: bool,
    unscoped_owners: Arc<Mutex<HashMap<String, Option<String>>>>,
    known_valuation_keys: Arc<HashSet<String>>,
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
            sessions: Arc::new(Mutex::new(HashMap::new())),
            allowed_strategies: Arc::new(allowed),
            accept_valuations,
            unscoped_owners: Arc::new(Mutex::new(HashMap::new())),
            known_valuation_keys: Arc::new(known_valuation_keys),
        }
    }

    fn check_unscoped_write(&self, kind_tag: &str, key: &str, sid: &str) -> std::result::Result<bool, bool> {
        if self.allowed_strategies.len() == 1 {
            return Ok(true);
        }
        if self.allowed_strategies.len() > 1 {
            return Ok(false);
        }
        let owner_key = format!("{kind_tag}:{key}");
        let mut guard = self.unscoped_owners.lock().expect("unscoped owners lock");
        match guard.get_mut(&owner_key) {
            None => {
                guard.insert(owner_key, Some(sid.to_owned()));
                Ok(true)
            }
            Some(Some(existing)) if existing == sid => Ok(true),
            Some(slot @ Some(_)) => {
                let prev = slot.take().unwrap_or_default();
                warn!(
                    key = %key,
                    first_strategy = %prev,
                    second_strategy = %sid,
                    "wildcard Monte NATS subscription saw multiple strategies publishing the same key; invalidating ambiguous unscoped key"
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
        let mut guard = self.sessions.lock().expect("strategy tracker lock");
        match guard.get_mut(strategy_id) {
            Some((prev_session, prev_seq)) => {
                if !session_id.is_empty() && prev_session != session_id {
                    *prev_session = session_id.to_owned();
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

/// Spawns the async Monte NATS edge task pushing [`Event::SignalDelta`] directly into Core's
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
                _ = shutdown.changed() => if *shutdown.borrow() { break; },
                res = run_nats_session(&cfg.nats_addr, &subjects, &tracker, &event_tx) => {
                    match res {
                        Ok(()) => warn!("Monte NATS session ended cleanly; reconnecting in 1s"),
                        Err(err) => warn!(error = %err, addr = %cfg.nats_addr, "Monte NATS error; reconnecting in 1s"),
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
    let (auth_json, host) = split_nats_addr(addr);
    let stream = TcpStream::connect(host)
        .await
        .with_context(|| format!("failed to connect to NATS at {host}"))?;
    stream.set_nodelay(true)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    let mut line = String::new();
    let n = reader.read_line(&mut line).await?;
    if n == 0 || !line.starts_with("INFO ") {
        bail!("expected NATS INFO handshake, got: {}", line.trim());
    }

    let connect_cmd = format!(
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"name\":\"carlo\"{auth_json}}}\r\n"
    );
    write_half.write_all(connect_cmd.as_bytes()).await?;

    let mut sid_kinds: HashMap<u64, SubjectKind> = HashMap::new();
    for (idx, (subject, kind)) in subjects.iter().enumerate() {
        let sid = (idx as u64) + 1;
        sid_kinds.insert(sid, *kind);
        let sub_cmd = format!("SUB {subject} {sid}\r\n");
        write_half.write_all(sub_cmd.as_bytes()).await?;
    }
    write_half.write_all(b"PING\r\n").await?;
    write_half.flush().await?;
    info!(host = %host, count = subjects.len(), "connected to Monte NATS");

    loop {
        line.clear();
        let bytes_read = reader.read_line(&mut line).await?;
        if bytes_read == 0 {
            bail!("NATS EOF");
        }
        let trimmed = line.trim_end_matches(&['\r', '\n'][..]);
        if trimmed == "PING" {
            write_half.write_all(b"PONG\r\n").await?;
            write_half.flush().await?;
            continue;
        }
        if trimmed == "PONG" || trimmed == "+OK" || trimmed.starts_with("INFO ") {
            continue;
        }
        if trimmed.starts_with("-ERR") {
            bail!("NATS server error: {trimmed}");
        }
        if let Some(rest) = trimmed.strip_prefix("MSG ") {
            let parts: Vec<&str> = rest.split_whitespace().collect();
            if parts.len() < 3 {
                continue;
            }
            let subject = parts[0];
            let sid: u64 = parts[1].parse().unwrap_or(0);
            let payload_len: usize = parts[parts.len() - 1].parse().unwrap_or(0);
            let mut payload = vec![0u8; payload_len + 2];
            reader.read_exact(&mut payload).await?;
            payload.truncate(payload_len);

            if let Some(&kind) = sid_kinds.get(&sid) {
                for delta in parse_nats_payload(kind, subject, &payload, tracker) {
                    let urgent = matches!(kind, SubjectKind::DirectSideControl);
                    let pushed = if urgent {
                        event_tx.try_send_high(Event::SignalDelta(delta))
                    } else {
                        event_tx.try_send(Event::SignalDelta(delta))
                    };
                    if !pushed {
                        warn!(
                            subject,
                            "Core event queue saturated dropping Monte NATS envelope; invalidating NATS signals"
                        );
                        let _ = event_tx.send_high(Event::SignalDelta(SignalDelta::InvalidateAllNats));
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
                            let unscoped_perm = tracker.check_unscoped_write("val", k, sid);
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
                        match tracker.check_unscoped_write("pos", &pos.instrument, sid) {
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
            if let Ok(DirectValuationBatch {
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
            if let Ok(DirectTakerRateBatch {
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

fn split_nats_addr(raw: &str) -> (String, &str) {
    let stripped = raw.strip_prefix("nats://").unwrap_or(raw);
    if let Some((creds, host)) = stripped.split_once('@') {
        if let Some((user, pass)) = creds.split_once(':') {
            return (
                format!(
                    ",\"user\":{},\"pass\":{}",
                    serde_json::json!(user),
                    serde_json::json!(pass)
                ),
                host,
            );
        }
        return (
            format!(",\"auth_token\":{}", serde_json::json!(creds)),
            host,
        );
    }
    (String::new(), stripped)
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
}
