//! Lightweight Core NATS subscriber that consumes Monte's live streams.
//!
//! Preserves Monte source identity, session/sequence monotonicity, source timestamps,
//! and explicit invalidation on `null` or `fair_value_is_valid == false`:
//! 1. Monte's standard `strategy.<id>.status` (`StrategyStatusSnapshot`):
//!    - Scopes every write by `strategy_id` (and optionally restricts to `allowed_strategy_ids`).
//!    - Drops out-of-order snapshots whose `sequence <= last_sequence` within the same `session_id`.
//!    - Invalidates actors with `fair_value_number == null`, `!fair_value_is_valid`, or `!feeds_valid`.
//!    - Writes positions with source timestamps and invalidates missing positions on disconnect/staleness.
//! 2. Direct JSON valuation & offchain-short subjects (`prop_amm.valuation.*`, `prop_amm.shorts.*`).
//! 3. Direct JSON side-control subjects (`prop_amm.sides.*`): per-token bid/ask restrictions from an
//!    external risk process. Accepted even when `accept_valuations` is false (in-process Monte mode).

use crate::state::{MarketRateStore, OffchainShortStore, ValuationStore, scoped_key};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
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
    /// Tracks which `strategy_id` owns each unscoped valuation/position key under wildcard
    /// subscriptions (`allowed_strategies.is_empty()`). `Some(sid)` = single-owner; `None` = collided.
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

    /// Returns `Ok(true)` if `sid` may safely write unscoped key `key`, `Ok(false)` if unscoped
    /// writes are disabled (multi-strategy allowlist), or `Err(true)` on a wildcard collision
    /// (caller MUST invalidate the ambiguous unscoped key).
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
                    "wildcard Monte NATS subscription saw multiple strategies publishing the same key; invalidating ambiguous unscoped key (set monte.allowed_strategy_ids or per-token monte_strategy_id)"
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
                    // New strategy session restarted -> reset sequence cleanly.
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
    /// Configured `monte_valuation_key` values across `[[monte.tokens]]`. When non-empty, side-control
    /// messages naming an unrecognized key emit a warning so config typos are caught immediately.
    pub known_valuation_keys: HashSet<String>,
    /// Set `false` in `monte-inprocess` mode so NATS does not overwrite in-process SignalGraph marks.
    pub accept_valuations: bool,
}

pub fn spawn_monte_nats_listener(
    cfg: MonteNatsConfig,
    valuations: ValuationStore,
    shorts: OffchainShortStore,
    market_rates: MarketRateStore,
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
            match run_nats_session(&cfg.nats_addr, &subjects, &tracker, &valuations, &shorts, &market_rates).await {
                Ok(()) => warn!("Monte NATS session ended cleanly; reconnecting in 1s"),
                Err(err) => warn!(error = %err, addr = %cfg.nats_addr, "Monte NATS error; reconnecting in 1s"),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

#[derive(Clone, Copy, Debug)]
pub enum SubjectKind {
    StrategyStatus,
    DirectValuation,
    DirectShort,
    DirectTakerRate,
    DirectSideControl,
}

async fn run_nats_session(
    addr: &str,
    subjects: &[(String, SubjectKind)],
    tracker: &StrategyStreamTracker,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
    market_rates: &MarketRateStore,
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
        "CONNECT {{\"verbose\":false,\"pedantic\":false,\"name\":\"monte-prop-amm\"{auth_json}}}\r\n"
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
                apply_nats_payload_with_rates(kind, subject, &payload, tracker, valuations, shorts, market_rates);
            }
        }
    }
}

pub fn apply_nats_payload(
    kind: SubjectKind,
    subject: &str,
    payload: &[u8],
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) {
    let tracker = StrategyStreamTracker::new(&[], true);
    apply_nats_payload_tracked(kind, subject, payload, &tracker, valuations, shorts);
}

pub fn apply_nats_payload_tracked(
    kind: SubjectKind,
    subject: &str,
    payload: &[u8],
    tracker: &StrategyStreamTracker,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) {
    let rates = MarketRateStore::new();
    apply_nats_payload_with_rates(kind, subject, payload, tracker, valuations, shorts, &rates);
}

pub fn apply_nats_payload_with_rates(
    kind: SubjectKind,
    subject: &str,
    payload: &[u8],
    tracker: &StrategyStreamTracker,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
    market_rates: &MarketRateStore,
) {
    match kind {
        SubjectKind::DirectSideControl => {
            apply_side_control_payload(subject, payload, &tracker.known_valuation_keys, valuations)
        }
        SubjectKind::StrategyStatus => {
            if let Ok(status) = serde_json::from_slice::<MonteStrategyStatus>(payload) {
                let sid = status.strategy_id.trim();
                if !tracker.accept_snapshot(sid, status.session_id.trim(), status.sequence) {
                    return;
                }
                let src = format!("monte:{sid}");

                if tracker.accept_valuations {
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
                                    valuations.update_with_timestamp(
                                        &sk,
                                        fv,
                                        true,
                                        status.timestamp_ns,
                                        &src,
                                    );
                                    match unscoped_perm {
                                        Ok(true) => valuations.update_with_timestamp(
                                            k,
                                            fv,
                                            true,
                                            status.timestamp_ns,
                                            &src,
                                        ),
                                        Err(_) => valuations.invalidate(k, "monte:ambiguous-wildcard"),
                                        Ok(false) => {}
                                    }
                                }
                                _ => {
                                    // Null or invalid fair value MUST invalidate previously cached marks!
                                    valuations.invalidate(&sk, &src);
                                    if matches!(unscoped_perm, Ok(true) | Err(_)) {
                                        valuations.invalidate(k, &src);
                                    }
                                }
                            }
                        }
                    }
                }

                for pos in &status.positions {
                    if !pos.instrument.is_empty() && pos.position.is_finite() {
                        let sk = scoped_key(Some(sid), &pos.instrument);
                        shorts.update_with_timestamp(&sk, pos.position, true, status.timestamp_ns, &src);
                        match tracker.check_unscoped_write("pos", &pos.instrument, sid) {
                            Ok(true) => shorts.update_with_timestamp(
                                &pos.instrument,
                                pos.position,
                                true,
                                status.timestamp_ns,
                                &src,
                            ),
                            Err(_) => shorts.invalidate(&pos.instrument, "monte:ambiguous-wildcard"),
                            Ok(false) => {}
                        }
                    }
                }
            }
        }
        SubjectKind::DirectValuation => {
            if !tracker.accept_valuations {
                return;
            }
            let src = format!("nats:{subject}");
            if let Ok(DirectValuationBatch {
                prices,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectValuationBatch>(payload)
            {
                let batch = prices.iter().map(|(sym, px_opt)| match *px_opt {
                    Some(px) if valid && px.is_finite() && px > 0.0 => {
                        (sym.as_str(), px, true, timestamp_ns, src.as_str())
                    }
                    _ => (sym.as_str(), 0.0, false, None, src.as_str()),
                });
                valuations.update_batch(batch);
            } else if let Ok(DirectValuationSingle {
                symbol,
                price_usd,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectValuationSingle>(payload)
            {
                match price_usd {
                    Some(px) if valid && px.is_finite() && px > 0.0 => {
                        valuations.update_with_timestamp(&symbol, px, true, timestamp_ns, &src);
                    }
                    _ => valuations.invalidate(&symbol, &src),
                }
            }
        }
        SubjectKind::DirectShort => {
            let src = format!("nats:{subject}");
            if let Ok(DirectShortBatch {
                positions,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectShortBatch>(payload)
            {
                for (inst, pos) in positions {
                    shorts.update_with_timestamp(&inst, pos, valid, timestamp_ns, &src);
                }
            } else if let Ok(DirectShortSingle {
                instrument,
                position,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectShortSingle>(payload)
            {
                shorts.update_with_timestamp(&instrument, position, valid, timestamp_ns, &src);
            }
        }
        SubjectKind::DirectTakerRate => {
            let src = format!("nats:{subject}");
            if let Ok(DirectTakerRateBatch {
                rates,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectTakerRateBatch>(payload)
            {
                for (k, r_opt) in rates {
                    match r_opt {
                        Some(r) if valid && r.is_finite() && r > 0.0 => {
                            market_rates.update_with_timestamp(&k, r, true, timestamp_ns, &src);
                        }
                        _ => market_rates.invalidate(&k, &src),
                    }
                }
            } else if let Ok(DirectTakerRateSingle {
                key,
                rate,
                valid,
                timestamp_ns,
            }) = serde_json::from_slice::<DirectTakerRateSingle>(payload)
            {
                match rate {
                    Some(r) if valid && r.is_finite() && r > 0.0 => {
                        market_rates.update_with_timestamp(&key, r, true, timestamp_ns, &src);
                    }
                    _ => market_rates.invalidate(&key, &src),
                }
            }
        }
    }
}

fn apply_side_control_payload(
    subject: &str,
    payload: &[u8],
    known_valuation_keys: &HashSet<String>,
    valuations: &ValuationStore,
) {
    let src = format!("nats:{subject}");
    match serde_json::from_slice::<DirectSideControlBatch>(payload) {
        Ok(DirectSideControlBatch { sides, valid, timestamp_ns }) => {
            for (key, ctl) in sides {
                if !known_valuation_keys.is_empty() && !known_valuation_keys.contains(&key) {
                    warn!(
                        subject,
                        key = %key,
                        "side-control message references key not matching any configured token's monte_valuation_key"
                    );
                }
                match ctl {
                    Some(c) => valuations.update_side_control(&key, c.bid, c.ask, valid, timestamp_ns, &src),
                    // An invalid message never reopens a side, even for a key it names as `null`.
                    None if !valid => valuations.update_side_control(&key, false, false, false, timestamp_ns, &src),
                    None => valuations.clear_side_control(&key),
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
                format!(",\"user\":{},\"pass\":{}", serde_json::json!(user), serde_json::json!(pass)),
                host,
            );
        }
        return (format!(",\"auth_token\":{}", serde_json::json!(creds)), host);
    }
    (String::new(), stripped)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn side_control_subject_restricts_clears_and_fails_closed() {
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        // Accepted even when NATS valuations are ignored (monte-inprocess mode).
        let tracker = StrategyStreamTracker::new(&[], false);
        let age = Duration::from_secs(5);
        let apply = |p: &str| {
            let subject = "prop_amm.sides.risk";
            apply_nats_payload_tracked(SubjectKind::DirectSideControl, subject, p.as_bytes(), &tracker, &vals, &shorts)
        };

        apply(r#"{"sides":{"weth_fv":{"bid":false,"ask":true},"wmon_fv":{"bid":true,"ask":false}},"valid":true}"#);
        assert_eq!(vals.allowed_sides_scoped(None, "weth_fv", age), crate::state::SIDE_ASK);
        assert_eq!(vals.allowed_sides_scoped(None, "wmon_fv", age), crate::state::SIDE_BID);

        apply(r#"{"sides":{"weth_fv":null}}"#);
        assert_eq!(vals.allowed_sides_scoped(None, "weth_fv", age), crate::state::SIDES_BOTH);

        apply(r#"{"sides":{"weth_fv":null,"wmon_fv":{"bid":true,"ask":true}},"valid":false}"#);
        assert_eq!(vals.allowed_sides_scoped(None, "weth_fv", age), 0);
        assert_eq!(vals.allowed_sides_scoped(None, "wmon_fv", age), 0);

        apply("not json"); // ignored, state unchanged
        assert_eq!(vals.allowed_sides_scoped(None, "wmon_fv", age), 0);
    }

    #[test]
    fn parses_monte_strategy_status_valuations_and_offchain_shorts() {
        let sample = br#"{
            "strategy_id": "mon_mm_v1",
            "session_id": "sess-1",
            "sequence": 1,
            "feeds_valid": true,
            "actors": [
                {
                    "actor_id": "quoter_weth",
                    "instrument": "BINANCE.ETHUSDT",
                    "valuation": "weth_fair_usd",
                    "fair_value_number": 2450.75,
                    "fair_value_is_valid": true
                }
            ],
            "positions": [
                { "instrument": "HYPERLIQUID.ETHUSDCP", "position": -14.25 }
            ]
        }"#;

        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        let tracker = StrategyStreamTracker::new(&["mon_mm_v1".to_owned()], true);
        apply_nats_payload_tracked(
            SubjectKind::StrategyStatus,
            "strategy.mon_mm_v1.status",
            sample,
            &tracker,
            &vals,
            &shorts,
        );

        assert_eq!(vals.get_fresh("weth_fair_usd", Duration::from_secs(5)), Some(2450.75));
        assert_eq!(
            vals.get_fresh_scoped(Some("mon_mm_v1"), "weth_fair_usd", Duration::from_secs(5)),
            Some(2450.75)
        );
        assert_eq!(
            shorts.get_fresh_scoped(Some("mon_mm_v1"), "HYPERLIQUID.ETHUSDCP", Duration::from_secs(5)),
            Some(-14.25)
        );
    }

    #[test]
    fn enforces_sequence_order_strategy_isolation_and_null_invalidation() {
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        let tracker = StrategyStreamTracker::new(&["strat_a".to_owned()], true);

        // 1. Sequence 12 lands first with $2000 and -10.0 short
        let msg_12 = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 12,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": 2000.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": -10.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_12, &tracker, &vals, &shorts);
        assert_eq!(vals.get_fresh_scoped(Some("strat_a"), "eth_fv", Duration::from_secs(5)), Some(2000.0));
        assert_eq!(shorts.get_fresh_scoped(Some("strat_a"), "HL.ETH", Duration::from_secs(5)), Some(-10.0));

        // 2. Late sequence 11 arrives -> MUST NOT regress mark or position!
        let msg_11 = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 11,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": 1500.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": -1.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_11, &tracker, &vals, &shorts);
        assert_eq!(vals.get_fresh_scoped(Some("strat_a"), "eth_fv", Duration::from_secs(5)), Some(2000.0));
        assert_eq!(shorts.get_fresh_scoped(Some("strat_a"), "HL.ETH", Duration::from_secs(5)), Some(-10.0));

        // 3. Different unallowed strategy with same alias -> MUST NOT overwrite!
        let msg_b = br#"{
            "strategy_id": "strat_b",
            "session_id": "s9",
            "sequence": 99,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": 9999.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": 0.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_b.status", msg_b, &tracker, &vals, &shorts);
        assert_eq!(vals.get_fresh("eth_fv", Duration::from_secs(5)), Some(2000.0));
        assert_eq!(shorts.get("HL.ETH"), Some(-10.0));

        // 4. Sequence 13 with null fair_value_number -> MUST invalidate cached mark immediately!
        let msg_13_null = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 13,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "eth_fv", "fair_value_number": null, "fair_value_is_valid": false}],
            "positions": [{"instrument": "HL.ETH", "position": -10.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_13_null, &tracker, &vals, &shorts);
        assert_eq!(vals.get_fresh_scoped(Some("strat_a"), "eth_fv", Duration::from_secs(5)), None);
        assert_eq!(vals.get_fresh("eth_fv", Duration::from_secs(5)), None);
    }

    #[test]
    fn wildcard_collision_invalidates_unscoped_key_while_preserving_scoped_keys() {
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        // Empty allowed_strategy_ids (default wildcard subscription)
        let tracker = StrategyStreamTracker::new(&[], true);

        let msg_a = br#"{
            "strategy_id": "strat_a",
            "session_id": "s1",
            "sequence": 1,
            "feeds_valid": true,
            "actors": [{"actor_id": "a1", "valuation": "shared_fv", "fair_value_number": 2000.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": -5.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_a.status", msg_a, &tracker, &vals, &shorts);
        assert_eq!(vals.get_fresh("shared_fv", Duration::from_secs(5)), Some(2000.0));

        // Second strategy publishes the same valuation name -> unscoped key MUST be invalidated instead of silently overwritten!
        let msg_b = br#"{
            "strategy_id": "strat_b",
            "session_id": "s2",
            "sequence": 1,
            "feeds_valid": true,
            "actors": [{"actor_id": "b1", "valuation": "shared_fv", "fair_value_number": 3000.0, "fair_value_is_valid": true}],
            "positions": [{"instrument": "HL.ETH", "position": -12.0}]
        }"#;
        apply_nats_payload_tracked(SubjectKind::StrategyStatus, "strategy.strat_b.status", msg_b, &tracker, &vals, &shorts);

        assert_eq!(vals.get_fresh("shared_fv", Duration::from_secs(5)), None);
        assert_eq!(shorts.get_fresh_scoped(None, "HL.ETH", Duration::from_secs(5)), None);
        // Scoped keys remain cleanly isolated and accurate!
        assert_eq!(vals.get_fresh_scoped(Some("strat_a"), "shared_fv", Duration::from_secs(5)), Some(2000.0));
        assert_eq!(vals.get_fresh_scoped(Some("strat_b"), "shared_fv", Duration::from_secs(5)), Some(3000.0));
        assert_eq!(shorts.get_fresh_scoped(Some("strat_a"), "HL.ETH", Duration::from_secs(5)), Some(-5.0));
        assert_eq!(shorts.get_fresh_scoped(Some("strat_b"), "HL.ETH", Duration::from_secs(5)), Some(-12.0));
    }

    #[test]
    fn parses_direct_taker_rate_messages_and_invalidates_nulls() {
        let vals = ValuationStore::new();
        let shorts = OffchainShortStore::new();
        let rates = MarketRateStore::new();
        let tracker = StrategyStreamTracker::new(&[], true);

        let msg = br#"{"pair":"USDC/WMON","rate":123.45,"valid":true}"#;
        apply_nats_payload_with_rates(
            SubjectKind::DirectTakerRate,
            "prop_amm.taker_rate.usdc_wmon",
            msg,
            &tracker,
            &vals,
            &shorts,
            &rates,
        );
        assert_eq!(rates.get_fresh("USDC/WMON", Duration::from_secs(5)), Some(123.45));

        let batch = br#"{"rates":{"WMON/USDC":0.0081}}"#;
        apply_nats_payload_with_rates(
            SubjectKind::DirectTakerRate,
            "prop_amm.taker_rate.batch",
            batch,
            &tracker,
            &vals,
            &shorts,
            &rates,
        );
        assert_eq!(rates.get_fresh("WMON/USDC", Duration::from_secs(5)), Some(0.0081));

        // Also verify direct valuation & short JSON parsing under workspace serde_json/arbitrary_precision!
        apply_nats_payload_with_rates(
            SubjectKind::DirectValuation,
            "prop_amm.valuation.weth",
            br#"{"key":"weth_fv","price_usd":2500.5,"valid":true}"#,
            &tracker,
            &vals,
            &shorts,
            &rates,
        );
        assert_eq!(vals.get_fresh("weth_fv", Duration::from_secs(5)), Some(2500.5));
        apply_nats_payload_with_rates(
            SubjectKind::DirectShort,
            "prop_amm.shorts.eth",
            br#"{"instrument":"HL.ETH","position":-4.25}"#,
            &tracker,
            &vals,
            &shorts,
            &rates,
        );
        assert_eq!(shorts.get("HL.ETH"), Some(-4.25));

        let invalid = br#"{"pair":"USDC/WMON","rate":null,"valid":false}"#;
        apply_nats_payload_with_rates(
            SubjectKind::DirectTakerRate,
            "prop_amm.taker_rate.usdc_wmon",
            invalid,
            &tracker,
            &vals,
            &shorts,
            &rates,
        );
        assert_eq!(rates.get_fresh("USDC/WMON", Duration::from_secs(5)), None);
    }
}
