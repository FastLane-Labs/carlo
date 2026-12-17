//! Lightweight Core NATS subscriber that consumes Monte's live streams.
//!
//! Supports:
//! 1. Monte's standard `strategy.<id>.status` (`StrategyStatusSnapshot`):
//!    - Reads `actors[].fair_value_number` + `actors[].fair_value_is_valid` (keyed by actor_id,
//!      valuation signal name, and instrument) into `ValuationStore`.
//!    - Reads `positions[].position` (keyed by instrument) into `OffchainShortStore`.
//! 2. Direct JSON valuation messages (`{"symbol": "WETH", "price_usd": 2050.0, "valid": true}`
//!    or batch `{"prices": {"WETH": 2050.0, ...}}`).
//! 3. Direct JSON offchain-short messages (`{"instrument": "HYPERLIQUID.ETHUSDCP", "position": -12.5}`
//!    or batch `{"positions": {"HYPERLIQUID.ETHUSDCP": -12.5}}`).

use crate::state::{OffchainShortStore, ValuationStore};
use anyhow::{Context, Result, bail};
use serde::Deserialize;
use std::collections::HashMap;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tracing::{info, warn};

#[derive(Debug, Deserialize)]
struct MonteStrategyStatus {
    #[serde(default)]
    strategy_id: String,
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
#[serde(untagged)]
enum DirectValuationMsg {
    Single {
        #[serde(alias = "symbol", alias = "key", alias = "token")]
        symbol: String,
        price_usd: f64,
        #[serde(default = "default_true")]
        valid: bool,
    },
    Batch {
        prices: HashMap<String, f64>,
        #[serde(default = "default_true")]
        valid: bool,
    },
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum DirectShortMsg {
    Single {
        #[serde(alias = "instrument", alias = "symbol", alias = "key")]
        instrument: String,
        #[serde(alias = "position", alias = "position_units", alias = "net_external_units")]
        position: f64,
    },
    Batch {
        positions: HashMap<String, f64>,
    },
}

fn default_true() -> bool {
    true
}

#[derive(Clone)]
pub struct MonteNatsConfig {
    pub nats_addr: String,
    pub strategy_status_subjects: Vec<String>,
    pub valuation_subjects: Vec<String>,
    pub offchain_short_subjects: Vec<String>,
}

pub fn spawn_monte_nats_listener(
    cfg: MonteNatsConfig,
    valuations: ValuationStore,
    shorts: OffchainShortStore,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut subjects = Vec::new();
        for s in &cfg.strategy_status_subjects {
            subjects.push((s.clone(), SubjectKind::StrategyStatus));
        }
        for s in &cfg.valuation_subjects {
            subjects.push((s.clone(), SubjectKind::DirectValuation));
        }
        for s in &cfg.offchain_short_subjects {
            subjects.push((s.clone(), SubjectKind::DirectShort));
        }
        if subjects.is_empty() {
            info!("no Monte NATS subjects configured; NATS listener idle");
            return;
        }

        loop {
            match run_nats_session(&cfg.nats_addr, &subjects, &valuations, &shorts).await {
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
}

async fn run_nats_session(
    addr: &str,
    subjects: &[(String, SubjectKind)],
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) -> Result<()> {
    let (auth_json, host) = split_nats_addr(addr);
    let stream = TcpStream::connect(host)
        .await
        .with_context(|| format!("failed to connect to NATS at {host}"))?;
    stream.set_nodelay(true)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // Read initial INFO line from NATS server.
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
                apply_nats_payload(kind, subject, &payload, valuations, shorts);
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
    match kind {
        SubjectKind::StrategyStatus => {
            if let Ok(status) = serde_json::from_slice::<MonteStrategyStatus>(payload) {
                for actor in &status.actors {
                    if let Some(fv) = actor.fair_value_number {
                        let valid = status.feeds_valid && actor.fair_value_is_valid;
                        let src = format!("monte:{}", status.strategy_id);
                        if !actor.actor_id.is_empty() {
                            valuations.update(actor.actor_id.clone(), fv, valid, src.clone());
                        }
                        if !actor.valuation.is_empty() {
                            valuations.update(actor.valuation.clone(), fv, valid, src.clone());
                        }
                        if !actor.instrument.is_empty() {
                            valuations.update(actor.instrument.clone(), fv, valid, src);
                        }
                    }
                }
                for pos in &status.positions {
                    shorts.update(pos.instrument.clone(), pos.position, format!("monte:{}", status.strategy_id));
                }
            }
        }
        SubjectKind::DirectValuation => {
            if let Ok(msg) = serde_json::from_slice::<DirectValuationMsg>(payload) {
                match msg {
                    DirectValuationMsg::Single {
                        symbol,
                        price_usd,
                        valid,
                    } => {
                        valuations.update(symbol, price_usd, valid, format!("nats:{subject}"));
                    }
                    DirectValuationMsg::Batch { prices, valid } => {
                        for (sym, px) in prices {
                            valuations.update(sym, px, valid, format!("nats:{subject}"));
                        }
                    }
                }
            }
        }
        SubjectKind::DirectShort => {
            if let Ok(msg) = serde_json::from_slice::<DirectShortMsg>(payload) {
                match msg {
                    DirectShortMsg::Single { instrument, position } => {
                        shorts.update(instrument, position, format!("nats:{subject}"));
                    }
                    DirectShortMsg::Batch { positions } => {
                        for (inst, pos) in positions {
                            shorts.update(inst, pos, format!("nats:{subject}"));
                        }
                    }
                }
            }
        }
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
    fn parses_monte_strategy_status_valuations_and_offchain_shorts() {
        let sample = br#"{
            "strategy_id": "mon_mm_v1",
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
        apply_nats_payload(SubjectKind::StrategyStatus, "strategy.mon_mm_v1.status", sample, &vals, &shorts);

        assert_eq!(vals.get_fresh("weth_fair_usd", Duration::from_secs(5)), Some(2450.75));
        assert_eq!(vals.get_fresh("quoter_weth", Duration::from_secs(5)), Some(2450.75));
        assert_eq!(shorts.get("HYPERLIQUID.ETHUSDCP"), Some(-14.25));
    }
}
