//! FastLane validator schedule API poller.
//!
//! Queries Monad's FastLane leader API (`https://monad-leader.fastlane.xyz/v1/leaderinfo`) and
//! preserves all public schedule metadata (`block_number`, `round`, `epoch`, `leader_id`,
//! `leader_secp_pubkey`, `leader_coinbase`, `fastlane_enabled`) for Carlo Core and downstream
//! custom schedulers.

use anyhow::Result;
use arc_swap::ArcSwap;
use carlo_core::wire::parse_address;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Parsed public leader-schedule entry for one upcoming block.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaderBlockInfo {
    pub block_number: u64,
    pub round: Option<u64>,
    pub epoch: Option<u64>,
    pub leader_id: Option<u32>,
    pub leader_secp_pubkey: Option<String>,
    pub leader_coinbase: Option<[u8; 20]>,
    pub fastlane_enabled: bool,
}

impl LeaderBlockInfo {
    /// Minimal constructor when only `(block_number, fastlane_enabled)` is known.
    #[inline]
    pub const fn minimal(block_number: u64, fastlane_enabled: bool) -> Self {
        Self {
            block_number,
            round: None,
            epoch: None,
            leader_id: None,
            leader_secp_pubkey: None,
            leader_coinbase: None,
            fastlane_enabled,
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
pub struct LeaderEntry {
    pub block_number: String,
    #[serde(default)]
    pub round: Option<String>,
    #[serde(default)]
    pub epoch: Option<String>,
    #[serde(default)]
    pub leader_id: Option<u32>,
    #[serde(default)]
    pub leader_secp_pubkey: Option<String>,
    #[serde(default)]
    pub leader_coinbase: Option<String>,
    #[serde(default)]
    pub fastlane_enabled: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct LeaderEnvelope {
    data: Vec<LeaderEntry>,
}

#[derive(Clone, Default)]
struct ScheduleState {
    by_block: BTreeMap<u64, LeaderBlockInfo>,
    last_refresh: Option<Instant>,
}

#[derive(Clone)]
pub struct FastLaneLeaderClient {
    url: String,
    http: reqwest::Client,
    state: Arc<ArcSwap<ScheduleState>>,
}

impl FastLaneLeaderClient {
    pub fn new(url: String) -> Result<Self> {
        let http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .timeout(Duration::from_secs(3))
            .build()?;
        Ok(Self {
            url,
            http,
            state: Arc::new(ArcSwap::from_pointee(ScheduleState::default())),
        })
    }

    /// Fetches parsed [`LeaderBlockInfo`] entries directly for Core's lock-free
    /// `FastLaneSchedule` without touching any internal state.
    pub async fn fetch_entries(&self) -> Result<Vec<LeaderBlockInfo>> {
        let resp = self.http.get(&self.url).send().await?.error_for_status()?;
        let raw = resp.bytes().await?;
        let entries = parse_leader_entries(&raw)?;
        Ok(entries.into_iter().filter_map(decode_leader_entry).collect())
    }

    pub async fn refresh(&self) -> Result<usize> {
        let entries = self.fetch_entries().await?;
        let inserted = entries.len();
        let now = Instant::now();
        self.state.rcu(|prev| {
            let mut next = (**prev).clone();
            for info in &entries {
                next.by_block.insert(info.block_number, info.clone());
            }
            if let Some(&max_block) = next.by_block.keys().next_back() {
                let cutoff = max_block.saturating_sub(32);
                next.by_block.retain(|&b, _| b >= cutoff);
            }
            next.last_refresh = Some(now);
            next
        });
        Ok(inserted)
    }

    /// Returns `Some(true)` if the target block's validator uses FastLane, `Some(false)` if not,
    /// or `None` if the schedule has no fresh entry for `target_block`.
    ///
    /// Wait-free lock-free lookup via `ArcSwap::load`.
    pub fn is_fastlane_enabled(&self, target_block: u64, max_stale: Duration) -> Option<bool> {
        let snap = self.state.load();
        let last = snap.last_refresh?;
        if last.elapsed() > max_stale {
            return None;
        }
        snap.by_block.get(&target_block).map(|e| e.fastlane_enabled)
    }
}

fn decode_leader_entry(e: LeaderEntry) -> Option<LeaderBlockInfo> {
    let block_number = parse_block_number(&e.block_number)?;
    let round = e.round.as_deref().and_then(parse_block_number);
    let epoch = e.epoch.as_deref().and_then(parse_block_number);
    let leader_secp_pubkey = e
        .leader_secp_pubkey
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    let leader_coinbase = e
        .leader_coinbase
        .as_deref()
        .and_then(|s| parse_address(s).ok());
    Some(LeaderBlockInfo {
        block_number,
        round,
        epoch,
        leader_id: e.leader_id,
        leader_secp_pubkey,
        leader_coinbase,
        fastlane_enabled: e.fastlane_enabled,
    })
}

fn parse_leader_entries(raw: &[u8]) -> Result<Vec<LeaderEntry>> {
    if let Ok(list) = serde_json::from_slice::<Vec<LeaderEntry>>(raw) {
        return Ok(list);
    }
    if let Ok(env) = serde_json::from_slice::<LeaderEnvelope>(raw) {
        return Ok(env.data);
    }
    let single = serde_json::from_slice::<LeaderEntry>(raw)?;
    Ok(vec![single])
}

fn parse_block_number(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if let Some(hex_part) = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        u64::from_str_radix(hex_part, 16).ok()
    } else {
        s.parse::<u64>().ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_hex_and_decimal_block_numbers_and_full_leader_metadata() {
        assert_eq!(parse_block_number("0x64"), Some(100));
        assert_eq!(parse_block_number("12345"), Some(12345));
        assert_eq!(parse_block_number("invalid"), None);

        let raw = br#"{"data":[{"block_number":"0x64","round":"0x65","epoch":"0x2","leader_id":42,"leader_secp_pubkey":"0x02abcd","leader_coinbase":"0x1111111111111111111111111111111111111111","fastlane_enabled":true}]}"#;
        let parsed = parse_leader_entries(raw).unwrap();
        let info = decode_leader_entry(parsed[0].clone()).unwrap();
        assert_eq!(info.block_number, 100);
        assert_eq!(info.round, Some(101));
        assert_eq!(info.epoch, Some(2));
        assert_eq!(info.leader_id, Some(42));
        assert_eq!(info.leader_secp_pubkey.as_deref(), Some("0x02abcd"));
        assert_eq!(info.leader_coinbase, Some([0x11; 20]));
        assert!(info.fastlane_enabled);
    }
}
