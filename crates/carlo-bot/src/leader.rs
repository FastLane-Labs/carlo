//! FastLane validator schedule API poller.
//!
//! Queries Monad's FastLane leader API (`https://monad-leader.fastlane.xyz/v1/leaderinfo`)
//! SOLELY to check `fastlane_enabled` for upcoming blocks so the publisher knows whether
//! to route urgent updates through FastLane AuctionHandler or fall back to a Priority Gas
//! Auction (PGA).
//!
//! Deliberately contains ZERO validator-specific timing, latency, or geolocation tracking.

use anyhow::Result;
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug, Deserialize)]
pub struct LeaderEntry {
    pub block_number: String,
    #[serde(default)]
    pub fastlane_enabled: bool,
}

#[derive(Clone, Debug, Deserialize)]
struct LeaderEnvelope {
    data: Vec<LeaderEntry>,
}

struct ScheduleState {
    by_block: BTreeMap<u64, bool>,
    last_refresh: Option<Instant>,
}

#[derive(Clone)]
pub struct FastLaneLeaderClient {
    url: String,
    http: reqwest::Client,
    state: Arc<RwLock<ScheduleState>>,
}

impl FastLaneLeaderClient {
    pub fn new(url: String) -> Result<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()?;
        Ok(Self {
            url,
            http,
            state: Arc::new(RwLock::new(ScheduleState {
                by_block: BTreeMap::new(),
                last_refresh: None,
            })),
        })
    }

    /// Fetches parsed `(block_number, fastlane_enabled)` pairs directly for Core's lock-free
    /// `FastLaneSchedule` without touching any internal `RwLock`.
    pub async fn fetch_entries(&self) -> Result<Vec<(u64, bool)>> {
        let resp = self.http.get(&self.url).send().await?.error_for_status()?;
        let raw = resp.bytes().await?;
        let entries = parse_leader_entries(&raw)?;
        Ok(entries
            .into_iter()
            .filter_map(|e| parse_block_number(&e.block_number).map(|b| (b, e.fastlane_enabled)))
            .collect())
    }

    pub async fn refresh(&self) -> Result<usize> {
        let resp = self.http.get(&self.url).send().await?.error_for_status()?;
        let raw = resp.bytes().await?;
        let entries = parse_leader_entries(&raw)?;

        let mut guard = self.state.write().expect("leader schedule lock poisoned");
        let mut inserted = 0usize;
        for entry in entries {
            if let Some(block) = parse_block_number(&entry.block_number) {
                guard.by_block.insert(block, entry.fastlane_enabled);
                inserted += 1;
            }
        }
        // Keep a small bounded sliding window around the latest block.
        if let Some(&max_block) = guard.by_block.keys().next_back() {
            let cutoff = max_block.saturating_sub(32);
            guard.by_block.retain(|&b, _| b >= cutoff);
        }
        guard.last_refresh = Some(Instant::now());
        Ok(inserted)
    }

    /// Returns `Some(true)` if the target block's validator uses FastLane, `Some(false)` if not,
    /// or `None` if the schedule has no fresh entry for `target_block`.
    pub fn is_fastlane_enabled(&self, target_block: u64, max_stale: Duration) -> Option<bool> {
        let guard = self.state.read().expect("leader schedule lock poisoned");
        let last = guard.last_refresh?;
        if last.elapsed() > max_stale {
            return None;
        }
        guard.by_block.get(&target_block).copied()
    }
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
    fn parses_hex_and_decimal_block_numbers() {
        assert_eq!(parse_block_number("0x64"), Some(100));
        assert_eq!(parse_block_number("12345"), Some(12345));
        assert_eq!(parse_block_number("invalid"), None);
    }
}
