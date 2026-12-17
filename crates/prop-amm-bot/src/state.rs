//! Thread-safe live state fed by Monte (via NATS or in-process Monte SignalGraph).
//!
//! Preserves explicit source scoping, invalidation (null / invalid marks clear prior fresh
//! entries immediately), source-timestamp freshness, and startup distinction between an
//! absent/stale offchain position (`None`) versus a verified flat position (`Some(0.0)`).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

#[derive(Clone, Debug)]
pub struct ValuationPoint {
    pub price_usd: f64,
    pub valid: bool,
    pub updated_at: Instant,
    /// Optional nanosecond UNIX timestamp reported by Monte.
    pub source_timestamp_ns: Option<u64>,
    pub source: String,
}

#[derive(Clone, Debug)]
pub struct OffchainPositionPoint {
    /// Net external position in instrument units (negative = short, positive = long).
    pub position_units: f64,
    pub valid: bool,
    pub updated_at: Instant,
    pub source_timestamp_ns: Option<u64>,
    pub source: String,
}

pub fn scoped_key(strategy_id: Option<&str>, key: &str) -> String {
    match strategy_id {
        Some(sid) if !sid.trim().is_empty() => format!("strategy:{sid}:{key}"),
        _ => key.to_owned(),
    }
}

fn is_source_timestamp_fresh(source_ts_ns: Option<u64>, max_age: Duration) -> bool {
    let Some(ts_ns) = source_ts_ns else {
        return true;
    };
    if ts_ns == 0 {
        return true;
    }
    let Ok(now_dur) = SystemTime::now().duration_since(UNIX_EPOCH) else {
        return true;
    };
    let now_ns = now_dur.as_nanos() as u64;
    if now_ns > ts_ns {
        let age_ns = now_ns - ts_ns;
        age_ns <= max_age.as_nanos() as u64
    } else {
        // Tolerate tiny forward clock skew up to 5 seconds; reject wildly future timestamps.
        (ts_ns - now_ns) <= 5_000_000_000
    }
}

#[derive(Clone, Default)]
pub struct ValuationStore {
    inner: Arc<RwLock<HashMap<String, ValuationPoint>>>,
}

/// Thread-safe live store for Monte-tracked onchain market rates (e.g. `prop_amm.taker_rate.*`).
/// Reuses the exact same freshness, source-timestamp, and explicit-invalidation semantics as `ValuationStore`.
pub type MarketRateStore = ValuationStore;

impl ValuationStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&self, key: impl Into<String>, price_usd: f64, valid: bool, source: impl Into<String>) {
        self.update_with_timestamp(key, price_usd, valid, None, source);
    }

    pub fn update_with_timestamp(
        &self,
        key: impl Into<String>,
        price_usd: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
        source: impl Into<String>,
    ) {
        let is_valid = valid && price_usd.is_finite() && price_usd > 0.0;
        let mut guard = self.inner.write().expect("valuation lock poisoned");
        guard.insert(
            key.into(),
            ValuationPoint {
                price_usd: if is_valid { price_usd } else { 0.0 },
                valid: is_valid,
                updated_at: Instant::now(),
                source_timestamp_ns,
                source: source.into(),
            },
        );
    }

    /// Explicitly invalidate a valuation key (e.g. when Monte reports `null` or `fair_value_is_valid=false`).
    pub fn invalidate(&self, key: impl Into<String>, source: impl Into<String>) {
        let mut guard = self.inner.write().expect("valuation lock poisoned");
        guard.insert(
            key.into(),
            ValuationPoint {
                price_usd: 0.0,
                valid: false,
                updated_at: Instant::now(),
                source_timestamp_ns: None,
                source: source.into(),
            },
        );
    }

    pub fn get_fresh(&self, key: &str, max_age: Duration) -> Option<f64> {
        self.get_fresh_scoped(None, key, max_age)
    }

    pub fn get_fresh_scoped(&self, strategy_id: Option<&str>, key: &str, max_age: Duration) -> Option<f64> {
        let lookup = scoped_key(strategy_id, key);
        let guard = self.inner.read().expect("valuation lock poisoned");
        let pt = guard.get(&lookup)?;
        if pt.valid
            && pt.price_usd.is_finite()
            && pt.price_usd > 0.0
            && pt.updated_at.elapsed() <= max_age
            && is_source_timestamp_fresh(pt.source_timestamp_ns, max_age)
        {
            Some(pt.price_usd)
        } else {
            None
        }
    }

    pub fn snapshot(&self) -> HashMap<String, ValuationPoint> {
        self.inner.read().expect("valuation lock poisoned").clone()
    }
}

#[derive(Clone, Default)]
pub struct OffchainShortStore {
    inner: Arc<RwLock<HashMap<String, OffchainPositionPoint>>>,
}

impl OffchainShortStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record an offchain position for an instrument (e.g. from Monte's `StrategyStatusSnapshot.positions`).
    /// Negative values indicate an offchain short; positive values indicate an offchain long.
    pub fn update(&self, instrument: impl Into<String>, position_units: f64, source: impl Into<String>) {
        self.update_with_timestamp(instrument, position_units, true, None, source);
    }

    pub fn update_with_timestamp(
        &self,
        instrument: impl Into<String>,
        position_units: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
        source: impl Into<String>,
    ) {
        let is_valid = valid && position_units.is_finite();
        let mut guard = self.inner.write().expect("offchain position lock poisoned");
        guard.insert(
            instrument.into(),
            OffchainPositionPoint {
                position_units: if is_valid { position_units } else { 0.0 },
                valid: is_valid,
                updated_at: Instant::now(),
                source_timestamp_ns,
                source: source.into(),
            },
        );
    }

    pub fn invalidate(&self, instrument: impl Into<String>, source: impl Into<String>) {
        self.update_with_timestamp(instrument, 0.0, false, None, source);
    }

    /// Returns `Some(position)` ONLY when a valid, fresh observation exists (distinguishing
    /// an unknown/stale startup state `None` from a verified flat `Some(0.0)` position).
    pub fn get_fresh_scoped(&self, strategy_id: Option<&str>, instrument: &str, max_age: Duration) -> Option<f64> {
        let lookup = scoped_key(strategy_id, instrument);
        let guard = self.inner.read().expect("offchain position lock poisoned");
        let pt = guard.get(&lookup)?;
        if pt.valid
            && pt.position_units.is_finite()
            && pt.updated_at.elapsed() <= max_age
            && is_source_timestamp_fresh(pt.source_timestamp_ns, max_age)
        {
            Some(pt.position_units)
        } else {
            None
        }
    }

    pub fn get(&self, instrument: &str) -> Option<f64> {
        let guard = self.inner.read().expect("offchain position lock poisoned");
        let pt = guard.get(instrument)?;
        if pt.valid { Some(pt.position_units) } else { None }
    }

    pub fn snapshot(&self) -> HashMap<String, OffchainPositionPoint> {
        self.inner.read().expect("offchain position lock poisoned").clone()
    }
}
