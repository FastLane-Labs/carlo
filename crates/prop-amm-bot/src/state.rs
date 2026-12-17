//! Thread-safe live state fed by Monte (via NATS or in-process Monte SignalGraph).

use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct ValuationPoint {
    pub price_usd: f64,
    pub valid: bool,
    pub updated_at: Instant,
    pub source: String,
}

#[derive(Clone, Debug)]
pub struct OffchainPositionPoint {
    /// Net external position in base/anchor units (negative = short, positive = long).
    pub position_units: f64,
    pub updated_at: Instant,
    pub source: String,
}

#[derive(Clone, Default)]
pub struct ValuationStore {
    inner: Arc<RwLock<HashMap<String, ValuationPoint>>>,
}

impl ValuationStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&self, key: impl Into<String>, price_usd: f64, valid: bool, source: impl Into<String>) {
        let mut guard = self.inner.write().expect("valuation lock poisoned");
        guard.insert(
            key.into(),
            ValuationPoint {
                price_usd,
                valid: valid && price_usd.is_finite() && price_usd > 0.0,
                updated_at: Instant::now(),
                source: source.into(),
            },
        );
    }

    pub fn get_fresh(&self, key: &str, max_age: Duration) -> Option<f64> {
        let guard = self.inner.read().expect("valuation lock poisoned");
        let pt = guard.get(key)?;
        if pt.valid && pt.updated_at.elapsed() <= max_age {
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
        if !position_units.is_finite() {
            return;
        }
        let mut guard = self.inner.write().expect("offchain position lock poisoned");
        guard.insert(
            instrument.into(),
            OffchainPositionPoint {
                position_units,
                updated_at: Instant::now(),
                source: source.into(),
            },
        );
    }

    pub fn get(&self, instrument: &str) -> Option<f64> {
        let guard = self.inner.read().expect("offchain position lock poisoned");
        guard.get(instrument).map(|p| p.position_units)
    }

    pub fn snapshot(&self) -> HashMap<String, OffchainPositionPoint> {
        self.inner.read().expect("offchain position lock poisoned").clone()
    }
}
