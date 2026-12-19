//! Thread-safe live state fed by Monte (via NATS or in-process Monte SignalGraph).
//!
//! Preserves explicit source scoping, invalidation (null / invalid marks clear prior fresh
//! entries immediately), source-timestamp freshness, and startup distinction between an
//! absent/stale offchain position (`None`) versus a verified flat position (`Some(0.0)`).

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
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
    scoped_key_cow(strategy_id, key).into_owned()
}

/// Zero-allocation key resolver: returns `Cow::Borrowed(key)` when `strategy_id` is absent/blank.
#[inline]
fn scoped_key_cow<'a>(strategy_id: Option<&str>, key: &'a str) -> Cow<'a, str> {
    match strategy_id {
        Some(sid) if !sid.trim().is_empty() => Cow::Owned(format!("strategy:{sid}:{key}")),
        _ => Cow::Borrowed(key),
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

/// Side bit for the pool's bid on a token (the pool buys it: the token flows IN).
pub const SIDE_BID: u64 = 0b01;
/// Side bit for the pool's ask on a token (the pool sells it: the token flows OUT).
pub const SIDE_ASK: u64 = 0b10;
/// Both sides open: the default when no external side control exists for a token.
pub const SIDES_BOTH: u64 = SIDE_BID | SIDE_ASK;

/// Per-token side restriction from an external risk process (e.g. `prop_amm.sides.*`).
/// It can only close sides that the bot would otherwise open, never open one.
#[derive(Clone, Debug)]
pub struct SideControlPoint {
    pub allow_bid: bool,
    pub allow_ask: bool,
    pub valid: bool,
    pub updated_at: Instant,
    pub source_timestamp_ns: Option<u64>,
    pub source: String,
}

#[derive(Clone, Default)]
pub struct ValuationStore {
    inner: Arc<RwLock<HashMap<String, ValuationPoint>>>,
    /// Side controls share the valuation key space, so every path that prices a token sees them.
    side_controls: Arc<RwLock<HashMap<String, SideControlPoint>>>,
}

/// Thread-safe live store for Monte-tracked onchain market rates (e.g. `prop_amm.taker_rate.*`).
/// Reuses the exact same freshness, source-timestamp, and explicit-invalidation semantics as `ValuationStore`.
pub type MarketRateStore = ValuationStore;

impl ValuationStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&self, key: impl AsRef<str>, price_usd: f64, valid: bool, source: impl AsRef<str>) {
        self.update_with_timestamp(key, price_usd, valid, None, source);
    }

    pub fn update_with_timestamp(
        &self,
        key: impl AsRef<str>,
        price_usd: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
        source: impl AsRef<str>,
    ) {
        let key_str = key.as_ref();
        let src_str = source.as_ref();
        let is_valid = valid && price_usd.is_finite() && price_usd > 0.0;
        let stored_px = if is_valid { price_usd } else { 0.0 };
        let now = Instant::now();
        let mut guard = self.inner.write().expect("valuation lock poisoned");
        // Fast steady-state path: mutate existing entry in place with ZERO heap allocations!
        if let Some(existing) = guard.get_mut(key_str) {
            existing.price_usd = stored_px;
            existing.valid = is_valid;
            existing.updated_at = now;
            existing.source_timestamp_ns = source_timestamp_ns;
            if existing.source != src_str {
                existing.source.clear();
                existing.source.push_str(src_str);
            }
        } else {
            guard.insert(
                key_str.to_owned(),
                ValuationPoint {
                    price_usd: stored_px,
                    valid: is_valid,
                    updated_at: now,
                    source_timestamp_ns,
                    source: src_str.to_owned(),
                },
            );
        }
    }

    /// Explicitly invalidate a valuation key (e.g. when Monte reports `null` or `fair_value_is_valid=false`).
    pub fn invalidate(&self, key: impl AsRef<str>, source: impl AsRef<str>) {
        self.update_with_timestamp(key, 0.0, false, None, source);
    }

    pub fn get_fresh(&self, key: &str, max_age: Duration) -> Option<f64> {
        self.get_fresh_scoped(None, key, max_age)
    }

    pub fn get_fresh_scoped(&self, strategy_id: Option<&str>, key: &str, max_age: Duration) -> Option<f64> {
        let lookup = scoped_key_cow(strategy_id, key);
        let guard = self.inner.read().expect("valuation lock poisoned");
        let pt = guard.get(lookup.as_ref())?;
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

    /// Records which sides an external risk process allows for `key`. `valid = false` closes both.
    pub fn update_side_control(
        &self,
        key: impl AsRef<str>,
        allow_bid: bool,
        allow_ask: bool,
        valid: bool,
        source_timestamp_ns: Option<u64>,
        source: impl AsRef<str>,
    ) {
        let point = SideControlPoint {
            allow_bid,
            allow_ask,
            valid,
            updated_at: Instant::now(),
            source_timestamp_ns,
            source: source.as_ref().to_owned(),
        };
        self.side_controls
            .write()
            .expect("side control lock poisoned")
            .insert(key.as_ref().to_owned(), point);
    }

    /// Removes the side control for `key`: both sides return to the bot's own decision.
    pub fn clear_side_control(&self, key: impl AsRef<str>) {
        self.side_controls.write().expect("side control lock poisoned").remove(key.as_ref());
    }

    /// Side bits allowed for `key` (`SIDE_BID`, `SIDE_ASK`). No control: `SIDES_BOTH`.
    /// A control that is invalid or older than `max_age` fails closed (0), so an external
    /// risk process that stops publishing stops the token instead of reopening both sides.
    /// Direct NATS subjects write unscoped keys, so a strategy-scoped token honours both its
    /// scoped and its plain key (the stricter one wins).
    pub fn allowed_sides_scoped(&self, strategy_id: Option<&str>, key: &str, max_age: Duration) -> u64 {
        let guard = self.side_controls.read().expect("side control lock poisoned");
        let bits = |k: &str| -> u64 {
            let Some(pt) = guard.get(k) else {
                return SIDES_BOTH;
            };
            if !pt.valid
                || pt.updated_at.elapsed() > max_age
                || !is_source_timestamp_fresh(pt.source_timestamp_ns, max_age)
            {
                return 0;
            }
            (if pt.allow_bid { SIDE_BID } else { 0 }) | (if pt.allow_ask { SIDE_ASK } else { 0 })
        };
        let scoped = scoped_key_cow(strategy_id, key);
        if scoped.as_ref() == key { bits(key) } else { bits(scoped.as_ref()) & bits(key) }
    }
}

#[derive(Clone, Default)]
pub struct OffchainShortStore {
    inner: Arc<RwLock<HashMap<String, OffchainPositionPoint>>>,
    revision: Arc<AtomicU64>,
}

impl OffchainShortStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Monotonic counter incremented whenever any offchain position value or validity changes.
    /// Lets `PublisherService` trigger an immediate `pushRiskParams` on hedge fills instead of
    /// waiting for the periodic 15s risk timer.
    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    /// Record an offchain position for an instrument (e.g. from Monte's `StrategyStatusSnapshot.positions`).
    /// Negative values indicate an offchain short; positive values indicate an offchain long.
    pub fn update(&self, instrument: impl AsRef<str>, position_units: f64, source: impl AsRef<str>) {
        self.update_with_timestamp(instrument, position_units, true, None, source);
    }

    pub fn update_with_timestamp(
        &self,
        instrument: impl AsRef<str>,
        position_units: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
        source: impl AsRef<str>,
    ) {
        let inst_str = instrument.as_ref();
        let src_str = source.as_ref();
        let is_valid = valid && position_units.is_finite();
        let stored_pos = if is_valid { position_units } else { 0.0 };
        let now = Instant::now();
        let mut guard = self.inner.write().expect("offchain position lock poisoned");
        let mut changed = false;
        if let Some(existing) = guard.get_mut(inst_str) {
            if existing.valid != is_valid || (existing.position_units - stored_pos).abs() > 1e-12 {
                changed = true;
            }
            existing.position_units = stored_pos;
            existing.valid = is_valid;
            existing.updated_at = now;
            existing.source_timestamp_ns = source_timestamp_ns;
            if existing.source != src_str {
                existing.source.clear();
                existing.source.push_str(src_str);
            }
        } else {
            changed = true;
            guard.insert(
                inst_str.to_owned(),
                OffchainPositionPoint {
                    position_units: stored_pos,
                    valid: is_valid,
                    updated_at: now,
                    source_timestamp_ns,
                    source: src_str.to_owned(),
                },
            );
        }
        if changed {
            self.revision.fetch_add(1, Ordering::Release);
        }
    }

    pub fn invalidate(&self, instrument: impl AsRef<str>, source: impl AsRef<str>) {
        self.update_with_timestamp(instrument, 0.0, false, None, source);
    }

    /// Returns `Some(position)` ONLY when a valid, fresh observation exists (distinguishing
    /// an unknown/stale startup state `None` from a verified flat `Some(0.0)` position).
    pub fn get_fresh_scoped(&self, strategy_id: Option<&str>, instrument: &str, max_age: Duration) -> Option<f64> {
        let lookup = scoped_key_cow(strategy_id, instrument);
        let guard = self.inner.read().expect("offchain position lock poisoned");
        let pt = guard.get(lookup.as_ref())?;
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

#[cfg(test)]
mod tests {
    use super::*;

    const AGE: Duration = Duration::from_secs(5);

    #[test]
    fn side_controls_default_open_and_restrict() {
        let v = ValuationStore::new();
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), SIDES_BOTH);
        v.update_side_control("eth", false, true, true, None, "test");
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), SIDE_ASK);
        v.update_side_control("eth", true, false, true, None, "test");
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), SIDE_BID);
        v.clear_side_control("eth");
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), SIDES_BOTH);
    }

    #[test]
    fn side_controls_fail_closed_when_invalid_or_stale() {
        let v = ValuationStore::new();
        v.update_side_control("eth", true, true, false, None, "test");
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), 0);
        v.update_side_control("eth", true, true, true, Some(1), "test"); // source time in 1970
        assert_eq!(v.allowed_sides_scoped(None, "eth", AGE), 0);
        v.update_side_control("eth", true, true, true, None, "test");
        std::thread::sleep(Duration::from_millis(2));
        assert_eq!(v.allowed_sides_scoped(None, "eth", Duration::from_millis(1)), 0);
    }

    #[test]
    fn side_controls_scoped_token_honours_plain_key() {
        let v = ValuationStore::new();
        v.update_side_control("eth", false, true, true, None, "nats");
        assert_eq!(v.allowed_sides_scoped(Some("s1"), "eth", AGE), SIDE_ASK);
        v.update_side_control(scoped_key(Some("s1"), "eth"), true, false, true, None, "monte");
        assert_eq!(v.allowed_sides_scoped(Some("s1"), "eth", AGE), 0);
    }

    #[test]
    fn side_controls_do_not_touch_prices() {
        let v = ValuationStore::new();
        v.update("eth", 2000.0, true, "test");
        v.update_side_control("eth", false, false, true, None, "test");
        assert_eq!(v.get_fresh("eth", AGE), Some(2000.0));
    }
}
