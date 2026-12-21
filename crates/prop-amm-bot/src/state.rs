//! Thread-safe, ultra-low-latency live state fed by Monte (via NATS, in-process Monte
//! `SignalGraph`, or direct CEX WebSocket injectors).
//!
//! Design goals:
//! - **Lock-free hot path:** Pre-registered [`ValuationSlot`] / [`AuxSignalSlot`] handles use a
//!   cache-line-aligned atomic seqlock (~5 ns reads/writes, zero locks, zero hashing, zero heap
//!   allocations, zero reader cache-line writes).
//! - **Event-driven wakeups:** Every mutation increments a monotonic atomic `version()` and wakes
//!   attached `tokio::sync::Notify` listeners so `PublisherService` reacts in microseconds instead
//!   of waiting on a polling timer.
//! - **Batched updates:** `update_batch` applies an entire CEX packet's dirty signals with a single
//!   store notification instead of acquiring a write lock per signal.
//! - **Strict fail-closed semantics:** Preserves explicit source scoping, immediate invalidation
//!   on null/invalid marks, source-timestamp freshness, and startup distinction between an
//!   absent/stale offchain position (`None`) versus a verified flat position (`Some(0.0)`).

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

static MONO_EPOCH: LazyLock<Instant> = LazyLock::new(Instant::now);

/// Monotonic nanoseconds since process state initialization (always `>= 1`, reserving `0` for
/// unwritten slots).
#[inline]
pub fn monotonic_now_ns() -> u64 {
    (MONO_EPOCH.elapsed().as_nanos().min(u64::MAX as u128) as u64).max(1)
}

/// Current UNIX wall-clock time in nanoseconds (`0` if system clock precedes UNIX epoch).
#[inline]
pub fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

const FLAG_VALID: u64 = 1 << 0;
const FLAG_ALLOW_NON_POSITIVE: u64 = 1 << 1;

/// Cache-line-aligned atomic seqlock slot for zero-lock, zero-alloc signal reads and writes.
#[repr(C, align(64))]
struct AtomicSignalSlot {
    /// Even = stable snapshot; odd = writer active.
    seq: AtomicU64,
    value_bits: AtomicU64,
    updated_at_mono_ns: AtomicU64,
    source_timestamp_ns: AtomicU64,
    flags: AtomicU64,
}

#[derive(Clone, Copy, Debug)]
struct SlotReading {
    value: f64,
    valid: bool,
    updated_at_mono_ns: u64,
    source_timestamp_ns: u64,
}

impl AtomicSignalSlot {
    fn new(allow_non_positive: bool) -> Self {
        let flags = if allow_non_positive {
            FLAG_ALLOW_NON_POSITIVE
        } else {
            0
        };
        Self {
            seq: AtomicU64::new(0),
            value_bits: AtomicU64::new(0.0f64.to_bits()),
            updated_at_mono_ns: AtomicU64::new(0),
            source_timestamp_ns: AtomicU64::new(0),
            flags: AtomicU64::new(flags),
        }
    }

    /// Writes a new reading into the seqlock slot. Returns `true` if value or validity changed.
    #[inline]
    fn write_at(
        &self,
        raw_value: f64,
        valid: bool,
        now_mono_ns: u64,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let s = loop {
            let cur = self.seq.load(Ordering::Relaxed);
            if (cur & 1) == 0
                && self
                    .seq
                    .compare_exchange_weak(cur, cur.wrapping_add(1), Ordering::Acquire, Ordering::Relaxed)
                    .is_ok()
            {
                break cur;
            }
            std::hint::spin_loop();
        };
        // Ensure the odd sequence number is globally visible before any payload store.
        std::sync::atomic::fence(Ordering::Release);

        let prev_flags = self.flags.load(Ordering::Relaxed);
        let allow_non_pos = (prev_flags & FLAG_ALLOW_NON_POSITIVE) != 0;
        let is_valid = valid && raw_value.is_finite() && (allow_non_pos || raw_value > 0.0);
        let stored_val = if is_valid { raw_value } else { 0.0 };
        let new_bits = stored_val.to_bits();
        let new_flags = (prev_flags & FLAG_ALLOW_NON_POSITIVE) | if is_valid { FLAG_VALID } else { 0 };
        let src_ts = source_timestamp_ns.unwrap_or(0);

        let prev_bits = self.value_bits.load(Ordering::Relaxed);
        let prev_valid = (prev_flags & FLAG_VALID) != 0;
        let changed = prev_valid != is_valid || (is_valid && prev_bits != new_bits);

        self.value_bits.store(new_bits, Ordering::Relaxed);
        self.updated_at_mono_ns.store(now_mono_ns.max(1), Ordering::Relaxed);
        self.source_timestamp_ns.store(src_ts, Ordering::Relaxed);
        self.flags.store(new_flags, Ordering::Relaxed);
        self.seq.store(s.wrapping_add(2), Ordering::Release);
        changed
    }

    #[inline]
    fn read(&self) -> SlotReading {
        loop {
            let s1 = self.seq.load(Ordering::Acquire);
            if (s1 & 1) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let bits = self.value_bits.load(Ordering::Relaxed);
            let updated_at_mono_ns = self.updated_at_mono_ns.load(Ordering::Relaxed);
            let source_timestamp_ns = self.source_timestamp_ns.load(Ordering::Relaxed);
            let flags = self.flags.load(Ordering::Relaxed);
            // Order all payload loads strictly before validating the sequence counter.
            std::sync::atomic::fence(Ordering::Acquire);
            let s2 = self.seq.load(Ordering::Relaxed);
            if s1 == s2 {
                return SlotReading {
                    value: f64::from_bits(bits),
                    valid: (flags & FLAG_VALID) != 0,
                    updated_at_mono_ns,
                    source_timestamp_ns,
                };
            }
            std::hint::spin_loop();
        }
    }

    #[inline]
    fn get_fresh_at(&self, now_mono_ns: u64, now_unix_ns: u64, max_age_ns: u64) -> Option<f64> {
        let r = self.read();
        if !r.valid || r.updated_at_mono_ns == 0 || !r.value.is_finite() {
            return None;
        }
        if now_mono_ns.saturating_sub(r.updated_at_mono_ns) > max_age_ns {
            return None;
        }
        if r.source_timestamp_ns != 0
            && !is_source_timestamp_fresh_at(r.source_timestamp_ns, now_unix_ns, max_age_ns)
        {
            return None;
        }
        Some(r.value)
    }

    #[inline]
    fn get_fresh(&self, max_age: Duration) -> Option<f64> {
        let r = self.read();
        if !r.valid || r.updated_at_mono_ns == 0 || !r.value.is_finite() {
            return None;
        }
        let max_age_ns = max_age.as_nanos().min(u64::MAX as u128) as u64;
        if monotonic_now_ns().saturating_sub(r.updated_at_mono_ns) > max_age_ns {
            return None;
        }
        if r.source_timestamp_ns != 0
            && !is_source_timestamp_fresh(Some(r.source_timestamp_ns), max_age)
        {
            return None;
        }
        Some(r.value)
    }
}

const BATCH_WRITERS_MASK: u64 = 0xFFFF;
const BATCH_GEN_STEP: u64 = 1u64 << 16;

/// Pre-resolved, lock-free handle to a single valuation key inside a [`ValuationStore`].
///
/// Reading via [`ValuationSlot::get_fresh`] or [`ValuationSlot::get_fresh_at`] touches only a
/// single cache-line-aligned atomic seqlock with zero locks, zero hashing, and zero allocations.
#[derive(Clone)]
pub struct ValuationSlot {
    slot: Arc<AtomicSignalSlot>,
    version: Arc<AtomicU64>,
    batch_state: Arc<AtomicU64>,
    notify: Arc<Notify>,
}

impl ValuationSlot {
    /// Lock-free fresh read (~5 ns).
    #[inline]
    pub fn get_fresh(&self, max_age: Duration) -> Option<f64> {
        self.slot.get_fresh(max_age)
    }

    /// Zero-syscall lock-free fresh read using caller-sampled monotonic & UNIX nanosecond clocks.
    #[inline]
    pub fn get_fresh_at(&self, now_mono_ns: u64, now_unix_ns: u64, max_age_ns: u64) -> Option<f64> {
        self.slot.get_fresh_at(now_mono_ns, now_unix_ns, max_age_ns)
    }

    /// Lock-free write that updates the slot without immediately notifying listeners.
    /// Useful when updating a batch of slots from one packet followed by a single
    /// [`ValuationStore::notify_change`]. Returns `true` if the value or validity changed.
    #[inline]
    pub fn write_silent(
        &self,
        value: f64,
        valid: bool,
        now_mono_ns: u64,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        self.slot.write_at(value, valid, now_mono_ns, source_timestamp_ns)
    }

    /// Lock-free write that also bumps the owning store's version and wakes listeners on change.
    #[inline]
    pub fn write(&self, value: f64, valid: bool, source_timestamp_ns: Option<u64>) -> bool {
        let changed = self
            .slot
            .write_at(value, valid, monotonic_now_ns(), source_timestamp_ns);
        if changed {
            self.batch_state
                .fetch_add(BATCH_GEN_STEP, Ordering::Release);
            self.version.fetch_add(1, Ordering::Release);
            self.notify.notify_one();
        }
        changed
    }

    /// Lock-free invalidation without notifying listeners.
    #[inline]
    pub fn invalidate_silent(&self, now_mono_ns: u64) -> bool {
        self.slot.write_at(0.0, false, now_mono_ns, None)
    }

    /// Lock-free invalidation that wakes listeners if the slot was previously valid.
    #[inline]
    pub fn invalidate(&self) -> bool {
        self.write(0.0, false, None)
    }
}

/// Lock-free slot for arbitrary finite `f64` Monte signals (including `0.0` and negative values).
pub type AuxSignalSlot = ValuationSlot;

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

#[inline]
fn is_source_timestamp_fresh_at(ts_ns: u64, now_ns: u64, max_age_ns: u64) -> bool {
    if ts_ns == 0 || now_ns == 0 {
        return true;
    }
    if now_ns > ts_ns {
        (now_ns - ts_ns) <= max_age_ns
    } else {
        // Tolerate tiny forward clock skew up to 5 seconds; reject wildly future timestamps.
        (ts_ns - now_ns) <= 5_000_000_000
    }
}

fn is_source_timestamp_fresh(source_ts_ns: Option<u64>, max_age: Duration) -> bool {
    let Some(ts_ns) = source_ts_ns else {
        return true;
    };
    if ts_ns == 0 {
        return true;
    }
    let now_ns = unix_now_ns();
    if now_ns == 0 {
        return true;
    }
    is_source_timestamp_fresh_at(ts_ns, now_ns, max_age.as_nanos().min(u64::MAX as u128) as u64)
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

#[derive(Clone)]
pub struct ValuationStore {
    slots: Arc<RwLock<HashMap<String, Arc<AtomicSignalSlot>>>>,
    sources: Arc<RwLock<HashMap<String, String>>>,
    /// Side controls share the valuation key space, so every path that prices a token sees them.
    side_controls: Arc<RwLock<HashMap<String, SideControlPoint>>>,
    version: Arc<AtomicU64>,
    /// Lock-free packed batch seqlock: `(completed_gen << 16) | active_writers`.
    /// Lets readers take consistent multi-slot views via [`Self::read_coherent`] with zero allocations.
    batch_state: Arc<AtomicU64>,
    notify: Arc<Notify>,
    allow_non_positive: bool,
}

impl Default for ValuationStore {
    fn default() -> Self {
        Self::new()
    }
}

/// Thread-safe live store for Monte-tracked onchain market rates (e.g. `prop_amm.taker_rate.*`).
/// Reuses the exact same freshness, source-timestamp, lock-free slot, and explicit-invalidation
/// semantics as `ValuationStore`.
pub type MarketRateStore = ValuationStore;

/// Thread-safe, lock-free store for arbitrary auxiliary Monte `Signal` values where `0.0` and
/// negative finite numbers are valid readings.
pub type AuxSignalStore = ValuationStore;

impl ValuationStore {
    /// Creates a store for positive USD valuations / exchange rates (`value > 0.0`).
    pub fn new() -> Self {
        Self::new_with_mode(false)
    }

    /// Creates a store for arbitrary finite numeric signals (`0.0` and negative values allowed).
    pub fn new_aux() -> Self {
        Self::new_with_mode(true)
    }

    fn new_with_mode(allow_non_positive: bool) -> Self {
        Self {
            slots: Arc::new(RwLock::new(HashMap::new())),
            sources: Arc::new(RwLock::new(HashMap::new())),
            side_controls: Arc::new(RwLock::new(HashMap::new())),
            version: Arc::new(AtomicU64::new(0)),
            batch_state: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(Notify::new()),
            allow_non_positive,
        }
    }

    /// Monotonic version incremented whenever any stored valuation, side control, or batch changes.
    #[inline]
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Returns `true` while a multi-slot coherent batch write is actively mutating slots.
    #[inline]
    pub fn is_batch_in_progress(&self) -> bool {
        (self.batch_state.load(Ordering::Acquire) & BATCH_WRITERS_MASK) != 0
    }

    /// Marks the start of a multi-slot coherent batch write; must be paired with [`Self::end_batch`].
    #[inline]
    pub fn begin_batch(&self) {
        self.batch_state.fetch_add(1, Ordering::AcqRel);
    }

    /// Completes a multi-slot batch write started with [`Self::begin_batch`].
    /// When `changed == true`, atomically clears the writer count, advances the batch generation,
    /// increments [`Self::version`], and issues a single coalesced wake notification.
    #[inline]
    pub fn end_batch(&self, changed: bool) {
        if changed {
            self.batch_state
                .fetch_add(BATCH_GEN_STEP - 1, Ordering::Release);
            self.version.fetch_add(1, Ordering::Release);
            self.notify.notify_one();
        } else {
            self.batch_state.fetch_sub(1, Ordering::Release);
        }
    }

    /// Attempts a single lock-free coherent multi-slot read across this store.
    /// Returns `None` if a batch write was in progress or any write committed during `read_fn`.
    #[inline]
    pub fn try_read_coherent<T>(&self, read_fn: impl FnOnce() -> T) -> Option<T> {
        let s1 = self.batch_state.load(Ordering::Acquire);
        if (s1 & BATCH_WRITERS_MASK) != 0 {
            return None;
        }
        let val = read_fn();
        std::sync::atomic::fence(Ordering::Acquire);
        let s2 = self.batch_state.load(Ordering::Relaxed);
        if s1 == s2 { Some(val) } else { None }
    }

    /// Executes `read_fn` lock-free until it observes a coherent cross-slot view with zero
    /// overlapping batch or slot writes (~20 ns typical, zero allocations).
    #[inline]
    pub fn read_coherent<T>(&self, mut read_fn: impl FnMut() -> T) -> T {
        loop {
            let s1 = self.batch_state.load(Ordering::Acquire);
            if (s1 & BATCH_WRITERS_MASK) != 0 {
                std::hint::spin_loop();
                continue;
            }
            let val = read_fn();
            std::sync::atomic::fence(Ordering::Acquire);
            let s2 = self.batch_state.load(Ordering::Relaxed);
            if s1 == s2 {
                return val;
            }
            std::hint::spin_loop();
        }
    }

    /// Bumps the store version and wakes any waiting event loop (`PublisherService`).
    #[inline]
    pub fn notify_change(&self) {
        self.batch_state
            .fetch_add(BATCH_GEN_STEP, Ordering::Release);
        self.version.fetch_add(1, Ordering::Release);
        self.notify.notify_one();
    }

    /// Returns a future that resolves on the next valuation or side-control change.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Clones the underlying `Arc<Notify>` wake handle for event-driven task wiring.
    pub fn notify_handle(&self) -> Arc<Notify> {
        self.notify.clone()
    }

    fn get_or_create_slot(&self, key: &str) -> Arc<AtomicSignalSlot> {
        if let Some(slot) = self.slots.read().expect("valuation lock poisoned").get(key) {
            return slot.clone();
        }
        let mut guard = self.slots.write().expect("valuation lock poisoned");
        guard
            .entry(key.to_owned())
            .or_insert_with(|| Arc::new(AtomicSignalSlot::new(self.allow_non_positive)))
            .clone()
    }

    /// Pre-resolves a lock-free [`ValuationSlot`] handle for `key` (zero locks on future reads/writes).
    pub fn register_slot(&self, key: impl AsRef<str>) -> ValuationSlot {
        let slot = self.get_or_create_slot(key.as_ref());
        ValuationSlot {
            slot,
            version: self.version.clone(),
            batch_state: self.batch_state.clone(),
            notify: self.notify.clone(),
        }
    }

    /// Pre-resolves a lock-free [`ValuationSlot`] handle for a strategy-scoped key.
    pub fn register_scoped_slot(&self, strategy_id: Option<&str>, key: &str) -> ValuationSlot {
        let lookup = scoped_key_cow(strategy_id, key);
        self.register_slot(lookup.as_ref())
    }

    /// Records the human-readable cold source label for `key` (used only by diagnostics / `snapshot()`).
    pub fn set_slot_source(&self, key: impl AsRef<str>, source: impl AsRef<str>) {
        let key_str = key.as_ref();
        let src_str = source.as_ref();
        if let Some(existing) = self.sources.read().expect("valuation source lock poisoned").get(key_str)
            && existing == src_str
        {
            return;
        }
        let mut guard = self.sources.write().expect("valuation source lock poisoned");
        if let Some(existing) = guard.get_mut(key_str) {
            if existing != src_str {
                existing.clear();
                existing.push_str(src_str);
            }
        } else {
            guard.insert(key_str.to_owned(), src_str.to_owned());
        }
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
        let slot = self.get_or_create_slot(key_str);
        let changed = slot.write_at(price_usd, valid, monotonic_now_ns(), source_timestamp_ns);
        self.set_slot_source(key_str, src_str);
        if changed {
            self.notify_change();
        }
    }

    /// Applies multiple valuation updates in a single coherent batch, issuing at most ONE wake
    /// notification. Readers using [`Self::read_coherent`] or [`Self::try_read_coherent`] will
    /// never observe a torn half-updated batch.
    pub fn update_batch<'a>(
        &self,
        updates: impl IntoIterator<Item = (&'a str, f64, bool, Option<u64>, &'a str)>,
    ) -> bool {
        let now_mono = monotonic_now_ns();
        let mut any_changed = false;
        let mut missing: Vec<(&'a str, f64, bool, Option<u64>, &'a str)> = Vec::new();
        self.begin_batch();
        {
            let guard = self.slots.read().expect("valuation lock poisoned");
            for item @ (key, val, valid, ts, _) in updates {
                if let Some(slot) = guard.get(key) {
                    if slot.write_at(val, valid, now_mono, ts) {
                        any_changed = true;
                    }
                } else {
                    missing.push(item);
                }
            }
        }
        if !missing.is_empty() {
            let mut guard = self.slots.write().expect("valuation lock poisoned");
            let mut src_guard = self.sources.write().expect("valuation source lock poisoned");
            for (key, val, valid, ts, src) in missing {
                let slot = guard
                    .entry(key.to_owned())
                    .or_insert_with(|| Arc::new(AtomicSignalSlot::new(self.allow_non_positive)));
                if slot.write_at(val, valid, now_mono, ts) {
                    any_changed = true;
                }
                src_guard.insert(key.to_owned(), src.to_owned());
            }
        }
        self.end_batch(any_changed);
        any_changed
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
        let guard = self.slots.read().expect("valuation lock poisoned");
        let slot = guard.get(lookup.as_ref())?;
        slot.get_fresh(max_age)
    }

    pub fn snapshot(&self) -> HashMap<String, ValuationPoint> {
        let now_inst = Instant::now();
        let now_mono = monotonic_now_ns();
        let guard = self.slots.read().expect("valuation lock poisoned");
        let src_guard = self.sources.read().expect("valuation source lock poisoned");
        let mut out = HashMap::with_capacity(guard.len());
        for (k, slot) in guard.iter() {
            let r = slot.read();
            let elapsed_ns = now_mono.saturating_sub(r.updated_at_mono_ns);
            let updated_at = now_inst
                .checked_sub(Duration::from_nanos(elapsed_ns))
                .unwrap_or(now_inst);
            out.insert(
                k.clone(),
                ValuationPoint {
                    price_usd: r.value,
                    valid: r.valid,
                    updated_at,
                    source_timestamp_ns: (r.source_timestamp_ns != 0).then_some(r.source_timestamp_ns),
                    source: src_guard.get(k).cloned().unwrap_or_default(),
                },
            );
        }
        out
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
        let key_str = key.as_ref();
        let src_str = source.as_ref();
        let now = Instant::now();
        let changed = {
            let mut guard = self.side_controls.write().expect("side control lock poisoned");
            if let Some(existing) = guard.get_mut(key_str) {
                let c = existing.allow_bid != allow_bid
                    || existing.allow_ask != allow_ask
                    || existing.valid != valid;
                existing.allow_bid = allow_bid;
                existing.allow_ask = allow_ask;
                existing.valid = valid;
                existing.updated_at = now;
                existing.source_timestamp_ns = source_timestamp_ns;
                if existing.source != src_str {
                    existing.source.clear();
                    existing.source.push_str(src_str);
                }
                c
            } else {
                guard.insert(
                    key_str.to_owned(),
                    SideControlPoint {
                        allow_bid,
                        allow_ask,
                        valid,
                        updated_at: now,
                        source_timestamp_ns,
                        source: src_str.to_owned(),
                    },
                );
                true
            }
        };
        if changed {
            self.notify_change();
        }
    }

    /// Removes the side control for `key`: both sides return to the bot's own decision.
    pub fn clear_side_control(&self, key: impl AsRef<str>) {
        let removed = self
            .side_controls
            .write()
            .expect("side control lock poisoned")
            .remove(key.as_ref())
            .is_some();
        if removed {
            self.notify_change();
        }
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

#[derive(Clone)]
pub struct OffchainShortStore {
    inner: Arc<RwLock<HashMap<String, OffchainPositionPoint>>>,
    revision: Arc<AtomicU64>,
    notify: Arc<Notify>,
}

impl Default for OffchainShortStore {
    fn default() -> Self {
        Self::new()
    }
}

impl OffchainShortStore {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(HashMap::new())),
            revision: Arc::new(AtomicU64::new(0)),
            notify: Arc::new(Notify::new()),
        }
    }

    /// Monotonic counter incremented whenever any offchain position value or validity changes.
    /// Lets `PublisherService` trigger an immediate `pushRiskParams` on hedge fills instead of
    /// waiting for the periodic 15s risk timer.
    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Acquire)
    }

    /// Returns a future that resolves whenever an offchain position changes.
    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.notify.notified()
    }

    /// Clones the underlying `Arc<Notify>` wake handle for event-driven task wiring.
    pub fn notify_handle(&self) -> Arc<Notify> {
        self.notify.clone()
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
            self.notify.notify_one();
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

    #[test]
    fn lock_free_valuation_slots_and_batch_updates_track_version_and_freshness() {
        let store = ValuationStore::new();
        let eth_slot = store.register_slot("eth_fv");
        assert_eq!(eth_slot.get_fresh(AGE), None);
        assert_eq!(store.version(), 0);

        // Lock-free write updates both the slot handle AND string-keyed lookups immediately.
        assert!(eth_slot.write(2500.5, true, None));
        assert_eq!(store.version(), 1);
        assert_eq!(eth_slot.get_fresh(AGE), Some(2500.5));
        assert_eq!(store.get_fresh("eth_fv", AGE), Some(2500.5));

        // Identical heartbeat value does NOT bump version spuriously.
        assert!(!eth_slot.write(2500.5, true, None));
        assert_eq!(store.version(), 1);

        // Batch update publishes multiple keys with a single version bump.
        assert!(store.update_batch([
            ("eth_fv", 2501.0, true, None, "batch"),
            ("mon_fv", 0.25, true, None, "batch"),
        ]));
        assert_eq!(store.version(), 2);
        assert_eq!(eth_slot.get_fresh(AGE), Some(2501.0));
        assert_eq!(store.get_fresh("mon_fv", AGE), Some(0.25));

        // USD ValuationStore rejects zero/negative values; AuxSignalStore allows them.
        assert!(eth_slot.write(0.0, true, None));
        assert_eq!(eth_slot.get_fresh(AGE), None);

        let aux = AuxSignalStore::new_aux();
        let aux_slot = aux.register_slot("aux_signal_a");
        assert!(aux_slot.write(-3.25, true, None));
        assert_eq!(aux_slot.get_fresh(AGE), Some(-3.25));
        assert!(aux_slot.write(0.0, true, None));
        assert_eq!(aux_slot.get_fresh(AGE), Some(0.0));
    }

    #[test]
    fn seqlock_slot_stays_consistent_under_concurrent_readers_and_writers() {
        let store = ValuationStore::new();
        let slot = store.register_slot("btc_fv");
        slot.write(100_000.0, true, None);

        let writer_slot = slot.clone();
        let handle = std::thread::spawn(move || {
            for i in 1u64..=20_000 {
                writer_slot.write(100_000.0 + (i as f64) * 0.25, true, None);
            }
        });

        let mut last = 0.0f64;
        for _ in 0..20_000 {
            if let Some(v) = slot.get_fresh(AGE) {
                assert!((100_000.0..=105_000.0).contains(&v), "corrupted read: {v}");
                assert!(v >= last, "non-monotonic read: {v} < {last}");
                last = v;
            }
        }
        handle.join().unwrap();
        assert_eq!(slot.get_fresh(AGE), Some(105_000.0));
    }

    #[test]
    fn coherent_batch_read_rejects_partial_mid_batch_pair() {
        let store = ValuationStore::new();
        let a = store.register_slot("a");
        let b = store.register_slot("b");
        a.write(1.0, true, None);
        b.write(1.0, true, None);

        let (paused_tx, paused_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let writer = store.clone();
        let handle = std::thread::spawn(move || {
            let batch = ["a", "b"].into_iter().map(|key| {
                if key == "b" {
                    paused_tx.send(()).unwrap();
                    resume_rx.recv().unwrap();
                }
                (key, 2.0, true, None, "feed")
            });
            writer.update_batch(batch);
        });

        paused_rx.recv().unwrap();
        assert!(store.is_batch_in_progress());
        assert!(
            store
                .try_read_coherent(|| (a.get_fresh(AGE), b.get_fresh(AGE)))
                .is_none(),
            "try_read_coherent must refuse torn mid-batch reads"
        );
        resume_tx.send(()).unwrap();
        handle.join().unwrap();

        assert!(!store.is_batch_in_progress());
        let (left, right) = store.read_coherent(|| (a.get_fresh(AGE), b.get_fresh(AGE)));
        assert_eq!(left, Some(2.0));
        assert_eq!(right, Some(2.0));
    }
}
