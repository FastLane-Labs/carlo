//! Single-owner, zero-lock signal state owned directly by `WorldState` on Core's pinned OS thread.
//!
//! Eliminates seqlocks, `RwLock`s, and cross-thread wake hops on the hot path:
//! - Pre-resolved `ValSlot` / `AuxSlot` / `RateSlot` indices read and write directly into flat
//!   `Vec` arrays in ~1 ns with zero atomics and zero heap allocations.
//! - Accepts positive USD valuations, arbitrary finite `f64` auxiliary signals (including `0.0`
//!   and negative values), onchain market rates, offchain hedge/short positions (preserving startup
//!   `None` vs. verified flat `Some(0.0)`), and fail-closed external side controls.
//! - Every freshness query accepts an explicit `now: Instant` so offline `ReplayRunner` execution
//!   is 100% deterministic.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static NEXT_SIGNAL_STORE_ID: AtomicU64 = AtomicU64::new(1);

/// Side bitmask constants matching `PropAMM.sol` Page 0 (`bid = bit 0`, `ask = bit 1`).
pub const SIDE_BID: u64 = 1;
pub const SIDE_ASK: u64 = 2;
pub const SIDES_BOTH: u64 = SIDE_BID | SIDE_ASK;

/// Formats a strategy-scoped lookup key (`strategy_id::key` when scoped, else bare `key`).
pub fn scoped_key(strategy_id: Option<&str>, key: &str) -> String {
    match strategy_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(sid) => format!("{sid}::{key}"),
        None => key.to_owned(),
    }
}

/// Zero-allocation helper borrowing a strategy-scoped key (`strategy_id::key` on a 128-byte stack
/// buffer, or bare `key` when unscoped), falling back to a heap `String` only for keys > 128 bytes.
#[inline]
pub(crate) fn with_scoped_key<R>(
    strategy_id: Option<&str>,
    key: &str,
    f: impl FnOnce(&str) -> R,
) -> R {
    let Some(sid) = strategy_id.map(str::trim).filter(|s| !s.is_empty()) else {
        return f(key);
    };
    let needed = sid.len() + 2 + key.len();
    if needed <= 128 {
        let mut buf = [0u8; 128];
        buf[..sid.len()].copy_from_slice(sid.as_bytes());
        buf[sid.len()..sid.len() + 2].copy_from_slice(b"::");
        buf[sid.len() + 2..needed].copy_from_slice(key.as_bytes());
        // SAFETY: `sid`, `"::"`, and `key` are all valid UTF-8.
        let s = unsafe { std::str::from_utf8_unchecked(&buf[..needed]) };
        f(s)
    } else {
        let owned = format!("{sid}::{key}");
        f(&owned)
    }
}

/// Current UNIX wall-clock time in nanoseconds (`0` if system clock precedes UNIX epoch).
#[inline]
pub fn unix_now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos().min(u64::MAX as u128) as u64)
        .unwrap_or(0)
}

/// Dense O(1) slot handle for a positive USD valuation inside [`SignalState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ValSlot(pub usize);

/// Dense O(1) slot handle for an arbitrary finite `f64` auxiliary signal inside [`SignalState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct AuxSlot(pub usize);

/// Dense O(1) slot handle for an onchain market-rate signal inside [`SignalState`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RateSlot(pub usize);

#[derive(Clone, Copy, Debug)]
pub struct SignalEntry {
    pub value: f64,
    pub valid: bool,
    pub updated_at: Option<Instant>,
    pub source_timestamp_ns: Option<u64>,
}

impl Default for SignalEntry {
    fn default() -> Self {
        Self {
            value: 0.0,
            valid: false,
            updated_at: None,
            source_timestamp_ns: None,
        }
    }
}

/// Maximum tolerated positive clock skew between a producer's UNIX source timestamp and local
/// wall-clock time before treating a future-stamped sample as untrusted (5 seconds).
const MAX_SOURCE_FUTURE_SKEW_NS: u64 = 5_000_000_000;

#[inline]
fn source_timestamp_is_fresh(
    source_timestamp_ns: Option<u64>,
    now_unix_ns: u64,
    max_age: Duration,
    future_skew_ns: u64,
) -> bool {
    let Some(src_ts) = source_timestamp_ns else {
        return true;
    };
    if now_unix_ns == 0 {
        return true;
    }
    let max_age_ns = max_age.as_nanos().min(u128::from(u64::MAX)) as u64;
    if src_ts <= now_unix_ns {
        now_unix_ns - src_ts <= max_age_ns
    } else {
        src_ts - now_unix_ns <= future_skew_ns
    }
}

impl SignalEntry {
    #[inline]
    pub fn fresh_value(&self, now: Instant, max_age: Duration) -> Option<f64> {
        self.fresh_value_at(now, 0, max_age)
    }

    #[inline]
    pub fn fresh_value_at(&self, now: Instant, now_unix_ns: u64, max_age: Duration) -> Option<f64> {
        self.fresh_with_skew(now, now_unix_ns, max_age, MAX_SOURCE_FUTURE_SKEW_NS)
    }
    fn fresh_with_skew(
        &self,
        now: Instant,
        now_unix_ns: u64,
        max_age: Duration,
        future_skew_ns: u64,
    ) -> Option<f64> {
        if !self.valid || !self.value.is_finite() {
            return None;
        }
        let updated = self.updated_at?;
        if now.saturating_duration_since(updated) > max_age {
            return None;
        }
        if !source_timestamp_is_fresh(
            self.source_timestamp_ns,
            now_unix_ns,
            max_age,
            future_skew_ns,
        ) {
            return None;
        }
        Some(self.value)
    }
}

#[derive(Clone, Copy, Debug)]
struct SideControlEntry {
    sides_mask: u64,
    valid: bool,
    updated_at: Instant,
    source_timestamp_ns: Option<u64>,
}

/// Delta messages pushed from async NATS / external signal producers into Core's single ingress
/// channel and applied synchronously to [`SignalState`].
#[derive(Clone, Debug)]
pub enum SignalDelta {
    Valuation {
        key: String,
        price_usd: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
    },
    ValuationBatch(Vec<(String, f64, bool, Option<u64>)>),
    Aux {
        key: String,
        value: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
    },
    MarketRate {
        key: String,
        rate: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
    },
    Short {
        key: String,
        position: f64,
        valid: bool,
        source_timestamp_ns: Option<u64>,
    },
    SideControl {
        key: String,
        bid: bool,
        ask: bool,
        valid: bool,
        source_timestamp_ns: Option<u64>,
    },
    ClearSideControl {
        key: String,
    },
    /// Invalidates every key associated with a disconnected strategy/source prefix.
    InvalidateSourcePrefix {
        prefix: String,
    },
    /// Marks all unscoped/wildcard valuations & shorts stale on transport disconnect.
    InvalidateAllNats,
    /// Coherent batch of deltas from a single envelope applied atomically before advancing
    /// `generation` or invoking `Strategy::on_event`.
    Batch(Vec<SignalDelta>),
}

/// Single-owner, zero-lock signal repository owned by [`crate::world::WorldState`].
#[derive(Debug)]
pub struct SignalState {
    future_skew_ns: u64,
    expire_side_permissions: bool,
    /// Monotonic identity assigned per `SignalState` instance so cached [`ValSlot`] / [`RateSlot`]
    /// / [`AuxSlot`] bindings can never silently alias across store replacements.
    store_id: u64,

    valuations: Vec<SignalEntry>,
    /// Per-valuation-slot flag set by explicit post-rebase invalidation so periodic heartbeats
    /// (`sync_all`) cannot resurrect an invalidated pre-event mark before a genuine fresh update.
    val_awaiting_fresh: Vec<bool>,
    /// Monotonic timestamp of the most recent explicit post-rebase invalidation per valuation slot
    /// so async/sharded signal results computed from pre-invalidation packets cannot resurrect it.
    val_invalidated_at: Vec<Option<Instant>>,
    val_index: HashMap<String, ValSlot>,

    aux: Vec<SignalEntry>,
    aux_index: HashMap<String, AuxSlot>,

    rates: Vec<SignalEntry>,
    rate_index: HashMap<String, RateSlot>,

    shorts: HashMap<String, SignalEntry>,
    shorts_rev: u64,

    side_controls: HashMap<String, SideControlEntry>,

    /// Latest injected wall-clock UNIX timestamp (ns) used to validate `source_timestamp_ns` age
    /// and bounded future skew alongside monotonic residence time (`0` = wall-clock check disabled).
    clock_unix_ns: u64,

    /// Monotonic counter incremented once per coherent market-data / delta flush.
    generation: u64,
}

impl Default for SignalState {
    fn default() -> Self {
        Self::new()
    }
}

impl SignalState {
    pub fn new() -> Self {
        Self {
            future_skew_ns: MAX_SOURCE_FUTURE_SKEW_NS,
            expire_side_permissions: false,
            store_id: NEXT_SIGNAL_STORE_ID.fetch_add(1, Ordering::Relaxed),
            valuations: Vec::new(),
            val_awaiting_fresh: Vec::new(),
            val_invalidated_at: Vec::new(),
            val_index: HashMap::new(),
            aux: Vec::new(),
            aux_index: HashMap::new(),
            rates: Vec::new(),
            rate_index: HashMap::new(),
            shorts: HashMap::new(),
            shorts_rev: 0,
            side_controls: HashMap::new(),
            clock_unix_ns: 0,
            generation: 0,
        }
    }

    /// Monotonic unique identity for this `SignalState` instance (guards cached slot bindings).
    pub fn configure_freshness(&mut self, cfg: &carlo_core::config::RuntimeTuningConfig) {
        self.future_skew_ns = cfg.source_future_skew_ms.saturating_mul(1_000_000);
        self.expire_side_permissions = cfg.expire_side_permissions;
    }
    #[inline]
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    /// Updates the injected UNIX wall-clock timestamp (ns) used for source-age validation.
    #[inline]
    pub fn set_clock_unix_ns(&mut self, now_unix_ns: u64) {
        self.clock_unix_ns = now_unix_ns;
    }

    #[inline]
    pub fn clock_unix_ns(&self) -> u64 {
        self.clock_unix_ns
    }

    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    #[inline]
    pub fn advance_generation(&mut self) -> u64 {
        self.generation = self.generation.saturating_add(1);
        self.generation
    }

    #[inline]
    pub fn shorts_rev(&self) -> u64 {
        self.shorts_rev
    }

    // ── O(1) Slot Registration & Direct Indexed Access ────────────────────────────────────────────

    pub fn register_valuation_slot(&mut self, key: impl Into<String>) -> ValSlot {
        let key = key.into();
        if let Some(&slot) = self.val_index.get(&key) {
            return slot;
        }
        let slot = ValSlot(self.valuations.len());
        self.valuations.push(SignalEntry::default());
        self.val_awaiting_fresh.push(false);
        self.val_invalidated_at.push(None);
        self.val_index.insert(key, slot);
        slot
    }

    pub fn register_valuation_slot_scoped(
        &mut self,
        strategy_id: Option<&str>,
        key: &str,
    ) -> ValSlot {
        if let Some(slot) = with_scoped_key(strategy_id, key, |k| self.val_index.get(k).copied()) {
            return slot;
        }
        self.register_valuation_slot(scoped_key(strategy_id, key))
    }

    /// Binds an additional alias name to an existing [`ValSlot`] so callers can look up the same
    /// zero-copy slot by stable alias or generated signal ID.
    ///
    /// Fails if `slot` is out of bounds or if `alias` is already bound to a different slot,
    /// preserving immutable name-to-slot ownership for pre-resolved [`crate::SignalBindings`].
    /// Re-registering the same `(alias, slot)` pair is idempotent.
    pub fn register_valuation_alias(
        &mut self,
        alias: impl Into<String>,
        slot: ValSlot,
    ) -> anyhow::Result<()> {
        if slot.0 >= self.valuations.len() {
            anyhow::bail!(
                "valuation alias slot {} out of bounds (len={})",
                slot.0,
                self.valuations.len()
            );
        }
        let alias = alias.into();
        if let Some(&existing) = self.val_index.get(&alias) {
            if existing == slot {
                return Ok(());
            }
            anyhow::bail!(
                "valuation alias '{}' is already bound to slot {} (cannot rebind to slot {})",
                alias,
                existing.0,
                slot.0
            );
        }
        self.val_index.insert(alias, slot);
        Ok(())
    }

    pub fn register_aux_slot(&mut self, key: impl Into<String>) -> AuxSlot {
        let key = key.into();
        if let Some(&slot) = self.aux_index.get(&key) {
            return slot;
        }
        let slot = AuxSlot(self.aux.len());
        self.aux.push(SignalEntry::default());
        self.aux_index.insert(key, slot);
        slot
    }

    /// Binds an additional alias name to an existing [`AuxSlot`] so strategies can read by stable
    /// alias (e.g. `"imbalance"`) without hardcoding generated signal IDs.
    ///
    /// Fails if `slot` is out of bounds or if `alias` is already bound to a different slot.
    /// Re-registering the same `(alias, slot)` pair is idempotent.
    pub fn register_aux_alias(
        &mut self,
        alias: impl Into<String>,
        slot: AuxSlot,
    ) -> anyhow::Result<()> {
        if slot.0 >= self.aux.len() {
            anyhow::bail!(
                "auxiliary alias slot {} out of bounds (len={})",
                slot.0,
                self.aux.len()
            );
        }
        let alias = alias.into();
        if let Some(&existing) = self.aux_index.get(&alias) {
            if existing == slot {
                return Ok(());
            }
            anyhow::bail!(
                "auxiliary alias '{}' is already bound to slot {} (cannot rebind to slot {})",
                alias,
                existing.0,
                slot.0
            );
        }
        self.aux_index.insert(alias, slot);
        Ok(())
    }

    pub fn register_rate_slot(&mut self, key: impl Into<String>) -> RateSlot {
        let key = key.into();
        if let Some(&slot) = self.rate_index.get(&key) {
            return slot;
        }
        let slot = RateSlot(self.rates.len());
        self.rates.push(SignalEntry::default());
        self.rate_index.insert(key, slot);
        slot
    }

    pub fn register_rate_slot_scoped(
        &mut self,
        strategy_id: Option<&str>,
        key: &str,
    ) -> RateSlot {
        if let Some(slot) = with_scoped_key(strategy_id, key, |k| self.rate_index.get(k).copied())
        {
            return slot;
        }
        self.register_rate_slot(scoped_key(strategy_id, key))
    }

    /// Binds an additional alias name to an existing [`RateSlot`].
    ///
    /// Fails if `slot` is out of bounds or if `alias` is already bound to a different slot,
    /// preserving immutable name-to-slot ownership for pre-resolved [`crate::SignalBindings`].
    /// Re-registering the same `(alias, slot)` pair is idempotent.
    pub fn register_rate_alias(
        &mut self,
        alias: impl Into<String>,
        slot: RateSlot,
    ) -> anyhow::Result<()> {
        if slot.0 >= self.rates.len() {
            anyhow::bail!(
                "market-rate alias slot {} out of bounds (len={})",
                slot.0,
                self.rates.len()
            );
        }
        let alias = alias.into();
        if let Some(&existing) = self.rate_index.get(&alias) {
            if existing == slot {
                return Ok(());
            }
            anyhow::bail!(
                "market-rate alias '{}' is already bound to slot {} (cannot rebind to slot {})",
                alias,
                existing.0,
                slot.0
            );
        }
        self.rate_index.insert(alias, slot);
        Ok(())
    }

    #[inline]
    pub fn valuation_slot(&self, key: &str) -> Option<ValSlot> {
        self.val_index.get(key).copied()
    }

    #[inline]
    pub fn valuation_slot_scoped(&self, strategy_id: Option<&str>, key: &str) -> Option<ValSlot> {
        with_scoped_key(strategy_id, key, |k| self.val_index.get(k).copied())
    }

    #[inline]
    pub fn aux_slot(&self, key: &str) -> Option<AuxSlot> {
        self.aux_index.get(key).copied()
    }

    #[inline]
    pub fn rate_slot(&self, key: &str) -> Option<RateSlot> {
        self.rate_index.get(key).copied()
    }

    #[inline]
    pub fn rate_slot_scoped(&self, strategy_id: Option<&str>, key: &str) -> Option<RateSlot> {
        with_scoped_key(strategy_id, key, |k| self.rate_index.get(k).copied())
    }

    #[inline]
    pub fn get_valuation_entry(&self, slot: ValSlot) -> Option<SignalEntry> {
        self.valuations.get(slot.0).copied()
    }

    #[inline]
    pub fn get_aux_entry(&self, slot: AuxSlot) -> Option<SignalEntry> {
        self.aux.get(slot.0).copied()
    }

    #[inline]
    pub fn get_rate_entry(&self, slot: RateSlot) -> Option<SignalEntry> {
        self.rates.get(slot.0).copied()
    }

    /// Reads a scoped [`RateSlot`] if it has ever been populated (`updated_at.is_some()`), else
    /// falls back to an optional bare [`RateSlot`]. Preserves fail-closed scoped invalidation
    /// while remaining O(1) with zero hashing and zero allocations.
    #[inline]
    pub fn get_rate_slot_with_fallback(
        &self,
        scoped_slot: RateSlot,
        bare_slot: Option<RateSlot>,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        let entry = self.rates.get(scoped_slot.0)?;
        if entry.updated_at.is_some() {
            return entry.fresh_with_skew(now, self.clock_unix_ns, max_age, self.future_skew_ns);
        }
        let bare = bare_slot?;
        self.rates.get(bare.0)?.fresh_with_skew(
            now,
            self.clock_unix_ns,
            max_age,
            self.future_skew_ns,
        )
    }

    #[inline]
    pub fn side_controls_is_empty(&self) -> bool {
        self.side_controls.is_empty()
    }

    /// Writes a positive finite USD valuation into pre-resolved `slot` in ~1 ns (zero locks!).
    /// Clears any pending post-invalidation hold and returns `true` if value or validity changed.
    #[inline]
    pub fn set_valuation_slot(
        &mut self,
        slot: ValSlot,
        price_usd: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let entry = &mut self.valuations[slot.0];
        let ok = valid && price_usd.is_finite() && price_usd > 0.0;
        let new_val = if ok { price_usd } else { 0.0 };
        let changed = entry.valid != ok || (ok && entry.value.to_bits() != new_val.to_bits());
        entry.value = new_val;
        entry.valid = ok;
        entry.updated_at = Some(now);
        entry.source_timestamp_ns = source_timestamp_ns;
        if ok {
            self.val_awaiting_fresh[slot.0] = false;
            self.val_invalidated_at[slot.0] = None;
        }
        changed
    }

    /// Invalidates `slot` and marks it awaiting a genuine fresh signal update so periodic
    /// heartbeat refreshes cannot resurrect a pre-invalidation value (e.g. across an xStock split).
    #[inline]
    pub fn invalidate_valuation_slot_until_update(&mut self, slot: ValSlot, now: Instant) -> bool {
        let changed = self.set_valuation_slot(slot, 0.0, false, now, None);
        self.val_awaiting_fresh[slot.0] = true;
        self.val_invalidated_at[slot.0] = Some(now);
        changed
    }

    /// Key-based counterpart to [`Self::invalidate_valuation_slot_until_update`].
    pub fn invalidate_valuation_until_update(&mut self, key: &str, now: Instant) -> bool {
        let slot = match self.val_index.get(key) {
            Some(&s) => s,
            None => self.register_valuation_slot(key),
        };
        self.invalidate_valuation_slot_until_update(slot, now)
    }

    /// Returns `true` if `slot` was explicitly invalidated and has not yet received a fresh update.
    #[inline]
    pub fn is_valuation_awaiting_fresh_update(&self, slot: ValSlot) -> bool {
        self.val_awaiting_fresh.get(slot.0).copied().unwrap_or(false)
    }

    /// Returns the monotonic timestamp at which `slot` was explicitly invalidated while still
    /// awaiting a genuine fresh update.
    #[inline]
    pub fn valuation_invalidated_at(&self, slot: ValSlot) -> Option<Instant> {
        self.val_invalidated_at.get(slot.0).copied().flatten()
    }

    /// Writes an arbitrary finite `f64` (including `0.0` or negative) into `slot` in ~1 ns.
    #[inline]
    pub fn set_aux_slot(
        &mut self,
        slot: AuxSlot,
        value: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let entry = &mut self.aux[slot.0];
        let ok = valid && value.is_finite();
        let new_val = if ok { value } else { 0.0 };
        let changed = entry.valid != ok || (ok && entry.value.to_bits() != new_val.to_bits());
        entry.value = new_val;
        entry.valid = ok;
        entry.updated_at = Some(now);
        entry.source_timestamp_ns = source_timestamp_ns;
        changed
    }

    /// Writes a positive finite onchain market rate into `slot` in ~1 ns.
    #[inline]
    pub fn set_rate_slot(
        &mut self,
        slot: RateSlot,
        rate: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let entry = &mut self.rates[slot.0];
        let ok = valid && rate.is_finite() && rate > 0.0;
        let new_val = if ok { rate } else { 0.0 };
        let changed = entry.valid != ok || (ok && entry.value.to_bits() != new_val.to_bits());
        entry.value = new_val;
        entry.valid = ok;
        entry.updated_at = Some(now);
        entry.source_timestamp_ns = source_timestamp_ns;
        changed
    }

    #[inline]
    pub fn get_valuation_slot(
        &self,
        slot: ValSlot,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        self.valuations.get(slot.0)?.fresh_with_skew(
            now,
            self.clock_unix_ns,
            max_age,
            self.future_skew_ns,
        )
    }

    #[inline]
    pub fn get_aux_slot(&self, slot: AuxSlot, now: Instant, max_age: Duration) -> Option<f64> {
        self.aux
            .get(slot.0)?
            .fresh_with_skew(now, self.clock_unix_ns, max_age, self.future_skew_ns)
    }

    #[inline]
    pub fn get_rate_slot(&self, slot: RateSlot, now: Instant, max_age: Duration) -> Option<f64> {
        self.rates.get(slot.0)?.fresh_with_skew(
            now,
            self.clock_unix_ns,
            max_age,
            self.future_skew_ns,
        )
    }

    // ── Key-Based Writes & Scoped Lookups ─────────────────────────────────────────────────────────

    pub fn set_valuation(
        &mut self,
        key: &str,
        price_usd: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let slot = match self.val_index.get(key) {
            Some(&s) => s,
            None => self.register_valuation_slot(key),
        };
        self.set_valuation_slot(slot, price_usd, valid, now, source_timestamp_ns)
    }

    pub fn set_aux(
        &mut self,
        key: &str,
        value: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let slot = match self.aux_index.get(key) {
            Some(&s) => s,
            None => self.register_aux_slot(key),
        };
        self.set_aux_slot(slot, value, valid, now, source_timestamp_ns)
    }

    pub fn set_market_rate(
        &mut self,
        key: &str,
        rate: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let slot = match self.rate_index.get(key) {
            Some(&s) => s,
            None => self.register_rate_slot(key),
        };
        self.set_rate_slot(slot, rate, valid, now, source_timestamp_ns)
    }

    pub fn set_short(
        &mut self,
        key: &str,
        position: f64,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) -> bool {
        let ok = valid && position.is_finite();
        let new_val = if ok { position } else { 0.0 };
        let entry = self.shorts.entry(key.to_owned()).or_default();
        let changed = entry.valid != ok || (ok && entry.value.to_bits() != new_val.to_bits());
        entry.value = new_val;
        entry.valid = ok;
        entry.updated_at = Some(now);
        entry.source_timestamp_ns = source_timestamp_ns;
        if changed {
            self.shorts_rev = self.shorts_rev.saturating_add(1);
        }
        changed
    }

    pub fn set_side_control(
        &mut self,
        key: &str,
        bid: bool,
        ask: bool,
        valid: bool,
        now: Instant,
    ) {
        self.set_side_control_with_ts(key, bid, ask, valid, now, None);
    }

    pub fn set_side_control_with_ts(
        &mut self,
        key: &str,
        bid: bool,
        ask: bool,
        valid: bool,
        now: Instant,
        source_timestamp_ns: Option<u64>,
    ) {
        let mask = if valid {
            (if bid { SIDE_BID } else { 0 }) | (if ask { SIDE_ASK } else { 0 })
        } else {
            0
        };
        self.side_controls.insert(
            key.to_owned(),
            SideControlEntry {
                sides_mask: mask,
                valid,
                updated_at: now,
                source_timestamp_ns,
            },
        );
    }

    pub fn clear_side_control(&mut self, key: &str) {
        self.side_controls.remove(key);
    }

    #[inline]
    pub fn get_valuation_scoped(
        &self,
        strategy_id: Option<&str>,
        key: &str,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        let slot = with_scoped_key(strategy_id, key, |k| self.val_index.get(k).copied())?;
        self.valuations[slot.0].fresh_with_skew(
            now,
            self.clock_unix_ns,
            max_age,
            self.future_skew_ns,
        )
    }

    #[inline]
    pub fn get_aux(&self, key: &str, now: Instant, max_age: Duration) -> Option<f64> {
        let slot = self.aux_index.get(key)?;
        self.aux[slot.0].fresh_with_skew(now, self.clock_unix_ns, max_age, self.future_skew_ns)
    }

    #[inline]
    pub fn get_market_rate(&self, key: &str, now: Instant, max_age: Duration) -> Option<f64> {
        let slot = self.rate_index.get(key)?;
        self.rates[slot.0].fresh_with_skew(now, self.clock_unix_ns, max_age, self.future_skew_ns)
    }

    #[inline]
    pub fn get_market_rate_scoped(
        &self,
        strategy_id: Option<&str>,
        key: &str,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        let scoped_slot = with_scoped_key(strategy_id, key, |k| self.rate_index.get(k).copied());
        if let Some(slot) = scoped_slot {
            let entry = &self.rates[slot.0];
            if entry.updated_at.is_some()
                || strategy_id
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .is_none()
            {
                return entry.fresh_with_skew(
                    now,
                    self.clock_unix_ns,
                    max_age,
                    self.future_skew_ns,
                );
            }
        }
        if strategy_id.map(str::trim).filter(|s| !s.is_empty()).is_some()
            && let Some(slot) = self.rate_index.get(key)
        {
            return self.rates[slot.0].fresh_with_skew(
                now,
                self.clock_unix_ns,
                max_age,
                self.future_skew_ns,
            );
        }
        None
    }

    #[inline]
    pub fn get_short_scoped(
        &self,
        strategy_id: Option<&str>,
        instrument: &str,
        now: Instant,
        max_age: Duration,
    ) -> Option<f64> {
        with_scoped_key(strategy_id, instrument, |k| {
            self.shorts.get(k)?.fresh_with_skew(
                now,
                self.clock_unix_ns,
                max_age,
                self.future_skew_ns,
            )
        })
    }

    /// Returns allowed side bits (`SIDE_BID | SIDE_ASK`) for `(strategy_id, key)`.
    /// Unconfigured keys allow both sides. Invalid controls allow neither.
    /// Grants and restrictions persist until changed or cleared. With
    /// `runtime.expire_side_permissions`, stale or future-skewed controls allow
    /// neither side. Maker uses these bits by default. Taker opts in with
    /// `runtime.taker_side_controls`.
    #[inline]
    pub fn allowed_sides_scoped(
        &self,
        strategy_id: Option<&str>,
        key: &str,
        now: Instant,
        max_age: Duration,
    ) -> u64 {
        if self.side_controls.is_empty() {
            return SIDES_BOTH;
        }
        let check = |k: &str| -> Option<u64> {
            let entry = self.side_controls.get(k)?;
            if !entry.valid
                || (self.expire_side_permissions
                    && (now.saturating_duration_since(entry.updated_at) > max_age
                        || !source_timestamp_is_fresh(
                            entry.source_timestamp_ns,
                            self.clock_unix_ns,
                            max_age,
                            self.future_skew_ns,
                        )))
            {
                Some(0)
            } else {
                Some(entry.sides_mask & SIDES_BOTH)
            }
        };
        if let Some(bits) = with_scoped_key(strategy_id, key, check) {
            return bits;
        }
        if strategy_id.map(str::trim).filter(|s| !s.is_empty()).is_some()
            && let Some(bits) = check(key)
        {
            return bits;
        }
        SIDES_BOTH
    }

    /// Applies a [`SignalDelta`] pushed from an async NATS / external feed and advances
    /// `generation` ONCE after all items in a delta (or `SignalDelta::Batch`) have committed.
    pub fn apply_delta(&mut self, delta: SignalDelta, now: Instant) -> bool {
        self.apply_delta_ref(&delta, now)
    }

    /// Zero-clone counterpart to [`Self::apply_delta`] borrowing `delta` directly.
    pub fn apply_delta_ref(&mut self, delta: &SignalDelta, now: Instant) -> bool {
        let changed = self.apply_delta_inner(delta, now);
        if changed {
            self.advance_generation();
        }
        changed
    }

    fn apply_delta_inner(&mut self, delta: &SignalDelta, now: Instant) -> bool {
        match delta {
            SignalDelta::Valuation {
                key,
                price_usd,
                valid,
                source_timestamp_ns,
            } => self.set_valuation(key, *price_usd, *valid, now, *source_timestamp_ns),
            SignalDelta::ValuationBatch(items) => {
                let mut any = false;
                for (key, px, valid, ts) in items {
                    any |= self.set_valuation(key, *px, *valid, now, *ts);
                }
                any
            }
            SignalDelta::Aux {
                key,
                value,
                valid,
                source_timestamp_ns,
            } => self.set_aux(key, *value, *valid, now, *source_timestamp_ns),
            SignalDelta::MarketRate {
                key,
                rate,
                valid,
                source_timestamp_ns,
            } => self.set_market_rate(key, *rate, *valid, now, *source_timestamp_ns),
            SignalDelta::Short {
                key,
                position,
                valid,
                source_timestamp_ns,
            } => self.set_short(key, *position, *valid, now, *source_timestamp_ns),
            SignalDelta::SideControl {
                key,
                bid,
                ask,
                valid,
                source_timestamp_ns,
            } => {
                self.set_side_control_with_ts(key, *bid, *ask, *valid, now, *source_timestamp_ns);
                true
            }
            SignalDelta::ClearSideControl { key } => {
                self.clear_side_control(key);
                true
            }
            SignalDelta::InvalidateSourcePrefix { prefix } => {
                let mut any = false;
                for (k, &slot) in &self.val_index {
                    if k.starts_with(prefix.as_str()) && self.valuations[slot.0].valid {
                        self.valuations[slot.0].valid = false;
                        self.valuations[slot.0].updated_at = Some(now);
                        any = true;
                    }
                }
                for (k, entry) in &mut self.shorts {
                    if k.starts_with(prefix.as_str()) && entry.valid {
                        entry.valid = false;
                        entry.updated_at = Some(now);
                        self.shorts_rev = self.shorts_rev.saturating_add(1);
                        any = true;
                    }
                }
                any
            }
            SignalDelta::InvalidateAllNats => {
                let mut any = false;
                for entry in &mut self.valuations {
                    if entry.valid {
                        entry.valid = false;
                        entry.updated_at = Some(now);
                        any = true;
                    }
                }
                for entry in self.shorts.values_mut() {
                    if entry.valid {
                        entry.valid = false;
                        entry.updated_at = Some(now);
                        self.shorts_rev = self.shorts_rev.saturating_add(1);
                        any = true;
                    }
                }
                for entry in &mut self.rates {
                    if entry.valid {
                        entry.valid = false;
                        entry.updated_at = Some(now);
                        any = true;
                    }
                }
                any
            }
            SignalDelta::Batch(items) => {
                let mut any = false;
                for item in items {
                    any |= self.apply_delta_inner(item, now);
                }
                any
            }
        }
    }

    pub fn valuation_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.val_index.keys().cloned().collect();
        keys.sort();
        keys
    }

    pub fn short_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.shorts.keys().cloned().collect();
        keys.sort();
        keys
    }

    pub fn rate_keys(&self) -> Vec<String> {
        let mut keys: Vec<String> = self.rate_index.keys().cloned().collect();
        keys.sort();
        keys
    }
}
