//! Live feed validity guards matching Monte v0.4's `live_feed_health` rules:
//! per-feed staleness & unified recovery hysteresis, silence timeouts,
//! strictly-older off-chain out-of-order snapshot rejection, publisher sequence
//! gap holds requiring post-gap book repair, session reseeding, and recorder
//! snapshot filtering.

use monte_core::InstrumentId;
use monte_engine::{MarketDataEngine, MarketDataPacket, MarketDataUpdate, SourceExchange};
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

/// Default hold duration after a publisher sequence gap (10s, configurable via `[runtime].feed_gap_hold_ms`).
pub const DEFAULT_FEED_GAP_HOLD_NS: u64 = 10_000_000_000;
/// On-chain recorders publish whole-book snapshots every minute, so silence allowance adds 60s.
pub const ONCHAIN_SNAPSHOT_INTERVAL_NS: u64 = 60_000_000_000;
/// Default recovery hysteresis threshold under which a stale feed becomes fresh again (2s).
pub const DEFAULT_FRESH_FEED_AGE_NS: u64 = 2_000_000_000;

/// Per-feed arriving-data staleness policy with unified recovery hysteresis.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedAgePolicy {
    default_stale_age_ns: u64,
    default_fresh_age_ns: u64,
    per_feed_stale_age_ns: BTreeMap<InstrumentId, u64>,
}

impl Default for FeedAgePolicy {
    fn default() -> Self {
        Self {
            default_stale_age_ns: 30_000_000_000,
            default_fresh_age_ns: DEFAULT_FRESH_FEED_AGE_NS,
            per_feed_stale_age_ns: BTreeMap::new(),
        }
    }
}

impl FeedAgePolicy {
    pub fn new(
        default_stale_age_ns: u64,
        default_fresh_age_ns: u64,
        per_feed_stale_age_ns: BTreeMap<InstrumentId, u64>,
    ) -> Self {
        Self {
            default_stale_age_ns: default_stale_age_ns.max(1),
            default_fresh_age_ns: default_fresh_age_ns.max(1),
            per_feed_stale_age_ns: per_feed_stale_age_ns
                .into_iter()
                .map(|(inst, ns)| (inst, ns.max(1)))
                .collect(),
        }
    }

    pub fn from_seconds(
        default_stale_age_ns: u64,
        default_fresh_age_ns: u64,
        per_feed_stale_secs: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        let per_feed = per_feed_stale_secs
            .iter()
            .filter_map(|(inst, &secs)| {
                (secs.is_finite() && secs > 0.0)
                    .then_some((inst.clone(), ((secs * 1e9).round() as u64).max(1)))
            })
            .collect();
        Self::new(default_stale_age_ns, default_fresh_age_ns, per_feed)
    }

    #[inline]
    pub fn stale_limit_ns(&self, inst: &InstrumentId) -> u64 {
        self.per_feed_stale_age_ns
            .get(inst)
            .copied()
            .unwrap_or(self.default_stale_age_ns)
    }

    /// Returns `(stale_limit_ns, fresh_limit_ns)` with unified recovery hysteresis
    /// `default_fresh_age_ns.min(stale_limit_ns / 2).max(1)`.
    #[inline]
    pub fn stale_and_fresh_limits_ns(&self, inst: &InstrumentId) -> (u64, u64) {
        let stale_ns = self.stale_limit_ns(inst);
        let fresh_ns = self.default_fresh_age_ns.min(stale_ns / 2).max(1);
        (stale_ns, fresh_ns)
    }
}

// These feeds publish independent trades and incremental depth. Only depth
// establishes book freshness, and only a full image repairs a missed level.
#[inline]
fn independent_depth(inst: &InstrumentId) -> bool {
    matches!(
        SourceExchange::from_instrument(inst),
        SourceExchange::Kalshi | SourceExchange::Aster
    )
}

// External scalar-only channels can share a venue instrument ID. They establish
// freshness from scalar packets and never receive depth.
#[inline]
fn tracks_depth_freshness(engine: &MarketDataEngine, inst: &InstrumentId) -> bool {
    independent_depth(inst) && !engine.feeds.get(inst).is_some_and(|f| f.seed_on_scalar())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BookRecovery {
    Ineligible,
    SnapshotOnly,
    AnyBookUpdate,
}

/// Tracks publisher sequence numbers, session restarts, and gap holds across feeds.
pub struct FeedSequences {
    gap_hold_ns: u64,
    feeds: BTreeMap<InstrumentId, FeedSequence>,
    /// Instruments waiting for a fresh recorder book snapshot (or level-venue snapshot)
    /// after reconnect or publisher session restart.
    pub reseeding: BTreeSet<InstrumentId>,
    unexpected_snapshots: BTreeMap<InstrumentId, u64>,
}

impl Default for FeedSequences {
    fn default() -> Self {
        Self::with_gap_hold_ns(DEFAULT_FEED_GAP_HOLD_NS)
    }
}

struct FeedSequence {
    session: Option<String>,
    last_sequence: u64,
    hold_until_ns: Option<u64>,
    /// Book feeds require an accepted post-gap book update before the timer can release the hold;
    /// scalar-only feeds (`seed_on_scalar()`) can release on the timer alone.
    awaiting_book: bool,
    /// What the most recently observed envelope may contribute to post-gap recovery.
    recovery: BookRecovery,
}

impl FeedSequences {
    pub fn with_gap_hold_ns(gap_hold_ns: u64) -> Self {
        Self {
            gap_hold_ns,
            feeds: BTreeMap::new(),
            reseeding: BTreeSet::new(),
            unexpected_snapshots: BTreeMap::new(),
        }
    }

    /// Marks all feeds for book reseeding on NATS reconnect WITHOUT wiping tracked sequence numbers
    /// or active gap holds, so messages dropped during the disconnect still trigger a real gap hold.
    pub fn on_reconnect(&mut self, instruments: &[InstrumentId]) {
        for inst in instruments {
            self.reseeding.insert(inst.clone());
        }
    }

    /// Records a publisher `(session, seq)` observation for `inst` and marks the feed gapped in
    /// `engine` if any sequence numbers were skipped (available with or without `nats-market-data`).
    pub fn observe_sequence(
        &mut self,
        engine: &mut MarketDataEngine,
        inst: &InstrumentId,
        session: Option<&str>,
        seq: u64,
        now_ns: u64,
    ) -> bool {
        if !engine.feeds.contains_key(inst) {
            return false;
        }
        match self.feeds.get_mut(inst) {
            Some(entry) => {
                let restarted = entry.session.as_deref() != session;
                let last_seq = entry.last_sequence;
                if restarted {
                    entry.session = session.map(str::to_owned);
                    self.reseeding.insert(inst.clone());
                }
                entry.recovery = BookRecovery::Ineligible;
                let missing = if restarted {
                    seq
                } else if seq <= last_seq {
                    return false;
                } else {
                    seq - last_seq - 1
                };
                entry.last_sequence = seq;
                if missing == 0 {
                    // A missed deletion on independent-depth feeds requires a full snapshot
                    // image to repair; other feeds accept any subsequent book update.
                    entry.recovery = if entry.awaiting_book && independent_depth(inst) {
                        BookRecovery::SnapshotOnly
                    } else {
                        BookRecovery::AnyBookUpdate
                    };
                    if restarted {
                        warn!(
                            instrument = %inst,
                            "Monte feed publisher session changed at seq 0; reseeding book"
                        );
                    }
                    return false;
                }
                let seed_on_scalar = engine.feeds.get(inst).is_some_and(|f| f.seed_on_scalar());
                entry.hold_until_ns = Some(now_ns.saturating_add(self.gap_hold_ns));
                entry.awaiting_book = !seed_on_scalar;
                entry.recovery = BookRecovery::SnapshotOnly;
                let changed = engine.set_feed_gapped(inst, true);
                warn!(
                    instrument = %inst,
                    restarted,
                    missing,
                    seq,
                    awaiting_book = entry.awaiting_book,
                    hold_ms = self.gap_hold_ns / 1_000_000,
                    "Monte feed sequence gap detected; holding feed invalid"
                );
                changed
            }
            None => {
                self.feeds.insert(
                    inst.clone(),
                    FeedSequence {
                        session: session.map(str::to_owned),
                        last_sequence: seq,
                        hold_until_ns: None,
                        awaiting_book: false,
                        recovery: BookRecovery::Ineligible,
                    },
                );
                false
            }
        }
    }

    #[cfg(feature = "nats-market-data")]
    pub fn observe(
        &mut self,
        engine: &mut MarketDataEngine,
        meta: &EnvelopeMeta,
        now_ns: u64,
    ) -> bool {
        let Some(seq) = meta.publisher_sequence else {
            if let Some(tracked) = self.feeds.get_mut(&meta.instrument) {
                tracked.recovery = BookRecovery::Ineligible;
            }
            return false;
        };
        self.observe_sequence(
            engine,
            &meta.instrument,
            meta.publisher_session_id.as_deref(),
            seq,
            now_ns,
        )
    }

    /// Records an accepted, in-order packet against any active gap hold's book-repair requirement.
    /// Call after packet filtering so dropped snapshots and strictly-older packets cannot satisfy
    /// post-gap recovery.
    pub fn note_packet_for_sequence(
        &mut self,
        packet: &MarketDataPacket,
        envelope_inst: &InstrumentId,
        session: Option<&str>,
        seq: Option<u64>,
    ) {
        let inst = packet.instrument();
        let Some(tracked) = self.feeds.get_mut(inst) else {
            return;
        };
        if !tracked.awaiting_book
            || envelope_inst != inst
            || seq != Some(tracked.last_sequence)
            || session != tracked.session.as_deref()
        {
            return;
        }
        if self.reseeding.contains(inst)
            && SourceExchange::from_instrument(inst) == SourceExchange::KrakenFutures
        {
            return;
        }
        let qualifies = match tracked.recovery {
            BookRecovery::Ineligible => false,
            BookRecovery::SnapshotOnly => packet.updates().iter().any(|update| {
                update.instrument() == inst
                    && update
                        .as_book_snapshot()
                        .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
            }),
            BookRecovery::AnyBookUpdate => packet.updates_book_for(inst),
        };
        if qualifies {
            tracked.awaiting_book = false;
        }
    }

    /// Earliest deadline at which a gap hold whose book-repair requirement has been satisfied
    /// expires (excludes unrepaired holds so quiet feeds do not spin the event loop).
    pub fn next_release_ns(&self) -> Option<u64> {
        self.feeds
            .values()
            .filter(|f| !f.awaiting_book)
            .filter_map(|f| f.hold_until_ns)
            .min()
    }

    /// Releases expired gap holds that have satisfied their book-repair requirement.
    pub fn release_expired_holds(
        &mut self,
        engine: &mut MarketDataEngine,
        now_ns: u64,
    ) -> bool {
        let mut changed = false;
        for (inst, entry) in &mut self.feeds {
            if entry.awaiting_book || entry.hold_until_ns.is_none_or(|until| now_ns < until) {
                continue;
            }
            entry.hold_until_ns = None;
            if engine.set_feed_gapped(inst, false) {
                info!(instrument = %inst, "Monte feed gap hold expired");
                changed = true;
            }
        }
        changed
    }
}

/// Temporal ordering of an off-chain envelope's packet timestamp relative to the highest
/// timestamp already observed in the current publisher session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PacketTimeOrder {
    New,
    RepeatedTimestamp,
    StrictlyOlder,
}

struct HeardFeed {
    last_heard_ns: u64,
    session: Option<String>,
    last_packet_ts_ns: Option<u64>,
    last_packet_order: PacketTimeOrder,
    limit_ns: u64,
    silent: bool,
}

/// Tracks per-feed silence durations, repeated synthetic minute-image timestamps, and strictly
/// older out-of-order off-chain snapshots, marking silent feeds stale in [`MarketDataEngine`].
pub struct FeedSilence {
    age_policy: FeedAgePolicy,
    per_instrument_limits_ns: BTreeMap<InstrumentId, u64>,
    feeds: BTreeMap<InstrumentId, HeardFeed>,
    out_of_order_drops: BTreeMap<InstrumentId, u64>,
}

impl FeedSilence {
    pub fn new(
        offchain_limit_ns: u64,
        per_instrument_secs: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        Self::with_age_policy(
            FeedAgePolicy::new(offchain_limit_ns, DEFAULT_FRESH_FEED_AGE_NS, BTreeMap::new()),
            per_instrument_secs,
        )
    }

    pub fn with_age_policy(
        age_policy: FeedAgePolicy,
        per_instrument_secs: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        let per_instrument_limits_ns = per_instrument_secs
            .iter()
            .filter_map(|(k, &secs)| {
                (secs.is_finite() && secs > 0.0)
                    .then_some((k.clone(), ((secs * 1e9).round() as u64).max(1)))
            })
            .collect();
        Self {
            age_policy,
            per_instrument_limits_ns,
            feeds: BTreeMap::new(),
            out_of_order_drops: BTreeMap::new(),
        }
    }

    #[inline]
    pub fn age_policy(&self) -> &FeedAgePolicy {
        &self.age_policy
    }

    pub fn limit_for(&self, inst: &InstrumentId) -> u64 {
        if let Some(&override_ns) = self.per_instrument_limits_ns.get(inst) {
            return override_ns;
        }
        let stale_ns = self.age_policy.stale_limit_ns(inst);
        if SourceExchange::from_instrument(inst).is_onchain() {
            ONCHAIN_SNAPSHOT_INTERVAL_NS.saturating_add(stale_ns)
        } else {
            stale_ns
        }
    }

    #[inline]
    pub fn last_packet_order(&self, inst: &InstrumentId) -> PacketTimeOrder {
        self.feeds
            .get(inst)
            .map_or(PacketTimeOrder::New, |f| f.last_packet_order)
    }

    #[inline]
    pub fn last_envelope_was_new(&self, inst: &InstrumentId) -> bool {
        self.last_packet_order(inst) == PacketTimeOrder::New
    }

    #[inline]
    pub fn last_envelope_was_strictly_older(&self, inst: &InstrumentId) -> bool {
        self.last_packet_order(inst) == PacketTimeOrder::StrictlyOlder
    }

    #[cfg(feature = "nats-market-data")]
    pub fn heard_envelope(
        &mut self,
        engine: &MarketDataEngine,
        env: &ParsedEnvelope,
        now_ns: u64,
    ) {
        let inst = &env.meta.instrument;
        let tracks_depth = tracks_depth_freshness(engine, inst);
        let without_depth = tracks_depth
            && !env
                .packet
                .as_ref()
                .is_some_and(|p| p.updates_book_for(inst));
        if env
            .packet
            .as_ref()
            .is_some_and(|p| is_unexpected_snapshot(p, engine))
        {
            if let Some(feed) = self.feeds.get_mut(inst) {
                feed.last_packet_order = PacketTimeOrder::New;
            }
            return;
        }
        let session = env.meta.publisher_session_id.as_deref();
        let is_recorder_snap = env.packet.as_ref().is_some_and(|p| {
            p.updates()
                .iter()
                .any(MarketDataUpdate::is_recorder_book_snapshot)
        });
        let packet_ts_ns = env
            .packet
            .as_ref()
            .filter(|_| !without_depth && !SourceExchange::from_instrument(inst).is_onchain())
            .map(MarketDataPacket::timestamp);
        self.heard_inner(
            engine,
            inst,
            session,
            packet_ts_ns,
            tracks_depth,
            without_depth,
            is_recorder_snap,
            now_ns,
        );
    }

    pub fn heard_direct(
        &mut self,
        engine: &MarketDataEngine,
        inst: &InstrumentId,
        packet: &MarketDataPacket,
        now_ns: u64,
    ) {
        let tracks_depth = tracks_depth_freshness(engine, inst);
        let without_depth = tracks_depth && !packet.updates_book_for(inst);
        if is_unexpected_snapshot(packet, engine) {
            if let Some(feed) = self.feeds.get_mut(inst) {
                feed.last_packet_order = PacketTimeOrder::New;
            }
            return;
        }
        let is_recorder_snap = packet
            .updates()
            .iter()
            .any(MarketDataUpdate::is_recorder_book_snapshot);
        let ts = (!without_depth && !SourceExchange::from_instrument(inst).is_onchain())
            .then_some(packet.timestamp());
        self.heard_inner(
            engine,
            inst,
            Some("direct"),
            ts,
            tracks_depth,
            without_depth,
            is_recorder_snap,
            now_ns,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn heard_inner(
        &mut self,
        engine: &MarketDataEngine,
        inst: &InstrumentId,
        session: Option<&str>,
        packet_ts_ns: Option<u64>,
        tracks_depth: bool,
        without_depth: bool,
        is_recorder_snap: bool,
        now_ns: u64,
    ) {
        if let Some(feed) = self.feeds.get_mut(inst) {
            if without_depth {
                feed.last_packet_order = PacketTimeOrder::New;
                return;
            }
            if feed.session.as_deref() != session {
                feed.session = session.map(str::to_owned);
                feed.last_packet_ts_ns = None;
            }
            let use_depth_time =
                tracks_depth && (feed.last_packet_ts_ns.is_none() || is_recorder_snap);
            if let Some(ts) = packet_ts_ns {
                if let Some(prev) = feed.last_packet_ts_ns {
                    match ts.cmp(&prev) {
                        Ordering::Less => {
                            feed.last_packet_order = PacketTimeOrder::StrictlyOlder;
                            return;
                        }
                        Ordering::Equal => {
                            feed.last_packet_order = PacketTimeOrder::RepeatedTimestamp;
                            return;
                        }
                        Ordering::Greater => {}
                    }
                }
                feed.last_packet_ts_ns = Some(ts);
            }
            feed.last_packet_order = PacketTimeOrder::New;
            feed.last_heard_ns = if use_depth_time {
                now_ns.min(packet_ts_ns.unwrap_or(now_ns))
            } else {
                now_ns
            };
            feed.silent = false;
            return;
        }
        if !engine.feeds.contains_key(inst) {
            return;
        }
        let limit_ns = self.limit_for(inst);
        let initial_heard_ns = packet_ts_ns.map_or(now_ns, |ts| now_ns.min(ts));
        self.feeds.insert(
            inst.clone(),
            HeardFeed {
                last_heard_ns: initial_heard_ns,
                session: session.map(str::to_owned),
                last_packet_ts_ns: packet_ts_ns,
                last_packet_order: PacketTimeOrder::New,
                limit_ns,
                silent: false,
            },
        );
    }

    /// Returns `false` when `packet` is a strictly older non-empty, non-recorder `BookSnapshot`
    /// arriving for an already-seeded off-chain feed within the same publisher session, preventing
    /// stale snapshots from overwriting a newer live book.
    pub fn check_packet_order(&mut self, packet: &MarketDataPacket, feed_is_seeded: bool) -> bool {
        if !feed_is_seeded {
            return true;
        }
        let inst = packet.instrument();
        let is_non_empty_non_recorder_snapshot = !packet.updates().is_empty()
            && packet.updates().iter().all(|u| {
                u.as_book_snapshot()
                    .is_some_and(|s| !s.bids.is_empty() || !s.asks.is_empty())
                    && !u.is_recorder_book_snapshot()
            });
        if self.last_envelope_was_strictly_older(inst) && is_non_empty_non_recorder_snapshot {
            let count = self.out_of_order_drops.entry(inst.clone()).or_default();
            *count += 1;
            let count = *count;
            if count.is_power_of_two() {
                let last_ts = self
                    .feeds
                    .get(inst)
                    .and_then(|f| f.last_packet_ts_ns)
                    .unwrap_or(0);
                warn!(
                    instrument = %inst,
                    packet_ts_ns = packet.timestamp(),
                    last_packet_ts_ns = last_ts,
                    count,
                    "dropped out-of-order off-chain book snapshot older than live book"
                );
            }
            return false;
        }
        true
    }

    pub fn next_check_ns(&self) -> Option<u64> {
        self.feeds
            .values()
            .filter(|f| !f.silent)
            .map(|f| f.last_heard_ns.saturating_add(f.limit_ns).saturating_add(1))
            .min()
    }

    pub fn hold_silent(&mut self, engine: &mut MarketDataEngine, now_ns: u64) -> bool {
        let mut changed = false;
        for (inst, feed) in &mut self.feeds {
            let silence_ns = now_ns.saturating_sub(feed.last_heard_ns);
            if feed.silent || silence_ns <= feed.limit_ns {
                continue;
            }
            feed.silent = true;
            if engine.set_feed_stale(inst, true) {
                warn!(
                    instrument = %inst,
                    silence_secs = silence_ns as f64 / 1e9,
                    limit_secs = feed.limit_ns as f64 / 1e9,
                    "Monte feed silent past limit; marking stale and invalidating dependent valuations"
                );
                changed = true;
            }
        }
        changed
    }
}

pub fn is_unexpected_snapshot(packet: &MarketDataPacket, engine: &MarketDataEngine) -> bool {
    let Some(first) = packet.updates().first() else {
        return false;
    };
    first.as_book_snapshot().is_some()
        && !first.is_recorder_book_snapshot()
        && SourceExchange::instrument_is_order_by_order(first.instrument())
        && engine.feed_is_seeded_order_by_order(first.instrument())
}

pub fn update_feed_age(
    engine: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    meta_event_ts_ns: Option<u64>,
    now_ns: u64,
    stale_age_ns: u64,
    fresh_age_ns: u64,
) -> bool {
    let policy = FeedAgePolicy::new(stale_age_ns, fresh_age_ns, BTreeMap::new());
    update_feed_age_with_policy(engine, packet, meta_event_ts_ns, now_ns, &policy)
}

pub fn update_feed_age_with_policy(
    engine: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    meta_event_ts_ns: Option<u64>,
    now_ns: u64,
    policy: &FeedAgePolicy,
) -> bool {
    let inst = packet.instrument().clone();
    let block_ns = SourceExchange::from_instrument(&inst)
        .is_onchain()
        .then_some(meta_event_ts_ns)
        .flatten();
    let age_ns = now_ns.saturating_sub(block_ns.unwrap_or(packet.timestamp()));
    let (stale_limit_ns, fresh_limit_ns) = policy.stale_and_fresh_limits_ns(&inst);
    let stale = if engine.feed_is_stale(&inst) {
        if tracks_depth_freshness(engine, &inst) && !packet.updates_book_for(&inst) {
            return false;
        }
        age_ns >= fresh_limit_ns
    } else {
        age_ns > stale_limit_ns
    };
    if engine.set_feed_stale(&inst, stale) {
        if stale {
            warn!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
                limit_secs = stale_limit_ns as f64 / 1e9,
                "Monte feed data arrived stale; invalidating dependent valuations until fresh"
            );
        } else {
            info!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
                limit_secs = fresh_limit_ns as f64 / 1e9,
                "Monte feed fresh again"
            );
        }
        true
    } else {
        false
    }
}

pub fn without_seeded_recorder_snapshots(
    packet: MarketDataPacket,
    engine: &MarketDataEngine,
    sequences: &mut FeedSequences,
) -> Option<MarketDataPacket> {
    let needs_check = |u: &MarketDataUpdate| {
        u.is_recorder_book_snapshot()
            || (u.as_book_snapshot().is_some()
                && (SourceExchange::instrument_is_order_by_order(u.instrument())
                    || (!sequences.reseeding.is_empty()
                        && sequences.reseeding.contains(u.instrument()))))
    };
    if !packet.updates().iter().any(needs_check) {
        return Some(packet);
    }
    let mut reseeded = Vec::new();
    let mut kept = Vec::with_capacity(packet.updates().len());
    for update in packet.into_updates() {
        if update.is_recorder_book_snapshot() {
            let inst = update.instrument();
            if sequences.reseeding.contains(inst) {
                reseeded.push(inst.clone());
            } else if engine.feed_is_valid(inst) {
                continue;
            }
        } else if let Some(snapshot) = update.as_book_snapshot() {
            let inst = update.instrument();
            if engine.feed_is_seeded_order_by_order(inst) {
                let count = sequences
                    .unexpected_snapshots
                    .entry(inst.clone())
                    .or_default();
                *count += 1;
                let count = *count;
                if count.is_power_of_two() {
                    warn!(
                        instrument = %inst,
                        count,
                        "dropped unexpected venue book snapshot on seeded order-by-order feed"
                    );
                }
                continue;
            }
            if !SourceExchange::instrument_is_order_by_order(inst)
                && (!snapshot.bids.is_empty() || !snapshot.asks.is_empty())
                && sequences.reseeding.contains(inst)
            {
                reseeded.push(inst.clone());
            }
        }
        kept.push(update);
    }
    for inst in reseeded {
        sequences.reseeding.remove(&inst);
    }
    (!kept.is_empty()).then(|| MarketDataPacket::new(kept))
}

/// Output of [`prepare_packet`].
pub struct PreparedPacket {
    pub packet: Option<MarketDataPacket>,
    pub validity_changed: bool,
}

/// Runs Monte v0.4's unified live packet-preparation pipeline in exact order:
/// 1. Drop strictly older non-empty, non-recorder off-chain `BookSnapshot`s on seeded feeds.
/// 2. Evaluate arriving-data age / staleness hysteresis (unless explicitly overridden or skipped).
/// 3. Filter seeded recorder snapshots and unexpected venue snapshots (plus `KrakenFutures`
///    trade-first restart protection).
/// 4. Note accepted in-order packets for post-gap book-repair satisfaction (unless skipped by
///    deferred full decoding, which calls `note_packet_for_sequence` on the full packet).
#[allow(clippy::too_many_arguments)]
pub fn prepare_packet(
    engine: &mut MarketDataEngine,
    packet: MarketDataPacket,
    meta_event_ts_ns: Option<u64>,
    stale_override: Option<bool>,
    now_ns: u64,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
    seq_ctx: Option<(&InstrumentId, Option<&str>, Option<u64>)>,
    defer_gap_note: bool,
) -> PreparedPacket {
    let inst = packet.instrument().clone();
    let feed_is_seeded = engine.feeds.get(&inst).is_some_and(|f| f.is_valid());
    if !silence.check_packet_order(&packet, feed_is_seeded) {
        return PreparedPacket {
            packet: None,
            validity_changed: false,
        };
    }

    let mut validity_changed = match stale_override {
        Some(stale) => engine.set_feed_stale(&inst, stale),
        None => {
            let skip_age =
                !silence.last_envelope_was_new(&inst) || is_unexpected_snapshot(&packet, engine);
            if skip_age {
                false
            } else {
                update_feed_age_with_policy(
                    engine,
                    &packet,
                    meta_event_ts_ns,
                    now_ns,
                    silence.age_policy(),
                )
            }
        }
    };

    let restarting_kraken_futures = !sequences.reseeding.is_empty()
        && sequences.reseeding.contains(&inst)
        && SourceExchange::from_instrument(&inst) == SourceExchange::KrakenFutures;
    let packet = without_seeded_recorder_snapshots(packet, engine, sequences);
    if restarting_kraken_futures
        && sequences
            .feeds
            .get(&inst)
            .is_none_or(|feed| feed.hold_until_ns.is_none())
    {
        validity_changed |= engine.set_feed_gapped(&inst, sequences.reseeding.contains(&inst));
    }

    if !defer_gap_note
        && let (Some(kept), Some((env_inst, session, seq))) = (&packet, seq_ctx)
        && !silence.last_envelope_was_strictly_older(kept.instrument())
    {
        sequences.note_packet_for_sequence(kept, env_inst, session, seq);
    }

    PreparedPacket {
        packet,
        validity_changed,
    }
}
