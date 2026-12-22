//! Live feed validity guards matching Monte's runtime rules:
//! publisher sequence gaps, session reseeding, silence timeouts, and packet age staleness.

use monte_core::InstrumentId;
use monte_engine::{MarketDataEngine, MarketDataPacket, MarketDataUpdate, SourceExchange};
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use std::collections::{BTreeMap, BTreeSet};
use tracing::{info, warn};

/// Default hold duration after a publisher sequence gap (10s, configurable via `[runtime].feed_gap_hold_ms`).
pub const DEFAULT_FEED_GAP_HOLD_NS: u64 = 10_000_000_000;
/// On-chain recorders publish whole-book snapshots every minute, so silence allowance adds 60s.
pub const ONCHAIN_SNAPSHOT_INTERVAL_NS: u64 = 60_000_000_000;

/// Tracks publisher sequence numbers, session restarts, and gap holds across feeds.
pub struct FeedSequences {
    gap_hold_ns: u64,
    feeds: BTreeMap<InstrumentId, FeedSequence>,
    /// Instruments waiting for a fresh recorder book snapshot after reconnect or session restart.
    pub reseeding: BTreeSet<InstrumentId>,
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
}

impl FeedSequences {
    pub fn with_gap_hold_ns(gap_hold_ns: u64) -> Self {
        Self {
            gap_hold_ns,
            feeds: BTreeMap::new(),
            reseeding: BTreeSet::new(),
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
                    entry.last_sequence = seq;
                    self.reseeding.insert(inst.clone());
                } else if seq > last_seq {
                    entry.last_sequence = seq;
                }
                let missing = if restarted {
                    seq
                } else if seq <= last_seq {
                    return false;
                } else {
                    seq - last_seq - 1
                };
                if missing == 0 {
                    if restarted {
                        warn!(
                            instrument = %inst,
                            "Monte feed publisher session changed at seq 0; reseeding book"
                        );
                    }
                    return false;
                }
                entry.hold_until_ns = Some(now_ns.saturating_add(self.gap_hold_ns));
                let changed = engine.set_feed_gapped(inst, true);
                warn!(
                    instrument = %inst,
                    restarted,
                    missing,
                    seq,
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

    pub fn next_release_ns(&self) -> Option<u64> {
        self.feeds.values().filter_map(|f| f.hold_until_ns).min()
    }

    pub fn release_expired_holds(
        &mut self,
        engine: &mut MarketDataEngine,
        now_ns: u64,
    ) -> bool {
        let mut changed = false;
        for (inst, entry) in &mut self.feeds {
            if let Some(until) = entry.hold_until_ns
                && now_ns >= until
            {
                entry.hold_until_ns = None;
                if engine.set_feed_gapped(inst, false) {
                    info!(instrument = %inst, "Monte feed gap hold expired");
                    changed = true;
                }
            }
        }
        changed
    }
}

struct HeardFeed {
    last_heard_ns: u64,
    session: Option<String>,
    last_packet_ts_ns: Option<u64>,
    last_envelope_was_new: bool,
    limit_ns: u64,
    silent: bool,
}

/// Tracks per-feed silence durations and marks silent feeds stale in [`MarketDataEngine`].
pub struct FeedSilence {
    offchain_limit_ns: u64,
    per_instrument_limits_ns: BTreeMap<InstrumentId, u64>,
    feeds: BTreeMap<InstrumentId, HeardFeed>,
}

impl FeedSilence {
    pub fn new(
        offchain_limit_ns: u64,
        per_instrument_secs: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        let per_instrument_limits_ns = per_instrument_secs
            .iter()
            .filter_map(|(k, &secs)| {
                (secs.is_finite() && secs > 0.0).then_some((k.clone(), (secs * 1e9) as u64))
            })
            .collect();
        Self {
            offchain_limit_ns,
            per_instrument_limits_ns,
            feeds: BTreeMap::new(),
        }
    }

    fn limit_for(&self, inst: &InstrumentId) -> u64 {
        if let Some(&override_ns) = self.per_instrument_limits_ns.get(inst) {
            return override_ns;
        }
        if SourceExchange::from_instrument(inst).is_onchain() {
            ONCHAIN_SNAPSHOT_INTERVAL_NS.saturating_add(self.offchain_limit_ns)
        } else {
            self.offchain_limit_ns
        }
    }

    pub fn last_envelope_was_new(&self, inst: &InstrumentId) -> bool {
        self.feeds.get(inst).is_none_or(|f| f.last_envelope_was_new)
    }

    #[cfg(feature = "nats-market-data")]
    pub fn heard_envelope(
        &mut self,
        engine: &MarketDataEngine,
        env: &ParsedEnvelope,
        now_ns: u64,
    ) {
        let inst = &env.meta.instrument;
        let session = env.meta.publisher_session_id.as_deref();
        let packet_ts_ns = env
            .packet
            .as_ref()
            .filter(|_| !SourceExchange::from_instrument(inst).is_onchain())
            .map(MarketDataPacket::timestamp);
        self.heard_inner(engine, inst, session, packet_ts_ns, now_ns);
    }

    pub fn heard_direct(
        &mut self,
        engine: &MarketDataEngine,
        inst: &InstrumentId,
        packet_ts_ns: u64,
        now_ns: u64,
    ) {
        let ts = (!SourceExchange::from_instrument(inst).is_onchain()).then_some(packet_ts_ns);
        self.heard_inner(engine, inst, Some("direct"), ts, now_ns);
    }

    fn heard_inner(
        &mut self,
        engine: &MarketDataEngine,
        inst: &InstrumentId,
        session: Option<&str>,
        packet_ts_ns: Option<u64>,
        now_ns: u64,
    ) {
        if let Some(feed) = self.feeds.get_mut(inst) {
            if feed.session.as_deref() != session {
                feed.session = session.map(str::to_owned);
                feed.last_packet_ts_ns = None;
            }
            if let Some(ts) = packet_ts_ns {
                if feed.last_packet_ts_ns.is_some_and(|prev| ts <= prev) {
                    feed.last_envelope_was_new = false;
                    return;
                }
                feed.last_packet_ts_ns = Some(ts);
            }
            feed.last_envelope_was_new = true;
            feed.last_heard_ns = now_ns;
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
                last_envelope_was_new: true,
                limit_ns,
                silent: false,
            },
        );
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
    let inst = packet.instrument().clone();
    let block_ns = SourceExchange::from_instrument(&inst)
        .is_onchain()
        .then_some(meta_event_ts_ns)
        .flatten();
    let age_ns = now_ns.saturating_sub(block_ns.unwrap_or(packet.timestamp()));
    let stale = if engine.feed_is_stale(&inst) {
        age_ns >= fresh_age_ns
    } else {
        age_ns > stale_age_ns
    };
    if engine.set_feed_stale(&inst, stale) {
        if stale {
            warn!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
                "Monte feed data arrived stale; invalidating dependent valuations until fresh"
            );
        } else {
            info!(
                instrument = %inst,
                age_secs = age_ns as f64 / 1e9,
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
                && SourceExchange::instrument_is_order_by_order(u.instrument()))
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
        } else if update.as_book_snapshot().is_some()
            && engine.feed_is_seeded_order_by_order(update.instrument())
        {
            continue;
        }
        kept.push(update);
    }
    for inst in reseeded {
        sequences.reseeding.remove(&inst);
    }
    (!kept.is_empty()).then(|| MarketDataPacket::new(kept))
}
