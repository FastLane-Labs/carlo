//! Thin `tracing` adapter over [`monte_engine::live_feed_health`] so Carlo's in-process
//! Monte runner uses Monte's canonical feed-health state machine directly:
//! per-feed staleness & unified recovery hysteresis, silence timeouts,
//! strictly-older off-chain out-of-order snapshot rejection, publisher sequence
//! gap holds requiring post-gap book repair, session reseeding, and recorder
//! snapshot filtering.

use monte_core::InstrumentId;
use monte_engine::live_feed_health::{
    self, FeedAgeChange, PrepareDeferredOutcome, PreparePacketOutcome, SequenceEvent,
    session_clause,
};
use monte_engine::{MarketDataEngine, MarketDataPacket};
#[cfg(feature = "nats-market-data")]
use monte_market_data::live_consume::{EnvelopeMeta, ParsedEnvelope};
use std::collections::BTreeMap;
use tracing::{info, warn};

pub use monte_engine::live_feed_health::{
    DEFAULT_FEED_GAP_HOLD_NS, DeferredPacketToken,
    FRESH_FEED_AGE_NS as DEFAULT_FRESH_FEED_AGE_NS, FeedAgePolicy, FeedEnvelopeRef,
    ONCHAIN_SNAPSHOT_INTERVAL_NS, PacketTimeOrder, is_unexpected_snapshot,
};

/// Tracks publisher sequence numbers, session restarts, and gap holds across feeds,
/// delegating all state transitions to [`monte_engine::live_feed_health::FeedSequences`].
pub struct FeedSequences {
    gap_hold_ns: u64,
    inner: live_feed_health::FeedSequences,
}

impl Default for FeedSequences {
    fn default() -> Self {
        Self::with_gap_hold_ns(DEFAULT_FEED_GAP_HOLD_NS)
    }
}

impl FeedSequences {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_gap_hold_ns(gap_hold_ns: u64) -> Self {
        Self {
            gap_hold_ns: gap_hold_ns.max(1),
            inner: live_feed_health::FeedSequences::default(),
        }
    }

    pub fn inner(&self) -> &live_feed_health::FeedSequences {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut live_feed_health::FeedSequences {
        &mut self.inner
    }

    #[cfg(feature = "nats-market-data")]
    pub fn observe(
        &mut self,
        engine: &mut MarketDataEngine,
        meta: &EnvelopeMeta,
        now_ns: u64,
    ) -> bool {
        self.observe_ref(engine, meta.as_feed_health_ref(), now_ns)
    }

    /// Transport-agnostic sequence-gap observer usable by direct non-NATS feeds and tests.
    pub fn observe_sequence(
        &mut self,
        engine: &mut MarketDataEngine,
        inst: &InstrumentId,
        session: Option<&str>,
        seq: u64,
        now_ns: u64,
    ) -> bool {
        self.observe_ref(
            engine,
            FeedEnvelopeRef {
                instrument: inst,
                publisher_sequence: Some(seq),
                publisher_session_id: session,
                event_ts_ns: None,
            },
            now_ns,
        )
    }

    fn observe_ref(
        &mut self,
        engine: &mut MarketDataEngine,
        meta: FeedEnvelopeRef<'_>,
        now_ns: u64,
    ) -> bool {
        let Some(event) = self.inner.observe(engine, meta, now_ns, self.gap_hold_ns) else {
            return false;
        };
        match event {
            SequenceEvent::SessionChanged {
                instrument,
                previous_session,
                session,
            } => {
                info!(
                    instrument = %instrument,
                    prev_session = ?previous_session,
                    new_session = ?session,
                    "Monte publisher session changed; reseeding feed on next snapshot"
                );
                false
            }
            SequenceEvent::Gap {
                instrument,
                missing,
                from_sequence,
                sequence,
                session,
                hold_ns,
                validity_changed,
            } => {
                warn!(
                    instrument = %instrument,
                    missing,
                    from_sequence = ?from_sequence,
                    sequence,
                    session = %session_clause(session.as_deref()),
                    hold_secs = hold_ns as f64 / 1e9,
                    "Monte feed sequence gap detected; holding feed invalid until book repairs and hold expires"
                );
                validity_changed
            }
        }
    }

    /// Notes an accepted in-order packet toward satisfying a post-gap book-repair hold.
    pub fn note_packet_for_sequence(
        &mut self,
        packet: &MarketDataPacket,
        inst: &InstrumentId,
        session: Option<&str>,
        seq: Option<u64>,
    ) {
        self.inner.note_packet(
            packet,
            FeedEnvelopeRef {
                instrument: inst,
                publisher_sequence: seq,
                publisher_session_id: session,
                event_ts_ns: None,
            },
        );
    }

    /// Earliest hold expiry deadline across feeds whose book-repair requirement is satisfied.
    pub fn next_release_ns(&self) -> Option<u64> {
        self.inner.next_hold_expiry_ns()
    }

    /// Returns whether `inst` is waiting for a new publisher session's first snapshot.
    pub fn is_reseeding(&self, inst: &InstrumentId) -> bool {
        self.inner.reseeding().contains(inst)
    }

    /// Marks every supplied instrument as requiring a fresh snapshot after reconnect.
    pub fn on_reconnect(&mut self, instruments: &[InstrumentId]) {
        for inst in instruments {
            self.inner.mark_reseeding(inst.clone());
        }
    }

    /// Marks every currently known engine feed as requiring a fresh snapshot after reconnect.
    pub fn mark_reseeding_all(&mut self, engine: &MarketDataEngine) {
        for inst in engine.feeds.keys() {
            self.inner.mark_reseeding(inst.clone());
        }
    }

    /// Releases expired gap holds whose book-repair requirement is satisfied.
    /// Returns `true` if any feed transitioned back from gapped -> clear.
    pub fn release_expired_holds(&mut self, engine: &mut MarketDataEngine, now_ns: u64) -> bool {
        let released = self.inner.release_expired(engine, now_ns, self.gap_hold_ns);
        for entry in &released {
            info!(
                instrument = %entry.instrument,
                hold_secs = entry.hold_ns as f64 / 1e9,
                "Monte feed gap hold expired"
            );
        }
        !released.is_empty()
    }
}

/// Tracks per-feed silence deadlines and off-chain packet timestamp ordering,
/// delegating all state transitions to [`monte_engine::live_feed_health::FeedSilence`].
pub struct FeedSilence {
    inner: live_feed_health::FeedSilence,
}

impl FeedSilence {
    pub fn new(offchain_limit_ns: u64, per_instrument_secs: &BTreeMap<InstrumentId, f64>) -> Self {
        Self::with_age_policy(
            FeedAgePolicy::with_fresh_age_ns(
                offchain_limit_ns,
                DEFAULT_FRESH_FEED_AGE_NS,
                BTreeMap::new(),
            ),
            per_instrument_secs,
        )
    }

    pub fn with_age_policy(
        age_policy: FeedAgePolicy,
        per_instrument_secs: &BTreeMap<InstrumentId, f64>,
    ) -> Self {
        Self {
            inner: live_feed_health::FeedSilence::from_seconds(age_policy, per_instrument_secs),
        }
    }

    pub fn inner(&self) -> &live_feed_health::FeedSilence {
        &self.inner
    }

    pub fn inner_mut(&mut self) -> &mut live_feed_health::FeedSilence {
        &mut self.inner
    }

    #[inline]
    pub fn last_packet_order(&self, inst: &InstrumentId) -> PacketTimeOrder {
        self.inner.last_packet_order(inst)
    }

    #[inline]
    pub fn last_envelope_was_new(&self, inst: &InstrumentId) -> bool {
        self.inner.last_envelope_was_new(inst)
    }

    #[inline]
    pub fn last_envelope_was_strictly_older(&self, inst: &InstrumentId) -> bool {
        self.inner.last_envelope_was_strictly_older(inst)
    }

    pub fn heard_direct(
        &mut self,
        engine: &MarketDataEngine,
        inst: &InstrumentId,
        packet: &MarketDataPacket,
        now_ns: u64,
    ) {
        self.inner.heard_direct(engine, inst, packet, now_ns);
    }

    #[cfg(feature = "nats-market-data")]
    pub fn heard_envelope(
        &mut self,
        engine: &MarketDataEngine,
        env: &ParsedEnvelope,
        now_ns: u64,
    ) {
        self.inner
            .heard_envelope(engine, env.as_feed_health_ref(), env.packet.as_ref(), now_ns);
    }

    /// Maximum time `inst` may go without a fresh envelope before being marked stale.
    #[inline]
    pub fn limit_for(&self, inst: &InstrumentId) -> u64 {
        self.inner.limit_ns(inst)
    }

    /// Earliest deadline at which any live feed exceeds its silence limit.
    pub fn next_check_ns(&self) -> Option<u64> {
        self.inner.next_check_ns()
    }

    /// Marks every feed silent past its configured limit as stale.
    /// Returns `true` if any feed transitioned to stale.
    pub fn hold_silent(&mut self, engine: &mut MarketDataEngine, now_ns: u64) -> bool {
        let holds = self.inner.hold_silent(engine, now_ns);
        for hold in &holds {
            warn!(
                instrument = %hold.instrument,
                silence_secs = hold.silence_ns as f64 / 1e9,
                limit_secs = hold.limit_ns as f64 / 1e9,
                "Monte feed silent past limit; marking stale and invalidating dependent valuations"
            );
        }
        !holds.is_empty()
    }
}

pub fn update_feed_age(
    engine: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    meta_event_ts_ns: Option<u64>,
    now_ns: u64,
    stale_age_ns: u64,
    fresh_age_ns: u64,
) -> bool {
    let policy = FeedAgePolicy::with_fresh_age_ns(stale_age_ns, fresh_age_ns, BTreeMap::new());
    update_feed_age_with_policy(engine, packet, meta_event_ts_ns, now_ns, &policy)
}

pub fn update_feed_age_with_policy(
    engine: &mut MarketDataEngine,
    packet: &MarketDataPacket,
    meta_event_ts_ns: Option<u64>,
    now_ns: u64,
    policy: &FeedAgePolicy,
) -> bool {
    let meta = FeedEnvelopeRef {
        instrument: packet.instrument(),
        publisher_sequence: None,
        publisher_session_id: None,
        event_ts_ns: meta_event_ts_ns,
    };
    log_age_change(live_feed_health::update_feed_age(
        engine,
        packet,
        Some(meta),
        now_ns,
        policy,
    ))
}

pub fn without_seeded_recorder_snapshots(
    packet: MarketDataPacket,
    engine: &MarketDataEngine,
    sequences: &mut FeedSequences,
) -> Option<MarketDataPacket> {
    let (kept, drops) =
        live_feed_health::without_seeded_recorder_snapshots(packet, engine, &mut sequences.inner);
    for drop in drops {
        warn!(
            instrument = %drop.instrument,
            count = drop.count,
            "dropped unexpected venue book snapshot on seeded order-by-order feed"
        );
    }
    kept
}

/// Output of [`prepare_packet`].
pub struct PreparedPacket {
    pub packet: Option<MarketDataPacket>,
    pub validity_changed: bool,
}

/// Output of [`prepare_deferred_preview`].
pub struct PreparedDeferred {
    pub token: Option<DeferredPacketToken>,
    pub validity_changed: bool,
}

/// Runs [`monte_engine::live_feed_health::prepare_packet_with_stale_override`] and logs any
/// staleness, out-of-order, or unexpected-snapshot transitions via `tracing`.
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
) -> PreparedPacket {
    let owned_inst = (seq_ctx.is_none() && meta_event_ts_ns.is_some())
        .then(|| packet.instrument().clone());
    let env_ref = match seq_ctx {
        Some((instrument, session, seq)) => Some(FeedEnvelopeRef {
            instrument,
            publisher_sequence: seq,
            publisher_session_id: session,
            event_ts_ns: meta_event_ts_ns,
        }),
        None => owned_inst.as_ref().map(|instrument| FeedEnvelopeRef {
            instrument,
            publisher_sequence: None,
            publisher_session_id: None,
            event_ts_ns: meta_event_ts_ns,
        }),
    };
    match live_feed_health::prepare_packet_with_stale_override(
        engine,
        packet,
        env_ref,
        stale_override,
        now_ns,
        &mut sequences.inner,
        &mut silence.inner,
    ) {
        PreparePacketOutcome::DroppedOutOfOrder(report) => {
            if let Some(drop) = report {
                warn!(
                    instrument = %drop.instrument,
                    packet_ts_ns = drop.packet_ts_ns,
                    last_packet_ts_ns = drop.last_packet_ts_ns,
                    count = drop.count,
                    "dropped strictly older out-of-order off-chain book snapshot"
                );
            }
            PreparedPacket {
                packet: None,
                validity_changed: false,
            }
        }
        PreparePacketOutcome::Processed {
            packet,
            age_change,
            unexpected_snapshots,
        } => {
            let validity_changed = log_age_change(age_change);
            for drop in unexpected_snapshots {
                warn!(
                    instrument = %drop.instrument,
                    count = drop.count,
                    "dropped unexpected venue book snapshot on seeded order-by-order feed"
                );
            }
            PreparedPacket {
                packet,
                validity_changed,
            }
        }
    }
}

/// Phase 1 of deferred snapshot decoding via
/// [`monte_engine::live_feed_health::prepare_deferred_preview`]. Returns `token: Some(_)` only
/// when the preview requires full decoding, without clearing reseeding, restart-gap, or
/// book-repair holds before the decoded payload is committed.
pub fn prepare_deferred_preview(
    engine: &mut MarketDataEngine,
    preview: &MarketDataPacket,
    env_ref: Option<FeedEnvelopeRef<'_>>,
    now_ns: u64,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> PreparedDeferred {
    match live_feed_health::prepare_deferred_preview(
        engine,
        preview,
        env_ref,
        None,
        now_ns,
        &mut sequences.inner,
        &mut silence.inner,
    ) {
        PrepareDeferredOutcome::DroppedOutOfOrder(report) => {
            if let Some(drop) = report {
                warn!(
                    instrument = %drop.instrument,
                    packet_ts_ns = drop.packet_ts_ns,
                    last_packet_ts_ns = drop.last_packet_ts_ns,
                    count = drop.count,
                    "dropped strictly older out-of-order off-chain book snapshot"
                );
            }
            PreparedDeferred {
                token: None,
                validity_changed: false,
            }
        }
        PrepareDeferredOutcome::Skip {
            age_change,
            unexpected_snapshots,
        } => {
            let validity_changed = log_age_change(age_change);
            for drop in unexpected_snapshots {
                warn!(
                    instrument = %drop.instrument,
                    count = drop.count,
                    "dropped unexpected venue book snapshot on seeded order-by-order feed"
                );
            }
            PreparedDeferred {
                token: None,
                validity_changed,
            }
        }
        PrepareDeferredOutcome::DecodeNeeded { token, age_change } => PreparedDeferred {
            token: Some(token),
            validity_changed: log_age_change(age_change),
        },
    }
}

/// Phase 2 of deferred snapshot decoding via
/// [`monte_engine::live_feed_health::complete_deferred_packet`]. Commits deferred stale recovery,
/// snapshot filtering, publisher-restart reseeding/gap release, and strictly-older-guarded
/// post-gap book-repair accounting on the fully decoded packet.
pub fn complete_deferred_packet(
    engine: &mut MarketDataEngine,
    packet: MarketDataPacket,
    env_ref: Option<FeedEnvelopeRef<'_>>,
    token: DeferredPacketToken,
    sequences: &mut FeedSequences,
    silence: &mut FeedSilence,
) -> PreparedPacket {
    let completed = live_feed_health::complete_deferred_packet(
        engine,
        packet,
        env_ref,
        token,
        &mut sequences.inner,
        &mut silence.inner,
    );
    let validity_changed = log_age_change(completed.age_change);
    for drop in completed.unexpected_snapshots {
        warn!(
            instrument = %drop.instrument,
            count = drop.count,
            "dropped unexpected venue book snapshot on seeded order-by-order feed"
        );
    }
    PreparedPacket {
        packet: completed.packet,
        validity_changed,
    }
}

/// Phase 2 of deferred snapshot decoding when full decoding fails: treats the already-observed
/// sequence as a lost message via [`monte_engine::live_feed_health::fail_deferred_packet`],
/// holding the feed gapped until a later book update repairs it and the hold expires.
pub fn fail_deferred_packet(
    engine: &mut MarketDataEngine,
    env_ref: Option<FeedEnvelopeRef<'_>>,
    token: DeferredPacketToken,
    now_ns: u64,
    sequences: &mut FeedSequences,
) -> bool {
    let newly_gapped = live_feed_health::fail_deferred_packet(
        engine,
        env_ref,
        token,
        now_ns,
        sequences.gap_hold_ns,
        &mut sequences.inner,
    );
    if newly_gapped && let Some(meta) = env_ref {
        warn!(
            instrument = %meta.instrument,
            sequence = ?meta.publisher_sequence,
            session = %session_clause(meta.publisher_session_id),
            hold_secs = sequences.gap_hold_ns as f64 / 1e9,
            "deferred full decode failed; holding Monte feed gapped until repaired"
        );
    }
    newly_gapped
}

fn log_age_change(change: Option<FeedAgeChange>) -> bool {
    match change {
        Some(FeedAgeChange::Stale {
            instrument,
            age_ns,
            stale_limit_ns,
        }) => {
            warn!(
                instrument = %instrument,
                age_secs = age_ns as f64 / 1e9,
                limit_secs = stale_limit_ns as f64 / 1e9,
                "Monte feed data arrived stale; invalidating dependent valuations until fresh"
            );
            true
        }
        Some(FeedAgeChange::Fresh {
            instrument,
            age_ns,
            fresh_limit_ns,
        }) => {
            info!(
                instrument = %instrument,
                age_secs = age_ns as f64 / 1e9,
                limit_secs = fresh_limit_ns as f64 / 1e9,
                "Monte feed fresh again"
            );
            true
        }
        None => false,
    }
}
