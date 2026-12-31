//! Canonical vs. in-flight publication sequence tracker and configurable per-lane backoff.
//!
//! Single-owner (lives inside `WorldState` with zero locks) and accepts explicit `now: Instant`
//! for 100% deterministic offline replay.

use carlo_core::chain_feed::ChainTxInclusion;
use carlo_core::config::RuntimeTuningConfig;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{next_price_sequence, sequence_advances, sequence_at_or_beyond};
use std::time::{Duration, Instant};

pub const LANE_PRICES: u8 = 1;
pub const LANE_RISK: u8 = 2;
pub const LANE_WRAPPERS: u8 = 4;

#[derive(Clone, Debug)]
pub struct PendingPriceTx {
    pub dispatch_id: u64,
    pub tx_hash: Option<[u8; 32]>,
    pub sender: [u8; 20],
    pub nonce: u64,
    pub sequence: u16,
    pub registry_generation: u32,
    pub valid_until_block: u64,
    pub submitted_block: u64,
    pub sides_mask: u64,
    pub prices_usd: Vec<f64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConfirmedRiskMeta {
    pub shorts_rev: Option<u64>,
    pub clears_capital_refresh: bool,
}

#[derive(Clone, Debug)]
pub struct PendingLaneTx {
    pub dispatch_id: u64,
    pub tx_hash: Option<[u8; 32]>,
    pub sender: [u8; 20],
    pub nonce: u64,
    pub sequence: u32,
    pub registry_generation: u32,
    pub submitted_at: Instant,
    pub risk_meta: Option<ConfirmedRiskMeta>,
}

#[derive(Clone, Debug, Default)]
pub struct LaneBackoff {
    pub consecutive_failures: u32,
    pub next_retry_at: Option<Instant>,
}

impl LaneBackoff {
    #[inline]
    pub fn is_active(&self, now: Instant) -> bool {
        self.next_retry_at.is_some_and(|t| now < t)
    }

    pub fn record_failure(&mut self, now: Instant, base_ms: u64, max_ms: u64) {
        if base_ms == 0 || max_ms == 0 {
            return;
        }
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let shift = (self.consecutive_failures.saturating_sub(1)).min(6);
        let delay_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);
        self.next_retry_at = Some(now + Duration::from_millis(delay_ms));
    }

    pub fn reset(&mut self) {
        self.consecutive_failures = 0;
        self.next_retry_at = None;
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ConfirmedLaneUpdates {
    pub risk: Option<(u32, Option<ConfirmedRiskMeta>)>,
    pub wrapper_seq: Option<u32>,
}

#[derive(Debug)]
pub struct PublicationTracker {
    pub pending_prices: Vec<PendingPriceTx>,
    pub pending_risk: Option<PendingLaneTx>,
    pub pending_wrapper: Option<PendingLaneTx>,
    pub last_seen_gen: u32,
    pub highest_applied_price_seq: u16,
    /// Highest Lane-1 `pushPrices` sequence ever issued by this process for `last_seen_gen`
    /// (covering standalone `pushPrices`, bundled `executeTakerWithPrices`, and restored in-flight
    /// dispatches). Used by safe Maker shutdown to guarantee no older in-flight tx can land later.
    pub highest_issued_price_seq: u16,
    pub price_backoff: LaneBackoff,
    pub risk_backoff: LaneBackoff,
    pub wrapper_backoff: LaneBackoff,
    pub last_risk_shorts_rev: u64,
    pub pending_capital_risk_refresh: bool,
    pub last_hedge_risk_attempt: Option<Instant>,
    pub last_risk_push_at: Option<Instant>,
    price_backoff_base_ms: u64,
    price_backoff_max_ms: u64,
    lane_backoff_base_ms: u64,
    lane_backoff_max_ms: u64,
}

impl Default for PublicationTracker {
    fn default() -> Self {
        Self::from_tuning(&RuntimeTuningConfig::default())
    }
}

impl PublicationTracker {
    pub fn from_tuning(tuning: &RuntimeTuningConfig) -> Self {
        Self {
            pending_prices: Vec::new(),
            pending_risk: None,
            pending_wrapper: None,
            last_seen_gen: 0,
            highest_applied_price_seq: 0,
            highest_issued_price_seq: 0,
            price_backoff: LaneBackoff::default(),
            risk_backoff: LaneBackoff::default(),
            wrapper_backoff: LaneBackoff::default(),
            last_risk_shorts_rev: 0,
            pending_capital_risk_refresh: false,
            last_hedge_risk_attempt: None,
            last_risk_push_at: None,
            price_backoff_base_ms: tuning.price_backoff_base_ms,
            price_backoff_max_ms: tuning.price_backoff_max_ms,
            lane_backoff_base_ms: tuning.lane_backoff_base_ms,
            lane_backoff_max_ms: tuning.lane_backoff_max_ms,
        }
    }

    #[inline]
    pub fn is_backed_off(&self, lane: u8, now: Instant) -> bool {
        match lane {
            LANE_PRICES => self.price_backoff.is_active(now),
            LANE_RISK => self.risk_backoff.is_active(now),
            LANE_WRAPPERS => self.wrapper_backoff.is_active(now),
            _ => false,
        }
    }

    pub fn record_failure(&mut self, lane: u8, now: Instant) {
        match lane {
            LANE_PRICES => self.price_backoff.record_failure(
                now,
                self.price_backoff_base_ms,
                self.price_backoff_max_ms,
            ),
            LANE_RISK => self.risk_backoff.record_failure(
                now,
                self.lane_backoff_base_ms,
                self.lane_backoff_max_ms,
            ),
            LANE_WRAPPERS => self.wrapper_backoff.record_failure(
                now,
                self.lane_backoff_base_ms,
                self.lane_backoff_max_ms,
            ),
            _ => {}
        }
    }

    pub fn reset_backoff(&mut self, lane: u8) {
        match lane {
            LANE_PRICES => self.price_backoff.reset(),
            LANE_RISK => self.risk_backoff.reset(),
            LANE_WRAPPERS => self.wrapper_backoff.reset(),
            _ => {}
        }
    }

    pub fn observe_canonical_price_seq(&mut self, canon_seq: u16) {
        if canon_seq == 0 {
            return;
        }
        if self.highest_applied_price_seq == 0
            || !sequence_advances(canon_seq, self.highest_applied_price_seq)
        {
            self.highest_applied_price_seq = canon_seq;
        }
    }

    /// Records a newly issued Lane-1 `pushPrices` sequence (standalone or bundled with taker) in
    /// the current `registry_generation` using half-range circular ordering.
    #[inline]
    pub fn record_issued_price_seq(&mut self, seq: u16) {
        if seq != 0
            && (self.highest_issued_price_seq == 0
                || sequence_at_or_beyond(seq, self.highest_issued_price_seq))
        {
            self.highest_issued_price_seq = seq;
        }
    }

    pub fn observe_applied_price_seq(&mut self, seq: u16) {
        if seq != 0
            && (self.highest_applied_price_seq == 0
                || sequence_advances(self.highest_applied_price_seq, seq))
        {
            self.highest_applied_price_seq = seq;
        }
    }

    pub fn is_price_seq_superseded(&self, canon_seq: u16, tx_seq: u16) -> bool {
        (canon_seq != 0 && !sequence_advances(canon_seq, tx_seq))
            || (self.highest_applied_price_seq != 0
                && !sequence_advances(self.highest_applied_price_seq, tx_seq))
    }

    /// Rewinds speculative sequence bookkeeping to the surviving ancestor node on rollback.
    pub fn on_rollback(&mut self, snap: &DecodedPoolSnapshot, highest_applied_seq: u16) {
        self.last_seen_gen = snap.registry_generation;
        self.highest_applied_price_seq = if snap.price_sequence == 0 {
            highest_applied_seq
        } else if highest_applied_seq == 0
            || !sequence_advances(snap.price_sequence, highest_applied_seq)
        {
            snap.price_sequence
        } else {
            highest_applied_seq
        };
        self.pending_prices
            .retain(|p| p.registry_generation == snap.registry_generation);
    }

    pub fn reconcile_canonical(
        &mut self,
        snap: &DecodedPoolSnapshot,
        head_block: u64,
        now: Instant,
        receipt_timeout_secs: u64,
    ) -> ConfirmedLaneUpdates {
        let reg_gen = snap.registry_generation;
        if self.last_seen_gen == 0 {
            self.last_seen_gen = reg_gen;
        } else if reg_gen != self.last_seen_gen {
            self.last_seen_gen = reg_gen;
            self.highest_applied_price_seq = 0;
            self.highest_issued_price_seq = 0;
            self.pending_prices.clear();
            self.pending_risk = None;
            self.pending_wrapper = None;
            self.price_backoff.reset();
            self.risk_backoff.reset();
            self.wrapper_backoff.reset();
        }
        let canon_seq = snap.price_sequence;
        self.observe_canonical_price_seq(canon_seq);
        let prev_len = self.pending_prices.len();
        self.pending_prices.retain(|p| {
            p.registry_generation == reg_gen
                && p.valid_until_block >= head_block
                && (canon_seq == 0 || sequence_advances(canon_seq, p.sequence))
        });
        if self.pending_prices.len() < prev_len && canon_seq != 0 {
            self.price_backoff.reset();
        }

        let mut confirmed = ConfirmedLaneUpdates::default();
        let timeout = Duration::from_secs(receipt_timeout_secs.max(12));
        if let Some(pr) = self.pending_risk.as_ref() {
            if pr.registry_generation != reg_gen {
                self.pending_risk = None;
            } else if snap.risk_sequence >= pr.sequence {
                confirmed.risk = Some((pr.sequence, pr.risk_meta));
                self.pending_risk = None;
                self.risk_backoff.reset();
            } else if now.saturating_duration_since(pr.submitted_at) > timeout {
                self.pending_risk = None;
            }
        }
        if let Some(pw) = self.pending_wrapper.as_ref() {
            if pw.registry_generation != reg_gen {
                self.pending_wrapper = None;
            } else if snap.wrapper_sequence >= pw.sequence {
                confirmed.wrapper_seq = Some(pw.sequence);
                self.pending_wrapper = None;
                self.wrapper_backoff.reset();
            } else if now.saturating_duration_since(pw.submitted_at) > timeout {
                self.pending_wrapper = None;
            }
        }
        confirmed
    }

    pub fn next_price_sequence_for(&self, snap: &DecodedPoolSnapshot) -> Option<u16> {
        let base = if snap.price_sequence == 0
            || (self.highest_applied_price_seq != 0
                && sequence_advances(snap.price_sequence, self.highest_applied_price_seq))
        {
            self.highest_applied_price_seq
        } else {
            snap.price_sequence
        };
        let reg_gen = snap.registry_generation;
        let in_flight_count = self
            .pending_prices
            .iter()
            .filter(|p| p.registry_generation == reg_gen)
            .count();
        if in_flight_count >= 14 {
            return None;
        }
        let latest = self
            .pending_prices
            .iter()
            .rev()
            .find(|p| p.registry_generation == reg_gen)
            .map(|p| p.sequence)
            .unwrap_or(base);
        let next = next_price_sequence(latest);
        if base != 0 && !sequence_advances(base, next) {
            return None;
        }
        Some(next)
    }

    pub fn register_price_dispatch(&mut self, tx: PendingPriceTx) {
        self.record_issued_price_seq(tx.sequence);
        self.pending_prices.push(tx);
    }

    pub fn attach_tx_hash(&mut self, dispatch_id: u64, tx_hash: [u8; 32]) {
        for p in &mut self.pending_prices {
            if p.dispatch_id == dispatch_id {
                p.tx_hash = Some(tx_hash);
            }
        }
        if let Some(pr) = self.pending_risk.as_mut()
            && pr.dispatch_id == dispatch_id
        {
            pr.tx_hash = Some(tx_hash);
        }
        if let Some(pw) = self.pending_wrapper.as_mut()
            && pw.dispatch_id == dispatch_id
        {
            pw.tx_hash = Some(tx_hash);
        }
    }

    pub fn remove_dispatch(&mut self, dispatch_id: u64) {
        self.pending_prices.retain(|p| p.dispatch_id != dispatch_id);
        if self
            .pending_risk
            .as_ref()
            .is_some_and(|p| p.dispatch_id == dispatch_id)
        {
            self.pending_risk = None;
        }
        if self
            .pending_wrapper
            .as_ref()
            .is_some_and(|p| p.dispatch_id == dispatch_id)
        {
            self.pending_wrapper = None;
        }
    }

    pub fn next_risk_sequence(&self, snap: &DecodedPoolSnapshot) -> u32 {
        let base = snap.risk_sequence;
        let pend = self
            .pending_risk
            .as_ref()
            .filter(|p| p.registry_generation == snap.registry_generation)
            .map(|p| p.sequence)
            .unwrap_or(0);
        base.max(pend).saturating_add(1)
    }

    pub fn next_wrapper_sequence(&self, snap: &DecodedPoolSnapshot) -> u32 {
        let base = snap.wrapper_sequence;
        let pend = self
            .pending_wrapper
            .as_ref()
            .filter(|p| p.registry_generation == snap.registry_generation)
            .map(|p| p.sequence)
            .unwrap_or(0);
        base.max(pend).saturating_add(1)
    }

    /// Returns baseline `(posted_block, prices_usd, sides_mask)` for Maker cadence evaluation:
    /// prefers the latest pending Lane-1 dispatch so back-to-back ticks don't double-push the same
    /// price move, falling back to canonical Page 0 state.
    ///
    /// **Safety invariant (unconfirmed side pull):** If a pending Lane 1 tx tried to CLOSE/PULL
    /// sides on an earlier block (`latest.submitted_block < snap.block_number`) and those sides
    /// are STILL open onchain (`(snap.sides_mask & !latest.sides_mask) != 0`), report canonical
    /// `snap.sides_mask` so cadence immediately retries the urgent side pull on the next block!
    pub fn maker_cadence_baseline(
        &self,
        snap: &DecodedPoolSnapshot,
    ) -> (Option<u64>, Option<Vec<f64>>, Option<u64>) {
        if let Some(latest) = self
            .pending_prices
            .iter()
            .rev()
            .find(|p| p.registry_generation == snap.registry_generation)
        {
            let unconfirmed_side_pull = latest.submitted_block < snap.block_number
                && (snap.sides_mask & !latest.sides_mask) != 0;
            let baseline_sides = if unconfirmed_side_pull {
                snap.sides_mask
            } else {
                latest.sides_mask
            };
            return (
                Some(latest.submitted_block),
                Some(latest.prices_usd.clone()),
                Some(baseline_sides),
            );
        }
        if snap.posted_block > 0 {
            let onchain_prices: Vec<f64> = snap
                .tokens
                .iter()
                .map(|t| t.price_usd.unwrap_or(0.0))
                .collect();
            (
                Some(u64::from(snap.posted_block)),
                Some(onchain_prices),
                Some(snap.sides_mask),
            )
        } else {
            (None, None, None)
        }
    }

    /// Reconciles a confirmed inclusion for a Maker lane tx. Returns `(applied, confirmed_meta)`.
    #[allow(clippy::too_many_arguments)]
    pub fn on_lane_inclusion(
        &mut self,
        lane: u8,
        dispatch_id: u64,
        tx_seq: Option<u16>,
        prop_amm: &[u8; 20],
        snap: &DecodedPoolSnapshot,
        inc: &ChainTxInclusion,
        now: Instant,
    ) -> (bool, Option<ConfirmedRiskMeta>, Option<u32>) {
        self.on_lane_inclusion_routed(lane, dispatch_id, tx_seq, prop_amm, snap, inc, true, now)
    }

    /// Route-aware inclusion reconciler used by [`crate::core::EngineCore`]: `allow_price_revert_backoff`
    /// is `true` only for on-time direct `pushPrices` dispatches (FastLane outer reverts, late
    /// landings, and expired pushes never throttle routine direct heartbeats on `LANE_PRICES`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_lane_inclusion_routed(
        &mut self,
        lane: u8,
        dispatch_id: u64,
        tx_seq: Option<u16>,
        prop_amm: &[u8; 20],
        snap: &DecodedPoolSnapshot,
        inc: &ChainTxInclusion,
        allow_price_revert_backoff: bool,
        now: Instant,
    ) -> (bool, Option<ConfirmedRiskMeta>, Option<u32>) {
        let applied = inc.status && inc.has_maker_page_updated(prop_amm, lane);

        match lane {
            LANE_PRICES => {
                let removed = self
                    .pending_prices
                    .iter()
                    .find(|p| p.dispatch_id == dispatch_id)
                    .cloned();
                self.pending_prices.retain(|p| p.dispatch_id != dispatch_id);
                if applied {
                    if let Some(s) = tx_seq.or_else(|| removed.as_ref().map(|r| r.sequence)) {
                        self.observe_applied_price_seq(s);
                    }
                    self.price_backoff.reset();
                } else {
                    let seq = tx_seq.or_else(|| removed.as_ref().map(|r| r.sequence));
                    let benign_supersede =
                        seq.is_some_and(|s| self.is_price_seq_superseded(snap.price_sequence, s));
                    let was_side_pull = removed
                        .as_ref()
                        .is_some_and(|r| (snap.sides_mask & !r.sides_mask) != 0);
                    // Only on-time direct reverts count as Lane 1 failures. FastLane outer reverts,
                    // late/expired landings, superseded sequences, and FastLane outer-success
                    // `RelayBidFailed` outcomes reflect normal block/auction competition rather
                    // than a broken direct price lane.
                    if !benign_supersede
                        && !was_side_pull
                        && allow_price_revert_backoff
                        && !inc.status
                    {
                        self.record_failure(LANE_PRICES, now);
                    }
                }
                (applied, None, None)
            }
            LANE_RISK => {
                let meta = self
                    .pending_risk
                    .as_ref()
                    .filter(|p| p.dispatch_id == dispatch_id)
                    .and_then(|p| p.risk_meta);
                let seq = self
                    .pending_risk
                    .as_ref()
                    .filter(|p| p.dispatch_id == dispatch_id)
                    .map(|p| p.sequence);
                if self
                    .pending_risk
                    .as_ref()
                    .is_some_and(|p| p.dispatch_id == dispatch_id)
                {
                    self.pending_risk = None;
                }
                if applied {
                    self.risk_backoff.reset();
                    (true, meta, seq)
                } else {
                    self.record_failure(LANE_RISK, now);
                    (false, None, None)
                }
            }
            LANE_WRAPPERS => {
                let seq = self
                    .pending_wrapper
                    .as_ref()
                    .filter(|p| p.dispatch_id == dispatch_id)
                    .map(|p| p.sequence);
                if self
                    .pending_wrapper
                    .as_ref()
                    .is_some_and(|p| p.dispatch_id == dispatch_id)
                {
                    self.pending_wrapper = None;
                }
                if applied {
                    self.wrapper_backoff.reset();
                    (true, None, seq)
                } else {
                    self.record_failure(LANE_WRAPPERS, now);
                    (false, None, None)
                }
            }
            _ => (applied, None, None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn on_rollback_preserves_wrapped_u16_price_sequence() {
        let tuning = carlo_core::config::RuntimeTuningConfig::default();
        let mut tracker = PublicationTracker::from_tuning(&tuning);
        tracker.highest_applied_price_seq = 1;
        // Rollback snapshot is at 65535 (just before wrap to 1), while highest_applied_price_seq
        // is 1; circular comparison must NOT pick numeric max 65535 over newer wrapped 1, AND
        // rolling back from 1 to 65535 must pick the rollback snapshot's 65535 when canon_seq
        // represents the post-rollback canonical chain!
        let mut snap_before_wrap = DecodedPoolSnapshot::empty_placeholder(100);
        snap_before_wrap.price_sequence = u16::MAX;
        tracker.on_rollback(&snap_before_wrap, 1);
        assert_eq!(
            tracker.highest_applied_price_seq, 1,
            "wrapped sequence 1 is ahead of 65535 and must not be overwritten by numeric max"
        );

        // Conversely, if highest_applied is 65535 and snapshot already wrapped to 2, pick 2!
        let mut tracker2 = PublicationTracker::from_tuning(&tuning);
        tracker2.highest_applied_price_seq = u16::MAX;
        let mut snap_after_wrap = DecodedPoolSnapshot::empty_placeholder(101);
        snap_after_wrap.price_sequence = 2;
        tracker2.on_rollback(&snap_after_wrap, 2);
        assert_eq!(
            tracker2.highest_applied_price_seq, 2,
            "wrapped sequence 2 must advance past 65535 on rollback"
        );
    }
}
