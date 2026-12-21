//! Canonical vs. in-flight publication sequence tracker and per-lane exponential backoff.
//!
//! Keeps confirmed onchain state (`DecodedPoolSnapshot`) strictly separated from pending
//! broadcasts, enforces the PropAMM contract's `[1..=15]` forward sequence window via atomic
//! pre-broadcast reservations shared between Maker and price-bundled Taker submissions, and
//! only clears backoff when `MakerPageUpdated` is verified onchain.

use prop_amm_core::chain_feed::ChainTxInclusion;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::{next_price_sequence, sequence_advances};
use std::time::{Duration, Instant};

#[cfg(test)]
use super::rpc_receipt_to_inclusion;
#[cfg(test)]
use crate::rpc::TxReceipt;

pub(super) const LANE_PRICES: u8 = 1;
pub(super) const LANE_RISK: u8 = 2;
pub(super) const LANE_WRAPPERS: u8 = 4;

#[derive(Clone, Debug)]
pub(super) struct PendingPriceTx {
    pub(super) reservation_id: u64,
    pub(super) submitted: bool,
    pub(super) tx_hash: [u8; 32],
    pub(super) sequence: u16,
    pub(super) registry_generation: u32,
    pub(super) valid_until_block: u64,
    pub(super) submitted_block: u64,
    pub(super) sides_mask: u64,
    pub(super) prices_usd: Vec<f64>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ConfirmedRiskMeta {
    pub(super) shorts_rev: Option<u64>,
    pub(super) clears_capital_refresh: bool,
}

#[derive(Clone, Debug)]
pub(super) struct PendingLaneTx {
    pub(super) tx_hash: [u8; 32],
    pub(super) sequence: u32,
    pub(super) registry_generation: u32,
    pub(super) submitted_at: Instant,
    pub(super) risk_meta: Option<ConfirmedRiskMeta>,
}

#[derive(Clone, Debug, Default)]
pub(super) struct LaneBackoff {
    pub(super) consecutive_failures: u32,
    pub(super) next_retry_at: Option<Instant>,
}

impl LaneBackoff {
    pub(super) fn is_active(&self) -> bool {
        self.next_retry_at.is_some_and(|t| Instant::now() < t)
    }

    pub(super) fn record_failure(&mut self, base_ms: u64, max_ms: u64) {
        self.consecutive_failures = self.consecutive_failures.saturating_add(1);
        let shift = (self.consecutive_failures.saturating_sub(1)).min(6);
        let delay_ms = base_ms.saturating_mul(1u64 << shift).min(max_ms);
        self.next_retry_at = Some(Instant::now() + Duration::from_millis(delay_ms));
    }

    pub(super) fn reset(&mut self) {
        self.consecutive_failures = 0;
        self.next_retry_at = None;
    }
}

#[derive(Default)]
pub(super) struct PublicationTracker {
    pub(super) pending_prices: Vec<PendingPriceTx>,
    pub(super) next_reservation_id: u64,
    pub(super) pending_risk: Option<PendingLaneTx>,
    pub(super) pending_wrapper: Option<PendingLaneTx>,
    pub(super) last_seen_gen: u32,
    /// Highest `LANE_PRICES` sequence confirmed applied via receipt OR canonical snapshot in the
    /// current `registry_generation`. Prevents same-block superseded price txs from triggering
    /// backoff when execution-event receipts arrive before the block's updated snapshot!
    pub(super) highest_applied_price_seq: u16,
    pub(super) price_backoff: LaneBackoff,
    pub(super) risk_backoff: LaneBackoff,
    pub(super) wrapper_backoff: LaneBackoff,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct ConfirmedLaneUpdates {
    pub(super) risk: Option<(u32, Option<ConfirmedRiskMeta>)>,
    pub(super) wrapper_seq: Option<u32>,
}

impl PublicationTracker {
    pub(super) fn is_backed_off(&self, lane: u8) -> bool {
        match lane {
            LANE_PRICES => self.price_backoff.is_active(),
            LANE_RISK => self.risk_backoff.is_active(),
            LANE_WRAPPERS => self.wrapper_backoff.is_active(),
            _ => false,
        }
    }

    pub(super) fn record_failure(&mut self, lane: u8) {
        match lane {
            LANE_PRICES => self.price_backoff.record_failure(500, 10_000),
            LANE_RISK => self.risk_backoff.record_failure(1_000, 15_000),
            LANE_WRAPPERS => self.wrapper_backoff.record_failure(1_000, 15_000),
            _ => {}
        }
    }

    pub(super) fn reset_backoff(&mut self, lane: u8) {
        match lane {
            LANE_PRICES => self.price_backoff.reset(),
            LANE_RISK => self.risk_backoff.reset(),
            LANE_WRAPPERS => self.wrapper_backoff.reset(),
            _ => {}
        }
    }

    pub(super) fn observe_applied_price_seq(&mut self, seq: u16) {
        if seq != 0
            && (self.highest_applied_price_seq == 0
                || sequence_advances(self.highest_applied_price_seq, seq))
        {
            self.highest_applied_price_seq = seq;
        }
    }

    pub(super) fn is_price_seq_superseded(&self, canon_seq: u16, tx_seq: u16) -> bool {
        (canon_seq != 0 && !sequence_advances(canon_seq, tx_seq))
            || (self.highest_applied_price_seq != 0
                && !sequence_advances(self.highest_applied_price_seq, tx_seq))
    }

    /// Rewinds receipt-driven speculative sequence bookkeeping back to the rolled-back ancestor
    /// snapshot after an active-branch `ProposalRejected`, so rejected price pushes never suppress
    /// backoff or look superseded on the replacement branch.
    pub(super) fn on_rollback(&mut self, snap: &DecodedPoolSnapshot) {
        self.last_seen_gen = snap.registry_generation;
        self.highest_applied_price_seq = snap.price_sequence;
    }

    /// Reconciles pending publications against the confirmed canonical onchain snapshot.
    /// Reports any newly confirmed Lane 2 (`risk`) and Lane 4 (`wrapper_seq`) updates so the
    /// publisher advances `last_risk_shorts_rev`, clears `pending_capital_risk_refresh`, and
    /// notifies `PolicyModule::{on_risk_confirmed, on_wrappers_confirmed}` strictly after onchain
    /// confirmation (never on RPC broadcast alone!).
    pub(super) fn reconcile_canonical(
        &mut self,
        snap: &DecodedPoolSnapshot,
        head_block: u64,
    ) -> ConfirmedLaneUpdates {
        let reg_gen = snap.registry_generation;
        if reg_gen != self.last_seen_gen {
            self.last_seen_gen = reg_gen;
            self.highest_applied_price_seq = 0;
            self.price_backoff.reset();
            self.risk_backoff.reset();
            self.wrapper_backoff.reset();
        }
        let canon_price_seq = snap.price_sequence;
        self.observe_applied_price_seq(canon_price_seq);
        self.pending_prices.retain(|p| {
            // Keep active pre-broadcast reservations alive until explicitly committed or cancelled
            // unless the registry generation rolled underneath them.
            if !p.submitted {
                return p.registry_generation == reg_gen;
            }
            p.registry_generation == reg_gen
                && p.valid_until_block >= head_block
                && sequence_advances(canon_price_seq, p.sequence)
        });

        let mut confirmed = ConfirmedLaneUpdates::default();
        if let Some(pr) = &self.pending_risk {
            if snap.risk_sequence >= pr.sequence && pr.registry_generation == reg_gen {
                confirmed.risk = Some((pr.sequence, pr.risk_meta));
                self.risk_backoff.reset();
                self.pending_risk = None;
            } else if pr.registry_generation != reg_gen
                || pr.submitted_at.elapsed() > Duration::from_secs(12)
            {
                self.pending_risk = None;
            }
        }
        if let Some(pw) = &self.pending_wrapper {
            if snap.wrapper_sequence >= pw.sequence && pw.registry_generation == reg_gen {
                confirmed.wrapper_seq = Some(pw.sequence);
                self.wrapper_backoff.reset();
                self.pending_wrapper = None;
            } else if pw.registry_generation != reg_gen
                || pw.submitted_at.elapsed() > Duration::from_secs(12)
            {
                self.pending_wrapper = None;
            }
        }
        confirmed
    }

    pub(super) fn take_confirmed_risk(&mut self, tx_hash: [u8; 32]) -> Option<(u32, Option<ConfirmedRiskMeta>)> {
        if self.pending_risk.as_ref().is_some_and(|p| p.tx_hash == tx_hash) {
            self.pending_risk.take().map(|p| (p.sequence, p.risk_meta))
        } else {
            None
        }
    }

    pub(super) fn take_confirmed_wrapper_seq(&mut self, tx_hash: [u8; 32]) -> Option<u32> {
        if self.pending_wrapper.as_ref().is_some_and(|p| p.tx_hash == tx_hash) {
            self.pending_wrapper.take().map(|p| p.sequence)
        } else {
            None
        }
    }

    pub(super) fn on_tx_inclusion_with_backoff(
        &mut self,
        lane: u8,
        tx_hash: [u8; 32],
        prop_amm: &[u8; 20],
        inc: &ChainTxInclusion,
        apply_backoff_on_fail: bool,
    ) -> bool {
        let applied = inc.status
            && !inc.has_fastlane_call_failed(prop_amm)
            && inc.has_maker_page_updated(prop_amm, lane);
        if applied {
            self.reset_backoff(lane);
        } else {
            if apply_backoff_on_fail {
                self.record_failure(lane);
            }
            self.clear_pending_hash(lane, tx_hash);
        }
        applied
    }

    #[cfg(test)]
    pub(super) fn on_tx_receipt_with_backoff(
        &mut self,
        lane: u8,
        tx_hash: [u8; 32],
        prop_amm: &[u8; 20],
        rcpt: &TxReceipt,
        apply_backoff_on_fail: bool,
    ) -> bool {
        let inc = rpc_receipt_to_inclusion(tx_hash, [0u8; 20], 0, rcpt);
        self.on_tx_inclusion_with_backoff(lane, tx_hash, prop_amm, &inc, apply_backoff_on_fail)
    }

    pub(super) fn on_tx_timeout(&mut self, lane: u8, tx_hash: [u8; 32]) {
        self.clear_pending_hash(lane, tx_hash);
    }

    fn clear_pending_hash(&mut self, lane: u8, tx_hash: [u8; 32]) {
        match lane {
            LANE_PRICES => self.pending_prices.retain(|p| p.tx_hash != tx_hash),
            LANE_RISK => {
                if self.pending_risk.as_ref().is_some_and(|p| p.tx_hash == tx_hash) {
                    self.pending_risk = None;
                }
            }
            LANE_WRAPPERS
                if self.pending_wrapper.as_ref().is_some_and(|p| p.tx_hash == tx_hash) =>
            {
                self.pending_wrapper = None;
            }
            _ => {}
        }
    }

    /// Atomically reserves the next admissible price sequence BEFORE any async broadcast so
    /// concurrent Maker and price-bundled Taker submissions can never claim the same sequence.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn reserve_price_sequence(
        &mut self,
        canonical_seq: u16,
        registry_generation: u32,
        valid_until_block: u64,
        submitted_block: u64,
        sides_mask: u64,
        prices_usd: Vec<f64>,
    ) -> Option<(u64, u16)> {
        let seq = self.next_admissible_price_sequence(canonical_seq)?;
        self.next_reservation_id = self.next_reservation_id.wrapping_add(1).max(1);
        let res_id = self.next_reservation_id;
        self.pending_prices.push(PendingPriceTx {
            reservation_id: res_id,
            submitted: false,
            tx_hash: [0u8; 32],
            sequence: seq,
            registry_generation,
            valid_until_block,
            submitted_block,
            sides_mask,
            prices_usd,
        });
        Some((res_id, seq))
    }

    pub(super) fn commit_price_reservation(&mut self, reservation_id: u64, tx_hash: [u8; 32]) {
        if let Some(entry) = self
            .pending_prices
            .iter_mut()
            .find(|p| p.reservation_id == reservation_id)
        {
            entry.submitted = true;
            entry.tx_hash = tx_hash;
        }
    }

    pub(super) fn cancel_price_reservation(&mut self, reservation_id: u64) {
        self.pending_prices
            .retain(|p| p.reservation_id != reservation_id);
    }

    /// Computes the next admissible price sequence strictly inside the contract's `[1..=15]` forward
    /// acceptance window relative to the confirmed canonical onchain `price_sequence`.
    pub(super) fn next_admissible_price_sequence(&self, canonical_seq: u16) -> Option<u16> {
        let highest = self
            .pending_prices
            .last()
            .map(|p| p.sequence)
            .unwrap_or(canonical_seq);
        let candidate = next_price_sequence(highest);
        if sequence_advances(canonical_seq, candidate) {
            Some(candidate)
        } else {
            None
        }
    }

    /// Returns `(baseline_block, baseline_prices, baseline_sides_mask)` using the latest viable
    /// pending tx if one is still in-flight, or falling back immediately to confirmed canonical state.
    ///
    /// Safety invariant: if a pending stop-quoting update (`(snap.sides_mask & !last.sides_mask) != 0`)
    /// has not confirmed onchain by the next block (`head_block > last.submitted_block`), report the
    /// canonical `snap.sides_mask` instead of the unconfirmed `last.sides_mask` so `evaluate_cadence`
    /// immediately re-sends the quote pull rather than waiting until `valid_until_block` expires!
    pub(super) fn cadence_baseline(
        &self,
        snap: &DecodedPoolSnapshot,
        head_block: u64,
    ) -> (Option<u64>, Option<Vec<f64>>, Option<u64>) {
        if let Some(last) = self.pending_prices.last()
            && last.registry_generation == snap.registry_generation
            && last.prices_usd.len() == snap.token_count
        {
            let unconfirmed_side_pull =
                (snap.sides_mask & !last.sides_mask) != 0 && head_block > last.submitted_block;
            let sides = if unconfirmed_side_pull {
                snap.sides_mask
            } else {
                last.sides_mask
            };
            return (
                Some(last.submitted_block),
                Some(last.prices_usd.clone()),
                Some(sides),
            );
        }
        if snap.posted_block > 0 {
            let canon_prices: Option<Vec<f64>> = snap.tokens.iter().map(|t| t.price_usd).collect();
            return (
                Some(u64::from(snap.posted_block)),
                canon_prices,
                Some(snap.sides_mask),
            );
        }
        (None, None, Some(snap.sides_mask))
    }
}
