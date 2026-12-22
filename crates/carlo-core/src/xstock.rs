//! Event-driven xStock issuer multiplier tracker.
//!
//! Tracks Backed `BackedAutoFeeToken` multiplier state strictly from chain events — with ZERO
//! periodic RPC polling:
//! 1. **Execution-events storage updates (`ChainEvent::StorageUpdated`)** on the three shared
//!    Backed multiplier storage slots (`0x106` `lastMultiplier`, `0x10b` `newMultiplier`, `0x10c`
//!    `newMultiplierActivationTime`), covering both the event-emitting and silent Backed
//!    implementations.
//! 2. **Issuer event logs (`ChainEvent::Block { logs }`)** delivered by either an execution-events
//!    feed or an RPC log filter (`MultiplierScheduled(uint256,uint256)` and
//!    `MultiplierUpdated(uint256)`).
//!
//! When a multiplier change is imminent (within [`XSTOCK_MULTIPLIER_LEAD_SECS`]) or active and
//! differs from `PropAMM`'s stored `S.MULTIPLIER`, the token is held out of Maker quoting and
//! Taker routing. Once active (`now_unix_secs >= activation_time`), [`XStockMultiplierTracker::pending_syncs`]
//! returns `(token, expected_multiplier)` so the updater submits `PropAMM.syncMultipliers(tokens, expectedMultipliers)`
//! which verifies onchain that `getCurrentMultiplier() == expectedMultiplier` before syncing.

use crate::chain_feed::ChainLog;
use crate::snapshot::DecodedPoolSnapshot;
use crate::wire::topics;
use std::collections::HashMap;

/// Lead window (seconds) before a scheduled multiplier activation during which the token's
/// Maker sides are pulled off and Taker routes are blocked.
pub const XSTOCK_MULTIPLIER_LEAD_SECS: u64 = 3;

/// `BackedAutoFeeToken` storage slot `0x106` (`lastMultiplier`).
pub const XSTOCK_SLOT_LAST_MULTIPLIER: [u8; 32] = slot_u16(0x0106);
/// `BackedAutoFeeToken` storage slot `0x10b` (`newMultiplier`).
pub const XSTOCK_SLOT_NEW_MULTIPLIER: [u8; 32] = slot_u16(0x010b);
/// `BackedAutoFeeToken` storage slot `0x10c` (`newMultiplierActivationTime`).
pub const XSTOCK_SLOT_ACTIVATION_TIME: [u8; 32] = slot_u16(0x010c);

const fn slot_u16(slot: u16) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[30] = (slot >> 8) as u8;
    out[31] = (slot & 0xff) as u8;
    out
}

/// Returns `true` if `slot` is one of the Backed xStock multiplier storage slots (`0x106`, `0x10b`, `0x10c`).
#[inline]
pub fn is_xstock_multiplier_slot(slot: &[u8; 32]) -> bool {
    *slot == XSTOCK_SLOT_LAST_MULTIPLIER
        || *slot == XSTOCK_SLOT_NEW_MULTIPLIER
        || *slot == XSTOCK_SLOT_ACTIVATION_TIME
}

/// Event topic0 list for xStock multiplier log filters (`eth_newFilter` / `eth_getLogs`).
pub fn xstock_multiplier_log_topics() -> [[u8; 32]; 2] {
    [
        *topics::XSTOCK_MULTIPLIER_SCHEDULED,
        *topics::XSTOCK_MULTIPLIER_UPDATED,
    ]
}

/// Per-token issuer multiplier schedule observed from execution-events storage writes or logs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct XStockTokenSchedule {
    /// Previously active multiplier (`lastMultiplier`, slot `0x106`).
    pub last_multiplier: u128,
    /// Scheduled or latest active multiplier (`newMultiplier`, slot `0x10b`).
    pub scheduled_multiplier: u128,
    /// UNIX timestamp (seconds) at which `scheduled_multiplier` takes effect (`0` = immediate).
    pub activation_time: u64,
    /// True once at least one issuer storage write, multiplier log, or startup RPC schedule has
    /// been observed.
    pub observed_event: bool,
    /// True after a mid-block `StorageUpdated` write until `BlockEnd` arrives so torn mid-tx
    /// updates (`0x10b` written before `0x10c`) hold trading without firing a premature sync.
    pub pending_block_commit: bool,
}

impl XStockTokenSchedule {
    /// Computes the issuer's effective multiplier at `timestamp_secs`.
    #[inline]
    pub fn effective_at(&self, timestamp_secs: u64) -> Option<u128> {
        if !self.observed_event {
            return None;
        }
        if self.scheduled_multiplier != 0 && timestamp_secs >= self.activation_time {
            Some(self.scheduled_multiplier)
        } else if self.last_multiplier != 0 {
            Some(self.last_multiplier)
        } else {
            None
        }
    }
}

/// Event-driven tracker for rebasing xStock issuer multipliers across all tracked tokens.
#[derive(Clone, Debug, Default)]
pub struct XStockMultiplierTracker {
    schedules: HashMap<[u8; 20], XStockTokenSchedule>,
}

impl XStockMultiplierTracker {
    pub fn new() -> Self {
        Self::default()
    }

    /// Seeds initial baseline multipliers from `PropAMM`'s decoded snapshot for any rebasing token
    /// not yet tracked (does not overwrite observed issuer events).
    pub fn seed_from_snapshot(&mut self, snap: &DecodedPoolSnapshot) {
        for tok in &snap.tokens {
            if !tok.is_rebasing || tok.stored_multiplier == 0 {
                continue;
            }
            self.schedules
                .entry(tok.address)
                .or_insert(XStockTokenSchedule {
                    last_multiplier: tok.stored_multiplier,
                    scheduled_multiplier: tok.stored_multiplier,
                    activation_time: 0,
                    observed_event: false,
                    pending_block_commit: false,
                });
        }
    }

    /// Seeds authoritative issuer schedules fetched ONCE at cold start or explicit recovery
    /// resnapshot (never on a periodic timer), preserving any pending future schedule written
    /// before startup.
    pub fn seed_rpc_schedules(&mut self, schedules: &[([u8; 20], XStockTokenSchedule)]) {
        for &(addr, mut sched) in schedules {
            sched.pending_block_commit = false;
            self.schedules.insert(addr, sched);
        }
    }

    /// Marks all pending mid-block storage writes committed when `ChainEvent::Block` (`BlockEnd`)
    /// arrives (or a branch switch completes) so all 3 Backed slots from a transaction are
    /// evaluated atomically.
    pub fn on_block_applied(&mut self) {
        for sched in self.schedules.values_mut() {
            sched.pending_block_commit = false;
        }
    }

    /// Applies an execution-events `StorageUpdated` event for a tracked rebasing xStock.
    /// Returns `true` if a tracked multiplier slot was updated.
    pub fn apply_storage_update(
        &mut self,
        address: [u8; 20],
        slot: [u8; 32],
        value: [u8; 32],
        snap: Option<&DecodedPoolSnapshot>,
    ) -> bool {
        if !is_xstock_multiplier_slot(&slot) {
            return false;
        }
        let baseline = snap.and_then(|s| {
            s.tokens
                .iter()
                .find(|t| t.address == address && t.is_rebasing)
                .map(|t| t.stored_multiplier)
        });
        if !self.schedules.contains_key(&address) && baseline.is_none() {
            return false;
        }
        let entry = self.schedules.entry(address).or_insert_with(|| {
            let m = baseline.unwrap_or(0);
            XStockTokenSchedule {
                last_multiplier: m,
                scheduled_multiplier: m,
                activation_time: 0,
                observed_event: false,
                pending_block_commit: false,
            }
        });
        if slot == XSTOCK_SLOT_LAST_MULTIPLIER {
            entry.last_multiplier = word_to_u128(&value);
        } else if slot == XSTOCK_SLOT_NEW_MULTIPLIER {
            entry.scheduled_multiplier = word_to_u128(&value);
        } else if slot == XSTOCK_SLOT_ACTIVATION_TIME {
            entry.activation_time = word_to_u64(&value);
        }
        entry.observed_event = true;
        entry.pending_block_commit = true;
        true
    }

    /// Scans block logs (from an execution-events stream or RPC log filter) for Backed xStock
    /// `MultiplierScheduled(uint256,uint256)` and `MultiplierUpdated(uint256)` events.
    /// Returns `true` if any tracked rebasing token's schedule changed.
    pub fn apply_logs(
        &mut self,
        logs: &[ChainLog],
        block_timestamp: Option<u64>,
        snap: Option<&DecodedPoolSnapshot>,
    ) -> bool {
        let scheduled_topic = *topics::XSTOCK_MULTIPLIER_SCHEDULED;
        let updated_topic = *topics::XSTOCK_MULTIPLIER_UPDATED;
        let mut changed = false;
        for log in logs {
            let Some(&t0) = log.topics.first() else {
                continue;
            };
            if t0 != scheduled_topic && t0 != updated_topic {
                continue;
            }
            let baseline = snap.and_then(|s| {
                s.tokens
                    .iter()
                    .find(|t| t.address == log.address && t.is_rebasing)
                    .map(|t| t.stored_multiplier)
            });
            if !self.schedules.contains_key(&log.address) && baseline.is_none() {
                continue;
            }
            let entry = self.schedules.entry(log.address).or_insert_with(|| {
                let m = baseline.unwrap_or(0);
                XStockTokenSchedule {
                    last_multiplier: m,
                    scheduled_multiplier: m,
                    activation_time: 0,
                    observed_event: false,
                    pending_block_commit: false,
                }
            });
            if t0 == scheduled_topic && log.data.len() >= 64 {
                let new_mult = slice_word_to_u128(&log.data[0..32]);
                let act_time = slice_word_to_u64(&log.data[32..64]);
                if new_mult == 0 {
                    continue;
                }
                if entry.scheduled_multiplier != 0
                    && block_timestamp.is_some_and(|ts| ts >= entry.activation_time)
                {
                    entry.last_multiplier = entry.scheduled_multiplier;
                } else if entry.last_multiplier == 0 {
                    entry.last_multiplier = baseline.unwrap_or(0);
                }
                entry.scheduled_multiplier = new_mult;
                entry.activation_time = act_time;
                entry.observed_event = true;
                entry.pending_block_commit = false;
                changed = true;
            } else if t0 == updated_topic && log.data.len() >= 32 {
                let new_mult = slice_word_to_u128(&log.data[0..32]);
                if new_mult == 0 {
                    continue;
                }
                entry.last_multiplier = new_mult;
                entry.scheduled_multiplier = new_mult;
                entry.activation_time = 0;
                entry.observed_event = true;
                entry.pending_block_commit = false;
                changed = true;
            }
        }
        changed
    }

    /// Returns the tracked schedule for `token`, if any.
    #[inline]
    pub fn schedule(&self, token: &[u8; 20]) -> Option<&XStockTokenSchedule> {
        self.schedules.get(token)
    }

    /// Returns the backend's current view of `token`'s effective issuer multiplier at `now_unix_secs`
    /// if an event/storage write has been observed.
    #[inline]
    pub fn effective_multiplier(&self, token: &[u8; 20], now_unix_secs: u64) -> Option<u128> {
        self.schedules
            .get(token)
            .and_then(|s| s.effective_at(now_unix_secs))
    }

    /// Returns `true` when `token` should be held out of Maker quoting and Taker routing because
    /// its effective issuer multiplier differs from `stored_multiplier` now or will within `lead_secs`.
    #[inline]
    pub fn is_held(
        &self,
        token: &[u8; 20],
        stored_multiplier: u128,
        now_unix_secs: u64,
        lead_secs: u64,
    ) -> bool {
        let Some(sched) = self.schedules.get(token) else {
            return false;
        };
        if sched.pending_block_commit {
            return true;
        }
        if let Some(now_m) = sched.effective_at(now_unix_secs)
            && now_m != stored_multiplier
        {
            return true;
        }
        if let Some(soon_m) = sched.effective_at(now_unix_secs.saturating_add(lead_secs))
            && soon_m != stored_multiplier
        {
            return true;
        }
        false
    }

    /// Collects all rebasing tokens whose observed active issuer multiplier at `now_unix_secs`
    /// differs from `PropAMM`'s stored `S.MULTIPLIER`, paired with the backend's expected multiplier.
    pub fn pending_syncs(
        &self,
        snap: &DecodedPoolSnapshot,
        now_unix_secs: u64,
    ) -> Vec<([u8; 20], u128)> {
        let mut out = Vec::new();
        for tok in &snap.tokens {
            if !tok.is_rebasing {
                continue;
            }
            if self
                .schedules
                .get(&tok.address)
                .is_some_and(|s| s.pending_block_commit)
            {
                continue;
            }
            if let Some(expected) = self.effective_multiplier(&tok.address, now_unix_secs)
                && expected != 0
                && expected != tok.stored_multiplier
            {
                out.push((tok.address, expected));
            }
        }
        out
    }
}

#[inline]
fn word_to_u128(word: &[u8; 32]) -> u128 {
    let mut buf = [0u8; 16];
    buf.copy_from_slice(&word[16..32]);
    u128::from_be_bytes(buf)
}

#[inline]
fn word_to_u64(word: &[u8; 32]) -> u64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&word[24..32]);
    u64::from_be_bytes(buf)
}

#[inline]
fn slice_word_to_u128(word: &[u8]) -> u128 {
    let mut buf = [0u8; 16];
    buf.copy_from_slice(&word[16..32]);
    u128::from_be_bytes(buf)
}

#[inline]
fn slice_word_to_u64(word: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&word[24..32]);
    u64::from_be_bytes(buf)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::DecodedTokenRecord;
    use crate::wire::Word;

    fn snap_with_xstock(addr: [u8; 20], stored_mult: u128) -> DecodedPoolSnapshot {
        let mut snap = DecodedPoolSnapshot::empty_placeholder(1);
        snap.token_count = 1;
        snap.tokens.push(DecodedTokenRecord {
            index: 0,
            address: addr,
            decimals: 18,
            category: 0,
            is_rebasing: true,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            bid_spread_units: 100,
            ask_spread_units: 100,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            packed_price: 0,
            price_usd: Some(500.0),
            accounted_units: 1_000_000_000_000_000_000,
            physical_balance: stored_mult,
            stored_multiplier: stored_mult,
        });
        snap
    }

    #[test]
    fn storage_updates_hold_ahead_of_activation_and_emit_expected_sync_once_active() {
        let spyx = [0x90; 20];
        let m_old = 1_050_000_000_000_000_000u128;
        let m_new = 4_200_000_000_000_000_000u128;
        let mut snap = snap_with_xstock(spyx, m_old);

        let mut tracker = XStockMultiplierTracker::new();
        tracker.seed_from_snapshot(&snap);
        assert!(!tracker.is_held(&spyx, m_old, 1_000, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert!(tracker.pending_syncs(&snap, 1_000).is_empty());

        // Issuer schedules 4-for-1 split activating at t = 1_010 via storage writes (0x106, 0x10b, 0x10c).
        assert!(tracker.apply_storage_update(
            spyx,
            XSTOCK_SLOT_LAST_MULTIPLIER,
            Word::from_u128(m_old).0,
            Some(&snap),
        ));
        assert!(tracker.apply_storage_update(
            spyx,
            XSTOCK_SLOT_NEW_MULTIPLIER,
            Word::from_u128(m_new).0,
            Some(&snap),
        ));
        // Mid-tx (after 0x106 + 0x10b BEFORE 0x10c and BlockEnd): fail-closed held, but MUST NOT
        // fire a premature sync on torn mid-tx state!
        assert!(tracker.is_held(&spyx, m_old, 1_005, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert!(tracker.pending_syncs(&snap, 1_005).is_empty());

        assert!(tracker.apply_storage_update(
            spyx,
            XSTOCK_SLOT_ACTIVATION_TIME,
            Word::from_u64(1_010).0,
            Some(&snap),
        ));
        tracker.on_block_applied();

        // At t = 1_005 (outside 3s lead): not held, nothing to sync yet.
        assert!(!tracker.is_held(&spyx, m_old, 1_005, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert!(tracker.pending_syncs(&snap, 1_005).is_empty());

        // At t = 1_008 (inside 3s lead): proactively held out, STILL not due to sync until t >= 1_010!
        assert!(tracker.is_held(&spyx, m_old, 1_008, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert!(tracker.pending_syncs(&snap, 1_008).is_empty());

        // At t = 1_010 (activated!): held AND due to sync with exact expected multiplier m_new!
        assert!(tracker.is_held(&spyx, m_old, 1_010, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert_eq!(tracker.pending_syncs(&snap, 1_010), vec![(spyx, m_new)]);

        // Once onchain snapshot confirms stored_multiplier == m_new, hold releases and pending_syncs clears.
        snap.tokens[0].stored_multiplier = m_new;
        assert!(!tracker.is_held(&spyx, m_new, 1_010, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert!(tracker.pending_syncs(&snap, 1_010).is_empty());
    }

    #[test]
    fn multiplier_scheduled_and_updated_logs_drive_hold_and_sync() {
        let spyx = [0x91; 20];
        let m_old = 1_000_000_000_000_000_000u128;
        let m_new = 1_102_438_778_231_878_000u128;
        let snap = snap_with_xstock(spyx, m_old);

        let mut tracker = XStockMultiplierTracker::new();
        tracker.seed_from_snapshot(&snap);

        // Immediate MultiplierScheduled(m_new, 0) log (like EWYx activation_time = 0).
        let mut data = Vec::with_capacity(64);
        data.extend_from_slice(&Word::from_u128(m_new).0);
        data.extend_from_slice(&Word::from_u64(0).0);
        let log = ChainLog {
            address: spyx,
            topics: vec![*topics::XSTOCK_MULTIPLIER_SCHEDULED],
            data,
        };
        assert!(tracker.apply_logs(&[log], Some(1_700_000_000), Some(&snap)));
        assert!(tracker.is_held(&spyx, m_old, 1_700_000_000, XSTOCK_MULTIPLIER_LEAD_SECS));
        assert_eq!(
            tracker.pending_syncs(&snap, 1_700_000_000),
            vec![(spyx, m_new)]
        );

        // MultiplierUpdated(m_third) immediately supersedes the schedule.
        let m_third = 2_000_000_000_000_000_000u128;
        let log2 = ChainLog {
            address: spyx,
            topics: vec![*topics::XSTOCK_MULTIPLIER_UPDATED],
            data: Word::from_u128(m_third).0.to_vec(),
        };
        assert!(tracker.apply_logs(&[log2], Some(1_700_000_010), Some(&snap)));
        assert_eq!(
            tracker.pending_syncs(&snap, 1_700_000_010),
            vec![(spyx, m_third)]
        );
    }
}
