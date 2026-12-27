//! Maker price-update cadence engine.
//!
//! Evaluates two independent configurable trigger sets (regular and FastLane) using:
//!   1. `max_blocks`: elapsed Monad blocks (300ms each) since last update
//!   2. `price_move_bps`: max valuation move in bps on any active token
//!   3. `spread_move_pct`: max valuation move as a % of that token's effective spread
//!
//! Deliberately contains ZERO validator-specific timing logic or latency tracking.
//! When a FastLane trigger fires, it consults the FastLane leader schedule: if the
//! target block's validator supports FastLane, submit via FastLane AuctionHandler;
//! otherwise fall back to a Priority Gas Auction (PGA) direct transaction.

use crate::config::{CadenceConfig, TriggerThresholds};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TriggerReason {
    MaxBlocks { elapsed: u64, threshold: u64 },
    PriceMoveBps { token_index: usize, move_bps_x100: u64 },
    SpreadMovePct { token_index: usize, move_pct_x100: u64 },
    SidesChanged { previous: u64, next: u64 },
    InitialBootstrap,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpdateRoute {
    Skip,
    /// Normal direct transaction with configured regular priority fee.
    RegularDirect { reason: TriggerReason },
    /// Urgent FastLane AuctionHandler transaction (target validator has fastlane_enabled == true).
    UrgentFastLane { reason: TriggerReason },
    /// Urgent Priority Gas Auction fallback (FastLane trigger fired, but target validator does NOT use FastLane).
    UrgentPgaFallback { reason: TriggerReason },
}

#[derive(Clone, Debug)]
pub struct CadenceSnapshot {
    pub current_block: u64,
    pub last_sent_block: Option<u64>,
    /// Current valuation prices (USD) per active token.
    pub current_prices_usd: Vec<f64>,
    /// Last submitted valuation prices (USD) per active token (`None` before first send).
    pub last_sent_prices_usd: Option<Vec<f64>>,
    /// Effective half-spread or total spread (in bps) per active token for `spread_move_pct`.
    pub effective_spreads_bps: Vec<f64>,
    /// Whether each token is currently valid/active for trigger evaluation.
    pub token_active: Vec<bool>,
    /// Desired onchain trading-side bitmask (2 bits per token: bid at 2*i, ask at 2*i+1).
    pub current_sides_mask: u64,
    /// Confirmed (or latest submitted) onchain trading-side bitmask (`None` before first sync).
    pub last_sides_mask: Option<u64>,
    /// Whether the upcoming target block's validator is FastLane-enabled (`None` if unknown).
    pub target_validator_fastlane: Option<bool>,
}

/// Zero-allocation borrowed view of [`CadenceSnapshot`] for hot-path cadence evaluation.
#[derive(Clone, Copy, Debug)]
pub struct CadenceSnapshotRef<'a> {
    pub current_block: u64,
    pub last_sent_block: Option<u64>,
    pub current_prices_usd: &'a [f64],
    pub last_sent_prices_usd: Option<&'a [f64]>,
    pub effective_spreads_bps: &'a [f64],
    pub token_active: &'a [bool],
    pub current_sides_mask: u64,
    pub last_sides_mask: Option<u64>,
    pub target_validator_fastlane: Option<bool>,
}

pub fn evaluate_cadence(cfg: &CadenceConfig, snap: &CadenceSnapshot) -> UpdateRoute {
    evaluate_cadence_ref(
        cfg,
        &CadenceSnapshotRef {
            current_block: snap.current_block,
            last_sent_block: snap.last_sent_block,
            current_prices_usd: &snap.current_prices_usd,
            last_sent_prices_usd: snap.last_sent_prices_usd.as_deref(),
            effective_spreads_bps: &snap.effective_spreads_bps,
            token_active: &snap.token_active,
            current_sides_mask: snap.current_sides_mask,
            last_sides_mask: snap.last_sides_mask,
            target_validator_fastlane: snap.target_validator_fastlane,
        },
    )
}

/// Allocation-free counterpart to [`evaluate_cadence`] borrowing slice fields directly.
pub fn evaluate_cadence_ref(cfg: &CadenceConfig, snap: &CadenceSnapshotRef<'_>) -> UpdateRoute {
    // 0. Side-mask transitions ALWAYS take priority over heartbeat/price thresholds!
    //    - Pulling/disabling any previously live side (including going all-zero!) is URGENT
    //      so stale/invalidated quotes are pulled immediately rather than waiting for `maxAge`.
    //    - Re-enabling a side at an unchanged price immediately triggers on the regular lane.
    if let Some(prev_sides) = snap.last_sides_mask {
        if prev_sides != snap.current_sides_mask {
            let reason = TriggerReason::SidesChanged {
                previous: prev_sides,
                next: snap.current_sides_mask,
            };
            let disabling_live_side = (prev_sides & !snap.current_sides_mask) != 0;
            if disabling_live_side && cfg.fastlane.enabled {
                return if snap.target_validator_fastlane == Some(true) {
                    UpdateRoute::UrgentFastLane { reason }
                } else {
                    UpdateRoute::UrgentPgaFallback { reason }
                };
            }
            return UpdateRoute::RegularDirect { reason };
        }
        // If all sides are already off onchain AND still desired off, do not burn gas heartbeating.
        if snap.current_sides_mask == 0 {
            return UpdateRoute::Skip;
        }
    }

    // First publication always goes out immediately on the regular lane.
    let (Some(last_block), Some(last_prices)) = (snap.last_sent_block, snap.last_sent_prices_usd) else {
        if snap.current_sides_mask != 0 && snap.token_active.iter().any(|&a| a) {
            return UpdateRoute::RegularDirect {
                reason: TriggerReason::InitialBootstrap,
            };
        }
        return UpdateRoute::Skip;
    };

    if last_prices.len() != snap.current_prices_usd.len() {
        return UpdateRoute::RegularDirect {
            reason: TriggerReason::InitialBootstrap,
        };
    }

    let elapsed_blocks = snap.current_block.saturating_sub(last_block);

    // 1. Check FastLane trigger thresholds first (higher urgency).
    if cfg.fastlane.enabled
        && let Some(reason) = check_thresholds(&cfg.fastlane.triggers, elapsed_blocks, snap, last_prices) {
            return if snap.target_validator_fastlane == Some(true) {
                UpdateRoute::UrgentFastLane { reason }
            } else {
                UpdateRoute::UrgentPgaFallback { reason }
            };
        }

    // 2. Check regular trigger thresholds (defaults: 3 blocks, 6 bps, 30% of spread).
    if let Some(reason) = check_thresholds(&cfg.regular, elapsed_blocks, snap, last_prices) {
        return UpdateRoute::RegularDirect { reason };
    }

    UpdateRoute::Skip
}

fn check_thresholds(
    thresholds: &TriggerThresholds,
    elapsed_blocks: u64,
    snap: &CadenceSnapshotRef<'_>,
    last_prices: &[f64],
) -> Option<TriggerReason> {
    if let Some(max_blocks) = thresholds.max_blocks
        && max_blocks > 0 && elapsed_blocks >= max_blocks {
            return Some(TriggerReason::MaxBlocks {
                elapsed: elapsed_blocks,
                threshold: max_blocks,
            });
        }

    for (i, (&curr, &prev)) in snap.current_prices_usd.iter().zip(last_prices.iter()).enumerate() {
        if !snap.token_active.get(i).copied().unwrap_or(false) {
            continue;
        }
        if !prev.is_finite() || !curr.is_finite() || prev <= 0.0 || curr <= 0.0 {
            continue;
        }
        let move_bps = ((curr - prev).abs() / prev) * 10_000.0;

        if let Some(bps_thresh) = thresholds.price_move_bps
            && bps_thresh > 0.0 && move_bps >= bps_thresh {
                return Some(TriggerReason::PriceMoveBps {
                    token_index: i,
                    move_bps_x100: (move_bps * 100.0).round() as u64,
                });
            }

        if let Some(spread_pct_thresh) = thresholds.spread_move_pct {
            let spread_bps = snap.effective_spreads_bps.get(i).copied().unwrap_or(0.0);
            if spread_pct_thresh > 0.0 && spread_bps > 0.0 {
                let pct_of_spread = (move_bps / spread_bps) * 100.0;
                if pct_of_spread >= spread_pct_thresh {
                    return Some(TriggerReason::SpreadMovePct {
                        token_index: i,
                        move_pct_x100: (pct_of_spread * 100.0).round() as u64,
                    });
                }
            }
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_trigger_at_3_blocks_6_bps_or_30_pct_spread() {
        let cfg = CadenceConfig::default();
        assert_eq!(cfg.regular.max_blocks, Some(3));
        assert_eq!(cfg.regular.price_move_bps, Some(6.0));
        assert_eq!(cfg.regular.spread_move_pct, Some(30.0));

        // Quiet: 2 blocks elapsed, 1 bp move on 20 bp spread -> Skip
        let snap = CadenceSnapshot {
            current_block: 102,
            last_sent_block: Some(100),
            current_prices_usd: vec![1.0, 2000.2], // 1 bp
            last_sent_prices_usd: Some(vec![1.0, 2000.0]),
            effective_spreads_bps: vec![20.0, 20.0],
            token_active: vec![true, true],
            current_sides_mask: 0x0f,
            last_sides_mask: Some(0x0f),
            target_validator_fastlane: Some(true),
        };
        assert_eq!(evaluate_cadence(&cfg, &snap), UpdateRoute::Skip);

        // Pulling sides to 0 (all-off invalidation) MUST trigger urgently!
        let mut s_pull = snap.clone();
        s_pull.current_sides_mask = 0x00;
        s_pull.token_active = vec![false, false];
        assert!(matches!(
            evaluate_cadence(&cfg, &s_pull),
            UpdateRoute::UrgentFastLane {
                reason: TriggerReason::SidesChanged { previous: 0x0f, next: 0x00 }
            }
        ));

        // Once already 0 onchain and still 0, skip (no idle heartbeat spam)
        s_pull.last_sides_mask = Some(0x00);
        assert_eq!(evaluate_cadence(&cfg, &s_pull), UpdateRoute::Skip);

        // Recovery at an unchanged price immediately re-enables!
        let mut s_recover = snap.clone();
        s_recover.last_sides_mask = Some(0x03);
        s_recover.current_sides_mask = 0x0f;
        s_recover.current_prices_usd = vec![1.0, 2000.0];
        assert!(matches!(
            evaluate_cadence(&cfg, &s_recover),
            UpdateRoute::RegularDirect {
                reason: TriggerReason::SidesChanged { previous: 0x03, next: 0x0f }
            }
        ));

        // 3 blocks elapsed -> RegularDirect
        let mut s_blocks = snap.clone();
        s_blocks.current_block = 103;
        assert!(matches!(
            evaluate_cadence(&cfg, &s_blocks),
            UpdateRoute::RegularDirect {
                reason: TriggerReason::MaxBlocks { elapsed: 3, threshold: 3 }
            }
        ));

        // 6.5 bp move on wide 40 bp spread -> RegularDirect (below 10 bp FastLane threshold)
        let mut s_bps = snap.clone();
        s_bps.effective_spreads_bps = vec![40.0, 40.0];
        s_bps.current_prices_usd = vec![1.0, 2001.3]; // 6.5 bp
        assert!(matches!(
            evaluate_cadence(&cfg, &s_bps),
            UpdateRoute::RegularDirect {
                reason: TriggerReason::PriceMoveBps { token_index: 1, .. }
            }
        ));

        // 3.5 bp move on tight 10 bp spread = 35% of spread (>= 30% regular, < 50% FastLane) -> RegularDirect
        let mut s_spread = snap.clone();
        s_spread.effective_spreads_bps = vec![10.0, 10.0];
        s_spread.current_prices_usd = vec![1.0, 2000.7]; // 3.5 bp = 35% of 10 bp
        assert!(matches!(
            evaluate_cadence(&cfg, &s_spread),
            UpdateRoute::RegularDirect {
                reason: TriggerReason::SpreadMovePct { token_index: 1, .. }
            }
        ));

        // 12 bp move -> FastLane when validator supports FastLane, PGA fallback when it doesn't!
        let mut s_fl = snap.clone();
        s_fl.current_prices_usd = vec![1.0, 2002.4]; // 12 bp
        s_fl.target_validator_fastlane = Some(true);
        assert!(matches!(
            evaluate_cadence(&cfg, &s_fl),
            UpdateRoute::UrgentFastLane { .. }
        ));

        s_fl.target_validator_fastlane = Some(false);
        assert!(matches!(
            evaluate_cadence(&cfg, &s_fl),
            UpdateRoute::UrgentPgaFallback { .. }
        ));
    }
}
