//! Maker publication lanes (prices, risk, wrappers, xStock multipliers, gas calibration)
//! and pluggable Taker execution dispatch off `SharedRuntime`.

use super::planning::{build_price_plan, build_risk_input, build_wrapper_input, PricePlan};
use super::tracker::{ConfirmedRiskMeta, LANE_PRICES, LANE_RISK, LANE_WRAPPERS, PendingLaneTx};
use super::{SharedRuntime, TakerPairMeta};
use crate::modules::TakerPlanContext;
use crate::rpc::BlockHead;
use anyhow::{Context, Result, anyhow};
use prop_amm_core::cadence::{CadenceSnapshot, UpdateRoute};
use prop_amm_core::config::{BorrowsMode, ShadowMode};
use prop_amm_core::modules::{
    MaintenancePricingContext, MaintenanceTxKind, MakerExecutionPrice, MakerPricingContext,
    MakerTimingContext, TxExecutionRequest, TxKind, TxRouteIntent, TxSubmissionReceipt,
};
use prop_amm_core::signer::{AccessListEntry, base_fee_cap};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::taker::TakerPayment;
use prop_amm_core::wire::{
    encode_execute_taker_call, encode_execute_taker_with_prices_call, encode_price_usd,
    encode_single_bytes_call, encode_sync_multipliers_call, format_address, next_price_sequence,
    pack_prices_payload, pack_risk_params_payload, pack_wrapper_params_payload,
    price_push_access_list_keys,
};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::task::JoinSet;
use tracing::{info, warn};

pub(super) struct EvaluatedMakerPriceRoute {
    pub(super) route: UpdateRoute,
    pub(super) target_block: u64,
    pub(super) valid_until_block: u64,
    pub(super) priced: MakerExecutionPrice,
    pub(super) gas_limit: u64,
    pub(super) lane_name: &'static str,
    pub(super) bid_wei: u128,
}

impl SharedRuntime {
    fn first_updater_address(&self) -> Option<[u8; 20]> {
        self.sender_pool.as_ref().and_then(|pool_arc| {
            let pool = pool_arc.lock().expect("sender pool lock");
            pool.addresses().first().copied()
        })
    }

    fn maker_price_access_list(&self, token_count: usize) -> Vec<AccessListEntry> {
        if self.cfg.gas.use_access_list {
            vec![AccessListEntry {
                address: self.prop_amm,
                storage_keys: price_push_access_list_keys(token_count),
            }]
        } else {
            Vec::new()
        }
    }

    /// Evaluates Maker send timing + validator FastLane eligibility + gas scaling + execution pricing.
    /// Shared identically by live `maybe_publish_prices` and local shadow `maybe_simulate_local_price_push`.
    pub(super) fn evaluate_maker_price_route(
        &self,
        head: &BlockHead,
        snap: &DecodedPoolSnapshot,
        plan: &PricePlan,
        baseline: (Option<u64>, Option<Vec<f64>>, Option<u64>),
        is_shadow_local: bool,
    ) -> Option<EvaluatedMakerPriceRoute> {
        let (last_sent_block, last_sent_prices, last_sides_mask) = baseline;
        let lookahead_target = head.block_number + self.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let leader_stale =
            Duration::from_millis(self.cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
        let target_fastlane = self.leader.is_fastlane_enabled(lookahead_target, leader_stale);

        let cadence_snap = CadenceSnapshot {
            current_block: head.block_number,
            last_sent_block,
            current_prices_usd: plan.prices_usd.clone(),
            last_sent_prices_usd: last_sent_prices,
            effective_spreads_bps: plan.effective_spreads_bps.clone(),
            token_active: plan.token_active.clone(),
            current_sides_mask: plan.sides_mask,
            last_sides_mask,
            target_validator_fastlane: target_fastlane,
        };

        let timing_decision = self.timing.decide_maker_send(&MakerTimingContext {
            cadence: &cadence_snap,
            is_shadow_local,
        });
        let mut route = timing_decision.route;
        if route == UpdateRoute::Skip {
            return None;
        }
        let target_block = timing_decision.target_block;
        let valid_until_block = timing_decision.valid_until_block;
        let actual_target_fastlane = if target_block == lookahead_target {
            target_fastlane
        } else {
            self.leader.is_fastlane_enabled(target_block, leader_stale)
        };
        if let UpdateRoute::UrgentFastLane { reason } = &route
            && actual_target_fastlane != Some(true)
        {
            route = UpdateRoute::UrgentPgaFallback { reason: reason.clone() };
        }

        let scaled = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(snap.registry_generation, snap.token_count, snap.category_count)
        };
        let pick_gas = |fastlane: bool| match (fastlane, self.cfg.gas.use_access_list) {
            (true, true) => scaled.price_push_fastlane_access_list,
            (true, false) => scaled.price_push_fastlane,
            (false, true) => scaled.price_push_access_list,
            (false, false) => scaled.price_push_direct,
        };
        let initial_gas_limit = pick_gas(matches!(route, UpdateRoute::UrgentFastLane { .. }));

        let priced = self.pricing.price_maker_update(&MakerPricingContext {
            route: &route,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            target_block,
            valid_until_block,
            gas_limit: initial_gas_limit,
            fastlane_available: actual_target_fastlane,
        });

        let gas_limit = pick_gas(priced.use_fastlane);
        let (lane_name, bid_wei) = if priced.use_fastlane {
            ("fastlane", priced.fastlane_bid_wei)
        } else {
            let name = match &route {
                UpdateRoute::UrgentPgaFallback { .. } | UpdateRoute::UrgentFastLane { .. } => {
                    "pga_fallback"
                }
                _ => "regular",
            };
            (name, 0)
        };

        Some(EvaluatedMakerPriceRoute {
            route,
            target_block,
            valid_until_block,
            priced,
            gas_limit,
            lane_name,
            bid_wei,
        })
    }


    pub(super) async fn calibrate_gas_limits(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> bool {
        let Some(from) = self.first_updater_address() else {
            return false;
        };
        let packed_prices: Vec<u64> = snap
            .tokens
            .iter()
            .map(|t| {
                if t.packed_price != 0 {
                    t.packed_price
                } else {
                    encode_price_usd(1.0).unwrap_or(2_000_000)
                }
            })
            .collect();
        let next_seq = next_price_sequence(snap.price_sequence);
        let valid_until =
            (head.block_number + u64::from(self.cfg.cadence.max_price_tx_age_blocks.max(2))) as u32;
        let Ok(payload) = pack_prices_payload(
            next_seq,
            true,
            snap.sides_mask,
            snap.registry_generation,
            valid_until,
            &packed_prices,
        ) else {
            return false;
        };
        let calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);
        let al = self.maker_price_access_list(snap.token_count);
        match self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &al).await {
            Ok(est) => {
                let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                scaler.observe_price_gas(snap.registry_generation, est, self.cfg.gas.use_access_list);
                info!(
                    generation = snap.registry_generation,
                    tokens = snap.token_count,
                    use_access_list = self.cfg.gas.use_access_list,
                    estimated_price_gas = est,
                    "calibrated auto-scaled price push gas limit via eth_estimateGas"
                );
                true
            }
            Err(err) => {
                warn!(
                    generation = snap.registry_generation,
                    error = %err,
                    "price push eth_estimateGas calibration failed; will retry"
                );
                false
            }
        }
    }

    pub(super) async fn maybe_publish_prices(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let plan = match build_price_plan(&self.cfg, snap, &self.valuations, &self.shorts) {
            Ok(p) => p,
            Err(err) => {
                warn!(error = %err, "cannot build valid price plan; skipping price update");
                return;
            }
        };
        // Urgent stop-quoting transitions MUST NEVER be delayed by price-lane backoff!
        let disabling_live_side = (snap.sides_mask & !plan.sides_mask) != 0;
        let baseline = {
            let trk = self.tracker.lock().expect("tracker lock");
            if !disabling_live_side && trk.is_backed_off(LANE_PRICES) {
                return;
            }
            trk.cadence_baseline(snap, head.block_number)
        };

        let Some(eval) = self.evaluate_maker_price_route(head, snap, &plan, baseline, false) else {
            return;
        };
        let Ok(valid_until_u32) = u32::try_from(eval.valid_until_block) else {
            return;
        };

        // Atomically reserve the next admissible price sequence BEFORE any async broadcast
        // so concurrent Maker and price-bundled Taker submissions can never collide on sequence!
        let Some((reservation_id, seq)) = ({
            let mut trk = self.tracker.lock().expect("tracker lock");
            if !disabling_live_side && trk.is_backed_off(LANE_PRICES) {
                None
            } else {
                trk.reserve_price_sequence(
                    snap.price_sequence,
                    snap.registry_generation,
                    eval.valid_until_block,
                    head.block_number,
                    plan.sides_mask,
                    plan.prices_usd.clone(),
                )
            }
        }) else {
            warn!(
                canonical_seq = snap.price_sequence,
                "pending price updates filled contract sequence window; awaiting inclusion/expiry"
            );
            return;
        };

        let payload = match pack_prices_payload(
            seq,
            true,
            plan.sides_mask,
            snap.registry_generation,
            valid_until_u32,
            &plan.packed_prices,
        ) {
            Ok(p) => p,
            Err(err) => {
                self.tracker
                    .lock()
                    .expect("tracker lock")
                    .cancel_price_reservation(reservation_id);
                warn!(error = %err, "failed to pack pushPrices payload");
                return;
            }
        };
        let push_calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);
        let access_list = self.maker_price_access_list(snap.token_count);
        let tx_route = if eval.priced.use_fastlane {
            // FastLane's auction treats `targetBlockNumber` as an expiry block (`block.number <= targetBlockNumber`);
            // align it with `valid_until_block` so a 1-block propagation delay never reverts urgent updates!
            TxRouteIntent::FastLaneBid {
                auction_address: self.fastlane_auction,
                bid_wei: eval.bid_wei,
                expiry_block: eval.valid_until_block.max(eval.target_block),
            }
        } else {
            TxRouteIntent::DirectPga
        };

        let exec_req = TxExecutionRequest {
            kind: TxKind::MakerPrices,
            route: tx_route,
            target_contract: self.prop_amm,
            calldata: push_calldata,
            value_wei: 0,
            gas_limit: eval.gas_limit,
            priority_fee_wei: eval.priced.priority_fee_wei,
            max_fee_per_gas_wei: eval.priced.max_fee_per_gas_wei,
            max_effective_tip_cap: eval.priced.max_effective_tip_cap,
            access_list,
            head_block: head.block_number,
            target_block: eval.target_block,
        };

        match self
            .submit_updater_tx(exec_req, Some(LANE_PRICES), Some(seq), None, None)
            .await
        {
            Ok(rcpt) => {
                {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.commit_price_reservation(reservation_id, rcpt.tx_hash);
                }
                self.metrics.on_maker_price_push(
                    eval.lane_name,
                    eval.gas_limit,
                    eval.bid_wei,
                    rcpt.effective_priority_fee_wei,
                    plan.sides_mask,
                    false,
                );
                info!(
                    lane = eval.lane_name,
                    reason = ?eval.route,
                    seq,
                    valid_until = eval.valid_until_block,
                    sides = format!("0x{:x}", plan.sides_mask),
                    block = head.block_number,
                    gas_limit = eval.gas_limit,
                    tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
                    "submitted PropAMM price update"
                );
            }
            Err(err) => {
                {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.cancel_price_reservation(reservation_id);
                    trk.record_failure(LANE_PRICES);
                }
                warn!(lane = eval.lane_name, error = %err, "price update submission failed");
            }
        }
    }


    pub(super) async fn maybe_run_taker(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        if !self.taker.is_enabled() {
            return;
        }

        let can_bundle_prices = self.shadow_mode == ShadowMode::Off
            && self.cfg.taker.bundle_fresh_prices
            && {
                let trk = self.tracker.lock().expect("tracker lock");
                !trk.is_backed_off(LANE_PRICES)
                    && trk.next_admissible_price_sequence(snap.price_sequence).is_some()
            };
        let Some(plan) = self
            .taker
            .plan_execution(&TakerPlanContext {
                cfg: &self.cfg,
                rpc: &self.rpc,
                leader: &self.leader,
                latest_head: &self.latest_head,
                latest_snap: &self.latest_snap,
                head,
                snap,
                prop_amm: self.prop_amm,
                wmon: self.wmon,
                valuations: &self.valuations,
                market_rates: &self.market_rates,
                shorts: &self.shorts,
                can_bundle_prices,
                shadow_mode: self.shadow_mode,
                pricing: self.pricing.as_ref(),
                timing: self.timing.as_ref(),
            })
            .await
        else {
            return;
        };

        // Publisher-level authorization guard: protects against buggy custom `TakerModule`s
        // returning `should_fire == false`, empty calldata, zero gas, or expired validity windows!
        if !plan.decision.should_fire
            || plan.outer_gas_limit == 0
            || plan.taker_calldata.is_empty()
            || plan.tokens_touched.is_empty()
            || plan.valid_until_block < plan.fresh_head.block_number
        {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                should_fire = plan.decision.should_fire,
                reason = plan.decision.reason,
                gas_limit = plan.outer_gas_limit,
                valid_until = plan.valid_until_block,
                head_block = plan.fresh_head.block_number,
                "publisher rejected unauthorized or malformed TakerExecutionPlan"
            );
            return;
        }

        // In BOTH Local and Onchain shadow modes, NEVER submit any real taker transaction!
        if self.shadow_mode != ShadowMode::Off {
            self.taker.on_attempt_dispatched(plan.pair_key);
            let (sim_fills, sim_net_total) = {
                let mut vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
                vs.sim_taker_fills = vs.sim_taker_fills.saturating_add(1);
                vs.sim_taker_net_surplus_usd += plan.decision.net_surplus_usd;
                (vs.sim_taker_fills, vs.sim_taker_net_surplus_usd)
            };
            let tag = if self.shadow_mode == ShadowMode::Local {
                "[SHADOW-LOCAL]"
            } else {
                "[SHADOW-ONCHAIN]"
            };
            let (route_name, payment_desc, bid_or_tip_mon) = match plan.decision.payment {
                TakerPayment::FastLane { bid_wei } => (
                    "taker_fastlane",
                    format!("fastlane_bid={:.5} MON", (bid_wei as f64) / 1e18),
                    (bid_wei as f64) / 1e18,
                ),
                TakerPayment::DirectPga { priority_fee_wei } => (
                    "taker_pga",
                    format!("pga_tip={:.2} gwei", (priority_fee_wei as f64) / 1e9),
                    ((u128::from(plan.outer_gas_limit).saturating_mul(priority_fee_wei)) as f64) / 1e18,
                ),
            };
            self.metrics.on_taker_attempt(
                &plan.pair_label,
                route_name,
                plan.expected_surplus_usd,
                plan.decision.net_surplus_usd,
                bid_or_tip_mon,
                true,
            );
            info!(
                module = self.taker.name(),
                mode = %self.shadow_mode,
                route = route_name,
                pair = %plan.pair_label,
                amount_in_raw = plan.amount_in_raw,
                expected_gross_out = format!("{:.6}", plan.expected_gross_out_human),
                expected_net_out = format!("{:.6}", plan.expected_net_out_human),
                planned_min_out_raw = plan.planned_min_amount_out_raw,
                protocol_fee_usd = format!("{:.4}", plan.protocol_fee_usd),
                expected_surplus_usd = format!("{:.4}", plan.expected_surplus_usd),
                gas_hurdle_usd = format!("{:.4}", plan.decision.min_gas_hurdle_usd),
                net_surplus_usd = format!("{:.4}", plan.decision.net_surplus_usd),
                payment = %payment_desc,
                outer_gas_limit = plan.outer_gas_limit,
                onchain_sized = plan.used_onchain_sizing,
                total_sim_fills = sim_fills,
                cum_sim_net_usd = format!("{:.4}", sim_net_total),
                "{tag} simulated taker fill (trades disabled; no taker tx sent)"
            );
            return;
        }

        let valid_until_block = plan.valid_until_block;
        // Re-check latest pool state against generation/pause right before reserving & submitting.
        let latest_snap = self.latest_snap.read().expect("latest_snap lock").clone();
        if latest_snap.paused
            || latest_snap.taker_contract == [0u8; 20]
            || (latest_snap.registry_generation != 0
                && latest_snap.registry_generation != snap.registry_generation)
        {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                "aborting taker submission: pool paused, unset takerContract, or generation changed"
            );
            return;
        }
        let canon_price_seq = if latest_snap.registry_generation == snap.registry_generation {
            latest_snap.price_sequence
        } else {
            snap.price_sequence
        };

        // Optionally bundle the exact coherent post-HTTP PricePlan via `PropAMM.executeTakerWithPrices`,
        // using atomic sequence reservation so Maker & Taker never collide on the same sequence!
        // NEVER silently downgrade a price-dependent taker trade to plain `executeTaker`!
        let mut bundled_reservation_id: Option<u64> = None;
        let mut bundled_price_seq: Option<u16> = None;
        let prop_amm_calldata = if let Some(price_plan) = plan.bundled_price_plan {
            let reserved = {
                let mut trk = self.tracker.lock().expect("tracker lock");
                if trk.is_backed_off(LANE_PRICES) {
                    None
                } else {
                    trk.reserve_price_sequence(
                        canon_price_seq,
                        snap.registry_generation,
                        valid_until_block,
                        plan.fresh_head.block_number,
                        price_plan.sides_mask,
                        price_plan.prices_usd.clone(),
                    )
                }
            };
            if let Some((res_id, seq)) = reserved {
                if let Ok(valid_until_u32) = u32::try_from(valid_until_block)
                    && let Ok(packed_prices) = pack_prices_payload(
                        seq,
                        true,
                        price_plan.sides_mask,
                        snap.registry_generation,
                        valid_until_u32,
                        &price_plan.packed_prices,
                    )
                {
                    bundled_reservation_id = Some(res_id);
                    bundled_price_seq = Some(seq);
                    encode_execute_taker_with_prices_call(
                        &plan.tokens_touched,
                        &plan.taker_calldata,
                        &packed_prices,
                        0,
                    )
                } else {
                    self.tracker
                        .lock()
                        .expect("tracker lock")
                        .cancel_price_reservation(res_id);
                    if plan.requires_bundled_prices {
                        warn!(
                            module = self.taker.name(),
                            pair = %plan.pair_label,
                            "aborting price-dependent taker tx: failed packing bundled prices"
                        );
                        return;
                    }
                    encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
                }
            } else if plan.requires_bundled_prices {
                warn!(
                    module = self.taker.name(),
                    pair = %plan.pair_label,
                    "aborting price-dependent taker tx: bundled price sequence unavailable"
                );
                return;
            } else {
                encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
            }
        } else if plan.requires_bundled_prices {
            warn!(
                module = self.taker.name(),
                pair = %plan.pair_label,
                "aborting price-dependent taker tx: no bundled price plan"
            );
            return;
        } else {
            encode_execute_taker_call(&plan.tokens_touched, &plan.taker_calldata)
        };

        let (tx_route, tip_wei, route_name, bid_or_tip_mon) = match plan.decision.payment {
            TakerPayment::FastLane { bid_wei } => (
                TxRouteIntent::FastLaneBid {
                    auction_address: self.fastlane_auction,
                    bid_wei,
                    expiry_block: valid_until_block.max(plan.target_block),
                },
                plan.min_pga_tip_wei,
                "taker_fastlane",
                (bid_wei as f64) / 1e18,
            ),
            TakerPayment::DirectPga { priority_fee_wei } => (
                TxRouteIntent::DirectPga,
                priority_fee_wei,
                "taker_pga",
                ((u128::from(plan.outer_gas_limit).saturating_mul(priority_fee_wei)) as f64) / 1e18,
            ),
        };
        let fee_cap = base_fee_cap(
            plan.fresh_head.base_fee_wei,
            self.cfg.gas.base_fee_headroom_blocks,
        )
        .saturating_add(tip_wei)
        .max(tip_wei);

        let pub_lane = bundled_reservation_id.map(|_| LANE_PRICES);
        let exec_req = TxExecutionRequest {
            kind: TxKind::TakerSwap,
            route: tx_route,
            target_contract: self.prop_amm,
            calldata: prop_amm_calldata,
            value_wei: 0,
            gas_limit: plan.outer_gas_limit,
            priority_fee_wei: tip_wei,
            max_fee_per_gas_wei: fee_cap,
            max_effective_tip_cap: Some(plan.decision.max_allowed_tip_wei),
            access_list: Vec::new(),
            head_block: plan.fresh_head.block_number,
            target_block: plan.target_block,
        };
        match self
            .submit_updater_tx(
                exec_req,
                pub_lane,
                bundled_price_seq,
                None,
                Some(TakerPairMeta {
                    key: plan.pair_key,
                    label: plan.pair_label.clone(),
                }),
            )
            .await
        {
            Ok(rcpt) => {
                if let Some(res_id) = bundled_reservation_id {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.commit_price_reservation(res_id, rcpt.tx_hash);
                }
                // Only set pair cooldown on broadcast; backoff reset waits for confirmed receipt!
                self.taker.on_attempt_dispatched(plan.pair_key);
                self.metrics.on_taker_attempt(
                    &plan.pair_label,
                    route_name,
                    plan.expected_surplus_usd,
                    plan.decision.net_surplus_usd,
                    bid_or_tip_mon,
                    false,
                );
                info!(
                    module = self.taker.name(),
                    route = route_name,
                    pair = %plan.pair_label,
                    amount_in = plan.amount_in_raw,
                    expected_surplus_usd = format!("{:.4}", plan.expected_surplus_usd),
                    net_surplus_usd = format!("{:.4}", plan.decision.net_surplus_usd),
                    gas_limit = plan.outer_gas_limit,
                    onchain_sized = plan.used_onchain_sizing,
                    tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
                    "submitted taker transaction"
                );
            }
            Err(err) => {
                if let Some(res_id) = bundled_reservation_id {
                    let mut trk = self.tracker.lock().expect("tracker lock");
                    trk.cancel_price_reservation(res_id);
                }
                self.taker.on_dispatch_error(plan.pair_key);
                warn!(
                    module = self.taker.name(),
                    route = route_name,
                    pair = %plan.pair_label,
                    error = %err,
                    "taker submission failed"
                );
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn submit_maintenance_tx(
        &self,
        head: &BlockHead,
        maint_kind: MaintenanceTxKind,
        tx_kind: TxKind,
        calldata: Vec<u8>,
        gas_limit: u64,
        publication_lane: Option<u8>,
        risk_meta: Option<ConfirmedRiskMeta>,
    ) -> Result<TxSubmissionReceipt> {
        let fee = self.pricing.price_maintenance_tx(&MaintenancePricingContext {
            kind: maint_kind,
            base_fee_wei: head.base_fee_wei,
            block_number: head.block_number,
            gas_limit,
        });
        self.submit_updater_tx(
            TxExecutionRequest {
                kind: tx_kind,
                route: TxRouteIntent::DirectPga,
                target_contract: self.prop_amm,
                calldata,
                value_wei: 0,
                gas_limit,
                priority_fee_wei: fee.priority_fee_wei,
                max_fee_per_gas_wei: fee.max_fee_per_gas_wei,
                max_effective_tip_cap: None,
                access_list: Vec::new(),
                head_block: head.block_number,
                target_block: head.block_number + 1,
            },
            publication_lane,
            None,
            risk_meta,
            None,
        )
        .await
    }

    pub(super) async fn publish_risk(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let block_tag = head.block_tag();
        let shorts_rev_snapshot = self.shorts.revision();
        let clears_capital_refresh = self.pending_capital_risk_refresh.load(Ordering::Acquire);

        // Read all configured onchain lending liabilities AND posted collateral concurrently pinned
        // to the EXACT same block_tag so net Kelly exposure (`wallet + collateral - debt`) is exact!
        // Unlisted Neverland tokens (e.g. xStocks) return 0 cleanly; any actual RPC/ABI error fails closed!
        let mut onchain_debt_by_addr: HashMap<[u8; 20], f64> = HashMap::new();
        let mut onchain_collateral_by_addr: HashMap<[u8; 20], f64> = HashMap::new();
        if matches!(self.cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
            if self.cfg.risk.neverland_enabled && snap.neverland_provider != [0u8; 20] {
                let mut set: JoinSet<Result<([u8; 20], u8, u128)>> = JoinSet::new();
                for tok in &snap.tokens {
                    let rpc = self.rpc.clone();
                    let provider = snap.neverland_provider;
                    let asset = tok.address;
                    let decimals = tok.decimals;
                    let prop_amm = self.prop_amm;
                    let tag = block_tag.clone();
                    let blk = head.block_number;
                    set.spawn(async move {
                        let raw = rpc
                            .read_neverland_variable_debt_at(provider, asset, prop_amm, &tag)
                            .await
                            .with_context(|| {
                                format!(
                                    "Neverland debt RPC failed for token {} at block {}",
                                    format_address(&asset),
                                    blk
                                )
                            })?;
                        Ok((asset, decimals, raw))
                    });
                }
                let col_task = if snap.neverland_collateral != [0u8; 20]
                    && let Some(col_tok) = snap.tokens.iter().find(|t| t.address == snap.neverland_collateral)
                {
                    let rpc = self.rpc.clone();
                    let prop_amm = self.prop_amm;
                    let col_asset = col_tok.address;
                    let col_dec = col_tok.decimals;
                    let tag = block_tag.clone();
                    Some(tokio::spawn(async move {
                        let pos = rpc
                            .read_neverland_reserve_position_at(prop_amm, col_asset, &tag)
                            .await
                            .with_context(|| {
                                format!(
                                    "Neverland collateral RPC failed for {}",
                                    format_address(&col_asset)
                                )
                            })?;
                        Ok::<([u8; 20], u8, u128), anyhow::Error>((
                            col_asset,
                            col_dec,
                            pos.current_a_token_balance,
                        ))
                    }))
                } else {
                    None
                };

                while let Some(joined) = set.join_next().await {
                    let (asset, decimals, raw_debt) =
                        joined.context("Neverland debt task panicked")??;
                    if raw_debt > 0 {
                        let units = (raw_debt as f64) / 10f64.powi(i32::from(decimals));
                        *onchain_debt_by_addr.entry(asset).or_default() += units;
                    }
                }
                if let Some(ct) = col_task {
                    let (col_asset, col_dec, raw_col) =
                        ct.await.context("Neverland collateral task panicked")??;
                    if raw_col > 0 {
                        let units = (raw_col as f64) / 10f64.powi(i32::from(col_dec));
                        *onchain_collateral_by_addr.entry(col_asset).or_default() += units;
                    }
                }
            }
            if self.cfg.risk.euler_enabled && snap.euler_evc != [0u8; 20] {
                let vaults = self
                    .rpc
                    .read_euler_vaults_at(self.prop_amm, &block_tag)
                    .await
                    .context("Euler getEulerVaults() RPC failed")?;
                // Use lightweight `getEulerVaultBalances()` (no `accountLiquidity` / Euler oracle call!)
                // so unregistered controllers, multi-vault setups, or oracle hiccups never block `pushRiskParams`.
                type EulerBalTask = Result<([u8; 20], crate::rpc::EulerVaultBalances)>;
                let mut set: JoinSet<EulerBalTask> = JoinSet::new();
                for vault in vaults {
                    let rpc = self.rpc.clone();
                    let prop_amm = self.prop_amm;
                    let tag = block_tag.clone();
                    set.spawn(async move {
                        let bal = rpc
                            .read_euler_vault_balances_at(prop_amm, vault, &tag)
                            .await
                            .with_context(|| {
                                format!(
                                    "Euler balances RPC failed for vault {}",
                                    format_address(&vault)
                                )
                            })?;
                        Ok((vault, bal))
                    });
                }
                let mut seen_euler_col_vaults: HashSet<[u8; 20]> = HashSet::new();
                while let Some(joined) = set.join_next().await {
                    let (vault, bal) = joined.context("Euler balances task panicked")??;
                    let debt_tok = snap.tokens.iter().find(|t| t.address == bal.debt_asset).ok_or_else(|| {
                        anyhow!(
                            "Euler vault {} debt asset {} is not in active registry",
                            format_address(&vault),
                            format_address(&bal.debt_asset)
                        )
                    })?;
                    if bal.debt_assets > 0 {
                        let units = (bal.debt_assets as f64) / 10f64.powi(i32::from(debt_tok.decimals));
                        *onchain_debt_by_addr.entry(bal.debt_asset).or_default() += units;
                    }
                    // Deduplicate by `collateral_vault` in case multiple liability vaults share one collateral vault!
                    if bal.collateral_assets > 0
                        && seen_euler_col_vaults.insert(bal.collateral_vault)
                        && let Some(col_tok) = snap.tokens.iter().find(|t| t.address == bal.collateral_asset)
                    {
                        let units = (bal.collateral_assets as f64) / 10f64.powi(i32::from(col_tok.decimals));
                        *onchain_collateral_by_addr.entry(bal.collateral_asset).or_default() += units;
                    }
                }
            }
        }

        let risk_seq = snap.risk_sequence.saturating_add(1);
        let risk_input = build_risk_input(
            &self.cfg,
            snap,
            &self.valuations,
            &self.shorts,
            &onchain_debt_by_addr,
            &onchain_collateral_by_addr,
            risk_seq,
        )?;
        let payload = pack_risk_params_payload(&risk_input)?;
        let calldata = encode_single_bytes_call("pushRiskParams(bytes)", &payload);

        // Calibrate risk gas ONCE per registry_generation instead of calling eth_estimateGas every 15s!
        if self.last_risk_calibrated_gen.load(Ordering::Acquire) != snap.registry_generation
            && let Some(from) = self.first_updater_address()
            && let Ok(est) = self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await
        {
            {
                let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                scaler.observe_risk_gas(snap.registry_generation, est);
            }
            self.last_risk_calibrated_gen
                .store(snap.registry_generation, Ordering::Release);
        }
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler
                .compute(snap.registry_generation, snap.token_count, snap.category_count)
                .risk_push
        };
        let risk_meta = ConfirmedRiskMeta {
            shorts_rev: Some(shorts_rev_snapshot),
            clears_capital_refresh,
        };
        let rcpt = self
            .submit_maintenance_tx(
                head,
                MaintenanceTxKind::RiskParams,
                TxKind::MakerRisk,
                calldata,
                gas_limit,
                Some(LANE_RISK),
                Some(risk_meta),
            )
            .await?;
        {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.pending_risk = Some(PendingLaneTx {
                tx_hash: rcpt.tx_hash,
                sequence: risk_seq,
                registry_generation: snap.registry_generation,
                submitted_at: Instant::now(),
                risk_meta: Some(risk_meta),
            });
        }
        info!(
            tokens = snap.token_count,
            categories = snap.category_count,
            risk_seq,
            lending_seq = snap.lending_sequence,
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted PropAMM risk params"
        );
        Ok(())
    }

    pub(super) async fn publish_wrappers(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let wrapper_seq = snap.wrapper_sequence.saturating_add(1);
        let wrapper_input = build_wrapper_input(&self.cfg, snap, wrapper_seq)?;
        let payload = pack_wrapper_params_payload(&wrapper_input)?;
        let calldata = encode_single_bytes_call("pushWrapperParams(bytes)", &payload);

        if let Some(from) = self.first_updater_address()
            && let Ok(est) = self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await
        {
            let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.observe_wrapper_gas(snap.registry_generation, est);
        }
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler
                .compute(snap.registry_generation, snap.token_count, snap.category_count)
                .wrapper_push
        };
        let rcpt = self
            .submit_maintenance_tx(
                head,
                MaintenanceTxKind::WrapperParams,
                TxKind::MakerWrappers,
                calldata,
                gas_limit,
                Some(LANE_WRAPPERS),
                None,
            )
            .await?;
        {
            let mut trk = self.tracker.lock().expect("tracker lock");
            trk.pending_wrapper = Some(PendingLaneTx {
                tx_hash: rcpt.tx_hash,
                sequence: wrapper_seq,
                registry_generation: snap.registry_generation,
                submitted_at: Instant::now(),
                risk_meta: None,
            });
        }
        info!(
            tokens = snap.token_count,
            wrapper_seq,
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted PropAMM wrapper params"
        );
        Ok(())
    }

    pub(super) async fn maybe_sync_xstock_multipliers(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) -> Result<()> {
        let block_tag = head.block_tag();
        let mut stale = Vec::new();
        for tok in &snap.tokens {
            if !tok.is_rebasing {
                continue;
            }
            // Isolate per-issuer read failures so one failing issuer never blocks syncing other xStocks!
            match self.rpc.read_xstock_issuer_multiplier_at(tok.address, &block_tag).await {
                Ok(issuer) => {
                    if issuer != 0 && issuer != tok.stored_multiplier {
                        stale.push(tok.address);
                    }
                }
                Err(err) => {
                    warn!(
                        token = %format_address(&tok.address),
                        error = %err,
                        "failed reading xStock issuer multiplier; skipping this token"
                    );
                }
            }
        }
        if stale.is_empty() {
            return Ok(());
        }
        let calldata = encode_sync_multipliers_call(&stale);
        let live_est = if let Some(from) = self.first_updater_address() {
            match self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0, &[]).await {
                Ok(est) => {
                    let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                    scaler.observe_xstock_sync_gas(snap.registry_generation, stale.len(), est);
                    Some(est)
                }
                Err(err) => {
                    warn!(error = %err, "xStock syncMultipliers eth_estimateGas failed; using scaled formula");
                    None
                }
            }
        } else {
            None
        };
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute_xstock_sync_limit(snap.registry_generation, stale.len(), live_est)
        };
        let rcpt = self
            .submit_maintenance_tx(
                head,
                MaintenanceTxKind::XStockMultiplierSync,
                TxKind::XStockMultiplierSync,
                calldata,
                gas_limit,
                None,
                None,
            )
            .await?;
        info!(
            count = stale.len(),
            gas_limit,
            tx = %format!("0x{}", hex::encode(rcpt.tx_hash)),
            "submitted xStock syncMultipliers"
        );
        Ok(())
    }

}
