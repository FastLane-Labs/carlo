//! Authoritative Action -> Command routing plus Taker, RawTx, ExclusivePair, and cancellation dispatch.

use super::EngineCore;
use crate::planning::snapshot_offchain_shorts;
use crate::protocol::{
    Action, ActionBuf, CancelSelector, Command, Event, RawTxAction, TakerAction, TxDispatch,
};
use crate::strategy::Strategy;
use crate::tracker::{LANE_PRICES, PendingPriceTx};
use crate::world::InFlightTx;
use carlo_core::config::{BorrowsMode, ShadowMode};
use carlo_core::execution::{ActionRejectReason, TxKind, TxRouteIntent};
use carlo_core::sender_pool::{ExclusivePairLegReq, SenderAcquireError};
use carlo_core::taker::TakerPayment;
use carlo_core::wire::{
    encode_execute_taker_call, encode_execute_taker_with_prices_call, pack_prices_payload,
};
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::{info, warn};

impl<S: Strategy> EngineCore<S> {
    pub(super) fn translate_action(
        &mut self,
        action: Action,
        first_dispatch: u64,
        cmds: &mut Vec<Command>,
    ) {
        if self.maker_shutdown_active {
            match action {
                Action::PushPrices(act) => {
                    self.reject_action(act.client_tag, ActionRejectReason::ShuttingDown);
                }
                Action::ExecuteTaker(act) => {
                    self.reject_action(act.client_tag, ActionRejectReason::ShuttingDown);
                }
                Action::ExecuteTakerBatch(batch) => {
                    for act in batch {
                        self.reject_action(act.client_tag, ActionRejectReason::ShuttingDown);
                    }
                }
                Action::RawTx(act) => {
                    self.reject_action(act.client_tag, ActionRejectReason::ShuttingDown);
                }
                Action::SubmitExclusivePair { primary, fallback } => {
                    self.reject_action(primary.client_tag, ActionRejectReason::ShuttingDown);
                    self.reject_action(fallback.client_tag, ActionRejectReason::ShuttingDown);
                }
                Action::CancelDispatch(id_or_tag) => self.handle_cancel_dispatch(id_or_tag),
                Action::PushRisk(_)
                | Action::PushWrappers(_)
                | Action::SyncXStocks { .. }
                | Action::RequestLendingRiskBuild { .. }
                | Action::RefreshLendingExposures
                | Action::RegisterAndHydrateVenuePool { .. }
                | Action::UnregisterVenuePool(_)
                | Action::CustomEffect(_) => {}
            }
            return;
        }
        match action {
            Action::PushPrices(act) => {
                if let Some(tag) = act.fallback_for_bundle
                    && self
                        .world
                        .publications
                        .pending_prices
                        .iter()
                        .rev()
                        .take_while(|p| p.dispatch_id >= first_dispatch)
                        .any(|p| {
                            p.conditional
                                && self
                                    .world
                                    .in_flight
                                    .get_by_id(p.dispatch_id)
                                    .is_some_and(|tx| tx.client_tag == tag)
                        })
                {
                    return;
                }
                self.handle_push_prices(act, cmds);
            }
            Action::PushRisk(act) => self.handle_push_risk(act, cmds),
            Action::PushWrappers(act) => self.handle_push_wrappers(act, cmds),
            Action::SyncXStocks {
                updates,
                fee,
                gas_limit,
            } => self.handle_sync_xstocks(updates, fee, gas_limit, cmds),
            Action::ExecuteTaker(act) => self.handle_taker_batch(vec![*act], cmds),
            Action::ExecuteTakerBatch(batch) => self.handle_taker_batch(batch, cmds),
            Action::RawTx(act) => self.handle_raw_tx(act, cmds),
            Action::SubmitExclusivePair { primary, fallback } => {
                self.handle_exclusive_pair(*primary, *fallback, cmds)
            }
            Action::CancelDispatch(id_or_tag) => self.handle_cancel_dispatch(id_or_tag),
            Action::RequestLendingRiskBuild {
                token_prices_usd,
                risk_sequence,
                shorts_rev,
                clears_capital_refresh,
            } => {
                if let (Some(head), Some(snap)) =
                    (self.world.head().cloned(), self.world.pool().cloned())
                {
                    let offchain_shorts = match snapshot_offchain_shorts(
                        &self.world.cfg,
                        &snap,
                        &self.world.signals,
                        self.world.now,
                    ) {
                        Ok(shorts) => shorts,
                        Err(err) => {
                            warn!(
                                error = %err,
                                "aborting async Lane 2 risk build: required offchain hedge position missing/stale"
                            );
                            let fail_ev = Event::RiskBuildFailed {
                                epoch: self.world.chain.chain_epoch(),
                                error: err.to_string(),
                            };
                            let mut ignored = ActionBuf::default();
                            self.strategy.on_event(&self.world, &fail_ev, &mut ignored);
                            return;
                        }
                    };

                    cmds.push(Command::BuildRiskPayload {
                        epoch: self.world.chain.chain_epoch(),
                        head,
                        snap,
                        risk_sequence,
                        shorts_rev,
                        clears_capital_refresh,
                        token_prices_usd,
                        offchain_shorts,
                    });
                }
            }
            Action::RefreshLendingExposures => {
                let epoch = self.world.chain.chain_epoch();
                let immediate_err = if !matches!(
                    self.world.cfg.risk.borrows_mode,
                    BorrowsMode::Onchain | BorrowsMode::Both
                ) {
                    Some("onchain borrows disabled (risk.borrows_mode is not onchain/both)")
                } else if self.world.head().is_none() || self.world.pool().is_none() {
                    Some("pool snapshot not loaded yet")
                } else {
                    None
                };
                if let Some(reason) = immediate_err {
                    let fail_ev = Event::LendingExposuresFailed {
                        epoch,
                        error: reason.to_owned(),
                    };
                    self.strategy
                        .on_event(&self.world, &fail_ev, &mut self.followup_buf);
                    return;
                }
                if let (Some(head), Some(snap)) =
                    (self.world.head().cloned(), self.world.pool().cloned())
                {
                    cmds.push(Command::RefreshLendingExposures { epoch, head, snap });
                }
            }
            Action::RegisterAndHydrateVenuePool { pool, block } => {
                if let Some(venues) = self.world.venues.as_mut() {
                    let pool_key = pool.metadata().key;
                    let now_ms = self.world.now_unix_ns / 1_000_000;
                    if let Err(err) = venues.register_and_hydrate_pool(pool, &block, now_ms) {
                        warn!(
                            pool = ?pool_key,
                            block = block.block_number,
                            error = %err,
                            "failed registering/hydrating venue pool in WorldState.venues"
                        );
                    }
                } else {
                    warn!("ignoring RegisterAndHydrateVenuePool: no VenueStore attached");
                }
            }
            Action::UnregisterVenuePool(pool_key) => {
                if let Some(venues) = self.world.venues.as_mut() {
                    venues.unregister_pool(pool_key);
                } else {
                    warn!(
                        pool = ?pool_key,
                        "ignoring UnregisterVenuePool: no VenueStore attached"
                    );
                }
            }
            Action::CustomEffect(payload) => cmds.push(Command::Custom(payload)),
        }
    }

    fn handle_taker_batch(&mut self, batch: Vec<TakerAction>, cmds: &mut Vec<Command>) {
        if batch.is_empty() {
            return;
        }
        if !self.world.is_chain_ready() {
            for act in batch {
                self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            }
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            for act in batch {
                self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            }
            return;
        };
        if snap.paused {
            for act in batch {
                self.reject_action(act.client_tag, ActionRejectReason::PoolPaused);
            }
            return;
        }

        let mut dispatches = Vec::with_capacity(batch.len());

        let mut remaining = batch.into_iter();
        let mut resolved = false;
        while !remaining.as_slice().is_empty() {
            // A preceding action may have used the final sequence. Select the full
            // alternative before telemetry, ranking and sender reservation.
            if !resolved
                && (remaining.len() > 1 || remaining.as_slice()[0].bundled_price_plan.is_some())
                && self
                    .world
                    .publications
                    .next_price_sequence_for(&snap)
                    .is_none()
            {
                resolved = true;
                let mut changed = false;
                for t in remaining.as_mut_slice() {
                    if t.bundled_price_plan.is_none() || t.requires_bundled_prices {
                        continue;
                    }
                    let Some(quote) = t.unbundled.take() else {
                        continue;
                    };
                    if quote.min_out != t.planned_min_amount_out_raw
                        && !carlo_core::wire::patch_moose_taker_swap_min_out_in_place(
                            &mut t.taker_calldata,
                            quote.min_out,
                        )
                    {
                        t.decision.should_fire = false;
                        continue;
                    }
                    t.bundled_price_plan = None;
                    t.planned_min_amount_out_raw = quote.min_out;
                    t.decision = quote.decision;
                    t.outer_gas_limit = quote.gas_limit;
                    t.valid_until_block = quote.valid_until_block;
                    t.sender_tier = quote.sender_tier;
                    t.bid_funded_by_contract = quote.bid_funded_by_contract;
                    changed = true;
                }
                if changed {
                    remaining.as_mut_slice().sort_by(|a, b| {
                        b.decision
                            .net_surplus_usd
                            .total_cmp(&a.decision.net_surplus_usd)
                    });
                }
            }
            let mut act = remaining.next().unwrap();
            // Unbypassable authorization gate.
            if !act.decision.should_fire
                || act.outer_gas_limit == 0
                || act.tokens_touched.is_empty()
                || act.taker_calldata.is_empty()
            {
                self.reject_action(act.client_tag, ActionRejectReason::InvalidAction);
                continue;
            }
            if act.valid_until_block < head.block_number {
                self.reject_action(act.client_tag, ActionRejectReason::ExpiredValidUntilBlock);
                continue;
            }
            let route_label = match act.decision.payment {
                TakerPayment::FastLane { .. } => "fastlane",
                TakerPayment::DirectPga { .. } => "pga",
            };
            let bid_or_tip_mon = |gas: u64| match act.decision.payment {
                TakerPayment::FastLane { bid_wei } => (bid_wei as f64) / 1e18,
                TakerPayment::DirectPga { priority_fee_wei } => {
                    (u128::from(gas).saturating_mul(priority_fee_wei) as f64) / 1e18
                }
            };

            // Shadow modes: record & log simulated fill, NEVER broadcast!
            if self.world.shadow_mode != ShadowMode::Off {
                self.strategy
                    .on_taker_dispatched(act.pair_key, self.world.now);
                if self.world.shadow_mode == ShadowMode::Local {
                    self.world.virtual_shadow.sim_taker_fills += 1;
                    self.world.virtual_shadow.sim_taker_net_surplus_usd +=
                        act.decision.net_surplus_usd;
                }
                self.world.telemetry.on_taker_attempt(
                    &act.pair_label,
                    route_label,
                    act.expected_surplus_usd,
                    act.decision.net_surplus_usd,
                    bid_or_tip_mon(act.outer_gas_limit),
                    true,
                );
                info!(
                    mode = %self.world.shadow_mode,
                    pair = %act.pair_label,
                    route = route_label,
                    expected_surplus_usd = format!("{:.4}", act.expected_surplus_usd),
                    net_surplus_usd = format!("{:.4}", act.decision.net_surplus_usd),
                    "[SHADOW] simulated Taker swap (no tx broadcast)"
                );
                continue;
            }

            if snap.shadow_mode {
                self.reject_action(act.client_tag, ActionRejectReason::ShadowModeBlocked);
                continue;
            }
            if snap.taker_contract == [0u8; 20] {
                self.reject_action(act.client_tag, ActionRejectReason::NoTakerContract);
                continue;
            }

            // Optional atomic `executeTakerWithPrices` bundling (never downgrade if required!).
            let (calldata, bundled_seq, bundled_plan) = if let Some(mut plan) =
                act.bundled_price_plan.take()
            {
                if !snap.enabled {
                    plan.sides_mask = 0;
                }
                match self.world.publications.next_price_sequence_for(&snap) {
                    Some(seq) => {
                        let Ok(packed) = pack_prices_payload(
                            seq,
                            snap.enabled,
                            plan.sides_mask,
                            snap.registry_generation,
                            act.valid_until_block.min(u64::from(u32::MAX)) as u32,
                            &plan.packed_prices,
                        ) else {
                            self.reject_action(act.client_tag, ActionRejectReason::EncodingFailed);
                            continue;
                        };
                        (
                            encode_execute_taker_with_prices_call(
                                &act.tokens_touched,
                                &act.taker_calldata,
                                &packed,
                                act.taker_gas_limit,
                            ),
                            Some(seq),
                            Some(plan),
                        )
                    }
                    None => {
                        self.reject_action(act.client_tag, ActionRejectReason::SequenceExhausted);
                        continue;
                    }
                }
            } else {
                if act.requires_bundled_prices {
                    self.reject_action(act.client_tag, ActionRejectReason::BundledPricesRequired);
                    continue;
                }
                (
                    encode_execute_taker_call(&act.tokens_touched, &act.taker_calldata),
                    None,
                    None,
                )
            };

            let (tx_route, tip_wei, value_wei) = match act.decision.payment {
                TakerPayment::FastLane { bid_wei } => (
                    act.auction_options.route(
                        snap.fastlane_auction,
                        bid_wei,
                        act.target_block,
                        act.bid_funded_by_contract,
                    ),
                    act.min_pga_tip_wei,
                    if act.bid_funded_by_contract {
                        0
                    } else {
                        bid_wei
                    },
                ),
                TakerPayment::DirectPga { priority_fee_wei } => {
                    (TxRouteIntent::DirectPga, priority_fee_wei, 0)
                }
            };
            let fee_cap = carlo_core::execution::compute_fee_cap(
                head.base_fee_wei,
                self.world.cfg.gas.base_fee_headroom_blocks,
                tip_wei,
            );
            let Some(pool) = self.world.senders.as_mut() else {
                self.reject_action(act.client_tag, ActionRejectReason::SenderUnavailable);
                continue;
            };
            let assignment = match pool.acquire_for_tx_tiered_typed(
                act.outer_gas_limit,
                fee_cap,
                tip_wei,
                value_wei,
                Some(act.decision.max_allowed_tip_wei),
                act.sender_tier,
            ) {
                Ok(a) => a,
                Err(err) => {
                    self.reject_action(act.client_tag, map_sender_err(err));
                    continue;
                }
            };

            let dispatch_id = self.alloc_dispatch_id();
            let cancel = Arc::new(AtomicBool::new(false));
            let is_fastlane = matches!(tx_route, TxRouteIntent::FastLaneBid { .. });

            let bundled_sides_mask = bundled_plan.as_ref().map(|p| p.sides_mask);
            if let (Some(seq), Some(plan)) = (bundled_seq, bundled_plan) {
                self.world
                    .publications
                    .register_price_dispatch(PendingPriceTx {
                        conditional: true,
                        dispatch_id,
                        tx_hash: None,
                        sender: assignment.address,
                        nonce: assignment.nonce,
                        sequence: seq,
                        registry_generation: snap.registry_generation,
                        valid_until_block: act.valid_until_block,
                        submitted_block: head.block_number,
                        sides_mask: plan.sides_mask,
                        prices_usd: plan.prices_usd,
                    });
                self.sync_issued_price_seq_atomic();
            }

            self.world.in_flight.insert(InFlightTx {
                dispatch_id,
                client_tag: act.client_tag,
                kind: TxKind::TakerSwap,
                sender: assignment.address,
                nonce: assignment.nonce,
                tx_hash: None,
                created_at: self.world.now,
                broadcast_at: None,
                target_block: act.target_block,
                effective_fee_cap: assignment.effective_fee_cap,
                effective_tip_cap: assignment.effective_tip_cap,
                is_fastlane,
                publication_lane: bundled_seq.map(|_| LANE_PRICES),
                publication_seq: bundled_seq,
                publication_lane_seq: None,
                publication_registry_generation: bundled_seq.map(|_| snap.registry_generation),
                publication_valid_until_block: bundled_seq.map(|_| act.valid_until_block),
                publication_sides_mask: bundled_sides_mask,
                risk_meta: None,
                taker_pair: Some((act.pair_key, act.pair_label.clone())),
                receipt_poll_in_flight: false,
                early_booking: None,
                cancel: Some(Arc::clone(&cancel)),
            });
            self.active_assignments
                .insert(dispatch_id, assignment.clone());
            if let Some(send_at) = act.send_at {
                self.scheduled_send_at.insert(dispatch_id, send_at);
            }
            self.strategy
                .on_taker_dispatched(act.pair_key, self.world.now);
            self.world.telemetry.on_taker_attempt(
                &act.pair_label,
                route_label,
                act.expected_surplus_usd,
                act.decision.net_surplus_usd,
                bid_or_tip_mon(act.outer_gas_limit),
                false,
            );
            dispatches.push(TxDispatch {
                dispatch_id,
                client_tag: act.client_tag,
                epoch: self.world.chain.chain_epoch(),
                kind: TxKind::TakerSwap,
                label: Cow::Owned(format!("taker-{}", act.pair_label)),
                assignment,
                chain_id: self.world.cfg.chain.chain_id,
                to: self.world.prop_amm,
                calldata,
                value_wei: 0,
                gas_limit: act.outer_gas_limit,
                route: tx_route,
                access_list: act.access_list,
                head_block: head.block_number,
                target_block: act.target_block,
                send_at: act.send_at,
                cancel: Some(cancel),
                exclusive_claim: None,
            });
        }

        if dispatches.len() == 1 {
            cmds.push(Command::SubmitTx(Box::new(
                dispatches.into_iter().next().unwrap(),
            )));
        } else if !dispatches.is_empty() {
            cmds.push(Command::SubmitBatch(dispatches));
        }
    }

    fn handle_raw_tx(&mut self, act: RawTxAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode != ShadowMode::Off {
            self.reject_action(act.client_tag, ActionRejectReason::ShadowModeBlocked);
            return;
        }
        if !self.world.is_chain_ready() {
            self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        let value_needed = raw_tx_value_needed(&act);
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(act.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.max_fee_per_gas_wei,
            act.priority_fee_wei,
            value_needed,
            act.max_effective_tip_cap,
            act.sender_tier,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.reject_action(act.client_tag, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let cancel = act
            .cancel
            .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
        let is_fastlane = matches!(act.route, TxRouteIntent::FastLaneBid { .. });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: act.client_tag,
            kind: TxKind::Custom,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: act.target_block,
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane,
            publication_lane: None,
            publication_seq: None,
            publication_lane_seq: None,
            publication_registry_generation: None,
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            early_booking: None,
            cancel: Some(Arc::clone(&cancel)),
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        if let Some(send_at) = act.send_at {
            self.scheduled_send_at.insert(dispatch_id, send_at);
        }
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: act.client_tag,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::Custom,
            label: Cow::Borrowed(act.label),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: act.to,
            calldata: act.calldata,
            value_wei: act.value_wei,
            gas_limit: act.gas_limit,
            route: act.route,
            access_list: act.access_list,
            head_block: head.block_number,
            target_block: act.target_block,
            send_at: act.send_at,
            cancel: Some(cancel),
            exclusive_claim: None,
        })));
    }

    fn handle_exclusive_pair(
        &mut self,
        primary: RawTxAction,
        fallback: RawTxAction,
        cmds: &mut Vec<Command>,
    ) {
        if self.world.shadow_mode != ShadowMode::Off {
            self.reject_action(primary.client_tag, ActionRejectReason::ShadowModeBlocked);
            self.reject_action(fallback.client_tag, ActionRejectReason::ShadowModeBlocked);
            return;
        }
        if !self.world.is_chain_ready() {
            self.reject_action(primary.client_tag, ActionRejectReason::ChainNotReady);
            self.reject_action(fallback.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            self.reject_action(primary.client_tag, ActionRejectReason::ChainNotReady);
            self.reject_action(fallback.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(primary.client_tag, ActionRejectReason::SenderUnavailable);
            self.reject_action(fallback.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let req_primary = ExclusivePairLegReq {
            gas_limit: primary.gas_limit,
            desired_fee_cap: primary.max_fee_per_gas_wei,
            desired_tip_cap: primary.priority_fee_wei,
            value_wei: raw_tx_value_needed(&primary),
            max_effective_tip_cap: primary.max_effective_tip_cap,
            tier: primary.sender_tier,
        };
        let req_fallback = ExclusivePairLegReq {
            gas_limit: fallback.gas_limit,
            desired_fee_cap: fallback.max_fee_per_gas_wei,
            desired_tip_cap: fallback.priority_fee_wei,
            value_wei: raw_tx_value_needed(&fallback),
            max_effective_tip_cap: fallback.max_effective_tip_cap,
            tier: fallback.sender_tier,
        };
        let (assign_primary, assign_fallback) =
            match pool.acquire_exclusive_pair_typed(req_primary, req_fallback) {
                Ok(pair) => pair,
                Err(err) => {
                    let reason = map_sender_err(err);
                    self.reject_action(primary.client_tag, reason);
                    self.reject_action(fallback.client_tag, reason);
                    return;
                }
            };

        let shared_claim = Arc::new(AtomicBool::new(false));
        let epoch = self.world.chain.chain_epoch();
        let chain_id = self.world.cfg.chain.chain_id;
        let mut batch = Vec::with_capacity(2);
        for (leg, leg_assign) in [(primary, assign_primary), (fallback, assign_fallback)] {
            let dispatch_id = self.alloc_dispatch_id();
            let cancel = leg
                .cancel
                .unwrap_or_else(|| Arc::new(AtomicBool::new(false)));
            let is_fastlane = matches!(leg.route, TxRouteIntent::FastLaneBid { .. });
            self.world.in_flight.insert(InFlightTx {
                dispatch_id,
                client_tag: leg.client_tag,
                kind: TxKind::Custom,
                sender: leg_assign.address,
                nonce: leg_assign.nonce,
                tx_hash: None,
                created_at: self.world.now,
                broadcast_at: None,
                target_block: leg.target_block,
                effective_fee_cap: leg_assign.effective_fee_cap,
                effective_tip_cap: leg_assign.effective_tip_cap,
                is_fastlane,
                publication_lane: None,
                publication_seq: None,
                publication_lane_seq: None,
                publication_registry_generation: None,
                publication_valid_until_block: None,
                publication_sides_mask: None,
                risk_meta: None,
                taker_pair: None,
                receipt_poll_in_flight: false,
                early_booking: None,
                cancel: Some(Arc::clone(&cancel)),
            });
            self.active_assignments
                .insert(dispatch_id, leg_assign.clone());
            if let Some(send_at) = leg.send_at {
                self.scheduled_send_at.insert(dispatch_id, send_at);
            }
            batch.push(TxDispatch {
                dispatch_id,
                client_tag: leg.client_tag,
                epoch,
                kind: TxKind::Custom,
                label: Cow::Borrowed(leg.label),
                assignment: leg_assign,
                chain_id,
                to: leg.to,
                calldata: leg.calldata,
                value_wei: leg.value_wei,
                gas_limit: leg.gas_limit,
                route: leg.route,
                access_list: leg.access_list,
                head_block: head.block_number,
                target_block: leg.target_block,
                send_at: leg.send_at,
                cancel: Some(cancel),
                exclusive_claim: Some(Arc::clone(&shared_claim)),
            });
        }
        cmds.push(Command::SubmitBatch(batch));
    }

    fn handle_cancel_dispatch(&mut self, selector: CancelSelector) {
        match selector {
            CancelSelector::ByDispatchId(id) => {
                if id == 0 {
                    return;
                }
                if let Some(tx) = self.world.in_flight.get_by_id(id)
                    && let Some(flag) = tx.cancel.as_ref()
                {
                    flag.store(true, Ordering::Release);
                }
            }
            CancelSelector::ByClientTag(tag) => {
                if tag == 0 {
                    return;
                }
                for tx in self.world.in_flight.values() {
                    if tx.client_tag == tag
                        && let Some(flag) = tx.cancel.as_ref()
                    {
                        flag.store(true, Ordering::Release);
                    }
                }
            }
        }
    }
}

#[inline]
fn raw_tx_value_needed(act: &RawTxAction) -> u128 {
    match act.route {
        TxRouteIntent::FastLaneBid {
            bid_wei,
            bid_funded_by_contract: false,
            ..
        } => act.value_wei.saturating_add(bid_wei),
        _ => act.value_wei,
    }
}

#[inline]
pub(super) fn map_sender_err(err: SenderAcquireError) -> ActionRejectReason {
    match err {
        SenderAcquireError::NoSyncedSenders
        | SenderAcquireError::AllSendersBusy
        | SenderAcquireError::SpecificSenderUnavailable => ActionRejectReason::SenderUnavailable,
        SenderAcquireError::TipCapExceeded => ActionRejectReason::TipCapExceeded,
        SenderAcquireError::InsufficientFunds { .. } => ActionRejectReason::InsufficientFunds,
    }
}
