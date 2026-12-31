//! Authoritative Maker lane translation (Lane 1 prices, Lane 2 risk, Lane 4 wrappers, xStock sync).

use super::EngineCore;
use super::dispatch::map_sender_err;
use crate::protocol::{Command, MakerPriceAction, RiskAction, TxDispatch, WrapperAction};
use crate::strategy::Strategy;
use crate::tracker::{
    ConfirmedRiskMeta, LANE_PRICES, LANE_RISK, LANE_WRAPPERS, PendingLaneTx, PendingPriceTx,
};
use crate::world::InFlightTx;
use carlo_core::config::ShadowMode;
use carlo_core::execution::{ActionRejectReason, SenderTier, TxKind, TxRouteIntent};
use carlo_core::wire::{
    encode_single_bytes_call, encode_sync_multipliers_call, next_price_sequence,
    pack_prices_payload,
};
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use tracing::info;

impl<S: Strategy> EngineCore<S> {
    pub(super) fn handle_push_prices(&mut self, act: MakerPriceAction, cmds: &mut Vec<Command>) {
        if !self.world.is_chain_ready() {
            self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            self.reject_action(act.client_tag, ActionRejectReason::ChainNotReady);
            return;
        };
        if snap.paused {
            self.reject_action(act.client_tag, ActionRejectReason::PoolPaused);
            return;
        }
        if act.valid_until_block < head.block_number {
            self.reject_action(act.client_tag, ActionRejectReason::ExpiredValidUntilBlock);
            return;
        }

        // ShadowMode::Local: virtual simulation only (zero signing keys, zero txs).
        if self.world.shadow_mode == ShadowMode::Local {
            let bid_wei = match act.route {
                TxRouteIntent::FastLaneBid { bid_wei, .. } => bid_wei,
                TxRouteIntent::DirectPga => 0,
            };
            let gas_cost_mon = ((act.gas_limit as f64)
                * ((head.base_fee_wei.saturating_add(act.priority_fee_wei)) as f64))
                / 1e18;
            let vs = &mut self.world.virtual_shadow;
            vs.price_sequence = next_price_sequence(vs.price_sequence);
            vs.posted_block = Some(head.block_number);
            vs.prices_usd = Some(act.plan.prices_usd.clone());
            vs.sides_mask = Some(act.plan.sides_mask);
            vs.sim_price_pushes = vs.sim_price_pushes.saturating_add(1);
            vs.sim_gas_mon_spent += gas_cost_mon;
            vs.sim_fastlane_bids_mon += (bid_wei as f64) / 1e18;
            self.world.telemetry.on_maker_price_push(
                act.lane_name,
                act.gas_limit,
                bid_wei,
                act.priority_fee_wei,
                act.plan.sides_mask,
                true,
            );
            info!(
                mode = "local",
                lane = act.lane_name,
                reason = %act.reason_label,
                seq = vs.price_sequence,
                total_sim_pushes = vs.sim_price_pushes,
                block = head.block_number,
                sides = format!("0x{:x}", act.plan.sides_mask),
                gas_limit = act.gas_limit,
                est_gas_mon = format!("{gas_cost_mon:.5}"),
                "[SHADOW-LOCAL] simulated Maker price push (no tx sent)"
            );
            return;
        }

        let Some(seq) = self.world.publications.next_price_sequence_for(&snap) else {
            self.reject_action(act.client_tag, ActionRejectReason::SequenceExhausted);
            return;
        };
        let Ok(packed) = pack_prices_payload(
            seq,
            true,
            act.plan.sides_mask,
            snap.registry_generation,
            act.valid_until_block.min(u64::from(u32::MAX)) as u32,
            &act.plan.packed_prices,
        ) else {
            self.reject_action(act.client_tag, ActionRejectReason::EncodingFailed);
            return;
        };
        let calldata = encode_single_bytes_call("pushPrices(bytes)", &packed);
        let value_wei = match act.route {
            TxRouteIntent::FastLaneBid {
                bid_wei,
                bid_funded_by_contract: false,
                ..
            } => bid_wei,
            _ => 0,
        };
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(act.client_tag, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.max_fee_per_gas_wei,
            act.priority_fee_wei,
            value_wei,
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
        let cancel = Arc::new(AtomicBool::new(false));
        let is_fastlane = matches!(act.route, TxRouteIntent::FastLaneBid { .. });
        let bid_wei = match act.route {
            TxRouteIntent::FastLaneBid { bid_wei, .. } => bid_wei,
            TxRouteIntent::DirectPga => 0,
        };

        self.world
            .publications
            .register_price_dispatch(PendingPriceTx {
                conditional: false,
                dispatch_id,
                tx_hash: None,
                sender: assignment.address,
                nonce: assignment.nonce,
                sequence: seq,
                registry_generation: snap.registry_generation,
                valid_until_block: act.valid_until_block,
                submitted_block: head.block_number,
                sides_mask: act.plan.sides_mask,
                prices_usd: act.plan.prices_usd,
            });
        self.sync_issued_price_seq_atomic();
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: act.client_tag,
            kind: TxKind::MakerPrices,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: act.target_block,
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(seq),
            publication_lane_seq: None,
            publication_registry_generation: Some(snap.registry_generation),
            publication_valid_until_block: Some(act.valid_until_block),
            publication_sides_mask: Some(act.plan.sides_mask),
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
        self.world.telemetry.on_maker_price_push(
            act.lane_name,
            act.gas_limit,
            bid_wei,
            assignment.effective_tip_cap,
            act.plan.sides_mask,
            false,
        );
        let dispatch_label = match act.lane_name {
            "fastlane" => Cow::Borrowed("maker-prices-fastlane"),
            "pga_fallback" => Cow::Borrowed("maker-prices-pga_fallback"),
            "regular" => Cow::Borrowed("maker-prices-regular"),
            "urgent_fastlane" => Cow::Borrowed("maker-prices-urgent_fastlane"),
            "urgent_pga" => Cow::Borrowed("maker-prices-urgent_pga"),
            "bundled" => Cow::Borrowed("maker-prices-bundled"),
            other => Cow::Owned(format!("maker-prices-{other}")),
        };
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: act.client_tag,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerPrices,
            label: dispatch_label,
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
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

    pub(super) fn handle_push_risk(&mut self, act: RiskAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode == ShadowMode::Local {
            return;
        }
        if !self.world.is_chain_ready() {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        };
        if snap.paused {
            self.reject_action(0, ActionRejectReason::PoolPaused);
            return;
        }
        if snap.registry_generation != act.registry_generation {
            self.reject_action(0, ActionRejectReason::InvalidAction);
            return;
        }
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(0, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.fee.max_fee_per_gas_wei,
            act.fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.reject_action(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_single_bytes_call("pushRiskParams(bytes)", &act.payload);
        let risk_meta = ConfirmedRiskMeta {
            shorts_rev: act.shorts_rev,
            clears_capital_refresh: act.clears_capital_refresh,
        };

        self.world.publications.pending_risk = Some(PendingLaneTx {
            dispatch_id,
            tx_hash: None,
            sender: assignment.address,
            nonce: assignment.nonce,
            sequence: act.risk_sequence,
            registry_generation: act.registry_generation,
            submitted_at: self.world.now,
            risk_meta: Some(risk_meta),
        });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::MakerRisk,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
            publication_lane: Some(LANE_RISK),
            publication_seq: None,
            publication_lane_seq: Some(act.risk_sequence),
            publication_registry_generation: Some(act.registry_generation),
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: Some(risk_meta),
            taker_pair: None,
            receipt_poll_in_flight: false,
            early_booking: None,
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerRisk,
            label: Cow::Borrowed("maker-risk"),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit: act.gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }

    pub(super) fn handle_push_wrappers(&mut self, act: WrapperAction, cmds: &mut Vec<Command>) {
        if self.world.shadow_mode == ShadowMode::Local {
            return;
        }
        if !self.world.is_chain_ready() {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        };
        if snap.paused {
            self.reject_action(0, ActionRejectReason::PoolPaused);
            return;
        }
        if snap.registry_generation != act.registry_generation {
            self.reject_action(0, ActionRejectReason::InvalidAction);
            return;
        }
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(0, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            act.gas_limit,
            act.fee.max_fee_per_gas_wei,
            act.fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.reject_action(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_single_bytes_call("pushWrapperParams(bytes)", &act.payload);
        self.world.publications.pending_wrapper = Some(PendingLaneTx {
            dispatch_id,
            tx_hash: None,
            sender: assignment.address,
            nonce: assignment.nonce,
            sequence: act.wrapper_sequence,
            registry_generation: act.registry_generation,
            submitted_at: self.world.now,
            risk_meta: None,
        });
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::MakerWrappers,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
            publication_lane: Some(LANE_WRAPPERS),
            publication_seq: None,
            publication_lane_seq: Some(act.wrapper_sequence),
            publication_registry_generation: Some(act.registry_generation),
            publication_valid_until_block: None,
            publication_sides_mask: None,
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            early_booking: None,
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::MakerWrappers,
            label: Cow::Borrowed("maker-wrappers"),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit: act.gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }

    pub(super) fn handle_sync_xstocks(
        &mut self,
        updates: Vec<([u8; 20], u128)>,
        fee: carlo_core::execution::TxFeeQuote,
        gas_limit: u64,
        cmds: &mut Vec<Command>,
    ) {
        if updates.is_empty() || self.world.shadow_mode == ShadowMode::Local {
            return;
        }
        if !self.world.is_chain_ready() {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        }
        let Some(head) = self.world.head().cloned() else {
            self.reject_action(0, ActionRejectReason::ChainNotReady);
            return;
        };
        let Some(pool) = self.world.senders.as_mut() else {
            self.reject_action(0, ActionRejectReason::SenderUnavailable);
            return;
        };
        let assignment = match pool.acquire_for_tx_tiered_typed(
            gas_limit,
            fee.max_fee_per_gas_wei,
            fee.priority_fee_wei,
            0,
            None,
            SenderTier::Any,
        ) {
            Ok(a) => a,
            Err(err) => {
                self.reject_action(0, map_sender_err(err));
                return;
            }
        };
        let dispatch_id = self.alloc_dispatch_id();
        let calldata = encode_sync_multipliers_call(&updates);
        for (token, mult) in updates {
            self.world.multiplier_syncs.insert(
                token,
                (
                    self.world.chain.chain_epoch(),
                    mult,
                    crate::world::SyncProgress::Pending(dispatch_id),
                ),
            );
        }
        self.world.in_flight.insert(InFlightTx {
            dispatch_id,
            client_tag: 0,
            kind: TxKind::XStockMultiplierSync,
            sender: assignment.address,
            nonce: assignment.nonce,
            tx_hash: None,
            created_at: self.world.now,
            broadcast_at: None,
            target_block: head.block_number.saturating_add(1),
            effective_fee_cap: assignment.effective_fee_cap,
            effective_tip_cap: assignment.effective_tip_cap,
            is_fastlane: false,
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
            cancel: None,
        });
        self.active_assignments
            .insert(dispatch_id, assignment.clone());
        cmds.push(Command::SubmitTx(Box::new(TxDispatch {
            dispatch_id,
            client_tag: 0,
            epoch: self.world.chain.chain_epoch(),
            kind: TxKind::XStockMultiplierSync,
            label: Cow::Borrowed("sync-xstocks"),
            assignment,
            chain_id: self.world.cfg.chain.chain_id,
            to: self.world.prop_amm,
            calldata,
            value_wei: 0,
            gas_limit,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            head_block: head.block_number,
            target_block: head.block_number.saturating_add(1),
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        })));
    }
}
