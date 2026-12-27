//! Periodic maintenance scheduling (receipt sweeper, sender polling, depth, capital, refill, shadow probes).

use super::EngineCore;
use crate::planning::token_symbol_for_addr;
use crate::protocol::Command;
use crate::strategy::Strategy;
use carlo_core::chain_feed::ChainBlockHead;
use carlo_core::config::ShadowMode;
use carlo_core::execution::SenderStatusMetric;
use std::sync::Arc;
use std::time::Duration;
use tracing::info;

impl<S: Strategy> EngineCore<S> {
    pub(super) fn schedule_maintenance(&mut self, cmds: &mut Vec<Command>) {
        // 0. Retry pending recovery resnapshot even while unsynced (never stall recovery!).
        if !self.world.is_chain_ready()
            && !self.resnap_in_flight
            && self
                .next_resnap_retry_at
                .is_none_or(|retry_at| self.world.now >= retry_at)
            && let Some(req) = self.retry_resnap.take().or_else(|| self.queued_resnap.take())
        {
            self.next_resnap_retry_at = None;
            self.request_resnapshot(req, cmds);
        }

        // 1. Overdue receipt fallback sweeper (runs even during quiet windows so stuck txs clear).
        if !self.world.in_flight.is_empty() {
            self.in_flight_tick_anchor = Some(self.world.now);
        }
        let defer = if self.world.feed_caps.provides_tx_receipts && !self.world.using_fallback_rpc {
            Duration::from_millis(self.world.cfg.runtime.receipt_rpc_defer_ms)
        } else {
            Duration::from_millis(250)
        };
        let timeout = Duration::from_secs(self.world.cfg.runtime.receipt_timeout_secs);
        let now = self.world.now;
        let mut timed_out_unhashed: Vec<u64> = Vec::new();
        for tx in self.world.in_flight.values_mut() {
            if tx.receipt_poll_in_flight {
                continue;
            }
            let Some(tx_hash) = tx.tx_hash else {
                // Safety net: if a broadcast outcome never arrives past `max(created_at, send_at) +
                // timeout`, quarantine the sender for RPC reconciliation while keeping the in-flight
                // dispatch intact so a slow transport cannot cause premature nonce reuse or lose
                // late `TxBroadcast` tracking.
                if !self.pre_broadcast_timed_out.contains(&tx.dispatch_id) {
                    let wait_from = self
                        .scheduled_send_at
                        .get(&tx.dispatch_id)
                        .copied()
                        .map_or(tx.created_at, |s| s.max(tx.created_at));
                    if now.saturating_duration_since(wait_from) >= timeout {
                        timed_out_unhashed.push(tx.dispatch_id);
                    }
                }
                continue;
            };
            let age = now.saturating_duration_since(tx.broadcast_at.unwrap_or(tx.created_at));
            if age >= defer {
                tx.receipt_poll_in_flight = true;
                cmds.push(Command::CheckReceipt {
                    tx_hash,
                    sender: tx.sender,
                    nonce: tx.nonce,
                    timed_out: age >= timeout,
                });
            }
        }
        if !timed_out_unhashed.is_empty() {
            let poll_block = self.world.head().map(|h| h.block_number).unwrap_or(0);
            for dispatch_id in timed_out_unhashed {
                let Some(meta) = self.world.in_flight.get_by_id(dispatch_id).cloned() else {
                    continue;
                };
                self.pre_broadcast_timed_out.insert(dispatch_id);
                if let Some(c) = meta.cancel.as_ref() {
                    c.store(true, std::sync::atomic::Ordering::Release);
                }
                let assign_id = self
                    .active_assignments
                    .get(&dispatch_id)
                    .map(|a| a.assignment_id);
                if let Some(assign) = self.active_assignments.get(&dispatch_id).cloned()
                    && let Some(pool) = self.world.senders.as_mut()
                {
                    pool.mark_broadcast_timed_out(
                        &assign,
                        meta.effective_fee_cap,
                        meta.effective_tip_cap,
                    );
                }
                if poll_block > 0 {
                    cmds.push(Command::PollSenders {
                        targets: vec![(meta.sender, assign_id)],
                        block_number: poll_block,
                    });
                }
            }
        }

        if self.maker_shutdown_active
            || !self.world.is_chain_ready()
            || self.strategy.is_quiet_window(&self.world)
        {
            return;
        }
        let (Some(head), Some(snap)) = (self.world.head().cloned(), self.world.pool().cloned()) else {
            return;
        };

        // 2. Sender RPC polling — ZERO steady-state idle sender RPC when feed provides account updates!
        let poll_idle =
            !self.world.feed_caps.provides_account_updates || self.world.using_fallback_rpc;
        self.emit_sender_poll(head.block_number, false, poll_idle, cmds);

        // 3. Periodic sender telemetry gauge refresh.
        if self
            .last_sender_metrics_emit
            .is_none_or(|t| now.saturating_duration_since(t) >= Duration::from_secs(5))
        {
            self.last_sender_metrics_emit = Some(now);
            self.emit_sender_metrics();
        }

        // 3b. Optional VenueStore eth_call polling (for RpcPoll / Hybrid / NeedsRpcRefresh pools).
        self.emit_venue_poll_if_due(&head, cmds);

        // 4. Legacy Moose liquidity-depth polling fallback (disabled when `use_depth_stream = true`,
        //    which keeps `world.moose_depths` continuously updated via `POST /v1/depth/stream`).
        if self.world.cfg.taker.enabled
            && !self.world.cfg.taker.use_depth_stream
            && !self.world.cfg.taker.pairs.is_empty()
            && !self.moose_depth_in_flight
        {
            let depth_interval =
                Duration::from_secs(self.world.cfg.taker.depth_refresh_secs.max(2));
            if self
                .last_moose_depth_refresh
                .is_none_or(|t| now.saturating_duration_since(t) >= depth_interval)
            {
                self.last_moose_depth_refresh = Some(now);
                self.moose_depth_in_flight = true;
                cmds.push(Command::RefreshMooseDepths {
                    epoch: self.world.chain.chain_epoch(),
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                });
            }
        }

        // 5. Capital management (live mode only; supports standalone custom CapitalManager via
        //    `lending.capital_manager_enabled` without requiring Neverland/Euler lending).
        if self.world.shadow_mode == ShadowMode::Off
            && (self.world.cfg.lending.enabled || self.world.cfg.lending.capital_manager_enabled)
            && !self.capital_in_flight
        {
            let cap_interval = Duration::from_secs(self.world.cfg.lending.check_interval_secs.max(5));
            if self
                .last_capital_cycle
                .is_none_or(|t| now.saturating_duration_since(t) >= cap_interval)
            {
                self.last_capital_cycle = Some(now);
                self.capital_in_flight = true;
                let prices = self.world.live_token_prices_usd(&snap);
                cmds.push(Command::RunCapitalCycle {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                    token_prices_usd: prices,
                    protective_only: snap.paused || snap.shadow_mode,
                });
            }
        }

        // 6. Durable `gasRefiller` EOA refill cycle (non-local shadow).
        if self.world.shadow_mode != ShadowMode::Local
            && self.world.cfg.senders.refill.enabled
            && !self.refill_in_flight
        {
            let refill_interval =
                Duration::from_secs(self.world.cfg.senders.refill.check_interval_secs.max(5));
            if self
                .last_refill_cycle
                .is_none_or(|t| now.saturating_duration_since(t) >= refill_interval)
            {
                self.last_refill_cycle = Some(now);
                self.refill_in_flight = true;
                let updater_balances = self
                    .world
                    .senders
                    .as_ref()
                    .map(|p| {
                        p.statuses()
                            .into_iter()
                            .map(|s| (s.address, s.balance_wei))
                            .collect()
                    })
                    .unwrap_or_default();
                cmds.push(Command::RunRefillCycle {
                    head: head.clone(),
                    snap: Arc::clone(&snap),
                    updater_balances,
                });
            }
        }

        // 7. Dual shadow-mode swap probes (PropAMM bootstrap only).
        if self.world.prop_amm_bootstrap && self.world.shadow_mode != ShadowMode::Off {
            let probe_interval =
                Duration::from_secs(self.world.cfg.shadow.probe_interval_secs.max(1));
            if self
                .last_shadow_probe
                .is_none_or(|t| now.saturating_duration_since(t) >= probe_interval)
            {
                self.last_shadow_probe = Some(now);
                if self.world.shadow_mode == ShadowMode::Local {
                    self.log_local_shadow_probe(&snap);
                } else if !self.shadow_probe_in_flight {
                    self.shadow_probe_in_flight = true;
                    cmds.push(Command::RunShadowProbes { head, snap });
                }
            }
        }
    }

    fn log_local_shadow_probe(&self, snap: &carlo_core::snapshot::DecodedPoolSnapshot) {
        let Some(prices) = self.world.virtual_shadow.prices_usd.as_ref() else {
            return;
        };
        if snap.token_count < 2 || prices.len() < 2 {
            return;
        }
        let max_pairs = self.world.cfg.runtime.shadow_max_probe_pairs.max(1);
        let probe_usd = self.world.cfg.shadow.probe_usd;
        for j in (1..snap.token_count).take(max_pairs) {
            let sym_a = token_symbol_for_addr(&self.world.cfg, snap.tokens[0].address);
            let sym_b = token_symbol_for_addr(&self.world.cfg, snap.tokens[j].address);
            let spread_bps = (f64::from(snap.tokens[0].bid_spread_units)
                + f64::from(snap.tokens[j].ask_spread_units))
                / 100.0;
            let pair_label = format!("{sym_a}->{sym_b}");
            self.world
                .telemetry
                .on_shadow_swap_probe(&pair_label, probe_usd, spread_bps, true);
            info!(
                mode = "local",
                pair = %pair_label,
                probe_usd,
                eff_spread_bps = format!("{spread_bps:.2}"),
                "[SHADOW-LOCAL] simulated Maker quote"
            );
        }
    }

    pub(super) fn emit_venue_poll_if_due(
        &mut self,
        head: &ChainBlockHead,
        cmds: &mut Vec<Command>,
    ) {
        if self.venue_poll_in_flight {
            return;
        }
        let Some(venues) = self.world.venues.as_ref() else {
            return;
        };
        let now_ms = self.world.now_unix_ns / 1_000_000;
        let reqs = venues.pools_due_for_rpc_poll(head.block_number, now_ms);
        if !reqs.is_empty() {
            self.venue_poll_in_flight = true;
            cmds.push(Command::PollVenues {
                block_number: head.block_number,
                block_timestamp: head.timestamp.unwrap_or(0),
                block_hash: head.block_hash,
                block_tag: head.block_tag(),
                proposal_key: self.world.chain.active_key(),
                requests: reqs,
            });
        }
    }

    pub(super) fn emit_sender_poll(
        &self,
        block_number: u64,
        include_all: bool,
        poll_idle: bool,
        cmds: &mut Vec<Command>,
    ) {
        let Some(pool) = self.world.senders.as_ref() else {
            return;
        };
        if !pool.has_poll_targets(block_number, include_all, poll_idle) {
            return;
        }
        let targets: Vec<([u8; 20], Option<u64>)> = pool
            .poll_targets_with_options(block_number, include_all, poll_idle)
            .into_iter()
            .map(|(addr, id)| (addr, Some(id)))
            .collect();
        if !targets.is_empty() {
            cmds.push(Command::PollSenders {
                targets,
                block_number,
            });
        }
    }

    pub(super) fn emit_sender_metrics(&self) {
        let Some(pool) = self.world.senders.as_ref() else {
            return;
        };
        let metrics: Vec<SenderStatusMetric> = pool
            .statuses()
            .into_iter()
            .map(|s| SenderStatusMetric {
                address: s.address,
                balance_wei: s.balance_wei,
                in_use: s.in_use,
                needs_resync: s.needs_resync,
                nonce: s.nonce,
            })
            .collect();
        self.world.telemetry.on_sender_balances(&metrics);
    }
}
