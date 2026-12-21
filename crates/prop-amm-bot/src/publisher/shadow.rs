//! Dual shadow-mode simulation helpers (`ShadowMode::Local` and `ShadowMode::Onchain`).
//!
//! - `ShadowMode::Local`: simulates Maker price pushes, cadence/gas telemetry, and virtual quotes
//!   with zero signing keys and zero onchain transactions.
//! - `ShadowMode::Onchain`: executes live read-only `PropAMM.shadowSimulateSwap` `eth_call` probes
//!   against the real updated onchain valuations, inventory, risk, wrappers, and caps.

use super::planning::token_symbol_for_addr;
use super::SharedRuntime;
use crate::modules::PolicyContext;
use crate::rpc::BlockHead;
use prop_amm_core::config::ShadowMode;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::{next_price_sequence, parse_address};
use tracing::{info, warn};

#[derive(Clone, Debug, Default)]
pub(super) struct VirtualShadowState {
    pub(super) posted_block: Option<u64>,
    pub(super) prices_usd: Option<Vec<f64>>,
    pub(super) sides_mask: Option<u64>,
    pub(super) price_sequence: u16,
    pub(super) sim_price_pushes: u64,
    pub(super) sim_taker_fills: u64,
    pub(super) sim_gas_mon_spent: f64,
    pub(super) sim_fastlane_bids_mon: f64,
    pub(super) sim_taker_net_surplus_usd: f64,
}

impl SharedRuntime {
    /// Fully local Maker cadence & gas simulation (ZERO onchain transactions sent).
    pub(super) fn maybe_simulate_local_price_push(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let Ok(plan) = self.policy.evaluate_maker_prices(&PolicyContext {
            cfg: &self.cfg,
            head,
            snap,
            valuations: &self.valuations,
            shorts: &self.shorts,
        }) else {
            return;
        };
        let baseline = {
            let vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
            (vs.posted_block, vs.prices_usd.clone(), vs.sides_mask)
        };
        let Some(eval) = self.evaluate_maker_price_route(head, snap, &plan, baseline, true) else {
            return;
        };
        let bid_mon = (eval.bid_wei as f64) / 1e18;
        let gas_cost_mon = ((eval.gas_limit as f64)
            * ((head.base_fee_wei.saturating_add(eval.priced.priority_fee_wei)) as f64))
            / 1e18;
        let (seq, total_pushes) = {
            let mut vs = self.virtual_shadow.lock().expect("virtual_shadow lock");
            vs.price_sequence = next_price_sequence(vs.price_sequence);
            vs.posted_block = Some(head.block_number);
            vs.prices_usd = Some(plan.prices_usd.clone());
            vs.sides_mask = Some(plan.sides_mask);
            vs.sim_price_pushes = vs.sim_price_pushes.saturating_add(1);
            vs.sim_gas_mon_spent += gas_cost_mon;
            vs.sim_fastlane_bids_mon += bid_mon;
            (vs.price_sequence, vs.sim_price_pushes)
        };
        self.metrics.on_maker_price_push(
            eval.lane_name,
            eval.gas_limit,
            eval.bid_wei,
            eval.priced.priority_fee_wei,
            plan.sides_mask,
            true,
        );
        let summary: Vec<String> = snap
            .tokens
            .iter()
            .enumerate()
            .map(|(i, tok)| {
                let sym = token_symbol_for_addr(&self.cfg, tok.address);
                format!("{sym}=${:.4}", plan.prices_usd[i])
            })
            .collect();
        info!(
            mode = "local",
            lane = eval.lane_name,
            reason = ?eval.route,
            seq,
            total_sim_pushes = total_pushes,
            block = head.block_number,
            sides = format!("0x{:x}", plan.sides_mask),
            gas_limit = eval.gas_limit,
            est_gas_mon = format!("{:.5}", gas_cost_mon),
            est_bid_mon = format!("{:.4}", bid_mon),
            marks = %summary.join(", "),
            "[SHADOW-LOCAL] simulated Maker price push (no tx sent)"
        );
    }

    /// Periodic simulated Maker swaps for BOTH shadow modes:
    /// - `ShadowMode::Onchain`: executes real onchain `PropAMM.shadowSimulateSwap` `eth_call`s
    ///   against the live updated onchain valuations, inventory, risk, wrappers, and caps.
    /// - `ShadowMode::Local`: computes local simulated two-way Maker quotes from virtual posted
    ///   Monte valuations + configured spreads and prints cumulative virtual cost/PnL telemetry.
    pub(super) async fn run_shadow_probes(&self, head: &BlockHead, snap: &DecodedPoolSnapshot) {
        let probe_usd = self.cfg.shadow.probe_usd;
        // Build up to 6 representative directed probe pairs (explicit taker pairs first, else anchor<->other).
        let mut pairs: Vec<(usize, usize)> = Vec::new();
        for tp in &self.cfg.taker.pairs {
            let i_opt = self
                .cfg
                .find_token_config(&tp.token_in)
                .and_then(|t| parse_address(&t.address).ok())
                .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
            let o_opt = self
                .cfg
                .find_token_config(&tp.token_out)
                .and_then(|t| parse_address(&t.address).ok())
                .and_then(|a| snap.tokens.iter().position(|st| st.address == a));
            if let (Some(i), Some(o)) = (i_opt, o_opt)
                && i != o
                && !pairs.contains(&(i, o))
            {
                pairs.push((i, o));
            }
        }
        if pairs.is_empty() && snap.token_count >= 2 {
            for j in 1..snap.token_count.min(4) {
                pairs.push((0, j));
                pairs.push((j, 0));
            }
        }
        pairs.truncate(6);

        match self.shadow_mode {
            ShadowMode::Onchain => {
                let block_tag = head.block_tag();
                for (in_idx, out_idx) in pairs {
                    let tok_in = &snap.tokens[in_idx];
                    let tok_out = &snap.tokens[out_idx];
                    let Some(px_in) = tok_in.price_usd.filter(|p| p.is_finite() && *p > 0.0) else {
                        continue;
                    };
                    let Some(px_out) = tok_out.price_usd.filter(|p| p.is_finite() && *p > 0.0) else {
                        continue;
                    };
                    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
                    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
                    let amount_in_raw = ((probe_usd / px_in) * in_scale)
                        .floor()
                        .clamp(1.0, u128::MAX as f64) as u128;
                    let sym_in = token_symbol_for_addr(&self.cfg, tok_in.address);
                    let sym_out = token_symbol_for_addr(&self.cfg, tok_out.address);
                    match self
                        .rpc
                        .read_shadow_simulate_swap_at(
                            self.prop_amm,
                            tok_in.address,
                            tok_out.address,
                            amount_in_raw,
                            &block_tag,
                        )
                        .await
                    {
                        Ok(res) => {
                            let amt_in_h = (amount_in_raw as f64) / in_scale;
                            let amt_out_h = (res.amount_out as f64) / out_scale;
                            let fair_out_h = amt_in_h * (px_in / px_out);
                            let eff_spread_bps = if fair_out_h > 0.0 {
                                ((fair_out_h - amt_out_h) / fair_out_h) * 10_000.0
                            } else {
                                0.0
                            };
                            let age_blocks = head.block_number.saturating_sub(res.last_posted_block);
                            let pair_label = format!("{sym_in}->{sym_out}");
                            self.metrics.on_shadow_swap_probe(
                                &pair_label,
                                (res.notional_usd_wad as f64) / 1e18,
                                eff_spread_bps,
                                res.passes_quote_caps && res.passes_settle_caps,
                            );
                            info!(
                                mode = "onchain",
                                pair = %pair_label,
                                block = head.block_number,
                                amount_in = format!("{:.4}", amt_in_h),
                                amount_out = format!("{:.6}", amt_out_h),
                                notional_usd = format!("{:.2}", (res.notional_usd_wad as f64) / 1e18),
                                eff_spread_bps = format!("{:.2}", eff_spread_bps),
                                base_spread_bps = format!("{:.2}", (res.spread_units as f64) / 100.0),
                                friction_bps = format!("{:.2}", (res.friction_units as f64) / 100.0),
                                penalty_usd = format!("{:.4}", (res.penalty_usd_wad as f64) / 1e18),
                                wrapper_usd = format!("{:.4}", (res.wrapper_cost_usd_wad as f64) / 1e18),
                                age_blocks,
                                pair_enabled = res.pair_enabled,
                                quote_caps_ok = res.passes_quote_caps,
                                settle_caps_ok = res.passes_settle_caps,
                                "[SHADOW-ONCHAIN] simulated Maker swap (real onchain shadowSimulateSwap)"
                            );
                        }
                        Err(err) => {
                            warn!(
                                mode = "onchain",
                                pair = %format!("{sym_in}->{sym_out}"),
                                block = head.block_number,
                                error = %err,
                                "[SHADOW-ONCHAIN] shadowSimulateSwap unavailable (awaiting initial risk/wrapper/price push?)"
                            );
                        }
                    }
                }
            }
            ShadowMode::Local => {
                let vs = self.virtual_shadow.lock().expect("virtual_shadow lock").clone();
                let Some(prices) = vs.prices_usd.as_ref() else {
                    info!(
                        mode = "local",
                        block = head.block_number,
                        "[SHADOW-LOCAL] waiting for live Monte valuations before simulating Maker quotes"
                    );
                    return;
                };
                for (in_idx, out_idx) in pairs {
                    let tok_in = &snap.tokens[in_idx];
                    let tok_out = &snap.tokens[out_idx];
                    let px_in = prices.get(in_idx).copied().unwrap_or(0.0);
                    let px_out = prices.get(out_idx).copied().unwrap_or(0.0);
                    if px_in <= 0.0 || px_out <= 0.0 {
                        continue;
                    }
                    let sym_in = token_symbol_for_addr(&self.cfg, tok_in.address);
                    let sym_out = token_symbol_for_addr(&self.cfg, tok_out.address);
                    let bid_bps = (tok_in.bid_spread_units as f64) / 100.0;
                    let ask_bps = (tok_out.ask_spread_units as f64) / 100.0;
                    let cat_in_bps = snap
                        .categories
                        .get(usize::from(tok_in.category))
                        .map(|c| (c.category_spread_units as f64) / 100.0)
                        .unwrap_or(0.0);
                    let cat_out_bps = if tok_out.category != tok_in.category {
                        snap.categories
                            .get(usize::from(tok_out.category))
                            .map(|c| (c.category_spread_units as f64) / 100.0)
                            .unwrap_or(0.0)
                    } else {
                        0.0
                    };
                    let pair_spread_bps = self
                        .cfg
                        .monte
                        .pair_spreads_bps
                        .get(&format!("{sym_in}/{sym_out}"))
                        .or_else(|| self.cfg.monte.pair_spreads_bps.get(&format!("{sym_out}/{sym_in}")))
                        .copied()
                        .unwrap_or(0.0);
                    let vol_bps = ((tok_in.volume_rate_units as f64) / 100.0) * (probe_usd / 1_000.0);
                    let age_blocks = vs
                        .posted_block
                        .map(|b| head.block_number.saturating_sub(b))
                        .unwrap_or(0);
                    let widen_bps = (age_blocks as f64) * self.cfg.risk.widen_per_block_bps;
                    let total_bps =
                        bid_bps + ask_bps + cat_in_bps + cat_out_bps + pair_spread_bps + vol_bps + widen_bps;
                    let amt_in_h = probe_usd / px_in;
                    let sim_out_h = (probe_usd / px_out) * (1.0 - total_bps / 10_000.0).max(0.0);

                    // Evaluate actual token & category inventory caps from `snap` (synthetic pools have INFINITY caps;
                    // real deployed pools with cap=0 accurately report `caps_ok = false`!).
                    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
                    let add_in_raw = (amt_in_h * in_scale).round().clamp(0.0, u128::MAX as f64) as u128;
                    let tok_cap = snap.token_cap_raw(in_idx);
                    let tok_cap_ok =
                        tok_cap == u128::MAX || tok_in.physical_balance.saturating_add(add_in_raw) <= tok_cap;
                    let cat_cap_wad = snap.category_cap_usd_wad(usize::from(tok_in.category));
                    let cat_cap_ok = if cat_cap_wad == u128::MAX {
                        true
                    } else if cat_cap_wad == 0 {
                        false
                    } else {
                        let cat_cap_usd = (cat_cap_wad as f64) / 1e18;
                        let cur_cat_usd: f64 = snap
                            .tokens
                            .iter()
                            .enumerate()
                            .filter(|(_, t)| t.category == tok_in.category)
                            .map(|(idx, t)| {
                                let p = prices.get(idx).copied().unwrap_or(0.0);
                                (t.physical_balance as f64 / 10f64.powi(i32::from(t.decimals))) * p
                            })
                            .sum();
                        let delta_usd = if tok_in.category == tok_out.category {
                            (probe_usd - sim_out_h * px_out).max(0.0)
                        } else {
                            probe_usd
                        };
                        cur_cat_usd + delta_usd <= cat_cap_usd
                    };
                    let caps_ok = tok_cap_ok && cat_cap_ok;
                    let pair_label = format!("{sym_in}->{sym_out}");
                    self.metrics
                        .on_shadow_swap_probe(&pair_label, probe_usd, total_bps, caps_ok);
                    info!(
                        mode = "local",
                        pair = %pair_label,
                        amount_in = format!("{:.4}", amt_in_h),
                        sim_amount_out = format!("{:.6}", sim_out_h),
                        notional_usd = format!("{:.2}", probe_usd),
                        est_spread_bps = format!("{:.2}", total_bps),
                        caps_ok,
                        age_blocks,
                        total_sim_pushes = vs.sim_price_pushes,
                        est_total_gas_mon = format!("{:.4}", vs.sim_gas_mon_spent),
                        est_total_bids_mon = format!("{:.4}", vs.sim_fastlane_bids_mon),
                        sim_taker_fills = vs.sim_taker_fills,
                        sim_taker_net_usd = format!("{:.4}", vs.sim_taker_net_surplus_usd),
                        "[SHADOW-LOCAL] simulated Maker quote"
                    );
                }
            }
            ShadowMode::Off => {}
        }
    }

}
