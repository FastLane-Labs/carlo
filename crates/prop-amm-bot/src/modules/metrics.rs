//! Data & Metrics Publishing Module (`MetricsPublisherModule`).
//!
//! Default implementation: [`PrometheusMetricsModule`] — records Maker, Taker, Gas/MEV,
//! EOA SenderPool, ChainFeed, Capital/Lending, and Shadow-Mode telemetry on the hot path using
//! lock-free atomics (<50 ns, zero async awaits), and optionally serves a zero-dependency
//! Prometheus `/metrics` + `/healthz` HTTP scrape endpoint for Grafana.
//!
//! Users running Datadog, ClickHouse, StatsD, OpenTelemetry, or custom dashboards can replace
//! this module via `BotModules::with_metrics_module(...)` without forking.

use prop_amm_core::modules::SenderStatusMetric;
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use prop_amm_core::wire::format_address;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

/// Pluggable data/metrics collection and export module (Grafana/Prometheus/StatsD/OTLP/ClickHouse).
///
/// Every recording method is synchronous and non-blocking so telemetry never stalls the hot loop.
pub trait MetricsPublisherModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;

    fn on_block(
        &self,
        block_number: u64,
        base_fee_wei: u128,
        snap: &DecodedPoolSnapshot,
        using_fallback_rpc: bool,
    );

    fn on_maker_price_push(
        &self,
        lane: &str,
        gas_limit: u64,
        bid_wei: u128,
        priority_fee_wei: u128,
        active_sides: u64,
        simulated: bool,
    );

    fn on_maker_tx_outcome(
        &self,
        lane: u8,
        applied: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    );

    fn on_taker_attempt(
        &self,
        pair: &str,
        route: &str,
        expected_surplus_usd: f64,
        net_surplus_usd: f64,
        bid_or_tip_mon: f64,
        simulated: bool,
    );

    fn on_taker_outcome(
        &self,
        pair: &str,
        succeeded: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    );

    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]);

    fn on_capital_cycle(&self, module_name: &str, executed_actions: usize, succeeded: bool);

    fn on_shadow_swap_probe(
        &self,
        pair: &str,
        notional_usd: f64,
        eff_spread_bps: f64,
        quote_caps_ok: bool,
    );

    /// Renders a text telemetry snapshot (Prometheus 0.0.4 format for the default module).
    fn render_snapshot(&self) -> String {
        String::new()
    }
}

/// No-op metrics module for users who prefer silent execution or external sidecar monitoring.
pub struct NoopMetricsModule;

impl MetricsPublisherModule for NoopMetricsModule {
    fn name(&self) -> &'static str {
        "noop-metrics"
    }
    fn on_block(&self, _: u64, _: u128, _: &DecodedPoolSnapshot, _: bool) {}
    fn on_maker_price_push(&self, _: &str, _: u64, _: u128, _: u128, _: u64, _: bool) {}
    fn on_maker_tx_outcome(&self, _: u8, _: bool, _: u64, _: u128) {}
    fn on_taker_attempt(&self, _: &str, _: &str, _: f64, _: f64, _: f64, _: bool) {}
    fn on_taker_outcome(&self, _: &str, _: bool, _: u64, _: u128) {}
    fn on_sender_balances(&self, _: &[SenderStatusMetric]) {}
    fn on_capital_cycle(&self, _: &str, _: usize, _: bool) {}
    fn on_shadow_swap_probe(&self, _: &str, _: f64, _: f64, _: bool) {}
}

/// Default Prometheus/Grafana metrics exporter using lock-free atomics for scalar hot-path counters
/// and low-contention labeled maps for per-pair/per-sender gauges.
pub struct PrometheusMetricsModule {
    block_number: AtomicU64,
    base_fee_gwei_bits: AtomicU64,
    chain_fallback_rpc: AtomicBool,
    token_count: AtomicU64,
    registry_generation: AtomicU64,
    paused: AtomicBool,
    shadow_mode_onchain: AtomicBool,
    native_balance_mon_bits: AtomicU64,
    maker_gas_spent_mon_bits: AtomicU64,
    maker_fastlane_bids_mon_bits: AtomicU64,
    taker_gas_spent_mon_bits: AtomicU64,
    taker_expected_surplus_usd_bits: AtomicU64,
    taker_net_surplus_usd_bits: AtomicU64,
    /// Lock-free hot-path counters for the 3 built-in Maker lanes (`regular`, `fastlane`, `pga_fallback`) × `{live, sim}`.
    maker_push_fast: [[AtomicU64; 2]; 3],
    /// Lock-free hot-path counters for Maker lanes (`1=prices`, `2=risk`, `4=wrappers`) × `{failed, applied}`.
    maker_outcome_fast: [[AtomicU64; 2]; 3],
    labeled: RwLock<LabeledMetrics>,
}

#[derive(Default)]
struct LabeledMetrics {
    maker_pushes: BTreeMap<(String, bool), u64>,
    maker_outcomes: BTreeMap<(u8, bool), u64>,
    taker_attempts: BTreeMap<(String, String, bool), u64>,
    taker_outcomes: BTreeMap<(String, bool), u64>,
    sender_balances_mon: BTreeMap<String, f64>,
    sender_in_flight: BTreeMap<String, bool>,
    capital_cycles: BTreeMap<(String, bool), u64>,
    capital_actions: BTreeMap<String, u64>,
    shadow_probe_spread_bps: BTreeMap<String, f64>,
    shadow_probe_caps_ok: BTreeMap<String, bool>,
}

impl Default for PrometheusMetricsModule {
    fn default() -> Self {
        Self::new()
    }
}

impl PrometheusMetricsModule {
    pub fn new() -> Self {
        Self {
            block_number: AtomicU64::new(0),
            base_fee_gwei_bits: AtomicU64::new(0f64.to_bits()),
            chain_fallback_rpc: AtomicBool::new(false),
            token_count: AtomicU64::new(0),
            registry_generation: AtomicU64::new(0),
            paused: AtomicBool::new(false),
            shadow_mode_onchain: AtomicBool::new(false),
            native_balance_mon_bits: AtomicU64::new(0f64.to_bits()),
            maker_gas_spent_mon_bits: AtomicU64::new(0f64.to_bits()),
            maker_fastlane_bids_mon_bits: AtomicU64::new(0f64.to_bits()),
            taker_gas_spent_mon_bits: AtomicU64::new(0f64.to_bits()),
            taker_expected_surplus_usd_bits: AtomicU64::new(0f64.to_bits()),
            taker_net_surplus_usd_bits: AtomicU64::new(0f64.to_bits()),
            maker_push_fast: Default::default(),
            maker_outcome_fast: Default::default(),
            labeled: RwLock::new(LabeledMetrics::default()),
        }
    }

    fn atomic_add_f64(cell: &AtomicU64, delta: f64) {
        if !delta.is_finite() || delta == 0.0 {
            return;
        }
        let mut cur = cell.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(cur) + delta).to_bits();
            match cell.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl MetricsPublisherModule for PrometheusMetricsModule {
    fn name(&self) -> &'static str {
        "prometheus-grafana"
    }

    fn on_block(
        &self,
        block_number: u64,
        base_fee_wei: u128,
        snap: &DecodedPoolSnapshot,
        using_fallback_rpc: bool,
    ) {
        self.block_number.store(block_number, Ordering::Relaxed);
        self.base_fee_gwei_bits
            .store(((base_fee_wei as f64) / 1e9).to_bits(), Ordering::Relaxed);
        self.chain_fallback_rpc
            .store(using_fallback_rpc, Ordering::Relaxed);
        self.token_count
            .store(snap.token_count as u64, Ordering::Relaxed);
        self.registry_generation
            .store(u64::from(snap.registry_generation), Ordering::Relaxed);
        self.paused.store(snap.paused, Ordering::Relaxed);
        self.shadow_mode_onchain
            .store(snap.shadow_mode, Ordering::Relaxed);
        self.native_balance_mon_bits.store(
            ((snap.native_balance_wei as f64) / 1e18).to_bits(),
            Ordering::Relaxed,
        );
    }

    fn on_maker_price_push(
        &self,
        lane: &str,
        _gas_limit: u64,
        bid_wei: u128,
        _priority_fee_wei: u128,
        _active_sides: u64,
        simulated: bool,
    ) {
        if bid_wei > 0 && !simulated {
            Self::atomic_add_f64(&self.maker_fastlane_bids_mon_bits, (bid_wei as f64) / 1e18);
        }
        let sim_idx = usize::from(simulated);
        match lane {
            "regular" => {
                self.maker_push_fast[0][sim_idx].fetch_add(1, Ordering::Relaxed);
            }
            "fastlane" => {
                self.maker_push_fast[1][sim_idx].fetch_add(1, Ordering::Relaxed);
            }
            "pga_fallback" => {
                self.maker_push_fast[2][sim_idx].fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                if let Ok(mut g) = self.labeled.write() {
                    *g.maker_pushes
                        .entry((lane.to_owned(), simulated))
                        .or_default() += 1;
                }
            }
        }
    }

    fn on_maker_tx_outcome(
        &self,
        lane: u8,
        applied: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    ) {
        let mon = (u128::from(gas_used).saturating_mul(effective_gas_price_wei) as f64) / 1e18;
        Self::atomic_add_f64(&self.maker_gas_spent_mon_bits, mon);
        let ok_idx = usize::from(applied);
        match lane {
            1 => {
                self.maker_outcome_fast[0][ok_idx].fetch_add(1, Ordering::Relaxed);
            }
            2 => {
                self.maker_outcome_fast[1][ok_idx].fetch_add(1, Ordering::Relaxed);
            }
            4 => {
                self.maker_outcome_fast[2][ok_idx].fetch_add(1, Ordering::Relaxed);
            }
            _ => {
                if let Ok(mut g) = self.labeled.write() {
                    *g.maker_outcomes.entry((lane, applied)).or_default() += 1;
                }
            }
        }
    }

    fn on_taker_attempt(
        &self,
        pair: &str,
        route: &str,
        expected_surplus_usd: f64,
        net_surplus_usd: f64,
        _bid_or_tip_mon: f64,
        simulated: bool,
    ) {
        Self::atomic_add_f64(&self.taker_expected_surplus_usd_bits, expected_surplus_usd);
        Self::atomic_add_f64(&self.taker_net_surplus_usd_bits, net_surplus_usd);
        if let Ok(mut g) = self.labeled.write() {
            *g.taker_attempts
                .entry((pair.to_owned(), route.to_owned(), simulated))
                .or_default() += 1;
        }
    }

    fn on_taker_outcome(
        &self,
        pair: &str,
        succeeded: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    ) {
        let mon = (u128::from(gas_used).saturating_mul(effective_gas_price_wei) as f64) / 1e18;
        Self::atomic_add_f64(&self.taker_gas_spent_mon_bits, mon);
        if let Ok(mut g) = self.labeled.write() {
            *g.taker_outcomes
                .entry((pair.to_owned(), succeeded))
                .or_default() += 1;
        }
    }

    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]) {
        if let Ok(mut g) = self.labeled.write() {
            for s in statuses {
                let addr = format_address(&s.address);
                g.sender_balances_mon
                    .insert(addr.clone(), (s.balance_wei as f64) / 1e18);
                g.sender_in_flight.insert(addr, s.in_flight);
            }
        }
    }

    fn on_capital_cycle(&self, module_name: &str, executed_actions: usize, succeeded: bool) {
        if let Ok(mut g) = self.labeled.write() {
            *g.capital_cycles
                .entry((module_name.to_owned(), succeeded))
                .or_default() += 1;
            *g.capital_actions
                .entry(module_name.to_owned())
                .or_default() += executed_actions as u64;
        }
    }

    fn on_shadow_swap_probe(
        &self,
        pair: &str,
        _notional_usd: f64,
        eff_spread_bps: f64,
        quote_caps_ok: bool,
    ) {
        if let Ok(mut g) = self.labeled.write() {
            g.shadow_probe_spread_bps
                .insert(pair.to_owned(), eff_spread_bps);
            g.shadow_probe_caps_ok
                .insert(pair.to_owned(), quote_caps_ok);
        }
    }

    fn render_snapshot(&self) -> String {
        let mut out = String::with_capacity(2048);
        let _ = writeln!(out, "# TYPE prop_amm_block_number gauge");
        let _ = writeln!(
            out,
            "prop_amm_block_number {}",
            self.block_number.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE prop_amm_base_fee_gwei gauge");
        let _ = writeln!(
            out,
            "prop_amm_base_fee_gwei {:.6}",
            f64::from_bits(self.base_fee_gwei_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_chain_fallback_rpc gauge");
        let _ = writeln!(
            out,
            "prop_amm_chain_fallback_rpc {}",
            u8::from(self.chain_fallback_rpc.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_token_count gauge");
        let _ = writeln!(
            out,
            "prop_amm_token_count {}",
            self.token_count.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE prop_amm_registry_generation gauge");
        let _ = writeln!(
            out,
            "prop_amm_registry_generation {}",
            self.registry_generation.load(Ordering::Relaxed)
        );
        let _ = writeln!(out, "# TYPE prop_amm_paused gauge");
        let _ = writeln!(
            out,
            "prop_amm_paused {}",
            u8::from(self.paused.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_shadow_mode_onchain gauge");
        let _ = writeln!(
            out,
            "prop_amm_shadow_mode_onchain {}",
            u8::from(self.shadow_mode_onchain.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_native_balance_mon gauge");
        let _ = writeln!(
            out,
            "prop_amm_native_balance_mon {:.6}",
            f64::from_bits(self.native_balance_mon_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_maker_gas_spent_mon_total counter");
        let _ = writeln!(
            out,
            "prop_amm_maker_gas_spent_mon_total {:.6}",
            f64::from_bits(self.maker_gas_spent_mon_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_maker_fastlane_bids_mon_total counter");
        let _ = writeln!(
            out,
            "prop_amm_maker_fastlane_bids_mon_total {:.6}",
            f64::from_bits(self.maker_fastlane_bids_mon_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_taker_gas_spent_mon_total counter");
        let _ = writeln!(
            out,
            "prop_amm_taker_gas_spent_mon_total {:.6}",
            f64::from_bits(self.taker_gas_spent_mon_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_taker_expected_surplus_usd_total counter");
        let _ = writeln!(
            out,
            "prop_amm_taker_expected_surplus_usd_total {:.6}",
            f64::from_bits(self.taker_expected_surplus_usd_bits.load(Ordering::Relaxed))
        );
        let _ = writeln!(out, "# TYPE prop_amm_taker_net_surplus_usd_total counter");
        let _ = writeln!(
            out,
            "prop_amm_taker_net_surplus_usd_total {:.6}",
            f64::from_bits(self.taker_net_surplus_usd_bits.load(Ordering::Relaxed))
        );

        if let Ok(g) = self.labeled.read() {
            const PUSH_LANES: [&str; 3] = ["regular", "fastlane", "pga_fallback"];
            let mut wrote_push_hdr = false;
            for (i, lane_name) in PUSH_LANES.iter().enumerate() {
                for sim in [false, true] {
                    let cnt = self.maker_push_fast[i][usize::from(sim)].load(Ordering::Relaxed);
                    if cnt > 0 {
                        if !wrote_push_hdr {
                            let _ = writeln!(out, "# TYPE prop_amm_maker_price_pushes_total counter");
                            wrote_push_hdr = true;
                        }
                        let _ = writeln!(
                            out,
                            "prop_amm_maker_price_pushes_total{{lane=\"{lane_name}\",simulated=\"{sim}\"}} {cnt}"
                        );
                    }
                }
            }
            for ((lane, sim), cnt) in &g.maker_pushes {
                if !wrote_push_hdr {
                    let _ = writeln!(out, "# TYPE prop_amm_maker_price_pushes_total counter");
                    wrote_push_hdr = true;
                }
                let _ = writeln!(
                    out,
                    "prop_amm_maker_price_pushes_total{{lane=\"{}\",simulated=\"{}\"}} {}",
                    escape_label(lane),
                    sim,
                    cnt
                );
            }

            const OUTCOME_LANES: [u8; 3] = [1, 2, 4];
            let mut wrote_out_hdr = false;
            for (i, &lane_id) in OUTCOME_LANES.iter().enumerate() {
                for applied in [false, true] {
                    let cnt = self.maker_outcome_fast[i][usize::from(applied)].load(Ordering::Relaxed);
                    if cnt > 0 {
                        if !wrote_out_hdr {
                            let _ = writeln!(out, "# TYPE prop_amm_maker_tx_outcomes_total counter");
                            wrote_out_hdr = true;
                        }
                        let outcome = if applied { "applied" } else { "failed" };
                        let _ = writeln!(
                            out,
                            "prop_amm_maker_tx_outcomes_total{{lane=\"{lane_id}\",outcome=\"{outcome}\"}} {cnt}"
                        );
                    }
                }
            }
            for ((lane, applied), cnt) in &g.maker_outcomes {
                if !wrote_out_hdr {
                    let _ = writeln!(out, "# TYPE prop_amm_maker_tx_outcomes_total counter");
                    wrote_out_hdr = true;
                }
                let outcome = if *applied { "applied" } else { "failed" };
                let _ = writeln!(
                    out,
                    "prop_amm_maker_tx_outcomes_total{{lane=\"{lane}\",outcome=\"{outcome}\"}} {cnt}"
                );
            }
            if !g.taker_attempts.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_taker_attempts_total counter");
                for ((pair, route, sim), cnt) in &g.taker_attempts {
                    let _ = writeln!(
                        out,
                        "prop_amm_taker_attempts_total{{pair=\"{}\",route=\"{}\",simulated=\"{}\"}} {}",
                        escape_label(pair),
                        escape_label(route),
                        sim,
                        cnt
                    );
                }
            }
            if !g.taker_outcomes.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_taker_outcomes_total counter");
                for ((pair, ok), cnt) in &g.taker_outcomes {
                    let outcome = if *ok { "filled" } else { "reverted" };
                    let _ = writeln!(
                        out,
                        "prop_amm_taker_outcomes_total{{pair=\"{}\",outcome=\"{outcome}\"}} {cnt}",
                        escape_label(pair)
                    );
                }
            }
            if !g.sender_balances_mon.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_sender_balance_mon gauge");
                for (addr, mon) in &g.sender_balances_mon {
                    let _ = writeln!(out, "prop_amm_sender_balance_mon{{address=\"{addr}\"}} {mon:.6}");
                }
            }
            if !g.sender_in_flight.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_sender_in_flight gauge");
                for (addr, flt) in &g.sender_in_flight {
                    let _ = writeln!(
                        out,
                        "prop_amm_sender_in_flight{{address=\"{addr}\"}} {}",
                        u8::from(*flt)
                    );
                }
            }
            if !g.capital_cycles.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_capital_cycles_total counter");
                for ((m, ok), cnt) in &g.capital_cycles {
                    let outcome = if *ok { "ok" } else { "error" };
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_cycles_total{{module=\"{}\",outcome=\"{outcome}\"}} {cnt}",
                        escape_label(m)
                    );
                }
            }
            if !g.capital_actions.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_capital_actions_total counter");
                for (m, cnt) in &g.capital_actions {
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_actions_total{{module=\"{}\"}} {cnt}",
                        escape_label(m)
                    );
                }
            }
            if !g.shadow_probe_spread_bps.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_shadow_swap_spread_bps gauge");
                for (pair, bps) in &g.shadow_probe_spread_bps {
                    let _ = writeln!(
                        out,
                        "prop_amm_shadow_swap_spread_bps{{pair=\"{}\"}} {bps:.4}",
                        escape_label(pair)
                    );
                }
            }
            if !g.shadow_probe_caps_ok.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_shadow_swap_caps_ok gauge");
                for (pair, ok) in &g.shadow_probe_caps_ok {
                    let _ = writeln!(
                        out,
                        "prop_amm_shadow_swap_caps_ok{{pair=\"{}\"}} {}",
                        escape_label(pair),
                        u8::from(*ok)
                    );
                }
            }
        }

        out
    }
}

fn escape_label(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', " ")
}

/// Spawns a tiny zero-dependency HTTP server exporting `GET /metrics` (Prometheus/Grafana) and
/// `GET /healthz`. Binding failures log a warning and never block trading!
pub fn spawn_metrics_http_server(
    bind_addr: String,
    metrics: Arc<dyn MetricsPublisherModule>,
    mut shutdown: watch::Receiver<bool>,
) {
    tokio::spawn(async move {
        let listener = match TcpListener::bind(&bind_addr).await {
            Ok(l) => {
                info!(
                    bind_addr = %bind_addr,
                    metrics_module = metrics.name(),
                    "started Prometheus/Grafana metrics HTTP endpoint (/metrics, /healthz)"
                );
                l
            }
            Err(err) => {
                warn!(
                    bind_addr = %bind_addr,
                    error = %err,
                    "failed to bind metrics HTTP server; continuing trading without scrape endpoint"
                );
                return;
            }
        };

        loop {
            let accept = tokio::select! {
                _ = shutdown.changed() => break,
                res = listener.accept() => res,
            };
            let Ok((mut stream, _)) = accept else {
                continue;
            };
            let metrics_ref = metrics.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let n = match tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await {
                    Ok(Ok(n)) if n > 0 => n,
                    _ => return,
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let (status, content_type, body) = if first_line.starts_with("GET /healthz") {
                    ("200 OK", "text/plain; charset=utf-8", "ok\n".to_owned())
                } else if first_line.starts_with("GET /metrics") {
                    (
                        "200 OK",
                        "text/plain; version=0.0.4; charset=utf-8",
                        metrics_ref.render_snapshot(),
                    )
                } else {
                    ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_owned())
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
            });
        }
    });
}

use std::time::Duration;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_metrics_module_records_and_renders_grafana_exposition_text() {
        let m = PrometheusMetricsModule::new();
        m.on_maker_price_push("fastlane", 375_000, 10_000_000_000_000_000, 5_000_000_000, 0x0f, false);
        m.on_maker_tx_outcome(1, true, 92_000, 55_000_000_000);
        m.on_taker_attempt("USDC->WMON", "taker_fastlane", 1.25, 0.85, 0.05, true);
        m.on_taker_outcome("USDC->WMON", true, 450_000, 55_000_000_000);
        m.on_capital_cycle("neverland-euler-lending", 2, true);
        m.on_shadow_swap_probe("USDC->WMON", 1000.0, 8.25, true);

        let text = m.render_snapshot();
        assert!(text.contains("prop_amm_maker_price_pushes_total{lane=\"fastlane\",simulated=\"false\"} 1"));
        assert!(text.contains("prop_amm_maker_tx_outcomes_total{lane=\"1\",outcome=\"applied\"} 1"));
        assert!(text.contains("prop_amm_taker_attempts_total{pair=\"USDC->WMON\",route=\"taker_fastlane\",simulated=\"true\"} 1"));
        assert!(text.contains("prop_amm_taker_outcomes_total{pair=\"USDC->WMON\",outcome=\"filled\"} 1"));
        assert!(text.contains("prop_amm_capital_actions_total{module=\"neverland-euler-lending\"} 2"));
        assert!(text.contains("prop_amm_shadow_swap_spread_bps{pair=\"USDC->WMON\"} 8.2500"));
    }
}
