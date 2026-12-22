//! Fire-and-forget telemetry sink (`TelemetrySink`) and default Prometheus `/metrics` + `/healthz`
//! exporter (`PrometheusTelemetry`).
//!
//! All recording methods are strictly synchronous and non-blocking (lock-free atomics for hot
//! scalar counters, low-contention labeled maps for gauges) so telemetry never stalls the Core
//! thread. Downstream teams can swap in Datadog, ClickHouse, StatsD, OpenTelemetry, or a flight
//! recorder via `RuntimeBuilder::with_telemetry(...)`.

use carlo_core::execution::SenderStatusMetric;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::format_address;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

/// Pluggable telemetry & metrics sink.
pub trait TelemetrySink: Send + Sync + 'static {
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

    /// Reports a confirmed Maker lane outcome (`gas_used` carries effective billed gas when known).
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

    /// Reports a confirmed Taker outcome (`gas_used` carries effective billed gas when known).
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

    /// Renders a text telemetry snapshot (Prometheus 0.0.4 format for the default sink).
    fn render_snapshot(&self) -> String {
        String::new()
    }
}

/// Zero-overhead silent telemetry sink (used in tests, replay, or silent setups).
pub struct NoopTelemetry;

impl TelemetrySink for NoopTelemetry {
    fn name(&self) -> &'static str {
        "noop-telemetry"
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

/// Standard Maker push lanes tracked with dedicated lock-free `AtomicU64` slots (zero RwLock
/// acquisition on the hot submission path!).
const FAST_MAKER_LANES: [(&str, bool); 12] = [
    ("regular", false),
    ("regular", true),
    ("fastlane", false),
    ("fastlane", true),
    ("pga_fallback", false),
    ("pga_fallback", true),
    ("urgent_fastlane", false),
    ("urgent_fastlane", true),
    ("urgent_pga", false),
    ("urgent_pga", true),
    ("bundled", false),
    ("bundled", true),
];

#[inline]
fn fast_maker_lane_slot(lane: &str, simulated: bool) -> Option<usize> {
    let base = match lane {
        "regular" => 0,
        "fastlane" => 2,
        "pga_fallback" => 4,
        "urgent_fastlane" => 6,
        "urgent_pga" => 8,
        "bundled" => 10,
        _ => return None,
    };
    Some(base + usize::from(simulated))
}

/// Default Prometheus/Grafana metrics sink using lock-free atomics for hot-path scalars and
/// fast-lane counters, plus read-lock-only steady-state `AtomicU64` maps for dynamic labels.
pub struct PrometheusTelemetry {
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
    fast_maker_pushes: [AtomicU64; FAST_MAKER_LANES.len()],
    labeled: RwLock<LabeledMetrics>,
}

#[derive(Default)]
struct LabeledMetrics {
    maker_pushes: BTreeMap<(String, bool), AtomicU64>,
    maker_outcomes: BTreeMap<(u8, bool), AtomicU64>,
    taker_attempts: BTreeMap<(String, String, bool), AtomicU64>,
    taker_outcomes: BTreeMap<(String, bool), AtomicU64>,
    sender_balances_mon: BTreeMap<String, f64>,
    sender_in_use: BTreeMap<String, bool>,
    capital_cycles: BTreeMap<(String, bool), AtomicU64>,
    capital_actions: BTreeMap<String, AtomicU64>,
    shadow_spread_bps: BTreeMap<String, f64>,
    shadow_caps_ok: BTreeMap<String, bool>,
}

impl Default for PrometheusTelemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl PrometheusTelemetry {
    pub fn new() -> Self {
        Self {
            block_number: AtomicU64::new(0),
            base_fee_gwei_bits: AtomicU64::new(0.0f64.to_bits()),
            chain_fallback_rpc: AtomicBool::new(false),
            token_count: AtomicU64::new(0),
            registry_generation: AtomicU64::new(0),
            paused: AtomicBool::new(false),
            shadow_mode_onchain: AtomicBool::new(false),
            native_balance_mon_bits: AtomicU64::new(0.0f64.to_bits()),
            maker_gas_spent_mon_bits: AtomicU64::new(0.0f64.to_bits()),
            maker_fastlane_bids_mon_bits: AtomicU64::new(0.0f64.to_bits()),
            taker_gas_spent_mon_bits: AtomicU64::new(0.0f64.to_bits()),
            taker_expected_surplus_usd_bits: AtomicU64::new(0.0f64.to_bits()),
            taker_net_surplus_usd_bits: AtomicU64::new(0.0f64.to_bits()),
            fast_maker_pushes: std::array::from_fn(|_| AtomicU64::new(0)),
            labeled: RwLock::new(LabeledMetrics::default()),
        }
    }

    #[inline]
    fn add_f64(slot: &AtomicU64, delta: f64) {
        if !delta.is_finite() || delta == 0.0 {
            return;
        }
        let mut cur = slot.load(Ordering::Relaxed);
        loop {
            let next = (f64::from_bits(cur) + delta).to_bits();
            match slot.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }
}

impl TelemetrySink for PrometheusTelemetry {
    fn name(&self) -> &'static str {
        "prometheus-telemetry"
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
            Self::add_f64(&self.maker_fastlane_bids_mon_bits, (bid_wei as f64) / 1e18);
        }
        if let Some(idx) = fast_maker_lane_slot(lane, simulated) {
            self.fast_maker_pushes[idx].fetch_add(1, Ordering::Relaxed);
            return;
        }
        // Fallback for custom lane names: read-lock fast path, write-lock only on first sighting.
        let key = (lane.to_owned(), simulated);
        if let Ok(g) = self.labeled.read()
            && let Some(c) = g.maker_pushes.get(&key)
        {
            c.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.labeled.write() {
            g.maker_pushes
                .entry(key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_maker_tx_outcome(
        &self,
        lane: u8,
        applied: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    ) {
        let gas_mon = (u128::from(gas_used).saturating_mul(effective_gas_price_wei) as f64) / 1e18;
        Self::add_f64(&self.maker_gas_spent_mon_bits, gas_mon);
        if let Ok(g) = self.labeled.read()
            && let Some(c) = g.maker_outcomes.get(&(lane, applied))
        {
            c.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.labeled.write() {
            g.maker_outcomes
                .entry((lane, applied))
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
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
        if !simulated {
            Self::add_f64(&self.taker_expected_surplus_usd_bits, expected_surplus_usd);
            Self::add_f64(&self.taker_net_surplus_usd_bits, net_surplus_usd);
        }
        let key = (pair.to_owned(), route.to_owned(), simulated);
        if let Ok(g) = self.labeled.read()
            && let Some(c) = g.taker_attempts.get(&key)
        {
            c.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.labeled.write() {
            g.taker_attempts
                .entry(key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_taker_outcome(
        &self,
        pair: &str,
        succeeded: bool,
        gas_used: u64,
        effective_gas_price_wei: u128,
    ) {
        let gas_mon = (u128::from(gas_used).saturating_mul(effective_gas_price_wei) as f64) / 1e18;
        Self::add_f64(&self.taker_gas_spent_mon_bits, gas_mon);
        let key = (pair.to_owned(), succeeded);
        if let Ok(g) = self.labeled.read()
            && let Some(c) = g.taker_outcomes.get(&key)
        {
            c.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.labeled.write() {
            g.taker_outcomes
                .entry(key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]) {
        if let Ok(mut g) = self.labeled.write() {
            for s in statuses {
                let addr = format_address(&s.address);
                g.sender_balances_mon
                    .insert(addr.clone(), (s.balance_wei as f64) / 1e18);
                g.sender_in_use.insert(addr, s.in_use);
            }
        }
    }

    fn on_capital_cycle(&self, module_name: &str, executed_actions: usize, succeeded: bool) {
        let cycle_key = (module_name.to_owned(), succeeded);
        let act_key = module_name.to_owned();
        if let Ok(g) = self.labeled.read()
            && let Some(c) = g.capital_cycles.get(&cycle_key)
            && let Some(a) = g.capital_actions.get(&act_key)
        {
            c.fetch_add(1, Ordering::Relaxed);
            a.fetch_add(executed_actions as u64, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.labeled.write() {
            g.capital_cycles
                .entry(cycle_key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
            g.capital_actions
                .entry(act_key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(executed_actions as u64, Ordering::Relaxed);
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
            g.shadow_spread_bps.insert(pair.to_owned(), eff_spread_bps);
            g.shadow_caps_ok.insert(pair.to_owned(), quote_caps_ok);
        }
    }

    fn render_snapshot(&self) -> String {
        let mut out = String::with_capacity(4096);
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
        let _ = writeln!(
            out,
            "# TYPE prop_amm_taker_expected_surplus_usd_total counter"
        );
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
            let has_fast_pushes = self
                .fast_maker_pushes
                .iter()
                .any(|c| c.load(Ordering::Relaxed) > 0);
            if has_fast_pushes || !g.maker_pushes.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_maker_price_pushes_total counter");
                for (idx, &(lane, sim)) in FAST_MAKER_LANES.iter().enumerate() {
                    let count = self.fast_maker_pushes[idx].load(Ordering::Relaxed);
                    if count > 0 {
                        let _ = writeln!(
                            out,
                            "prop_amm_maker_price_pushes_total{{lane=\"{lane}\",simulated=\"{sim}\"}} {count}"
                        );
                    }
                }
                for ((lane, sim), count) in &g.maker_pushes {
                    let _ = writeln!(
                        out,
                        "prop_amm_maker_price_pushes_total{{lane=\"{}\",simulated=\"{}\"}} {}",
                        escape_prom(lane),
                        sim,
                        count.load(Ordering::Relaxed)
                    );
                }
            }
            if !g.maker_outcomes.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_maker_tx_outcomes_total counter");
                for ((lane, ok), count) in &g.maker_outcomes {
                    let outcome = if *ok { "applied" } else { "failed" };
                    let _ = writeln!(
                        out,
                        "prop_amm_maker_tx_outcomes_total{{lane=\"{lane}\",outcome=\"{outcome}\"}} {}",
                        count.load(Ordering::Relaxed)
                    );
                }
            }
            if !g.taker_attempts.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_taker_attempts_total counter");
                for ((pair, route, sim), count) in &g.taker_attempts {
                    let _ = writeln!(
                        out,
                        "prop_amm_taker_attempts_total{{pair=\"{}\",route=\"{}\",simulated=\"{}\"}} {}",
                        escape_prom(pair),
                        escape_prom(route),
                        sim,
                        count.load(Ordering::Relaxed)
                    );
                }
            }
            if !g.taker_outcomes.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_taker_outcomes_total counter");
                for ((pair, ok), count) in &g.taker_outcomes {
                    let outcome = if *ok { "filled" } else { "reverted" };
                    let _ = writeln!(
                        out,
                        "prop_amm_taker_outcomes_total{{pair=\"{}\",outcome=\"{}\"}} {}",
                        escape_prom(pair),
                        outcome,
                        count.load(Ordering::Relaxed)
                    );
                }
            }
            if !g.sender_balances_mon.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_sender_balance_mon gauge");
                for (addr, bal) in &g.sender_balances_mon {
                    let _ = writeln!(
                        out,
                        "prop_amm_sender_balance_mon{{address=\"{addr}\"}} {bal:.6}"
                    );
                }
                let _ = writeln!(out, "# TYPE prop_amm_sender_in_flight gauge");
                for (addr, in_use) in &g.sender_in_use {
                    let _ = writeln!(
                        out,
                        "prop_amm_sender_in_flight{{address=\"{addr}\"}} {}",
                        u8::from(*in_use)
                    );
                }
            }
            if !g.capital_cycles.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_capital_cycles_total counter");
                for ((m, ok), count) in &g.capital_cycles {
                    let outcome = if *ok { "ok" } else { "error" };
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_cycles_total{{module=\"{}\",outcome=\"{outcome}\"}} {}",
                        escape_prom(m),
                        count.load(Ordering::Relaxed)
                    );
                }
                let _ = writeln!(out, "# TYPE prop_amm_capital_actions_total counter");
                for (m, count) in &g.capital_actions {
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_actions_total{{module=\"{}\"}} {}",
                        escape_prom(m),
                        count.load(Ordering::Relaxed)
                    );
                }
            }
            if !g.shadow_spread_bps.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_shadow_probe_spread_bps gauge");
                for (pair, bps) in &g.shadow_spread_bps {
                    let _ = writeln!(
                        out,
                        "prop_amm_shadow_probe_spread_bps{{pair=\"{}\"}} {bps:.4}",
                        escape_prom(pair)
                    );
                }
                let _ = writeln!(out, "# TYPE prop_amm_shadow_probe_caps_ok gauge");
                for (pair, ok) in &g.shadow_caps_ok {
                    let _ = writeln!(
                        out,
                        "prop_amm_shadow_probe_caps_ok{{pair=\"{}\"}} {}",
                        escape_prom(pair),
                        u8::from(*ok)
                    );
                }
            }
        }
        out
    }
}

fn escape_prom(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

/// Spawns the lightweight zero-dependency HTTP `/metrics` & `/healthz` scrape server.
pub async fn spawn_metrics_http_server(
    bind_addr: String,
    telemetry: Arc<dyn TelemetrySink>,
    mut shutdown: watch::Receiver<bool>,
) {
    let listener = match TcpListener::bind(&bind_addr).await {
        Ok(l) => {
            info!(bind = %bind_addr, "Prometheus /metrics HTTP server listening");
            l
        }
        Err(err) => {
            warn!(bind = %bind_addr, error = %err, "failed to bind Prometheus metrics server");
            return;
        }
    };

    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else { continue };
                let sink = Arc::clone(&telemetry);
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let n = stream.read(&mut buf).await.unwrap_or(0);
                    let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
                    let (status, content_type, body) = if req.starts_with("GET /healthz") {
                        ("200 OK", "text/plain; charset=utf-8", "ok\n".to_owned())
                    } else if req.starts_with("GET /metrics") {
                        ("200 OK", "text/plain; version=0.0.4; charset=utf-8", sink.render_snapshot())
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
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prometheus_telemetry_renders_exposition_text() {
        let prom = PrometheusTelemetry::new();
        let snap = DecodedPoolSnapshot::empty_placeholder(42);
        prom.on_block(42, 25_000_000_000, &snap, false);
        prom.on_maker_price_push("fastlane", 400_000, 10_000_000_000_000_000, 1_000, 0x3, false);
        prom.on_taker_attempt("USDC/WMON", "fastlane", 5.0, 4.2, 0.02, false);
        let text = prom.render_snapshot();
        assert!(text.contains("prop_amm_block_number 42"));
        assert!(text.contains("prop_amm_maker_price_pushes_total{lane=\"fastlane\",simulated=\"false\"} 1"));
        assert!(text.contains("prop_amm_taker_attempts_total{pair=\"USDC/WMON\",route=\"fastlane\",simulated=\"false\"} 1"));
    }

    #[test]
    fn prometheus_telemetry_all_builtin_maker_lanes_use_lock_free_fast_path() {
        let prom = PrometheusTelemetry::new();
        let builtin_lanes = [
            "regular",
            "fastlane",
            "pga_fallback",
            "urgent_fastlane",
            "urgent_pga",
            "bundled",
        ];
        for lane in builtin_lanes {
            prom.on_maker_price_push(lane, 300_000, 0, 1_000, 0x3, false);
            prom.on_maker_price_push(lane, 300_000, 0, 1_000, 0x3, true);
        }
        assert!(
            prom.labeled.read().unwrap().maker_pushes.is_empty(),
            "all built-in maker lanes must stay on the lock-free atomic fast path without touching labeled map"
        );

        // Custom lane names continue to fall back cleanly to the dynamic map.
        prom.on_maker_price_push("custom_lane", 300_000, 0, 1_000, 0x3, false);
        assert_eq!(prom.labeled.read().unwrap().maker_pushes.len(), 1);

        let text = prom.render_snapshot();
        for lane in builtin_lanes {
            let live_series =
                format!("prop_amm_maker_price_pushes_total{{lane=\"{lane}\",simulated=\"false\"}} 1");
            let sim_series =
                format!("prop_amm_maker_price_pushes_total{{lane=\"{lane}\",simulated=\"true\"}} 1");
            assert_eq!(
                text.matches(&live_series).count(),
                1,
                "missing or duplicated live series for {lane}"
            );
            assert_eq!(
                text.matches(&sim_series).count(),
                1,
                "missing or duplicated simulated series for {lane}"
            );
        }
        assert_eq!(
            text.matches("prop_amm_maker_price_pushes_total{lane=\"custom_lane\",simulated=\"false\"} 1")
                .count(),
            1
        );
    }
}
