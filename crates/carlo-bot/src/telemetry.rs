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
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tracing::{info, warn};

const MAX_CONCURRENT_METRICS_CONNS: usize = 32;
const METRICS_IO_TIMEOUT: Duration = Duration::from_secs(5);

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

/// Lock-free Maker outcome slots covering built-in lane IDs `0..FAST_MAKER_OUTCOME_LANES`.
const FAST_MAKER_OUTCOME_LANES: usize = 8;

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

struct SenderMetricEntry {
    balance_mon_bits: AtomicU64,
    in_use: AtomicBool,
}

impl SenderMetricEntry {
    fn new(balance_mon: f64, in_use: bool) -> Self {
        Self {
            balance_mon_bits: AtomicU64::new(balance_mon.to_bits()),
            in_use: AtomicBool::new(in_use),
        }
    }

    #[inline]
    fn store(&self, balance_mon: f64, in_use: bool) {
        self.balance_mon_bits
            .store(balance_mon.to_bits(), Ordering::Relaxed);
        self.in_use.store(in_use, Ordering::Relaxed);
    }
}

#[derive(Default)]
struct CapitalMetricEntry {
    ok_cycles: AtomicU64,
    err_cycles: AtomicU64,
    actions: AtomicU64,
}

struct ShadowProbeEntry {
    spread_bps_bits: AtomicU64,
    caps_ok: AtomicBool,
}

impl ShadowProbeEntry {
    fn new(spread_bps: f64, caps_ok: bool) -> Self {
        Self {
            spread_bps_bits: AtomicU64::new(spread_bps.to_bits()),
            caps_ok: AtomicBool::new(caps_ok),
        }
    }

    #[inline]
    fn store(&self, spread_bps: f64, caps_ok: bool) {
        self.spread_bps_bits
            .store(spread_bps.to_bits(), Ordering::Relaxed);
        self.caps_ok.store(caps_ok, Ordering::Relaxed);
    }
}

/// Default Prometheus/Grafana metrics sink using lock-free atomics for hot-path scalars,
/// built-in Maker lanes/outcomes, and per-metric-family sharded `RwLock` maps whose steady-state
/// recording paths perform zero heap allocations and zero write locks.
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
    fast_maker_outcomes: [[AtomicU64; 2]; FAST_MAKER_OUTCOME_LANES],
    custom_maker_pushes: RwLock<BTreeMap<String, [AtomicU64; 2]>>,
    custom_maker_outcomes: RwLock<BTreeMap<(u8, bool), AtomicU64>>,
    taker_attempts: RwLock<BTreeMap<String, BTreeMap<String, [AtomicU64; 2]>>>,
    taker_outcomes: RwLock<BTreeMap<String, [AtomicU64; 2]>>,
    sender_status: RwLock<BTreeMap<[u8; 20], SenderMetricEntry>>,
    capital_metrics: RwLock<BTreeMap<String, CapitalMetricEntry>>,
    shadow_probes: RwLock<BTreeMap<String, ShadowProbeEntry>>,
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
            fast_maker_outcomes: std::array::from_fn(|_| [AtomicU64::new(0), AtomicU64::new(0)]),
            custom_maker_pushes: RwLock::new(BTreeMap::new()),
            custom_maker_outcomes: RwLock::new(BTreeMap::new()),
            taker_attempts: RwLock::new(BTreeMap::new()),
            taker_outcomes: RwLock::new(BTreeMap::new()),
            sender_status: RwLock::new(BTreeMap::new()),
            capital_metrics: RwLock::new(BTreeMap::new()),
            shadow_probes: RwLock::new(BTreeMap::new()),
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
        // Fallback for custom lane names: zero-allocation read-lock fast path, write-lock only on first sighting.
        let sim_idx = usize::from(simulated);
        if let Ok(g) = self.custom_maker_pushes.read()
            && let Some(slots) = g.get(lane)
        {
            slots[sim_idx].fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.custom_maker_pushes.write() {
            g.entry(lane.to_owned())
                .or_insert_with(|| [AtomicU64::new(0), AtomicU64::new(0)])[sim_idx]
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
        let lane_idx = usize::from(lane);
        if lane_idx < FAST_MAKER_OUTCOME_LANES {
            self.fast_maker_outcomes[lane_idx][usize::from(applied)].fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(g) = self.custom_maker_outcomes.read()
            && let Some(c) = g.get(&(lane, applied))
        {
            c.fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.custom_maker_outcomes.write() {
            g.entry((lane, applied))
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
        let sim_idx = usize::from(simulated);
        if let Ok(g) = self.taker_attempts.read()
            && let Some(routes) = g.get(pair)
            && let Some(slots) = routes.get(route)
        {
            slots[sim_idx].fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.taker_attempts.write() {
            g.entry(pair.to_owned())
                .or_default()
                .entry(route.to_owned())
                .or_insert_with(|| [AtomicU64::new(0), AtomicU64::new(0)])[sim_idx]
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
        let ok_idx = usize::from(succeeded);
        if let Ok(g) = self.taker_outcomes.read()
            && let Some(slots) = g.get(pair)
        {
            slots[ok_idx].fetch_add(1, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.taker_outcomes.write() {
            g.entry(pair.to_owned())
                .or_insert_with(|| [AtomicU64::new(0), AtomicU64::new(0)])[ok_idx]
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]) {
        if statuses.is_empty() {
            return;
        }
        let mut all_present = false;
        if let Ok(g) = self.sender_status.read() {
            all_present = statuses.iter().all(|s| g.contains_key(&s.address));
            if all_present {
                for s in statuses {
                    if let Some(entry) = g.get(&s.address) {
                        entry.store((s.balance_wei as f64) / 1e18, s.in_use);
                    }
                }
            }
        }
        if !all_present && let Ok(mut g) = self.sender_status.write() {
            for s in statuses {
                let bal = (s.balance_wei as f64) / 1e18;
                match g.get(&s.address) {
                    Some(entry) => entry.store(bal, s.in_use),
                    None => {
                        g.insert(s.address, SenderMetricEntry::new(bal, s.in_use));
                    }
                }
            }
        }
    }

    fn on_capital_cycle(&self, module_name: &str, executed_actions: usize, succeeded: bool) {
        if let Ok(g) = self.capital_metrics.read()
            && let Some(entry) = g.get(module_name)
        {
            if succeeded {
                entry.ok_cycles.fetch_add(1, Ordering::Relaxed);
            } else {
                entry.err_cycles.fetch_add(1, Ordering::Relaxed);
            }
            entry
                .actions
                .fetch_add(executed_actions as u64, Ordering::Relaxed);
            return;
        }
        if let Ok(mut g) = self.capital_metrics.write() {
            let entry = g.entry(module_name.to_owned()).or_default();
            if succeeded {
                entry.ok_cycles.fetch_add(1, Ordering::Relaxed);
            } else {
                entry.err_cycles.fetch_add(1, Ordering::Relaxed);
            }
            entry
                .actions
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
        if let Ok(g) = self.shadow_probes.read()
            && let Some(entry) = g.get(pair)
        {
            entry.store(eff_spread_bps, quote_caps_ok);
            return;
        }
        if let Ok(mut g) = self.shadow_probes.write() {
            match g.get(pair) {
                Some(entry) => entry.store(eff_spread_bps, quote_caps_ok),
                None => {
                    g.insert(
                        pair.to_owned(),
                        ShadowProbeEntry::new(eff_spread_bps, quote_caps_ok),
                    );
                }
            }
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

        if let Ok(custom) = self.custom_maker_pushes.read() {
            let has_fast_pushes = self
                .fast_maker_pushes
                .iter()
                .any(|c| c.load(Ordering::Relaxed) > 0);
            if has_fast_pushes || !custom.is_empty() {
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
                for (lane, slots) in custom.iter() {
                    let esc = escape_prom(lane);
                    for (sim_idx, sim) in [false, true].into_iter().enumerate() {
                        let count = slots[sim_idx].load(Ordering::Relaxed);
                        if count > 0 {
                            let _ = writeln!(
                                out,
                                "prop_amm_maker_price_pushes_total{{lane=\"{esc}\",simulated=\"{sim}\"}} {count}"
                            );
                        }
                    }
                }
            }
        }
        if let Ok(custom_out) = self.custom_maker_outcomes.read() {
            let has_fast_out = self.fast_maker_outcomes.iter().any(|pair| {
                pair[0].load(Ordering::Relaxed) > 0 || pair[1].load(Ordering::Relaxed) > 0
            });
            if has_fast_out || !custom_out.is_empty() {
                let _ = writeln!(out, "# TYPE prop_amm_maker_tx_outcomes_total counter");
                for (lane, pair) in self.fast_maker_outcomes.iter().enumerate() {
                    for (ok_idx, outcome) in ["failed", "applied"].into_iter().enumerate() {
                        let count = pair[ok_idx].load(Ordering::Relaxed);
                        if count > 0 {
                            let _ = writeln!(
                                out,
                                "prop_amm_maker_tx_outcomes_total{{lane=\"{lane}\",outcome=\"{outcome}\"}} {count}"
                            );
                        }
                    }
                }
                for ((lane, ok), count) in custom_out.iter() {
                    let outcome = if *ok { "applied" } else { "failed" };
                    let _ = writeln!(
                        out,
                        "prop_amm_maker_tx_outcomes_total{{lane=\"{lane}\",outcome=\"{outcome}\"}} {}",
                        count.load(Ordering::Relaxed)
                    );
                }
            }
        }
        if let Ok(attempts) = self.taker_attempts.read()
            && !attempts.is_empty()
        {
            let _ = writeln!(out, "# TYPE prop_amm_taker_attempts_total counter");
            for (pair, routes) in attempts.iter() {
                let esc_pair = escape_prom(pair);
                for (route, slots) in routes {
                    let esc_route = escape_prom(route);
                    for (sim_idx, sim) in [false, true].into_iter().enumerate() {
                        let count = slots[sim_idx].load(Ordering::Relaxed);
                        if count > 0 {
                            let _ = writeln!(
                                out,
                                "prop_amm_taker_attempts_total{{pair=\"{esc_pair}\",route=\"{esc_route}\",simulated=\"{sim}\"}} {count}"
                            );
                        }
                    }
                }
            }
        }
        if let Ok(outcomes) = self.taker_outcomes.read()
            && !outcomes.is_empty()
        {
            let _ = writeln!(out, "# TYPE prop_amm_taker_outcomes_total counter");
            for (pair, slots) in outcomes.iter() {
                let esc_pair = escape_prom(pair);
                for (ok_idx, outcome) in ["reverted", "filled"].into_iter().enumerate() {
                    let count = slots[ok_idx].load(Ordering::Relaxed);
                    if count > 0 {
                        let _ = writeln!(
                            out,
                            "prop_amm_taker_outcomes_total{{pair=\"{esc_pair}\",outcome=\"{outcome}\"}} {count}"
                        );
                    }
                }
            }
        }
        if let Ok(senders) = self.sender_status.read()
            && !senders.is_empty()
        {
            let _ = writeln!(out, "# TYPE prop_amm_sender_balance_mon gauge");
            for (addr, entry) in senders.iter() {
                let bal = f64::from_bits(entry.balance_mon_bits.load(Ordering::Relaxed));
                let _ = writeln!(
                    out,
                    "prop_amm_sender_balance_mon{{address=\"{}\"}} {bal:.6}",
                    format_address(addr)
                );
            }
            let _ = writeln!(out, "# TYPE prop_amm_sender_in_flight gauge");
            for (addr, entry) in senders.iter() {
                let in_use = entry.in_use.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "prop_amm_sender_in_flight{{address=\"{}\"}} {}",
                    format_address(addr),
                    u8::from(in_use)
                );
            }
        }
        if let Ok(capital) = self.capital_metrics.read()
            && !capital.is_empty()
        {
            let _ = writeln!(out, "# TYPE prop_amm_capital_cycles_total counter");
            for (m, entry) in capital.iter() {
                let esc_m = escape_prom(m);
                let err_cnt = entry.err_cycles.load(Ordering::Relaxed);
                if err_cnt > 0 {
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_cycles_total{{module=\"{esc_m}\",outcome=\"error\"}} {err_cnt}"
                    );
                }
                let ok_cnt = entry.ok_cycles.load(Ordering::Relaxed);
                if ok_cnt > 0 {
                    let _ = writeln!(
                        out,
                        "prop_amm_capital_cycles_total{{module=\"{esc_m}\",outcome=\"ok\"}} {ok_cnt}"
                    );
                }
            }
            let _ = writeln!(out, "# TYPE prop_amm_capital_actions_total counter");
            for (m, entry) in capital.iter() {
                let _ = writeln!(
                    out,
                    "prop_amm_capital_actions_total{{module=\"{}\"}} {}",
                    escape_prom(m),
                    entry.actions.load(Ordering::Relaxed)
                );
            }
        }
        if let Ok(probes) = self.shadow_probes.read()
            && !probes.is_empty()
        {
            let _ = writeln!(out, "# TYPE prop_amm_shadow_probe_spread_bps gauge");
            for (pair, entry) in probes.iter() {
                let bps = f64::from_bits(entry.spread_bps_bits.load(Ordering::Relaxed));
                let _ = writeln!(
                    out,
                    "prop_amm_shadow_probe_spread_bps{{pair=\"{}\"}} {bps:.4}",
                    escape_prom(pair)
                );
            }
            let _ = writeln!(out, "# TYPE prop_amm_shadow_probe_caps_ok gauge");
            for (pair, entry) in probes.iter() {
                let ok = entry.caps_ok.load(Ordering::Relaxed);
                let _ = writeln!(
                    out,
                    "prop_amm_shadow_probe_caps_ok{{pair=\"{}\"}} {}",
                    escape_prom(pair),
                    u8::from(ok)
                );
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
    shutdown: watch::Receiver<bool>,
) {
    spawn_metrics_http_server_with_limits(
        bind_addr,
        telemetry,
        shutdown,
        MAX_CONCURRENT_METRICS_CONNS,
        METRICS_IO_TIMEOUT,
    )
    .await;
}

async fn spawn_metrics_http_server_with_limits(
    bind_addr: String,
    telemetry: Arc<dyn TelemetrySink>,
    shutdown: watch::Receiver<bool>,
    max_concurrent_conns: usize,
    io_timeout: Duration,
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
    serve_metrics_listener(listener, telemetry, shutdown, max_concurrent_conns, io_timeout).await;
}

async fn serve_metrics_listener(
    listener: TcpListener,
    telemetry: Arc<dyn TelemetrySink>,
    mut shutdown: watch::Receiver<bool>,
    max_concurrent_conns: usize,
    io_timeout: Duration,
) {
    let conn_sem = Arc::new(Semaphore::new(max_concurrent_conns.max(1)));

    loop {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|stop| *stop) => break,
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else { continue };
                let Ok(permit) = Arc::clone(&conn_sem).try_acquire_owned() else {
                    drop(stream);
                    continue;
                };
                let sink = Arc::clone(&telemetry);
                tokio::spawn(async move {
                    let _permit = permit;
                    let mut buf = [0u8; 1024];
                    let n = match tokio::time::timeout(io_timeout, stream.read(&mut buf)).await {
                        Ok(Ok(n)) if n > 0 => n,
                        _ => return,
                    };
                    let req = std::str::from_utf8(&buf[..n]).unwrap_or("");
                    let (status, content_type, body) = if req.starts_with("GET /healthz") {
                        ("200 OK", "text/plain; charset=utf-8", "ok\n".to_owned())
                    } else if req.starts_with("GET /metrics") {
                        match tokio::task::spawn_blocking(move || sink.render_snapshot()).await {
                            Ok(rendered) => (
                                "200 OK",
                                "text/plain; version=0.0.4; charset=utf-8",
                                rendered,
                            ),
                            Err(_) => (
                                "500 Internal Server Error",
                                "text/plain; charset=utf-8",
                                "metrics snapshot error\n".to_owned(),
                            ),
                        }
                    } else {
                        ("404 Not Found", "text/plain; charset=utf-8", "not found\n".to_owned())
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = tokio::time::timeout(io_timeout, stream.write_all(resp.as_bytes())).await;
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
            prom.custom_maker_pushes.read().unwrap().is_empty(),
            "all built-in maker lanes must stay on the lock-free atomic fast path without touching custom map"
        );

        // Custom lane names continue to fall back cleanly to the dynamic map.
        prom.on_maker_price_push("custom_lane", 300_000, 0, 1_000, 0x3, false);
        assert_eq!(prom.custom_maker_pushes.read().unwrap().len(), 1);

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

    #[test]
    fn prometheus_telemetry_maker_outcomes_fast_path_and_concurrent_sharded_updates() {
        let prom = Arc::new(PrometheusTelemetry::new());
        for lane in 0..FAST_MAKER_OUTCOME_LANES as u8 {
            prom.on_maker_tx_outcome(lane, true, 100_000, 1_000_000_000);
            prom.on_maker_tx_outcome(lane, false, 50_000, 1_000_000_000);
        }
        assert!(
            prom.custom_maker_outcomes.read().unwrap().is_empty(),
            "lanes 0..8 must use lock-free atomic outcome slots"
        );
        prom.on_maker_tx_outcome(9, true, 10_000, 1_000_000_000);
        assert_eq!(prom.custom_maker_outcomes.read().unwrap().len(), 1);

        let threads = 4usize;
        let iters = 250usize;
        let mut handles = Vec::new();
        for t in 0..threads {
            let p = Arc::clone(&prom);
            handles.push(std::thread::spawn(move || {
                let status = [SenderStatusMetric {
                    address: [t as u8 + 1; 20],
                    balance_wei: 5_000_000_000_000_000_000,
                    in_use: t % 2 == 0,
                    needs_resync: false,
                    nonce: t as u64,
                }];
                for i in 0..iters {
                    p.on_maker_price_push("fastlane", 300_000, 0, 1_000, 0x3, false);
                    p.on_maker_tx_outcome(1, true, 100_000, 1_000);
                    p.on_taker_attempt("USDC/WMON", "direct", 2.0, 1.5, 0.01, false);
                    p.on_taker_outcome("USDC/WMON", i % 2 == 0, 200_000, 1_000);
                    p.on_sender_balances(&status);
                    p.on_capital_cycle("lending", 1, true);
                    p.on_shadow_swap_probe("USDC->WMON", 1_000.0, 12.5, true);
                    if i % 50 == 0 {
                        let _ = p.render_snapshot();
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let text = prom.render_snapshot();
        let total = threads * iters;
        assert!(text.contains(&format!(
            "prop_amm_maker_price_pushes_total{{lane=\"fastlane\",simulated=\"false\"}} {total}"
        )));
        assert!(text.contains(&format!(
            "prop_amm_maker_tx_outcomes_total{{lane=\"1\",outcome=\"applied\"}} {}",
            total + 1
        )));
        assert!(text.contains(
            "prop_amm_maker_tx_outcomes_total{lane=\"9\",outcome=\"applied\"} 1"
        ));
        assert!(text.contains(&format!(
            "prop_amm_taker_attempts_total{{pair=\"USDC/WMON\",route=\"direct\",simulated=\"false\"}} {total}"
        )));
        assert!(text.contains(&format!(
            "prop_amm_taker_outcomes_total{{pair=\"USDC/WMON\",outcome=\"filled\"}} {}",
            total / 2
        )));
        assert!(text.contains(&format!(
            "prop_amm_capital_cycles_total{{module=\"lending\",outcome=\"ok\"}} {total}"
        )));
        assert!(text.contains(&format!(
            "prop_amm_capital_actions_total{{module=\"lending\"}} {total}"
        )));
        assert!(text.contains("prop_amm_shadow_probe_spread_bps{pair=\"USDC->WMON\"} 12.5000"));
        assert!(text.contains("prop_amm_shadow_probe_caps_ok{pair=\"USDC->WMON\"} 1"));
    }

    #[tokio::test]
    async fn metrics_http_server_enforces_io_timeout_and_connection_bound() {
        use tokio::net::TcpStream;

        let prom = Arc::new(PrometheusTelemetry::new());
        prom.on_maker_price_push("fastlane", 300_000, 0, 1_000, 0x1, false);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (sd_tx, sd_rx) = watch::channel(false);
        let srv = tokio::spawn(serve_metrics_listener(
            listener,
            prom,
            sd_rx,
            2,
            Duration::from_millis(120),
        ));

        // Hold both concurrent connection permits open with stalled clients.
        let _stall1 = TcpStream::connect(addr).await.unwrap();
        let _stall2 = TcpStream::connect(addr).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // A 3rd connection exceeds `max_concurrent_conns = 2` and must be dropped immediately.
        let mut overflow = TcpStream::connect(addr).await.unwrap();
        let _ = overflow.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").await;
        let mut buf = [0u8; 64];
        let n = tokio::time::timeout(Duration::from_millis(200), overflow.read(&mut buf))
            .await
            .unwrap()
            .unwrap_or(0);
        assert_eq!(n, 0, "connection over concurrency limit must be rejected immediately");

        // Once the 120ms I/O timeout evicts the two stalled clients, `/metrics` serves normally!
        tokio::time::sleep(Duration::from_millis(160)).await;
        let mut client = TcpStream::connect(addr).await.unwrap();
        client
            .write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .await
            .unwrap();
        let mut body = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), client.read_to_end(&mut body))
            .await
            .unwrap()
            .unwrap();
        let text = String::from_utf8(body).unwrap();
        assert!(text.starts_with("HTTP/1.1 200 OK"));
        assert!(text.contains(
            "prop_amm_maker_price_pushes_total{lane=\"fastlane\",simulated=\"false\"} 1"
        ));

        let _ = sd_tx.send(true);
        let _ = tokio::time::timeout(Duration::from_secs(1), srv).await;
    }
}
