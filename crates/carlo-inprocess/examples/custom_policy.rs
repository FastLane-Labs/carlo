//! End-to-end custom Monte signal + Carlo `RiskPolicy` starter example.
//!
//! Demonstrates the complete workflow without touching nonces, signers, or chain recovery:
//! 1. Loads a `ValuationSignal` JSON exported by Monte's Python `save_signal()` (either via
//!    `--valuation <path>` from `examples/monte_custom_policy/export_signal.py` or using the
//!    embedded sample graph).
//! 2. Auto-binds the token valuation to `@root` (`ROOT_VALUATION_SENTINEL`) and binds stable
//!    application aliases (`"micro"`, `"mid"`) as **required** auxiliary inputs on `MontePlan` —
//!    so editing the Python expression never requires editing generated IDs in TOML or Rust.
//! 3. Customizes only [`RiskPolicy::compute_compromised_categories`] using pre-resolved `AuxSlot`s.
//! 4. Runs the exact same strategy through BOTH:
//!    - Deterministic offline packet replay (`InProcessReplayRunner`), and
//!    - Programmatic local shadow mode (`InProcessApp::from_plan(...).run(...)`) + `run_doctor`.
//!
//! Run directly:
//!   cargo run -p carlo-inprocess --example custom_policy
//!   cargo run -p carlo-inprocess --example custom_policy -- --valuation /tmp/mon_valuation.json

use anyhow::Result;
use carlo_bot::protocol::Event;
use carlo_bot::signals::unix_now_ns;
use carlo_bot::{AuxSlot, DefaultRiskPolicy, RiskPolicy, StandardStrategy, WorldState};
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainFeedCapabilities};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word, encode_price_usd, parse_address};
use carlo_inprocess::{
    DirectMarketPacket, InProcessApp, InProcessReplayRunner, MontePlan, ROOT_VALUATION_SENTINEL,
    ReplayStepInput,
};
use monte_core::{BookLevel, InstrumentId};
use monte_engine::{BookSnapshot, MarketDataPacket, MarketDataUpdate};
use monte_signals::SignalRegistry;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;

/// Embedded sample `ValuationSignal` artifact matching `examples/monte_custom_policy/export_signal.py`.
const SAMPLE_VALUATION_JSON: &str = r#"{
  "valuation_id": "mon_fair_root",
  "metadata": {
    "aliases": {
      "micro": "mon_microprice",
      "mid": "mon_midpoint"
    }
  },
  "signals": [
    {"id": "mon_microprice", "type": "Microprice", "instrument": "COINBASE.MONUSD"},
    {"id": "mon_midpoint", "type": "Midpoint", "instrument": "COINBASE.MONUSD"},
    {
      "id": "mon_fair_root",
      "type": "Expression",
      "expression": "0.5*s0+0.5*s1",
      "signals": ["mon_microprice", "mon_midpoint"]
    }
  ]
}"#;

/// Minimal custom `RiskPolicy` that preserves all default checks and holds category 1 whenever
/// the microprice-vs-midpoint tilt exceeds a configurable threshold (purely illustrative).
#[derive(Default)]
struct BookImbalanceGuard {
    defaults: DefaultRiskPolicy,
    slots: Option<(AuxSlot, AuxSlot)>,
    max_tilt_bps: f64,
}

impl BookImbalanceGuard {
    fn new(max_tilt_bps: f64) -> Self {
        Self {
            defaults: DefaultRiskPolicy::new(),
            slots: None,
            max_tilt_bps,
        }
    }

    fn tilt_bps(&mut self, world: &WorldState) -> Option<f64> {
        let (micro, mid) = match self.slots {
            Some(s) => s,
            None => {
                // Stable aliases registered via `MontePlan::require_aux` — no generated IDs here!
                let slots = (
                    world.signals.aux_slot("micro")?,
                    world.signals.aux_slot("mid")?,
                );
                self.slots = Some(slots);
                slots
            }
        };
        let ttl = Duration::from_millis(world.cfg.risk.stale_valuation_ms);
        let micro_px = world.signals.get_aux_slot(micro, world.now, ttl)?;
        let mid_px = world.signals.get_aux_slot(mid, world.now, ttl)?;
        (mid_px > 0.0).then(|| 10_000.0 * (micro_px / mid_px - 1.0))
    }
}

impl RiskPolicy for BookImbalanceGuard {
    fn name(&self) -> &'static str {
        "book-imbalance-guard"
    }

    fn compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool> {
        let mut blocked = self.defaults.compute_compromised_categories(world);
        let hold = self
            .tilt_bps(world)
            .is_none_or(|bps| !bps.is_finite() || bps.abs() > self.max_tilt_bps);
        if let Some(cat1) = blocked.get_mut(1) {
            *cat1 |= hold;
        }
        blocked
    }
}

fn load_example_config() -> Result<BotConfig> {
    let mut cfg = BotConfig::load_with_options(
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/quickstart.toml"
        )),
        true,
    )?;
    cfg.metrics.enabled = false;
    cfg.cadence.fastlane.enabled = false;
    cfg.taker.enabled = false;
    cfg.cadence.regular.price_move_bps = Some(1.0);
    cfg.contract.prop_amm_address = "0x0000000000000000000000000000000000000000".to_owned();
    // Auto-bind token 1 (WMON) to whatever `valuation_id` root the exported Monte artifact contains.
    cfg.monte.tokens[1].monte_valuation_key = Some(ROOT_VALUATION_SENTINEL.to_owned());
    Ok(cfg)
}

fn build_plan_from_json(cfg: &BotConfig, raw_json: &str) -> Result<carlo_inprocess::ValidatedMontePlan> {
    let parsed: serde_json::Value = serde_json::from_str(raw_json)?;
    let mut plan = MontePlan::from_json(cfg, raw_json, SignalRegistry::with_builtins())?;
    let aliases = parsed
        .get("metadata")
        .and_then(|m| m.get("aliases"))
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            anyhow::anyhow!(
                "valuation JSON must contain metadata.aliases defining required `micro` and `mid` signals"
            )
        })?;
    for required in ["micro", "mid"] {
        let sig_id = aliases
            .get(required)
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                anyhow::anyhow!("metadata.aliases is missing required alias `{required}`")
            })?;
        plan = plan.require_aux(required, sig_id, None);
    }
    for (alias, id_val) in aliases {
        if alias != "micro"
            && alias != "mid"
            && let Some(sig_id) = id_val.as_str()
        {
            plan = plan.require_aux(alias.clone(), sig_id, None);
        }
    }
    plan.validate()
}

fn single_feed_instrument(plan: &carlo_inprocess::ValidatedMontePlan) -> Result<InstrumentId> {
    match plan.feed_instruments() {
        [inst] => Ok(inst.clone()),
        feeds => anyhow::bail!(
            "custom_policy example expects exactly 1 feed instrument, found {:?}",
            feeds
        ),
    }
}

fn synthetic_two_token_snap(block_number: u64) -> DecodedPoolSnapshot {
    let mut snap = DecodedPoolSnapshot::empty_placeholder(block_number);
    snap.paused = false;
    snap.enabled = true;
    snap.risk_ready = true;
    snap.wrapper_ready = true;
    snap.shadow_mode = false;
    snap.token_count = 2;
    snap.category_count = 2;
    snap.price_sequence = 1;
    snap.posted_block = block_number as u32;
    snap.sides_mask = 0b1111;
    snap.max_age = 20;
    snap.registry_generation = 1;
    snap.risk_sequence = 1;
    snap.wrapper_sequence = 1;
    snap.token_enabled_mask = 0b11;
    snap.token_risk_ready_mask = 0b11;
    snap.token_wrapper_ready_mask = 0b11;
    snap.base_fee_per_gas = 50_000_000_000;
    snap.tokens = vec![
        DecodedTokenRecord {
            index: 0,
            address: parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap(),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            bid_spread_units: 100,
            ask_spread_units: 100,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(1.0).unwrap(),
            price_usd: Some(1.0),
            physical_balance: 1_000_000,
            accounted_units: 1_000_000,
            stored_multiplier: 1_000_000_000_000_000_000,
        },
        DecodedTokenRecord {
            index: 1,
            address: parse_address("0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A").unwrap(),
            decimals: 18,
            category: 1,
            is_rebasing: false,
            bid_spread_units: 100,
            ask_spread_units: 100,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(0.05).unwrap(),
            price_usd: Some(0.05),
            physical_balance: 1_000_000_000_000_000_000,
            accounted_units: 1_000_000_000_000_000_000,
            stored_multiplier: 1_000_000_000_000_000_000,
        },
    ];
    snap.categories = vec![
        DecodedCategoryRecord {
            category: 0,
            external_offset_micro: 0,
            category_spread_units: 0,
            anchor_token_index: 0,
            wrapper_target_micro_usd: 0,
        },
        DecodedCategoryRecord {
            category: 1,
            external_offset_micro: 0,
            category_spread_units: 0,
            anchor_token_index: 1,
            wrapper_target_micro_usd: 0,
        },
    ];
    snap.covariance_ticks = vec![vec![0, 0], vec![0, 0]];
    for slot in [
        SLOT_TOKEN_CAP,
        SLOT_TOKEN_CAP + 1,
        SLOT_CATEGORY_CAP,
        SLOT_CATEGORY_CAP + 1,
    ] {
        snap.page_words[usize::from(slot)] = Word([0xff; 32]);
    }
    snap
}

fn run_offline_replay(cfg: &BotConfig, raw_json: &str, max_tilt_bps: f64) -> Result<Vec<u64>> {
    let plan = build_plan_from_json(cfg, raw_json)?;
    let feed_inst = single_feed_instrument(&plan)?;
    let t0 = Instant::now();
    let base_ns = 1_750_000_000_000_000_000u64;
    let strategy =
        StandardStrategy::defaults(cfg).with_risk_policy(BookImbalanceGuard::new(max_tilt_bps));
    let mut runner = InProcessReplayRunner::new(
        cfg.clone(),
        plan,
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        strategy,
        t0,
        base_ns,
        None,
        None,
    )?;
    runner
        .core
        .seed_initial_state(
            ChainBlockHead {
                block_number: 100,
                block_hash: [0x10; 32],
                parent_hash: Some([0x09; 32]),
                proposal_id: Some([0x10; 32]),
                base_fee_wei: 50_000_000_000,
                timestamp: Some(1_750_000_000),
                round: Some(100),
                proposer: None,
                proposal_epoch_ns: Some(base_ns),
                received_at: Some(t0),
            },
            Arc::new(synthetic_two_token_snap(100)),
        )
        .map_err(|e| anyhow::anyhow!(e))?;

    let mk_pkt = |step: u64, bid_sz: f64, ask_sz: f64| {
        let ts = base_ns + step * 50_000_000;
        let book = BookSnapshot::new(
            ts,
            feed_inst.clone(),
            vec![BookLevel::new(0.99, bid_sz)],
            vec![BookLevel::new(1.01, ask_sz)],
        );
        ReplayStepInput::MarketPacket {
            at: t0 + Duration::from_millis(step * 50),
            unix_ns: ts,
            packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(book)]),
            stale_override: Some(false),
        }
    };
    let inputs = vec![
        mk_pkt(1, 100.0, 100.0), // balanced book -> both categories open (mask 15)
        ReplayStepInput::core_event(
            t0 + Duration::from_millis(60),
            base_ns + 60_000_000,
            Event::Chain {
                event: ChainEvent::Block {
                    head: ChainBlockHead {
                        block_number: 101,
                        block_hash: [0x11; 32],
                        parent_hash: Some([0x10; 32]),
                        proposal_id: Some([0x11; 32]),
                        base_fee_wei: 50_000_000_000,
                        timestamp: Some(1_750_000_001),
                        round: Some(101),
                        proposer: None,
                        proposal_epoch_ns: Some(base_ns + 60_000_000),
                        received_at: Some(t0 + Duration::from_millis(60)),
                    },
                    logs: vec![],
                    snapshot: Some(Box::new(synthetic_two_token_snap(101))),
                },
                from_fallback: false,
            },
        ),
        mk_pkt(2, 900.0, 100.0), // skewed book -> category 1 held (mask 3)
        mk_pkt(3, 100.0, 100.0), // balanced again -> reopened (mask 15)
    ];

    let mut observed_masks = Vec::new();
    runner.run_streaming(inputs, |_, world, _| {
        if let Some(mask) = world.virtual_shadow.sides_mask
            && observed_masks.last().copied() != Some(mask)
        {
            observed_masks.push(mask);
        }
    });
    anyhow::ensure!(
        runner.evaluate_readiness().is_healthy(),
        "replay signals must be healthy"
    );
    Ok(observed_masks)
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let raw_json = if let Some(pos) = args.iter().position(|a| a == "--valuation") {
        let path = args
            .get(pos + 1)
            .ok_or_else(|| anyhow::anyhow!("--valuation requires a JSON file path"))?;
        std::fs::read_to_string(path)?
    } else {
        SAMPLE_VALUATION_JSON.to_owned()
    };

    let max_tilt_bps: f64 = if let Some(pos) = args.iter().position(|a| a == "--max-tilt-bps") {
        let raw = args
            .get(pos + 1)
            .ok_or_else(|| anyhow::anyhow!("--max-tilt-bps requires a numeric value in bps"))?;
        raw.parse::<f64>()?
    } else {
        30.0
    };

    let cfg = load_example_config()?;
    let replay_masks = run_offline_replay(&cfg, &raw_json, max_tilt_bps)?;
    println!("Offline deterministic packet replay masks: {replay_masks:?}");

    // Programmatic local shadow run inside our own Tokio runtime with explicit shutdown.
    let plan = build_plan_from_json(&cfg, &raw_json)?;
    let feed_inst = single_feed_instrument(&plan)?;
    let shadow_masks = Arc::new(Mutex::new(Vec::<u64>::new()));
    let shadow_masks_c = Arc::clone(&shadow_masks);
    let (sd_tx, sd_rx) = watch::channel(false);
    let sd_tx_feed = sd_tx.clone();

    let app = InProcessApp::from_plan(plan, move |c, _| {
        Ok(StandardStrategy::defaults(c).with_risk_policy(BookImbalanceGuard::new(max_tilt_bps)))
    })
    .with_disable_nats_market_data(true)
    .with_disable_control_nats(true)
    .with_feed_starter(move |_, handles| {
        let tx = handles.direct_packets.clone();
        std::thread::spawn(move || {
            for step in 0..18u64 {
                let (b, a) = if (6..12).contains(&step) {
                    (900.0, 100.0)
                } else {
                    (100.0, 100.0)
                };
                let snap = BookSnapshot::new(
                    unix_now_ns(),
                    feed_inst.clone(),
                    vec![BookLevel::new(0.99, b)],
                    vec![BookLevel::new(1.01, a)],
                );
                let _ = tx.try_send(DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                    received_ns: None,
                    stale_override: Some(false),
                });
                std::thread::sleep(Duration::from_millis(40));
            }
            let _ = sd_tx_feed.send(true);
        });
        Ok(())
    })
    .with_batch_observer(Arc::new(move |w, _, _| {
        if let Some(mask) = w.virtual_shadow.sides_mask {
            let mut list = shadow_masks_c.lock().expect("shadow_masks mutex");
            if list.last().copied() != Some(mask) {
                println!("Local shadow mask transition -> {mask}");
                list.push(mask);
            }
        }
    }));

    app.run(cfg, ShadowMode::Local, sd_rx).await?;
    let observed = shadow_masks.lock().expect("shadow_masks mutex").clone();
    println!("Local shadow mask transitions: {observed:?}");
    let expected = if max_tilt_bps < 80.0 {
        vec![15, 3, 15]
    } else {
        vec![15]
    };
    anyhow::ensure!(
        observed == expected,
        "expected local shadow mask sequence {expected:?} for max_tilt_bps={max_tilt_bps}, got {observed:?}"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn custom_policy_example_replays_and_passes_doctor_without_hardcoded_ids() {
        let cfg = load_example_config().unwrap();
        let masks = run_offline_replay(&cfg, SAMPLE_VALUATION_JSON, 30.0).unwrap();
        assert_eq!(masks, vec![15, 3, 15]);

        // Raising the imbalance threshold above the 80 bps middle-snapshot tilt keeps quotes open.
        let relaxed_masks = run_offline_replay(&cfg, SAMPLE_VALUATION_JSON, 90.0).unwrap();
        assert_eq!(relaxed_masks, vec![15]);

        // Swap the generated root `valuation_id` AND instrument cleanly — zero Rust or TOML edits!
        let edited_json = SAMPLE_VALUATION_JSON
            .replace("mon_fair_root", "expr_v2_deadbeef")
            .replace("COINBASE.MONUSD", "COINBASE.BTCUSD");
        let masks_v2 = run_offline_replay(&cfg, &edited_json, 30.0).unwrap();
        assert_eq!(masks_v2, vec![15, 3, 15]);

        // Missing required alias in metadata must fail loudly instead of silently holding all ticks.
        let missing_alias = SAMPLE_VALUATION_JSON.replace(r#""mid": "mon_midpoint""#, r#""other": "mon_midpoint""#);
        assert!(build_plan_from_json(&cfg, &missing_alias).is_err());

        // Programmatic doctor verifies feeds + `@root` valuation + required aux aliases.
        let plan = build_plan_from_json(&cfg, &edited_json).unwrap();
        let feed_inst = single_feed_instrument(&plan).unwrap();
        let report = InProcessApp::standard_from_plan(plan)
            .with_disable_nats_market_data(true)
            .with_feed_starter(move |_, h| {
                let snap = BookSnapshot::new(
                    unix_now_ns(),
                    feed_inst,
                    vec![BookLevel::new(0.99, 100.0)],
                    vec![BookLevel::new(1.01, 100.0)],
                );
                let _ = h.direct_packets.try_send(DirectMarketPacket {
                    packet: MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(snap)]),
                    received_ns: None,
                    stale_override: Some(false),
                });
                Ok(())
            })
            .run_doctor(cfg, Duration::from_millis(80))
            .unwrap();
        assert!(report.is_healthy(), "doctor failed: {report:?}");
    }
}
