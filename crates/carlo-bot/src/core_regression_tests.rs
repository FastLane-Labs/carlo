//! Comprehensive permanent regression suite covering Taker safety & bounds, Maker urgent
//! withdrawal retry, fail-closed lending risk builds, wall-clock signal freshness, atomic Monte
//! NATS batching, ProposalTree lineage/isolation/finality/recovery, receipt & replacement
//! identity, TxBroadcaster pressure & shutdown fencing, gas configuration, and deterministic
//! ReplayRunner ordering.

use crate::core::EngineCore;
use crate::monte_nats::{StrategyStreamTracker, SubjectKind, parse_nats_payload};
use crate::protocol::{
    Action, ActionBuf, Command, Event, SignedTxEnvelope, TxDispatch,
};
use crate::replay::ReplayRunner;
use crate::runtime::{TxBroadcaster, TxFailureKind, TxSubmitOutcome, TxTransport, event_channel};
use crate::signals::SignalDelta;
use crate::strategy::{
    DefaultExecutionPricer, ExecutionPricer, RiskPolicy, StandardStrategy, Strategy,
    TakerPolicyOverlay,
};
use crate::world::{CachedPairDepth, WorldState};
use carlo_core::cadence::UpdateRoute;
use carlo_core::chain_feed::{
    ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainLog, ChainTxInclusion,
};
use carlo_core::config::{BorrowsMode, BotConfig, ShadowMode, TakerPairConfig};
use carlo_core::sender_pool::{SenderAccountSnapshot, SenderPool};
use carlo_core::signer::LocalSigner;
use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::taker::MooseLaneDepth;
use carlo_core::wire::{
    encode_moose_routes_abi_tail, encode_price_usd, function_selector, keccak256_abi_dynamic_tail,
    parse_address, parse_int256_be, parse_uint256_be, topics, MooseAbiCurve, MooseAbiHop,
    MooseAbiPool, MooseAbiRoute,
};
use std::collections::{HashSet, VecDeque};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn base_config() -> BotConfig {
    let mut cfg = BotConfig::load_with_options(
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/quickstart.toml"
        )),
        true,
    )
    .expect("load quickstart.toml");
    cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
    cfg.contract.fastlane_auction_address =
        "0x2222222222222222222222222222222222222222".to_owned();
    cfg.cadence.regular.price_move_bps = Some(1.0);
    cfg.cadence.regular.max_blocks = Some(20);
    cfg
}

fn two_token_snap(block_number: u64, price_seq: u16) -> DecodedPoolSnapshot {
    let mut snap = DecodedPoolSnapshot::empty_placeholder(block_number);
    snap.paused = false;
    snap.enabled = true;
    snap.risk_ready = true;
    snap.wrapper_ready = true;
    snap.shadow_mode = false;
    snap.token_count = 2;
    snap.category_count = 2;
    snap.price_sequence = price_seq;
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
    snap.taker_contract = [0x33; 20];
    let usdc_addr = parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap();
    let wmon_addr = parse_address("0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A").unwrap();
    snap.tokens = vec![
        DecodedTokenRecord {
            index: 0,
            address: usdc_addr,
            decimals: 6,
            category: 0,
            is_rebasing: false,
            bid_spread_units: 10,
            ask_spread_units: 10,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(1.0).unwrap(),
            price_usd: Some(1.0),
            accounted_units: 50_000_000_000, // 50,000 USDC
            physical_balance: 50_000_000_000,
            stored_multiplier: 1_000_000_000_000_000_000,
        },
        DecodedTokenRecord {
            index: 1,
            address: wmon_addr,
            decimals: 18,
            category: 1,
            is_rebasing: false,
            bid_spread_units: 10,
            ask_spread_units: 10,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(0.05).unwrap(),
            price_usd: Some(0.05),
            accounted_units: 1_000_000_000_000_000_000_000_000, // 1,000,000 WMON
            physical_balance: 1_000_000_000_000_000_000_000_000,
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
    // Uncapped token & category inventory caps (packed 24-bit 0xFFFFFF = infinity).
    for slot in [
        carlo_core::wire::SLOT_TOKEN_CAP,
        carlo_core::wire::SLOT_TOKEN_CAP + 1,
        carlo_core::wire::SLOT_CATEGORY_CAP,
        carlo_core::wire::SLOT_CATEGORY_CAP + 1,
    ] {
        snap.page_words[usize::from(slot)] = carlo_core::wire::Word([0xff; 32]);
    }
    snap
}

fn head_id(block_number: u64, id_byte: u8, parent_byte: u8, now: Instant) -> ChainBlockHead {
    ChainBlockHead {
        block_number,
        block_hash: [id_byte; 32],
        parent_hash: Some([parent_byte; 32]),
        proposal_id: Some([id_byte; 32]),
        base_fee_wei: 50_000_000_000,
        timestamp: Some(1_700_000_000 + block_number),
        round: Some(block_number),
        proposer: Some([0xee; 32]),
        proposal_epoch_ns: Some(block_number * 1_000_000_000),
        received_at: Some(now),
    }
}

fn sender_pool(count: usize, initial_nonce: u64, block_number: u64) -> (SenderPool, Vec<[u8; 20]>) {
    let keys = [
        "0x0000000000000000000000000000000000000000000000000000000000000001",
        "0x0000000000000000000000000000000000000000000000000000000000000002",
        "0x0000000000000000000000000000000000000000000000000000000000000003",
        "0x0000000000000000000000000000000000000000000000000000000000000004",
        "0x0000000000000000000000000000000000000000000000000000000000000005",
        "0x0000000000000000000000000000000000000000000000000000000000000006",
        "0x0000000000000000000000000000000000000000000000000000000000000007",
        "0x0000000000000000000000000000000000000000000000000000000000000008",
    ];
    let signers: Vec<LocalSigner> = keys[..count]
        .iter()
        .map(|k| LocalSigner::from_hex(k).unwrap())
        .collect();
    let addrs: Vec<[u8; 20]> = signers.iter().map(LocalSigner::address).collect();
    let mut pool = SenderPool::new(signers, 3).unwrap();
    for &addr in &addrs {
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: initial_nonce,
            pending_nonce: initial_nonce,
            balance_wei: 100_000_000_000_000_000_000u128,
            block_number,
        });
    }
    (pool, addrs)
}

fn seed_mon_val(world: &mut WorldState, mon_usd: f64, now: Instant, now_ns: u64) {
    let slot = world
        .signals
        .register_valuation_slot("mon_fair_usd".to_owned());
    world
        .signals
        .set_valuation_slot(slot, mon_usd, true, now, Some(now_ns));
    world.signals.advance_generation();
}

fn make_test_plan_sig(max_input_raw: u128, tag: u8) -> [u8; 97] {
    let mut sig = [0u8; 97];
    sig[16..32].copy_from_slice(&max_input_raw.to_be_bytes());
    for (i, b) in sig[32..96].iter_mut().enumerate() {
        *b = tag.wrapping_add(i as u8).max(1);
    }
    sig[96] = 27;
    sig
}

#[allow(clippy::too_many_arguments)]
fn make_executable_depth_snapshot(
    token_in: [u8; 20],
    token_out: [u8; 20],
    max_input_raw: u128,
    anchor_block: u64,
    anchor_hash: [u8; 32],
    head_time_unix_ms: u64,
    deadline: u64,
    mat_byte: u8,
    lanes: Vec<MooseLaneDepth>,
    gas_bands: Vec<crate::moose::MooseGasBand>,
) -> Arc<crate::moose::MooseDepthSnapshot> {
    let max_be = parse_uint256_be(&max_input_raw.to_string()).unwrap();
    let abi_curve = MooseAbiCurve {
        input_scale_be: parse_uint256_be("1000000").unwrap(),
        output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
        r0_wad_be: parse_int256_be("21000000000000000000").unwrap(),
        r1_wad_be: parse_int256_be("0").unwrap(),
        r2_wad_be: parse_int256_be("0").unwrap(),
        max_input_be: max_be,
    };
    let abi_routes = vec![MooseAbiRoute {
        hops: vec![MooseAbiHop {
            token_in,
            token_out,
            pools: vec![MooseAbiPool {
                dex: [0x88; 20],
                pool: [0x99; 20],
                input_target: [0x99; 20],
                code_hash: [0x77; 32],
                data: vec![0xab, 0xcd],
                curve: abi_curve,
            }],
        }],
        curve: abi_curve,
    }];
    let routes_hash = keccak256_abi_dynamic_tail(&encode_moose_routes_abi_tail(&abi_routes));
    let quote_id = [mat_byte.wrapping_add(1).max(1); 32];
    let plan_signature = make_test_plan_sig(max_input_raw, mat_byte);
    let mut plan = crate::moose::MooseExecutablePlan::build_verified(
        token_in,
        token_out,
        max_be,
        quote_id,
        deadline,
        crate::moose::MooseDepthAnchor {
            block_number: anchor_block,
            block_hash: anchor_hash,
            head_time_unix_ms,
        },
        plan_signature,
        routes_hash,
        &abi_routes,
        &[],
    )
    .expect("test executable plan must verify");
    plan.surplus_fees = Some((0, 0));
    let est_exec = gas_bands
        .first()
        .map(|b| b.gas_limit)
        .unwrap_or(carlo_core::taker::MOOSE_MIN_EXECUTION_GAS);
    let est_tx = est_exec.saturating_add(plan.pre_engine_buffer_gas);
    Arc::new(crate::moose::MooseDepthSnapshot {
        lanes,
        routes: vec![],
        simulation_block: anchor_block,
        est_tx_gas: est_tx,
        est_execution_gas: est_exec,
        stream: Some(crate::moose::MooseDepthStreamMeta {
            material_id: [mat_byte; 32],
            routes_hash,
            anchor_block_hash: anchor_hash,
            anchor_head_time_unix_ms: head_time_unix_ms,
            book_block: anchor_block,
            max_input_raw,
            gas_bands,
            executable_plan: Some(plan),
        }),
    })
}

/// Decodes `(extra_spread_units, min_amount_out_floor, swap_direct_bytes)` from
/// `PropAMM.executeTaker(address[],bytes)` or `PropAMM.executeTakerWithPrices(...)` calldata.
fn decode_submitted_moose_taker_inner(calldata: &[u8]) -> (u64, u128, Vec<u8>) {
    // Both executeTaker(address[],bytes) and executeTakerWithPrices(address[],bytes,bytes,uint256)
    // store the offset to `bytes takerData` in arg[1] (bytes 36..68).
    let off = u64::from_be_bytes(calldata[60..68].try_into().unwrap()) as usize;
    let start = 4 + off;
    let inner_len = u64::from_be_bytes(calldata[start + 24..start + 32].try_into().unwrap()) as usize;
    let inner = &calldata[start + 32..start + 32 + inner_len];
    // `executeMooseSwapCalldata(bytes mooseCalldata, uint256 extraSpreadUnits, uint256 minAmountOutFloor)`:
    let extra_spread = u64::from_be_bytes(inner[60..68].try_into().unwrap());
    let min_out_floor = u128::from_be_bytes(inner[84..100].try_into().unwrap());
    let moose_off = u64::from_be_bytes(inner[28..36].try_into().unwrap()) as usize;
    let m_start = 4 + moose_off;
    let m_len = u64::from_be_bytes(inner[m_start + 24..m_start + 32].try_into().unwrap()) as usize;
    let moose_bytes = inner[m_start + 32..m_start + 32 + m_len].to_vec();
    (extra_spread, min_out_floor, moose_bytes)
}

/// Reads `(amount_in, min_amount_out, quote_id, deadline, block_number, block_hash, execution_gas, sig_len)`
/// from canonical `MooseAggregator.swapDirect(Trade, bytes)` calldata.
fn decode_swap_direct_header(
    swap_direct: &[u8],
) -> (u128, u128, [u8; 32], u64, u64, [u8; 32], u32, usize) {
    assert_eq!(
        &swap_direct[..4],
        &carlo_core::wire::moose_swap_direct_selector()[..]
    );
    let trade_off = u64::from_be_bytes(swap_direct[28..36].try_into().unwrap()) as usize;
    let sig_off = u64::from_be_bytes(swap_direct[60..68].try_into().unwrap()) as usize;
    let t = 4 + trade_off;
    let amount_in = u128::from_be_bytes(swap_direct[t + 64 + 16..t + 96].try_into().unwrap());
    let min_out = u128::from_be_bytes(swap_direct[t + 96 + 16..t + 128].try_into().unwrap());
    let mut quote_id = [0u8; 32];
    quote_id.copy_from_slice(&swap_direct[t + 128..t + 160]);
    let deadline = u64::from_be_bytes(swap_direct[t + 160 + 24..t + 192].try_into().unwrap());
    let block_number = u64::from_be_bytes(swap_direct[t + 192 + 24..t + 224].try_into().unwrap());
    let mut block_hash = [0u8; 32];
    block_hash.copy_from_slice(&swap_direct[t + 224..t + 256]);
    let exec_gas = u32::from_be_bytes(swap_direct[t + 256 + 28..t + 288].try_into().unwrap());
    let s = 4 + sig_off;
    let sig_len = u64::from_be_bytes(swap_direct[s + 24..s + 32].try_into().unwrap()) as usize;
    (
        amount_in,
        min_out,
        quote_id,
        deadline,
        block_number,
        block_hash,
        exec_gas,
        sig_len,
    )
}

fn setup_taker_world(
    mut cfg: BotConfig,
    pair: TakerPairConfig,
    t0: Instant,
    now_ns: u64,
    market_rate: f64,
) -> (WorldState, ([u8; 20], [u8; 20])) {
    cfg.taker.enabled = true;
    cfg.taker.min_trade_usd = 10.0;
    cfg.taker.max_trade_usd = 5_000.0;
    cfg.taker.pairs = vec![pair];
    let (pool, _) = sender_pool(2, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let snap = two_token_snap(100, 1);
    let usdc = snap.tokens[0].address;
    let wmon = snap.tokens[1].address;
    let h100 = head_id(100, 0x10, 0x09, t0);
    let head_ts = h100.timestamp.unwrap_or(1_700_000_100);
    world
        .chain
        .seed_canonical(h100, Arc::new(snap), None, false)
        .unwrap();
    seed_mon_val(&mut world, 0.05, t0, now_ns);
    world.signals.apply_delta(
        SignalDelta::MarketRate {
            key: "usdc_wmon_rate".to_owned(),
            rate: market_rate,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        t0,
    );
    // Deep, near-zero-impact executable depth plan with $5,000 max input so trade limits govern sizing.
    let depth_epoch = world.chain.chain_epoch();
    let now_ms = (now_ns / 1_000_000).max(1_000);
    let deadline = (now_ns / 1_000_000_000).max(head_ts) + 60;
    let depth = make_executable_depth_snapshot(
        usdc,
        wmon,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        deadline,
        0xaa,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000, // 5,000 USDC
            start_offset_wad: 0,
            slope_wad_per_input: 100_000, // ~1 bps per $1,000 USDC
            quad_wad_per_input2: 0,
        }],
        vec![crate::moose::MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );
    world.moose_depths.insert(
        (usdc, wmon),
        CachedPairDepth {
            epoch: depth_epoch,
            depth,
            updated_at: t0,
        },
    );
    (world, (usdc, wmon))
}

fn lane1_log(prop_amm: [u8; 20]) -> ChainLog {
    let mut lane1_topic = [0u8; 32];
    lane1_topic[31] = 1;
    ChainLog {
        address: prop_amm,
        topics: vec![*topics::MAKER_PAGE_UPDATED, lane1_topic],
        data: vec![],
    }
}

// =============================================================================
// 1. Per-pair max_trade_usd & RiskPolicy max_trade_notional_scale bounds
// =============================================================================

#[tokio::test]
async fn saturated_signal_delivery_preserves_unrelated_keys_and_latest_value() {
    let (tx, mut rx) = event_channel(64);
    let rate = |key: &str, value: f64| SignalDelta::MarketRate {
        key: key.to_owned(),
        rate: value,
        valid: true,
        source_timestamp_ns: None,
    };
    assert!(tx.try_send(Event::SignalDelta(rate("A", 1.0))));
    assert!(tx.try_send(Event::SignalDelta(rate("B", 2.0))));
    for _ in 0..62 {
        assert!(tx.try_send(Event::TimerTick));
    }
    assert!(tx.deliver_signal(rate("A", 3.0)).await);
    let mut seen = Vec::new();
    while let Ok(event) = rx.try_recv() {
        if let Event::SignalDelta(delta) = event {
            let SignalDelta::MarketRate { key, rate, .. } = delta else {
                panic!("unexpected invalidation")
            };
            seen.push((key, rate));
        }
    }
    assert_eq!(seen, vec![("A".to_owned(), 3.0), ("B".to_owned(), 2.0)]);
}

#[test]
fn taker_can_use_last_anchor_block_with_maker_disabled() {
    let now = Instant::now();
    let ns = 1_750_000_000_000_000_000;
    let pair = TakerPairConfig {
        token_in: "USDC".into(),
        token_out: "WMON".into(),
        monte_market_rate_key: Some("usdc_wmon_rate".into()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: None,
        min_trade_usd: None,
        max_trade_usd: None,
    };
    for stored_prices_valid in [true, false] {
        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        cfg.cadence.fastlane.lookahead_blocks = 3;
        let (mut world, key) = setup_taker_world(cfg.clone(), pair.clone(), now, ns, 22.0);
        let mut snap = two_token_snap(166, 1);
        snap.enabled = false;
        snap.sides_mask = 0;
        if !stored_prices_valid {
            snap.posted_block = 0;
        }
        world
            .chain
            .seed_canonical(head_id(166, 0x44, 0x43, now), Arc::new(snap), None, true)
            .unwrap();
        let depth = world.moose_depths.get(&key).unwrap().depth.clone();
        let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
        let commands = core.step(
            Event::MooseDepthUpdated {
                pair: key,
                epoch: core.world.chain.chain_epoch(),
                depth,
            },
            now,
            ns,
        );
        let tx = commands
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d)
                }
                _ => None,
            })
            .expect("the last legal block must remain usable");
        assert_eq!(tx.target_block, 167);
        if stored_prices_valid {
            assert_eq!(
                &tx.calldata[..4],
                &function_selector("executeTaker(address[],bytes)")
            );
        } else {
            assert_eq!(
                &tx.calldata[..4],
                &function_selector("executeTakerWithPrices(address[],bytes,bytes,uint256)")
            );
            let offset = u64::from_be_bytes(tx.calldata[92..100].try_into().unwrap()) as usize;
            let header = 4 + offset + 32;
            let bits =
                u128::from_be_bytes(tx.calldata[header + 16..header + 32].try_into().unwrap());
            assert_eq!(
                (bits >> 16) & ((1u128 << 65) - 1),
                0,
                "bundle must keep maker disabled and clear both sides"
            );
        }
    }
}
#[test]
fn taker_pair_max_trade_usd_and_policy_scale_bound_execution() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    // Part A: Pair max_trade_usd = $100 must cap synchronous swapDirect amountIn (global max is $5,000!).
    let (world, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let tx = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => Some(d),
            _ => None,
        })
        .expect("must synchronously emit TakerSwap SubmitTx from executable depth plan");
    let (_, _, swap_direct) = decode_submitted_moose_taker_inner(&tx.calldata);
    let (amount_in, _, _, _, _, _, _, sig_len) = decode_swap_direct_header(&swap_direct);
    assert_eq!(sig_len, 97, "must use 97-byte DirectPlan signature");
    assert!(
        (25_000_000..=100_000_000).contains(&amount_in),
        "pair max_trade_usd ($100) ignored: got {} raw USDC",
        amount_in
    );

    // Part B: RiskPolicy scale 0.1 shrinks effective max to $10 < pair min $25 -> must NOT fire!
    struct TightScalePolicy;
    impl RiskPolicy for TightScalePolicy {
        fn name(&self) -> &'static str {
            "tight-scale"
        }
        fn evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay {
            let mut ov = TakerPolicyOverlay::from_config(&world.cfg);
            ov.max_trade_notional_scale = 0.1;
            ov
        }
    }
    let (world2, _) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    let mut core2 = EngineCore::new(
        world2,
        StandardStrategy::defaults(&cfg).with_risk_policy(TightScalePolicy),
    );
    let cmds2 = core2.step(Event::TimerTick, t0, now_ns);
    assert!(
        !cmds2.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "policy-scaled max ($10) below pair min ($25) must suppress execution instead of clamping up"
    );
}

// =============================================================================
// 2. Market rate invalidation blocks synchronous TakerSwap submission
// =============================================================================

#[test]
fn taker_execution_aborted_when_market_rate_invalidated() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (world, _) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Invalidate the required market rate -> must block TakerSwap submission immediately.
    let cmds = core.step(
        Event::SignalDelta(SignalDelta::MarketRate {
            key: "usdc_wmon_rate".to_owned(),
            rate: 0.0,
            valid: false,
            source_timestamp_ns: Some(now_ns + 10_000_000),
        }),
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        !cmds.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "invalidated market rate must block TakerSwap submission"
    );
}

// =============================================================================
// 3. Recomputed min_amount_out + policy extra_edge_bps reach encoded calldata
// =============================================================================

#[test]
fn taker_synchronous_min_amount_out_and_policy_spread_reach_encoded_calldata() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    struct ExtraEdgePolicy;
    impl RiskPolicy for ExtraEdgePolicy {
        fn name(&self) -> &'static str {
            "extra-edge"
        }
        fn evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay {
            let mut ov = TakerPolicyOverlay::from_config(&world.cfg);
            ov.extra_edge_bps = 15.0; // 1500 spread units
            ov
        }
    }

    let (world, _) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    let mut core = EngineCore::new(
        world,
        StandardStrategy::defaults(&cfg).with_risk_policy(ExtraEdgePolicy),
    );

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let tx = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.as_ref())
            }
            Command::SubmitBatch(b) => b.first(),
            _ => None,
        })
        .expect("must synchronously emit TakerSwap SubmitTx");

    // Verify bundle_fresh_prices = false used executeTaker (not executeTakerWithPrices).
    let sel_plain = function_selector("executeTaker(address[],bytes)");
    assert_eq!(
        &tx.calldata[..4],
        &sel_plain[..],
        "bundle_fresh_prices = false must use executeTaker instead of executeTakerWithPrices"
    );

    let (encoded_spread, encoded_min_out, swap_direct) =
        decode_submitted_moose_taker_inner(&tx.calldata);
    let (amount_in, trade_min_out, _, _, anchor_blk, anchor_hash, exec_gas, sig_len) =
        decode_swap_direct_header(&swap_direct);
    assert_eq!(
        encoded_spread, 1500,
        "policy extra_edge_bps (15 bps = 1500 units) must be encoded into inner calldata"
    );
    assert!(
        encoded_min_out > 0,
        "computed min_amount_out floor must reach encoded inner calldata (got 0)"
    );
    assert_eq!(
        trade_min_out, encoded_min_out,
        "swapDirect Trade.minAmountOut must equal planned min_amount_out_floor for SurplusFee safety"
    );
    assert!(amount_in <= 100_000_000);
    assert_eq!(anchor_blk, 100);
    assert_eq!(anchor_hash, [0x10; 32]);
    assert_eq!(exec_gas, 600_000);
    assert_eq!(sig_len, 97);
}

// =============================================================================
// 4. resolve_pair_market_rate honors invert_rate and monte_strategy_id scope
// =============================================================================

#[test]
fn resolve_pair_market_rate_honors_invert_rate_and_strategy_scope() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let _snap = two_token_snap(100, 1);

    // Write scoped market rate "strat_a::wmon_usd" = 0.05 (USD/WMON).
    world.signals.apply_delta(
        SignalDelta::MarketRate {
            key: crate::signals::scoped_key(Some("strat_a"), "wmon_usd"),
            rate: 0.05,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        t0,
    );

    let pair_a = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("wmon_usd".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: true,
        monte_strategy_id: Some("strat_a".to_owned()),
        taker_volume_buffer: None,
        min_trade_usd: None,
        max_trade_usd: None,
    };
    let rate_a = world
        .resolve_pair_market_rate(&pair_a)
        .expect("scoped rate for strat_a must resolve");
    assert!(
        (rate_a - 20.0).abs() < 1e-9,
        "invert_rate = true on 0.05 must yield 20.0, got {rate_a}"
    );

    let mut pair_b = pair_a;
    pair_b.monte_strategy_id = Some("strat_b".to_owned());
    assert!(
        world.resolve_pair_market_rate(&pair_b).is_none(),
        "different strategy_id scope must not read strat_a's scoped signal"
    );
}

// =============================================================================
// 5. Missing required hedge fails closed on Lane 2 RiskBuild and recovers cleanly
// =============================================================================

#[test]
fn missing_required_hedge_aborts_risk_build_and_recovers_on_hedge_arrival() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let mut cfg = base_config();
    cfg.lending.enabled = true;
    cfg.risk.borrows_mode = BorrowsMode::Both;
    cfg.risk.neverland_enabled = true;
    // Require offchain short keys on BOTH tokens (USDC + WMON).
    cfg.monte.tokens[0].monte_position_instrument = Some("usdc_short".to_owned());
    cfg.monte.tokens[1].monte_position_instrument = Some("wmon_short".to_owned());

    let (pool, _) = sender_pool(2, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut snap = two_token_snap(100, 1);
    snap.risk_ready = false; // Force immediate Lane 2 risk push
    snap.token_risk_ready_mask = 0;
    snap.neverland_provider = [0x44; 20];
    world
        .chain
        .seed_canonical(head_id(100, 0x10, 0x09, t0), Arc::new(snap), None, false)
        .unwrap();
    seed_mon_val(&mut world, 0.05, t0, now_ns);
    // Provide ONLY ONE of the two required offchain shorts!
    world.signals.apply_delta(
        SignalDelta::Short {
            key: "usdc_short".to_owned(),
            position: -10.0,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        t0,
    );

    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    assert!(
        !cmds
            .iter()
            .any(|c| matches!(c, Command::BuildRiskPayload { .. })),
        "missing second required hedge must fail closed (NEVER pack zeroed exposure)"
    );

    // Once the missing hedge arrives, strategy must recover cleanly and emit BuildRiskPayload!
    let cmds2 = core.step(
        Event::SignalDelta(SignalDelta::Short {
            key: "wmon_short".to_owned(),
            position: -500.0,
            valid: true,
            source_timestamp_ns: Some(now_ns + 5_000_000),
        }),
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert!(
        cmds2
            .iter()
            .any(|c| matches!(c, Command::BuildRiskPayload { .. })),
        "strategy must release risk_build_in_flight and emit BuildRiskPayload once all hedges are fresh"
    );
}

// =============================================================================
// Urgent side pulls remain eligible on the next block.
// =============================================================================

#[test]
fn unconfirmed_urgent_side_pull_retries_next_block_after_broadcast_failure() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(4, 0, 100);
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    // Seed with NO valid MON valuation -> category 1 compromised -> sides must close!
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Block 100: all 4 sides currently open onchain -> emits urgent side-pull push (seq 2).
    let cmds1 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(100, 0x10, 0x09, t0),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(100, 1))),
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );
    let first_tx = cmds1
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("block 100 must emit urgent side pull");

    // Block 101 arrives with sides STILL open onchain (previous pull unconfirmed!) -> MUST retry!
    let cmds2 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(400)),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(101, 1))),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert!(
        cmds2.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
        )),
        "unconfirmed side pull on block 100 must retry immediately on block 101"
    );

    // A failed broadcast must not postpone another side pull.
    let _ = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: first_tx.dispatch_id,
            client_tag: 0,
            sender: first_tx.assignment.address,
            nonce: first_tx.assignment.nonce,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::NotSent,
            error: "transient rpc error".to_owned(),
            fee_cap: first_tx.assignment.effective_fee_cap,
            tip_cap: first_tx.assignment.effective_tip_cap,
            tx_hash: None,
            sent_at: None,
            returned_at: None,
        },
        t0 + Duration::from_millis(500),
        now_ns + 500_000_000,
    );
    let cmds3 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(102, 0x12, 0x11, t0 + Duration::from_millis(600)),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(102, 1))),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(600),
        now_ns + 600_000_000,
    );
    assert!(
        cmds3.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
        )),
        "urgent side pull must bypass ordinary Lane 1 failure backoff"
    );
}

// =============================================================================
// 7. Stale source_timestamp_ns fails freshness threshold on arrival
// =============================================================================

#[test]
fn stale_source_timestamp_fails_freshness_on_arrival() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64; // 100s
    let stale_ns = 40_000_000_000u64; // 60s earlier (> 5s stale threshold!)
    let fresh_ns = 99_000_000_000u64; // 1s earlier
    let max_age = Duration::from_secs(5);
    let mut signals = crate::signals::SignalState::new();
    signals.set_clock_unix_ns(now_ns);

    let val_slot = signals.register_valuation_slot("mon_fair_usd".to_owned());
    let aux_slot = signals.register_aux_slot("spread_adj".to_owned());
    signals.set_valuation_slot(val_slot, 0.05, true, t0, Some(stale_ns));
    signals.set_aux_slot(aux_slot, 1.5, true, t0, Some(stale_ns));
    assert!(
        signals
            .get_valuation_scoped(None, "mon_fair_usd", t0, max_age)
            .is_none(),
        "60s stale source_timestamp_ns must fail 5s freshness check on arrival"
    );
    assert!(
        signals.get_aux("spread_adj", t0, max_age).is_none(),
        "60s stale aux signal must fail 5s freshness check on arrival"
    );

    // Fresh source_timestamp_ns passes immediately.
    signals.set_valuation_slot(val_slot, 0.051, true, t0, Some(fresh_ns));
    signals.set_aux_slot(aux_slot, 2.5, true, t0, Some(fresh_ns));
    assert_eq!(
        signals.get_valuation_scoped(None, "mon_fair_usd", t0, max_age),
        Some(0.051)
    );
    assert_eq!(signals.get_aux("spread_adj", t0, max_age), Some(2.5));

    // Stale SideControl (60s old) must FAIL CLOSED (0) even if payload says bid=true, ask=true!
    signals.apply_delta(
        SignalDelta::SideControl {
            key: "mon_fair_usd".to_owned(),
            bid: true,
            ask: true,
            valid: true,
            source_timestamp_ns: Some(stale_ns),
        },
        t0,
    );
    assert_eq!(
        signals.allowed_sides_scoped(None, "mon_fair_usd", t0, max_age),
        3
    );
    let mut cfg = base_config();
    cfg.runtime.expire_side_permissions = true;
    signals.configure_freshness(&cfg.runtime);
    assert_eq!(
        signals.allowed_sides_scoped(None, "mon_fair_usd", t0, max_age),
        0,
        "stale SideControl timestamp must fail closed to 0"
    );
    // Fresh SideControl opens the requested side cleanly.
    signals.apply_delta(
        SignalDelta::SideControl {
            key: "mon_fair_usd".to_owned(),
            bid: true,
            ask: false,
            valid: true,
            source_timestamp_ns: Some(fresh_ns),
        },
        t0,
    );
    assert_eq!(
        signals.allowed_sides_scoped(None, "mon_fair_usd", t0, max_age),
        crate::signals::SIDE_BID
    );
}

// =============================================================================
// 8. Atomic Monte NATS strategy.*.status and multi-token side_control updates
// =============================================================================

#[test]
fn monte_nats_status_and_two_token_side_control_apply_atomically() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let tracker = StrategyStreamTracker::new_with_known_keys(
        &["strat1".to_owned()],
        ["mon_fair_usd".to_owned(), "usdc_fair_usd".to_owned()]
            .into_iter()
            .collect(),
        true,
    );

    // Part A: strategy.*.status with valuation + short collapses into ONE SignalDelta::Batch!
    let status_json = format!(
        r#"{{"strategy_id":"strat1","session_id":"s1","sequence":1,"feeds_valid":true,"timestamp_ns":{now_ns},"actors":[{{"actor_id":"mon_fair_usd","valuation":"mon_fair_usd","instrument":"WMON","fair_value_number":0.06,"fair_value_is_valid":true}}],"positions":[{{"instrument":"WMON-PERP","position":-42.5}}]}}"#
    );
    let deltas = parse_nats_payload(
        SubjectKind::StrategyStatus,
        "strategy.strat1.status",
        status_json.as_bytes(),
        &tracker,
    );
    assert_eq!(
        deltas.len(),
        1,
        "multi-field status message must emit ONE atomic SignalDelta::Batch"
    );
    assert!(matches!(deltas[0], SignalDelta::Batch(_)));

    // Verify Strategy sees BOTH the new valuation AND the new hedge position in the SAME step!
    struct CoherenceObserver {
        observed_val: Option<f64>,
        observed_short: Option<f64>,
    }
    impl Strategy for CoherenceObserver {
        fn name(&self) -> &'static str {
            "coherence-observer"
        }
        fn on_event(&mut self, world: &WorldState, _event: &Event, _out: &mut ActionBuf) {
            let max_age = Duration::from_secs(5);
            self.observed_val = world
                .signals
                .get_valuation_scoped(None, "mon_fair_usd", world.now, max_age);
            self.observed_short = world
                .signals
                .get_short_scoped(None, "WMON-PERP", world.now, max_age);
        }
    }
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut obs_core = EngineCore::new(
        world,
        CoherenceObserver {
            observed_val: None,
            observed_short: None,
        },
    );
    obs_core.world.chain.seed_canonical(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
        None,
        false,
    ).unwrap();
    let _ = obs_core.step(Event::SignalDelta(deltas[0].clone()), t0, now_ns);
    assert_eq!(obs_core.strategy.observed_val, Some(0.06));
    assert_eq!(obs_core.strategy.observed_short, Some(-42.5));

    // Part B: Two-token side_control halting both tokens produces ONE single sides_mask == 0 push!
    let sc_json = format!(
        r#"{{"valid":true,"timestamp_ns":{now_ns},"sides":{{"usdc_fair_usd":{{"bid":false,"ask":false}},"mon_fair_usd":{{"bid":false,"ask":false}}}}}}"#
    );
    let sc_deltas = parse_nats_payload(
        SubjectKind::DirectSideControl,
        "prop_amm.side_control",
        sc_json.as_bytes(),
        &tracker,
    );
    assert_eq!(sc_deltas.len(), 1, "two-token side_control must emit ONE batch");
    let (pool, _) = sender_pool(2, 0, 100);
    let mut cfg2 = cfg;
    cfg2.monte.tokens[0].fixed_price_usd = None;
    cfg2.monte.tokens[0].monte_valuation_key = Some("usdc_fair_usd".to_owned());
    let mut world2 = WorldState::new(
        Arc::new(cfg2.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world2
        .chain
        .seed_canonical(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
            None,
            false,
        )
        .unwrap();
    let s_usdc = world2
        .signals
        .register_valuation_slot("usdc_fair_usd".to_owned());
    world2
        .signals
        .set_valuation_slot(s_usdc, 1.0, true, t0, Some(now_ns));
    seed_mon_val(&mut world2, 0.05, t0, now_ns);
    let mut core2 = EngineCore::new(world2, StandardStrategy::defaults(&cfg2));
    let cmds = core2.step(Event::SignalDelta(sc_deltas[0].clone()), t0, now_ns);
    let txs: Vec<&TxDispatch> = cmds
        .iter()
        .filter_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices => {
                Some(d.as_ref())
            }
            _ => None,
        })
        .collect();
    assert_eq!(txs.len(), 1, "must emit exactly one full close tx (zero partial close)");
    let payload_offset = 4 + 32 + 32;
    let header = carlo_core::wire::Word(
        txs[0].calldata[payload_offset..payload_offset + 32]
            .try_into()
            .unwrap(),
    );
    let sides = header.get_u64(17, 64);
    assert_eq!(sides, 0, "atomic two-token halt must close all sides to 0");
}

// =============================================================================
// 9. Heads-only feed suspends trading and emits pinned Resnapshot
// =============================================================================

#[test]
fn heads_only_feed_suspends_trading_and_requests_pinned_resnapshot() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let caps = ChainFeedCapabilities {
        provides_heads: true,
        provides_pool_events: false,
        provides_tx_receipts: false,
        provides_account_updates: false,
    };
    let (pool, _) = sender_pool(1, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        caps,
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    let old_epoch = core.world.chain.chain_epoch();

    // Heads-only block 101 (snapshot = None): must suspend trading & request pinned Resnapshot!
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(400)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert!(!core.world.is_chain_ready());
    assert!(core.world.chain.chain_epoch() > old_epoch);
    assert!(
        !cmds.iter().any(|c| matches!(c, Command::SubmitTx(_))),
        "must not trade against stale pool snapshot on heads-only block"
    );
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            Command::Resnapshot {
                target_head: Some(h),
                ..
            } if h.block_number == 101
        )),
        "must emit pinned Command::Resnapshot for block 101"
    );
}

// =============================================================================
// 10. ResnapshotFailed retries automatically on subsequent blocks and ticks
// =============================================================================

#[test]
fn failed_resnapshot_retries_and_recovers_on_subsequent_blocks_and_ticks() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Feed requests ResyncRequired -> first Command::Resnapshot emitted.
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::ResyncRequired {
                reason: "ring overflow".to_owned(),
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );
    let epoch = core.world.chain.chain_epoch();
    assert!(cmds.iter().any(|c| matches!(c, Command::Resnapshot { .. })));

    // First resnapshot RPC fails!
    let _ = core.step(
        Event::ResnapshotFailed {
            epoch,
            reason: "rpc timeout".to_owned(),
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    assert!(!core.world.is_chain_ready());

    // Subsequent contiguous block 101 after backoff MUST trigger a fresh Command::Resnapshot!
    let cmds_retry = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_secs(1)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_secs(1),
        now_ns + 1_000_000_000,
    );
    assert!(
        cmds_retry
            .iter()
            .any(|c| matches!(c, Command::Resnapshot { .. })),
        "unsynced core must retry recovery resnapshot after ResnapshotFailed instead of stalling"
    );
}

// =============================================================================
// 11. Pre-proposal TxnEnd isolates rejection AND reconciles cleanly on acceptance
// =============================================================================

#[test]
fn pre_proposal_tx_inclusion_isolates_rejection_and_reconciles_on_acceptance() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();

    // Case A: TxIncluded for unseen proposal 0xaa arrives BEFORE Block(101, 0xaa), then 0xaa is rejected!
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xaa; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                tx_index: Some(0),
                gas_used: 90_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    // Active parent 0x10 and SenderPool MUST remain at nonce 4!
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
    assert_eq!(
        core.world.chain.active().unwrap().senders[&sender].next_nonce,
        4
    );

    // Reject 0xaa -> parent nonce remains cleanly 4!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [0xaa; 32],
                proposal_id: Some([0xaa; 32]),
                reason: "timeout".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
    assert_eq!(
        core.world.chain.active().unwrap().senders[&sender].next_nonce,
        4
    );

    // Case B: TxIncluded for unseen proposal 0xbb arrives BEFORE Block(101, 0xbb), then 0xbb lands!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xbb; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xbb; 32]),
                tx_index: Some(0),
                gas_used: 90_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(15),
        now_ns + 15_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xbb, 0x10, t0 + Duration::from_millis(20)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    assert_eq!(
        core.world.senders.as_ref().unwrap().statuses()[0].nonce,
        5,
        "accepted proposal 0xbb must drain buffered pre-proposal receipt and advance nonce to 5"
    );
}

// =============================================================================
// 12. Delayed BlockEnd for old inactive sibling never regresses active tip
// =============================================================================

#[test]
fn delayed_old_sibling_block_end_never_regresses_active_tip() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // 101A arrives with nonce 4 -> 5, then sibling 101B -> 102B becomes active (nonce still 4).
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(10)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x99; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                tx_index: Some(0),
                gas_used: 90_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(15),
        now_ns + 15_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xbb, 0x10, t0 + Duration::from_millis(20)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(102, 0xcc, 0xbb, t0 + Duration::from_millis(30)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(30),
        now_ns + 30_000_000,
    );
    let epoch_at_102 = core.world.chain.chain_epoch();
    assert_eq!(core.world.head().unwrap().block_number, 102);
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);

    // Delayed BlockEnd arrives for stale sibling 101A -> MUST NOT regress active tip or epoch!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(40)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(40),
        now_ns + 40_000_000,
    );
    assert_eq!(core.world.head().unwrap().block_number, 102);
    assert_eq!(core.world.chain.chain_epoch(), epoch_at_102);
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
}

// =============================================================================
// 13. Conflicting BlockFinalized switches branch atomically or suspends trading
// =============================================================================

#[test]
fn conflicting_block_finalized_switches_atomically_or_suspends_trading() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();

    // Case A: Cached sibling 101A is finalized while 101B (nonce 5) is active -> switch atomically!
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // 101A (nonce 4), then 101B (nonce 5, active).
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(10)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xbb, 0x10, t0 + Duration::from_millis(20)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xbb; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xbb; 32]),
                tx_index: Some(0),
                gas_used: 90_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(25),
        now_ns + 25_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    let epoch_before = core.world.chain.chain_epoch();

    // BlockFinalized arrives for conflicting sibling 101A!
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::BlockFinalized {
                block_number: 101,
                block_hash: [0xaa; 32],
                proposal_id: Some([0xaa; 32]),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(30),
        now_ns + 30_000_000,
    );
    assert_eq!(core.world.head().unwrap().block_hash, [0xaa; 32]);
    assert!(core.world.chain.chain_epoch() > epoch_before);
    assert!(cmds.iter().any(|c| matches!(c, Command::BumpEpoch(_))));
    assert_eq!(
        core.world.senders.as_ref().unwrap().statuses()[0].nonce,
        4,
        "switching to finalized sibling 101A must restore EOA nonce to 4"
    );

    // Case B: Conflicting BlockFinalized for uncached 102 (0xfa) while on 102 (0xfb) -> suspend!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(102, 0xfb, 0xaa, t0 + Duration::from_millis(40)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(40),
        now_ns + 40_000_000,
    );
    let cmds2 = core.step(
        Event::Chain {
            event: ChainEvent::BlockFinalized {
                block_number: 102,
                block_hash: [0xfa; 32],
                proposal_id: Some([0xfa; 32]),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    assert!(!core.world.is_chain_ready());
    assert!(cmds2.iter().any(|c| matches!(c, Command::Resnapshot { .. })));
}

// =============================================================================
// 14. Rejecting unrelated proposal preserves untouched pending sender reservation
// =============================================================================

#[test]
fn rejecting_unrelated_proposal_preserves_pending_sender_reservation() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(2, 4, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns); // +20% move -> dispatches Lane 1 tx on sender 0!
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Reserve sender 0 via a real Lane 1 dispatch.
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let dispatch = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .expect("must emit Lane 1 SubmitTx");
    let busy_sender = dispatch.assignment.address;
    assert!(
        core.world
            .senders
            .as_ref()
            .unwrap()
            .statuses()
            .iter()
            .find(|s| s.address == busy_sender)
            .unwrap()
            .in_use
    );

    // Proposal 101A arrives with NO tx from busy_sender, then is rejected!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(10)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [0xaa; 32],
                proposal_id: Some([0xaa; 32]),
                reason: "empty proposal rejected".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );

    let status_after = core
        .world
        .senders
        .as_ref()
        .unwrap()
        .statuses()
        .into_iter()
        .find(|s| s.address == busy_sender)
        .unwrap();
    assert!(
        status_after.in_use,
        "rejecting an unrelated proposal must NEVER clear in_use reservation on untouched pending sender"
    );
    let _ = addrs;
}

// =============================================================================
// 15. Startup seed preserves pending pre-first-block Lane 1 publication & seq
// =============================================================================

#[test]
fn startup_seed_preserves_pending_publication_across_first_live_block() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(2, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    // Deliberately seed via raw `world.chain.seed_canonical` (without calling seed_initial_state)
    // to verify BOTH direct WorldState setups and RuntimeBuilder startup preserve pending prices!
    world
        .chain
        .seed_canonical(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
            None,
            false,
        )
        .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Pre-first-block timer tick dispatches Lane 1 (seq 2).
    let cmds1 = core.step(Event::TimerTick, t0, now_ns);
    assert_eq!(
        cmds1
            .iter()
            .filter(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
            ))
            .count(),
        1
    );

    // First live block 101 arrives (price_seq still 1, same fair price 0.06) -> must NOT duplicate seq 2!
    let cmds2 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(300)),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(101, 1))),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(300),
        now_ns + 300_000_000,
    );
    assert!(
        !cmds2.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
        )),
        "first live block must not wipe pre-first-block pending_prices and emit a duplicate seq 2"
    );
}

// =============================================================================
// 16. Stale RPC receipt timeout preserves replacement tx on same (sender, nonce)
// =============================================================================

#[test]
fn stale_rpc_receipt_timeout_preserves_replacement_tx_on_same_sender_nonce() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 7, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Dispatch tx A (nonce 7) and attach replacement tx hash B to the same (sender, nonce 7).
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let d1 = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .unwrap();
    let hash_a = [0xaa; 32];
    let hash_b = [0xbb; 32];
    let _ = core.step(
        Event::TxBroadcast {
            dispatch_id: d1.dispatch_id,
            client_tag: 0,
            sender,
            nonce: 7,
            tx_hash: hash_b,
            sent_at: t0 + Duration::from_millis(5),
            returned_at: t0 + Duration::from_millis(6),
            effective_fee_cap: d1.assignment.effective_fee_cap,
            effective_tip_cap: d1.assignment.effective_tip_cap,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert_eq!(core.world.in_flight.len(), 1);

    // Stale RPC receipt timeout arrives for OLD hash A on the same (sender, nonce 7)!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash: hash_a,
            sender,
            nonce: 7,
            inclusion: None,
            timed_out: true,
        },
        t0 + Duration::from_secs(20),
        now_ns + 20_000_000_000,
    );
    assert_eq!(
        core.world.in_flight.len(),
        1,
        "stale timeout for hash A must NEVER delete active replacement hash B on same (sender, nonce)"
    );
    assert_eq!(
        core.world.in_flight.get_by_id(d1.dispatch_id).unwrap().tx_hash,
        Some(hash_b)
    );
}

// =============================================================================
// 17. RpcErrorAction::AlreadyKnown preserves tracking and attaches signed tx_hash
// =============================================================================

#[test]
fn already_known_broadcast_error_preserves_tracking_and_attaches_hash() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 3, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let d = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .unwrap();
    let known_hash = [0x77; 32];

    let _ = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: d.dispatch_id,
            client_tag: 0,
            sender,
            nonce: 3,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::AlreadyKnown,
            error: "RPC error: already known".to_owned(),
            fee_cap: d.assignment.effective_fee_cap,
            tip_cap: d.assignment.effective_tip_cap,
            tx_hash: Some(known_hash),
            sent_at: Some(t0 + Duration::from_millis(5)),
            returned_at: Some(t0 + Duration::from_millis(6)),
        },
        t0 + Duration::from_millis(6),
        now_ns + 6_000_000,
    );
    let tracked = core
        .world
        .in_flight
        .get_by_id(d.dispatch_id)
        .expect("AlreadyKnown must preserve in_flight entry");
    assert_eq!(
        tracked.tx_hash,
        Some(known_hash),
        "AlreadyKnown must attach locally signed tx_hash for receipt sweeping"
    );
    assert_eq!(
        core.world.publications.pending_prices.len(),
        1,
        "AlreadyKnown must preserve pending Lane 1 publication"
    );
}

// =============================================================================
// 18. Header-only TxIncluded releases nonce immediately and emits CheckReceipt
// =============================================================================

#[test]
fn header_only_tx_inclusion_releases_nonce_and_checks_rpc_receipt() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 10, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let d = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .unwrap();
    let tx_hash = [0x55; 32];

    // Header-only TxIncluded (status = true, logs = empty): releases nonce immediately AND emits CheckReceipt!
    let cmds2 = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                proposal_id: Some([0x10; 32]),
                tx_index: Some(0),
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 11);
    assert_eq!(core.world.in_flight.len(), 1);
    assert!(
        cmds2.iter().any(|c| matches!(
            c,
            Command::CheckReceipt {
                tx_hash: h,
                timed_out: false,
                ..
            } if *h == tx_hash
        )),
        "header-only TxIncluded must request CheckReceipt for log evidence"
    );

    // Full RPC receipt arrives -> reconciles in_flight & publications cleanly with nonce still 11!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash,
            sender,
            nonce: 10,
            inclusion: Some(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                proposal_id: None,
                tx_index: Some(0),
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_millis(25),
        now_ns + 25_000_000,
    );
    assert!(core.world.in_flight.is_empty());
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 11);
    let _ = d;
}

// =============================================================================
// 19. TxBroadcaster reports 160/160 outcomes under pressure & shutdown cancels send_at
// =============================================================================

struct DelayedTransport {
    delay: Duration,
    sent: AtomicUsize,
}
impl TxTransport for DelayedTransport {
    fn name(&self) -> &'static str {
        "delayed-transport"
    }
    fn send_raw_tx<'a>(
        &'a self,
        _env: &'a SignedTxEnvelope,
    ) -> crate::protocol::BoxFuture<'a, TxSubmitOutcome> {
        Box::pin(async move {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.sent.fetch_add(1, Ordering::Relaxed);
            TxSubmitOutcome::Accepted
        })
    }
}

fn dummy_dispatch(id: u64, epoch: u64, send_at: Option<Instant>, signer: &LocalSigner) -> TxDispatch {
    let mut pool = SenderPool::new(vec![signer.clone()], 3).unwrap();
    pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
        address: signer.address(),
        latest_nonce: id,
        pending_nonce: id,
        balance_wei: 100_000_000_000_000_000_000,
        block_number: 100,
    });
    let assignment = pool
        .acquire_for_tx(200_000, 60_000_000_000, 1_000_000_000, 0)
        .unwrap();
    TxDispatch {
        dispatch_id: id,
        client_tag: 0,
        epoch,
        kind: carlo_core::execution::TxKind::MakerPrices,
        label: std::borrow::Cow::Borrowed("test"),
        assignment,
        chain_id: 143,
        to: [0x11; 20],
        calldata: vec![0xaa, 0xbb],
        value_wei: 0,
        gas_limit: 200_000,
        route: carlo_core::execution::TxRouteIntent::DirectPga,
        access_list: vec![],
        head_block: 100,
        target_block: 101,
        send_at,
        cancel: None,
        exclusive_claim: None,
    }
}

#[test]
fn broadcaster_reports_all_outcomes_under_pressure_and_shutdown_cancels_scheduled_txs() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let signer = LocalSigner::from_hex(
        "0x0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();

    // Part A: 1 worker + delayed transport + 160 submissions -> all 160 MUST produce an outcome!
    let epoch = Arc::new(AtomicU64::new(1));
    let transport = Arc::new(DelayedTransport {
        delay: Duration::from_millis(5),
        sent: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(512);
    let mut b1 = TxBroadcaster::spawn(
        1,
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    for id in 1..=160u64 {
        b1.submit(dummy_dispatch(id, 1, None, &signer));
    }
    b1.shutdown();
    let mut seen = HashSet::new();
    while let Ok(ev) = ev_rx.try_recv() {
        match ev {
            Event::TxBroadcast { dispatch_id, .. }
            | Event::TxBroadcastFailed { dispatch_id, .. } => {
                seen.insert(dispatch_id);
            }
            _ => {}
        }
    }
    assert_eq!(
        seen.len(),
        160,
        "every submitted tx under saturation must produce an explicit outcome (saw {})",
        seen.len()
    );

    // Part B: Scheduled tx (send_at = now + 150ms) MUST NOT broadcast when shutdown() is called!
    let epoch2 = Arc::new(AtomicU64::new(1));
    let transport2 = Arc::new(DelayedTransport {
        delay: Duration::ZERO,
        sent: AtomicUsize::new(0),
    });
    let (ev_tx2, _ev_rx2) = event_channel(64);
    let mut b2 = TxBroadcaster::spawn(
        2,
        Duration::from_micros(200),
        Arc::clone(&epoch2),
        Arc::clone(&transport2) as Arc<dyn TxTransport>,
        ev_tx2,
        rt.handle().clone(),
    );
    b2.submit(dummy_dispatch(
        1,
        1,
        Some(Instant::now() + Duration::from_millis(150)),
        &signer,
    ));
    b2.shutdown();
    std::thread::sleep(Duration::from_millis(180));
    assert_eq!(
        transport2.sent.load(Ordering::Relaxed),
        0,
        "shutdown() must abort send_at-held transactions with zero broadcasts"
    );
}

// =============================================================================
// 20. UrgentPgaFallback uses gas.pga_priority_fee_pct_of_base_fee
// =============================================================================

#[test]
fn urgent_pga_fallback_uses_configured_pga_priority_fee_pct() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let mut cfg = base_config();
    cfg.gas.pga_priority_fee_pct_of_base_fee = 55.0; // 55% of 50 gwei = 27.5 gwei!
    cfg.gas.priority_fee_pct_of_base_fee = 10.0;
    cfg.gas.min_pga_priority_fee_gwei = 0.0;
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world
        .chain
        .seed_canonical(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
            None,
            false,
        )
        .unwrap();
    let mut pricer = DefaultExecutionPricer;
    let quote = pricer.price_maker(
        &world,
        &UpdateRoute::UrgentPgaFallback {
            reason: carlo_core::cadence::TriggerReason::InitialBootstrap,
        },
        101,
        105,
        200_000,
        Some(false),
    );
    assert_eq!(
        quote.priority_fee_wei, 27_500_000_000,
        "UrgentPgaFallback must use pga_priority_fee_pct_of_base_fee (27.5 gwei)"
    );
}

// =============================================================================
// 21. Deterministic ReplayRunner receipt-poll ordering across 8 in-flight txs
// =============================================================================

#[test]
fn replay_runner_receipt_poll_ordering_is_strictly_deterministic() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();

    struct BurstRawStrategy {
        fired: bool,
    }
    impl Strategy for BurstRawStrategy {
        fn name(&self) -> &'static str {
            "burst-raw"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if self.fired || !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            self.fired = true;
            for i in 0..8u8 {
                out.push(Action::RawTx(crate::protocol::RawTxAction {
                    client_tag: 0,
                    label: "raw-burst",
                    to: [0x22; 20],
                    calldata: vec![i, 0x01, 0x02],
                    value_wei: 0,
                    gas_limit: 100_000,
                    priority_fee_wei: 1_000_000_000,
                    max_fee_per_gas_wei: 60_000_000_000,
                    max_effective_tip_cap: None,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: vec![],
                    sender_tier: carlo_core::execution::SenderTier::Any,
                    send_at: None,
                    target_block: 101,
                    cancel: None,
                }));
            }
        }
    }

    let run_once = || -> Vec<[u8; 32]> {
        let (pool, _) = sender_pool(8, 0, 100);
        let world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(world, BurstRawStrategy { fired: false });
        core.seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
        let mut runner = ReplayRunner::new(core);
        let mut events = VecDeque::new();
        events.push_back((t0, now_ns, Event::TimerTick));
        // Run step 0 to capture dispatch ids, then attach broadcast hashes and tick past defer.
        let cmds0 = runner.core.step(Event::TimerTick, t0, now_ns);
        let mut broadcast_events = Vec::new();
        for (idx, cmd) in cmds0.into_iter().enumerate() {
            if let Command::SubmitTx(d) = cmd {
                broadcast_events.push((
                    t0 + Duration::from_millis(5),
                    now_ns + 5_000_000,
                    Event::TxBroadcast {
                        dispatch_id: d.dispatch_id,
                        client_tag: 0,
                        sender: d.assignment.address,
                        nonce: d.assignment.nonce,
                        tx_hash: [idx as u8 + 1; 32],
                        sent_at: t0 + Duration::from_millis(5),
                        returned_at: t0 + Duration::from_millis(6),
                        effective_fee_cap: d.assignment.effective_fee_cap,
                        effective_tip_cap: d.assignment.effective_tip_cap,
                    },
                ));
            }
        }
        broadcast_events.push((
            t0 + Duration::from_secs(2),
            now_ns + 2_000_000_000,
            Event::TimerTick,
        ));
        runner.run_all(broadcast_events);
        let mut polled = Vec::new();
        for step in &runner.steps {
            for cmd in &step.commands {
                if let Command::CheckReceipt { tx_hash, .. } = cmd {
                    polled.push(*tx_hash);
                }
            }
        }
        polled
    };

    let baseline = run_once();
    assert_eq!(baseline.len(), 8, "all 8 overdue txs must emit CheckReceipt");
    for _ in 0..9 {
        assert_eq!(
            run_once(),
            baseline,
            "CheckReceipt ordering across 8 in-flight txs must be strictly deterministic"
        );
    }
}

// =============================================================================
// 22. Two-lane priority EventSender drains high-priority lane before normal burst
// =============================================================================

#[test]
fn two_lane_event_channel_prioritizes_high_lane_over_normal_burst() {
    let (tx, mut rx) = event_channel(256);
    for _ in 0..100 {
        assert!(tx.try_send(Event::TimerTick));
    }
    assert!(tx.try_send_high(Event::ResnapshotFailed {
        epoch: 7,
        reason: "urgent".to_owned(),
    }));

    match rx.try_recv().unwrap() {
        Event::ResnapshotFailed { epoch, .. } => assert_eq!(epoch, 7),
        _ => panic!("high-priority event must drain before queued normal-lane burst"),
    }
}

// =============================================================================
// 23. Work-stealing TxBroadcaster: no head-of-line blocking, sync fast path & journal sink
// =============================================================================

#[test]
fn broadcaster_work_stealing_sync_fast_path_and_journal_sink() {
    use crate::runtime::TxJournalSink;
    use std::sync::Mutex;

    struct SyncRecordingTransport {
        sent: AtomicUsize,
    }
    impl TxTransport for SyncRecordingTransport {
        fn name(&self) -> &'static str {
            "sync-recording"
        }
        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, TxSubmitOutcome> {
            panic!("sync fast path must bypass async send_raw_tx");
        }
        fn supports_sync(&self, _env: &SignedTxEnvelope) -> bool {
            true
        }
        fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> TxSubmitOutcome {
            self.sent.fetch_add(1, Ordering::Relaxed);
            TxSubmitOutcome::Accepted
        }
    }

    struct RecordingJournal {
        dispatched: Mutex<Vec<u64>>,
        results: Mutex<Vec<(u64, bool)>>,
    }
    impl TxJournalSink for RecordingJournal {
        fn on_tx_dispatched(&self, env: &SignedTxEnvelope, _sent_at: Instant) {
            self.dispatched.lock().unwrap().push(env.client_tag);
        }
        fn on_tx_result(
            &self,
            env: &SignedTxEnvelope,
            sent_at: Instant,
            returned_at: Instant,
            error: Option<&str>,
        ) {
            assert!(returned_at >= sent_at);
            self.results
                .lock()
                .unwrap()
                .push((env.client_tag, error.is_none()));
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let signer = LocalSigner::from_hex(
        "0x0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();
    let epoch = Arc::new(AtomicU64::new(1));
    let transport = Arc::new(SyncRecordingTransport {
        sent: AtomicUsize::new(0),
    });
    let journal = Arc::new(RecordingJournal {
        dispatched: Mutex::new(Vec::new()),
        results: Mutex::new(Vec::new()),
    });
    let (ev_tx, mut ev_rx) = event_channel(128);
    let mut b = TxBroadcaster::spawn_with_options(
        2,
        &[],
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        Arc::clone(&journal) as Arc<dyn TxJournalSink>,
        ev_tx,
        rt.handle().clone(),
    );

    // Job 1 holds worker 0 for +250ms; immediate jobs 2..=5 MUST steal onto worker 1 right away!
    let t_start = Instant::now();
    let mut slow = dummy_dispatch(1, 1, Some(t_start + Duration::from_millis(250)), &signer);
    slow.client_tag = 1001;
    b.submit(slow);
    for id in 2..=5u64 {
        let mut fast = dummy_dispatch(id, 1, None, &signer);
        fast.client_tag = 1000 + id;
        b.submit(fast);
    }

    let mut fast_done = 0usize;
    while fast_done < 4 {
        match ev_rx.recv_timeout(Duration::from_millis(120)).unwrap() {
            Event::TxBroadcast {
                dispatch_id,
                client_tag,
                sent_at,
                returned_at,
                ..
            } => {
                assert!((2..=5).contains(&dispatch_id));
                assert_eq!(client_tag, 1000 + dispatch_id);
                assert!(returned_at >= sent_at);
                fast_done += 1;
            }
            _ => panic!("unexpected event while waiting for fast siblings"),
        }
    }
    assert!(
        t_start.elapsed() < Duration::from_millis(150),
        "immediate sibling jobs must NOT be head-of-line blocked by a send_at-held job"
    );

    b.shutdown();
    assert_eq!(transport.sent.load(Ordering::Relaxed), 4);
    assert_eq!(journal.dispatched.lock().unwrap().len(), 4);
    assert_eq!(journal.results.lock().unwrap().len(), 4);
}

// =============================================================================
// 24. SubmitExclusivePair shares ONE (sender, nonce), broadcasts <= 1, preserves winner EOA
// =============================================================================

#[test]
fn submit_exclusive_pair_shares_nonce_broadcasts_at_most_one_and_preserves_winner_eoa() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 9, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct PairStrategy {
        emitted: bool,
    }
    impl Strategy for PairStrategy {
        fn name(&self) -> &'static str {
            "pair-strategy"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if self.emitted || !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            self.emitted = true;
            let mk = |tag: u64, byte: u8| crate::protocol::RawTxAction {
                client_tag: tag,
                label: "pair-leg",
                to: [0x22; 20],
                calldata: vec![byte, 0x01, 0x02],
                value_wei: 0,
                gas_limit: 100_000,
                priority_fee_wei: 1_000_000_000,
                max_fee_per_gas_wei: 60_000_000_000,
                max_effective_tip_cap: None,
                route: carlo_core::execution::TxRouteIntent::DirectPga,
                access_list: vec![],
                target_block: 101,
                send_at: None,
                sender_tier: carlo_core::execution::SenderTier::Any,
                cancel: None,
            };
            out.push(Action::SubmitExclusivePair {
                primary: Box::new(mk(101, 0xaa)),
                fallback: Box::new(mk(102, 0xbb)),
            });
        }
    }

    let mut core = EngineCore::new(world, PairStrategy { emitted: false });
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let batch = cmds
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitBatch(b) => Some(b),
            _ => None,
        })
        .expect("SubmitExclusivePair must emit SubmitBatch of 2 dispatches");
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].assignment.address, sender);
    assert_eq!(batch[1].assignment.address, sender);
    assert_eq!(batch[0].assignment.nonce, 9);
    assert_eq!(batch[1].assignment.nonce, 9);
    assert_eq!(batch[0].client_tag, 101);
    assert_eq!(batch[1].client_tag, 102);
    assert!(Arc::ptr_eq(
        batch[0].exclusive_claim.as_ref().unwrap(),
        batch[1].exclusive_claim.as_ref().unwrap()
    ));

    // Execute both legs concurrently on a 2-worker TxBroadcaster -> EXACTLY ONE may broadcast!
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let epoch = Arc::new(AtomicU64::new(core.world.chain.chain_epoch()));
    let transport = Arc::new(DelayedTransport {
        delay: Duration::ZERO,
        sent: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(64);
    let mut b = TxBroadcaster::spawn(
        2,
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    b.submit_batch(batch);

    let mut outcomes = Vec::new();
    let deadline = Instant::now() + Duration::from_millis(500);
    while outcomes.len() < 2 && Instant::now() < deadline {
        if let Ok(ev) = ev_rx.recv_timeout(Duration::from_millis(50)) {
            outcomes.push(ev);
        }
    }
    b.shutdown();
    assert_eq!(outcomes.len(), 2);
    assert_eq!(
        transport.sent.load(Ordering::Relaxed),
        1,
        "shared exclusive_claim must guarantee at most ONE broadcast"
    );

    // Feed the loser's TxBroadcastFailed FIRST, then the winner's TxBroadcast into Core:
    // the EOA MUST remain reserved for the winner and NEVER be freed early!
    outcomes.sort_by_key(|ev| matches!(ev, Event::TxBroadcast { .. }));
    assert!(matches!(outcomes[0], Event::TxBroadcastFailed { aborted_by_epoch: true, .. }));
    assert!(matches!(outcomes[1], Event::TxBroadcast { .. }));
    for (idx, ev) in outcomes.into_iter().enumerate() {
        let _ = core.step(
            ev,
            t0 + Duration::from_millis((idx as u64 + 1) * 5),
            now_ns + (idx as u64 + 1) * 5_000_000,
        );
    }
    assert!(
        core.world.senders.as_ref().unwrap().statuses()[0].in_use,
        "winning sibling must keep EOA reserved after losing sibling aborts"
    );
    assert_eq!(core.world.in_flight.len(), 1);
}

// =============================================================================
// 25. Action::CancelDispatch aborts one send_at-held tx without bumping epoch
// =============================================================================

#[test]
fn cancel_dispatch_aborts_scheduled_tx_without_bumping_global_epoch() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(2, 1, 100);
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct CancelStrategy {
        step: u8,
    }
    impl Strategy for CancelStrategy {
        fn name(&self) -> &'static str {
            "cancel-strategy"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            if self.step == 0 {
                self.step = 1;
                let mk = |tag: u64, delay_ms: u64| crate::protocol::RawTxAction {
                    client_tag: tag,
                    label: "sched",
                    to: [0x22; 20],
                    calldata: vec![0xaa, tag as u8],
                    value_wei: 0,
                    gas_limit: 80_000,
                    priority_fee_wei: 1_000_000_000,
                    max_fee_per_gas_wei: 60_000_000_000,
                    max_effective_tip_cap: None,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: vec![],
                    target_block: 101,
                    send_at: Some(Instant::now() + Duration::from_millis(delay_ms)),
                    sender_tier: carlo_core::execution::SenderTier::Any,
                    cancel: None,
                };
                out.push(Action::RawTx(mk(77, 250)));
                out.push(Action::RawTx(mk(88, 25)));
            } else if self.step == 1 {
                self.step = 2;
                out.push(Action::CancelDispatch(
                    crate::protocol::CancelSelector::ByClientTag(77),
                ));
            }
        }
    }

    let mut core = EngineCore::new(world, CancelStrategy { step: 0 });
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let epoch_before = core.world.chain.chain_epoch();
    let cmds1 = core.step(Event::TimerTick, t0, now_ns);
    let dispatches: Vec<TxDispatch> = cmds1
        .into_iter()
        .filter_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .collect();
    assert_eq!(dispatches.len(), 2);

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let epoch = Arc::new(AtomicU64::new(epoch_before));
    let transport = Arc::new(DelayedTransport {
        delay: Duration::ZERO,
        sent: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(64);
    let mut b = TxBroadcaster::spawn(
        2,
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    b.submit_batch(dispatches);

    // Cancel ONLY client_tag=77 -> global epoch MUST stay unchanged and tag=88 MUST still send!
    let cmds2 = core.step(Event::TimerTick, t0 + Duration::from_millis(5), now_ns + 5_000_000);
    assert_eq!(core.world.chain.chain_epoch(), epoch_before);
    assert!(!cmds2.iter().any(|c| matches!(c, Command::BumpEpoch(_))));

    let mut saw_cancelled_77 = false;
    let mut saw_sent_88 = false;
    let wait_until = Instant::now() + Duration::from_millis(500);
    while !(saw_cancelled_77 && saw_sent_88) && Instant::now() < wait_until {
        if let Ok(ev) = ev_rx.recv_timeout(Duration::from_millis(50)) {
            match ev {
                Event::TxBroadcastFailed {
                    client_tag: 77,
                    aborted_by_epoch: true,
                    ..
                } => saw_cancelled_77 = true,
                Event::TxBroadcast { client_tag: 88, .. } => saw_sent_88 = true,
                _ => {}
            }
        }
    }
    b.shutdown();
    assert!(saw_cancelled_77, "CancelDispatch(77) must abort tag 77 before send_at");
    assert!(saw_sent_88, "unrelated sibling tag 88 must still broadcast cleanly");
    assert_eq!(transport.sent.load(Ordering::Relaxed), 1);
}

// =============================================================================
// 26. Strategy::on_action_rejected delivers exact reason + client_tag synchronously
// =============================================================================

#[test]
fn on_action_rejected_delivers_exact_reason_and_client_tag_synchronously() {
    use carlo_core::execution::{ActionRejectReason, SenderTier};

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(1, 1, 100);
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct RejectProbeStrategy {
        fired: bool,
        rejected: Vec<(u64, ActionRejectReason)>,
    }
    impl Strategy for RejectProbeStrategy {
        fn name(&self) -> &'static str {
            "reject-probe"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if self.fired || !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            self.fired = true;
            let base = crate::protocol::RawTxAction {
                client_tag: 0,
                label: "probe",
                to: [0x22; 20],
                calldata: vec![0xaa],
                value_wei: 0,
                gas_limit: 100_000,
                priority_fee_wei: 5_000_000_000,
                max_fee_per_gas_wei: 60_000_000_000,
                max_effective_tip_cap: None,
                route: carlo_core::execution::TxRouteIntent::DirectPga,
                access_list: vec![],
                target_block: 101,
                send_at: None,
                sender_tier: SenderTier::Any,
                cancel: None,
            };

            // 501: Tip exceeds max_effective_tip_cap
            let mut tip_cap = base.clone();
            tip_cap.client_tag = 501;
            tip_cap.max_effective_tip_cap = Some(1_000_000_000);
            out.push(Action::RawTx(tip_cap));

            // 502: Value exceeds EOA balance (100 MON -> request 500 MON)
            let mut poor = base.clone();
            poor.client_tag = 502;
            poor.value_wei = 500_000_000_000_000_000_000;
            out.push(Action::RawTx(poor));

            // 503: Specific unknown EOA
            let mut missing = base;
            missing.client_tag = 503;
            missing.sender_tier = SenderTier::Specific([0x99; 20]);
            out.push(Action::RawTx(missing));
        }
        fn on_action_rejected(&mut self, client_tag: u64, reason: ActionRejectReason) {
            self.rejected.push((client_tag, reason));
        }
    }

    let mut core = EngineCore::new(
        world,
        RejectProbeStrategy {
            fired: false,
            rejected: Vec::new(),
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    assert!(
        !cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_))),
        "all three rejected actions must emit zero tx submissions"
    );
    assert_eq!(
        core.strategy.rejected,
        vec![
            (501, ActionRejectReason::TipCapExceeded),
            (502, ActionRejectReason::InsufficientFunds),
            (503, ActionRejectReason::SenderUnavailable),
        ]
    );
}

// =============================================================================
// 27. Early consensus events wake Strategy & LeaderSchedule preserves full LeaderBlockInfo
// =============================================================================

#[test]
fn early_consensus_events_wake_strategy_and_leader_schedule_preserves_full_metadata() {
    use crate::leader::LeaderBlockInfo;

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct ConsensusObserver {
        starts: usize,
        qcs: usize,
        storages: usize,
    }
    impl Strategy for ConsensusObserver {
        fn name(&self) -> &'static str {
            "consensus-observer"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, _out: &mut ActionBuf) {
            if let Event::Chain { event: cev, .. } = event {
                match cev {
                    ChainEvent::BlockStart(_) => self.starts += 1,
                    ChainEvent::BlockQc { .. } => self.qcs += 1,
                    ChainEvent::StorageUpdated { .. } => self.storages += 1,
                    _ => {}
                }
            }
        }
    }

    let mut core = EngineCore::new(
        world,
        ConsensusObserver {
            starts: 0,
            qcs: 0,
            storages: 0,
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // LeaderScheduleUpdated preserves full metadata + bumps monotonic generation!
    assert_eq!(core.world.leader.generation(), 0);
    let _ = core.step(
        Event::LeaderScheduleUpdated {
            entries: vec![LeaderBlockInfo {
                block_number: 101,
                round: Some(901),
                epoch: Some(7),
                leader_id: Some(42),
                leader_secp_pubkey: Some("0x02aabb".to_owned()),
                leader_coinbase: Some([0xee; 20]),
                fastlane_enabled: true,
            }],
            fetched_at: t0,
        },
        t0,
        now_ns,
    );
    assert_eq!(core.world.leader.generation(), 1);
    let entry = core
        .world
        .leader
        .entry(101, t0, Duration::from_secs(30))
        .unwrap();
    assert_eq!(entry.round, Some(901));
    assert_eq!(entry.epoch, Some(7));
    assert_eq!(entry.leader_id, Some(42));
    assert_eq!(entry.leader_coinbase, Some([0xee; 20]));
    assert!(entry.fastlane_enabled);

    // BlockStart, BlockQc, StorageUpdated wake Strategy without mutating head (still block 100)!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockStart(head_id(101, 0xaa, 0x10, t0)),
            from_fallback: false,
        },
        t0,
        now_ns + 1,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockQc {
                block_number: 101,
                block_id: [0xaa; 32],
                round: 101,
                epoch: 7,
            },
            from_fallback: false,
        },
        t0,
        now_ns + 2,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::StorageUpdated {
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                address: [0xdd; 20],
                slot: [0x01; 32],
                value: [0x02; 32],
                tx_index: Some(0),
            },
            from_fallback: false,
        },
        t0,
        now_ns + 3,
    );
    // Proposal-scoped AccountUpdated for unseen proposal 0xaa stays isolated until 0xaa lands!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::AccountUpdated {
                snapshot: SenderAccountSnapshot {
                    address: sender,
                    latest_nonce: 5,
                    pending_nonce: 5,
                    balance_wei: 99_000_000_000_000_000_000,
                    block_number: 101,
                },
                proposal_id: Some([0xaa; 32]),
            },
            from_fallback: false,
        },
        t0,
        now_ns + 4,
    );

    assert_eq!(core.strategy.starts, 1);
    assert_eq!(core.strategy.qcs, 1);
    assert_eq!(core.strategy.storages, 1);
    assert_eq!(core.world.head().unwrap().block_number, 100);
    assert_eq!(
        core.world.senders.as_ref().unwrap().statuses()[0].nonce,
        4,
        "proposal-scoped AccountUpdated for unseen 0xaa must not prematurely mutate active SenderPool"
    );

    // Once proposal 0xaa lands, its drained overlay applies cleanly!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(10)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert_eq!(core.world.head().unwrap().block_number, 101);
    assert_eq!(
        core.world.chain.active().unwrap().senders[&sender].next_nonce,
        5
    );
}

// =============================================================================
// 28. Async broadcaster guards (epoch/cancel/shutdown), true sent_at & pre-response journal
// =============================================================================

#[test]
fn broadcaster_async_boundary_aborts_stale_epoch_cancel_shutdown_and_stamps_true_sent_at() {
    use crate::runtime::TxJournalSink;
    use std::sync::atomic::AtomicBool;

    struct HoldingTransport {
        entered: AtomicUsize,
        release: tokio::sync::Notify,
        first_entry: std::sync::Mutex<Option<Instant>>,
    }
    impl TxTransport for HoldingTransport {
        fn name(&self) -> &'static str {
            "holding-async"
        }
        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, TxSubmitOutcome> {
            Box::pin(async move {
                self.entered.fetch_add(1, Ordering::AcqRel);
                {
                    let mut g = self.first_entry.lock().unwrap();
                    if g.is_none() {
                        *g = Some(Instant::now());
                    }
                }
                self.release.notified().await;
                TxSubmitOutcome::Accepted
            })
        }
    }

    struct VisJournal {
        dispatched_seen: AtomicUsize,
    }
    impl TxJournalSink for VisJournal {
        fn on_tx_dispatched(&self, _env: &SignedTxEnvelope, _sent_at: Instant) {
            self.dispatched_seen.fetch_add(1, Ordering::AcqRel);
        }
    }

    let signer = LocalSigner::from_hex(
        "0x0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();

    // Sub-test A: Epoch bump, per-tx cancel, and shutdown while task sits queued on paused Tokio
    // runtime MUST prevent transport entry in all 3 cases!
    for mode in 0..3u8 {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let epoch = Arc::new(AtomicU64::new(1));
        let transport = Arc::new(HoldingTransport {
            entered: AtomicUsize::new(0),
            release: tokio::sync::Notify::new(),
            first_entry: std::sync::Mutex::new(None),
        });
        let (ev_tx, mut ev_rx) = event_channel(64);
        let mut b = TxBroadcaster::spawn(
            1,
            Duration::from_micros(200),
            Arc::clone(&epoch),
            Arc::clone(&transport) as Arc<dyn TxTransport>,
            ev_tx,
            rt.handle().clone(),
        );
        let cancel_flag = Arc::new(AtomicBool::new(false));
        let mut d = dummy_dispatch(1, 1, None, &signer);
        d.cancel = Some(Arc::clone(&cancel_flag));
        b.submit(d);
        // Wait briefly so worker signs and queues task onto the NOT-YET-DRIVEN current_thread rt.
        std::thread::sleep(Duration::from_millis(15));
        assert_eq!(transport.entered.load(Ordering::Acquire), 0);

        match mode {
            0 => b.bump_epoch(2),
            1 => cancel_flag.store(true, Ordering::Release),
            _ => {
                // Trigger shutdown in a background thread because shutdown waits for spawned tasks
                // to drain once the runtime is driven!
                let t_ref = Arc::clone(&transport);
                let jh = std::thread::spawn(move || b.shutdown());
                std::thread::sleep(Duration::from_millis(15));
                rt.block_on(async {
                    tokio::task::yield_now().await;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                });
                jh.join().unwrap();
                assert_eq!(
                    t_ref.entered.load(Ordering::Acquire),
                    0,
                    "shutdown must prevent queued async task from entering transport"
                );
                continue;
            }
        }
        // Drive the Tokio runtime: guarded task MUST abort cleanly without entering transport!
        rt.block_on(async {
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        });
        assert_eq!(
            transport.entered.load(Ordering::Acquire),
            0,
            "mode {mode}: invalidated queued async task must NEVER enter transport"
        );
        match ev_rx.recv_timeout(Duration::from_millis(100)).unwrap() {
            Event::TxBroadcastFailed {
                aborted_by_epoch: true,
                ..
            } => {}
            _ => panic!("expected aborted_by_epoch failure for mode {mode}"),
        }
        b.shutdown();
    }

    // Sub-test B: Live task stamps `sent_at` AFTER executor starts polling AND fires
    // `journal.on_tx_dispatched` BEFORE the transport response arrives!
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let epoch = Arc::new(AtomicU64::new(1));
    let transport = Arc::new(HoldingTransport {
        entered: AtomicUsize::new(0),
        release: tokio::sync::Notify::new(),
        first_entry: std::sync::Mutex::new(None),
    });
    let journal = Arc::new(VisJournal {
        dispatched_seen: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(64);
    let mut b = TxBroadcaster::spawn_with_options(
        1,
        &[],
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        Arc::clone(&journal) as Arc<dyn TxJournalSink>,
        ev_tx,
        rt.handle().clone(),
    );
    b.submit(dummy_dispatch(9, 1, None, &signer));
    // Hold executor idle for 30ms before driving it.
    std::thread::sleep(Duration::from_millis(30));
    let drive_started = Instant::now();
    rt.block_on(async {
        for _ in 0..20 {
            if transport.entered.load(Ordering::Acquire) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(transport.entered.load(Ordering::Acquire), 1);
        assert_eq!(
            journal.dispatched_seen.load(Ordering::Acquire),
            1,
            "on_tx_dispatched must be visible BEFORE transport response completes"
        );
        transport.release.notify_waiters();
        tokio::time::sleep(Duration::from_millis(10)).await;
    });
    match ev_rx.recv_timeout(Duration::from_millis(100)).unwrap() {
        Event::TxBroadcast {
            sent_at,
            returned_at,
            ..
        } => {
            assert!(
                sent_at >= drive_started,
                "sent_at must exclude executor queue wait time"
            );
            assert!(returned_at >= sent_at);
        }
        _ => panic!("expected TxBroadcast"),
    }
    b.shutdown();
}

// =============================================================================
// 29. Priority ingress never allows a later head to overtake an already-queued halt
// =============================================================================

#[test]
fn priority_head_never_overtakes_already_queued_risk_halt() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(2, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Enqueue side-control halt via normal `try_send`, THEN a newer block via `send_high`.
    // Risk halt MUST auto-promote to high lane and drain FIRST!
    let (tx, mut rx) = event_channel(64);
    assert!(tx.try_send(Event::SignalDelta(SignalDelta::SideControl {
        key: "mon_fair_usd".to_owned(),
        bid: false,
        ask: false,
        valid: true,
        source_timestamp_ns: Some(now_ns + 1_000_000),
    })));
    assert!(tx.send_high(Event::Chain {
        event: ChainEvent::Block {
            head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(5)),
            logs: vec![],
            snapshot: Some(Box::new(two_token_snap(101, 1))),
        },
        from_fallback: false,
    }));

    let ev1 = rx.try_recv().unwrap();
    let ev2 = rx.try_recv().unwrap();
    assert!(
        matches!(ev1, Event::SignalDelta(SignalDelta::SideControl { .. })),
        "already-queued risk halt MUST drain ahead of subsequent high-lane block"
    );

    let mut masks = Vec::new();
    for (idx, ev) in [ev1, ev2].into_iter().enumerate() {
        let cmds = core.step(
            ev,
            t0 + Duration::from_millis((idx as u64 + 1) * 5),
            now_ns + (idx as u64 + 1) * 5_000_000,
        );
        for c in cmds {
            if let Command::SubmitTx(d) = c
                && d.kind == carlo_core::execution::TxKind::MakerPrices
            {
                // Decode sides_mask from pushPrices(bytes) -> payload starts at byte 4+64=68;
                // header word is 32 bytes; sides_mask is bits [17..81] of header word.
                let payload = &d.calldata[68..];
                let hdr = carlo_core::wire::Word(payload[0..32].try_into().unwrap());
                masks.push(hdr.get_u64(17, 64));
            }
        }
    }
    assert!(
        !masks.is_empty() && masks.iter().all(|&m| m == 3),
        "no unsafe mask (15) may ever emit after halt was queued; got masks={masks:?}"
    );
}

// =============================================================================
// 30. restore_in_flight validates IDs/hashes, resets stale flags & reserves senders
// =============================================================================

#[test]
fn restore_in_flight_validates_advances_ids_resets_poll_flags_and_reserves_senders() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(2, 9, 100);
    let s0 = addrs[0];
    let s1 = addrs[1];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct OneShotRaw(bool);
    impl Strategy for OneShotRaw {
        fn name(&self) -> &'static str {
            "oneshot-raw"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if self.0 || !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            self.0 = true;
            out.push(Action::RawTx(crate::protocol::RawTxAction {
                client_tag: 55,
                label: "fresh",
                to: [0x22; 20],
                calldata: vec![0xaa],
                value_wei: 0,
                gas_limit: 80_000,
                priority_fee_wei: 1_000_000_000,
                max_fee_per_gas_wei: 60_000_000_000,
                max_effective_tip_cap: None,
                route: carlo_core::execution::TxRouteIntent::DirectPga,
                access_list: vec![],
                target_block: 101,
                send_at: None,
                sender_tier: carlo_core::execution::SenderTier::Any,
                cancel: None,
            }));
        }
    }

    let mut core = EngineCore::new(world, OneShotRaw(false));
    let old_hash = [0xaa; 32];
    let restored = crate::world::InFlightTx {
        dispatch_id: 1,
        client_tag: 10,
        kind: carlo_core::execution::TxKind::Custom,
        sender: s0,
        nonce: 9,
        tx_hash: Some(old_hash),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 2_000_000_000,
        is_fastlane: false,
        publication_lane: None,
        publication_seq: None,
        publication_lane_seq: None,
        publication_registry_generation: None,
        publication_valid_until_block: None,
        publication_sides_mask: None,
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: true, // stale flag from crashed process!
        early_booking: None,
        cancel: None,
    };
    // Duplicate dispatch_id MUST fail cleanly!
    assert!(core.restore_in_flight(vec![restored.clone(), restored.clone()]).is_err());
    core.restore_in_flight(vec![restored]).unwrap();
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // New dispatch MUST NOT collide with dispatch_id 1 AND MUST skip reserved s0 (nonce 9) -> uses s1!
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let fresh = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .expect("fresh dispatch must emit on second sender s1");
    assert_eq!(fresh.dispatch_id, 2);
    assert_eq!(fresh.assignment.address, s1);

    // Timeout on restored old_hash MUST NOT evict fresh dispatch_id 2!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash: old_hash,
            sender: s0,
            nonce: 9,
            inclusion: None,
            timed_out: true,
        },
        t0 + Duration::from_secs(10),
        now_ns + 10_000_000_000,
    );
    assert!(core.world.in_flight.get_by_id(2).is_some());
    assert!(core.world.in_flight.get_by_id(1).is_none());

    // Restoring another tx with stale `receipt_poll_in_flight = true` MUST still get polled!
    let old_hash2 = [0xbb; 32];
    core.restore_in_flight(vec![crate::world::InFlightTx {
        dispatch_id: 5,
        client_tag: 11,
        kind: carlo_core::execution::TxKind::Custom,
        sender: s0,
        nonce: 9,
        tx_hash: Some(old_hash2),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 2_000_000_000,
        is_fastlane: false,
        publication_lane: None,
        publication_seq: None,
        publication_lane_seq: None,
        publication_registry_generation: None,
        publication_valid_until_block: None,
        publication_sides_mask: None,
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: true,
        early_booking: None,
        cancel: None,
    }])
    .unwrap();
    let poll_cmds = core.step(
        Event::TimerTick,
        t0 + Duration::from_secs(20),
        now_ns + 20_000_000_000,
    );
    assert!(
        poll_cmds
            .iter()
            .any(|c| matches!(c, Command::CheckReceipt { tx_hash, .. } if *tx_hash == old_hash2)),
        "restored tx with stale receipt_poll_in_flight must be reset and polled"
    );
}

// =============================================================================
// 31. Buffered pre-proposal AccountUpdated balance reaches SenderPool before dispatch
// =============================================================================

#[test]
fn buffered_proposal_account_balance_zero_reaches_sender_pool_before_dispatch() {
    use carlo_core::execution::ActionRejectReason;

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct FireOnBlock101 {
        rejected: Vec<ActionRejectReason>,
    }
    impl Strategy for FireOnBlock101 {
        fn name(&self) -> &'static str {
            "fire-on-101"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if let Event::Chain {
                event: ChainEvent::Block { head, .. },
                ..
            } = event
                && head.block_number == 101
                && world.is_chain_ready()
            {
                out.push(Action::RawTx(crate::protocol::RawTxAction {
                    client_tag: 1,
                    label: "attempt",
                    to: [0x22; 20],
                    calldata: vec![0xaa],
                    value_wei: 0,
                    gas_limit: 100_000,
                    priority_fee_wei: 1_000_000_000,
                    max_fee_per_gas_wei: 60_000_000_000,
                    max_effective_tip_cap: None,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: vec![],
                    target_block: 102,
                    send_at: None,
                    sender_tier: carlo_core::execution::SenderTier::Any,
                    cancel: None,
                }));
            }
        }
        fn on_action_rejected(&mut self, _tag: u64, reason: ActionRejectReason) {
            self.rejected.push(reason);
        }
    }

    let mut core = EngineCore::new(world, FireOnBlock101 { rejected: vec![] });
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Pre-proposal account update for unseen 101A drains balance to 0 while keeping nonce 4!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::AccountUpdated {
                snapshot: SenderAccountSnapshot {
                    address: sender,
                    latest_nonce: 4,
                    pending_nonce: 4,
                    balance_wei: 0,
                    block_number: 101,
                },
                proposal_id: Some([0xaa; 32]),
            },
            from_fallback: false,
        },
        t0,
        now_ns + 1,
    );

    // Block 101A lands -> SenderPool MUST see balance == 0 BEFORE Strategy::on_event authorizes tx!
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0 + Duration::from_millis(5)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().balance_of(sender), Some(0));
    assert!(!cmds.iter().any(|c| matches!(c, Command::SubmitTx(_))));
    assert_eq!(core.strategy.rejected, vec![ActionRejectReason::InsufficientFunds]);
}

// =============================================================================
// 32. Exclusive pair: Specific intersection, independent caps, proportional tip,
//     queue-reject reservation safety, early receipt retirement & CancelSelector
// =============================================================================

#[test]
fn exclusive_pair_safety_caps_proportional_tip_early_receipt_and_cancel_selector() {
    use crate::protocol::CancelSelector;
    use carlo_core::execution::{ActionRejectReason, SenderTier};

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(2, 9, 100);
    let s0 = addrs[0];
    let s1 = addrs[1];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct PairEdgeStrategy {
        stage: u8,
        s0: [u8; 20],
        s1: [u8; 20],
        rejected: Vec<(u64, ActionRejectReason)>,
    }
    impl Strategy for PairEdgeStrategy {
        fn name(&self) -> &'static str {
            "pair-edge"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            let mk = |tag: u64, tip: u128, cap: Option<u128>, tier: SenderTier| {
                crate::protocol::RawTxAction {
                    client_tag: tag,
                    label: "edge",
                    to: [0x22; 20],
                    calldata: vec![0xaa, tag as u8],
                    value_wei: 0,
                    gas_limit: 80_000,
                    priority_fee_wei: tip,
                    max_fee_per_gas_wei: 60_000_000_000,
                    max_effective_tip_cap: cap,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: vec![],
                    target_block: 101,
                    send_at: None,
                    sender_tier: tier,
                    cancel: None,
                }
            };
            match self.stage {
                0 => {
                    self.stage = 1;
                    // Conflicting Specific(s0) vs Specific(s1) -> MUST reject both!
                    out.push(Action::SubmitExclusivePair {
                        primary: Box::new(mk(1, 1_000_000_000, None, SenderTier::Specific(self.s0))),
                        fallback: Box::new(mk(2, 1_000_000_000, None, SenderTier::Specific(self.s1))),
                    });
                    // Independent caps (1 gwei <= 2 gwei cap; 3 gwei <= 5 gwei cap) -> MUST accept!
                    out.push(Action::SubmitExclusivePair {
                        primary: Box::new(mk(
                            7,
                            1_000_000_000,
                            Some(2_000_000_000),
                            SenderTier::Specific(self.s0),
                        )),
                        fallback: Box::new(mk(
                            8,
                            3_000_000_000,
                            Some(5_000_000_000),
                            SenderTier::Any,
                        )),
                    });
                }
                1 => {
                    self.stage = 2;
                    // Test CancelSelector::ByClientTag(1) when id=1 has tag=70 and id=2 has tag=1!
                    out.push(Action::RawTx(mk(70, 1_000_000_000, None, SenderTier::Specific(self.s0))));
                    out.push(Action::RawTx(mk(1, 1_000_000_000, None, SenderTier::Specific(self.s1))));
                }
                2 => {
                    self.stage = 3;
                    out.push(Action::CancelDispatch(CancelSelector::ByClientTag(1)));
                }
                3 => {
                    self.stage = 4;
                    // Test wrapper rejection callback when both senders are busy!
                    out.push(Action::PushWrappers(crate::protocol::WrapperAction {
                        wrapper_sequence: 2,
                        registry_generation: 1,
                        payload: vec![0u8; 32],
                        gas_limit: 120_000,
                        fee: carlo_core::execution::TxFeeQuote {
                            max_fee_per_gas_wei: 60_000_000_000,
                            priority_fee_wei: 1_000_000_000,
                        },
                    }));
                }
                _ => {}
            }
        }
        fn on_action_rejected(&mut self, tag: u64, reason: ActionRejectReason) {
            self.rejected.push((tag, reason));
        }
    }

    let mut core = EngineCore::new(
        world,
        PairEdgeStrategy {
            stage: 0,
            s0,
            s1,
            rejected: vec![],
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Stage 0: conflicting pair rejected; independent-cap pair accepted on s0!
    let cmds0 = core.step(Event::TimerTick, t0, now_ns);
    assert_eq!(
        core.strategy.rejected,
        vec![
            (1, ActionRejectReason::SenderUnavailable),
            (2, ActionRejectReason::SenderUnavailable),
        ]
    );
    let batch = cmds0
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitBatch(b) => Some(b),
            _ => None,
        })
        .expect("independent-cap pair must succeed");
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].assignment.address, s0);
    assert_eq!(batch[1].assignment.address, s0);
    assert_eq!(batch[0].assignment.effective_tip_cap, 1_000_000_000);
    assert_eq!(batch[1].assignment.effective_tip_cap, 3_000_000_000);

    // Queue saturation rejection (aborted_by_epoch=false, sent_at=None) on leg 2 MUST keep s0 reserved!
    let _ = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: batch[1].dispatch_id,
            client_tag: 8,
            sender: s0,
            nonce: 9,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::NotSent,
            error: "tx broadcaster worker queue saturated".to_owned(),
            fee_cap: batch[1].assignment.effective_fee_cap,
            tip_cap: batch[1].assignment.effective_tip_cap,
            tx_hash: None,
            sent_at: None,
            returned_at: None,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    assert!(
        core.world
            .senders
            .as_ref()
            .unwrap()
            .statuses()
            .iter()
            .find(|s| s.address == s0)
            .unwrap()
            .in_use,
        "local queue rejection of one leg must NOT release shared EOA while sibling is live"
    );

    // Early TxIncluded for (s0, nonce 9) arriving ahead of TxBroadcast MUST retire the pair cleanly!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xfe; 32],
                sender: s0,
                nonce: 9,
                status: true,
                block_number: 101,
                proposal_id: Some([0x10; 32]),
                tx_index: Some(0),
                gas_used: 50_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert!(
        core.world.in_flight.is_empty(),
        "early TxIncluded must retire the entire exclusive pair cleanly"
    );

    // Stage 1 + 2: CancelSelector::ByClientTag(1) must cancel ONLY tag=1, NEVER dispatch_id=1!
    let cmds1 = core.step(Event::TimerTick, t0 + Duration::from_millis(10), now_ns + 10_000_000);
    let mut dispatches: Vec<TxDispatch> = cmds1
        .into_iter()
        .filter_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .collect();
    assert_eq!(dispatches.len(), 2);
    let d_tag70 = dispatches.remove(0);
    let d_tag1 = dispatches.remove(0);
    let _ = core.step(Event::TimerTick, t0 + Duration::from_millis(15), now_ns + 15_000_000);
    assert!(
        !d_tag70.cancel.as_ref().unwrap().load(Ordering::Acquire),
        "ByClientTag(1) must NOT cancel unrelated entry with tag=70"
    );
    assert!(
        d_tag1.cancel.as_ref().unwrap().load(Ordering::Acquire),
        "ByClientTag(1) must cancel entry with tag=1"
    );

    // Stage 3: With both senders busy, PushWrappers MUST invoke on_action_rejected!
    core.strategy.rejected.clear();
    let _ = core.step(Event::TimerTick, t0 + Duration::from_millis(20), now_ns + 20_000_000);
    assert_eq!(
        core.strategy.rejected,
        vec![(0, ActionRejectReason::SenderUnavailable)]
    );
}

// =============================================================================
// 33. Saturated high-lane never loses broadcaster outcomes, shutdown never blocks,
//     and future send_at jobs on all workers never starve immediate submissions
// =============================================================================

#[test]
fn broadcaster_saturation_shutdown_and_held_workers_never_starve_immediate_tx() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let signer = LocalSigner::from_hex(
        "0x0000000000000000000000000000000000000000000000000000000000000001",
    )
    .unwrap();

    // Part A: Saturate the 256-slot high lane completely BEFORE submitting 160 jobs!
    let epoch = Arc::new(AtomicU64::new(1));
    let transport = Arc::new(DelayedTransport {
        delay: Duration::from_millis(2),
        sent: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(256);
    for _ in 0..256 {
        assert!(ev_tx.try_send_high(Event::TimerTick));
    }
    assert!(!ev_tx.try_send_high(Event::TimerTick), "high lane must be completely full");

    let mut b = TxBroadcaster::spawn(
        1,
        Duration::from_micros(200),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    for id in 1..=160u64 {
        b.submit(dummy_dispatch(id, 1, None, &signer));
    }
    // Shutdown MUST NOT block even while the external high lane is 100% full!
    let t_sd = Instant::now();
    b.shutdown();
    assert!(
        t_sd.elapsed() < Duration::from_secs(2),
        "shutdown must never block on a saturated external high lane"
    );
    let mut outcomes = HashSet::new();
    while let Ok(ev) = ev_rx.try_recv() {
        match ev {
            Event::TxBroadcast { dispatch_id, .. }
            | Event::TxBroadcastFailed { dispatch_id, .. } => {
                outcomes.insert(dispatch_id);
            }
            _ => {}
        }
    }
    assert_eq!(
        outcomes.len(),
        160,
        "all 160 outcomes must survive even when external high lane is saturated"
    );

    // Part B: 2 future send_at (+250ms) jobs on a 2-worker pool MUST NOT starve a 3rd immediate job!
    let epoch2 = Arc::new(AtomicU64::new(1));
    let transport2 = Arc::new(DelayedTransport {
        delay: Duration::ZERO,
        sent: AtomicUsize::new(0),
    });
    let (ev_tx2, mut ev_rx2) = event_channel(64);
    let mut b2 = TxBroadcaster::spawn(
        2,
        Duration::from_micros(200),
        Arc::clone(&epoch2),
        Arc::clone(&transport2) as Arc<dyn TxTransport>,
        ev_tx2,
        rt.handle().clone(),
    );
    let t0 = Instant::now();
    b2.submit(dummy_dispatch(1, 1, Some(t0 + Duration::from_millis(250)), &signer));
    b2.submit(dummy_dispatch(2, 1, Some(t0 + Duration::from_millis(250)), &signer));
    b2.submit(dummy_dispatch(3, 1, None, &signer));
    match ev_rx2.recv_timeout(Duration::from_millis(100)).unwrap() {
        Event::TxBroadcast { dispatch_id: 3, .. } => {}
        _ => panic!("immediate job #3 must bypass future send_at jobs #1 and #2"),
    }
    assert!(
        t0.elapsed() < Duration::from_millis(120),
        "immediate job must not wait behind future send_at jobs occupying all workers"
    );
    let t_abort = Instant::now();
    b2.shutdown();
    assert!(
        t_abort.elapsed() < Duration::from_millis(100),
        "shutdown must wake and abort sleeping send_at tasks immediately"
    );
    assert_eq!(transport2.sent.load(Ordering::Relaxed), 1);
}

// =============================================================================
// 34. Failed startup hook stops Core, BlockStart keeps watchdog disconnected,
//     and LeaderSchedule enforces per-block staleness
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_startup_hook_stops_core_watchdog_requires_block_and_leader_expiry_is_per_block() {
    use crate::chain_feed::{ChainFeed, ChainFeedContext};
    use crate::leader::LeaderBlockInfo;
    use crate::runtime::RuntimeBuilder;
    use crate::world::FastLaneSchedule;
    use std::sync::atomic::AtomicBool;

    // 1. Per-block leader staleness: updating block 102 MUST NOT revive expired block 101!
    let t0 = Instant::now();
    let mut sched = FastLaneSchedule::default();
    sched.update(
        &[LeaderBlockInfo {
            block_number: 101,
            round: Some(1),
            epoch: Some(1),
            leader_id: Some(1),
            leader_secp_pubkey: None,
            leader_coinbase: None,
            fastlane_enabled: true,
        }],
        t0,
    );
    sched.update(
        &[LeaderBlockInfo {
            block_number: 102,
            round: Some(2),
            epoch: Some(1),
            leader_id: Some(2),
            leader_secp_pubkey: None,
            leader_coinbase: None,
            fastlane_enabled: true,
        }],
        t0 + Duration::from_secs(60),
    );
    assert!(
        sched
            .entry(101, t0 + Duration::from_secs(60), Duration::from_secs(10))
            .is_none(),
        "refreshing block 102 must NOT revive expired block 101"
    );
    assert!(
        sched
            .entry(102, t0 + Duration::from_secs(60), Duration::from_secs(10))
            .is_some()
    );

    // 2. BlockStart alone MUST NOT clear primary_disconnected watchdog flag!
    struct FakeFeed(Option<tokio::sync::mpsc::Receiver<ChainEvent>>);
    impl ChainFeed for FakeFeed {
        fn name(&self) -> &'static str {
            "fake-exec"
        }
        fn capabilities(&self) -> ChainFeedCapabilities {
            ChainFeedCapabilities::full_exec_events()
        }
        fn spawn(
            mut self: Box<Self>,
            _ctx: ChainFeedContext,
            _sd: tokio::sync::watch::Receiver<bool>,
        ) -> tokio::sync::mpsc::Receiver<ChainEvent> {
            self.0.take().unwrap()
        }
    }
    let (feed_tx, feed_rx) = tokio::sync::mpsc::channel(16);
    let (ev_tx, mut ev_rx) = event_channel(32);
    let last_ms = Arc::new(AtomicU64::new(0));
    let disconnected = Arc::new(AtomicBool::new(true));
    let (_sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    Box::new(FakeFeed(Some(feed_rx))).spawn_direct(
        ChainFeedContext {
            chain_id: 143,
            prop_amm: [0u8; 20],
            tracked_senders: vec![],
            tracked_xstocks: vec![],
            initial_head: head_id(100, 0x10, 0x09, t0),
            synthetic_local: true,
            offline_clock: true,
            block_time_ms: 300,
        },
        ev_tx,
        Arc::clone(&last_ms),
        Arc::clone(&disconnected),
        sd_rx,
    );
    feed_tx
        .send(ChainEvent::BlockStart(head_id(101, 0xaa, 0x10, t0)))
        .await
        .unwrap();
    let _ = ev_rx.recv_timeout(Duration::from_millis(100)).unwrap();
    assert!(
        disconnected.load(Ordering::Acquire),
        "BlockStart alone must NOT clear primary_disconnected"
    );
    feed_tx
        .send(ChainEvent::Block {
            head: head_id(101, 0xaa, 0x10, t0),
            logs: vec![],
            snapshot: None,
        })
        .await
        .unwrap();
    let _ = ev_rx.recv_timeout(Duration::from_millis(100)).unwrap();
    assert!(
        !disconnected.load(Ordering::Acquire),
        "completed Block must clear primary_disconnected"
    );

    // 3. Failing `with_on_started_ctx` hook MUST stop & join Core before `run()` returns `Err`!
    let mut cfg = base_config();
    cfg.metrics.enabled = false;
    cfg.cadence.fastlane.enabled = false;
    cfg.contract.prop_amm_address = "0x0000000000000000000000000000000000000000".to_owned();
    let events_seen = Arc::new(AtomicUsize::new(0));
    let seen_c = Arc::clone(&events_seen);
    let captured_tx = Arc::new(std::sync::Mutex::new(None));
    let cap_c = Arc::clone(&captured_tx);

    struct CountingStrat(Arc<AtomicUsize>);
    impl Strategy for CountingStrat {
        fn name(&self) -> &'static str {
            "counting"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _out: &mut ActionBuf) {
            self.0.fetch_add(1, Ordering::AcqRel);
        }
    }

    let (_sd2_tx, sd2_rx) = tokio::sync::watch::channel(false);
    let err = RuntimeBuilder::with_strategy_factory(cfg, ShadowMode::Local, move |_, _| {
        Ok(CountingStrat(seen_c))
    })
    .with_disable_nats_listener(true)
    .with_on_started_ctx(move |ctx| {
        *cap_c.lock().unwrap() = Some(ctx.event_tx);
        anyhow::bail!("intentional startup hook failure")
    })
    .run(sd2_rx)
    .await
    .unwrap_err();
    assert!(err.to_string().contains("intentional startup hook failure"));

    // Sending new events to the captured EventSender AFTER `run()` returned MUST NOT be processed!
    if let Some(tx) = captured_tx.lock().unwrap().as_ref() {
        let _ = tx.try_send(Event::TimerTick);
    }
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(
        events_seen.load(Ordering::Acquire),
        0,
        "Core thread must be fully stopped before failed startup hook returns Err"
    );
}

// =============================================================================
// 36. SignalFence prevents older queued normal-lane deltas from reviving invalidations
// =============================================================================

#[test]
fn signal_fence_blocks_stale_normal_delta_after_invalidation_or_overflow() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;

    let run_case = |invalidation: SignalDelta| -> (Vec<u64>, Option<f64>) {
        let mut cfg = base_config();
        cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
        let (pool, _) = sender_pool(6, 9, 100);
        let mut world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        world
            .signals
            .set_valuation("usdc_fair_usd", 1.0, true, t0, Some(now_ns));
        world
            .signals
            .set_valuation("mon_fair_usd", 0.071, true, t0, Some(now_ns));
        let strat = StandardStrategy::defaults(&cfg);
        let mut core = EngineCore::new(world, strat);
        core.seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();

        let (tx, mut rx) = event_channel(256);
        // Enqueue an older valid price onto the normal lane, THEN a newer invalidation (promoted to high).
        assert!(tx.try_send(Event::SignalDelta(SignalDelta::Valuation {
            key: "mon_fair_usd".into(),
            price_usd: 0.071,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        })));
        assert!(tx.try_send(Event::SignalDelta(invalidation)));

        let mut masks = Vec::new();
        let mut step_ev = |c: &mut EngineCore<StandardStrategy>, ev: Event| {
            for cmd in c.step(ev, t0, now_ns + 2) {
                if let Command::SubmitTx(d) = cmd
                    && d.kind == carlo_core::execution::TxKind::MakerPrices
                {
                    let mask = c
                        .world
                        .publications
                        .pending_prices
                        .iter()
                        .find(|p| p.dispatch_id == d.dispatch_id)
                        .unwrap()
                        .sides_mask;
                    masks.push(mask);
                }
            }
        };
        while let Ok(ev) = rx.try_recv() {
            step_ev(&mut core, ev);
        }
        step_ev(
            &mut core,
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0xaa, 0x10, t0),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
        );
        let px = core
            .world
            .signals
            .get_valuation_scoped(None, "mon_fair_usd", t0, Duration::from_secs(1));
        (masks, px)
    };

    // Case A: explicit invalidation.
    let (m1, p1) = run_case(SignalDelta::Valuation {
        key: "mon_fair_usd".into(),
        price_usd: 0.071,
        valid: false,
        source_timestamp_ns: Some(now_ns + 1),
    });
    assert!(
        p1.is_none() && m1.iter().all(|b| b & 12 == 0),
        "older valid price revived explicit invalidation: px={p1:?}, masks={m1:?}"
    );

    // Case B: global NATS overflow invalidation.
    let (m2, p2) = run_case(SignalDelta::InvalidateAllNats);
    assert!(
        p2.is_none() && m2.iter().all(|b| b & 12 == 0),
        "older valid price revived InvalidateAllNats: px={p2:?}, masks={m2:?}"
    );

    // Case C: prefix invalidation + mixed batch preservation + genuine post-invalidation recovery.
    let (tx, mut rx) = event_channel(256);
    assert!(tx.try_send(Event::SignalDelta(SignalDelta::Batch(vec![
        SignalDelta::Valuation {
            key: "nats:mon".into(),
            price_usd: 0.071,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        SignalDelta::Valuation {
            key: "direct:eth".into(),
            price_usd: 3000.0,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
    ]))));
    assert!(tx.try_send(Event::SignalDelta(SignalDelta::InvalidateSourcePrefix {
        prefix: "nats:".into(),
    })));
    assert!(tx.try_send(Event::SignalDelta(SignalDelta::Valuation {
        key: "nats:mon".into(),
        price_usd: 0.088,
        valid: true,
        source_timestamp_ns: Some(now_ns + 2),
    })));
    let mut store = crate::signals::SignalState::new();
    store.set_clock_unix_ns(now_ns + 2);
    while let Ok(Event::SignalDelta(d)) = rx.try_recv() {
        store.apply_delta(d, t0);
    }
    assert_eq!(
        store.get_valuation_scoped(None, "nats:mon", t0, Duration::from_secs(1)),
        Some(0.088),
        "genuine post-invalidation recovery price must apply"
    );
    assert_eq!(
        store.get_valuation_scoped(None, "direct:eth", t0, Duration::from_secs(1)),
        Some(3000.0),
        "unrelated key in mixed batch must NOT be dropped by prefix invalidation"
    );
}

// =============================================================================
// 37. Restart recovery preserves delayed RPC sync, replacement fee floors,
//     pending Maker publication sequences, and rejects unpollable/exhausting rows
// =============================================================================

#[test]
fn restore_in_flight_preserves_delayed_sync_fee_floor_pub_seq_and_validates_inputs() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;

    // 1. Delayed first RPC account sync (!slot.initialized) must preserve restored nonce reservation.
    let mut cfg = base_config();
    cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
    let signer0 =
        LocalSigner::from_hex("0x0000000000000000000000000000000000000000000000000000000000000001")
            .unwrap();
    let pool = SenderPool::new(vec![signer0], 3).unwrap();
    let addr0 = pool.addresses()[0];
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    struct SpecificRaw(bool, [u8; 20], u128, u128);
    impl Strategy for SpecificRaw {
        fn name(&self) -> &'static str {
            "specific-raw"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, out: &mut ActionBuf) {
            if self.0 {
                return;
            }
            self.0 = true;
            out.push(Action::RawTx(crate::protocol::RawTxAction {
                client_tag: 13,
                label: "raw",
                to: [0x22; 20],
                calldata: vec![0xaa],
                value_wei: 0,
                gas_limit: 50_000,
                priority_fee_wei: self.3,
                max_fee_per_gas_wei: self.2,
                max_effective_tip_cap: None,
                route: carlo_core::execution::TxRouteIntent::DirectPga,
                access_list: vec![],
                target_block: 101,
                send_at: None,
                sender_tier: carlo_core::execution::SenderTier::Specific(self.1),
                cancel: None,
            }));
        }
    }
    let restored = crate::world::InFlightTx {
        dispatch_id: 77,
        client_tag: 1,
        kind: carlo_core::execution::TxKind::Custom,
        sender: addr0,
        nonce: 9,
        tx_hash: Some([0x77; 32]),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 80_000_000_000,
        effective_tip_cap: 5_000_000_000,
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
    };
    let mut core = EngineCore::new(world, SpecificRaw(false, addr0, 60_000_000_000, 1_000_000_000));
    // Hashless and u64::MAX rows must be rejected cleanly.
    let mut hashless = restored.clone();
    hashless.tx_hash = None;
    assert!(core.restore_in_flight(vec![hashless]).is_err());
    let mut max_id = restored.clone();
    max_id.dispatch_id = u64::MAX;
    assert!(core.restore_in_flight(vec![max_id]).is_err());

    core.restore_in_flight(vec![restored]).unwrap();
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    // First delayed RPC snapshot at block 100 reports latest=9, pending=10 -> MUST NOT free nonce 9!
    let p = core.world.senders.as_mut().unwrap();
    let observed = p.poll_targets(100, false)[0].1;
    p.reconcile_rpc_snapshot_for_assignment(
        SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 9,
            pending_nonce: 10,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        },
        Some(observed),
    );
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    assert!(
        cmds.iter().all(|c| !matches!(c, Command::SubmitTx(_))),
        "delayed first RPC sync must not prematurely free restored nonce 9 before target_block 101"
    );

    // 2. Once reuse window elapses (block 105), replacement MUST preserve the 80/5 gwei fee floor (+15% = 92/5.75 gwei)!
    core.world
        .senders
        .as_mut()
        .unwrap()
        .reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 9,
            pending_nonce: 10,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 105,
        });
    core.strategy.0 = false;
    let repl_cmds = core.step(Event::TimerTick, t0, now_ns + 1);
    let repl = repl_cmds
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .expect("replacement must emit after reuse window");
    assert_eq!(repl.assignment.nonce, 9);
    assert_eq!(repl.assignment.effective_fee_cap, 92_000_000_000);
    assert_eq!(repl.assignment.effective_tip_cap, 5_750_000_000);

    // 3. Pending Maker price sequence must remain reserved across restart + seed_initial_state.
    let (pool1, _) = sender_pool(5, 9, 100);
    let mut w1 = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool1),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    w1.signals
        .set_valuation("usdc_fair_usd", 1.0, true, t0, Some(now_ns));
    w1.signals
        .set_valuation("mon_fair_usd", 0.06, true, t0, Some(now_ns));
    let mut before = EngineCore::new(w1, StandardStrategy::defaults(&cfg));
    before
        .seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
    let d1 = before
        .step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0xaa, 0x10, t0),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            t0,
            now_ns,
        )
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices => Some(*d),
            _ => None,
        })
        .unwrap();
    before.step(
        Event::TxBroadcast {
            dispatch_id: d1.dispatch_id,
            client_tag: d1.client_tag,
            sender: d1.assignment.address,
            nonce: d1.assignment.nonce,
            tx_hash: [0x88; 32],
            sent_at: t0,
            returned_at: t0,
            effective_fee_cap: d1.assignment.effective_fee_cap,
            effective_tip_cap: d1.assignment.effective_tip_cap,
        },
        t0,
        now_ns,
    );
    let persisted = before
        .world
        .in_flight
        .get_by_id(d1.dispatch_id)
        .unwrap()
        .clone();
    let pending_seq = persisted.publication_seq.unwrap();

    let (pool2, _) = sender_pool(5, 9, 100);
    let mut w2 = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool2),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    w2.signals
        .set_valuation("usdc_fair_usd", 1.0, true, t0, Some(now_ns));
    w2.signals
        .set_valuation("mon_fair_usd", 0.05, true, t0, Some(now_ns));
    let mut after = EngineCore::new(w2, StandardStrategy::defaults(&cfg));
    after.restore_in_flight(vec![persisted]).unwrap();
    after
        .seed_initial_state(
            head_id(101, 0xaa, 0x10, t0),
            Arc::new(two_token_snap(101, 1)),
        )
        .unwrap();
    let _ = after.step(
        Event::SignalDelta(SignalDelta::Valuation {
            key: "mon_fair_usd".into(),
            price_usd: 0.071,
            valid: true,
            source_timestamp_ns: Some(now_ns + 1),
        }),
        t0,
        now_ns + 1,
    );
    let has_dup = after
        .world
        .publications
        .pending_prices
        .iter()
        .any(|p| p.dispatch_id != d1.dispatch_id && p.sequence == pending_seq);
    assert!(
        !has_dup,
        "restarted Core must not reissue already-pending price sequence {pending_seq}"
    );
    assert_ne!(
        after
            .world
            .publications
            .next_price_sequence_for(after.world.pool().unwrap()),
        Some(pending_seq),
        "next_price_sequence_for must advance strictly past restored pending_seq"
    );
}

#[test]
fn restored_prices_follow_chain_sequence_order_across_wraparound() {
    let t0 = Instant::now();
    let cfg = base_config();
    let price = |id: u8, sequence| crate::world::InFlightTx {
        dispatch_id: u64::from(id),
        client_tag: 0,
        kind: carlo_core::execution::TxKind::MakerPrices,
        sender: [id; 20],
        nonce: 7,
        tx_hash: Some([id; 32]),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
        is_fastlane: false,
        publication_lane: Some(crate::tracker::LANE_PRICES),
        publication_seq: Some(sequence),
        publication_lane_seq: None,
        publication_registry_generation: Some(1),
        publication_valid_until_block: Some(105),
        publication_sides_mask: Some(0x3),
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: false,
        early_booking: None,
        cancel: None,
    };
    for (base, first, second, next) in [(42, 43, 44, 45), (u16::MAX - 1, u16::MAX, 1, 2)] {
        let snap = Arc::new(two_token_snap(100, base));
        let world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            None,
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            100_000_000_000,
        )
        .unwrap();
        let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
        core.restore_in_flight(vec![price(1, second), price(2, first)])
            .unwrap();
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::clone(&snap))
            .unwrap();
        let tracker = &mut core.world.publications;
        assert_eq!(tracker.next_price_sequence_for(&snap), Some(next));
        tracker.remove_dispatch(1);
        assert_eq!(tracker.next_price_sequence_for(&snap), Some(second));
    }
}

// =============================================================================
// 38. Nonce consumption cancels held replacements & unhashed pending work
// =============================================================================

#[test]
fn tx_included_cancels_held_replacements_and_unhashed_pending_work() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let mut cfg = base_config();
    cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
    let (pool, addrs) = sender_pool(1, 9, 100);
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let addr0 = addrs[0];

    struct QueueRaw(Option<crate::protocol::RawTxAction>);
    impl Strategy for QueueRaw {
        fn name(&self) -> &'static str {
            "queue-raw"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, out: &mut ActionBuf) {
            if let Some(a) = self.0.take() {
                out.push(Action::RawTx(a));
            }
        }
    }
    let mk_raw = |tag: u64, target_block: u64, send_at: Option<Instant>| crate::protocol::RawTxAction {
        client_tag: tag,
        label: "raw",
        to: [0x22; 20],
        calldata: vec![0xaa],
        value_wei: 0,
        gas_limit: 50_000,
        priority_fee_wei: 2_000_000_000,
        max_fee_per_gas_wei: 60_000_000_000,
        max_effective_tip_cap: None,
        route: carlo_core::execution::TxRouteIntent::DirectPga,
        access_list: vec![],
        target_block,
        send_at,
        sender_tier: carlo_core::execution::SenderTier::Any,
        cancel: None,
    };

    let mut core = EngineCore::new(world, QueueRaw(Some(mk_raw(11, 101, None))));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    let d1 = core
        .step(Event::TimerTick, t0, now_ns)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    core.step(
        Event::TxBroadcast {
            dispatch_id: d1.dispatch_id,
            client_tag: d1.client_tag,
            sender: addr0,
            nonce: 9,
            tx_hash: [0x88; 32],
            sent_at: t0,
            returned_at: t0,
            effective_fee_cap: d1.assignment.effective_fee_cap,
            effective_tip_cap: d1.assignment.effective_tip_cap,
        },
        t0,
        now_ns,
    );

    // Expire assignment so nonce 9 becomes eligible for replacement, and schedule a held replacement.
    core.world
        .senders
        .as_mut()
        .unwrap()
        .reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr0,
            latest_nonce: 9,
            pending_nonce: 10,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 105,
        });
    core.strategy.0 = Some(mk_raw(
        12,
        107,
        Some(Instant::now() + Duration::from_millis(80)),
    ));
    let repl = core
        .step(Event::TimerTick, t0, now_ns + 1)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    assert_eq!(repl.assignment.nonce, 9);
    let repl_cancel = repl.cancel.clone().unwrap();

    // Feed replacement to a real TxBroadcaster, THEN mine original tx 0x88 onchain!
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (ev_tx, mut ev_rx) = event_channel(64);
    struct CountTransport(AtomicUsize);
    impl TxTransport for CountTransport {
        fn name(&self) -> &'static str {
            "count"
        }
        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, TxSubmitOutcome> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Box::pin(async { TxSubmitOutcome::Accepted })
        }
    }
    let transport = Arc::new(CountTransport(AtomicUsize::new(0)));
    let mut b = TxBroadcaster::spawn(
        1,
        Duration::ZERO,
        Arc::new(AtomicU64::new(repl.epoch)),
        transport.clone(),
        ev_tx,
        rt.handle().clone(),
    );
    b.submit(repl);

    // Original tx 0x88 mines -> Core MUST cancel the held replacement before retiring it!
    core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        now_ns + 2,
    );
    core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x88; 32],
                sender: addr0,
                nonce: 9,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                tx_index: Some(0),
                gas_used: 21_000,
                effective_gas_price: 1,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0,
        now_ns + 3,
    );
    assert!(
        repl_cancel.load(Ordering::Acquire),
        "mining original tx must immediately set cancel flag on held replacement"
    );
    let outcome = ev_rx.recv_timeout(Duration::from_secs(2)).unwrap();
    b.shutdown();
    assert!(matches!(outcome, Event::TxBroadcastFailed { .. }));
    assert_eq!(
        transport.0.load(Ordering::Acquire),
        0,
        "cancelled replacement must never enter transport after original mined"
    );

    // External inclusion on an unhashed held dispatch must also set its cancel flag!
    core.strategy.0 = Some(mk_raw(13, 102, Some(Instant::now() + Duration::from_secs(10))));
    let held = core
        .step(Event::TimerTick, t0, now_ns + 4)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    let held_cancel = held.cancel.clone().unwrap();
    core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x55; 32],
                sender: addr0,
                nonce: held.assignment.nonce,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                tx_index: Some(1),
                gas_used: 21_000,
                effective_gas_price: 1,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0,
        now_ns + 5,
    );
    assert!(
        held_cancel.load(Ordering::Acquire),
        "external inclusion consuming held nonce must cancel the held dispatch"
    );
}

// =============================================================================
// 39. Sync transport journals BEFORE return on the very first dispatch (1:1 invariant)
// =============================================================================

#[test]
fn sync_transport_journals_first_send_before_completion_and_once_per_send() {
    use crate::runtime::TxJournalSink;
    use std::sync::atomic::AtomicBool;

    #[derive(Default)]
    struct SyncOrderProbe {
        returned: AtomicBool,
        late_dispatches: AtomicUsize,
        dispatch_calls: AtomicUsize,
        result_calls: AtomicUsize,
    }
    impl TxTransport for SyncOrderProbe {
        fn name(&self) -> &'static str {
            "sync-order-probe"
        }
        fn supports_sync(&self, _env: &SignedTxEnvelope) -> bool {
            true
        }
        fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> TxSubmitOutcome {
            self.returned.store(true, Ordering::Release);
            TxSubmitOutcome::Accepted
        }
        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, TxSubmitOutcome> {
            unreachable!("sync transport must not call async send_raw_tx")
        }
    }
    impl TxJournalSink for SyncOrderProbe {
        fn on_tx_dispatched(&self, _env: &SignedTxEnvelope, _sent_at: Instant) {
            self.dispatch_calls.fetch_add(1, Ordering::AcqRel);
            if self.returned.load(Ordering::Acquire) {
                self.late_dispatches.fetch_add(1, Ordering::AcqRel);
            }
        }
        fn on_tx_result(
            &self,
            _env: &SignedTxEnvelope,
            _sent_at: Instant,
            _returned_at: Instant,
            _error: Option<&str>,
        ) {
            self.result_calls.fetch_add(1, Ordering::AcqRel);
        }
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (tx, mut rx) = event_channel(64);
    let probe = Arc::new(SyncOrderProbe::default());
    let mut b = TxBroadcaster::spawn_with_options(
        1,
        &[],
        Duration::ZERO,
        Arc::new(AtomicU64::new(1)),
        probe.clone(),
        probe.clone(),
        tx,
        rt.handle().clone(),
    );
    let signer =
        LocalSigner::from_hex("0x0000000000000000000000000000000000000000000000000000000000000001")
            .unwrap();
    for id in 1..=3 {
        probe.returned.store(false, Ordering::Release);
        b.submit(TxDispatch {
            dispatch_id: id,
            client_tag: id,
            epoch: 1,
            kind: carlo_core::execution::TxKind::Custom,
            label: std::borrow::Cow::Borrowed("sync-probe"),
            assignment: carlo_core::sender_pool::SenderAssignment {
                assignment_id: id,
                address: signer.address(),
                signer: signer.clone(),
                nonce: id,
                balance_wei: 100_000_000_000_000_000_000,
                effective_fee_cap: 50_000_000_000,
                effective_tip_cap: 1_000_000_000,
                min_replacement_fee_cap: 50_000_000_000,
                min_replacement_tip_cap: 1_000_000_000,
            },
            chain_id: 143,
            to: [0x22; 20],
            calldata: vec![0xaa],
            value_wei: 0,
            gas_limit: 50_000,
            route: carlo_core::execution::TxRouteIntent::DirectPga,
            access_list: vec![],
            head_block: 100,
            target_block: 101,
            send_at: None,
            cancel: None,
            exclusive_claim: None,
        });
        assert!(matches!(
            rx.recv_timeout(Duration::from_secs(2)),
            Ok(Event::TxBroadcast { .. })
        ));
    }
    b.shutdown();
    assert_eq!(probe.dispatch_calls.load(Ordering::Acquire), 3);
    assert_eq!(probe.result_calls.load(Ordering::Acquire), 3);
    assert_eq!(
        probe.late_dispatches.load(Ordering::Acquire),
        0,
        "first and subsequent sync dispatches must journal BEFORE transport returns"
    );
}

// =============================================================================
// 40. Composable startup hooks + NonceGroup multi-candidate O(1) tracker invariants
// =============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn startup_hooks_compose_in_order_and_nonce_group_handles_multi_candidates() {
    // 1. Multiple `with_on_started` / `with_on_started_ctx` hooks run in registration order and
    //    short-circuit on first error.
    let mut cfg = base_config();
    cfg.metrics.enabled = false;
    cfg.cadence.fastlane.enabled = false;
    cfg.contract.prop_amm_address = "0x0000000000000000000000000000000000000000".to_owned();
    let order = Arc::new(std::sync::Mutex::new(Vec::<u32>::new()));
    let o1 = Arc::clone(&order);
    let o2 = Arc::clone(&order);
    let o3 = Arc::clone(&order);

    let (_sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let err = crate::runtime::RuntimeBuilder::standard(cfg, Some(ShadowMode::Local))
        .with_disable_nats_listener(true)
        .with_on_started(move |_| {
            o1.lock().unwrap().push(1);
            Ok(())
        })
        .with_on_started_ctx(move |_| {
            o2.lock().unwrap().push(2);
            anyhow::bail!("second hook failed")
        })
        .with_on_started(move |_| {
            o3.lock().unwrap().push(3);
            Ok(())
        })
        .run(sd_rx)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("second hook failed"));
    assert_eq!(
        *order.lock().unwrap(),
        vec![1, 2],
        "startup hooks must execute in registration order and stop on first error"
    );

    // 2. NonceGroup index with 3 same-nonce candidates handles prefer, unhashed sibling lookup,
    //    take_other_for_sender_nonce, and deterministic take_all_for_sender_nonce.
    let t0 = Instant::now();
    let sender = [0xaa; 20];
    let mk_tx = |id: u64, hash: Option<[u8; 32]>| crate::world::InFlightTx {
        dispatch_id: id,
        client_tag: id,
        kind: carlo_core::execution::TxKind::Custom,
        sender,
        nonce: 9,
        tx_hash: hash,
        created_at: t0,
        broadcast_at: hash.map(|_| t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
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
    };
    let mut tracker = crate::world::InFlightTracker::default();
    tracker.insert(mk_tx(10, Some([0x10; 32])));
    tracker.insert(mk_tx(20, None));
    tracker.insert(mk_tx(30, Some([0x30; 32])));
    // Even though id=30 is preferred (with hash 0x30), an early inclusion for unknown hash 0x20
    // must still match unhashed sibling id=20 in `others`!
    assert_eq!(
        tracker.find_id_by_hash_or_unhashed_sender_nonce([0x20; 32], sender, 9),
        Some(20)
    );
    // Retiring all except id=20 removes 10 and 30 in deterministic order while preserving 20.
    let others = tracker.take_other_for_sender_nonce(sender, 9, 20);
    let other_ids: Vec<u64> = others.iter().map(|t| t.dispatch_id).collect();
    assert_eq!(other_ids, vec![10, 30]);
    assert_eq!(tracker.len(), 1);
    assert!(tracker.get_by_id(20).is_some());
    // Reinsert 15 and 25, then take_all returns ascending IDs [15, 20, 25].
    tracker.insert(mk_tx(25, None));
    tracker.insert(mk_tx(15, None));
    let all = tracker.take_all_for_sender_nonce(sender, 9);
    let all_ids: Vec<u64> = all.iter().map(|t| t.dispatch_id).collect();
    assert_eq!(all_ids, vec![15, 20, 25]);
    assert!(tracker.is_empty());
}

// =============================================================================
// 41. Pre-resolved SignalBindings parity, store_id isolation, scoped invalidation,
//     and zero-alloc pair spread lookup
// =============================================================================

#[test]
fn signal_bindings_match_scoped_lookups_and_guard_store_identity() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let mut cfg = base_config();
    cfg.monte
        .pair_spreads_bps
        .insert("USDC/WMON".to_owned(), 7.5);
    cfg.taker.enabled = true;
    cfg.taker.mon_valuation_key = Some("custom_mon_usd".to_owned());
    cfg.taker.pairs = vec![TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        monte_strategy_id: Some("strat_alpha".to_owned()),
        invert_rate: true,
        taker_volume_buffer: None,
        min_trade_usd: None,
        max_trade_usd: None,
    }];

    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world
        .signals
        .set_valuation("usdc_fair_usd", 1.0, true, t0, Some(now_ns));
    world
        .signals
        .set_valuation("mon_fair_usd", 0.055, true, t0, Some(now_ns));
    world
        .signals
        .set_valuation("custom_mon_usd", 0.062, true, t0, Some(now_ns));
    // Bare rate fallback must work when scoped rate has never been written.
    world
        .signals
        .set_market_rate("usdc_wmon_rate", 0.05, true, t0, Some(now_ns));

    let snap = two_token_snap(100, 1);
    let prices = world.live_token_prices_usd(&snap);
    assert_eq!(prices, vec![Some(1.0), Some(0.055)]);
    assert_eq!(world.resolve_taker_mon_usd(&snap, &prices), Some(0.062));

    let r_idx = world.resolve_pair_market_rate_idx(0).unwrap();
    let r_ref = world
        .resolve_pair_market_rate(&world.cfg.taker.pairs[0])
        .unwrap();
    assert!((r_idx - 20.0).abs() < 1e-9);
    assert!((r_ref - 20.0).abs() < 1e-9);

    // Explicit scoped invalidation MUST stay fail-closed (never fall back to bare rate!).
    world
        .signals
        .set_market_rate("strat_alpha::usdc_wmon_rate", 0.0, false, t0, Some(now_ns));
    assert!(
        world.resolve_pair_market_rate_idx(0).is_none(),
        "explicit scoped rate invalidation must not fall back to bare rate"
    );
    assert!(
        world
            .signals
            .get_market_rate_scoped(Some("strat_alpha"), "usdc_wmon_rate", t0, Duration::from_secs(5))
            .is_none()
    );

    // Bound vs unbound price plans (including configured pair_spreads_bps) must match bit-for-bit!
    let c_bound = crate::planning::compute_compromised_categories_bound(
        &world.cfg,
        world.signal_bindings(),
        &snap,
        &world.signals,
        t0,
    );
    let c_free = crate::planning::compute_compromised_categories(
        &world.cfg,
        &snap,
        &world.signals,
        t0,
    );
    assert_eq!(c_bound, c_free);
    let p_bound = crate::planning::build_price_plan_bound(
        &world.cfg,
        world.signal_bindings(),
        &snap,
        &world.signals,
        t0,
        &c_bound,
    )
    .unwrap();
    let p_free = crate::planning::build_price_plan_with_compromised(
        &world.cfg,
        &snap,
        &world.signals,
        t0,
        &c_free,
    )
    .unwrap();
    assert_eq!(p_bound.packed_prices, p_free.packed_prices);
    assert_eq!(p_bound.sides_mask, p_free.sides_mask);
    assert_eq!(p_bound.effective_spreads_bps, p_free.effective_spreads_bps);

    // Replacing `world.signals` changes `store_id`: cached bindings must NOT read unrelated indices,
    // and `WorldState` falls back safely until `rebind_signals()` is called!
    let old_store_id = world.signal_bindings().store_id();
    world.signals = crate::signals::SignalState::new();
    world.signals.set_clock_unix_ns(now_ns);
    assert_ne!(world.signals.store_id(), old_store_id);
    assert!(!world.signal_bindings().matches_store(&world.signals));
    // Register an unrelated valuation at slot 0 in the new store — must NOT alias to USDC/MON!
    world
        .signals
        .set_valuation("unrelated_key", 999.0, true, t0, Some(now_ns));
    assert_eq!(world.live_token_prices_usd(&snap), vec![Some(1.0), None]);
    // Rebinding restores fast slot binding cleanly.
    world.rebind_signals();
    assert!(world.signal_bindings().matches_store(&world.signals));
    world
        .signals
        .set_valuation("mon_fair_usd", 0.081, true, t0, Some(now_ns));
    assert_eq!(world.live_token_prices_usd(&snap), vec![Some(1.0), Some(0.081)]);
}

#[test]
fn signal_aliases_enforce_immutable_ownership_and_stale_copied_bindings_expire() {
    let mut cfg = base_config();
    cfg.taker.pairs = vec![TakerPairConfig {
        token_in: "USDC".into(),
        token_out: "WMON".into(),
        monte_market_rate_key: Some("usdc_wmon_rate".into()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        monte_strategy_id: None,
        invert_rate: false,
        taker_volume_buffer: None,
        min_trade_usd: Some(10.0),
        max_trade_usd: Some(500.0),
    }];
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let ttl = Duration::from_secs(1);
    let mut w = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mon_addr = parse_address(&w.cfg.monte.tokens[1].address).unwrap();

    // 1. Conflicting valuation alias cannot overwrite an existing canonical key, so invalidating
    //    the canonical key always reaches the pre-resolved pricing slot.
    w.signals
        .set_valuation("mon_fair_usd", 1.25, true, t0, Some(now_ns));
    let other_val = w.signals.register_valuation_slot("other_val");
    assert!(
        w.signals
            .register_valuation_alias("mon_fair_usd", other_val)
            .is_err(),
        "re-binding an already-owned valuation key to a different slot must fail"
    );
    // Out-of-bounds slot is also rejected.
    assert!(
        w.signals
            .register_valuation_alias("oob_val", crate::signals::ValSlot(999))
            .is_err()
    );
    // Non-conflicting new alias + idempotent repeat succeed and share the exact same slot.
    let mon_slot = w.signals.valuation_slot("mon_fair_usd").unwrap();
    w.signals
        .register_valuation_alias("mon_alias", mon_slot)
        .unwrap();
    w.signals
        .register_valuation_alias("mon_alias", mon_slot)
        .unwrap();
    w.signals
        .set_valuation("mon_alias", 2.0, true, t0, Some(now_ns));
    assert_eq!(
        w.signals.get_valuation_scoped(None, "mon_fair_usd", t0, ttl),
        Some(2.0)
    );
    w.signals
        .set_valuation("mon_fair_usd", 0.0, false, t0, Some(now_ns));
    let b = w.signal_bindings();
    assert_eq!(
        b.resolve_token_binding(b.token_binding(&mon_addr).unwrap(), &w.signals, t0, ttl),
        None,
        "invalidation through configured key must reach the pricing slot"
    );

    // 2. Same immutable-ownership guarantee for market-rate and auxiliary aliases.
    w.signals
        .set_market_rate("usdc_wmon_rate", 2.0, true, t0, Some(now_ns));
    assert_eq!(w.resolve_pair_market_rate_idx(0), Some(2.0));
    let other_rate = w.signals.register_rate_slot("other_rate");
    assert!(
        w.signals
            .register_rate_alias("usdc_wmon_rate", other_rate)
            .is_err()
    );
    assert!(
        w.signals
            .register_rate_alias("oob_rate", crate::signals::RateSlot(999))
            .is_err()
    );
    w.signals
        .set_market_rate("usdc_wmon_rate", 0.0, false, t0, Some(now_ns));
    assert_eq!(w.resolve_pair_market_rate_idx(0), None);

    let aux_a = w.signals.register_aux_slot("aux_a");
    let aux_b = w.signals.register_aux_slot("aux_b");
    assert!(w.signals.register_aux_alias("aux_a", aux_b).is_err());
    assert!(
        w.signals
            .register_aux_alias("oob_aux", crate::signals::AuxSlot(999))
            .is_err()
    );
    w.signals.register_aux_alias("aux_a_alias", aux_a).unwrap();
    w.signals.register_aux_alias("aux_a_alias", aux_a).unwrap();

    // 3. Copied TokenSignalBinding & PairRateBinding handles expire when world.signals is replaced
    //    and rebind_signals() is called (never aliasing an unrelated slot of the new store).
    let cached_tok = *w.signal_bindings().token_binding(&mon_addr).unwrap();
    let cached_pair = *w.signal_bindings().pair_binding(0).unwrap();
    w.signals = crate::signals::SignalState::new();
    w.signals.set_clock_unix_ns(now_ns);
    w.signals
        .set_valuation("unrelated_val", 99.0, true, t0, Some(now_ns));
    w.signals
        .set_market_rate("unrelated_rate", 77.0, true, t0, Some(now_ns));
    w.rebind_signals();
    let nb = w.signal_bindings();
    assert_eq!(
        nb.resolve_token_binding(nb.token_binding(&mon_addr).unwrap(), &w.signals, t0, ttl),
        None
    );
    assert_eq!(
        nb.resolve_token_binding(&cached_tok, &w.signals, t0, ttl),
        None,
        "copied token binding from old store must not read unrelated slot"
    );
    assert_eq!(
        nb.resolve_pair_binding(&cached_pair, &w.signals, t0, ttl),
        None,
        "copied pair binding from old store must not read unrelated slot"
    );
}

// =============================================================================
// 35. MooseDepthUpdated preserves routes + simulation_block monotonicity
// =============================================================================

#[test]
fn moose_depth_updated_preserves_routes_and_simulation_block_monotonicity() {
    use crate::moose::{MooseRoute, MooseRouteHop, MooseRoutePool};
    use carlo_core::taker::MooseCurveRaw;

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let pair = ([0x01; 20], [0x02; 20]);
    let pool_a = [0xa1; 20];
    let pool_b = [0xb2; 20];
    let pool_c = [0xc3; 20];
    let dummy_curve = MooseCurveRaw {
        input_scale: 1_000_000.0,
        output_scale: Some(1_000_000_000_000_000_000.0),
        r0_wad: 1_000_000_000_000_000_000.0,
        r1_wad: -1_000_000.0,
        r2_wad: 0.0,
        max_input_raw: 5_000_000_000,
    };
    let lane = MooseLaneDepth {
        max_input_raw: 5_000_000_000,
        start_offset_wad: 0,
        slope_wad_per_input: 100_000,
        quad_wad_per_input2: 0,
    };
    let routes_v1 = vec![MooseRoute {
        curve: dummy_curve.clone(),
        hops: vec![
            MooseRouteHop {
                token_in: None,
                token_out: None,
                pools: vec![MooseRoutePool {
                    pool: pool_a,
                    curve: dummy_curve.clone(),
                    dex: None,
                    input_target: None,
                }],
            },
            MooseRouteHop {
                token_in: None,
                token_out: None,
                pools: vec![MooseRoutePool {
                    pool: pool_b,
                    curve: dummy_curve.clone(),
                    dex: None,
                    input_target: None,
                }],
            },
        ],
    }];

    let cur_epoch = core.world.chain.chain_epoch();
    let depth_v1 = Arc::new(crate::moose::MooseDepthSnapshot {
        lanes: vec![lane.clone()],
        routes: routes_v1,
        simulation_block: 42_100,
        est_tx_gas: 250_000,
        est_execution_gas: 180_000,
        stream: None,
    });
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: cur_epoch,
            depth: Arc::clone(&depth_v1),
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    let cached = core
        .world
        .moose_depths
        .get(&pair)
        .expect("MooseDepthUpdated must populate world.moose_depths");
    assert_eq!(cached.epoch, cur_epoch);
    assert_eq!(cached.depth.simulation_block, 42_100);
    assert_eq!(cached.depth.routes.len(), 1);
    assert!(Arc::ptr_eq(&cached.depth, &depth_v1), "Core must share Arc without deep cloning");
    let addrs: Vec<[u8; 20]> = cached.pool_addresses().collect();
    assert_eq!(addrs, vec![pool_a, pool_b]);

    // Newer-block MooseDepthUpdated advances routes & simulation_block.
    let routes_v2 = vec![MooseRoute {
        curve: dummy_curve.clone(),
        hops: vec![MooseRouteHop {
            token_in: None,
            token_out: None,
            pools: vec![MooseRoutePool {
                pool: pool_c,
                curve: dummy_curve,
                dex: None,
                input_target: None,
            }],
        }],
    }];
    let depth_v2 = Arc::new(crate::moose::MooseDepthSnapshot {
        lanes: vec![lane],
        routes: routes_v2,
        simulation_block: 42_105,
        est_tx_gas: 260_000,
        est_execution_gas: 190_000,
        stream: None,
    });
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: cur_epoch,
            depth: Arc::clone(&depth_v2),
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let cached2 = core.world.moose_depths.get(&pair).unwrap();
    assert_eq!(cached2.depth.simulation_block, 42_105);
    assert_eq!(cached2.pool_addresses().collect::<Vec<_>>(), vec![pool_c]);
    assert!(Arc::ptr_eq(&cached2.depth, &depth_v2));

    // Delayed older-block MooseDepthUpdated from the SAME epoch must NOT regress the cache.
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: cur_epoch,
            depth: Arc::clone(&depth_v1),
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let after_stale = core.world.moose_depths.get(&pair).unwrap();
    assert_eq!(after_stale.depth.simulation_block, 42_105);
    assert_eq!(after_stale.updated_at, t0 + Duration::from_millis(10));

    // Unversioned (simulation_block == 0) update in the same epoch must NOT clobber block-stamped entry.
    let unversioned = Arc::new(crate::moose::MooseDepthSnapshot {
        lanes: depth_v1.lanes.clone(),
        routes: vec![],
        simulation_block: 0,
        est_tx_gas: 250_000,
        est_execution_gas: 180_000,
        stream: None,
    });
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: cur_epoch,
            depth: unversioned,
        },
        t0 + Duration::from_millis(25),
        now_ns + 25_000_000,
    );
    assert_eq!(
        core.world.moose_depths.get(&pair).unwrap().depth.simulation_block,
        42_105
    );

    // After an epoch bump (reorg/rollback), a lower-block snapshot from the NEW epoch IS accepted.
    let new_epoch = core.world.chain.bump_epoch();
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: new_epoch,
            depth: Arc::clone(&depth_v1),
        },
        t0 + Duration::from_millis(30),
        now_ns + 30_000_000,
    );
    let after_reorg = core.world.moose_depths.get(&pair).unwrap();
    assert_eq!(after_reorg.epoch, new_epoch);
    assert_eq!(after_reorg.depth.simulation_block, 42_100);
}

// =============================================================================
// 36. EventSender custom-event priority helpers preserve FIFO with ChainEvent
// =============================================================================

#[test]
fn event_sender_priority_custom_helpers_preserve_fifo_with_chain_and_beat_normal_burst() {
    let (tx, mut rx) = crate::runtime::event_channel(64);
    let t0 = Instant::now();

    assert!(tx.try_send_custom(100u32));
    assert!(tx.send_custom(101u32));
    assert!(tx.try_send_high(Event::Chain {
        event: ChainEvent::BlockStart(head_id(200, 0x20, 0x19, t0)),
        from_fallback: false,
    }));
    assert!(tx.try_send_custom_high(1u32));
    assert!(tx.send_custom_high(2u32));

    // High-priority lane drains first in strict FIFO order (BlockStart -> custom 1 -> custom 2).
    assert!(matches!(
        rx.try_recv().unwrap(),
        Event::Chain {
            event: ChainEvent::BlockStart(h),
            ..
        } if h.block_number == 200
    ));
    match rx.try_recv().unwrap() {
        Event::Custom(p) => assert_eq!(*p.downcast::<u32>().unwrap(), 1),
        _ => panic!("expected high custom 1"),
    }
    match rx.try_recv().unwrap() {
        Event::Custom(p) => assert_eq!(*p.downcast::<u32>().unwrap(), 2),
        _ => panic!("expected high custom 2"),
    }

    // Normal-priority custom events drain afterward in FIFO order.
    match rx.try_recv().unwrap() {
        Event::Custom(p) => assert_eq!(*p.downcast::<u32>().unwrap(), 100),
        _ => panic!("expected normal custom 100"),
    }
    match rx.try_recv().unwrap() {
        Event::Custom(p) => assert_eq!(*p.downcast::<u32>().unwrap(), 101),
        _ => panic!("expected normal custom 101"),
    }

    // Recoverable *_result helpers return the payload intact when full or disconnected.
    let (tiny_tx, tiny_rx) = crate::runtime::event_channel(64);
    for i in 0..256u32 {
        assert_eq!(tiny_tx.try_send_custom_high_result(i), Ok(()));
    }
    assert_eq!(
        tiny_tx.try_send_custom_high_result(999u32),
        Err(crate::runtime::CustomSendError::Full(999u32))
    );
    for i in 0..64u32 {
        assert_eq!(tiny_tx.try_send_custom_result(i), Ok(()));
    }
    assert_eq!(
        tiny_tx.try_send_custom_result(888u32),
        Err(crate::runtime::CustomSendError::Full(888u32))
    );
    drop(tiny_rx);
    assert_eq!(
        tiny_tx.try_send_custom_high_result(11u32),
        Err(crate::runtime::CustomSendError::Disconnected(11u32))
    );
    assert_eq!(
        tiny_tx.try_send_custom_result(12u32),
        Err(crate::runtime::CustomSendError::Disconnected(12u32))
    );
}

// =============================================================================
// 37. Speculative on_tx_observed preserves feed order; third-party skips state;
//     on_tx_included stays reconciled; tracked pre-proposal receipts charge gas
//     exactly once; header-only receipt gas matches final RPC telemetry; and
//     rotated-sender restored publications still retire on same-nonce inclusion
// =============================================================================

#[test]
fn tx_observed_separates_speculative_feed_order_from_reconciled_tx_included() {
    struct RecordingStrategy {
        observed: Vec<ChainTxInclusion>,
        included: Vec<ChainTxInclusion>,
    }
    impl Strategy for RecordingStrategy {
        fn name(&self) -> &'static str {
            "recording-tx-strategy"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _actions: &mut ActionBuf) {}
        fn on_tx_observed(&mut self, inc: &ChainTxInclusion, _observed_at: Instant) {
            self.observed.push(inc.clone());
        }
        fn on_tx_included(&mut self, inc: &ChainTxInclusion, _observed_at: Instant) {
            self.included.push(inc.clone());
        }
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let tracked_sender = addrs[0];
    let external_sender = [0xef; 20];
    let target_contract = [0xab; 20];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(
        world,
        RecordingStrategy {
            observed: Vec::new(),
            included: Vec::new(),
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // 1. Pre-proposal tracked tx (tx_index 0) and third-party tx (tx_index 1) arrive for unseen
    //    proposal 0x20. `on_tx_observed` MUST see [0, 1] immediately in feed order; third-party tx
    //    MUST NOT pollute ProposalTree or buffered_inclusions; `on_tx_included` waits for Block 0x20.
    let tracked_inc = ChainTxInclusion {
        tx_hash: [0x33; 32],
        sender: tracked_sender,
        nonce: 4,
        status: true,
        block_number: 101,
        proposal_id: Some([0x20; 32]),
        tx_index: Some(0),
        gas_used: 90_000,
        effective_gas_price: 50_000_000_000,
        gas_limit: Some(150_000),
        ..Default::default()
    };
    let external_inc = ChainTxInclusion {
        tx_hash: [0x11; 32],
        sender: external_sender,
        nonce: 99,
        status: true,
        block_number: 101,
        proposal_id: Some([0x20; 32]),
        tx_index: Some(1),
        gas_used: 85_000,
        effective_gas_price: 55_000_000_000,
        gas_limit: Some(200_000),
        metadata: Some(Arc::new(carlo_core::chain_feed::ChainTxMetadata {
            to: Some(target_contract),
            max_fee_per_gas: Some(60_000_000_000),
            max_priority_fee_per_gas: Some(5_000_000_000),
            value_wei: Some(0),
            input: Some(vec![0x12, 0x34, 0x56, 0x78]),
        })),
        ..Default::default()
    };
    let bal_before = core
        .world
        .senders
        .as_ref()
        .unwrap()
        .balance_of(tracked_sender)
        .unwrap();
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(tracked_inc.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(1),
        now_ns + 1_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(external_inc.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    assert_eq!(core.strategy.observed.len(), 2);
    assert_eq!(core.strategy.observed[0].tx_index, Some(0));
    assert_eq!(core.strategy.observed[1], external_inc);
    assert!(core.strategy.included.is_empty());
    assert!(
        !core
            .world
            .chain
            .active()
            .unwrap()
            .senders
            .contains_key(&external_sender),
        "third-party sender must never be inserted into ProposalTree"
    );
    assert_eq!(core.buffered_inclusions_len(), 1);

    // 2. Both rejected IDs must suppress late receipts even when they share a block hash.
    for id in [0x21, 0x22] {
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::ProposalRejected {
                    block_number: 101,
                    block_hash: [0x23; 32],
                    proposal_id: Some([id; 32]),
                    reason: "timeout".to_owned(),
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(3),
            now_ns + 3_000_000,
        );
    }
    for (id, inc) in [(0x21, external_inc), (0x22, tracked_inc)] {
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: [id; 32],
                    proposal_id: Some([id; 32]),
                    ..inc
                }),
                from_fallback: false,
            },
            t0 + Duration::from_millis(4),
            now_ns + 4_000_000,
        );
    }
    assert_eq!(core.strategy.observed.len(), 2);
    assert_eq!(core.buffered_inclusions_len(), 1);

    // 3. Activating proposal 0x20 replays the buffered tracked receipt BEFORE the zero-cost
    //    fallback: nonce advances 4 -> 5, EXACT gas_limit * effective_gas_price is deducted, and
    //    `on_tx_observed` is NOT double-fired!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x20, 0x10, t0 + Duration::from_millis(5)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert_eq!(core.strategy.observed.len(), 2, "replay must not double-fire on_tx_observed");
    assert_eq!(core.strategy.included.len(), 1);
    assert_eq!(core.strategy.included[0].tx_hash, [0x33; 32]);
    let bal_after = core
        .world
        .senders
        .as_ref()
        .unwrap()
        .balance_of(tracked_sender)
        .unwrap();
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    assert_eq!(
        bal_before - bal_after,
        150_000u128 * 50_000_000_000u128,
        "pre-proposal tracked receipt must deduct exact billed_gas() * effective_gas_price"
    );
}

#[test]
fn header_only_receipt_booked_gas_matches_rpc_telemetry_and_rotated_sender_retires_same_nonce() {
    use std::sync::Mutex;

    struct CaptureGasTelemetry(Arc<Mutex<Vec<(u8, u64, u128)>>>);
    impl crate::telemetry::TelemetrySink for CaptureGasTelemetry {
        fn name(&self) -> &'static str {
            "capture-gas"
        }
        fn on_block(&self, _: u64, _: u128, _: &DecodedPoolSnapshot, _: bool) {}
        fn on_maker_price_push(&self, _: &str, _: u64, _: u128, _: u128, _: u64, _: bool) {}
        fn on_maker_tx_outcome(&self, lane: u8, _: bool, gas_used: u64, eff_price: u128) {
            self.0.lock().unwrap().push((lane, gas_used, eff_price));
        }
        fn on_taker_attempt(&self, _: &str, _: &str, _: f64, _: f64, _: f64, _: bool) {}
        fn on_taker_outcome(&self, _: &str, _: bool, _: u64, _: u128) {}
        fn on_sender_balances(&self, _: &[carlo_core::execution::SenderStatusMetric]) {}
        fn on_capital_cycle(&self, _: &str, _: usize, _: bool) {}
        fn on_shadow_swap_probe(&self, _: &str, _: f64, _: f64, _: bool) {}
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 10, 100);
    let sender = addrs[0];
    let rotated_sender = [0xdd; 20];
    let captured = Arc::new(Mutex::new(Vec::new()));
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world.telemetry = Arc::new(CaptureGasTelemetry(Arc::clone(&captured)));
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Restore a Maker publication belonging to a rotated-out sender (absent from SenderPool).
    core.restore_in_flight(vec![crate::world::InFlightTx {
        dispatch_id: 90,
        client_tag: 0,
        kind: carlo_core::execution::TxKind::MakerPrices,
        sender: rotated_sender,
        nonce: 7,
        tx_hash: Some([0xaa; 32]),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
        is_fastlane: false,
        publication_lane: Some(crate::tracker::LANE_PRICES),
        publication_seq: Some(2),
        publication_lane_seq: None,
        publication_registry_generation: Some(1),
        publication_valid_until_block: Some(105),
        publication_sides_mask: Some(0x3),
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: false,
        early_booking: None,
        cancel: None,
    }])
    .unwrap();
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    assert_eq!(
        core.world.publications.pending_prices.len(),
        1,
        "restored publication seq 2 must remain pending after snapshot seq 1"
    );

    // Another hash 0xbb consumes (rotated_sender, nonce 7) -> MUST retire restored hash 0xaa!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xbb; 32],
                sender: rotated_sender,
                nonce: 7,
                status: true,
                block_number: 100,
                proposal_id: Some([0x10; 32]),
                gas_used: 21_000,
                effective_gas_price: 50_000_000_000,
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(1),
        now_ns + 1_000_000,
    );
    assert!(core.world.in_flight.is_empty(), "rotated-sender restored tx must retire on same-nonce inclusion");
    assert!(core.world.publications.pending_prices.is_empty());

    // Now test header-only receipt with gas_limit=150_000 followed by RPC receipt (gas_limit=None, gas_used=95_000).
    let tx_hash = [0xcc; 32];
    core.world.in_flight.insert(crate::world::InFlightTx {
        dispatch_id: 91,
        client_tag: 0,
        kind: carlo_core::execution::TxKind::MakerPrices,
        sender,
        nonce: 10,
        tx_hash: Some(tx_hash),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
        is_fastlane: false,
        publication_lane: Some(crate::tracker::LANE_PRICES),
        publication_seq: Some(2),
        publication_lane_seq: None,
        publication_registry_generation: Some(1),
        publication_valid_until_block: Some(105),
        publication_sides_mask: Some(0x3),
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: false,
        early_booking: None,
        cancel: None,
    });
    let bal_before = core.world.senders.as_ref().unwrap().balance_of(sender).unwrap();
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                proposal_id: Some([0x10; 32]),
                gas_used: 95_000,
                gas_limit: Some(150_000),
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash,
            sender,
            nonce: 10,
            inclusion: Some(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let bal_after = core.world.senders.as_ref().unwrap().balance_of(sender).unwrap();
    assert_eq!(bal_before - bal_after, 150_000u128 * 50_000_000_000u128);
    let outcomes = captured.lock().unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(
        outcomes[0].1, 150_000,
        "final RPC receipt telemetry must match gas_limit booked at header-only TxIncluded"
    );
    // Keep Event / ChainEvent / ChainTxInclusion compact by boxing ChainTxMetadata.
    assert!(
        std::mem::size_of::<ChainTxInclusion>() <= 192,
        "ChainTxInclusion grew unexpectedly: {}",
        std::mem::size_of::<ChainTxInclusion>()
    );
    assert!(
        std::mem::size_of::<Event>() <= 288,
        "Event grew unexpectedly: {}",
        std::mem::size_of::<Event>()
    );
}

// =============================================================================
// 38. Branch-aware early receipt bookings, stale RPC rejection, sibling gas
//     accounting, finalization replay, duplicate header idempotency, and stale
//     Moose quote/epoch enforcement
// =============================================================================

#[test]
fn branch_switch_invalidates_early_booking_and_blocks_stale_rpc_receipts() {
    struct CaptureIncluded(Vec<[u8; 32]>);
    impl Strategy for CaptureIncluded {
        fn name(&self) -> &'static str {
            "capture-included"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _actions: &mut ActionBuf) {}
        fn on_tx_included(&mut self, inc: &ChainTxInclusion, _observed_at: Instant) {
            self.0.push(inc.tx_hash);
        }
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, CaptureIncluded(Vec::new()));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    let bal_init = core.world.senders.as_ref().unwrap().balance_of(sender).unwrap();
    let tx_hash = [0xaa; 32];
    core.world.in_flight.insert(crate::world::InFlightTx {
        dispatch_id: 1,
        client_tag: 0,
        kind: carlo_core::execution::TxKind::MakerPrices,
        sender,
        nonce: 4,
        tx_hash: Some(tx_hash),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
        is_fastlane: false,
        publication_lane: Some(crate::tracker::LANE_PRICES),
        publication_seq: Some(2),
        publication_lane_seq: None,
        publication_registry_generation: Some(1),
        publication_valid_until_block: Some(105),
        publication_sides_mask: Some(0x3),
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: false,
        early_booking: None,
        cancel: None,
    });

    // Block 101A + header-only receipt on A (nonce 4 -> 5, gas 150k * 50 gwei = 0.0075 MON).
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                gas_used: 95_000,
                gas_limit: Some(150_000),
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    assert_eq!(
        bal_init - core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(),
        150_000u128 * 50_000_000_000u128
    );

    // Switch to sibling 101B -> rolls sender back to (4, 100 MON) AND invalidates A's booking & poll!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xbb, 0x10, t0 + Duration::from_millis(5)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
    assert_eq!(core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(), bal_init);
    assert!(core.world.in_flight.get_by_hash(tx_hash).unwrap().early_booking.is_none());

    // Delayed positive RPC receipt from A MUST be ignored!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash,
            sender,
            nonce: 4,
            inclusion: Some(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_millis(6),
        now_ns + 6_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
    assert_eq!(core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(), bal_init);
    assert!(core.world.in_flight.get_by_hash(tx_hash).is_some());

    // Full receipt for the same hash on sibling B MUST advance nonce 4->5, charge gas, and fire on_tx_included!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xbb; 32]),
                gas_used: 95_000,
                gas_limit: Some(150_000),
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    assert_eq!(
        bal_init - core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(),
        150_000u128 * 50_000_000_000u128
    );
    assert!(core.world.in_flight.is_empty());
    assert_eq!(core.strategy.0.len(), 2);

    // Late RPC receipt arriving AFTER full logs already retired the dispatch MUST be dropped!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash,
            sender,
            nonce: 4,
            inclusion: Some(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_millis(12),
        now_ns + 12_000_000,
    );
    assert_eq!(core.strategy.0.len(), 2);
}

#[test]
fn preproposal_receipt_debits_once_on_sibling_replacement_and_finalization_replays_buffered() {
    struct CaptureIncluded(Vec<[u8; 32]>);
    impl Strategy for CaptureIncluded {
        fn name(&self) -> &'static str {
            "capture-inc"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _actions: &mut ActionBuf) {}
        fn on_tx_included(&mut self, inc: &ChainTxInclusion, _observed_at: Instant) {
            self.0.push(inc.tx_hash);
        }
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 4, 100);
    let sender = addrs[0];
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, CaptureIncluded(Vec::new()));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    let bal_init = core.world.senders.as_ref().unwrap().balance_of(sender).unwrap();

    // Activate 101A first.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xaa, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );

    // Pre-proposal receipt for sibling 101B arrives before Block 101B.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xbb; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xbb; 32]),
                gas_used: 90_000,
                gas_limit: Some(150_000),
                effective_gas_price: 50_000_000_000,
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    // Block 101B replaces 101A (reorg_detected = true) -> MUST debit exact 150k * 50 gwei once!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0xbb, 0x10, t0 + Duration::from_millis(4)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(4),
        now_ns + 4_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    assert_eq!(
        bal_init - core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(),
        150_000u128 * 50_000_000_000u128
    );
    assert_eq!(core.strategy.0, vec![[0xbb; 32]]);

    // Now test BlockFinalized switching back to 101A while 101A has a buffered receipt!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xaa; 32],
                sender,
                nonce: 4,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                gas_used: 80_000,
                gas_limit: Some(120_000),
                effective_gas_price: 50_000_000_000,
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(6),
        now_ns + 6_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockFinalized {
                block_number: 101,
                block_hash: [0xaa; 32],
                proposal_id: Some([0xaa; 32]),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(8),
        now_ns + 8_000_000,
    );
    assert_eq!(core.buffered_inclusions_len(), 0);
    assert_eq!(core.strategy.0, vec![[0xbb; 32], [0xaa; 32]]);
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);
    assert_eq!(
        bal_init - core.world.senders.as_ref().unwrap().balance_of(sender).unwrap(),
        120_000u128 * 50_000_000_000u128
    );
}

#[test]
fn duplicate_header_is_idempotent_and_rpc_missing_price_preserves_booked_fee() {
    use std::sync::Mutex;

    struct CaptureOutcome(Arc<Mutex<Vec<(u8, u64, u128)>>>);
    impl crate::telemetry::TelemetrySink for CaptureOutcome {
        fn name(&self) -> &'static str {
            "capture-outcome"
        }
        fn on_block(&self, _: u64, _: u128, _: &DecodedPoolSnapshot, _: bool) {}
        fn on_maker_price_push(&self, _: &str, _: u64, _: u128, _: u128, _: u64, _: bool) {}
        fn on_maker_tx_outcome(&self, lane: u8, _: bool, gas: u64, price: u128) {
            self.0.lock().unwrap().push((lane, gas, price));
        }
        fn on_taker_attempt(&self, _: &str, _: &str, _: f64, _: f64, _: f64, _: bool) {}
        fn on_taker_outcome(&self, _: &str, _: bool, _: u64, _: u128) {}
        fn on_sender_balances(&self, _: &[carlo_core::execution::SenderStatusMetric]) {}
        fn on_capital_cycle(&self, _: &str, _: usize, _: bool) {}
        fn on_shadow_swap_probe(&self, _: &str, _: f64, _: f64, _: bool) {}
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, addrs) = sender_pool(1, 10, 100);
    let sender = addrs[0];
    let tx_hash = [0xee; 32];
    let captured = Arc::new(Mutex::new(Vec::new()));
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world.telemetry = Arc::new(CaptureOutcome(Arc::clone(&captured)));
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    core.world.in_flight.insert(crate::world::InFlightTx {
        dispatch_id: 1,
        client_tag: 0,
        kind: carlo_core::execution::TxKind::MakerPrices,
        sender,
        nonce: 10,
        tx_hash: Some(tx_hash),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
        is_fastlane: false,
        publication_lane: Some(crate::tracker::LANE_PRICES),
        publication_seq: Some(2),
        publication_lane_seq: None,
        publication_registry_generation: Some(1),
        publication_valid_until_block: Some(105),
        publication_sides_mask: Some(0x3),
        risk_meta: None,
        taker_pair: None,
        receipt_poll_in_flight: false,
        early_booking: None,
        cancel: None,
    });

    // First header books gas_limit=150_000 @ 50 gwei and emits exactly one CheckReceipt.
    let c1 = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                proposal_id: Some([0x10; 32]),
                gas_used: 95_000,
                gas_limit: Some(150_000),
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(1),
        now_ns + 1_000_000,
    );
    assert_eq!(c1.iter().filter(|c| matches!(c, Command::CheckReceipt { .. })).count(), 1);

    // Duplicate header omitting gas_limit MUST NOT overwrite booked fee or emit another CheckReceipt.
    let c2 = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                proposal_id: Some([0x10; 32]),
                gas_used: 95_000,
                gas_limit: None,
                effective_gas_price: 10_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    assert_eq!(c2.iter().filter(|c| matches!(c, Command::CheckReceipt { .. })).count(), 0);

    // RPC receipt omitting effectiveGasPrice (0) MUST still report 150_000 @ 50 gwei.
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash,
            sender,
            nonce: 10,
            inclusion: Some(ChainTxInclusion {
                tx_hash,
                sender,
                nonce: 10,
                status: true,
                block_number: 100,
                gas_used: 95_000,
                effective_gas_price: 0,
                logs: vec![lane1_log(core.world.prop_amm)],
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    let outcomes = captured.lock().unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].1, 150_000);
    assert_eq!(outcomes[0].2, 50_000_000_000);
}

#[test]
fn collapsed_depth_blocks_execution_and_old_epoch_depth_expires() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let now_ms = now_ns / 1_000_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (world, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Newer depth snapshot at block 101 arrives with collapsed capacity (1 USDC < 25 USDC min).
    let collapsed = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        1_000_000,
        101,
        [0x11; 32],
        now_ms + 2,
        1_700_000_200,
        0xbb,
        vec![MooseLaneDepth {
            max_input_raw: 1_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![crate::moose::MooseGasBand {
            max_input_raw: 1_000_000,
            gas_limit: 600_000,
        }],
    );
    let cmds = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: collapsed,
        },
        t0 + Duration::from_millis(2),
        now_ns + 2_000_000,
    );
    assert!(
        !cmds.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "collapsed capacity below min_trade_usd must block TakerSwap submission"
    );

    // After epoch bump, old-epoch depth must become ineligible for fresh_moose_depth().
    assert!(core.world.fresh_moose_depth(pair_key).is_some());
    core.world.chain.bump_epoch();
    assert!(
        core.world.fresh_moose_depth(pair_key).is_none(),
        "depth from superseded epoch must not be eligible for sizing"
    );
}

// =============================================================================
// 39. Multi-pair synchronous selection, pricer tier/bid funding, wake cadence,
//     send_wake(), and same-turn ActionBuf lifecycle hooks
// =============================================================================

#[test]
fn multi_pair_taker_selection_lifecycle_actions_and_wake_cadence() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;

    // 1. Configurable in_flight_tick_ms and send_wake() work cleanly.
    let mut cfg = base_config();
    cfg.runtime.idle_tick_ms = 250;
    cfg.runtime.in_flight_tick_ms = 75;
    cfg.taker.bundle_fresh_prices = false;

    let (tx, mut rx) = crate::runtime::event_channel(64);
    assert!(tx.send_wake());
    assert!(matches!(rx.try_recv().unwrap(), Event::Wake));

    // 2. Same-turn ActionBuf emission from on_action_rejected_with_actions & on_tx_observed_with_actions.
    struct ReactiveStrategy {
        emitted_fallback: bool,
    }
    impl Strategy for ReactiveStrategy {
        fn name(&self) -> &'static str {
            "reactive-strategy"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if matches!(event, Event::TimerTick) && !self.emitted_fallback {
                // Force a rejection by emitting RawTx in ShadowMode::Local.
                out.push(Action::RawTx(crate::protocol::RawTxAction {
                    client_tag: 42,
                    label: "primary",
                    to: [0x11; 20],
                    calldata: vec![0x01],
                    value_wei: 0,
                    gas_limit: 50_000,
                    max_fee_per_gas_wei: 50_000_000_000,
                    priority_fee_wei: 1_000_000_000,
                    max_effective_tip_cap: None,
                    sender_tier: carlo_core::execution::SenderTier::Any,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: Vec::new(),
                    target_block: 101,
                    send_at: None,
                    cancel: None,
                }));
            }
        }
        fn on_action_rejected_with_actions(
            &mut self,
            _world: &WorldState,
            client_tag: u64,
            _reason: carlo_core::execution::ActionRejectReason,
            out: &mut ActionBuf,
        ) {
            if client_tag == 42 && !self.emitted_fallback {
                self.emitted_fallback = true;
                out.push(Action::CustomEffect(Box::new(99u32)));
            }
        }
        fn on_tx_observed_with_actions(
            &mut self,
            _world: &WorldState,
            inc: &ChainTxInclusion,
            _observed_at: Instant,
            out: &mut ActionBuf,
        ) {
            if inc.tx_index == Some(7) {
                out.push(Action::CustomEffect(Box::new(77u32)));
            }
        }
    }

    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, ReactiveStrategy { emitted_fallback: false });
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    assert!(
        cmds.iter().any(|c| matches!(c, Command::Custom(_))),
        "on_action_rejected_with_actions must emit follow-up command in the exact same turn"
    );
    let cmds_obs = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x55; 32],
                sender: [0xef; 20],
                nonce: 1,
                status: true,
                block_number: 100,
                tx_index: Some(7),
                gas_used: 21_000,
                effective_gas_price: 50_000_000_000,
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(1),
        now_ns + 1_000_000,
    );
    assert!(
        cmds_obs.iter().any(|c| matches!(c, Command::Custom(_))),
        "on_tx_observed_with_actions must emit follow-up command in the exact same turn"
    );

    // 3. Configurable in_flight_tick_ms drives EngineCore::next_deadline().
    core.world.in_flight.insert(crate::world::InFlightTx {
        dispatch_id: 1,
        client_tag: 0,
        kind: carlo_core::execution::TxKind::Custom,
        sender: [0xaa; 20],
        nonce: 0,
        tx_hash: Some([0xbb; 32]),
        created_at: t0,
        broadcast_at: Some(t0),
        target_block: 101,
        effective_fee_cap: 50_000_000_000,
        effective_tip_cap: 1_000_000_000,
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
    assert_eq!(
        core.next_deadline(),
        Some(core.world.now + Duration::from_millis(75))
    );

    // Compatible pairs can use separate senders in a single batch.
    let pair_fwd = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (mut w2, fwd_key) = setup_taker_world(cfg.clone(), pair_fwd.clone(), t0, now_ns, 22.0);
    // Give 3 senders so RiskParams + two concurrent TakerSwap legs each have a free EOA.
    let (pool3, _) = sender_pool(3, 0, 100);
    w2.senders = Some(pool3);
    let rev_key = (fwd_key.1, fwd_key.0);
    let mut cfg2 = (*w2.cfg).clone();
    cfg2.taker.pairs.push(TakerPairConfig {
        token_in: "WMON".to_owned(),
        token_out: "USDC".to_owned(),
        monte_market_rate_key: Some("wmon_usdc_rate".to_owned()),
        ..pair_fwd
    });
    w2.cfg = Arc::new(cfg2);
    w2.rebind_signals();
    w2.signals.set_market_rate(
        "wmon_usdc_rate",
        0.055,
        true,
        t0,
        Some(now_ns),
    );
    let rev_depth = crate::world::CachedPairDepth {
        epoch: w2.chain.chain_epoch(),
        depth: make_executable_depth_snapshot(
            rev_key.0,
            rev_key.1,
            100_000_000_000_000_000_000_000, // 100,000 WMON (18 dec)
            100,
            [0x10; 32],
            now_ns / 1_000_000,
            1_700_000_200,
            0xab,
            vec![MooseLaneDepth {
                max_input_raw: 100_000_000_000_000_000_000_000,
                start_offset_wad: 0,
                slope_wad_per_input: 0,
                quad_wad_per_input2: 0,
            }],
            vec![crate::moose::MooseGasBand {
                max_input_raw: 100_000_000_000_000_000_000_000,
                gas_limit: 600_000,
            }],
        ),
        updated_at: t0,
    };
    w2.moose_depths.insert(rev_key, rev_depth);
    let mut core2 = EngineCore::new(w2, StandardStrategy::defaults(&cfg));
    let c1 = core2.step(Event::TimerTick, t0, now_ns);
    let batch = c1
        .iter()
        .find_map(|c| match c {
            Command::SubmitBatch(ds) => Some(ds),
            _ => None,
        })
        .expect("both compatible pairs should submit together");
    assert_eq!(batch.len(), 2);
    assert!(
        batch
            .iter()
            .all(|d| d.kind == carlo_core::execution::TxKind::TakerSwap)
    );
    assert_ne!(batch[0].assignment.address, batch[1].assignment.address);
}

#[test]
fn lifecycle_followups_settle_before_dispatch_and_waves_never_steal_batch_eoas() {
    use carlo_core::execution::{ActionRejectReason, SenderTier, TxRouteIntent};
    use carlo_core::sender_pool::{SenderAccountSnapshot, SenderPool};
    use carlo_core::signer::LocalSigner;

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;

    // 1. Follow-up from on_proposal_rejected_with_actions runs AFTER rollback & epoch bump.
    {
        struct ReorgFollowup;
        impl Strategy for ReorgFollowup {
            fn name(&self) -> &'static str {
                "reorg-followup"
            }
            fn on_event(&mut self, _: &WorldState, _: &Event, _: &mut ActionBuf) {}
            fn on_proposal_rejected_with_actions(
                &mut self,
                _world: &WorldState,
                _block_number: u64,
                _block_hash: [u8; 32],
                _proposal_id: Option<[u8; 32]>,
                out: &mut ActionBuf,
            ) {
                out.push(Action::RawTx(crate::protocol::RawTxAction {
                    client_tag: 700,
                    label: "reorg-recovery",
                    to: [0x22; 20],
                    calldata: vec![0xcd],
                    value_wei: 0,
                    gas_limit: 50_000,
                    max_fee_per_gas_wei: 60_000_000_000,
                    priority_fee_wei: 2_000_000_000,
                    max_effective_tip_cap: None,
                    sender_tier: SenderTier::Any,
                    route: TxRouteIntent::DirectPga,
                    access_list: Vec::new(),
                    target_block: 102,
                    send_at: None,
                    cancel: None,
                }));
            }
        }

        let signer = LocalSigner::from_hex(&format!("0x{:064x}", 0x31u8)).unwrap();
        let addr = signer.address();
        let mut pool = SenderPool::new(vec![signer], 5).unwrap();
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 4,
            pending_nonce: 4,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        });
        let world = WorldState::new(
            Arc::new(base_config()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(world, ReorgFollowup);
        core.seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0x11, 0x10, t0),
                    snapshot: Some(Box::new(two_token_snap(101, 1))),
                    logs: vec![],
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(10),
            now_ns + 10_000_000,
        );
        let pre_epoch = core.world.chain.chain_epoch();
        let cmds = core.step(
            Event::Chain {
                event: ChainEvent::ProposalRejected {
                    block_number: 101,
                    block_hash: [0x11; 32],
                    proposal_id: Some([0x11; 32]),
                    reason: "reorg".to_owned(),
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(20),
            now_ns + 20_000_000,
        );
        let post_epoch = core.world.chain.chain_epoch();
        assert!(post_epoch > pre_epoch);
        let bump_pos = cmds
            .iter()
            .position(|c| matches!(c, Command::BumpEpoch(ep) if *ep == post_epoch))
            .expect("rollback must emit BumpEpoch(post_epoch)");
        let submit_pos = cmds
            .iter()
            .position(|c| matches!(c, Command::SubmitTx(d) if d.client_tag == 700 && d.epoch == post_epoch))
            .expect("reorg follow-up tx must carry post-rollback epoch");
        assert!(
            bump_pos < submit_pos,
            "BumpEpoch must precede reorg follow-up SubmitTx so broadcaster never drops it"
        );
    }

    // 2. Follow-up from on_tx_included_with_actions runs AFTER EOA release (1 EOA + late timeout).
    {
        struct InclusionFollowup {
            sent_first: bool,
        }
        impl Strategy for InclusionFollowup {
            fn name(&self) -> &'static str {
                "inclusion-followup"
            }
            fn on_event(&mut self, _: &WorldState, event: &Event, out: &mut ActionBuf) {
                if matches!(event, Event::TimerTick) && !self.sent_first {
                    self.sent_first = true;
                    out.push(Action::RawTx(crate::protocol::RawTxAction {
                        client_tag: 801,
                        label: "first",
                        to: [0x22; 20],
                        calldata: vec![0x01],
                        value_wei: 0,
                        gas_limit: 50_000,
                        max_fee_per_gas_wei: 60_000_000_000,
                        priority_fee_wei: 2_000_000_000,
                        max_effective_tip_cap: None,
                        sender_tier: SenderTier::Any,
                        route: TxRouteIntent::DirectPga,
                        access_list: Vec::new(),
                        target_block: 101,
                        send_at: None,
                        cancel: None,
                    }));
                }
            }
            fn on_tx_included_with_actions(
                &mut self,
                _: &WorldState,
                inc: &ChainTxInclusion,
                _: Instant,
                out: &mut ActionBuf,
            ) {
                if inc.nonce == 4 || inc.nonce == 5 {
                    out.push(Action::RawTx(crate::protocol::RawTxAction {
                        client_tag: 802 + inc.nonce,
                        label: "after-inclusion",
                        to: [0x22; 20],
                        calldata: vec![0x02],
                        value_wei: 0,
                        gas_limit: 50_000,
                        max_fee_per_gas_wei: 60_000_000_000,
                        priority_fee_wei: 2_000_000_000,
                        max_effective_tip_cap: None,
                        sender_tier: SenderTier::Any,
                        route: TxRouteIntent::DirectPga,
                        access_list: Vec::new(),
                        target_block: 102,
                        send_at: None,
                        cancel: None,
                    }));
                }
            }
        }

        let signer = LocalSigner::from_hex(&format!("0x{:064x}", 0x32u8)).unwrap();
        let addr = signer.address();
        let mut pool = SenderPool::new(vec![signer], 5).unwrap();
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 4,
            pending_nonce: 4,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        });
        let world = WorldState::new(
            Arc::new(base_config()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(world, InclusionFollowup { sent_first: false });
        core.seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let d1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(d.as_ref().clone()),
                _ => None,
            })
            .expect("first tx on single EOA");
        assert_eq!(d1.assignment.nonce, 4);

        // Normal inclusion of nonce 4 frees single EOA -> follow-up gets nonce 5 and stays uncancelled!
        let c2 = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: [0xaa; 32],
                    sender: addr,
                    nonce: 4,
                    status: true,
                    block_number: 100,
                    proposal_id: Some([0x10; 32]),
                    gas_used: 40_000,
                    gas_limit: Some(50_000),
                    effective_gas_price: 52_000_000_000,
                    logs: vec![],
                    tx_index: Some(0),
                    metadata: None,
                }),
                from_fallback: false,
            },
            t0 + Duration::from_millis(5),
            now_ns + 5_000_000,
        );
        let d2 = c2
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.client_tag == 806 => Some(d.as_ref().clone()),
                _ => None,
            })
            .expect("inclusion follow-up must succeed on the newly freed single EOA");
        assert_eq!(d2.assignment.nonce, 5);
        assert!(
            !d2.cancel.as_ref().unwrap().load(Ordering::Acquire),
            "follow-up tx must NOT be cancelled"
        );
        assert!(matches!(d2.label, std::borrow::Cow::Borrowed("after-inclusion")));

        // Late-landing timed-out tx (not in in_flight): simulate eviction of d2, then late inclusion
        // of nonce 5 -> follow-up gets nonce 6 and stays uncancelled!
        let _ = core.world.in_flight.remove_by_id(d2.dispatch_id);
        let c3 = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: [0xbb; 32],
                    sender: addr,
                    nonce: 5,
                    status: true,
                    block_number: 100,
                    proposal_id: Some([0x10; 32]),
                    gas_used: 40_000,
                    gas_limit: Some(50_000),
                    effective_gas_price: 52_000_000_000,
                    logs: vec![],
                    tx_index: Some(1),
                    metadata: None,
                }),
                from_fallback: false,
            },
            t0 + Duration::from_millis(10),
            now_ns + 10_000_000,
        );
        let d3 = c3
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.client_tag == 807 => Some(d.as_ref().clone()),
                _ => None,
            })
            .expect("late-timeout inclusion follow-up must emit on fresh nonce");
        assert_eq!(d3.assignment.nonce, 6);
        assert!(
            !d3.cancel.as_ref().unwrap().load(Ordering::Acquire),
            "late-timeout inclusion follow-up must NOT be cancelled"
        );
    }

    // 3, 4, 5. Mid-batch follow-up does NOT jump ahead of later leg; multi-wave rejection
    //          follow-ups execute cleanly; Taker SenderUnavailable triggers rejection hook!
    {
        struct WaveAndBatchStrategy {
            fired: bool,
        }
        impl Strategy for WaveAndBatchStrategy {
            fn name(&self) -> &'static str {
                "wave-and-batch"
            }
            fn on_event(&mut self, _: &WorldState, event: &Event, out: &mut ActionBuf) {
                if matches!(event, Event::TimerTick) && !self.fired {
                    self.fired = true;
                    // Primary batch: Leg 1 (tag 101) rejects via TipCapExceeded,
                    // Leg 2 (tag 102) MUST acquire the single available EOA before Leg 1's follow-up!
                    out.push(Action::RawTx(crate::protocol::RawTxAction {
                        client_tag: 101,
                        label: "leg1-bad-tip",
                        to: [0x22; 20],
                        calldata: vec![0x01],
                        value_wei: 0,
                        gas_limit: 50_000,
                        max_fee_per_gas_wei: 60_000_000_000,
                        priority_fee_wei: 5_000_000_000,
                        max_effective_tip_cap: Some(1_000_000_000),
                        sender_tier: SenderTier::Any,
                        route: TxRouteIntent::DirectPga,
                        access_list: Vec::new(),
                        target_block: 102,
                        send_at: None,
                        cancel: None,
                    }));
                    out.push(Action::RawTx(crate::protocol::RawTxAction {
                        client_tag: 102,
                        label: "leg2-primary",
                        to: [0x22; 20],
                        calldata: vec![0x02],
                        value_wei: 0,
                        gas_limit: 50_000,
                        max_fee_per_gas_wei: 60_000_000_000,
                        priority_fee_wei: 2_000_000_000,
                        max_effective_tip_cap: None,
                        sender_tier: SenderTier::Any,
                        route: TxRouteIntent::DirectPga,
                        access_list: Vec::new(),
                        target_block: 102,
                        send_at: None,
                        cancel: None,
                    }));
                }
            }
            fn on_action_rejected_with_actions(
                &mut self,
                _: &WorldState,
                client_tag: u64,
                reason: ActionRejectReason,
                out: &mut ActionBuf,
            ) {
                if client_tag == 101 && reason == ActionRejectReason::TipCapExceeded {
                    // Wave 1 follow-up: tries ExecuteTaker with NO available EOA -> SenderUnavailable!
                    out.push(Action::ExecuteTaker(Box::new(
                        crate::protocol::TakerAction {
                            client_tag: 201,
                            pair_label: "USDC/WMON".to_owned(),
                            pair_key: ([0x01; 20], [0x02; 20]),
                            tokens_touched: vec![[0x01; 20], [0x02; 20]],
                            amount_in_raw: 1_000_000,
                            planned_min_amount_out_raw: 1,
                            expected_gross_out_human: 1.0,
                            expected_net_out_human: 1.0,
                            protocol_fee_usd: 0.0,
                            expected_surplus_usd: 1.0,
                            decision: carlo_core::taker::TakerFireDecision {
                                should_fire: true,
                                reason: "test",
                                raw_gas_cost_usd: 0.01,
                                min_gas_hurdle_usd: 0.012,
                                net_surplus_usd: 0.99,
                                payment: carlo_core::taker::TakerPayment::DirectPga {
                                    priority_fee_wei: 1_000_000_000,
                                },
                                max_allowed_tip_wei: 5_000_000_000,
                            },
                            outer_gas_limit: 300_000,
                            unbundled: None,
                            auction_options: Default::default(),
                            taker_gas_limit: 0,
                            access_list: Vec::new(),
                            send_at: None,
                            bid_funded_by_contract: false,
                            sender_tier: SenderTier::Any,
                            taker_calldata: vec![0xaa, 0xbb],
                            target_block: 102,
                            valid_until_block: 105,
                            min_pga_tip_wei: 1_000_000_000,
                            bundled_price_plan: None,
                            requires_bundled_prices: false,
                        },
                    )));
                } else if client_tag == 201 && reason == ActionRejectReason::SenderUnavailable {
                    // Wave 2 follow-up: Taker SenderUnavailable MUST invoke this hook and execute!
                    out.push(Action::CustomEffect(Box::new(202u32)));
                }
            }
        }

        let signer = LocalSigner::from_hex(&format!("0x{:064x}", 0x33u8)).unwrap();
        let addr = signer.address();
        let mut pool = SenderPool::new(vec![signer], 5).unwrap();
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: 0,
            pending_nonce: 0,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        });
        let world = WorldState::new(
            Arc::new(base_config()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(world, WaveAndBatchStrategy { fired: false });
        let mut snap = two_token_snap(100, 1);
        snap.taker_contract = [0x99; 20];
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(snap))
            .unwrap();

        let cmds = core.step(Event::TimerTick, t0, now_ns);
        let submitted_tags: Vec<u64> = cmds
            .iter()
            .filter_map(|c| match c {
                Command::SubmitTx(d) => Some(d.client_tag),
                _ => None,
            })
            .collect();
        assert_eq!(
            submitted_tags,
            vec![102],
            "Leg 2 must acquire the single EOA before Leg 1's rejection follow-up runs"
        );
        assert!(
            cmds.iter().any(|c| matches!(c, Command::Custom(_))),
            "wave-2 replacement after Taker SenderUnavailable must run in same turn (not be dropped)"
        );
    }

    // 6. Multi-pair synchronous Moose planning picks the best profitable leg bounded by pool balance.
    {
        let mut cfg = base_config();
        cfg.taker.enabled = true;
        cfg.taker.bundle_fresh_prices = false;
        cfg.taker.moose_timeout_ms = 750;
        // Add a 3rd token (WETH) so two pairs share USDC as token_in.
        cfg.monte.tokens.push(carlo_core::config::TokenConfig {
            symbol: "WETH".to_owned(),
            address: "0xeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee".to_owned(),
            decimals: 18,
            category: 1,
            is_rebasing: false,
            fixed_price_usd: Some(2000.0),
            monte_valuation_key: None,
            monte_strategy_id: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 0,
            wrapper_coeff: 0.0,
            wrapper_refund_permille: 0,
        });
        let pair_a = TakerPairConfig {
            token_in: "USDC".to_owned(),
            token_out: "WMON".to_owned(),
            monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: None,
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: Some(0.0),
            min_trade_usd: Some(25.0),
            max_trade_usd: Some(200.0),
        };
        let pair_b = TakerPairConfig {
            token_in: "USDC".to_owned(),
            token_out: "WETH".to_owned(),
            monte_market_rate_key: Some("usdc_weth_rate".to_owned()),
            ..pair_a.clone()
        };
        let (mut w, key_a) = setup_taker_world(cfg.clone(), pair_a, t0, now_ns, 22.0);
        let weth_addr = [0xee; 20];
        let key_b = (key_a.0, weth_addr);

        let mut cfg_full = (*w.cfg).clone();
        cfg_full.taker.pairs.push(pair_b);
        w.cfg = Arc::new(cfg_full);
        w.rebind_signals();
        // Pool holds ONLY 100 USDC (100_000_000 raw); max_trade_usd is $200!
        let mut snap = (**w.pool().unwrap()).clone();
        snap.tokens[0].physical_balance = 100_000_000;
        snap.tokens[0].accounted_units = 100_000_000;
        let mut weth_tok = snap.tokens[1].clone();
        weth_tok.index = 2;
        weth_tok.address = weth_addr;
        weth_tok.price_usd = Some(2000.0);
        weth_tok.packed_price = carlo_core::wire::encode_price_usd(2000.0).unwrap();
        snap.tokens.push(weth_tok);
        snap.token_count = 3;
        snap.token_enabled_mask = 0b111;
        snap.token_risk_ready_mask = 0b111;
        snap.token_wrapper_ready_mask = 0b111;
        snap.sides_mask = 0b11_11_11;
        let _ = w.chain.apply_block(
            w.prop_amm,
            head_id(101, 0x22, 0x10, t0),
            &[],
            Some(Arc::new(snap)),
        );

        let cur_epoch = w.chain.chain_epoch();
        w.signals
            .set_market_rate("usdc_weth_rate", 0.0006, true, t0, Some(now_ns));
        w.moose_depths.insert(
            key_a,
            crate::world::CachedPairDepth {
                epoch: cur_epoch,
                depth: make_executable_depth_snapshot(
                    key_a.0,
                    key_a.1,
                    200_000_000,
                    101,
                    [0x22; 32],
                    now_ns / 1_000_000,
                    1_700_000_200,
                    0xaa,
                    vec![MooseLaneDepth {
                        max_input_raw: 200_000_000,
                        start_offset_wad: 0,
                        slope_wad_per_input: 0,
                        quad_wad_per_input2: 0,
                    }],
                    vec![crate::moose::MooseGasBand {
                        max_input_raw: 200_000_000,
                        gas_limit: 600_000,
                    }],
                ),
                updated_at: t0,
            },
        );
        w.moose_depths.insert(
            key_b,
            crate::world::CachedPairDepth {
                epoch: cur_epoch,
                depth: make_executable_depth_snapshot(
                    key_b.0,
                    key_b.1,
                    200_000_000,
                    101,
                    [0x22; 32],
                    now_ns / 1_000_000,
                    1_700_000_200,
                    0xbb,
                    vec![MooseLaneDepth {
                        max_input_raw: 200_000_000,
                        start_offset_wad: 0,
                        slope_wad_per_input: 0,
                        quad_wad_per_input2: 0,
                    }],
                    vec![crate::moose::MooseGasBand {
                        max_input_raw: 200_000_000,
                        gas_limit: 600_000,
                    }],
                ),
                updated_at: t0,
            },
        );
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let tx = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d.clone())
                }
                _ => None,
            })
            .expect("best pair must emit TakerSwap SubmitTx synchronously");
        let (_, _, swap_direct) = decode_submitted_moose_taker_inner(&tx.calldata);
        let (amount_in, _, _, _, _, _, _, _) = decode_swap_direct_header(&swap_direct);
        assert!(
            amount_in <= 100_000_000,
            "synchronous planner must cap input {amount_in} to physical pool balance 100_000_000"
        );
    }

    // 7. Rejected default-planner swap MUST NOT wedge future execution on unchanged chain_epoch.
    {
        let mut cfg = base_config();
        cfg.taker.enabled = true;
        cfg.taker.bundle_fresh_prices = false;
        let pair = TakerPairConfig {
            token_in: "USDC".to_owned(),
            token_out: "WMON".to_owned(),
            monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: None,
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: Some(0.0),
            min_trade_usd: Some(25.0),
            max_trade_usd: Some(100.0),
        };
        // No sender pool -> Core rejects ExecuteTaker as SenderUnavailable; actual balance stays 100 USDC!
        let (mut w, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
        let saved_pool = w.senders.take();
        let mut snap = (**w.pool().unwrap()).clone();
        snap.tokens[0].physical_balance = 100_000_000;
        snap.tokens[0].accounted_units = 100_000_000;
        let _ = w
            .chain
            .apply_block(w.prop_amm, head_id(101, 0x22, 0x10, t0), &[], Some(Arc::new(snap)));
        let epoch_before = w.chain.chain_epoch();
        w.moose_depths.insert(
            pair_key,
            crate::world::CachedPairDepth {
                epoch: epoch_before,
                depth: make_executable_depth_snapshot(
                    pair_key.0,
                    pair_key.1,
                    100_000_000,
                    101,
                    [0x22; 32],
                    now_ns / 1_000_000,
                    1_700_000_200,
                    0xcc,
                    vec![MooseLaneDepth {
                        max_input_raw: 100_000_000,
                        start_offset_wad: 0,
                        slope_wad_per_input: 0,
                        quad_wad_per_input2: 0,
                    }],
                    vec![crate::moose::MooseGasBand {
                        max_input_raw: 100_000_000,
                        gas_limit: 600_000,
                    }],
                ),
                updated_at: t0,
            },
        );
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        assert!(
            !c1.iter().any(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
            )),
            "missing sender pool must reject ExecuteTaker cleanly"
        );
        // Restore senders and advance ordinary next block with unchanged chain_epoch!
        core.world.senders = saved_pool;
        let mut snap2 = (**core.world.pool().unwrap()).clone();
        snap2.block_number = 102;
        let c_next = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(102, 0x23, 0x22, t0 + Duration::from_millis(300)),
                    snapshot: Some(Box::new(snap2)),
                    logs: vec![],
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(300),
            now_ns + 300_000_000,
        );
        assert_eq!(core.world.chain.chain_epoch(), epoch_before);
        assert!(
            c_next.iter().any(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
            )),
            "default planner must resume execution after a rejected swap on unchanged chain_epoch"
        );
    }

    // 8. in_flight_tick_ms deadline stays anchored when world.now advances between maintenance passes.
    {
        struct NoopStrat;
        impl Strategy for NoopStrat {
            fn name(&self) -> &'static str {
                "noop"
            }
            fn on_event(&mut self, _: &WorldState, _: &Event, _: &mut ActionBuf) {}
        }
        let mut cfg = base_config();
        cfg.runtime.in_flight_tick_ms = 25;
        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            None,
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        world.in_flight.insert(crate::world::InFlightTx {
            dispatch_id: 1,
            client_tag: 1,
            kind: carlo_core::execution::TxKind::Custom,
            sender: [0x11; 20],
            nonce: 0,
            tx_hash: Some([0x22; 32]),
            created_at: t0,
            broadcast_at: Some(t0),
            target_block: 101,
            effective_fee_cap: 50_000_000_000,
            effective_tip_cap: 1_000_000_000,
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
        let mut core = EngineCore::new(world, NoopStrat);
        let dl0 = core.next_deadline().expect("in-flight deadline");
        assert_eq!(dl0, t0 + Duration::from_millis(25));
        // Simulate inline processor refreshing world.now before polling empty ring!
        core.world.now = t0 + Duration::from_millis(20);
        assert_eq!(
            core.next_deadline(),
            Some(dl0),
            "in_flight_tick_ms deadline must stay anchored when world.now advances"
        );
        // Once TimerTick runs maintenance at t0 + 25ms, anchor advances to t0 + 25ms -> next = t0 + 50ms.
        let _ = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(25),
            now_ns + 25_000_000,
        );
        assert_eq!(core.next_deadline(), Some(t0 + Duration::from_millis(50)));
    }
}

// =============================================================================
// 39. Decoupled lending exposure refresh & standalone capital_manager_enabled
// =============================================================================

#[test]
fn refresh_lending_exposures_and_standalone_capital_manager_schedule_cleanly() {
    use carlo_core::config::BorrowsMode;
    use std::sync::Mutex;

    struct RefreshTracker {
        sent: bool,
        failed_errors: Arc<Mutex<Vec<String>>>,
    }
    impl Strategy for RefreshTracker {
        fn name(&self) -> &'static str {
            "refresh-tracker"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            match event {
                Event::TimerTick if !self.sent => {
                    self.sent = true;
                    out.push(Action::RefreshLendingExposures);
                }
                Event::LendingExposuresFailed { error, .. } => {
                    self.failed_errors.lock().unwrap().push(error.clone());
                    out.push(Action::CustomEffect(Box::new(123u32)));
                }
                _ => {}
            }
        }
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;

    // 1. Default borrows_mode = Offchain -> LendingExposuresFailed (never silent empty "no debt").
    let cfg_off = base_config();
    let errs_off = Arc::new(Mutex::new(Vec::new()));
    let world_off = WorldState::new(
        Arc::new(cfg_off),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core_off = EngineCore::new(
        world_off,
        RefreshTracker {
            sent: false,
            failed_errors: Arc::clone(&errs_off),
        },
    );
    core_off
        .seed_initial_state(
            head_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
    let cmds_off = core_off.step(Event::TimerTick, t0, now_ns);
    assert!(
        !cmds_off
            .iter()
            .any(|c| matches!(c, Command::RefreshLendingExposures { .. })),
        "disabled borrows_mode must not dispatch RefreshLendingExposures"
    );
    assert_eq!(errs_off.lock().unwrap().len(), 1);
    assert!(errs_off.lock().unwrap()[0].contains("borrows_mode"));
    assert!(
        cmds_off.iter().any(|c| matches!(c, Command::Custom(_))),
        "actions emitted on immediate LendingExposuresFailed must be preserved"
    );

    // 2. Enabled borrows_mode BEFORE initial pool snapshot -> LendingExposuresFailed.
    let mut cfg_unseeded = base_config();
    cfg_unseeded.risk.borrows_mode = BorrowsMode::Onchain;
    let errs_unseeded = Arc::new(Mutex::new(Vec::new()));
    let world_unseeded = WorldState::new(
        Arc::new(cfg_unseeded),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core_unseeded = EngineCore::new(
        world_unseeded,
        RefreshTracker {
            sent: false,
            failed_errors: Arc::clone(&errs_unseeded),
        },
    );
    let cmds_unseeded = core_unseeded.step(Event::TimerTick, t0, now_ns);
    assert!(
        !cmds_unseeded
            .iter()
            .any(|c| matches!(c, Command::RefreshLendingExposures { .. }))
    );
    assert_eq!(errs_unseeded.lock().unwrap().len(), 1);
    assert!(errs_unseeded.lock().unwrap()[0].contains("snapshot"));
    assert!(
        cmds_unseeded.iter().any(|c| matches!(c, Command::Custom(_))),
        "actions emitted on pre-snapshot LendingExposuresFailed must be preserved"
    );

    // 3. Standalone capital_manager_enabled without Neverland/Euler passes validation; enabled
    //    borrows_mode + seeded snapshot dispatches RefreshLendingExposures and RunCapitalCycle.
    let mut cfg = base_config();
    cfg.lending.enabled = false;
    cfg.lending.capital_manager_enabled = true;
    cfg.lending.check_interval_secs = 5;
    cfg.validate_with_options(true)
        .expect("capital_manager_enabled without Neverland/Euler must pass validation");
    cfg.risk.borrows_mode = BorrowsMode::Onchain;
    cfg.risk.neverland_enabled = true;

    let errs_ok = Arc::new(Mutex::new(Vec::new()));
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(
        world,
        RefreshTracker {
            sent: false,
            failed_errors: Arc::clone(&errs_ok),
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let cmds = core.step(Event::TimerTick, t0, now_ns);
    assert!(errs_ok.lock().unwrap().is_empty());
    assert!(
        cmds.iter()
            .any(|c| matches!(c, Command::RefreshLendingExposures { .. })),
        "Action::RefreshLendingExposures must emit Command::RefreshLendingExposures"
    );
    assert!(
        cmds.iter()
            .any(|c| matches!(c, Command::RunCapitalCycle { .. })),
        "lending.capital_manager_enabled must schedule RunCapitalCycle independently of lending.enabled"
    );
}

#[test]
fn standard_strategy_respects_risk_round_up_spreads_config_toggle() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let build_risk_payload = |round_up: bool| -> Vec<u8> {
        let mut cfg = base_config();
        cfg.risk.round_up_spreads = round_up;
        cfg.risk.widen_per_block_bps = 0.011; // 1.1 units -> round=1, ceil=2
        cfg.monte.tokens[0].bid_spread_bps = 1.001; // 100.1 units -> round=100, ceil=101
        let world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            None,
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut snap = two_token_snap(100, 1);
        snap.risk_ready = false; // forces immediate sync Lane 2 risk push
        let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(snap))
            .unwrap();
        let mut strat = StandardStrategy::defaults(&cfg);
        let mut out = ActionBuf::default();
        strat.on_event(&core.world, &Event::TimerTick, &mut out);
        out.drain()
            .find_map(|a| match a {
                Action::PushRisk(r) => Some(r.payload),
                _ => None,
            })
            .expect("expected sync Action::PushRisk")
    };
    let p_round = build_risk_payload(false);
    let p_ceil = build_risk_payload(true);
    assert_ne!(
        p_round, p_ceil,
        "risk.round_up_spreads=true must change quantized Lane 2 risk payload"
    );
    // Word 0 bits [64..80) hold widen_per_block_bps in 0.01 bp units.
    let read_widen = |buf: &[u8]| -> u16 {
        let low = u128::from_be_bytes(buf[16..32].try_into().unwrap());
        ((low >> 64) & 0xffff) as u16
    };
    assert_eq!(read_widen(&p_round), 1);
    assert_eq!(read_widen(&p_ceil), 2);
}

#[test]
fn without_prop_amm_bootstrap_advances_heads_and_gaps_without_resnapshot() {
    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities {
            provides_heads: true,
            provides_pool_events: false, // heads-only feed
            provides_tx_receipts: false,
            provides_account_updates: false,
        },
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world.prop_amm_bootstrap = false;

    let seen_blocks = Arc::new(std::sync::Mutex::new(Vec::<u64>::new()));
    struct HeadWatcher(Arc<std::sync::Mutex<Vec<u64>>>);
    impl Strategy for HeadWatcher {
        fn name(&self) -> &'static str {
            "head-watcher"
        }
        fn on_event(&mut self, world: &WorldState, _event: &Event, _out: &mut ActionBuf) {
            if let Some(h) = world.head() {
                self.0.lock().unwrap().push(h.block_number);
            }
        }
    }

    let mut core = EngineCore::new(world, HeadWatcher(Arc::clone(&seen_blocks)));
    core.seed_initial_state(
        head_id(100, 0x01, 0x00, t0),
        Arc::new(DecodedPoolSnapshot::empty_placeholder(100)),
    )
    .unwrap();

    // Contiguous head-only block (no snapshot, no PropAMM logs) advances without Resnapshot!
    let cmds1 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x02, 0x01, t0),
                logs: Vec::new(),
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(300),
        now_ns + 300_000_000,
    );
    assert!(
        !cmds1.iter().any(|c| matches!(c, Command::Resnapshot { .. })),
        "without_prop_amm_bootstrap must NOT stall on getPoolData Resnapshot"
    );
    assert_eq!(core.world.head().unwrap().block_number, 101);
    assert!(core.world.is_chain_ready());

    // Multi-block gap re-seeds cleanly without issuing Command::Resnapshot!
    let cmds2 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(105, 0x06, 0x05, t0),
                logs: Vec::new(),
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(600),
        now_ns + 600_000_000,
    );
    assert!(!cmds2.iter().any(|c| matches!(c, Command::Resnapshot { .. })));
    assert_eq!(core.world.head().unwrap().block_number, 105);
    assert!(core.world.is_chain_ready());
    assert_eq!(*seen_blocks.lock().unwrap(), vec![101, 105]);
}

#[test]
fn engine_core_syncs_venue_store_across_blocks_rollbacks_rpc_and_same_turn_triggers() {
    use carlo_venues::models::v2::{RPC_TAG_GET_RESERVES, TOPIC_V2_SYNC};
    use carlo_venues::{
        ConstantProductV2Pool, HookConfig, PoolKey, QuoteContext, TokenInfo, TriggerCondition,
        U256, UpdateMode, VenueStore,
    };

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let tok_a = [0x01; 20];
    let tok_b = [0x02; 20];
    let pool_addr = [0xab; 20];
    let pool_key = PoolKey::Address(pool_addr);

    let mut venues = VenueStore::default();
    venues
        .register_pool(Box::new(
            ConstantProductV2Pool::new(
                pool_addr,
                "v2-test",
                TokenInfo::new(tok_a, 6),
                TokenInfo::new(tok_b, 18),
                0,
                UpdateMode::rpc_every_blocks(1),
            )
            .with_reserves(1_000_000_000_000, 10_000_000u128 * 1_000_000_000_000_000_000, 100),
        ))
        .unwrap();
    venues.register_hook(HookConfig::new(
        "rate-above-14",
        Some(pool_key),
        TriggerCondition::RateAbove {
            token_in: tok_a,
            token_out: tok_b,
            threshold: 14.0,
            context: QuoteContext::direct(),
        },
    ));

    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world.prop_amm_bootstrap = false;
    world.venues = Some(venues);

    let seen_triggers = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    struct TriggerSpy(Arc<std::sync::Mutex<Vec<String>>>);
    impl Strategy for TriggerSpy {
        fn name(&self) -> &'static str {
            "trigger-spy"
        }
        fn on_event(&mut self, world: &WorldState, _event: &Event, _out: &mut ActionBuf) {
            for trig in world.venue_triggers() {
                self.0.lock().unwrap().push(trig.hook_name.clone());
            }
        }
    }

    let mut core = EngineCore::new(world, TriggerSpy(Arc::clone(&seen_triggers)));
    let h100 = head_id(100, 0x10, 0x09, t0);
    core.seed_initial_state(
        h100,
        Arc::new(DecodedPoolSnapshot::empty_placeholder(100)),
    )
    .unwrap();

    // Block 101 emits Sync moving rate from 10.0 -> 15.0 -> Strategy sees trigger on SAME turn!
    let h101 = head_id(101, 0x11, 0x10, t0);
    let mut sync_data = Vec::with_capacity(64);
    sync_data.extend_from_slice(&U256::from_u128(1_000_000_000_000).to_be_bytes());
    sync_data.extend_from_slice(
        &U256::from_u128(15_000_000u128 * 1_000_000_000_000_000_000).to_be_bytes(),
    );
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h101.clone(),
                logs: vec![ChainLog {
                    address: pool_addr,
                    topics: vec![*TOPIC_V2_SYNC],
                    data: sync_data,
                }],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(300),
        now_ns + 300_000_000,
    );
    assert_eq!(*seen_triggers.lock().unwrap(), vec!["rate-above-14"]);
    assert!(
        cmds.iter().any(|c| matches!(c, Command::PollVenues { .. })),
        "RpcPoll pool should schedule Command::PollVenues during maintenance"
    );
    let r_101 = core
        .world
        .venues()
        .unwrap()
        .curve(pool_key, tok_a, tok_b, &QuoteContext::direct())
        .unwrap()
        .r0;
    assert!((r_101 - 15.0).abs() < 1e-6);

    // Reject block 101 -> VenueStore rolls back in lockstep with ProposalTree back to 10.0!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: h101.block_hash,
                proposal_id: h101.proposal_id,
                reason: "rejected".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    let r_back = core
        .world
        .venues()
        .unwrap()
        .curve(pool_key, tok_a, tok_b, &QuoteContext::direct())
        .unwrap()
        .r0;
    assert!((r_back - 10.0).abs() < 1e-6);

    // Event::VenueRpcUpdated applies eth_call response batch and fires trigger on same turn!
    let mut rpc_bytes = Vec::with_capacity(96);
    rpc_bytes.extend_from_slice(&U256::from_u128(1_000_000_000_000).to_be_bytes());
    rpc_bytes.extend_from_slice(
        &U256::from_u128(18_000_000u128 * 1_000_000_000_000_000_000).to_be_bytes(),
    );
    rpc_bytes.extend_from_slice(&U256::from_u128(0).to_be_bytes());
    let _ = core.step(
        Event::VenueRpcUpdated(Box::new(crate::protocol::VenueRpcUpdate {
            pool_key,
            block_number: 102,
            block_timestamp: 0,
            proposal_key: None,
            responses: vec![(RPC_TAG_GET_RESERVES, rpc_bytes)],
        })),
        t0 + Duration::from_millis(500),
        now_ns + 500_000_000,
    );
    let r_rpc = core
        .world
        .venues()
        .unwrap()
        .curve(pool_key, tok_a, tok_b, &QuoteContext::direct())
        .unwrap()
        .r0;
    assert!((r_rpc - 18.0).abs() < 1e-6);
    assert_eq!(seen_triggers.lock().unwrap().len(), 2);
}

#[test]
fn engine_core_dynamic_venue_actions_and_opt_in_mid_block_tx_logs() {
    use carlo_core::chain_feed::{ChainLog, ChainTxInclusion};
    use carlo_core::proposal_tree::ProposalKey;
    use carlo_venues::models::concentrated::TOPIC_V3_MINT;
    use carlo_venues::{
        BlockContext, ConcentratedLiquidityPool, ConstantProductV2Pool, PoolKey, QuoteContext,
        QuoteRequest, TokenInfo, U256, UpdateMode, VenueStore,
    };

    let t0 = Instant::now();
    let now_ns = 1_735_000_000_000_000_000u64;
    let cfg = base_config();
    let tok_a = [0x11; 20];
    let tok_b = [0x22; 20];
    let v3_addr = [0x33; 20];
    let v3_key = PoolKey::Address(v3_addr);
    let v2_addr = [0x44; 20];
    let v2_key = PoolKey::Address(v2_addr);

    let make_v3 = |height: u64, liq: u128| {
        ConcentratedLiquidityPool::new_v3(
            v3_addr,
            "v3-core",
            TokenInfo::new(tok_a, 6),
            TokenInfo::new(tok_b, 6),
            3_000,
            60,
            UpdateMode::EventsOnly,
        )
        .with_state(U256::Q96, 0, liq, height)
        .with_ticks([(-60, liq as i128), (60, -(liq as i128))])
    };
    let i32_topic = |v: i32| {
        let mut out = if v < 0 { [0xff; 32] } else { [0u8; 32] };
        out[28..32].copy_from_slice(&v.to_be_bytes());
        out
    };
    let make_mint_log = |amt: u128| {
        let mut data = vec![0u8; 128];
        data[32..64].copy_from_slice(&U256::from_u128(amt).to_be_bytes());
        ChainLog {
            address: v3_addr,
            topics: vec![*TOPIC_V3_MINT, [0u8; 32], i32_topic(-60), i32_topic(60)],
            data,
        }
    };

    enum ScriptCmd {
        RegisterV2(u64, ProposalKey, u128),
        UnregisterV2,
    }

    let observed_mid_liqs = Arc::new(std::sync::Mutex::new(Vec::<(bool, u128)>::new()));
    struct DynamicVenueStrategy {
        v3_key: PoolKey,
        v2_key: PoolKey,
        make_v2: fn(u64, u128) -> ConstantProductV2Pool,
        observed_mid_liqs: Arc<std::sync::Mutex<Vec<(bool, u128)>>>,
    }
    impl Strategy for DynamicVenueStrategy {
        fn name(&self) -> &'static str {
            "dynamic-venue-strategy"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if let Event::Custom(payload) = event
                && let Some(cmd) = payload.downcast_ref::<ScriptCmd>()
            {
                match *cmd {
                    ScriptCmd::RegisterV2(height, pkey, r1) => {
                        out.push(Action::RegisterAndHydrateVenuePool {
                            pool: Box::new((self.make_v2)(height, r1)),
                            block: BlockContext {
                                block_number: height,
                                proposal_key: Some(pkey),
                                ..Default::default()
                            },
                        });
                    }
                    ScriptCmd::UnregisterV2 => {
                        out.push(Action::UnregisterVenuePool(self.v2_key));
                    }
                }
            }
        }
        fn on_tx_observed_with_actions(
            &mut self,
            world: &WorldState,
            inc: &ChainTxInclusion,
            _observed_at: Instant,
            _out: &mut ActionBuf,
        ) {
            if let Some(pid) = inc.proposal_id
                && let Some(venues) = world.venues()
            {
                let view = venues.mid_block_view_or_active(ProposalKey(pid));
                let liq = view
                    .get_as::<ConcentratedLiquidityPool>(self.v3_key)
                    .map(|p| p.liquidity())
                    .unwrap_or(0);
                self.observed_mid_liqs
                    .lock()
                    .unwrap()
                    .push((view.is_mid_block(), liq));
            }
        }
    }

    let mut venues = VenueStore::default();
    venues.register_pool(Box::new(make_v3(100, 1_000_000))).unwrap();

    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    world.prop_amm_bootstrap = false;
    world.venues = Some(venues);

    fn make_v2_fn(height: u64, r1: u128) -> ConstantProductV2Pool {
        ConstantProductV2Pool::new(
            [0x44; 20],
            "v2-dynamic",
            TokenInfo::new([0x11; 20], 6),
            TokenInfo::new([0x22; 20], 6),
            0,
            UpdateMode::EventsOnly,
        )
        .with_reserves(1_000, r1, height)
    }

    let mut core = EngineCore::new(
        world,
        DynamicVenueStrategy {
            v3_key,
            v2_key,
            make_v2: make_v2_fn,
            observed_mid_liqs: Arc::clone(&observed_mid_liqs),
        },
    );
    let h100 = head_id(100, 0x10, 0x09, t0);
    core.seed_initial_state(h100, Arc::new(DecodedPoolSnapshot::empty_placeholder(100)))
        .unwrap();

    // 1. Default (`venue_mid_block_tx_logs == false`): BlockStart + TxIncluded creates no overlay.
    let h101 = head_id(101, 0x11, 0x10, t0);
    let pk101 = ProposalKey::from_head(&h101);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockStart(h101.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(100),
        now_ns + 100_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xa1; 32],
                sender: [0x99; 20],
                nonce: 0,
                status: true,
                block_number: 101,
                proposal_id: h101.proposal_id,
                tx_index: Some(0),
                logs: vec![make_mint_log(200_000)],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(110),
        now_ns + 110_000_000,
    );
    assert!(!core.world.venues().unwrap().has_mid_block_overlay(pk101));
    assert_eq!(*observed_mid_liqs.lock().unwrap(), vec![(false, 1_000_000)]);

    // 2. Enable opt-in mid-block tx logs: succeeded tx updates mid-block view BEFORE on_tx_observed,
    //    reverted tx is ignored, and BlockEnd evicts overlay without double-applying!
    core.set_venue_mid_block_tx_logs(true);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockStart(h101.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(120),
        now_ns + 120_000_000,
    );
    let mint_log = make_mint_log(500_000);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xa2; 32],
                sender: [0x99; 20],
                nonce: 1,
                status: true,
                block_number: 101,
                proposal_id: h101.proposal_id,
                tx_index: Some(1),
                logs: vec![mint_log.clone()],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(130),
        now_ns + 130_000_000,
    );
    // Reverted tx must not alter the mid-block overlay.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0xa3; 32],
                sender: [0x99; 20],
                nonce: 2,
                status: false,
                block_number: 101,
                proposal_id: h101.proposal_id,
                tx_index: Some(2),
                logs: vec![make_mint_log(999_999)],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(140),
        now_ns + 140_000_000,
    );
    assert!(core.world.venues().unwrap().has_mid_block_overlay(pk101));
    assert_eq!(
        *observed_mid_liqs.lock().unwrap(),
        vec![(false, 1_000_000), (true, 1_500_000), (true, 1_500_000)]
    );
    // Active completed-block V3 is still 1_000_000 before BlockEnd.
    assert_eq!(
        core.world
            .venues()
            .unwrap()
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_000_000
    );

    // BlockEnd arrives -> overlay evicted, active V3 reaches exact 1_500_000 (no double-apply!).
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h101.clone(),
                logs: vec![mint_log],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(200),
        now_ns + 200_000_000,
    );
    assert!(!core.world.venues().unwrap().has_mid_block_overlay(pk101));
    assert_eq!(
        core.world
            .venues()
            .unwrap()
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_500_000
    );

    // 3. Dynamic registration + hydration via Action::RegisterAndHydrateVenuePool pinned to block 101.
    let _ = core.step(
        Event::Custom(Box::new(ScriptCmd::RegisterV2(101, pk101, 2_000))),
        t0 + Duration::from_millis(210),
        now_ns + 210_000_000,
    );
    let q_req = QuoteRequest::new(tok_a, tok_b, 100, QuoteContext::direct());
    assert_eq!(
        core.world
            .venues()
            .unwrap()
            .quote(v2_key, &q_req)
            .unwrap()
            .amount_out_raw,
        181
    );

    // Rejecting block 101 rolls back to block 100 where the dynamically registered V2 is stale/unquoted!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: h101.block_hash,
                proposal_id: h101.proposal_id,
                reason: "reorg".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(250),
        now_ns + 250_000_000,
    );
    assert!(core.world.venues().unwrap().quote(v2_key, &q_req).is_err());

    // 4. Unregister via Action::UnregisterVenuePool removes V2 cleanly from world.venues.
    let _ = core.step(
        Event::Custom(Box::new(ScriptCmd::UnregisterV2)),
        t0 + Duration::from_millis(260),
        now_ns + 260_000_000,
    );
    assert_eq!(core.world.venues().unwrap().index_of(v2_key), None);
    assert_eq!(core.world.venues().unwrap().len(), 1);
}

#[test]
fn moose_depth_stream_lifecycle_anchor_expiry_and_planner_book_block_rules() {
    use crate::moose::{MooseDepthSnapshot, MooseGasBand};
    use crate::protocol::MooseDepthAnchorUpdate;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let now_ms = now_ns / 1_000_000;
    let now_secs = now_ms / 1_000;

    // Start with plain taker transactions.
    let mut cfg_stream = base_config();
    cfg_stream.taker.enabled = true;
    cfg_stream.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_strategy_id: None,
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        taker_volume_buffer: Some(0.25),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (mut world_s, pair_key) =
        setup_taker_world(cfg_stream.clone(), pair, t0, now_ns, 22.0);
    world_s.moose_depths.clear();

    let on_event_calls = Arc::new(AtomicUsize::new(0));
    struct CountingStandard {
        inner: StandardStrategy,
        calls: Arc<AtomicUsize>,
    }
    impl Strategy for CountingStandard {
        fn name(&self) -> &'static str {
            "counting-standard"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.inner.on_event(world, event, out);
        }
    }

    let mut core = EngineCore::new(
        world_s,
        CountingStandard {
            inner: StandardStrategy::defaults(&cfg_stream),
            calls: Arc::clone(&on_event_calls),
        },
    );

    // 2. Push-stream `MooseDepthUpdated` (epoch=0) binds to current chain_epoch, wakes strategy,
    //    and synchronously emits `Command::SubmitTx` (TakerSwap) on the exact same turn!
    let mat_a = [0xaa; 32];
    let dl1 = now_secs + 30;
    let stream_depth = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        dl1,
        0xaa,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 620_000,
        }],
    );
    let calls_before_depth = on_event_calls.load(Ordering::Relaxed);
    let cmds_depth = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: Arc::clone(&stream_depth),
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    assert_eq!(on_event_calls.load(Ordering::Relaxed), calls_before_depth + 1);
    let tx1 = cmds_depth
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("streamed executable depth update must synchronously trigger TakerSwap SubmitTx");
    let (_, _, sd1) = decode_submitted_moose_taker_inner(&tx1.calldata);
    let (_, _, qid1, d1, blk1, hash1, gas1, sig_len1) = decode_swap_direct_header(&sd1);
    assert_eq!(blk1, 100);
    assert_eq!(hash1, [0x10; 32]);
    assert_eq!(d1, dl1);
    assert_eq!(gas1, 620_000);
    assert_eq!(sig_len1, 97);

    // 3. Same-block non-stream depth must NOT clobber streamed `MooseDepthStreamMeta`.
    let non_stream_same_block = Arc::new(MooseDepthSnapshot {
        lanes: stream_depth.lanes.clone(),
        routes: vec![],
        simulation_block: 100,
        est_tx_gas: 1_500_000,
        est_execution_gas: 600_000,
        stream: None,
    });
    let cur_epoch = core.world.chain.chain_epoch();
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: cur_epoch,
            depth: non_stream_same_block,
        },
        t0 + Duration::from_millis(60),
        now_ns + 60_000_000,
    );
    assert_eq!(
        core.world
            .fresh_moose_depth(pair_key)
            .unwrap()
            .depth
            .stream
            .as_ref()
            .unwrap()
            .material_id,
        mat_a
    );

    // 4. `MooseDepthAnchorUpdated` refreshes simulation_block, quote_id, deadline, block_hash, and
    //    97-byte signature in-place, keeps book_block=100, and does NOT spuriously invoke Strategy.
    let qid2 = [0xee; 32];
    let dl2 = now_secs + 35;
    let sig2 = make_test_plan_sig(5_000_000_000, 0xee);
    let calls_before_anchor = on_event_calls.load(Ordering::Relaxed);
    let _ = core.step(
        Event::MooseDepthAnchorUpdated(Box::new(MooseDepthAnchorUpdate {
            pair: pair_key,
            epoch: 0,
            material_id: mat_a,
            quote_id: qid2,
            deadline: dl2,
            block_number: 101,
            block_hash: [0x11; 32],
            head_time_unix_ms: now_ms + 400,
            plan_signature: sig2,
        })),
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert_eq!(
        on_event_calls.load(Ordering::Relaxed),
        calls_before_anchor,
        "anchor-only refresh must not trigger a redundant Strategy::on_event pass"
    );
    let after_anchor = core.world.fresh_moose_depth(pair_key).unwrap();
    assert_eq!(after_anchor.depth.simulation_block, 101);
    assert_eq!(after_anchor.depth.book_block(), 100);
    let refreshed_plan = after_anchor.depth.executable_plan().unwrap();
    assert_eq!(refreshed_plan.quote_id, qid2);
    assert_eq!(refreshed_plan.deadline, dl2);
    assert_eq!(refreshed_plan.anchor_block_number, 101);
    assert_eq!(refreshed_plan.anchor_block_hash, [0x11; 32]);
    assert_eq!(refreshed_plan.plan_signature, sig2);

    // A public transaction first becomes eligible on the head matching the new anchor.
    core.world
        .chain
        .seed_canonical(
            head_id(101, 0x11, 0x10, t0),
            Arc::new(two_token_snap(101, 1)),
            None,
            true,
        )
        .unwrap();
    let cmds_next = core.step(
        Event::TimerTick,
        t0 + Duration::from_millis(450),
        now_ns + 450_000_000,
    );
    let tx2 = cmds_next
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("next eligible taker pass must use refreshed anchor");
    let (_, _, sd2) = decode_submitted_moose_taker_inner(&tx2.calldata);
    let (_, _, got_qid2, got_dl2, got_blk2, got_hash2, _, _) = decode_swap_direct_header(&sd2);
    assert_ne!(got_qid2, qid1);
    assert_eq!(got_qid2, qid2);
    assert_eq!(got_dl2, dl2);
    assert_eq!(got_blk2, 101);
    assert_eq!(got_hash2, [0x11; 32]);
    assert!(tx2.target_block >= 102, "target_block must be strictly > anchor blockNumber 101");

    // 6. Independent 12-second expiry & 2-second future clock-skew check on `fresh_moose_depth`.
    core.world.now = t0 + Duration::from_millis(400 + 11_999);
    core.world.now_unix_ns = (now_ms + 400 + 11_999) * 1_000_000;
    assert!(core.world.fresh_moose_depth(pair_key).is_some());

    core.world.now = t0 + Duration::from_millis(400 + 12_000);
    core.world.now_unix_ns = (now_ms + 400 + 12_000) * 1_000_000;
    assert!(
        core.world.fresh_moose_depth(pair_key).is_none(),
        "streamed depth must expire independently at anchor.headTimeUnixMs + 12_000ms"
    );

    // Future clock skew > 2s is also rejected fail-closed.
    core.world.now = t0 + Duration::from_millis(400);
    core.world.now_unix_ns = (now_ms + 400 - 2_001) * 1_000_000;
    assert!(core.world.fresh_moose_depth(pair_key).is_none());

    // Deadline expiry also invalidates fresh_moose_depth even if anchor_head_time is recent.
    core.world.now = t0 + Duration::from_millis(400);
    core.world.now_unix_ns = dl2 * 1_000_000_000;
    assert!(
        core.world.fresh_moose_depth(pair_key).is_none(),
        "expired DirectPlan deadline must invalidate fresh_moose_depth"
    );

    // Restore valid clock, verify `MooseDepthUnavailable` removes only target pair and
    // `MooseDepthReset` clears everything.
    core.world.now_unix_ns = (now_ms + 500) * 1_000_000;
    let other_pair = (pair_key.1, pair_key.0);
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair: other_pair,
            epoch: 0,
            depth: Arc::clone(&stream_depth),
        },
        t0 + Duration::from_millis(500),
        now_ns + 500_000_000,
    );
    assert!(core.world.fresh_moose_depth(pair_key).is_some());
    assert!(core.world.fresh_moose_depth(other_pair).is_some());

    let _ = core.step(
        Event::MooseDepthUnavailable { pair: pair_key },
        t0 + Duration::from_millis(510),
        now_ns + 510_000_000,
    );
    assert!(core.world.fresh_moose_depth(pair_key).is_none());
    assert!(core.world.fresh_moose_depth(other_pair).is_some());

    let _ = core.step(
        Event::MooseDepthReset,
        t0 + Duration::from_millis(520),
        now_ns + 520_000_000,
    );
    assert!(core.world.moose_depths.is_empty());
}

#[test]
fn rpc_client_custom_pool_state_decoder_overrides_default_abi() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = sock.read(&mut buf).await;
            let body = r#"{"jsonrpc":"2.0","id":1,"result":"0xdeadbeef"}"#;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        });

        let decoder: crate::rpc::PoolStateDecoder = Arc::new(|raw| {
            assert_eq!(raw, &[0xde, 0xad, 0xbe, 0xef]);
            let mut snap = DecodedPoolSnapshot::empty_placeholder(777);
            snap.schema_version = 42;
            Ok(snap)
        });
        let client = crate::rpc::RpcClient::new(vec![format!("http://{addr}")])
            .unwrap()
            .with_pool_state_decoder(decoder);
        let decoded = client
            .read_prop_amm_state_at([0x11; 20], "0x309")
            .await
            .unwrap();
        assert_eq!(decoded.block_number, 777);
        assert_eq!(decoded.schema_version, 42);
        let _ = server.await;
    });
}

mod venue_sync_regression_tests {
    use super::*;
    use carlo_venues::models::v2::TOPIC_V2_SYNC;
    use carlo_venues::{
        ConstantProductV2Pool, PoolKey, QuoteContext, TokenInfo, U256, UpdateMode, VenueStore,
    };

    const VENUE: [u8; 20] = [0xab; 20];
    const KEY: PoolKey = PoolKey::Address(VENUE);

    struct Observer;
    impl Strategy for Observer {
        fn name(&self) -> &'static str {
            "observer"
        }
        fn on_event(&mut self, _: &WorldState, _: &Event, _: &mut ActionBuf) {}
    }

    fn setup(t: Instant, bootstrap: bool) -> EngineCore<Observer> {
        let mut world = WorldState::new(
            Arc::new(base_config()),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::full_exec_events(),
            None,
            t,
            100_000_000_000,
        )
        .unwrap();
        let mut s = VenueStore::default();
        s.register_pool(Box::new(
            ConstantProductV2Pool::new(
                VENUE,
                "v2",
                TokenInfo::new([1; 20], 6),
                TokenInfo::new([2; 20], 6),
                0,
                UpdateMode::default(),
            )
            .with_reserves(1000, 1000, 100),
        ))
        .unwrap();
        world.prop_amm_bootstrap = bootstrap;
        world.venues = Some(s);
        let mut core = EngineCore::new(world, Observer);
        let initial = if bootstrap {
            two_token_snap(100, 1)
        } else {
            DecodedPoolSnapshot::empty_placeholder(100)
        };
        core.seed_initial_state(head_id(100, 1, 0, t), Arc::new(initial))
            .unwrap();
        core
    }

    fn send(core: &mut EngineCore<Observer>, event: ChainEvent) -> Vec<Command> {
        core.step(
            Event::Chain {
                event,
                from_fallback: false,
            },
            Instant::now(),
            101_000_000_000,
        )
    }

    fn block(n: u64, hash: u8, pid: u8, parent: u8, res: u128) -> ChainEvent {
        let mut head = head_id(n, hash, parent, Instant::now());
        head.proposal_id = Some([pid; 32]);
        let logs = if res == 0 {
            vec![]
        } else {
            vec![ChainLog {
                address: VENUE,
                topics: vec![*TOPIC_V2_SYNC],
                data: [
                    U256::from_u128(1000).to_be_bytes(),
                    U256::from_u128(res).to_be_bytes(),
                ]
                .concat(),
            }]
        };
        ChainEvent::Block {
            head,
            logs,
            snapshot: None,
        }
    }

    fn reserves(c: &EngineCore<Observer>) -> (u128, u128) {
        c.world
            .venues()
            .unwrap()
            .get_as::<ConstantProductV2Pool>(KEY)
            .unwrap()
            .reserves()
    }

    #[test]
    fn hash_only_rejection_rolls_back_proposal_tree_and_venue_store_together() {
        let mut c = setup(Instant::now(), false);
        send(&mut c, block(101, 2, 12, 1, 2000));
        send(
            &mut c,
            ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [2; 32],
                proposal_id: None,
                reason: "rejected".into(),
            },
        );
        assert_eq!(c.world.head().unwrap().block_number, 100);
        assert_eq!(reserves(&c), (1000, 1000));
    }

    #[test]
    fn hash_only_finalization_switches_proposal_tree_and_venue_store_together() {
        let mut c = setup(Instant::now(), true);
        send(&mut c, block(101, 2, 12, 1, 2000));
        send(&mut c, block(101, 3, 13, 1, 3000));
        send(
            &mut c,
            ChainEvent::BlockFinalized {
                block_number: 101,
                block_hash: [2; 32],
                proposal_id: None,
            },
        );
        assert_eq!(c.world.head().unwrap().block_hash, [2; 32]);
        assert_eq!(reserves(&c), (1000, 2000));
    }

    #[test]
    fn delayed_lower_sibling_without_bootstrap_keeps_core_and_venues_aligned() {
        let mut c = setup(Instant::now(), false);
        send(&mut c, block(101, 2, 12, 1, 2000));
        send(&mut c, block(102, 3, 13, 2, 3000));
        send(&mut c, block(101, 4, 14, 1, 4000));
        assert_eq!(c.world.head().unwrap().block_number, 102);
        assert_eq!(
            c.world.head().unwrap().block_number,
            c.world.venues().unwrap().active_block_number()
        );
        assert_eq!(reserves(&c), (1000, 3000));
    }

    #[test]
    fn block_gap_without_bootstrap_invalidates_stale_venues_and_schedules_poll() {
        let mut c = setup(Instant::now(), false);
        let cmds = send(&mut c, block(105, 6, 16, 5, 0));
        assert!(cmds.iter().any(|cmd| matches!(cmd, Command::PollVenues { .. })));
        assert!(
            c.world
                .venues()
                .unwrap()
                .best_quote_for_pair([1; 20], [2; 20], 100, &QuoteContext::direct())
                .is_none()
        );
    }

    #[test]
    fn resnapshot_loaded_invalidates_stale_venues_and_schedules_poll() {
        let mut c = setup(Instant::now(), true);
        let cmds = send(&mut c, block(105, 6, 16, 5, 0));
        assert!(cmds.iter().any(|cmd| matches!(cmd, Command::Resnapshot { .. })));
        let cmds = c.step(
            Event::ResnapshotLoaded {
                epoch: c.world.chain.chain_epoch(),
                head: head_id(105, 6, 5, Instant::now()),
                snap: Arc::new(two_token_snap(105, 1)),
                from_fallback: false,
                refresh_senders: false,
                allow_lower_height: false,
            },
            Instant::now(),
            102_000_000_000,
        );
        assert!(c.world.is_chain_ready());
        assert!(cmds.iter().any(|cmd| matches!(cmd, Command::PollVenues { .. })));
        assert!(
            c.world
                .venues()
                .unwrap()
                .best_quote_for_pair([1; 20], [2; 20], 100, &QuoteContext::direct())
                .is_none()
        );
    }
}

#[test]
fn onchain_shadow_mode_rejects_live_embedded_snapshot_even_without_bootstrap() {
    let t = Instant::now();
    let cfg = base_config();
    let mut w = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Onchain,
        Some(sender_pool(4, 0, 100).0),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t,
        100_000_000_000,
    )
    .unwrap();
    w.prop_amm_bootstrap = false;
    let mut c = EngineCore::new(w, StandardStrategy::defaults(&cfg));
    c.seed_initial_state(
        head_id(100, 1, 0, t),
        Arc::new(DecodedPoolSnapshot::empty_placeholder(100)),
    )
    .unwrap();
    let s = two_token_snap(101, 1);
    assert!(!s.shadow_mode);
    let cmds = c.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 2, 1, t),
                logs: vec![],
                snapshot: Some(Box::new(s)),
            },
            from_fallback: false,
        },
        t,
        101_000_000_000,
    );
    let sent_maker = cmds.iter().any(|cmd| {
        matches!(cmd, Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices)
    });
    assert!(
        !sent_maker,
        "Core must refuse MakerPrices for a live snapshot in onchain shadow mode"
    );
    assert!(c.fatal_error().is_some());
}

#[test]
fn resync_required_suspends_raw_tx_dispatch_even_without_bootstrap() {
    struct Tick;
    impl Strategy for Tick {
        fn name(&self) -> &'static str {
            "tick"
        }
        fn on_event(&mut self, _: &WorldState, e: &Event, out: &mut ActionBuf) {
            if matches!(e, Event::TimerTick) {
                out.push(Action::RawTx(crate::protocol::RawTxAction {
                    client_tag: 0,
                    label: "test",
                    to: [7; 20],
                    calldata: vec![],
                    value_wei: 0,
                    gas_limit: 100_000,
                    priority_fee_wei: 1_000_000_000,
                    max_fee_per_gas_wei: 60_000_000_000,
                    max_effective_tip_cap: None,
                    route: carlo_core::execution::TxRouteIntent::DirectPga,
                    access_list: vec![],
                    sender_tier: carlo_core::execution::SenderTier::Any,
                    send_at: None,
                    target_block: 101,
                    cancel: None,
                }));
            }
        }
    }
    let t = Instant::now();
    let mut w = WorldState::new(
        Arc::new(base_config()),
        ShadowMode::Off,
        Some(sender_pool(1, 0, 100).0),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t,
        100_000_000_000,
    )
    .unwrap();
    w.prop_amm_bootstrap = false;
    let mut c = EngineCore::new(w, Tick);
    c.seed_initial_state(
        head_id(100, 1, 0, t),
        Arc::new(DecodedPoolSnapshot::empty_placeholder(100)),
    )
    .unwrap();
    let resync_cmds = c.step(
        Event::Chain {
            event: ChainEvent::ResyncRequired {
                reason: "gap".into(),
            },
            from_fallback: false,
        },
        t,
        101_000_000_000,
    );
    assert!(!c.world.is_chain_ready());
    assert!(
        resync_cmds
            .iter()
            .any(|cmd| matches!(cmd, Command::Resnapshot { .. }))
    );
    let cmds = c.step(Event::TimerTick, t, 102_000_000_000);
    assert!(
        !cmds.iter().any(|cmd| matches!(cmd, Command::SubmitTx(_))),
        "Core must not emit SubmitTx during resync"
    );
    // Recovering via ResnapshotLoaded restores chain readiness and re-enables dispatch.
    let _ = c.step(
        Event::ResnapshotLoaded {
            epoch: c.world.chain.chain_epoch(),
            head: head_id(105, 6, 5, t),
            snap: Arc::new(DecodedPoolSnapshot::empty_placeholder(105)),
            from_fallback: false,
            refresh_senders: true,
            allow_lower_height: true,
        },
        t,
        103_000_000_000,
    );
    assert!(c.world.is_chain_ready());
    let recovered_cmds = c.step(Event::TimerTick, t, 104_000_000_000);
    assert!(
        recovered_cmds
            .iter()
            .any(|cmd| matches!(cmd, Command::SubmitTx(_))),
        "Core should resume dispatch after resnapshot recovery"
    );
}

#[test]
fn eth_call_at_block_hash_pins_eip1898_and_refuses_fallback_on_missing_block() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for i in 0..3 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let body = match i {
                    // Request 0: verifies EIP-1898 {"blockHash": "0x..."} succeeds directly.
                    0 => {
                        assert!(req.contains("\"blockHash\""), "expected EIP-1898 blockHash: {req}");
                        r#"{"jsonrpc":"2.0","id":1,"result":"0xcafe"}"#
                    }
                    // Request 1: RPC rejects unknown blockHash -> must NOT fall back to numeric tag!
                    1 => {
                        assert!(req.contains("\"blockHash\""), "expected EIP-1898 blockHash: {req}");
                        r#"{"jsonrpc":"2.0","id":2,"error":{"code":-32000,"message":"block not found"}}"#
                    }
                    // Request 2: unsupported param (-32602) -> triggers numeric fallback (not reached here if only 2 requests, keep for fallback test below).
                    _ => r#"{"jsonrpc":"2.0","id":3,"result":"0xbeef"}"#,
                };
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
                if i == 1 {
                    break;
                }
            }
        });

        let client = crate::rpc::RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        let ok = client
            .eth_call_at_block_hash([0x11; 20], &[0xaa], [0x22; 32], "0x65")
            .await
            .unwrap();
        assert_eq!(ok, vec![0xca, 0xfe]);

        let err = client
            .eth_call_at_block_hash([0x11; 20], &[0xaa], [0x33; 32], "0x65")
            .await;
        assert!(
            err.is_err(),
            "missing blockHash must fail rather than falling back to ambiguous numeric height"
        );
        let _ = server.await;
    });
}

#[test]
fn eth_call_at_block_hash_refuses_unverified_numeric_fallback_on_eip1898_rejection() {
    use carlo_venues::{PoolIdx, PoolKey, PoolPollRequest, RpcCallSpec};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let wrong_block_hash = format!("0x{}", "bb".repeat(32));
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut raw = [0u8; 4096];
                let n = socket.read(&mut raw).await.unwrap_or(0);
                let text = String::from_utf8_lossy(&raw[..n]);
                // Provider rejects EIP-1898 blockHash (-32602) and maps numeric height 0x65 to block B.
                let body = if text.contains("blockHash") {
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "error": {"code": -32602, "message": "invalid params, expected string"}
                    })
                } else {
                    serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "result": wrong_block_hash
                    })
                }
                .to_string();
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = socket.write_all(response.as_bytes()).await;
            }
        });

        let client = crate::rpc::RpcClient::new(vec![format!("http://{addr}")]).unwrap();
        // Direct hash-pinned call must fail rather than returning unverified bytes from block B.
        let direct = client
            .eth_call_at_block_hash([6; 20], &[1, 2, 3, 4], [0xaa; 32], "0x65")
            .await;
        assert!(
            direct.is_err(),
            "EIP-1898 rejection must fail closed rather than substituting numeric height"
        );

        // VenueRpcPoller::poll_batch_at_hash must return empty rather than attributing block B to A.
        let requests = vec![PoolPollRequest {
            pool_idx: PoolIdx(0),
            pool_key: PoolKey::Address([6; 20]),
            calls: vec![RpcCallSpec {
                tag: 1,
                to: [6; 20],
                calldata: vec![1, 2, 3, 4],
            }],
        }];
        let poller = crate::venues::VenueRpcPoller::default();
        let out = poller
            .poll_batch_at_hash(&client, [0xaa; 32], "0x65", requests)
            .await;
        assert!(
            out.is_empty(),
            "unverified numeric fallback data must never be accepted for a hash-pinned poll"
        );
        server.abort();
    });
}

// =============================================================================
// 61. Moose Depth Stream Review Regressions:
//     - Exclusive stream cache ownership (exact quotes never overwrite/resurrect)
//     - Wire-order stream application across block-height regressions
//     - Strict direction-wide `maxInput` sizing + gas band enforcement
//     - HTTP 429 `Retry-After` endpoint-wide exact-quote backoff
//     - O(1) per-pair depth dispatch skipping Maker and unrelated pairs
// =============================================================================

#[test]
fn moose_stream_exclusive_ownership_prevents_non_stream_overwrite_and_resurrection() {
    use crate::moose::{MooseDepthSnapshot, MooseGasBand};
    use crate::protocol::MooseDepthAnchorUpdate;

    let t0 = Instant::now();
    let now_ms = 1_750_000_000_000u64;
    let now_ns = now_ms * 1_000_000;
    let now_secs = now_ms / 1_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (mut world, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    world.moose_depths.clear();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    let mat_a = [0xaa; 32];
    let lane = MooseLaneDepth {
        max_input_raw: 5_000_000_000,
        start_offset_wad: 0,
        slope_wad_per_input: 100_000,
        quad_wad_per_input2: 0,
    };
    let stream_book = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        now_secs + 30,
        0xaa,
        vec![lane.clone()],
        vec![MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );

    let cmds = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: Arc::clone(&stream_book),
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "streamed executable depth must synchronously trigger TakerSwap SubmitTx"
    );

    // 1. Non-stream depth update even at a HIGHER block (101) must NOT overwrite streamed book A @ 100!
    let cur_epoch = core.world.chain.chain_epoch();
    let non_stream_101 = Arc::new(MooseDepthSnapshot {
        lanes: vec![lane],
        routes: vec![],
        simulation_block: 101,
        est_tx_gas: 1_500_000,
        est_execution_gas: 600_000,
        stream: None,
    });
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: cur_epoch,
            depth: non_stream_101,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let after_non_stream = core.world.fresh_moose_depth(pair_key).unwrap();
    assert_eq!(
        after_non_stream.depth.stream.as_ref().unwrap().material_id,
        mat_a
    );
    assert_eq!(after_non_stream.depth.simulation_block, 100);

    // 2. Subsequent stream anchor for mat_a @ block 102 MUST still apply cleanly!
    let sig_102 = make_test_plan_sig(5_000_000_000, 0x12);
    let _ = core.step(
        Event::MooseDepthAnchorUpdated(Box::new(MooseDepthAnchorUpdate {
            pair: pair_key,
            epoch: 0,
            material_id: mat_a,
            quote_id: [0x12; 32],
            deadline: now_secs + 35,
            block_number: 102,
            block_hash: [0x02; 32],
            head_time_unix_ms: now_ms + 300,
            plan_signature: sig_102,
        })),
        t0 + Duration::from_millis(300),
        now_ns + 300_000_000,
    );
    let after_anchor = core.world.fresh_moose_depth(pair_key).unwrap();
    assert_eq!(after_anchor.depth.simulation_block, 102);
    assert_eq!(after_anchor.depth.book_block(), 100);
    assert_eq!(
        after_anchor.depth.executable_plan().unwrap().plan_signature,
        sig_102
    );

    // 3. `MooseDepthUnavailable` withdraws direction cleanly and `MooseDepthReset` clears cache.
    let _ = core.step(
        Event::MooseDepthUnavailable { pair: pair_key },
        t0 + Duration::from_millis(350),
        now_ns + 350_000_000,
    );
    assert!(!core.world.moose_depths.contains_key(&pair_key));

    let _ = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: Arc::clone(&stream_book),
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert!(core.world.moose_depths.contains_key(&pair_key));
    let _ = core.step(
        Event::MooseDepthReset,
        t0 + Duration::from_millis(410),
        now_ns + 410_000_000,
    );
    assert!(core.world.moose_depths.is_empty());
}

#[test]
fn moose_stream_applies_block_regression_in_wire_order_so_anchors_stay_in_sync() {
    use crate::moose::MooseGasBand;
    use crate::protocol::MooseDepthAnchorUpdate;

    let t0 = Instant::now();
    let now_ms = 1_750_000_000_000u64;
    let now_ns = now_ms * 1_000_000;
    let now_secs = now_ms / 1_000;
    let cfg = base_config();
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let pair = ([0x01; 20], [0x02; 20]);
    let lane = MooseLaneDepth {
        max_input_raw: 5_000_000_000,
        start_offset_wad: 0,
        slope_wad_per_input: 100_000,
        quad_wad_per_input2: 0,
    };
    let make_stream_book = |mat_byte: u8, block: u64, ts_ms: u64| {
        make_executable_depth_snapshot(
            pair.0,
            pair.1,
            5_000_000_000,
            block,
            [block as u8; 32],
            ts_ms,
            now_secs + 30,
            mat_byte,
            vec![lane.clone()],
            vec![MooseGasBand {
                max_input_raw: 5_000_000_000,
                gas_limit: 600_000,
            }],
        )
    };

    // Material A @ block 100, followed by wire-order replacement material B @ block 99.
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: 0,
            depth: make_stream_book(0xaa, 100, now_ms),
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let _ = core.step(
        Event::MooseDepthUpdated {
            pair,
            epoch: 0,
            depth: make_stream_book(0xbb, 99, now_ms + 50),
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    let cur = core.world.fresh_moose_depth(pair).unwrap();
    assert_eq!(cur.depth.stream.as_ref().unwrap().material_id, [0xbb; 32]);
    assert_eq!(cur.depth.simulation_block, 99);
    assert_eq!(cur.depth.book_block(), 99);

    // Subsequent anchor for B @ block 101 MUST apply cleanly!
    let sig_101 = make_test_plan_sig(5_000_000_000, 0x65);
    let _ = core.step(
        Event::MooseDepthAnchorUpdated(Box::new(MooseDepthAnchorUpdate {
            pair,
            epoch: 0,
            material_id: [0xbb; 32],
            quote_id: [0x65; 32],
            deadline: now_secs + 35,
            block_number: 101,
            block_hash: [0x65; 32],
            head_time_unix_ms: now_ms + 400,
            plan_signature: sig_101,
        })),
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    let after = core.world.fresh_moose_depth(pair).unwrap();
    assert_eq!(after.depth.stream.as_ref().unwrap().material_id, [0xbb; 32]);
    assert_eq!(after.depth.simulation_block, 101);
    assert_eq!(after.depth.book_block(), 99);
    assert_eq!(after.depth.executable_plan().unwrap().quote_id, [0x65; 32]);
}

#[test]
fn moose_planner_enforces_direction_max_input_below_lane_sum_and_gas_bands() {
    use crate::moose::MooseGasBand;

    let t0 = Instant::now();
    let now_ms = 1_750_000_000_000u64;
    let now_ns = now_ms * 1_000_000;
    let now_secs = now_ms / 1_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.25),
        min_trade_usd: Some(10.0),
        max_trade_usd: Some(500.0),
    };
    let (mut world, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    world.moose_depths.clear();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Summed lane capacity = 100 USDC (60 + 40), but Moose direction maxInput = 40 USDC!
    let cap_raw: u128 = 40_000_000;
    let depth = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        cap_raw,
        100,
        [0x10; 32],
        now_ms,
        now_secs + 30,
        0xaa,
        vec![
            MooseLaneDepth {
                max_input_raw: 60_000_000,
                start_offset_wad: 0,
                slope_wad_per_input: 100,
                quad_wad_per_input2: 0,
            },
            MooseLaneDepth {
                max_input_raw: 40_000_000,
                start_offset_wad: 0,
                slope_wad_per_input: 100,
                quad_wad_per_input2: 0,
            },
        ],
        vec![
            MooseGasBand {
                max_input_raw: 20_000_000,
                gas_limit: 550_000,
            },
            MooseGasBand {
                max_input_raw: cap_raw,
                gas_limit: 720_000,
            },
        ],
    );

    assert_eq!(depth.direction_max_input_raw(), Some(cap_raw));
    assert_eq!(depth.estimate_engine_gas_for(20_000_000), Some(550_000));
    assert_eq!(depth.estimate_engine_gas_for(cap_raw), Some(720_000));
    assert_eq!(
        depth.estimate_engine_gas_for(cap_raw + 1),
        None,
        "amount exceeding advertised maxInput / gas bands must return None"
    );

    let cmds = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    let tx = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("capped opportunity must synchronously emit TakerSwap SubmitTx");
    let (_, _, swap_direct) = decode_submitted_moose_taker_inner(&tx.calldata);
    let (amount_in, _, _, _, _, _, exec_gas, sig_len) = decode_swap_direct_header(&swap_direct);
    assert_eq!(sig_len, 97);
    assert!(
        amount_in <= cap_raw,
        "planner requested {} raw input exceeding Moose direction maxInput {}",
        amount_in,
        cap_raw
    );
    assert_eq!(
        exec_gas, 720_000,
        "planner must select the covering gasBand for amount_in={amount_in}"
    );
}

#[test]
fn moose_executable_plan_enforces_anchor_reorg_lag_deadline_and_atomic_price_bundling() {
    use crate::moose::MooseGasBand;

    let t0 = Instant::now();
    let now_ms = 1_750_000_000_000u64;
    let now_ns = now_ms * 1_000_000;
    let now_secs = now_ms / 1_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = true;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };
    let (mut world, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    world.moose_depths.clear();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    let lane = vec![MooseLaneDepth {
        max_input_raw: 5_000_000_000,
        start_offset_wad: 0,
        slope_wad_per_input: 100_000,
        quad_wad_per_input2: 0,
    }];
    let bands = vec![MooseGasBand {
        max_input_raw: 5_000_000_000,
        gas_limit: 600_000,
    }];

    // 1. Reorged anchor blockHash contradicting active ProposalTree at block 100 ([0x10; 32]) -> BLOCKED!
    let reorged = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0xfe; 32], // contradicts active_block_hash_at(100) == [0x10; 32]!
        now_ms,
        now_secs + 30,
        0xa1,
        lane.clone(),
        bands.clone(),
    );
    let cmds_reorg = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: reorged,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert!(
        !cmds_reorg.iter().any(|c| matches!(c, Command::SubmitTx(_))),
        "reorged anchor blockHash contradicting ProposalTree must never submit"
    );

    // 2. Stale anchor lag (outside the 67-block window at head 100 -> anchor block 30) -> BLOCKED!
    let stale_lag = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        30,
        [0x30; 32],
        now_ms,
        now_secs + 30,
        0xa2,
        lane.clone(),
        bands.clone(),
    );
    let cmds_lag = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth: stale_lag,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        !cmds_lag.iter().any(|c| matches!(c, Command::SubmitTx(_))),
        "expired anchor must never submit"
    );

    // Bundled taker and independent maker actions can both be submitted.
    let valid_plan = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        now_secs + 30,
        0xa3,
        lane,
        bands,
    );
    core.world.moose_depths.insert(
        pair_key,
        CachedPairDepth {
            epoch: core.world.chain.chain_epoch(),
            depth: valid_plan,
            updated_at: t0 + Duration::from_millis(15),
        },
    );
    seed_mon_val(
        &mut core.world,
        0.051,
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let cmds_bundled = core.step(
        Event::SignalsUpdated {
            generation: 99,
            dirty_count: 1,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    let submitted: Vec<&TxDispatch> = cmds_bundled
        .iter()
        .filter_map(|c| match c {
            Command::SubmitTx(d) => Some(d.as_ref()),
            _ => None,
        })
        .collect();
    let price_pushes = submitted
        .iter()
        .filter(|d| d.kind == carlo_core::execution::TxKind::MakerPrices)
        .count();
    let taker_swaps: Vec<&&TxDispatch> = submitted
        .iter()
        .filter(|d| d.kind == carlo_core::execution::TxKind::TakerSwap)
        .collect();
    assert_eq!(
        price_pushes, 0,
        "the accepted bundle carries the identical price update"
    );
    assert_eq!(taker_swaps.len(), 1);
    let sel_bundled = function_selector("executeTakerWithPrices(address[],bytes,bytes,uint256)");
    assert_eq!(
        &taker_swaps[0].calldata[..4],
        &sel_bundled[..],
        "must emit atomic executeTakerWithPrices"
    );
}

#[test]
fn moose_depth_update_evaluates_only_affected_pair_and_skips_maker_and_unrelated_pairs() {
    use crate::moose::MooseGasBand;

    let t0 = Instant::now();
    let now_ms = 1_750_000_000_000u64;
    let now_ns = now_ms * 1_000_000;
    let now_secs = now_ms / 1_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    struct CountingRisk {
        maker_calls: Arc<AtomicUsize>,
        taker_calls: Arc<AtomicUsize>,
    }
    impl RiskPolicy for CountingRisk {
        fn name(&self) -> &'static str {
            "counting-risk"
        }
        fn evaluate_maker_prices(
            &mut self,
            world: &WorldState,
        ) -> anyhow::Result<crate::planning::PricePlan> {
            self.maker_calls.fetch_add(1, Ordering::Relaxed);
            crate::strategy::DefaultRiskPolicy::default().evaluate_maker_prices(world)
        }
        fn evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay {
            self.taker_calls.fetch_add(1, Ordering::Relaxed);
            crate::strategy::DefaultRiskPolicy::default().evaluate_taker_policy(world)
        }
    }

    let maker_calls = Arc::new(AtomicUsize::new(0));
    let taker_calls = Arc::new(AtomicUsize::new(0));
    cfg.taker.enabled = true;
    cfg.taker.min_trade_usd = 10.0;
    cfg.taker.max_trade_usd = 5_000.0;
    cfg.taker.pairs = vec![
        pair,
        TakerPairConfig {
            token_in: "WMON".to_owned(),
            token_out: "USDC".to_owned(),
            monte_market_rate_key: Some("wmon_usdc_rate".to_owned()),
            monte_onchain_price_in_key: None,
            monte_onchain_price_out_key: None,
            invert_rate: false,
            monte_strategy_id: None,
            taker_volume_buffer: Some(0.0),
            min_trade_usd: Some(25.0),
            max_trade_usd: Some(100.0),
        },
    ];
    let (pool, _) = sender_pool(2, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let snap = two_token_snap(100, 1);
    let pair_key = (snap.tokens[0].address, snap.tokens[1].address);
    let reverse_pair_key = (pair_key.1, pair_key.0);
    world
        .chain
        .seed_canonical(head_id(100, 0x10, 0x09, t0), Arc::new(snap), None, false)
        .unwrap();
    seed_mon_val(&mut world, 0.05, t0, now_ns);
    world.signals.apply_delta(
        SignalDelta::MarketRate {
            key: "usdc_wmon_rate".to_owned(),
            rate: 22.0,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        t0,
    );
    world.signals.apply_delta(
        SignalDelta::MarketRate {
            key: "wmon_usdc_rate".to_owned(),
            rate: 0.01,
            valid: true,
            source_timestamp_ns: Some(now_ns),
        },
        t0,
    );
    let strat = StandardStrategy::defaults(&cfg).with_risk_policy(CountingRisk {
        maker_calls: Arc::clone(&maker_calls),
        taker_calls: Arc::clone(&taker_calls),
    });
    let mut core = EngineCore::new(world, strat);

    let depth = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        now_secs + 30,
        0xaa,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );
    let rev_depth = make_executable_depth_snapshot(
        reverse_pair_key.0,
        reverse_pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        now_ms,
        now_secs + 30,
        0xbb,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );

    // Seed profitable cached depth for pair_key directly (without stepping strategy) so we can
    // prove unrelated/other-pair depth updates never rescan or size pair_key.
    core.world.moose_depths.insert(
        pair_key,
        crate::world::CachedPairDepth {
            epoch: core.world.chain.chain_epoch(),
            depth: Arc::clone(&depth),
            updated_at: t0,
        },
    );

    // 1. Feed 1,000 unconfigured subscribed directions: ZERO Maker calls and ZERO Taker policy calls!
    for i in 1u16..=1_000 {
        let mut tok_a = [0x90; 20];
        tok_a[18..20].copy_from_slice(&i.to_be_bytes());
        let unrelated_pair = (tok_a, [0x91; 20]);
        let cmds = core.step(
            Event::MooseDepthUpdated {
                pair: unrelated_pair,
                epoch: 0,
                depth: Arc::clone(&depth),
            },
            t0 + Duration::from_millis(10),
            now_ns + 10_000_000,
        );
        assert!(cmds.is_empty());
    }
    assert_eq!(
        maker_calls.load(Ordering::Relaxed),
        0,
        "unrelated depth updates must never trigger Maker pricing"
    );
    assert_eq!(
        taker_calls.load(Ordering::Relaxed),
        0,
        "unrelated depth updates must exit in O(1) without evaluating taker policy or sizing"
    );
    assert_eq!(core.world.moose_depths.len(), 1_001);

    // 2. Update configured reverse_pair_key (unprofitable): evaluates ONLY reverse_pair_key and
    //    must NOT scan or emit a swap for already-profitable sibling pair_key!
    let cmds_rev = core.step(
        Event::MooseDepthUpdated {
            pair: reverse_pair_key,
            epoch: 0,
            depth: rev_depth,
        },
        t0 + Duration::from_millis(12),
        now_ns + 12_000_000,
    );
    assert_eq!(maker_calls.load(Ordering::Relaxed), 0);
    assert_eq!(taker_calls.load(Ordering::Relaxed), 1);
    assert!(
        cmds_rev.is_empty(),
        "updating one configured pair must evaluate only that pair, not rescan sibling pairs"
    );

    // 3. Feed configured profitable pair_key: ZERO Maker calls, evaluates ONLY pair_key and fires!
    let cmds = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: 0,
            depth,
        },
        t0 + Duration::from_millis(15),
        now_ns + 15_000_000,
    );
    assert_eq!(
        maker_calls.load(Ordering::Relaxed),
        0,
        "MooseDepthUpdated with bundle_fresh_prices=false must not trigger Maker pricing"
    );
    assert_eq!(taker_calls.load(Ordering::Relaxed), 2);
    assert!(
        cmds.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "affected configured pair must synchronously emit TakerSwap SubmitTx"
    );
}

// =============================================================================
// 62. Confirmed Maker Shutdown Barrier in EngineCore:
//     - Tracks highest issued Lane-1 price_sequence across PushPrices
//     - Event::BeginMakerShutdown bumps epoch, cancels pending send_at tokens,
//       and rejects all subsequent PushPrices / Taker / RawTx / ExclusivePair
//       with ActionRejectReason::ShuttingDown
// =============================================================================

#[test]
fn begin_maker_shutdown_halts_trading_bumps_epoch_cancels_in_flight_and_tracks_issued_seq() {
    use crate::protocol::{MakerPriceAction, RawTxAction};
    use carlo_core::execution::{ActionRejectReason, SenderTier, TxRouteIntent};
    use std::sync::Mutex as StdMutex;

    struct ShutdownTestStrategy {
        emit_all_on_custom: bool,
        rejections: Arc<StdMutex<Vec<(u64, ActionRejectReason)>>>,
    }

    impl Strategy for ShutdownTestStrategy {
        fn name(&self) -> &'static str {
            "shutdown-test-strategy"
        }

        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if !matches!(event, Event::Custom(_) | Event::SignalsUpdated { .. }) {
                return;
            }
            let Some(head) = world.head() else { return };
            let Some(snap) = world.pool() else { return };
            let plan = crate::planning::PricePlan {
                packed_prices: vec![
                    carlo_core::wire::encode_price_usd(1.0).unwrap(),
                    carlo_core::wire::encode_price_usd(0.05).unwrap(),
                ],
                prices_usd: vec![1.0, 0.05],
                token_active: vec![true, true],
                effective_spreads_bps: vec![5.0, 5.0],
                sides_mask: 0x0f,
            };
            out.push(Action::PushPrices(MakerPriceAction {
                fallback_for_bundle: None,
                client_tag: 101,
                plan,
                lane_name: "regular",
                reason_label: "test".to_owned(),
                route: TxRouteIntent::DirectPga,
                target_block: head.block_number + 1,
                valid_until_block: head.block_number + 8,
                gas_limit: 120_000,
                priority_fee_wei: 1_000_000_000,
                max_fee_per_gas_wei: 100_000_000_000,
                max_effective_tip_cap: None,
                access_list: Vec::new(),
                send_at: Some(world.now + Duration::from_secs(5)),
                sender_tier: SenderTier::Any,
            }));
            if self.emit_all_on_custom {
                let make_raw = |tag: u64| RawTxAction {
                    client_tag: tag,
                    label: "custom-raw",
                    to: world.prop_amm,
                    calldata: vec![0xaa, 0xbb, 0xcc, 0xdd],
                    value_wei: 0,
                    gas_limit: 100_000,
                    priority_fee_wei: 1_000_000_000,
                    max_fee_per_gas_wei: 100_000_000_000,
                    max_effective_tip_cap: None,
                    route: TxRouteIntent::DirectPga,
                    access_list: Vec::new(),
                    target_block: head.block_number + 1,
                    send_at: None,
                    sender_tier: SenderTier::Any,
                    cancel: None,
                };
                out.push(Action::RawTx(make_raw(202)));
                out.push(Action::SubmitExclusivePair {
                    primary: Box::new(make_raw(303)),
                    fallback: Box::new(make_raw(304)),
                });
                let _ = snap;
            }
        }

        fn on_action_rejected(&mut self, client_tag: u64, reason: ActionRejectReason) {
            self.rejections.lock().unwrap().push((client_tag, reason));
        }
    }

    let t0 = Instant::now();
    let now_ns = 100_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(2, 0, 100);
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let rejections = Arc::new(StdMutex::new(Vec::new()));
    let mut core = EngineCore::new(
        world,
        ShutdownTestStrategy {
            emit_all_on_custom: false,
            rejections: Arc::clone(&rejections),
        },
    );
    let mut snap = two_token_snap(100, 1);
    snap.price_sequence = 7;
    core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(snap))
        .unwrap();

    // 1. Issue a PushPrices tx before shutdown: allocates sequence 8 and updates high-water mark!
    let cmds1 = core.step(Event::Custom(Box::new(())), t0, now_ns);
    assert_eq!(core.highest_issued_price_seq(), 8);
    assert!(!core.is_maker_shutdown_active());
    let cancel_token = cmds1
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(tx) => tx.cancel.clone(),
            _ => None,
        })
        .expect("pre-shutdown PushPrices must emit SubmitTx with cancel token");
    assert!(!cancel_token.load(Ordering::Acquire));

    // 2. Event::BeginMakerShutdown bumps epoch, cancels pending send_at token, and activates barrier.
    let epoch_before = core.world.chain.chain_epoch();
    let cmds_sd = core.step(
        Event::BeginMakerShutdown,
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(core.is_maker_shutdown_active());
    assert_eq!(core.highest_issued_price_seq(), 8);
    assert!(
        cancel_token.load(Ordering::Acquire),
        "BeginMakerShutdown must cancel pending send_at tokens"
    );
    assert!(
        cmds_sd
            .iter()
            .any(|c| matches!(c, Command::BumpEpoch(e) if *e > epoch_before)),
        "BeginMakerShutdown must emit Command::BumpEpoch to abort queued TxBroadcaster jobs"
    );

    // 3. Subsequent PushPrices / RawTx / SubmitExclusivePair are ALL rejected with ShuttingDown!
    core.strategy.emit_all_on_custom = true;
    let cmds_after = core.step(
        Event::SignalsUpdated {
            generation: 1,
            dirty_count: 1,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    assert!(
        !cmds_after
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_))),
        "no transactions may be dispatched after Event::BeginMakerShutdown"
    );
    let rej = rejections.lock().unwrap().clone();
    assert_eq!(
        rej,
        vec![
            (101, ActionRejectReason::ShuttingDown),
            (202, ActionRejectReason::ShuttingDown),
            (303, ActionRejectReason::ShuttingDown),
            (304, ActionRejectReason::ShuttingDown),
        ]
    );
}

#[test]
fn stale_resnapshot_retry_deadline_clears_when_block_restores_sync() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(2, 0, 100);
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x09, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    // Force an unsynced resnapshot request via a gap block without snapshot, then fail it to arm
    // `next_resnap_retry_at`.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(105, 0x15, 0x14, t0 + Duration::from_millis(50)),
                snapshot: None,
                logs: vec![],
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    assert!(!core.world.is_chain_ready());
    let _ = core.step(
        Event::ResnapshotFailed {
            epoch: core.world.chain.chain_epoch(),
            reason: "rpc timeout".to_owned(),
        },
        t0 + Duration::from_millis(60),
        now_ns + 60_000_000,
    );
    assert!(core.next_deadline().is_some());

    // A full-snapshot block restores sync BEFORE the retry timer runs -> the stale retry deadline
    // must be cleared so `next_deadline()` never stays stuck in the past!
    let t_restore = t0 + Duration::from_secs(10);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(106, 0x16, 0x15, t_restore),
                snapshot: Some(Box::new(two_token_snap(106, 2))),
                logs: vec![],
            },
            from_fallback: false,
        },
        t_restore,
        now_ns + 10_000_000_000,
    );
    assert!(core.world.is_chain_ready());
    if let Some(dl) = core.next_deadline() {
        assert!(
            dl >= t_restore,
            "next_deadline() must not remain stuck in the past after sync recovery"
        );
    }
}

#[test]
fn unencodable_fresh_valuation_pulls_sides_instead_of_freezing_price_lane() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let cfg = base_config();
    // Feed a fresh, valid, finite valuation that exceeds the onchain u64 price encoding range!
    for &bad_px in &[1e18_f64, 1e-13_f64] {
        let (pool, _) = sender_pool(2, 0, 100);
        let mut w = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        w.chain
            .seed_canonical(
                head_id(100, 0x10, 0x09, t0),
                Arc::new(two_token_snap(100, 1)),
                None,
                false,
            )
            .unwrap();
        seed_mon_val(&mut w, bad_px, t0, now_ns);
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let cmds = core.step(
            Event::SignalsUpdated {
                generation: 1,
                dirty_count: 1,
            },
            t0,
            now_ns,
        );
        let tx = cmds
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(t) if t.kind == carlo_core::execution::TxKind::MakerPrices => {
                    Some(t)
                }
                _ => None,
            })
            .unwrap_or_else(|| {
                panic!("unencodable valuation {bad_px:e} must still publish urgent side pull")
            });
        // Decode real sides_mask at Word 0 bits 17..81 (pushPrices(bytes) ABI header starts at byte 68):
        // USDC (token 0) stays open (bits 0..1 = 0b11), WMON (token 1) MUST be closed (bits 2..3 = 0b00)!
        let payload_offset = 4 + 32 + 32;
        assert!(tx.calldata.len() >= payload_offset + 32);
        let mut hdr = [0u8; 32];
        hdr.copy_from_slice(&tx.calldata[payload_offset..payload_offset + 32]);
        let sides_mask = carlo_core::wire::Word(hdr).get_u64(17, 64);
        assert_eq!(
            sides_mask & 0b11,
            0b11,
            "healthy USDC sides must stay open for bad_px={bad_px:e}"
        );
        assert_eq!(
            (sides_mask >> 2) & 0b11,
            0b00,
            "compromised WMON sides must be pulled closed for bad_px={bad_px:e}"
        );
    }
}

#[test]
fn live_taker_respects_shadow_mode_and_retries_without_a_timer() {
    use crate::protocol::{RiskAction, WrapperAction};
    use crate::strategy::TakerPlanner;
    use carlo_core::execution::{ActionRejectReason, TxFeeQuote};

    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(200.0),
    };

    // 1. Onchain `snap.shadow_mode == true` disables live taker planner & rejects live ExecuteTaker
    //    with `ShadowModeBlocked`, while `ShadowMode::Onchain` keeps simulation enabled.
    {
        let cfg = base_config();
        let (mut w, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
        let mut snap = (**w.pool().unwrap()).clone();
        snap.shadow_mode = true;
        w.chain
            .seed_canonical(head_id(101, 0x11, 0x10, t0), Arc::new(snap.clone()), None, true)
            .unwrap();
        let planner = crate::strategy::MooseTakerPlanner::default();
        assert!(
            !planner.is_enabled(&w),
            "live taker planner must disable when onchain shadow_mode is true"
        );
        w.shadow_mode = ShadowMode::Onchain;
        assert!(
            planner.is_enabled(&w),
            "onchain shadow simulation must stay enabled when onchain shadow_mode is true"
        );
    }

    // Rejections due to insufficient funds leave the next pass eligible.
    {
        struct CountingRejectWrapper {
            inner: StandardStrategy,
            taker_rejects: Arc<AtomicUsize>,
        }
        impl Strategy for CountingRejectWrapper {
            fn name(&self) -> &'static str {
                "counting-reject-wrapper"
            }
            fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
                self.inner.on_event(world, event, out);
            }
            fn on_action_rejected_with_actions(
                &mut self,
                world: &WorldState,
                client_tag: u64,
                reason: ActionRejectReason,
                out: &mut ActionBuf,
            ) {
                // MooseTakerPlanner tags its actions in the `1 << 62` namespace (distinct from
                // Maker/Risk/Wrapper actions).
                if client_tag >= (1u64 << 62) && reason == ActionRejectReason::InsufficientFunds {
                    self.taker_rejects.fetch_add(1, Ordering::Relaxed);
                }
                self.inner
                    .on_action_rejected_with_actions(world, client_tag, reason, out);
            }
        }

        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        let (mut w, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
        // Set all sender EOA balances to 0 wei -> Core rejects ExecuteTaker as InsufficientFunds!
        if let Some(sp) = w.senders.as_mut() {
            let addrs: Vec<[u8; 20]> = sp.addresses().to_vec();
            for addr in addrs {
                sp.reconcile_rpc_snapshot(SenderAccountSnapshot {
                    address: addr,
                    latest_nonce: 0,
                    pending_nonce: 0,
                    balance_wei: 0,
                    block_number: 100,
                });
            }
        }
        let rejects = Arc::new(AtomicUsize::new(0));
        let mut core = EngineCore::new(
            w,
            CountingRejectWrapper {
                inner: StandardStrategy::defaults(&cfg),
                taker_rejects: Arc::clone(&rejects),
            },
        );
        for step_i in 0..6u64 {
            let ts = t0 + Duration::from_millis(step_i * 50);
            let ts_ns = now_ns + step_i * 50_000_000;
            let cmds = core.step(
                Event::SignalsUpdated {
                    generation: step_i + 1,
                    dirty_count: 1,
                },
                ts,
                ts_ns,
            );
            assert!(!cmds.iter().any(|c| matches!(c, Command::SubmitTx(_))));
        }
        assert_eq!(
            rejects.load(Ordering::Relaxed),
            6,
            "an unsent attempt must not delay another attempt"
        );
    }

    // A changed mark does not prevent repricing against a valid stored price.
    {
        struct CountingPricer {
            calls: Arc<AtomicUsize>,
        }
        impl ExecutionPricer for CountingPricer {
            fn name(&self) -> &'static str {
                "counting-pricer"
            }
            fn price_maker(
                &mut self,
                world: &WorldState,
                route: &UpdateRoute,
                target_block: u64,
                valid_until_block: u64,
                gas_limit: u64,
                fastlane_available: Option<bool>,
            ) -> carlo_core::execution::MakerExecutionPrice {
                DefaultExecutionPricer.price_maker(
                    world,
                    route,
                    target_block,
                    valid_until_block,
                    gas_limit,
                    fastlane_available,
                )
            }
            fn price_maintenance(
                &mut self,
                world: &WorldState,
                kind: carlo_core::execution::MaintenanceTxKind,
                gas_limit: u64,
            ) -> TxFeeQuote {
                DefaultExecutionPricer.price_maintenance(world, kind, gas_limit)
            }
            fn price_taker(
                &mut self,
                world: &WorldState,
                pair_label: &str,
                target_block: u64,
                inputs: carlo_core::taker::TakerFireInputs,
            ) -> carlo_core::taker::TakerFireDecision {
                self.calls.fetch_add(1, Ordering::Relaxed);
                DefaultExecutionPricer.price_taker(world, pair_label, target_block, inputs)
            }
        }

        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        let (mut w, _) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
        // Diverge live WMON mark (0.052) from onchain mark (0.05) while bundle_fresh_prices=false.
        seed_mon_val(&mut w, 0.052, t0, now_ns);
        let pricer_calls = Arc::new(AtomicUsize::new(0));
        let mut core = EngineCore::new(
            w,
            StandardStrategy::defaults(&cfg).with_pricer(CountingPricer {
                calls: Arc::clone(&pricer_calls),
            }),
        );
        for step_i in 0..4u64 {
            let ts = t0 + Duration::from_millis(step_i * 50);
            let ts_ns = now_ns + step_i * 50_000_000;
            let _ = core.step(Event::TimerTick, ts, ts_ns);
        }
        assert!(
            pricer_calls.load(Ordering::Relaxed) >= 4,
            "each event should reprice regardless of small stored price differences"
        );
    }

    // 4. Non-price maker lanes (PushRiskParams, PushWrappers, SyncXStocks) must report
    //    `on_action_rejected` instead of dropping silently when the pool is paused!
    {
        struct NonPriceRejStrat {
            reasons: Vec<ActionRejectReason>,
        }
        impl Strategy for NonPriceRejStrat {
            fn name(&self) -> &'static str {
                "non_price_rej"
            }
            fn on_event(&mut self, _: &WorldState, ev: &Event, out: &mut ActionBuf) {
                if matches!(ev, Event::TimerTick) {
                    let fee = TxFeeQuote {
                        priority_fee_wei: 1_000_000_000,
                        max_fee_per_gas_wei: 60_000_000_000,
                    };
                    out.push(Action::PushRisk(RiskAction {
                        risk_sequence: 2,
                        registry_generation: 1,
                        payload: vec![0u8; 32],
                        gas_limit: 500_000,
                        fee,
                        shorts_rev: None,
                        clears_capital_refresh: false,
                    }));
                    out.push(Action::PushWrappers(WrapperAction {
                        wrapper_sequence: 2,
                        registry_generation: 1,
                        payload: vec![0u8; 32],
                        gas_limit: 500_000,
                        fee,
                    }));
                    out.push(Action::SyncXStocks {
                        updates: vec![([0x01; 20], 1_000_000_000_000_000_000)],
                        fee,
                        gas_limit: 200_000,
                    });
                }
            }
            fn on_action_rejected(&mut self, _: u64, reason: ActionRejectReason) {
                self.reasons.push(reason);
            }
        }
        let cfg = base_config();
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            None, // no sender pool -> SyncXStocks rejects with SenderUnavailable
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(world, NonPriceRejStrat { reasons: Vec::new() });
        let mut paused_snap = two_token_snap(100, 1);
        paused_snap.paused = true;
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(paused_snap))
            .unwrap();
        let _ = core.step(Event::TimerTick, t0, now_ns);
        assert_eq!(
            core.strategy.reasons,
            vec![
                ActionRejectReason::PoolPaused,
                ActionRejectReason::PoolPaused,
                ActionRejectReason::SenderUnavailable,
            ]
        );
    }
}

#[test]
fn pre_broadcast_timeout_quarantines_sender_preserves_late_broadcast_and_respects_send_at() {
    use crate::protocol::RawTxAction;
    use carlo_core::execution::{ActionRejectReason, SenderTier, TxRouteIntent};

    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;

    struct RawSchedStrat {
        next_action: Option<RawTxAction>,
        broadcasts: Vec<[u8; 32]>,
        rejections: Vec<(u64, ActionRejectReason)>,
    }
    impl Strategy for RawSchedStrat {
        fn name(&self) -> &'static str {
            "raw_sched"
        }
        fn on_event(&mut self, _: &WorldState, _: &Event, out: &mut ActionBuf) {
            if let Some(a) = self.next_action.take() {
                out.push(Action::RawTx(a));
            }
        }
        fn on_tx_broadcast(&mut self, tx_hash: [u8; 32], _: u64, _: Instant, _: bool) {
            self.broadcasts.push(tx_hash);
        }
        fn on_action_rejected(&mut self, tag: u64, reason: ActionRejectReason) {
            self.rejections.push((tag, reason));
        }
    }

    let make_raw = |tag: u64, send_at: Option<Instant>| RawTxAction {
        client_tag: tag,
        label: "custom-raw",
        to: [0x99; 20],
        calldata: vec![0xde, 0xad, 0xbe, 0xef],
        value_wei: 0,
        gas_limit: 100_000,
        priority_fee_wei: 1_000_000_000,
        max_fee_per_gas_wei: 60_000_000_000,
        max_effective_tip_cap: None,
        route: TxRouteIntent::DirectPga,
        access_list: Vec::new(),
        target_block: 101,
        send_at,
        sender_tier: SenderTier::Any,
        cancel: None,
    };

    // Part A: Single sender at nonce 9, receipt_timeout_secs = 1.
    // Timed-out unhashed tx MUST quarantine sender (no nonce-9 reuse before reconciliation!)
    // and preserve dispatch tracking so a late TxBroadcast still attaches cleanly.
    {
        let mut cfg = base_config();
        cfg.runtime.receipt_timeout_secs = 1;
        let (pool, addrs) = sender_pool(1, 9, 100);
        let sender = addrs[0];
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(
            world,
            RawSchedStrat {
                next_action: Some(make_raw(1, None)),
                broadcasts: Vec::new(),
                rejections: Vec::new(),
            },
        );
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(two_token_snap(100, 1)))
            .unwrap();
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let d1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(d.clone()),
                _ => None,
            })
            .expect("first raw tx dispatches on nonce 9");
        assert_eq!(d1.assignment.nonce, 9);

        // At t0 + 2s (> 1s timeout), sweeper quarantines sender & requests assignment-scoped poll.
        let t2 = t0 + Duration::from_secs(2);
        let c2 = core.step(Event::TimerTick, t2, now_ns + 2_000_000_000);
        assert!(
            c2.iter().any(|c| matches!(
                c,
                Command::PollSenders { targets, .. }
                    if targets.iter().any(|&(a, obs)| a == sender && obs == Some(d1.assignment.assignment_id))
            )),
            "pre-broadcast timeout must request assignment-scoped PollSenders"
        );

        // Before reconciliation returns, a second action MUST NOT acquire nonce 9!
        core.strategy.next_action = Some(make_raw(2, None));
        let c3 = core.step(Event::TimerTick, t2 + Duration::from_millis(50), now_ns + 2_050_000_000);
        assert!(
            !c3.iter().any(|c| matches!(c, Command::SubmitTx(_))),
            "quarantined sender must not reuse nonce 9 before reconciliation"
        );
        assert!(
            core.strategy.rejections.iter().any(|&(tag, _)| tag == 2),
            "second action must be rejected while sender is quarantined"
        );

        // Late TxBroadcast arrives for dispatch 1: original tracking MUST still be intact!
        let late_hash = [0xab; 32];
        let _ = core.step(
            Event::TxBroadcast {
                dispatch_id: d1.dispatch_id,
                client_tag: 1,
                sender,
                nonce: 9,
                tx_hash: late_hash,
                sent_at: t2 + Duration::from_millis(100),
                returned_at: t2 + Duration::from_millis(100),
                effective_fee_cap: d1.assignment.effective_fee_cap,
                effective_tip_cap: d1.assignment.effective_tip_cap,
            },
            t2 + Duration::from_millis(100),
            now_ns + 2_100_000_000,
        );
        assert_eq!(core.strategy.broadcasts, vec![late_hash]);
        assert_eq!(
            core.world
                .in_flight
                .get_by_id(d1.dispatch_id)
                .and_then(|t| t.tx_hash),
            Some(late_hash)
        );
    }

    // Part B: If TxBroadcast NEVER arrives and PollSenders reports pending_nonce=10 (tx reached
    // mempool), reconciliation retires the timed-out entry AND enforces replacement bump on nonce 9!
    {
        let mut cfg = base_config();
        cfg.runtime.receipt_timeout_secs = 1;
        let (pool, addrs) = sender_pool(1, 9, 100);
        let sender = addrs[0];
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(
            world,
            RawSchedStrat {
                next_action: Some(make_raw(1, None)),
                broadcasts: Vec::new(),
                rejections: Vec::new(),
            },
        );
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(two_token_snap(100, 1)))
            .unwrap();
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let d1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(d.clone()),
                _ => None,
            })
            .unwrap();
        let t2 = t0 + Duration::from_secs(2);
        let _ = core.step(Event::TimerTick, t2, now_ns + 2_000_000_000);
        // Reconcile with pending_nonce = 10 > latest_nonce = 9 (mempool has the timed-out tx).
        let _ = core.step(
            Event::SendersPolled {
                snapshots: vec![(
                    SenderAccountSnapshot {
                        address: sender,
                        latest_nonce: 9,
                        pending_nonce: 10,
                        balance_wei: 100_000_000_000_000_000_000,
                        block_number: 101,
                    },
                    Some(d1.assignment.assignment_id),
                )],
            },
            t2 + Duration::from_millis(50),
            now_ns + 2_050_000_000,
        );
        assert!(core.world.in_flight.get_by_id(d1.dispatch_id).is_none());
        core.strategy.next_action = Some(make_raw(2, None));
        let c_repl = core.step(
            Event::TimerTick,
            t2 + Duration::from_millis(100),
            now_ns + 2_100_000_000,
        );
        let d2 = c_repl
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(d.clone()),
                _ => None,
            })
            .expect("after reconciliation sender can submit replacement");
        assert!(
            d2.assignment.effective_fee_cap > d1.assignment.effective_fee_cap,
            "replacement after mempool-confirmed timeout must enforce fee bump"
        );
    }

    // Part C: Legitimately scheduled tx (`send_at = t0 + 3s`, `receipt_timeout_secs = 1`) MUST NOT
    // be cancelled or quarantined at `t0 + 2s` before its scheduled release time!
    {
        let mut cfg = base_config();
        cfg.runtime.receipt_timeout_secs = 1;
        let (pool, _) = sender_pool(1, 9, 100);
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(
            world,
            RawSchedStrat {
                next_action: Some(make_raw(1, Some(t0 + Duration::from_secs(3)))),
                broadcasts: Vec::new(),
                rejections: Vec::new(),
            },
        );
        core.seed_initial_state(head_id(100, 0x10, 0x09, t0), Arc::new(two_token_snap(100, 1)))
            .unwrap();
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let d1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(d.clone()),
                _ => None,
            })
            .unwrap();
        let cancel_flag = d1.cancel.clone().unwrap();

        // At t0 + 2s (before send_at = t0 + 3s), cancel flag MUST stay false!
        let _ = core.step(
            Event::TimerTick,
            t0 + Duration::from_secs(2),
            now_ns + 2_000_000_000,
        );
        assert!(
            !cancel_flag.load(Ordering::Acquire),
            "pre-broadcast watchdog must not cancel a scheduled tx before its send_at + timeout"
        );

        // Past send_at + timeout (t0 + 4.1s), watchdog DOES engage.
        let _ = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(4_100),
            now_ns + 4_100_000_000,
        );
        assert!(cancel_flag.load(Ordering::Acquire));
    }
}

#[test]
fn taker_failures_and_fills_do_not_freeze_same_or_other_pairs() {
    use crate::strategy::TakerPlanner;
    use carlo_core::execution::ActionRejectReason;

    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let pair_fwd = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    let build_two_pair_world = || {
        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        let (mut w, fwd_key) = setup_taker_world(cfg.clone(), pair_fwd.clone(), t0, now_ns, 22.0);
        let (pool3, _) = sender_pool(3, 0, 100);
        w.senders = Some(pool3);
        let rev_key = (fwd_key.1, fwd_key.0);
        let mut cfg2 = (*w.cfg).clone();
        cfg2.taker.pairs.push(TakerPairConfig {
            token_in: "WMON".to_owned(),
            token_out: "USDC".to_owned(),
            monte_market_rate_key: Some("wmon_usdc_rate".to_owned()),
            ..pair_fwd.clone()
        });
        w.cfg = Arc::new(cfg2.clone());
        w.rebind_signals();
        w.signals
            .set_market_rate("wmon_usdc_rate", 0.055, true, t0, Some(now_ns));
        w.moose_depths.insert(
            rev_key,
            CachedPairDepth {
                epoch: w.chain.chain_epoch(),
                depth: make_executable_depth_snapshot(
                    rev_key.0,
                    rev_key.1,
                    100_000_000_000_000_000_000_000,
                    100,
                    [0x10; 32],
                    now_ns / 1_000_000,
                    (now_ns / 1_000_000_000) + 120,
                    0xab,
                    vec![MooseLaneDepth {
                        max_input_raw: 100_000_000_000_000_000_000_000,
                        start_offset_wad: 0,
                        slope_wad_per_input: 0,
                        quad_wad_per_input2: 0,
                    }],
                    vec![crate::moose::MooseGasBand {
                        max_input_raw: 100_000_000_000_000_000_000_000,
                        gas_limit: 600_000,
                    }],
                ),
                updated_at: t0,
            },
        );
        (w, cfg2, fwd_key, rev_key)
    };

    // Part A: Pair A lands onchain WITHOUT TakerExecutionCompleted (lost arb race / RelayBidFailed).
    {
        let (mut w, cfg, _, rev_key) = build_two_pair_world();
        // Hold back Pair B's depth until after Pair A's lost-race inclusion reconciles so Pair B
        // does not fire prematurely on the `Block 101` step before Pair A's receipt arrives.
        let rev_depth = w.moose_depths.remove(&rev_key).unwrap();
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let tx1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d.clone())
                }
                _ => None,
            })
            .expect("first pair must emit TakerSwap");
        let tx1_hash = [0x41; 32];
        let _ = core.step(
            Event::TxBroadcast {
                dispatch_id: tx1.dispatch_id,
                client_tag: tx1.client_tag,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                tx_hash: tx1_hash,
                sent_at: t0 + Duration::from_millis(1),
                returned_at: t0 + Duration::from_millis(1),
                effective_fee_cap: tx1.assignment.effective_fee_cap,
                effective_tip_cap: tx1.assignment.effective_tip_cap,
            },
            t0 + Duration::from_millis(1),
            now_ns + 1_000_000,
        );
        // Confirm tx1 with status = true and mainnet-style AuctionHandler `RelayBidFailed` log
        // (no TakerExecutionCompleted -> filled = false).
        let fastlane_auction = parse_address(&cfg.contract.fastlane_auction_address).unwrap();
        let relay_bid_failed_log = ChainLog {
            address: fastlane_auction,
            topics: vec![[0xbe; 32]],
            data: vec![],
        };
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(9)),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(9),
            now_ns + 9_000_000,
        );
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: tx1_hash,
                    sender: tx1.assignment.address,
                    nonce: tx1.assignment.nonce,
                    block_number: 101,
                    proposal_id: Some([0x11; 32]),
                    tx_index: Some(0),
                    status: true,
                    gas_used: tx1.gas_limit,
                    gas_limit: Some(tx1.gas_limit),
                    effective_gas_price: 100_000_000_000,
                    logs: vec![relay_bid_failed_log],
                    metadata: None,
                }),
                from_fallback: false,
            },
            t0 + Duration::from_millis(10),
            now_ns + 10_000_000,
        );
        assert!(
            core.world.in_flight.get_by_id(tx1.dispatch_id).is_none(),
            "lost taker race tx1 must reconcile immediately"
        );
        let c2 = core.step(
            Event::MooseDepthUpdated {
                pair: rev_key,
                epoch: core.world.chain.chain_epoch(),
                depth: rev_depth.depth,
            },
            t0 + Duration::from_millis(11),
            now_ns + 11_000_000,
        );
        assert!(
            c2.iter().any(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
            )),
            "lost taker race on pair A must NOT pause pair B via global backoff"
        );
    }

    // A transport failure only affects the relevant assignment.
    {
        let (w, cfg, _, _) = build_two_pair_world();
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let tx1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitBatch(ds) => ds.first(),
                _ => None,
            })
            .expect("first pair must emit TakerSwap");
        let _ = core.step(
            Event::TxBroadcastFailed {
                dispatch_id: tx1.dispatch_id,
                client_tag: tx1.client_tag,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                aborted_by_epoch: false,
                failure_kind: TxFailureKind::Rejected,
                error: "transport error".to_owned(),
                fee_cap: tx1.assignment.effective_fee_cap,
                tip_cap: tx1.assignment.effective_tip_cap,
                tx_hash: None,
                sent_at: None,
                returned_at: None,
            },
            t0 + Duration::from_millis(2),
            now_ns + 2_000_000,
        );
        let c2 = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(3),
            now_ns + 3_000_000,
        );
        assert!(
            c2.iter()
                .any(|c| matches!(c, Command::SubmitBatch(_) | Command::SubmitTx(_))),
            "transport failure must not block subsequent submissions"
        );
    }

    // Rejections, submission failures and fills must not veto the next evaluation.
    {
        let (w, _, fwd_key, _) = build_two_pair_world();
        let mut planner = crate::strategy::MooseTakerPlanner::new();
        let mut risk = crate::strategy::DefaultRiskPolicy::new();
        let mut pricer = crate::strategy::DefaultExecutionPricer::new();
        let mut sched = crate::strategy::DefaultSendScheduler::new();
        let mut out = ActionBuf::with_capacity(4);
        for reason in [
            ActionRejectReason::InsufficientFunds,
            ActionRejectReason::TipCapExceeded,
            ActionRejectReason::SenderUnavailable,
        ] {
            planner.on_action_rejected(1, reason, t0);
            planner.on_dispatch_error(fwd_key, t0);
            planner.on_tx_confirmed_at_block(fwd_key, true, Some(101), w.chain.chain_epoch(), t0);
            planner.plan(&w, &mut risk, &mut pricer, &mut sched, &mut out);
            assert!(!out.is_empty());
            out.clear();
        }
    }
}

#[test]
fn maker_reconciles_late_and_failed_publications_without_penalty() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let mut cfg = base_config();
    cfg.cadence.regular.max_blocks = Some(8);
    cfg.cadence.regular.price_move_bps = Some(100.0);
    cfg.cadence.regular.spread_move_pct = Some(1000.0);
    cfg.cadence.fastlane.enabled = true;
    cfg.cadence.fastlane.triggers.price_move_bps = Some(200.0);
    cfg.cadence.fastlane.triggers.spread_move_pct = Some(1000.0);

    let (pool, addrs) = sender_pool(2, 0, 100);
    let mut w = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let snap = two_token_snap(100, 1);
    w.chain
        .seed_canonical(head_id(100, 0x10, 0x09, t0), Arc::new(snap), None, false)
        .unwrap();
    seed_mon_val(&mut w, 0.05, t0, now_ns);
    let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));

    let advance_block = |core: &mut EngineCore<StandardStrategy>,
                         num: u64,
                         id_b: u8,
                         parent_b: u8,
                         ms: u64| {
        let ts = t0 + Duration::from_millis(ms);
        core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(num, id_b, parent_b, ts),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            ts,
            now_ns + ms * 1_000_000,
        )
    };

    let insert_price_inflight = |core: &mut EngineCore<StandardStrategy>,
                                 dispatch_id: u64,
                                 nonce: u64,
                                 tx_hash: [u8; 32],
                                 seq: u16,
                                 target_block: u64,
                                 valid_until_block: u64,
                                 is_fastlane: bool,
                                 now: Instant| {
        core.world.in_flight.insert(crate::world::InFlightTx {
            dispatch_id,
            client_tag: dispatch_id,
            kind: carlo_core::execution::TxKind::MakerPrices,
            sender: addrs[0],
            nonce,
            tx_hash: Some(tx_hash),
            created_at: now,
            broadcast_at: Some(now),
            target_block,
            effective_fee_cap: 200_000_000_000,
            effective_tip_cap: 1_000_000_000,
            is_fastlane,
            publication_lane: Some(crate::tracker::LANE_PRICES),
            publication_seq: Some(seq),
            publication_lane_seq: None,
            publication_registry_generation: Some(1),
            publication_valid_until_block: Some(valid_until_block),
            publication_sides_mask: Some(0x0f),
            risk_meta: None,
            taker_pair: None,
            receipt_poll_in_flight: false,
            early_booking: None,
            cancel: None,
        });
        core.world
            .publications
            .pending_prices
            .push(crate::tracker::PendingPriceTx {
                conditional: false,
                dispatch_id,
                tx_hash: Some(tx_hash),
                sender: addrs[0],
                nonce,
                sequence: seq,
                registry_generation: 1,
                valid_until_block,
                submitted_block: target_block.saturating_sub(1),
                sides_mask: 0x0f,
                prices_usd: vec![1.0, 0.05],
            });
    };

    // Advance blocks 101..102 so proposal [0x12; 32] is active in ProposalTree.
    let _ = advance_block(&mut core, 101, 0x11, 0x10, 5);
    let _ = advance_block(&mut core, 102, 0x12, 0x11, 8);

    // 1. Late FastLane landing (`inc.block_number > target_block`, status = false) -> NO backoff!
    insert_price_inflight(&mut core, 1, 0, [0x51; 32], 2, 101, 105, true, t0);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x51; 32],
                sender: addrs[0],
                nonce: 0,
                block_number: 102,
                proposal_id: Some([0x12; 32]),
                tx_index: Some(0),
                status: false,
                gas_used: 150_000,
                gas_limit: Some(150_000),
                effective_gas_price: 100_000_000_000,
                logs: vec![],
                metadata: None,
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        core.world.in_flight.get_by_id(1).is_none(),
        "late FastLane inclusion must reconcile immediately on active proposal 102"
    );

    // Advance blocks 103..104 so proposal [0x14; 32] is active in ProposalTree.
    let _ = advance_block(&mut core, 103, 0x13, 0x12, 15);
    let _ = advance_block(&mut core, 104, 0x14, 0x13, 18);

    // 2. Expired direct landing (`inc.block_number > valid_until_block`, status = false) -> NO backoff!
    insert_price_inflight(&mut core, 2, 1, [0x52; 32], 3, 102, 103, false, t0);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x52; 32],
                sender: addrs[0],
                nonce: 1,
                block_number: 104,
                proposal_id: Some([0x14; 32]),
                tx_index: Some(0),
                status: false,
                gas_used: 150_000,
                gas_limit: Some(150_000),
                effective_gas_price: 100_000_000_000,
                logs: vec![],
                metadata: None,
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );
    assert!(
        core.world.in_flight.get_by_id(2).is_none(),
        "expired direct inclusion must reconcile immediately on active proposal 104"
    );

    // Advance block 105 so proposal [0x15; 32] is active in ProposalTree.
    let _ = advance_block(&mut core, 105, 0x15, 0x14, 25);

    // 3. Mainnet FastLane `RelayBidFailed` (outer status = true, AuctionHandler log present,
    //    no MakerPageUpdated from PropAMM) -> NO backoff!
    let fastlane_auction = parse_address(&cfg.contract.fastlane_auction_address).unwrap();
    insert_price_inflight(&mut core, 3, 2, [0x53; 32], 4, 105, 108, true, t0);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x53; 32],
                sender: addrs[0],
                nonce: 2,
                block_number: 105,
                proposal_id: Some([0x15; 32]),
                tx_index: Some(0),
                status: true,
                gas_used: 150_000,
                gas_limit: Some(150_000),
                effective_gas_price: 100_000_000_000,
                logs: vec![ChainLog {
                    address: fastlane_auction,
                    topics: vec![[0xbe; 32]],
                    data: vec![],
                }],
                metadata: None,
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(30),
        now_ns + 30_000_000,
    );
    assert!(
        core.world.in_flight.get_by_id(3).is_none(),
        "mainnet RelayBidFailed inclusion must reconcile immediately on active proposal 105"
    );

    // 3b. On-time FastLane outer revert (`is_fastlane = true`, `block_number <= target_block`,
    //     status = false) does not penalize subsequent publications.
    insert_price_inflight(&mut core, 35, 25, [0x55; 32], 5, 105, 108, true, t0);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x55; 32],
                sender: addrs[0],
                nonce: 25,
                block_number: 105,
                proposal_id: Some([0x15; 32]),
                tx_index: Some(0),
                status: false,
                gas_used: 150_000,
                gas_limit: Some(150_000),
                effective_gas_price: 100_000_000_000,
                logs: vec![],
                metadata: None,
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(35),
        now_ns + 35_000_000,
    );
    assert!(
        core.world.in_flight.get_by_id(35).is_none(),
        "on-time FastLane outer revert inclusion must reconcile immediately on active proposal 105"
    );

    // Direct reverts also leave normal heartbeats eligible.
    insert_price_inflight(&mut core, 4, 3, [0x54; 32], 6, 105, 110, false, t0);
    let t_rev = t0 + Duration::from_millis(40);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x54; 32],
                sender: addrs[0],
                nonce: 3,
                block_number: 105,
                proposal_id: Some([0x15; 32]),
                tx_index: Some(0),
                status: false,
                gas_used: 150_000,
                gas_limit: Some(150_000),
                effective_gas_price: 100_000_000_000,
                logs: vec![],
                metadata: None,
            }),
            from_fallback: false,
        },
        t_rev,
        now_ns + 40_000_000,
    );
    assert!(
        core.world.in_flight.get_by_id(4).is_none(),
        "on-time revert inclusion must reconcile immediately on active proposal 105"
    );
    // Regular refreshes resume on their own schedule, even after a revert.
    let _ = advance_block(&mut core, 106, 0x16, 0x15, 45);
    let _ = advance_block(&mut core, 107, 0x17, 0x16, 48);
    let c_hb = advance_block(&mut core, 108, 0x18, 0x17, 50);
    assert!(
        c_hb.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
        )),
        "a revert must not block the regular heartbeat"
    );

    // Exercise the urgent path after a regular publication.
    let t_urg = t0 + Duration::from_millis(60);
    seed_mon_val(&mut core.world, 0.0525, t_urg, now_ns + 60_000_000);
    let c_urg = core.step(
        Event::SignalsUpdated {
            generation: 10,
            dirty_count: 1,
        },
        t_urg,
        now_ns + 60_000_000,
    );
    assert!(
        c_urg.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::MakerPrices
        )),
        "urgent price movement should still trigger an update"
    );
}

#[test]
fn default_taker_minimum_is_route_independent() {
    use carlo_core::execution::TxRouteIntent;

    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(500.0),
    };

    let run_case = |fl_enabled: bool| {
        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        cfg.taker.fastlane_bid_pct = 0.25;
        cfg.taker.max_fastlane_bid_mon = 50.0;
        cfg.cadence.fastlane.enabled = true;
        let (mut w, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
        w.leader.update(
            &[crate::leader::LeaderBlockInfo {
                block_number: 101,
                round: Some(101),
                epoch: Some(1),
                leader_id: Some(1),
                leader_secp_pubkey: None,
                leader_coinbase: None,
                fastlane_enabled: fl_enabled,
            }],
            t0,
        );
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));
        let cmds = core.step(Event::TimerTick, t0, now_ns);
        cmds.into_iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d)
                }
                _ => None,
            })
            .expect("taker swap must be emitted")
    };

    let pga_tx = run_case(false);
    assert!(matches!(pga_tx.route, TxRouteIntent::DirectPga));
    let (_, pga_floor, pga_swap_direct) = decode_submitted_moose_taker_inner(&pga_tx.calldata);
    let (pga_amount_in, pga_trade_min_out, _, _, _, _, _, _) =
        decode_swap_direct_header(&pga_swap_direct);
    assert_eq!(pga_floor, pga_trade_min_out);

    let fl_tx = run_case(true);
    let bid_wei = match fl_tx.route {
        TxRouteIntent::FastLaneBid { bid_wei, .. } => bid_wei,
        other => panic!("expected FastLaneBid route, got {other:?}"),
    };
    assert!(bid_wei > 0, "FastLane taker bid must be positive");
    let (_, fl_floor, fl_swap_direct) = decode_submitted_moose_taker_inner(&fl_tx.calldata);
    let (fl_amount_in, fl_trade_min_out, _, _, _, _, _, _) =
        decode_swap_direct_header(&fl_swap_direct);
    assert_eq!(fl_amount_in, pga_amount_in);
    assert_eq!(
        fl_floor, pga_floor,
        "default pricing leaves the reservation floor unchanged"
    );
    assert_eq!(
        fl_trade_min_out, fl_floor,
        "FastLane Trade.minAmountOut must match minAmountOutFloor"
    );

    // Verify the FastLane `outer_gas_limit` was budgeted upfront before pricing (no post-pricing
    // bump invalidating `TakerFireDecision::max_allowed_tip_wei`) and covers the patched calldata!
    {
        use crate::strategy::{ExecutionPricer, StandardStrategy};
        struct CapturingPricer {
            inner: crate::strategy::DefaultExecutionPricer,
            priced_gas: Arc<std::sync::atomic::AtomicU64>,
            priced_max_tip: Arc<std::sync::atomic::AtomicU64>,
        }
        impl ExecutionPricer for CapturingPricer {
            fn name(&self) -> &'static str {
                "capturing-pricer"
            }
            fn price_maker(
                &mut self,
                world: &WorldState,
                route: &carlo_core::cadence::UpdateRoute,
                target_block: u64,
                valid_until_block: u64,
                gas_limit: u64,
                target_fastlane: Option<bool>,
            ) -> carlo_core::execution::MakerExecutionPrice {
                self.inner.price_maker(
                    world,
                    route,
                    target_block,
                    valid_until_block,
                    gas_limit,
                    target_fastlane,
                )
            }
            fn taker_min_out(
                &self,
                _: &WorldState,
                decision: &carlo_core::taker::TakerFireDecision,
                floor: u128,
                raw_per_mon: f64,
            ) -> u128 {
                match decision.payment {
                    carlo_core::taker::TakerPayment::FastLane { bid_wei } => {
                        floor.saturating_add((bid_wei as f64 / 1e18 * raw_per_mon).ceil() as u128)
                    }
                    _ => floor,
                }
            }
            fn price_taker(
                &mut self,
                world: &WorldState,
                pair_label: &str,
                target_block: u64,
                inputs: carlo_core::taker::TakerFireInputs,
            ) -> carlo_core::taker::TakerFireDecision {
                self.priced_gas
                    .store(inputs.outer_gas_limit, Ordering::Relaxed);
                let dec = self.inner.price_taker(world, pair_label, target_block, inputs);
                self.priced_max_tip
                    .store(dec.max_allowed_tip_wei as u64, Ordering::Relaxed);
                dec
            }
            fn price_maintenance(
                &mut self,
                world: &WorldState,
                kind: carlo_core::execution::MaintenanceTxKind,
                gas_limit: u64,
            ) -> carlo_core::execution::TxFeeQuote {
                self.inner.price_maintenance(world, kind, gas_limit)
            }
        }

        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        cfg.taker.fastlane_bid_pct = 0.25;
        cfg.taker.max_fastlane_bid_mon = 50.0;
        cfg.cadence.fastlane.enabled = true;
        let (mut w, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
        w.leader.update(
            &[crate::leader::LeaderBlockInfo {
                block_number: 101,
                round: Some(101),
                epoch: Some(1),
                leader_id: Some(1),
                leader_secp_pubkey: None,
                leader_coinbase: None,
                fastlane_enabled: true,
            }],
            t0,
        );
        let priced_gas = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let priced_max_tip = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let strat = StandardStrategy::defaults(&cfg).with_pricer(CapturingPricer {
            inner: crate::strategy::DefaultExecutionPricer::new(),
            priced_gas: Arc::clone(&priced_gas),
            priced_max_tip: Arc::clone(&priced_max_tip),
        });
        let mut core = EngineCore::new(w, strat);
        let cmds = core.step(Event::TimerTick, t0, now_ns);
        let emitted = cmds
            .into_iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d)
                }
                _ => None,
            })
            .expect("FastLane taker swap must emit");
        assert_eq!(
            emitted.gas_limit,
            priced_gas.load(Ordering::Relaxed),
            "emitted FastLane outer_gas_limit must match the exact gas limit priced in TakerFireDecision"
        );
        // Verify actual patched calldata gas fits within `emitted.gas_limit`.
        let (_, patched_floor, patched_swap_direct) =
            decode_submitted_moose_taker_inner(&emitted.calldata);
        assert!(patched_floor > pga_floor);
        assert_eq!(
            decode_swap_direct_header(&patched_swap_direct).1,
            patched_floor
        );
        let (_, _, _, _, _, _, exec_gas, _) = decode_swap_direct_header(&patched_swap_direct);
        let actual_moose_tx_gas = carlo_core::taker::compute_moose_swap_direct_tx_gas(
            u64::from(exec_gas),
            925_000,
            &patched_swap_direct,
        );
        let actual_outer_gas = carlo_core::taker::compute_taker_outer_gas_limit_with_buffer(
            actual_moose_tx_gas,
            u64::from(exec_gas),
            925_000,
            cfg.taker.wrapper_gas_overhead,
            true,
            false,
        )
        .max(carlo_core::taker::prague_calldata_floor_gas(
            &emitted.calldata,
            512 + 512,
        ));
        assert!(
            emitted.gas_limit >= actual_outer_gas,
            "upfront budgeted outer_gas_limit ({}) must cover patched calldata gas ({})",
            emitted.gas_limit,
            actual_outer_gas
        );
        assert!(priced_max_tip.load(Ordering::Relaxed) > 0);
    }
}

#[test]
fn taker_remains_eligible_after_a_fill_and_reorg() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = false;
    let (mut w, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
    let (pool3, _) = sender_pool(6, 0, 100);
    w.senders = Some(pool3);
    let prop_amm = w.prop_amm;
    let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));

    // 1. Dispatch taker tx #1 at t = 0 against depth anchored at block 100.
    let c1 = core.step(Event::TimerTick, t0, now_ns);
    let tx1 = c1
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("initial taker swap must emit at t=0");
    let tx1_hash = [0x77; 32];
    let _ = core.step(
        Event::TxBroadcast {
            dispatch_id: tx1.dispatch_id,
            client_tag: tx1.client_tag,
            sender: tx1.assignment.address,
            nonce: tx1.assignment.nonce,
            tx_hash: tx1_hash,
            sent_at: t0 + Duration::from_millis(5),
            returned_at: t0 + Duration::from_millis(5),
            effective_fee_cap: tx1.assignment.effective_fee_cap,
            effective_tip_cap: tx1.assignment.effective_tip_cap,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );

    // 2. At t = 150ms, speculative block 101 arrives (child of block 100) and tx1 confirms FILLED
    //    (`TakerExecutionCompleted`).
    let t_fill = t0 + Duration::from_millis(150);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t_fill),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t_fill,
        now_ns + 150_000_000,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: tx1_hash,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                block_number: 101,
                proposal_id: Some([0x11; 32]),
                tx_index: Some(0),
                status: true,
                gas_used: tx1.gas_limit,
                gas_limit: Some(tx1.gas_limit),
                effective_gas_price: 100_000_000_000,
                logs: vec![ChainLog {
                    address: prop_amm,
                    topics: vec![*topics::TAKER_EXECUTION_COMPLETED],
                    data: vec![],
                }],
                metadata: None,
            }),
            from_fallback: false,
        },
        t_fill,
        now_ns + 150_000_000,
    );

    // A fill does not invalidate the signed depth.
    let t_pre = t0 + Duration::from_millis(300);
    let c_pre = core.step(Event::TimerTick, t_pre, now_ns + 300_000_000);
    assert!(
        c_pre.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "an eligible plan remains usable after a confirmed fill"
    );

    // Refreshed depth remains immediately usable.
    let t_post = t0 + Duration::from_millis(301);
    let post_ns = now_ns + 301_000_000;
    let fresh_depth = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        101,
        [0x11; 32],
        post_ns / 1_000_000,
        (post_ns / 1_000_000_000) + 120,
        0xbb,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![crate::moose::MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );
    let c_post = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: core.world.chain.chain_epoch(),
            depth: fresh_depth,
        },
        t_post,
        post_ns,
    );
    let tx2 = c_post
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                Some(d.clone())
            }
            _ => None,
        })
        .expect("post-fill depth anchored at block 101 must fire immediately");

    // Roll back proposal 101 and cancel the orphaned dispatch.
    let t_reorg = t0 + Duration::from_millis(650);
    let reorg_ns = now_ns + 650_000_000;
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [0x11; 32],
                proposal_id: Some([0x11; 32]),
                reason: "test_reorg".to_owned(),
            },
            from_fallback: false,
        },
        t_reorg,
        reorg_ns,
    );
    let _ = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: tx2.dispatch_id,
            client_tag: tx2.client_tag,
            sender: tx2.assignment.address,
            nonce: tx2.assignment.nonce,
            aborted_by_epoch: true,
            failure_kind: TxFailureKind::NotSent,
            error: "epoch bumped".to_owned(),
            fee_cap: tx2.assignment.effective_fee_cap,
            tip_cap: tx2.assignment.effective_tip_cap,
            tx_hash: None,
            sent_at: None,
            returned_at: None,
        },
        t_reorg,
        reorg_ns,
    );
    assert!(core.world.is_chain_ready());
    assert_eq!(core.world.head().unwrap().block_number, 100);
    let d100 = make_executable_depth_snapshot(
        pair_key.0,
        pair_key.1,
        5_000_000_000,
        100,
        [0x10; 32],
        reorg_ns / 1_000_000,
        (reorg_ns / 1_000_000_000) + 120,
        0xcc,
        vec![MooseLaneDepth {
            max_input_raw: 5_000_000_000,
            start_offset_wad: 0,
            slope_wad_per_input: 100_000,
            quad_wad_per_input2: 0,
        }],
        vec![crate::moose::MooseGasBand {
            max_input_raw: 5_000_000_000,
            gas_limit: 600_000,
        }],
    );
    let c_reorg = core.step(
        Event::MooseDepthUpdated {
            pair: pair_key,
            epoch: core.world.chain.chain_epoch(),
            depth: d100,
        },
        t_reorg + Duration::from_millis(1),
        reorg_ns + 1_000_000,
    );
    assert!(
        c_reorg.iter().any(|c| matches!(
            c,
            Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
        )),
        "rollback must leave the canonical depth tradable"
    );
}

#[test]
fn taker_can_reprice_after_rpc_receipt_and_branch_replay() {
    let t0 = Instant::now();
    let now_ns = 1_750_000_000_000_000_000u64;
    let pair = TakerPairConfig {
        token_in: "USDC".to_owned(),
        token_out: "WMON".to_owned(),
        monte_market_rate_key: Some("usdc_wmon_rate".to_owned()),
        monte_onchain_price_in_key: None,
        monte_onchain_price_out_key: None,
        invert_rate: false,
        monte_strategy_id: None,
        taker_volume_buffer: Some(0.0),
        min_trade_usd: Some(25.0),
        max_trade_usd: Some(100.0),
    };

    // The RPC receipt can arrive before the corresponding local block.
    {
        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        cfg.runtime.receipt_rpc_defer_ms = 200;
        let (mut w, _) = setup_taker_world(cfg.clone(), pair.clone(), t0, now_ns, 22.0);
        let (pool2, _) = sender_pool(2, 0, 100);
        w.senders = Some(pool2);
        let prop_amm = w.prop_amm;
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));

        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let tx1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d.clone())
                }
                _ => None,
            })
            .expect("initial taker swap must emit");
        let tx1_hash = [0x88; 32];
        let _ = core.step(
            Event::TxBroadcast {
                dispatch_id: tx1.dispatch_id,
                client_tag: tx1.client_tag,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                tx_hash: tx1_hash,
                sent_at: t0 + Duration::from_millis(5),
                returned_at: t0 + Duration::from_millis(5),
                effective_fee_cap: tx1.assignment.effective_fee_cap,
                effective_tip_cap: tx1.assignment.effective_tip_cap,
            },
            t0 + Duration::from_millis(5),
            now_ns + 5_000_000,
        );
        // Trigger receipt sweeper at t = 260ms so `receipt_poll_in_flight` becomes true.
        let c_sweep = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(260),
            now_ns + 260_000_000,
        );
        assert!(
            c_sweep.iter().any(|c| matches!(
                c,
                Command::CheckReceipt { tx_hash, .. } if *tx_hash == tx1_hash
            )),
            "receipt sweeper must issue CheckReceipt"
        );
        // RPC receipt confirms fill in block 101 at t = 290ms while local head is STILL block 100!
        let _ = core.step(
            Event::RpcReceiptResolved {
                tx_hash: tx1_hash,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                inclusion: Some(ChainTxInclusion {
                    tx_hash: tx1_hash,
                    sender: tx1.assignment.address,
                    nonce: tx1.assignment.nonce,
                    block_number: 101,
                    proposal_id: None,
                    tx_index: Some(0),
                    status: true,
                    gas_used: tx1.gas_limit,
                    gas_limit: Some(tx1.gas_limit),
                    effective_gas_price: 100_000_000_000,
                    logs: vec![ChainLog {
                        address: prop_amm,
                        topics: vec![*topics::TAKER_EXECUTION_COMPLETED],
                        data: vec![],
                    }],
                    metadata: None,
                }),
                timed_out: false,
            },
            t0 + Duration::from_millis(290),
            now_ns + 290_000_000,
        );
        assert_eq!(core.world.head().unwrap().block_number, 100);
        let c_dup = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(305),
            now_ns + 305_000_000,
        );
        assert!(
            c_dup.iter().any(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
            )),
            "receipt processing must not create a cooldown"
        );
    }

    // Activate a sibling branch carrying a previously buffered fill.
    {
        let mut cfg = base_config();
        cfg.taker.bundle_fresh_prices = false;
        let (mut w, pair_key) = setup_taker_world(cfg.clone(), pair, t0, now_ns, 22.0);
        let (pool2, _) = sender_pool(2, 0, 100);
        w.senders = Some(pool2);
        let prop_amm = w.prop_amm;
        let mut core = EngineCore::new(w, StandardStrategy::defaults(&cfg));

        let c1 = core.step(Event::TimerTick, t0, now_ns);
        let tx1 = c1
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap => {
                    Some(d.clone())
                }
                _ => None,
            })
            .expect("initial taker swap must emit");
        let tx1_hash = [0x99; 32];
        let _ = core.step(
            Event::TxBroadcast {
                dispatch_id: tx1.dispatch_id,
                client_tag: tx1.client_tag,
                sender: tx1.assignment.address,
                nonce: tx1.assignment.nonce,
                tx_hash: tx1_hash,
                sent_at: t0 + Duration::from_millis(5),
                returned_at: t0 + Duration::from_millis(5),
                effective_fee_cap: tx1.assignment.effective_fee_cap,
                effective_tip_cap: tx1.assignment.effective_tip_cap,
            },
            t0 + Duration::from_millis(5),
            now_ns + 5_000_000,
        );

        // Proposal 101A becomes active first (still in epoch 1).
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0xa1, 0x10, t0 + Duration::from_millis(50)),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(50),
            now_ns + 50_000_000,
        );

        // Successful taker inclusion arrives for sibling proposal 101B -> buffered until 101B activates!
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: tx1_hash,
                    sender: tx1.assignment.address,
                    nonce: tx1.assignment.nonce,
                    block_number: 101,
                    proposal_id: Some([0xb1; 32]),
                    tx_index: Some(0),
                    status: true,
                    gas_used: tx1.gas_limit,
                    gas_limit: Some(tx1.gas_limit),
                    effective_gas_price: 100_000_000_000,
                    logs: vec![ChainLog {
                        address: prop_amm,
                        topics: vec![*topics::TAKER_EXECUTION_COMPLETED],
                        data: vec![],
                    }],
                    metadata: None,
                }),
                from_fallback: false,
            },
            t0 + Duration::from_millis(80),
            now_ns + 80_000_000,
        );

        // Sibling proposal 101B arrives, then child 102B activates branch 101B->102B (bumping
        // chain_epoch and replaying the buffered fill for 101B before the strategy pass!).
        let epoch_before = core.world.chain.chain_epoch();
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(101, 0xb1, 0x10, t0 + Duration::from_millis(100)),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(100),
            now_ns + 100_000_000,
        );
        let _ = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_id(102, 0xb2, 0xb1, t0 + Duration::from_millis(120)),
                    logs: vec![],
                    snapshot: None,
                },
                from_fallback: false,
            },
            t0 + Duration::from_millis(120),
            now_ns + 120_000_000,
        );
        assert!(
            core.world.chain.chain_epoch() > epoch_before,
            "branch switch to 101B->102B must bump chain_epoch"
        );
        assert!(
            core.world.in_flight.get_by_id(tx1.dispatch_id).is_none(),
            "buffered fill on 101B must have been replayed during branch activation"
        );

        let t_check = t0 + Duration::from_millis(350);
        let check_ns = now_ns + 350_000_000;
        let stale_100 = make_executable_depth_snapshot(
            pair_key.0,
            pair_key.1,
            5_000_000_000,
            100,
            [0x10; 32],
            check_ns / 1_000_000,
            (check_ns / 1_000_000_000) + 120,
            0xdd,
            vec![MooseLaneDepth {
                max_input_raw: 5_000_000_000,
                start_offset_wad: 0,
                slope_wad_per_input: 100_000,
                quad_wad_per_input2: 0,
            }],
            vec![crate::moose::MooseGasBand {
                max_input_raw: 5_000_000_000,
                gas_limit: 600_000,
            }],
        );
        let c_stale = core.step(
            Event::MooseDepthUpdated {
                pair: pair_key,
                epoch: core.world.chain.chain_epoch(),
                depth: stale_100,
            },
            t_check,
            check_ns,
        );
        assert!(
            c_stale.iter().any(|c| matches!(
                c,
                Command::SubmitTx(d) if d.kind == carlo_core::execution::TxKind::TakerSwap
            )),
            "replaying a fill must not freeze a pair"
        );
    }
}

#[test]
fn priority_burst_cannot_resurrect_an_older_normal_rate() {
    let (tx, mut rx) = event_channel(64);
    let rate = |key: String, valid: bool| {
        Event::SignalDelta(SignalDelta::MarketRate {
            key,
            rate: 12.,
            valid,
            source_timestamp_ns: None,
        })
    };
    for n in 0..63 {
        assert!(tx.try_send(rate(format!("queued_{n}"), true)));
    }
    assert!(tx.try_send(rate("watched".to_string(), true)));
    assert!(tx.try_send(rate("watched".to_string(), false)));
    for n in 0..66 {
        assert!(tx.try_send(rate(format!("other_{n}"), false)));
    }
    let mut observed = vec![];
    while let Ok(ev) = rx.try_recv() {
        if let Event::SignalDelta(SignalDelta::MarketRate { key, valid, .. }) = ev
            && key == "watched"
        {
            observed.push(valid);
        }
    }
    assert_eq!(observed, vec![false]);
}

#[test]
fn zero_replacement_percentage_is_preserved() {
    let (pool, _) = sender_pool(1, 0, 100);
    assert_eq!(pool.with_replacement_bump_pct(0).replacement_bump_pct(), 0);
}

fn bundle_fixture(require_prices: bool) -> WorldState {
    let now = Instant::now();
    let ns = 1_750_000_000_000_000_000;
    let mut cfg = base_config();
    cfg.taker.bundle_fresh_prices = true;
    let mut pair = cfg.taker.pairs[0].clone();
    pair.token_in = "USDC".into();
    pair.token_out = "WMON".into();
    pair.monte_market_rate_key = Some("usdc_wmon_rate".into());
    pair.monte_onchain_price_in_key = None;
    pair.monte_onchain_price_out_key = None;
    pair.monte_strategy_id = None;
    pair.invert_rate = false;
    let (mut world, _) = setup_taker_world(cfg.clone(), pair, now, ns, 22.0);
    let mut snap = two_token_snap(100, 1);
    if require_prices {
        snap.posted_block = 0;
    }
    world
        .chain
        .seed_canonical(head_id(100, 0x10, 0x09, now), Arc::new(snap), None, true)
        .unwrap();
    world
}

#[test]
fn accepted_bundle_avoids_identical_standalone_publication() {
    let world = bundle_fixture(true);
    let (now, ns) = (world.now, world.now_unix_ns);
    let strategy = StandardStrategy::defaults(&world.cfg);
    let mut core = EngineCore::new(world, strategy);
    core.step(Event::TimerTick, now, ns);
    let p = &core.world.publications.pending_prices;
    assert!(p.iter().any(|a| a.conditional));
    assert!(
        !p.iter()
            .any(|a| p.iter().any(|b| b.conditional != a.conditional
                && a.prices_usd == b.prices_usd
                && a.sides_mask == b.sides_mask))
    );
}

#[test]
fn superseded_price_reservation_does_not_block_next_sequence() {
    let now = Instant::now();
    let mut t = crate::tracker::PublicationTracker::default();
    let snap = two_token_snap(100, 1);
    for seq in [2u16, 3] {
        t.register_price_dispatch(crate::tracker::PendingPriceTx {
            conditional: seq == 2,
            dispatch_id: u64::from(seq),
            tx_hash: None,
            sender: [seq as u8; 20],
            nonce: 0,
            sequence: seq,
            registry_generation: snap.registry_generation,
            valid_until_block: 106,
            submitted_block: 100,
            sides_mask: 15,
            prices_usd: vec![1.0, 0.05],
        });
    }
    let pool = [0xbb; 20];
    let inc = ChainTxInclusion {
        sender: [3; 20],
        nonce: 0,
        status: true,
        block_number: 101,
        logs: vec![lane1_log(pool)],
        ..Default::default()
    };
    assert!(
        t.on_lane_inclusion(1, 3, Some(3), &pool, &snap, &inc, now)
            .0
    );
    assert_eq!(t.highest_applied_price_seq, 3);
    assert_eq!(t.next_price_sequence_for(&snap), Some(4));
}

#[tokio::test]
async fn full_queues_allow_signal_listener_progress() {
    let (tx, _rx) = event_channel(64);
    let msg = |valid| SignalDelta::MarketRate {
        key: "A".to_string(),
        rate: 1.0,
        valid,
        source_timestamp_ns: None,
    };
    for _ in 0..64 {
        assert!(tx.try_send(Event::SignalDelta(msg(true))));
    }
    for _ in 0..256 {
        assert!(tx.try_send(Event::SignalDelta(msg(false))));
    }
    let attempt =
        tokio::time::timeout(Duration::from_millis(50), tx.deliver_signal(msg(true))).await;
    assert!(
        attempt.is_ok(),
        "normal signal could not return control to the listener while full"
    );
}

struct ReplayActions(ActionBuf);
impl Strategy for ReplayActions {
    fn name(&self) -> &'static str {
        "replay-actions"
    }
    fn on_event(&mut self, _: &WorldState, _: &Event, out: &mut ActionBuf) {
        for action in self.0.drain() {
            out.push(action);
        }
    }
}

#[test]
fn rejected_taker_still_submits_matching_maker_price() {
    let world = bundle_fixture(true);
    let (now, ns) = (world.now, world.now_unix_ns);
    let mut out = ActionBuf::default();
    StandardStrategy::defaults(&world.cfg).on_event(&world, &Event::TimerTick, &mut out);
    let mut actions = ActionBuf::default();
    for mut action in out.drain() {
        if let Action::ExecuteTaker(t) = &mut action {
            t.tokens_touched.clear();
        }
        actions.push(action);
    }
    let mut core = EngineCore::new(world, ReplayActions(actions));
    let commands = core.step(Event::TimerTick, now, ns);
    assert!(commands.iter().any(|c| matches!(c, Command::SubmitTx(t) if t.kind == carlo_core::execution::TxKind::MakerPrices)));
    assert!(
        core.world
            .publications
            .pending_prices
            .iter()
            .all(|p| !p.conditional)
    );
}

#[test]
fn optional_bundle_reprices_both_initial_and_late_downgrades() {
    use carlo_core::execution::{MaintenanceTxKind, MakerExecutionPrice, TxFeeQuote};
    use carlo_core::taker::{TakerFireDecision, TakerFireInputs, TakerPayment};
    struct GasPricer {
        max_gas: u64,
    }
    impl ExecutionPricer for GasPricer {
        fn name(&self) -> &'static str {
            "gas-sensitive"
        }
        fn price_maker(
            &mut self,
            w: &WorldState,
            r: &UpdateRoute,
            b: u64,
            e: u64,
            g: u64,
            f: Option<bool>,
        ) -> MakerExecutionPrice {
            DefaultExecutionPricer.price_maker(w, r, b, e, g, f)
        }
        fn price_maintenance(
            &mut self,
            w: &WorldState,
            k: MaintenanceTxKind,
            g: u64,
        ) -> TxFeeQuote {
            DefaultExecutionPricer.price_maintenance(w, k, g)
        }
        fn price_taker(
            &mut self,
            w: &WorldState,
            p: &str,
            target: u64,
            inputs: TakerFireInputs,
        ) -> TakerFireDecision {
            let gas = inputs.outer_gas_limit;
            let mut d = DefaultExecutionPricer.price_taker(w, p, target, inputs);
            d.should_fire = gas <= self.max_gas;
            d.net_surplus_usd = 1e9 - gas as f64;
            d.payment = TakerPayment::DirectPga {
                priority_fee_wei: gas as u128,
            };
            d.max_allowed_tip_wei = gas as u128;
            d
        }
        fn taker_min_out(
            &self,
            _: &WorldState,
            d: &TakerFireDecision,
            floor: u128,
            _: f64,
        ) -> u128 {
            floor + d.max_allowed_tip_wei
        }
    }
    let mut world = bundle_fixture(false);
    let (now, ns) = (world.now, world.now_unix_ns);
    let plan = |max_gas| {
        let mut out = ActionBuf::default();
        StandardStrategy::defaults(&world.cfg)
            .with_pricer(GasPricer { max_gas })
            .on_event(&world, &Event::TimerTick, &mut out);
        out.drain()
            .find_map(|a| {
                if let Action::ExecuteTaker(t) = a {
                    Some(t)
                } else {
                    None
                }
            })
            .unwrap()
    };
    let bundled = plan(u64::MAX);
    let quote = bundled.unbundled.as_ref().unwrap();
    let gas = quote.gas_limit;
    let floor = quote.min_out;
    assert!(gas < bundled.outer_gas_limit);
    assert_ne!(floor, bundled.planned_min_amount_out_raw);
    let plain = plan(gas);
    assert!(plain.bundled_price_plan.is_none());
    assert_eq!(plain.outer_gas_limit, gas);
    assert_eq!(plain.planned_min_amount_out_raw, floor);
    assert_eq!(
        plain.decision.net_surplus_usd,
        quote.decision.net_surplus_usd
    );
    let mut actions = ActionBuf::default();
    actions.push(Action::ExecuteTaker(bundled));
    let mut snap = two_token_snap(100, 0);
    snap.posted_block = 100;
    world
        .chain
        .seed_canonical(head_id(100, 0x10, 0x09, now), Arc::new(snap), None, true)
        .unwrap();
    let mut core = EngineCore::new(world, ReplayActions(actions));
    core.world
        .publications
        .register_price_dispatch(crate::tracker::PendingPriceTx {
            conditional: false,
            dispatch_id: 1000,
            tx_hash: None,
            sender: [0xaa; 20],
            nonce: 0,
            sequence: 15,
            registry_generation: 1,
            valid_until_block: 106,
            submitted_block: 100,
            sides_mask: 15,
            prices_usd: vec![1., 0.05],
        });
    assert!(
        core.world
            .publications
            .next_price_sequence_for(core.world.pool().unwrap())
            .is_none()
    );
    let commands = core.step(Event::TimerTick, now, ns);
    let tx = commands
        .iter()
        .find_map(|c| {
            if let Command::SubmitTx(t) = c {
                Some(t)
            } else {
                None
            }
        })
        .unwrap();
    assert_eq!(tx.gas_limit, gas);
    assert_eq!(tx.assignment.effective_tip_cap, gas as u128);
    assert_eq!(decode_submitted_moose_taker_inner(&tx.calldata).1, floor);
    assert_eq!(
        &tx.calldata[..4],
        &function_selector("executeTaker(address[],bytes)")
    );
}

#[test]
fn missing_explicit_mon_mark_never_substitutes_live_wmon() {
    let mut world = bundle_fixture(false);
    Arc::make_mut(&mut world.cfg).taker.mon_valuation_key = Some("other_mark".into());
    world.rebind_signals();
    assert_eq!(
        world.resolve_taker_mon_usd(world.pool().unwrap(), &[Some(1.), Some(0.05)]),
        None
    );
}

#[test]
fn independent_issuer_syncs_can_be_pending_together() {
    use carlo_core::xstock::XStockTokenSchedule;
    let mut world = bundle_fixture(false);
    let (now, ns) = (world.now, world.now_unix_ns);
    let mut snap = two_token_snap(100, 1);
    for token in &mut snap.tokens {
        token.is_rebasing = true;
        token.stored_multiplier = 1_000_000_000_000_000_000;
    }
    let (a, b) = (snap.tokens[0].address, snap.tokens[1].address);
    let schedule = XStockTokenSchedule {
        last_multiplier: 2_000_000_000_000_000_000,
        scheduled_multiplier: 2_000_000_000_000_000_000,
        observed_event: true,
        ..Default::default()
    };
    world
        .chain
        .seed_canonical(head_id(100, 0x10, 0x09, now), Arc::new(snap), None, true)
        .unwrap();
    world.senders = Some(sender_pool(6, 0, 100).0);
    let strategy = StandardStrategy::defaults(&world.cfg);
    let mut core = EngineCore::new(world, strategy);
    for token in [a, b] {
        core.world
            .xstock_multipliers
            .seed_rpc_schedules(&[(token, schedule)]);
        assert_eq!(
            core.world.pending_xstock_syncs(),
            vec![(token, schedule.last_multiplier)]
        );
        let cmds = core.step(Event::TimerTick, now, ns);
        assert!(cmds.iter().any(|cmd|matches!(cmd,Command::SubmitTx(tx) if tx.kind == carlo_core::execution::TxKind::XStockMultiplierSync)));
        assert!(core.world.pending_xstock_syncs().is_empty());
    }
    assert_eq!(
        core.world
            .in_flight
            .values()
            .filter(|tx| tx.kind == carlo_core::execution::TxKind::XStockMultiplierSync)
            .count(),
        2
    );
}

#[tokio::test]
async fn overflow_coalesces_rates_without_reviving_stale_values() {
    let (tx, mut rx) = event_channel(64);
    for _ in 0..64 {
        assert!(tx.try_send(Event::TimerTick));
    }
    let sample = |v| SignalDelta::MarketRate {
        key: "rate".into(),
        rate: v,
        valid: true,
        source_timestamp_ns: None,
    };
    for _ in 0..256 {
        assert!(tx.try_send_high(Event::SignalDelta(sample(1.0))));
    }
    for i in 2..=512 {
        assert!(tx.deliver_signal(sample(i as f64)).await);
    }
    let mut got = vec![];
    while let Ok(event) = rx.try_recv() {
        if let Event::SignalDelta(delta) = event {
            let values = match delta {
                SignalDelta::Batch(values) => values,
                d => vec![d],
            };
            for value in values {
                if let SignalDelta::MarketRate { rate, .. } = value {
                    got.push(rate);
                }
            }
        }
    }
    assert_eq!(got, vec![512.0]);
    assert!(!rx.has_pending());
}

#[test]
fn inherited_taker_spread_changes_estimate_but_keeps_zero_on_wire() {
    let mut world = bundle_fixture(false);
    let mut snap = two_token_snap(100, 1);
    let mut price = |default_units| {
        snap.taker_default_spread_units = Some(default_units);
        world
            .chain
            .seed_canonical(
                head_id(100, 0x10, 0x09, world.now),
                Arc::new(snap.clone()),
                None,
                true,
            )
            .unwrap();
        let mut out = ActionBuf::default();
        StandardStrategy::defaults(&world.cfg).on_event(&world, &Event::TimerTick, &mut out);
        out.drain()
            .find_map(|a| {
                if let Action::ExecuteTaker(t) = a {
                    Some(t)
                } else {
                    None
                }
            })
            .unwrap()
    };
    let before = price(0);
    let after = price(100);
    assert!(after.expected_surplus_usd < before.expected_surplus_usd);
    assert_eq!(&after.taker_calldata[36..68], &[0u8; 32]);
}

#[test]
fn rejected_identity_and_hash_share_one_history_slot() {
    use carlo_core::proposal_tree::{ProposalKey, RecentProposals};
    let mut history = RecentProposals::default();
    for i in 1..=8 {
        history.record_with_hash(ProposalKey([i; 32]), [i + 32; 32], 1);
        history.record(ProposalKey([i; 32]), 1);
    }
    for i in 1..=8 {
        assert!(history.contains(&ProposalKey([i; 32])));
        assert!(history.contains(&ProposalKey([i + 32; 32])));
    }
    history.record_with_hash(ProposalKey([9; 32]), [41; 32], 1);
    for i in [1, 33] {
        assert!(!history.contains(&ProposalKey([i; 32])));
    }
}

#[test]
fn priority_fairness_cannot_replay_an_older_promoted_rate() {
    let (tx, mut rx) = event_channel(64);
    for _ in 0..32 {
        assert!(tx.try_send_high(Event::Wake));
    }
    let msg = |rate| {
        Event::SignalDelta(SignalDelta::MarketRate {
            key: "watched".into(),
            rate,
            valid: true,
            source_timestamp_ns: None,
        })
    };
    assert!(tx.try_send_high(msg(1.0)));
    assert!(tx.try_send(msg(2.0)));
    let mut seen = vec![];
    while let Ok(event) = rx.try_recv() {
        if let Event::SignalDelta(SignalDelta::MarketRate { rate, .. }) = event {
            seen.push(rate);
        }
    }
    assert_eq!(seen, vec![2.0]);
}

#[tokio::test]
async fn overflow_respects_preceding_side_control() {
    use carlo_core::execution::TxKind;
    // Normal delivery, a fairness turn and saturation must preserve control order.
    for (saturated, prior_wakes) in [(false, 0), (false, 32), (true, 0), (true, 255)] {
        let mut world = bundle_fixture(false);
        Arc::make_mut(&mut world.cfg).runtime.taker_side_controls = true;
        let (now, ns) = (world.now, world.now_unix_ns);
        let strategy = StandardStrategy::defaults(&world.cfg);
        let mut core = EngineCore::new(world, strategy);
        let (tx, mut rx) = event_channel(64);
        if saturated {
            for _ in 0..64 {
                assert!(tx.try_send(Event::TimerTick));
            }
        }
        for _ in 0..prior_wakes {
            assert!(tx.try_send_high(Event::Wake));
        }
        assert!(
            tx.deliver_signal(SignalDelta::SideControl {
                key: "mon_fair_usd".into(),
                bid: false,
                ask: false,
                valid: true,
                source_timestamp_ns: Some(ns)
            })
            .await
        );
        if saturated {
            for _ in prior_wakes..255 {
                assert!(tx.try_send_high(Event::Wake));
            }
        }
        assert!(
            tx.deliver_signal(SignalDelta::MarketRate {
                key: "usdc_wmon_rate".into(),
                rate: 23.,
                valid: true,
                source_timestamp_ns: Some(ns)
            })
            .await
        );
        let mut seen = 0;
        while let Ok(ev) = rx.try_recv() {
            if !matches!(ev, Event::SignalDelta(_)) {
                continue;
            }
            seen += 1;
            for cmd in core.step(ev, now, ns) {
                if let Command::SubmitTx(t) = cmd {
                    assert_ne!(
                        t.kind,
                        TxKind::TakerSwap,
                        "order sent after side restriction, saturated={saturated}, signal number={seen}"
                    );
                }
            }
        }
        assert_eq!(seen, 2);
        assert!(!rx.has_pending());
    }
}

#[test]
fn full_pool_snapshot_preserves_known_taker_spread() {
    let mut world = bundle_fixture(false);
    let mut initial = two_token_snap(100, 1);
    initial.taker_default_spread_units = Some(100);
    world
        .chain
        .seed_canonical(
            head_id(100, 0x10, 0x09, world.now),
            Arc::new(initial),
            None,
            true,
        )
        .unwrap();
    assert_eq!(
        world.pool().unwrap().effective_taker_spread_units(0),
        Some(100)
    );
    // A getPoolData snapshot omits the separate taker contract's policy.
    let next = two_token_snap(101, 1);
    assert!(next.taker_default_spread_units.is_none());
    assert_eq!(next.taker_contract, world.pool().unwrap().taker_contract);
    let (now, ns) = (world.now, world.now_unix_ns);
    let strategy = StandardStrategy::defaults(&world.cfg);
    let mut core = EngineCore::new(world, strategy);
    core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, now),
                logs: vec![],
                snapshot: Some(Box::new(next)),
            },
            from_fallback: false,
        },
        now,
        ns,
    );
    let after = core.world.pool().unwrap();
    assert_eq!(after.block_number, 101);
    assert_eq!(after.effective_taker_spread_units(0), Some(100));
}

#[test]
fn full_snapshot_for_inactive_proposal_replays_inclusions() {
    use carlo_core::proposal_tree::ProposalKey;
    let mut w = bundle_fixture(false);
    let a = head_id(101, 0x11, 0x10, w.now);
    let key = ProposalKey::from_head(&a);
    let b = head_id(101, 0x12, 0x10, w.now);
    let amm = w.prop_amm;
    let sibling = ProposalKey::from_head(&b);
    for head in [a.clone(), b] {
        w.chain
            .apply_block(amm, head, &[], Some(Arc::new(two_token_snap(101, 1))));
    }
    assert_ne!(w.chain.active_key(), Some(key));
    w.chain.defer_inclusion(
        key,
        ChainTxInclusion {
            proposal_id: a.proposal_id,
            block_number: 101,
            status: true,
            ..Default::default()
        },
    );
    assert!(w.chain.has_deferred_inclusions(&key));
    assert!(!w.chain.has_deferred_inclusions(&sibling));
    w.chain
        .apply_block(amm, a, &[], Some(Arc::new(two_token_snap(101, 1))));
    assert_eq!(w.chain.active_key(), Some(key));
    assert_eq!(
        w.chain
            .take_deferred_inclusions(&key)
            .unwrap_or_default()
            .len(),
        1
    );
    assert!(w.chain.take_deferred_inclusions(&key).is_none());
}

#[tokio::test]
async fn older_prefix_invalidation_does_not_cancel_new_recovery() {
    let (tx, mut rx) = event_channel(64);
    for _ in 0..64 {
        assert!(tx.try_send(Event::TimerTick));
    }
    assert!(
        tx.deliver_signal(SignalDelta::InvalidateSourcePrefix {
            prefix: "src:".into()
        })
        .await
    );
    for _ in 0..255 {
        assert!(tx.try_send_high(Event::Wake));
    }
    let mut w = bundle_fixture(false);
    w.signals
        .set_valuation("src:B", 7., true, w.now, Some(w.now_unix_ns));
    assert!(
        tx.deliver_signal(SignalDelta::Valuation {
            key: "src:A".into(),
            price_usd: 9.,
            valid: true,
            source_timestamp_ns: Some(w.now_unix_ns)
        })
        .await
    );
    while let Ok(ev) = rx.try_recv() {
        if let Event::SignalDelta(d) = ev {
            w.signals.apply_delta(d, w.now);
        }
    }
    assert_eq!(
        w.signals
            .get_valuation_scoped(None, "src:A", w.now, Duration::from_secs(1)),
        Some(9.)
    );
    assert!(
        w.signals
            .get_valuation_scoped(None, "src:B", w.now, Duration::from_secs(1))
            .is_none()
    );
}

#[test]
fn full_snapshot_applies_attached_taker_policy_log() {
    for with_snapshot in [false, true] {
        let mut w = bundle_fixture(false);
        let snap = two_token_snap(101, 1);
        let mut data = vec![0; 96];
        data[88..].copy_from_slice(&175u64.to_be_bytes());
        let log = ChainLog {
            address: snap.taker_contract,
            topics: vec![*topics::TAKER_RISK_POLICY_UPDATED],
            data,
        };
        w.chain.apply_block(
            w.prop_amm,
            head_id(101, 0x11, 0x10, w.now),
            &[log],
            with_snapshot.then(|| Arc::new(snap)),
        );
        assert_eq!(
            w.pool().unwrap().effective_taker_spread_units(0),
            Some(175),
            "snapshot={with_snapshot}"
        );
    }
}

#[test]
fn snapshot_inherits_only_its_own_branch_and_taker_policy() {
    let mut w = bundle_fixture(false);
    let mut root = two_token_snap(100, 1);
    root.taker_default_spread_units = Some(100);
    w.chain
        .seed_canonical(head_id(100, 0x10, 0x09, w.now), Arc::new(root), None, true)
        .unwrap();
    let mut apply = |id, parent, height, taker, spread| {
        let mut snap = two_token_snap(height, 1);
        snap.taker_contract = [taker; 20];
        snap.taker_default_spread_units = spread;
        w.chain.apply_block(
            w.prop_amm,
            head_id(height, id, parent, w.now),
            &[],
            Some(Arc::new(snap)),
        );
        w.pool().unwrap().taker_default_spread_units
    };
    assert_eq!(apply(0x11, 0x10, 101, 0x33, Some(200)), Some(200));
    assert_eq!(apply(0x11, 0x10, 101, 0x33, None), Some(200));
    assert_eq!(apply(0x12, 0x10, 101, 0x33, None), Some(100));
    assert_eq!(apply(0x13, 0x12, 102, 0x44, None), None);
    assert_eq!(apply(0x14, 0x13, 103, 0x44, Some(300)), Some(300));
    assert_eq!(apply(0x15, 0xee, 104, 0x44, None), None);
}

#[tokio::test]
async fn overflow_uses_queue_budget_and_leaves_outcome_delivery_independent() {
    let (tx, mut rx) = event_channel(64);
    for _ in 0..64 {
        assert!(tx.try_send(Event::TimerTick));
    }
    for _ in 0..256 {
        assert!(tx.try_send_high(Event::Wake));
    }
    let sample = |i, rate| SignalDelta::MarketRate {
        key: format!("r{i}"),
        rate,
        valid: true,
        source_timestamp_ns: None,
    };
    for i in 0..65 {
        assert!(tx.deliver_signal(sample(i, 1.)).await);
    }
    assert!(tx.deliver_signal(sample(0, 2.)).await);
    assert_eq!(tx.dropped_count(), 1);
    // Updating an existing key together with a new one must remain atomic.
    assert!(
        tx.deliver_signal(SignalDelta::Batch(vec![sample(0, 3.), sample(65, 3.)]))
            .await
    );
    assert_eq!(tx.dropped_count(), 2);
    let now = Instant::now();
    tx.send_outcome(Event::TxBroadcast {
        dispatch_id: 7,
        client_tag: 0,
        sender: [1; 20],
        nonce: 0,
        tx_hash: [2; 32],
        sent_at: now,
        returned_at: now,
        effective_fee_cap: 1,
        effective_tip_cap: 1,
    });
    assert!(matches!(
        rx.try_recv(),
        Ok(Event::TxBroadcast { dispatch_id: 7, .. })
    ));
    let mut delivered = 0;
    while let Ok(event) = rx.try_recv() {
        if let Event::SignalDelta(SignalDelta::Batch(items)) = event {
            for item in items {
                let SignalDelta::MarketRate { key, rate, .. } = item else {
                    panic!()
                };
                assert_eq!(rate, if key == "r0" { 2. } else { 1. });
                delivered += 1;
            }
        }
    }
    assert_eq!(delivered, 64);
    assert!(!rx.has_pending());
}

#[test]
fn multiplier_receipts_reconcile_without_logs() {
    use carlo_core::xstock::XStockTokenSchedule;
    for success in [true, false] {
        let mut world = bundle_fixture(false);
        let (now, ns) = (world.now, world.now_unix_ns);
        let mut snap = two_token_snap(100, 1);
        for token in &mut snap.tokens {
            token.is_rebasing = true;
            token.stored_multiplier = 1_000_000_000_000_000_000;
        }
        let token = snap.tokens[0].address;
        let schedule = XStockTokenSchedule {
            last_multiplier: 2_000_000_000_000_000_000,
            scheduled_multiplier: 2_000_000_000_000_000_000,
            observed_event: true,
            ..Default::default()
        };
        world
            .chain
            .seed_canonical(head_id(100, 0x10, 0x09, now), Arc::new(snap), None, true)
            .unwrap();
        world.senders = Some(sender_pool(6, 0, 100).0);
        let strategy = StandardStrategy::defaults(&world.cfg);
        let mut core = EngineCore::new(world, strategy);

        core.world
            .xstock_multipliers
            .seed_rpc_schedules(&[(token, schedule)]);
        assert_eq!(
            core.world.pending_xstock_syncs(),
            vec![(token, schedule.last_multiplier)]
        );
        let cmds = core.step(Event::TimerTick, now, ns);
        assert!(cmds.iter().any(|cmd|matches!(cmd,Command::SubmitTx(tx) if tx.kind == carlo_core::execution::TxKind::XStockMultiplierSync)));
        assert!(core.world.pending_xstock_syncs().is_empty());

        let dispatch = cmds
            .iter()
            .find_map(|c| match c {
                Command::SubmitTx(d)
                    if d.kind == carlo_core::execution::TxKind::XStockMultiplierSync =>
                {
                    Some(d.clone())
                }
                _ => None,
            })
            .unwrap();
        let hash = [0x77; 32];
        let _ = core.step(
            Event::TxBroadcast {
                dispatch_id: dispatch.dispatch_id,
                client_tag: dispatch.client_tag,
                sender: dispatch.assignment.address,
                nonce: dispatch.assignment.nonce,
                tx_hash: hash,
                sent_at: now,
                returned_at: now,
                effective_fee_cap: dispatch.assignment.effective_fee_cap,
                effective_tip_cap: dispatch.assignment.effective_tip_cap,
            },
            now,
            ns,
        );
        let cmds = core.step(
            Event::Chain {
                event: ChainEvent::TxIncluded(ChainTxInclusion {
                    tx_hash: hash,
                    sender: dispatch.assignment.address,
                    nonce: dispatch.assignment.nonce,
                    status: success,
                    block_number: 101,
                    ..Default::default()
                }),
                from_fallback: false,
            },
            now,
            ns,
        );
        let more = core.step(Event::TimerTick, now, ns);
        let retried = cmds.iter().chain(&more).any(|cmd| {
            matches!(cmd,Command::SubmitTx(tx)
            if tx.kind==carlo_core::execution::TxKind::XStockMultiplierSync)
        });
        assert_eq!(retried, !success);
        if !success {
            continue;
        }
        // A new issuer value is independent of the completed request.
        let newer = XStockTokenSchedule {
            last_multiplier: 3,
            scheduled_multiplier: 3,
            ..schedule
        };
        core.world
            .xstock_multipliers
            .seed_rpc_schedules(&[(token, newer)]);
        assert_eq!(core.world.pending_xstock_syncs(), vec![(token, 3)]);
        core.world
            .xstock_multipliers
            .seed_rpc_schedules(&[(token, schedule)]);
        assert!(core.world.pending_xstock_syncs().is_empty());
        core.world.chain.bump_epoch();
        assert_eq!(
            core.world.pending_xstock_syncs(),
            vec![(token, schedule.last_multiplier)]
        );
        let mut applied = core.world.pool().unwrap().as_ref().clone();
        applied.block_number = 101;
        applied.tokens[0].stored_multiplier = schedule.last_multiplier;
        core.world.chain.apply_block(
            core.world.prop_amm,
            head_id(101, 0x11, 0x10, now),
            &[],
            Some(Arc::new(applied)),
        );
        assert!(core.world.pending_xstock_syncs().is_empty());
    }
}

// =============================================================================
// Ambiguous delivery (DeliveryUnknown) preserves nonce & reconciles once
// =============================================================================

#[test]
fn delivery_unknown_loopback_drop_retains_nonce_and_reconciles_once() {
    use crate::planning::PricePlan;
    use crate::protocol::MakerPriceAction;
    use crate::rpc::RpcClient;
    use crate::runtime::RpcTxTransport;
    use carlo_core::execution::{ActionRejectReason, SenderTier, TxRouteIntent};
    use tokio::io::AsyncReadExt;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // Loopback server accepts the full eth_sendRawTransaction bytes, records the signed hash,
    // and immediately drops the TCP connection without writing any HTTP response.
    let (url, seen_raw_rx) = rt.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let req: serde_json::Value = loop {
                let n = sock.read_buf(&mut buf).await.unwrap();
                assert!(n > 0);
                if let Some(end) = buf.windows(4).position(|w| w == b"\r\n\r\n")
                    && let Ok(v) = serde_json::from_slice(&buf[end + 4..])
                {
                    break v;
                }
            };
            let raw_hex = req["params"][0].as_str().unwrap().trim_start_matches("0x");
            let raw = hex::decode(raw_hex).unwrap();
            let _ = tx.send(raw);
            // Close immediately without replying!
            drop(sock);
        });
        (format!("http://{addr}"), rx)
    });

    let cfg = base_config();
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let signer = LocalSigner::from_hex(
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    )
    .unwrap();
    let sender = signer.address();
    let mut pool = SenderPool::new(vec![signer], 5).unwrap();
    pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
        address: sender,
        latest_nonce: 7,
        pending_nonce: 7,
        balance_wei: 100_000_000_000_000_000_000,
        block_number: 100,
    });
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct ProbeStrategy {
        next_action: Option<Action>,
        rejected: Vec<(u64, ActionRejectReason)>,
        included: Vec<[u8; 32]>,
    }
    impl Strategy for ProbeStrategy {
        fn name(&self) -> &'static str {
            "delivery-unknown-probe"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if matches!(event, Event::TimerTick)
                && let Some(act) = self.next_action.take()
            {
                out.push(act);
            }
        }
        fn on_action_rejected(&mut self, client_tag: u64, reason: ActionRejectReason) {
            self.rejected.push((client_tag, reason));
        }
        fn on_tx_included(&mut self, inc: &ChainTxInclusion, _observed_at: Instant) {
            self.included.push(inc.tx_hash);
        }
    }

    let mut core = EngineCore::new(
        world,
        ProbeStrategy {
            next_action: None,
            rejected: Vec::new(),
            included: Vec::new(),
        },
    );
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let mk_price_action = |tag: u64, target_block: u64| {
        Action::PushPrices(MakerPriceAction {
            fallback_for_bundle: None,
            client_tag: tag,
            plan: PricePlan {
                sides_mask: 0x0f,
                packed_prices: vec![
                    encode_price_usd(1.0).unwrap(),
                    encode_price_usd(2.0).unwrap(),
                ],
                prices_usd: vec![1.0, 2.0],
                token_active: vec![true, true],
                effective_spreads_bps: vec![10.0, 10.0],
            },
            lane_name: "regular",
            reason_label: "test".to_owned(),
            route: TxRouteIntent::DirectPga,
            target_block,
            valid_until_block: target_block + 5,
            gas_limit: 200_000,
            priority_fee_wei: 1_000_000_000,
            max_fee_per_gas_wei: 100_000_000_000,
            max_effective_tip_cap: None,
            access_list: Vec::new(),
            send_at: None,
            sender_tier: SenderTier::Any,
        })
    };

    core.strategy.next_action = Some(mk_price_action(101, 101));
    let cmds = core.step(Event::TimerTick, t0, now_ns);
    let dispatch = cmds
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .expect("must emit SubmitTx");
    assert_eq!(dispatch.assignment.nonce, 7);
    let dispatch_id = dispatch.dispatch_id;

    let (ev_tx, mut ev_rx) = event_channel(32);
    let rpc = RpcClient::new(vec![url]).unwrap();
    let transport = Arc::new(RpcTxTransport::new(rpc));
    let epoch = Arc::new(AtomicU64::new(dispatch.epoch));
    let mut broadcaster =
        TxBroadcaster::spawn(1, Duration::ZERO, epoch, transport, ev_tx, rt.handle().clone());
    broadcaster.submit(dispatch);

    let received_raw = rt.block_on(seen_raw_rx).expect("server must receive tx bytes");
    let expected_hash = carlo_core::wire::keccak256(&received_raw);
    let ev = ev_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("broadcaster must emit TxBroadcastFailed");
    broadcaster.shutdown();

    match &ev {
        Event::TxBroadcastFailed {
            dispatch_id: id,
            aborted_by_epoch,
            failure_kind,
            tx_hash,
            ..
        } => {
            assert_eq!(*id, dispatch_id);
            assert!(!aborted_by_epoch);
            assert_eq!(*failure_kind, TxFailureKind::DeliveryUnknown);
            assert_eq!(*tx_hash, Some(expected_hash));
        }
        _ => panic!("expected TxBroadcastFailed(DeliveryUnknown)"),
    }

    // Feed DeliveryUnknown into Core: sender MUST stay reserved, hash & publication retained.
    let _ = core.step(
        ev,
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    let status = &core.world.senders.as_ref().unwrap().statuses()[0];
    assert!(status.in_use, "DeliveryUnknown must NOT release the EOA nonce");
    assert_eq!(status.nonce, 7);
    assert_eq!(status.last_tx_hash, Some(expected_hash));
    assert_eq!(
        core.world
            .in_flight
            .get_by_hash(expected_hash)
            .map(|t| t.dispatch_id),
        Some(dispatch_id)
    );
    assert_eq!(core.world.publications.pending_prices.len(), 1);
    assert_eq!(
        core.world.publications.pending_prices[0].tx_hash,
        Some(expected_hash)
    );

    // Attempting to submit another tx on the same single-EOA pool MUST fail with SenderUnavailable,
    // proving nonce 7 cannot be prematurely reused!
    core.strategy.next_action = Some(mk_price_action(102, 101));
    let blocked_cmds = core.step(
        Event::TimerTick,
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        !blocked_cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_))),
        "must not dispatch second tx reusing uncertain nonce 7"
    );
    assert_eq!(
        core.strategy.rejected,
        vec![(102, ActionRejectReason::SenderUnavailable)]
    );

    // Deliver the onchain inclusion for the original tx: reconciles EXACTLY ONCE.
    let inc = ChainTxInclusion {
        tx_hash: expected_hash,
        sender,
        nonce: 7,
        status: true,
        block_number: 101,
        proposal_id: None,
        tx_index: Some(0),
        gas_used: 90_000,
        effective_gas_price: 50_000_000_000,
        logs: vec![carlo_core::chain_feed::ChainLog {
            address: core.world.prop_amm,
            topics: vec![
                *carlo_core::wire::topics::MAKER_PAGE_UPDATED,
                [0u8; 32],
            ],
            data: vec![],
        }],
        ..Default::default()
    };
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(inc.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(200),
        now_ns + 200_000_000,
    );
    let status = &core.world.senders.as_ref().unwrap().statuses()[0];
    assert!(!status.in_use);
    assert_eq!(status.nonce, 8);
    assert!(core.world.in_flight.is_empty());
    assert_eq!(core.strategy.included, vec![expected_hash]);

    // Duplicate delivery of the same inclusion does not advance nonce again.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(inc),
            from_fallback: false,
        },
        t0 + Duration::from_millis(250),
        now_ns + 250_000_000,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 8);
}

#[test]
fn delivery_unknown_timeout_replacement_and_delayed_old_receipt_keep_replacement_intact() {
    use crate::protocol::RawTxAction;
    use carlo_core::execution::{SenderTier, TxRouteIntent};

    let mut cfg = base_config();
    cfg.runtime.receipt_rpc_defer_ms = 50;
    cfg.runtime.receipt_timeout_secs = 2;
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let signer = LocalSigner::from_hex(
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    )
    .unwrap();
    let sender = signer.address();
    let mut pool = SenderPool::new(vec![signer], 5).unwrap();
    pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
        address: sender,
        latest_nonce: 4,
        pending_nonce: 4,
        balance_wei: 100_000_000_000_000_000_000,
        block_number: 100,
    });
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct OneShot(Option<Action>);
    impl Strategy for OneShot {
        fn name(&self) -> &'static str {
            "one-shot-rbf"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if matches!(event, Event::TimerTick)
                && let Some(a) = self.0.take()
            {
                out.push(a);
            }
        }
    }

    let mut core = EngineCore::new(world, OneShot(None));
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let mk_raw = |tag: u64, target_block: u64| {
        Action::RawTx(RawTxAction {
            client_tag: tag,
            label: "test-raw",
            to: [0x22; 20],
            calldata: vec![0xaa, 0xbb],
            value_wei: 0,
            gas_limit: 100_000,
            priority_fee_wei: 1_000_000_000,
            max_fee_per_gas_wei: 100_000_000_000,
            max_effective_tip_cap: None,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            target_block,
            send_at: None,
            sender_tier: SenderTier::Any,
            cancel: None,
        })
    };

    // 1. Dispatch tx A and receive DeliveryUnknown.
    core.strategy.0 = Some(mk_raw(1, 101));
    let d_a = core
        .step(Event::TimerTick, t0, now_ns)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    let hash_a = [0xaa; 32];
    let _ = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: d_a.dispatch_id,
            client_tag: 1,
            sender,
            nonce: 4,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::DeliveryUnknown,
            error: "connection closed after write".to_owned(),
            fee_cap: d_a.assignment.effective_fee_cap,
            tip_cap: d_a.assignment.effective_tip_cap,
            tx_hash: Some(hash_a),
            sent_at: Some(t0 + Duration::from_millis(2)),
            returned_at: Some(t0 + Duration::from_millis(5)),
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );

    // 2. Maintenance sweeper emits CheckReceipt(hash_a, timed_out=false) after defer.
    let sweep1 = core.step(
        Event::TimerTick,
        t0 + Duration::from_millis(100),
        now_ns + 100_000_000,
    );
    assert!(sweep1.iter().any(|c| matches!(
        c,
        Command::CheckReceipt {
            tx_hash,
            timed_out: false,
            ..
        } if *tx_hash == hash_a
    )));
    // Receipt not found yet.
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash: hash_a,
            sender,
            nonce: 4,
            inclusion: None,
            timed_out: false,
        },
        t0 + Duration::from_millis(120),
        now_ns + 120_000_000,
    );

    // 3. Replacement window elapses at block 106 (101 + 5): RPC reconciliation releases slot with
    //    `was_last_mined = false` so replacement tx B bumps fees >= 15%.
    let _ = core.step(
        Event::SendersPolled {
            snapshots: vec![(
                SenderAccountSnapshot {
                    address: sender,
                    latest_nonce: 4,
                    pending_nonce: 5,
                    balance_wei: 100_000_000_000_000_000_000,
                    block_number: 106,
                },
                Some(d_a.assignment.assignment_id),
            )],
        },
        t0 + Duration::from_millis(500),
        now_ns + 500_000_000,
    );
    core.strategy.0 = Some(mk_raw(2, 107));
    let d_b = core
        .step(
            Event::TimerTick,
            t0 + Duration::from_millis(510),
            now_ns + 510_000_000,
        )
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .expect("must emit RBF replacement tx B after reuse window");
    assert_eq!(d_b.assignment.nonce, 4);
    assert!(
        d_b.assignment.effective_fee_cap > d_a.assignment.effective_fee_cap,
        "replacement after DeliveryUnknown must enforce fee bump"
    );
    let hash_b = [0xbb; 32];
    let _ = core.step(
        Event::TxBroadcast {
            dispatch_id: d_b.dispatch_id,
            client_tag: 2,
            sender,
            nonce: 4,
            tx_hash: hash_b,
            sent_at: t0 + Duration::from_millis(515),
            returned_at: t0 + Duration::from_millis(516),
            effective_fee_cap: d_b.assignment.effective_fee_cap,
            effective_tip_cap: d_b.assignment.effective_tip_cap,
        },
        t0 + Duration::from_millis(516),
        now_ns + 516_000_000,
    );

    // 4. Tx A times out (hash_a) while replacement hash_b is active: only hash_a is retired!
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash: hash_a,
            sender,
            nonce: 4,
            inclusion: None,
            timed_out: true,
        },
        t0 + Duration::from_secs(3),
        now_ns + 3_000_000_000,
    );
    assert!(core.world.in_flight.get_by_hash(hash_a).is_none());
    assert!(
        core.world.in_flight.get_by_hash(hash_b).is_some(),
        "timeout for replaced hash_a must not remove replacement hash_b"
    );

    // 5. Delayed RPC receipt arriving for already-retired hash_a MUST be ignored without removing hash_b.
    let _ = core.step(
        Event::RpcReceiptResolved {
            tx_hash: hash_a,
            sender,
            nonce: 4,
            inclusion: Some(ChainTxInclusion {
                tx_hash: hash_a,
                sender,
                nonce: 4,
                status: true,
                block_number: 106,
                gas_used: 21_000,
                effective_gas_price: 50_000_000_000,
                ..Default::default()
            }),
            timed_out: false,
        },
        t0 + Duration::from_secs(3) + Duration::from_millis(50),
        now_ns + 3_050_000_000,
    );
    assert!(
        core.world.in_flight.get_by_hash(hash_b).is_some(),
        "delayed RPC receipt for retired hash_a must not disturb active replacement hash_b"
    );
}

#[test]
fn not_sent_and_definitive_rejections_preserve_distinct_sender_pool_semantics() {
    use crate::protocol::RawTxAction;
    use carlo_core::execution::{SenderTier, TxRouteIntent};

    let cfg = base_config();
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let signer = LocalSigner::from_hex(
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    )
    .unwrap();
    let sender = signer.address();
    let mut pool = SenderPool::new(vec![signer], 5).unwrap();
    pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
        address: sender,
        latest_nonce: 10,
        pending_nonce: 10,
        balance_wei: 100_000_000_000_000_000_000,
        block_number: 100,
    });
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct OneShot(Option<Action>);
    impl Strategy for OneShot {
        fn name(&self) -> &'static str {
            "not-sent-vs-rejected"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if matches!(event, Event::TimerTick)
                && let Some(a) = self.0.take()
            {
                out.push(a);
            }
        }
    }

    let mut core = EngineCore::new(world, OneShot(None));
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let mk_raw = |tag: u64| {
        Action::RawTx(RawTxAction {
            client_tag: tag,
            label: "test-raw",
            to: [0x22; 20],
            calldata: vec![0xaa],
            value_wei: 0,
            gas_limit: 100_000,
            priority_fee_wei: 1_000_000_000,
            max_fee_per_gas_wei: 100_000_000_000,
            max_effective_tip_cap: None,
            route: TxRouteIntent::DirectPga,
            access_list: Vec::new(),
            target_block: 101,
            send_at: None,
            sender_tier: SenderTier::Any,
            cancel: None,
        })
    };

    // 1. NotSent releases the EOA immediately without flagging needs_resync even if the local
    //    error text mentions "nonce".
    core.strategy.0 = Some(mk_raw(1));
    let d1 = core
        .step(Event::TimerTick, t0, now_ns)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    let cmds = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: d1.dispatch_id,
            client_tag: 1,
            sender,
            nonce: 10,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::NotSent,
            error: "local dial failed before write: nonce service unreachable".to_owned(),
            fee_cap: d1.assignment.effective_fee_cap,
            tip_cap: d1.assignment.effective_tip_cap,
            tx_hash: Some([0x11; 32]),
            sent_at: Some(t0),
            returned_at: Some(t0),
        },
        t0 + Duration::from_millis(1),
        now_ns + 1_000_000,
    );
    assert!(!cmds.iter().any(|c| matches!(c, Command::PollSenders { .. })));
    let st = &core.world.senders.as_ref().unwrap().statuses()[0];
    assert!(!st.in_use);
    assert!(!st.needs_resync);
    assert!(core.world.in_flight.is_empty());

    // 2. Definitive Rejected ("nonce too low") flags needs_resync and emits PollSenders.
    core.strategy.0 = Some(mk_raw(2));
    let d2 = core
        .step(Event::TimerTick, t0 + Duration::from_millis(2), now_ns + 2_000_000)
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .unwrap();
    let cmds = core.step(
        Event::TxBroadcastFailed {
            dispatch_id: d2.dispatch_id,
            client_tag: 2,
            sender,
            nonce: 10,
            aborted_by_epoch: false,
            failure_kind: TxFailureKind::Rejected,
            error: "rpc eth_sendRawTransaction: nonce too low".to_owned(),
            fee_cap: d2.assignment.effective_fee_cap,
            tip_cap: d2.assignment.effective_tip_cap,
            tx_hash: Some([0x22; 32]),
            sent_at: Some(t0 + Duration::from_millis(2)),
            returned_at: Some(t0 + Duration::from_millis(3)),
        },
        t0 + Duration::from_millis(3),
        now_ns + 3_000_000,
    );
    assert!(cmds.iter().any(|c| matches!(c, Command::PollSenders { .. })));
    let st = &core.world.senders.as_ref().unwrap().statuses()[0];
    assert!(!st.in_use);
    assert!(st.needs_resync);
}

#[test]
fn upstream_deadline_and_http_redirect_retain_nonce_and_unknown_tx_type_releases() {
    use crate::planning::PricePlan;
    use crate::protocol::MakerPriceAction;
    use crate::rpc::RpcClient;
    use crate::runtime::broadcaster::{RpcTxTransport, TxBroadcaster, TxTransport};
    use crate::runtime::event_channel;
    use carlo_core::execution::{ActionRejectReason, SenderTier, TxFailureKind, TxRouteIntent};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    // Helper running one end-to-end broadcaster + EngineCore + SenderPool submission against a
    // custom one-shot loopback HTTP response after accepting the signed tx bytes.
    enum ServerReply {
        UpstreamDeadline,
        Redirect307ToClosedPort,
        UnknownTxType,
    }

    let run_case = |reply_mode: ServerReply| {
        let (url, seen_raw_rx) = rt.block_on(async move {
            let closed_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let closed_addr = closed_listener.local_addr().unwrap();
            drop(closed_listener);

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, rx) = tokio::sync::oneshot::channel::<Vec<u8>>();
            tokio::spawn(async move {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let body_start = loop {
                    let n = sock.read(&mut tmp).await.unwrap();
                    assert!(n > 0);
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                };
                let headers = String::from_utf8_lossy(&buf[..body_start]);
                let content_len: usize = headers
                    .lines()
                    .find_map(|l| {
                        let (k, v) = l.split_once(':')?;
                        k.eq_ignore_ascii_case("content-length")
                            .then(|| v.trim().parse().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                while buf.len() < body_start + content_len {
                    let n = sock.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let req: serde_json::Value =
                    serde_json::from_slice(&buf[body_start..body_start + content_len]).unwrap();
                let raw_hex = req["params"][0]
                    .as_str()
                    .unwrap()
                    .trim_start_matches("0x");
                let raw = hex::decode(raw_hex).unwrap();
                let _ = tx.send(raw);

                let resp = match reply_mode {
                    ServerReply::UpstreamDeadline => {
                        let body = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": req["id"],
                            "error": {
                                "code": -32000,
                                "message": "upstream: context deadline exceeded"
                            }
                        })
                        .to_string();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    }
                    ServerReply::Redirect307ToClosedPort => format!(
                        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{closed_addr}/rpc\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    ),
                    ServerReply::UnknownTxType => {
                        let body = serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": req["id"],
                            "error": {
                                "code": -32000,
                                "message": "unknown transaction type"
                            }
                        })
                        .to_string();
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    }
                };
                let _ = sock.write_all(resp.as_bytes()).await;
            });
            (format!("http://{addr}"), rx)
        });

        let cfg = base_config();
        let t0 = Instant::now();
        let now_ns = 1_700_000_000_000_000_000u64;
        let signer = LocalSigner::from_hex(
            "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
        )
        .unwrap();
        let sender = signer.address();
        let mut pool = SenderPool::new(vec![signer], 5).unwrap();
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: sender,
            latest_nonce: 7,
            pending_nonce: 7,
            balance_wei: 100_000_000_000_000_000_000,
            block_number: 100,
        });
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();

        struct OneShot {
            next: Option<Action>,
            rejected: Vec<(u64, ActionRejectReason)>,
        }
        impl Strategy for OneShot {
            fn name(&self) -> &'static str {
                "submit-classification-probe"
            }
            fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
                if matches!(event, Event::TimerTick)
                    && let Some(a) = self.next.take()
                {
                    out.push(a);
                }
            }
            fn on_action_rejected(&mut self, client_tag: u64, reason: ActionRejectReason) {
                self.rejected.push((client_tag, reason));
            }
        }

        let mut core = EngineCore::new(
            world,
            OneShot {
                next: None,
                rejected: Vec::new(),
            },
        );
        core.seed_initial_state(
            head_id(100, 0x10, 0x0f, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();

        let mk_action = |tag: u64| {
            Action::PushPrices(MakerPriceAction {
                fallback_for_bundle: None,
                client_tag: tag,
                plan: PricePlan {
                    sides_mask: 0x0f,
                    packed_prices: vec![
                        encode_price_usd(1.0).unwrap(),
                        encode_price_usd(2.0).unwrap(),
                    ],
                    prices_usd: vec![1.0, 2.0],
                    token_active: vec![true, true],
                    effective_spreads_bps: vec![10.0, 10.0],
                },
                lane_name: "regular",
                reason_label: "test".to_owned(),
                route: TxRouteIntent::DirectPga,
                target_block: 101,
                valid_until_block: 106,
                gas_limit: 200_000,
                priority_fee_wei: 1_000_000_000,
                max_fee_per_gas_wei: 100_000_000_000,
                max_effective_tip_cap: None,
                access_list: Vec::new(),
                send_at: None,
                sender_tier: SenderTier::Any,
            })
        };

        core.strategy.next = Some(mk_action(1));
        let dispatch = core
            .step(Event::TimerTick, t0, now_ns)
            .into_iter()
            .find_map(|c| match c {
                Command::SubmitTx(d) => Some(*d),
                _ => None,
            })
            .unwrap();
        assert_eq!(dispatch.assignment.nonce, 7);

        let (ev_tx, mut ev_rx) = event_channel(32);
        let rpc = RpcClient::new(vec![url]).unwrap();
        let transport: Arc<dyn TxTransport> = Arc::new(RpcTxTransport::new(rpc));
        let epoch = Arc::new(AtomicU64::new(dispatch.epoch));
        let mut broadcaster =
            TxBroadcaster::spawn(1, Duration::ZERO, epoch, transport, ev_tx, rt.handle().clone());
        broadcaster.submit(dispatch);

        let raw = rt.block_on(seen_raw_rx).unwrap();
        let expected_hash = carlo_core::wire::keccak256(&raw);
        let ev = ev_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        broadcaster.shutdown();

        let failure_kind = match &ev {
            Event::TxBroadcastFailed { failure_kind, .. } => *failure_kind,
            _ => panic!("expected TxBroadcastFailed"),
        };
        let _ = core.step(ev, t0 + Duration::from_millis(5), now_ns + 5_000_000);

        core.strategy.next = Some(mk_action(2));
        let second_cmds = core.step(
            Event::TimerTick,
            t0 + Duration::from_millis(10),
            now_ns + 10_000_000,
        );
        let second_dispatched = second_cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_)));
        (
            failure_kind,
            core.world.senders.as_ref().unwrap().statuses()[0].in_use,
            core.world.in_flight.get_by_hash(expected_hash).is_some(),
            core.world.publications.pending_prices.len(),
            second_dispatched,
            core.strategy.rejected.clone(),
        )
    };

    // 1. Upstream context deadline exceeded -> DeliveryUnknown, nonce 7 CANNOT be reused!
    let (kind, in_use, tracked, pending_pubs, second_dispatched, rejected) =
        run_case(ServerReply::UpstreamDeadline);
    assert_eq!(kind, TxFailureKind::DeliveryUnknown);
    assert!(in_use);
    assert!(tracked);
    assert_eq!(pending_pubs, 1);
    assert!(!second_dispatched);
    assert_eq!(rejected, vec![(2, ActionRejectReason::SenderUnavailable)]);

    // 2. HTTP 307 redirect to closed loopback port -> DeliveryUnknown (NOT NotSent), nonce 7 CANNOT be reused!
    let (kind, in_use, tracked, pending_pubs, second_dispatched, rejected) =
        run_case(ServerReply::Redirect307ToClosedPort);
    assert_eq!(kind, TxFailureKind::DeliveryUnknown);
    assert!(in_use);
    assert!(tracked);
    assert_eq!(pending_pubs, 1);
    assert!(!second_dispatched);
    assert_eq!(rejected, vec![(2, ActionRejectReason::SenderUnavailable)]);

    // 3. "unknown transaction type" -> Rejected (NOT AlreadyKnown), releases nonce 7 cleanly!
    let (kind, in_use, tracked, pending_pubs, second_dispatched, rejected) =
        run_case(ServerReply::UnknownTxType);
    assert_eq!(kind, TxFailureKind::Rejected);
    assert!(in_use, "second dispatch should now hold nonce 7 after definitive rejection");
    assert!(!tracked, "definitively rejected tx hash must not remain tracked");
    assert_eq!(pending_pubs, 1, "only the newly dispatched second publication should be pending");
    assert!(second_dispatched);
    assert!(rejected.is_empty());
}

// =============================================================================
// Feed disconnect and resync transitions reach Strategy & primary recovery
// requires an accepted completed primary block
// =============================================================================

#[test]
fn feed_disconnect_and_resync_reach_strategy_cancel_scheduled_tx_and_require_primary_block() {
    use crate::protocol::{CancelSelector, RawTxAction};
    use carlo_core::execution::{SenderTier, TxRouteIntent};

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    struct CountingTransport(AtomicUsize);
    impl TxTransport for CountingTransport {
        fn name(&self) -> &'static str {
            "counting-transport"
        }
        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, carlo_core::execution::TxSubmitOutcome> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Box::pin(async { carlo_core::execution::TxSubmitOutcome::Accepted })
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Observed {
        PrimaryBlock(u64),
        FallbackBlock(u64),
        Disconnected { using_fallback: bool, chain_ready: bool },
        ResyncRequired { chain_ready: bool, epoch: u64 },
        ResnapshotLoaded { using_fallback: bool },
        TimerEvaluated { allowed: bool },
    }

    struct PolicyStrategy {
        allow_fallback: bool,
        primary_healthy: bool,
        pending_tag: Option<u64>,
        next_send_at: Option<Instant>,
        observed: Vec<Observed>,
    }
    impl Strategy for PolicyStrategy {
        fn name(&self) -> &'static str {
            "lifecycle-policy-strategy"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            match event {
                Event::Chain {
                    event: ChainEvent::Block { head, .. },
                    from_fallback,
                } => {
                    if !*from_fallback && !world.using_fallback_rpc {
                        self.primary_healthy = true;
                        self.observed.push(Observed::PrimaryBlock(head.block_number));
                    } else {
                        self.observed.push(Observed::FallbackBlock(head.block_number));
                    }
                    if (self.primary_healthy || self.allow_fallback)
                        && let Some(send_at) = self.next_send_at.take()
                    {
                        let tag = 777;
                        self.pending_tag = Some(tag);
                        out.push(Action::RawTx(RawTxAction {
                            client_tag: tag,
                            label: "scheduled-primary",
                            to: [0x22; 20],
                            calldata: vec![0xde, 0xad],
                            value_wei: 0,
                            gas_limit: 100_000,
                            priority_fee_wei: 1_000_000_000,
                            max_fee_per_gas_wei: 100_000_000_000,
                            max_effective_tip_cap: None,
                            route: TxRouteIntent::DirectPga,
                            access_list: Vec::new(),
                            target_block: head.block_number + 1,
                            send_at: Some(send_at),
                            sender_tier: SenderTier::Any,
                            cancel: None,
                        }));
                    }
                }
                Event::Chain {
                    event: ChainEvent::Disconnected { .. },
                    ..
                } => {
                    self.primary_healthy = false;
                    self.observed.push(Observed::Disconnected {
                        using_fallback: world.using_fallback_rpc,
                        chain_ready: world.is_chain_ready(),
                    });
                    if !self.allow_fallback
                        && let Some(tag) = self.pending_tag.take()
                    {
                        out.push(Action::CancelDispatch(CancelSelector::ByClientTag(tag)));
                    }
                }
                Event::Chain {
                    event: ChainEvent::ResyncRequired { .. },
                    ..
                } => {
                    self.primary_healthy = false;
                    self.observed.push(Observed::ResyncRequired {
                        chain_ready: world.is_chain_ready(),
                        epoch: world.chain.chain_epoch(),
                    });
                    if let Some(tag) = self.pending_tag.take() {
                        out.push(Action::CancelDispatch(CancelSelector::ByClientTag(tag)));
                    }
                }
                Event::ResnapshotLoaded { .. } => {
                    self.observed.push(Observed::ResnapshotLoaded {
                        using_fallback: world.using_fallback_rpc,
                    });
                }
                Event::TimerTick => {
                    let allowed =
                        world.is_chain_ready() && (self.primary_healthy || self.allow_fallback);
                    self.observed.push(Observed::TimerEvaluated { allowed });
                    if allowed && self.pending_tag.is_none() {
                        out.push(Action::RawTx(RawTxAction {
                            client_tag: 888,
                            label: "timer-trade",
                            to: [0x22; 20],
                            calldata: vec![0xca, 0xfe],
                            value_wei: 0,
                            gas_limit: 100_000,
                            priority_fee_wei: 1_000_000_000,
                            max_fee_per_gas_wei: 100_000_000_000,
                            max_effective_tip_cap: None,
                            route: TxRouteIntent::DirectPga,
                            access_list: Vec::new(),
                            target_block: world.head().map_or(0, |h| h.block_number + 1),
                            send_at: None,
                            sender_tier: SenderTier::Any,
                            cancel: None,
                        }));
                    }
                }
                _ => {}
            }
        }
    }

    let make_core = |allow_fallback: bool, t0: Instant, now_ns: u64, send_at: Option<Instant>| {
        let cfg = base_config();
        let (pool, _) = sender_pool(2, 1, 100);
        let world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            now_ns,
        )
        .unwrap();
        let mut core = EngineCore::new(
            world,
            PolicyStrategy {
                allow_fallback,
                primary_healthy: false,
                pending_tag: None,
                next_send_at: send_at,
                observed: Vec::new(),
            },
        );
        core.seed_initial_state(
            head_id(100, 0x10, 0x0f, t0),
            Arc::new(two_token_snap(100, 1)),
        )
        .unwrap();
        core
    };

    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let send_at = Instant::now() + Duration::from_secs(10);

    // 1. Strict primary-only strategy.
    let mut strict = make_core(false, t0, now_ns, Some(send_at));
    let cmds1 = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );
    let scheduled = cmds1
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(*d),
            _ => None,
        })
        .expect("primary block 101 must schedule future send_at tx");
    let cancel_flag = scheduled.cancel.clone().unwrap();

    let (ev_tx, mut ev_rx) = event_channel(32);
    let transport = Arc::new(CountingTransport(AtomicUsize::new(0)));
    let epoch_atomic = Arc::new(AtomicU64::new(scheduled.epoch));
    let mut broadcaster = TxBroadcaster::spawn(
        1,
        Duration::ZERO,
        Arc::clone(&epoch_atomic),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    broadcaster.submit(scheduled);

    // 2. Feed Disconnect: Core flips `using_fallback_rpc = true` BEFORE calling Strategy::on_event,
    //    and Strategy immediately cancels the scheduled tx before release!
    let epoch_before_disconnect = strict.world.chain.chain_epoch();
    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Disconnected {
                reason: "primary stream closed".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert!(strict.world.using_fallback_rpc);
    assert!(strict.world.is_chain_ready());
    assert!(
        cancel_flag.load(Ordering::Acquire),
        "strategy must cancel scheduled tx immediately on Disconnected"
    );
    let aborted = ev_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("broadcaster must abort cancelled tx immediately");
    broadcaster.shutdown();
    assert!(matches!(
        aborted,
        Event::TxBroadcastFailed {
            aborted_by_epoch: true,
            ..
        }
    ));
    assert_eq!(
        transport.0.load(Ordering::Acquire),
        0,
        "cancelled scheduled tx must never hit transport"
    );

    // 3. TimerTick while disconnected: strict strategy sees primary_healthy == false and does NOT trade.
    let timer_cmds = strict.step(
        Event::TimerTick,
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        !timer_cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_)))
    );

    // 4. Fallback block 102 accepted; stale lower primary block 101, duplicate primary block 102,
    //    and primary BlockStart 103 MUST NOT clear `using_fallback_rpc`.
    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(102, 0x12, 0x11, t0 + Duration::from_millis(400)),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(102, 1))),
            },
            from_fallback: true,
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert!(strict.world.using_fallback_rpc);

    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(405)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(405),
        now_ns + 405_000_000,
    );
    assert!(
        strict.world.using_fallback_rpc,
        "ignored stale lower primary block must not clear using_fallback_rpc"
    );

    // Stale lower primary block carrying a full snapshot MUST also be ignored while in fallback
    // (neither rewinding active tip from 102 to 101 nor clearing using_fallback_rpc).
    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(407)),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(101, 1))),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(407),
        now_ns + 407_000_000,
    );
    assert_eq!(
        strict.world.head().map(|h| h.block_number),
        Some(102),
        "stale lower full-snapshot primary block must not rewind active tip while in fallback"
    );
    assert!(
        strict.world.using_fallback_rpc,
        "stale lower full-snapshot primary block must not clear using_fallback_rpc"
    );

    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(102, 0x12, 0x11, t0 + Duration::from_millis(410)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(410),
        now_ns + 410_000_000,
    );
    assert!(
        strict.world.using_fallback_rpc,
        "duplicate of already-applied fallback block must not clear using_fallback_rpc"
    );

    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::BlockStart(head_id(103, 0x13, 0x12, t0 + Duration::from_millis(420))),
            from_fallback: false,
        },
        t0 + Duration::from_millis(420),
        now_ns + 420_000_000,
    );
    assert!(
        strict.world.using_fallback_rpc,
        "BlockStart alone must not clear using_fallback_rpc"
    );

    // 5. ResyncRequired: Core bumps epoch, marks unsynced, requests resnapshot, AND delivers
    //    ResyncRequired to Strategy::on_event!
    let resync_cmds = strict.step(
        Event::Chain {
            event: ChainEvent::ResyncRequired {
                reason: "ring overrun".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(450),
        now_ns + 450_000_000,
    );
    let epoch_after_resync = strict.world.chain.chain_epoch();
    assert!(epoch_after_resync > epoch_before_disconnect);
    assert!(!strict.world.is_chain_ready());
    assert!(
        resync_cmds
            .iter()
            .any(|c| matches!(c, Command::BumpEpoch(e) if *e == epoch_after_resync))
    );
    assert!(resync_cmds.iter().any(|c| matches!(
        c,
        Command::Resnapshot {
            from_fallback: true,
            ..
        }
    )));

    // 6. ResnapshotLoaded restores canonical block 102 on fallback (still awaiting accepted primary block).
    let _ = strict.step(
        Event::ResnapshotLoaded {
            epoch: epoch_after_resync,
            head: head_id(102, 0x12, 0x11, t0 + Duration::from_millis(500)),
            snap: Arc::new(two_token_snap(102, 1)),
            from_fallback: true,
            refresh_senders: true,
            allow_lower_height: true,
        },
        t0 + Duration::from_millis(500),
        now_ns + 500_000_000,
    );
    assert!(strict.world.is_chain_ready());
    assert!(strict.world.using_fallback_rpc);

    // 7. Completed, accepted primary block 103 clears `using_fallback_rpc` and resumes trading!
    let _ = strict.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(103, 0x13, 0x12, t0 + Duration::from_millis(800)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(800),
        now_ns + 800_000_000,
    );
    assert!(!strict.world.using_fallback_rpc);
    let resume_cmds = strict.step(
        Event::TimerTick,
        t0 + Duration::from_millis(810),
        now_ns + 810_000_000,
    );
    assert!(
        resume_cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_))),
        "strict strategy must resume execution after an accepted completed primary block"
    );

    assert_eq!(
        strict.strategy.observed,
        vec![
            Observed::PrimaryBlock(101),
            Observed::Disconnected {
                using_fallback: true,
                chain_ready: true,
            },
            Observed::TimerEvaluated { allowed: false },
            Observed::FallbackBlock(102),
            Observed::FallbackBlock(102),
            Observed::ResyncRequired {
                chain_ready: false,
                epoch: epoch_after_resync,
            },
            Observed::ResnapshotLoaded {
                using_fallback: true,
            },
            Observed::PrimaryBlock(103),
            Observed::TimerEvaluated { allowed: true },
        ]
    );

    // 8. Fallback-tolerant strategy receives Disconnected too, yet can still trade on fallback.
    let mut tolerant = make_core(true, t0, now_ns, None);
    let _ = tolerant.step(
        Event::Chain {
            event: ChainEvent::Disconnected {
                reason: "primary lost".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    let fallback_trade = tolerant.step(
        Event::TimerTick,
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        fallback_trade
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_))),
        "fallback-tolerant strategy must remain able to trade after Disconnected"
    );
}

#[test]
fn heads_only_primary_feed_and_same_height_reorg_recover_from_fallback_safely() {
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let cfg = base_config();
    let (pool, _) = sender_pool(1, 0, 100);
    let caps = ChainFeedCapabilities {
        provides_heads: true,
        provides_pool_events: false,
        provides_tx_receipts: false,
        provides_account_updates: false,
    };
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        Some(pool),
        caps,
        None,
        t0,
        now_ns,
    )
    .unwrap();
    seed_mon_val(&mut world, 0.06, t0, now_ns);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();
    assert!(!core.world.using_fallback_rpc);

    // 1. Disconnect -> fallback active.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Disconnected {
                reason: "heads-only stream dropped".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    assert!(core.world.using_fallback_rpc);

    // 2. Primary head 101 arrives -> Core marks unsynced and requests a pinned resnapshot for 101.
    let h101 = head_id(101, 0x11, 0x10, t0 + Duration::from_millis(400));
    let cmds101 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h101.clone(),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(400),
        now_ns + 400_000_000,
    );
    assert!(!core.world.is_chain_ready());
    assert!(core.world.using_fallback_rpc);
    let (ep101, target101) = cmds101
        .into_iter()
        .find_map(|c| match c {
            Command::Resnapshot {
                epoch,
                target_head: Some(th),
                from_fallback: false,
                ..
            } => Some((epoch, th)),
            _ => None,
        })
        .expect("heads-only primary head 101 must request pinned primary resnapshot");
    assert_eq!(target101.block_number, 101);

    // Matching pinned snapshot 101 completes -> restores readiness AND clears using_fallback_rpc!
    let _ = core.step(
        Event::ResnapshotLoaded {
            epoch: ep101,
            head: h101,
            snap: Arc::new(two_token_snap(101, 1)),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: false,
        },
        t0 + Duration::from_millis(420),
        now_ns + 420_000_000,
    );
    assert!(core.world.is_chain_ready());
    assert!(
        !core.world.using_fallback_rpc,
        "accepted pinned snapshot for newer heads-only primary head must clear fallback"
    );

    // 3. Intervening disconnect while pinned primary resnapshot 102 is in flight MUST prevent
    //    that stale resnapshot from clearing using_fallback_rpc!
    let h102 = head_id(102, 0x12, 0x11, t0 + Duration::from_millis(800));
    let cmds102 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h102.clone(),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(800),
        now_ns + 800_000_000,
    );
    let ep102 = cmds102
        .into_iter()
        .find_map(|c| match c {
            Command::Resnapshot { epoch, .. } => Some(epoch),
            _ => None,
        })
        .unwrap();
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Disconnected {
                reason: "dropped mid-resnap".to_owned(),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(805),
        now_ns + 805_000_000,
    );
    assert!(core.world.using_fallback_rpc);
    let _ = core.step(
        Event::ResnapshotLoaded {
            epoch: ep102,
            head: h102,
            snap: Arc::new(two_token_snap(102, 1)),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: false,
        },
        t0 + Duration::from_millis(820),
        now_ns + 820_000_000,
    );
    assert!(core.world.is_chain_ready());
    assert!(
        core.world.using_fallback_rpc,
        "resnapshot started before a Disconnected event must not clear using_fallback_rpc"
    );

    // 4. Stale lower primary head 101 while in fallback at 102 is ignored cleanly without unsyncing.
    let stale_cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_id(101, 0x11, 0x10, t0 + Duration::from_millis(830)),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(830),
        now_ns + 830_000_000,
    );
    assert!(core.world.is_chain_ready());
    assert!(core.world.using_fallback_rpc);
    assert!(!stale_cmds.iter().any(|c| matches!(c, Command::Resnapshot { .. })));

    // 5. Same-height competing primary proposal 102B (full snapshot) switches branch & clears fallback.
    let h102_b = head_id(102, 0x22, 0x11, t0 + Duration::from_millis(850));
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h102_b,
                logs: vec![],
                snapshot: Some(Box::new(two_token_snap(102, 1))),
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(850),
        now_ns + 850_000_000,
    );
    assert_eq!(core.world.head().map(|h| h.block_hash), Some([0x22; 32]));
    assert!(
        !core.world.using_fallback_rpc,
        "legitimate same-height competing primary proposal must clear using_fallback_rpc"
    );
}

// =============================================================================
// Opt-in transport capacity admission, split write + async ack, and stage timings
// =============================================================================

#[test]
fn transport_capacity_admission_preserves_exclusive_sibling_cancellation_and_split_timings() {
    use crate::protocol::RawTxAction;
    use crate::runtime::{TxBroadcastTimings, TxJournalSink, TxSubmitPermit, TxWriteStage};
    use carlo_core::execution::{SenderTier, TxRouteIntent};
    use std::borrow::Cow;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicBool;
    use tokio::sync::Notify;

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    struct BoundedSplitTransport {
        max_in_flight: usize,
        in_flight: Arc<AtomicUsize>,
        reserve_attempts: AtomicUsize,
        writes: AtomicUsize,
        written_tags: Mutex<Vec<u64>>,
        hold_acks_until: Arc<Notify>,
        ack_released: Arc<AtomicBool>,
        cancel_on_reserve_tag: Option<(u64, Arc<AtomicBool>)>,
    }

    impl BoundedSplitTransport {
        fn new(max_in_flight: usize, cancel_on_reserve_tag: Option<(u64, Arc<AtomicBool>)>) -> Self {
            Self {
                max_in_flight,
                in_flight: Arc::new(AtomicUsize::new(0)),
                reserve_attempts: AtomicUsize::new(0),
                writes: AtomicUsize::new(0),
                written_tags: Mutex::new(Vec::new()),
                hold_acks_until: Arc::new(Notify::new()),
                ack_released: Arc::new(AtomicBool::new(false)),
                cancel_on_reserve_tag,
            }
        }
    }

    impl TxTransport for BoundedSplitTransport {
        fn name(&self) -> &'static str {
            "bounded-split-test"
        }

        fn send_raw_tx<'a>(
            &'a self,
            _env: &'a SignedTxEnvelope,
        ) -> crate::protocol::BoxFuture<'a, carlo_core::execution::TxSubmitOutcome> {
            unreachable!("split transport must route through begin_send_raw_tx")
        }

        fn try_reserve_submit(
            &self,
            env: &SignedTxEnvelope,
        ) -> Result<TxSubmitPermit, Cow<'static, str>> {
            self.reserve_attempts.fetch_add(1, Ordering::AcqRel);
            if let Some((tag, flag)) = &self.cancel_on_reserve_tag
                && env.client_tag == *tag
            {
                // Simulate a concurrent cancel landing right as capacity is reserved.
                flag.store(true, Ordering::Release);
            }
            loop {
                let cur = self.in_flight.load(Ordering::Acquire);
                if cur >= self.max_in_flight {
                    return Err(Cow::Borrowed("transport submission capacity exhausted"));
                }
                if self
                    .in_flight
                    .compare_exchange(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Ok(TxSubmitPermit::from_atomic_slot(Arc::clone(&self.in_flight)));
                }
            }
        }

        fn supports_split_send(&self, _env: &SignedTxEnvelope) -> bool {
            true
        }

        fn begin_send_raw_tx(
            &self,
            env: &SignedTxEnvelope,
            permit: TxSubmitPermit,
        ) -> TxWriteStage {
            self.writes.fetch_add(1, Ordering::AcqRel);
            self.written_tags.lock().unwrap().push(env.client_tag);
            let written_at = Some(Instant::now());
            let notify = Arc::clone(&self.hold_acks_until);
            let released = Arc::clone(&self.ack_released);
            TxWriteStage::PendingAck {
                written_at,
                ack: Box::pin(async move {
                    let _permit = permit;
                    while !released.load(Ordering::Acquire) {
                        notify.notified().await;
                    }
                    carlo_core::execution::TxSubmitOutcome::Accepted
                }),
            }
        }
    }

    #[derive(Default)]
    struct TimingJournal {
        dispatched_tags: Mutex<Vec<u64>>,
        timings: Mutex<Vec<(u64, TxBroadcastTimings, Option<String>)>>,
    }
    impl TxJournalSink for TimingJournal {
        fn wants_timings(&self) -> bool {
            true
        }
        fn on_tx_dispatched(&self, env: &SignedTxEnvelope, _sent_at: Instant) {
            self.dispatched_tags.lock().unwrap().push(env.client_tag);
        }
        fn on_tx_result_with_timings(
            &self,
            env: &SignedTxEnvelope,
            timings: &TxBroadcastTimings,
            error: Option<&str>,
        ) {
            self.timings
                .lock()
                .unwrap()
                .push((env.client_tag, *timings, error.map(str::to_owned)));
        }
    }

    // --- Scenario A: Saturated capacity (4/4), exclusive pair sibling stays eligible, parked
    //     sends consume 0 permits while waiting, and cancel-after-reserve drops permit cleanly.
    let cfg = base_config();
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let (pool, _) = sender_pool(6, 1, 100);
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct ActionQueue(Vec<Action>);
    impl Strategy for ActionQueue {
        fn name(&self) -> &'static str {
            "action-queue"
        }
        fn on_event(&mut self, _world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if matches!(event, Event::TimerTick) {
                for a in self.0.drain(..) {
                    out.push(a);
                }
            }
        }
    }

    let mut core = EngineCore::new(world, ActionQueue(Vec::new()));
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let mk_raw = |tag: u64, send_at: Option<Instant>, cancel: Option<Arc<AtomicBool>>| RawTxAction {
        client_tag: tag,
        label: "cap-test",
        to: [0x22; 20],
        calldata: vec![0xaa, tag as u8],
        value_wei: 0,
        gas_limit: 100_000,
        priority_fee_wei: 1_000_000_000,
        max_fee_per_gas_wei: 100_000_000_000,
        max_effective_tip_cap: None,
        route: TxRouteIntent::DirectPga,
        access_list: Vec::new(),
        target_block: 101,
        send_at,
        sender_tier: SenderTier::Any,
        cancel,
    };

    let race_cancel_flag = Arc::new(AtomicBool::new(false));
    let transport = Arc::new(BoundedSplitTransport::new(
        4,
        Some((300, Arc::clone(&race_cancel_flag))),
    ));
    let journal = Arc::new(TimingJournal::default());
    let (ev_tx, mut ev_rx) = event_channel(64);
    let epoch = Arc::new(AtomicU64::new(core.world.chain.chain_epoch()));
    let mut broadcaster = TxBroadcaster::spawn_with_options(
        1,
        &[],
        Duration::from_millis(1),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        Arc::clone(&journal) as Arc<dyn TxJournalSink>,
        ev_tx,
        rt.handle().clone(),
    );

    // 1. Fill all 4 slots with immediate sends whose acknowledgments stay held open.
    for tag in 1..=4 {
        core.strategy.0.push(Action::RawTx(mk_raw(tag, None, None)));
    }
    let fill_cmds = core.step(Event::TimerTick, t0, now_ns);
    for cmd in fill_cmds {
        if let Command::SubmitTx(d) = cmd {
            broadcaster.submit(*d);
        }
    }
    let wait_start = Instant::now();
    while transport.writes.load(Ordering::Acquire) < 4 {
        assert!(wait_start.elapsed() < Duration::from_secs(2));
        std::thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(transport.in_flight.load(Ordering::Acquire), 4);
    assert_eq!(transport.reserve_attempts.load(Ordering::Acquire), 4);

    // 2. Submit an exclusive pair where `primary` (tag 101) tries immediately while saturated
    //    (4/4 full) and `fallback` (tag 102) is parked for +60ms.
    let fallback_send_at = Instant::now() + Duration::from_millis(60);
    core.strategy.0.push(Action::SubmitExclusivePair {
        primary: Box::new(mk_raw(101, None, None)),
        fallback: Box::new(mk_raw(102, Some(fallback_send_at), None)),
    });
    // Also submit a parked tx (tag 200) that will be cancelled while sleeping.
    let parked_cancel = Arc::new(AtomicBool::new(false));
    core.strategy.0.push(Action::RawTx(mk_raw(
        200,
        Some(Instant::now() + Duration::from_millis(80)),
        Some(Arc::clone(&parked_cancel)),
    )));
    let pair_cmds = core.step(
        Event::TimerTick,
        t0 + Duration::from_millis(5),
        now_ns + 5_000_000,
    );
    for cmd in pair_cmds {
        match cmd {
            Command::SubmitTx(d) => broadcaster.submit(*d),
            Command::SubmitBatch(batch) => broadcaster.submit_batch(batch),
            _ => {}
        }
    }

    // `primary` (tag 101) must fail capacity admission IMMEDIATELY with sent_at == None,
    // without touching exclusive_claim or journal.on_tx_dispatched!
    let ev_primary = ev_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("saturated primary must fail immediately");
    let primary_sender = match &ev_primary {
        Event::TxBroadcastFailed {
            client_tag,
            aborted_by_epoch,
            sent_at,
            sender,
            error,
            ..
        } => {
            assert_eq!(*client_tag, 101);
            assert!(!aborted_by_epoch);
            assert!(sent_at.is_none(), "capacity rejection must be pre-send");
            assert!(error.contains("capacity exhausted"));
            *sender
        }
        _ => panic!("expected TxBroadcastFailed for saturated primary"),
    };
    assert!(
        !journal.dispatched_tags.lock().unwrap().contains(&101),
        "capacity-rejected primary must never enter TxJournalSink::on_tx_dispatched"
    );
    // Feed primary's failure into Core -> shared EOA MUST stay reserved for fallback sibling 102!
    let _ = core.step(
        ev_primary,
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );
    assert!(
        core.world
            .senders
            .as_ref()
            .unwrap()
            .statuses()
            .iter()
            .find(|s| s.address == primary_sender)
            .unwrap()
            .in_use,
        "shared EOA must stay reserved for active exclusive sibling after primary capacity rejection"
    );
    // Parked sends (102 and 200) must NOT have called try_reserve_submit while waiting!
    assert_eq!(
        transport.reserve_attempts.load(Ordering::Acquire),
        5,
        "parked future send_at dispatches must not reserve transport capacity while sleeping"
    );

    // Cancel parked tx 200 before release, and release the 4 held acknowledgments so capacity opens!
    parked_cancel.store(true, Ordering::Release);
    transport.ack_released.store(true, Ordering::Release);
    transport.hold_acks_until.notify_waiters();

    // Collect the 4 immediate TxBroadcasts + parked 200 abort + fallback 102 TxBroadcast.
    let mut broadcast_tags = Vec::new();
    let mut aborted_tags = Vec::new();
    for _ in 0..6 {
        let ev = ev_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("expected all 6 outcomes");
        match ev {
            Event::TxBroadcast { client_tag, .. } => broadcast_tags.push(client_tag),
            Event::TxBroadcastFailed {
                client_tag,
                aborted_by_epoch: true,
                ..
            } => aborted_tags.push(client_tag),
            _ => panic!("unexpected event variant"),
        }
    }
    broadcast_tags.sort_unstable();
    assert_eq!(broadcast_tags, vec![1, 2, 3, 4, 102]);
    assert_eq!(aborted_tags, vec![200]);
    assert_eq!(
        transport.writes.load(Ordering::Acquire),
        5,
        "exactly 4 fills + 1 exclusive fallback sibling must write"
    );
    assert_eq!(
        transport.in_flight.load(Ordering::Acquire),
        0,
        "all transport permits must be returned after completion"
    );

    // Verify cancel-after-reserve race (tag 300): permit acquired -> cancel flips -> permit dropped
    // without entering journal or writing!
    let signer = LocalSigner::from_hex(
        "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80",
    )
    .unwrap();
    let mut d300 = dummy_dispatch(300, epoch.load(Ordering::Acquire), None, &signer);
    d300.client_tag = 300;
    d300.cancel = Some(Arc::clone(&race_cancel_flag));
    broadcaster.submit(d300);
    let ev300 = ev_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("cancel-after-reserve abort");
    assert!(matches!(
        ev300,
        Event::TxBroadcastFailed {
            client_tag: 300,
            aborted_by_epoch: true,
            ..
        }
    ));
    assert_eq!(transport.writes.load(Ordering::Acquire), 5);
    assert_eq!(
        transport.in_flight.load(Ordering::Acquire),
        0,
        "permit must be released immediately on post-reserve cancel abort"
    );
    assert!(!journal.dispatched_tags.lock().unwrap().contains(&300));
    broadcaster.shutdown();

    // Check stage timings recorded for scheduled fallback tag 102!
    let timings_guard = journal.timings.lock().unwrap();
    let (_, t102, err102) = timings_guard
        .iter()
        .find(|(tag, _, _)| *tag == 102)
        .expect("fallback 102 timings must be recorded");
    assert!(err102.is_none());
    assert!(t102.queue_wait().is_some());
    assert!(t102.sign_duration().is_some());
    assert!(t102.release_to_dispatch().is_some());
    assert!(t102.dispatch_to_write().is_some());
    assert!(t102.write_to_ack().is_some());
    assert!(t102.written_at.unwrap() >= t102.dispatched_at);
    assert!(t102.returned_at >= t102.written_at.unwrap());

    // --- Scenario B: Split-phase transport with 4 held 40ms acks does NOT stall the single OS
    //     signer worker when admitting a 5th send!
    let transport_b = Arc::new(BoundedSplitTransport::new(8, None));
    let journal_b = Arc::new(TimingJournal::default());
    let (ev_tx_b, mut ev_rx_b) = event_channel(32);
    let epoch_b = Arc::new(AtomicU64::new(1));
    let mut b2 = TxBroadcaster::spawn_with_options(
        1,
        &[],
        Duration::ZERO,
        Arc::clone(&epoch_b),
        Arc::clone(&transport_b) as Arc<dyn TxTransport>,
        Arc::clone(&journal_b) as Arc<dyn TxJournalSink>,
        ev_tx_b,
        rt.handle().clone(),
    );
    for i in 1..=4u64 {
        let mut d = dummy_dispatch(i, 1, None, &signer);
        d.client_tag = i;
        b2.submit(d);
    }
    while transport_b.writes.load(Ordering::Acquire) < 4 {
        std::thread::sleep(Duration::from_millis(1));
    }
    // Hold the first 4 acks open for 40ms on a background task, and submit the 5th send NOW.
    let notify_b = Arc::clone(&transport_b.hold_acks_until);
    let released_b = Arc::clone(&transport_b.ack_released);
    rt.spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        released_b.store(true, Ordering::Release);
        notify_b.notify_waiters();
    });
    let t5_submit = Instant::now();
    let mut d5 = dummy_dispatch(5, 1, None, &signer);
    d5.client_tag = 5;
    b2.submit(d5);
    while transport_b.writes.load(Ordering::Acquire) < 5 {
        assert!(
            t5_submit.elapsed() < Duration::from_millis(30),
            "5th write stalled behind 40ms held acks (elapsed {:?})",
            t5_submit.elapsed()
        );
        std::thread::sleep(Duration::from_micros(200));
    }
    let fifth_write_latency = t5_submit.elapsed();
    assert!(
        fifth_write_latency < Duration::from_millis(25),
        "split-phase 5th write must not block on 40ms held acknowledgments (took {fifth_write_latency:?})"
    );
    for _ in 0..5 {
        assert!(matches!(
            ev_rx_b.recv_timeout(Duration::from_secs(2)).unwrap(),
            Event::TxBroadcast { .. }
        ));
    }
    assert_eq!(transport_b.in_flight.load(Ordering::Acquire), 0);
    b2.shutdown();
}

// =============================================================================
// EngineCore mid-block tx_index ordering check & checked proposal_view
// =============================================================================

#[test]
fn engine_core_mid_block_proposal_view_invalidates_on_out_of_order_tx_and_recovers_on_block_end() {
    use carlo_core::proposal_tree::ProposalKey;
    use carlo_venues::{
        ConstantProductV2Pool, PoolKey, ProposalViewUnavailable, TokenInfo, UpdateMode, VenueStore,
        VenueStoreConfig,
    };

    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let cfg = base_config();
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();
    let pool_addr = [0x44; 20];
    let tok_a = [0xaa; 20];
    let tok_b = [0xbb; 20];
    let mut store = VenueStore::new(VenueStoreConfig::default());
    let v2 = ConstantProductV2Pool::uniswap_v2(
        pool_addr,
        "v2-mid",
        TokenInfo::new(tok_a, 6),
        TokenInfo::new(tok_b, 6),
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000, 2_000, 100);
    store.register_pool(Box::new(v2)).unwrap();
    world.venues = Some(store);

    type MidObs = Result<(u64, u64, Option<u32>, u128), ProposalViewUnavailable>;
    struct MidObsStrategy {
        seen: Vec<MidObs>,
        pool_key: PoolKey,
    }
    impl Strategy for MidObsStrategy {
        fn name(&self) -> &'static str {
            "mid-obs"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _out: &mut ActionBuf) {}
        fn on_tx_observed_with_actions(
            &mut self,
            world: &WorldState,
            inc: &ChainTxInclusion,
            _observed_at: Instant,
            _out: &mut ActionBuf,
        ) {
            let pk = ProposalKey(inc.proposal_id.unwrap());
            let res = world.venues().unwrap().proposal_view(pk).map(|v| {
                let (_, r1) = v
                    .get_as::<ConstantProductV2Pool>(self.pool_key)
                    .unwrap()
                    .reserves();
                (
                    v.proposal_block_number().unwrap(),
                    v.base_block_number(),
                    v.last_tx_index(),
                    r1,
                )
            });
            self.seen.push(res);
        }
    }

    let mut core = EngineCore::new(
        world,
        MidObsStrategy {
            seen: Vec::new(),
            pool_key: PoolKey::Address(pool_addr),
        },
    )
    .with_venue_mid_block_tx_logs(true);
    core.seed_initial_state(
        head_id(100, 0x10, 0x0f, t0),
        Arc::new(two_token_snap(100, 1)),
    )
    .unwrap();

    let h101 = head_id(101, 0x11, 0x10, t0 + Duration::from_millis(10));
    let pid101 = h101.proposal_id;
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::BlockStart(h101.clone()),
            from_fallback: false,
        },
        t0 + Duration::from_millis(10),
        now_ns + 10_000_000,
    );

    let mk_sync_log = |r0: u128, r1: u128| {
        let mut data = vec![0u8; 64];
        data[16..32].copy_from_slice(&r0.to_be_bytes());
        data[48..64].copy_from_slice(&r1.to_be_bytes());
        ChainLog {
            address: pool_addr,
            topics: vec![*carlo_venues::models::v2::TOPIC_V2_SYNC],
            data,
        }
    };

    // Tx #2 (log-free / unrelated): pre-write proposal_view resolves parent 100 with height 101.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x02; 32],
                sender: [0x99; 20],
                nonce: 0,
                status: true,
                block_number: 101,
                proposal_id: pid101,
                tx_index: Some(2),
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(20),
        now_ns + 20_000_000,
    );

    // Tx #4 (Sync -> r1 = 3_000): sparse ascending index updates mid-block overlay cleanly.
    let sync4 = mk_sync_log(1_000, 3_000);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x04; 32],
                sender: [0x99; 20],
                nonce: 1,
                status: true,
                block_number: 101,
                proposal_id: pid101,
                tx_index: Some(4),
                logs: vec![sync4.clone()],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(25),
        now_ns + 25_000_000,
    );

    // Tx #1 (out-of-order regression, even reverted/log-free): invalidates speculative preview!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x01; 32],
                sender: [0x99; 20],
                nonce: 2,
                status: false,
                block_number: 101,
                proposal_id: pid101,
                tx_index: Some(1),
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(30),
        now_ns + 30_000_000,
    );

    assert_eq!(
        core.strategy.seen,
        vec![
            Ok((101, 100, Some(2), 2_000)),
            Ok((101, 100, Some(4), 3_000)),
            Err(ProposalViewUnavailable::OutOfOrderTxIndex),
        ]
    );

    // Authoritative BlockEnd restores completed state at block 101.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h101,
                logs: vec![sync4],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    let view = core
        .world
        .venues()
        .unwrap()
        .proposal_view(ProposalKey(pid101.unwrap()))
        .expect("BlockEnd must recover completed proposal view");
    assert!(!view.is_mid_block());
    assert_eq!(
        view.get_as::<ConstantProductV2Pool>(PoolKey::Address(pool_addr))
            .unwrap()
            .reserves()
            .1,
        3_000
    );
}

// =============================================================================
// Shared WorldState::fresh_executable_moose_depth validation boundaries
// =============================================================================

#[test]
fn fresh_executable_moose_depth_enforces_age_deadline_lag_hash_direction_and_fee_bounds() {
    use carlo_core::taker::MOOSE_MAX_ANCHOR_LAG_BLOCKS;

    let cfg = base_config();
    let t0 = Instant::now();
    let base_secs = 1_700_000_000u64;
    let base_ms = base_secs * 1_000;
    let base_ns = base_secs * 1_000_000_000;
    let deadline = base_secs + 10;

    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        base_ns,
    )
    .unwrap();
    let mut h100 = head_id(100, 0x10, 0x0f, t0);
    h100.timestamp = Some(base_secs);
    world
        .chain
        .seed_canonical(h100.clone(), Arc::new(two_token_snap(100, 1)), None, true)
        .unwrap();

    let pair = (
        parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap(),
        parse_address("0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A").unwrap(),
    );
    let epoch = world.chain.chain_epoch();

    let make_valid = || {
        make_executable_depth_snapshot(
            pair.0,
            pair.1,
            1_000_000_000,
            100,
            [0x10; 32],
            base_ms,
            deadline,
            0x01,
            vec![MooseLaneDepth {
                max_input_raw: 1_000_000_000,
                start_offset_wad: 0,
                slope_wad_per_input: 0,
                quad_wad_per_input2: 0,
            }],
            vec![],
        )
    };

    let insert = |w: &mut WorldState, depth: Arc<crate::moose::MooseDepthSnapshot>, ep: u64| {
        w.moose_depths.insert(
            pair,
            CachedPairDepth {
                epoch: ep,
                depth,
                updated_at: t0,
            },
        );
    };

    // 1. Valid baseline.
    insert(&mut world, make_valid(), epoch);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::from_secs(5))
            .is_some()
    );

    // 2. Stricter local age limit: accepted at exact limit, rejected 1ms past; large caller cap
    //    NEVER extends past protocol 12s ceiling (MOOSE_DEPTH_LIFETIME_MS).
    world.now = t0 + Duration::from_millis(2_000);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::from_millis(2_000))
            .is_some()
    );
    world.now = t0 + Duration::from_millis(2_001);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::from_millis(2_000))
            .is_none()
    );
    world.now = t0 + Duration::from_millis(crate::moose_stream::MOOSE_DEPTH_LIFETIME_MS);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::from_secs(60))
            .is_some()
    );
    world.now = t0 + Duration::from_millis(crate::moose_stream::MOOSE_DEPTH_LIFETIME_MS + 1);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::from_secs(60))
            .is_none()
    );
    world.now = t0;

    // 3. Exact wall-clock & head-timestamp deadline boundaries, plus deadline == 0.
    world.now_unix_ns = deadline * 1_000_000_000 - 1_000_000;
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_some()
    );
    world.now_unix_ns = deadline * 1_000_000_000;
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );
    world.now_unix_ns = base_ns;

    let mut h_before_dl = h100.clone();
    h_before_dl.timestamp = Some(deadline - 1);
    world
        .chain
        .seed_canonical(h_before_dl, Arc::new(two_token_snap(100, 1)), None, true)
        .unwrap();
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_some()
    );
    let mut h_at_dl = h100.clone();
    h_at_dl.timestamp = Some(deadline);
    world
        .chain
        .seed_canonical(h_at_dl, Arc::new(two_token_snap(100, 1)), None, true)
        .unwrap();
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );
    // Restore head 100 at base_secs.
    world
        .chain
        .seed_canonical(h100.clone(), Arc::new(two_token_snap(100, 1)), None, true)
        .unwrap();

    let mut zero_dl = (*make_valid()).clone();
    zero_dl
        .stream
        .as_mut()
        .unwrap()
        .executable_plan
        .as_mut()
        .unwrap()
        .deadline = 0;
    insert(&mut world, Arc::new(zero_dl), epoch);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );
    insert(&mut world, make_valid(), epoch);

    // 4. Anchor block lag boundary: next = head + 1 <= anchor + MOOSE_MAX_ANCHOR_LAG_BLOCKS.
    let ok_head_num = 100 + MOOSE_MAX_ANCHOR_LAG_BLOCKS - 1;
    let mut h_ok_lag = head_id(ok_head_num, 0x20, 0x10, t0);
    h_ok_lag.timestamp = Some(base_secs);
    world
        .chain
        .seed_canonical(
            h_ok_lag,
            Arc::new(two_token_snap(ok_head_num, 1)),
            None,
            true,
        )
        .unwrap();
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_some()
    );
    let stale_head_num = 100 + MOOSE_MAX_ANCHOR_LAG_BLOCKS;
    let mut h_stale_lag = head_id(stale_head_num, 0x21, 0x20, t0);
    h_stale_lag.timestamp = Some(base_secs);
    world
        .chain
        .seed_canonical(
            h_stale_lag,
            Arc::new(two_token_snap(stale_head_num, 1)),
            None,
            true,
        )
        .unwrap();
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );
    world
        .chain
        .seed_canonical(h100.clone(), Arc::new(two_token_snap(100, 1)), None, true)
        .unwrap();

    // 5. Conflicting known canonical block hash at anchor height.
    let mut bad_hash = (*make_valid()).clone();
    bad_hash
        .stream
        .as_mut()
        .unwrap()
        .executable_plan
        .as_mut()
        .unwrap()
        .anchor_block_hash = [0x99; 32];
    insert(&mut world, Arc::new(bad_hash), epoch);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );

    // 6. Reversed token direction.
    let mut reversed = (*make_valid()).clone();
    {
        let p = reversed
            .stream
            .as_mut()
            .unwrap()
            .executable_plan
            .as_mut()
            .unwrap();
        p.token_in = pair.1;
        p.token_out = pair.0;
    }
    insert(&mut world, Arc::new(reversed), epoch);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );

    // 7. Missing or out-of-range surplus_fees vs valid zero / max 10_000 bps.
    for (fees, expected_ok) in [
        (None, false),
        (Some((10_001, 500)), false),
        (Some((500, 10_001)), false),
        (Some((0, 0)), true),
        (Some((10_000, 10_000)), true),
    ] {
        let mut d = (*make_valid()).clone();
        d.stream
            .as_mut()
            .unwrap()
            .executable_plan
            .as_mut()
            .unwrap()
            .surplus_fees = fees;
        insert(&mut world, Arc::new(d), epoch);
        assert_eq!(
            world
                .fresh_executable_moose_depth(pair, Duration::MAX)
                .is_some(),
            expected_ok,
            "surplus_fees={fees:?}"
        );
    }

    // 8. Fresh depth WITHOUT an executable plan: depth-only accessor succeeds, executable fails.
    let mut no_plan = (*make_valid()).clone();
    no_plan.stream.as_mut().unwrap().executable_plan = None;
    insert(&mut world, Arc::new(no_plan), epoch);
    assert!(world.fresh_moose_depth(pair).is_some());
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );

    // 9. Chain epoch change invalidates cached executable depth.
    insert(&mut world, make_valid(), epoch);
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_some()
    );
    world.chain.bump_epoch();
    assert!(
        world
            .fresh_executable_moose_depth(pair, Duration::MAX)
            .is_none()
    );
}

// =============================================================================
// Lending exposure coverage distinguishes loaded zero balances & obsolete epochs/regs
// =============================================================================

#[test]
fn lending_exposure_strategy_checks_coverage_epoch_and_registry_generation() {
    use crate::protocol::{LendingExposureCoverage, ProviderReadStatus};
    use std::collections::HashMap;

    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
    let cfg = base_config();
    let world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        now_ns,
    )
    .unwrap();

    struct CoverageCheckingStrategy {
        accepted_blocks: Vec<(u64, LendingExposureCoverage)>,
        rejected_count: usize,
    }
    impl Strategy for CoverageCheckingStrategy {
        fn name(&self) -> &'static str {
            "coverage-checker"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, _out: &mut ActionBuf) {
            if let Event::LendingExposuresLoaded {
                epoch,
                registry_generation,
                block_number,
                coverage,
                ..
            } = event
            {
                let cur_epoch = world.chain.chain_epoch();
                let cur_reg = world.pool().map(|p| p.registry_generation);
                if *epoch == cur_epoch
                    && cur_reg == Some(*registry_generation)
                    && coverage.neverland == ProviderReadStatus::Loaded
                    && coverage.euler == ProviderReadStatus::Loaded
                {
                    self.accepted_blocks.push((*block_number, *coverage));
                } else {
                    self.rejected_count += 1;
                }
            }
        }
    }

    let mut core = EngineCore::new(
        world,
        CoverageCheckingStrategy {
            accepted_blocks: Vec::new(),
            rejected_count: 0,
        },
    );
    let mut snap = two_token_snap(100, 1);
    snap.registry_generation = 4;
    core.seed_initial_state(head_id(100, 0x10, 0x0f, t0), Arc::new(snap))
        .unwrap();
    let cur_epoch = core.world.chain.chain_epoch();

    // 1. Stale epoch result with Loaded/Loaded MUST be rejected.
    let _ = core.step(
        Event::LendingExposuresLoaded {
            epoch: cur_epoch.saturating_sub(1),
            registry_generation: 4,
            block_number: 100,
            coverage: LendingExposureCoverage {
                neverland: ProviderReadStatus::Loaded,
                euler: ProviderReadStatus::Loaded,
            },
            debts: HashMap::new(),
            collaterals: HashMap::new(),
        },
        t0,
        now_ns,
    );

    // 2. Stale registry_generation result MUST be rejected.
    let _ = core.step(
        Event::LendingExposuresLoaded {
            epoch: cur_epoch,
            registry_generation: 3,
            block_number: 100,
            coverage: LendingExposureCoverage {
                neverland: ProviderReadStatus::Loaded,
                euler: ProviderReadStatus::Loaded,
            },
            debts: HashMap::new(),
            collaterals: HashMap::new(),
        },
        t0,
        now_ns,
    );

    // 3. Partial coverage (Unconfigured / Disabled) MUST NOT be mistaken for Loaded zero debt.
    let _ = core.step(
        Event::LendingExposuresLoaded {
            epoch: cur_epoch,
            registry_generation: 4,
            block_number: 100,
            coverage: LendingExposureCoverage {
                neverland: ProviderReadStatus::Loaded,
                euler: ProviderReadStatus::Unconfigured,
            },
            debts: HashMap::new(),
            collaterals: HashMap::new(),
        },
        t0,
        now_ns,
    );

    // 4. Current epoch + current registry_generation + Loaded/Loaded empty maps -> accepted!
    let _ = core.step(
        Event::LendingExposuresLoaded {
            epoch: cur_epoch,
            registry_generation: 4,
            block_number: 100,
            coverage: LendingExposureCoverage {
                neverland: ProviderReadStatus::Loaded,
                euler: ProviderReadStatus::Loaded,
            },
            debts: HashMap::new(),
            collaterals: HashMap::new(),
        },
        t0,
        now_ns,
    );

    assert_eq!(core.strategy.rejected_count, 3);
    assert_eq!(
        core.strategy.accepted_blocks,
        vec![(
            100,
            LendingExposureCoverage {
                neverland: ProviderReadStatus::Loaded,
                euler: ProviderReadStatus::Loaded,
            }
        )]
    );
}

#[test]
fn engine_core_parallel_compute_world_read_view_and_venue_rpc_batch() {
    use carlo_core::compute::{ComputePool, ComputePoolConfig};
    use carlo_venues::models::v2::RPC_TAG_GET_RESERVES;
    use carlo_venues::{
        ConstantProductV2Pool, PoolKey, QuoteContext, TokenInfo, U256, UpdateMode, VenueStore,
    };
    use std::sync::{Arc, Barrier};

    struct CustomValuationModel {
        scale: f64,
    }

    struct ParallelEvalStrategy {
        barrier: Arc<Barrier>,
        turns: usize,
        last_score: f64,
    }

    impl Strategy for ParallelEvalStrategy {
        fn name(&self) -> &'static str {
            "parallel-eval-test"
        }

        fn on_event(&mut self, world: &WorldState, _event: &Event, _out: &mut ActionBuf) {
            self.turns += 1;
            let view = world.read_view();
            let scale = view
                .sync_extensions
                .get::<CustomValuationModel>()
                .map(|m| m.scale)
                .unwrap_or(1.0);
            let barrier = &self.barrier;
            let venues = view.venues.expect("venues attached");
            // Prove 4-way concurrent strategy evaluation reading WorldReadView + VenueStore +
            // SyncExtensions simultaneously with zero locks!
            let total = view.compute.par_fold_reduce_with_min_batch(
                4,
                2,
                || 0.0f64,
                |acc, idx| {
                    barrier.wait();
                    let addr = [0x60 + idx as u8; 20];
                    let r0 = venues
                        .curve(
                            PoolKey::Address(addr),
                            [0x11; 20],
                            [0x22; 20],
                            &QuoteContext::direct(),
                        )
                        .map(|c| c.r0)
                        .unwrap_or(0.0);
                    *acc += r0 * scale;
                },
                |a, b| a + b,
            );
            self.last_score = total;
        }
    }

    let pool = ComputePool::new(ComputePoolConfig {
        workers: 4,
        min_batch: 2,
        ..ComputePoolConfig::default()
    });
    let tok_a = [0x11; 20];
    let tok_b = [0x22; 20];
    let mut store = VenueStore::default().with_compute_pool(pool.clone());
    for i in 0..6u8 {
        store
            .register_pool(Box::new(
                ConstantProductV2Pool::uniswap_v2(
                    [0x60 + i; 20],
                    format!("p-{i}"),
                    TokenInfo::new(tok_a, 6),
                    TokenInfo::new(tok_b, 6),
                    UpdateMode::EventsOnly,
                )
                .with_reserves(1_000_000_000_000, 10_000_000_000_000, 100),
            ))
            .unwrap();
    }

    let t0 = Instant::now();
    let now_ns = 1_735_000_000_000_000_000u64;
    let cfg = base_config();
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        now_ns,
    )
    .unwrap()
    .with_compute_pool(pool);
    world.venues = Some(store);
    world
        .sync_extensions
        .insert(CustomValuationModel { scale: 2.0 });

    let strat = ParallelEvalStrategy {
        barrier: Arc::new(Barrier::new(4)),
        turns: 0,
        last_score: 0.0,
    };
    let mut core = EngineCore::new(world, strat);
    let head = ChainBlockHead::new(100, [0xaa; 32], None, 10);
    core.seed_initial_state(head, Arc::new(DecodedPoolSnapshot::empty_placeholder(100)))
        .unwrap();

    // Deliver a 6-pool VenueRpcBatchUpdated: all 6 pools decode concurrently in ONE turn and
    // invoke Strategy::on_event ONCE!
    let updates: Vec<carlo_venues::VenueRpcPoolUpdate> = (0..6u8)
        .map(|i| {
            let mut raw = Vec::with_capacity(96);
            raw.extend_from_slice(&U256::from_u128(1_000_000_000_000).to_be_bytes());
            raw.extend_from_slice(
                &U256::from_u128(20_000_000_000_000 + u128::from(i) * 1_000_000_000_000)
                    .to_be_bytes(),
            );
            raw.extend_from_slice(&U256::from_u128(0).to_be_bytes());
            (
                PoolKey::Address([0x60 + i; 20]),
                vec![(RPC_TAG_GET_RESERVES, raw)],
            )
        })
        .collect();
    let _ = core.step(
        Event::VenueRpcBatchUpdated(Box::new(crate::protocol::VenueRpcBatchUpdate {
            block_number: 100,
            block_timestamp: 0,
            proposal_key: None,
            updates,
        })),
        t0 + Duration::from_millis(50),
        now_ns + 50_000_000,
    );
    assert_eq!(core.strategy.turns, 1, "6-pool RPC batch must fire strategy ONCE");
    assert!(core.strategy.last_score > 160.0);
}

#[test]
fn parallel_moose_taker_planner_matches_inline_across_many_pairs() {
    use crate::moose::{MooseDepthSnapshot, MooseDepthStreamMeta, MooseExecutablePlan, MooseGasBand};
    use crate::strategy::{
        DefaultExecutionPricer, DefaultRiskPolicy, DefaultSendScheduler, MooseTakerPlanner,
        TakerPlanner,
    };
    use crate::world::CachedPairDepth;
    use carlo_core::compute::{ComputePool, ComputePoolConfig};
    use carlo_core::config::{TakerPairConfig, TokenConfig};
    use carlo_core::taker::MooseLaneDepth;
    use carlo_core::wire::format_address;

    let t0 = Instant::now();
    let now_secs = 1_735_000_000u64;
    let now_ns = now_secs * 1_000_000_000;

    let build_world = |compute: ComputePool| {
        let mut cfg = base_config();
        cfg.taker.enabled = true;
        cfg.taker.min_trade_usd = 10.0;
        cfg.taker.max_trade_usd = 500.0;
        cfg.taker.required_surplus_gas_multiplier = 1.0;
        cfg.taker.min_net_surplus_usd = 0.01;
        cfg.taker.bundle_fresh_prices = false;
        cfg.taker.pairs.clear();
        cfg.monte.tokens.clear();

        // 8 tokens (USDC fixed $1 + 7 live tokens) -> 7 directed taker pairs.
        let mut tokens = Vec::new();
        let usdc_addr = [0x01; 20];
        cfg.monte.tokens.push(TokenConfig {
            symbol: "USDC".to_owned(),
            address: format_address(&usdc_addr),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_strategy_id: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            bid_spread_bps: 10.0,
            ask_spread_bps: 10.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff: 0.0,
        });
        tokens.push(DecodedTokenRecord {
            index: 0,
            address: usdc_addr,
            decimals: 6,
            category: 0,
            is_rebasing: false,
            bid_spread_units: 10,
            ask_spread_units: 10,
            volume_rate_units: 0,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(1.0).unwrap(),
            price_usd: Some(1.0),
            physical_balance: 500_000_000_000,
            accounted_units: 500_000_000_000,
            stored_multiplier: 1_000_000_000_000_000_000,
        });

        for i in 1..=7u8 {
            let addr = [0x10 + i; 20];
            let sym = format!("T{i}");
            let val_key = format!("t{i}_usd");
            let rate_key = format!("rate_usdc_t{i}");
            cfg.monte.tokens.push(TokenConfig {
                symbol: sym.clone(),
                address: format_address(&addr),
                decimals: 6,
                category: 1,
                is_rebasing: false,
                fixed_price_usd: None,
                monte_valuation_key: Some(val_key),
                monte_strategy_id: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                bid_spread_bps: 10.0,
                ask_spread_bps: 10.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff: 0.0,
            });
            cfg.taker.pairs.push(TakerPairConfig {
                token_in: "USDC".to_owned(),
                token_out: sym,
                monte_market_rate_key: Some(rate_key),
                monte_onchain_price_in_key: None,
                monte_onchain_price_out_key: None,
                monte_strategy_id: None,
                invert_rate: false,
                taker_volume_buffer: Some(0.2),
                min_trade_usd: Some(10.0),
                max_trade_usd: Some(500.0),
            });
            tokens.push(DecodedTokenRecord {
                index: i,
                address: addr,
                decimals: 6,
                category: 1,
                is_rebasing: false,
                bid_spread_units: 10,
                ask_spread_units: 10,
                volume_rate_units: 0,
                wrapper_kind: 0,
                wrapper_refund_permille: 0,
                wrapper_coeff_wad: 0,
                enabled: true,
                risk_ready: true,
                wrapper_ready: true,
                packed_price: encode_price_usd(10.0).unwrap(),
                price_usd: Some(10.0),
                physical_balance: 50_000_000_000,
                accounted_units: 50_000_000_000,
                stored_multiplier: 1_000_000_000_000_000_000,
            });
        }
        cfg.taker.mon_valuation_key = Some("t1_usd".to_owned());

        let mut world = WorldState::new(
            Arc::new(cfg),
            ShadowMode::Local,
            None,
            ChainFeedCapabilities::rpc_polling(),
            None,
            t0,
            now_ns,
        )
        .unwrap()
        .with_compute_pool(compute);

        let mut snap = DecodedPoolSnapshot::empty_placeholder(100);
        snap.paused = false;
        snap.enabled = true;
        snap.risk_ready = true;
        snap.wrapper_ready = true;
        snap.shadow_mode = false;
        snap.posted_block = 100;
        snap.price_sequence = 1;
        snap.registry_generation = 1;
        snap.risk_sequence = 1;
        snap.wrapper_sequence = 1;
        snap.max_age = 20;
        snap.token_count = tokens.len();
        snap.category_count = 2;
        snap.token_enabled_mask = (1u64 << tokens.len()) - 1;
        snap.token_risk_ready_mask = (1u64 << tokens.len()) - 1;
        snap.token_wrapper_ready_mask = (1u64 << tokens.len()) - 1;
        snap.sides_mask = (1u64 << (tokens.len() * 2)) - 1;
        snap.base_fee_per_gas = 1_000_000_000;
        snap.taker_contract = [0x99; 20];
        snap.tokens = tokens;
        snap.categories = vec![
            carlo_core::snapshot::DecodedCategoryRecord {
                category: 0,
                anchor_token_index: 0,
                category_spread_units: 0,
                external_offset_micro: 0,
                wrapper_target_micro_usd: 0,
            },
            carlo_core::snapshot::DecodedCategoryRecord {
                category: 1,
                anchor_token_index: 1,
                category_spread_units: 0,
                external_offset_micro: 0,
                wrapper_target_micro_usd: 0,
            },
        ];
        snap.covariance_ticks = vec![vec![0, 0], vec![0, 0]];
        for slot in [
            carlo_core::wire::SLOT_TOKEN_CAP,
            carlo_core::wire::SLOT_TOKEN_CAP + 1,
            carlo_core::wire::SLOT_CATEGORY_CAP,
            carlo_core::wire::SLOT_CATEGORY_CAP + 1,
        ] {
            snap.page_words[usize::from(slot)] = carlo_core::wire::Word([0xff; 32]);
        }
        let mut head = ChainBlockHead::new(100, [0xbb; 32], None, 1_000_000_000);
        head.timestamp = Some(now_secs);
        world
            .chain
            .seed_canonical(head, Arc::new(snap), None, false)
            .unwrap();

        for i in 1..=7u8 {
            let addr = [0x10 + i; 20];
            let val_slot = world.signals.register_valuation_slot(format!("t{i}_usd"));
            world
                .signals
                .set_valuation_slot(val_slot, 10.0, true, t0, Some(now_ns));
            // Market rate offers 0.105 + 0.002*i token_out per USDC (worth $1.05+ per $1 -> profitable!)
            let rate_slot = world.signals.register_rate_slot(format!("rate_usdc_t{i}"));
            let rate = 0.105 + 0.002 * f64::from(i);
            world
                .signals
                .set_rate_slot(rate_slot, rate, true, t0, Some(now_ns));

            let max_in_raw = 500_000_000u128;
            let mut max_in_be = [0u8; 32];
            max_in_be[16..32].copy_from_slice(&max_in_raw.to_be_bytes());
            let mut sig = [0u8; 97];
            sig[..32].copy_from_slice(&max_in_be);
            let plan = MooseExecutablePlan {
                token_in: usdc_addr,
                token_out: addr,
                quote_id: [i; 32],
                deadline: now_secs + 60,
                anchor_block_number: 100,
                anchor_block_hash: [0xbb; 32],
                routes_hash: [i; 32],
                xstocks_hash: [0u8; 32],
                max_input_be: max_in_be,
                plan_signature: sig,
                routes_abi_tail: vec![0u8; 64].into(),
                xstocks_abi_tail: vec![0u8; 32].into(),
                pre_engine_buffer_gas: 100_000,
                shared_depth_trigger_raw: None,
                surplus_fees: Some((0, 0)),
            };
            world.moose_depths.insert(
                (usdc_addr, addr),
                CachedPairDepth {
                    epoch: world.chain.chain_epoch(),
                    depth: Arc::new(MooseDepthSnapshot {
                        lanes: vec![MooseLaneDepth {
                            max_input_raw: max_in_raw,
                            start_offset_wad: 0,
                            slope_wad_per_input: 0,
                            quad_wad_per_input2: 0,
                        }],
                        routes: Vec::new(),
                        simulation_block: 100,
                        est_tx_gas: 800_000,
                        est_execution_gas: 500_000,
                        stream: Some(MooseDepthStreamMeta {
                            material_id: [i; 32],
                            routes_hash: [i; 32],
                            anchor_block_hash: [0xbb; 32],
                            anchor_head_time_unix_ms: now_secs * 1_000,
                            book_block: 100,
                            max_input_raw: max_in_raw,
                            gas_bands: vec![MooseGasBand {
                                max_input_raw: max_in_raw,
                                gas_limit: 600_000,
                            }],
                            executable_plan: Some(plan),
                        }),
                    }),
                    updated_at: t0,
                },
            );
        }
        world.rebind_signals();
        world
    };

    let world_seq = build_world(ComputePool::inline());
    let world_par = build_world(ComputePool::new(ComputePoolConfig {
        workers: 4,
        min_batch: 2,
        ..ComputePoolConfig::default()
    }));

    let mut planner_seq = MooseTakerPlanner::new();
    let mut planner_par = MooseTakerPlanner::new();
    let mut risk_s = DefaultRiskPolicy::new();
    let mut pricer_s = DefaultExecutionPricer::new();
    let mut sched_s = DefaultSendScheduler::new();
    let mut out_seq = ActionBuf::with_capacity(4);
    planner_seq.plan(&world_seq, &mut risk_s, &mut pricer_s, &mut sched_s, &mut out_seq);

    let mut risk_p = DefaultRiskPolicy::new();
    let mut pricer_p = DefaultExecutionPricer::new();
    let mut sched_p = DefaultSendScheduler::new();
    let mut out_par = ActionBuf::with_capacity(4);
    planner_par.plan(&world_par, &mut risk_p, &mut pricer_p, &mut sched_p, &mut out_par);

    let seq_actions: Vec<_> = out_seq.drain().collect();
    let par_actions: Vec<_> = out_par.drain().collect();
    assert_eq!(seq_actions.len(), 1);
    assert_eq!(par_actions.len(), 1);
    let (Action::ExecuteTakerBatch(bs), Action::ExecuteTakerBatch(bp)) =
        (&seq_actions[0], &par_actions[0])
    else {
        panic!("expected ExecuteTakerBatch from both inline and parallel planners");
    };
    assert_eq!(bs.len(), 7);
    assert_eq!(bp.len(), 7);
    for (a, b) in bs.iter().zip(bp.iter()) {
        assert_eq!(a.pair_key, b.pair_key);
        assert_eq!(a.amount_in_raw, b.amount_in_raw);
        assert_eq!(a.planned_min_amount_out_raw, b.planned_min_amount_out_raw);
        assert_eq!(a.outer_gas_limit, b.outer_gas_limit);
        assert_eq!(a.taker_calldata, b.taker_calldata);
    }
}
