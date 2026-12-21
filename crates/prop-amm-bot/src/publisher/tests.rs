use super::*;
use super::tracker::*;
use crate::modules::TakerPlanContext;
use crate::moose::MooseClient;
use crate::taker::{TakerRuntimeState, plan_best_taker_submission, refresh_taker_depths, taker_sides_allowed};
use prop_amm_core::cadence::UpdateRoute;
use prop_amm_core::config::{
    BorrowsMode, CadenceConfig, CategoryConfig, ChainConfig, ContractConfig, GasConfig,
    LendingConfig, MetricsConfig, MonteConfig, RiskConfig, SendersConfig, ShadowConfig,
    TakerConfig, TokenConfig,
};
use prop_amm_core::modules::{
    DefaultExecutionPricingModule, DefaultSendTimingModule, MaintenancePricingContext,
    MakerPricingContext, MakerTimingContext,
};
use prop_amm_core::snapshot::{DecodedCategoryRecord, DecodedTokenRecord};
use prop_amm_core::taker::TakerPayment;
use prop_amm_core::wire::{DefenseConfig, Word, encode_price_usd};

fn dummy_snapshot(tokens: Vec<DecodedTokenRecord>, categories: Vec<DecodedCategoryRecord>) -> DecodedPoolSnapshot {
    let n = tokens.len();
    let c = categories.len();
    DecodedPoolSnapshot {
        schema_version: 9,
        block_number: 1000,
        base_fee_per_gas: 50_000_000_000,
        parent_block_hash: [0u8; 32],
        layout_version: 9,
        token_count: n,
        category_count: c,
        price_sequence: 1,
        posted_block: 999,
        sides_mask: (1u64 << (2 * n)) - 1,
        paused: false,
        enabled: true,
        risk_ready: true,
        wrapper_ready: true,
        max_age: 20,
        widen_per_block_units: 50,
        lambda_q: 0,
        registry_generation: 3,
        risk_sequence: 1,
        wrapper_sequence: 1,
        lending_sequence: 0,
        admin: [0x11; 20],
        taker_contract: [0u8; 20],
        shadow_mode: false,
        token_enabled_mask: (1u64 << n) - 1,
        token_risk_ready_mask: (1u64 << n) - 1,
        token_wrapper_ready_mask: (1u64 << n) - 1,
        defense: DefenseConfig {
            enabled: true,
            fastlane_enabled: true,
            priority_fee_enabled: true,
            same_block_discount_enabled: true,
            fastlane_friction_units: 1200,
            tier1_ratio_bps: 5000,
            tier1_friction_units: 600,
            tier2_ratio_bps: 10000,
            tier2_friction_units: 800,
            tier3_ratio_bps: 15000,
            tier3_friction_units: 1200,
            same_block_divisor: 4,
            same_block_subtract_units: 100,
            zero_base_fee_friction_units: 1200,
        },
        pair_mask_0: Word::zero(),
        pair_mask_1: Word::zero(),
        tokens,
        categories,
        covariance_ticks: vec![vec![0; c]; c],
        native_balance_wei: 0,
        neverland_pool: [0u8; 20],
        neverland_borrow_mask: 0,
        neverland_provider: [0u8; 20],
        neverland_oracle: [0u8; 20],
        neverland_collateral: [0u8; 20],
        euler_evc: [0u8; 20],
        wmon: [0u8; 20],
        fastlane_auction: [0u8; 20],
        page_words: [Word::zero(); 128],
    }
}

fn make_tok(index: u8, addr_byte: u8, decimals: u8, category: u8, price_usd: f64, balance: u128) -> DecodedTokenRecord {
    DecodedTokenRecord {
        index,
        address: [addr_byte; 20],
        decimals,
        category,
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
        packed_price: encode_price_usd(price_usd).unwrap(),
        price_usd: Some(price_usd),
        accounted_units: balance,
        physical_balance: balance,
        stored_multiplier: 0,
    }
}

fn base_cfg(tokens: Vec<TokenConfig>, categories: Vec<CategoryConfig>) -> BotConfig {
    BotConfig {
        chain: ChainConfig {
            chain_id: 143,
            rpc_urls: vec!["http://127.0.0.1:8545".to_owned()],
            block_time_ms: 300,
            head_poll_ms: 100,
            exec_events: Default::default(),
        },
        contract: ContractConfig {
            prop_amm_address: format_address(&[0xaa; 20]),
            factory_address: None,
            wmon_address: format_address(&[0xbb; 20]),
            fastlane_auction_address: format_address(&[0xcc; 20]),
        },
        monte: MonteConfig {
            nats_addr: "127.0.0.1:4222".to_owned(),
            strategy_status_subjects: vec![],
            valuation_subjects: vec![],
            offchain_short_subjects: vec![],
            side_control_subjects: vec![],
            allowed_strategy_ids: vec![],
            monte_strategy_json: None,
            max_feed_silence_secs: 10.0,
            tokens,
            categories,
            pair_spreads_bps: Default::default(),
        },
        risk: RiskConfig::default(),
        cadence: CadenceConfig::default(),
        gas: GasConfig::default(),
        senders: SendersConfig::default(),
        lending: LendingConfig::default(),
        taker: TakerConfig::default(),
        shadow: ShadowConfig::default(),
        metrics: MetricsConfig::default(),
    }
}

#[test]
fn missing_mark_never_fabricates_dollar_and_disables_shared_category() {
    // Category 0 has USDC ($1, fresh) and STABLE2 ($2 onchain, 100k inventory, MISSING valuation!)
    // Category 1 has WETH ($2000, fresh).
    let snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
            make_tok(2, 0x03, 6, 0, 2.0, 100_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("weth_fv".into()),
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "STABLE2".into(), address: format_address(&[0x03; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("stable2_fv".into()),
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![],
    );
    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    vals.update("weth_fv", 2000.0, true, "test");
    // Intentionally DO NOT populate "stable2_fv"

    let plan = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
    // Token 2 retains its $2 onchain mark (NOT fabricated $1!)
    assert!((plan.prices_usd[2] - 2.0).abs() < 1e-6);
    // BOTH token 0 (USDC) and token 2 (STABLE2) in category 0 MUST have sides cleared!
    // Only token 1 (WETH, bits 2..3 = 0x0c) remains live!
    assert_eq!(plan.sides_mask, 0x0c);
}

#[test]
fn compaction_remaps_category_targets_and_converts_debt_to_anchor_units() {
    // Config defines categories 0 (A, target=5), 1 (B, target=7, RETIRED), 2 (C, target=99, anchor=C_ANCHOR@$1, debt token C_ALT@$2).
    // Onchain after retiring B: A is onchain cat 0, C compacted into onchain cat 1!
    let snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 100_000_000),
            make_tok(1, 0x02, 6, 1, 1.0, 100_000_000), // C_ANCHOR ($1)
            make_tok(2, 0x03, 6, 1, 2.0, 100_000_000), // C_ALT ($2)
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "A".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "C_ANCHOR".into(), address: format_address(&[0x02; 20]), decimals: 6, category: 2,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "C_ALT".into(), address: format_address(&[0x03; 20]), decimals: 6, category: 2,
                is_rebasing: false, fixed_price_usd: Some(2.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![
            CategoryConfig { category: 0, anchor_symbol: "A".into(), category_spread_bps: 0.0, target_anchor_units: 5.0, wrapper_target_usd: 1000.0, covariance_row: vec![0.0] },
            CategoryConfig { category: 1, anchor_symbol: "B_RETIRED".into(), category_spread_bps: 9.0, target_anchor_units: 7.0, wrapper_target_usd: 7777.0, covariance_row: vec![0.0, 5e-6] },
            CategoryConfig { category: 2, anchor_symbol: "C_ANCHOR".into(), category_spread_bps: 2.0, target_anchor_units: 99.0, wrapper_target_usd: 9999.0, covariance_row: vec![0.0, 0.0, 2e-6] },
        ],
    );
    cfg.risk.borrows_mode = BorrowsMode::Onchain;
    cfg.risk.neverland_enabled = true;

    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    // 10 units of C_ALT at $2 = $20 = 20 anchor units (NOT 10!)
    let mut debts = HashMap::new();
    debts.insert([0x03; 20], 10.0);

    let risk = build_risk_input(&cfg, &snap, &vals, &shorts, &debts, &HashMap::new(), 2).unwrap();
    // Onchain category 1 MUST receive C's target (-99) minus 20 anchor units of debt = -119_000_000 micro units!
    assert_eq!(risk.category_offsets_micro[0], -5_000_000);
    assert_eq!(risk.category_offsets_micro[1], -119_000_000);
    assert!((risk.category_spreads_bps[1] - 2.0).abs() < 1e-9);
    assert!((risk.covariance_matrix[1][1] - 2e-6).abs() < 1e-12);

    let wrap = build_wrapper_input(&cfg, &snap, 2).unwrap();
    assert_eq!(wrap.category_targets_micro_usd[1], 9_999_000_000);
}

#[test]
fn sequence_tracker_never_strands_outside_window_after_reverts() {
    let snap = dummy_snapshot(vec![make_tok(0, 0x01, 6, 0, 1.0, 100)], vec![
        DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
    ]);
    let mut trk = PublicationTracker::default();
    let prop_amm = [0xaa; 20];
    // Simulate 20 consecutive reverted submissions -> tracker clears each revert and stays at seq 2!
    for i in 0..20u8 {
        let (res_id, seq) = trk
            .reserve_price_sequence(
                snap.price_sequence,
                snap.registry_generation,
                1005,
                1000,
                0x03,
                vec![1.0],
            )
            .unwrap();
        assert_eq!(seq, 2);
        let h = [i; 32];
        trk.commit_price_reservation(res_id, h);
        let reverted = TxReceipt { status: false, block_number: 1001, gas_used: 50_000, effective_gas_price: 50, logs: vec![] };
        assert!(!trk.on_tx_receipt_with_backoff(LANE_PRICES, h, &prop_amm, &reverted, true));
    }
    assert_eq!(trk.next_admissible_price_sequence(snap.price_sequence), Some(2));
    // Repeated reverts activate backoff; registry generation bump clears it immediately.
    assert!(trk.is_backed_off(LANE_PRICES));
    let mut next_gen_snap = snap.clone();
    next_gen_snap.registry_generation += 1;
    trk.reconcile_canonical(&next_gen_snap, 1002);
    assert!(!trk.is_backed_off(LANE_PRICES));
}

#[test]
fn wrappers_need_publish_detects_config_drift_even_when_ready() {
    let snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 100),
            make_tok(1, 0x02, 18, 1, 2000.0, 100),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                is_rebasing: false, fixed_price_usd: Some(2000.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![
            CategoryConfig { category: 0, anchor_symbol: "USDC".into(), category_spread_bps: 0.0, target_anchor_units: 0.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0] },
            CategoryConfig { category: 1, anchor_symbol: "WETH".into(), category_spread_bps: 0.0, target_anchor_units: 0.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0, 0.0] },
        ],
    );
    // Onchain matches config -> no republish needed
    assert!(!wrappers_need_publish(&cfg, &snap).unwrap());

    // Operator changes wrapper_kind & coeff in config and restarts -> MUST detect drift!
    cfg.monte.tokens[1].wrapper_kind = 1;
    cfg.monte.tokens[1].wrapper_coeff = 0.002;
    assert!(wrappers_need_publish(&cfg, &snap).unwrap());

    // Revert token wrapper and change only category wrapper_target_usd -> MUST detect drift!
    cfg.monte.tokens[1].wrapper_kind = 0;
    cfg.monte.tokens[1].wrapper_coeff = 0.0;
    cfg.monte.categories[1].wrapper_target_usd = 50_000.0;
    assert!(wrappers_need_publish(&cfg, &snap).unwrap());
}

#[test]
fn missing_offchain_hedge_pulls_category_sides_when_lambda_positive() {
    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 100_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 50_000_000_000_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: -50_000_000, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    snap.lambda_q = 100_000; // lambda = 0.1 > 0

    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("weth_fv".into()),
                monte_position_instrument: Some("HL.ETHUSDCP".into()), monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![],
    );
    cfg.risk.borrows_mode = BorrowsMode::Offchain;
    cfg.risk.lambda = 0.1;

    let vals = ValuationStore::new();
    vals.update("weth_fv", 2000.0, true, "test");
    let shorts = OffchainShortStore::new();

    // Hedge position vanished/missing -> WETH sides MUST be pulled AND category 1 flagged compromised for taker!
    let comp_missing = compute_compromised_categories(&cfg, &snap, &vals, &shorts);
    assert_eq!(comp_missing, vec![false, true]);
    let plan_missing = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
    assert_eq!(plan_missing.sides_mask, 0x03);

    // Once fresh hedge position arrives -> BOTH USDC and WETH sides become live (0x0f) & uncompromised!
    shorts.update("HL.ETHUSDCP", -50.0, "test");
    let comp_fresh = compute_compromised_categories(&cfg, &snap, &vals, &shorts);
    assert_eq!(comp_fresh, vec![false, false]);
    let plan_fresh = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
    assert_eq!(plan_fresh.sides_mask, 0x0f);
}

#[test]
fn failed_taker_composite_clears_pending_price_without_backing_off_maker_lane() {
    let prop_amm = [0xaa; 20];
    let mut trk = PublicationTracker::default();
    let tx_hash = [0x42; 32];
    let (res_id, seq) = trk
        .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2000.0])
        .unwrap();
    assert_eq!(seq, 2);
    trk.commit_price_reservation(res_id, tx_hash);
    let reverted = TxReceipt {
        status: false,
        block_number: 1001,
        gas_used: 300_000,
        effective_gas_price: 50_000_000_000,
        logs: vec![],
    };
    // Composite executeTakerWithPrices failure passes `apply_backoff_on_fail = false`
    assert!(!trk.on_tx_receipt_with_backoff(LANE_PRICES, tx_hash, &prop_amm, &reverted, false));
    assert!(trk.pending_prices.is_empty(), "pending price must be cleared so sequence window never strands");
    assert!(!trk.is_backed_off(LANE_PRICES), "taker composite revert must NOT back off Maker price lane");
}

#[tokio::test]
async fn taker_aborts_on_inflight_monte_invalidation_insufficient_cap_and_moose_surplus_fee() {
    use prop_amm_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP};
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
        ],
        vec![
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
        ],
    );
    let mut caps = Word::zero();
    caps.or_bits(0, 24, 0x00ff_ffff).unwrap();
    caps.or_bits(24, 24, 0x00ff_ffff).unwrap();
    snap.page_words[usize::from(SLOT_TOKEN_CAP)] = caps;
    snap.page_words[usize::from(SLOT_CATEGORY_CAP)] = caps;
    snap.taker_contract = [0x99; 20];

    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(),
                address: format_address(&[0x01; 20]),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: Some(1.0),
                monte_valuation_key: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 1.0,
                ask_spread_bps: 1.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WETH".into(),
                address: format_address(&[0x02; 20]),
                decimals: 18,
                category: 1,
                is_rebasing: false,
                fixed_price_usd: None,
                monte_valuation_key: Some("weth_fv".into()),
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 2.0,
                ask_spread_bps: 2.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            },
        ],
        vec![],
    );
    cfg.taker.enabled = true;
    cfg.taker.use_onchain_sizing_call = false;
    cfg.taker.max_trade_usd = 10_000.0;
    cfg.taker.taker_volume_buffer = 0.0;
    cfg.cadence.fastlane.enabled = false;
    cfg.taker.mon_valuation_key = Some("mon_usd".into());
    cfg.taker.pairs.push(
        serde_json::from_str(r#"{"token_in":"WETH","token_out":"USDC","monte_market_rate_key":"market"}"#)
            .unwrap(),
    );

    let head = BlockHead {
        block_number: 1000,
        block_hash: [0; 32],
        base_fee_wei: 100_000_000_000,
    };
    let live_head = Arc::new(RwLock::new(head.clone()));
    let live_snap = Arc::new(RwLock::new(snap.clone()));
    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    let rates = MarketRateStore::new();

    // Local mock Moose server serving 3 scenarios (each: depth refresh + execution quote = 2 reqs):
    //   Scenario 1 (reqs 0..2): In-flight Monte invalidation during execution quote -> MUST abort!
    //   Scenario 2 (reqs 2..4): Execution quote has insufficient external capacity -> MUST abort!
    //   Scenario 3 (reqs 4..6): Stale signed Moose curve triggers 20 USDC surplus fee wiping 10 USDC arb -> MUST abort!
    let srv = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", srv.local_addr().unwrap());
    let moose = MooseClient::new(addr.clone(), [0x55; 20], 143).unwrap();
    moose.set_surplus_fee_params(5000, 100);
    let rpc = RpcClient::new(vec![addr.clone()]).unwrap();
    let leader = FastLaneLeaderClient::new(addr).unwrap();
    let v_bg = vals.clone();
    let r_bg = rates.clone();

    let handle = std::thread::spawn(move || {
        for i in 0..6 {
            let (mut s, _) = srv.accept().unwrap();
            let mut bytes = Vec::new();
            let req = loop {
                let mut buf = [0u8; 1024];
                let n = s.read(&mut buf).unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
                if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n")
                    && let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes[pos + 4..])
                {
                    break body;
                }
            };
            if i == 1 {
                // Scenario 1: invalidate WETH valuation + market rate while quote HTTP is in flight!
                v_bg.invalidate("weth_fv", "test");
                r_bg.invalidate("market", "test");
            }
            let agg = format_address(&[0x55; 20]);
            let (max_in, r0_wad) = match i {
                3 => ("1000000000000000000", "2010000000000000000000"), // Scenario 2: only 1 WETH external cap vs 5 WETH requested!
                5 => ("10000000000000000000", "1994000000000000000000"), // Scenario 3: stale signed baseline 1994 -> 20 USDC Moose fee > 10 USDC gross edge!
                _ => ("10000000000000000000", "2002000000000000000000"),
            };
            let curve = json!({
                "inputScale": "1000000000000000000",
                "outputScale": "1000000",
                "maxInput": max_in,
                "r0Wad": r0_wad,
                "r1Wad": "0",
                "r2Wad": "0"
            });
            let body = json!({
                "spender": agg,
                "trade": {
                    "amountIn": req["amountIn"],
                    "minAmountOut": "9000000000",
                    "tokenIn": req["tokenIn"],
                    "tokenOut": req["tokenOut"],
                    "executionGas": 10_000_000,
                    "routes": [{
                        "curve": curve,
                        "hops": [{"pools": [{"pool": format_address(&[0x22; 20]), "curve": curve}]}]
                    }]
                },
                "transaction": {
                    "chainId": 143,
                    "to": agg,
                    "data": format!("0x6bfef1b7{}", "00".repeat(160))
                }
            })
            .to_string();
            write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        }
    });

    let state = TakerRuntimeState::new();
    let pricing = DefaultExecutionPricingModule::new(cfg.gas.clone(), cfg.cadence.fastlane.bid_mon);
    let timing = DefaultSendTimingModule::new(cfg.cadence.clone());

    // Scenario 1: In-flight Monte invalidation -> MUST return None!
    vals.update("weth_fv", 2200.0, true, "test");
    vals.update("mon_usd", 0.05, true, "test");
    rates.update("market", 2300.0, true, "test");
    refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
    let s1 = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await;
    assert!(s1.is_none(), "in-flight Monte invalidation must abort taker submission");

    // Scenario 2: Fresh external capacity (1 WETH) < chosen amount_in (5 WETH) -> MUST return None!
    vals.update("weth_fv", 2000.0, true, "test");
    rates.update("market", 2010.0, true, "test");
    refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
    let s2 = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await;
    assert!(s2.is_none(), "insufficient fresh external capacity must abort taker submission");

    // Scenario 3: Gross 10 USDC arb (5 WETH @ 2002 vs 2000) wiped out by 20 USDC Moose surplus fee -> MUST return None!
    vals.update("weth_fv", 2000.0, true, "test");
    rates.update("market", 2002.0, true, "test");
    refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;
    let s3 = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x03; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await;
    assert!(s3.is_none(), "Moose surplus fee wiping out expected surplus must abort taker submission");

    handle.join().unwrap();
}

#[test]
fn dual_shadow_modes_enforce_zero_key_local_sandbox_and_onchain_safety_gate() {
    // 1. Local shadow mode starts cleanly with ZERO env keys AND prop_amm_address = 0x000...000!
    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(),
                address: format_address(&[0x01; 20]),
                decimals: 6,
                category: 0,
                is_rebasing: false,
                fixed_price_usd: Some(1.0),
                monte_valuation_key: None,
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 1.0,
                ask_spread_bps: 1.0,
                volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WMON".into(),
                address: format_address(&[0x02; 20]),
                decimals: 18,
                category: 1,
                is_rebasing: false,
                fixed_price_usd: None,
                monte_valuation_key: Some("mon_fair_usd".into()),
                monte_position_instrument: None,
                monte_position_unit_scale: 1.0,
                monte_strategy_id: None,
                bid_spread_bps: 2.0,
                ask_spread_bps: 2.0,
                volume_rate_bps_per_1000_usd: 0.1,
                wrapper_kind: 0,
                wrapper_coeff: 0.0,
                wrapper_refund_permille: 0,
            },
        ],
        vec![],
    );
    cfg.contract.prop_amm_address = format_address(&[0u8; 20]);
    cfg.senders.updater_keys_env = "NON_EXISTENT_TEST_UPDATER_KEYS_ENV".into();
    cfg.senders.gas_refiller_key_env = "NON_EXISTENT_TEST_REFILLER_KEY_ENV".into();

    let svc = PublisherService::new_with_options(
        cfg.clone(),
        ValuationStore::new(),
        OffchainShortStore::new(),
        true,
        Some(ShadowMode::Local),
    )
    .expect("local shadow mode must start without keys or deployed PropAMM address");
    assert!(svc.rt.sender_pool.is_none());
    assert!(svc.rt.gas_refiller_signer.is_none());
    assert!(!svc.rt.capital.is_enabled());

    // Synthetic local snapshot exposes both tokens & directed pairs ready for local simulation
    let head = BlockHead {
        block_number: 500,
        block_hash: [0u8; 32],
        base_fee_wei: 50_000_000_000,
    };
    let syn = build_synthetic_local_snapshot(&cfg, &head).unwrap();
    assert_eq!(syn.token_count, 2);
    assert!(syn.shadow_mode);
    assert!(syn.is_directed_pair_enabled(0, 1));
    assert!(syn.is_directed_pair_enabled(1, 0));

    // 2. Onchain shadow mode MUST reject a pool with shadow_mode == false and accept shadow_mode == true!
    let mut live_snap = dummy_snapshot(vec![make_tok(0, 0x01, 6, 0, 1.0, 1_000_000)], vec![]);
    live_snap.shadow_mode = false;
    assert!(
        validate_shadow_mode_snapshot(ShadowMode::Onchain, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_err()
    );
    live_snap.shadow_mode = true;
    assert!(
        validate_shadow_mode_snapshot(ShadowMode::Onchain, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_ok()
    );
    // Live mode accepts either (warns if onchain shadow_mode == true)
    assert!(validate_shadow_mode_snapshot(ShadowMode::Off, [0xaa; 20], &live_snap, &cfg.chain.rpc_urls).is_ok());
}

#[test]
fn custom_chain_feed_plugs_in_and_deduplicates_exec_event_vs_rpc_tx_settlement() {
    use crate::chain_feed::ChannelChainFeed;

    let mut cfg = base_cfg(
        vec![TokenConfig {
            symbol: "USDC".into(),
            address: format_address(&[0x01; 20]),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            monte_strategy_id: None,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 0,
            wrapper_coeff: 0.0,
            wrapper_refund_permille: 0,
        }],
        vec![],
    );
    cfg.contract.prop_amm_address = format_address(&[0u8; 20]);

    let (_tx, feed) = ChannelChainFeed::new(
        "custom-exec-events",
        ChainFeedCapabilities::full_exec_events(),
        32,
    );
    let svc = PublisherService::new_with_options(
        cfg,
        ValuationStore::new(),
        OffchainShortStore::new(),
        true,
        Some(ShadowMode::Local),
    )
    .unwrap()
    .with_chain_feed(Box::new(feed));

    assert_eq!(svc.chain_feed.as_ref().unwrap().name(), "custom-exec-events");
    assert!(svc.chain_feed.as_ref().unwrap().capabilities().provides_tx_receipts);

    // Verify once-only deduplication when an execution event settles an in-flight tx before RPC!
    let tx_hash = [0x99; 32];
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_hash,
        InFlightTxMeta {
            sender: [0x11; 20],
            nonce: 4,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: None,
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    let mut lane1 = [0u8; 32];
    lane1[31] = LANE_PRICES;
    let inc = ChainTxInclusion {
        tx_hash,
        sender: [0x11; 20],
        nonce: 4,
        status: true,
        block_number: 1005,
        gas_used: 90_000,
        effective_gas_price: 50_000_000_000,
        logs: vec![ChainLog {
            address: svc.rt.prop_amm,
            topics: vec![
                prop_amm_core::wire::event_topic("MakerPageUpdated(uint8,bytes,uint256)"),
                lane1,
            ],
            data: vec![],
        }],
    };
    assert!(svc.rt.handle_tx_inclusion(&inc, true), "first settlement from exec events must run");
    assert!(
        !svc.rt.handle_tx_inclusion(&inc, false),
        "second settlement from RPC fallback must be deduplicated cleanly"
    );
}

#[test]
fn all_seven_pluggable_modules_wire_cleanly_through_bot_modules_and_record_metrics() {
    use crate::chain_feed::ChannelChainFeed;
    use crate::modules::{
        NoopCapitalManagementModule, NoopTakerModule, PrometheusMetricsModule,
    };
    use prop_amm_core::modules::{
        MakerExecutionPrice, MakerSendDecision, TakerPricingContext, TakerSendDecision,
        TakerTimingContext, TxFeeQuote,
    };
    use prop_amm_core::taker::TakerFireDecision;

    struct CustomPricing;
    impl ExecutionPricingModule for CustomPricing {
        fn name(&self) -> &'static str {
            "custom-mev-pricer"
        }
        fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
            MakerExecutionPrice {
                use_fastlane: false,
                fastlane_bid_wei: 0,
                priority_fee_wei: 7_000_000_000,
                max_fee_per_gas_wei: ctx.base_fee_wei + 7_000_000_000,
                max_effective_tip_cap: None,
            }
        }
        fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
            TxFeeQuote {
                priority_fee_wei: 2_000_000_000,
                max_fee_per_gas_wei: ctx.base_fee_wei + 2_000_000_000,
            }
        }
        fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
            prop_amm_core::taker::evaluate_taker_fire(&ctx.inputs)
        }
    }

    struct CustomTiming;
    impl SendTimingModule for CustomTiming {
        fn name(&self) -> &'static str {
            "custom-slot-scheduler"
        }
        fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
            MakerSendDecision {
                route: UpdateRoute::RegularDirect {
                    reason: prop_amm_core::cadence::TriggerReason::InitialBootstrap,
                },
                target_block: ctx.cadence.current_block + 1,
                valid_until_block: ctx.cadence.current_block + 4,
            }
        }
        fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
            TakerSendDecision {
                allow_send: !ctx.is_backed_off && !ctx.in_cooldown,
                target_block: ctx.head_block + 1,
                valid_until_block: ctx.head_block + 4,
                reason: "custom_ok",
            }
        }
    }

    struct CustomRelayExecutor;
    impl TxExecutionModule for CustomRelayExecutor {
        fn name(&self) -> &'static str {
            "custom-private-relay"
        }
        fn execute<'a>(
            &'a self,
            _ctx: &'a TxExecutionContext,
            _req: TxExecutionRequest,
        ) -> crate::modules::BoxFuture<'a, Result<TxSubmissionReceipt>> {
            Box::pin(async { Err(anyhow!("dry test relay")) })
        }
    }

    let mut cfg = base_cfg(
        vec![TokenConfig {
            symbol: "USDC".into(),
            address: format_address(&[0x01; 20]),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            monte_strategy_id: None,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 0,
            wrapper_coeff: 0.0,
            wrapper_refund_permille: 0,
        }],
        vec![],
    );
    cfg.contract.prop_amm_address = format_address(&[0u8; 20]);

    // Verify defaults have MooseTakerModule as the default taker module (enabled by default in config!)
    let default_mods = BotModules::defaults(&cfg, ShadowMode::Local).unwrap();
    assert_eq!(default_mods.taker.name(), "default-moose-taker");
    assert!(!default_mods.taker.is_enabled(), "empty pairs should idle cleanly");
    assert_eq!(default_mods.pricing.name(), "default-basic-pricing");
    assert_eq!(default_mods.timing.name(), "default-cadence-timing");
    assert_eq!(default_mods.capital.name(), "default-neverland-euler-lending");
    assert_eq!(default_mods.executor.name(), "default-fastlane-or-pga-rpc");
    assert_eq!(default_mods.metrics.name(), "prometheus-grafana");
    assert_eq!(default_mods.policy.name(), "default-config-policy");

    // Now override every module through BotModules builder and run local simulated Maker push!
    let (_tx, feed) = ChannelChainFeed::new(
        "custom-exec-feed",
        ChainFeedCapabilities::full_exec_events(),
        16,
    );
    let prom = Arc::new(PrometheusMetricsModule::new());
    let custom_mods = default_mods
        .with_chain_feed(Box::new(feed))
        .with_taker_module(Arc::new(NoopTakerModule))
        .with_pricing_module(Arc::new(CustomPricing))
        .with_timing_module(Arc::new(CustomTiming))
        .with_capital_module(Arc::new(NoopCapitalManagementModule))
        .with_execution_module(Arc::new(CustomRelayExecutor))
        .with_metrics_module(prom.clone());

    let svc = PublisherService::new_with_modules(
        cfg.clone(),
        ValuationStore::new(),
        OffchainShortStore::new(),
        true,
        Some(ShadowMode::Local),
        custom_mods,
    )
    .unwrap();

    assert_eq!(svc.chain_feed.as_ref().unwrap().name(), "custom-exec-feed");
    assert_eq!(svc.rt.taker.name(), "noop-taker");
    assert_eq!(svc.rt.pricing.name(), "custom-mev-pricer");
    assert_eq!(svc.rt.timing.name(), "custom-slot-scheduler");
    assert_eq!(svc.rt.capital.name(), "noop-capital");
    assert_eq!(svc.rt.executor.name(), "custom-private-relay");
    assert_eq!(svc.rt.metrics.name(), "prometheus-grafana");

    let head = BlockHead {
        block_number: 4242,
        block_hash: [0u8; 32],
        base_fee_wei: 50_000_000_000,
    };
    let snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
    svc.rt.metrics.on_block(head.block_number, head.base_fee_wei, &snap, false);
    svc.rt.maybe_simulate_local_price_push(&head, &snap);

    let rendered = prom.render_snapshot();
    assert!(rendered.contains("prop_amm_block_number 4242"));
    assert!(
        rendered.contains("prop_amm_maker_price_pushes_total{lane=\"regular\",simulated=\"true\"} 1"),
        "expected simulated regular push metric, got:\n{rendered}"
    );
}

#[tokio::test]
async fn atomic_sequence_reservation_custom_taker_guard_and_receipt_completeness_hold() {
    use crate::modules::{PrometheusMetricsModule, TakerExecutionPlan};
    use prop_amm_core::taker::TakerFireDecision;

    // 1. Atomic price sequence reservation prevents Maker + Taker concurrent collision!
    let mut trk = PublicationTracker::default();
    let (r1, s1) = trk
        .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2000.0])
        .unwrap();
    let (r2, s2) = trk
        .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2001.0])
        .unwrap();
    assert_eq!((s1, s2), (2, 3), "concurrent reservations must receive distinct monotonic sequences");
    trk.cancel_price_reservation(r2);
    let (_, s3) = trk
        .reserve_price_sequence(1, 3, 1010, 1000, 0x0f, vec![1.0, 2002.0])
        .unwrap();
    assert_eq!(s3, 3, "cancelling an uncommitted reservation frees its sequence cleanly");
    trk.commit_price_reservation(r1, [0x77; 32]);

    // 2. Custom taker returning `should_fire = false` MUST be blocked before reaching TxExecutionModule!
    let exec_calls = Arc::new(AtomicU32::new(0));
    struct CountingExec(Arc<AtomicU32>);
    impl TxExecutionModule for CountingExec {
        fn name(&self) -> &'static str {
            "counting-exec"
        }
        fn execute<'a>(
            &'a self,
            _ctx: &'a TxExecutionContext,
            _req: TxExecutionRequest,
        ) -> crate::modules::BoxFuture<'a, Result<TxSubmissionReceipt>> {
            self.0.fetch_add(1, Ordering::AcqRel);
            Box::pin(async { Err(anyhow!("should never be called")) })
        }
    }
    struct UnauthorizedTaker;
    impl TakerModule for UnauthorizedTaker {
        fn name(&self) -> &'static str {
            "unauthorized-taker"
        }
        fn is_enabled(&self) -> bool {
            true
        }
        fn refresh_interval(&self) -> Duration {
            Duration::from_secs(30)
        }
        fn on_startup<'a>(&'a self, _: &'a TakerContext<'a>) -> crate::modules::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }
        fn refresh_liquidity<'a>(&'a self, _: &'a TakerContext<'a>) -> crate::modules::BoxFuture<'a, ()> {
            Box::pin(async {})
        }
        fn plan_execution<'a>(
            &'a self,
            ctx: &'a TakerPlanContext<'a>,
        ) -> crate::modules::BoxFuture<'a, Option<TakerExecutionPlan>> {
            let h = ctx.head.clone();
            Box::pin(async move {
                Some(TakerExecutionPlan {
                    pair_label: "USDC->WETH".into(),
                    pair_key: ([0x01; 20], [0x02; 20]),
                    tokens_touched: vec![[0x01; 20], [0x02; 20]],
                    amount_in_raw: 1_000_000,
                    planned_min_amount_out_raw: 1,
                    expected_gross_out_human: 1.0,
                    expected_net_out_human: 1.0,
                    protocol_fee_usd: 0.0,
                    expected_surplus_usd: 0.01,
                    decision: TakerFireDecision {
                        should_fire: false, // Deliberately unauthorized!
                        raw_gas_cost_usd: 0.50,
                        min_gas_hurdle_usd: 0.60,
                        net_surplus_usd: -0.59,
                        payment: TakerPayment::DirectPga { priority_fee_wei: 1_000_000_000 },
                        max_allowed_tip_wei: 0,
                        reason: "below_gas_surplus_hurdle",
                    },
                    outer_gas_limit: 500_000,
                    taker_calldata: vec![0xde, 0xad, 0xbe, 0xef],
                    used_onchain_sizing: false,
                    fresh_head: h.clone(),
                    target_block: h.block_number + 1,
                    valid_until_block: h.block_number + 6,
                    min_pga_tip_wei: 1_000_000_000,
                    bundled_price_plan: None,
                    requires_bundled_prices: false,
                })
            })
        }
        fn is_backed_off(&self) -> bool {
            false
        }
        fn on_attempt_dispatched(&self, _: ([u8; 20], [u8; 20])) {}
        fn on_dispatch_error(&self, _: ([u8; 20], [u8; 20])) {}
        fn on_tx_confirmed(&self, _: ([u8; 20], [u8; 20]), _: bool) {}
    }

    let mut cfg = base_cfg(
        vec![TokenConfig {
            symbol: "USDC".into(),
            address: format_address(&[0x01; 20]),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            monte_strategy_id: None,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 0,
            wrapper_coeff: 0.0,
            wrapper_refund_permille: 0,
        }],
        vec![],
    );
    cfg.contract.prop_amm_address = format_address(&[0u8; 20]);
    let prom = Arc::new(PrometheusMetricsModule::new());
    let mods = BotModules::defaults(&cfg, ShadowMode::Local)
        .unwrap()
        .with_taker_module(Arc::new(UnauthorizedTaker))
        .with_execution_module(Arc::new(CountingExec(exec_calls.clone())))
        .with_metrics_module(prom.clone());
    let svc = PublisherService::new_with_modules(
        cfg.clone(),
        ValuationStore::new(),
        OffchainShortStore::new(),
        true,
        Some(ShadowMode::Local),
        mods,
    )
    .unwrap();
    let head = BlockHead {
        block_number: 1000,
        block_hash: [0u8; 32],
        base_fee_wei: 50_000_000_000,
    };
    let mut snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();
    snap.taker_contract = [0x99; 20];
    *svc.rt.latest_snap.write().unwrap() = snap.clone();

    svc.rt.maybe_run_taker(&head, &snap).await;
    assert_eq!(exec_calls.load(Ordering::Acquire), 0);
    assert_eq!(svc.rt.virtual_shadow.lock().unwrap().sim_taker_fills, 0);

    // 3. Header-only exec-event receipt (status=true, empty logs) must NOT clobber the subsequent
    //    complete RPC receipt, AND composite gas must NOT be double-counted across Maker + Taker!
    let tx_hash = [0x88; 32];
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_hash,
        InFlightTxMeta {
            sender: [0x11; 20],
            nonce: 7,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: None,
            risk_meta: None,
            is_fastlane: false,
            taker_pair: Some(TakerPairMeta {
                key: ([0x01; 20], [0x02; 20]),
                label: "USDC->WETH".into(),
            }),
        },
    );
    let header_only = ChainTxInclusion {
        tx_hash,
        sender: [0x11; 20],
        nonce: 7,
        status: true,
        block_number: 1001,
        gas_used: 1_000_000,
        effective_gas_price: 100_000_000_000, // 0.10 MON
        logs: vec![],
    };
    assert!(
        !svc.rt.handle_tx_inclusion(&header_only, true),
        "header-only exec-event receipt with empty logs must defer final settlement to full receipt"
    );
    assert!(
        svc.rt.in_flight_txs.lock().unwrap().get(&tx_hash).is_some_and(|m| m.nonce_released),
        "EOA nonce must still be marked released immediately while awaiting full logs"
    );

    let mut lane1 = [0u8; 32];
    lane1[31] = LANE_PRICES;
    let full_rpc_receipt = ChainTxInclusion {
        logs: vec![
            ChainLog {
                address: svc.rt.prop_amm,
                topics: vec![
                    prop_amm_core::wire::event_topic("MakerPageUpdated(uint8,bytes,uint256)"),
                    lane1,
                ],
                data: vec![],
            },
            ChainLog {
                address: svc.rt.prop_amm,
                topics: vec![prop_amm_core::wire::event_topic(
                    "TakerExecutionCompleted(address,address,uint256)",
                )],
                data: vec![],
            },
        ],
        ..header_only
    };
    assert!(svc.rt.handle_tx_inclusion(&full_rpc_receipt, false));
    let rendered = prom.render_snapshot();
    assert!(rendered.contains("prop_amm_taker_outcomes_total{pair=\"USDC->WETH\",outcome=\"filled\"} 1"));
    assert!(rendered.contains("prop_amm_maker_tx_outcomes_total{lane=\"1\",outcome=\"applied\"} 1"));
    // 0.10 MON counted ONCE on taker counter and 0.0 on maker counter (no double-counting!)
    assert!(rendered.contains("prop_amm_taker_gas_spent_mon_total 0.100000"));
    assert!(rendered.contains("prop_amm_maker_gas_spent_mon_total 0.000000"));
}

#[tokio::test]
async fn taker_enforces_post_http_max_notional_signed_min_out_and_direct_pga_gas() {
    use prop_amm_core::modules::{
        MakerSendDecision, TakerSendDecision, TakerTimingContext,
    };
    use prop_amm_core::taker::compute_taker_outer_gas_limit;
    use prop_amm_core::wire::{SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP};
    use serde_json::json;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 0.05, 500_000_000_000_000_000_000_000), // WMON @ $0.05
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let mut caps = Word::zero();
    caps.or_bits(0, 24, 0x00ff_ffff).unwrap();
    caps.or_bits(24, 24, 0x00ff_ffff).unwrap();
    snap.page_words[usize::from(SLOT_TOKEN_CAP)] = caps;
    snap.page_words[usize::from(SLOT_CATEGORY_CAP)] = caps;
    snap.taker_contract = [0x99; 20];

    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WMON".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("wmon_fv".into()),
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 2.0, ask_spread_bps: 2.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![],
    );
    cfg.taker.enabled = true;
    cfg.taker.use_onchain_sizing_call = false;
    cfg.taker.max_trade_usd = 1_000.0;
    cfg.taker.taker_volume_buffer = 0.0;
    cfg.taker.fastlane_bid_pct = 0.0; // Forces DirectPga even when FastLane leader is enabled!
    cfg.cadence.fastlane.enabled = true;
    cfg.taker.mon_valuation_key = Some("wmon_fv".into());
    cfg.taker.pairs.push(
        serde_json::from_str(r#"{"token_in":"WMON","token_out":"USDC","monte_market_rate_key":"market"}"#)
            .unwrap(),
    );

    let head = BlockHead { block_number: 1000, block_hash: [0; 32], base_fee_wei: 50_000_000_000 };
    let live_head = Arc::new(RwLock::new(head.clone()));
    let live_snap = Arc::new(RwLock::new(snap.clone()));
    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    let rates = MarketRateStore::new();

    // Mock server handles:
    //   req 0: depth refresh
    //   req 1: Scenario A (in-flight WMON fair value jumps $0.050 -> $0.055 pushing 20k WMON to $1,100 > $1,000 max_trade_usd -> MUST abort!)
    //   req 2: Scenario B (Moose signed minAmountOut = 1,050 USDC > modeled 1,020 USDC -> MUST abort!)
    //   req 3: Scenario C (valid quote with fastlane_bid_pct = 0 -> MUST choose DirectPga with DirectPga outer gas limit, NOT FastLane gas!)
    let srv = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = format!("http://{}", srv.local_addr().unwrap());
    let moose = MooseClient::new(addr.clone(), [0x55; 20], 143).unwrap();
    moose.set_surplus_fee_params(0, 0);
    let rpc = RpcClient::new(vec![addr.clone()]).unwrap();
    let leader = FastLaneLeaderClient::new(addr).unwrap();
    let v_bg = vals.clone();

    let handle = std::thread::spawn(move || {
        for i in 0..4 {
            let (mut s, _) = srv.accept().unwrap();
            let mut bytes = Vec::new();
            let req = loop {
                let mut buf = [0u8; 1024];
                let n = s.read(&mut buf).unwrap();
                assert!(n > 0);
                bytes.extend_from_slice(&buf[..n]);
                if let Some(pos) = bytes.windows(4).position(|w| w == b"\r\n\r\n")
                    && let Ok(body) = serde_json::from_slice::<serde_json::Value>(&bytes[pos + 4..])
                {
                    break body;
                }
            };
            if i == 1 {
                // Jump WMON fair value from $0.050 to $0.055 mid-flight ($1,000 -> $1,100 > max_trade_usd!)
                v_bg.update("wmon_fv", 0.055, true, "test");
            }
            let agg = format_address(&[0x55; 20]);
            let min_out = if i == 2 { "1050000000" } else { "900000000" };
            let curve = json!({
                "inputScale": "1000000000000000000",
                "outputScale": "1000000",
                "maxInput": "100000000000000000000000",
                "r0Wad": "51000000000000000",
                "r1Wad": "0",
                "r2Wad": "0"
            });
            let body = json!({
                "spender": agg,
                "trade": {
                    "amountIn": req["amountIn"],
                    "minAmountOut": min_out,
                    "tokenIn": req["tokenIn"],
                    "tokenOut": req["tokenOut"],
                    "executionGas": 10_000_000,
                    "routes": [{
                        "curve": curve,
                        "hops": [{"pools": [{"pool": format_address(&[0x22; 20]), "curve": curve}]}]
                    }]
                },
                "transaction": {
                    "chainId": 143,
                    "to": agg,
                    "data": format!("0x6bfef1b7{}", "00".repeat(160)),
                    "gas": 10_500_000
                }
            })
            .to_string();
            write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            )
            .unwrap();
        }
    });

    let state = TakerRuntimeState::new();
    let pricing = DefaultExecutionPricingModule::new(cfg.gas.clone(), cfg.cadence.fastlane.bid_mon);
    struct ShiftTiming;
    impl SendTimingModule for ShiftTiming {
        fn name(&self) -> &'static str { "shift-timing" }
        fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
            MakerSendDecision { route: UpdateRoute::Skip, target_block: ctx.cadence.current_block + 2, valid_until_block: ctx.cadence.current_block + 6 }
        }
        fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
            TakerSendDecision { allow_send: true, target_block: ctx.head_block + 2, valid_until_block: ctx.head_block + 6, reason: "ok" }
        }
    }
    let timing = ShiftTiming;

    // Initial depth refresh
    vals.update("wmon_fv", 0.05, true, "test");
    rates.update("market", 0.056, true, "test");
    refresh_taker_depths(&cfg, &snap, [0xaa; 20], &vals, &moose, &state).await;

    // Scenario A: Repriced notional ($1,100) exceeds max_trade_usd ($1,000) -> MUST abort!
    let a = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await;
    assert!(a.is_none(), "post-HTTP repriced notional > max_trade_usd must abort");

    // Scenario B: Signed Moose minAmountOut (1,050 USDC) > modeled gross output (1,020 USDC) -> MUST abort!
    vals.update("wmon_fv", 0.05, true, "test");
    rates.update("market", 0.051, true, "test");
    let b = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await;
    assert!(b.is_none(), "signed Moose minAmountOut exceeding modeled gross output must abort");

    // Scenario C: Valid DirectPga submission uses exact DirectPga outer gas (NOT FastLane gas!) and respects timing target_block!
    let c = plan_best_taker_submission(
        &cfg, &rpc, &moose, &leader, &live_head, &live_snap, &state, &head, &snap, [0xaa; 20], [0x02; 20],
        &vals, &rates, &shorts, true, ShadowMode::Off, &pricing, &timing,
    )
    .await
    .expect("valid DirectPga submission must succeed");
    assert!(matches!(c.decision.payment, TakerPayment::DirectPga { .. }));
    assert_eq!(c.target_block, 1002);
    let expected_direct_gas = compute_taker_outer_gas_limit(
        10_500_000,
        10_000_000,
        cfg.taker.wrapper_gas_overhead,
        false,
        c.bundled_price_plan.is_some(),
    );
    assert_eq!(c.outer_gas_limit, expected_direct_gas, "DirectPga must never carry phantom FastLane gas overhead");

    handle.join().unwrap();
}

#[test]
fn external_side_controls_close_sides_for_maker_and_taker() {
    let snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
            make_tok(2, 0x03, 6, 0, 1.0, 100_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let tok = |symbol: &str, byte: u8, decimals: u8, category: u8, key: Option<&str>, fixed: Option<f64>| TokenConfig {
        symbol: symbol.into(), address: format_address(&[byte; 20]), decimals, category,
        is_rebasing: false, fixed_price_usd: fixed, monte_valuation_key: key.map(Into::into),
        monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
        bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
        wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
    };
    let cfg = base_cfg(
        vec![
            tok("USDC", 0x01, 6, 0, None, Some(1.0)),
            tok("WETH", 0x02, 18, 1, Some("weth_fv"), None),
            tok("STABLE2", 0x03, 6, 0, Some("stable2_fv"), None),
        ],
        vec![],
    );
    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    vals.update("weth_fv", 2000.0, true, "test");
    vals.update("stable2_fv", 1.0, true, "test");
    assert_eq!(build_price_plan(&cfg, &snap, &vals, &shorts).unwrap().sides_mask, 0x3f);
    assert!(taker_sides_allowed(&cfg, &snap, 1, 0, &vals)); // pool sells WETH, buys USDC
    assert!(taker_sides_allowed(&cfg, &snap, 0, 1, &vals)); // pool sells USDC, buys WETH

    // Reduce-only while long WETH: the pool may sell WETH (ask) but not buy it (bid).
    vals.update_side_control("weth_fv", false, true, true, None, "test");
    let plan = build_price_plan(&cfg, &snap, &vals, &shorts).unwrap();
    assert_eq!(plan.sides_mask, 0x3b); // token 1: ask bit 3 only
    assert!((plan.prices_usd[1] - 2000.0).abs() < 1e-9); // price still published
    assert!(taker_sides_allowed(&cfg, &snap, 1, 0, &vals));
    assert!(!taker_sides_allowed(&cfg, &snap, 0, 1, &vals));

    // An invalid control stops the token; clearing it restores the bot's own decision.
    vals.update_side_control("weth_fv", true, true, false, None, "test");
    assert_eq!(build_price_plan(&cfg, &snap, &vals, &shorts).unwrap().sides_mask, 0x33);
    assert!(!taker_sides_allowed(&cfg, &snap, 1, 0, &vals));
    vals.clear_side_control("weth_fv");
    assert_eq!(build_price_plan(&cfg, &snap, &vals, &shorts).unwrap().sides_mask, 0x3f);

    // A control never reopens a side the bot closed itself (missing valuation).
    vals.invalidate("stable2_fv", "test");
    vals.update_side_control("stable2_fv", true, true, true, None, "test");
    assert_eq!(build_price_plan(&cfg, &snap, &vals, &shorts).unwrap().sides_mask & 0x30, 0);
}

#[test]
fn benign_price_supersede_skips_backoff_and_dropped_side_pull_retries_immediately() {
    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    snap.price_sequence = 6;
    snap.sides_mask = 0x0f; // both tokens quoting onchain

    let mut cfg = base_cfg(vec![], vec![]);
    cfg.senders.refill.enabled = false;
    cfg.taker.enabled = false;
    cfg.shadow.mode = ShadowMode::Local;
    let svc = PublisherService::new(
        cfg,
        ValuationStore::new(),
        OffchainShortStore::new(),
    )
    .unwrap();
    *svc.rt.latest_snap.write().unwrap() = snap.clone();

    // 1. A superseded price tx (seq=5 reverting after canonical seq=6 already landed) MUST NOT
    //    trigger LANE_PRICES backoff!
    let tx_superseded = [0x11; 32];
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_superseded,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 1,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(5),
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_superseded,
            sender: [0x22; 20],
            nonce: 1,
            status: false,
            block_number: 1002,
            gas_used: 80_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![],
        },
        false,
    );
    assert!(
        !svc.rt.tracker.lock().unwrap().is_backed_off(LANE_PRICES),
        "benignly superseded price tx must NOT back off LANE_PRICES"
    );

    // 2. A non-superseded failure (seq=7 > canonical seq=6) DOES trigger backoff.
    let tx_real_fail = [0x12; 32];
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_real_fail,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 2,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(7),
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_real_fail,
            sender: [0x22; 20],
            nonce: 2,
            status: false,
            block_number: 1003,
            gas_used: 80_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![],
        },
        false,
    );
    assert!(svc.rt.tracker.lock().unwrap().is_backed_off(LANE_PRICES));

    // 3. An unconfirmed stop-quoting update (`sides_mask = 0x03`, pulling token 1 sides) submitted on
    //    block 1000 must still deduplicate on block 1000, but fall back to canonical `snap.sides_mask`
    //    on block 1001 so a dropped stop-quoting tx re-sends immediately on the very next block!
    let mut tracker = PublicationTracker::default();
    let (res_id, _seq) = tracker
        .reserve_price_sequence(6, snap.registry_generation, 1006, 1000, 0x03, vec![1.0, 2000.0])
        .unwrap();
    tracker.commit_price_reservation(res_id, [0x33; 32]);
    let (_, _, same_blk_mask) = tracker.cadence_baseline(&snap, 1000);
    assert_eq!(same_blk_mask, Some(0x03));
    let (_, _, next_blk_mask) = tracker.cadence_baseline(&snap, 1001);
    assert_eq!(
        next_blk_mask,
        Some(0x0f),
        "unconfirmed stop-quoting pull must fall back to canonical onchain sides_mask on next block"
    );
}

#[test]
fn price_plan_includes_pair_spread_and_skips_stalling_on_zero_inventory_unpriced_token() {
    let mut tok2 = make_tok(2, 0x03, 18, 2, 1.0, 0); // zero inventory, packed_price == 0, unpriced!
    tok2.packed_price = 0;
    tok2.price_usd = None;
    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 0.05, 1_000_000_000_000_000_000_000),
            tok2,
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 2, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 2, wrapper_target_micro_usd: 0 },
        ],
    );
    // Enable directed pairs USDC -> WMON (bit 0) and WMON -> USDC (bit 19)
    snap.pair_mask_0 = Word::from_u64((1u64 << 0) | (1u64 << 19));

    let tok_cfg = |symbol: &str, byte: u8, decimals: u8, category: u8, key: Option<&str>, fixed: Option<f64>, bid: f64, ask: f64| TokenConfig {
        symbol: symbol.into(), address: format_address(&[byte; 20]), decimals, category,
        is_rebasing: false, fixed_price_usd: fixed, monte_valuation_key: key.map(Into::into),
        monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
        bid_spread_bps: bid, ask_spread_bps: ask, volume_rate_bps_per_1000_usd: 0.0,
        wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
    };
    let mut cfg = base_cfg(
        vec![
            tok_cfg("USDC", 0x01, 6, 0, None, Some(1.0), 1.0, 1.0),
            tok_cfg("WMON", 0x02, 18, 1, Some("wmon_fv"), None, 2.0, 2.0),
            tok_cfg("SPYX", 0x03, 18, 2, Some("spyx_fv"), None, 2.0, 2.0),
        ],
        vec![],
    );
    cfg.monte.pair_spreads_bps.insert("USDC/WMON".into(), 5.0);

    let vals = ValuationStore::new();
    let shorts = OffchainShortStore::new();
    vals.update("wmon_fv", 0.05, true, "test");
    // Deliberately leave `spyx_fv` missing! Because SPYX has 0 inventory and is not another active
    // token's category anchor, it MUST NOT stall USDC/WMON pricing!
    let plan = build_price_plan(&cfg, &snap, &vals, &shorts)
        .expect("zero-inventory unpriced token must not stall active tokens");
    assert_eq!(plan.sides_mask & 0x0f, 0x0f, "USDC & WMON must remain quoting");
    assert_eq!(plan.sides_mask & 0x30, 0x00, "unpriced SPYX sides must stay disabled");
    // Effective one-way spread on USDC/WMON = USDC(1) + WMON(2) + pair(5) = 8.0 bps!
    assert!(
        (plan.effective_spreads_bps[0] - 8.0).abs() < 1e-9,
        "expected 8.0 bps effective spread, got {}",
        plan.effective_spreads_bps[0]
    );
    assert!(
        (plan.effective_spreads_bps[1] - 8.0).abs() < 1e-9,
        "expected 8.0 bps effective spread, got {}",
        plan.effective_spreads_bps[1]
    );
}

#[test]
fn risk_input_credits_onchain_collateral_and_short_store_bumps_revision() {
    let snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 10_000_000_000_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    let mut cfg = base_cfg(
        vec![
            TokenConfig {
                symbol: "USDC".into(), address: format_address(&[0x01; 20]), decimals: 6, category: 0,
                is_rebasing: false, fixed_price_usd: Some(1.0), monte_valuation_key: None,
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
            TokenConfig {
                symbol: "WETH".into(), address: format_address(&[0x02; 20]), decimals: 18, category: 1,
                is_rebasing: false, fixed_price_usd: None, monte_valuation_key: Some("weth_fv".into()),
                monte_position_instrument: None, monte_position_unit_scale: 1.0, monte_strategy_id: None,
                bid_spread_bps: 1.0, ask_spread_bps: 1.0, volume_rate_bps_per_1000_usd: 0.0,
                wrapper_kind: 0, wrapper_coeff: 0.0, wrapper_refund_permille: 0,
            },
        ],
        vec![
            CategoryConfig {
                category: 0, anchor_symbol: "USDC".into(), category_spread_bps: 0.0,
                target_anchor_units: 500_000.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0],
            },
            CategoryConfig {
                category: 1, anchor_symbol: "WETH".into(), category_spread_bps: 0.0,
                target_anchor_units: 0.0, wrapper_target_usd: 0.0, covariance_row: vec![0.0, 1e-6],
            },
        ],
    );
    cfg.risk.borrows_mode = BorrowsMode::Onchain;
    let vals = ValuationStore::new();
    vals.update("weth_fv", 2000.0, true, "test");
    let shorts = OffchainShortStore::new();

    // 5 WETH posted as lending collateral + 2 WETH borrowed -> net external offset = +3 WETH (+3_000_000 micro)!
    let mut debts = HashMap::new();
    debts.insert([0x02; 20], 2.0);
    let mut cols = HashMap::new();
    cols.insert([0x02; 20], 5.0);
    let risk = build_risk_input(&cfg, &snap, &vals, &shorts, &debts, &cols, 2).unwrap();
    assert_eq!(risk.category_offsets_micro[1], 3_000_000);

    // OffchainShortStore revision increments on genuine value/validity change and stays steady on duplicates!
    let r0 = shorts.revision();
    shorts.update("HYPERLIQUID.ETHUSDCP", -10.0, "test");
    let r1 = shorts.revision();
    assert!(r1 > r0);
    shorts.update("HYPERLIQUID.ETHUSDCP", -10.0, "test");
    assert_eq!(shorts.revision(), r1, "identical short update must not bump revision");
    shorts.update("HYPERLIQUID.ETHUSDCP", -12.5, "test");
    let r2 = shorts.revision();
    assert!(r2 > r1);
    shorts.invalidate("HYPERLIQUID.ETHUSDCP", "test");
    assert!(shorts.revision() > r2);
}

#[test]
fn reverted_risk_tx_preserves_unacked_shorts_rev_and_early_superseded_price_receipt_skips_backoff() {
    use super::tracker::{ConfirmedRiskMeta, PendingLaneTx};
    use crate::modules::{CapitalManagementModule, NoopCapitalManagementModule};

    // 1. Custom CapitalManagementModule defaults to halting on pause (`runs_when_paused() == false`).
    let noop = NoopCapitalManagementModule;
    assert!(!noop.runs_when_paused());

    let mut snap = dummy_snapshot(
        vec![
            make_tok(0, 0x01, 6, 0, 1.0, 500_000_000_000),
            make_tok(1, 0x02, 18, 1, 2000.0, 100_000_000_000_000_000_000),
        ],
        vec![
            DecodedCategoryRecord { category: 0, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 0, wrapper_target_micro_usd: 0 },
            DecodedCategoryRecord { category: 1, external_offset_micro: 0, category_spread_units: 0, anchor_token_index: 1, wrapper_target_micro_usd: 0 },
        ],
    );
    snap.price_sequence = 4; // Previous block's canonical sequence!

    let mut cfg = base_cfg(vec![], vec![]);
    cfg.senders.refill.enabled = false;
    cfg.taker.enabled = false;
    cfg.shadow.mode = ShadowMode::Local;
    let shorts = OffchainShortStore::new();
    shorts.update("HYPERLIQUID.ETHUSDCP", -5.0, "test");
    let rev1 = shorts.revision();
    assert_eq!(rev1, 1);

    let svc = PublisherService::new(cfg, ValuationStore::new(), shorts).unwrap();
    *svc.rt.latest_snap.write().unwrap() = snap.clone();
    svc.rt.pending_capital_risk_refresh.store(true, Ordering::Release);

    // 2. A reverted LANE_RISK tx MUST NOT advance `last_risk_shorts_rev` or clear `pending_capital_risk_refresh`!
    let risk_meta = ConfirmedRiskMeta {
        shorts_rev: Some(rev1),
        clears_capital_refresh: true,
    };
    let tx_risk_fail = [0x41; 32];
    svc.rt.tracker.lock().unwrap().pending_risk = Some(PendingLaneTx {
        tx_hash: tx_risk_fail,
        sequence: 2,
        registry_generation: snap.registry_generation,
        submitted_at: Instant::now(),
        risk_meta: Some(risk_meta),
    });
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_risk_fail,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 1,
            nonce_released: false,
            publication_lane: Some(LANE_RISK),
            publication_seq: None,
            risk_meta: Some(risk_meta),
            is_fastlane: false,
            taker_pair: None,
        },
    );
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_risk_fail,
            sender: [0x22; 20],
            nonce: 1,
            status: false,
            block_number: 1001,
            gas_used: 90_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![],
        },
        false,
    );
    assert_eq!(
        svc.rt.last_risk_shorts_rev.load(Ordering::Acquire),
        0,
        "reverted risk tx must NOT mark offchain short revision acknowledged"
    );
    assert!(
        svc.rt.pending_capital_risk_refresh.load(Ordering::Acquire),
        "reverted risk tx must NOT clear pending_capital_risk_refresh"
    );
    assert!(svc.rt.tracker.lock().unwrap().pending_risk.is_none());

    // 3. A confirmed LANE_RISK receipt (emitting MakerPageUpdated(LANE_RISK)) DOES acknowledge both!
    let tx_risk_ok = [0x42; 32];
    svc.rt.tracker.lock().unwrap().pending_risk = Some(PendingLaneTx {
        tx_hash: tx_risk_ok,
        sequence: 2,
        registry_generation: snap.registry_generation,
        submitted_at: Instant::now(),
        risk_meta: Some(risk_meta),
    });
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_risk_ok,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 2,
            nonce_released: false,
            publication_lane: Some(LANE_RISK),
            publication_seq: None,
            risk_meta: Some(risk_meta),
            is_fastlane: false,
            taker_pair: None,
        },
    );
    let mut lane_risk_topic = [0u8; 32];
    lane_risk_topic[31] = LANE_RISK;
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_risk_ok,
            sender: [0x22; 20],
            nonce: 2,
            status: true,
            block_number: 1002,
            gas_used: 90_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![prop_amm_core::chain_feed::ChainLog {
                address: [0xaa; 20],
                topics: vec![*prop_amm_core::wire::topics::MAKER_PAGE_UPDATED, lane_risk_topic],
                data: vec![],
            }],
        },
        false,
    );
    assert_eq!(svc.rt.last_risk_shorts_rev.load(Ordering::Acquire), rev1);
    assert!(!svc.rt.pending_capital_risk_refresh.load(Ordering::Acquire));

    // 4. Same-block exec-event receipt race: `latest_snap.price_sequence` is STILL 4 (prior block),
    //    seq=6 succeeds via receipt, then seq=5 reverts BEFORE the new block snapshot arrives!
    //    LANE_PRICES MUST NOT back off because `highest_applied_price_seq` already observed seq=6!
    let tx_p6 = [0x51; 32];
    let tx_p5 = [0x52; 32];
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_p6,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 3,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(6),
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_p5,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 4,
            nonce_released: false,
            publication_lane: Some(LANE_PRICES),
            publication_seq: Some(5),
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    let mut lane_price_topic = [0u8; 32];
    lane_price_topic[31] = LANE_PRICES;
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_p6,
            sender: [0x22; 20],
            nonce: 3,
            status: true,
            block_number: 1003,
            gas_used: 85_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![prop_amm_core::chain_feed::ChainLog {
                address: [0xaa; 20],
                topics: vec![*prop_amm_core::wire::topics::MAKER_PAGE_UPDATED, lane_price_topic],
                data: vec![],
            }],
        },
        true,
    );
    // Notice `latest_snap.price_sequence` is STILL 4! Now seq=5 reverts in the same block:
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_p5,
            sender: [0x22; 20],
            nonce: 4,
            status: false,
            block_number: 1003,
            gas_used: 80_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![],
        },
        true,
    );
    assert!(
        !svc.rt.tracker.lock().unwrap().is_backed_off(LANE_PRICES),
        "same-block superseded seq=5 receipt arriving before block snapshot must not back off LANE_PRICES"
    );
}

#[tokio::test]
async fn custom_policy_module_governs_maker_risk_wrappers_and_taker_overlays() {
    use crate::modules::{
        PolicyContext, PolicyModule, RiskBuildContext, RiskPolicyContext, RiskPushDecision,
        TakerPolicyContext, TakerPolicyOverlay, WrapperBuildContext, XStockCheckContext,
    };
    use prop_amm_core::wire::{RiskParamsInput, WrapperParamsInput, encode_price_usd};
    use std::sync::atomic::AtomicBool;

    struct DynamicTestPolicy {
        halt_taker: AtomicBool,
        block_cat0: AtomicBool,
        extra_edge_bps: Mutex<f64>,
        risk_confirmations: AtomicU32,
        wrapper_confirmations: AtomicU32,
    }

    impl PolicyModule for DynamicTestPolicy {
        fn name(&self) -> &'static str {
            "dynamic-test-policy"
        }

        fn evaluate_maker_prices(&self, ctx: &PolicyContext<'_>) -> Result<PricePlan> {
            let mut plan = build_price_plan(ctx.cfg, ctx.snap, ctx.valuations, ctx.shorts)?;
            // Custom Maker override: adjust token 0 price by +10 bps and close ask side on token 0.
            let adjusted = plan.prices_usd[0] * 1.001;
            plan.prices_usd[0] = adjusted;
            plan.packed_prices[0] = encode_price_usd(adjusted)?;
            plan.sides_mask &= !crate::state::SIDE_ASK;
            Ok(plan)
        }

        fn evaluate_taker_policy(&self, ctx: &TakerPolicyContext<'_>) -> TakerPolicyOverlay {
            let mut ov = TakerPolicyOverlay::from_config(ctx.cfg);
            ov.halt_all_taking = self.halt_taker.load(Ordering::Acquire);
            ov.blocked_categories = vec![self.block_cat0.load(Ordering::Acquire); ctx.snap.category_count];
            ov.extra_edge_bps = *self.extra_edge_bps.lock().unwrap();
            ov
        }

        fn should_push_risk(&self, _ctx: &RiskPolicyContext<'_>) -> RiskPushDecision {
            RiskPushDecision::Push {
                reason: "custom_trigger",
            }
        }

        fn build_risk_params<'a>(
            &'a self,
            ctx: &'a RiskBuildContext<'a>,
        ) -> crate::modules::BoxFuture<'a, Result<RiskParamsInput>> {
            Box::pin(async move {
                // Zero-RPC dynamic covariance + elevated lambda override!
                Ok(RiskParamsInput {
                    token_count: ctx.snap.token_count,
                    category_count: ctx.snap.category_count,
                    lambda: 0.25,
                    max_age_blocks: 4,
                    widen_per_block_bps: 7.5,
                    lending_sequence: ctx.snap.lending_sequence,
                    registry_generation: ctx.snap.registry_generation,
                    risk_sequence: ctx.risk_sequence,
                    category_offsets_micro: vec![0; ctx.snap.category_count],
                    category_spreads_bps: vec![3.0; ctx.snap.category_count],
                    category_anchors: vec![0; ctx.snap.category_count],
                    covariance_matrix: vec![vec![0.04; ctx.snap.category_count]; ctx.snap.category_count],
                    token_bid_spreads_bps: vec![2.5; ctx.snap.token_count],
                    token_ask_spreads_bps: vec![2.5; ctx.snap.token_count],
                    token_volume_rates_bps: vec![0.5; ctx.snap.token_count],
                    pair_spreads_bps: vec![0.0; ctx.snap.token_count * ctx.snap.token_count.saturating_sub(1) / 2],
                })
            })
        }

        fn should_push_wrappers(&self, _ctx: &PolicyContext<'_>) -> Result<bool> {
            Ok(true)
        }

        fn build_wrapper_params(&self, ctx: &WrapperBuildContext<'_>) -> Result<WrapperParamsInput> {
            let mut w = build_wrapper_input(ctx.cfg, ctx.snap, ctx.wrapper_sequence)?;
            w.refunds_permille[0] = 750;
            Ok(w)
        }

        fn check_stale_xstock_multipliers<'a>(
            &'a self,
            ctx: &'a XStockCheckContext<'a>,
        ) -> crate::modules::BoxFuture<'a, Result<Vec<[u8; 20]>>> {
            let addr = ctx.snap.tokens[0].address;
            Box::pin(async move { Ok(vec![addr]) })
        }

        fn on_risk_confirmed(&self, _risk_seq: u32, _block_number: u64) {
            self.risk_confirmations.fetch_add(1, Ordering::AcqRel);
        }

        fn on_wrappers_confirmed(&self, _wrapper_seq: u32, _block_number: u64) {
            self.wrapper_confirmations.fetch_add(1, Ordering::AcqRel);
        }
    }

    let mut cfg = base_cfg(
        vec![TokenConfig {
            symbol: "USDC".into(),
            address: format_address(&[0x01; 20]),
            decimals: 6,
            category: 0,
            is_rebasing: false,
            fixed_price_usd: Some(1.0),
            monte_valuation_key: None,
            monte_position_instrument: None,
            monte_position_unit_scale: 1.0,
            monte_strategy_id: None,
            bid_spread_bps: 1.0,
            ask_spread_bps: 1.0,
            volume_rate_bps_per_1000_usd: 0.0,
            wrapper_kind: 2,
            wrapper_coeff: 0.2,
            wrapper_refund_permille: 400,
        }],
        vec![CategoryConfig {
            category: 0,
            anchor_symbol: "USDC".into(),
            category_spread_bps: 0.0,
            target_anchor_units: 0.0,
            wrapper_target_usd: 50_000.0,
            covariance_row: vec![0.0],
        }],
    );
    cfg.contract.prop_amm_address = format_address(&[0u8; 20]);

    let policy = Arc::new(DynamicTestPolicy {
        halt_taker: AtomicBool::new(false),
        block_cat0: AtomicBool::new(true),
        extra_edge_bps: Mutex::new(12.5),
        risk_confirmations: AtomicU32::new(0),
        wrapper_confirmations: AtomicU32::new(0),
    });
    let mods = BotModules::defaults(&cfg, ShadowMode::Local)
        .unwrap()
        .with_policy_module(policy.clone());
    let svc = PublisherService::new_with_modules(
        cfg.clone(),
        ValuationStore::new(),
        OffchainShortStore::new(),
        true,
        Some(ShadowMode::Local),
        mods,
    )
    .unwrap();
    assert_eq!(svc.rt.policy.name(), "dynamic-test-policy");

    let head = BlockHead {
        block_number: 500,
        block_hash: [0u8; 32],
        base_fee_wei: 50_000_000_000,
    };
    let snap = build_synthetic_local_snapshot(&cfg, &head).unwrap();

    // 1. Maker local price push routes through PolicyModule::evaluate_maker_prices!
    svc.rt.maybe_simulate_local_price_push(&head, &snap);
    let vs = svc.rt.virtual_shadow.lock().unwrap().clone();
    assert_eq!(vs.sim_price_pushes, 1);
    assert!((vs.prices_usd.unwrap()[0] - 1.001).abs() < 1e-9);
    assert_eq!(vs.sides_mask.unwrap() & crate::state::SIDE_ASK, 0);

    // 2. Dynamic Lane 2 risk build & Lane 4 wrapper build + zero-RPC xStock detection!
    let risk_in = svc
        .rt
        .policy
        .build_risk_params(&RiskBuildContext {
            cfg: &cfg,
            rpc: &svc.rt.rpc,
            head: &head,
            snap: &snap,
            prop_amm: svc.rt.prop_amm,
            valuations: &svc.rt.valuations,
            shorts: &svc.rt.shorts,
            risk_sequence: 7,
        })
        .await
        .unwrap();
    assert!((risk_in.lambda - 0.25).abs() < 1e-12);
    assert_eq!(risk_in.risk_sequence, 7);
    assert!((risk_in.covariance_matrix[0][0] - 0.04).abs() < 1e-12);

    let wrap_in = svc
        .rt
        .policy
        .build_wrapper_params(&WrapperBuildContext {
            cfg: &cfg,
            head: &head,
            snap: &snap,
            valuations: &svc.rt.valuations,
            shorts: &svc.rt.shorts,
            wrapper_sequence: 9,
        })
        .unwrap();
    assert_eq!(wrap_in.refunds_permille[0], 750);

    let stale_x = svc
        .rt
        .policy
        .check_stale_xstock_multipliers(&XStockCheckContext {
            cfg: &cfg,
            rpc: &svc.rt.rpc,
            head: &head,
            snap: &snap,
        })
        .await
        .unwrap();
    assert_eq!(stale_x, vec![[0x01; 20]]);

    // 3. Taker overlay reflects live policy gates (`block_cat0`, `extra_edge_bps`, `halt_all_taking`)!
    let ov = svc.rt.policy.evaluate_taker_policy(&TakerPolicyContext {
        cfg: &cfg,
        head: &head,
        snap: &snap,
        valuations: &svc.rt.valuations,
        shorts: &svc.rt.shorts,
    });
    assert!(!ov.halt_all_taking);
    assert!(ov.is_category_blocked(0));
    assert!((ov.extra_edge_bps - 12.5).abs() < 1e-9);

    // 4. Receipt confirmation invokes PolicyModule::{on_risk_confirmed, on_wrappers_confirmed}!
    let tx_r = [0x81; 32];
    let tx_w = [0x82; 32];
    {
        let mut trk = svc.rt.tracker.lock().unwrap();
        trk.pending_risk = Some(PendingLaneTx {
            tx_hash: tx_r,
            sequence: 7,
            registry_generation: 1,
            submitted_at: Instant::now(),
            risk_meta: None,
        });
        trk.pending_wrapper = Some(PendingLaneTx {
            tx_hash: tx_w,
            sequence: 9,
            registry_generation: 1,
            submitted_at: Instant::now(),
            risk_meta: None,
        });
    }
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_r,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 10,
            nonce_released: false,
            publication_lane: Some(LANE_RISK),
            publication_seq: None,
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    svc.rt.in_flight_txs.lock().unwrap().insert(
        tx_w,
        InFlightTxMeta {
            sender: [0x22; 20],
            nonce: 11,
            nonce_released: false,
            publication_lane: Some(LANE_WRAPPERS),
            publication_seq: None,
            risk_meta: None,
            is_fastlane: false,
            taker_pair: None,
        },
    );
    let mut lane_risk_topic = [0u8; 32];
    lane_risk_topic[31] = LANE_RISK;
    let mut lane_wrap_topic = [0u8; 32];
    lane_wrap_topic[31] = LANE_WRAPPERS;
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_r,
            sender: [0x22; 20],
            nonce: 10,
            status: true,
            block_number: 501,
            gas_used: 90_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![prop_amm_core::chain_feed::ChainLog {
                address: svc.rt.prop_amm,
                topics: vec![*prop_amm_core::wire::topics::MAKER_PAGE_UPDATED, lane_risk_topic],
                data: vec![],
            }],
        },
        true,
    );
    svc.rt.handle_tx_inclusion(
        &ChainTxInclusion {
            tx_hash: tx_w,
            sender: [0x22; 20],
            nonce: 11,
            status: true,
            block_number: 501,
            gas_used: 90_000,
            effective_gas_price: 100_000_000_000,
            logs: vec![prop_amm_core::chain_feed::ChainLog {
                address: svc.rt.prop_amm,
                topics: vec![*prop_amm_core::wire::topics::MAKER_PAGE_UPDATED, lane_wrap_topic],
                data: vec![],
            }],
        },
        true,
    );
    assert_eq!(policy.risk_confirmations.load(Ordering::Acquire), 1);
    assert_eq!(policy.wrapper_confirmations.load(Ordering::Acquire), 1);
}
