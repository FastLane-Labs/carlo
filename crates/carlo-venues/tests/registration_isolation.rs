//! Copy to crates/carlo-venues/tests/registration_isolation.rs.
//! Run with cargo test -p carlo-venues --test registration_isolation.
//! Synthetic V2 fixtures exercise only public APIs. No network access is needed.

use carlo_core::chain_feed::ChainBlockHead;
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::{
    BlockContext, ConstantProductV2Pool, PoolKey, QuoteContext, QuoteRequest, TokenInfo,
    UpdateMode, VenueStore,
};

const BASE: [u8; 20] = [1; 20];
const QUOTE: [u8; 20] = [2; 20];
const ADDR: [u8; 20] = [3; 20];
const KEY: PoolKey = PoolKey::Address(ADDR);

fn head(height: u64, id: u8, parent: Option<u8>) -> ChainBlockHead {
    let mut h = ChainBlockHead::new(height, [id; 32], parent.map(|p| [p; 32]), 1);
    h.proposal_id = Some([id; 32]);
    h
}

fn context(h: &ChainBlockHead) -> BlockContext {
    BlockContext {
        block_number: h.block_number,
        proposal_key: Some(ProposalKey::from_head(h)),
        ..Default::default()
    }
}

fn empty_pool() -> ConstantProductV2Pool {
    ConstantProductV2Pool::new(
        ADDR,
        "v2",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        0,
        UpdateMode::EventsOnly,
    )
}

fn funded(height: u64, reserve: u128) -> Box<ConstantProductV2Pool> {
    Box::new(empty_pool().with_reserves(1_000, reserve, height))
}

fn request() -> QuoteRequest {
    QuoteRequest::new(BASE, QUOTE, 100, QuoteContext::direct())
}

fn at_parent() -> VenueStore {
    let mut s = VenueStore::default();
    s.seed_canonical(&head(100, 1, None));
    s
}

fn at_child() -> (VenueStore, ChainBlockHead) {
    let mut s = at_parent();
    let a = head(101, 2, Some(1));
    s.apply_block(&a, &[]);
    (s, a)
}

#[test]
fn startup_and_sole_tip_registration_still_work() {
    let mut before = VenueStore::default();
    before.register_pool(funded(100, 2_000)).unwrap();
    before.seed_canonical(&head(100, 1, None));
    let mut after = at_parent();
    after.register_pool(funded(100, 2_000)).unwrap();
    for s in [&before, &after] {
        assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
    }
}

#[test]
fn rejecting_child_must_never_expose_child_reserves_on_parent() {
    let (mut s, a) = at_child();
    let reader = s.snapshot_reader();
    let attempt = s.register_pool(funded(101, 2_000));
    s.reject_proposal(ProposalKey::from_head(&a));
    assert_eq!(s.active_block_number(), 100);
    let quote = s.quote(KEY, &request()).map(|q| q.amount_out_raw);
    assert!(
        quote.is_err(),
        "child data quoted at parent height: {quote:?}"
    );
    assert!(reader.load().quote(KEY, &request()).is_err());
    assert!(
        attempt.is_err(),
        "unscoped registration should fail at insertion"
    );
}

#[test]
fn failed_registration_is_atomic_even_for_same_height_siblings() {
    let (mut s, _) = at_child();
    let b = head(101, 3, Some(1));
    s.apply_block(&b, &[]);
    let reader = s.snapshot_reader();
    let before = s.generation();
    assert!(s.register_pool(funded(101, 2_000)).is_err());
    assert_eq!(s.generation(), before);
    assert_eq!(reader.generation(), before);
    assert_eq!(s.active_proposal(), Some(ProposalKey::from_head(&b)));
    assert!(s.is_empty());
    assert_eq!(s.index_of(KEY), None);
    assert!(s.pools_for_pair(BASE, QUOTE).is_empty());
    assert!(!s.has_pending_triggers());
    assert_eq!(s.register_pool(Box::new(empty_pool())).unwrap().0, 0);
}

#[test]
fn future_state_cannot_be_attached_to_a_sole_tip() {
    let mut s = at_parent();
    let before = s.generation();
    assert!(s.register_pool(funded(101, 2_000)).is_err());
    assert!(s.is_empty());
    assert_eq!(s.generation(), before);
}

#[test]
fn scoped_hydration_rolls_back_and_accepts_a_parent_refresh() {
    let (mut s, a) = at_child();
    let idx = s.register_pool(Box::new(empty_pool())).unwrap();
    let reader = s.snapshot_reader();
    let shell = reader.load();
    assert!(shell.quote(KEY, &request()).is_err());
    assert!(
        s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 1_000)
            .unwrap()
    );
    let child = reader.load();
    assert_eq!(child.quote(KEY, &request()).unwrap().amount_out_raw, 181);
    assert!(shell.quote(KEY, &request()).is_err());

    s.reject_proposal(ProposalKey::from_head(&a));
    assert_eq!(s.active_block_number(), 100);
    assert_eq!(s.index_of(KEY), Some(idx));
    assert!(s.quote(KEY, &request()).is_err());
    assert!(
        s.best_quote_for_pair(BASE, QUOTE, 100, &QuoteContext::direct())
            .is_none()
    );
    assert!(reader.load().quote(KEY, &request()).is_err());
    assert_eq!(child.quote(KEY, &request()).unwrap().amount_out_raw, 181);

    let parent = head(100, 1, None);
    assert!(
        s.update_pool_snapshot(KEY, funded(100, 1_000), &context(&parent), 2_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 90);
    assert!(
        !s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 3_000)
            .unwrap()
    );
    assert_eq!(
        reader.load().quote(KEY, &request()).unwrap().amount_out_raw,
        90
    );
}

#[test]
fn sibling_keeps_independent_state_and_ignores_late_results() {
    let (mut s, a) = at_child();
    let b = head(101, 3, Some(1));
    s.apply_block_with_activation(&b, &[], false);
    let idx = s.register_pool(Box::new(empty_pool())).unwrap();
    assert!(
        s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 1_000)
            .unwrap()
    );
    assert!(s.activate_proposal(ProposalKey::from_head(&b)));
    assert!(s.quote(KEY, &request()).is_err());
    assert!(
        !s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 2_000)
            .unwrap()
    );
    assert!(
        s.update_pool_snapshot(KEY, funded(101, 3_000), &context(&b), 3_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 272);
    assert!(s.activate_proposal(ProposalKey::from_head(&a)));
    assert_eq!(s.index_of(KEY), Some(idx));
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
}

#[test]
fn empty_reserve_does_not_make_height_stamped_state_a_blank_model() {
    let (mut s, _) = at_child();
    let generation = s.generation();
    let dated = empty_pool().with_reserves(0, 2_000, 101);
    assert!(s.register_pool(Box::new(dated)).is_err());
    assert_eq!(s.generation(), generation);
    assert_eq!(s.index_of(KEY), None);
}

#[test]
fn losing_the_last_tip_does_not_reopen_startup_registration() {
    let mut s = at_parent();
    let parent = head(100, 1, None);
    s.reject_proposal(ProposalKey::from_head(&parent));
    assert!(s.active_proposal().is_none());
    let before = s.generation();
    assert!(s.register_pool(funded(100, 2_000)).is_err());
    assert_eq!(s.generation(), before);
    assert!(s.quote(KEY, &request()).is_err());
    s.seed_canonical(&head(101, 4, None));
    s.register_pool(funded(101, 2_000)).unwrap();
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
}

fn blank_v3() -> carlo_venues::ConcentratedLiquidityPool {
    carlo_venues::ConcentratedLiquidityPool::new_v3(
        ADDR,
        "v3",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
}

#[test]
fn child_only_tick_state_must_not_be_copied_to_parent() {
    let (mut s, a) = at_child();
    let tick_only = blank_v3().with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    let before = s.generation();
    assert!(s.register_pool(Box::new(tick_only)).is_err());
    assert_eq!(s.generation(), before);
    assert_eq!(s.index_of(KEY), None);
    s.reject_proposal(ProposalKey::from_head(&a));
    assert_eq!(s.index_of(KEY), None);
}

#[test]
fn unhydrated_parent_does_not_quote_from_slot0_and_liquidity_alone() {
    use carlo_venues::models::concentrated::{RPC_TAG_LIQUIDITY, RPC_TAG_SLOT0};
    use carlo_venues::{U256, VenuePool};

    let (mut s, a) = at_child();
    s.register_pool(Box::new(blank_v3())).unwrap();
    let child = blank_v3()
        .with_state(U256::Q96, 0, 1_000_000, 101)
        .with_ticks([(-120, 1_000_000), (120, -1_000_000)]);
    assert!(
        s.update_pool_snapshot(KEY, Box::new(child), &context(&a), 1_000)
            .unwrap()
    );
    s.reject_proposal(ProposalKey::from_head(&a));
    assert_eq!(s.active_block_number(), 100);
    assert_eq!(s.pools_due_for_rpc_poll(100, 2_000).len(), 1);

    // Non-authoritative V3 `slot0()` + `liquidity()` poll lacks initialized ticks and must not
    // clear staleness on an unhydrated slot.
    let slot0 = [U256::Q96.to_be_bytes(), [0; 32]].concat();
    let liquidity = U256::from_u128(1_000_000).to_be_bytes().to_vec();
    let replies = [(RPC_TAG_SLOT0, slot0), (RPC_TAG_LIQUIDITY, liquidity)];
    let parent = context(&head(100, 1, None));
    s.apply_rpc_responses(KEY, &parent, &replies, 2_000).unwrap();

    let req = QuoteRequest::new(BASE, QUOTE, 10_000, QuoteContext::direct());
    let complete = blank_v3()
        .with_state(U256::Q96, 0, 1_000_000, 100)
        .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    let expected = complete.quote(&req).unwrap();
    assert!(s.quote(KEY, &req).is_err());

    assert!(
        s.update_pool_snapshot(KEY, Box::new(complete), &parent, 3_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &req).unwrap().amount_out_raw, expected.amount_out_raw);
}

#[test]
fn delayed_seed_from_before_a_gap_must_not_revalidate_the_tip() {
    let (mut s, a) = at_child();
    s.register_pool(Box::new(empty_pool())).unwrap();

    // Missing blocks 102..=103: block 104 references an unknown parent.
    let after_gap = head(104, 5, Some(4));
    s.apply_block(&after_gap, &[]);
    assert!(s.is_pool_stale(s.index_of(KEY).unwrap()));

    // Delayed pre-gap snapshot (block 101) must be discarded rather than clearing staleness at 104.
    assert!(
        !s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 2_000)
            .unwrap()
    );
    assert!(s.quote(KEY, &request()).is_err());

    // Fresh snapshot pinned to the post-gap tip restores quoting cleanly.
    assert!(
        s.update_pool_snapshot(KEY, funded(104, 1_000), &context(&after_gap), 3_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 90);
}

#[test]
fn contiguous_untouched_ancestor_snapshot_still_applies() {
    let (mut s, a) = at_child();
    s.register_pool(Box::new(empty_pool())).unwrap();

    // Contiguous child block 102 with no logs for this pool preserves unbroken coverage from 101.
    let b102 = head(102, 3, Some(2));
    s.apply_block(&b102, &[]);
    assert!(
        s.update_pool_snapshot(KEY, funded(101, 2_000), &context(&a), 2_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
}

#[test]
fn all_builtin_models_implement_branch_neutral_clone_uninitialized_and_rpc_recovery_flag() {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use carlo_core::snapshot::{DecodedPoolSnapshot, DecodedTokenRecord};
    use carlo_venues::{
        BalancerV3Pool, ConcentratedLiquidityPool, CryptoSwapPool, CrystalEventBookConfig,
        CrystalPool, HanjiLevel, HanjiPool, KuruMarketParams, KuruOrder, KuruV2Pool, LfjPoePool,
        LfjPoeTranche, MetricBin, MetricPool, NadFunCurveState, NadFunV2Pool, NativeLstCallKind,
        NativeLstMintPool, OrderBookPool, PendleMarketPool, PendleMarketState, PropAmmVenuePool,
        StableSwapPool, U256, V4ConversionPool, VenuePool, WeightedPool, WoofiPool,
        WoofiTokenState,
    };

    let t0 = TokenInfo::new(BASE, 6);
    let t1 = TokenInfo::new(QUOTE, 6);
    let t18a = TokenInfo::new([0x11; 20], 18);
    let t18b = TokenInfo::new([0x12; 20], 18);
    let helper = [0x99; 20];
    let vault = [0x88; 20];
    let oracle = [0x77; 20];
    let pid = [0x55; 32];

    let v2 = ConstantProductV2Pool::new(
        [0x21; 20],
        "v2",
        t0,
        t1,
        3_000,
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000_000, 2_000_000, 101);

    let cl_v3 = ConcentratedLiquidityPool::new_v3(
        [0x22; 20],
        "cl-v3",
        t0,
        t1,
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 101)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);

    let cl_v4 = ConcentratedLiquidityPool::new_v4(
        vault,
        pid,
        "cl-v4",
        t0,
        t1,
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 101)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);

    let v4_conv = V4ConversionPool::new(
        vault,
        [0x56; 32],
        "v4-conv",
        t18a,
        t18b,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_multiplier(1_000_000_000_000_000_000, 101);

    let stable = StableSwapPool::new(
        [0x23; 20],
        "stable",
        vec![t0, t1],
        100,
        4_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![1_000_000, 1_000_000], 101)
    .unwrap();

    let crypto = CryptoSwapPool::new(
        [0x24; 20],
        "crypto",
        vec![t18a, t18b],
        400_000,
        145_000_000_000_000,
        26_000_000,
        45_000_000,
        2_300_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_state(
        vec![1_000_000_000_000_000_000, 1_000_000_000_000_000_000],
        vec![1_000_000_000_000_000_000],
        101,
    )
    .unwrap();

    let weighted = WeightedPool::new(
        vault,
        [0x57; 32],
        "weighted",
        vec![t0, t1],
        vec![0.5, 0.5],
        0.003,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![1_000_000, 2_000_000], 101)
    .unwrap();

    let bal_v3 = BalancerV3Pool::new_weighted(
        vault,
        [0x25; 20],
        "bal-v3",
        vec![t0, t1],
        vec![0.5, 0.5],
        0.003,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![1_000_000, 2_000_000], 101)
    .unwrap();

    let mut woofi_with_oracle =
        WoofiPool::new([0x26; 20], "woofi-oracle", t0, vec![t1], UpdateMode::EventsOnly)
            .unwrap()
            .with_oracle(oracle);
    woofi_with_oracle
        .set_token_state(
            WoofiTokenState {
                token: t0,
                reserve: 1_000_000,
                fee_rate_1e5: 25,
                max_gamma_wad: 100_000_000_000_000_000,
                max_notional_swap_raw: 500_000,
                oracle_price_1e8: 100_000_000,
                spread_wad: 0,
                coeff_wad: 0,
                feasible: true,
            },
            101,
        )
        .unwrap();
    woofi_with_oracle
        .set_token_state(
            WoofiTokenState {
                token: t1,
                reserve: 1_000_000,
                fee_rate_1e5: 25,
                max_gamma_wad: 100_000_000_000_000_000,
                max_notional_swap_raw: 500_000,
                oracle_price_1e8: 100_000_000,
                spread_wad: 500_000_000_000_000,
                coeff_wad: 1_000_000_000_000,
                feasible: true,
            },
            101,
        )
        .unwrap();

    let mut woofi_no_oracle =
        WoofiPool::new([0x27; 20], "woofi-no-oracle", t0, vec![t1], UpdateMode::EventsOnly)
            .unwrap();
    woofi_no_oracle
        .set_token_state(
            WoofiTokenState {
                token: t1,
                reserve: 1_000_000,
                fee_rate_1e5: 25,
                max_gamma_wad: 100_000_000_000_000_000,
                max_notional_swap_raw: 500_000,
                oracle_price_1e8: 100_000_000,
                spread_wad: 500_000_000_000_000,
                coeff_wad: 1_000_000_000_000,
                feasible: true,
            },
            101,
        )
        .unwrap();

    let pendle = PendleMarketPool::new(
        [0x28; 20],
        [0x29; 20],
        [0x2a; 20],
        "pendle",
        t18a,
        t18b,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_state(
        PendleMarketState {
            total_pt: 1_000_000_000_000_000_000_000,
            total_sy: 1_000_000_000_000_000_000_000,
            total_lp: 1_000_000_000_000_000_000_000,
            scalar_root_wad: 50_000_000_000_000_000_000,
            initial_anchor_wad: 1_050_000_000_000_000_000,
            ln_fee_rate_root_wad: 2_000_000_000_000_000,
            last_ln_implied_rate_wad: 50_000_000_000_000_000,
            expiry: 2_000_000_000,
            sy_index_wad: 1_000_000_000_000_000_000,
            expired: false,
        },
        1_700_000_000,
        101,
    );

    let lst = NativeLstMintPool::new(
        [0x2b; 20],
        "lst",
        t18a,
        t18b,
        NativeLstCallKind::DepositUint256Receiver,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_shares_per_wad(1_000_000_000_000_000_000, 101);

    let nadfun = NadFunV2Pool::new(
        [0x2c; 20],
        [0x2d; 20],
        "nadfun",
        t18a,
        t18b,
        100,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_curve_state(
        NadFunCurveState {
            virtual_quote_reserve: 1_000_000_000_000_000_000,
            virtual_token_reserve: 1_000_000_000_000_000_000,
            k: U256::from_u128(1_000_000_000_000_000_000)
                .checked_mul(U256::from_u128(1_000_000_000_000_000_000))
                .unwrap(),
            min_token_reserve: 100_000,
            initial_quote_reserve: 500_000_000_000_000_000,
            initial_token_reserve: 1_000_000_000_000_000_000,
            graduated: false,
            creator_fee_bps: 0,
            pair: [0x2c; 20],
        },
        101,
    );

    let mut lfj_probed = LfjPoePool::new([0x2e; 20], "lfj-probed", t0, t1, UpdateMode::EventsOnly)
        .unwrap()
        .with_quote_probe_ladders(vec![1_000], vec![1_000]);
    lfj_probed.set_oracle_state(
        1_000_000_000_000_000_000,
        1_000_000,
        1_000_000,
        vec![LfjPoeTranche {
            spread_bps: 5.0,
            max_input_raw: 500_000,
        }],
        vec![],
        101,
    );

    let mut lfj_unprobed =
        LfjPoePool::new([0x2f; 20], "lfj-unprobed", t0, t1, UpdateMode::EventsOnly).unwrap();
    lfj_unprobed.set_oracle_state(
        1_000_000_000_000_000_000,
        1_000_000,
        1_000_000,
        vec![LfjPoeTranche {
            spread_bps: 5.0,
            max_input_raw: 500_000,
        }],
        vec![],
        101,
    );

    let mut metric =
        MetricPool::new_v2([0x30; 20], "metric", t0, t1, 5.0, UpdateMode::EventsOnly).unwrap();
    metric.set_bin_state(
        1u128 << 64,
        BTreeMap::from([(
            0,
            MetricBin {
                reserve0: 1_000_000,
                reserve1: 1_000_000,
                fee_bps: 5.0,
            },
        )]),
        101,
    );

    let mut ob = OrderBookPool::new([0x31; 20], "ob", t0, t1, 2.0, UpdateMode::EventsOnly);
    ob.replace_book([(1_000_000_000_000_000_000, 1_000_000)], [], 101);

    let mut kuru = KuruV2Pool::new(
        [0x32; 20],
        "kuru",
        t0,
        t1,
        KuruMarketParams {
            price_precision: 1_000,
            size_precision: 1_000,
            base_size_multiplier: 1_000,
            tick_size: 1,
            passive_spread_ticks: 1,
            min_quote_notional: 100,
            max_quote_notional: 1_000_000_000,
            taker_fee_cap_pps: 10_000,
            maker_fee_cap_pps: 10_000,
        },
        UpdateMode::EventsOnly,
    )
    .unwrap();
    kuru.set_snapshot(
        vec![KuruOrder {
            user_id: 1,
            slot: 0,
            order_id: 1,
            price: 1_000,
            size: 1_000,
            is_buy: true,
            min_size_after_block: 0,
            maker_fee_pps: 0,
            sequence: 1,
        }],
        vec![],
        0,
        0,
        101,
    )
    .unwrap();

    let mut hanji_helper = HanjiPool::new(
        [0x33; 20],
        "hanji-helper",
        t0,
        t1,
        1,
        1,
        1_000_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_fast_quoter_helper(helper, 32);
    hanji_helper
        .set_book(
            vec![HanjiLevel {
                price: 100,
                shares: 1_000,
            }],
            vec![HanjiLevel {
                price: 101,
                shares: 1_000,
            }],
            false,
            101,
        )
        .unwrap();

    let mut hanji_no_helper = HanjiPool::new(
        [0x34; 20],
        "hanji-no-helper",
        t0,
        t1,
        1,
        1,
        1_000_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap();
    hanji_no_helper
        .set_book(
            vec![HanjiLevel {
                price: 100,
                shares: 1_000,
            }],
            vec![],
            false,
            101,
        )
        .unwrap();

    let mut crystal_legacy = CrystalPool::new(
        [0x35; 20],
        [0x36; 20],
        "crystal-legacy",
        t0,
        t1,
        3.5,
        UpdateMode::EventsOnly,
    )
    .with_quote_probe_ladders(vec![1_000], vec![1_000]);
    crystal_legacy.replace_book([(1_000_000_000_000_000_000, 1_000_000)], [], 101);

    let crystal_ev = CrystalPool::new(
        [0x37; 20],
        [0x36; 20],
        "crystal-ev",
        t0,
        t1,
        3.5,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(CrystalEventBookConfig {
        market_type: 0,
        tick_size: 10,
        max_price: 100_000,
        scale_factor: 1_000,
        taker_fee_1e5: 99_965,
        maker_rebate_1e5: 99_995,
        min_size: 100,
        is_amm_enabled: false,
    })
    .unwrap()
    .with_seeded_event_book([(1_000, 10_000)], [(1_010, 10_000)], 101)
    .unwrap();

    let mut snap = DecodedPoolSnapshot::empty_placeholder(101);
    snap.enabled = true;
    let make_tok = |index: u8, info: TokenInfo| DecodedTokenRecord {
        index,
        address: info.address,
        decimals: info.decimals,
        category: 0,
        is_rebasing: false,
        bid_spread_units: 0,
        ask_spread_units: 0,
        volume_rate_units: 0,
        wrapper_kind: 0,
        wrapper_refund_permille: 0,
        wrapper_coeff_wad: 0,
        enabled: true,
        risk_ready: true,
        wrapper_ready: true,
        packed_price: 0,
        price_usd: Some(1.0),
        accounted_units: 1_000_000,
        physical_balance: 1_000_000,
        stored_multiplier: 1_000_000_000_000_000_000,
    };
    snap.tokens = vec![make_tok(0, t0), make_tok(1, t1)];
    let prop_amm =
        PropAmmVenuePool::from_snapshot([0x38; 20], "prop-amm", Arc::new(snap), UpdateMode::EventsOnly);

    let cases: Vec<(Box<dyn VenuePool>, bool)> = vec![
        (Box::new(v2), true),
        (Box::new(cl_v3), false),
        (Box::new(cl_v4), false),
        (Box::new(v4_conv), true),
        (Box::new(stable), true),
        (Box::new(crypto), true),
        (Box::new(weighted), true),
        (Box::new(bal_v3), true),
        (Box::new(woofi_with_oracle), true),
        (Box::new(woofi_no_oracle), false),
        (Box::new(pendle), true),
        (Box::new(lst), true),
        (Box::new(nadfun), true),
        (Box::new(lfj_probed), true),
        (Box::new(lfj_unprobed), false),
        (Box::new(metric), false),
        (Box::new(ob), false),
        (Box::new(kuru), false),
        (Box::new(hanji_helper), true),
        (Box::new(hanji_no_helper), false),
        (Box::new(crystal_legacy), true),
        (Box::new(crystal_ev), false),
        (Box::new(prop_amm), true),
    ];

    for (pool, expected_rpc_recovery) in cases {
        let label = pool.metadata().label.clone();
        assert!(
            pool.has_branch_state(),
            "test fixture '{label}' should start stateful"
        );
        assert_eq!(
            pool.supports_authoritative_rpc_recovery(),
            expected_rpc_recovery,
            "unexpected supports_authoritative_rpc_recovery() for '{label}'"
        );
        let blank = pool
            .clone_uninitialized()
            .unwrap_or_else(|| panic!("'{label}' must implement clone_uninitialized()"));
        assert!(
            !blank.has_branch_state(),
            "clone_uninitialized() for '{label}' still has branch state"
        );
        assert!(
            !blank.is_ready(),
            "clone_uninitialized() for '{label}' must not be ready"
        );
        assert_eq!(
            blank.last_updated_block(),
            0,
            "clone_uninitialized() for '{label}' must reset last_updated_block to 0"
        );
        assert_eq!(blank.metadata().key, pool.metadata().key, "key changed for '{label}'");
        assert_eq!(blank.metadata().kind, pool.metadata().kind, "kind changed for '{label}'");
        assert_eq!(
            blank.metadata().tokens,
            pool.metadata().tokens,
            "tokens changed for '{label}'"
        );
        assert_eq!(
            blank.supports_authoritative_rpc_recovery(),
            expected_rpc_recovery,
            "rpc recovery capability changed after clone_uninitialized() for '{label}'"
        );
    }
}

#[test]
fn register_and_hydrate_pool_isolates_proposals_and_reports_snapshot_recovery() {
    use carlo_venues::{ConcentratedLiquidityPool, U256};

    let (mut s, a) = at_child();
    let reader = s.snapshot_reader();
    let v3_addr = [0x44; 20];
    let v3_key = PoolKey::Address(v3_addr);

    let make_v3 = |height: u64, liq: u128| {
        Box::new(
            ConcentratedLiquidityPool::new_v3(
                v3_addr,
                "v3-rt",
                TokenInfo::new(BASE, 6),
                TokenInfo::new(QUOTE, 6),
                3_000,
                60,
                UpdateMode::EventsOnly,
            )
            .with_state(U256::Q96, 0, liq, height)
            .with_ticks([(-60, liq as i128), (60, -(liq as i128))]),
        )
    };

    // 1. Single-call runtime registration + hydration on child proposal `a` succeeds cleanly.
    let (v2_idx, v2_applied) = s
        .register_and_hydrate_pool(funded(101, 2_000), &context(&a), 1_000)
        .unwrap();
    assert!(v2_applied);
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
    assert!(s.stale_pools().next().is_none());
    assert!(s.pools_needing_snapshot_recovery().next().is_none());

    // 2. Simulate an off-thread V3 hydration whose source proposal was rejected mid-RPC:
    //    `register_and_hydrate_pool` still registers the blank stale slot and returns `Ok((idx, false))`
    //    without leaking child state onto the active tip, and surfaces it in both recovery iterators.
    let rejected_sibling = head(101, 9, Some(1));
    s.apply_block_with_activation(&rejected_sibling, &[], false);
    s.reject_proposal(ProposalKey::from_head(&rejected_sibling));

    let (v3_idx, v3_applied) = s
        .register_and_hydrate_pool(make_v3(101, 1_000_000), &context(&rejected_sibling), 1_100)
        .unwrap();
    assert!(!v3_applied);
    assert!(s.quote(v3_key, &request()).is_err());

    let stale_now: Vec<_> = s.stale_pools().collect();
    let need_snap: Vec<_> = s.pools_needing_snapshot_recovery().collect();
    assert_eq!(stale_now, vec![(v3_idx, v3_key)]);
    assert_eq!(need_snap, vec![(v3_idx, v3_key)]);

    let snap = reader.load();
    assert_eq!(snap.stale_pools().collect::<Vec<_>>(), vec![(v3_idx, v3_key)]);
    assert_eq!(
        snap.pools_needing_snapshot_recovery().collect::<Vec<_>>(),
        vec![(v3_idx, v3_key)]
    );

    // 3. Re-calling `register_and_hydrate_pool` pinned to active proposal `a` clears staleness.
    let (v3_idx_2, v3_applied_2) = s
        .register_and_hydrate_pool(make_v3(101, 1_000_000), &context(&a), 1_200)
        .unwrap();
    assert_eq!(v3_idx_2, v3_idx);
    assert!(v3_applied_2);
    assert!(s.quote(v3_key, &request()).is_ok());
    assert!(s.stale_pools().next().is_none());
    assert!(reader.load().pools_needing_snapshot_recovery().next().is_none());

    // 4. Rejecting child `a` rolls back to parent 100 where BOTH pools are uninitialized & stale:
    //    - `stale_pools()` reports both V2 and V3;
    //    - `pools_needing_snapshot_recovery()` reports ONLY V3 (V2 can self-recover via RPC).
    s.reject_proposal(ProposalKey::from_head(&a));
    assert_eq!(s.active_block_number(), 100);
    assert!(s.quote(KEY, &request()).is_err());
    assert!(s.quote(v3_key, &request()).is_err());

    let stale_parent: Vec<_> = s.stale_pools().collect();
    let snap_only_parent: Vec<_> = s.pools_needing_snapshot_recovery().collect();
    assert_eq!(stale_parent, vec![(v2_idx, KEY), (v3_idx, v3_key)]);
    assert_eq!(snap_only_parent, vec![(v3_idx, v3_key)]);
    assert_eq!(
        reader.load().pools_needing_snapshot_recovery().collect::<Vec<_>>(),
        vec![(v3_idx, v3_key)]
    );
}

#[test]
fn register_and_hydrate_pool_rejects_custom_stateful_pool_without_clone_uninitialized() {
    use std::any::Any;
    use carlo_venues::{
        PoolCapacity, PoolCurve, PoolMetadata, VenueKind, VenuePool, VenueQuote,
    };

    #[derive(Clone)]
    struct CustomNoBlank {
        meta: PoolMetadata,
        ready: bool,
        last_block: u64,
    }

    impl VenuePool for CustomNoBlank {
        fn metadata(&self) -> &PoolMetadata {
            &self.meta
        }
        fn is_ready(&self) -> bool {
            self.ready
        }
        fn last_updated_block(&self) -> u64 {
            self.last_block
        }
        fn clone_box(&self) -> Box<dyn VenuePool> {
            Box::new(self.clone())
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn quote(&self, _req: &QuoteRequest) -> anyhow::Result<VenueQuote> {
            anyhow::bail!("unused")
        }
        fn curve(&self, _ti: [u8; 20], _to: [u8; 20], _c: &QuoteContext) -> anyhow::Result<PoolCurve> {
            anyhow::bail!("unused")
        }
        fn capacity(
            &self,
            _ti: [u8; 20],
            _to: [u8; 20],
            _c: &QuoteContext,
        ) -> anyhow::Result<PoolCapacity> {
            anyhow::bail!("unused")
        }
    }

    let (mut s, a) = at_child();
    let before = s.generation();
    let custom_key = PoolKey::Address([0xee; 20]);
    let pool = CustomNoBlank {
        meta: PoolMetadata::new(
            custom_key,
            VenueKind::Custom("custom".to_owned()),
            "custom-no-blank",
            vec![TokenInfo::new(BASE, 6), TokenInfo::new(QUOTE, 6)],
        ),
        ready: true,
        last_block: 101,
    };

    assert!(
        s.register_and_hydrate_pool(Box::new(pool), &context(&a), 1_000)
            .is_err()
    );
    assert_eq!(s.generation(), before);
    assert_eq!(s.index_of(custom_key), None);
}

fn i32_topic(v: i32) -> [u8; 32] {
    let mut out = if v < 0 { [0xff; 32] } else { [0u8; 32] };
    out[28..32].copy_from_slice(&v.to_be_bytes());
    out
}

fn v3_mint_log(pool_addr: [u8; 20], tick_lower: i32, tick_upper: i32, amount: u128) -> carlo_core::chain_feed::ChainLog {
    use carlo_venues::models::concentrated::TOPIC_V3_MINT;
    use carlo_venues::U256;
    let mut data = vec![0u8; 128];
    data[32..64].copy_from_slice(&U256::from_u128(amount).to_be_bytes());
    carlo_core::chain_feed::ChainLog {
        address: pool_addr,
        topics: vec![*TOPIC_V3_MINT, [0u8; 32], i32_topic(tick_lower), i32_topic(tick_upper)],
        data,
    }
}

fn v2_sync_log(pool_addr: [u8; 20], r0: u128, r1: u128) -> carlo_core::chain_feed::ChainLog {
    use carlo_venues::models::v2::TOPIC_V2_SYNC;
    use carlo_venues::U256;
    let mut data = Vec::with_capacity(64);
    data.extend_from_slice(&U256::from_u128(r0).to_be_bytes());
    data.extend_from_slice(&U256::from_u128(r1).to_be_bytes());
    carlo_core::chain_feed::ChainLog {
        address: pool_addr,
        topics: vec![*TOPIC_V2_SYNC],
        data,
    }
}

#[test]
fn unregister_pool_removes_from_all_indices_preserves_siblings_and_rebinds_hooks_on_reregister() {
    use carlo_venues::{ConcentratedLiquidityPool, HookConfig, TriggerCondition, U256};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let mut s = VenueStore::default();
    let reader = s.snapshot_reader();
    let shared_manager = [0xaa; 20];
    let pid_a = [0x11; 32];
    let pid_b = [0x22; 32];
    let key_a = PoolKey::Singleton {
        manager: shared_manager,
        pool_id: pid_a,
    };
    let key_b = PoolKey::Singleton {
        manager: shared_manager,
        pool_id: pid_b,
    };

    let pool_a = ConcentratedLiquidityPool::new_v4(
        shared_manager,
        pid_a,
        "v4-a",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    let pool_b = ConcentratedLiquidityPool::new_v4(
        shared_manager,
        pid_b,
        "v4-b",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 2_000_000, 100)
    .with_ticks([(-60, 2_000_000), (60, -2_000_000)]);

    let idx_v2 = s.register_pool(funded(100, 2_000)).unwrap();
    let idx_a = s.register_pool(Box::new(pool_a)).unwrap();
    let idx_b = s.register_pool(Box::new(pool_b)).unwrap();
    s.seed_canonical(&head(100, 1, None));

    let v2_hook_fires = Arc::new(AtomicUsize::new(0));
    let fires_cb = Arc::clone(&v2_hook_fires);
    s.register_hook(
        HookConfig::new("v2-any", Some(KEY), TriggerCondition::AnyStateChange)
            .with_callback(Arc::new(move |_| {
                fires_cb.fetch_add(1, Ordering::Relaxed);
            })),
    );

    let snap_before = reader.load();
    assert_eq!(s.len(), 3);
    assert_eq!(snap_before.len(), 3);

    // Unregister V2 (`KEY`) and singleton `key_a` while keeping sibling `key_b`.
    assert!(s.unregister_pool(KEY));
    assert!(!s.unregister_pool(KEY)); // idempotent
    assert!(s.unregister_pool(key_a));

    assert_eq!(s.len(), 1);
    assert_eq!(s.active_metadata().count(), 1);
    assert_eq!(s.index_of(KEY), None);
    assert_eq!(s.index_of(key_a), None);
    assert_eq!(s.index_of(key_b), Some(idx_b));
    assert!(s.get_by_idx(idx_v2).is_none());
    assert!(s.get_by_idx(idx_a).is_none());
    assert!(s.metadata(idx_v2).is_none());
    assert!(s.is_pool_stale(idx_v2));
    assert!(s.quote(KEY, &request()).is_err());
    assert!(s.quote_idx(idx_v2, &request()).is_err());
    assert!(s.quote(key_b, &request()).is_ok());

    // Shared manager address stays subscribed for `key_b`, while `pid_a` and V2 `ADDR` are gone.
    let sub_addrs: std::collections::HashSet<[u8; 20]> =
        s.subscribed_addresses().copied().collect();
    assert!(!sub_addrs.contains(&ADDR));
    assert!(sub_addrs.contains(&shared_manager));
    let singletons: std::collections::HashSet<([u8; 20], [u8; 32])> =
        s.singleton_subscriptions().copied().collect();
    assert!(!singletons.contains(&(shared_manager, pid_a)));
    assert!(singletons.contains(&(shared_manager, pid_b)));
    assert_eq!(s.pools_for_pair(BASE, QUOTE), &[idx_b]);

    // Retired pools never appear in stale/recovery/RPC poll queries even after invalidation.
    s.invalidate_all_pools();
    assert_eq!(s.stale_pools().collect::<Vec<_>>(), vec![(idx_b, key_b)]);
    assert_eq!(
        s.pools_needing_snapshot_recovery().collect::<Vec<_>>(),
        vec![(idx_b, key_b)]
    );
    assert!(s.pools_due_for_rpc_poll(100, 1_000).is_empty());

    // Previously held snapshot remains immutable; newly loaded snapshot reflects unregistration.
    assert!(snap_before.quote(KEY, &request()).is_ok());
    let snap_after = reader.load();
    assert_eq!(snap_after.len(), 1);
    assert!(snap_after.quote(KEY, &request()).is_err());
    assert_eq!(snap_after.stale_pools().collect::<Vec<_>>(), vec![(idx_b, key_b)]);

    // Log for unregistered V2 does not fire its hook while unregistered.
    let h101 = head(101, 2, Some(1));
    s.apply_block(&h101, &[v2_sync_log(ADDR, 1_000, 4_000)]);
    assert_eq!(v2_hook_fires.load(Ordering::Relaxed), 0);

    // Re-registering `KEY` succeeds with a new PoolIdx and automatically rebinds the hook!
    let (re_idx, applied) = s
        .register_and_hydrate_pool(funded(101, 2_000), &context(&h101), 2_000)
        .unwrap();
    assert!(applied);
    assert_ne!(re_idx, idx_v2);
    assert_eq!(s.len(), 2);
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 181);
    assert_eq!(v2_hook_fires.load(Ordering::Relaxed), 1);
}

#[test]
fn mid_block_apply_tx_logs_accumulates_without_mutating_active_or_double_applying_on_block_end() {
    use carlo_venues::{ConcentratedLiquidityPool, U256};

    let v3_addr = [0x55; 20];
    let v3_key = PoolKey::Address(v3_addr);
    let mut s = VenueStore::default();
    let reader = s.snapshot_reader();
    let v3 = ConcentratedLiquidityPool::new_v3(
        v3_addr,
        "v3-inc",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    s.register_pool(Box::new(v3)).unwrap();
    s.register_pool(funded(100, 2_000)).unwrap();
    s.seed_canonical(&head(100, 1, None));

    let gen_before = s.generation();
    let h101 = head(101, 2, Some(1));
    let pk101 = ProposalKey::from_head(&h101);
    let ctx101 = BlockContext {
        block_number: 101,
        proposal_key: Some(pk101),
        timestamp: 101_000,
        base_fee_wei: 1,
    };
    s.begin_mid_block(&h101);

    // Unrelated tx log allocates zero mid-block overlay.
    let unrelated = carlo_core::chain_feed::ChainLog {
        address: [0x99; 20],
        topics: vec![[0xaa; 32]],
        data: vec![],
    };
    let out_empty = s.apply_tx_logs(&ctx101, None, Some(0), &[unrelated]);
    assert!(out_empty.updated_pools.is_empty());
    assert!(!s.has_mid_block_overlay(pk101));
    assert!(!s.mid_block_view_or_active(pk101).is_mid_block());

    // Tx #1: V3 Mint +500_000 (incremental, non-idempotent) updates mid-block overlay ONLY.
    let mint1 = v3_mint_log(v3_addr, -60, 60, 500_000);
    let out1 = s.apply_tx_logs(&ctx101, None, Some(1), std::slice::from_ref(&mint1));
    assert_eq!(out1.updated_pools.len(), 1);
    assert!(s.has_mid_block_overlay(pk101));
    assert_eq!(s.generation(), gen_before);
    assert_eq!(reader.generation(), gen_before);

    // Active completed-block V3 still has 1_000_000 liquidity; mid-block view sees 1_500_000.
    let active_v3 = s
        .active_view()
        .get_as::<ConcentratedLiquidityPool>(v3_key)
        .unwrap();
    assert_eq!(active_v3.liquidity(), 1_000_000);
    let mid_v3_1 = s
        .mid_block_view(pk101)
        .unwrap()
        .get_as::<ConcentratedLiquidityPool>(v3_key)
        .unwrap();
    assert_eq!(mid_v3_1.liquidity(), 1_500_000);
    assert_eq!(s.mid_block_view(pk101).unwrap().last_tx_index(), Some(1));

    // Duplicate/older tx_index is ignored (never double-applies!).
    let out_dup = s.apply_tx_logs(&ctx101, None, Some(1), std::slice::from_ref(&mint1));
    assert!(out_dup.updated_pools.is_empty());
    assert_eq!(
        s.mid_block_view(pk101)
            .unwrap()
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_500_000
    );

    // Tx #3: second V3 Mint +250_000 accumulates to 1_750_000 on the same overlay.
    let mint2 = v3_mint_log(v3_addr, -60, 60, 250_000);
    let out2 = s.apply_tx_logs(&ctx101, None, Some(3), std::slice::from_ref(&mint2));
    assert_eq!(out2.updated_pools.len(), 1);
    let mid_view = s.mid_block_view(pk101).unwrap();
    assert_eq!(mid_view.last_tx_index(), Some(3));
    assert_eq!(
        mid_view
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_750_000
    );
    let mid_q = mid_view.quote(v3_key, &request()).unwrap();
    let mid_snap = s.mid_block_snapshot(pk101).unwrap();
    assert_eq!(
        mid_snap.quote(v3_key, &request()).unwrap().amount_out_raw,
        mid_q.amount_out_raw
    );
    // Completed-block active state is STILL untouched at 1_000_000.
    assert_eq!(
        s.get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_000_000
    );

    // BlockEnd arrives with BOTH mint logs: overlay is evicted and logs replay ONCE from block 100.
    s.apply_block(&h101, &[mint1, mint2]);
    assert!(!s.has_mid_block_overlay(pk101));
    assert_eq!(
        s.get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_750_000
    );
    assert_eq!(
        s.quote(v3_key, &request()).unwrap().amount_out_raw,
        mid_q.amount_out_raw
    );
    // Late TxnEnd for already-completed block is ignored.
    let late = s.apply_tx_logs(&ctx101, None, Some(4), &[v3_mint_log(v3_addr, -60, 60, 999)]);
    assert!(late.updated_pools.is_empty());
    assert!(!s.has_mid_block_overlay(pk101));
}

#[test]
fn mid_block_overlay_respects_sibling_parent_gap_staleness_and_rejection_cleanup() {
    use carlo_venues::{ConcentratedLiquidityPool, U256};

    let v3_addr = [0x55; 20];
    let v3_key = PoolKey::Address(v3_addr);
    let mut s = VenueStore::default();
    let v3 = ConcentratedLiquidityPool::new_v3(
        v3_addr,
        "v3-fork",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    s.register_pool(Box::new(v3)).unwrap();
    s.register_pool(funded(100, 2_000)).unwrap();
    s.seed_canonical(&head(100, 1, None));

    // Create two siblings at block 101: active sibling A (+100k liq) and inactive sibling B (+500k liq).
    let h101_a = head(101, 2, Some(1));
    let h101_b = head(101, 3, Some(1));
    s.apply_block(&h101_a, &[v3_mint_log(v3_addr, -60, 60, 100_000)]);
    s.apply_block_with_activation(&h101_b, &[v3_mint_log(v3_addr, -60, 60, 500_000)], false);

    // BlockStart for 102 descending from INACTIVE sibling B (`parent_hash = [3; 32]`).
    let h102_b = head(102, 4, Some(3));
    let pk102_b = ProposalKey::from_head(&h102_b);
    s.begin_mid_block(&h102_b);
    let ctx102_b = BlockContext {
        block_number: 102,
        proposal_key: Some(pk102_b),
        ..Default::default()
    };
    s.apply_tx_logs(&ctx102_b, None, Some(0), &[v3_mint_log(v3_addr, -60, 60, 50_000)]);

    // Overlay must branch from sibling B (1_500_000 + 50_000 = 1_550_000), NOT active sibling A!
    assert_eq!(
        s.mid_block_view(pk102_b)
            .unwrap()
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_550_000
    );

    // Rejecting sibling B prunes its dependent mid-block overlay automatically.
    s.reject_proposal(ProposalKey::from_head(&h101_b));
    assert!(!s.has_mid_block_overlay(pk102_b));

    // Gap BlockStart (unknown parent at height 105) starts fail-closed stale:
    // non-authoritative V3 Mint stays stale, while authoritative V2 Sync recovers V2 in overlay.
    let h105_gap = head(105, 9, Some(8));
    let pk105_gap = ProposalKey::from_head(&h105_gap);
    s.begin_mid_block(&h105_gap);
    let ctx105 = BlockContext {
        block_number: 105,
        proposal_key: Some(pk105_gap),
        ..Default::default()
    };
    s.apply_tx_logs(
        &ctx105,
        None,
        Some(0),
        &[
            v3_mint_log(v3_addr, -60, 60, 10_000),
            v2_sync_log(ADDR, 1_000, 4_000),
        ],
    );
    let gap_view = s.mid_block_view(pk105_gap).unwrap();
    assert!(gap_view.quote(v3_key, &request()).is_err());
    assert_eq!(gap_view.quote(KEY, &request()).unwrap().amount_out_raw, 363);
}

#[test]
fn register_and_hydrate_rejects_stale_pre_block_snapshot() {
    // Store advances 100 -> 101 before registration; registering & hydrating with a snapshot
    // pinned to older block 100 must NOT accept the stale reserves as fresh on block 101!
    let (mut s, h101) = at_child();
    let h100 = head(100, 1, None);
    let (idx, applied) = s
        .register_and_hydrate_pool(funded(100, 2_000), &context(&h100), 1_000)
        .unwrap();
    assert!(!applied, "stale pre-block snapshot for newly registered pool must be rejected");
    assert_eq!(s.index_of(KEY), Some(idx));
    assert!(
        s.quote(KEY, &request()).is_err(),
        "newly registered pool rejected on stale snapshot must stay fail-closed stale"
    );

    // Retrying with the exact same stale block-100 snapshot (via register_and_hydrate_pool OR
    // update_pool_snapshot) MUST ALSO be rejected because the pool did not exist when 101 ran!
    let (idx2, applied2) = s
        .register_and_hydrate_pool(funded(100, 2_000), &context(&h100), 1_500)
        .unwrap();
    assert_eq!(idx2, idx);
    assert!(
        !applied2,
        "retrying stale pre-registration snapshot must remain rejected"
    );
    assert!(
        !s.update_pool_snapshot(KEY, funded(100, 2_000), &context(&h100), 1_600)
            .unwrap(),
        "direct update_pool_snapshot with pre-registration ancestor must also be rejected"
    );
    assert!(s.quote(KEY, &request()).is_err());

    // Hydrating pinned to the active tip (101) succeeds cleanly.
    assert!(
        s.update_pool_snapshot(KEY, funded(101, 4_000), &context(&h101), 2_000)
            .unwrap()
    );
    assert_eq!(s.quote(KEY, &request()).unwrap().amount_out_raw, 363);
}

#[test]
fn explicit_unknown_proposal_id_does_not_reject_sibling_and_gap_blocks_prevent_finality_rewind() {
    let mut s = at_parent();
    s.register_pool(funded(100, 2_000)).unwrap();
    let h101 = head(101, 2, Some(1));
    s.apply_block(&h101, &[]);
    assert_eq!(s.active_block_number(), 101);

    // Rejecting block 101 with an explicit DIFFERENT proposal_id must NOT fall back to the sole
    // cached node at height 101 and wipe out the valid proposal!
    s.reject_proposal_by_ref(101, [0xee; 32], Some([0xee; 32]));
    assert_eq!(s.active_block_number(), 101);
    assert_eq!(s.active_proposal(), Some(ProposalKey::from_head(&h101)));

    // Applying a disconnected gap block 105 drops pre-gap cached nodes so a late finality notice
    // for old block 100 never rewinds the active tip backwards from 105 to 100!
    let h105_gap = head(105, 9, Some(8));
    s.apply_block(&h105_gap, &[]);
    assert_eq!(s.active_block_number(), 105);
    s.finalize_proposal_by_ref(100, [1; 32], Some([1; 32]));
    assert_eq!(
        s.active_block_number(),
        105,
        "late finality for pre-gap block must not rewind VenueStore active tip"
    );
}

#[test]
fn mid_block_proposal_view_resolves_parent_before_first_write_and_invalidates_on_tx_regression() {
    use carlo_venues::{ConcentratedLiquidityPool, ProposalViewUnavailable, U256, VenuePool};

    let v3_addr = [0x66; 20];
    let v3_key = PoolKey::Address(v3_addr);
    let mut s = VenueStore::default();
    let v3 = ConcentratedLiquidityPool::new_v3(
        v3_addr,
        "v3-checked-mid",
        TokenInfo::new(BASE, 6),
        TokenInfo::new(QUOTE, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    s.register_pool(Box::new(v3)).unwrap();
    s.register_pool(funded(100, 2_000)).unwrap();
    s.seed_canonical(&head(100, 1, None));

    // Competing proposals at 101: active sibling A (+100k) and inactive sibling B (+500k).
    let h101_a = head(101, 2, Some(1));
    let h101_b = head(101, 3, Some(1));
    let pk101_b = ProposalKey::from_head(&h101_b);
    s.apply_block(&h101_a, &[v3_mint_log(v3_addr, -60, 60, 100_000)]);
    s.apply_block_with_activation(&h101_b, &[v3_mint_log(v3_addr, -60, 60, 500_000)], false);

    // 1. BlockStart for 102 descending from INACTIVE sibling B (`parent_hash = [3; 32]`).
    let mut h102_b = head(102, 4, Some(3));
    h102_b.timestamp = Some(102_500);
    let pk102_b = ProposalKey::from_head(&h102_b);
    let ctx102_b = BlockContext {
        block_number: 102,
        proposal_key: Some(pk102_b),
        timestamp: 102_500,
        base_fee_wei: 1,
    };
    s.begin_mid_block(&h102_b);

    // Before ANY watched write (even after unrelated tx #0), lazy overlay is NOT allocated,
    // yet `proposal_view` resolves sibling B's state and exposes proposal height 102 separately
    // from base height 101 and pool.last_updated_block() == 101!
    let unrelated = carlo_core::chain_feed::ChainLog {
        address: [0x99; 20],
        topics: vec![[0xaa; 32]],
        data: vec![],
    };
    let out0 = s.apply_tx_logs(&ctx102_b, None, Some(0), std::slice::from_ref(&unrelated));
    assert!(out0.updated_pools.is_empty());
    assert!(!s.has_mid_block_overlay(pk102_b));

    let pre_write = s.proposal_view(pk102_b).expect("recorded parent B must resolve");
    assert!(pre_write.is_mid_block());
    assert!(!pre_write.has_mid_block_writes());
    assert_eq!(pre_write.proposal_key(), Some(pk102_b));
    assert_eq!(pre_write.parent_proposal_key(), Some(pk101_b));
    assert_eq!(pre_write.block_number(), 102);
    assert_eq!(pre_write.proposal_block_number(), Some(102));
    assert_eq!(pre_write.base_block_number(), 101);
    assert_eq!(pre_write.block_timestamp(), 102_500);
    assert_eq!(pre_write.last_tx_index(), Some(0));
    let pre_pool = pre_write.get_as::<ConcentratedLiquidityPool>(v3_key).unwrap();
    assert_eq!(
        pre_pool.liquidity(),
        1_500_000,
        "pre-write proposal_view must read recorded parent B, NOT active branch A"
    );
    assert_eq!(pre_pool.last_updated_block(), 101);

    // 2. Sparse ascending tx indices (1 then 3) + exact duplicate (1 then 1, 3 then 3) work cleanly.
    let mint1 = v3_mint_log(v3_addr, -60, 60, 100_000);
    let mint3 = v3_mint_log(v3_addr, -60, 60, 200_000);
    assert_eq!(
        s.apply_tx_logs(&ctx102_b, None, Some(1), std::slice::from_ref(&mint1))
            .updated_pools
            .len(),
        1
    );
    assert_eq!(
        s.apply_tx_logs(&ctx102_b, None, Some(1), std::slice::from_ref(&mint1))
            .updated_pools
            .len(),
        0,
        "exact duplicate tx_index=1 must be ignored idempotently"
    );
    assert_eq!(
        s.proposal_view(pk102_b)
            .unwrap()
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_600_000
    );
    assert_eq!(
        s.apply_tx_logs(&ctx102_b, None, Some(3), std::slice::from_ref(&mint3))
            .updated_pools
            .len(),
        1
    );
    let after3 = s.proposal_view(pk102_b).unwrap();
    assert!(after3.has_mid_block_writes());
    assert_eq!(after3.last_tx_index(), Some(3));
    assert_eq!(
        after3
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_800_000
    );

    // Exact duplicate of latest index (3 again) keeps overlay valid.
    assert!(
        s.apply_tx_logs(&ctx102_b, None, Some(3), std::slice::from_ref(&mint3))
            .updated_pools
            .is_empty()
    );
    assert!(s.proposal_view(pk102_b).is_ok());

    // 3. Backward tx_index regression (3 -> 1) MUST invalidate the speculative preview fail-closed!
    let mint_late = v3_mint_log(v3_addr, -60, 60, 50_000);
    assert!(
        s.apply_tx_logs(&ctx102_b, None, Some(1), std::slice::from_ref(&mint_late))
            .updated_pools
            .is_empty()
    );
    assert!(s.is_mid_block_invalidated(pk102_b));
    assert!(!s.has_mid_block_overlay(pk102_b));
    assert!(s.mid_block_view(pk102_b).is_none());
    assert!(s.mid_block_snapshot(pk102_b).is_none());
    assert_eq!(
        s.proposal_view(pk102_b).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );
    // Subsequent higher tx_index=5 MUST NOT recreate a partial overlay once invalidated!
    let mint5 = v3_mint_log(v3_addr, -60, 60, 75_000);
    assert!(
        s.apply_tx_logs(&ctx102_b, None, Some(5), std::slice::from_ref(&mint5))
            .updated_pools
            .is_empty()
    );
    assert_eq!(
        s.proposal_view(pk102_b).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );

    // 4. Authoritative completed BlockEnd reconciles all logs ONCE from parent B and recovers!
    s.apply_block(&h102_b, &[mint1, mint_late, mint3, mint5]);
    assert!(!s.is_mid_block_invalidated(pk102_b));
    let completed = s.proposal_view(pk102_b).expect("completed block must recover");
    assert!(!completed.is_mid_block());
    assert_eq!(completed.block_number(), 102);
    assert_eq!(completed.base_block_number(), 102);
    assert_eq!(
        completed
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_500_000 + 100_000 + 50_000 + 200_000 + 75_000
    );

    // 5. Regression on unrelated pre-write txs (3 unrelated -> 1 watched) also invalidates!
    let h103 = head(103, 5, Some(4));
    let pk103 = ProposalKey::from_head(&h103);
    let ctx103 = BlockContext {
        block_number: 103,
        proposal_key: Some(pk103),
        ..Default::default()
    };
    s.begin_mid_block(&h103);
    s.apply_tx_logs(&ctx103, None, Some(3), std::slice::from_ref(&unrelated));
    assert!(!s.has_mid_block_overlay(pk103));
    assert!(s.proposal_view(pk103).is_ok());
    s.apply_tx_logs(&ctx103, None, Some(1), &[v3_mint_log(v3_addr, -60, 60, 10_000)]);
    assert_eq!(
        s.proposal_view(pk103).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );
    s.reject_proposal(pk103);
    assert_eq!(
        s.proposal_view(pk103).err(),
        Some(ProposalViewUnavailable::Rejected)
    );

    // 6. Unknown parent (gap) fails closed with UnknownParent both before and after a write;
    //    unseen proposal fails closed with UnknownProposal.
    let h108_gap = head(108, 9, Some(8));
    let pk108_gap = ProposalKey::from_head(&h108_gap);
    let ctx108 = BlockContext {
        block_number: 108,
        proposal_key: Some(pk108_gap),
        ..Default::default()
    };
    assert_eq!(
        s.proposal_view(pk108_gap).err(),
        Some(ProposalViewUnavailable::UnknownProposal)
    );
    s.begin_mid_block(&h108_gap);
    assert_eq!(
        s.proposal_view(pk108_gap).err(),
        Some(ProposalViewUnavailable::UnknownParent)
    );
    s.apply_tx_logs(&ctx108, None, Some(0), &[v2_sync_log(ADDR, 1_000, 4_000)]);
    assert_eq!(
        s.proposal_view(pk108_gap).err(),
        Some(ProposalViewUnavailable::UnknownParent),
        "checked proposal_view must stay unavailable when required parent is unknown"
    );

    // 7. Missing BlockStart anchor and no explicit parent_key MUST NOT silently fall back to
    //    active_key in checked proposal_view() (even after a watched write arrives!).
    let h110_unanchored = head(110, 10, Some(9));
    let pk110 = ProposalKey::from_head(&h110_unanchored);
    let ctx110 = BlockContext {
        block_number: 110,
        proposal_key: Some(pk110),
        ..Default::default()
    };
    assert_eq!(
        s.proposal_view(pk110).err(),
        Some(ProposalViewUnavailable::UnknownProposal)
    );
    s.apply_tx_logs(&ctx110, None, Some(0), &[v2_sync_log(ADDR, 1_000, 4_500)]);
    assert_eq!(
        s.proposal_view(pk110).err(),
        Some(ProposalViewUnavailable::UnknownParent),
        "checked proposal_view must reject an unanchored overlay with no explicit parent"
    );
}

#[test]
fn mid_block_eviction_never_resurrects_invalidated_or_partial_proposal() {
    use carlo_venues::{ConcentratedLiquidityPool, ProposalViewUnavailable, U256, VenueStoreConfig};

    let cfg = VenueStoreConfig {
        max_buffered_proposals: 1,
        ..VenueStoreConfig::default()
    };
    let mut s = VenueStore::new(cfg);
    let h100 = head(100, 1, None);
    let pk100 = ProposalKey::from_head(&h100);
    s.seed_canonical(&h100);

    let v3_addr = [0x66; 20];
    let v3_key = PoolKey::Address(v3_addr);
    let v3 = Box::new(
        ConcentratedLiquidityPool::new_v3(
            v3_addr,
            "v3-evict",
            TokenInfo::new(BASE, 6),
            TokenInfo::new(QUOTE, 6),
            3_000,
            60,
            UpdateMode::EventsOnly,
        )
        .with_state(U256::Q96, 0, 1_000_000, 100)
        .with_ticks([(-60, 1_000_000), (60, -1_000_000)]),
    );
    s.register_and_hydrate_pool(v3, &context(&h100), 1_000).unwrap();

    // Proposal A starts off 100, receives tx 3, then regresses to tx 1 -> invalidated.
    let h101_a = head(101, 2, Some(1));
    let pk101_a = ProposalKey::from_head(&h101_a);
    let ctx_a = BlockContext {
        block_number: 101,
        proposal_key: Some(pk101_a),
        ..Default::default()
    };
    s.begin_mid_block(&h101_a);
    s.apply_tx_logs(&ctx_a, None, Some(3), &[v3_mint_log(v3_addr, -60, 60, 100_000)]);
    assert!(s.proposal_view(pk101_a).is_ok());
    s.apply_tx_logs(&ctx_a, None, Some(1), &[v3_mint_log(v3_addr, -60, 60, 50_000)]);
    assert_eq!(
        s.proposal_view(pk101_a).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );

    // Proposal B starts and writes -> evicts A from both mid_block_anchors and mid_block (cap=1).
    let h101_b = head(101, 3, Some(1));
    let pk101_b = ProposalKey::from_head(&h101_b);
    let ctx_b = BlockContext {
        block_number: 101,
        proposal_key: Some(pk101_b),
        ..Default::default()
    };
    s.begin_mid_block(&h101_b);
    s.apply_tx_logs(&ctx_b, None, Some(0), &[v3_mint_log(v3_addr, -60, 60, 200_000)]);
    assert!(s.proposal_view(pk101_b).is_ok());

    // Proposal A now receives tx 5 (even with explicit parent_key = Some(pk100)):
    // eviction MUST NOT resurrect A!
    assert!(
        s.apply_tx_logs(
            &ctx_a,
            Some(pk100),
            Some(5),
            &[v3_mint_log(v3_addr, -60, 60, 75_000)]
        )
        .updated_pools
        .is_empty()
    );
    assert!(s.is_mid_block_invalidated(pk101_a));
    assert!(s.mid_block_view(pk101_a).is_none());
    assert_eq!(
        s.proposal_view(pk101_a).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );

    // Authoritative BlockEnd for A reconciles and recovers cleanly.
    s.apply_block(&h101_a, &[v3_mint_log(v3_addr, -60, 60, 225_000)]);
    assert!(!s.is_mid_block_invalidated(pk101_a));
    let recovered = s.proposal_view(pk101_a).unwrap();
    assert_eq!(
        recovered
            .get_as::<ConcentratedLiquidityPool>(v3_key)
            .unwrap()
            .liquidity(),
        1_225_000
    );

    // Also verify eviction of a non-invalidated overlay with writes (while anchor stays or is
    // evicted): proposal C gets tx 0, then D evicts C -> tx 2 for C MUST NOT resurrect a partial
    // view missing tx 0.
    let h102_c = head(102, 4, Some(2));
    let pk102_c = ProposalKey::from_head(&h102_c);
    let ctx_c = BlockContext {
        block_number: 102,
        proposal_key: Some(pk102_c),
        ..Default::default()
    };
    let h102_d = head(102, 5, Some(2));
    let pk102_d = ProposalKey::from_head(&h102_d);
    let ctx_d = BlockContext {
        block_number: 102,
        proposal_key: Some(pk102_d),
        ..Default::default()
    };
    s.begin_mid_block(&h102_c);
    s.apply_tx_logs(&ctx_c, None, Some(0), &[v3_mint_log(v3_addr, -60, 60, 10_000)]);
    assert!(s.proposal_view(pk102_c).is_ok());
    // Evict C's overlay by writing D (with explicit parent pk101_a while C's anchor is still in
    // mid_block_anchors!).
    s.apply_tx_logs(
        &ctx_d,
        Some(pk101_a),
        Some(0),
        &[v3_mint_log(v3_addr, -60, 60, 20_000)],
    );
    assert!(s.is_mid_block_invalidated(pk102_c));
    assert_eq!(
        s.proposal_view(pk102_c).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );
    assert!(
        s.apply_tx_logs(&ctx_c, None, Some(2), &[v3_mint_log(v3_addr, -60, 60, 30_000)])
            .updated_pools
            .is_empty()
    );
    assert_eq!(
        s.proposal_view(pk102_c).err(),
        Some(ProposalViewUnavailable::OutOfOrderTxIndex)
    );
}
