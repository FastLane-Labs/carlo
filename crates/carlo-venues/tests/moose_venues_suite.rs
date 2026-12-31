use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::math::{U256, WAD_U128, encode_address_word, tick_to_sqrt_price_x96};
use carlo_venues::models::balancer_v3::{
    RPC_TAG_BALV3_LIVE_BALANCES, RPC_TAG_BALV3_SWAP_FEE, RPC_TAG_BALV3_WRAP_RATE_BASE,
    TOPIC_BALV3_LIQUIDITY_ADDED, TOPIC_BALV3_SWAP,
};
use carlo_venues::models::concentrated::{
    TOPIC_PANCAKE_V3_SWAP, TOPIC_V3_INITIALIZE, TOPIC_V4_INITIALIZE,
};
use carlo_venues::models::cryptoswap::{
    RPC_TAG_CRYPTO_A, RPC_TAG_CRYPTO_BALANCE_BASE, RPC_TAG_CRYPTO_FEE_GAMMA,
    RPC_TAG_CRYPTO_GAMMA, RPC_TAG_CRYPTO_MID_FEE, RPC_TAG_CRYPTO_OUT_FEE,
    RPC_TAG_CRYPTO_PRICE_SCALE_BASE, TOPIC_CRYPTO_TOKEN_EXCHANGE,
};
use carlo_venues::models::crystal::{RPC_TAG_CRYSTAL_BUY_BASE, RPC_TAG_CRYSTAL_SELL_BASE};
use carlo_venues::models::hanji::{RPC_TAG_HANJI_ASKS, RPC_TAG_HANJI_BIDS, RPC_TAG_HANJI_CONFIG};
use carlo_venues::models::kuru_v2::{
    RPC_TAG_KURU_L2_BOOK, RPC_TAG_KURU_MARKET_PARAMS, RPC_TAG_KURU_MARKET_STATE,
    TOPIC_KURU_ACCOUNT_FEE_TIER, TOPIC_KURU_BOOK_UPDATES_PACKED, TOPIC_KURU_MARKET_STATE_UPDATED,
    TOPIC_KURU_PASSIVE_BAND_UPDATED, TOPIC_KURU_PROTOCOL_STATE, TOPIC_KURU_TRADES_PACKED,
};
use carlo_venues::models::lfj_poe::{RPC_TAG_LFJ_X_TO_Y_BASE, RPC_TAG_LFJ_Y_TO_X_BASE};
use carlo_venues::models::metric::RPC_TAG_METRIC_IMMUTABLES;
use carlo_venues::models::nadfun_v2::{
    RPC_TAG_NADFUN_GET_CURVE, TOPIC_NADFUN_BUY, TOPIC_NADFUN_GRADUATE,
};
use carlo_venues::models::native_lst::{
    RPC_TAG_LST_MAX_DEPOSIT, RPC_TAG_LST_PREVIEW_DEPOSIT, RPC_TAG_LST_TOTAL_ASSETS,
    RPC_TAG_LST_TOTAL_SUPPLY,
};
use carlo_venues::models::pendle::{
    RPC_TAG_PENDLE_EXPIRED, RPC_TAG_PENDLE_STATE, RPC_TAG_PENDLE_SY_RATE, TOPIC_PENDLE_SWAP,
};
use carlo_venues::models::v4_conversion::{
    RPC_TAG_V4_CONV_FEE_PER_PERIOD, RPC_TAG_V4_CONV_MULTIPLIER, RPC_TAG_V4_CONV_PREVIEW_REDEEM,
};
use carlo_venues::models::woofi::{
    RPC_TAG_WOOFI_ORACLE_STATE_BASE, RPC_TAG_WOOFI_TOKEN_INFO_BASE, TOPIC_WOO_SWAP,
};
use carlo_venues::*;
use std::collections::BTreeMap;

const TOK_A: [u8; 20] = [0x11; 20];
const TOK_B: [u8; 20] = [0x22; 20];
const TOK_C: [u8; 20] = [0x33; 20];
const TOK_WMON: [u8; 20] = [0x44; 20];
const TOK_LST: [u8; 20] = [0x55; 20];
const TOK_WRAPPED_A: [u8; 20] = [0x66; 20];
const TOK_WRAPPED_B: [u8; 20] = [0x77; 20];

fn u256_word(v: u128) -> [u8; 32] {
    U256::from_u128(v).to_be_bytes()
}

fn i256_word(v: i128) -> [u8; 32] {
    let mut out = if v < 0 { [0xff; 32] } else { [0x00; 32] };
    out[16..32].copy_from_slice(&v.to_be_bytes());
    out
}

fn make_log(address: [u8; 20], topics: Vec<[u8; 32]>, data: Vec<u8>) -> ChainLog {
    ChainLog {
        address,
        topics,
        data,
    }
}

fn head_at(num: u64, h: u8, parent: Option<u8>) -> ChainBlockHead {
    let mut head = ChainBlockHead::new(num, [h; 32], parent.map(|p| [p; 32]), 50_000_000_000);
    head.proposal_id = Some([h; 32]);
    head
}

#[allow(clippy::too_many_arguments)]
fn assert_curve_matches_quote(
    pool: &dyn VenuePool,
    token_in: [u8; 20],
    token_out: [u8; 20],
    dec_in: u8,
    dec_out: u8,
    probe_raw: u128,
    ctx: QuoteContext,
    tol_r0: f64,
    tol_r1: f64,
    tol_r2: f64,
) {
    let curve = pool.curve(token_in, token_out, &ctx).unwrap();
    let in_s = 10f64.powi(i32::from(dec_in));
    let out_s = 10f64.powi(i32::from(dec_out));

    let eval_y = |x_raw: u128| -> f64 {
        let q = pool
            .quote(&QuoteRequest::new(token_in, token_out, x_raw, ctx))
            .unwrap();
        (q.amount_out_raw as f64) / out_s
    };
    let h = (probe_raw as f64) / in_s;
    let y1 = eval_y(probe_raw);
    let y2 = eval_y(probe_raw * 2);
    let y3 = eval_y(probe_raw * 3);

    let a1 = y1 / h;
    let a2 = y2 / (2.0 * h);
    let a3 = y3 / (3.0 * h);
    let c2 = (a3 - 2.0 * a2 + a1) / (2.0 * h * h);
    let c1 = (a2 - a1) / h - 3.0 * h * c2;
    let c0 = a1 - c1 * h - c2 * h * h;
    let est_r0 = c0;
    let est_r1 = 2.0 * c1;
    let est_r2 = 6.0 * c2;

    let rel_r0 = (curve.r0 - est_r0).abs() / curve.r0.abs().max(1e-12);
    assert!(
        rel_r0 <= tol_r0,
        "r0 mismatch: curve={} numerical={} rel={rel_r0}",
        curve.r0,
        est_r0
    );
    if curve.r1.abs() > 1e-12 && tol_r1.is_finite() {
        let rel_r1 = (curve.r1 - est_r1).abs() / curve.r1.abs();
        assert!(
            rel_r1 <= tol_r1,
            "r1 mismatch: curve={} numerical={} rel={rel_r1}",
            curve.r1,
            est_r1
        );
    }
    if curve.r2.abs() > 1e-12 && tol_r2.is_finite() {
        let rel_r2 = (curve.r2 - est_r2).abs() / curve.r2.abs();
        assert!(
            rel_r2 <= tol_r2,
            "r2 mismatch: curve={} numerical={} rel={rel_r2}",
            curve.r2,
            est_r2
        );
    }
}

#[test]
fn v2_presets_and_pancake_v3_v4_initialize_events() {
    let t0 = TokenInfo::new(TOK_A, 18);
    let t1 = TokenInfo::new(TOK_B, 18);
    let uni = ConstantProductV2Pool::uniswap_v2([0x01; 20], "uni-v2", t0, t1, UpdateMode::EventsOnly)
        .with_reserves(1_000_000 * WAD_U128, 2_000_000 * WAD_U128, 1);
    let cake = ConstantProductV2Pool::pancake_v2([0x02; 20], "cake-v2", t0, t1, UpdateMode::EventsOnly)
        .with_reserves(1_000_000 * WAD_U128, 2_000_000 * WAD_U128, 1);
    let high = ConstantProductV2Pool::high_fee_v2([0x03; 20], "high-v2", t0, t1, UpdateMode::EventsOnly)
        .with_reserves(1_000_000 * WAD_U128, 2_000_000 * WAD_U128, 1);
    let req = QuoteRequest::new(TOK_A, TOK_B, 1_000 * WAD_U128, QuoteContext::direct());
    let q_cake = cake.quote(&req).unwrap();
    let q_uni = uni.quote(&req).unwrap();
    let q_high = high.quote(&req).unwrap();
    assert!(q_cake.amount_out_raw > q_uni.amount_out_raw);
    assert!(q_uni.amount_out_raw > q_high.amount_out_raw);

    // Pancake V3 Swap topic + V3 Initialize topic
    let pool_addr = [0x04; 20];
    let mut cl = ConcentratedLiquidityPool::new_v3(
        pool_addr,
        "cake-v3",
        t0,
        t1,
        500,
        10,
        UpdateMode::EventsOnly,
    );
    let sp0 = tick_to_sqrt_price_x96(0).unwrap();
    let init_log = make_log(
        pool_addr,
        vec![*TOPIC_V3_INITIALIZE],
        [sp0.to_be_bytes(), i256_word(0)].concat(),
    );
    let blk = BlockContext {
        block_number: 10,
        ..Default::default()
    };
    assert!(matches!(
        cl.apply_log(&init_log, &blk),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert!(cl.is_ready());

    let sp1 = tick_to_sqrt_price_x96(100).unwrap();
    let mut cake_swap_data = Vec::new();
    cake_swap_data.extend_from_slice(&i256_word(-100));
    cake_swap_data.extend_from_slice(&i256_word(100));
    cake_swap_data.extend_from_slice(&sp1.to_be_bytes());
    cake_swap_data.extend_from_slice(&u256_word(5_000_000_000_000));
    cake_swap_data.extend_from_slice(&i256_word(100));
    cake_swap_data.extend_from_slice(&u256_word(0)); // protocolFeesToken0
    cake_swap_data.extend_from_slice(&u256_word(0)); // protocolFeesToken1
    let cake_swap = make_log(
        pool_addr,
        vec![*TOPIC_PANCAKE_V3_SWAP, [0u8; 32], [0u8; 32]],
        cake_swap_data,
    );
    assert!(matches!(
        cl.apply_log(&cake_swap, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));
    assert_eq!(cl.tick(), 100);
    assert_eq!(cl.liquidity(), 5_000_000_000_000);

    // V4 Initialize topic
    let mgr = [0x05; 20];
    let pid = [0x99; 32];
    let mut v4 = ConcentratedLiquidityPool::new_v4(
        mgr,
        pid,
        "uni-v4",
        t0,
        t1,
        3000,
        60,
        UpdateMode::EventsOnly,
    );
    let v4_init = make_log(
        mgr,
        vec![
            *TOPIC_V4_INITIALIZE,
            pid,
            encode_address_word(TOK_A),
            encode_address_word(TOK_B),
        ],
        [
            u256_word(500),
            i256_word(10),
            encode_address_word([0u8; 20]),
            sp1.to_be_bytes(),
            i256_word(100),
        ]
        .concat(),
    );
    assert!(matches!(
        v4.apply_log(&v4_init, &blk),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(v4.fee_pips(), 500);
    assert_eq!(v4.tick_spacing(), 10);
    assert_eq!(v4.tick(), 100);
}

#[test]
fn v4_conversion_pool_exact_math_domain_and_fail_closed_rpc() {
    let underlying = TokenInfo::new(TOK_A, 18);
    let wrapped = TokenInfo::new(TOK_WRAPPED_A, 18);
    let mut pool = V4ConversionPool::new(
        [0x10; 20],
        [0xab; 32],
        "v4-conv",
        underlying,
        wrapped,
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap();
    assert_eq!(pool.rpc_poll_specs().len(), 3);

    let mult = 1_250_000_000_000_000_000u128; // 1.25 underlying per wrapped
    let mut rate_bytes = Vec::with_capacity(96);
    rate_bytes.extend_from_slice(&u256_word(mult));
    rate_bytes.extend_from_slice(&u256_word(0));
    rate_bytes.extend_from_slice(&u256_word(0));
    let blk = BlockContext {
        block_number: 50,
        ..Default::default()
    };
    let changed = pool
        .apply_rpc_responses(
            &[
                (RPC_TAG_V4_CONV_MULTIPLIER, rate_bytes.clone()),
                (RPC_TAG_V4_CONV_FEE_PER_PERIOD, u256_word(0).to_vec()),
                (RPC_TAG_V4_CONV_PREVIEW_REDEEM, u256_word(mult).to_vec()),
            ],
            &blk,
        )
        .unwrap();
    assert!(changed);
    assert!(pool.is_ready());

    // wrapped -> underlying: 100 * 1.25 = 125
    let q1 = pool
        .quote(&QuoteRequest::new(
            TOK_WRAPPED_A,
            TOK_A,
            100 * WAD_U128,
            QuoteContext::direct(),
        ))
        .unwrap();
    assert_eq!(q1.amount_out_raw, 125 * WAD_U128);
    // underlying -> wrapped: 125 / 1.25 = 100
    let q2 = pool
        .quote(&QuoteRequest::new(
            TOK_A,
            TOK_WRAPPED_A,
            125 * WAD_U128,
            QuoteContext::direct(),
        ))
        .unwrap();
    assert_eq!(q2.amount_out_raw, 100 * WAD_U128);

    // Zero price impact curve
    let c = pool.curve(TOK_WRAPPED_A, TOK_A, &QuoteContext::direct()).unwrap();
    assert!((c.r0 - 1.25).abs() < 1e-12);
    assert_eq!(c.r1, 0.0);
    assert_eq!(c.r2, 0.0);

    // Exceeds signed int128 delta domain
    assert!(
        pool.quote(&QuoteRequest::new(
            TOK_WRAPPED_A,
            TOK_A,
            MAX_SIGNED_DELTA_RAW + 1,
            QuoteContext::direct(),
        ))
        .is_err()
    );

    // Fail-closed on non-zero feePerPeriod
    assert!(
        pool.apply_rpc_responses(
            &[
                (RPC_TAG_V4_CONV_MULTIPLIER, rate_bytes.clone()),
                (RPC_TAG_V4_CONV_FEE_PER_PERIOD, u256_word(1).to_vec()),
                (RPC_TAG_V4_CONV_PREVIEW_REDEEM, u256_word(mult).to_vec()),
            ],
            &blk,
        )
        .is_err()
    );
    assert!(!pool.is_ready());

    // Fail-closed on previewRedeem mismatch
    assert!(
        pool.apply_rpc_responses(
            &[
                (RPC_TAG_V4_CONV_MULTIPLIER, rate_bytes),
                (RPC_TAG_V4_CONV_FEE_PER_PERIOD, u256_word(0).to_vec()),
                (RPC_TAG_V4_CONV_PREVIEW_REDEEM, u256_word(mult + 1).to_vec()),
            ],
            &blk,
        )
        .is_err()
    );
    assert!(!pool.is_ready());
}

#[test]
fn kuru_v2_fifo_passive_rab_packed_logs_and_l2_rpc() {
    let market = [0x20; 20];
    let core = [0x21; 20];
    let base = TokenInfo::new(TOK_WMON, 18);
    let quote = TokenInfo::new(TOK_A, 6);
    let params = KuruMarketParams {
        price_precision: 1_000_000,         // 6 decimals
        size_precision: 100_000_000,        // 1e8 -> base_size_multiplier = 1e10
        base_size_multiplier: 10_000_000_000,
        tick_size: 1_000,                   // 0.001 quote per base
        passive_spread_ticks: 10,           // 0.01 spread
        min_quote_notional: 10_000_000,     // 10 USDC min notional
        max_quote_notional: 10_000_000_000_000,
        taker_fee_cap_pps: 5_000,           // 5 bps (5000 / 1e7)
        maker_fee_cap_pps: 0,
    };
    let mut pool = KuruV2Pool::new(market, "kuru-v2", base, quote, params, UpdateMode::EventsOnly)
        .unwrap()
        .with_account_core(
            core,
            KuruFeeState {
                account_id: 77,
                ..Default::default()
            },
        );

    // Seed active ask (1000 base @ 2.000 USDC with RAB expiring after block 100)
    // and passive band at [1.990, 2.000] + active bid (500 base @ 1.980 USDC).
    let orders = vec![
        KuruOrder {
            user_id: 10,
            slot: 1,
            order_id: 1001,
            price: 2_000_000,           // 2.000
            size: 1_000 * 100_000_000,  // 1000 base
            is_buy: false,
            min_size_after_block: 100,  // RAB after block 100 -> reduces to 10/2 = 5 base!
            maker_fee_pps: 0,
            sequence: 1,
        },
        KuruOrder {
            user_id: 11,
            slot: 2,
            order_id: 1002,
            price: 1_980_000,          // 1.980
            size: 500 * 100_000_000,   // 500 base
            is_buy: true,
            min_size_after_block: 0,
            maker_fee_pps: 0,
            sequence: 2,
        },
    ];
    let bands = vec![KuruPassiveBand {
        low_price: 1_990_000,          // bid @ 1.990, ask @ 2.000 (precedes active ask at 2.000!)
        base_at_high: 200 * 100_000_000,
        quote_at_low: 398_000_000,     // 398 USDC -> 200 base @ 1.990
        total_shares: 1_000,
    }];
    pool.set_snapshot(orders, bands, 0, 0, 100).unwrap();

    // At block 100 (RAB NOT expired): full 1200 base ask available (200 passive + 1000 active).
    let q_pre_rab = pool
        .quote(&QuoteRequest::new(
            TOK_A,
            TOK_WMON,
            1_000_000_000, // 1000 USDC
            QuoteContext::direct().with_block_number(100),
        ))
        .unwrap();
    assert!(!q_pre_rab.partial_fill);
    // 1000 USDC / (1 + 0.0005) / 2.0 ≈ 499.75 WMON
    let base_out_h = (q_pre_rab.amount_out_raw as f64) / 1e18;
    assert!((base_out_h - 499.75).abs() < 0.05, "got {base_out_h}");

    // At block 101 (RAB EXPIRED even with ZERO logs!): active ask shrinks from 1000 -> 5 base,
    // so total ask capacity drops from 1200 -> 205 base (~410 USDC)!
    let cap_post_rab = pool
        .capacity(TOK_A, TOK_WMON, &QuoteContext::direct().with_block_number(101))
        .unwrap();
    let max_out_post = (cap_post_rab.max_output_raw as f64) / 1e18;
    assert!(
        (max_out_post - 205.0).abs() < 1e-6,
        "expected 205 base after RAB, got {max_out_post}"
    );

    // Sell base -> quote hits passive bid (200 @ 1.99) then active bid (500 @ 1.98)
    let q_sell = pool
        .quote(&QuoteRequest::new(
            TOK_WMON,
            TOK_A,
            300 * WAD_U128,
            QuoteContext::direct().with_block_number(100),
        ))
        .unwrap();
    // 200 * 1.99 + 100 * 1.98 = 596 USDC gross, minus 5 bps fee = 595.702 USDC
    let usdc_out = (q_sell.amount_out_raw as f64) / 1e6;
    assert!((usdc_out - 595.702).abs() < 0.01, "got {usdc_out}");

    // Curve + Moose lane extraction
    let curve = pool
        .curve(TOK_WMON, TOK_A, &QuoteContext::direct().with_block_number(100))
        .unwrap();
    assert!(curve.r0 > 1.98);
    assert!(curve.to_moose_lane_depth(curve.r0).is_some());

    // Apply packed BookUpdatesPacked (add a new active bid at 1.995 by maker 55, slot 3, order 2001)
    let mut rec = [0u8; 39];
    rec[0..5].copy_from_slice(&55u64.to_be_bytes()[3..8]);
    rec[5] = 3; // slot
    rec[6] = 0x81; // live (0x80) | is_buy (0x01)
    rec[7..11].copy_from_slice(&1_995_000u32.to_be_bytes());
    let sz_new: u128 = 100 * 100_000_000;
    rec[11..23].copy_from_slice(&sz_new.to_be_bytes()[4..16]);
    rec[23..31].copy_from_slice(&2001u64.to_be_bytes());
    let mut packed_data = Vec::new();
    packed_data.extend_from_slice(&[0u8; 32]); // word 0 (orderHash)
    packed_data.extend_from_slice(&u256_word(64)); // word 1 (offset = 64)
    packed_data.extend_from_slice(&u256_word(39)); // len = 39
    packed_data.extend_from_slice(&rec);
    packed_data.resize(packed_data.len().div_ceil(32) * 32, 0);
    let add_log = make_log(
        market,
        vec![*TOPIC_KURU_BOOK_UPDATES_PACKED, u256_word(55), encode_address_word([0xaa; 20])],
        packed_data,
    );
    let blk102 = BlockContext {
        block_number: 102,
        ..Default::default()
    };
    assert!(matches!(
        pool.apply_log(&add_log, &blk102),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::OrderBookUpdate)
        }
    ));
    assert_eq!(pool.order_count(), 3);

    // Apply TradesPacked partially filling order 2001 by 40 base (leaving 60 base)
    let mut trec = [0u8; 64];
    trec[0..5].copy_from_slice(&55u64.to_be_bytes()[3..8]);
    trec[5] = 3;
    trec[6] = 0x01; // is_buy = true, passive = false
    trec[7..11].copy_from_slice(&1_995_000u32.to_be_bytes());
    let fill_sz: u128 = 40 * 100_000_000;
    let rem_sz: u128 = 60 * 100_000_000;
    trec[11..23].copy_from_slice(&fill_sz.to_be_bytes()[4..16]);
    trec[23..31].copy_from_slice(&2001u64.to_be_bytes());
    trec[32..44].copy_from_slice(&rem_sz.to_be_bytes()[4..16]);
    trec[56..64].copy_from_slice(&1u64.to_be_bytes()); // trade_id = 1
    let mut tdata = Vec::new();
    for _ in 0..4 {
        tdata.extend_from_slice(&u256_word(0));
    }
    tdata.extend_from_slice(&u256_word(160)); // offset = 5*32
    tdata.extend_from_slice(&u256_word(64));
    tdata.extend_from_slice(&trec);
    let trade_log = make_log(
        market,
        vec![*TOPIC_KURU_TRADES_PACKED, u256_word(99), encode_address_word([0xbb; 20])],
        tdata,
    );
    assert!(matches!(
        pool.apply_log(&trade_log, &blk102),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));

    // Apply PassiveBandUpdated clearing band
    let clear_band = make_log(
        market,
        vec![*TOPIC_KURU_PASSIVE_BAND_UPDATED, u256_word(1_990_000)],
        [u256_word(0), u256_word(0), u256_word(0)].concat(),
    );
    assert!(matches!(
        pool.apply_log(&clear_band, &blk102),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool.band_count(), 0);

    // AccountCore fee tier + protocol pause events
    let fee_log = make_log(
        core,
        vec![*TOPIC_KURU_ACCOUNT_FEE_TIER, u256_word(77), encode_address_word([0xcc; 20])],
        [u256_word(0), u256_word(2_000), u256_word(1)].concat(),
    );
    assert!(matches!(
        pool.apply_log(&fee_log, &blk102),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool.fee_state().effective_taker_fee_pps(5_000, 0), 2_000);

    let pause_log = make_log(
        core,
        vec![*TOPIC_KURU_PROTOCOL_STATE, encode_address_word([0xcc; 20])],
        [u256_word(0), u256_word(1)].concat(),
    );
    assert!(matches!(
        pool.apply_log(&pause_log, &blk102),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert!(!pool.is_ready());

    // MarketStateUpdated log + RPC L2 verification (verifies existing full snapshot without seeding)
    let mut pool_rpc = KuruV2Pool::new(market, "kuru-rpc", base, quote, params, UpdateMode::rpc_every_blocks(1))
        .unwrap();
    let mstate_log = make_log(
        market,
        vec![*TOPIC_KURU_MARKET_STATE_UPDATED],
        [u256_word(0), u256_word(1)].concat(),
    );
    assert!(matches!(
        pool_rpc.apply_log(&mstate_log, &blk102),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool_rpc.market_state(), 1);

    // Encode getMarketParams + marketState(0) + getL2Book (1 bid, 1 ask)
    let mut mp = Vec::new();
    for v in [1_000_000u128, 100_000_000, 1_000, 10_000_000, 10_000_000_000_000, 5_000, 0] {
        mp.extend_from_slice(&u256_word(v));
    }
    let mut l2 = Vec::new();
    // 4 array offsets: 128, 192, 256, 320
    for off in [128u128, 192, 256, 320] {
        l2.extend_from_slice(&u256_word(off));
    }
    for (len, val) in [
        (1u128, 1_990_000u128),
        (1, 50 * 100_000_000),
        (1, 2_010_000),
        (1, 60 * 100_000_000),
    ] {
        l2.extend_from_slice(&u256_word(len));
        l2.extend_from_slice(&u256_word(val));
    }
    // Uninitialized Kuru book refuses to fabricate synthetic orders from aggregate L2.
    assert!(
        pool_rpc
            .apply_rpc_responses(
                &[
                    (RPC_TAG_KURU_MARKET_PARAMS, mp.clone()),
                    (RPC_TAG_KURU_MARKET_STATE, u256_word(0).to_vec()),
                    (RPC_TAG_KURU_L2_BOOK, l2.clone()),
                ],
                &blk102,
            )
            .is_err()
    );

    // Once bootstrapped with real FIFO orders, matching L2 verifies cleanly and preserves identities.
    pool_rpc
        .set_snapshot(
            vec![
                KuruOrder {
                    user_id: 11,
                    slot: 0,
                    order_id: 1,
                    price: 1_990_000,
                    size: 50 * 100_000_000,
                    is_buy: true,
                    min_size_after_block: 0,
                    maker_fee_pps: 0,
                    sequence: 1,
                },
                KuruOrder {
                    user_id: 12,
                    slot: 0,
                    order_id: 2,
                    price: 2_010_000,
                    size: 60 * 100_000_000,
                    is_buy: false,
                    min_size_after_block: 0,
                    maker_fee_pps: 0,
                    sequence: 2,
                },
            ],
            vec![],
            1,
            0,
            102,
        )
        .unwrap();
    let changed = pool_rpc
        .apply_rpc_responses(
            &[
                (RPC_TAG_KURU_MARKET_PARAMS, mp),
                (RPC_TAG_KURU_MARKET_STATE, u256_word(0).to_vec()),
                (RPC_TAG_KURU_L2_BOOK, l2),
            ],
            &blk102,
        )
        .unwrap();
    assert!(changed); // market_state transitioned 1 -> 0
    assert!(pool_rpc.is_ready());
    let q_l2 = pool_rpc
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 10 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(q_l2.amount_out_raw > 19_800_000);
}

#[test]
fn hanji_lot_quantized_clob_and_fast_quoter_rpc() {
    let market = [0x30; 20];
    let helper = [0x31; 20];
    let tok_x = TokenInfo::new(TOK_WMON, 18);
    let tok_y = TokenInfo::new(TOK_A, 6);
    let lot_x = 1_000_000_000_000_000u128; // 0.001 WMON
    let lot_y = 1_000u128;                 // 0.001 USDC
    let fee = 1_000_000_000_000_000u64;    // 0.001 = 10 bps
    let mut pool = HanjiPool::new(
        market,
        "hanji-wmon-usdc",
        tok_x,
        tok_y,
        lot_x,
        lot_y,
        fee,
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap()
    .with_fast_quoter_helper(helper, 32);

    // Price = 2 Y-lots per X-lot (= 2.0 USDC / WMON)
    pool.set_book(
        vec![
            HanjiLevel { price: 2, shares: 500 },
            HanjiLevel { price: 1, shares: 500 },
        ],
        vec![
            HanjiLevel { price: 3, shares: 400 },
            HanjiLevel { price: 4, shares: 400 },
        ],
        false,
        10,
    )
    .unwrap();

    // Reject non-multiple of lot_x
    assert!(
        pool.quote(&QuoteRequest::new(TOK_WMON, TOK_A, lot_x + 1, QuoteContext::direct()))
            .is_err()
    );

    // Sell 100 X-lots (= 0.1 WMON) at price 2 -> gross 200 Y-lots, fee = ceil(200 * 0.001) = 1 Y-lot -> 199 Y-lots
    let q_sell = pool
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 100 * lot_x, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q_sell.amount_out_raw, 199 * lot_y);
    assert!(!q_sell.partial_fill);

    // Sell exceeding total bids fails (full-fill invariant)
    assert!(
        pool.quote(&QuoteRequest::new(TOK_WMON, TOK_A, 1001 * lot_x, QuoteContext::direct()))
            .is_err()
    );

    // Buy X with 301 Y-lots: 100 X-lots cost 300 Y-lots + ceil(300 * 0.001)=1 fee = 301 exact!
    let q_buy = pool
        .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 301 * lot_y, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q_buy.amount_out_raw, 100 * lot_x);
    assert_eq!(q_buy.consumed_in_raw, 301 * lot_y);

    // Curve + RPC decode test
    let curve = pool.curve(TOK_WMON, TOK_A, &QuoteContext::direct()).unwrap();
    assert!(curve.r0 > 1.9);

    let mut cfg = Vec::new();
    cfg.extend_from_slice(&u256_word(lot_x));
    cfg.extend_from_slice(&u256_word(lot_y));
    cfg.extend_from_slice(&encode_address_word(TOK_WMON));
    cfg.extend_from_slice(&encode_address_word(TOK_A));
    for _ in 0..5 {
        cfg.extend_from_slice(&u256_word(0));
    }
    cfg.extend_from_slice(&u256_word(2_000_000_000_000_000)); // 20 bps aggressive
    cfg.extend_from_slice(&u256_word(0));
    cfg.extend_from_slice(&u256_word(0)); // payout = 0
    cfg.extend_from_slice(&u256_word(0));

    let encode_side = |lvls: &[(u128, u128)]| -> Vec<u8> {
        let mut out = Vec::new();
        let off_p = 64u128;
        let off_s = 64u128 + 32 + (lvls.len() as u128) * 32;
        out.extend_from_slice(&u256_word(off_p));
        out.extend_from_slice(&u256_word(off_s));
        out.extend_from_slice(&u256_word(lvls.len() as u128));
        for &(p, _) in lvls {
            out.extend_from_slice(&u256_word(p));
        }
        out.extend_from_slice(&u256_word(lvls.len() as u128));
        for &(_, s) in lvls {
            out.extend_from_slice(&u256_word(s));
        }
        out
    };
    let blk = BlockContext {
        block_number: 11,
        ..Default::default()
    };
    let changed = pool
        .apply_rpc_responses(
            &[
                (RPC_TAG_HANJI_CONFIG, cfg),
                (RPC_TAG_HANJI_BIDS, encode_side(&[(5, 100)])),
                (RPC_TAG_HANJI_ASKS, encode_side(&[(6, 100)])),
            ],
            &blk,
        )
        .unwrap();
    assert!(changed);
    assert_eq!(pool.fee_rate_1e18(), 2_000_000_000_000_000);
}

#[test]
fn crystal_orderbook_and_view_quote_ladder_modes() {
    let market = [0x35; 20];
    let exchange = [0x36; 20];
    let base = TokenInfo::new(TOK_WMON, 18);
    let quote = TokenInfo::new(TOK_A, 6);

    // Mode 1: Direct CLOB book
    let mut book = CrystalPool::new(
        market,
        exchange,
        "crystal-book",
        base,
        quote,
        5.0,
        UpdateMode::EventsOnly,
    );
    book.replace_book(
        [(2 * WAD_U128, 100 * WAD_U128), (199 * WAD_U128 / 100, 200 * WAD_U128)],
        [(201 * WAD_U128 / 100, 100 * WAD_U128)],
        10,
    );
    let q = book
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 150 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(!q.partial_fill);
    // (100 * 2 + 50 * 1.99) * 0.9995 = 299.35025 USDC
    let out_h = (q.amount_out_raw as f64) / 1e6;
    assert!((out_h - 299.35025).abs() < 0.01, "got {out_h}");

    // Mode 2: Sampled ICrystalExchange.getQuote RPC ladder
    let mut sampled = CrystalPool::new(
        market,
        exchange,
        "crystal-rpc",
        base,
        quote,
        0.0,
        UpdateMode::rpc_every_blocks(1),
    )
    .with_quote_probe_ladders(
        vec![10 * WAD_U128, 50 * WAD_U128, 100 * WAD_U128],
        vec![20_000_000, 100_000_000],
    );
    assert_eq!(sampled.rpc_poll_specs().len(), 5);
    let blk = BlockContext {
        block_number: 20,
        ..Default::default()
    };
    let changed = sampled
        .apply_rpc_responses(
            &[
                (
                    RPC_TAG_CRYSTAL_SELL_BASE,
                    [u256_word(10 * WAD_U128), u256_word(20_000_000)].concat(),
                ),
                (
                    RPC_TAG_CRYSTAL_SELL_BASE + 1,
                    [u256_word(50 * WAD_U128), u256_word(99_000_000)].concat(),
                ),
                (
                    RPC_TAG_CRYSTAL_SELL_BASE + 2,
                    [u256_word(80 * WAD_U128), u256_word(156_000_000)].concat(),
                ),
                (
                    RPC_TAG_CRYSTAL_BUY_BASE,
                    [u256_word(20_000_000), u256_word(9_900_000_000_000_000_000)].concat(),
                ),
                (
                    RPC_TAG_CRYSTAL_BUY_BASE + 1,
                    [u256_word(100_000_000), u256_word(49_000_000_000_000_000_000)].concat(),
                ),
            ],
            &blk,
        )
        .unwrap();
    assert!(changed);
    let q_mid = sampled
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 30 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q_mid.amount_out_raw, 59_500_000);
    // Partial fill above max sampled capacity (80 WMON)
    let q_over = sampled
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 120 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(q_over.partial_fill);
    assert_eq!(q_over.consumed_in_raw, 80 * WAD_U128);
    assert_eq!(q_over.amount_out_raw, 156_000_000);
}

#[test]
fn woofi_spmm_analytical_curves_base_to_base_logs_and_rpc() {
    let pool_addr = [0x40; 20];
    let oracle_addr = [0x41; 20];
    let usdc = TokenInfo::new(TOK_A, 6);
    let wmon = TokenInfo::new(TOK_WMON, 18);
    let weth = TokenInfo::new(TOK_B, 18);
    let mut pool = WoofiPool::new(
        pool_addr,
        "woofi-ppv2",
        usdc,
        vec![wmon, weth],
        UpdateMode::default(),
    )
    .unwrap()
    .with_oracle(oracle_addr);

    pool.set_token_state(WoofiTokenState::quote_token(usdc, 500_000_000_000), 10)
        .unwrap();
    pool.set_token_state(
        WoofiTokenState {
            token: wmon,
            reserve: 200_000 * WAD_U128,
            fee_rate_1e5: 25,                    // 2.5 bps
            max_gamma_wad: 100_000_000_000_000_000,
            max_notional_swap_raw: 100_000_000_000,
            oracle_price_1e8: 200_000_000,       // $2.00
            spread_wad: 500_000_000_000_000,     // 5 bps
            coeff_wad: 100_000_000_000,          // 1e-7 per $1
            feasible: true,
        },
        10,
    )
    .unwrap();
    pool.set_token_state(
        WoofiTokenState {
            token: weth,
            reserve: 500 * WAD_U128,
            fee_rate_1e5: 50,                    // 5.0 bps
            max_gamma_wad: 100_000_000_000_000_000,
            max_notional_swap_raw: 100_000_000_000,
            oracle_price_1e8: 200_000_000_000,   // $2000.00
            spread_wad: 400_000_000_000_000,     // 4 bps
            coeff_wad: 50_000_000_000,           // 5e-8 per $1
            feasible: true,
        },
        10,
    )
    .unwrap();

    // Verify exact analytical (r0, r1, r2) on base -> quote, quote -> base, AND baseA -> baseB!
    assert_curve_matches_quote(
        &pool,
        TOK_WMON,
        TOK_A,
        18,
        6,
        100 * WAD_U128,
        QuoteContext::direct(),
        1e-4,
        1e-3,
        f64::INFINITY,
    );
    assert_curve_matches_quote(
        &pool,
        TOK_A,
        TOK_WMON,
        6,
        18,
        500_000_000,
        QuoteContext::direct(),
        1e-4,
        1e-3,
        f64::INFINITY,
    );
    assert_curve_matches_quote(
        &pool,
        TOK_WMON,
        TOK_B,
        18,
        18,
        1_000 * WAD_U128,
        QuoteContext::direct(),
        1e-4,
        1e-3,
        5e-2,
    );

    // WooSwap incremental log updates reserves (and requests RPC refresh when coeff > 0 mutates oracle).
    let swap_log = make_log(
        pool_addr,
        vec![
            *TOPIC_WOO_SWAP,
            encode_address_word(TOK_WMON),
            encode_address_word(TOK_A),
            encode_address_word([0xaa; 20]),
        ],
        [
            u256_word(1_000 * WAD_U128),
            u256_word(1_998_000_000),
            encode_address_word([0xbb; 20]),
            encode_address_word([0xcc; 20]),
            u256_word(2_000_000_000),
            u256_word(500_000), // swapFee = 0.5 USDC
        ]
        .concat(),
    );
    let blk = BlockContext {
        block_number: 11,
        ..Default::default()
    };
    // Because WMON has coeff_wad > 0, WooPPV2 posts a new oracle price onchain -> NeedsRpcRefresh,
    // while still accurately debiting both toAmount and quote-denominated swapFee from reserve[0].
    assert!(matches!(
        pool.apply_log(&swap_log, &blk),
        VenueDeltaOutcome::NeedsRpcRefresh(_)
    ));
    assert_eq!(
        pool.token_states()[0].reserve,
        500_000_000_000 - 1_998_000_000 - 500_000
    );
    assert_eq!(pool.token_states()[1].reserve, 201_000 * WAD_U128);

    // RPC tokenInfos + woState update
    assert_eq!(pool.rpc_poll_specs().len(), 5);
    let info_resp = [
        u256_word(300_000 * WAD_U128),
        u256_word(30),
        u256_word(100_000_000_000_000_000),
        u256_word(200_000_000_000),
        u256_word(0),
    ]
    .concat();
    let oracle_resp = [
        u256_word(210_000_000),
        u256_word(600_000_000_000_000),
        u256_word(100_000_000_000),
        u256_word(1),
    ]
    .concat();
    assert!(
        pool.apply_rpc_responses(
            &[
                (RPC_TAG_WOOFI_TOKEN_INFO_BASE + 1, info_resp),
                (RPC_TAG_WOOFI_ORACLE_STATE_BASE + 1, oracle_resp),
            ],
            &blk,
        )
        .unwrap()
    );
    assert_eq!(pool.token_states()[1].oracle_price_1e8, 210_000_000);
}

#[test]
fn balancer_v3_weighted_stable_gyro_eclp_and_erc4626_boosted() {
    let vault = [0x50; 20];
    let t0 = TokenInfo::new(TOK_A, 18);
    let t1 = TokenInfo::new(TOK_B, 18);

    // 1. Gyro E-CLP with non-trivial rotation and stretch (alpha=0.8, beta=1.25, peak ~1.0, lambda=4.0)
    let c = std::f64::consts::FRAC_1_SQRT_2;
    let s = std::f64::consts::FRAC_1_SQRT_2;
    let params = GyroEclpParams::new(0.8, 1.25, c, s, 4.0).unwrap();
    let gyro = BalancerV3Pool::new_gyro_eclp(
        vault,
        [0x51; 20],
        "balv3-gyro",
        t0,
        t1,
        params,
        0.0005, // 5 bps
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![500_000 * WAD_U128, 520_000 * WAD_U128], 10)
    .unwrap();
    // Exact analytical derivatives in BOTH directions!
    assert_curve_matches_quote(
        &gyro,
        TOK_A,
        TOK_B,
        18,
        18,
        100 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );
    assert_curve_matches_quote(
        &gyro,
        TOK_B,
        TOK_A,
        18,
        18,
        100 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );

    // 2. Balancer V3 Stable + ERC-4626 Boosted Buffers with different decimals & non-1:1 share prices!
    let wa = TokenInfo::new(TOK_WRAPPED_A, 18);
    let wb = TokenInfo::new(TOK_WRAPPED_B, 18);
    let mut boosted = BalancerV3Pool::new_stable(
        vault,
        [0x52; 20],
        "balv3-stable-boosted",
        vec![wa, wb],
        200,
        0.0004,
        UpdateMode::default(),
    )
    .unwrap()
    .with_erc4626_wrapper(
        0,
        Erc4626EndpointWrapper {
            wrapped_token: TOK_WRAPPED_A,
            underlying_token: TOK_A,
            underlying_decimals: 6,
            wrapped_decimals: 18,
            assets_per_share_wad: 1_100_000_000_000_000_000, // 1.10 underlying per share
        },
    )
    .unwrap()
    .with_erc4626_wrapper(
        1,
        Erc4626EndpointWrapper {
            wrapped_token: TOK_WRAPPED_B,
            underlying_token: TOK_B,
            underlying_decimals: 18,
            wrapped_decimals: 18,
            assets_per_share_wad: 1_250_000_000_000_000_000, // 1.25 underlying per share
        },
    )
    .unwrap()
    .with_balances(vec![1_000_000 * WAD_U128, 1_000_000 * WAD_U128], 10)
    .unwrap();

    boosted = boosted.with_gas_model(123_456, 7_890);
    let ctx = QuoteContext::direct();
    let q = boosted
        .quote(&QuoteRequest::new(TOK_A, TOK_B, 1_000_000_000, ctx))
        .unwrap();
    assert_eq!(q.gas_estimate, 123_456 + 2 * 7_890);
    assert_eq!(
        boosted.curve(TOK_A, TOK_B, &ctx).unwrap().gas_base,
        q.gas_estimate
    );
    // Verify boosted chain-rule (r0, r1, r2) matches quote() on underlying TOK_A (6 dec) -> TOK_B (18 dec)!
    assert_curve_matches_quote(
        &boosted,
        TOK_A,
        TOK_B,
        6,
        18,
        1_000_000_000, // 1,000 TOK_A
        QuoteContext::direct(),
        1e-4,
        1e-3,
        1e-2,
    );

    // 3. Balancer V3 Weighted + Vault Swap/Liquidity logs + RPC poll
    let mut weighted = BalancerV3Pool::new_weighted(
        vault,
        [0x53; 20],
        "balv3-80-20",
        vec![t0, t1],
        vec![0.8, 0.2],
        0.003,
        UpdateMode::default(),
    )
    .unwrap()
    .with_balances(vec![800_000 * WAD_U128, 200_000 * WAD_U128], 10)
    .unwrap();
    assert_curve_matches_quote(
        &weighted,
        TOK_A,
        TOK_B,
        18,
        18,
        20 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );
    let blk = BlockContext {
        block_number: 12,
        ..Default::default()
    };
    let swap_log = make_log(
        vault,
        vec![
            *TOPIC_BALV3_SWAP,
            encode_address_word([0x53; 20]),
            encode_address_word(TOK_A),
            encode_address_word(TOK_B),
        ],
        [
            u256_word(1_000 * WAD_U128),
            u256_word(950 * WAD_U128),
            u256_word(2_000_000_000_000_000), // 20 bps
            u256_word(2 * WAD_U128),
        ]
        .concat(),
    );
    assert!(matches!(
        weighted.apply_log(&swap_log, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));
    assert_eq!(weighted.balances()[0], 801_000 * WAD_U128);
    assert!((weighted.swap_fee() - 0.002).abs() < 1e-12);

    // LiquidityAdded log (`kind` is indexed in topics[3]; data is totalSupply, amountsOff=96, feeOff=192)
    let liq_log = make_log(
        vault,
        vec![
            *TOPIC_BALV3_LIQUIDITY_ADDED,
            encode_address_word([0x53; 20]),
            encode_address_word([0x77; 20]),
            u256_word(1),
        ],
        [
            u256_word(100), // totalSupply
            u256_word(96),  // offset of amountsAddedRaw
            u256_word(192), // offset of swapFeeAmountsRaw
            u256_word(2),
            u256_word(10_000 * WAD_U128),
            u256_word(5_000 * WAD_U128),
            u256_word(2),
            u256_word(0),
            u256_word(0),
        ]
        .concat(),
    );
    assert!(matches!(
        weighted.apply_log(&liq_log, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::LiquidityChange)
        }
    ));
    assert_eq!(weighted.balances()[0], 811_000 * WAD_U128);

    // RPC decode on boosted pool (live balances + swap fee + previewRedeem)
    let bal_resp = [
        u256_word(32),
        u256_word(2),
        u256_word(1_500_000 * WAD_U128),
        u256_word(1_500_000 * WAD_U128),
    ]
    .concat();
    assert!(
        boosted
            .apply_rpc_responses(
                &[
                    (RPC_TAG_BALV3_LIVE_BALANCES, bal_resp),
                    (RPC_TAG_BALV3_SWAP_FEE, u256_word(500_000_000_000_000).to_vec()),
                    (RPC_TAG_BALV3_WRAP_RATE_BASE, u256_word(1_150_000).to_vec()), // 1.15 USDC (6 dec)
                ],
                &blk,
            )
            .unwrap()
    );
    assert_eq!(boosted.balances()[0], 1_500_000 * WAD_U128);
}

#[test]
fn cryptoswap_twocrypto_and_tricrypto_dynamic_fee_logs_and_rpc() {
    let usdc = TokenInfo::new(TOK_A, 6);
    let wmon = TokenInfo::new(TOK_WMON, 18);
    let weth = TokenInfo::new(TOK_B, 18);

    // TwoCrypto (USDC / WMON, WMON priced at $2.00)
    let mut two = CryptoSwapPool::new(
        [0x60; 20],
        "twocrypto-usdc-wmon",
        vec![usdc, wmon],
        400_000,               // A_user = 10 -> 10 * 4 * 10000
        145_000_000_000_000,   // gamma = 0.000145
        3_000_000,             // mid_fee = 3 bps
        30_000_000,            // out_fee = 30 bps
        230_000_000_000_000,   // fee_gamma = 2.3e-4
        UpdateMode::default(),
    )
    .unwrap()
    .with_state(
        vec![1_000_000_000_000, 500_000 * WAD_U128], // $1M USDC + $1M WMON
        vec![2 * WAD_U128],
        10,
    )
    .unwrap();

    // Small swap near balance pays close to mid_fee (~3 bps); huge swap pays closer to out_fee (~30 bps)!
    let q_small = two
        .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 1_000_000_000, QuoteContext::direct()))
        .unwrap();
    let q_large = two
        .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 400_000_000_000, QuoteContext::direct()))
        .unwrap();
    assert!(q_small.fee_bps < 5.0, "small fee_bps={}", q_small.fee_bps);
    assert!(q_large.fee_bps > q_small.fee_bps + 5.0, "large fee_bps={}", q_large.fee_bps);
    assert_curve_matches_quote(
        &two,
        TOK_A,
        TOK_WMON,
        6,
        18,
        500_000_000, // 500 USDC (0.05% of pool, local Taylor regime)
        QuoteContext::direct(),
        1e-3,
        1e-2,
        f64::INFINITY,
    );

    // TokenExchange(uint256) log
    let blk = BlockContext {
        block_number: 11,
        ..Default::default()
    };
    let ex_log = make_log(
        [0x60; 20],
        vec![*TOPIC_CRYPTO_TOKEN_EXCHANGE, encode_address_word([0xaa; 20])],
        [
            u256_word(0),
            u256_word(10_000_000_000),
            u256_word(1),
            u256_word(4_990 * WAD_U128),
        ]
        .concat(),
    );
    assert!(matches!(
        two.apply_log(&ex_log, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));
    assert_eq!(two.balances()[0], 1_010_000_000_000);

    // TriCrypto (USDC / WMON / WETH) + RPC poll
    let mut tri = CryptoSwapPool::new(
        [0x61; 20],
        "tricrypto",
        vec![usdc, wmon, weth],
        2_700_000, // A_user = 10 -> 10 * 27 * 10000
        145_000_000_000_000,
        5_000_000,
        40_000_000,
        500_000_000_000_000,
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap();
    assert_eq!(tri.rpc_poll_specs().len(), 10);
    assert!(
        tri.apply_rpc_responses(
            &[
                (RPC_TAG_CRYPTO_A, u256_word(2_700_000).to_vec()),
                (RPC_TAG_CRYPTO_GAMMA, u256_word(145_000_000_000_000).to_vec()),
                (RPC_TAG_CRYPTO_MID_FEE, u256_word(5_000_000).to_vec()),
                (RPC_TAG_CRYPTO_OUT_FEE, u256_word(40_000_000).to_vec()),
                (RPC_TAG_CRYPTO_FEE_GAMMA, u256_word(500_000_000_000_000).to_vec()),
                (RPC_TAG_CRYPTO_BALANCE_BASE, u256_word(1_000_000_000_000).to_vec()),
                (RPC_TAG_CRYPTO_BALANCE_BASE + 1, u256_word(500_000 * WAD_U128).to_vec()),
                (RPC_TAG_CRYPTO_BALANCE_BASE + 2, u256_word(500 * WAD_U128).to_vec()),
                (RPC_TAG_CRYPTO_PRICE_SCALE_BASE, u256_word(2 * WAD_U128).to_vec()),
                (RPC_TAG_CRYPTO_PRICE_SCALE_BASE + 1, u256_word(2_000 * WAD_U128).to_vec()),
            ],
            &blk,
        )
        .unwrap()
    );
    let q_tri = tri
        .quote(&QuoteRequest::new(TOK_WMON, TOK_B, 1_000 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    // 1000 WMON ($2000) -> ~1 WETH minus fees/slippage
    let eth_out = (q_tri.amount_out_raw as f64) / 1e18;
    assert!((eth_out - 0.999).abs() < 0.01, "got {eth_out}");
}

#[test]
fn pendle_pre_expiry_logit_amm_swap_log_and_post_expiry_redemption() {
    let market = [0x70; 20];
    let sy = [0x71; 20];
    let router = [0x72; 20];
    let pt = TokenInfo::new(TOK_C, 18);
    let underlying = TokenInfo::new(TOK_A, 18);
    let now = 1_700_000_000u64;
    let expiry = now + 180 * 86_400; // ~0.493 years to expiry

    let mut pool = PendleMarketPool::new(
        market,
        sy,
        router,
        "pendle-pt",
        pt,
        underlying,
        UpdateMode::default(),
    )
    .unwrap()
    .with_state(
        PendleMarketState {
            total_pt: 1_000_000 * WAD_U128,
            total_sy: 1_000_000 * WAD_U128,
            total_lp: 1_000_000 * WAD_U128,
            scalar_root_wad: 50 * WAD_U128,
            initial_anchor_wad: 1_050_000_000_000_000_000,
            ln_fee_rate_root_wad: 2_000_000_000_000_000,     // ~20 bps/yr
            last_ln_implied_rate_wad: 100_000_000_000_000_000, // 10% APY
            expiry,
            sy_index_wad: WAD_U128,
            expired: false,
        },
        now,
        10,
    );

    let ctx = QuoteContext::direct();
    let sell_cap = pool.capacity(TOK_C, TOK_A, &ctx).unwrap();
    assert_eq!(sell_cap.max_input_raw, 920_000 * WAD_U128);
    let buy_cap = pool.capacity(TOK_A, TOK_C, &ctx).unwrap();
    for (input, output, cap) in [(TOK_C, TOK_A, sell_cap), (TOK_A, TOK_C, buy_cap)] {
        let edge = pool
            .quote(&QuoteRequest::new(input, output, cap.max_input_raw, ctx))
            .unwrap();
        assert!(edge.amount_out_raw > 0);
        assert!((edge.amount_out_raw as f64 / cap.max_output_raw as f64 - 1.).abs() < 1e-10);
    }
    // Pre-expiry: selling PT yields < 1.0 underlying (discount to par), buying PT yields > 1.0 PT!
    let q_sell = pool
        .quote(&QuoteRequest::new(TOK_C, TOK_A, 1_000 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    let q_buy = pool
        .quote(&QuoteRequest::new(TOK_A, TOK_C, 1_000 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(q_sell.effective_rate < 1.0 && q_sell.effective_rate > 0.9);
    assert!(q_buy.effective_rate > 1.0 && q_buy.effective_rate < 1.15);

    assert_curve_matches_quote(
        &pool,
        TOK_C,
        TOK_A,
        18,
        18,
        1_000 * WAD_U128,
        QuoteContext::direct(),
        1e-3,
        5e-2,
        f64::INFINITY,
    );

    // Swap log selling 50k PT into pool (netPtOut = -50k, netSyOut = +47.5k) should lower PT price
    let pre_rate = q_sell.effective_rate;
    let swap_log = make_log(
        market,
        vec![*TOPIC_PENDLE_SWAP, encode_address_word([1; 20]), encode_address_word([2; 20])],
        [
            i256_word(-(50_000 * WAD_U128 as i128)),
            i256_word(47_500 * WAD_U128 as i128),
            u256_word(50 * WAD_U128),
            u256_word(10 * WAD_U128),
        ]
        .concat(),
    );
    let blk = BlockContext {
        block_number: 11,
        timestamp: now + 10,
        ..Default::default()
    };
    assert!(matches!(
        pool.apply_log(&swap_log, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));
    let post_rate = pool
        .quote(&QuoteRequest::new(TOK_C, TOK_A, 1_000 * WAD_U128, QuoteContext::direct()))
        .unwrap()
        .effective_rate;
    assert!(post_rate < pre_rate, "post_rate={post_rate} pre_rate={pre_rate}");

    // Post-expiry via RPC (isExpired = true): PT buys disabled, PT redemption works 1:1 with zero impact!
    let mut state_words = Vec::new();
    for v in [
        500_000 * WAD_U128,
        500_000 * WAD_U128,
        500_000 * WAD_U128,
        0,
        50 * WAD_U128,
        u128::from(expiry),
        2_000_000_000_000_000,
        0,
        100_000_000_000_000_000,
    ] {
        state_words.extend_from_slice(&u256_word(v));
    }
    assert!(
        pool.apply_rpc_responses(
            &[
                (RPC_TAG_PENDLE_STATE, state_words),
                (RPC_TAG_PENDLE_EXPIRED, u256_word(1).to_vec()),
                (RPC_TAG_PENDLE_SY_RATE, u256_word(WAD_U128).to_vec()),
            ],
            &BlockContext {
                block_number: 12,
                timestamp: expiry + 1,
                ..Default::default()
            },
        )
        .unwrap()
    );
    assert!(
        pool.quote(&QuoteRequest::new(TOK_A, TOK_C, 100 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );
    assert_eq!(
        pool.capacity(TOK_A, TOK_C, &QuoteContext::direct())
            .unwrap()
            .max_input_raw,
        0
    );
    let q_redeem = pool
        .quote(&QuoteRequest::new(TOK_C, TOK_A, 100 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q_redeem.amount_out_raw, 100 * WAD_U128);
    let c_redeem = pool.curve(TOK_C, TOK_A, &QuoteContext::direct()).unwrap();
    assert_eq!(c_redeem.r1, 0.0);
    assert_eq!(c_redeem.r2, 0.0);
}

#[test]
fn native_lst_mint_one_way_uint96_cap_and_rpc() {
    let wmon = TokenInfo::new(TOK_WMON, 18);
    let lst = TokenInfo::new(TOK_LST, 18);

    // ERC-4626 shMON variant
    let mut erc4626 = NativeLstMintPool::new(
        TOK_LST,
        "lst-erc4626",
        wmon,
        lst,
        NativeLstCallKind::DepositUint256Receiver,
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap();
    let blk = BlockContext {
        block_number: 20,
        ..Default::default()
    };
    assert!(
        erc4626
            .apply_rpc_responses(
                &[
                    (RPC_TAG_LST_PREVIEW_DEPOSIT, u256_word(950_000_000_000_000_000).to_vec()),
                    (RPC_TAG_LST_MAX_DEPOSIT, u256_word(10_000 * WAD_U128).to_vec()),
                ],
                &blk,
            )
            .unwrap()
    );
    let q = erc4626
        .quote(&QuoteRequest::new(TOK_WMON, TOK_LST, 100 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q.amount_out_raw, 95 * WAD_U128);
    // Reverse direction disabled!
    assert!(
        erc4626
            .quote(&QuoteRequest::new(TOK_LST, TOK_WMON, 100 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );
    assert_eq!(
        erc4626
            .capacity(TOK_LST, TOK_WMON, &QuoteContext::direct())
            .unwrap()
            .max_input_raw,
        0
    );
    // Exceeding maxDeposit fails
    assert!(
        erc4626
            .quote(&QuoteRequest::new(
                TOK_WMON,
                TOK_LST,
                10_001 * WAD_U128,
                QuoteContext::direct(),
            ))
            .is_err()
    );

    // uint96 variant (sMON) enforces u96::MAX cap and supports totalAssets/totalSupply RPC
    let mut u96_lst = NativeLstMintPool::new(
        TOK_LST,
        "lst-u96",
        wmon,
        lst,
        NativeLstCallKind::DepositUint96MinSharesReceiver,
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap();
    assert_eq!(u96_lst.max_deposit_raw(), MAX_UINT96_RAW);
    assert!(
        u96_lst
            .apply_rpc_responses(
                &[
                    (RPC_TAG_LST_TOTAL_ASSETS, u256_word(1_100 * WAD_U128).to_vec()),
                    (RPC_TAG_LST_TOTAL_SUPPLY, u256_word(1_000 * WAD_U128).to_vec()),
                ],
                &blk,
            )
            .unwrap()
    );
    let q2 = u96_lst
        .quote(&QuoteRequest::new(TOK_WMON, TOK_LST, 110 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert_eq!(q2.amount_out_raw, 100 * WAD_U128);
    assert!(
        u96_lst
            .quote(&QuoteRequest::new(
                TOK_WMON,
                TOK_LST,
                MAX_UINT96_RAW + 1,
                QuoteContext::direct(),
            ))
            .is_err()
    );
}

#[test]
fn nadfun_v2_bonding_curve_analytical_rpc_and_graduation() {
    let pair = [0x80; 20];
    let curve_contract = [0x81; 20];
    let launched = TokenInfo::new(TOK_C, 18);
    let quote = TokenInfo::new(TOK_WMON, 18);
    let vq = 50_000 * WAD_U128;
    let vt = 500_000 * WAD_U128;
    let k = U256::from_u128(vq).checked_mul(U256::from_u128(vt)).unwrap();

    let mut pool = NadFunV2Pool::new(
        pair,
        curve_contract,
        "nadfun-token",
        launched,
        quote,
        100, // 100 bps protocol fee
        UpdateMode::default(),
    )
    .unwrap();

    // Decode 16-word getCurve(address) RPC response
    let mut raw_curve = Vec::new();
    raw_curve.extend_from_slice(&encode_address_word(TOK_C)); // 0: token
    raw_curve.extend_from_slice(&encode_address_word([0xaa; 20])); // 1: creator
    raw_curve.extend_from_slice(&encode_address_word(TOK_WMON)); // 2: quoteToken
    raw_curve.extend_from_slice(&u256_word(vq)); // 3: virtualQuoteReserve
    raw_curve.extend_from_slice(&u256_word(vt)); // 4: virtualTokenReserve
    raw_curve.extend_from_slice(&k.to_be_bytes()); // 5: k
    raw_curve.extend_from_slice(&u256_word(100_000 * WAD_U128)); // 6: minTokenReserve
    raw_curve.extend_from_slice(&u256_word(30_000 * WAD_U128)); // 7: initialQuoteReserve (real = 20k)
    raw_curve.extend_from_slice(&u256_word(800_000 * WAD_U128)); // 8: initialTokenReserve
    raw_curve.extend_from_slice(&u256_word(1)); // 9: createdAtBlock
    raw_curve.extend_from_slice(&u256_word(0)); // 10: graduated = false
    raw_curve.extend_from_slice(&u256_word(0)); // 11: creatorFeeRate
    raw_curve.extend_from_slice(&u256_word(2)); // 12: version
    raw_curve.extend_from_slice(&u256_word(1)); // 13: dexType
    raw_curve.extend_from_slice(&encode_address_word(pair)); // 14: pair
    raw_curve.extend_from_slice(&u256_word(0)); // 15: graduateFee
    let blk = BlockContext {
        block_number: 10,
        ..Default::default()
    };
    assert!(
        pool.apply_rpc_responses(&[(RPC_TAG_NADFUN_GET_CURVE, raw_curve)], &blk)
            .unwrap()
    );
    assert!(pool.is_ready());

    // Exact analytical derivatives match quotes in both buy and sell directions!
    assert_curve_matches_quote(
        &pool,
        TOK_WMON,
        TOK_C,
        18,
        18,
        2 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );
    assert_curve_matches_quote(
        &pool,
        TOK_C,
        TOK_WMON,
        18,
        18,
        20 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );

    // Buy log updates virtual reserves
    let buy_log = make_log(
        curve_contract,
        vec![*TOPIC_NADFUN_BUY, encode_address_word([0xbb; 20]), encode_address_word(TOK_C)],
        [u256_word(1_000 * WAD_U128), u256_word(9_700 * WAD_U128)].concat(),
    );
    assert!(matches!(
        pool.apply_log(&buy_log, &blk),
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Swap)
        }
    ));

    // Graduation log disables bonding curve until graduated DEX reserves are supplied
    let grad_log = make_log(
        curve_contract,
        vec![*TOPIC_NADFUN_GRADUATE, encode_address_word(TOK_C), encode_address_word(pair)],
        Vec::new(),
    );
    assert!(matches!(
        pool.apply_log(&grad_log, &blk),
        VenueDeltaOutcome::NeedsRpcRefresh(_)
    ));
    assert!(!pool.is_ready());

    // Syncing graduated DEX reserves seamlessly restores quoting!
    pool.set_graduated_dex_reserves(400_000 * WAD_U128, 80_000 * WAD_U128, 3_000, 11);
    assert!(pool.is_ready());
    let q_grad = pool
        .quote(&QuoteRequest::new(TOK_WMON, TOK_C, 100 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(q_grad.amount_out_raw > 0);
}

#[test]
fn lfj_poe_and_metric_legacy_v2_models_and_rpc() {
    let tx = TokenInfo::new(TOK_WMON, 18);
    let ty = TokenInfo::new(TOK_A, 6);

    // 1. LFJ POE in-memory oracle tranches + strict full-fill rejection
    let mut poe = LfjPoePool::new([0x90; 20], "lfj-poe", tx, ty, UpdateMode::default()).unwrap();
    poe.set_oracle_state(
        2 * WAD_U128,
        500 * WAD_U128,
        1_000_000_000, // 1000 USDC
        vec![
            LfjPoeTranche {
                spread_bps: 5.0,
                max_input_raw: 100 * WAD_U128,
            },
            LfjPoeTranche {
                spread_bps: 20.0,
                max_input_raw: 200 * WAD_U128,
            },
        ],
        vec![LfjPoeTranche {
            spread_bps: 5.0,
            max_input_raw: 500_000_000,
        }],
        10,
    );
    let q_poe = poe
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 150 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    // 100 * 2 * 0.9995 + 50 * 2 * 0.998 = 199.9 + 99.8 = 299.7 USDC
    assert!(((q_poe.amount_out_raw as f64) / 1e6 - 299.7).abs() < 0.05);
    // Rejects partial fill above 300 WMON total tranches!
    assert!(
        poe.quote(&QuoteRequest::new(TOK_WMON, TOK_A, 350 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );

    // LFJ POE RPC getQuote ladder (rejects partial used != requested)
    let mut poe_rpc = LfjPoePool::new([0x91; 20], "lfj-rpc", tx, ty, UpdateMode::rpc_every_blocks(1))
        .unwrap()
        .with_quote_probe_ladders(vec![10 * WAD_U128, 50 * WAD_U128], vec![20_000_000]);
    let blk = BlockContext {
        block_number: 15,
        ..Default::default()
    };
    assert!(
        poe_rpc
            .apply_rpc_responses(
                &[
                    (
                        RPC_TAG_LFJ_X_TO_Y_BASE,
                        [u256_word(20_000_000), u256_word(10 * WAD_U128), u256_word(0), u256_word(0)]
                            .concat(),
                    ),
                    // Partial consumption (used = 30 != 50) must be filtered out!
                    (
                        RPC_TAG_LFJ_X_TO_Y_BASE + 1,
                        [u256_word(55_000_000), u256_word(30 * WAD_U128), u256_word(0), u256_word(0)]
                            .concat(),
                    ),
                    (
                        RPC_TAG_LFJ_Y_TO_X_BASE,
                        [u256_word(9_950_000_000_000_000_000), u256_word(20_000_000), u256_word(0), u256_word(0)]
                            .concat(),
                    ),
                ],
                &blk,
            )
            .unwrap()
    );
    assert_eq!(
        poe_rpc
            .capacity(TOK_WMON, TOK_A, &QuoteContext::direct())
            .unwrap()
            .max_input_raw,
        10 * WAD_U128
    );

    // 2. Metric Legacy (14-word getImmutables) & Metric V2 (24-word 768-byte getImmutables, int128 cap)
    let mut m_leg =
        MetricPool::new_legacy([0x92; 20], "metric-legacy", tx, ty, 10.0, UpdateMode::default())
            .unwrap();
    let mut leg_imm = Vec::new();
    leg_imm.extend_from_slice(&encode_address_word([0xf1; 20])); // 0: factory
    leg_imm.extend_from_slice(&encode_address_word([0xf2; 20])); // 1: priceProvider
    leg_imm.extend_from_slice(&encode_address_word(TOK_WMON)); // 2: token0
    leg_imm.extend_from_slice(&encode_address_word(TOK_A)); // 3: token1
    for _ in 4..10 {
        leg_imm.extend_from_slice(&u256_word(1));
    }
    leg_imm.extend_from_slice(&i256_word(-10)); // 10: lowestBin
    leg_imm.extend_from_slice(&i256_word(10)); // 11: highestBin
    leg_imm.extend_from_slice(&u256_word(1)); // 12: scale0
    leg_imm.extend_from_slice(&u256_word(1_000_000_000_000)); // 13: scale1
    assert!(
        m_leg
            .apply_rpc_responses(&[(RPC_TAG_METRIC_IMMUTABLES, leg_imm)], &blk)
            .unwrap()
    );
    assert_eq!(m_leg.immutables().lowest_bin, -10);
    assert_eq!(m_leg.immutables().highest_bin, 10);

    let mut bins = BTreeMap::new();
    bins.insert(
        0,
        MetricBin {
            reserve0: 100 * WAD_U128,
            reserve1: 200_000_000, // 200 USDC
            fee_bps: 5.0,
        },
    );
    bins.insert(
        -1,
        MetricBin {
            reserve0: 0,
            reserve1: 200_000_000,
            fee_bps: 5.0,
        },
    );
    let price_x64 = 2u128 << 64; // $2.00 in Q64.64
    m_leg.set_bin_state(price_x64, bins.clone(), 15);
    let q_m = m_leg
        .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 150 * WAD_U128, QuoteContext::direct()))
        .unwrap();
    assert!(q_m.steps_crossed == 2);
    assert!(q_m.amount_out_raw > 290_000_000 && q_m.amount_out_raw < 300_000_000);

    // Metric V2 768-byte getImmutables + i128::MAX input cap
    let mut m_v2 =
        MetricPool::new_v2([0x93; 20], "metric-v2", tx, ty, 10.0, UpdateMode::default()).unwrap();
    let mut v2_imm = vec![0u8; 24 * 32];
    v2_imm[0..32].copy_from_slice(&encode_address_word([0xf3; 20]));
    v2_imm[32..64].copy_from_slice(&encode_address_word(TOK_WMON));
    v2_imm[64..96].copy_from_slice(&encode_address_word(TOK_A));
    v2_imm[96..128].copy_from_slice(&u256_word(1));
    v2_imm[128..160].copy_from_slice(&u256_word(1_000_000_000_000));
    v2_imm[8 * 32..9 * 32].copy_from_slice(&encode_address_word([0xf4; 20]));
    v2_imm[9 * 32..10 * 32].copy_from_slice(&i256_word(-20));
    v2_imm[10 * 32..11 * 32].copy_from_slice(&i256_word(20));
    assert!(
        m_v2.apply_rpc_responses(&[(RPC_TAG_METRIC_IMMUTABLES, v2_imm)], &blk)
            .unwrap()
    );
    assert_eq!(m_v2.immutables().highest_bin, 20);
    m_v2.set_bin_state(price_x64, bins, 15);
    assert!(
        m_v2.quote(&QuoteRequest::new(
            TOK_WMON,
            TOK_A,
            (i128::MAX as u128) + 1,
            QuoteContext::direct(),
        ))
        .is_err()
    );
}

#[test]
fn multi_venue_store_fork_rollback_across_all_moose_pool_types() {
    let mut store = VenueStore::new(VenueStoreConfig::default());
    let wmon = TokenInfo::new(TOK_WMON, 18);
    let usdc = TokenInfo::new(TOK_A, 6);

    // Register multiple Moose venue types on the same WMON/USDC pair
    let cake = ConstantProductV2Pool::pancake_v2([0xa1; 20], "cake-v2", wmon, usdc, UpdateMode::EventsOnly)
        .with_reserves(100_000 * WAD_U128, 200_000_000_000, 100);
    let mut woofi = WoofiPool::new([0xa2; 20], "woofi", usdc, vec![wmon], UpdateMode::EventsOnly).unwrap();
    woofi
        .set_token_state(WoofiTokenState::quote_token(usdc, 500_000_000_000), 100)
        .unwrap();
    woofi
        .set_token_state(
            WoofiTokenState {
                token: wmon,
                reserve: 200_000 * WAD_U128,
                fee_rate_1e5: 20,
                max_gamma_wad: 100_000_000_000_000_000,
                max_notional_swap_raw: 100_000_000_000,
                oracle_price_1e8: 201_000_000, // $2.01 (better than V2!)
                spread_wad: 200_000_000_000_000,
                coeff_wad: 10_000_000_000,
                feasible: true,
            },
            100,
        )
        .unwrap();
    let crypto = CryptoSwapPool::new(
        [0xa3; 20],
        "twocrypto",
        vec![usdc, wmon],
        400_000,
        145_000_000_000_000,
        3_000_000,
        30_000_000,
        230_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_state(vec![200_000_000_000, 100_000 * WAD_U128], vec![2 * WAD_U128], 100)
    .unwrap();

    let idx_cake = store.register_pool(Box::new(cake)).unwrap();
    let idx_woofi = store.register_pool(Box::new(woofi)).unwrap();
    let _idx_crypto = store.register_pool(Box::new(crypto)).unwrap();

    // Anchor block 100
    let h100 = head_at(100, 0x10, None);
    store.apply_block(&h100, &[]);
    let reader = store.snapshot_reader();
    let snap100 = reader.load();
    let best100 = snap100
        .best_quote_for_pair(TOK_WMON, TOK_A, 100 * WAD_U128, &QuoteContext::direct())
        .unwrap();
    assert_eq!(best100.pool_idx, idx_woofi);

    // Speculative proposal 101A drains WOOFi USDC reserve via WooSwap log (full 6-word layout)
    let drain_log = make_log(
        [0xa2; 20],
        vec![
            *TOPIC_WOO_SWAP,
            encode_address_word(TOK_WMON),
            encode_address_word(TOK_A),
            encode_address_word([0xee; 20]),
        ],
        [
            u256_word(250_000 * WAD_U128),
            u256_word(499_999_999_999),
            encode_address_word([0xdd; 20]),
            encode_address_word([0xcc; 20]),
            u256_word(500_000_000_000),
            u256_word(0),
        ]
        .concat(),
    );
    let h101a = head_at(101, 0x11, Some(0x10));
    store.apply_block(&h101a, &[drain_log]);
    let snap101a = reader.load();
    let best101a = snap101a
        .best_quote_for_pair(TOK_WMON, TOK_A, 100 * WAD_U128, &QuoteContext::direct())
        .unwrap();
    assert_ne!(best101a.pool_idx, idx_woofi);
    assert!(best101a.pool_idx == idx_cake || best101a.pool_idx != idx_woofi);

    // Reject 101A -> O(1) rollback restores WOOFi reserve and best venue!
    let rb = store.reject_proposal(ProposalKey::from_head(&h101a));
    assert!(matches!(rb, VenueRollbackOutcome::RolledBack { .. }));
    let snap_rb = reader.load();
    let best_rb = snap_rb
        .best_quote_for_pair(TOK_WMON, TOK_A, 100 * WAD_U128, &QuoteContext::direct())
        .unwrap();
    assert_eq!(best_rb.pool_idx, idx_woofi);
    assert_eq!(best_rb.quote.amount_out_raw, best100.quote.amount_out_raw);
}

#[test]
fn edge_cases_self_trade_truncation_imbalance_and_caps() {
    let wmon = TokenInfo::new(TOK_WMON, 18);
    let usdc = TokenInfo::new(TOK_A, 6);

    // 1. Kuru V2 self-trade stops capacity ahead of own resting order and rejects self-match quote
    let params = KuruMarketParams {
        price_precision: 1_000_000,
        size_precision: 100_000_000,
        base_size_multiplier: 10_000_000_000,
        tick_size: 1_000,
        passive_spread_ticks: 10,
        min_quote_notional: 10_000_000,
        max_quote_notional: 10_000_000_000_000,
        taker_fee_cap_pps: 0,
        maker_fee_cap_pps: 0,
    };
    let mut kuru = KuruV2Pool::new([0xb1; 20], "kuru-stp", wmon, usdc, params, UpdateMode::EventsOnly)
        .unwrap()
        .with_fee_state(KuruFeeState {
            account_id: 42,
            ..Default::default()
        });
    kuru.set_snapshot(
        vec![
            KuruOrder {
                user_id: 10,
                slot: 0,
                order_id: 1,
                price: 2_000_000,
                size: 50 * 100_000_000,
                is_buy: false,
                min_size_after_block: 0,
                maker_fee_pps: 0,
                sequence: 1,
            },
            KuruOrder {
                user_id: 42, // own resting ask behind level 1!
                slot: 1,
                order_id: 2,
                price: 2_010_000,
                size: 500 * 100_000_000,
                is_buy: false,
                min_size_after_block: 0,
                maker_fee_pps: 0,
                sequence: 2,
            },
        ],
        Vec::new(),
        0,
        0,
        10,
    )
    .unwrap();
    // Capacity reports only the 50 WMON ahead of own order (100 USDC)
    let cap = kuru.capacity(TOK_A, TOK_WMON, &QuoteContext::direct()).unwrap();
    assert_eq!(cap.max_output_raw, 50 * WAD_U128);
    assert!(
        kuru.quote(&QuoteRequest::new(TOK_A, TOK_WMON, 80_000_000, QuoteContext::direct()))
            .is_ok()
    );
    assert!(
        kuru.quote(&QuoteRequest::new(TOK_A, TOK_WMON, 200_000_000, QuoteContext::direct()))
            .is_err()
    );

    // 2. Hanji asks_truncated + maxBuyPrice truncation + remainder bound rejection
    let mut hanji = HanjiPool::new(
        [0xb2; 20],
        "hanji-edge",
        wmon,
        usdc,
        1_000_000_000_000_000,
        1_000,
        0,
        UpdateMode::EventsOnly,
    )
    .unwrap();
    hanji
        .set_book(
            vec![HanjiLevel { price: 2, shares: 10 }],
            vec![
                HanjiLevel { price: 3, shares: 5 },
                HanjiLevel {
                    price: HANJI_MAX_BUY_PRICE + 1,
                    shares: 100,
                },
            ],
            true,
            10,
        )
        .unwrap();
    // Level above HANJI_MAX_BUY_PRICE was truncated away, and asks_truncated cleared to false.
    assert_eq!(hanji.asks().len(), 1);
    // Buying with 30 Y-lots leaves 15 Y-lots unspent -> refund(15)*shares(5) = 75 > spent(15) -> rejected!
    assert!(
        hanji
            .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 30_000, QuoteContext::direct()))
            .is_err()
    );

    // 3. High-stretch Gyro E-CLP (lambda = 100) + boundary partial fill
    let t0 = TokenInfo::new(TOK_A, 18);
    let t1 = TokenInfo::new(TOK_B, 18);
    let c = std::f64::consts::FRAC_1_SQRT_2;
    let s = std::f64::consts::FRAC_1_SQRT_2;
    let tight = GyroEclpParams::new(0.99, 1.01, c, s, 100.0).unwrap();
    let gyro = BalancerV3Pool::new_gyro_eclp(
        [0xb3; 20],
        [0xb4; 20],
        "gyro-tight",
        t0,
        t1,
        tight,
        0.0001,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![1_000_000 * WAD_U128, 1_000_000 * WAD_U128], 10)
    .unwrap();
    assert_curve_matches_quote(
        &gyro,
        TOK_A,
        TOK_B,
        18,
        18,
        100 * WAD_U128,
        QuoteContext::direct(),
        1e-5,
        1e-4,
        1e-3,
    );
    let q_huge = gyro
        .quote(&QuoteRequest::new(
            TOK_A,
            TOK_B,
            10_000_000 * WAD_U128,
            QuoteContext::direct(),
        ))
        .unwrap();
    assert!(q_huge.partial_fill);
    assert!(q_huge.amount_out_raw <= 1_000_000 * WAD_U128);

    // 4. Heavily imbalanced CryptoSwap solve_y remains monotone and pole-free
    let imb = CryptoSwapPool::new(
        [0xb5; 20],
        "twocrypto-imbalanced",
        vec![usdc, wmon],
        400_000,
        145_000_000_000_000,
        3_000_000,
        30_000_000,
        230_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_state(vec![20_000_000_000, 900_000 * WAD_U128], vec![2 * WAD_U128], 10)
    .unwrap();
    // Swapping huge USDC into a heavily WMON-weighted pool moves K0 toward 1 without hitting pole!
    let q1 = imb
        .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 500_000_000_000, QuoteContext::direct()))
        .unwrap();
    let q2 = imb
        .quote(&QuoteRequest::new(TOK_A, TOK_WMON, 1_000_000_000_000, QuoteContext::direct()))
        .unwrap();
    assert!(q1.amount_out_raw > 0);
    assert!(q2.amount_out_raw > q1.amount_out_raw);

    // 5. WOOFi reserve cap and max_gamma rejections
    let mut woofi = WoofiPool::new([0xb6; 20], "woofi-cap", usdc, vec![wmon], UpdateMode::EventsOnly).unwrap();
    woofi
        .set_token_state(WoofiTokenState::quote_token(usdc, 500_000_000), 10) // only $500 USDC reserve
        .unwrap();
    woofi
        .set_token_state(
            WoofiTokenState {
                token: wmon,
                reserve: 10_000 * WAD_U128,
                fee_rate_1e5: 0,
                max_gamma_wad: 50_000_000_000_000_000, // 5%
                max_notional_swap_raw: 100_000_000_000,
                oracle_price_1e8: 200_000_000, // $2
                spread_wad: 0,
                coeff_wad: 100_000_000_000_000, // 1e-4 per $1 -> 5% at $500
                feasible: true,
            },
            10,
        )
        .unwrap();
    // 100 WMON ($200) succeeds; 1000 WMON ($2000) violates max_gamma & reserve cap
    assert!(
        woofi
            .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 100 * WAD_U128, QuoteContext::direct()))
            .is_ok()
    );
    assert!(
        woofi
            .quote(&QuoteRequest::new(TOK_WMON, TOK_A, 1_000 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );

    // 6. NadFun V2 rejects buys exceeding min_token_reserve and sells exceeding real quote reserve
    let vq = 30_000 * WAD_U128;
    let vt = 120_000 * WAD_U128;
    let k = U256::from_u128(vq).checked_mul(U256::from_u128(vt)).unwrap();
    let nad = NadFunV2Pool::new(
        [0xb7; 20],
        [0xb8; 20],
        "nad-cap",
        TokenInfo::new(TOK_C, 18),
        wmon,
        100,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_curve_state(
        NadFunCurveState {
            virtual_quote_reserve: vq,
            virtual_token_reserve: vt,
            k,
            min_token_reserve: 100_000 * WAD_U128, // only 20k tokens left to buy!
            initial_quote_reserve: 30_000 * WAD_U128, // 0 real quote reserve!
            initial_token_reserve: 120_000 * WAD_U128,
            graduated: false,
            creator_fee_bps: 0,
            pair: [0xb7; 20],
        },
        10,
    );
    assert!(
        nad.quote(&QuoteRequest::new(TOK_C, TOK_WMON, 100 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );
    assert!(
        nad.quote(&QuoteRequest::new(TOK_WMON, TOK_C, 100_000 * WAD_U128, QuoteContext::direct()))
            .is_err()
    );
}

// ── Protocol-Derived Regression Tests (VenueStore Staleness, Invalidation, Timing & ABIs) ────────

fn words_u128(values: &[u128]) -> Vec<u8> {
    values.iter().copied().flat_map(u256_word).collect()
}

fn blk_keyed(n: u8) -> BlockContext {
    BlockContext {
        block_number: u64::from(n),
        proposal_key: Some(ProposalKey([n; 32])),
        ..Default::default()
    }
}

fn seeded_store(pool: impl VenuePool + 'static) -> (VenueStore, PoolKey) {
    let key = pool.metadata().key;
    let mut store = VenueStore::default();
    store.register_pool(Box::new(pool)).unwrap();
    store.seed_canonical(&head_at(10, 10, None));
    (store, key)
}

#[test]
fn ancestor_rpc_poll_cannot_erase_newer_descendant_delta_after_gap() {
    let bal = BalancerV3Pool::new_weighted(
        [0xc1; 20],
        [0xc2; 20],
        "bal-ancestor-guard",
        vec![TokenInfo::new(TOK_A, 6), TokenInfo::new(TOK_B, 18)],
        vec![0.5, 0.5],
        0.0,
        UpdateMode::default(),
    )
    .unwrap()
    .with_balances(vec![1_000 * 1_000_000, 1_000 * WAD_U128], 10)
    .unwrap();
    let (mut store, key) = seeded_store(bal);
    let req = QuoteRequest::new(TOK_A, TOK_B, 1_000_000, QuoteContext::direct());

    // Block gap at 13 marks pool stale.
    store.apply_block(&head_at(13, 13, Some(12)), &[]);
    assert!(store.quote(key, &req).is_err());

    // Block 14 receives a Swap reducing token B reserve to 910.
    let swap = make_log(
        [0xc1; 20],
        vec![
            *TOPIC_BALV3_SWAP,
            encode_address_word([0xc2; 20]),
            encode_address_word(TOK_A),
            encode_address_word(TOK_B),
        ],
        words_u128(&[100 * 1_000_000, 90 * WAD_U128, 0, 0]),
    );
    assert_eq!(
        store
            .apply_block(&head_at(14, 14, Some(13)), &[swap])
            .updated_pools
            .len(),
        1
    );

    // Late RPC poll pinned to block 13 must NOT overwrite block 14's swap or clear staleness.
    let stale_poll = words_u128(&[32, 2, 1_000 * WAD_U128, 1_000 * WAD_U128]);
    let applied = store
        .apply_rpc_responses(
            key,
            &blk_keyed(13),
            &[(RPC_TAG_BALV3_LIVE_BALANCES, stale_poll)],
            2_000,
        )
        .unwrap();
    assert!(!applied, "older ancestor poll over newer swap must be ignored");
    assert!(store.quote(key, &req).is_err(), "pool must stay stale until block 14 poll");
    assert_eq!(
        store.get_as::<BalancerV3Pool>(key).unwrap().balances()[1],
        910 * WAD_U128
    );

    // An authoritative poll at active block 14 restores the pool cleanly.
    let fresh_poll = words_u128(&[32, 2, 1_100 * WAD_U128, 910 * WAD_U128]);
    assert!(
        store
            .apply_rpc_responses(
                key,
                &blk_keyed(14),
                &[(RPC_TAG_BALV3_LIVE_BALANCES, fresh_poll)],
                2_100,
            )
            .unwrap()
    );
    assert!(store.quote(key, &req).is_ok());
    assert_eq!(
        store.get_as::<BalancerV3Pool>(key).unwrap().balances()[1],
        910 * WAD_U128
    );
}

#[test]
fn partial_or_metadata_only_rpc_cannot_clear_post_gap_staleness() {
    // 1. MetricPool getImmutables() never refreshes bins or oracle price.
    let mut metric = MetricPool::new_legacy(
        [0xc3; 20],
        "metric-stale",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        10.0,
        UpdateMode::default(),
    )
    .unwrap();
    metric.set_bin_state(
        1 << 64,
        BTreeMap::from([(
            0,
            MetricBin {
                reserve0: 100_000_000,
                reserve1: 100_000_000,
                fee_bps: 1.0,
            },
        )]),
        10,
    );
    let (mut ms, mkey) = seeded_store(metric);
    let mq = QuoteRequest::new(TOK_A, TOK_B, 1_000_000, QuoteContext::direct());
    assert!(ms.quote(mkey, &mq).is_ok());
    ms.apply_block(&head_at(15, 15, Some(14)), &[]);
    assert!(ms.quote(mkey, &mq).is_err());
    let mut imm = words_u128(&[1, 2, 0, 0, 1, 1, 1, 1, 1, 1, 0, 10, 1, 1]);
    imm[64..96].copy_from_slice(&encode_address_word(TOK_A));
    imm[96..128].copy_from_slice(&encode_address_word(TOK_B));
    imm[320..352].copy_from_slice(&i256_word(-10));
    ms.apply_rpc_responses(mkey, &blk_keyed(15), &[(RPC_TAG_METRIC_IMMUTABLES, imm)], 1_000)
        .unwrap();
    assert!(ms.quote(mkey, &mq).is_err(), "immutables alone must not clear Metric staleness");

    // 2. HanjiPool getConfig() alone never certifies orderbook depth; full helper bids+asks does.
    let mut hanji = HanjiPool::new(
        [0xc4; 20],
        "hanji-stale",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        1,
        1,
        0,
        UpdateMode::default(),
    )
    .unwrap();
    hanji
        .set_book(
            vec![HanjiLevel {
                price: 2,
                shares: 100,
            }],
            vec![],
            false,
            10,
        )
        .unwrap();
    let (mut hs, hkey) = seeded_store(hanji);
    let hq = QuoteRequest::new(TOK_A, TOK_B, 10, QuoteContext::direct());
    assert!(hs.quote(hkey, &hq).is_ok());
    hs.apply_block(&head_at(15, 15, Some(14)), &[]);
    assert!(hs.quote(hkey, &hq).is_err());
    let mut config = words_u128(&[1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
    config[64..96].copy_from_slice(&encode_address_word(TOK_A));
    config[96..128].copy_from_slice(&encode_address_word(TOK_B));
    hs.apply_rpc_responses(hkey, &blk_keyed(15), &[(RPC_TAG_HANJI_CONFIG, config)], 1_000)
        .unwrap();
    assert!(hs.quote(hkey, &hq).is_err(), "config alone must not clear Hanji staleness");

    // 3. ConcentratedLiquidityPool slot0()+liquidity() alone cannot certify unobserved tick ranges,
    //    while VenueStore::update_pool_snapshot restores a full tick-lens snapshot cleanly.
    use carlo_venues::models::concentrated::{RPC_TAG_LIQUIDITY, RPC_TAG_SLOT0};
    let make_v3 = || {
        ConcentratedLiquidityPool::new_v3(
            [0xc5; 20],
            "v3-stale",
            TokenInfo::new(TOK_A, 6),
            TokenInfo::new(TOK_B, 6),
            3000,
            1,
            UpdateMode::default(),
        )
        .with_state(U256::Q96, 0, 1_000_000_000, 10)
    };
    let (mut vs, vkey) = seeded_store(make_v3().with_ticks([(-600, 1_000_000_000), (600, -1_000_000_000)]));
    let vq = QuoteRequest::new(TOK_B, TOK_A, 10_000_000, QuoteContext::direct());
    assert_eq!(vs.quote(vkey, &vq).unwrap().consumed_in_raw, 10_000_000);
    vs.apply_block(&head_at(15, 15, Some(14)), &[]);
    assert!(vs.quote(vkey, &vq).is_err());
    let mut slot0 = words_u128(&[0, 0, 0, 1, 1, 0, 1]);
    slot0[..32].copy_from_slice(&U256::Q96.to_be_bytes());
    vs.apply_rpc_responses(
        vkey,
        &blk_keyed(15),
        &[
            (RPC_TAG_SLOT0, slot0),
            (RPC_TAG_LIQUIDITY, words_u128(&[1_000_000_000])),
        ],
        1_000,
    )
    .unwrap();
    assert!(
        vs.quote(vkey, &vq).is_err(),
        "slot0+liquidity alone must not certify unobserved post-gap tick ranges"
    );

    // Replacing via authoritative tick-lens snapshot clears staleness with the narrower bounds.
    let refreshed = make_v3()
        .with_ticks([(-60, 1_000_000_000), (60, -1_000_000_000)]);
    let expected_cap = refreshed.quote(&vq).unwrap().consumed_in_raw;
    assert!(expected_cap < 10_000_000);
    assert!(
        vs.update_pool_snapshot(vkey, Box::new(refreshed), &blk_keyed(15), 1_500)
            .unwrap()
    );
    assert_eq!(vs.quote(vkey, &vq).unwrap().consumed_in_raw, expected_cap);
}

#[test]
fn definite_rpc_and_log_invalidations_withdraw_published_quotes_immediately() {
    // 1. V4Conversion nonzero feePerPeriod invalidates both VenueStore and VenueSnapshotReader.
    let conv = V4ConversionPool::new(
        [0xc6; 20],
        [0xc7; 32],
        "v4-conv-inv",
        TokenInfo::new(TOK_A, 18),
        TokenInfo::new(TOK_B, 18),
        UpdateMode::rpc_every_blocks(1),
    )
    .unwrap()
    .with_multiplier(WAD_U128, 10);
    let (mut cs, ckey) = seeded_store(conv);
    let cr = cs.snapshot_reader();
    let creq = QuoteRequest::new(TOK_A, TOK_B, 1_000, QuoteContext::direct());
    assert_eq!(cs.quote(ckey, &creq).unwrap().amount_out_raw, 1_000);
    cs.apply_block(&head_at(11, 11, Some(10)), &[]);
    assert!(
        cs.apply_rpc_responses(
            ckey,
            &blk_keyed(11),
            &[
                (RPC_TAG_V4_CONV_MULTIPLIER, words_u128(&[WAD_U128, 0, 0])),
                (RPC_TAG_V4_CONV_FEE_PER_PERIOD, words_u128(&[1])),
                (RPC_TAG_V4_CONV_PREVIEW_REDEEM, words_u128(&[WAD_U128])),
            ],
            1_000,
        )
        .is_err()
    );
    assert!(cs.quote(ckey, &creq).is_err());
    assert!(cr.load().quote(ckey, &creq).is_err());

    // 2. NadFun CurveGraduate log withdraws bonding curve immediately across store & reader.
    let nad = NadFunV2Pool::new(
        [0xc8; 20],
        [0xc9; 20],
        "nad-grad-inv",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        100,
        UpdateMode::default(),
    )
    .unwrap()
    .with_curve_state(
        NadFunCurveState {
            virtual_quote_reserve: 1_000_000_000,
            virtual_token_reserve: 1_000_000_000,
            k: U256::from_u128(WAD_U128),
            min_token_reserve: 100_000_000,
            initial_quote_reserve: 500_000_000,
            initial_token_reserve: 2_000_000_000,
            graduated: false,
            creator_fee_bps: 0,
            pair: [0xc8; 20],
        },
        10,
    );
    let (mut ns, nkey) = seeded_store(nad);
    let nr = ns.snapshot_reader();
    let nreq = QuoteRequest::new(TOK_B, TOK_A, 1_000_000, QuoteContext::direct());
    assert!(ns.quote(nkey, &nreq).is_ok());
    let grad_log = make_log(
        [0xc9; 20],
        vec![
            *TOPIC_NADFUN_GRADUATE,
            encode_address_word(TOK_A),
            encode_address_word([0xc8; 20]),
        ],
        vec![],
    );
    let out = ns.apply_block(&head_at(11, 11, Some(10)), &[grad_log]);
    assert!(!out.rpc_refresh_needed.is_empty());
    assert!(ns.quote(nkey, &nreq).is_err());
    assert!(nr.load().quote(nkey, &nreq).is_err());
}

#[test]
fn kuru_l2_rpc_verifies_without_losing_self_trade_or_doubling_passive_bands() {
    let params = KuruMarketParams {
        price_precision: 1_000_000,
        size_precision: 1_000_000,
        base_size_multiplier: 1,
        tick_size: 1_000,
        passive_spread_ticks: 10,
        min_quote_notional: 1_000_000,
        max_quote_notional: 1_000_000_000_000,
        taker_fee_cap_pps: 5_000,
        maker_fee_cap_pps: 0,
    };
    let l2_single_ask = words_u128(&[128, 160, 192, 256, 0, 0, 1, 2_000_000, 1, 100_000_000]);

    // 1. Matching L2 poll preserves own-order self-trade protection.
    let mut own = KuruV2Pool::new(
        [0xca; 20],
        "kuru-st",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        params,
        UpdateMode::default(),
    )
    .unwrap()
    .with_fee_state(KuruFeeState {
        account_id: 41,
        ..Default::default()
    });
    own.set_snapshot(
        vec![KuruOrder {
            user_id: 41,
            slot: 1,
            order_id: 80,
            price: 2_000_000,
            size: 100_000_000,
            is_buy: false,
            min_size_after_block: 0,
            maker_fee_pps: 0,
            sequence: 1,
        }],
        vec![],
        0,
        0,
        10,
    )
    .unwrap();
    let buy = QuoteRequest::new(TOK_B, TOK_A, 50_000_000, QuoteContext::direct());
    assert!(own.quote(&buy).is_err());
    assert!(
        !own.apply_rpc_responses(&[(RPC_TAG_KURU_L2_BOOK, l2_single_ask.clone())], &blk_keyed(11))
            .unwrap()
    );
    assert!(own.quote(&buy).is_err(), "matching L2 poll must preserve self-trade guard");

    // 2. Passive band is never duplicated when PassiveBandUpdated follows an L2 poll.
    let mut passive = KuruV2Pool::new(
        [0xcb; 20],
        "kuru-passive",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        params,
        UpdateMode::default(),
    )
    .unwrap();
    passive
        .set_snapshot(
            vec![],
            vec![KuruPassiveBand {
                low_price: 1_990_000,
                base_at_high: 100_000_000,
                quote_at_low: 0,
                total_shares: 100_000_000,
            }],
            0,
            0,
            10,
        )
        .unwrap();
    let (mut store, key) = seeded_store(passive);
    let reader = store.snapshot_reader();
    store.apply_block(&head_at(11, 11, Some(10)), &[]);
    store
        .apply_rpc_responses(key, &blk_keyed(11), &[(RPC_TAG_KURU_L2_BOOK, l2_single_ask)], 1_000)
        .unwrap();
    let band_ev = make_log(
        [0xcb; 20],
        vec![*TOPIC_KURU_PASSIVE_BAND_UPDATED, u256_word(1_990_000)],
        words_u128(&[100_000_000, 50_000_000, 125_000_000]),
    );
    store.apply_block(&head_at(12, 12, Some(11)), &[band_ev]);
    assert_eq!(
        store
            .capacity(key, TOK_B, TOK_A, &QuoteContext::direct())
            .unwrap()
            .max_output_raw,
        100_000_000
    );

    // 3. Divergent L2 response fails closed across both store and snapshot reader.
    let l2_divergent = words_u128(&[128, 160, 192, 256, 0, 0, 1, 2_000_000, 1, 50_000_000]);
    assert!(
        store
            .apply_rpc_responses(key, &blk_keyed(12), &[(RPC_TAG_KURU_L2_BOOK, l2_divergent)], 1_500)
            .is_err()
    );
    assert!(store.quote(key, &buy).is_err());
    assert!(reader.load().quote(key, &buy).is_err());
}

#[test]
fn pendle_and_kuru_evaluate_expiry_against_active_branch_timestamp() {
    // 1. Pendle disables PT buys on an idle empty block reaching maturity across store & reader.
    let now = 1_700_000_000u64;
    let expiry = now + 86_400;
    let pendle = PendleMarketPool::new(
        [0xcc; 20],
        [0xcd; 20],
        [0xce; 20],
        "pendle-ts",
        TokenInfo::new(TOK_C, 18),
        TokenInfo::new(TOK_A, 18),
        UpdateMode::default(),
    )
    .unwrap()
    .with_state(
        PendleMarketState {
            total_pt: 1_000_000 * WAD_U128,
            total_sy: 1_000_000 * WAD_U128,
            total_lp: 1_000_000 * WAD_U128,
            scalar_root_wad: 50 * WAD_U128,
            initial_anchor_wad: 1_050_000_000_000_000_000,
            ln_fee_rate_root_wad: 2_000_000_000_000_000,
            last_ln_implied_rate_wad: WAD_U128 / 10,
            expiry,
            sy_index_wad: WAD_U128,
            expired: false,
        },
        now,
        10,
    );
    let (mut ps, pkey) = seeded_store(pendle);
    let pr = ps.snapshot_reader();
    let buy_pt = QuoteRequest::new(TOK_A, TOK_C, 100 * WAD_U128, QuoteContext::direct());
    assert!(ps.quote(pkey, &buy_pt).is_ok());
    let mut h11 = head_at(11, 11, Some(10));
    h11.timestamp = Some(expiry);
    ps.apply_block(&h11, &[]);
    assert!(ps.quote(pkey, &buy_pt).is_err());
    assert!(pr.load().quote(pkey, &buy_pt).is_err());

    // 2. Kuru referral fee discount expires on an idle block passing referral_expiry.
    let params = KuruMarketParams {
        price_precision: 1_000_000,
        size_precision: 1_000_000,
        base_size_multiplier: 1,
        tick_size: 1_000,
        passive_spread_ticks: 10,
        min_quote_notional: 1_000_000,
        max_quote_notional: 1_000_000_000_000,
        taker_fee_cap_pps: 5_000, // 5 bps
        maker_fee_cap_pps: 0,
    };
    let mut kuru = KuruV2Pool::new(
        [0xcf; 20],
        "kuru-ref-ts",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        params,
        UpdateMode::default(),
    )
    .unwrap()
    .with_fee_state(KuruFeeState {
        account_id: 99,
        referral_active: true,
        referral_taker_pps: 0,
        referral_expiry: 1_000,
        ..Default::default()
    });
    kuru.set_snapshot(
        vec![KuruOrder {
            user_id: 41,
            slot: 1,
            order_id: 80,
            price: 2_000_000,
            size: 100_000_000,
            is_buy: false,
            min_size_after_block: 0,
            maker_fee_pps: 0,
            sequence: 1,
        }],
        vec![],
        0,
        0,
        10,
    )
    .unwrap();
    let (mut ks, kkey) = seeded_store(kuru);
    let kr = ks.snapshot_reader();
    let q = QuoteRequest::new(TOK_B, TOK_A, 50_000_000, QuoteContext::direct());
    let mut k11 = head_at(11, 11, Some(10));
    k11.timestamp = Some(999);
    ks.apply_block(&k11, &[]);
    assert_eq!(ks.quote(kkey, &q).unwrap().fee_bps, 0.0);
    assert_eq!(kr.load().quote(kkey, &q).unwrap().fee_bps, 0.0);
    let mut k12 = head_at(12, 12, Some(11));
    k12.timestamp = Some(1_001);
    ks.apply_block(&k12, &[]);
    assert_eq!(ks.quote(kkey, &q).unwrap().fee_bps, 5.0);
    assert_eq!(kr.load().quote(kkey, &q).unwrap().fee_bps, 5.0);
}

#[test]
fn balancer_v3_live_balances_unscale_and_indexed_liquidity_events_ignore_fees() {
    use carlo_venues::math::event_topic;
    let mut pool = BalancerV3Pool::new_weighted(
        [0xd1; 20],
        [0xd2; 20],
        "bal-mixed",
        vec![TokenInfo::new(TOK_A, 6), TokenInfo::new(TOK_B, 18)],
        vec![0.5, 0.5],
        0.0,
        UpdateMode::default(),
    )
    .unwrap()
    .with_balances(vec![1_000 * 1_000_000, 1_000 * WAD_U128], 10)
    .unwrap();

    let req = QuoteRequest::new(TOK_A, TOK_B, 100 * 1_000_000, QuoteContext::direct());
    let before = pool.quote(&req).unwrap().amount_out_raw;
    assert!(before > 90 * WAD_U128);

    // getCurrentLiveBalances returns 18-decimal rate-scaled balances for both 6-dec and 18-dec tokens.
    pool.apply_rpc_responses(
        &[(
            RPC_TAG_BALV3_LIVE_BALANCES,
            words_u128(&[32, 2, 1_000 * WAD_U128, 1_000 * WAD_U128]),
        )],
        &blk_keyed(11),
    )
    .unwrap();
    assert_eq!(pool.balances(), &[1_000 * 1_000_000, 1_000 * WAD_U128]);
    assert_eq!(pool.quote(&req).unwrap().amount_out_raw, before);

    // Independently derived IVaultEvents LiquidityAdded/Removed topics with indexed `kind` and
    // distinct nonzero swapFeeAmountsRaw arrays.
    let add_topic =
        event_topic("LiquidityAdded(address,address,uint8,uint256,uint256[],uint256[])");
    let rem_topic =
        event_topic("LiquidityRemoved(address,address,uint8,uint256,uint256[],uint256[])");
    let add_ev = make_log(
        [0xd1; 20],
        vec![
            add_topic,
            encode_address_word([0xd2; 20]),
            encode_address_word([0xd3; 20]),
            u256_word(1), // indexed kind
        ],
        words_u128(&[
            1_100 * WAD_U128,
            96,
            192,
            2,
            100 * 1_000_000,
            100 * WAD_U128,
            2,
            7 * 1_000_000,
            7 * WAD_U128,
        ]),
    );
    assert!(matches!(
        pool.apply_log(&add_ev, &blk_keyed(12)),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool.balances(), &[1_100 * 1_000_000, 1_100 * WAD_U128]);

    let rem_ev = make_log(
        [0xd1; 20],
        vec![
            rem_topic,
            encode_address_word([0xd2; 20]),
            encode_address_word([0xd3; 20]),
            u256_word(2), // indexed kind
        ],
        words_u128(&[
            1_050 * WAD_U128,
            96,
            192,
            2,
            50 * 1_000_000,
            50 * WAD_U128,
            2,
            3 * 1_000_000,
            3 * WAD_U128,
        ]),
    );
    assert!(matches!(
        pool.apply_log(&rem_ev, &blk_keyed(13)),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool.balances(), &[1_050 * 1_000_000, 1_050 * WAD_U128]);
}

#[test]
fn cryptoswap_ng_twocrypto_and_tricrypto_events_update_balances_and_price_scales() {
    use carlo_venues::math::event_topic;
    let ng_topic =
        event_topic("TokenExchange(address,uint256,uint256,uint256,uint256,uint256,uint256)");

    // 1. TwoCrypto-NG 7-arg TokenExchange updates balances + price_scale through VenueStore filter.
    let two = CryptoSwapPool::new(
        [0xd4; 20],
        "twocrypto-ng",
        vec![TokenInfo::new(TOK_A, 18), TokenInfo::new(TOK_B, 18)],
        400_000,
        145_000_000_000_000,
        3_000_000,
        30_000_000,
        230_000_000_000_000,
        UpdateMode::default(),
    )
    .unwrap()
    .with_state(
        vec![1_000_000 * WAD_U128, 1_000_000 * WAD_U128],
        vec![WAD_U128],
        10,
    )
    .unwrap();
    let (mut store, key) = seeded_store(two);
    let two_ev = make_log(
        [0xd4; 20],
        vec![ng_topic, encode_address_word([0xd5; 20])],
        words_u128(&[
            0,
            100 * WAD_U128,
            1,
            99 * WAD_U128,
            3 * WAD_U128 / 100,
            1_050_000_000_000_000_000,
        ]),
    );
    let out = store.apply_block(&head_at(11, 11, Some(10)), &[two_ev]);
    assert_eq!(out.updated_pools.len(), 1);
    let two_after = store.get_as::<CryptoSwapPool>(key).unwrap();
    assert_eq!(two_after.balances()[0], 1_000_100 * WAD_U128);
    assert_eq!(two_after.balances()[1], 999_901 * WAD_U128);
    assert_eq!(two_after.price_scales_wad(), &[1_050_000_000_000_000_000]);

    // 2. TriCrypto-NG unpacks 2 x 128-bit prices (`ps0` in low 128 bits, `ps1` in high 128 bits).
    let mut tri = CryptoSwapPool::new(
        [0xd6; 20],
        "tricrypto-ng",
        vec![
            TokenInfo::new(TOK_A, 18),
            TokenInfo::new(TOK_B, 18),
            TokenInfo::new(TOK_C, 18),
        ],
        2_000_000,
        145_000_000_000_000,
        3_000_000,
        30_000_000,
        230_000_000_000_000,
        UpdateMode::default(),
    )
    .unwrap()
    .with_state(
        vec![1_000_000 * WAD_U128, 500_000 * WAD_U128, 250_000 * WAD_U128],
        vec![2 * WAD_U128, 4 * WAD_U128],
        10,
    )
    .unwrap();
    let ps0 = 2_100_000_000_000_000_000u128;
    let ps1 = 4_200_000_000_000_000_000u128;
    let mut packed_word = [0u8; 32];
    packed_word[0..16].copy_from_slice(&ps1.to_be_bytes());
    packed_word[16..32].copy_from_slice(&ps0.to_be_bytes());
    let mut tri_data = words_u128(&[0, 50 * WAD_U128, 2, 12 * WAD_U128, WAD_U128 / 100]);
    tri_data.extend_from_slice(&packed_word);
    let tri_ev = make_log([0xd6; 20], vec![ng_topic, encode_address_word([0xd7; 20])], tri_data);
    assert!(matches!(
        tri.apply_log(&tri_ev, &blk_keyed(11)),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(tri.price_scales_wad(), &[ps0, ps1]);
}

#[test]
fn woofi_oracle_state_selector_swap_fee_accounting_and_cross_base_spread() {
    use carlo_venues::math::fn_selector;
    let q = TokenInfo::new(TOK_A, 6);
    let mut pool = WoofiPool::new(
        [0xd8; 20],
        "woo-protocol",
        q,
        vec![TokenInfo::new(TOK_B, 6), TokenInfo::new(TOK_C, 6)],
        UpdateMode::default(),
    )
    .unwrap()
    .with_oracle([0xd9; 20]);
    pool.set_token_state(WoofiTokenState::quote_token(q, 100_000_000_000), 10)
        .unwrap();
    for tok in [TOK_B, TOK_C] {
        pool.set_token_state(
            WoofiTokenState {
                token: TokenInfo::new(tok, 6),
                reserve: 100_000_000_000,
                fee_rate_1e5: 0,
                max_gamma_wad: WAD_U128 / 2,
                max_notional_swap_raw: 90_000_000_000,
                oracle_price_1e8: 100_000_000,
                spread_wad: 10_000_000_000_000_000, // 1%
                coeff_wad: 0,
                feasible: true,
            },
            10,
        )
        .unwrap();
    }

    // 1. Oracle poll uses `state(address)`, matching WooPPV2 execution path.
    let specs = pool.rpc_poll_specs();
    let oracle_spec = specs
        .iter()
        .find(|s| s.tag == RPC_TAG_WOOFI_ORACLE_STATE_BASE + 1)
        .unwrap();
    assert_eq!(oracle_spec.calldata[..4], fn_selector("state(address)"));

    // 2. Cross-base splits `max(s1, s2) / 2` across each leg: 100 * 0.995 * 0.995 = 99.0025.
    let cross_q = pool
        .quote(&QuoteRequest::new(TOK_B, TOK_C, 100_000_000, QuoteContext::direct()))
        .unwrap();
    assert_eq!(cross_q.amount_out_raw, 99_002_500);
    let cross_c = pool.curve(TOK_B, TOK_C, &QuoteContext::direct()).unwrap();
    assert!((cross_c.r0 - 0.990025).abs() < 1e-9);

    // 3. WooSwap debits quote-denominated swapFee from quote reserve cleanly (coeff == 0).
    let ev = make_log(
        [0xd8; 20],
        vec![
            *TOPIC_WOO_SWAP,
            encode_address_word(TOK_A),
            encode_address_word(TOK_B),
            encode_address_word([2; 20]),
        ],
        words_u128(&[100_000_000, 98_010_000, 1, 1, 100_000_000, 1_000_000]),
    );
    assert!(matches!(
        pool.apply_log(&ev, &blk_keyed(11)),
        VenueDeltaOutcome::Updated { .. }
    ));
    assert_eq!(pool.token_states()[0].reserve, 100_099_000_000);
}

#[test]
fn crystal_native_lst_and_lfj_capacity_and_partial_fill_precision() {
    // 1. Crystal partial buy deducts taker fee from quote input and grosses up consumed quote.
    let mut crystal = CrystalPool::new(
        [0xda; 20],
        [0xdb; 20],
        "crystal-partial-buy",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        10.0, // 10 bps = 1_000 ppm
        UpdateMode::default(),
    );
    crystal.replace_book([], [(WAD_U128, 999_000_000)], 10);
    let cq = crystal
        .quote(&QuoteRequest::new(TOK_B, TOK_A, 2_000_000_000, QuoteContext::direct()))
        .unwrap();
    assert!(cq.partial_fill);
    assert_eq!((cq.consumed_in_raw, cq.amount_out_raw), (1_000_000_000, 999_000_000));
    let ccap = crystal
        .capacity(TOK_B, TOK_A, &QuoteContext::direct())
        .unwrap();
    assert_eq!((ccap.max_input_raw, ccap.max_output_raw), (1_000_000_000, 999_000_000));

    // 2. NativeLstMintPool capacity includes mint_fee_ppm and matches exact quote at max_deposit.
    let lst = NativeLstMintPool::new(
        [0xdc; 20],
        "lst-fee-cap",
        TokenInfo::new(TOK_A, 18),
        TokenInfo::new(TOK_B, 18),
        NativeLstCallKind::Receive,
        UpdateMode::default(),
    )
    .unwrap()
    .with_shares_per_wad(WAD_U128, 10)
    .with_mint_fee_ppm(10_000) // 1%
    .with_max_deposit_raw(100 * WAD_U128);
    let lcap = lst.capacity(TOK_A, TOK_B, &QuoteContext::direct()).unwrap();
    let lq = lst
        .quote(&QuoteRequest::new(TOK_A, TOK_B, lcap.max_input_raw, QuoteContext::direct()))
        .unwrap();
    assert_eq!(lcap.max_output_raw, lq.amount_out_raw);
    assert_eq!(lcap.max_output_raw, 99 * WAD_U128);

    // 3. LfjPoePool partial fill output never exceeds actually consumed input * rate.
    let mut lfj = LfjPoePool::new(
        [0xdd; 20],
        "lfj-partial",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        UpdateMode::default(),
    )
    .unwrap()
    .with_reject_partial_fills(false);
    lfj.set_oracle_state(
        250 * WAD_U128,
        1_000_000,
        375,
        vec![LfjPoeTranche {
            spread_bps: 0.0,
            max_input_raw: 1_000_000,
        }],
        vec![],
        10,
    );
    let lfj_q = lfj
        .quote(&QuoteRequest::new(TOK_A, TOK_B, 10, QuoteContext::direct()))
        .unwrap();
    assert_eq!((lfj_q.consumed_in_raw, lfj_q.amount_out_raw), (1, 250));
    let lfj_cap = lfj.capacity(TOK_A, TOK_B, &QuoteContext::direct()).unwrap();
    assert_eq!((lfj_cap.max_input_raw, lfj_cap.max_output_raw), (1, 250));
}

#[test]
fn pendle_capacity_is_executable_at_non_integer_indices() {
    for decimals in [6u8, 8, 18] {
        let unit = 10_u128.pow(u32::from(decimals));
        for idx in 1..=100 {
            let market = [0x70; 20];
            let sy = [0x71; 20];
            let router = [0x72; 20];
            let pt = TokenInfo::new(TOK_C, decimals);
            let underlying = TokenInfo::new(TOK_A, decimals);
            let now = 1_700_000_000u64;
            let expiry = now + 180 * 86_400; // ~0.493 years to expiry

            let pool = PendleMarketPool::new(
                market,
                sy,
                router,
                "pendle-pt",
                pt,
                underlying,
                UpdateMode::default(),
            )
            .unwrap()
            .with_state(
                PendleMarketState {
                    total_pt: 1_000_000 * unit,
                    total_sy: 1_000_000 * unit,
                    total_lp: 1_000_000 * unit,
                    scalar_root_wad: 50 * WAD_U128,
                    initial_anchor_wad: 1_050_000_000_000_000_000,
                    ln_fee_rate_root_wad: 2_000_000_000_000_000, // ~20 bps/yr
                    last_ln_implied_rate_wad: 100_000_000_000_000_000, // 10% APY
                    expiry,
                    sy_index_wad: WAD_U128 + idx * 1_000_000_000_000_000,
                    expired: false,
                },
                now,
                10,
            );

            let ctx = QuoteContext::direct();

            for (a, b) in [(TOK_C, TOK_A), (TOK_A, TOK_C)] {
                let cap = pool
                    .capacity(a, b, &ctx)
                    .unwrap_or_else(|e| panic!("i={idx} selling={} capacity {e}", a == TOK_C));
                if a == TOK_A {
                    assert!(
                        pool.quote(&QuoteRequest::new(a, b, cap.max_input_raw + 1, ctx))
                            .is_err()
                    );
                }
                let q = pool.quote(&QuoteRequest::new(a, b, cap.max_input_raw, ctx));
                assert!(
                    q.is_ok(),
                    "i={idx} selling={} raw_in={} error={:?}",
                    a == TOK_C,
                    cap.max_input_raw,
                    q.err()
                );
            }
        }
    }
}
