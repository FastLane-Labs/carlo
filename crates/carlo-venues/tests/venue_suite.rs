use anyhow::Result;
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::taker::moose_modeled_output_human;
use carlo_core::wire::{
    DefenseConfig, SLOT_CATEGORY_CAP, SLOT_PAIR_ENABLED, SLOT_TOKEN_CAP, Word, encode_price_usd,
};
use carlo_venues::math::{Q96_U128, U256, WAD_U128, tick_to_sqrt_price_x96};
use carlo_venues::models::concentrated::{
    RPC_TAG_LIQUIDITY, RPC_TAG_SLOT0, TOPIC_V3_BURN, TOPIC_V3_MINT, TOPIC_V3_SWAP,
    TOPIC_V4_MODIFY_LIQUIDITY, TOPIC_V4_SWAP,
};
use carlo_venues::models::prop_amm::RPC_TAG_GET_POOL_DATA;
use carlo_venues::models::stableswap::{
    RPC_TAG_AMP, RPC_TAG_BALANCE_BASE, TOPIC_CURVE_TOKEN_EXCHANGE,
};
use carlo_venues::models::v2::{RPC_TAG_GET_RESERVES, TOPIC_V2_SYNC};
use carlo_venues::models::weighted::{
    RPC_TAG_GET_POOL_TOKENS, TOPIC_BALANCER_BALANCE_CHANGED, TOPIC_BALANCER_SWAP,
};
use carlo_venues::*;
use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const TOK_USDC: [u8; 20] = [0x01; 20];
const TOK_WMON: [u8; 20] = [0x02; 20];
const TOK_USDT: [u8; 20] = [0x03; 20];
const TOK_DAI: [u8; 20] = [0x04; 20];

fn u256_word(v: u128) -> [u8; 32] {
    U256::from_u128(v).to_be_bytes()
}

fn i256_word(v: i128) -> [u8; 32] {
    let mut out = if v < 0 { [0xff; 32] } else { [0x00; 32] };
    out[16..32].copy_from_slice(&v.to_be_bytes());
    out
}

fn addr_word(a: [u8; 20]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..32].copy_from_slice(&a);
    out
}

fn head_at(num: u64, hash_byte: u8, parent_byte: Option<u8>) -> ChainBlockHead {
    let mut head = ChainBlockHead::new(
        num,
        [hash_byte; 32],
        parent_byte.map(|b| [b; 32]),
        50_000_000_000,
    );
    head.proposal_id = Some([hash_byte; 32]);
    head
}

/// Checks analytical `(r0, r1, r2)` against smooth high-precision numerical derivatives of `quote()`.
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

    // Average rates A(x) = y(x)/x = r0 + (r1/2)*x + (r2/6)*x^2 + O(x^3)
    let a1 = y1 / h;
    let a2 = y2 / (2.0 * h);
    let a3 = y3 / (3.0 * h);
    // Exact Lagrange quadratic on (h, a1), (2h, a2), (3h, a3):
    // c2 = (a3 - 2*a2 + a1) / (2*h^2) = r2 / 6
    // c1 = (a2 - a1) / h - 3*h*c2     = r1 / 2
    // c0 = a1 - c1*h - c2*h^2         = r0
    let c2 = (a3 - 2.0 * a2 + a1) / (2.0 * h * h);
    let c1 = (a2 - a1) / h - 3.0 * h * c2;
    let c0 = a1 - c1 * h - c2 * h * h;
    let est_r0 = c0;
    let est_r1 = 2.0 * c1;
    let est_r2 = 6.0 * c2;

    let rel_r0 = (curve.r0 - est_r0).abs() / curve.r0.abs().max(1e-12);
    assert!(
        rel_r0 <= tol_r0,
        "r0 mismatch: analytical={} numerical={} rel={rel_r0}",
        curve.r0,
        est_r0
    );
    if curve.r1.abs() > 1e-12 {
        let rel_r1 = (curve.r1 - est_r1).abs() / curve.r1.abs();
        assert!(
            rel_r1 <= tol_r1,
            "r1 mismatch: analytical={} numerical={} rel={rel_r1}",
            curve.r1,
            est_r1
        );
    }
    if curve.r2.abs() > 1e-12 && tol_r2.is_finite() {
        let rel_r2 = (curve.r2 - est_r2).abs() / curve.r2.abs();
        assert!(
            rel_r2 <= tol_r2,
            "r2 mismatch: analytical={} numerical={} rel={rel_r2}",
            curve.r2,
            est_r2
        );
    }
}

#[test]
fn u256_and_tick_math_exactness() {
    let a = U256::from_u128(100_000_000_000_000_000_000_000u128);
    let b = U256::from_u128(997_000u128);
    let d = U256::from_u128(1_000_000u128);
    let q = a.mul_div(b, d).unwrap();
    assert_eq!(q.to_u128_checked(), Some(99_700_000_000_000_000_000_000u128));

    let ceil = U256::from_u64(10).mul_div_ceil(U256::from_u64(1), U256::from_u64(3)).unwrap();
    assert_eq!(ceil.to_u128_checked(), Some(4));
    assert_eq!(U256::from_u128(1_000_000_000_000u128).isqrt().to_u128_checked(), Some(1_000_000));

    let sp0 = tick_to_sqrt_price_x96(0).unwrap();
    assert_eq!(sp0.to_u128_checked(), Some(Q96_U128));
    // Tick 6932 => 1.0001^6932 ≈ 2.0 => sqrt ≈ 1.41421
    let sp_pos = tick_to_sqrt_price_x96(6932).unwrap();
    let ratio = sp_pos.to_f64() / (Q96_U128 as f64);
    assert!((ratio * ratio - 2.0).abs() < 1e-3);
    assert!(tick_to_sqrt_price_x96(carlo_venues::math::MIN_TICK).is_some());
    assert!(tick_to_sqrt_price_x96(carlo_venues::math::MAX_TICK).is_some());
    assert!(tick_to_sqrt_price_x96(carlo_venues::math::MAX_TICK + 1).is_none());
}

#[test]
fn v2_exact_quote_monotone_fit_sync_and_rpc() {
    let addr = [0x11; 20];
    let mut pool = ConstantProductV2Pool::new(
        addr,
        "v2-usdc-wmon",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_WMON, 18),
        3000, // 30 bps
        UpdateMode::default(),
    )
    .with_reserves(1_000_000_000_000u128, 20_000_000u128 * WAD_U128, 100);
    // 1,000,000 USDC vs 20,000,000 WMON -> spot ≈ 20 * 0.997 = 19.94 WMON / USDC

    let ctx = QuoteContext::direct();
    let q = pool
        .quote(&QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, ctx))
        .unwrap(); // 1,000 USDC
    // Exact V2 formula: 1000 * 0.997 * 20_000_000 / (1_000_000 + 997) ≈ 19_920.139... WMON
    let out_human = (q.amount_out_raw as f64) / 1e18;
    assert!((out_human - 19_920.139_661).abs() < 1e-2, "out_human={out_human}");

    let gamma = 0.997;
    for (input, output, reserve, reserve_h, other_h, out_scale) in [
        (TOK_USDC, TOK_WMON, 1_000_000_000_000u128, 1e6, 20e6, 1e18),
        (TOK_WMON, TOK_USDC, 20_000_000 * WAD_U128, 20e6, 1e6, 1e6),
    ] {
        let c = pool.curve(input, output, &ctx).unwrap();
        let spot = gamma * other_h / reserve_h;
        assert!((c.r0 / spot - 1.).abs() < 1e-12);
        assert!((c.r1 / (-2. * spot * gamma / reserve_h) - 1.).abs() < 1e-12);
        assert!(c.r1 + c.r2 * c.max_input_human <= 0.);
        assert_eq!(c.max_input_raw, reserve / 3);
        assert_eq!(
            pool.capacity(input, output, &ctx).unwrap().max_input_raw,
            reserve
        );
        for raw in [
            reserve / 100,
            reserve / 20,
            reserve / 10,
            reserve * 2 / 9,
            reserve / 3,
        ] {
            let q = pool
                .quote(&QuoteRequest::new(input, output, raw, ctx))
                .unwrap();
            let x = raw as f64 / reserve as f64 * reserve_h;
            let t = gamma * x / reserve_h;
            let error = c.output_approx_human(x) * out_scale / q.amount_out_raw as f64 - 1.;
            let rounding = 1. / q.amount_out_raw as f64 + 1e-14;
            assert!(
                (-1. / 243. - rounding..=rounding).contains(&error),
                "{x}: {error}"
            );
            assert!((error - t * t * (t - gamma / 3.) / (1. + gamma / 3.)).abs() <= rounding);
            if raw == c.max_input_raw {
                assert_eq!(q.amount_out_raw, c.max_output_raw);
            }
        }
    }

    // Bridge to MooseCurveRaw / MooseLaneDepth and verify modeled output aligns with exact quote.
    let curve = pool.curve(TOK_USDC, TOK_WMON, &ctx).unwrap();
    let lane = curve.to_moose_lane_depth(curve.r0).unwrap();
    let modeled = moose_modeled_output_human(1e6, curve.r0, &[lane], 1_000.0);
    assert!((modeled - out_human).abs() / out_human < 5e-4, "modeled={modeled} exact={out_human}");

    // Event-based Sync log update (reserves change to 1:10 ratio).
    let mut sync_data = Vec::with_capacity(64);
    sync_data.extend_from_slice(&u256_word(1_000_000_000_000));
    sync_data.extend_from_slice(&u256_word(10_000_000u128 * WAD_U128));
    let log = ChainLog {
        address: addr,
        topics: vec![*TOPIC_V2_SYNC],
        data: sync_data,
    };
    let out = pool.apply_log(
        &log,
        &BlockContext {
            block_number: 101,
            ..Default::default()
        },
    );
    assert_eq!(
        out,
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::Sync)
        }
    );
    assert!((pool.curve(TOK_USDC, TOK_WMON, &ctx).unwrap().r0 - 9.97).abs() < 1e-6);

    // RPC getReserves() poll update.
    let specs = pool.rpc_poll_specs();
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].tag, RPC_TAG_GET_RESERVES);
    let mut rpc_ret = Vec::with_capacity(96);
    rpc_ret.extend_from_slice(&u256_word(2_000_000_000_000));
    rpc_ret.extend_from_slice(&u256_word(50_000_000u128 * WAD_U128));
    rpc_ret.extend_from_slice(&u256_word(1_700_000_000));
    assert!(
        pool.apply_rpc_responses(
            &[(RPC_TAG_GET_RESERVES, rpc_ret)],
            &BlockContext {
                block_number: 102,
                ..Default::default()
            }
        )
        .unwrap()
    );
    assert!((pool.curve(TOK_USDC, TOK_WMON, &ctx).unwrap().r0 - 24.925).abs() < 1e-6);
}

#[test]
fn concentrated_v3_and_v4_multitick_quote_derivatives_and_events() {
    let v3_addr = [0x22; 20];
    let sp0 = tick_to_sqrt_price_x96(0).unwrap(); // 1:1 raw price for 18/18 tokens
    let t0 = TokenInfo::new(TOK_WMON, 18);
    let t1 = TokenInfo::new(TOK_DAI, 18);
    let liq = 10_000_000u128 * WAD_U128;

    let mut v3 = ConcentratedLiquidityPool::new_v3(
        v3_addr,
        "v3-wmon-dai",
        t0,
        t1,
        500, // 5 bps
        10,
        UpdateMode::default(),
    )
    .with_state(sp0, 0, liq, 100)
    .with_ticks([
        (-200, liq as i128),
        (-100, (liq / 2) as i128),
        (100, -((liq / 2) as i128)),
        (200, -(liq as i128)),
    ]);

    let ctx = QuoteContext::direct();
    // Small swap inside active tick: analytical r0, r1, r2 match quote!
    assert_curve_matches_quote(
        &v3,
        TOK_WMON,
        TOK_DAI,
        18,
        18,
        5_000u128 * WAD_U128,
        ctx,
        1e-5,
        1e-3,
        5e-2,
    );

    // Large swap crossing tick -100 into lower liquidity interval!
    let big_q = v3
        .quote(&QuoteRequest::new(
            TOK_WMON,
            TOK_DAI,
            80_000u128 * WAD_U128,
            ctx,
        ))
        .unwrap();
    assert!(big_q.steps_crossed >= 1, "expected tick crossing: {big_q:?}");
    assert!(big_q.gas_estimate > 120_000);
    assert!(big_q.amount_out_raw > 0);

    // Mint + Burn logs mutate ticks & active liquidity deterministically.
    let mut mint_data = Vec::with_capacity(96);
    mint_data.extend_from_slice(&addr_word([0x99; 20]));
    mint_data.extend_from_slice(&u256_word(500_000u128 * WAD_U128));
    mint_data.extend_from_slice(&u256_word(0));
    let mint_log = ChainLog {
        address: v3_addr,
        topics: vec![*TOPIC_V3_MINT, addr_word([0xaa; 20]), i256_word(-60), i256_word(60)],
        data: mint_data,
    };
    assert_eq!(
        v3.apply_log(&mint_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Mint) }
    );
    assert_eq!(v3.liquidity(), liq + 500_000u128 * WAD_U128);

    let burn_log = ChainLog {
        address: v3_addr,
        topics: vec![*TOPIC_V3_BURN, addr_word([0xaa; 20]), i256_word(-60), i256_word(60)],
        data: [u256_word(500_000u128 * WAD_U128), u256_word(0), u256_word(0)].concat(),
    };
    assert_eq!(
        v3.apply_log(&burn_log, &BlockContext { block_number: 102, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Burn) }
    );
    assert_eq!(v3.liquidity(), liq);

    // Swap log + RPC slot0/liquidity poll.
    let sp_new = tick_to_sqrt_price_x96(20).unwrap();
    let swap_data = [
        i256_word(100),
        i256_word(-100),
        sp_new.to_be_bytes(),
        u256_word(liq),
        i256_word(20),
    ]
    .concat();
    let swap_log = ChainLog {
        address: v3_addr,
        topics: vec![*TOPIC_V3_SWAP, addr_word([1; 20]), addr_word([2; 20])],
        data: swap_data,
    };
    assert_eq!(
        v3.apply_log(&swap_log, &BlockContext { block_number: 103, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Swap) }
    );
    assert_eq!(v3.tick(), 20);

    let slot0_ret = [tick_to_sqrt_price_x96(-10).unwrap().to_be_bytes(), i256_word(-10)].concat();
    let liq_ret = u256_word(liq * 2).to_vec();
    assert!(
        v3.apply_rpc_responses(
            &[(RPC_TAG_SLOT0, slot0_ret), (RPC_TAG_LIQUIDITY, liq_ret)],
            &BlockContext { block_number: 104, ..Default::default() }
        )
        .unwrap()
    );
    assert_eq!(v3.tick(), -10);
    assert_eq!(v3.liquidity(), liq * 2);

    // Singleton Uniswap V4 pool filters logs strictly by pool_id!
    let mgr = [0x44; 20];
    let pid_a = [0xa1; 32];
    let pid_b = [0xb2; 32];
    let mut v4 = ConcentratedLiquidityPool::new_v4(
        mgr,
        pid_a,
        "v4-pool-a",
        t0,
        t1,
        3000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(sp0, 0, liq, 100);

    let v4_swap_data = [
        i256_word(10),
        i256_word(-10),
        sp_new.to_be_bytes(),
        u256_word(liq),
        i256_word(20),
        u256_word(1000),
    ]
    .concat();
    let wrong_id_log = ChainLog {
        address: mgr,
        topics: vec![*TOPIC_V4_SWAP, pid_b, addr_word([3; 20])],
        data: v4_swap_data.clone(),
    };
    assert_eq!(
        v4.apply_log(&wrong_id_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::Ignored
    );
    let right_id_log = ChainLog {
        address: mgr,
        topics: vec![*TOPIC_V4_SWAP, pid_a, addr_word([3; 20])],
        data: v4_swap_data,
    };
    assert_eq!(
        v4.apply_log(&right_id_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Swap) }
    );
    assert_eq!(v4.fee_pips(), 1000);
    assert_eq!(v4.tick(), 20);

    let mod_log = ChainLog {
        address: mgr,
        topics: vec![*TOPIC_V4_MODIFY_LIQUIDITY, pid_a, addr_word([3; 20])],
        data: [i256_word(-60), i256_word(60), i256_word(1_000_000), [0u8; 32]].concat(),
    };
    assert_eq!(
        v4.apply_log(&mod_log, &BlockContext { block_number: 102, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::LiquidityChange) }
    );
    assert_eq!(v4.liquidity(), liq + 1_000_000);
}

#[test]
fn stableswap_exact_quote_implicit_derivatives_and_events() {
    let addr = [0x33; 20];
    let mut pool = StableSwapPool::new(
        addr,
        "curve-3pool",
        vec![
            TokenInfo::new(TOK_USDC, 6),
            TokenInfo::new(TOK_USDT, 6),
            TokenInfo::new(TOK_DAI, 18),
        ],
        200,       // A = 200
        4_000_000, // 4 bps
        UpdateMode::default(),
    )
    .unwrap()
    .with_balances(
        vec![
            1_200_000_000_000u128,       // 1.2M USDC
            900_000_000_000u128,         // 0.9M USDT
            1_000_000u128 * WAD_U128,    // 1.0M DAI
        ],
        100,
    )
    .unwrap();

    let ctx = QuoteContext::direct();
    let q = pool
        .quote(&QuoteRequest::new(TOK_USDC, TOK_DAI, 10_000_000_000, ctx))
        .unwrap(); // 10,000 USDC -> DAI
    let out_dai = (q.amount_out_raw as f64) / 1e18;
    assert!(out_dai > 9_950.0 && out_dai < 10_010.0, "out_dai={out_dai}");

    // Verify exact implicit differentiation `(r0, r1, r2)` against numerical quote derivatives!
    assert_curve_matches_quote(
        &pool,
        TOK_USDC,
        TOK_DAI,
        6,
        18,
        5_000_000_000,
        ctx,
        1e-4,
        5e-3,
        1e-1,
    );

    // TokenExchange log delta.
    let ex_log = ChainLog {
        address: addr,
        topics: vec![*TOPIC_CURVE_TOKEN_EXCHANGE, addr_word([0x55; 20])],
        data: [
            i256_word(0),
            u256_word(50_000_000_000),
            i256_word(1),
            u256_word(49_950_000_000),
        ]
        .concat(),
    };
    assert_eq!(
        pool.apply_log(&ex_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Swap) }
    );
    assert_eq!(pool.balances()[0], 1_250_000_000_000);
    assert_eq!(pool.balances()[1], 850_050_000_000);

    // RPC poll specs & responses.
    let specs = pool.rpc_poll_specs();
    assert_eq!(specs.len(), 4);
    assert!(
        pool.apply_rpc_responses(
            &[
                (RPC_TAG_AMP, u256_word(500).to_vec()),
                (RPC_TAG_BALANCE_BASE, u256_word(1_000_000_000_000).to_vec()),
                (RPC_TAG_BALANCE_BASE + 1, u256_word(1_000_000_000_000).to_vec()),
                (RPC_TAG_BALANCE_BASE + 2, u256_word(1_000_000u128 * WAD_U128).to_vec()),
            ],
            &BlockContext { block_number: 102, ..Default::default() }
        )
        .unwrap()
    );
    assert_eq!(pool.amp(), 500);
}

#[test]
fn weighted_pool_quote_analytical_derivatives_and_vault_logs() {
    let vault = [0x55; 20];
    let pid = [0x77; 32];
    let mut pool = WeightedPool::new(
        vault,
        pid,
        "bal-80-20",
        vec![TokenInfo::new(TOK_WMON, 18), TokenInfo::new(TOK_USDC, 6)],
        vec![0.8, 0.2],
        0.0025, // 25 bps
        UpdateMode::default(),
    )
    .unwrap()
    .with_balances(vec![8_000_000u128 * WAD_U128, 200_000_000_000u128], 100)
    .unwrap();

    let ctx = QuoteContext::direct();
    // Spot rate = (0.8/0.2) * (1 - 0.0025) * (200_000 / 8_000_000) = 4 * 0.9975 * 0.025 = 0.09975
    let curve = pool.curve(TOK_WMON, TOK_USDC, &ctx).unwrap();
    assert!((curve.r0 - 0.09975).abs() < 1e-9);
    assert_curve_matches_quote(
        &pool,
        TOK_WMON,
        TOK_USDC,
        18,
        6,
        20_000u128 * WAD_U128,
        ctx,
        1e-4,
        1e-3,
        5e-2,
    );

    // Balancer Swap log.
    let swap_log = ChainLog {
        address: vault,
        topics: vec![*TOPIC_BALANCER_SWAP, pid, addr_word(TOK_WMON), addr_word(TOK_USDC)],
        data: [u256_word(100_000u128 * WAD_U128), u256_word(9_500_000_000)].concat(),
    };
    assert_eq!(
        pool.apply_log(&swap_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::Swap) }
    );
    assert_eq!(pool.balances()[0], 8_100_000u128 * WAD_U128);
    assert_eq!(pool.balances()[1], 190_500_000_000);

    // PoolBalanceChanged log.
    let mut pbc = Vec::new();
    pbc.extend_from_slice(&u256_word(96)); // tokens offset
    pbc.extend_from_slice(&u256_word(192)); // deltas offset
    pbc.extend_from_slice(&u256_word(288)); // fees offset
    // tokens[2]
    pbc.extend_from_slice(&u256_word(2));
    pbc.extend_from_slice(&addr_word(TOK_WMON));
    pbc.extend_from_slice(&addr_word(TOK_USDC));
    // deltas[2]
    pbc.extend_from_slice(&u256_word(2));
    pbc.extend_from_slice(&i256_word(-(100_000i128 * WAD_U128 as i128)));
    pbc.extend_from_slice(&i256_word(9_500_000_000));
    // fees[2]
    pbc.extend_from_slice(&u256_word(2));
    pbc.extend_from_slice(&u256_word(0));
    pbc.extend_from_slice(&u256_word(0));
    let pbc_log = ChainLog {
        address: vault,
        topics: vec![*TOPIC_BALANCER_BALANCE_CHANGED, pid, addr_word([0x88; 20])],
        data: pbc,
    };
    assert_eq!(
        pool.apply_log(&pbc_log, &BlockContext { block_number: 102, ..Default::default() }),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::LiquidityChange) }
    );
    assert_eq!(pool.balances()[0], 8_000_000u128 * WAD_U128);
    assert_eq!(pool.balances()[1], 200_000_000_000);

    // RPC getPoolTokens response.
    let mut rpc_ret = Vec::new();
    rpc_ret.extend_from_slice(&u256_word(96)); // tokens offset
    rpc_ret.extend_from_slice(&u256_word(192)); // balances offset
    rpc_ret.extend_from_slice(&u256_word(103)); // lastChangeBlock
    rpc_ret.extend_from_slice(&u256_word(2));
    rpc_ret.extend_from_slice(&addr_word(TOK_WMON));
    rpc_ret.extend_from_slice(&addr_word(TOK_USDC));
    rpc_ret.extend_from_slice(&u256_word(2));
    rpc_ret.extend_from_slice(&u256_word(9_000_000u128 * WAD_U128));
    rpc_ret.extend_from_slice(&u256_word(250_000_000_000));
    assert!(
        pool.apply_rpc_responses(
            &[(RPC_TAG_GET_POOL_TOKENS, rpc_ret)],
            &BlockContext { block_number: 103, ..Default::default() }
        )
        .unwrap()
    );
    assert_eq!(pool.balances()[1], 250_000_000_000);
}

#[test]
fn orderbook_pool_level_walking_partial_fill_and_deltas() {
    let addr = [0x66; 20];
    let mut book = OrderBookPool::new(
        addr,
        "clob-wmon-usdc",
        TokenInfo::new(TOK_WMON, 18),
        TokenInfo::new(TOK_USDC, 6),
        2.0, // 2 bps taker fee
        UpdateMode::EventsOnly,
    );
    book.replace_book(
        [
            (50_000_000_000_000_000u128, 1_000u128 * WAD_U128), // 0.050 USDC/WMON, 1000 WMON
            (49_000_000_000_000_000u128, 2_000u128 * WAD_U128), // 0.049 USDC/WMON, 2000 WMON
        ],
        [
            (51_000_000_000_000_000u128, 1_000u128 * WAD_U128), // 0.051 USDC/WMON, 1000 WMON
            (52_000_000_000_000_000u128, 2_000u128 * WAD_U128), // 0.052 USDC/WMON, 2000 WMON
        ],
        100,
    );

    let ctx = QuoteContext::direct();
    // Sell 2,000 WMON -> consumes 1,000 @ 0.050 + 1,000 @ 0.049 = 99 USDC gross * (1 - 0.0002) = 98.9802 USDC
    let q = book
        .quote(&QuoteRequest::new(TOK_WMON, TOK_USDC, 2_000u128 * WAD_U128, ctx))
        .unwrap();
    assert_eq!(q.steps_crossed, 2);
    assert!(!q.partial_fill);
    assert_eq!(q.amount_out_raw, 98_980_200);

    // Partial fill when exceeding total bid book (3,000 WMON total).
    let partial = book
        .quote(&QuoteRequest::new(TOK_WMON, TOK_USDC, 5_000u128 * WAD_U128, ctx))
        .unwrap();
    assert!(partial.partial_fill);
    assert_eq!(partial.consumed_in_raw, 3_000u128 * WAD_U128);

    // Curve has non-increasing marginal rate across levels and exact max capacity.
    let curve = book.curve(TOK_WMON, TOK_USDC, &ctx).unwrap();
    assert!((curve.r0 - 0.05 * 0.9998).abs() < 1e-9);
    assert!(
        curve.r1 < 0.0 || curve.r2 < 0.0,
        "multi-level book curve should curve downward: {curve:?}"
    );
    assert!(curve.average_rate_at(1_500.0) < curve.r0);
    assert_eq!(curve.max_input_raw, 3_000u128 * WAD_U128);

    // Delta removes top bid level.
    assert_eq!(
        book.apply_level_delta(
            true,
            50_000_000_000_000_000u128,
            -(1_000i128 * WAD_U128 as i128),
            &BlockContext { block_number: 101, ..Default::default() }
        ),
        VenueDeltaOutcome::Updated { event_tag: Some(PoolEventTag::OrderBookUpdate) }
    );
    assert_eq!(book.best_bid().unwrap().0, 49_000_000_000_000_000u128);
}

fn sample_prop_amm_snap(block: u64) -> DecodedPoolSnapshot {
    let mut snap = DecodedPoolSnapshot::empty_placeholder(block);
    snap.paused = false;
    snap.enabled = true;
    snap.risk_ready = true;
    snap.wrapper_ready = true;
    snap.token_count = 2;
    snap.category_count = 2;
    snap.posted_block = block as u32;
    snap.sides_mask = 0b1111;
    snap.max_age = 20;
    snap.lambda_q = 0;
    snap.token_enabled_mask = 0b11;
    snap.token_risk_ready_mask = 0b11;
    snap.token_wrapper_ready_mask = 0b11;
    // Enable both directed pairs (0->1 and 1->0) in pair_mask_0.
    snap.pair_mask_0 = Word([0xff; 32]);
    snap.page_words[usize::from(SLOT_PAIR_ENABLED)] = snap.pair_mask_0;
    snap.defense = DefenseConfig {
        enabled: true,
        fastlane_enabled: true,
        priority_fee_enabled: false,
        same_block_discount_enabled: false,
        fastlane_friction_units: 1_500, // 15 bps auction upcharge
        tier1_ratio_bps: 0,
        tier1_friction_units: 0,
        tier2_ratio_bps: 0,
        tier2_friction_units: 0,
        tier3_ratio_bps: 0,
        tier3_friction_units: 0,
        same_block_divisor: 0,
        same_block_subtract_units: 0,
        zero_base_fee_friction_units: 0,
    };
    snap.tokens = vec![
        DecodedTokenRecord {
            index: 0,
            address: TOK_USDC,
            decimals: 6,
            category: 0,
            is_rebasing: false,
            bid_spread_units: 100, // 1 bp
            ask_spread_units: 100,
            volume_rate_units: 100, // 1 bp per $1,000
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(1.0).unwrap(),
            price_usd: Some(1.0),
            physical_balance: 500_000_000_000, // $500k USDC
            accounted_units: 500_000_000_000,
            stored_multiplier: WAD_U128,
        },
        DecodedTokenRecord {
            index: 1,
            address: TOK_WMON,
            decimals: 18,
            category: 1,
            is_rebasing: false,
            bid_spread_units: 200, // 2 bps
            ask_spread_units: 200,
            volume_rate_units: 100,
            wrapper_kind: 0,
            wrapper_refund_permille: 0,
            wrapper_coeff_wad: 0,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price: encode_price_usd(0.05).unwrap(),
            price_usd: Some(0.05),
            physical_balance: 10_000_000u128 * WAD_U128,
            accounted_units: 10_000_000u128 * WAD_U128,
            stored_multiplier: WAD_U128,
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

#[test]
fn prop_amm_venue_pool_quote_derivatives_auction_defense_and_custom_decoder() {
    let addr = [0x99; 20];
    let snap = Arc::new(sample_prop_amm_snap(100));
    let mut pool = PropAmmVenuePool::from_snapshot(
        addr,
        "prop-amm",
        Arc::clone(&snap),
        UpdateMode::default(),
    );

    let direct_ctx = QuoteContext::direct().with_block_number(100);
    let auction_ctx = QuoteContext::direct()
        .with_route(ExecutionRoute::Auction)
        .with_block_number(100);

    let q_direct = pool
        .quote(&QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, direct_ctx))
        .unwrap();
    let q_auction = pool
        .quote(&QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, auction_ctx))
        .unwrap();
    // Auction route applies 15 bps defense friction cleanly.
    let ratio = (q_auction.amount_out_raw as f64) / (q_direct.amount_out_raw as f64);
    assert!((ratio - (1.0 - 0.0015)).abs() < 1e-4, "ratio={ratio}");

    assert_curve_matches_quote(
        &pool,
        TOK_USDC,
        TOK_WMON,
        6,
        18,
        500_000_000,
        direct_ctx,
        1e-5,
        1e-3,
        f64::INFINITY,
    );

    // Pluggable custom PoolStateDecoder replaces default Wire-v9 ABI decoding.
    let custom_decoder: PoolStateDecoder = Arc::new(|bytes| {
        assert_eq!(bytes, b"custom-layout");
        let mut s = sample_prop_amm_snap(150);
        s.tokens[1].price_usd = Some(0.10);
        Ok(s)
    });
    pool = pool.with_decoder(custom_decoder);
    assert!(
        pool.apply_rpc_responses(
            &[(RPC_TAG_GET_POOL_DATA, b"custom-layout".to_vec())],
            &BlockContext { block_number: 150, ..Default::default() }
        )
        .unwrap()
    );
    let c_after = pool
        .curve(TOK_USDC, TOK_WMON, &QuoteContext::direct().with_block_number(150))
        .unwrap();
    assert!((c_after.r0 - 10.0 * (1.0 - 0.0003)).abs() < 1e-4, "r0={}", c_after.r0);
}

#[test]
fn quote_overrides_and_dynamic_modifiers_align_quote_curve_and_capacity() {
    let addr = [0x12; 20];
    let mut store = VenueStore::default();
    let v2 = ConstantProductV2Pool::new(
        addr,
        "v2-main",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_WMON, 18),
        3000,
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000_000_000_000, 10_000_000u128 * WAD_U128, 100);
    let key = PoolKey::Address(addr);
    store.register_pool(Box::new(v2)).unwrap();

    // Add a 20 bps upcharge + 50k gas overhead ONLY on Auction route!
    store.add_override_rule(QuoteOverrideRule::new(
        "auction-upcharge",
        PoolMatcher::Pool(key),
        ContextMatcher::Route(ExecutionRoute::Auction),
        QuoteAdjustment::ExtraFeeBps(20.0),
    ));
    store.add_override_rule(QuoteOverrideRule::new(
        "auction-gas",
        PoolMatcher::Pool(key),
        ContextMatcher::Route(ExecutionRoute::Auction),
        QuoteAdjustment::FixedGasOverhead(50_000),
    ));
    store.add_override_rule(QuoteOverrideRule::new(
        "flag-disable",
        PoolMatcher::AllPools,
        ContextMatcher::FlagMask(0x80),
        QuoteAdjustment::Disable,
    ));

    let direct = QuoteContext::direct();
    let auction = QuoteContext::direct().with_route(ExecutionRoute::Auction);
    let disabled = QuoteContext::direct().with_flags(0x80);

    let q_dir = store.quote(key, &QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, direct)).unwrap();
    let q_auc = store.quote(key, &QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, auction)).unwrap();
    assert!(((q_auc.amount_out_raw as f64) / (q_dir.amount_out_raw as f64) - 0.998).abs() < 1e-5);
    assert_eq!(q_auc.gas_estimate, q_dir.gas_estimate + 50_000);
    assert!((q_auc.fee_bps - (q_dir.fee_bps + 20.0)).abs() < 1e-9);

    let c_dir = store.curve(key, TOK_USDC, TOK_WMON, &direct).unwrap();
    let c_auc = store.curve(key, TOK_USDC, TOK_WMON, &auction).unwrap();
    assert!((c_auc.r0 / c_dir.r0 - 0.998).abs() < 1e-9);
    assert!((c_auc.r1 / c_dir.r1 - 0.998).abs() < 1e-9);
    assert_eq!(c_auc.gas_base, c_dir.gas_base + 50_000);

    // Disabled context fails quote and reports zero capacity/curve.
    assert!(store.quote(key, &QuoteRequest::new(TOK_USDC, TOK_WMON, 1_000_000_000, disabled)).is_err());
    assert_eq!(store.capacity(key, TOK_USDC, TOK_WMON, &disabled).unwrap().max_input_raw, 0);
}

#[test]
fn cow_proposal_dag_reorg_isolation_rollback_and_finalization() {
    let addr_a = [0x11; 20];
    let addr_b = [0x22; 20];
    let mut store = VenueStore::new(VenueStoreConfig {
        max_proposals: 8,
        ..Default::default()
    });
    let idx_a = store
        .register_pool(Box::new(
            ConstantProductV2Pool::new(
                addr_a,
                "pool-a",
                TokenInfo::new(TOK_USDC, 6),
                TokenInfo::new(TOK_WMON, 18),
                0,
                UpdateMode::EventsOnly,
            )
            .with_reserves(1_000_000_000_000, 10_000_000u128 * WAD_U128, 100),
        ))
        .unwrap();
    let idx_b = store
        .register_pool(Box::new(
            ConstantProductV2Pool::new(
                addr_b,
                "pool-b",
                TokenInfo::new(TOK_USDC, 6),
                TokenInfo::new(TOK_WMON, 18),
                0,
                UpdateMode::EventsOnly,
            )
            .with_reserves(1_000_000_000_000, 20_000_000u128 * WAD_U128, 100),
        ))
        .unwrap();

    let h100 = head_at(100, 0x01, None);
    store.seed_canonical(&h100);
    let snap_100 = store.snapshot();

    // Block 101A mutates ONLY pool A (1:15 ratio). Pool B shares its exact Arc pointer!
    let h101a = head_at(101, 0x1a, Some(0x01));
    let log_101a = ChainLog {
        address: addr_a,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1_000_000_000_000), u256_word(15_000_000u128 * WAD_U128)].concat(),
    };
    let out_101a = store.apply_block(&h101a, &[log_101a]);
    assert_eq!(out_101a.updated_pools, vec![idx_a]);
    let snap_101a = store.snapshot();
    assert!((snap_101a.curve_idx(idx_a, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 15.0).abs() < 1e-6);
    // Untouched pool B was NOT deep-cloned across blocks (zero wasted memory)!
    assert!(std::ptr::eq(
        snap_100.get_by_idx(idx_b).unwrap() as *const dyn VenuePool as *const (),
        snap_101a.get_by_idx(idx_b).unwrap() as *const dyn VenuePool as *const (),
    ));

    // Sibling 101B branches from 100 and mutates pool B to 1:25 without seeing 101A's pool A change!
    let h101b = head_at(101, 0x1b, Some(0x01));
    let log_101b = ChainLog {
        address: addr_b,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1_000_000_000_000), u256_word(25_000_000u128 * WAD_U128)].concat(),
    };
    store.apply_block(&h101b, &[log_101b]);
    assert!((store.curve_idx(idx_a, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 10.0).abs() < 1e-6);
    assert!((store.curve_idx(idx_b, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 25.0).abs() < 1e-6);

    // Reject inactive sibling 101A -> active branch 101B stays untouched!
    assert_eq!(
        store.reject_proposal(ProposalKey::from_head(&h101a)),
        VenueRollbackOutcome::InactivePruned { pruned_count: 1 }
    );
    assert!((store.curve_idx(idx_b, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 25.0).abs() < 1e-6);

    // Late RPC response pinned to rejected proposal 101A is ignored!
    assert!(
        !store
            .apply_rpc_responses(
                PoolKey::Address(addr_b),
                &BlockContext {
                    block_number: 101,
                    proposal_key: Some(ProposalKey::from_head(&h101a)),
                    ..Default::default()
                },
                &[(
                    RPC_TAG_GET_RESERVES,
                    [u256_word(1_000_000_000_000), u256_word(99_000_000u128 * WAD_U128), u256_word(0)].concat()
                )],
                1000
            )
            .unwrap()
    );

    // Reject active 101B -> rolls back atomically in O(1) to 100 (pool B = 20.0)!
    assert_eq!(
        store.reject_proposal(ProposalKey::from_head(&h101b)),
        VenueRollbackOutcome::RolledBack {
            pruned_count: 1,
            new_tip: ProposalKey::from_head(&h100),
            new_block_number: 100,
        }
    );
    assert!((store.curve_idx(idx_b, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 20.0).abs() < 1e-6);

    // Finalizing a competing sibling switches active branch cleanly.
    let h101c = head_at(101, 0x1c, Some(0x01));
    let log_101c = ChainLog {
        address: addr_a,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1_000_000_000_000), u256_word(12_000_000u128 * WAD_U128)].concat(),
    };
    store.apply_block(&h101c, &[log_101c]);
    let h101d = head_at(101, 0x1d, Some(0x01));
    store.apply_block(&h101d, &[]);
    assert_eq!(
        store.finalize_proposal(ProposalKey::from_head(&h101c), 101),
        VenueFinalizationOutcome::SwitchedBranch {
            new_tip: ProposalKey::from_head(&h101c),
            new_block_number: 101,
        }
    );
    assert!((store.curve_idx(idx_a, TOK_USDC, TOK_WMON, &QuoteContext::direct()).unwrap().r0 - 12.0).abs() < 1e-6);
}

#[test]
fn hooks_and_triggers_events_rates_crossings_deltas_and_no_double_fire() {
    let addr = [0x42; 20];
    let key = PoolKey::Address(addr);
    let mut store = VenueStore::default();
    store
        .register_pool(Box::new(
            ConstantProductV2Pool::new(
                addr,
                "v2-watched",
                TokenInfo::new(TOK_USDC, 6),
                TokenInfo::new(TOK_WMON, 18),
                0,
                UpdateMode::EventsOnly,
            )
            .with_reserves(1_000_000_000_000, 10_000_000u128 * WAD_U128, 100),
        ))
        .unwrap();

    let cb_hits = Arc::new(AtomicUsize::new(0));
    let cb_hits_c = Arc::clone(&cb_hits);
    let ctx = QuoteContext::direct();

    store.register_hook(
        HookConfig::new(
            "on-sync",
            Some(key),
            TriggerCondition::EventEmitted {
                topic0: Some(*TOPIC_V2_SYNC),
                event_tag: Some(PoolEventTag::Sync),
            },
        )
        .with_callback(Arc::new(move |_| {
            cb_hits_c.fetch_add(1, Ordering::Relaxed);
        })),
    );
    store.register_hook(HookConfig::new(
        "rate-above-11",
        Some(key),
        TriggerCondition::RateAbove {
            token_in: TOK_USDC,
            token_out: TOK_WMON,
            threshold: 11.0,
            context: ctx,
        },
    ));
    store.register_hook(HookConfig::new(
        "rate-cross-11-up",
        Some(key),
        TriggerCondition::RateCrossed {
            token_in: TOK_USDC,
            token_out: TOK_WMON,
            threshold: 11.0,
            direction: CrossDirection::Rising,
            context: ctx,
        },
    ));
    store.register_hook(HookConfig::new(
        "delta-500bps",
        Some(key),
        TriggerCondition::RateDeltaAbsBps {
            token_in: TOK_USDC,
            token_out: TOK_WMON,
            min_delta_bps: 500.0,
            context: ctx,
        },
    ));
    store.register_hook(
        HookConfig::new(
            "rollback-watcher",
            Some(key),
            TriggerCondition::RateBelow {
                token_in: TOK_USDC,
                token_out: TOK_WMON,
                threshold: 10.5,
                context: ctx,
            },
        )
        .with_notify_on_rollback(true),
    );

    let h100 = head_at(100, 0x01, None);
    store.seed_canonical(&h100);

    // Block 101 emits TWO Sync logs on the same pool (10 -> 11.5 -> 12.0).
    // `on-sync` fires twice (per log), while state hooks fire ONCE (no double-firing!).
    let h101 = head_at(101, 0x02, Some(0x01));
    let log1 = ChainLog {
        address: addr,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1_000_000_000_000), u256_word(11_500_000u128 * WAD_U128)].concat(),
    };
    let log2 = ChainLog {
        address: addr,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1_000_000_000_000), u256_word(12_000_000u128 * WAD_U128)].concat(),
    };
    store.apply_block(&h101, &[log1, log2]);

    let mut triggers = Vec::new();
    store.drain_triggers_into(&mut triggers);
    assert_eq!(cb_hits.load(Ordering::Relaxed), 2);
    assert_eq!(triggers.iter().filter(|t| t.hook_name == "on-sync").count(), 2);
    assert_eq!(triggers.iter().filter(|t| t.hook_name == "rate-above-11").count(), 1);
    assert_eq!(triggers.iter().filter(|t| t.hook_name == "rate-cross-11-up").count(), 1);
    assert_eq!(triggers.iter().filter(|t| t.hook_name == "delta-500bps").count(), 1);

    // Reject block 101 -> rolls back to 10.0; only rollback-enabled hook fires!
    triggers.clear();
    store.reject_proposal(ProposalKey::from_head(&h101));
    store.drain_triggers_into(&mut triggers);
    assert_eq!(triggers.len(), 1);
    assert_eq!(triggers[0].hook_name, "rollback-watcher");
    assert_eq!(triggers[0].cause, TriggerCause::Rollback);
}

/// Minimal user-defined custom pool proving custom venues plug in cleanly with default numerical curve.
#[derive(Clone)]
struct CustomLinearFeePool {
    meta: PoolMetadata,
    rate: f64,
    slippage_per_unit: f64,
    max_in_raw: u128,
    last_block: u64,
}

impl VenuePool for CustomLinearFeePool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }
    fn is_ready(&self) -> bool {
        true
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
    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        let x = (req.amount_in_raw as f64) / 1e6;
        let avg_rate = (self.rate - self.slippage_per_unit * x).max(0.0);
        let y = x * avg_rate;
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: (y * 1e6).floor() as u128,
            effective_rate: avg_rate,
            marginal_rate: (self.rate - 2.0 * self.slippage_per_unit * x).max(0.0),
            fee_bps: 5.0,
            gas_estimate: 80_000,
            steps_crossed: 0,
            partial_fill: false,
        })
    }
    fn capacity(&self, _ti: [u8; 20], _to: [u8; 20], _ctx: &QuoteContext) -> Result<PoolCapacity> {
        Ok(PoolCapacity {
            max_input_raw: self.max_in_raw,
            max_input_human: (self.max_in_raw as f64) / 1e6,
            max_output_raw: self.max_in_raw,
            max_output_human: (self.max_in_raw as f64) / 1e6,
            virtual_reserve_in: (self.max_in_raw as f64) / 1e6,
            virtual_reserve_out: (self.max_in_raw as f64) / 1e6 * self.rate,
            spot_rate: self.rate,
        })
    }
    fn apply_storage_update(
        &mut self,
        update: &StorageUpdate,
        block: &BlockContext,
    ) -> VenueDeltaOutcome {
        if update.slot[31] == 1 {
            let bps = u128::from_be_bytes(update.value[16..32].try_into().unwrap());
            self.rate = (bps as f64) / 10_000.0;
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::StorageChange),
            };
        }
        VenueDeltaOutcome::Ignored
    }
}

#[test]
fn custom_venue_pool_and_concurrent_snapshot_reader_stress() {
    let custom_addr = [0xee; 20];
    let v2_addr = [0xdd; 20];
    let mut store = VenueStore::default();
    let custom_key = PoolKey::Address(custom_addr);
    store
        .register_pool(Box::new(CustomLinearFeePool {
            meta: PoolMetadata::new(
                custom_key,
                VenueKind::Custom("linear-rfq".to_owned()),
                "custom-rfq",
                vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_USDT, 6)],
            )
            .with_update_mode(UpdateMode::EventsOnly),
            rate: 1.000,
            slippage_per_unit: 1e-6,
            max_in_raw: 1_000_000_000_000,
            last_block: 100,
        }))
        .unwrap();
    store
        .register_pool(Box::new(
            ConstantProductV2Pool::new(
                v2_addr,
                "v2-stables",
                TokenInfo::new(TOK_USDC, 6),
                TokenInfo::new(TOK_USDT, 6),
                500,
                UpdateMode::EventsOnly,
            )
            .with_reserves(1_000_000_000_000, 1_000_000_000_000, 100),
        ))
        .unwrap();

    // Default numerical curve works automatically for custom pool!
    let custom_curve = store
        .curve(custom_key, TOK_USDC, TOK_USDT, &QuoteContext::direct())
        .unwrap();
    assert!((custom_curve.r0 - 1.0).abs() < 1e-4);
    assert!((custom_curve.r1 - (-2e-6)).abs() < 1e-7);

    // Pre-Block buffered storage update replays automatically when Block arrives!
    let h100 = head_at(100, 0x01, None);
    store.seed_canonical(&h100);
    let h101 = head_at(101, 0x02, Some(0x01));
    let mut slot = [0u8; 32];
    slot[31] = 1;
    store.apply_storage_update(
        101,
        h101.proposal_id,
        StorageUpdate {
            address: custom_addr,
            slot,
            value: u256_word(10_200), // 1.0200 rate
            tx_index: Some(0),
        },
    );
    // Not yet active before block 101 arrives!
    assert!(
        (store
            .curve(custom_key, TOK_USDC, TOK_USDT, &QuoteContext::direct())
            .unwrap()
            .r0
            - 1.0)
            .abs()
            < 1e-4
    );
    store.apply_block(&h101, &[]);
    assert!(
        (store
            .curve(custom_key, TOK_USDC, TOK_USDT, &QuoteContext::direct())
            .unwrap()
            .r0
            - 1.02)
            .abs()
            < 1e-4
    );

    // Multi-pool pair queries & Moose lane bridge.
    let best = store
        .best_quote_for_pair(TOK_USDC, TOK_USDT, 10_000_000_000, &QuoteContext::direct())
        .unwrap();
    assert_eq!(best.pool_key, custom_key);
    let lanes = store.moose_lanes_for_pair(TOK_USDC, TOK_USDT, &QuoteContext::direct(), None);
    assert_eq!(lanes.len(), 2);

    // Concurrent lock-free VenueSnapshotReader stress across 4 reader threads + 1 writer thread.
    let reader = store.snapshot_reader();
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut handles = Vec::new();
    for _ in 0..4 {
        let r = reader.clone();
        let d = Arc::clone(&done);
        handles.push(std::thread::spawn(move || -> u64 {
            let mut last_gen = 0u64;
            let mut reads = 0u64;
            while !d.load(Ordering::Acquire) {
                if let Some(snap) = r.load_if_changed(&mut last_gen) {
                    let q = snap
                        .best_quote_for_pair(TOK_USDC, TOK_USDT, 1_000_000_000, &QuoteContext::direct())
                        .unwrap();
                    assert!(q.quote.amount_out_raw > 0);
                    reads += 1;
                }
            }
            reads
        }));
    }

    for step in 0..200u64 {
        let blk = 102 + step;
        let mut h = ChainBlockHead::new(blk, [(blk & 0xff) as u8; 32], None, 50_000_000_000);
        let mut pid = [0u8; 32];
        pid[..8].copy_from_slice(&blk.to_be_bytes());
        h.proposal_id = Some(pid);
        let log = ChainLog {
            address: v2_addr,
            topics: vec![*TOPIC_V2_SYNC],
            data: [
                u256_word(1_000_000_000_000),
                u256_word(1_000_000_000_000u128 + u128::from(step) * 1_000_000_000u128),
            ]
            .concat(),
        };
        store.apply_block(&h, &[log]);
    }
    done.store(true, Ordering::Release);
    let total_reads: u64 = handles.into_iter().map(|h| h.join().unwrap()).sum();
    assert!(total_reads > 0, "readers should observe coherent snapshots");
}

const REG_VENUE: [u8; 20] = [0x42; 20];
const REG_KEY: PoolKey = PoolKey::Address(REG_VENUE);

fn seeded_v2_store() -> VenueStore {
    let mut s = VenueStore::default();
    s.register_pool(Box::new(
        ConstantProductV2Pool::new(
            REG_VENUE,
            "v2",
            TokenInfo::new(TOK_USDC, 6),
            TokenInfo::new(TOK_USDT, 6),
            0,
            UpdateMode::default(),
        )
        .with_reserves(1000, 1000, 100),
    ))
    .unwrap();
    s.seed_canonical(&head_at(100, 1, None));
    s
}

fn v2_sync_log(reserve1: u128) -> ChainLog {
    ChainLog {
        address: REG_VENUE,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(1000), u256_word(reserve1)].concat(),
    }
}

fn apply_v2_poll(s: &mut VenueStore, height: u64, key: u8, reserve1: u128) -> bool {
    s.apply_rpc_responses(
        REG_KEY,
        &BlockContext {
            block_number: height,
            proposal_key: Some(ProposalKey([key; 32])),
            ..Default::default()
        },
        &[(RPC_TAG_GET_RESERVES, v2_sync_log(reserve1).data)],
        1000,
    )
    .unwrap()
}

#[test]
fn late_sibling_rpc_cannot_overwrite_active_fork() {
    let mut s = seeded_v2_store();
    s.apply_block(&head_at(101, 2, Some(1)), &[]);
    s.apply_block(&head_at(101, 3, Some(1)), &[v2_sync_log(2000)]);
    assert!(!apply_v2_poll(&mut s, 101, 2, 9999));
    assert_eq!(
        s.get_as::<ConstantProductV2Pool>(REG_KEY).unwrap().reserves(),
        (1000, 2000)
    );
}

#[test]
fn late_pruned_descendant_rpc_is_rejected() {
    let mut s = seeded_v2_store();
    s.apply_block(&head_at(101, 2, Some(1)), &[]);
    s.apply_block(&head_at(102, 3, Some(2)), &[]);
    s.reject_proposal(ProposalKey([2; 32]));
    assert!(!apply_v2_poll(&mut s, 102, 3, 9999));
    assert_eq!(
        s.get_as::<ConstantProductV2Pool>(REG_KEY).unwrap().reserves(),
        (1000, 1000)
    );
}

#[test]
fn older_bootstrap_rpc_cannot_overwrite_newer_block_log() {
    let mut s = seeded_v2_store();
    s.mark_needs_rpc_refresh(REG_KEY);
    s.apply_block(&head_at(101, 2, Some(1)), &[v2_sync_log(2000)]);
    assert!(!apply_v2_poll(&mut s, 100, 1, 9999));
    assert_eq!(
        s.get_as::<ConstantProductV2Pool>(REG_KEY).unwrap().reserves(),
        (1000, 2000)
    );
}

#[test]
fn active_ancestor_rpc_poll_applies_when_pool_untouched_in_child_block() {
    let mut s = seeded_v2_store();
    // Advance 101 (polled) -> 102 (no logs touching REG_KEY); late RPC for 101 applies cleanly
    // because 101 is on active lineage and pool's last_updated_block is still 100 <= 101.
    s.apply_block(&head_at(101, 2, Some(1)), &[]);
    s.apply_block(&head_at(102, 3, Some(2)), &[]);
    assert!(apply_v2_poll(&mut s, 101, 2, 2500));
    assert_eq!(
        s.get_as::<ConstantProductV2Pool>(REG_KEY).unwrap().reserves(),
        (1000, 2500)
    );
    // Rolling back 102 retains the refreshed state on ancestor 101 too.
    s.reject_proposal(ProposalKey([3; 32]));
    assert_eq!(
        s.get_as::<ConstantProductV2Pool>(REG_KEY).unwrap().reserves(),
        (1000, 2500)
    );
}

#[test]
fn fixed_input_cap_evaluates_exact_nonlinear_quote_at_cap() {
    let mut s = seeded_v2_store();
    s.add_override_rule(QuoteOverrideRule::new(
        "cap",
        PoolMatcher::AllPools,
        ContextMatcher::AnyContext,
        QuoteAdjustment::FixedInputCapRaw(100),
    ));
    let quote = |amount| {
        s.quote(
            REG_KEY,
            &QuoteRequest::new(TOK_USDC, TOK_USDT, amount, QuoteContext::direct()),
        )
        .unwrap()
    };
    let q_big = quote(1000);
    let q_cap = quote(100);
    assert_eq!(q_big.amount_out_raw, q_cap.amount_out_raw);
    assert_eq!(q_big.consumed_in_raw, 100);
    assert_eq!(q_big.amount_in_raw, 1000);
    assert!(q_big.partial_fill);
}

#[test]
fn orphaned_rejection_publishes_empty_active_snapshot_and_fails_closed() {
    let mut s = seeded_v2_store();
    let reader = s.snapshot_reader();
    assert!(matches!(
        s.reject_proposal(ProposalKey([1; 32])),
        VenueRollbackOutcome::NoSurvivingAncestor { .. }
    ));
    let snap = reader.load();
    assert_eq!(snap.proposal_key, s.active_proposal());
    assert!(snap.proposal_key.is_none());
    assert!(
        snap.best_quote_for_pair(TOK_USDC, TOK_USDT, 100, &QuoteContext::direct())
            .is_none()
    );
}

#[test]
fn unkeyed_storage_update_persists_into_subsequent_child_block() {
    let mut s = seeded_v2_store();
    let custom_key = PoolKey::Address([9; 20]);
    s.register_pool(Box::new(CustomLinearFeePool {
        meta: PoolMetadata::new(
            custom_key,
            VenueKind::Custom("custom".into()),
            "custom",
            vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_USDT, 6)],
        ),
        rate: 1.0,
        slippage_per_unit: 0.0,
        max_in_raw: 10000,
        last_block: 100,
    }))
    .unwrap();
    s.apply_storage_update(
        100,
        None,
        StorageUpdate {
            address: [9; 20],
            slot: u256_word(1),
            value: u256_word(20000),
            tx_index: None,
        },
    );
    assert_eq!(
        s.get_as::<CustomLinearFeePool>(custom_key).unwrap().rate,
        2.0
    );
    s.apply_block(&head_at(101, 2, Some(1)), &[]);
    assert_eq!(
        s.get_as::<CustomLinearFeePool>(custom_key).unwrap().rate,
        2.0
    );
}

#[test]
fn prop_amm_expires_against_store_active_block_height() {
    let mut s = VenueStore::default();
    s.register_pool(Box::new(PropAmmVenuePool::from_snapshot(
        REG_VENUE,
        "p",
        Arc::new(sample_prop_amm_snap(100)),
        UpdateMode::default(),
    )))
    .unwrap();
    s.seed_canonical(&head_at(100, 100, None));
    for n in 101..=121 {
        s.apply_block(&head_at(n, n as u8, Some((n - 1) as u8)), &[]);
    }
    assert!(
        s.best_quote_for_pair(TOK_USDC, TOK_WMON, 1_000_000, &QuoteContext::direct())
            .is_none()
    );
}

#[test]
fn prop_amm_packed_pair_spread_matches_solidity_triangular_index() {
    use carlo_core::wire::SLOT_PAIR_SPREAD;
    let mut snap = sample_prop_amm_snap(100);
    let mut token = snap.tokens[1].clone();
    token.address = TOK_DAI;
    token.index = 2;
    snap.tokens.push(token);
    snap.token_count = 3;
    snap.sides_mask = 63;
    snap.token_enabled_mask = 7;
    snap.token_risk_ready_mask = 7;
    snap.token_wrapper_ready_mask = 7;
    // PropAMMPoolData.pairLocation(1, 2) => index = 2 * 1 / 2 + 1 = 2, bit offset = 32.
    snap.page_words[usize::from(SLOT_PAIR_SPREAD)]
        .or_bits(32, 16, 10_000)
        .unwrap();
    let p = PropAmmVenuePool::from_snapshot(REG_VENUE, "p", Arc::new(snap), UpdateMode::default());
    let r = p
        .curve(TOK_WMON, TOK_DAI, &QuoteContext::direct())
        .unwrap()
        .r0;
    assert!((r - 0.9896).abs() < 1e-9, "rate {r}, expected 0.9896");
}

#[test]
fn stableswap_curve_amplification_matches_curve_3pool_exact_output() {
    let mut p = StableSwapPool::new(
        REG_VENUE,
        "three",
        vec![
            TokenInfo::new(TOK_DAI, 18),
            TokenInfo::new(TOK_USDC, 6),
            TokenInfo::new(TOK_USDT, 6),
        ],
        200,
        4_000_000,
        UpdateMode::default(),
    )
    .unwrap();
    p.apply_rpc_responses(
        &[
            (RPC_TAG_AMP, u256_word(200).to_vec()),
            (
                RPC_TAG_BALANCE_BASE,
                u256_word(1_000_000 * WAD_U128).to_vec(),
            ),
            (
                RPC_TAG_BALANCE_BASE + 1,
                u256_word(1_000_000_000_000).to_vec(),
            ),
            (
                RPC_TAG_BALANCE_BASE + 2,
                u256_word(1_000_000_000_000).to_vec(),
            ),
        ],
        &BlockContext {
            block_number: 100,
            ..Default::default()
        },
    )
    .unwrap();
    let q = p
        .quote(&QuoteRequest::new(
            TOK_USDC,
            TOK_DAI,
            500_000_000_000,
            QuoteContext::direct(),
        ))
        .unwrap();
    // Balanced 3pool, D = 3e24, Ann = A * n = 600 in Curve's StableSwap3Pool.get_y.
    assert_eq!(q.amount_out_raw, 498_155_850_119_905_811_304_847);
    assert_curve_matches_quote(
        &p,
        TOK_USDC,
        TOK_DAI,
        6,
        18,
        1_000_000_000,
        QuoteContext::direct(),
        1e-5,
        1e-3,
        5e-2,
    );
}

#[test]
fn sibling_replacement_notifies_opted_in_rollback_hooks() {
    let mut s = seeded_v2_store();
    s.register_hook(
        HookConfig::new("rollback", Some(REG_KEY), TriggerCondition::AnyStateChange)
            .with_notify_on_rollback(true),
    );
    s.apply_block(&head_at(101, 2, Some(1)), &[v2_sync_log(2000)]);
    s.drain_triggers_into(&mut vec![]);
    s.apply_block(&head_at(101, 3, Some(1)), &[]);
    let mut events = vec![];
    s.drain_triggers_into(&mut events);
    assert_eq!(events.len(), 1);
    assert!(matches!(events[0].cause, TriggerCause::BranchSwitch));
}

#[test]
fn prop_amm_kind2_quadratic_exit_refund_matches_exact_budget_and_derivatives() {
    let mut snap = sample_prop_amm_snap(100);
    snap.tokens[0].bid_spread_units = 0;
    snap.tokens[0].volume_rate_units = 0;
    snap.tokens[1].ask_spread_units = 0;
    snap.tokens[1].price_usd = Some(1.0);
    snap.tokens[1].packed_price = encode_price_usd(1.0).unwrap();
    snap.tokens[1].physical_balance = 500_000 * WAD_U128;
    snap.tokens[1].accounted_units = 500_000 * WAD_U128;
    snap.tokens[1].wrapper_kind = 2;
    snap.tokens[1].wrapper_coeff_wad = 100_000_000_000_000_000;
    snap.tokens[1].wrapper_refund_permille = 1000;
    snap.categories[1].wrapper_target_micro_usd = 500_000_000_000;
    let p = PropAmmVenuePool::from_snapshot(REG_VENUE, "p", Arc::new(snap), UpdateMode::default());
    let q = p
        .quote(&QuoteRequest::new(
            TOK_USDC,
            TOK_WMON,
            91_000_000_000,
            QuoteContext::direct(),
        ))
        .unwrap();
    // Exact budget(100_000) = 0.9 * 100_000 + 0.5 * 2e-7 * 100_000^2 = 91_000.
    assert!(
        q.amount_out_raw <= 100_000 * WAD_U128,
        "output {} exceeded exact quadratic refund ceiling",
        q.amount_out_raw
    );
    assert!(
        q.amount_out_raw >= 99_999 * WAD_U128,
        "output {} unexpectedly far below 100,000",
        q.amount_out_raw
    );
    // Analytical composed curve derivatives (r0, r1, r2) must match numerical quotes too.
    assert_curve_matches_quote(
        &p,
        TOK_USDC,
        TOK_WMON,
        6,
        18,
        1_000_000_000,
        QuoteContext::direct(),
        1e-6,
        1e-3,
        5e-2,
    );
}

#[test]
fn dynamic_registry_replacement_updates_pair_routing_index() {
    let mut s = VenueStore::default();
    let decoder: PoolStateDecoder = Arc::new(|_| {
        let mut next = sample_prop_amm_snap(101);
        next.registry_generation += 1;
        next.tokens[1].address = TOK_DAI;
        Ok(next)
    });
    let pool = PropAmmVenuePool::from_snapshot(
        REG_VENUE,
        "p",
        Arc::new(sample_prop_amm_snap(100)),
        UpdateMode::default(),
    )
    .with_decoder(decoder);
    s.register_pool(Box::new(pool)).unwrap();
    s.seed_canonical(&head_at(100, 1, None));
    s.apply_block(&head_at(101, 2, Some(1)), &[]);
    let b = BlockContext {
        block_number: 101,
        proposal_key: s.active_proposal(),
        ..Default::default()
    };
    s.apply_rpc_responses(REG_KEY, &b, &[(RPC_TAG_GET_POOL_DATA, vec![])], 1000)
        .unwrap();
    let req = QuoteRequest::new(TOK_USDC, TOK_DAI, 1_000_000, QuoteContext::direct());
    assert!(s.quote(REG_KEY, &req).unwrap().amount_out_raw > 0);
    assert!(
        s.best_quote_for_pair(TOK_USDC, TOK_DAI, 1_000_000, &req.context)
            .is_some()
    );
}

#[test]
fn singleton_log_routing_clones_only_matching_pool() {
    #[derive(Clone)]
    struct Counted(ConcentratedLiquidityPool, Arc<AtomicUsize>);
    impl VenuePool for Counted {
        fn metadata(&self) -> &PoolMetadata {
            self.0.metadata()
        }
        fn is_ready(&self) -> bool {
            self.0.is_ready()
        }
        fn last_updated_block(&self) -> u64 {
            self.0.last_updated_block()
        }
        fn clone_box(&self) -> Box<dyn VenuePool> {
            self.1.fetch_add(1, Ordering::Relaxed);
            Box::new(self.clone())
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
            self.0.quote(req)
        }
        fn capacity(&self, i: [u8; 20], o: [u8; 20], ctx: &QuoteContext) -> Result<PoolCapacity> {
            self.0.capacity(i, o, ctx)
        }
        fn apply_log(&mut self, log: &ChainLog, b: &BlockContext) -> VenueDeltaOutcome {
            self.0.apply_log(log, b)
        }
    }
    let mut store = VenueStore::default();
    let clones = Arc::new(AtomicUsize::new(0));
    for id in 1..=128u8 {
        let p = ConcentratedLiquidityPool::new_v4(
            REG_VENUE,
            [id; 32],
            "pool",
            TokenInfo::new(TOK_USDC, 6),
            TokenInfo::new(TOK_USDT, 6),
            3000,
            60,
            UpdateMode::EventsOnly,
        )
        .with_state(U256::Q96, 0, 1_000_000, 100)
        .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
        store
            .register_pool(Box::new(Counted(p, Arc::clone(&clones))))
            .unwrap();
    }
    store.seed_canonical(&head_at(100, 1, None));
    let log = ChainLog {
        address: REG_VENUE,
        topics: vec![*TOPIC_V4_SWAP, [1; 32], addr_word([3; 20])],
        data: [
            i256_word(10),
            i256_word(-10),
            U256::Q96.to_be_bytes(),
            u256_word(1_000_000),
            i256_word(0),
            u256_word(1000),
        ]
        .concat(),
    };
    let out = store.apply_block(&head_at(101, 2, Some(1)), &[log]);
    assert_eq!(out.updated_pools.len(), 1);
    assert_eq!(clones.load(Ordering::Relaxed), 1);
}

#[test]
fn block_end_preserves_same_proposal_storage_and_skips_duplicate_log_replay() {
    let custom_key = PoolKey::Address([0x91; 20]);
    let v3_addr = [0x92; 20];
    let mut store = VenueStore::default();
    store
        .register_pool(Box::new(CustomLinearFeePool {
            meta: PoolMetadata::new(
                custom_key,
                VenueKind::Custom("linear".into()),
                "linear",
                vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_USDT, 6)],
            ),
            rate: 1.0,
            slippage_per_unit: 0.0,
            max_in_raw: 1_000,
            last_block: 100,
        }))
        .unwrap();
    let v3 = ConcentratedLiquidityPool::new_v3(
        v3_addr,
        "v3-dedup",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        3000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    store.register_pool(Box::new(v3)).unwrap();
    store.seed_canonical(&head_at(100, 1, None));

    // Provisional BlockStart (zero block_hash, no logs).
    let end = head_at(101, 2, Some(1));
    let mut start = end.clone();
    start.block_hash = [0; 32];
    store.apply_block(&start, &[]);

    // Mid-block storage write updates custom pool rate from 1.0 -> 2.0 on proposal 101.
    store.apply_storage_update(
        101,
        end.proposal_id,
        StorageUpdate {
            address: [0x91; 20],
            slot: u256_word(1),
            value: u256_word(20_000),
            tx_index: Some(0),
        },
    );
    assert_eq!(store.get_as::<CustomLinearFeePool>(custom_key).unwrap().rate, 2.0);

    // BlockEnd completes proposal 101 with final block_hash and a V3 Mint log (+500_000 liquidity).
    let mint_log = ChainLog {
        address: v3_addr,
        topics: vec![*TOPIC_V3_MINT, addr_word([1; 20]), i256_word(-60), i256_word(60)],
        data: [addr_word([1; 20]), u256_word(500_000), u256_word(0), u256_word(0)].concat(),
    };
    store.apply_block(&end, std::slice::from_ref(&mint_log));
    assert_eq!(
        store.get_as::<CustomLinearFeePool>(custom_key).unwrap().rate,
        2.0,
        "BlockEnd must preserve same-proposal storage writes"
    );
    assert_eq!(
        store
            .get_as::<ConcentratedLiquidityPool>(PoolKey::Address(v3_addr))
            .unwrap()
            .liquidity(),
        1_500_000
    );

    // Re-delivering the same completed BlockEnd must neither erase storage writes nor double-apply logs.
    store.apply_block(&end, &[mint_log]);
    assert_eq!(store.get_as::<CustomLinearFeePool>(custom_key).unwrap().rate, 2.0);
    assert_eq!(
        store
            .get_as::<ConcentratedLiquidityPool>(PoolKey::Address(v3_addr))
            .unwrap()
            .liquidity(),
        1_500_000,
        "duplicate BlockEnd redelivery must not double-apply incremental Mint logs"
    );
}

#[test]
fn failed_stateful_registration_preserves_duplicate_error_hooks_and_polls() {
    let mut store = VenueStore::default();
    let existing = ConstantProductV2Pool::new(
        [0x71; 20],
        "v2-existing",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        30,
        UpdateMode::RpcPoll {
            interval_blocks: 1,
            min_interval_ms: 0,
        },
    )
    .with_reserves(1_000, 1_000, 100);
    store.register_pool(Box::new(existing.clone())).unwrap();
    store.seed_canonical(&head_at(100, 1, None));
    store.apply_block(&head_at(101, 2, Some(1)), &[]);

    // Duplicate-key error takes precedence over multi-proposal stateful guard.
    let dup_err = store.register_pool(Box::new(existing)).unwrap_err();
    assert!(
        dup_err.to_string().contains("duplicate pool key"),
        "unexpected error: {dup_err}"
    );

    // Pre-bound hook and poll state remain untouched when a new stateful pool is rejected.
    let new_addr = [0x72; 20];
    let new_key = PoolKey::Address(new_addr);
    store.register_hook(HookConfig::new(
        "watch-new",
        Some(new_key),
        TriggerCondition::AnyStateChange,
    ));
    let polls_before = store.pools_due_for_rpc_poll(101, 10_000).len();
    let gen_before = store.generation();
    let candidate = ConstantProductV2Pool::new(
        new_addr,
        "v2-new",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        30,
        UpdateMode::RpcPoll {
            interval_blocks: 1,
            min_interval_ms: 0,
        },
    )
    .with_reserves(1_000, 2_000, 101);
    assert!(store.register_pool(Box::new(candidate.clone())).is_err());
    assert_eq!(store.generation(), gen_before);
    assert_eq!(store.index_of(new_key), None);
    assert_eq!(store.pools_due_for_rpc_poll(101, 10_000).len(), polls_before);
    assert!(!store.has_pending_triggers());

    // Subsequent empty registration still binds the pending hook and triggers upon hydration.
    let empty_new = ConstantProductV2Pool::new(
        new_addr,
        "v2-new",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        30,
        UpdateMode::EventsOnly,
    );
    store.register_pool(Box::new(empty_new)).unwrap();
    let ctx = BlockContext {
        block_number: 101,
        proposal_key: store.active_proposal(),
        ..Default::default()
    };
    assert!(
        store
            .update_pool_snapshot(new_key, Box::new(candidate), &ctx, 1_000)
            .unwrap()
    );
    assert!(store.has_pending_triggers());
}

#[test]
fn non_active_sole_proposal_rejects_stateful_registration() {
    let mut store = VenueStore::default();
    store.apply_block_with_activation(&head_at(100, 1, None), &[], false);
    assert_eq!(store.proposal_count(), 1);
    assert!(store.active_proposal().is_none());
    let pool = ConstantProductV2Pool::new(
        [0x73; 20],
        "v2-inactive",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        0,
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000, 2_000, 100);
    assert!(store.register_pool(Box::new(pool)).is_err());
    assert!(store.is_empty());
}

#[test]
fn knuth_d_mul_div_matches_bit_by_bit_reference() {
    fn sub256(a: U256, b: U256) -> U256 {
        let mut out = [0u64; 4];
        let mut borrow = 0i128;
        for (i, limb) in out.iter_mut().enumerate() {
            let diff = (a.0[i] as i128) - (b.0[i] as i128) - borrow;
            if diff < 0 {
                *limb = (diff + (1i128 << 64)) as u64;
                borrow = 1;
            } else {
                *limb = diff as u64;
                borrow = 0;
            }
        }
        U256(out)
    }

    fn ref_div_rem_u512_by_u256(rem: [u64; 8], d: U256) -> ([u64; 8], U256) {
        let mut q = [0u64; 8];
        let mut cur = U256::ZERO;
        for bit in (0..512).rev() {
            let carry_bit = (rem[bit / 64] >> (bit % 64)) & 1;
            let top = cur.0[3] >> 63;
            cur = U256([
                (cur.0[0] << 1) | carry_bit,
                (cur.0[1] << 1) | (cur.0[0] >> 63),
                (cur.0[2] << 1) | (cur.0[1] >> 63),
                (cur.0[3] << 1) | (cur.0[2] >> 63),
            ]);
            if top != 0 || cur >= d {
                cur = sub256(cur, d);
                q[bit / 64] |= 1u64 << (bit % 64);
            }
        }
        (q, cur)
    }

    fn ref_mul_div(a: U256, b: U256, d: U256, round_up: bool) -> Option<U256> {
        if d.is_zero() {
            return None;
        }
        let mut prod = [0u64; 8];
        for i in 0..4 {
            let mut carry = 0u128;
            for j in 0..4 {
                let sum = (a.0[i] as u128) * (b.0[j] as u128) + (prod[i + j] as u128) + carry;
                prod[i + j] = sum as u64;
                carry = sum >> 64;
            }
            prod[i + 4] = carry as u64;
        }
        let (q, r) = ref_div_rem_u512_by_u256(prod, d);
        if q[4] != 0 || q[5] != 0 || q[6] != 0 || q[7] != 0 {
            return None;
        }
        let mut out = U256([q[0], q[1], q[2], q[3]]);
        if round_up && !r.is_zero() {
            out = out.checked_add(U256::ONE)?;
        }
        Some(out)
    }

    let mut state = 0x1234_5678_9ABC_DEF0u64;
    let mut next_u64 = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state
    };

    let edge_triples = [
        (U256::MAX, U256::ONE, U256::ONE),
        (U256::MAX, U256::MAX, U256::MAX),
        (U256::MAX, U256::from_u128(2), U256::ONE),
        (U256::Q96, U256::Q96, U256::from_u128(1_000_000_000_000_000_000)),
        (
            U256([u64::MAX, u64::MAX, u64::MAX, 0]),
            U256([u64::MAX, 1, 0, 0]),
            U256([u64::MAX, u64::MAX, 1, 0]),
        ),
        // Classic D6 add-back trigger: divisor leading limb 0x8000...0000 with 0xffff... next limb.
        (
            U256([0, u64::MAX, u64::MAX, 0x7fff_ffff_ffff_ffff]),
            U256([0, 0, 1, 0]),
            U256([u64::MAX, u64::MAX, 0x8000_0000_0000_0000, 0]),
        ),
        (
            U256([u64::MAX, u64::MAX, u64::MAX, 0]),
            U256([u64::MAX, u64::MAX, 0, 0]),
            U256([1, u64::MAX, 0x8000_0000_0000_0000, 0]),
        ),
    ];
    for (a, b, d) in edge_triples {
        assert_eq!(U256::mul_div(a, b, d), ref_mul_div(a, b, d, false));
        assert_eq!(U256::mul_div_ceil(a, b, d), ref_mul_div(a, b, d, true));
    }

    for i in 0..2_000 {
        let a_limbs = (i % 4) + 1;
        let b_limbs = ((i / 4) % 4) + 1;
        let d_limbs = ((i / 16) % 4) + 1;
        let mut a = [0u64; 4];
        let mut b = [0u64; 4];
        let mut d = [0u64; 4];
        for limb in a.iter_mut().take(a_limbs) {
            *limb = next_u64();
        }
        for limb in b.iter_mut().take(b_limbs) {
            *limb = next_u64();
        }
        for limb in d.iter_mut().take(d_limbs) {
            *limb = next_u64();
        }
        if d == [0; 4] {
            d[0] = 1;
        }
        let ua = U256(a);
        let ub = U256(b);
        let ud = U256(d);
        assert_eq!(
            U256::mul_div(ua, ub, ud),
            ref_mul_div(ua, ub, ud, false),
            "mul_div mismatch on case {i}: a={ua:?}, b={ub:?}, d={ud:?}"
        );
        assert_eq!(
            U256::mul_div_ceil(ua, ub, ud),
            ref_mul_div(ua, ub, ud, true),
            "mul_div_ceil mismatch on case {i}: a={ua:?}, b={ub:?}, d={ud:?}"
        );
    }
}

#[test]
fn stableswap_and_cryptoswap_liquidity_events_request_rpc_refresh() {
    use carlo_venues::models::cryptoswap::{CryptoSwapPool, TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE};
    use carlo_venues::models::stableswap::{StableSwapPool, TOPIC_CURVE_ADD_LIQUIDITY_NG};

    let ss_addr = [0x81; 20];
    let mut ss = StableSwapPool::new(
        ss_addr,
        "curve-2pool",
        vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_USDT, 6)],
        200,
        4_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_balances(vec![1_000_000_000, 1_000_000_000], 100)
    .unwrap();
    let add_liq_log = ChainLog {
        address: ss_addr,
        topics: vec![*TOPIC_CURVE_ADD_LIQUIDITY_NG],
        data: vec![],
    };
    assert!(ss.metadata().subscribed_topics.contains(&TOPIC_CURVE_ADD_LIQUIDITY_NG));
    assert!(matches!(
        ss.apply_log(&add_liq_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::NeedsRpcRefresh(_)
    ));

    let cs_addr = [0x82; 20];
    let mut cs = CryptoSwapPool::new(
        cs_addr,
        "twocrypto",
        vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_WMON, 18)],
        400_000,
        145_000_000_000_000,
        3_000_000,
        30_000_000,
        230_000_000_000_000,
        UpdateMode::EventsOnly,
    )
    .unwrap()
    .with_state(vec![1_000_000_000, 1_000_000_000_000_000_000_000], vec![WAD_U128], 100)
    .unwrap();
    let rem_one_log = ChainLog {
        address: cs_addr,
        topics: vec![*TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE],
        data: vec![],
    };
    assert!(
        cs.metadata()
            .subscribed_topics
            .contains(&TOPIC_CRYPTO_REMOVE_LIQUIDITY_ONE)
    );
    assert!(matches!(
        cs.apply_log(&rem_one_log, &BlockContext { block_number: 101, ..Default::default() }),
        VenueDeltaOutcome::NeedsRpcRefresh(_)
    ));
}

#[test]
fn fit_orderbook_curve_fails_closed_when_first_rung_fails_and_hanji_bounds_decode() {
    use carlo_venues::models::hanji::{HanjiPool, RPC_TAG_HANJI_BIDS};
    use carlo_venues::models::sampled::fit_orderbook_curve;

    #[derive(Clone, Debug)]
    struct FailingQuoteBook(PoolMetadata);
    impl VenuePool for FailingQuoteBook {
        fn metadata(&self) -> &PoolMetadata {
            &self.0
        }
        fn is_ready(&self) -> bool {
            true
        }
        fn last_updated_block(&self) -> u64 {
            100
        }
        fn quote(&self, _req: &QuoteRequest) -> Result<VenueQuote> {
            anyhow::bail!("simulated quote failure")
        }
        fn curve(&self, _: [u8; 20], _: [u8; 20], _: &QuoteContext) -> Result<PoolCurve> {
            unreachable!()
        }
        fn capacity(&self, _: [u8; 20], _: [u8; 20], _: &QuoteContext) -> Result<PoolCapacity> {
            Ok(PoolCapacity {
                max_input_raw: 1_000_000,
                max_input_human: 1.0,
                max_output_raw: 1_000_000,
                max_output_human: 1.0,
                virtual_reserve_in: 1.0,
                virtual_reserve_out: 1.0,
                spot_rate: 1.0,
            })
        }
        fn clone_box(&self) -> Box<dyn VenuePool> {
            Box::new(self.clone())
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    let meta = PoolMetadata::new(
        PoolKey::Address([0x83; 20]),
        VenueKind::OrderBook,
        "failing-book",
        vec![TokenInfo::new(TOK_USDC, 6), TokenInfo::new(TOK_USDT, 6)],
    );
    let pool = FailingQuoteBook(meta);
    let cap = pool.capacity(TOK_USDC, TOK_USDT, &QuoteContext::direct()).unwrap();
    let curve = fit_orderbook_curve(
        &pool,
        TOK_USDC,
        TOK_USDT,
        &QuoteContext::direct(),
        cap,
        6,
        6,
        1,
        100_000,
        0,
    );
    assert_eq!(curve.max_input_raw, 0);
    assert_eq!(curve.max_output_raw, 0);
    assert_eq!(curve.r0, 0.0);

    // Malformed Hanji RPC payload claiming huge array length (100_000_000) in a 128-byte buffer
    // must fail cleanly with Err rather than attempting a huge Vec::with_capacity allocation!
    let mut hanji = HanjiPool::new(
        [0x84; 20],
        "hanji-bounds",
        TokenInfo::new(TOK_WMON, 18),
        TokenInfo::new(TOK_USDC, 6),
        1_000_000_000_000,
        1_000,
        5,
        UpdateMode::EventsOnly,
    )
    .unwrap();
    let mut payload = Vec::with_capacity(128);
    payload.extend_from_slice(&u256_word(64)); // prices_off
    payload.extend_from_slice(&u256_word(96)); // shares_off
    payload.extend_from_slice(&u256_word(100_000_000)); // absurd n_prices
    payload.extend_from_slice(&u256_word(100_000_000)); // absurd n_shares
    let err = hanji.apply_rpc_responses(
        &[(RPC_TAG_HANJI_BIDS, payload)],
        &BlockContext { block_number: 100, ..Default::default() },
    );
    assert!(err.is_err(), "oversized Hanji length must be rejected cleanly");
}

#[test]
fn concentrated_swap_stops_at_loaded_tick_bound_and_invalidates_capacity_cache() {
    let addr = [0x86; 20];
    let pool = ConcentratedLiquidityPool::new_v3(
        addr,
        "v3-bound",
        TokenInfo::new(TOK_USDC, 6),
        TokenInfo::new(TOK_USDT, 6),
        3_000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000_000, 100);
    let ctx = QuoteContext::direct();
    assert!(!pool.uses_virtual_depth());
    assert_eq!(
        pool.capacity(TOK_USDC, TOK_USDT, &ctx)
            .unwrap()
            .max_input_raw,
        0
    );
    let pool = pool.with_virtual_depth(true);
    assert!(pool.uses_virtual_depth());
    assert!(
        pool.capacity(TOK_USDC, TOK_USDT, &ctx)
            .unwrap()
            .max_input_raw
            > 0
    );
    let mut pool = pool.with_ticks([(-60, 1_000_000_000), (60, -1_000_000_000)]);
    assert!(!pool.uses_virtual_depth());
    let cap = pool
        .capacity(TOK_USDC, TOK_USDT, &QuoteContext::direct())
        .unwrap();
    assert!(cap.max_input_raw > 0);
    let huge = cap.max_input_raw.saturating_mul(100);
    let q = pool
        .quote(&QuoteRequest::new(TOK_USDC, TOK_USDT, huge, QuoteContext::direct()))
        .unwrap();
    assert!(q.partial_fill);
    assert!(
        q.consumed_in_raw <= cap.max_input_raw + 2,
        "consumed {} exceeded loaded-tick capacity {}",
        q.consumed_in_raw,
        cap.max_input_raw
    );

    let mint = ChainLog {
        address: addr,
        topics: vec![
            *TOPIC_V3_MINT,
            addr_word([0x01; 20]),
            i256_word(-60),
            i256_word(60),
        ],
        data: [
            addr_word([0x01; 20]).as_slice(),
            u256_word(1_000_000_000).as_slice(),
            u256_word(0).as_slice(),
            u256_word(0).as_slice(),
        ]
        .concat(),
    };
    let _ = pool.apply_log(&mint, &BlockContext { block_number: 101, ..Default::default() });
    let cap_after = pool.capacity(TOK_USDC, TOK_USDT, &QuoteContext::direct()).unwrap();
    assert!(
        cap_after.max_input_raw >= cap.max_input_raw.saturating_mul(2) - 4,
        "capacity cache must refresh after liquidity mutation: before={}, after={}",
        cap.max_input_raw,
        cap_after.max_input_raw
    );
}

#[test]
fn parallel_venue_store_block_tx_rpc_batch_and_pair_queries() {
    use carlo_core::compute::{ComputePool, ComputePoolConfig};
    use carlo_venues::models::v2::{RPC_TAG_GET_RESERVES, TOPIC_V2_SYNC};
    use std::sync::{Arc, Barrier};

    let tok_a = [0xaa; 20];
    let tok_b = [0xbb; 20];
    let tok_c = [0xcc; 20];

    let sync_log = |addr: [u8; 20], r0: u128, r1: u128| ChainLog {
        address: addr,
        topics: vec![*TOPIC_V2_SYNC],
        data: [u256_word(r0).as_slice(), u256_word(r1).as_slice()].concat(),
    };
    let rpc_reserves = |r0: u128, r1: u128| {
        let mut raw = Vec::with_capacity(96);
        raw.extend_from_slice(&u256_word(r0));
        raw.extend_from_slice(&u256_word(r1));
        raw.extend_from_slice(&u256_word(12345));
        raw
    };

    let build_store = |pool: ComputePool| {
        let mut store = VenueStore::default().with_compute_pool(pool);
        for i in 0..12u8 {
            let addr = [0x20 + i; 20];
            let (t0, t1) = match i % 3 {
                0 => (tok_a, tok_b),
                1 => (tok_b, tok_c),
                _ => (tok_a, tok_c),
            };
            let r0 = 1_000_000_000_000u128 + u128::from(i) * 50_000_000_000;
            let r1 = 2_000_000_000_000u128 + u128::from(i) * 75_000_000_000;
            store
                .register_pool(Box::new(
                    ConstantProductV2Pool::uniswap_v2(
                        addr,
                        format!("v2-{i}"),
                        TokenInfo::new(t0, 6),
                        TokenInfo::new(t1, 6),
                        UpdateMode::EventsOnly,
                    )
                    .with_reserves(r0, r1, 100),
                ))
                .unwrap();
        }
        let h100 = ChainBlockHead::new(100, [0x01; 32], None, 10);
        store.seed_canonical(&h100);
        store
    };

    let mut seq = build_store(ComputePool::inline());
    let mut par = build_store(ComputePool::new(ComputePoolConfig {
        workers: 4,
        min_batch: 2,
        ..ComputePoolConfig::default()
    }));

    // 1. Block touching all 12 pools, including TWO sequential logs for pool 0 & pool 3 to prove
    //    exact intra-pool chronological ordering is preserved while distinct pools run in parallel!
    let mut logs = Vec::new();
    for i in 0..12u8 {
        logs.push(sync_log(
            [0x20 + i; 20],
            1_100_000_000_000 + u128::from(i) * 10_000_000_000,
            2_500_000_000_000 + u128::from(i) * 20_000_000_000,
        ));
    }
    // Second mutations on pool 0 and pool 3 MUST overwrite their first logs.
    logs.push(sync_log([0x20; 20], 900_000_000_000, 3_600_000_000_000));
    logs.push(sync_log([0x23; 20], 800_000_000_000, 4_000_000_000_000));

    let h101 = ChainBlockHead::new(101, [0x02; 32], Some([0x01; 32]), 10);
    let out_seq = seq.apply_block(&h101, &logs);
    let out_par = par.apply_block(&h101, &logs);
    assert_eq!(out_seq.updated_pools.len(), 12);
    assert_eq!(out_par.updated_pools.len(), 12);

    let ctx = QuoteContext::direct();
    let amt = 10_000_000u128;
    for i in 0..12u8 {
        let key = PoolKey::Address([0x20 + i; 20]);
        let (t0, t1) = match i % 3 {
            0 => (tok_a, tok_b),
            1 => (tok_b, tok_c),
            _ => (tok_a, tok_c),
        };
        let qs = seq.quote(key, &QuoteRequest::new(t0, t1, amt, ctx)).unwrap();
        let qp = par.quote(key, &QuoteRequest::new(t0, t1, amt, ctx)).unwrap();
        assert_eq!(qs.amount_out_raw, qp.amount_out_raw);
    }

    // 2. Mid-block apply_tx_logs touching 8 pools in parallel matches inline bit-for-bit.
    let h102 = ChainBlockHead::new(102, [0x03; 32], Some([0x02; 32]), 10);
    seq.begin_mid_block(&h102);
    par.begin_mid_block(&h102);
    let tx_logs: Vec<ChainLog> = (0..8u8)
        .map(|i| {
            sync_log(
                [0x20 + i; 20],
                1_500_000_000_000,
                3_000_000_000_000 + u128::from(i) * 50_000_000_000,
            )
        })
        .collect();
    let blk102 = BlockContext {
        block_number: 102,
        proposal_key: Some(ProposalKey::from_head(&h102)),
        timestamp: 0,
        base_fee_wei: 10,
    };
    let _ = seq.apply_tx_logs(&blk102, Some(ProposalKey::from_head(&h101)), Some(1), &tx_logs);
    let _ = par.apply_tx_logs(&blk102, Some(ProposalKey::from_head(&h101)), Some(1), &tx_logs);
    let vs = seq.proposal_view(ProposalKey::from_head(&h102)).unwrap();
    let vp = par.proposal_view(ProposalKey::from_head(&h102)).unwrap();
    for i in 0..8u8 {
        let key = PoolKey::Address([0x20 + i; 20]);
        let (t0, t1) = match i % 3 {
            0 => (tok_a, tok_b),
            1 => (tok_b, tok_c),
            _ => (tok_a, tok_c),
        };
        assert_eq!(
            vs.quote(key, &QuoteRequest::new(t0, t1, amt, ctx))
                .unwrap()
                .amount_out_raw,
            vp.quote(key, &QuoteRequest::new(t0, t1, amt, ctx))
                .unwrap()
                .amount_out_raw
        );
    }

    // 3. Parallel apply_rpc_responses_batch commits 10 pools in one CoW snapshot generation.
    let gen_before = par.generation();
    let rpc_batch: Vec<carlo_venues::VenueRpcPoolUpdate> = (0..10u8)
        .map(|i| {
            (
                PoolKey::Address([0x20 + i; 20]),
                vec![(
                    RPC_TAG_GET_RESERVES,
                    rpc_reserves(
                        2_000_000_000_000,
                        4_000_000_000_000 + u128::from(i) * 100_000_000_000,
                    ),
                )],
            )
        })
        .collect();
    let blk101 = BlockContext {
        block_number: 101,
        proposal_key: Some(ProposalKey::from_head(&h101)),
        timestamp: 0,
        base_fee_wei: 10,
    };
    let res_seq = seq.apply_rpc_responses_batch(&blk101, &rpc_batch, 1_000);
    let res_par = par.apply_rpc_responses_batch(&blk101, &rpc_batch, 1_000);
    assert_eq!(res_seq.len(), 10);
    assert_eq!(res_par.len(), 10);
    assert!(res_par.iter().all(|(_, r)| matches!(r, Ok(true))));
    assert_eq!(
        par.generation(),
        gen_before + 1,
        "batch RPC commit should publish a single CoW generation"
    );

    // 4. Parallel pair queries (unordered + sorted + batch multi-pair) match inline results.
    for &(ti, to) in &[(tok_a, tok_b), (tok_b, tok_c), (tok_a, tok_c)] {
        let bs = seq.best_quote_for_pair(ti, to, amt, &ctx).unwrap();
        let bp = par.best_quote_for_pair(ti, to, amt, &ctx).unwrap();
        assert_eq!(bs.quote.amount_out_raw, bp.quote.amount_out_raw);
        let cs = seq.curves_for_pair(ti, to, &ctx);
        let cp = par.curves_for_pair(ti, to, &ctx);
        let cu = par.curves_for_pair_unordered(ti, to, &ctx);
        assert_eq!(cs.len(), cp.len());
        assert_eq!(cs.len(), cu.len());
        assert!((cs[0].1.r0 - cp[0].1.r0).abs() < 1e-12);
    }
    let reqs = [(tok_a, tok_b, amt), (tok_b, tok_c, amt), (tok_a, tok_c, amt)];
    let multi_seq = seq.best_quotes_for_pairs_par(&reqs, &ctx);
    let multi_par = par.best_quotes_for_pairs_par(&reqs, &ctx);
    for (a, b) in multi_seq.iter().zip(multi_par.iter()) {
        assert_eq!(
            a.unwrap().quote.amount_out_raw,
            b.unwrap().quote.amount_out_raw
        );
    }
    let pairs = [(tok_a, tok_b), (tok_b, tok_c), (tok_a, tok_c)];
    let curves_multi = par.curves_for_pairs_par(&pairs, &ctx);
    assert_eq!(curves_multi.len(), 3);
    assert!(curves_multi.iter().all(|v| v.len() == 4));

    // 5. Prove genuine concurrent multi-thread execution across 4 pools in apply_block via Barrier.
    #[derive(Clone)]
    struct BarrierPool {
        meta: PoolMetadata,
        barrier: Arc<Barrier>,
        hits: u64,
        last_block: u64,
    }
    impl VenuePool for BarrierPool {
        fn metadata(&self) -> &PoolMetadata {
            &self.meta
        }
        fn is_ready(&self) -> bool {
            true
        }
        fn last_updated_block(&self) -> u64 {
            self.last_block
        }
        fn quote(&self, req: &QuoteRequest) -> anyhow::Result<VenueQuote> {
            Ok(VenueQuote {
                amount_in_raw: req.amount_in_raw,
                consumed_in_raw: req.amount_in_raw,
                amount_out_raw: req.amount_in_raw,
                effective_rate: 1.0,
                marginal_rate: 1.0,
                fee_bps: 0.0,
                gas_estimate: 50_000,
                steps_crossed: 0,
                partial_fill: false,
            })
        }
        fn curve(
            &self,
            _token_in: [u8; 20],
            _token_out: [u8; 20],
            _ctx: &QuoteContext,
        ) -> anyhow::Result<PoolCurve> {
            Ok(PoolCurve {
                r0: 1.0,
                r1: 0.0,
                r2: 0.0,
                max_input_raw: 1_000_000,
                max_input_human: 1.0,
                max_output_raw: 1_000_000,
                input_decimals: 6,
                output_decimals: 6,
                gas_base: 50_000,
                gas_per_step: 0,
            })
        }
        fn capacity(
            &self,
            _token_in: [u8; 20],
            _token_out: [u8; 20],
            _ctx: &QuoteContext,
        ) -> anyhow::Result<PoolCapacity> {
            Ok(PoolCapacity {
                max_input_raw: 1_000_000,
                max_input_human: 1.0,
                max_output_raw: 1_000_000,
                max_output_human: 1.0,
                virtual_reserve_in: 1.0,
                virtual_reserve_out: 1.0,
                spot_rate: 1.0,
            })
        }
        fn apply_log(&mut self, _log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
            self.barrier.wait();
            self.hits += 1;
            self.last_block = block.block_number;
            VenueDeltaOutcome::Updated { event_tag: None }
        }
        fn clone_box(&self) -> Box<dyn VenuePool> {
            Box::new(self.clone())
        }
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    let barrier = Arc::new(Barrier::new(4));
    let mut conc_store = VenueStore::default().with_compute_pool(ComputePool::new(
        ComputePoolConfig {
            workers: 4,
            min_batch: 2,
            ..ComputePoolConfig::default()
        },
    ));
    let mut barrier_logs = Vec::new();
    for i in 0..4u8 {
        let addr = [0x90 + i; 20];
        let meta = PoolMetadata::new(
            PoolKey::Address(addr),
            VenueKind::Custom("barrier".to_owned()),
            format!("barrier-{i}"),
            vec![TokenInfo::new(tok_a, 6), TokenInfo::new(tok_b, 6)],
        );
        conc_store
            .register_pool(Box::new(BarrierPool {
                meta,
                barrier: Arc::clone(&barrier),
                hits: 0,
                last_block: 1,
            }))
            .unwrap();
        barrier_logs.push(ChainLog {
            address: addr,
            topics: vec![[0x55; 32]],
            data: vec![],
        });
    }
    let b1 = ChainBlockHead::new(2, [0x44; 32], None, 10);
    let res = conc_store.apply_block(&b1, &barrier_logs);
    assert_eq!(res.updated_pools.len(), 4);
    for i in 0..4u8 {
        let p = conc_store
            .get_as::<BarrierPool>(PoolKey::Address([0x90 + i; 20]))
            .unwrap();
        assert_eq!(p.hits, 1);
    }
}

#[test]
fn inline_rpc_batch_commits_single_generation_and_parallel_best_quote_tie_breaks() {
    use carlo_core::compute::{ComputePool, ComputePoolConfig};
    use carlo_venues::models::v2::RPC_TAG_GET_RESERVES;

    let tok_a = [0xaa; 20];
    let tok_b = [0xbb; 20];
    let rpc_reserves = |r0: u128, r1: u128| -> Vec<u8> {
        let mut out = Vec::with_capacity(96);
        out.extend_from_slice(&U256::from_u128(r0).to_be_bytes());
        out.extend_from_slice(&U256::from_u128(r1).to_be_bytes());
        out.extend_from_slice(&U256::from_u128(0).to_be_bytes());
        out
    };

    // 1. Default inline VenueStore::apply_rpc_responses_batch across 10 pools publishes EXACTLY 1
    //    CoW snapshot generation (not 10 partial publications).
    let mut inline_store = VenueStore::default();
    let mut rpc_batch: Vec<carlo_venues::VenueRpcPoolUpdate> = Vec::new();
    for i in 0..10u8 {
        let addr = [0x30 + i; 20];
        inline_store
            .register_pool(Box::new(
                ConstantProductV2Pool::uniswap_v2(
                    addr,
                    format!("inline-v2-{i}"),
                    TokenInfo::new(tok_a, 6),
                    TokenInfo::new(tok_b, 6),
                    UpdateMode::EventsOnly,
                )
                .with_reserves(1_000_000_000_000, 1_000_000_000_000, 100),
            ))
            .unwrap();
        rpc_batch.push((
            PoolKey::Address(addr),
            vec![(
                RPC_TAG_GET_RESERVES,
                rpc_reserves(2_000_000_000_000, 3_000_000_000_000),
            )],
        ));
    }
    inline_store.seed_canonical(&ChainBlockHead::new(100, [0x01; 32], None, 10));
    let gen_before = inline_store.generation();
    let blk101 = BlockContext {
        block_number: 101,
        timestamp: 101,
        proposal_key: None,
        base_fee_wei: 10,
    };
    let outcomes = inline_store.apply_rpc_responses_batch(&blk101, &rpc_batch, 101_000);
    assert_eq!(outcomes.len(), 10);
    assert!(outcomes.iter().all(|(_, r)| matches!(r, Ok(true))));
    assert_eq!(
        inline_store.generation(),
        gen_before + 1,
        "inline apply_rpc_responses_batch must publish all updated pools in one CoW generation"
    );

    // 2. Parallel best_quote_for_pair across 40 equal-rate pools breaks ties deterministically by
    //    lowest PoolIdx, matching VenueBranchSnapshot::best_quote_for_pair on every run.
    let mut par_store = VenueStore::default().with_compute_pool(ComputePool::new(
        ComputePoolConfig {
            workers: 4,
            min_batch: 4,
            ..ComputePoolConfig::default()
        },
    ));
    for i in 0..40u8 {
        let addr = [0x60 + i; 20];
        // Pools 0..7 are slightly worse; pools 8..39 all tie with identical best reserves!
        let r1 = if i < 8 {
            1_000_000_000_000
        } else {
            5_000_000_000_000
        };
        par_store
            .register_pool(Box::new(
                ConstantProductV2Pool::uniswap_v2(
                    addr,
                    format!("tie-v2-{i}"),
                    TokenInfo::new(tok_a, 6),
                    TokenInfo::new(tok_b, 6),
                    UpdateMode::EventsOnly,
                )
                .with_reserves(1_000_000_000_000, r1, 100),
            ))
            .unwrap();
    }
    par_store.seed_canonical(&ChainBlockHead::new(100, [0x02; 32], None, 10));
    let snap = par_store.snapshot_reader().load();
    let ctx = QuoteContext::default();
    let expected = snap
        .best_quote_for_pair(tok_a, tok_b, 1_000_000, &ctx)
        .unwrap();
    assert_eq!(expected.pool_idx, PoolIdx(8));
    for _ in 0..16 {
        let got = par_store
            .best_quote_for_pair(tok_a, tok_b, 1_000_000, &ctx)
            .unwrap();
        assert_eq!(got.pool_idx, expected.pool_idx);
        assert_eq!(got.pool_key, expected.pool_key);
        assert_eq!(got.quote.amount_out_raw, expected.quote.amount_out_raw);
    }
}
