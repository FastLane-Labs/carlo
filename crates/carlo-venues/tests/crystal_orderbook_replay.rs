use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::math::encode_address_word;
use carlo_venues::models::crystal::{
    CRYSTAL_FEE_SCALE, CrystalEventBookConfig, CrystalPool, RPC_TAG_CRYSTAL_BUY_BASE,
    RPC_TAG_CRYSTAL_SELL_BASE, TOPIC_CRYSTAL_FILL, TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED,
    TOPIC_CRYSTAL_ORDERS_UPDATED, TOPIC_CRYSTAL_SYNC, TOPIC_CRYSTAL_TRADE,
};
use carlo_venues::{
    BlockContext, PoolKey, QuoteContext, QuoteRequest, TokenInfo, U256, UpdateMode, VenuePool,
    VenueStore,
};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};

const FIXTURE_JSON: &str = include_str!("fixtures/crystal_orderbook_replay.json");

#[derive(Deserialize)]
struct Fixture {
    provenance: Provenance,
    mainnet_capture: MainnetCapture,
    synthetic_multi_market_replay: SyntheticReplay,
}

#[derive(Deserialize)]
struct Provenance {
    contract_commit: String,
    chain_id: u64,
    exchange_address: String,
    primary_market_address: String,
}

#[derive(Deserialize)]
struct MainnetCapture {
    kind: String,
    chain_id: u64,
    exchange_address: String,
    market: MarketSpec,
    seed_block: u64,
    seed_bids: Vec<[String; 2]>,
    seed_asks: Vec<[String; 2]>,
    events: Vec<MainnetCaptureEvent>,
}

#[derive(Deserialize)]
struct MainnetCaptureEvent {
    block_number: u64,
    block_hash: String,
    transaction_hash: String,
    logs: Vec<FixtureLog>,
    expected_bids: Vec<[String; 2]>,
    expected_asks: Vec<[String; 2]>,
    verified_fill: Option<VerifiedMainnetFill>,
}

#[derive(Deserialize)]
struct VerifiedMainnetFill {
    maker_is_bid: bool,
    price_raw: String,
    fill_quote_raw: String,
    remaining_raw: String,
    maker_received_base_raw: String,
    taker_net_quote_out_raw: String,
}

#[derive(Deserialize)]
struct SyntheticReplay {
    kind: String,
    exchange_address: String,
    markets: Vec<SyntheticMarket>,
    blocks: Vec<FixtureBlock>,
}

#[derive(Deserialize)]
struct MarketSpec {
    symbol: String,
    address: String,
    base_address: String,
    quote_address: String,
    base_decimals: u8,
    quote_decimals: u8,
    market_type: u8,
    tick_size: String,
    max_price: String,
    scale_factor: String,
    taker_fee_1e5: u32,
    maker_rebate_1e5: u32,
    min_size: String,
    is_amm_enabled: bool,
}

#[derive(Deserialize)]
struct SyntheticMarket {
    #[serde(flatten)]
    spec: MarketSpec,
    seed_bids: Vec<[String; 2]>,
    seed_asks: Vec<[String; 2]>,
}

#[derive(Deserialize)]
struct FixtureBlock {
    block_number: u64,
    logs: Vec<FixtureLog>,
    expected: HashMap<String, ExpectedMarketState>,
}

#[derive(Deserialize)]
struct FixtureLog {
    address: String,
    topics: Vec<String>,
    data: String,
}

#[derive(Deserialize)]
struct ExpectedMarketState {
    bids: Vec<[String; 2]>,
    asks: Vec<[String; 2]>,
    snapshot_abi: Option<String>,
    taker_fee_1e5: u32,
    maker_rebate_1e5: u32,
    min_size: String,
}

fn decode_hex(hex: &str) -> Vec<u8> {
    let clean = hex.strip_prefix("0x").unwrap_or(hex);
    assert!(clean.len().is_multiple_of(2), "odd hex length: {hex}");
    (0..clean.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&clean[i..i + 2], 16).expect("valid hex byte"))
        .collect()
}

fn encode_hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(2 + bytes.len() * 2);
    s.push_str("0x");
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn decode_addr(hex: &str) -> [u8; 20] {
    decode_hex(hex)
        .try_into()
        .expect("20-byte ethereum address")
}

fn decode_h256(hex: &str) -> [u8; 32] {
    decode_hex(hex).try_into().expect("32-byte topic")
}

fn parse_u128(s: &str) -> u128 {
    s.parse::<u128>().expect("valid decimal u128")
}

fn parse_levels(levels: &[[String; 2]]) -> BTreeMap<u128, u128> {
    levels
        .iter()
        .map(|[p, s]| (parse_u128(p), parse_u128(s)))
        .collect()
}

fn head_with_id(block_number: u64, id: u8, parent: Option<u8>) -> ChainBlockHead {
    let mut hash = [0u8; 32];
    hash[31] = id;
    hash[30] = (block_number & 0xff) as u8;
    let parent_hash = parent.map(|p| {
        let mut ph = [0u8; 32];
        ph[31] = p;
        ph[30] = ((block_number - 1) & 0xff) as u8;
        ph
    });
    let mut head = ChainBlockHead::new(block_number, hash, parent_hash, 1);
    head.timestamp = Some(1_700_000_000 + block_number);
    head.proposal_id = Some(hash);
    head
}

fn encode_order_word(flag: u8, price_raw: u128, order_id: u64, size_raw: u128) -> [u8; 32] {
    let mut w = [0u8; 32];
    w[0] = flag << 4;
    let p_bytes = price_raw.to_be_bytes();
    assert!(p_bytes[..6].iter().all(|&b| b == 0));
    w[1..11].copy_from_slice(&p_bytes[6..16]);
    let id_bytes = order_id.to_be_bytes();
    assert_eq!(id_bytes[0], 0);
    w[11..18].copy_from_slice(&id_bytes[1..8]);
    let s_bytes = size_raw.to_be_bytes();
    assert!(s_bytes[..2].iter().all(|&b| b == 0));
    w[18..32].copy_from_slice(&s_bytes[2..16]);
    w
}

fn make_orders_updated_log_for_owner(
    exchange: [u8; 20],
    market: [u8; 20],
    owner: [u8; 20],
    words: &[[u8; 32]],
) -> ChainLog {
    let mut data = Vec::with_capacity(64 + words.len() * 32);
    data.extend_from_slice(&U256::from_u64(32).to_be_bytes());
    data.extend_from_slice(&U256::from_u64((words.len() * 32) as u64).to_be_bytes());
    for w in words {
        data.extend_from_slice(w);
    }
    ChainLog {
        address: exchange,
        topics: vec![
            *TOPIC_CRYSTAL_ORDERS_UPDATED,
            encode_address_word(market),
            encode_address_word(owner),
        ],
        data,
    }
}

fn make_orders_updated_log(
    exchange: [u8; 20],
    market: [u8; 20],
    words: &[[u8; 32]],
) -> ChainLog {
    make_orders_updated_log_for_owner(exchange, market, [0x11; 20], words)
}

#[allow(clippy::too_many_arguments)]
fn make_fill_log_for_owner(
    exchange: [u8; 20],
    market: [u8; 20],
    owner: [u8; 20],
    taker_is_sell: bool,
    price_raw: u128,
    order_id: u64,
    remaining_raw: u128,
    received_raw: u128,
    fill_raw: u128,
) -> ChainLog {
    let mut data = Vec::with_capacity(64);
    let mut fill_info = [0u8; 32];
    fill_info[0] = if taker_is_sell { 0x10 } else { 0x00 };
    let p_bytes = price_raw.to_be_bytes();
    fill_info[1..11].copy_from_slice(&p_bytes[6..16]);
    let id_bytes = order_id.to_be_bytes();
    fill_info[11..18].copy_from_slice(&id_bytes[1..8]);
    let rem_bytes = remaining_raw.to_be_bytes();
    fill_info[18..32].copy_from_slice(&rem_bytes[2..16]);
    data.extend_from_slice(&fill_info);
    data.extend_from_slice(&received_raw.to_be_bytes());
    data.extend_from_slice(&fill_raw.to_be_bytes());
    ChainLog {
        address: exchange,
        topics: vec![
            *TOPIC_CRYSTAL_FILL,
            encode_address_word(market),
            encode_address_word(owner),
        ],
        data,
    }
}

#[allow(clippy::too_many_arguments)]
fn make_fill_log(
    exchange: [u8; 20],
    market: [u8; 20],
    taker_is_sell: bool,
    price_raw: u128,
    order_id: u64,
    remaining_raw: u128,
    received_raw: u128,
    fill_raw: u128,
) -> ChainLog {
    make_fill_log_for_owner(
        exchange,
        market,
        [0x11; 20],
        taker_is_sell,
        price_raw,
        order_id,
        remaining_raw,
        received_raw,
        fill_raw,
    )
}

fn make_market_params_log(
    exchange: [u8; 20],
    market: [u8; 20],
    min_size: u128,
    taker_fee_1e5: u32,
    maker_rebate_1e5: u32,
    creator_fee: u8,
    is_amm_enabled: bool,
) -> ChainLog {
    let mut data = Vec::with_capacity(7 * 32);
    data.extend_from_slice(&encode_address_word([0x22; 20]));
    data.extend_from_slice(&U256::from_u128(min_size).to_be_bytes());
    data.extend_from_slice(&U256::from_u64(u64::from(taker_fee_1e5)).to_be_bytes());
    data.extend_from_slice(&U256::from_u64(u64::from(maker_rebate_1e5)).to_be_bytes());
    data.extend_from_slice(&U256::from_u64(u64::from(creator_fee)).to_be_bytes());
    data.extend_from_slice(&U256::from_u64(u64::from(is_amm_enabled)).to_be_bytes());
    data.extend_from_slice(&U256::ONE.to_be_bytes()); // isCanonical = true
    ChainLog {
        address: exchange,
        topics: vec![
            *TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED,
            encode_address_word(market),
        ],
        data,
    }
}

fn make_sync_log(exchange: [u8; 20], market: [u8; 20], r0: u128, r1: u128) -> ChainLog {
    let mut data = Vec::with_capacity(64);
    data.extend_from_slice(&U256::from_u128(r0).to_be_bytes());
    data.extend_from_slice(&U256::from_u128(r1).to_be_bytes());
    ChainLog {
        address: exchange,
        topics: vec![*TOPIC_CRYSTAL_SYNC, encode_address_word(market)],
        data,
    }
}

fn encode_m1_snapshot_abi(
    bids: &BTreeMap<u128, u128>,
    asks: &BTreeMap<u128, u128>,
    cfg: &CrystalEventBookConfig,
) -> String {
    let highest_bid = bids.last_key_value().map_or(0, |(&p, _)| p);
    let lowest_ask = asks.first_key_value().map_or(cfg.max_price, |(&p, _)| p);
    let bid_tick = cfg.tick(highest_bid).unwrap();
    let ask_tick = cfg.tick(lowest_ask).unwrap();

    let mut bid_bytes = Vec::new();
    for (&p, &s) in bids.iter().rev() {
        if bid_bytes.len() / 32 >= 100 || bid_tick - cfg.tick(p).unwrap() >= 100 {
            break;
        }
        bid_bytes.extend_from_slice(&p.to_be_bytes());
        bid_bytes.extend_from_slice(&s.to_be_bytes());
    }
    let mut ask_bytes = Vec::new();
    for (&p, &s) in asks {
        if ask_bytes.len() / 32 >= 100 || cfg.tick(p).unwrap() - ask_tick >= 100 {
            break;
        }
        ask_bytes.extend_from_slice(&p.to_be_bytes());
        ask_bytes.extend_from_slice(&s.to_be_bytes());
    }

    let mut raw = Vec::new();
    for x in [
        highest_bid,
        lowest_ask,
        128u128,
        160u128 + bid_bytes.len() as u128,
        bid_bytes.len() as u128,
    ] {
        raw.extend_from_slice(&U256::from_u128(x).to_be_bytes());
    }
    raw.extend_from_slice(&bid_bytes);
    raw.extend_from_slice(&U256::from_u128(ask_bytes.len() as u128).to_be_bytes());
    raw.extend_from_slice(&ask_bytes);
    encode_hex(&raw)
}

fn build_event_pool(exchange: [u8; 20], m: &MarketSpec) -> CrystalPool {
    let cfg = CrystalEventBookConfig {
        market_type: m.market_type,
        tick_size: parse_u128(&m.tick_size),
        max_price: parse_u128(&m.max_price),
        scale_factor: parse_u128(&m.scale_factor),
        taker_fee_1e5: m.taker_fee_1e5,
        maker_rebate_1e5: m.maker_rebate_1e5,
        min_size: parse_u128(&m.min_size),
        is_amm_enabled: m.is_amm_enabled,
    };
    CrystalPool::new(
        decode_addr(&m.address),
        exchange,
        format!("crystal-{}", m.symbol),
        TokenInfo::new(decode_addr(&m.base_address), m.base_decimals),
        TokenInfo::new(decode_addr(&m.quote_address), m.quote_decimals),
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .expect("valid CrystalEventBookConfig")
}

#[test]
fn recorded_mainnet_capture_replay_and_exact_settlement_parity() {
    let fixture: Fixture = serde_json::from_str(FIXTURE_JSON).expect("parse replay fixture");
    assert_eq!(
        fixture.provenance.contract_commit,
        "0c0ecd74f87e479a6b9087e5a434aa59092c38b4"
    );
    assert_eq!(fixture.provenance.chain_id, 143);

    let mc = &fixture.mainnet_capture;
    assert_eq!(mc.kind, "recorded_mainnet_capture");
    assert_eq!(mc.chain_id, 143);
    assert_eq!(mc.exchange_address, fixture.provenance.exchange_address);
    assert_eq!(mc.market.address, fixture.provenance.primary_market_address);

    let exchange = decode_addr(&mc.exchange_address);
    let base = decode_addr(&mc.market.base_address);
    let quote = decode_addr(&mc.market.quote_address);
    let mut pool = build_event_pool(exchange, &mc.market)
        .with_seeded_event_book(
            parse_levels(&mc.seed_bids),
            parse_levels(&mc.seed_asks),
            mc.seed_block,
        )
        .unwrap();

    // Verify the verbatim Monad Mainnet Fill math against CrystalMarket.sol before applying the fill:
    // Selling 250 MON into the top 5 USDC bid at 24_000_000 consumes the exact onchain transferAmount
    // (208_343_750_520_859_376_301 wei) and pays the exact onchain ERC-20 output (4_998_500 micro-USDC).
    let fill_ev = mc
        .events
        .iter()
        .find_map(|e| e.verified_fill.as_ref())
        .expect("verified mainnet fill");
    assert!(fill_ev.maker_is_bid);
    assert_eq!(parse_u128(&fill_ev.remaining_raw), 0);
    let expected_base_in = parse_u128(&fill_ev.maker_received_base_raw);
    let expected_net_quote_out = parse_u128(&fill_ev.taker_net_quote_out_raw);
    let fill_quote_raw = parse_u128(&fill_ev.fill_quote_raw);
    let top_price_raw = parse_u128(&fill_ev.price_raw);

    let single_level = build_event_pool(exchange, &mc.market)
        .with_seeded_event_book([(top_price_raw, fill_quote_raw)], [], mc.seed_block)
        .unwrap();
    let ctx = QuoteContext::direct();
    let cap = single_level.capacity(base, quote, &ctx).unwrap();
    assert_eq!(cap.max_input_raw, expected_base_in);
    assert_eq!(cap.max_output_raw, expected_net_quote_out);
    let sweep = single_level
        .quote(&QuoteRequest::new(base, quote, 250_000_000_000_000_000_000, ctx))
        .unwrap();
    assert_eq!(sweep.consumed_in_raw, expected_base_in);
    assert_eq!(sweep.amount_out_raw, expected_net_quote_out);
    assert!(sweep.partial_fill);

    // Boundary check at exact `transferAmount`: due to integer floor truncation in
    // `_canFillRemaining`, 1 raw quote atom stays unconsumed (`4_999_999` gross).
    let boundary = single_level
        .quote(&QuoteRequest::new(base, quote, expected_base_in, ctx))
        .unwrap();
    assert_eq!(boundary.consumed_in_raw, expected_base_in);
    assert_eq!(
        boundary.amount_out_raw,
        ((fill_quote_raw - 1) * u128::from(mc.market.taker_fee_1e5)) / u128::from(CRYSTAL_FEE_SCALE)
    );
    assert!(!boundary.partial_fill);

    // Replay the verbatim Monad Mainnet logs (OrdersUpdated at block 106389061; Fill + Trade at 106390109).
    for ev in &mc.events {
        assert_eq!(decode_h256(&ev.block_hash).len(), 32);
        assert_eq!(decode_h256(&ev.transaction_hash).len(), 32);
        let bctx = BlockContext {
            block_number: ev.block_number,
            proposal_key: Some(ProposalKey(decode_h256(&ev.block_hash))),
            timestamp: 0,
            base_fee_wei: 0,
        };
        for l in &ev.logs {
            let log = ChainLog {
                address: decode_addr(&l.address),
                topics: l.topics.iter().map(|t| decode_h256(t)).collect(),
                data: decode_hex(&l.data),
            };
            let outcome = pool.apply_log(&log, &bctx);
            assert!(
                !matches!(outcome, carlo_venues::VenueDeltaOutcome::NeedsRpcRefresh(_)),
                "unexpected invalidation on mainnet block {}",
                ev.block_number
            );
        }
        assert!(pool.is_ready());
        assert_eq!(pool.raw_bids().unwrap(), &parse_levels(&ev.expected_bids));
        assert_eq!(pool.raw_asks().unwrap(), &parse_levels(&ev.expected_asks));
    }
}

#[test]
fn synthetic_multi_market_fixture_replay_matches_reference_levels_every_block() {
    let fixture: Fixture = serde_json::from_str(FIXTURE_JSON).expect("parse replay fixture");
    let synth = &fixture.synthetic_multi_market_replay;
    assert_eq!(synth.kind, "synthetic_edge_case_oracle");

    let exchange = decode_addr(&synth.exchange_address);
    let m1 = &synth.markets[0];
    let m2 = &synth.markets[1];
    let k1 = PoolKey::Address(decode_addr(&m1.spec.address));
    let k2 = PoolKey::Address(decode_addr(&m2.spec.address));

    // Verify topic hashes match Solidity event signatures.
    assert_eq!(
        encode_hex(&*TOPIC_CRYSTAL_ORDERS_UPDATED),
        "0x7ebb55d14fb18179d0ee498ab0f21c070fad7368e44487d51cdac53d6f74812c"
    );
    assert_eq!(
        encode_hex(&*TOPIC_CRYSTAL_FILL),
        "0xa195980963150be5fcca4acd6a80bf5a9de7f9c862258501b7c705e7d2c2d2f4"
    );
    assert_eq!(
        encode_hex(&*TOPIC_CRYSTAL_TRADE),
        "0x9adcf0ad0cda63c4d50f26a48925cf6405df27d422a39c456b5f03f661c82982"
    );

    // Two-step runtime hydration: register unseeded branch-neutral event pools, seed canonical
    // block 1000, then hydrate both markets via proposal-scoped update_pool_snapshot.
    let mut store = VenueStore::default();
    let unseeded1 = build_event_pool(exchange, &m1.spec);
    let unseeded2 = build_event_pool(exchange, &m2.spec);
    assert!(!unseeded1.has_branch_state());
    assert!(!unseeded2.has_branch_state());
    assert!(unseeded1.rpc_poll_specs().is_empty());

    store.register_pool(Box::new(unseeded1)).unwrap();
    store.register_pool(Box::new(unseeded2)).unwrap();

    let head0 = head_with_id(synth.blocks[0].block_number, 1, None);
    let pk0 = ProposalKey::from_head(&head0);
    store.seed_canonical(&head0);

    let seeded1 = build_event_pool(exchange, &m1.spec)
        .with_seeded_event_book(
            parse_levels(&m1.seed_bids),
            parse_levels(&m1.seed_asks),
            head0.block_number,
        )
        .unwrap();
    let seeded2 = build_event_pool(exchange, &m2.spec)
        .with_seeded_event_book(
            parse_levels(&m2.seed_bids),
            parse_levels(&m2.seed_asks),
            head0.block_number,
        )
        .unwrap();
    let seed_ctx = BlockContext {
        block_number: head0.block_number,
        proposal_key: Some(pk0),
        timestamp: head0.timestamp.unwrap_or(0),
        base_fee_wei: 0,
    };
    assert!(
        store
            .update_pool_snapshot(k1, Box::new(seeded1), &seed_ctx, 1_000)
            .unwrap()
    );
    assert!(
        store
            .update_pool_snapshot(k2, Box::new(seeded2), &seed_ctx, 1_000)
            .unwrap()
    );

    let m1_base = decode_addr(&m1.spec.base_address);
    let m1_quote = decode_addr(&m1.spec.quote_address);
    let m2_base = decode_addr(&m2.spec.base_address);
    let m2_quote = decode_addr(&m2.spec.quote_address);
    let qctx = QuoteContext::direct();
    let mut prev_m2_sell_rate_before_params = 0.0f64;

    for (idx, blk) in synth.blocks.iter().enumerate() {
        if idx > 0 {
            let head = head_with_id(blk.block_number, (idx + 1) as u8, Some(idx as u8));
            let logs: Vec<ChainLog> = blk
                .logs
                .iter()
                .map(|l| ChainLog {
                    address: decode_addr(&l.address),
                    topics: l.topics.iter().map(|t| decode_h256(t)).collect(),
                    data: decode_hex(&l.data),
                })
                .collect();
            let outcome = store.apply_block(&head, &logs);
            assert!(
                outcome.rpc_refresh_needed.is_empty(),
                "unexpected refresh needed at block {}: {:?}",
                blk.block_number,
                outcome.rpc_refresh_needed
            );
        }

        // Assert exact raw levels + ABI snapshot for Market 1 (MONUSDC).
        let p1 = store.get_as::<CrystalPool>(k1).expect("MONUSDC pool");
        let exp1 = &blk.expected["MONUSDC"];
        let exp1_bids = parse_levels(&exp1.bids);
        let exp1_asks = parse_levels(&exp1.asks);
        assert_eq!(p1.raw_bids().unwrap(), &exp1_bids);
        assert_eq!(p1.raw_asks().unwrap(), &exp1_asks);
        assert_eq!(
            encode_m1_snapshot_abi(
                p1.raw_bids().unwrap(),
                p1.raw_asks().unwrap(),
                p1.event_book_config().unwrap(),
            ),
            *exp1.snapshot_abi.as_ref().unwrap(),
        );
        assert!(p1.is_ready());
        assert!(!store.is_pool_stale(store.index_of(k1).unwrap()));

        if exp1_asks.is_empty() {
            assert!(
                store
                    .quote(k1, &QuoteRequest::new(m1_quote, m1_base, 100_000, qctx))
                    .is_err()
            );
        } else {
            let q = store
                .quote(k1, &QuoteRequest::new(m1_quote, m1_base, 100_000, qctx))
                .expect("non-empty asks must quote");
            assert!(q.amount_out_raw > 0);
        }
        if exp1_bids.is_empty() {
            assert!(
                store
                    .quote(
                        k1,
                        &QuoteRequest::new(m1_base, m1_quote, 1_000_000_000_000_000_000, qctx)
                    )
                    .is_err()
            );
        } else {
            let q = store
                .quote(
                    k1,
                    &QuoteRequest::new(m1_base, m1_quote, 1_000_000_000_000_000_000, qctx),
                )
                .expect("non-empty bids must quote");
            assert!(q.amount_out_raw > 0);
        }

        // Assert exact raw levels + parameter updates for Market 2 (DECQUOTE).
        let p2 = store.get_as::<CrystalPool>(k2).expect("DECQUOTE pool");
        let exp2 = &blk.expected["DECQUOTE"];
        assert_eq!(p2.raw_bids().unwrap(), &parse_levels(&exp2.bids));
        assert_eq!(p2.raw_asks().unwrap(), &parse_levels(&exp2.asks));
        let cfg2 = p2.event_book_config().unwrap();
        assert_eq!(cfg2.taker_fee_1e5, exp2.taker_fee_1e5);
        assert_eq!(cfg2.maker_rebate_1e5, exp2.maker_rebate_1e5);
        assert_eq!(cfg2.min_size, parse_u128(&exp2.min_size));
        assert!(p2.is_ready());
        assert!(!store.is_pool_stale(store.index_of(k2).unwrap()));

        if idx == 8 {
            prev_m2_sell_rate_before_params = store
                .quote(
                    k2,
                    &QuoteRequest::new(m2_base, m2_quote, 1_000_000_000_000_000_000, qctx),
                )
                .unwrap()
                .effective_rate;
        }
        if idx == 9 {
            let after_rate = store
                .quote(
                    k2,
                    &QuoteRequest::new(m2_base, m2_quote, 1_000_000_000_000_000_000, qctx),
                )
                .unwrap()
                .effective_rate;
            assert!(after_rate > prev_m2_sell_rate_before_params);
        }
    }
}

#[test]
fn fixture_new_placements_respect_pinned_contract_min_size_rules() {
    let fixture: Fixture = serde_json::from_str(FIXTURE_JSON).expect("parse replay fixture");
    let synth = &fixture.synthetic_multi_market_replay;
    let exchange = decode_addr(&synth.exchange_address);

    for m in &synth.markets {
        let market_topic = encode_address_word(decode_addr(&m.spec.address));
        let scale_factor = parse_u128(&m.spec.scale_factor);
        let mut minimum = parse_u128(&m.spec.min_size);
        for blk in &synth.blocks {
            for log in &blk.logs {
                if decode_addr(&log.address) != exchange
                    || log
                        .topics
                        .get(1)
                        .is_none_or(|t| decode_h256(t) != market_topic)
                {
                    continue;
                }
                let data = decode_hex(&log.data);
                let t0 = decode_h256(&log.topics[0]);
                if t0 == *TOPIC_CRYSTAL_MARKET_PARAMS_CHANGED {
                    minimum = u128::from_be_bytes(data[48..64].try_into().unwrap());
                } else if t0 == *TOPIC_CRYSTAL_ORDERS_UPDATED {
                    for word in data[64..].as_chunks::<32>().0 {
                        let flag = word[0] >> 4;
                        let price = word[1..11]
                            .iter()
                            .fold(0u128, |a, &b| (a << 8) | u128::from(b));
                        let amount = word[18..32]
                            .iter()
                            .fold(0u128, |a, &b| (a << 8) | u128::from(b));
                        if flag == 2 {
                            assert!(
                                amount >= minimum,
                                "{} block {} places new bid {amount} < minSize {minimum}",
                                m.spec.symbol,
                                blk.block_number
                            );
                        } else if flag == 3 {
                            let quote_equiv = U256::from_u128(amount)
                                .mul_div(U256::from_u128(price), U256::from_u128(scale_factor))
                                .and_then(U256::to_u128_checked)
                                .unwrap();
                            assert!(
                                quote_equiv >= minimum,
                                "{} block {} places new ask quote_equiv {quote_equiv} < minSize {minimum}",
                                m.spec.symbol,
                                blk.block_number
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn bid_and_ask_conversions_and_decimal_tick_grid() {
    let exchange = [0x50; 20];
    let market = [0x39; 20];
    let base = TokenInfo::new([0x01; 20], 18);
    let quote = TokenInfo::new([0x02; 20], 6);
    let cfg = CrystalEventBookConfig {
        market_type: 0,
        tick_size: 10_000,
        max_price: 1_000_000_000,
        scale_factor: 1_000_000_000_000_000_000_000,
        taker_fee_1e5: 99_970,
        maker_rebate_1e5: 99_995,
        min_size: 100_000,
        is_amm_enabled: false,
    };

    let ask_price_raw = 25_000_000u128;
    let ask_base_raw = 100_000_000_000_000_000_000u128; // 100 MON resting on ask
    let pool = CrystalPool::new(
        market,
        exchange,
        "crystal-conversions",
        base,
        quote,
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .unwrap()
    .with_seeded_event_book([(24_000_000, 5_000_000)], [(ask_price_raw, ask_base_raw)], 500)
    .unwrap();
    let ctx = QuoteContext::direct();

    // Partial sell matching CrystalMarket.sol::getQuote integer floor rounding.
    let partial_in = 100_000_000_000_000_000_000u128;
    let partial_sell = pool
        .quote(&QuoteRequest::new(base.address, quote.address, partial_in, ctx))
        .unwrap();
    let expected_partial_gross =
        ((partial_in * u128::from(cfg.maker_rebate_1e5)) / u128::from(CRYSTAL_FEE_SCALE))
            * 24_000_000
            / cfg.scale_factor;
    let expected_partial_net =
        (expected_partial_gross * u128::from(cfg.taker_fee_1e5)) / u128::from(CRYSTAL_FEE_SCALE);
    assert_eq!(partial_sell.amount_out_raw, expected_partial_net);
    assert_eq!(partial_sell.consumed_in_raw, partial_in);

    // Resting ask (base-raw) buy-side conversion & ceil taker-fee gross-up.
    let buy_cap = pool.capacity(quote.address, base.address, &ctx).unwrap();
    let expected_net_quote =
        (((ask_base_raw * ask_price_raw) / cfg.scale_factor) * u128::from(CRYSTAL_FEE_SCALE))
            / u128::from(cfg.maker_rebate_1e5);
    let expected_gross_quote =
        (expected_net_quote * u128::from(CRYSTAL_FEE_SCALE)).div_ceil(u128::from(cfg.taker_fee_1e5));
    assert_eq!(buy_cap.max_input_raw, expected_gross_quote);
    assert_eq!(buy_cap.max_output_raw, ask_base_raw);

    let partial_buy_in = 1_000_000u128; // 1 USDC
    let partial_buy = pool
        .quote(&QuoteRequest::new(quote.address, base.address, partial_buy_in, ctx))
        .unwrap();
    let net_budget =
        (partial_buy_in * u128::from(cfg.taker_fee_1e5)).div_ceil(u128::from(CRYSTAL_FEE_SCALE));
    let adj = (net_budget * u128::from(cfg.maker_rebate_1e5)) / u128::from(CRYSTAL_FEE_SCALE);
    let expected_base_out = (adj * cfg.scale_factor) / ask_price_raw;
    assert_eq!(partial_buy.consumed_in_raw, partial_buy_in);
    assert_eq!(partial_buy.amount_out_raw, expected_base_out);

    // Decimal market_type=1 5-significant-figure tick grid validation.
    let dec_cfg = CrystalEventBookConfig {
        market_type: 1,
        tick_size: 1,
        max_price: 1_000_000_000_000_000,
        scale_factor: 1_000_000_000_000_000_000,
        taker_fee_1e5: 99_950,
        maker_rebate_1e5: 99_990,
        min_size: 1_000,
        is_amm_enabled: false,
    };
    assert_eq!(dec_cfg.tick(100_000).unwrap(), 100_000);
    assert_eq!(dec_cfg.tick(100_010).unwrap(), 100_001);
    assert_eq!(dec_cfg.tick(1_000_100).unwrap(), 190_001);
    assert!(dec_cfg.tick(100_005).is_err());
    assert!(dec_cfg.tick(1_000_050).is_err());

    // Same-tx matched Fill + deferred OrdersUpdated([Place, Cancel]) reconciles to zero cleanly.
    let mut store = VenueStore::default();
    let k = PoolKey::Address(market);
    store.register_pool(Box::new(pool)).unwrap();
    store.seed_canonical(&head_with_id(500, 1, None));

    let fill_log = make_fill_log(
        exchange,
        market,
        false,
        24_500_000,
        77,
        3_000_000_000_000_000_000,
        73_500,
        2_000_000_000_000_000_000,
    );
    let orders_log = make_orders_updated_log(
        exchange,
        market,
        &[
            encode_order_word(3, 24_500_000, 77, 5_000_000_000_000_000_000),
            encode_order_word(1, 24_500_000, 77, 3_000_000_000_000_000_000),
        ],
    );
    let out = store.apply_block(&head_with_id(501, 2, Some(1)), &[fill_log, orders_log]);
    assert!(out.rpc_refresh_needed.is_empty());
    let p = store.get_as::<CrystalPool>(k).unwrap();
    assert!(p.is_ready());
    assert!(!p.raw_asks().unwrap().contains_key(&24_500_000));
    assert_eq!(p.raw_asks().unwrap().get(&ask_price_raw), Some(&ask_base_raw));
}

#[test]
fn unrelated_order_or_owner_cannot_cover_an_unmatched_fill() {
    let fixture: Fixture = serde_json::from_str(FIXTURE_JSON).unwrap();
    let m = &fixture.synthetic_multi_market_replay.markets[0].spec;
    let exchange = decode_addr(&fixture.synthetic_multi_market_replay.exchange_address);
    let market = decode_addr(&m.address);
    let k = PoolKey::Address(market);
    let req = QuoteRequest::new(
        decode_addr(&m.base_address),
        decode_addr(&m.quote_address),
        100_000_000_000_000_000_000,
        QuoteContext::direct(),
    );

    // Case A: fill for missing order 77 followed by unrelated order 88 at the same price.
    {
        let pool = build_event_pool(exchange, m)
            .with_seeded_event_book([], [], 100)
            .unwrap();
        let mut store = VenueStore::default();
        store.register_pool(Box::new(pool)).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let fill = make_fill_log(
            exchange,
            market,
            true,
            20_000_000,
            77,
            0,
            50_002_500_125_006_250_312,
            1_000_000,
        );
        let other = make_orders_updated_log(
            exchange,
            market,
            &[encode_order_word(2, 20_000_000, 88, 3_000_000)],
        );
        store.apply_block(&head_with_id(101, 2, Some(1)), &[fill, other]);
        assert!(
            store.quote(k, &req).is_err(),
            "unrelated order ID must not conceal an unmatched fill"
        );
    }

    // Case B: fill for missing order 77 owned by 0x11 followed by order 77 owned by 0x22.
    {
        let pool = build_event_pool(exchange, m)
            .with_seeded_event_book([], [], 100)
            .unwrap();
        let mut store = VenueStore::default();
        store.register_pool(Box::new(pool)).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let fill = make_fill_log_for_owner(
            exchange,
            market,
            [0x11; 20],
            true,
            20_000_000,
            77,
            0,
            50_002_500_125_006_250_312,
            1_000_000,
        );
        let other_owner = make_orders_updated_log_for_owner(
            exchange,
            market,
            [0x22; 20],
            &[encode_order_word(2, 20_000_000, 77, 3_000_000)],
        );
        store.apply_block(&head_with_id(101, 2, Some(1)), &[fill, other_owner]);
        assert!(
            store.quote(k, &req).is_err(),
            "unrelated owner must not conceal an unmatched fill"
        );
    }
}

#[test]
fn malformed_final_entry_unresolved_deficit_and_amm_toggle_fail_closed_atomically() {
    let exchange = [0x50; 20];
    let market = [0x39; 20];
    let base = TokenInfo::new([0x01; 20], 18);
    let quote = TokenInfo::new([0x02; 20], 6);
    let k = PoolKey::Address(market);
    let cfg = CrystalEventBookConfig {
        market_type: 0,
        tick_size: 10_000,
        max_price: 1_000_000_000,
        scale_factor: 1_000_000_000_000_000_000_000,
        taker_fee_1e5: 99_970,
        maker_rebate_1e5: 99_995,
        min_size: 100_000,
        is_amm_enabled: false,
    };

    let make_seeded = |block: u64| {
        CrystalPool::new(
            market,
            exchange,
            "crystal-fail-closed",
            base,
            quote,
            0.0,
            UpdateMode::EventsOnly,
        )
        .with_event_book_config(cfg)
        .unwrap()
        .with_seeded_event_book(
            [(20_000_000, 2_000_000)],
            [(21_000_000, 50_000_000_000_000_000_000)],
            block,
        )
        .unwrap()
    };

    // Case A: multi-word OrdersUpdated where word 0 is valid Place and final word has invalid flag 6.
    {
        let mut store = VenueStore::default();
        store.register_pool(Box::new(make_seeded(100))).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let bad_orders = make_orders_updated_log(
            exchange,
            market,
            &[
                encode_order_word(2, 20_500_000, 1, 1_000_000),
                encode_order_word(6, 20_500_000, 2, 1_000_000),
            ],
        );
        let out = store.apply_block(&head_with_id(101, 2, Some(1)), &[bad_orders]);
        assert_eq!(out.rpc_refresh_needed.len(), 1);
        assert!(store.is_pool_stale(store.index_of(k).unwrap()));
        let p = store.get_as::<CrystalPool>(k).unwrap();
        assert!(!p.is_ready());
        assert!(p.raw_bids().unwrap().is_empty() && p.raw_asks().unwrap().is_empty());
        assert!(
            store
                .quote(
                    k,
                    &QuoteRequest::new(
                        base.address,
                        quote.address,
                        10_000_000_000_000_000_000,
                        QuoteContext::direct()
                    )
                )
                .is_err()
        );
    }

    // Case B: multi-word OrdersUpdated where final entry is an impossible removal exceeding level depth.
    {
        let mut store = VenueStore::default();
        store.register_pool(Box::new(make_seeded(100))).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let impossible_cancel = make_orders_updated_log(
            exchange,
            market,
            &[
                encode_order_word(2, 19_500_000, 1, 1_000_000),
                encode_order_word(0, 20_000_000, 2, 3_000_000),
            ],
        );
        let out = store.apply_block(&head_with_id(101, 2, Some(1)), &[impossible_cancel]);
        assert_eq!(out.rpc_refresh_needed.len(), 1);
        assert!(store.is_pool_stale(store.index_of(k).unwrap()));
        assert!(!store.get_as::<CrystalPool>(k).unwrap().is_ready());
    }

    // Case C: MarketParamsChanged toggling isAMMEnabled invalidates fail-closed until keyed recovery.
    {
        let mut store = VenueStore::default();
        store.register_pool(Box::new(make_seeded(100))).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let toggle = make_market_params_log(exchange, market, 100_000, 99_970, 99_995, 0, true);
        let out = store.apply_block(&head_with_id(101, 2, Some(1)), &[toggle]);
        assert_eq!(out.rpc_refresh_needed.len(), 1);
        assert!(store.is_pool_stale(store.index_of(k).unwrap()));
        assert!(!store.get_as::<CrystalPool>(k).unwrap().is_ready());
    }

    // Case D: Unresolved Fill deficit withdraws quotes immediately and invalidates on next block.
    {
        let mut store = VenueStore::default();
        store.register_pool(Box::new(make_seeded(100))).unwrap();
        store.seed_canonical(&head_with_id(100, 1, None));

        let orphan_fill = make_fill_log(exchange, market, true, 20_000_000, 99, 0, 100, 5_000_000);
        store.apply_block(&head_with_id(101, 2, Some(1)), &[orphan_fill]);
        assert!(!store.get_as::<CrystalPool>(k).unwrap().is_ready());
        assert!(
            store
                .quote(
                    k,
                    &QuoteRequest::new(
                        base.address,
                        quote.address,
                        1_000_000_000_000_000_000,
                        QuoteContext::direct()
                    )
                )
                .is_err()
        );

        let later_place = make_orders_updated_log(
            exchange,
            market,
            &[encode_order_word(2, 19_000_000, 5, 1_000_000)],
        );
        let out2 = store.apply_block(&head_with_id(102, 3, Some(2)), &[later_place]);
        assert_eq!(out2.rpc_refresh_needed.len(), 1);
        assert!(store.is_pool_stale(store.index_of(k).unwrap()));
        assert!(!store.get_as::<CrystalPool>(k).unwrap().is_ready());
    }
}

#[test]
fn replayed_blocks_sibling_forks_gap_non_revival_and_keyed_recovery() {
    let exchange = [0x50; 20];
    let market = [0x39; 20];
    let base = TokenInfo::new([0x01; 20], 18);
    let quote = TokenInfo::new([0x02; 20], 6);
    let k = PoolKey::Address(market);
    let qctx = QuoteContext::direct();
    let cfg = CrystalEventBookConfig {
        market_type: 0,
        tick_size: 10_000,
        max_price: 1_000_000_000,
        scale_factor: 1_000_000_000_000_000_000_000,
        taker_fee_1e5: 99_970,
        maker_rebate_1e5: 99_995,
        min_size: 100_000,
        is_amm_enabled: false,
    };

    let pool = CrystalPool::new(
        market,
        exchange,
        "crystal-fork-recovery",
        base,
        quote,
        3.0,
        UpdateMode::EventsOnly,
    )
    .with_quote_probe_ladders(vec![1_000_000_000_000_000_000], vec![1_000_000])
    .with_event_book_config(cfg)
    .unwrap()
    .with_quote_probe_ladders(vec![1_000_000_000_000_000_000], vec![1_000_000])
    .with_seeded_event_book(
        [(20_000_000, 4_000_000)],
        [(21_000_000, 50_000_000_000_000_000_000)],
        100,
    )
    .unwrap();
    assert!(pool.rpc_poll_specs().is_empty());

    let mut store = VenueStore::default();
    store.register_pool(Box::new(pool)).unwrap();
    let idx = store.index_of(k).unwrap();
    store.seed_canonical(&head_with_id(100, 1, None));

    // 1. Replayed completed block must not double-apply OrdersUpdated.
    let h101a = head_with_id(101, 0x0a, Some(1));
    let pk101a = ProposalKey::from_head(&h101a);
    let place_a = make_orders_updated_log(
        exchange,
        market,
        &[encode_order_word(2, 20_000_000, 1, 1_000_000)],
    );
    store.apply_block(&h101a, std::slice::from_ref(&place_a));
    assert_eq!(
        store
            .get_as::<CrystalPool>(k)
            .unwrap()
            .raw_bids()
            .unwrap()
            .get(&20_000_000),
        Some(&5_000_000)
    );
    store.apply_block(&h101a, std::slice::from_ref(&place_a));
    assert_eq!(
        store
            .get_as::<CrystalPool>(k)
            .unwrap()
            .raw_bids()
            .unwrap()
            .get(&20_000_000),
        Some(&5_000_000)
    );

    // 2. Sibling fork 101B branches independently from 100.
    let h101b = head_with_id(101, 0x0b, Some(1));
    let pk101b = ProposalKey::from_head(&h101b);
    let cancel_asks_b = make_orders_updated_log(
        exchange,
        market,
        &[encode_order_word(1, 21_000_000, 1, 50_000_000_000_000_000_000)],
    );
    store.apply_block_with_activation(&h101b, &[cancel_asks_b], false);
    store.reject_proposal(pk101a);
    assert_eq!(
        store
            .get_as::<CrystalPool>(k)
            .unwrap()
            .raw_bids()
            .unwrap()
            .get(&20_000_000),
        Some(&4_000_000)
    );

    // Late snapshot scoped to rejected 101A is ignored.
    let late_snap = CrystalPool::new(
        market,
        exchange,
        "crystal-fork-recovery",
        base,
        quote,
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .unwrap()
    .with_seeded_event_book([(20_000_000, 9_999_999)], [], 101)
    .unwrap();
    assert!(
        !store
            .update_pool_snapshot(
                k,
                Box::new(late_snap),
                &BlockContext {
                    block_number: 101,
                    proposal_key: Some(pk101a),
                    timestamp: 0,
                    base_fee_wei: 0,
                },
                2_000,
            )
            .unwrap()
    );

    // Activate sibling 101B: asks are empty and must NOT fall back to any sampled ladder.
    assert!(store.activate_proposal(pk101b));
    let p_b = store.get_as::<CrystalPool>(k).unwrap();
    assert_eq!(p_b.raw_bids().unwrap().get(&20_000_000), Some(&4_000_000));
    assert!(p_b.raw_asks().unwrap().is_empty());
    assert!(
        store
            .quote(k, &QuoteRequest::new(quote.address, base.address, 500_000, qctx))
            .is_err()
    );

    // 3. Unlinked block gap (101 -> 105) marks the pool stale; AMM Sync cannot revive it.
    let h105 = head_with_id(105, 0x05, Some(0x99));
    let pk105 = ProposalKey::from_head(&h105);
    let sync_only = make_sync_log(exchange, market, 10_000_000, 200_000_000_000_000_000_000);
    store.apply_block(&h105, &[sync_only]);
    assert!(store.is_pool_stale(idx));
    assert!(
        store
            .quote(
                k,
                &QuoteRequest::new(base.address, quote.address, 1_000_000_000_000_000_000, qctx)
            )
            .is_err()
    );

    // 4. Subsequent partial Fill cannot revive the stale event book.
    let h106 = head_with_id(106, 0x06, Some(0x05));
    let pk106 = ProposalKey::from_head(&h106);
    let partial_fill = make_fill_log(exchange, market, true, 20_000_000, 1, 3_000_000, 100, 1_000_000);
    store.apply_block(&h106, &[partial_fill]);
    assert!(store.is_pool_stale(idx));
    assert!(
        store
            .quote(
                k,
                &QuoteRequest::new(base.address, quote.address, 1_000_000_000_000_000_000, qctx)
            )
            .is_err()
    );

    // 5. Sampled getQuote RPC responses cannot populate or revive the stale event book.
    let mut rpc_quote_payload = Vec::with_capacity(64);
    rpc_quote_payload.extend_from_slice(&U256::from_u128(1_000_000_000_000_000_000).to_be_bytes());
    rpc_quote_payload.extend_from_slice(&U256::from_u128(20_000).to_be_bytes());
    let mut rpc_buy_payload = Vec::with_capacity(64);
    rpc_buy_payload.extend_from_slice(&U256::from_u128(1_000_000).to_be_bytes());
    rpc_buy_payload.extend_from_slice(&U256::from_u128(45_000_000_000_000_000_000).to_be_bytes());
    assert!(
        !store
            .apply_rpc_responses(
                k,
                &BlockContext {
                    block_number: 106,
                    proposal_key: Some(pk106),
                    timestamp: 0,
                    base_fee_wei: 0,
                },
                &[
                    (RPC_TAG_CRYSTAL_SELL_BASE, rpc_quote_payload),
                    (RPC_TAG_CRYSTAL_BUY_BASE, rpc_buy_payload),
                ],
                3_000,
            )
            .unwrap()
    );
    assert!(store.is_pool_stale(idx));

    // Older block-105 snapshot cannot overwrite block-106 after the block-106 fill.
    let stale_105_seed = CrystalPool::new(
        market,
        exchange,
        "crystal-fork-recovery",
        base,
        quote,
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .unwrap()
    .with_seeded_event_book([(20_000_000, 4_000_000)], [], 105)
    .unwrap();
    assert!(
        !store
            .update_pool_snapshot(
                k,
                Box::new(stale_105_seed),
                &BlockContext {
                    block_number: 105,
                    proposal_key: Some(pk105),
                    timestamp: 0,
                    base_fee_wei: 0,
                },
                3_500,
            )
            .unwrap()
    );
    assert!(store.is_pool_stale(idx));

    // 6. Complete keyed replacement pinned to active proposal 106 restores quoting cleanly.
    let recovered = CrystalPool::new(
        market,
        exchange,
        "crystal-fork-recovery",
        base,
        quote,
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .unwrap()
    .with_seeded_event_book(
        [(20_500_000, 6_000_000)],
        [(21_000_000, 25_000_000_000_000_000_000)],
        106,
    )
    .unwrap();
    assert!(
        store
            .update_pool_snapshot(
                k,
                Box::new(recovered),
                &BlockContext {
                    block_number: 106,
                    proposal_key: Some(pk106),
                    timestamp: 0,
                    base_fee_wei: 0,
                },
                4_000,
            )
            .unwrap()
    );
    assert!(!store.is_pool_stale(idx));
    assert!(
        store
            .quote(
                k,
                &QuoteRequest::new(base.address, quote.address, 10_000_000_000_000_000_000, qctx)
            )
            .unwrap()
            .amount_out_raw
            > 0
    );
    assert!(
        store
            .quote(k, &QuoteRequest::new(quote.address, base.address, 1_000_000, qctx))
            .unwrap()
            .amount_out_raw
            > 0
    );
}

#[test]
fn switch_back_from_event_book_mode_to_sampled_or_manual_mode() {
    let exchange = [0x50; 20];
    let market = [0x39; 20];
    let base = TokenInfo::new([0x01; 20], 18);
    let quote = TokenInfo::new([0x02; 20], 6);
    let k = PoolKey::Address(market);
    let qctx = QuoteContext::direct();
    let cfg = CrystalEventBookConfig {
        market_type: 0,
        tick_size: 10_000,
        max_price: 1_000_000_000,
        scale_factor: 1_000_000_000_000_000_000_000,
        taker_fee_1e5: 99_970,
        maker_rebate_1e5: 99_995,
        min_size: 100_000,
        is_amm_enabled: false,
    };

    let mut store = VenueStore::default();
    let event_pool = CrystalPool::new(
        market,
        exchange,
        "crystal-rollback",
        base,
        quote,
        0.0,
        UpdateMode::EventsOnly,
    )
    .with_event_book_config(cfg)
    .unwrap()
    .with_seeded_event_book([(20_000_000, 2_000_000)], [], 100)
    .unwrap();
    store.register_pool(Box::new(event_pool)).unwrap();

    let h100 = head_with_id(100, 1, None);
    let pk100 = ProposalKey::from_head(&h100);
    store.seed_canonical(&h100);
    assert!(store.get_as::<CrystalPool>(k).unwrap().is_event_orderbook_mode());

    // Roll back to sampled getQuote ladder mode with 1-block RpcPoll via update_pool_snapshot.
    let mut sampled_pool = CrystalPool::new(
        market,
        exchange,
        "crystal-rollback",
        base,
        quote,
        3.0,
        UpdateMode::RpcPoll {
            interval_blocks: 1,
            min_interval_ms: 0,
        },
    )
    .with_quote_probe_ladders(vec![10_000_000_000_000_000_000], vec![1_000_000]);
    let encode_pair = |used: u128, out: u128| {
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(&U256::from_u128(used).to_be_bytes());
        buf.extend_from_slice(&U256::from_u128(out).to_be_bytes());
        buf
    };
    let ctx100 = BlockContext {
        block_number: 100,
        proposal_key: Some(pk100),
        timestamp: 0,
        base_fee_wei: 0,
    };
    sampled_pool
        .apply_rpc_responses(
            &[
                (
                    RPC_TAG_CRYSTAL_SELL_BASE,
                    encode_pair(10_000_000_000_000_000_000, 205_000),
                ),
                (
                    RPC_TAG_CRYSTAL_BUY_BASE,
                    encode_pair(1_000_000, 48_000_000_000_000_000_000),
                ),
            ],
            &ctx100,
        )
        .unwrap();
    assert!(
        store
            .update_pool_snapshot(k, Box::new(sampled_pool), &ctx100, 1_000)
            .unwrap()
    );
    let active = store.get_as::<CrystalPool>(k).unwrap();
    assert!(!active.is_event_orderbook_mode());
    assert_eq!(active.rpc_poll_specs().len(), 2);
    assert_eq!(
        store
            .quote(
                k,
                &QuoteRequest::new(base.address, quote.address, 10_000_000_000_000_000_000, qctx)
            )
            .unwrap()
            .amount_out_raw,
        205_000
    );

    // Advance to block 101: scheduler must pick up the replacement's RpcPoll schedule and refresh.
    let h101 = head_with_id(101, 2, Some(1));
    let pk101 = ProposalKey::from_head(&h101);
    store.apply_block(&h101, &[]);
    let due = store.pools_due_for_rpc_poll(101, 2_000);
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].pool_key, k);
    assert_eq!(due[0].calls.len(), 2);

    // Apply fresh block-101 getQuote replies and verify quote reflects the new ladder.
    assert!(
        store
            .apply_rpc_responses(
                k,
                &BlockContext {
                    block_number: 101,
                    proposal_key: Some(pk101),
                    timestamp: 0,
                    base_fee_wei: 0,
                },
                &[
                    (
                        RPC_TAG_CRYSTAL_SELL_BASE,
                        encode_pair(10_000_000_000_000_000_000, 212_000),
                    ),
                    (
                        RPC_TAG_CRYSTAL_BUY_BASE,
                        encode_pair(1_000_000, 47_000_000_000_000_000_000),
                    ),
                ],
                2_000,
            )
            .unwrap()
    );
    assert_eq!(
        store
            .quote(
                k,
                &QuoteRequest::new(base.address, quote.address, 10_000_000_000_000_000_000, qctx)
            )
            .unwrap()
            .amount_out_raw,
        212_000
    );
}
