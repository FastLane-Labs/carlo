use carlo_bot::planning::PricePlan;
use carlo_bot::signals::{SIDE_ASK, SIDE_BID, SIDES_BOTH};
use carlo_bot::strategy::risk::apply_xstock_holds_to_plan;
use carlo_bot::world::WorldState;
use carlo_core::chain_feed::ChainFeedCapabilities;
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::snapshot::{DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::xstock::{XSTOCK_MULTIPLIER_LEAD_SECS, XStockTokenSchedule};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

fn make_token(index: u8, addr_byte: u8, is_rebasing: bool, stored_multiplier: u128) -> DecodedTokenRecord {
    DecodedTokenRecord {
        index,
        address: [addr_byte; 20],
        decimals: 18,
        category: index,
        is_rebasing,
        bid_spread_units: 200,
        ask_spread_units: 200,
        volume_rate_units: 0,
        wrapper_kind: 0,
        wrapper_refund_permille: 0,
        wrapper_coeff_wad: 0,
        enabled: true,
        risk_ready: true,
        wrapper_ready: true,
        packed_price: 100,
        price_usd: Some(100.0),
        accounted_units: 1_000,
        physical_balance: 1_000,
        stored_multiplier,
    }
}

#[test]
fn apply_xstock_holds_to_plan_masks_held_tokens_preserves_rest_and_is_idempotent() {
    let quickstart = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
    let cfg = Arc::new(BotConfig::load_with_options(&quickstart, true).unwrap());

    let now_secs: u64 = 1_700_000_000;
    let mut world = WorldState::new(
        cfg,
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        Instant::now(),
        now_secs * 1_000_000_000,
    )
    .unwrap();

    const ONE_E18: u128 = 1_000_000_000_000_000_000;
    const NEW_MULT: u128 = 1_050_000_000_000_000_000;

    // 0: ordinary non-rebasing token
    // 1: rebasing xStock with imminent multiplier activation (within lead window)
    // 2: rebasing xStock with active unsynchronized multiplier
    // 3: rebasing xStock with synchronized multiplier (already disabled ask side)
    // 4: rebasing xStock with distant future activation (outside lead window, bid disabled)
    let mut snap = DecodedPoolSnapshot::empty_placeholder(100);
    snap.tokens = vec![
        make_token(0, 0x10, false, 0),
        make_token(1, 0x11, true, ONE_E18),
        make_token(2, 0x12, true, ONE_E18),
        make_token(3, 0x13, true, NEW_MULT),
        make_token(4, 0x14, true, ONE_E18),
    ];
    snap.token_count = snap.tokens.len();

    world.xstock_multipliers.seed_rpc_schedules(&[
        (
            [0x11; 20],
            XStockTokenSchedule {
                last_multiplier: ONE_E18,
                scheduled_multiplier: NEW_MULT,
                activation_time: now_secs + XSTOCK_MULTIPLIER_LEAD_SECS.saturating_sub(1),
                observed_event: true,
                pending_block_commit: false,
            },
        ),
        (
            [0x12; 20],
            XStockTokenSchedule {
                last_multiplier: ONE_E18,
                scheduled_multiplier: NEW_MULT,
                activation_time: now_secs.saturating_sub(5),
                observed_event: true,
                pending_block_commit: false,
            },
        ),
        (
            [0x13; 20],
            XStockTokenSchedule {
                last_multiplier: ONE_E18,
                scheduled_multiplier: NEW_MULT,
                activation_time: now_secs.saturating_sub(60),
                observed_event: true,
                pending_block_commit: false,
            },
        ),
        (
            [0x14; 20],
            XStockTokenSchedule {
                last_multiplier: ONE_E18,
                scheduled_multiplier: NEW_MULT,
                activation_time: now_secs + XSTOCK_MULTIPLIER_LEAD_SECS + 300,
                observed_event: true,
                pending_block_commit: false,
            },
        ),
    ]);

    assert!(!world.is_xstock_held(&snap, 0));
    assert!(world.is_xstock_held(&snap, 1));
    assert!(world.is_xstock_held(&snap, 2));
    assert!(!world.is_xstock_held(&snap, 3));
    assert!(!world.is_xstock_held(&snap, 4));

    let initial_packed = vec![101, 202, 303, 404, 505];
    let initial_prices = vec![1.0, 200.5, 300.25, 400.75, 500.0];
    let initial_spreads = vec![1.5, 2.5, 3.5, 4.5, 5.5];
    let initial_sides = SIDES_BOTH
        | (SIDES_BOTH << 2)
        | (SIDES_BOTH << 4)
        | (SIDE_BID << 6) // token 3: ask already disabled
        | (SIDE_ASK << 8); // token 4: bid already disabled

    let mut plan = PricePlan {
        packed_prices: initial_packed.clone(),
        prices_usd: initial_prices.clone(),
        token_active: vec![true, true, true, true, true],
        effective_spreads_bps: initial_spreads.clone(),
        sides_mask: initial_sides,
    };

    apply_xstock_holds_to_plan(&world, &snap, &mut plan);

    let expected_sides = SIDES_BOTH | (SIDE_BID << 6) | (SIDE_ASK << 8);
    assert_eq!(plan.sides_mask, expected_sides);
    assert_eq!(plan.token_active, vec![true, false, false, true, true]);
    assert_eq!(plan.packed_prices, initial_packed);
    assert_eq!(plan.prices_usd, initial_prices);
    assert_eq!(plan.effective_spreads_bps, initial_spreads);

    // Second application produces the exact same result (idempotent).
    let after_first_mask = plan.sides_mask;
    let after_first_active = plan.token_active.clone();
    apply_xstock_holds_to_plan(&world, &snap, &mut plan);
    assert_eq!(plan.sides_mask, after_first_mask);
    assert_eq!(plan.token_active, after_first_active);
    assert_eq!(plan.packed_prices, initial_packed);
    assert_eq!(plan.prices_usd, initial_prices);
    assert_eq!(plan.effective_spreads_bps, initial_spreads);
}
