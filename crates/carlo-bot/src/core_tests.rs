//! Comprehensive deterministic test suite for Carlo's single-threaded [`EngineCore`],
//! [`ProposalTree`] fork/rollback + EOA nonce restoration, unified [`RiskPolicy`], early receipt
//! reconciliation, parallel [`TxBroadcaster`], and zero-Tokio [`ReplayRunner`].

use crate::core::EngineCore;
use crate::protocol::{
    Action, ActionBuf, BoxFuture, Command, Event, MooseQuoteData, MooseQuoteResponse,
    SignedTxEnvelope, TakerAction,
};
use crate::replay::ReplayRunner;
use crate::runtime::{TxBroadcaster, TxTransport, event_channel};
use crate::signals::SignalDelta;
use crate::strategy::{DefaultRiskPolicy, RiskPolicy, StandardStrategy, Strategy};
use crate::world::WorldState;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainTxInclusion};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::execution::SenderTier;
use carlo_core::sender_pool::{SenderAccountSnapshot, SenderPool};
use carlo_core::signer::LocalSigner;
use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::taker::{TakerFireDecision, TakerPayment};
use carlo_core::wire::{encode_price_usd, parse_address};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

fn test_config() -> BotConfig {
    let mut cfg = BotConfig::load_with_options(
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../config/quickstart.toml"
        )),
        true,
    )
    .expect("load quickstart.toml");
    cfg.contract.prop_amm_address = "0x1111111111111111111111111111111111111111".to_owned();
    cfg.contract.fastlane_auction_address = "0x2222222222222222222222222222222222222222".to_owned();
    cfg.cadence.regular.price_move_bps = Some(1.0);
    cfg.cadence.regular.max_blocks = Some(20);
    cfg
}

fn two_token_snapshot(block_number: u64, shadow_mode: bool, price_seq: u16) -> DecodedPoolSnapshot {
    let mut snap = DecodedPoolSnapshot::empty_placeholder(block_number);
    snap.paused = false;
    snap.enabled = true;
    snap.risk_ready = true;
    snap.wrapper_ready = true;
    snap.shadow_mode = shadow_mode;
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
            accounted_units: 1_000_000_000,
            physical_balance: 1_000_000_000,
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
            accounted_units: 1_000_000_000_000_000_000_000,
            physical_balance: 1_000_000_000_000_000_000_000,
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
    snap
}

fn head_with_id(block_number: u64, id_byte: u8, parent_byte: u8, now: Instant) -> ChainBlockHead {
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

fn test_sender_pool(
    count: usize,
    initial_nonce: u64,
    block_number: u64,
) -> (SenderPool, Vec<[u8; 20]>) {
    let keys = [
        "0x0000000000000000000000000000000000000000000000000000000000000001",
        "0x0000000000000000000000000000000000000000000000000000000000000002",
        "0x0000000000000000000000000000000000000000000000000000000000000003",
    ];
    let signers: Vec<LocalSigner> = keys[..count]
        .iter()
        .map(|k| LocalSigner::from_hex(k).unwrap())
        .collect();
    let addrs: Vec<[u8; 20]> = signers.iter().map(LocalSigner::address).collect();
    let mut pool = SenderPool::new(signers, 3).unwrap();
    if count >= 2 {
        pool = pool.with_high_balance_senders(&[addrs[0]]);
    }
    for &addr in &addrs {
        pool.reconcile_rpc_snapshot(SenderAccountSnapshot {
            address: addr,
            latest_nonce: initial_nonce,
            pending_nonce: initial_nonce,
            balance_wei: 100_000_000_000_000_000_000u128, // 100 MON
            block_number,
        });
    }
    (pool, addrs)
}

fn seed_mon_usdc_signals(world: &mut WorldState, mon_usd: f64, now: Instant) {
    let s0 = world
        .signals
        .register_valuation_slot("mon_fair_usd".to_owned());
    world
        .signals
        .set_valuation_slot(s0, mon_usd, true, now, Some(1_000));
    world.signals.advance_generation();
}

// -----------------------------------------------------------------------------
// 1. Fail-closed ShadowMode::Onchain & Local isolation
// -----------------------------------------------------------------------------

#[test]
fn shadow_mode_onchain_fails_closed_when_contract_shadow_is_false_and_local_emits_no_tx() {
    let cfg = test_config();
    let t0 = Instant::now();

    // Case A: ShadowMode::Onchain against a non-shadow contract must fail closed immediately!
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Onchain,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(100, 0x10, 0x09, t0),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snapshot(100, false, 1))),
            },
            from_fallback: false,
        },
        t0,
        1_000,
    );
    assert!(
        core.fatal_error().is_some(),
        "must fail closed when shadow_mode == false"
    );
    assert!(cmds.is_empty());

    // Case B: ShadowMode::Local moves price far enough to trigger Lane 1, updates virtual_shadow,
    // and NEVER emits SubmitTx!
    let mut world_local = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    seed_mon_usdc_signals(&mut world_local, 0.060, t0); // +20% move from 0.05
    let mut core_local = EngineCore::new(world_local, StandardStrategy::defaults(&cfg));
    let cmds_local = core_local.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(100, 0x10, 0x09, t0),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snapshot(100, false, 1))),
            },
            from_fallback: false,
        },
        t0,
        1_000,
    );
    assert!(
        !cmds_local
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_))),
        "ShadowMode::Local must never broadcast onchain txs"
    );
    assert!(core_local.world.virtual_shadow.sim_price_pushes >= 1);
}

// -----------------------------------------------------------------------------
// 2. Shared custom RiskPolicy category halt closes Maker sides_mask to 0!
// -----------------------------------------------------------------------------

struct HaltAllCategoriesPolicy;
impl RiskPolicy for HaltAllCategoriesPolicy {
    fn name(&self) -> &'static str {
        "halt-all"
    }
    fn compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool> {
        let count = world.pool().map(|s| s.category_count).unwrap_or(0);
        vec![true; count]
    }
}

#[test]
fn custom_risk_policy_category_halt_closes_maker_sides_to_zero() {
    let cfg = test_config();
    let t0 = Instant::now();
    let (pool, _) = test_sender_pool(1, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::rpc_polling(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    seed_mon_usdc_signals(&mut world, 0.05, t0);

    let strategy = StandardStrategy::defaults(&cfg).with_risk_policy(HaltAllCategoriesPolicy);
    let mut core = EngineCore::new(world, strategy);
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(100, 0x10, 0x09, t0),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snapshot(100, false, 1))),
            },
            from_fallback: false,
        },
        t0,
        1_000,
    );

    // Must emit an urgent side-pull price push with sides_mask == 0!
    let tx = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d),
            _ => None,
        })
        .expect("must emit urgent side-pull pushPrices");
    // In `pushPrices(bytes)` ABI encoding, bytes [68..100] hold Word 0 of the packed payload,
    // where bits [17..81] carry `sides_mask` (u64) — verify sides == 0!
    let payload_offset = 4 + 32 + 32;
    let header = carlo_core::wire::Word(
        tx.calldata[payload_offset..payload_offset + 32]
            .try_into()
            .unwrap(),
    );
    let sides = header.get_u64(17, 64);
    assert_eq!(sides, 0, "custom RiskPolicy halt must close ALL Maker sides");
}

// -----------------------------------------------------------------------------
// 3. Fork-safe DefaultRiskPolicy wrapper cache invalidates across sibling proposals
// -----------------------------------------------------------------------------

#[test]
fn default_risk_policy_wrapper_cache_invalidates_across_sibling_proposals() {
    let mut cfg = test_config();
    cfg.monte.tokens[0].wrapper_kind = 1; // fixed wrapper
    cfg.monte.tokens[0].wrapper_coeff = 0.005; // 5e15 WAD
    cfg.monte.tokens[0].wrapper_refund_permille = 0;

    let t0 = Instant::now();
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();

    // Seed proposal 101A whose wrapper params ALREADY match config (clean -> cached!).
    let mut snap_a = two_token_snapshot(101, false, 1);
    snap_a.tokens[0].wrapper_kind = 1;
    snap_a.tokens[0].wrapper_refund_permille = 0;
    snap_a.tokens[0].wrapper_coeff_wad = 5_000_000_000_000_000;
    world
        .chain
        .seed_canonical(
            head_with_id(101, 0xaa, 0x10, t0),
            Arc::new(snap_a.clone()),
            None,
            false,
        )
        .unwrap();

    let mut policy = DefaultRiskPolicy::new();
    assert!(
        !policy.should_push_wrappers(&world).unwrap(),
        "proposal A matches config so wrappers are clean"
    );

    // Replace with sibling proposal 101B having SAME (registry_generation=1, wrapper_sequence=1)
    // but DIFFERENT wrapper_coeff_wad! Cache must invalidate on proposal key change!
    let mut snap_b = snap_a;
    snap_b.tokens[0].wrapper_coeff_wad = 0;
    world
        .chain
        .seed_canonical(
            head_with_id(101, 0xbb, 0x10, t0),
            Arc::new(snap_b),
            None,
            true,
        )
        .unwrap();

    assert!(
        policy.should_push_wrappers(&world).unwrap(),
        "sibling proposal B with different wrapper params must bypass proposal A's clean cache"
    );
}

// -----------------------------------------------------------------------------
// 4. ProposalTree lineage rollback + O(1) sender nonce restore + sibling isolation
// -----------------------------------------------------------------------------

#[test]
fn proposal_rollback_restores_sender_nonce_without_rpc_and_late_sibling_reject_preserves_tip() {
    let cfg = test_config();
    let t0 = Instant::now();
    let (pool, addrs) = test_sender_pool(1, 4, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    // Seed canonical block 100 with sender baseline nonce=4 in ProposalTree.
    let overlays = world.senders.as_ref().unwrap().overlay_snapshot();
    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, false, 1)),
            Some(overlays),
            false,
        )
        .unwrap();

    struct NoopStrategy;
    impl Strategy for NoopStrategy {
        fn name(&self) -> &'static str {
            "noop"
        }
        fn on_event(&mut self, _world: &WorldState, _event: &Event, _out: &mut ActionBuf) {}
    }

    let mut core = EngineCore::new(world, NoopStrategy);

    // Apply speculative proposal 101A on top of 100.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(101, 0xaa, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_000,
    );
    assert_eq!(core.world.head().unwrap().block_hash, [0xaa; 32]);

    // Speculative TxIncluded advances sender nonce 4 -> 5 on 101A!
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
                gas_used: 21_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0,
        1_001,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 5);

    // Reject 101A! Must atomically roll back to block 100 AND restore sender nonce back to 4
    // with ZERO RPC PollSenders command!
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [0xaa; 32],
                proposal_id: Some([0xaa; 32]),
                reason: "rejected".to_owned(),
            },
            from_fallback: false,
        },
        t0,
        1_002,
    );
    assert_eq!(core.world.head().unwrap().block_number, 100);
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 4);
    assert!(
        cmds.iter().any(|c| matches!(c, Command::BumpEpoch(_))),
        "rollback must bump epoch"
    );
    assert!(
        !cmds.iter().any(|c| matches!(c, Command::PollSenders { .. })),
        "rollback with ancestor overlay must restore nonce in O(1) without RPC"
    );

    // Now build 101C -> 102C while also having sibling 101D; rejecting 101D late must NOT roll back 102C!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(101, 0xcc, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_003,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(101, 0xdd, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_004,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(102, 0xc2, 0xcc, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_005,
    );
    assert_eq!(core.world.head().unwrap().block_number, 102);
    assert_eq!(core.world.head().unwrap().block_hash, [0xc2; 32]);

    // Late rejection of sibling 101D must keep 102C untouched!
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::ProposalRejected {
                block_number: 101,
                block_hash: [0xdd; 32],
                proposal_id: Some([0xdd; 32]),
                reason: "late sibling reject".to_owned(),
            },
            from_fallback: false,
        },
        t0,
        1_006,
    );
    assert_eq!(core.world.head().unwrap().block_number, 102);
    assert_eq!(core.world.head().unwrap().block_hash, [0xc2; 32]);
}

// -----------------------------------------------------------------------------
// 5. Direct sibling replacement reorg (101A -> 101B) restores sender nonce without RPC
// -----------------------------------------------------------------------------

#[test]
fn direct_sibling_replacement_reorg_restores_sender_nonce_without_rpc() {
    let cfg = test_config();
    let t0 = Instant::now();
    let (pool, addrs) = test_sender_pool(1, 7, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    let overlays = world.senders.as_ref().unwrap().overlay_snapshot();
    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, false, 1)),
            Some(overlays),
            false,
        )
        .unwrap();

    struct Noop;
    impl Strategy for Noop {
        fn name(&self) -> &'static str {
            "noop"
        }
        fn on_event(&mut self, _: &WorldState, _: &Event, _: &mut ActionBuf) {}
    }
    let mut core = EngineCore::new(world, Noop);

    // 101A includes sender nonce 7 -> 8.
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(101, 0xaa, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_001,
    );
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x77; 32],
                sender,
                nonce: 7,
                status: true,
                block_number: 101,
                proposal_id: Some([0xaa; 32]),
                tx_index: Some(0),
                gas_used: 21_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0,
        1_002,
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 8);

    // Sibling 101B (parent 100) arrives directly -> must bump epoch AND revert sender nonce to 7!
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(101, 0xbb, 0x10, t0),
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0,
        1_003,
    );
    assert!(cmds.iter().any(|c| matches!(c, Command::BumpEpoch(_))));
    assert_eq!(core.world.head().unwrap().block_hash, [0xbb; 32]);
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 7);
}

// -----------------------------------------------------------------------------
// 6. Delayed ResnapshotLoaded from superseded epoch is discarded & Resync suspends trading
// -----------------------------------------------------------------------------

#[test]
fn stale_resnapshot_is_discarded_and_resync_suspends_trading_until_recovered() {
    let cfg = test_config();
    let t0 = Instant::now();
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Local,
        None,
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, false, 1)),
            None,
            false,
        )
        .unwrap();
    seed_mon_usdc_signals(&mut world, 0.06, t0);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    let old_epoch = core.world.chain.chain_epoch();

    // Feed requests full resync -> chain becomes unsynced and bumps epoch.
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::ResyncRequired {
                reason: "ring overflow".to_owned(),
            },
            from_fallback: false,
        },
        t0,
        1_001,
    );
    assert!(!core.world.is_chain_ready());
    assert!(core.world.chain.chain_epoch() > old_epoch);
    let recovery_epoch = core.world.chain.chain_epoch();
    assert!(cmds.iter().any(|c| matches!(c, Command::Resnapshot { .. })));

    // Signals arriving while unsynced must NOT trigger any Maker/Taker action!
    let pushes_before = core.world.virtual_shadow.sim_price_pushes;
    let _ = core.step(
        Event::SignalsUpdated {
            generation: 99,
            dirty_count: 1,
        },
        t0,
        1_002,
    );
    assert_eq!(core.world.virtual_shadow.sim_price_pushes, pushes_before);

    // Delayed resnapshot carrying stale `old_epoch` MUST be discarded!
    let _ = core.step(
        Event::ResnapshotLoaded {
            epoch: old_epoch,
            head: head_with_id(101, 0xaa, 0x10, t0),
            snap: Arc::new(two_token_snapshot(101, false, 2)),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: true,
        },
        t0,
        1_003,
    );
    assert!(!core.world.is_chain_ready());
    assert_eq!(core.world.head().unwrap().block_number, 100);

    // Valid resnapshot carrying `recovery_epoch` restores sync and resumes trading!
    let _ = core.step(
        Event::ResnapshotLoaded {
            epoch: recovery_epoch,
            head: head_with_id(102, 0xbb, 0x10, t0),
            snap: Arc::new(two_token_snapshot(102, false, 3)),
            from_fallback: false,
            refresh_senders: false,
            allow_lower_height: true,
        },
        t0,
        1_004,
    );
    assert!(core.world.is_chain_ready());
    assert_eq!(core.world.head().unwrap().block_number, 102);
    assert!(core.world.virtual_shadow.sim_price_pushes > pushes_before);
}

// -----------------------------------------------------------------------------
// 7. Stale MooseQuoteReady from superseded epoch is discarded
// -----------------------------------------------------------------------------

#[test]
fn stale_moose_quote_from_superseded_epoch_is_discarded() {
    let mut cfg = test_config();
    cfg.taker.enabled = true;
    let t0 = Instant::now();
    let (pool, _) = test_sender_pool(1, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, false, 1)),
            None,
            false,
        )
        .unwrap();
    let old_epoch = world.chain.chain_epoch();
    world.chain.bump_epoch();
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    let cmds = core.step(
        Event::MooseQuoteReady(MooseQuoteResponse {
            request_id: 1,
            epoch: old_epoch, // stale!
            pair_label: "MON->USDC".to_owned(),
            pair_key: ([0x01; 20], [0x02; 20]),
            in_idx: 0,
            out_idx: 1,
            result: Ok(MooseQuoteData {
                amount_in_raw: 1_000,
                planned_min_amount_out_raw: 900,
                expected_gross_out_human: 10.0,
                expected_net_out_human: 9.9,
                protocol_fee_usd: 0.01,
                taker_calldata: vec![0xaa, 0xbb],
                est_tx_gas: 250_000,
                est_execution_gas: 180_000,
                used_onchain_sizing: false,
                depth: None,
            }),
            http_status: None,
            retry_after_ms: None,
        }),
        t0,
        1_001,
    );
    assert!(
        !cmds
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(_) | Command::SubmitBatch(_))),
        "stale Moose quote from superseded epoch must never broadcast"
    );
}

// -----------------------------------------------------------------------------
// 8. Early TxIncluded arriving BEFORE Event::TxBroadcast reconciles via (sender, nonce)!
// -----------------------------------------------------------------------------

#[test]
fn early_tx_inclusion_before_tx_broadcast_reconciles_cleanly_by_sender_and_nonce() {
    let cfg = test_config();
    let t0 = Instant::now();
    let (pool, addrs) = test_sender_pool(1, 10, 100);
    let sender = addrs[0];
    let mut world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();
    seed_mon_usdc_signals(&mut world, 0.06, t0);
    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));

    // Block 100 triggers Lane 1 SubmitTx synchronously (registers (sender, nonce=10) immediately).
    let cmds = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head_with_id(100, 0x10, 0x09, t0),
                logs: vec![],
                snapshot: Some(Box::new(two_token_snapshot(100, false, 1))),
            },
            from_fallback: false,
        },
        t0,
        1_000,
    );
    let dispatch = cmds
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) => Some(d.clone()),
            _ => None,
        })
        .expect("must emit Lane 1 SubmitTx");
    assert_eq!(dispatch.assignment.address, sender);
    assert_eq!(dispatch.assignment.nonce, 10);
    assert_eq!(core.world.in_flight.len(), 1);

    // ULTRA-FAST full-log inclusion event arrives BEFORE Event::TxBroadcast!
    let mut lane1_topic = [0u8; 32];
    lane1_topic[31] = 1;
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: [0x55; 32],
                sender,
                nonce: 10,
                status: true,
                block_number: 101,
                proposal_id: Some([0x10; 32]),
                tx_index: Some(0),
                gas_used: 95_000,
                effective_gas_price: 50_000_000_000,
                logs: vec![carlo_core::chain_feed::ChainLog {
                    address: core.world.prop_amm,
                    topics: vec![*carlo_core::wire::topics::MAKER_PAGE_UPDATED, lane1_topic],
                    data: vec![],
                }],
                ..Default::default()
            }),
            from_fallback: false,
        },
        t0 + Duration::from_millis(5),
        1_005,
    );
    assert!(
        core.world.in_flight.is_empty(),
        "early TxIncluded must reconcile immediately via (sender, nonce)"
    );
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 11);

    // Late Event::TxBroadcast arrives after inclusion — must NOT re-insert as pending or corrupt nonce!
    let _ = core.step(
        Event::TxBroadcast {
            dispatch_id: dispatch.dispatch_id,
            client_tag: 0,
            sender,
            nonce: 10,
            tx_hash: [0x55; 32],
            sent_at: t0 + Duration::from_millis(2),
            returned_at: t0 + Duration::from_millis(3),
            effective_fee_cap: dispatch.assignment.effective_fee_cap,
            effective_tip_cap: dispatch.assignment.effective_tip_cap,
        },
        t0 + Duration::from_millis(8),
        1_008,
    );
    assert!(core.world.in_flight.is_empty());
    assert_eq!(core.world.senders.as_ref().unwrap().statuses()[0].nonce, 11);
}

// -----------------------------------------------------------------------------
// 9. Parallel ExecuteTakerBatch tiered EOA allocation + TxBroadcaster epoch abort
// -----------------------------------------------------------------------------

struct RecordingTransport {
    sent: AtomicUsize,
}
impl TxTransport for RecordingTransport {
    fn name(&self) -> &'static str {
        "recording-transport"
    }
    fn send_raw_tx<'a>(
        &'a self,
        _env: &'a SignedTxEnvelope,
    ) -> BoxFuture<'a, Result<(), anyhow::Error>> {
        Box::pin(async move {
            self.sent.fetch_add(1, Ordering::Relaxed);
            Ok(())
        })
    }
}

#[test]
fn parallel_taker_batch_allocates_distinct_tiered_eoas_and_broadcaster_aborts_stale_send_at() {
    let cfg = test_config();
    let t0 = Instant::now();
    let (pool, addrs) = test_sender_pool(2, 0, 100);
    let high_bal = addrs[0];
    let standard = addrs[1];
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_000,
    )
    .unwrap();

    struct BatchTakerStrategy {
        send_at_leg2: Instant,
    }
    impl Strategy for BatchTakerStrategy {
        fn name(&self) -> &'static str {
            "batch-taker"
        }
        fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf) {
            if !matches!(event, Event::TimerTick) || !world.is_chain_ready() {
                return;
            }
            let make_leg = |tier: SenderTier, send_at: Option<Instant>, label: &str| TakerAction {
                client_tag: 0,
                pair_label: label.to_owned(),
                pair_key: ([0x01; 20], [0x02; 20]),
                tokens_touched: vec![[0x01; 20], [0x02; 20]],
                amount_in_raw: 1_000,
                planned_min_amount_out_raw: 950,
                expected_gross_out_human: 10.0,
                expected_net_out_human: 9.9,
                protocol_fee_usd: 0.01,
                expected_surplus_usd: 1.5,
                decision: TakerFireDecision {
                    should_fire: true,
                    reason: "test",
                    payment: TakerPayment::DirectPga {
                        priority_fee_wei: 1_000_000_000,
                    },
                    net_surplus_usd: 1.45,
                    raw_gas_cost_usd: 0.05,
                    min_gas_hurdle_usd: 0.15,
                    max_allowed_tip_wei: 5_000_000_000,
                },
                outer_gas_limit: 250_000,
                taker_gas_limit: 180_000,
                access_list: vec![],
                send_at,
                bid_funded_by_contract: false,
                sender_tier: tier,
                taker_calldata: vec![0xaa, 0xbb, 0xcc, 0xdd],
                used_onchain_sizing: false,
                target_block: 101,
                valid_until_block: 105,
                min_pga_tip_wei: 1_000_000_000,
                bundled_price_plan: None,
                requires_bundled_prices: false,
            };
            out.push(Action::ExecuteTakerBatch(vec![
                make_leg(SenderTier::HighBalance, None, "leg1"),
                make_leg(SenderTier::Standard, Some(self.send_at_leg2), "leg2"),
            ]));
        }
    }

    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, false, 1)),
            None,
            false,
        )
        .unwrap();
    let hold_until = Instant::now() + Duration::from_millis(250);
    let mut core = EngineCore::new(
        world,
        BatchTakerStrategy {
            send_at_leg2: hold_until,
        },
    );

    let cmds = core.step(Event::TimerTick, t0, 1_000);
    let batch = cmds
        .into_iter()
        .find_map(|c| match c {
            Command::SubmitBatch(b) => Some(b),
            _ => None,
        })
        .expect("must emit Command::SubmitBatch");
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].assignment.address, high_bal);
    assert_eq!(batch[1].assignment.address, standard);
    assert_ne!(batch[0].assignment.address, batch[1].assignment.address);

    // Test the real parallel TxBroadcaster: leg 1 broadcasts immediately, while leg 2 is
    // held at `send_at` and aborted cleanly when we bump `active_epoch`!
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let epoch = Arc::new(AtomicU64::new(batch[0].epoch));
    let transport = Arc::new(RecordingTransport {
        sent: AtomicUsize::new(0),
    });
    let (ev_tx, mut ev_rx) = event_channel(64);
    let mut broadcaster = TxBroadcaster::spawn(
        2,
        Duration::from_micros(500),
        Arc::clone(&epoch),
        Arc::clone(&transport) as Arc<dyn TxTransport>,
        ev_tx,
        rt.handle().clone(),
    );
    broadcaster.submit_batch(batch);

    let first = ev_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("leg 1 event");
    assert!(matches!(first, Event::TxBroadcast { .. }));
    broadcaster.bump_epoch(epoch.load(Ordering::Acquire) + 1);
    let second = ev_rx
        .recv_timeout(Duration::from_secs(2))
        .expect("leg 2 event");
    assert!(
        matches!(
            second,
            Event::TxBroadcastFailed {
                aborted_by_epoch: true,
                ..
            }
        ),
        "held leg 2 must abort cleanly on epoch bump without hitting network"
    );
    assert_eq!(transport.sent.load(Ordering::Relaxed), 1);
    broadcaster.shutdown();
}

// -----------------------------------------------------------------------------
// 10. Zero steady-state idle sender RPC & quiet-window maintenance deferral
// -----------------------------------------------------------------------------

#[test]
fn zero_steady_state_sender_rpc_when_feed_provides_accounts_and_quiet_window_defers_maintenance() {
    let mut cfg = test_config();
    cfg.shadow.mode = ShadowMode::Onchain;
    cfg.shadow.probe_interval_secs = 1;
    let t0 = Instant::now();
    let (pool, _) = test_sender_pool(1, 0, 100);
    let mut world = WorldState::new(
        Arc::new(cfg),
        ShadowMode::Onchain,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(), // provides_account_updates == true!
        None,
        t0,
        1_000,
    )
    .unwrap();
    world
        .chain
        .seed_canonical(
            head_with_id(100, 0x10, 0x09, t0),
            Arc::new(two_token_snapshot(100, true, 1)),
            None,
            false,
        )
        .unwrap();

    struct QuietStrategy {
        quiet: bool,
    }
    impl Strategy for QuietStrategy {
        fn name(&self) -> &'static str {
            "quiet-strat"
        }
        fn on_event(&mut self, _: &WorldState, _: &Event, _: &mut ActionBuf) {}
        fn is_quiet_window(&self, _: &WorldState) -> bool {
            self.quiet
        }
    }

    let mut core = EngineCore::new(world, QuietStrategy { quiet: true });
    // Advance 25 blocks (well past idle_refresh_blocks = 15): with provides_account_updates == true,
    // ZERO PollSenders RPC should ever fire; and while quiet == true, RunShadowProbes is deferred!
    for h in 101..=125u64 {
        let cmds = core.step(
            Event::Chain {
                event: ChainEvent::Block {
                    head: head_with_id(h, h as u8, (h - 1) as u8, t0),
                    logs: vec![],
                    snapshot: Some(Box::new(two_token_snapshot(h, true, 1))),
                },
                from_fallback: false,
            },
            t0 + Duration::from_secs(h - 100),
            h * 1_000,
        );
        assert!(
            !cmds
                .iter()
                .any(|c| matches!(c, Command::PollSenders { .. })),
            "zero steady-state idle sender RPC when feed provides account updates"
        );
        assert!(
            !cmds
                .iter()
                .any(|c| matches!(c, Command::RunShadowProbes { .. })),
            "quiet window must defer non-critical shadow probes"
        );
    }

    // Leaving quiet window immediately permits shadow probes to schedule!
    core.strategy.quiet = false;
    let cmds = core.step(Event::TimerTick, t0 + Duration::from_secs(40), 40_000);
    assert!(
        cmds.iter()
            .any(|c| matches!(c, Command::RunShadowProbes { .. })),
        "exiting quiet window resumes deferred maintenance"
    );
}

// -----------------------------------------------------------------------------
// 11. Bit-for-bit deterministic ReplayRunner reproducibility (zero Tokio!)
// -----------------------------------------------------------------------------

#[test]
fn replay_runner_produces_bit_for_bit_identical_commands() {
    let cfg = test_config();
    let t0 = Instant::now();

    let run_once = || -> Vec<(u64, u64, Vec<u8>)> {
        let (pool, _) = test_sender_pool(2, 5, 100);
        let world = WorldState::new(
            Arc::new(cfg.clone()),
            ShadowMode::Off,
            Some(pool),
            ChainFeedCapabilities::full_exec_events(),
            None,
            t0,
            1_000,
        )
        .unwrap();
        let mut runner = ReplayRunner::new(EngineCore::new(world, StandardStrategy::defaults(&cfg)));

        let events = vec![
            (
                t0,
                1_000u64,
                Event::Chain {
                    event: ChainEvent::Block {
                        head: head_with_id(100, 0x10, 0x09, t0),
                        logs: vec![],
                        snapshot: Some(Box::new(two_token_snapshot(100, false, 1))),
                    },
                    from_fallback: false,
                },
            ),
            (
                t0 + Duration::from_millis(10),
                1_010u64,
                Event::SignalDelta(SignalDelta::Valuation {
                    key: "mon_fair_usd".to_owned(),
                    price_usd: 0.055,
                    valid: true,
                    source_timestamp_ns: Some(1_010),
                }),
            ),
            (
                t0 + Duration::from_millis(20),
                1_020u64,
                Event::Chain {
                    event: ChainEvent::Block {
                        head: head_with_id(101, 0x11, 0x10, t0 + Duration::from_millis(20)),
                        logs: vec![],
                        snapshot: Some(Box::new(two_token_snapshot(101, false, 1))),
                    },
                    from_fallback: false,
                },
            ),
        ];

        runner.run_all(events);
        let mut trace = Vec::new();
        for step in &runner.steps {
            for cmd in &step.commands {
                if let Command::SubmitTx(d) = cmd {
                    trace.push((d.dispatch_id, d.assignment.nonce, d.calldata.clone()));
                }
            }
        }
        trace
    };

    let run1 = run_once();
    let run2 = run_once();
    assert!(
        !run1.is_empty(),
        "replay must emit deterministic Lane 1 commands"
    );
    assert_eq!(
        run1, run2,
        "two deterministic ReplayRunner runs must be bit-for-bit identical"
    );
}

// -----------------------------------------------------------------------------
// 12. Event-driven xStock multiplier hold & expected-multiplier sync (zero 5s polling!)
// -----------------------------------------------------------------------------

#[test]
fn event_driven_xstock_listener_holds_quotes_and_submits_expected_multiplier_sync() {
    use carlo_core::chain_feed::ChainLog;
    use carlo_core::execution::TxKind;
    use carlo_core::wire::{
        Word, encode_sync_multipliers_call, topics,
    };
    use carlo_core::xstock::{
        XSTOCK_SLOT_ACTIVATION_TIME, XSTOCK_SLOT_LAST_MULTIPLIER, XSTOCK_SLOT_NEW_MULTIPLIER,
    };

    let mut cfg = test_config();
    // Mark token 1 as a rebasing xStock.
    cfg.monte.tokens[1].is_rebasing = true;
    let spyx_addr = parse_address(&cfg.monte.tokens[1].address).unwrap();
    let prop_amm_addr = parse_address(&cfg.contract.prop_amm_address).unwrap();

    let m_old = 1_050_000_000_000_000_000u128;
    let m_new = 4_200_000_000_000_000_000u128;
    let t0 = Instant::now();
    let (pool, _) = test_sender_pool(3, 5, 100);
    let world = WorldState::new(
        Arc::new(cfg.clone()),
        ShadowMode::Off,
        Some(pool),
        ChainFeedCapabilities::full_exec_events(),
        None,
        t0,
        1_700_000_100 * 1_000_000_000,
    )
    .unwrap();
    let mut snap0 = two_token_snapshot(100, false, 1);
    snap0.tokens[1].is_rebasing = true;
    snap0.tokens[1].stored_multiplier = m_old;
    snap0.tokens[1].packed_price = encode_price_usd(500.0).unwrap();
    snap0.tokens[1].price_usd = Some(500.0);
    snap0.sides_mask = 0b1111;

    let mut core = EngineCore::new(world, StandardStrategy::defaults(&cfg));
    core.seed_initial_state(head_with_id(100, 0x10, 0x09, t0), Arc::new(snap0.clone()))
        .unwrap();

    // Helper: mark all SubmitTx commands from a step as mined so senders stay available.
    let mine_cmds = |core: &mut EngineCore<StandardStrategy>, cmds: &[Command], blk: u64, now: Instant, ns: u64| {
        for cmd in cmds {
            if let Command::SubmitTx(d) = cmd {
                let mut h = [0u8; 32];
                h[0..8].copy_from_slice(&d.dispatch_id.to_be_bytes());
                let _ = core.step(
                    Event::Chain {
                        event: ChainEvent::TxIncluded(ChainTxInclusion {
                            tx_hash: h,
                            sender: d.assignment.address,
                            nonce: d.assignment.nonce,
                            status: true,
                            block_number: blk,
                            proposal_id: core.world.head().and_then(|hd| hd.proposal_id),
                            tx_index: Some(0),
                            gas_used: 80_000,
                            effective_gas_price: 50_000_000_000,
                            logs: vec![],
                            ..Default::default()
                        }),
                        from_fallback: false,
                    },
                    now,
                    ns,
                );
            }
        }
    };

    // Feed live valuation for token 1 so both sides are active.
    let init_cmds = core.step(
        Event::SignalDelta(SignalDelta::Valuation {
            key: "mon_fair_usd".to_owned(),
            price_usd: 500.0,
            valid: true,
            source_timestamp_ns: Some(1_700_000_100 * 1_000_000_000),
        }),
        t0,
        1_700_000_100 * 1_000_000_000,
    );
    mine_cmds(&mut core, &init_cmds, 100, t0, 1_700_000_100 * 1_000_000_000);

    // 1. Execution-events storage writes schedule a 4-for-1 split activating at ts = 1_700_000_110.
    //    Mid-tx (0x106 + 0x10b before 0x10c & BlockEnd): spyx is held, ZERO sync tx fires!
    let c_s1 = core.step(
        Event::Chain {
            event: ChainEvent::StorageUpdated {
                block_number: 101,
                proposal_id: Some([0x11; 32]),
                tx_index: Some(0),
                address: spyx_addr,
                slot: XSTOCK_SLOT_LAST_MULTIPLIER,
                value: Word::from_u128(m_old).0,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(100),
        1_700_000_101 * 1_000_000_000,
    );
    mine_cmds(&mut core, &c_s1, 100, t0 + Duration::from_millis(105), 1_700_000_101 * 1_000_000_000);
    let mid_cmds = core.step(
        Event::Chain {
            event: ChainEvent::StorageUpdated {
                block_number: 101,
                proposal_id: Some([0x11; 32]),
                tx_index: Some(0),
                address: spyx_addr,
                slot: XSTOCK_SLOT_NEW_MULTIPLIER,
                value: Word::from_u128(m_new).0,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(110),
        1_700_000_101 * 1_000_000_000,
    );
    assert!(
        !mid_cmds.iter().any(|c| matches!(c, Command::SubmitTx(d) if d.kind == TxKind::XStockMultiplierSync)),
        "torn mid-tx storage update must never emit premature syncMultipliers"
    );
    assert!(
        core.world
            .is_xstock_held(core.world.pool().unwrap(), 1),
        "mid-tx storage update must fail-closed hold xStock"
    );
    mine_cmds(&mut core, &mid_cmds, 100, t0 + Duration::from_millis(115), 1_700_000_101 * 1_000_000_000);

    let c_s3 = core.step(
        Event::Chain {
            event: ChainEvent::StorageUpdated {
                block_number: 101,
                proposal_id: Some([0x11; 32]),
                tx_index: Some(0),
                address: spyx_addr,
                slot: XSTOCK_SLOT_ACTIVATION_TIME,
                value: Word::from_u64(1_700_000_110).0,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(120),
        1_700_000_101 * 1_000_000_000,
    );
    mine_cmds(&mut core, &c_s3, 100, t0 + Duration::from_millis(125), 1_700_000_101 * 1_000_000_000);

    // Block 101 (ts = 1_700_000_101, 9s before activation): commit storage writes -> NOT held yet, NO sync yet!
    let mut head101 = head_with_id(101, 0x11, 0x10, t0 + Duration::from_secs(1));
    head101.timestamp = Some(1_700_000_101);
    let cmds101 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head101,
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_secs(1),
        1_700_000_101 * 1_000_000_000,
    );
    assert!(!core.world.is_xstock_held(core.world.pool().unwrap(), 1));
    assert!(
        !cmds101.iter().any(|c| matches!(c, Command::SubmitTx(d) if d.kind == TxKind::XStockMultiplierSync)),
        "must not submit syncMultipliers before activation timestamp"
    );
    mine_cmds(&mut core, &cmds101, 101, t0 + Duration::from_secs(1), 1_700_000_101 * 1_000_000_000);

    // Refresh valuation right before Block 102 so valuation freshness is guaranteed.
    let val102 = core.step(
        Event::SignalDelta(SignalDelta::Valuation {
            key: "mon_fair_usd".to_owned(),
            price_usd: 500.0,
            valid: true,
            source_timestamp_ns: Some(1_700_000_108 * 1_000_000_000),
        }),
        t0 + Duration::from_secs(8),
        1_700_000_108 * 1_000_000_000,
    );
    mine_cmds(&mut core, &val102, 101, t0 + Duration::from_secs(8), 1_700_000_108 * 1_000_000_000);

    // 2. Block 102 (ts = 1_700_000_108, 2s before activation -> inside 3s lead window):
    //    spyx is proactively held OFF (both Maker sides pulled and Taker overlay blocked), still no sync yet!
    let mut head102 = head_with_id(102, 0x12, 0x11, t0 + Duration::from_secs(8));
    head102.timestamp = Some(1_700_000_108);
    let cmds102 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head102,
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_secs(8),
        1_700_000_108 * 1_000_000_000,
    );
    let snap_now = core.world.pool().unwrap();
    assert!(core.world.is_xstock_held(snap_now, 1));
    let overlay = crate::strategy::TakerPolicyOverlay::from_config(&cfg);
    assert_eq!(overlay.allowed_sides_for_token(&core.world, snap_now, 1), 0);
    assert!(
        !cmds102.iter().any(|c| matches!(c, Command::SubmitTx(d) if d.kind == TxKind::XStockMultiplierSync)),
        "must wait until activation_time before submitting syncMultipliers"
    );
    mine_cmds(&mut core, &cmds102, 102, t0 + Duration::from_secs(8), 1_700_000_108 * 1_000_000_000);

    // 3. Block 103 (ts = 1_700_000_110 == activation_time):
    //    Strategy IMMEDIATELY emits syncMultipliers([spyx], [m_new])!
    let mut head103 = head_with_id(103, 0x13, 0x12, t0 + Duration::from_secs(10));
    head103.timestamp = Some(1_700_000_110);
    let cmds103 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head103,
                logs: vec![],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_secs(10),
        1_700_000_110 * 1_000_000_000,
    );
    let sync_tx = cmds103
        .iter()
        .find_map(|c| match c {
            Command::SubmitTx(d) if d.kind == TxKind::XStockMultiplierSync => Some(d),
            _ => None,
        })
        .expect("activation block must emit XStockMultiplierSync tx");
    assert_eq!(sync_tx.to, prop_amm_addr);
    assert_eq!(
        sync_tx.calldata,
        encode_sync_multipliers_call(&[(spyx_addr, m_new)]),
        "syncMultipliers calldata must include backend's exact expected multiplier"
    );
    mine_cmds(&mut core, &cmds103, 103, t0 + Duration::from_secs(10), 1_700_000_110 * 1_000_000_000);

    // 4. Block 104: MakerMultiplierUpdated(spyx, m_new) lands onchain -> stored_multiplier updates,
    //    stored price rescales ($500 -> $125), price_sequence jumps +16, side bits clear, AND the
    //    cached pre-split valuation ($500) is invalidated so Maker MUST NOT reopen spyx until a
    //    fresh post-split valuation arrives!
    let seq_before_sync = core.world.pool().unwrap().price_sequence;
    let mut topic_token = [0u8; 32];
    topic_token[12..32].copy_from_slice(&spyx_addr);
    let mult_log = ChainLog {
        address: prop_amm_addr,
        topics: vec![*topics::MAKER_MULTIPLIER_UPDATED, topic_token],
        data: Word::from_u128(m_new).0.to_vec(),
    };
    let mut head104 = head_with_id(104, 0x14, 0x13, t0 + Duration::from_secs(11));
    head104.timestamp = Some(1_700_000_111);
    let cmds104 = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: head104,
                logs: vec![mult_log],
                snapshot: None,
            },
            from_fallback: false,
        },
        t0 + Duration::from_secs(11),
        1_700_000_111 * 1_000_000_000,
    );
    let snap104 = core.world.pool().unwrap();
    assert_eq!(snap104.tokens[1].stored_multiplier, m_new);
    assert_eq!(
        snap104.price_sequence,
        carlo_core::wire::advance_price_sequence_epoch(seq_before_sync),
        "MakerMultiplierUpdated must jump price_sequence by +16 to invalidate stale pending pushPrices"
    );
    assert!(
        (snap104.tokens[1].price_usd.unwrap() - 125.0).abs() < 1e-4,
        "stored price must rescale proportionally on sync"
    );
    assert!(!core.world.is_xstock_held(snap104, 1));
    assert!(core.world.pending_xstock_syncs().is_empty());
    // Stale pre-split valuation was invalidated on sync, so spyx MUST stay OFF until a fresh post-split valuation!
    assert!(
        core.world.live_token_prices_usd(snap104)[1].is_none(),
        "pre-sync valuation must be invalidated when multiplier changes"
    );
    mine_cmds(&mut core, &cmds104, 104, t0 + Duration::from_secs(11), 1_700_000_111 * 1_000_000_000);

    // 5. Fresh post-split valuation ($125) arrives AFTER sync -> Strategy immediately submits
    //    pushPrices using the post-jump sequence to re-enable spyx!
    let cmds105 = core.step(
        Event::SignalDelta(SignalDelta::Valuation {
            key: "mon_fair_usd".to_owned(),
            price_usd: 125.0,
            valid: true,
            source_timestamp_ns: Some(1_700_000_112 * 1_000_000_000),
        }),
        t0 + Duration::from_secs(12),
        1_700_000_112 * 1_000_000_000,
    );
    assert!(
        cmds105
            .iter()
            .any(|c| matches!(c, Command::SubmitTx(d) if d.kind == TxKind::MakerPrices)),
        "fresh post-split valuation after MakerMultiplierUpdated must immediately re-enable spyx"
    );
}
