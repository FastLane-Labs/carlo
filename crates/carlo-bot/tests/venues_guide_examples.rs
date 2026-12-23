//! Compiled and tested examples backing `docs/VENUES.md`:
//! 1. Standalone `ConstantProductV2Pool` registration, Sync log, `curves_for_pair_into`, and rollback.
//! 2. Runtime integration building an owned feed filter from `VenueStore::all_metadata()`,
//!    attaching the store to `RuntimeBuilder` / `EngineCore`, reading quotes, hydrating a runtime
//!    pool in two steps, and handling a speculative rollback.

use carlo_bot::chain_feed::ChannelChainFeed;
use carlo_bot::core::EngineCore;
use carlo_bot::protocol::{ActionBuf, Event};
use carlo_bot::runtime::RuntimeBuilder;
use carlo_bot::strategy::Strategy;
use carlo_bot::world::WorldState;
use carlo_core::chain_feed::{ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainLog};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::models::v2::TOPIC_V2_SYNC;
use carlo_venues::{
    BlockContext, ConstantProductV2Pool, PoolCurve, PoolKey, QuoteContext, QuoteRequest, TokenInfo,
    U256, UpdateMode, VenueStore,
};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const USDC: [u8; 20] = [0x01; 20];
const WMON: [u8; 20] = [0x02; 20];

fn head(height: u64, id: u8, parent: Option<u8>) -> ChainBlockHead {
    let mut h = ChainBlockHead::new(height, [id; 32], parent.map(|p| [p; 32]), 1);
    h.proposal_id = Some([id; 32]);
    h
}

fn sync_log(addr: [u8; 20], r0: u128, r1: u128) -> ChainLog {
    ChainLog {
        address: addr,
        topics: vec![*TOPIC_V2_SYNC],
        data: [
            U256::from_u128(r0).to_be_bytes(),
            U256::from_u128(r1).to_be_bytes(),
        ]
        .concat(),
    }
}

type TopicRule = Option<HashSet<[u8; 32]>>;

struct VenueLogFilter {
    by_addr: HashMap<[u8; 20], TopicRule>,
    standalone: HashMap<[u8; 20], TopicRule>,
    singletons: HashMap<([u8; 20], [u8; 32]), TopicRule>,
}

impl VenueLogFilter {
    fn from_store(store: &VenueStore) -> Self {
        let mut by_addr = HashMap::new();
        let mut standalone = HashMap::new();
        let mut singletons = HashMap::new();
        let merge = |slot: &mut Option<HashSet<[u8; 32]>>, topics: &[[u8; 32]]| {
            if topics.is_empty() {
                *slot = None;
            } else if let Some(set) = slot {
                set.extend(topics.iter().copied());
            }
        };
        for meta in store.all_metadata() {
            let primary = [meta.key.primary_address()];
            let addrs: &[[u8; 20]] = if meta.subscribed_addresses.is_empty() {
                &primary
            } else {
                &meta.subscribed_addresses
            };
            for &addr in addrs {
                merge(
                    by_addr.entry(addr).or_insert_with(|| Some(HashSet::new())),
                    &meta.subscribed_topics,
                );
            }
            match meta.key {
                PoolKey::Singleton { manager, pool_id } => {
                    merge(
                        singletons
                            .entry((manager, pool_id))
                            .or_insert_with(|| Some(HashSet::new())),
                        &meta.subscribed_topics,
                    );
                    for &addr in addrs {
                        if addr != manager {
                            merge(
                                standalone
                                    .entry(addr)
                                    .or_insert_with(|| Some(HashSet::new())),
                                &meta.subscribed_topics,
                            );
                        }
                    }
                }
                PoolKey::Address(_) => {
                    for &addr in addrs {
                        merge(
                            standalone
                                .entry(addr)
                                .or_insert_with(|| Some(HashSet::new())),
                            &meta.subscribed_topics,
                        );
                    }
                }
            }
        }
        Self {
            by_addr,
            standalone,
            singletons,
        }
    }

    fn wants(&self, addr: [u8; 20], topics: &[[u8; 32]]) -> bool {
        let t0 = topics.first().copied().unwrap_or([0u8; 32]);
        let hit = |rule: &Option<HashSet<[u8; 32]>>| rule.as_ref().is_none_or(|s| s.contains(&t0));
        if topics.len() >= 2 {
            self.standalone.get(&addr).is_some_and(hit)
                || self.singletons.get(&(addr, topics[1])).is_some_and(hit)
        } else {
            self.by_addr.get(&addr).is_some_and(hit)
        }
    }
}

#[test]
fn standalone_v2_example_quotes_and_rolls_back() {
    let pair_addr = [0x10; 20];
    let pool_key = PoolKey::Address(pair_addr);

    let mut store = VenueStore::default();
    let pool = ConstantProductV2Pool::new(
        pair_addr,
        "v2-usdc-wmon",
        TokenInfo::new(USDC, 6),
        TokenInfo::new(WMON, 6),
        3_000, // 30 bps = 3_000 ppm
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000_000, 2_000_000, 100);
    store.register_pool(Box::new(pool)).unwrap();

    let head_100 = head(100, 1, None);
    store.seed_canonical(&head_100);

    let head_101 = head(101, 2, Some(1));
    store.apply_block(&head_101, &[sync_log(pair_addr, 1_000_000, 4_000_000)]);

    let ctx = QuoteContext::direct();
    let mut curves: Vec<(PoolKey, PoolCurve)> = Vec::with_capacity(4);
    store.curves_for_pair_into(USDC, WMON, &ctx, &mut curves);
    assert_eq!(curves.len(), 1);
    assert_eq!(curves[0].0, pool_key);

    let best_101 = store.best_quote_for_pair(USDC, WMON, 10_000, &ctx).unwrap();
    assert_eq!(best_101.pool_key, pool_key);
    assert_eq!(best_101.quote.amount_out_raw, 39_486);

    store.reject_proposal(ProposalKey::from_head(&head_101));
    let restored = store
        .quote(pool_key, &QuoteRequest::new(USDC, WMON, 10_000, ctx))
        .unwrap();
    assert!(best_101.quote.amount_out_raw > restored.amount_out_raw);
    assert_eq!(store.active_block_number(), 100);
}

#[test]
fn runtime_filter_attachment_quoting_two_step_hydration_and_rollback_example() {
    struct VenueQuoteObserver {
        curves_buf: Vec<(PoolKey, PoolCurve)>,
        observed_outputs: Vec<(u64, u128)>,
        rollbacks: usize,
    }

    impl Strategy for VenueQuoteObserver {
        fn name(&self) -> &'static str {
            "venue-quote-observer"
        }

        fn on_event(&mut self, world: &WorldState, event: &Event, _out: &mut ActionBuf) {
            if let Some(venues) = world.venues() {
                let ctx = QuoteContext::direct();
                venues.curves_for_pair_into(USDC, WMON, &ctx, &mut self.curves_buf);
                if let Some(best) = venues.best_quote_for_pair(USDC, WMON, 10_000, &ctx) {
                    self.observed_outputs
                        .push((venues.active_block_number(), best.quote.amount_out_raw));
                }
            }
            if matches!(
                event,
                Event::Chain {
                    event: ChainEvent::ProposalRejected { .. },
                    ..
                }
            ) {
                self.rollbacks += 1;
            }
        }
    }

    let pair_addr = [0x20; 20];
    let runtime_addr = [0x21; 20];
    let spam_addr = [0xfe; 20];

    // 1. Build store, derive owned filter + opt-in reader before moving store into RuntimeBuilder.
    let mut store = VenueStore::default();
    let pool = ConstantProductV2Pool::new(
        pair_addr,
        "v2-primary",
        TokenInfo::new(USDC, 6),
        TokenInfo::new(WMON, 6),
        0,
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000_000, 2_000_000, 100);
    store.register_pool(Box::new(pool)).unwrap();

    let filter = VenueLogFilter::from_store(&store);
    assert!(filter.wants(pair_addr, &[*TOPIC_V2_SYNC]));
    assert!(!filter.wants(spam_addr, &[*TOPIC_V2_SYNC]));
    assert_eq!(store.subscribed_addresses().count(), 1);
    assert_eq!(store.singleton_subscriptions().count(), 0);

    let quickstart = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config/quickstart.toml");
    let cfg = BotConfig::load_with_options(&quickstart, true).unwrap();

    // Verify RuntimeBuilder wiring compiles cleanly with filter + ChannelChainFeed + VenueStore.
    let (_tx, feed) = ChannelChainFeed::new(
        "filtered-exec-events",
        ChainFeedCapabilities::full_exec_events(),
        64,
    );
    let _builder = RuntimeBuilder::standard(cfg.clone(), Some(ShadowMode::Local))
        .without_prop_amm_bootstrap()
        .with_chain_feed(Box::new(feed))
        .with_venue_store(VenueStore::default());

    // 2. Drive deterministic EngineCore with the attached store + filtered logs + rollback.
    let reader = store.snapshot_reader();
    let t0 = Instant::now();
    let now_ns = 1_700_000_000_000_000_000u64;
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
    world.venues = Some(store);

    let mut core = EngineCore::new(
        world,
        VenueQuoteObserver {
            curves_buf: Vec::with_capacity(4),
            observed_outputs: Vec::new(),
            rollbacks: 0,
        },
    );

    // Block 100 seeds canonical baseline.
    let h100 = head(100, 1, None);
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h100.clone(),
                snapshot: None,
                logs: vec![],
            },
            from_fallback: false,
        },
        t0,
        now_ns,
    );
    let out_100 = reader
        .load()
        .best_quote_for_pair(USDC, WMON, 10_000, &QuoteContext::direct())
        .unwrap()
        .quote
        .amount_out_raw;

    // Block 101 applies filtered Sync log (dropping spam_addr before allocation).
    let raw_logs = vec![
        sync_log(spam_addr, 1, 999_999_999),
        sync_log(pair_addr, 1_000_000, 4_000_000),
    ];
    let kept: Vec<ChainLog> = raw_logs
        .into_iter()
        .filter(|l| filter.wants(l.address, &l.topics))
        .collect();
    assert_eq!(kept.len(), 1);
    let h101 = head(101, 2, Some(1));
    let _ = core.step(
        Event::Chain {
            event: ChainEvent::Block {
                head: h101.clone(),
                snapshot: None,
                logs: kept,
            },
            from_fallback: false,
        },
        t0 + Duration::from_millis(300),
        now_ns + 300_000_000,
    );
    let out_101 = reader
        .load()
        .best_quote_for_pair(USDC, WMON, 10_000, &QuoteContext::direct())
        .unwrap()
        .quote
        .amount_out_raw;
    assert!(out_101 > out_100);

    // Two-step runtime hydration at block 101: register uninitialized model, then keyed snapshot.
    let rt_key = PoolKey::Address(runtime_addr);
    let empty_rt = ConstantProductV2Pool::new(
        runtime_addr,
        "v2-runtime",
        TokenInfo::new(USDC, 6),
        TokenInfo::new(WMON, 6),
        0,
        UpdateMode::EventsOnly,
    );
    let hydrated_rt = empty_rt.clone().with_reserves(1_000_000, 6_000_000, 101);
    {
        let venues = core.world.venues_mut().unwrap();
        // Direct stateful registration is rejected while both 100 and 101 are cached.
        assert!(venues.register_pool(Box::new(hydrated_rt.clone())).is_err());
        // Two-step path succeeds and scopes reserves strictly to proposal 101.
        venues.register_pool(Box::new(empty_rt)).unwrap();
        let bctx = BlockContext {
            block_number: 101,
            proposal_key: Some(ProposalKey::from_head(&h101)),
            ..Default::default()
        };
        assert!(
            venues
                .update_pool_snapshot(rt_key, Box::new(hydrated_rt), &bctx, 1_000)
                .unwrap()
        );
    }
    assert_eq!(
        reader
            .load()
            .best_quote_for_pair(USDC, WMON, 10_000, &QuoteContext::direct())
            .unwrap()
            .pool_key,
        rt_key
    );

    // Reject block 101 -> rolls back both primary pool reserves and runtime hydrated pool!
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
        t0 + Duration::from_millis(600),
        now_ns + 600_000_000,
    );
    let snap_after = reader.load();
    assert_eq!(snap_after.block_number, 100);
    assert!(
        snap_after
            .quote(rt_key, &QuoteRequest::new(USDC, WMON, 10_000, QuoteContext::direct()))
            .is_err()
    );
    assert_eq!(
        snap_after
            .best_quote_for_pair(USDC, WMON, 10_000, &QuoteContext::direct())
            .unwrap()
            .quote
            .amount_out_raw,
        out_100
    );
    assert_eq!(core.strategy.rollbacks, 1);
}
