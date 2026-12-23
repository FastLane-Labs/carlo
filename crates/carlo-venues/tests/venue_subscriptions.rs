use anyhow::{Result, bail};
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_venues::models::concentrated::TOPIC_V4_SWAP;
use carlo_venues::models::v2::TOPIC_V2_SYNC;
use carlo_venues::{
    BlockContext, ConcentratedLiquidityPool, ConstantProductV2Pool, HookConfig, PoolCapacity,
    PoolEventTag, PoolIdx, PoolKey, PoolMetadata, QuoteContext, QuoteRequest, TokenInfo,
    TriggerCondition, U256, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool, VenueQuote,
    VenueStore, VenueTriggerEvent,
};
use std::any::Any;
use std::collections::{HashMap, HashSet};

const TOK_A: [u8; 20] = [0x01; 20];
const TOK_B: [u8; 20] = [0x02; 20];

const ADDR_V2: [u8; 20] = [0x10; 20];
const ADDR_MGR: [u8; 20] = [0x20; 20];
const ADDR_AUX: [u8; 20] = [0x30; 20];
const ADDR_SHARED: [u8; 20] = [0x40; 20];
const ADDR_EXPLICIT_ONLY: [u8; 20] = [0x50; 20];
const ADDR_FALLBACK_PRIMARY: [u8; 20] = [0x60; 20];
const ADDR_SPAM: [u8; 20] = [0xfe; 20];

const POOL_ID_1: [u8; 32] = [0x11; 32];
const POOL_ID_2: [u8; 32] = [0x22; 32];
const POOL_ID_UNSUBSCRIBED: [u8; 32] = [0x99; 32];

const TOPIC_CUSTOM_A: [u8; 32] = [0xa1; 32];
const TOPIC_CUSTOM_B: [u8; 32] = [0xb2; 32];
const TOPIC_REFRESH: [u8; 32] = [0xc3; 32];
const TOPIC_SPAM: [u8; 32] = [0xdd; 32];

fn head(height: u64, id: u8, parent: Option<u8>) -> ChainBlockHead {
    let mut h = ChainBlockHead::new(height, [id; 32], parent.map(|p| [p; 32]), 1);
    h.proposal_id = Some([id; 32]);
    h
}

fn u256_word(v: u128) -> [u8; 32] {
    U256::from_u128(v).to_be_bytes()
}

fn i256_word(v: i128) -> [u8; 32] {
    if v >= 0 {
        u256_word(v as u128)
    } else {
        let mut out = [0xffu8; 32];
        let bytes = v.to_be_bytes();
        out[16..].copy_from_slice(&bytes);
        out
    }
}

fn addr_word(a: [u8; 20]) -> [u8; 32] {
    let mut out = [0u8; 32];
    out[12..].copy_from_slice(&a);
    out
}

/// Configurable synthetic pool used to test auxiliary contracts, wildcard vs. explicit topic0,
/// zero-topic logs, single-topic logs, and `NeedsRpcRefresh` parity.
#[derive(Clone)]
struct SyntheticPool {
    meta: PoolMetadata,
    rate_bps: u128,
    updates: u64,
    last_block: u64,
    refresh_topic: Option<[u8; 32]>,
}

impl SyntheticPool {
    fn new(meta: PoolMetadata, initial_rate_bps: u128) -> Self {
        Self {
            meta,
            rate_bps: initial_rate_bps,
            updates: 0,
            last_block: 100,
            refresh_topic: None,
        }
    }

    fn with_refresh_topic(mut self, topic: [u8; 32]) -> Self {
        self.refresh_topic = Some(topic);
        self
    }
}

impl VenuePool for SyntheticPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.rate_bps > 0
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
        if !self.is_ready() {
            bail!("not ready");
        }
        let out = req.amount_in_raw.saturating_mul(self.rate_bps) / 10_000;
        let rate = (self.rate_bps as f64) / 10_000.0;
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out,
            effective_rate: rate,
            marginal_rate: rate,
            fee_bps: 0.0,
            gas_estimate: 50_000,
            steps_crossed: 1,
            partial_fill: false,
        })
    }

    fn capacity(
        &self,
        _token_in: [u8; 20],
        _token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        let rate = (self.rate_bps as f64) / 10_000.0;
        Ok(PoolCapacity {
            max_input_raw: 1_000_000_000,
            max_input_human: 1_000.0,
            max_output_raw: 1_000_000_000,
            max_output_human: 1_000.0 * rate,
            virtual_reserve_in: 1_000.0,
            virtual_reserve_out: 1_000.0 * rate,
            spot_rate: rate,
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        let topic0 = log.topics.first().copied().unwrap_or([0u8; 32]);
        if self.refresh_topic == Some(topic0) {
            self.last_block = block.block_number;
            return VenueDeltaOutcome::NeedsRpcRefresh("synthetic_refresh");
        }
        if topic0 == TOPIC_SPAM && !self.meta.subscribed_topics.is_empty() {
            return VenueDeltaOutcome::Ignored;
        }
        let delta = log.data.first().copied().unwrap_or(1) as u128;
        self.rate_bps = self.rate_bps.saturating_add(delta.saturating_mul(10));
        self.updates += 1;
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated {
            event_tag: Some(PoolEventTag::PriceUpdate),
        }
    }
}

/// Owned pre-allocation feed filter constructed strictly from `VenueStore::all_metadata()`.
#[derive(Default)]
struct OwnedTopicRule {
    wildcard: bool,
    topics: HashSet<[u8; 32]>,
}

impl OwnedTopicRule {
    fn add_topics(&mut self, subscribed_topics: &[[u8; 32]]) {
        if subscribed_topics.is_empty() {
            self.wildcard = true;
            self.topics.clear();
        } else if !self.wildcard {
            self.topics.extend(subscribed_topics.iter().copied());
        }
    }

    fn matches(&self, topic0: [u8; 32]) -> bool {
        self.wildcard || self.topics.contains(&topic0)
    }
}

struct OwnedVenueLogFilter {
    /// Any log at an address with fewer than 2 topics falls back to all pools subscribed to that
    /// address.
    by_address: HashMap<[u8; 20], OwnedTopicRule>,
    /// Standalone subscriptions (non-manager addresses, including auxiliary contracts and
    /// `PoolKey::Address` pools) checked for logs with >= 2 topics.
    standalone_by_address: HashMap<[u8; 20], OwnedTopicRule>,
    /// Exact `(manager, pool_id)` subscriptions checked for logs with >= 2 topics.
    by_singleton: HashMap<([u8; 20], [u8; 32]), OwnedTopicRule>,
}

impl OwnedVenueLogFilter {
    fn from_store(store: &VenueStore) -> Self {
        let mut by_address: HashMap<[u8; 20], OwnedTopicRule> = HashMap::new();
        let mut standalone_by_address: HashMap<[u8; 20], OwnedTopicRule> = HashMap::new();
        let mut by_singleton: HashMap<([u8; 20], [u8; 32]), OwnedTopicRule> = HashMap::new();

        for meta in store.all_metadata() {
            let addrs: &[[u8; 20]] = if meta.subscribed_addresses.is_empty() {
                std::slice::from_ref(match &meta.key {
                    PoolKey::Address(a) => a,
                    PoolKey::Singleton { manager, .. } => manager,
                })
            } else {
                &meta.subscribed_addresses
            };
            for &addr in addrs {
                by_address
                    .entry(addr)
                    .or_default()
                    .add_topics(&meta.subscribed_topics);
            }
            match meta.key {
                PoolKey::Singleton { manager, pool_id } => {
                    by_singleton
                        .entry((manager, pool_id))
                        .or_default()
                        .add_topics(&meta.subscribed_topics);
                    for &addr in addrs {
                        if addr != manager {
                            standalone_by_address
                                .entry(addr)
                                .or_default()
                                .add_topics(&meta.subscribed_topics);
                        }
                    }
                }
                PoolKey::Address(_) => {
                    for &addr in addrs {
                        standalone_by_address
                            .entry(addr)
                            .or_default()
                            .add_topics(&meta.subscribed_topics);
                    }
                }
            }
        }
        Self {
            by_address,
            standalone_by_address,
            by_singleton,
        }
    }

    fn wants_log(&self, address: [u8; 20], topics: &[[u8; 32]]) -> bool {
        let topic0 = topics.first().copied().unwrap_or([0u8; 32]);
        if topics.len() >= 2 {
            let standalone_ok = self
                .standalone_by_address
                .get(&address)
                .is_some_and(|rule| rule.matches(topic0));
            let singleton_ok = self
                .by_singleton
                .get(&(address, topics[1]))
                .is_some_and(|rule| rule.matches(topic0));
            standalone_ok || singleton_ok
        } else {
            self.by_address
                .get(&address)
                .is_some_and(|rule| rule.matches(topic0))
        }
    }
}

fn build_mixed_store() -> (VenueStore, Vec<PoolKey>) {
    let mut store = VenueStore::default();
    let tokens = vec![TokenInfo::new(TOK_A, 6), TokenInfo::new(TOK_B, 6)];

    // 0: V2 pool with explicit TOPIC_V2_SYNC
    let v2 = ConstantProductV2Pool::new(
        ADDR_V2,
        "v2",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        30,
        UpdateMode::EventsOnly,
    )
    .with_reserves(1_000_000, 2_000_000, 100);
    let k0 = v2.metadata().key;
    store.register_pool(Box::new(v2)).unwrap();

    // 1 & 2: Two V4 singleton pools sharing ADDR_MGR with distinct IDs.
    let v4_1 = ConcentratedLiquidityPool::new_v4(
        ADDR_MGR,
        POOL_ID_1,
        "v4-1",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        3000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 1_000_000, 100)
    .with_ticks([(-60, 1_000_000), (60, -1_000_000)]);
    let k1 = v4_1.metadata().key;
    store.register_pool(Box::new(v4_1)).unwrap();

    let v4_2 = ConcentratedLiquidityPool::new_v4(
        ADDR_MGR,
        POOL_ID_2,
        "v4-2",
        TokenInfo::new(TOK_A, 6),
        TokenInfo::new(TOK_B, 6),
        3000,
        60,
        UpdateMode::EventsOnly,
    )
    .with_state(U256::Q96, 0, 2_000_000, 100)
    .with_ticks([(-60, 2_000_000), (60, -2_000_000)]);
    let k2 = v4_2.metadata().key;
    store.register_pool(Box::new(v4_2)).unwrap();

    // 3: Standalone pool subscribed to ADDR_MGR (sharing manager address!) AND auxiliary ADDR_AUX
    // with duplicate address entry in subscribed_addresses.
    let k3 = PoolKey::Address(ADDR_AUX);
    let aux_meta = PoolMetadata::new(k3, VenueKind::Custom("aux".into()), "aux", tokens.clone())
        .with_subscribed_addresses(vec![ADDR_AUX, ADDR_MGR, ADDR_AUX])
        .with_subscribed_topics(vec![TOPIC_CUSTOM_A, TOPIC_REFRESH]);
    store
        .register_pool(Box::new(
            SyntheticPool::new(aux_meta, 10_000).with_refresh_topic(TOPIC_REFRESH),
        ))
        .unwrap();

    // 4 & 5: Explicit topic pool AND wildcard topic pool sharing ADDR_SHARED (wildcard must win!).
    let k4 = PoolKey::Address(ADDR_SHARED);
    let shared_explicit_meta =
        PoolMetadata::new(k4, VenueKind::Custom("shared-exp".into()), "shared-exp", tokens.clone())
            .with_subscribed_addresses(vec![ADDR_SHARED])
            .with_subscribed_topics(vec![TOPIC_CUSTOM_A]);
    store
        .register_pool(Box::new(SyntheticPool::new(shared_explicit_meta, 10_500)))
        .unwrap();

    let k5 = PoolKey::Address([0x41; 20]);
    let shared_wild_meta =
        PoolMetadata::new(k5, VenueKind::Custom("shared-wild".into()), "shared-wild", tokens.clone())
            .with_subscribed_addresses(vec![ADDR_SHARED])
            .with_subscribed_topics(Vec::new()); // wildcard!
    store
        .register_pool(Box::new(SyntheticPool::new(shared_wild_meta, 11_000)))
        .unwrap();

    // 6: Explicit-only address accepting TOPIC_CUSTOM_B and zero-topic ([0; 32]).
    let k6 = PoolKey::Address(ADDR_EXPLICIT_ONLY);
    let explicit_meta = PoolMetadata::new(
        k6,
        VenueKind::Custom("explicit".into()),
        "explicit",
        tokens.clone(),
    )
    .with_subscribed_addresses(vec![ADDR_EXPLICIT_ONLY])
    .with_subscribed_topics(vec![TOPIC_CUSTOM_B, [0u8; 32]]);
    store
        .register_pool(Box::new(SyntheticPool::new(explicit_meta, 12_000)))
        .unwrap();

    // 7: Pool with empty subscribed_addresses (must fall back to primary address) and wildcard topics.
    let k7 = PoolKey::Address(ADDR_FALLBACK_PRIMARY);
    let fallback_meta = PoolMetadata::new(
        k7,
        VenueKind::Custom("fallback".into()),
        "fallback",
        tokens,
    )
    .with_subscribed_addresses(Vec::new())
    .with_subscribed_topics(Vec::new());
    store
        .register_pool(Box::new(SyntheticPool::new(fallback_meta, 13_000)))
        .unwrap();

    // Register hooks on multiple pools + global hook to verify exact trigger order parity.
    store.register_hook(HookConfig::new(
        "global-any",
        None,
        TriggerCondition::AnyStateChange,
    ));
    store.register_hook(HookConfig::new(
        "v2-sync",
        Some(k0),
        TriggerCondition::EventEmitted {
            topic0: Some(*TOPIC_V2_SYNC),
            event_tag: Some(PoolEventTag::Sync),
        },
    ));

    store.seed_canonical(&head(100, 1, None));
    (store, vec![k0, k1, k2, k3, k4, k5, k6, k7])
}

#[test]
fn empty_store_exposes_empty_borrowed_subscriptions() {
    let store = VenueStore::default();
    assert!(store.all_metadata().is_empty());
    assert_eq!(store.subscribed_addresses().count(), 0);
    assert_eq!(store.singleton_subscriptions().count(), 0);
}

#[test]
fn borrowed_accessors_match_dense_indices_and_filter_rules() {
    let (store, keys) = build_mixed_store();

    // Dense index ordering matches `metadata(idx)` exactly.
    let all = store.all_metadata();
    assert_eq!(all.len(), keys.len());
    for (i, meta) in all.iter().enumerate() {
        let idx = PoolIdx(i as u32);
        assert_eq!(meta.key, keys[i]);
        assert_eq!(store.metadata(idx).unwrap().key, meta.key);
    }

    // Subscribed addresses include primary fallback, manager, auxiliary, shared, explicit-only
    // with zero duplicates.
    let addrs: HashSet<[u8; 20]> = store.subscribed_addresses().copied().collect();
    let expected_addrs: HashSet<[u8; 20]> = [
        ADDR_V2,
        ADDR_MGR,
        ADDR_AUX,
        ADDR_SHARED,
        ADDR_EXPLICIT_ONLY,
        ADDR_FALLBACK_PRIMARY,
    ]
    .into_iter()
    .collect();
    assert_eq!(addrs, expected_addrs);
    assert_eq!(store.subscribed_addresses().count(), expected_addrs.len());

    // Singleton subscriptions list both IDs on the shared manager.
    let singletons: HashSet<([u8; 20], [u8; 32])> =
        store.singleton_subscriptions().copied().collect();
    let expected_singletons: HashSet<([u8; 20], [u8; 32])> =
        [(ADDR_MGR, POOL_ID_1), (ADDR_MGR, POOL_ID_2)]
            .into_iter()
            .collect();
    assert_eq!(singletons, expected_singletons);

    // Filter edge-case checks:
    let filter = OwnedVenueLogFilter::from_store(&store);
    // Unsubscribed address rejected
    assert!(!filter.wants_log(ADDR_SPAM, &[*TOPIC_V2_SYNC]));
    // Unsubscribed singleton pool_id with V4 swap topic rejected (standalone at ADDR_MGR only wants TOPIC_CUSTOM_A / TOPIC_REFRESH)
    assert!(!filter.wants_log(ADDR_MGR, &[*TOPIC_V4_SWAP, POOL_ID_UNSUBSCRIBED]));
    // Subscribed singleton pool_ids accepted
    assert!(filter.wants_log(ADDR_MGR, &[*TOPIC_V4_SWAP, POOL_ID_1]));
    assert!(filter.wants_log(ADDR_MGR, &[*TOPIC_V4_SWAP, POOL_ID_2]));
    // Standalone subscription at ADDR_MGR accepted even with an unsubscribed topics[1]
    assert!(filter.wants_log(ADDR_MGR, &[TOPIC_CUSTOM_A, POOL_ID_UNSUBSCRIBED]));
    // Missing second topic at ADDR_MGR preserves address-based fallback (accepted for V4 swap topic!)
    assert!(filter.wants_log(ADDR_MGR, &[*TOPIC_V4_SWAP]));
    // Wildcard + explicit at ADDR_SHARED: wildcard wins, so arbitrary topic0 and zero-topic logs pass
    assert!(filter.wants_log(ADDR_SHARED, &[TOPIC_SPAM]));
    assert!(filter.wants_log(ADDR_SHARED, &[]));
    // Explicit-only address: accepts TOPIC_CUSTOM_B and zero-topic (matching [0; 32]), rejects TOPIC_SPAM
    assert!(filter.wants_log(ADDR_EXPLICIT_ONLY, &[TOPIC_CUSTOM_B]));
    assert!(filter.wants_log(ADDR_EXPLICIT_ONLY, &[]));
    assert!(!filter.wants_log(ADDR_EXPLICIT_ONLY, &[TOPIC_SPAM]));
    // Empty subscribed_addresses falls back to primary address
    assert!(filter.wants_log(ADDR_FALLBACK_PRIMARY, &[TOPIC_SPAM]));
    assert!(filter.wants_log(ADDR_FALLBACK_PRIMARY, &[]));
}

#[test]
fn filtered_and_unfiltered_replay_produce_identical_state_refreshes_and_triggers() {
    let (mut unfiltered, keys) = build_mixed_store();
    let (mut filtered, _) = build_mixed_store();
    let filter = OwnedVenueLogFilter::from_store(&filtered);

    let v4_swap_data = [
        i256_word(100),
        i256_word(-99),
        U256::Q96.to_be_bytes(),
        u256_word(1_500_000),
        i256_word(1),
        u256_word(3000),
    ]
    .concat();

    let block_101_logs = vec![
        // Unrelated spam log
        ChainLog {
            address: ADDR_SPAM,
            topics: vec![TOPIC_SPAM],
            data: vec![9],
        },
        // V2 Sync log
        ChainLog {
            address: ADDR_V2,
            topics: vec![*TOPIC_V2_SYNC],
            data: [u256_word(1_200_000), u256_word(2_400_000)].concat(),
        },
        // V4 swap on unsubscribed singleton ID (should be dropped by filter and ignored by unfiltered)
        ChainLog {
            address: ADDR_MGR,
            topics: vec![*TOPIC_V4_SWAP, POOL_ID_UNSUBSCRIBED, addr_word([1; 20])],
            data: v4_swap_data.clone(),
        },
        // V4 swap on POOL_ID_1
        ChainLog {
            address: ADDR_MGR,
            topics: vec![*TOPIC_V4_SWAP, POOL_ID_1, addr_word([1; 20])],
            data: v4_swap_data.clone(),
        },
        // V4 swap on POOL_ID_2
        ChainLog {
            address: ADDR_MGR,
            topics: vec![*TOPIC_V4_SWAP, POOL_ID_2, addr_word([2; 20])],
            data: v4_swap_data,
        },
        // Standalone pool sharing ADDR_MGR with an unrelated topics[1]
        ChainLog {
            address: ADDR_MGR,
            topics: vec![TOPIC_CUSTOM_A, POOL_ID_UNSUBSCRIBED],
            data: vec![3],
        },
        // Log with only 1 topic on ADDR_MGR (missing topics[1] -> address fallback!)
        ChainLog {
            address: ADDR_MGR,
            topics: vec![TOPIC_CUSTOM_A],
            data: vec![2],
        },
        // Log on ADDR_SHARED with non-explicit topic (hits wildcard pool k5, not explicit k4)
        ChainLog {
            address: ADDR_SHARED,
            topics: vec![TOPIC_CUSTOM_B],
            data: vec![4],
        },
        // Log with 0 topics on ADDR_SHARED (hits wildcard pool k5)
        ChainLog {
            address: ADDR_SHARED,
            topics: vec![],
            data: vec![5],
        },
        // Log with 0 topics on ADDR_EXPLICIT_ONLY (matches explicit [0; 32] on k6)
        ChainLog {
            address: ADDR_EXPLICIT_ONLY,
            topics: vec![],
            data: vec![6],
        },
        // Non-matching topic on ADDR_EXPLICIT_ONLY (filtered out)
        ChainLog {
            address: ADDR_EXPLICIT_ONLY,
            topics: vec![TOPIC_SPAM],
            data: vec![7],
        },
        // Log on primary fallback pool k7 with 0 topics
        ChainLog {
            address: ADDR_FALLBACK_PRIMARY,
            topics: vec![],
            data: vec![8],
        },
    ];

    let block_102_logs = vec![
        // Auxiliary contract log triggering NeedsRpcRefresh on k3
        ChainLog {
            address: ADDR_AUX,
            topics: vec![TOPIC_REFRESH],
            data: vec![],
        },
        // Explicit topic on ADDR_SHARED (hits both k4 and k5)
        ChainLog {
            address: ADDR_SHARED,
            topics: vec![TOPIC_CUSTOM_A],
            data: vec![2],
        },
        // Explicit topic on ADDR_EXPLICIT_ONLY (hits k6)
        ChainLog {
            address: ADDR_EXPLICIT_ONLY,
            topics: vec![TOPIC_CUSTOM_B],
            data: vec![3],
        },
    ];

    for (h, raw_logs) in [
        (head(101, 2, Some(1)), block_101_logs),
        (head(102, 3, Some(2)), block_102_logs),
    ] {
        let kept_logs: Vec<ChainLog> = raw_logs
            .iter()
            .filter(|log| filter.wants_log(log.address, &log.topics))
            .cloned()
            .collect();
        // Confirm the filter actually dropped irrelevant spam/unsubscribed logs on block 101.
        if h.block_number == 101 {
            assert!(kept_logs.len() < raw_logs.len());
        }

        let out_u = unfiltered.apply_block(&h, &raw_logs);
        let out_f = filtered.apply_block(&h, &kept_logs);

        assert_eq!(out_u.proposal_key, out_f.proposal_key);
        assert_eq!(out_u.updated_pools, out_f.updated_pools);
        assert_eq!(out_u.rpc_refresh_needed, out_f.rpc_refresh_needed);

        let mut trig_u: Vec<VenueTriggerEvent> = Vec::new();
        let mut trig_f: Vec<VenueTriggerEvent> = Vec::new();
        unfiltered.drain_triggers_into(&mut trig_u);
        filtered.drain_triggers_into(&mut trig_f);
        assert_eq!(trig_u.len(), trig_f.len());
        assert!(!trig_u.is_empty());
        for (a, b) in trig_u.iter().zip(trig_f.iter()) {
            assert_eq!(a.hook_id, b.hook_id);
            assert_eq!(a.hook_name, b.hook_name);
            assert_eq!(a.pool_idx, b.pool_idx);
            assert_eq!(a.pool_key, b.pool_key);
            assert_eq!(a.block_number, b.block_number);
            assert_eq!(a.proposal_key, b.proposal_key);
            assert_eq!(a.cause, b.cause);
        }

        let req = QuoteRequest::new(TOK_A, TOK_B, 10_000, QuoteContext::direct());
        for (i, &key) in keys.iter().enumerate() {
            let idx = PoolIdx(i as u32);
            assert_eq!(unfiltered.is_pool_stale(idx), filtered.is_pool_stale(idx));
            assert_eq!(
                unfiltered.quote(key, &req).ok(),
                filtered.quote(key, &req).ok(),
                "quote mismatch for pool {key:?} at block {}",
                h.block_number
            );
        }
        assert_eq!(
            unfiltered
                .best_quote_for_pair(TOK_A, TOK_B, 10_000, &QuoteContext::direct())
                .map(|r| (r.pool_idx, r.pool_key, r.quote)),
            filtered
                .best_quote_for_pair(TOK_A, TOK_B, 10_000, &QuoteContext::direct())
                .map(|r| (r.pool_idx, r.pool_key, r.quote)),
        );
    }

    // Confirm k3 became stale on both stores from the auxiliary contract NeedsRpcRefresh log.
    assert!(unfiltered.is_pool_stale(PoolIdx(3)));
    assert!(filtered.is_pool_stale(PoolIdx(3)));
}
