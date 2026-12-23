use anyhow::{Result, bail};
use carlo_core::chain_feed::{ChainBlockHead, ChainLog};
use carlo_core::proposal_tree::ProposalKey;
use carlo_venues::{
    BlockContext, ConstantProductV2Pool, ContextMatcher, PoolCapacity, PoolCurve, PoolIdx, PoolKey,
    PoolMatcher, PoolMetadata, QuoteAdjustment, QuoteContext, QuoteOverrideRule, QuoteRequest,
    StorageUpdate, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool, VenueQuote,
    VenueStore,
};
use std::any::Any;

const TOK_A: [u8; 20] = [0x01; 20];
const TOK_B: [u8; 20] = [0x02; 20];
const TOK_C: [u8; 20] = [0x03; 20];

fn head(height: u64, id: u8, parent: Option<u8>, ts: u64) -> ChainBlockHead {
    let mut h = ChainBlockHead::new(height, [id; 32], parent.map(|p| [p; 32]), 1);
    h.proposal_id = Some([id; 32]);
    h.timestamp = Some(ts);
    h
}

/// Custom pool whose behavior (failing quote, zero output, clock sensitivity, fixed rate) can be
/// configured deterministically for golden comparison tests.
#[derive(Clone)]
struct BehaviorPool {
    meta: PoolMetadata,
    ready: bool,
    fail_quote: bool,
    zero_output: bool,
    base_rate: f64,
    expire_after_block: Option<u64>,
    expire_after_ts: Option<u64>,
    last_block: u64,
}

impl BehaviorPool {
    fn new(addr: [u8; 20], label: &str, base_rate: f64) -> Self {
        Self {
            meta: PoolMetadata::new(
                PoolKey::Address(addr),
                VenueKind::Custom("behavior".into()),
                label,
                vec![TokenInfo::new(TOK_A, 6), TokenInfo::new(TOK_B, 6)],
            ),
            ready: true,
            fail_quote: false,
            zero_output: false,
            base_rate,
            expire_after_block: None,
            expire_after_ts: None,
            last_block: 100,
        }
    }
}

impl VenuePool for BehaviorPool {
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

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if self.fail_quote {
            bail!("intentional quote failure");
        }
        if let Some(max_b) = self.expire_after_block
            && req.context.block_number > max_b
        {
            bail!("expired by block");
        }
        if let Some(max_ts) = self.expire_after_ts
            && req.context.timestamp > max_ts
        {
            bail!("expired by timestamp");
        }
        let out = if self.zero_output {
            0
        } else {
            ((req.amount_in_raw as f64) * self.base_rate).floor() as u128
        };
        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: req.amount_in_raw,
            amount_out_raw: out,
            effective_rate: if out > 0 { self.base_rate } else { 0.0 },
            marginal_rate: if out > 0 { self.base_rate } else { 0.0 },
            fee_bps: 0.0,
            gas_estimate: 50_000,
            steps_crossed: 1,
            partial_fill: false,
        })
    }

    fn curve(
        &self,
        _token_in: [u8; 20],
        _token_out: [u8; 20],
        ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if self.fail_quote {
            bail!("intentional curve failure");
        }
        if let Some(max_b) = self.expire_after_block
            && ctx.block_number > max_b
        {
            bail!("expired by block");
        }
        if let Some(max_ts) = self.expire_after_ts
            && ctx.timestamp > max_ts
        {
            bail!("expired by timestamp");
        }
        Ok(PoolCurve {
            r0: if self.zero_output { 0.0 } else { self.base_rate },
            r1: -1e-6,
            r2: 0.0,
            max_input_raw: if self.zero_output { 0 } else { 1_000_000_000 },
            max_input_human: if self.zero_output { 0.0 } else { 1_000.0 },
            max_output_raw: if self.zero_output { 0 } else { 1_000_000_000 },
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
    ) -> Result<PoolCapacity> {
        Ok(PoolCapacity {
            max_input_raw: 1_000_000_000,
            max_input_human: 1_000.0,
            max_output_raw: 1_000_000_000,
            max_output_human: 1_000.0 * self.base_rate,
            virtual_reserve_in: 1_000.0,
            virtual_reserve_out: 1_000.0 * self.base_rate,
            spot_rate: self.base_rate,
        })
    }

    fn apply_storage_update(
        &mut self,
        update: &StorageUpdate,
        block: &BlockContext,
    ) -> VenueDeltaOutcome {
        let bps = u128::from_be_bytes(update.value[16..32].try_into().unwrap());
        self.base_rate = (bps as f64) / 10_000.0;
        self.last_block = block.block_number;
        VenueDeltaOutcome::Updated { event_tag: None }
    }
}

fn assert_surfaces_match(
    store: &VenueStore,
    token_in: [u8; 20],
    token_out: [u8; 20],
    amount: u128,
    ctx: &QuoteContext,
    exclude: Option<[u8; 20]>,
) {
    let snap = store.snapshot();

    let bq_store = store.best_quote_for_pair(token_in, token_out, amount, ctx);
    let bq_snap = snap.best_quote_for_pair(token_in, token_out, amount, ctx);
    assert_eq!(
        bq_store.map(|r| (r.pool_idx, r.pool_key, r.quote)),
        bq_snap.map(|r| (r.pool_idx, r.pool_key, r.quote))
    );

    let c_store = store.curves_for_pair(token_in, token_out, ctx);
    let c_snap = snap.curves_for_pair(token_in, token_out, ctx);
    assert_eq!(c_store, c_snap);

    let mut into_store = Vec::new();
    let mut into_snap = Vec::new();
    store.curves_for_pair_into(token_in, token_out, ctx, &mut into_store);
    snap.curves_for_pair_into(token_in, token_out, ctx, &mut into_snap);
    assert_eq!(into_store, c_store);
    assert_eq!(into_snap, c_snap);

    let m_store = store.moose_lanes_for_pair(token_in, token_out, ctx, exclude);
    let m_snap = snap.moose_lanes_for_pair(token_in, token_out, ctx, exclude);
    assert_eq!(m_store, m_snap);
}

#[test]
fn pair_queries_golden_parity_ties_filters_overrides_and_caps() {
    let ctx = QuoteContext::direct();

    // 1. Empty store (no pools)
    let mut store = VenueStore::default();
    store.seed_canonical(&head(100, 1, None, 1_000));
    assert_surfaces_match(&store, TOK_A, TOK_B, 10_000, &ctx, None);
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 10_000, &ctx).is_none());
    assert!(store.curves_for_pair(TOK_A, TOK_B, &ctx).is_empty());
    assert!(store.moose_lanes_for_pair(TOK_A, TOK_B, &ctx, None).is_empty());

    // 2. Single pool
    let mut single = VenueStore::default();
    let p_single = BehaviorPool::new([0x10; 20], "single", 2.0);
    single.register_pool(Box::new(p_single)).unwrap();
    single.seed_canonical(&head(100, 1, None, 1_000));
    assert_surfaces_match(&single, TOK_A, TOK_B, 10_000, &ctx, None);
    assert_eq!(
        single
            .best_quote_for_pair(TOK_A, TOK_B, 10_000, &ctx)
            .unwrap()
            .quote
            .amount_out_raw,
        20_000
    );

    // 3. Mixed store: equal rates (tie order), higher leader, unready, failing, zero-out, stale,
    //    plus overrides & zero/nonzero caps.
    let mut mixed = VenueStore::default();
    let k_tie1 = PoolKey::Address([0x21; 20]);
    let k_tie2 = PoolKey::Address([0x22; 20]);
    let k_leader = PoolKey::Address([0x23; 20]);
    let k_unready = PoolKey::Address([0x24; 20]);
    let k_fail = PoolKey::Address([0x25; 20]);
    let k_zero = PoolKey::Address([0x26; 20]);
    let k_stale = PoolKey::Address([0x27; 20]);
    let k_capped = PoolKey::Address([0x28; 20]);

    mixed.register_pool(Box::new(BehaviorPool::new([0x21; 20], "tie1", 2.0))).unwrap();
    mixed.register_pool(Box::new(BehaviorPool::new([0x22; 20], "tie2", 2.0))).unwrap();
    mixed.register_pool(Box::new(BehaviorPool::new([0x23; 20], "leader", 2.5))).unwrap();

    let mut unready = BehaviorPool::new([0x24; 20], "unready", 9.0);
    unready.ready = false;
    unready.last_block = 0;
    mixed.register_pool(Box::new(unready)).unwrap();

    let mut failing = BehaviorPool::new([0x25; 20], "fail", 9.0);
    failing.fail_quote = true;
    mixed.register_pool(Box::new(failing)).unwrap();

    let mut zero = BehaviorPool::new([0x26; 20], "zero", 9.0);
    zero.zero_output = true;
    mixed.register_pool(Box::new(zero)).unwrap();

    mixed.register_pool(Box::new(BehaviorPool::new([0x27; 20], "stale", 10.0))).unwrap();
    mixed.register_pool(Box::new(BehaviorPool::new([0x28; 20], "capped", 3.0))).unwrap();

    mixed.seed_canonical(&head(100, 1, None, 1_000));
    // Mark ONLY k_stale stale by invalidating all and refreshing the other ready pools? Simpler:
    // use a zero-cap override on k_capped (disables it via cap=0) and a fee override on k_leader,
    // and invalidate k_stale via NeedsRpcRefresh log!
    mixed.add_override_rule(QuoteOverrideRule::new(
        "zero-cap",
        PoolMatcher::Pool(k_capped),
        ContextMatcher::AnyContext,
        QuoteAdjustment::FixedInputCapRaw(0),
    ));
    // Penalize k_leader from 2.5 -> 2.0 (20% = 2000 bps extra fee) so k_tie1, k_tie2, and k_leader
    // all have r0 == 2.0, testing stable tie order AND first-wins best quote!
    mixed.add_override_rule(QuoteOverrideRule::new(
        "leader-fee",
        PoolMatcher::Pool(k_leader),
        ContextMatcher::AnyContext,
        QuoteAdjustment::ExtraFeeBps(2_000.0),
    ));
    // Mark k_stale stale via gap -> then restore non-stale? Better: update k_stale to unready or
    // invalidate all and restore non-stale via update_pool_snapshot!
    mixed.invalidate_all_pools();
    let bctx = BlockContext {
        block_number: 100,
        proposal_key: mixed.active_proposal(),
        timestamp: 1_000,
        base_fee_wei: 0,
    };
    for (key, addr, label, rate) in [
        (k_tie1, [0x21; 20], "tie1", 2.0),
        (k_tie2, [0x22; 20], "tie2", 2.0),
        (k_leader, [0x23; 20], "leader", 2.5),
        (k_capped, [0x28; 20], "capped", 3.0),
    ] {
        mixed
            .update_pool_snapshot(key, Box::new(BehaviorPool::new(addr, label, rate)), &bctx, 100)
            .unwrap();
    }
    let mut failing2 = BehaviorPool::new([0x25; 20], "fail", 9.0);
    failing2.fail_quote = true;
    mixed
        .update_pool_snapshot(k_fail, Box::new(failing2), &bctx, 100)
        .unwrap();
    let mut zero2 = BehaviorPool::new([0x26; 20], "zero", 9.0);
    zero2.zero_output = true;
    mixed
        .update_pool_snapshot(k_zero, Box::new(zero2), &bctx, 100)
        .unwrap();
    assert!(mixed.is_pool_stale(mixed.index_of(k_stale).unwrap()));
    assert!(!mixed.get(k_unready).unwrap().is_ready());
    assert!(!mixed.is_pool_stale(mixed.index_of(k_tie1).unwrap()));

    assert_surfaces_match(&mixed, TOK_A, TOK_B, 10_000, &ctx, None);

    // First best quote wins tie: k_tie1 (idx 0) beats k_tie2 (idx 1) and k_leader (idx 2, 2.5*0.8=2.0).
    let best = mixed.best_quote_for_pair(TOK_A, TOK_B, 10_000, &ctx).unwrap();
    assert_eq!(best.pool_key, k_tie1);
    assert_eq!(best.pool_idx, PoolIdx(0));
    assert_eq!(best.quote.amount_out_raw, 20_000);

    // Stable sort preserves exact registration order among equal r0 curves; stale/unready/fail/zero/capped excluded.
    let curves = mixed.curves_for_pair(TOK_A, TOK_B, &ctx);
    let curve_keys: Vec<PoolKey> = curves.iter().map(|(k, _)| *k).collect();
    assert_eq!(curve_keys, vec![k_tie1, k_tie2, k_leader]);
    assert!(curves.windows(2).all(|w| w[0].1.r0 >= w[1].1.r0));

    // Check Moose lanes with exclusion of leading pool vs. exclusion of every pool.
    let mut ranked = VenueStore::default();
    let addr1 = [0x31; 20];
    let addr2 = [0x32; 20];
    let addr3 = [0x33; 20];
    ranked.register_pool(Box::new(BehaviorPool::new(addr2, "mid", 2.0))).unwrap();
    ranked.register_pool(Box::new(BehaviorPool::new(addr1, "top", 3.0))).unwrap();
    ranked.register_pool(Box::new(BehaviorPool::new(addr3, "low", 1.5))).unwrap();
    ranked.seed_canonical(&head(100, 1, None, 1_000));

    assert_surfaces_match(&ranked, TOK_A, TOK_B, 10_000, &ctx, None);
    assert_surfaces_match(&ranked, TOK_A, TOK_B, 10_000, &ctx, Some(addr1));

    // Without exclusion: 3 lanes; top lane has start_offset_wad == 0, mid lane has positive offset.
    let all_lanes = ranked.moose_lanes_for_pair(TOK_A, TOK_B, &ctx, None);
    assert_eq!(all_lanes.len(), 3);
    assert_eq!(all_lanes[0].start_offset_wad, 0);
    assert!(all_lanes[1].start_offset_wad > 0);

    // Excluding the leading pool (addr1, r0=3.0) makes addr2 (r0=2.0) the new best (offset 0)!
    let excl_top = ranked.moose_lanes_for_pair(TOK_A, TOK_B, &ctx, Some(addr1));
    assert_eq!(excl_top.len(), 2);
    assert_eq!(excl_top[0].start_offset_wad, 0);
    assert!(excl_top[1].start_offset_wad > 0);

    // Excluding every pool in a single-pool store returns empty.
    let excl_all = single.moose_lanes_for_pair(TOK_A, TOK_B, &ctx, Some([0x10; 20]));
    assert!(excl_all.is_empty());
    assert_surfaces_match(&single, TOK_A, TOK_B, 10_000, &ctx, Some([0x10; 20]));
}

#[test]
fn clock_inheritance_explicit_context_branch_snapshots_and_buffer_reuse() {
    let mut store = VenueStore::default();
    let mut p = BehaviorPool::new([0x41; 20], "expiring", 2.0);
    p.expire_after_block = Some(100);
    p.expire_after_ts = Some(1_000);
    store.register_pool(Box::new(p)).unwrap();
    store.seed_canonical(&head(100, 1, None, 1_000));

    // Inherited block 100 / timestamp 1000 succeeds.
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 1_000, &QuoteContext::direct()).is_some());
    assert_eq!(store.curves_for_pair(TOK_A, TOK_B, &QuoteContext::direct()).len(), 1);

    // Explicit context past expiry fails even while store is at block 100 / ts 1000.
    let future_block = QuoteContext::direct().with_block_number(101);
    let future_ts = QuoteContext::direct().with_timestamp(1_001);
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 1_000, &future_block).is_none());
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 1_000, &future_ts).is_none());
    assert_surfaces_match(&store, TOK_A, TOK_B, 1_000, &future_block, None);

    // Hold immutable snapshot at block 100, then advance to block 101 / ts 1001.
    let held_snap = store.snapshot();
    store.apply_block(&head(101, 2, Some(1), 1_001), &[]);

    // Store at block 101 sees expiry via inherited clock, while explicit block=100, ts=1000 works.
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 1_000, &QuoteContext::direct()).is_none());
    let past_ctx = QuoteContext::direct().with_block_number(100).with_timestamp(1_000);
    assert!(store.best_quote_for_pair(TOK_A, TOK_B, 1_000, &past_ctx).is_some());
    assert_surfaces_match(&store, TOK_A, TOK_B, 1_000, &QuoteContext::direct(), None);
    assert_surfaces_match(&store, TOK_A, TOK_B, 1_000, &past_ctx, None);

    // Held snapshot remains pinned to block 100 / ts 1000 across the branch advance/switch.
    assert!(held_snap.best_quote_for_pair(TOK_A, TOK_B, 1_000, &QuoteContext::direct()).is_some());
    assert_eq!(held_snap.curves_for_pair(TOK_A, TOK_B, &QuoteContext::direct()).len(), 1);

    // Buffer reuse: two calls reusing one nonempty output buffer preserve capacity and clear on entry.
    let mut buf = Vec::with_capacity(8);
    held_snap.curves_for_pair_into(TOK_A, TOK_B, &QuoteContext::direct(), &mut buf);
    assert_eq!(buf.len(), 1);
    let cap_after_first = buf.capacity();
    let ptr_after_first = buf.as_ptr();
    assert!(cap_after_first >= 8);

    // Second call with nonempty buffer on an empty pair clears `buf` and retains capacity/allocation.
    held_snap.curves_for_pair_into(TOK_A, TOK_C, &QuoteContext::direct(), &mut buf);
    assert!(buf.is_empty());
    assert_eq!(buf.capacity(), cap_after_first);
    assert_eq!(buf.as_ptr(), ptr_after_first);

    // Third call repopulates cleanly without reallocating.
    store.curves_for_pair_into(TOK_A, TOK_B, &past_ctx, &mut buf);
    assert_eq!(buf.len(), 1);
    assert_eq!(buf.capacity(), cap_after_first);
    assert_eq!(buf.as_ptr(), ptr_after_first);
}

#[test]
fn unmatched_blocks_still_advance_tip_generation_expiry_storage_replay_and_gaps() {
    for readers_on in [false, true] {
        let mut store = VenueStore::default();
        let addr = [0x51; 20];
        let mut p = BehaviorPool::new(addr, "tracked", 2.0);
        p.expire_after_block = Some(101);
        store.register_pool(Box::new(p)).unwrap();
        let v2 = ConstantProductV2Pool::new(
            [0x52; 20],
            "v2",
            TokenInfo::new(TOK_A, 6),
            TokenInfo::new(TOK_B, 6),
            30,
            UpdateMode::EventsOnly,
        )
        .with_reserves(1_000_000, 2_000_000, 100);
        store.register_pool(Box::new(v2)).unwrap();
        store.seed_canonical(&head(100, 1, None, 1_000));
        let reader = readers_on.then(|| store.snapshot_reader());

        // Buffer a storage update for unseen proposal 101 before applying block 101 with unrelated logs.
        let h101 = head(101, 2, Some(1), 1_001);
        let mut val = [0u8; 32];
        val[16..32].copy_from_slice(&35_000u128.to_be_bytes()); // rate = 3.5
        store.apply_storage_update(
            101,
            h101.proposal_id,
            StorageUpdate {
                address: addr,
                slot: [0u8; 32],
                value: val,
                tx_index: Some(0),
            },
        );
        let unrelated = vec![ChainLog {
            address: [0xee; 20],
            topics: vec![[0xaa; 32]],
            data: vec![1, 2, 3],
        }];

        let gen_before = store.generation();
        let out101 = store.apply_block(&h101, &unrelated);
        assert_eq!(store.active_block_number(), 101);
        assert_eq!(store.active_proposal(), Some(ProposalKey::from_head(&h101)));
        assert!(store.generation() > gen_before);
        assert_eq!(out101.updated_pools, vec![PoolIdx(0)]);
        assert_eq!(
            store
                .quote(
                    PoolKey::Address(addr),
                    &QuoteRequest::new(TOK_A, TOK_B, 10_000, QuoteContext::direct())
                )
                .unwrap()
                .amount_out_raw,
            35_000
        );
        if let Some(r) = &reader {
            assert_eq!(r.generation(), store.generation());
            assert_eq!(r.load().block_number, 101);
        }

        // Unmatched block 102 advances tip & generation and triggers block expiry on pool 0.
        let h102 = head(102, 3, Some(2), 1_002);
        let gen_101 = store.generation();
        store.apply_block(&h102, &unrelated);
        assert_eq!(store.active_block_number(), 102);
        assert!(store.generation() > gen_101);
        assert!(
            store
                .quote(
                    PoolKey::Address(addr),
                    &QuoteRequest::new(TOK_A, TOK_B, 10_000, QuoteContext::direct())
                )
                .is_err()
        );

        // Unlinked gap block 105 marks pools stale even with unrelated logs.
        let h105 = head(105, 5, Some(99), 1_005);
        store.apply_block(&h105, &unrelated);
        assert_eq!(store.active_block_number(), 105);
        assert!(store.is_pool_stale(PoolIdx(0)));
        assert!(store.is_pool_stale(PoolIdx(1)));
        if let Some(r) = &reader {
            assert_eq!(r.load().block_number, 105);
            assert!(r.load().is_pool_stale(PoolIdx(1)));
        }
    }
}
