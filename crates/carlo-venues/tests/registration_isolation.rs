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
