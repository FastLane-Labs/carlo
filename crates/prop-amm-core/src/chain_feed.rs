//! Transport-agnostic chain ingestion types and lossless Page 0 incremental log applier.
//!
//! Designed so operators can plug ANY execution-events listener (in-process Rust ring reader,
//! WebSocket stream, or out-of-process NATS/IPC relay) into `prop-amm-bot` without modifying
//! strategy/publisher code — while falling back seamlessly to HTTP JSON-RPC polling whenever
//! execution events are unavailable or unconfigured.

use crate::sender_pool::SenderAccountSnapshot;
use crate::snapshot::DecodedPoolSnapshot;
use crate::wire::{
    DefenseConfig, SLOT_CONTROL, SLOT_DEFENSE_CONFIG, SLOT_INVENTORY, SLOT_INVENTORY_ZERO,
    SLOT_MULTIPLIER, SLOT_PAIR_ENABLED, SLOT_PRICE, SLOT_TAKER_AND_FLAGS, Word, decode_price_usd,
    event_topic,
};
use num_bigint::BigUint;
use num_traits::ToPrimitive;

/// Declares which classes of chain data a `ChainFeed` supplies natively.
/// Any capability marked `false` is automatically fulfilled by `PublisherService`'s built-in
/// HTTP JSON-RPC client (so partial feeds — e.g. head-only or head+logs feeds — work out of the box).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainFeedCapabilities {
    /// Emits `ChainEvent::Block` on new blocks (proposed, verified, or finalized).
    pub provides_heads: bool,
    /// Emits `PropAMM` logs inside `ChainEvent::Block::logs` (or full snapshots) so per-block
    /// `getPoolData(0, 20)` RPC polling can be skipped on ordinary hot-path blocks.
    pub provides_pool_events: bool,
    /// Emits `ChainEvent::TxIncluded` when transactions sent by tracked EOAs land onchain,
    /// releasing EOA nonces and updating `PublicationTracker` / taker backoff immediately.
    pub provides_tx_receipts: bool,
    /// Emits `ChainEvent::AccountUpdated` for tracked EOAs (otherwise periodic RPC balance/nonce
    /// sweeps keep balances in sync).
    pub provides_account_updates: bool,
}

impl ChainFeedCapabilities {
    /// Capabilities for the default HTTP JSON-RPC polling feed.
    pub const fn rpc_polling() -> Self {
        Self {
            provides_heads: true,
            provides_pool_events: true,
            provides_tx_receipts: false,
            provides_account_updates: false,
        }
    }

    /// Capabilities for a full Monad execution-events feed emitting blocks, `PropAMM` logs,
    /// and tracked-sender `TxnEnd` receipts.
    pub const fn full_exec_events() -> Self {
        Self {
            provides_heads: true,
            provides_pool_events: true,
            provides_tx_receipts: true,
            provides_account_updates: false,
        }
    }

    /// Capabilities for a minimal head + contract-logs feed (receipts still checked via RPC).
    pub const fn heads_and_logs() -> Self {
        Self {
            provides_heads: true,
            provides_pool_events: true,
            provides_tx_receipts: false,
            provides_account_updates: false,
        }
    }
}

/// Minimal block header emitted by any chain feed (RPC polling or execution events).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainBlockHead {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    /// Optional parent hash used to detect chain reorgs / abandoned Monad proposals immediately.
    pub parent_hash: Option<[u8; 32]>,
    pub base_fee_wei: u128,
}

impl ChainBlockHead {
    pub fn block_tag(&self) -> String {
        format!("0x{:x}", self.block_number)
    }
}

/// EVM log emitted by a contract (matching `eth_getTransactionReceipt` and Monad `TxnLog`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainLog {
    pub address: [u8; 20],
    pub topics: Vec<[u8; 32]>,
    pub data: Vec<u8>,
}

/// Confirmed transaction inclusion & execution outcome (from execution events `TxnEnd`+`TxnLog`
/// or RPC `eth_getTransactionReceipt`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainTxInclusion {
    pub tx_hash: [u8; 32],
    pub sender: [u8; 20],
    pub nonce: u64,
    pub status: bool,
    pub block_number: u64,
    pub gas_used: u64,
    pub effective_gas_price: u128,
    pub logs: Vec<ChainLog>,
}

impl ChainTxInclusion {
    pub fn has_maker_page_updated(&self, prop_amm: &[u8; 20], lane: u8) -> bool {
        let topic0 = event_topic("MakerPageUpdated(uint8,bytes,uint256)");
        let mut lane_topic = [0u8; 32];
        lane_topic[31] = lane;
        self.logs.iter().any(|l| {
            l.address == *prop_amm
                && l.topics.len() >= 2
                && l.topics[0] == topic0
                && l.topics[1] == lane_topic
        })
    }

    pub fn has_fastlane_call_failed(&self, prop_amm: &[u8; 20]) -> bool {
        let topic0 = event_topic("FastLaneCallFailed(address,bytes4,bytes)");
        self.logs
            .iter()
            .any(|l| l.address == *prop_amm && !l.topics.is_empty() && l.topics[0] == topic0)
    }

    pub fn has_taker_execution_completed(&self, prop_amm: &[u8; 20]) -> bool {
        let topic0 = event_topic("TakerExecutionCompleted(address,address,uint256)");
        self.logs
            .iter()
            .any(|l| l.address == *prop_amm && !l.topics.is_empty() && l.topics[0] == topic0)
    }
}

/// Unified event stream consumed by `PublisherService` from ANY chain backend
/// (default RPC poller, custom in-process Rust execution-events listener, or NATS relay).
#[derive(Clone, Debug)]
pub enum ChainEvent {
    /// New block observed.
    /// - Execution-events listeners typically set `snapshot = None` and pass `PropAMM` logs in `logs`.
    /// - RPC polling feeds pass `snapshot = Some(Box::new(snap))` directly from `getPoolData(0, 20)`.
    Block {
        head: ChainBlockHead,
        logs: Vec<ChainLog>,
        snapshot: Option<Box<DecodedPoolSnapshot>>,
    },
    /// A transaction from one of our tracked EOAs (or a submitted tx hash) executed onchain.
    TxIncluded(ChainTxInclusion),
    /// Direct nonce/balance snapshot for a tracked EOA.
    AccountUpdated(SenderAccountSnapshot),
    /// Feed detected a ring overrun, sequence gap, or reorg and requests an atomic RPC resync.
    ResyncRequired { reason: String },
    /// Feed transport disconnected; `PublisherService` automatically falls back to RPC polling
    /// until the feed resumes delivering events.
    Disconnected { reason: String },
}

/// Outcome of applying a single `PropAMM` log incrementally to a cached `DecodedPoolSnapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolDeltaOutcome {
    /// Log mutated `snap` accurately in-memory (no RPC `getPoolData` needed).
    Applied,
    /// Log did not belong to `prop_amm` or was informational/non-mutating.
    Ignored,
    /// Log represents a rare/structural mutation (risk/wrapper/caps, token add/retire, lending)
    /// or a generation mismatch; caller should fetch one atomic `getPoolData(0, 20)` snapshot.
    NeedsResnapshot(&'static str),
}

/// Applies a single `PropAMM` log to `snap` in O(1) for hot-path events (`pushPrices`,
/// inventory/multiplier/native/WMON checkpoints, enablement/pause/shadow/defense/taker flags),
/// while returning `PoolDeltaOutcome::NeedsResnapshot` for rare structural updates so state can
/// never silently drift.
pub fn apply_prop_amm_log(
    snap: &mut DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    log: &ChainLog,
) -> PoolDeltaOutcome {
    if log.address != prop_amm || log.topics.is_empty() {
        return PoolDeltaOutcome::Ignored;
    }
    let t0 = log.topics[0];

    // 1. MakerPageUpdated(uint8 indexed lane, bytes payload, uint256 control)
    if t0 == event_topic("MakerPageUpdated(uint8,bytes,uint256)") {
        if log.topics.len() < 2 || log.data.len() < 64 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerPageUpdated");
        }
        let lane = log.topics[1][31];
        if lane != 1 {
            // Lanes 2 (risk), 4 (wrappers), 8 (caps) are infrequent -> atomic 1-RPC resnapshot guarantees exactness.
            return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated non-price lane");
        }
        let Some(payload_offset) = read_usize(&log.data, 0) else {
            return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated offset");
        };
        let control = read_word(&log.data, 32);
        let Some(payload_len) = read_usize(&log.data, payload_offset) else {
            return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated len");
        };
        let p_start = payload_offset.saturating_add(32);
        let p_end = p_start.saturating_add(payload_len);
        if p_end > log.data.len() || payload_len < 32 {
            return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated payload");
        }
        let payload = &log.data[p_start..p_end];
        let header = read_word(payload, 0);
        let count = header.get_u64(81, 8) as usize;
        let reg_gen = header.get_u64(97, 32) as u32;
        if count != snap.token_count || reg_gen != snap.registry_generation {
            return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated gen/count mismatch");
        }
        let price_words = count.div_ceil(4);
        if payload.len() < (1 + price_words) * 32 {
            return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated prices");
        }
        for w in 0..price_words {
            let pw = read_word(payload, (1 + w) * 32);
            snap.page_words[usize::from(SLOT_PRICE) + w] = pw;
            for j in 0..4 {
                let idx = w * 4 + j;
                if idx >= count {
                    break;
                }
                let packed = pw.get_u64(j * 64, 64);
                snap.tokens[idx].packed_price = packed;
                snap.tokens[idx].price_usd = decode_price_usd(packed).ok();
            }
        }
        apply_control_word(snap, control);
        return PoolDeltaOutcome::Applied;
    }

    // 2. MakerInventoryUpdated(uint8 indexed index, address indexed token, uint128 balance)
    if t0 == event_topic("MakerInventoryUpdated(uint8,address,uint128)") {
        if log.topics.len() < 3 || log.data.len() < 32 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerInventoryUpdated");
        }
        let idx = usize::from(log.topics[1][31]);
        let token = addr_from_topic(&log.topics[2]);
        let units = read_u128(&log.data, 0);
        if idx >= snap.tokens.len() || snap.tokens[idx].address != token {
            return PoolDeltaOutcome::NeedsResnapshot("MakerInventoryUpdated token mismatch");
        }
        snap.tokens[idx].accounted_units = units;
        let inv_slot = usize::from(SLOT_INVENTORY) + (idx >> 1);
        set_word_u128_half(&mut snap.page_words[inv_slot], idx & 1, units);
        let slot_is_zero = snap.page_words[inv_slot].0.iter().all(|&b| b == 0);
        set_word_bits(&mut snap.page_words[usize::from(SLOT_INVENTORY_ZERO)], idx >> 1, 1, u64::from(slot_is_zero));
        if snap.tokens[idx].is_rebasing {
            let mult = snap.tokens[idx].stored_multiplier;
            if mult > 0 {
                snap.tokens[idx].physical_balance = mul_div_1e18(units, mult);
            }
        } else {
            snap.tokens[idx].physical_balance = units;
        }
        return PoolDeltaOutcome::Applied;
    }

    // 3. MakerMultiplierUpdated(address indexed token, uint256 multiplier)
    if t0 == event_topic("MakerMultiplierUpdated(address,uint256)") {
        if log.topics.len() < 2 || log.data.len() < 32 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerMultiplierUpdated");
        }
        let token = addr_from_topic(&log.topics[1]);
        let mult = read_u128(&log.data, 0);
        if let Some((idx, tok)) = snap.tokens.iter_mut().enumerate().find(|(_, t)| t.address == token) {
            tok.stored_multiplier = mult;
            if tok.is_rebasing && mult > 0 {
                tok.physical_balance = mul_div_1e18(tok.accounted_units, mult);
            }
            let mult_slot = usize::from(SLOT_MULTIPLIER) + (idx >> 1);
            set_word_u128_half(&mut snap.page_words[mult_slot], idx & 1, mult);
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("MakerMultiplierUpdated unknown token");
    }

    // 4. NativeBalanceCheckpoint(uint256 balance)
    if t0 == event_topic("NativeBalanceCheckpoint(uint256)") {
        if log.data.len() >= 32 {
            snap.native_balance_wei = read_u128(&log.data, 0);
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed NativeBalanceCheckpoint");
    }

    // 5. MakerWmonBalanceCheckpoint(uint256 balance)
    if t0 == event_topic("MakerWmonBalanceCheckpoint(uint256)") {
        if log.data.len() >= 32 {
            let bal = read_u128(&log.data, 0);
            if snap.wmon != [0u8; 20]
                && let Some(tok) = snap.tokens.iter_mut().find(|t| t.address == snap.wmon)
            {
                tok.physical_balance = bal;
            }
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed MakerWmonBalanceCheckpoint");
    }

    // 6. ShadowModeSet(bool enabled)
    if t0 == event_topic("ShadowModeSet(bool)") {
        if log.data.len() >= 32 {
            let enabled = log.data[31] != 0;
            snap.shadow_mode = enabled;
            set_word_bits(&mut snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)], 220, 1, u64::from(enabled));
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed ShadowModeSet");
    }

    // 7. Paused(bool paused)
    if t0 == event_topic("Paused(bool)") {
        if log.data.len() >= 32 {
            let paused = log.data[31] != 0;
            snap.paused = paused;
            set_word_bits(&mut snap.page_words[usize::from(SLOT_CONTROL)], 132, 1, u64::from(paused));
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed Paused");
    }

    // 8. TokenEnabledSet(uint8 indexed tokenIndex, address indexed token, bool enabled, uint256 tokenEnabledMask)
    if t0 == event_topic("TokenEnabledSet(uint8,address,bool,uint256)") {
        if log.topics.len() >= 3 && log.data.len() >= 64 {
            let mask = read_word(&log.data, 32).get_u64(0, 20);
            snap.token_enabled_mask = mask;
            set_word_bits(&mut snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)], 160, 20, mask);
            for (i, tok) in snap.tokens.iter_mut().enumerate() {
                tok.enabled = ((mask >> i) & 1) != 0;
            }
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed TokenEnabledSet");
    }

    // 9. PairEnabledSet(address indexed,address indexed,uint8,uint8,bool,uint256,uint256)
    if t0 == event_topic("PairEnabledSet(address,address,uint8,uint8,bool,uint256,uint256)") {
        if log.data.len() >= 5 * 32 {
            let m0 = read_word(&log.data, 3 * 32);
            let m1 = read_word(&log.data, 4 * 32);
            snap.pair_mask_0 = m0;
            snap.pair_mask_1 = m1;
            snap.page_words[usize::from(SLOT_PAIR_ENABLED)] = m0;
            snap.page_words[usize::from(SLOT_PAIR_ENABLED) + 1] = m1;
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed PairEnabledSet");
    }

    // 10. DefenseConfigUpdated(uint256 packedConfig)
    if t0 == event_topic("DefenseConfigUpdated(uint256)") {
        if log.data.len() >= 32 {
            let w = read_word(&log.data, 0);
            snap.defense = DefenseConfig::unpack(&w);
            snap.page_words[usize::from(SLOT_DEFENSE_CONFIG)] = w;
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed DefenseConfigUpdated");
    }

    // 11. TakerContractSet(address indexed previousTaker, address indexed newTaker)
    if t0 == event_topic("TakerContractSet(address,address)") {
        if log.topics.len() >= 3 {
            let new_taker = addr_from_topic(&log.topics[2]);
            snap.taker_contract = new_taker;
            snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].0[12..32].copy_from_slice(&new_taker);
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed TakerContractSet");
    }

    // 12. Structural / lending / admin changes -> trigger one clean pinned getPoolData(0, 20) resnapshot!
    if t0 == event_topic("MakerTokenRetired(uint8,address,uint8,uint32)")
        || t0 == event_topic("MakerLendingExposureUpdated(uint8,uint8,uint32,int64)")
        || t0 == event_topic("NeverlandConfigured(address,address,address,address)")
        || t0 == event_topic("NeverlandBorrowAssetSet(address,bool)")
        || t0 == event_topic("EulerConfigured(address)")
        || t0 == event_topic("EulerVaultConfigured(address,address,bool)")
        || t0 == event_topic("FastLaneAuctionSet(address,address)")
        || t0 == event_topic("AdminTransferred(address,address)")
        || t0 == event_topic(
            "MakerTokenAddedDetails(uint8,address,bool,uint256,uint64,uint16[],int16[],int64,uint16,uint128,uint128,uint256,uint256)",
        )
    {
        return PoolDeltaOutcome::NeedsResnapshot("structural or lending mutation");
    }

    PoolDeltaOutcome::Ignored
}

fn apply_control_word(snap: &mut DecodedPoolSnapshot, control: Word) {
    snap.page_words[usize::from(SLOT_CONTROL)] = control;
    snap.price_sequence = control.get_u64(20, 16) as u16;
    snap.posted_block = control.get_u64(36, 32) as u32;
    snap.sides_mask = control.get_u64(68, 64);
    snap.paused = control.get_u64(132, 1) != 0;
    snap.enabled = control.get_u64(133, 1) != 0;
    snap.risk_ready = control.get_u64(134, 1) != 0;
    snap.wrapper_ready = control.get_u64(135, 1) != 0;
    snap.max_age = control.get_u64(138, 8) as u8;
    snap.widen_per_block_units = control.get_u64(146, 16) as u16;
    snap.lambda_q = control.get_u64(162, 32) as u32;
}

fn read_word(data: &[u8], offset: usize) -> Word {
    let mut b = [0u8; 32];
    b.copy_from_slice(&data[offset..offset + 32]);
    Word(b)
}

fn read_usize(data: &[u8], offset: usize) -> Option<usize> {
    if offset + 32 > data.len() {
        return None;
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&data[offset + 24..offset + 32]);
    usize::try_from(u64::from_be_bytes(b)).ok()
}

fn read_u128(data: &[u8], offset: usize) -> u128 {
    let mut b = [0u8; 16];
    b.copy_from_slice(&data[offset + 16..offset + 32]);
    u128::from_be_bytes(b)
}

fn addr_from_topic(topic: &[u8; 32]) -> [u8; 20] {
    let mut out = [0u8; 20];
    out.copy_from_slice(&topic[12..32]);
    out
}

fn set_word_u128_half(word: &mut Word, hi: usize, value: u128) {
    let bytes = value.to_be_bytes();
    if hi == 0 {
        word.0[16..32].copy_from_slice(&bytes);
    } else {
        word.0[0..16].copy_from_slice(&bytes);
    }
}

fn set_word_bits(word: &mut Word, bit_offset: usize, width: usize, value: u64) {
    let mask_val = if width == 64 {
        BigUint::from(u64::MAX)
    } else {
        (BigUint::from(1u8) << width) - BigUint::from(1u8)
    };
    let shifted_mask = &mask_val << bit_offset;
    let max_u256 = BigUint::from_bytes_be(&[0xffu8; 32]);
    let cleared = word.to_biguint() & (max_u256 ^ shifted_mask);
    let updated = cleared | ((BigUint::from(value) & mask_val) << bit_offset);
    if let Ok(next) = Word::from_biguint(&updated) {
        *word = next;
    }
}

fn mul_div_1e18(units: u128, mult: u128) -> u128 {
    let prod = BigUint::from(units) * BigUint::from(mult);
    let q = prod / BigUint::from(1_000_000_000_000_000_000u128);
    q.to_u128().unwrap_or(u128::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{DecodedCategoryRecord, DecodedTokenRecord};
    use crate::wire::{LAYOUT_VERSION, encode_price_usd, pack_prices_payload};

    fn sample_snap() -> DecodedPoolSnapshot {
        DecodedPoolSnapshot {
            schema_version: 9,
            block_number: 1000,
            base_fee_per_gas: 50_000_000_000,
            parent_block_hash: [0u8; 32],
            layout_version: LAYOUT_VERSION,
            token_count: 2,
            category_count: 2,
            price_sequence: 1,
            posted_block: 999,
            sides_mask: 0x0f,
            paused: false,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            max_age: 20,
            widen_per_block_units: 50,
            lambda_q: 0,
            registry_generation: 3,
            risk_sequence: 1,
            wrapper_sequence: 1,
            lending_sequence: 0,
            admin: [0x11; 20],
            taker_contract: [0u8; 20],
            shadow_mode: false,
            token_enabled_mask: 0b11,
            token_risk_ready_mask: 0b11,
            token_wrapper_ready_mask: 0b11,
            defense: DefenseConfig::unpack(&Word::zero()),
            pair_mask_0: Word::zero(),
            pair_mask_1: Word::zero(),
            tokens: vec![
                DecodedTokenRecord {
                    index: 0,
                    address: [0x01; 20],
                    decimals: 6,
                    category: 0,
                    is_rebasing: false,
                    bid_spread_units: 100,
                    ask_spread_units: 100,
                    volume_rate_units: 0,
                    wrapper_kind: 0,
                    wrapper_refund_permille: 0,
                    wrapper_coeff_wad: 0,
                    enabled: true,
                    risk_ready: true,
                    wrapper_ready: true,
                    packed_price: encode_price_usd(1.0).unwrap(),
                    price_usd: Some(1.0),
                    accounted_units: 10_000_000_000,
                    physical_balance: 10_000_000_000,
                    stored_multiplier: 0,
                },
                DecodedTokenRecord {
                    index: 1,
                    address: [0x02; 20],
                    decimals: 18,
                    category: 1,
                    is_rebasing: false,
                    bid_spread_units: 200,
                    ask_spread_units: 200,
                    volume_rate_units: 0,
                    wrapper_kind: 0,
                    wrapper_refund_permille: 0,
                    wrapper_coeff_wad: 0,
                    enabled: true,
                    risk_ready: true,
                    wrapper_ready: true,
                    packed_price: encode_price_usd(2000.0).unwrap(),
                    price_usd: Some(2000.0),
                    accounted_units: 5_000_000_000_000_000_000,
                    physical_balance: 5_000_000_000_000_000_000,
                    stored_multiplier: 0,
                },
            ],
            categories: vec![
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
            ],
            covariance_ticks: vec![vec![0; 2]; 2],
            native_balance_wei: 0,
            neverland_pool: [0u8; 20],
            neverland_borrow_mask: 0,
            neverland_provider: [0u8; 20],
            neverland_oracle: [0u8; 20],
            neverland_collateral: [0u8; 20],
            euler_evc: [0u8; 20],
            wmon: [0x02; 20],
            fastlane_auction: [0u8; 20],
            page_words: [Word::zero(); 128],
        }
    }

    #[test]
    fn incremental_log_applier_updates_prices_inventory_shadow_mode_and_flags_structural_resnapshot() {
        let prop_amm = [0xaa; 20];
        let mut snap = sample_snap();

        // 1. Apply MakerPageUpdated lane 1 (`pushPrices`) -> O(1) update with zero RPC!
        let p0 = encode_price_usd(1.0).unwrap();
        let p1 = encode_price_usd(2500.0).unwrap();
        let payload = pack_prices_payload(2, true, 0x05, 3, 1008, &[p0, p1]).unwrap();
        let mut control = Word::zero();
        control.or_bits(0, 8, u128::from(LAYOUT_VERSION)).unwrap();
        control.or_bits(8, 6, 2).unwrap();
        control.or_bits(14, 6, 2).unwrap();
        control.or_bits(20, 16, 2).unwrap(); // seq = 2
        control.or_bits(36, 32, 1001).unwrap(); // posted_block = 1001
        control.or_bits(68, 64, 0x05).unwrap(); // sides = 0x05
        control.or_bits(133, 1, 1).unwrap(); // enabled
        control.or_bits(134, 1, 1).unwrap(); // risk_ready
        control.or_bits(135, 1, 1).unwrap(); // wrapper_ready
        control.or_bits(138, 8, 20).unwrap();

        let mut data = Vec::new();
        data.extend_from_slice(&Word::from_u64(64).0); // offset(payload)
        data.extend_from_slice(&control.0);
        data.extend_from_slice(&Word::from_u64(payload.len() as u64).0);
        data.extend_from_slice(&payload);
        let mut lane_topic = [0u8; 32];
        lane_topic[31] = 1;
        let price_log = ChainLog {
            address: prop_amm,
            topics: vec![event_topic("MakerPageUpdated(uint8,bytes,uint256)"), lane_topic],
            data,
        };
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &price_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.price_sequence, 2);
        assert_eq!(snap.posted_block, 1001);
        assert_eq!(snap.sides_mask, 0x05);
        assert!((snap.tokens[1].price_usd.unwrap() - 2500.0).abs() < 1e-3);

        // 2. Apply MakerInventoryUpdated -> updates accounted & physical balances!
        let mut idx_topic = [0u8; 32];
        idx_topic[31] = 0;
        let mut tok_topic = [0u8; 32];
        tok_topic[12..32].copy_from_slice(&[0x01; 20]);
        let inv_log = ChainLog {
            address: prop_amm,
            topics: vec![
                event_topic("MakerInventoryUpdated(uint8,address,uint128)"),
                idx_topic,
                tok_topic,
            ],
            data: Word::from_u128(12_500_000_000).0.to_vec(),
        };
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &inv_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.tokens[0].accounted_units, 12_500_000_000);
        assert_eq!(snap.tokens[0].physical_balance, 12_500_000_000);
        // Underlying Page 0 inventory word must stay byte-for-byte synced with decoded units!
        let mut inv_lo = [0u8; 16];
        inv_lo.copy_from_slice(&snap.page_words[usize::from(SLOT_INVENTORY)].0[16..32]);
        assert_eq!(u128::from_be_bytes(inv_lo), 12_500_000_000);

        // 3. Apply ShadowModeSet(true) -> updates both decoded flag AND SLOT_TAKER_AND_FLAGS bit 220!
        let shadow_log = ChainLog {
            address: prop_amm,
            topics: vec![event_topic("ShadowModeSet(bool)")],
            data: Word::from_u64(1).0.to_vec(),
        };
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &shadow_log), PoolDeltaOutcome::Applied);
        assert!(snap.shadow_mode);
        assert_eq!(snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].get_u64(220, 1), 1);

        // 4. Lane 2 (pushRiskParams) triggers NeedsResnapshot cleanly!
        let mut lane2 = [0u8; 32];
        lane2[31] = 2;
        let risk_log = ChainLog {
            address: prop_amm,
            topics: vec![event_topic("MakerPageUpdated(uint8,bytes,uint256)"), lane2],
            data: vec![0u8; 64],
        };
        assert!(matches!(
            apply_prop_amm_log(&mut snap, prop_amm, &risk_log),
            PoolDeltaOutcome::NeedsResnapshot(_)
        ));
    }
}
