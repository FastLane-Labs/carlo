//! Transport-agnostic chain ingestion types and lossless Page 0 incremental log applier.
//!
//! Designed so operators can plug ANY execution-events listener (in-process Rust ring reader,
//! WebSocket stream, or out-of-process NATS/IPC relay) into `carlo-bot` without modifying
//! strategy/publisher code — while falling back seamlessly to HTTP JSON-RPC polling whenever
//! execution events are unavailable or unconfigured.
//!
//! All steady-state `PropAMM` mutations — Lane 1 (`pushPrices`), Lane 2 (`pushRiskParams`),
//! Lane 4 (`pushWrapperParams`), Lane 8 (`setInventoryCaps`), `MakerLendingExposureUpdated`,
//! inventory/multiplier/native/WMON checkpoints, and admin flag toggles — are applied in O(1)
//! directly from logs with **zero HTTP RPC resnapshots**. Only rare structural changes (token
//! add/retire, lending config changes, proxy upgrades) request an async background resnapshot.

use crate::sender_pool::SenderAccountSnapshot;
use crate::snapshot::DecodedPoolSnapshot;
use crate::wire::{
    COVARIANCE_PER_WORD, DefenseConfig, PAIR_SPREAD_PER_WORD, SLOT_CATEGORY, SLOT_CATEGORY_CAP,
    SLOT_CONTROL, SLOT_COVARIANCE, SLOT_DEFENSE_CONFIG, SLOT_EULER_EVC, SLOT_INVENTORY,
    SLOT_INVENTORY_ZERO, SLOT_METADATA, SLOT_MULTIPLIER, SLOT_PAIR_ENABLED, SLOT_PAIR_SPREAD,
    SLOT_PRICE, SLOT_TAKER_AND_FLAGS, SLOT_TARGET, SLOT_TOKEN, SLOT_TOKEN_CAP, SLOT_WRAPPER,
    WIRE_VERSION, Word, advance_price_sequence_epoch, decode_price_usd, mul_div_u128,
    rescale_packed_price_for_multiplier, topics,
};
use std::time::Instant;

/// Declares which classes of chain data a `ChainFeed` supplies natively.
/// Any capability marked `false` is automatically fulfilled by Carlo Core's built-in
/// HTTP JSON-RPC client (so partial feeds — e.g. head-only or head+logs feeds — work out of the box).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChainFeedCapabilities {
    /// Emits `ChainEvent::Block` on new blocks (proposed, verified, or finalized).
    pub provides_heads: bool,
    /// Emits `PropAMM` logs inside `ChainEvent::Block::logs` (or full snapshots) so per-block
    /// `getPoolData(0, 20)` RPC polling can be skipped on ordinary hot-path blocks.
    pub provides_pool_events: bool,
    /// Emits `ChainEvent::TxIncluded` when transactions sent by tracked EOAs land onchain,
    /// releasing EOA nonces and updating `PublicationTracker` immediately.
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

/// Block header emitted by any chain feed (RPC polling or execution events), including optional
/// consensus and arrival metadata forwarded directly to `ProposalTree` and `SendScheduler`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChainBlockHead {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    /// Optional parent hash used to detect chain reorgs / abandoned Monad proposals immediately.
    pub parent_hash: Option<[u8; 32]>,
    /// Optional consensus proposal identifier (e.g. Monad `BlockID` known at `BlockStart`
    /// before `BlockEnd` produces the Ethereum `block_hash`).
    pub proposal_id: Option<[u8; 32]>,
    pub base_fee_wei: u128,
    /// Optional consensus round number (e.g. MonadBFT round from `BlockStart`).
    pub round: Option<u64>,
    /// Optional consensus proposer / validator public-key identifier (32-byte key/hash).
    pub proposer: Option<[u8; 32]>,
    /// Optional Ethereum block timestamp (UNIX seconds).
    pub timestamp: Option<u64>,
    /// Optional proposal timestamp in UNIX nanoseconds reported by the consensus/exec-events stream.
    pub proposal_epoch_ns: Option<u64>,
    /// Optional local monotonic arrival timestamp captured by the feed reader.
    pub received_at: Option<Instant>,
}

impl ChainBlockHead {
    /// Constructs a `ChainBlockHead` without optional consensus metadata.
    pub fn new(
        block_number: u64,
        block_hash: [u8; 32],
        parent_hash: Option<[u8; 32]>,
        base_fee_wei: u128,
    ) -> Self {
        Self {
            block_number,
            block_hash,
            parent_hash,
            proposal_id: None,
            base_fee_wei,
            round: None,
            proposer: None,
            timestamp: None,
            proposal_epoch_ns: None,
            received_at: Some(Instant::now()),
        }
    }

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

/// Optional enriched EVM transaction header/calldata metadata attached to [`ChainTxInclusion`].
///
/// Boxed/shared behind `Option<Arc<ChainTxMetadata>>` so unrelated `Event` variants and receipt-only
/// feeds pay zero heap allocation and avoid inflating the size of the event ring.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChainTxMetadata {
    /// Optional transaction destination (`None` for contract creations or receipt-only feeds).
    pub to: Option<[u8; 20]>,
    /// Optional EIP-1559 `maxFeePerGas` (or legacy `gasPrice`) in wei.
    pub max_fee_per_gas: Option<u128>,
    /// Optional EIP-1559 `maxPriorityFeePerGas` in wei.
    pub max_priority_fee_per_gas: Option<u128>,
    /// Optional native value transferred in wei.
    pub value_wei: Option<u128>,
    /// Optional transaction calldata bytes (`None` when omitted by the feed).
    pub input: Option<Vec<u8>>,
}

/// Confirmed transaction inclusion & execution outcome (from execution events `TxnEnd`+`TxnLog`
/// or RPC `eth_getTransactionReceipt`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ChainTxInclusion {
    pub tx_hash: [u8; 32],
    pub sender: [u8; 20],
    pub nonce: u64,
    pub status: bool,
    pub block_number: u64,
    /// Optional consensus proposal identifier (e.g. Monad `BlockID` when emitted at `TxnEnd`
    /// before `BlockEnd` computes the Ethereum block hash) for exact per-proposal sender rollback.
    pub proposal_id: Option<[u8; 32]>,
    /// Optional 0-based transaction index within the landed block (for ordering/placement analysis).
    pub tx_index: Option<u32>,
    pub gas_used: u64,
    pub effective_gas_price: u128,
    pub logs: Vec<ChainLog>,
    /// Optional declared transaction gas limit (used on chains such as Monad that bill `gas_limit`).
    pub gas_limit: Option<u64>,
    /// Optional enriched transaction header/calldata metadata (`None` = zero heap allocation).
    pub metadata: Option<std::sync::Arc<ChainTxMetadata>>,
}

impl ChainTxInclusion {
    /// Effective billed gas for this transaction.
    ///
    /// On chains that charge the transaction's declared `gas_limit` (such as Monad), returns
    /// `gas_limit.max(gas_used)` when `gas_limit` is supplied and non-zero, falling back to
    /// `gas_used` when `gas_limit` is omitted (e.g. standard `eth_getTransactionReceipt`).
    #[inline]
    pub fn billed_gas(&self) -> u64 {
        self.gas_limit
            .filter(|&g| g > 0)
            .map_or(self.gas_used, |g| g.max(self.gas_used))
    }

    pub fn has_maker_page_updated(&self, prop_amm: &[u8; 20], lane: u8) -> bool {
        let topic0 = *topics::MAKER_PAGE_UPDATED;
        let mut lane_topic = [0u8; 32];
        lane_topic[31] = lane;
        self.logs.iter().any(|l| {
            l.address == *prop_amm
                && l.topics.len() >= 2
                && l.topics[0] == topic0
                && l.topics[1] == lane_topic
        })
    }

    /// Returns `true` if `prop_amm` emitted `FastLaneCallFailed`.
    ///
    /// Note that on mainnet FastLane (`AuctionHandler.bidWrapper` with `payBidOnFail = false`),
    /// returning `false` from `fastLaneCall` reverts the callback sub-frame, discarding
    /// `FastLaneCallFailed` in favor of `AuctionHandler`'s `RelayBidFailed`. Prefer positive
    /// completion logs ([`Self::has_maker_page_updated`] / [`Self::has_taker_execution_completed`])
    /// to determine whether an update or taker swap actually applied.
    pub fn has_fastlane_call_failed(&self, prop_amm: &[u8; 20]) -> bool {
        let topic0 = *topics::FASTLANE_CALL_FAILED;
        self.logs
            .iter()
            .any(|l| l.address == *prop_amm && !l.topics.is_empty() && l.topics[0] == topic0)
    }

    pub fn has_taker_execution_completed(&self, prop_amm: &[u8; 20]) -> bool {
        let topic0 = *topics::TAKER_EXECUTION_COMPLETED;
        self.logs
            .iter()
            .any(|l| l.address == *prop_amm && !l.topics.is_empty() && l.topics[0] == topic0)
    }
}

/// Unified event stream consumed by Carlo Core from ANY chain backend
/// (default RPC poller, custom in-process Rust execution-events listener, or NATS relay).
#[derive(Clone, Debug)]
pub enum ChainEvent {
    /// Early consensus proposal start emitted before block execution completes (e.g. Monad
    /// `BlockStart`). Forwarded immediately to `Strategy::on_event` for low-latency clock/timing
    /// anchoring without altering the completed pool snapshot in `ProposalTree`.
    BlockStart(ChainBlockHead),
    /// New completed block observed (`BlockEnd` or RPC poll).
    /// - Execution-events listeners typically set `snapshot = None` and pass `PropAMM` logs in `logs`.
    /// - RPC polling feeds pass `snapshot = Some(Box::new(snap))` directly from `getPoolData(0, 20)`.
    Block {
        head: ChainBlockHead,
        logs: Vec<ChainLog>,
        snapshot: Option<Box<DecodedPoolSnapshot>>,
    },
    /// Consensus quorum certificate (QC) observed for a proposal.
    BlockQc {
        block_number: u64,
        block_id: [u8; 32],
        round: u64,
        epoch: u64,
    },
    /// Optimistic consensus proposal was rejected/abandoned (e.g. Monad `BlockReject`).
    /// Prunes ONLY the rejected proposal and its descendants in `ProposalTree`, atomically
    /// reverting pool state, sender overlays, and publication tracking when the active branch is
    /// affected while leaving valid sibling branches untouched.
    ProposalRejected {
        block_number: u64,
        block_hash: [u8; 32],
        /// Optional consensus proposal identifier (e.g. Monad `BlockID`, set even when rejection
        /// occurs before `BlockEnd` and `block_hash` is still `[0u8; 32]`).
        proposal_id: Option<[u8; 32]>,
        reason: String,
    },
    /// Consensus block/proposal finalized — promotes its sender overlay into the permanent
    /// finalized baseline and prunes obsolete forks in `ProposalTree`.
    BlockFinalized {
        block_number: u64,
        block_hash: [u8; 32],
        proposal_id: Option<[u8; 32]>,
    },
    /// A transaction from one of our tracked EOAs (or a submitted tx hash) executed onchain.
    ///
    /// When mid-block venue overlays are enabled, feeds must deliver transactions for a given
    /// `proposal_id` in non-decreasing `tx_index` order (sparse indices permitted; exact
    /// duplicates ignored; backward regressions invalidate the speculative preview until
    /// `ChainEvent::Block`).
    TxIncluded(ChainTxInclusion),
    /// Direct nonce/balance snapshot for a tracked EOA (optionally scoped to a speculative
    /// `proposal_id` so pre-finality updates stay isolated per proposal branch).
    AccountUpdated {
        snapshot: SenderAccountSnapshot,
        proposal_id: Option<[u8; 32]>,
    },
    /// Tracked contract storage slot write observed in an execution-events stream (forwarded to
    /// `Strategy::on_event` for zero-RPC external protocol state tracking).
    StorageUpdated {
        block_number: u64,
        proposal_id: Option<[u8; 32]>,
        tx_index: Option<u32>,
        address: [u8; 20],
        slot: [u8; 32],
        value: [u8; 32],
    },
    /// Feed detected a ring overrun, sequence gap, or reorg and requests an async RPC resync.
    /// Delivered to `Strategy::on_event` after Core invalidates venues, marks the chain unsynced,
    /// bumps the chain epoch, and schedules a recovery resnapshot.
    ResyncRequired { reason: String },
    /// Feed transport disconnected; Core sets `world.using_fallback_rpc = true` and delivers the
    /// event to `Strategy::on_event` so strategies can cancel scheduled sends or enforce their own
    /// fallback policy until a completed, accepted primary block restores primary health.
    Disconnected { reason: String },
}

/// Outcome of applying a single `PropAMM` log incrementally to a cached `DecodedPoolSnapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PoolDeltaOutcome {
    /// Log mutated `snap` accurately in-memory (no RPC `getPoolData` needed).
    Applied,
    /// Log did not belong to `prop_amm` or was informational/non-mutating.
    Ignored,
    /// Log represents a rare structural/admin mutation (token add/retire, lending setup, proxy
    /// upgrade) or a generation mismatch; caller should fetch one atomic `getPoolData(0, 20)`.
    NeedsResnapshot(&'static str),
}

pub(crate) fn apply_taker_policy_log(
    taker: [u8; 20],
    spread: &mut Option<u64>,
    log: &ChainLog,
) -> bool {
    if log.address == taker
        && log.address != [0; 20]
        && log.topics.first() == Some(&*topics::TAKER_RISK_POLICY_UPDATED)
    {
        *spread = log
            .data
            .get(64..96)
            .filter(|word| word[..24].iter().all(|&b| b == 0))
            .map(|word| u64::from_be_bytes(word[24..].try_into().unwrap()))
            .filter(|&units| units < 1_000_000);
        return true;
    }
    false
}

/// Applies a single `PropAMM` log to `snap` in O(1) across all routine publication lanes
/// (Lane 1 prices, Lane 2 risk/covariance/spreads, Lane 4 wrappers, Lane 8 inventory caps),
/// `MakerLendingExposureUpdated`, inventory/multiplier/native/WMON checkpoints, and admin flags,
/// while returning `PoolDeltaOutcome::NeedsResnapshot` only for rare structural/admin upgrades.
pub fn apply_prop_amm_log(
    snap: &mut DecodedPoolSnapshot,
    prop_amm: [u8; 20],
    log: &ChainLog,
) -> PoolDeltaOutcome {
    if apply_taker_policy_log(
        snap.taker_contract,
        &mut snap.taker_default_spread_units,
        log,
    ) {
        return PoolDeltaOutcome::Applied;
    }
    if log.address != prop_amm || log.topics.is_empty() {
        return PoolDeltaOutcome::Ignored;
    }
    let t0 = log.topics[0];

    // 1. MakerPageUpdated(uint8 indexed lane, bytes payload, uint256 control)
    if t0 == *topics::MAKER_PAGE_UPDATED {
        if log.topics.len() < 2 || log.data.len() < 64 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerPageUpdated");
        }
        let lane = log.topics[1][31];
        let Some(payload_offset) = read_usize(&log.data, 0) else {
            return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated offset");
        };
        let control = read_word(&log.data, 32);
        let Some(payload_len) = read_usize(&log.data, payload_offset) else {
            return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated len");
        };
        let p_start = payload_offset.saturating_add(32);
        let p_end = p_start.saturating_add(payload_len);
        if p_end > log.data.len() {
            return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated payload");
        }
        let payload = &log.data[p_start..p_end];

        return match lane {
            1 => apply_lane1_prices(snap, payload, control),
            2 => apply_lane2_risk(snap, payload, control),
            4 => apply_lane4_wrappers(snap, payload, control),
            8 => apply_lane8_caps(snap, payload, control),
            _ => PoolDeltaOutcome::NeedsResnapshot("unknown MakerPageUpdated lane"),
        };
    }

    // 2. MakerInventoryUpdated(uint8 indexed index, address indexed token, uint128 balance)
    if t0 == *topics::MAKER_INVENTORY_UPDATED {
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
        snap.page_words[inv_slot].set_u128_half(idx & 1, units);
        let slot_is_zero = snap.page_words[inv_slot].is_zero();
        snap.page_words[usize::from(SLOT_INVENTORY_ZERO)]
            .set_bits(idx >> 1, 1, u64::from(slot_is_zero));
        if snap.tokens[idx].is_rebasing {
            let mult = snap.tokens[idx].stored_multiplier;
            if mult > 0 {
                snap.tokens[idx].physical_balance =
                    mul_div_u128(units, mult, 1_000_000_000_000_000_000);
            }
        } else {
            snap.tokens[idx].physical_balance = units;
        }
        return PoolDeltaOutcome::Applied;
    }

    // 3. MakerMultiplierUpdated(address indexed token, uint256 multiplier)
    if t0 == *topics::MAKER_MULTIPLIER_UPDATED {
        if log.topics.len() < 2 || log.data.len() < 32 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerMultiplierUpdated");
        }
        let token = addr_from_topic(&log.topics[1]);
        let mult = read_u128(&log.data, 0);
        if let Some((idx, tok)) = snap
            .tokens
            .iter_mut()
            .enumerate()
            .find(|(_, t)| t.address == token)
        {
            let old_mult = tok.stored_multiplier;
            tok.stored_multiplier = mult;
            if tok.is_rebasing && mult > 0 {
                tok.physical_balance =
                    mul_div_u128(tok.accounted_units, mult, 1_000_000_000_000_000_000);
            }
            let mult_slot = usize::from(SLOT_MULTIPLIER) + (idx >> 1);
            snap.page_words[mult_slot].set_u128_half(idx & 1, mult);
            if mult != old_mult {
                // Mirror `PropAMM.syncMultipliers`: proportionally rescale stored price, clear
                // this token's bid/ask side bits, and jump `CONTROL.sequence` by +16 (if this
                // log came from `syncMultipliersAndPushPrices`, the immediately following
                // `MakerPageUpdated(1, ...)` overwrites prices, sides, and control atomically).
                let rescaled = rescale_packed_price_for_multiplier(tok.packed_price, old_mult, mult);
                tok.packed_price = rescaled;
                tok.price_usd = decode_price_usd(rescaled).ok();
                let price_slot = usize::from(SLOT_PRICE) + (idx >> 2);
                snap.page_words[price_slot].set_bits((idx & 3) * 64, 64, rescaled);

                let side_clear_mask = 3u64 << (idx * 2);
                snap.sides_mask &= !side_clear_mask;
                snap.page_words[usize::from(SLOT_CONTROL)].set_bits(68 + idx * 2, 2, 0);

                let jumped_seq = advance_price_sequence_epoch(snap.price_sequence);
                snap.price_sequence = jumped_seq;
                snap.page_words[usize::from(SLOT_CONTROL)].set_bits(20, 16, u64::from(jumped_seq));
            }
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("MakerMultiplierUpdated unknown token");
    }

    // 4. MakerLendingExposureUpdated(uint8 indexed venue, uint8 indexed category, uint32 sequence, int64 offset)
    if t0 == *topics::MAKER_LENDING_EXPOSURE_UPDATED {
        if log.topics.len() < 3 || log.data.len() < 64 {
            return PoolDeltaOutcome::NeedsResnapshot("malformed MakerLendingExposureUpdated");
        }
        let cat = usize::from(log.topics[2][31]);
        if cat >= snap.categories.len() {
            return PoolDeltaOutcome::NeedsResnapshot("MakerLendingExposureUpdated bad category");
        }
        let seq = read_word(&log.data, 0).get_u64(0, 32) as u32;
        let offset_u64 = read_word(&log.data, 32).get_u64(0, 64);
        let offset = offset_u64 as i64;
        snap.lending_sequence = seq;
        snap.page_words[usize::from(SLOT_EULER_EVC)].set_bits(160, 32, u64::from(seq));
        snap.categories[cat].external_offset_micro = offset;
        snap.page_words[usize::from(SLOT_CATEGORY) + cat / 3]
            .set_bits((cat % 3) * 85, 64, offset_u64);
        return PoolDeltaOutcome::Applied;
    }

    // 5. NativeBalanceCheckpoint(uint256 balance)
    if t0 == *topics::NATIVE_BALANCE_CHECKPOINT {
        if log.data.len() >= 32 {
            snap.native_balance_wei = read_u128(&log.data, 0);
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed NativeBalanceCheckpoint");
    }

    // 6. MakerWmonBalanceCheckpoint(uint256 balance)
    if t0 == *topics::MAKER_WMON_BALANCE_CHECKPOINT {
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

    // 7. ShadowModeSet(bool enabled)
    if t0 == *topics::SHADOW_MODE_SET {
        if log.data.len() >= 32 {
            let enabled = log.data[31] != 0;
            snap.shadow_mode = enabled;
            snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].set_bits(220, 1, u64::from(enabled));
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed ShadowModeSet");
    }

    // 8. Paused(bool paused)
    if t0 == *topics::PAUSED {
        if log.data.len() >= 32 {
            let paused = log.data[31] != 0;
            snap.paused = paused;
            snap.page_words[usize::from(SLOT_CONTROL)].set_bits(132, 1, u64::from(paused));
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed Paused");
    }

    // 9. TokenEnabledSet(uint8 indexed tokenIndex, address indexed token, bool enabled, uint256 tokenEnabledMask)
    if t0 == *topics::TOKEN_ENABLED_SET {
        if log.topics.len() >= 3 && log.data.len() >= 64 {
            let mask = read_word(&log.data, 32).get_u64(0, 20);
            snap.token_enabled_mask = mask;
            snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].set_bits(160, 20, mask);
            for (i, tok) in snap.tokens.iter_mut().enumerate() {
                tok.enabled = ((mask >> i) & 1) != 0;
            }
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed TokenEnabledSet");
    }

    // 10. PairEnabledSet(address indexed,address indexed,uint8,uint8,bool,uint256,uint256)
    if t0 == *topics::PAIR_ENABLED_SET {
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

    // 11. DefenseConfigUpdated(uint256 packedConfig)
    if t0 == *topics::DEFENSE_CONFIG_UPDATED {
        if log.data.len() >= 32 {
            let w = read_word(&log.data, 0);
            snap.defense = DefenseConfig::unpack(&w);
            snap.page_words[usize::from(SLOT_DEFENSE_CONFIG)] = w;
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed DefenseConfigUpdated");
    }

    // 12. TakerContractSet(address indexed previousTaker, address indexed newTaker)
    if t0 == *topics::TAKER_CONTRACT_SET {
        if log.topics.len() >= 3 {
            let new_taker = addr_from_topic(&log.topics[2]);
            if snap.taker_contract != new_taker {
                snap.taker_default_spread_units = None;
            }
            snap.taker_contract = new_taker;
            snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].0[12..32].copy_from_slice(&new_taker);
            return PoolDeltaOutcome::Applied;
        }
        return PoolDeltaOutcome::NeedsResnapshot("malformed TakerContractSet");
    }

    // 13. Structural / admin / proxy-upgrade changes -> trigger an async background resnapshot.
    if t0 == *topics::MAKER_TOKEN_RETIRED
        || t0 == *topics::NEVERLAND_CONFIGURED
        || t0 == *topics::NEVERLAND_BORROW_ASSET_SET
        || t0 == *topics::EULER_CONFIGURED
        || t0 == *topics::EULER_VAULT_CONFIGURED
        || t0 == *topics::FASTLANE_AUCTION_SET
        || t0 == *topics::ADMIN_TRANSFERRED
        || t0 == *topics::MAKER_TOKEN_ADDED_DETAILS
        || t0 == *topics::UPGRADED
    {
        return PoolDeltaOutcome::NeedsResnapshot("structural, lending-config, or proxy upgrade mutation");
    }

    PoolDeltaOutcome::Ignored
}

fn apply_lane1_prices(
    snap: &mut DecodedPoolSnapshot,
    payload: &[u8],
    control: Word,
) -> PoolDeltaOutcome {
    if payload.len() < 32 {
        return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated lane 1");
    }
    let header = read_word(payload, 0);
    let count = header.get_u64(81, 8) as usize;
    let reg_gen = header.get_u64(97, 32) as u32;
    if count != snap.token_count || reg_gen != snap.registry_generation {
        return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 1 gen/count mismatch");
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
    PoolDeltaOutcome::Applied
}

fn apply_lane2_risk(
    snap: &mut DecodedPoolSnapshot,
    payload: &[u8],
    control: Word,
) -> PoolDeltaOutcome {
    if payload.len() < 32 {
        return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated lane 2");
    }
    let header = read_word(payload, 0);
    let version = header.get_u64(0, 8) as u8;
    let tokens = header.get_u64(8, 8) as usize;
    let categories = header.get_u64(16, 8) as usize;
    let reg_gen = header.get_u64(144, 32) as u32;
    let risk_seq = header.get_u64(176, 32) as u32;

    if version != WIRE_VERSION
        || tokens != snap.token_count
        || categories != snap.category_count
        || reg_gen != snap.registry_generation
        || tokens == 0
        || categories == 0
    {
        return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 2 schema/gen mismatch");
    }

    let cat_words = categories.div_ceil(3);
    let cov_fields = categories * (categories + 1) / 2;
    let cov_words = cov_fields.div_ceil(COVARIANCE_PER_WORD);
    let tok_words = tokens.div_ceil(5);
    let pair_fields = tokens * tokens.saturating_sub(1) / 2;
    let pair_words = pair_fields.div_ceil(PAIR_SPREAD_PER_WORD);
    let total_words = 1 + cat_words + cov_words + tok_words + pair_words;
    if payload.len() != total_words * 32 {
        return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 2 length mismatch");
    }

    let mut cursor = 1usize;

    // 1. Categories (3 x 85-bit fields per word)
    for i in 0..cat_words {
        let w = read_word(payload, cursor * 32);
        cursor += 1;
        snap.page_words[usize::from(SLOT_CATEGORY) + i] = w;
        for j in 0..3 {
            let c = i * 3 + j;
            if c >= categories {
                break;
            }
            let base = j * 85;
            snap.categories[c].external_offset_micro = w.get_u64(base, 64) as i64;
            snap.categories[c].category_spread_units = w.get_u64(base + 64, 16) as u16;
            snap.categories[c].anchor_token_index = w.get_u64(base + 80, 5) as u8;
        }
    }

    // 2. Covariance lower triangle (15 x int16 per word)
    let cov_start = cursor;
    for i in 0..cov_words {
        let w = read_word(payload, cursor * 32);
        cursor += 1;
        snap.page_words[usize::from(SLOT_COVARIANCE) + i] = w;
    }
    if snap.covariance_ticks.len() != categories {
        snap.covariance_ticks = vec![vec![0i16; categories]; categories];
    }
    for b in 0..categories {
        if snap.covariance_ticks[b].len() != categories {
            snap.covariance_ticks[b].resize(categories, 0);
        }
        for a in 0..=b {
            let idx = b * (b + 1) / 2 + a;
            let w = read_word(payload, (cov_start + idx / COVARIANCE_PER_WORD) * 32);
            let raw = w.get_u64((idx % COVARIANCE_PER_WORD) * 16, 16) as u16 as i16;
            snap.covariance_ticks[b][a] = raw;
            snap.covariance_ticks[a][b] = raw;
        }
    }

    // 3. Token bid/ask/volume policies (5 x 48-bit fields per word -> bits 171..219 of SLOT_TOKEN)
    let tok_start = cursor;
    for idx in 0..tokens {
        let w = read_word(payload, (tok_start + idx / 5) * 32);
        let policy = w.get_u64((idx % 5) * 48, 48);
        snap.page_words[usize::from(SLOT_TOKEN) + idx].set_bits(171, 48, policy);
        snap.tokens[idx].bid_spread_units = (policy & 0xffff) as u16;
        snap.tokens[idx].ask_spread_units = ((policy >> 16) & 0xffff) as u16;
        snap.tokens[idx].volume_rate_units = ((policy >> 32) & 0xffff) as u16;
    }
    cursor += tok_words;

    // 4. Unordered pair spread premiums (15 x uint16 per word)
    for i in 0..pair_words {
        let w = read_word(payload, cursor * 32);
        cursor += 1;
        snap.page_words[usize::from(SLOT_PAIR_SPREAD) + i] = w;
    }

    // 5. Metadata sequence, per-token risk readiness mask, and CONTROL word
    snap.risk_sequence = risk_seq;
    snap.page_words[usize::from(SLOT_METADATA)].set_bits(64, 32, u64::from(risk_seq));
    let ready_mask = (1u64 << tokens) - 1;
    snap.token_risk_ready_mask = ready_mask;
    snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].set_bits(180, 20, ready_mask);
    for tok in &mut snap.tokens {
        tok.risk_ready = true;
    }
    apply_control_word(snap, control);
    PoolDeltaOutcome::Applied
}

fn apply_lane4_wrappers(
    snap: &mut DecodedPoolSnapshot,
    payload: &[u8],
    control: Word,
) -> PoolDeltaOutcome {
    if payload.len() < 32 {
        return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated lane 4");
    }
    let header = read_word(payload, 0);
    let version = header.get_u64(0, 8) as u8;
    let tokens = header.get_u64(8, 8) as usize;
    let categories = header.get_u64(16, 8) as usize;
    let reg_gen = header.get_u64(32, 32) as u32;
    let wrapper_seq = header.get_u64(64, 32) as u32;

    let w_words = tokens.div_ceil(3);
    let t_words = categories.div_ceil(4);
    if version != WIRE_VERSION
        || tokens != snap.token_count
        || categories != snap.category_count
        || reg_gen != snap.registry_generation
        || tokens == 0
        || categories == 0
        || payload.len() != (1 + w_words + t_words) * 32
    {
        return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 4 schema/len mismatch");
    }

    let mut coeff_words = [Word::zero(); 5];
    for i in 0..w_words {
        let w = read_word(payload, (1 + i) * 32);
        for j in 0..3 {
            let idx = i * 3 + j;
            if idx >= tokens {
                break;
            }
            let base = j * 76;
            let coeff = w.get_u64(base, 64);
            let kind = w.get_u64(base + 64, 2) as u8;
            let refund = w.get_u64(base + 66, 10) as u16;
            coeff_words[idx / 4].set_bits((idx % 4) * 64, 64, coeff);
            let packed_meta = u64::from(kind) | (u64::from(refund) << 2);
            snap.page_words[usize::from(SLOT_TOKEN) + idx].set_bits(219, 12, packed_meta);
            snap.tokens[idx].wrapper_kind = kind;
            snap.tokens[idx].wrapper_refund_permille = refund;
            snap.tokens[idx].wrapper_coeff_wad = coeff;
            snap.tokens[idx].wrapper_ready = true;
        }
    }
    for (i, &cw) in coeff_words.iter().enumerate().take(tokens.div_ceil(4)) {
        snap.page_words[usize::from(SLOT_WRAPPER) + i] = cw;
    }

    let target_start = 1 + w_words;
    for i in 0..t_words {
        let w = read_word(payload, (target_start + i) * 32);
        snap.page_words[usize::from(SLOT_TARGET) + i] = w;
        for j in 0..4 {
            let c = i * 4 + j;
            if c >= categories {
                break;
            }
            snap.categories[c].wrapper_target_micro_usd = w.get_u64(j * 64, 64);
        }
    }

    snap.wrapper_sequence = wrapper_seq;
    snap.page_words[usize::from(SLOT_METADATA)].set_bits(96, 32, u64::from(wrapper_seq));
    let ready_mask = (1u64 << tokens) - 1;
    snap.token_wrapper_ready_mask = ready_mask;
    snap.page_words[usize::from(SLOT_TAKER_AND_FLAGS)].set_bits(200, 20, ready_mask);
    apply_control_word(snap, control);
    PoolDeltaOutcome::Applied
}

fn apply_lane8_caps(
    snap: &mut DecodedPoolSnapshot,
    payload: &[u8],
    control: Word,
) -> PoolDeltaOutcome {
    // ABI-encoded `abi.encode(address[] tokens, uint256[] tokenLimits, uint8[] categories, uint256[] categoryLimits)`
    if payload.len() < 4 * 32 {
        return PoolDeltaOutcome::NeedsResnapshot("truncated MakerPageUpdated lane 8");
    }
    let (Some(toks_off), Some(tlim_off), Some(cats_off), Some(clim_off)) = (
        read_usize(payload, 0),
        read_usize(payload, 32),
        read_usize(payload, 64),
        read_usize(payload, 96),
    ) else {
        return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated lane 8 offsets");
    };
    let (Some(toks_len), Some(tlim_len), Some(cats_len), Some(clim_len)) = (
        read_usize(payload, toks_off),
        read_usize(payload, tlim_off),
        read_usize(payload, cats_off),
        read_usize(payload, clim_off),
    ) else {
        return PoolDeltaOutcome::NeedsResnapshot("bad MakerPageUpdated lane 8 lengths");
    };
    if toks_len != tlim_len || cats_len != clim_len {
        return PoolDeltaOutcome::NeedsResnapshot("mismatched MakerPageUpdated lane 8 lengths");
    }
    let check_arr = |off: usize, len: usize| -> bool {
        off.checked_add(32)
            .and_then(|s| s.checked_add(len.saturating_mul(32)))
            .is_some_and(|end| end <= payload.len())
    };
    if !check_arr(toks_off, toks_len)
        || !check_arr(tlim_off, tlim_len)
        || !check_arr(cats_off, cats_len)
        || !check_arr(clim_off, clim_len)
    {
        return PoolDeltaOutcome::NeedsResnapshot("out-of-bounds MakerPageUpdated lane 8 arrays");
    }

    for i in 0..toks_len {
        let addr_word = read_word(payload, toks_off + 32 + i * 32);
        let mut addr = [0u8; 20];
        addr.copy_from_slice(&addr_word.0[12..32]);
        let Some(tok_idx) = snap.tokens.iter().position(|t| t.address == addr) else {
            return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 8 unknown token");
        };
        let lim_word = read_word(payload, tlim_off + 32 + i * 32);
        let packed = encode_inventory_cap_word(&lim_word);
        snap.page_words[usize::from(SLOT_TOKEN_CAP) + tok_idx / 10]
            .set_bits((tok_idx % 10) * 24, 24, u64::from(packed));
    }

    for i in 0..cats_len {
        let cat = read_word(payload, cats_off + 32 + i * 32).get_u64(0, 8) as usize;
        if cat >= snap.category_count {
            return PoolDeltaOutcome::NeedsResnapshot("MakerPageUpdated lane 8 bad category");
        }
        let lim_word = read_word(payload, clim_off + 32 + i * 32);
        let packed = encode_inventory_cap_word(&lim_word);
        snap.page_words[usize::from(SLOT_CATEGORY_CAP) + cat / 10]
            .set_bits((cat % 10) * 24, 24, u64::from(packed));
    }

    apply_control_word(snap, control);
    PoolDeltaOutcome::Applied
}

/// Exact 24-bit floating-shift encoder matching `PropAMMInventoryCaps.encode(uint256)`.
fn encode_inventory_cap_word(w: &Word) -> u32 {
    if *w == Word::max_u256() {
        return 0x00ff_ffff;
    }
    if w.is_zero() {
        return 0;
    }
    let mut msb = 0usize;
    for (byte_idx, &b) in w.0.iter().enumerate() {
        if b != 0 {
            let leading = b.leading_zeros() as usize;
            msb = 255 - (byte_idx * 8 + leading);
            break;
        }
    }
    let shift = msb.saturating_sub(15);
    let mantissa = w.get_u64(shift, (256 - shift).min(16)) as u32;
    (mantissa & 0xffff) | ((shift as u32) << 16)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::{DecodedCategoryRecord, DecodedTokenRecord};
    use crate::wire::{
        LAYOUT_VERSION, RiskParamsInput, WrapperParamsInput, encode_price_usd, event_topic,
        pack_prices_payload, pack_risk_params_payload, pack_wrapper_params_payload,
    };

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
            taker_default_spread_units: None,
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

    fn make_page_updated_log(prop_amm: [u8; 20], lane: u8, payload: &[u8], control: Word) -> ChainLog {
        let mut data = Vec::new();
        data.extend_from_slice(&Word::from_u64(64).0);
        data.extend_from_slice(&control.0);
        data.extend_from_slice(&Word::from_u64(payload.len() as u64).0);
        data.extend_from_slice(payload);
        let mut lane_topic = [0u8; 32];
        lane_topic[31] = lane;
        ChainLog {
            address: prop_amm,
            topics: vec![event_topic("MakerPageUpdated(uint8,bytes,uint256)"), lane_topic],
            data,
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

        let price_log = make_page_updated_log(prop_amm, 1, &payload, control);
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

        // 4. Malformed Lane 2 triggers NeedsResnapshot cleanly!
        let mut lane2 = [0u8; 32];
        lane2[31] = 2;
        let bad_risk_log = ChainLog {
            address: prop_amm,
            topics: vec![event_topic("MakerPageUpdated(uint8,bytes,uint256)"), lane2],
            data: vec![0u8; 64],
        };
        assert!(matches!(
            apply_prop_amm_log(&mut snap, prop_amm, &bad_risk_log),
            PoolDeltaOutcome::NeedsResnapshot(_)
        ));

        // 5. Proxy `Upgraded(address)` triggers NeedsResnapshot so Page 0 slot 127 refreshes immediately!
        let mut new_impl_topic = [0u8; 32];
        new_impl_topic[12..32].copy_from_slice(&[0x55; 20]);
        let upgrade_log = ChainLog {
            address: prop_amm,
            topics: vec![event_topic("Upgraded(address)"), new_impl_topic],
            data: Vec::new(),
        };
        assert!(matches!(
            apply_prop_amm_log(&mut snap, prop_amm, &upgrade_log),
            PoolDeltaOutcome::NeedsResnapshot(_)
        ));
    }

    #[test]
    fn incremental_log_applier_handles_lanes_2_4_8_and_lending_without_rpc() {
        let prop_amm = [0xaa; 20];
        let mut snap = sample_snap();
        snap.token_risk_ready_mask = 0;
        snap.token_wrapper_ready_mask = 0;

        // 1. Lane 2 (`pushRiskParams`)
        let risk_payload = pack_risk_params_payload(&RiskParamsInput {
            token_count: 2,
            category_count: 2,
            lambda: 0.125,
            max_age_blocks: 8,
            widen_per_block_bps: 3.5,
            lending_sequence: 0,
            registry_generation: 3,
            risk_sequence: 9,
            category_offsets_micro: vec![-12_500_000, 42_000_000],
            category_spreads_bps: vec![1.5, 4.0],
            category_anchors: vec![0, 1],
            covariance_matrix: vec![vec![0.000001, 0.0], vec![0.0, 0.000005]],
            token_bid_spreads_bps: vec![1.25, 2.75],
            token_ask_spreads_bps: vec![1.5, 3.25],
            token_volume_rates_bps: vec![0.5, 1.0],
            pair_spreads_bps: vec![5.0],
        })
        .unwrap();
        let mut risk_ctrl = snap.page_words[usize::from(SLOT_CONTROL)];
        risk_ctrl.set_bits(134, 1, 1); // risk_ready
        risk_ctrl.set_bits(138, 8, 8); // max_age
        risk_ctrl.set_bits(146, 16, 350); // widen = 3.5 bps
        risk_ctrl.set_bits(162, 32, 125_000); // lambda = 0.125
        let risk_log = make_page_updated_log(prop_amm, 2, &risk_payload, risk_ctrl);
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &risk_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.risk_sequence, 9);
        assert_eq!(snap.max_age, 8);
        assert_eq!(snap.widen_per_block_units, 350);
        assert_eq!(snap.lambda_q, 125_000);
        assert!(snap.all_tokens_risk_ready());
        assert_eq!(snap.categories[0].external_offset_micro, -12_500_000);
        assert_eq!(snap.categories[1].external_offset_micro, 42_000_000);
        assert_eq!(snap.categories[1].category_spread_units, 400);
        assert_eq!(snap.covariance_ticks[0][0], 1_000);
        assert_eq!(snap.covariance_ticks[1][1], 5_000);
        assert_eq!(snap.tokens[0].bid_spread_units, 125);
        assert_eq!(snap.tokens[1].ask_spread_units, 325);
        assert_eq!(snap.tokens[1].volume_rate_units, 100);
        assert_eq!(snap.page_words[usize::from(SLOT_PAIR_SPREAD)].get_u64(0, 16), 500);

        // 2. Lane 4 (`pushWrapperParams`)
        let wrap_payload = pack_wrapper_params_payload(&WrapperParamsInput {
            token_count: 2,
            category_count: 2,
            registry_generation: 3,
            wrapper_sequence: 4,
            coefficients_wad: vec![0, 250_000_000_000_000_000],
            kinds: vec![0, 2],
            refunds_permille: vec![0, 600],
            category_targets_micro_usd: vec![100_000_000_000, 250_000_000_000],
        })
        .unwrap();
        let mut wrap_ctrl = snap.page_words[usize::from(SLOT_CONTROL)];
        wrap_ctrl.set_bits(135, 1, 1); // wrapper_ready
        let wrap_log = make_page_updated_log(prop_amm, 4, &wrap_payload, wrap_ctrl);
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &wrap_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.wrapper_sequence, 4);
        assert!(snap.all_tokens_wrapper_ready());
        assert_eq!(snap.tokens[1].wrapper_kind, 2);
        assert_eq!(snap.tokens[1].wrapper_refund_permille, 600);
        assert_eq!(snap.tokens[1].wrapper_coeff_wad, 250_000_000_000_000_000);
        assert_eq!(snap.categories[1].wrapper_target_micro_usd, 250_000_000_000);

        // 3. Lane 8 (`setInventoryCaps`)
        let mut cap_payload = Vec::new();
        // 4 dynamic array offsets: toks=128, tlim=192, cats=256, clim=320
        cap_payload.extend_from_slice(&Word::from_u64(128).0);
        cap_payload.extend_from_slice(&Word::from_u64(192).0);
        cap_payload.extend_from_slice(&Word::from_u64(256).0);
        cap_payload.extend_from_slice(&Word::from_u64(320).0);
        // tokens = [0x01; 20]
        cap_payload.extend_from_slice(&Word::from_u64(1).0);
        let mut addr_w = Word::zero();
        addr_w.0[12..32].copy_from_slice(&[0x01; 20]);
        cap_payload.extend_from_slice(&addr_w.0);
        // tokenLimits = [u256::MAX] (infinity)
        cap_payload.extend_from_slice(&Word::from_u64(1).0);
        cap_payload.extend_from_slice(&Word::max_u256().0);
        // categories = [1]
        cap_payload.extend_from_slice(&Word::from_u64(1).0);
        cap_payload.extend_from_slice(&Word::from_u64(1).0);
        // categoryLimits = [65536 << 10]
        cap_payload.extend_from_slice(&Word::from_u64(1).0);
        let cat_cap_val = 65_536u128 << 10;
        cap_payload.extend_from_slice(&Word::from_u128(cat_cap_val).0);

        let cap_log = make_page_updated_log(prop_amm, 8, &cap_payload, wrap_ctrl);
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &cap_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.token_cap_raw(0), u128::MAX);
        assert_eq!(snap.category_cap_usd_wad(1), cat_cap_val);

        // 4. `MakerLendingExposureUpdated` updates category offset + lending_sequence with ZERO RPC!
        let mut venue_t = [0u8; 32];
        venue_t[31] = 1;
        let mut cat_t = [0u8; 32];
        cat_t[31] = 1;
        let neg_offset: i64 = -99_000_000;
        let mut offset_w = [0xffu8; 32]; // sign-extended negative int64
        offset_w[24..32].copy_from_slice(&neg_offset.to_be_bytes());
        let mut lend_data = Vec::with_capacity(64);
        lend_data.extend_from_slice(&Word::from_u64(5).0); // lending_sequence = 5
        lend_data.extend_from_slice(&offset_w);
        let lend_log = ChainLog {
            address: prop_amm,
            topics: vec![
                event_topic("MakerLendingExposureUpdated(uint8,uint8,uint32,int64)"),
                venue_t,
                cat_t,
            ],
            data: lend_data,
        };
        assert_eq!(apply_prop_amm_log(&mut snap, prop_amm, &lend_log), PoolDeltaOutcome::Applied);
        assert_eq!(snap.lending_sequence, 5);
        assert_eq!(snap.categories[1].external_offset_micro, neg_offset);
        assert_eq!(
            snap.page_words[usize::from(SLOT_EULER_EVC)].get_u64(160, 32),
            5
        );
    }

    #[test]
    fn incremental_log_applier_multiplier_update_clears_only_target_token_sides() {
        let prop_amm = [0xaa; 20];
        let mut snap = sample_snap();
        snap.tokens[1].is_rebasing = true;
        snap.tokens[1].accounted_units = 1_000_000_000_000_000_000; // 1.0 share
        snap.tokens[1].stored_multiplier = 1_000_000_000_000_000_000; // 1.0
        snap.tokens[1].physical_balance = 1_000_000_000_000_000_000;
        snap.sides_mask = 0x0f; // both token 0 (bits 0..1) and token 1 (bits 2..3) enabled
        snap.page_words[usize::from(SLOT_CONTROL)].set_bits(68, 4, 0x0f);

        let mut tok_topic = [0u8; 32];
        tok_topic[12..32].copy_from_slice(&snap.tokens[1].address);
        let new_mult: u128 = 4_000_000_000_000_000_000; // 4-for-1 split
        let mult_log = ChainLog {
            address: prop_amm,
            topics: vec![
                event_topic("MakerMultiplierUpdated(address,uint256)"),
                tok_topic,
            ],
            data: Word::from_u128(new_mult).0.to_vec(),
        };

        assert_eq!(
            apply_prop_amm_log(&mut snap, prop_amm, &mult_log),
            PoolDeltaOutcome::Applied
        );
        assert_eq!(snap.tokens[1].stored_multiplier, new_mult);
        assert_eq!(snap.tokens[1].physical_balance, 4_000_000_000_000_000_000);
        // Token 1's sides (bits 2..3) cleared; token 0's sides (bits 0..1) preserved!
        assert_eq!(snap.sides_mask, 0x03);
        assert_eq!(snap.page_words[usize::from(SLOT_CONTROL)].get_u64(68, 4), 0x03);
    }
}
