//! Atomic Layout-v9 / Wire-v9 `getPoolData(0, 20)` ABI decoder and Page 0 state model.
//!
//! Decodes the full `IPropAMMRegistry.PoolData` return payload from a SINGLE pinned `eth_call`,
//! eliminating multi-call torn-read races across storage slots while providing a reusable v9
//! snapshot decoder for publishers, indexers, and downstream SDKs.

use crate::wire::{
    COVARIANCE_PER_WORD, DefenseConfig, LAYOUT_VERSION, MAX_CATEGORIES, MAX_TOKENS, SLOT_ADMIN,
    SLOT_CATEGORY, SLOT_CATEGORY_CAP, SLOT_CONTROL, SLOT_COVARIANCE, SLOT_DEFENSE_CONFIG, SLOT_EULER_EVC,
    SLOT_FASTLANE_AUCTION, SLOT_INVENTORY, SLOT_LAST, SLOT_METADATA, SLOT_MULTIPLIER,
    SLOT_NATIVE_WRAPPER, SLOT_NEVERLAND_COLLATERAL, SLOT_NEVERLAND_ORACLE, SLOT_NEVERLAND_POOL,
    SLOT_NEVERLAND_PROVIDER, SLOT_PAIR_ENABLED, SLOT_PRICE, SLOT_TAKER_AND_FLAGS, SLOT_TARGET,
    SLOT_TOKEN, SLOT_TOKEN_CAP, SLOT_WRAPPER, WIRE_VERSION, Word, decode_price_usd,
};
use anyhow::{Result, bail};

#[derive(Clone, Debug)]
pub struct DecodedTokenRecord {
    pub index: u8,
    pub address: [u8; 20],
    pub decimals: u8,
    pub category: u8,
    pub is_rebasing: bool,
    pub bid_spread_units: u16,
    pub ask_spread_units: u16,
    pub volume_rate_units: u16,
    pub wrapper_kind: u8,
    pub wrapper_refund_permille: u16,
    pub wrapper_coeff_wad: u64,
    pub enabled: bool,
    pub risk_ready: bool,
    pub wrapper_ready: bool,
    pub packed_price: u64,
    pub price_usd: Option<f64>,
    pub accounted_units: u128,
    pub physical_balance: u128,
    pub stored_multiplier: u128,
}

#[derive(Clone, Debug)]
pub struct DecodedCategoryRecord {
    pub category: u8,
    pub external_offset_micro: i64,
    pub category_spread_units: u16,
    pub anchor_token_index: u8,
    pub wrapper_target_micro_usd: u64,
}

#[derive(Clone, Debug)]
pub struct DecodedPoolSnapshot {
    pub schema_version: u16,
    pub block_number: u64,
    pub base_fee_per_gas: u128,
    pub parent_block_hash: [u8; 32],
    pub layout_version: u8,
    pub token_count: usize,
    pub category_count: usize,
    pub price_sequence: u16,
    pub posted_block: u32,
    pub sides_mask: u64,
    pub paused: bool,
    pub enabled: bool,
    pub risk_ready: bool,
    pub wrapper_ready: bool,
    pub max_age: u8,
    pub widen_per_block_units: u16,
    pub lambda_q: u32,
    pub registry_generation: u32,
    pub risk_sequence: u32,
    pub wrapper_sequence: u32,
    pub lending_sequence: u32,
    pub admin: [u8; 20],
    pub taker_contract: [u8; 20],
    /// Last observed default from the selected taker contract, in hundredths of a bp.
    pub taker_default_spread_units: Option<u64>,
    pub shadow_mode: bool,
    pub token_enabled_mask: u64,
    pub token_risk_ready_mask: u64,
    pub token_wrapper_ready_mask: u64,
    pub defense: DefenseConfig,
    pub pair_mask_0: Word,
    pub pair_mask_1: Word,
    pub tokens: Vec<DecodedTokenRecord>,
    pub categories: Vec<DecodedCategoryRecord>,
    /// Symmetric `category_count x category_count` covariance matrix in wire `int16` ticks.
    pub covariance_ticks: Vec<Vec<i16>>,
    pub native_balance_wei: u128,
    pub neverland_pool: [u8; 20],
    pub neverland_borrow_mask: u64,
    pub neverland_provider: [u8; 20],
    pub neverland_oracle: [u8; 20],
    pub neverland_collateral: [u8; 20],
    pub euler_evc: [u8; 20],
    pub wmon: [u8; 20],
    pub fastlane_auction: [u8; 20],
    /// Raw decoded logical words indexed by Page 0 slot (`words[slot]` for `2..=127`).
    pub page_words: [Word; 128],
}

impl DecodedPoolSnapshot {
    /// The wire value zero inherits the taker contract's configured spread.
    pub fn effective_taker_spread_units(&self, encoded: u64) -> Option<u64> {
        if encoded == 0 {
            self.taker_default_spread_units
        } else {
            Some(encoded)
        }
    }

    /// Constructs an empty placeholder snapshot (0 tokens, paused, not enabled) used before the
    /// first canonical snapshot arrives or in synthetic unit tests.
    pub fn empty_placeholder(block_number: u64) -> Self {
        Self {
            schema_version: 1,
            block_number,
            base_fee_per_gas: 0,
            parent_block_hash: [0u8; 32],
            layout_version: 9,
            token_count: 0,
            category_count: 0,
            price_sequence: 0,
            posted_block: 0,
            sides_mask: 0,
            paused: true,
            enabled: false,
            risk_ready: false,
            wrapper_ready: false,
            max_age: 0,
            widen_per_block_units: 0,
            lambda_q: 0,
            registry_generation: 0,
            risk_sequence: 0,
            wrapper_sequence: 0,
            lending_sequence: 0,
            admin: [0u8; 20],
            taker_contract: [0u8; 20],
            taker_default_spread_units: None,
            shadow_mode: false,
            token_enabled_mask: 0,
            token_risk_ready_mask: 0,
            token_wrapper_ready_mask: 0,
            defense: DefenseConfig::unpack(&Word([0u8; 32])),
            pair_mask_0: Word([0u8; 32]),
            pair_mask_1: Word([0u8; 32]),
            tokens: Vec::new(),
            categories: Vec::new(),
            covariance_ticks: Vec::new(),
            native_balance_wei: 0,
            neverland_pool: [0u8; 20],
            neverland_borrow_mask: 0,
            neverland_provider: [0u8; 20],
            neverland_oracle: [0u8; 20],
            neverland_collateral: [0u8; 20],
            euler_evc: [0u8; 20],
            wmon: [0u8; 20],
            fastlane_auction: [0u8; 20],
            page_words: [Word([0u8; 32]); 128],
        }
    }

    /// Returns true if token `i` has all per-token risk & wrapper readiness bits set for its generation.
    pub fn all_tokens_policy_ready(&self) -> bool {
        if self.token_count == 0 {
            return true;
        }
        let expected = (1u64 << self.token_count) - 1;
        self.risk_ready
            && self.wrapper_ready
            && (self.token_risk_ready_mask & expected) == expected
            && (self.token_wrapper_ready_mask & expected) == expected
    }

    /// Returns true if all tokens have wrapper readiness set for the current generation.
    pub fn all_tokens_wrapper_ready(&self) -> bool {
        if self.token_count == 0 {
            return true;
        }
        let expected = (1u64 << self.token_count) - 1;
        self.wrapper_ready && (self.token_wrapper_ready_mask & expected) == expected
    }

    /// Returns true if all tokens have risk readiness set for the current generation.
    pub fn all_tokens_risk_ready(&self) -> bool {
        if self.token_count == 0 {
            return true;
        }
        let expected = (1u64 << self.token_count) - 1;
        self.risk_ready && (self.token_risk_ready_mask & expected) == expected
    }

    /// Returns true if directed pair `(in_idx -> out_idx)` is enabled in Page 0 `PAIR_ENABLED`.
    pub fn is_directed_pair_enabled(&self, in_idx: usize, out_idx: usize) -> bool {
        if in_idx >= MAX_TOKENS || out_idx >= MAX_TOKENS || in_idx == out_idx {
            return false;
        }
        let p = in_idx * (MAX_TOKENS - 1) + if out_idx > in_idx { out_idx - 1 } else { out_idx };
        let word = if p < 250 { self.pair_mask_0 } else { self.pair_mask_1 };
        let bit_offset = p % 250;
        word.get_u64(bit_offset, 1) != 0
    }

    /// Decodes the raw onchain `TOKEN_CAP` (`PropAMMInventoryCaps.decode`, `u128::MAX` for infinity)
    /// for token `index`.
    pub fn token_cap_raw(&self, index: usize) -> u128 {
        if index >= MAX_TOKENS {
            return 0;
        }
        let word = self.page_words[usize::from(SLOT_TOKEN_CAP) + index / 10];
        let packed = word.get_u64((index % 10) * 24, 24) as u32;
        decode_inventory_cap(packed)
    }

    /// Decodes the raw onchain `CATEGORY_CAP` (USD WAD, `u128::MAX` for infinity) for category `cat`.
    pub fn category_cap_usd_wad(&self, cat: usize) -> u128 {
        if cat >= MAX_CATEGORIES {
            return 0;
        }
        let word = self.page_words[usize::from(SLOT_CATEGORY_CAP) + cat / 10];
        let packed = word.get_u64((cat % 10) * 24, 24) as u32;
        decode_inventory_cap(packed)
    }
}

fn decode_inventory_cap(packed: u32) -> u128 {
    if packed == 0x00ff_ffff {
        return u128::MAX;
    }
    let mantissa = u128::from(packed & 0xffff);
    let shift = (packed >> 16) & 0xff;
    if shift >= 128 || mantissa > (u128::MAX >> shift) {
        u128::MAX
    } else {
        mantissa << shift
    }
}

/// Decode ABI-encoded `IPropAMMRegistry.PoolData` returned by `getPoolData(0, 20)`.
pub fn decode_pool_data_return(ret: &[u8]) -> Result<DecodedPoolSnapshot> {
    if ret.len() < 32 {
        bail!("getPoolData response too short: {} bytes", ret.len());
    }
    let base = read_usize(ret, 0)?;
    if base + 13 * 32 > ret.len() {
        bail!("getPoolData tuple head out of bounds");
    }

    let schema_version = read_u64(ret, base)? as u16;
    if schema_version != u16::from(WIRE_VERSION) {
        bail!(
            "unsupported PropAMM schemaVersion {schema_version} (expected v{WIRE_VERSION}; Layout v8 pools require the v8 decoder)"
        );
    }
    let block_number = read_u64(ret, base + 32)?;
    let base_fee_per_gas = read_u128(ret, base + 2 * 32)?;
    let mut parent_block_hash = [0u8; 32];
    parent_block_hash.copy_from_slice(&ret[base + 3 * 32..base + 4 * 32]);
    let head_token_count = read_u64(ret, base + 4 * 32)? as usize;
    let head_category_count = read_u64(ret, base + 5 * 32)? as usize;

    let words_rel = read_usize(ret, base + 10 * 32)?;
    let native_balance_wei = read_u128(ret, base + 11 * 32)?;
    let portfolio_rel = read_usize(ret, base + 12 * 32)?;

    // Decode `StorageWord[] words` (each entry is 2 words: uint16 slot, uint256 value).
    let words_pos = base
        .checked_add(words_rel)
        .ok_or_else(|| anyhow::anyhow!("words offset overflow"))?;
    let words_len = read_usize(ret, words_pos)?;
    let mut page_words = [Word::zero(); 128];
    let mut saw_control = false;
    for i in 0..words_len {
        let entry_pos = words_pos + 32 + i * 64;
        if entry_pos + 64 > ret.len() {
            bail!("getPoolData words[{i}] out of bounds");
        }
        let slot = read_u64(ret, entry_pos)? as usize;
        if slot <= usize::from(SLOT_LAST) {
            let mut w = [0u8; 32];
            w.copy_from_slice(&ret[entry_pos + 32..entry_pos + 64]);
            page_words[slot] = Word(w);
            if slot == usize::from(SLOT_CONTROL) {
                saw_control = true;
            }
        }
    }
    if !saw_control {
        bail!("getPoolData response missing CONTROL slot");
    }

    // Decode `uint256[] portfolioBalances`.
    let port_pos = base
        .checked_add(portfolio_rel)
        .ok_or_else(|| anyhow::anyhow!("portfolioBalances offset overflow"))?;
    let port_len = read_usize(ret, port_pos)?;
    if port_pos + 32 + port_len * 32 > ret.len() {
        bail!("getPoolData portfolioBalances out of bounds");
    }
    let mut portfolio_balances = Vec::with_capacity(port_len);
    for i in 0..port_len {
        portfolio_balances.push(read_u128(ret, port_pos + 32 + i * 32)?);
    }

    parse_page_words(
        schema_version,
        block_number,
        base_fee_per_gas,
        parent_block_hash,
        native_balance_wei,
        head_token_count,
        head_category_count,
        &portfolio_balances,
        page_words,
    )
}

#[allow(clippy::too_many_arguments)]
fn parse_page_words(
    schema_version: u16,
    block_number: u64,
    base_fee_per_gas: u128,
    parent_block_hash: [u8; 32],
    native_balance_wei: u128,
    head_token_count: usize,
    head_category_count: usize,
    portfolio_balances: &[u128],
    page_words: [Word; 128],
) -> Result<DecodedPoolSnapshot> {
    let control = page_words[usize::from(SLOT_CONTROL)];
    let layout_version = control.get_u64(0, 8) as u8;
    if layout_version != LAYOUT_VERSION {
        bail!("unexpected PropAMM layout version {layout_version} (expected {LAYOUT_VERSION})");
    }
    let token_count = (control.get_u64(8, 6) as usize).min(MAX_TOKENS);
    let category_count = (control.get_u64(14, 6) as usize).min(MAX_CATEGORIES);
    if token_count != head_token_count || category_count != head_category_count {
        bail!(
            "inconsistent PoolData header counts ({head_token_count}, {head_category_count}) vs CONTROL ({token_count}, {category_count})"
        );
    }

    let metadata = page_words[usize::from(SLOT_METADATA)];
    let taker_flags = page_words[usize::from(SLOT_TAKER_AND_FLAGS)];
    let defense = DefenseConfig::unpack(&page_words[usize::from(SLOT_DEFENSE_CONFIG)]);
    let pair_mask_0 = page_words[usize::from(SLOT_PAIR_ENABLED)];
    let pair_mask_1 = page_words[usize::from(SLOT_PAIR_ENABLED) + 1];
    let nv_pool = page_words[usize::from(SLOT_NEVERLAND_POOL)];
    let nv_prov = page_words[usize::from(SLOT_NEVERLAND_PROVIDER)];
    let nv_oracle = page_words[usize::from(SLOT_NEVERLAND_ORACLE)];
    let nv_collateral = page_words[usize::from(SLOT_NEVERLAND_COLLATERAL)];
    let euler_word = page_words[usize::from(SLOT_EULER_EVC)];
    let wmon_word = page_words[usize::from(SLOT_NATIVE_WRAPPER)];
    let auction_word = page_words[usize::from(SLOT_FASTLANE_AUCTION)];

    let token_enabled_mask = taker_flags.get_u64(160, 20);
    let token_risk_ready_mask = taker_flags.get_u64(180, 20);
    let token_wrapper_ready_mask = taker_flags.get_u64(200, 20);
    let shadow_mode = taker_flags.get_u64(220, 1) != 0;

    let mut tokens = Vec::with_capacity(token_count);
    for i in 0..token_count {
        let tw = page_words[usize::from(SLOT_TOKEN) + i];
        let price_word = page_words[usize::from(SLOT_PRICE) + i / 4];
        let packed_price = price_word.get_u64((i % 4) * 64, 64);
        let price_usd = decode_price_usd(packed_price).ok();

        let inv_word = page_words[usize::from(SLOT_INVENTORY) + i / 2];
        let accounted_units = word_u128_half(&inv_word, i & 1);
        let mult_word = page_words[usize::from(SLOT_MULTIPLIER) + i / 2];
        let stored_multiplier = word_u128_half(&mult_word, i & 1);
        let wrap_word = page_words[usize::from(SLOT_WRAPPER) + i / 4];
        let wrapper_coeff_wad = wrap_word.get_u64((i % 4) * 64, 64);

        tokens.push(DecodedTokenRecord {
            index: i as u8,
            address: word_to_address(&tw),
            decimals: tw.get_u64(160, 5) as u8,
            category: tw.get_u64(165, 5) as u8,
            is_rebasing: tw.get_u64(170, 1) != 0,
            bid_spread_units: tw.get_u64(171, 16) as u16,
            ask_spread_units: tw.get_u64(187, 16) as u16,
            volume_rate_units: tw.get_u64(203, 16) as u16,
            wrapper_kind: tw.get_u64(219, 2) as u8,
            wrapper_refund_permille: tw.get_u64(221, 10) as u16,
            wrapper_coeff_wad,
            enabled: ((token_enabled_mask >> i) & 1) != 0,
            risk_ready: ((token_risk_ready_mask >> i) & 1) != 0,
            wrapper_ready: ((token_wrapper_ready_mask >> i) & 1) != 0,
            packed_price,
            price_usd,
            accounted_units,
            physical_balance: portfolio_balances.get(i).copied().unwrap_or(0),
            stored_multiplier,
        });
    }

    let mut categories = Vec::with_capacity(category_count);
    for c in 0..category_count {
        let cw = page_words[usize::from(SLOT_CATEGORY) + c / 3];
        let bit_base = (c % 3) * 85;
        let offset_u64 = cw.get_u64(bit_base, 64);
        let spread = cw.get_u64(bit_base + 64, 16) as u16;
        let anchor = cw.get_u64(bit_base + 80, 5) as u8;
        let target_word = page_words[usize::from(SLOT_TARGET) + c / 4];
        let wrapper_target_micro_usd = target_word.get_u64((c % 4) * 64, 64);
        categories.push(DecodedCategoryRecord {
            category: c as u8,
            external_offset_micro: offset_u64 as i64,
            category_spread_units: spread,
            anchor_token_index: anchor,
            wrapper_target_micro_usd,
        });
    }

    let mut covariance_ticks = vec![vec![0i16; category_count]; category_count];
    (0..category_count).for_each(|b| {
        (0..=b).for_each(|a| {
            let idx = b * (b + 1) / 2 + a;
            let cw = page_words[usize::from(SLOT_COVARIANCE) + idx / COVARIANCE_PER_WORD];
            let raw = cw.get_u64((idx % COVARIANCE_PER_WORD) * 16, 16) as u16 as i16;
            covariance_ticks[b][a] = raw;
            covariance_ticks[a][b] = raw;
        });
    });

    Ok(DecodedPoolSnapshot {
        schema_version,
        block_number,
        base_fee_per_gas,
        parent_block_hash,
        layout_version,
        token_count,
        category_count,
        price_sequence: control.get_u64(20, 16) as u16,
        posted_block: control.get_u64(36, 32) as u32,
        sides_mask: control.get_u64(68, 64),
        paused: control.get_u64(132, 1) != 0,
        enabled: control.get_u64(133, 1) != 0,
        risk_ready: control.get_u64(134, 1) != 0,
        wrapper_ready: control.get_u64(135, 1) != 0,
        max_age: control.get_u64(138, 8) as u8,
        widen_per_block_units: control.get_u64(146, 16) as u16,
        lambda_q: control.get_u64(162, 32) as u32,
        registry_generation: metadata.get_u64(24, 32) as u32,
        risk_sequence: metadata.get_u64(64, 32) as u32,
        wrapper_sequence: metadata.get_u64(96, 32) as u32,
        lending_sequence: euler_word.get_u64(160, 32) as u32,
        admin: word_to_address(&page_words[usize::from(SLOT_ADMIN)]),
        taker_contract: word_to_address(&taker_flags),
        taker_default_spread_units: None,
        shadow_mode,
        token_enabled_mask,
        token_risk_ready_mask,
        token_wrapper_ready_mask,
        defense,
        pair_mask_0,
        pair_mask_1,
        tokens,
        categories,
        covariance_ticks,
        native_balance_wei,
        neverland_pool: word_to_address(&nv_pool),
        neverland_borrow_mask: nv_pool.get_u64(160, 20),
        neverland_provider: word_to_address(&nv_prov),
        neverland_oracle: word_to_address(&nv_oracle),
        neverland_collateral: word_to_address(&nv_collateral),
        euler_evc: word_to_address(&euler_word),
        wmon: word_to_address(&wmon_word),
        fastlane_auction: word_to_address(&auction_word),
        page_words,
    })
}

fn word_to_address(w: &Word) -> [u8; 20] {
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&w.0[12..32]);
    addr
}

fn word_u128_half(w: &Word, hi: usize) -> u128 {
    let mut b = [0u8; 16];
    if hi == 0 {
        b.copy_from_slice(&w.0[16..32]);
    } else {
        b.copy_from_slice(&w.0[0..16]);
    }
    u128::from_be_bytes(b)
}

fn read_u64(data: &[u8], offset: usize) -> Result<u64> {
    if offset + 32 > data.len() {
        bail!("ABI u64 read out of bounds at {offset}");
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&data[offset + 24..offset + 32]);
    Ok(u64::from_be_bytes(b))
}

fn read_usize(data: &[u8], offset: usize) -> Result<usize> {
    usize::try_from(read_u64(data, offset)?).map_err(|_| anyhow::anyhow!("ABI usize overflow"))
}

fn read_u128(data: &[u8], offset: usize) -> Result<u128> {
    if offset + 32 > data.len() {
        bail!("ABI u128 read out of bounds at {offset}");
    }
    let mut b = [0u8; 16];
    b.copy_from_slice(&data[offset + 16..offset + 32]);
    Ok(u128::from_be_bytes(b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wire::encode_price_usd;

    #[test]
    fn decodes_synthetic_v9_pool_data_atomically() {
        let mut page = [Word::zero(); 128];
        let mut control = Word::zero();
        control.or_bits(0, 8, u128::from(LAYOUT_VERSION)).unwrap();
        control.or_bits(8, 6, 2).unwrap(); // 2 tokens
        control.or_bits(14, 6, 2).unwrap(); // 2 categories
        control.or_bits(20, 16, 42).unwrap(); // seq 42
        control.or_bits(36, 32, 1000).unwrap(); // posted block 1000
        control.or_bits(68, 64, 0x0f).unwrap(); // both sides active
        control.or_bits(133, 1, 1).unwrap(); // enabled
        control.or_bits(134, 1, 1).unwrap(); // risk_ready
        control.or_bits(135, 1, 1).unwrap(); // wrapper_ready
        control.or_bits(138, 8, 20).unwrap(); // max_age
        page[usize::from(SLOT_CONTROL)] = control;

        let mut meta = Word::zero();
        meta.or_bits(24, 32, 7).unwrap(); // registry_generation 7
        meta.or_bits(64, 32, 11).unwrap(); // risk_sequence 11
        meta.or_bits(96, 32, 3).unwrap(); // wrapper_sequence 3
        page[usize::from(SLOT_METADATA)] = meta;

        let mut tf = Word::zero();
        tf.or_bits(160, 20, 0b11).unwrap(); // tokens 0,1 enabled
        tf.or_bits(180, 20, 0b11).unwrap(); // risk ready
        tf.or_bits(200, 20, 0b11).unwrap(); // wrapper ready
        tf.or_bits(220, 1, 1).unwrap(); // shadow_mode = true
        page[usize::from(SLOT_TAKER_AND_FLAGS)] = tf;

        let mut pair0 = Word::zero();
        pair0.or_bits(0, 1, 1).unwrap(); // 0 -> 1 enabled
        page[usize::from(SLOT_PAIR_ENABLED)] = pair0;

        let mut pw = Word::zero();
        pw.or_bits(0, 64, u128::from(encode_price_usd(1.0).unwrap())).unwrap();
        pw.or_bits(64, 64, u128::from(encode_price_usd(2500.0).unwrap())).unwrap();
        page[usize::from(SLOT_PRICE)] = pw;

        let mut ww = Word::zero();
        ww.or_bits(64, 64, 5_000_000_000_000_000u128).unwrap(); // 0.005 WAD coeff on token 1
        page[usize::from(SLOT_WRAPPER)] = ww;

        let mut tw_target = Word::zero();
        tw_target.or_bits(64, 64, 250_000_000_000u128).unwrap(); // $250,000 target on cat 1
        page[usize::from(SLOT_TARGET)] = tw_target;

        // Build minimal ABI-encoded PoolData
        let mut abi = Vec::new();
        abi.extend_from_slice(&Word::from_u64(32).0); // outer tuple offset
        // Tuple head (13 words)
        let words_offset = 13 * 32; // immediately after head (empty tokens/balances/cats arrays share offset)
        let words_bytes_len = 32 + 126 * 64;
        let portfolio_offset = words_offset + words_bytes_len;

        abi.extend_from_slice(&Word::from_u64(u64::from(WIRE_VERSION)).0); // 0 schemaVersion
        abi.extend_from_slice(&Word::from_u64(1005).0); // 1 blockNumber
        abi.extend_from_slice(&Word::from_u64(50_000_000_000).0); // 2 baseFee
        abi.extend_from_slice(&[0xab; 32]); // 3 parentBlockHash
        abi.extend_from_slice(&Word::from_u64(2).0); // 4 tokenCount
        abi.extend_from_slice(&Word::from_u64(2).0); // 5 categoryCount
        abi.extend_from_slice(&Word::from_u64(0).0); // 6 startTokenIndex
        abi.extend_from_slice(&Word::from_u64(0).0); // 7 tokens (unused)
        abi.extend_from_slice(&Word::from_u64(0).0); // 8 balances (unused)
        abi.extend_from_slice(&Word::from_u64(0).0); // 9 categories (unused)
        abi.extend_from_slice(&Word::from_u64(words_offset as u64).0); // 10 words
        abi.extend_from_slice(&Word::from_u128(12_000_000_000_000_000_000).0); // 11 nativeBalance
        abi.extend_from_slice(&Word::from_u64(portfolio_offset as u64).0); // 12 portfolioBalances

        // words array (126 entries: slots 2..=127)
        abi.extend_from_slice(&Word::from_u64(126).0);
        for (slot, word) in page.iter().enumerate().skip(2) {
            abi.extend_from_slice(&Word::from_u64(slot as u64).0);
            abi.extend_from_slice(&word.0);
        }
        // portfolioBalances array
        abi.extend_from_slice(&Word::from_u64(2).0);
        abi.extend_from_slice(&Word::from_u128(500_000_000_000).0);
        abi.extend_from_slice(&Word::from_u128(100_000_000_000_000_000_000).0);

        let snap = decode_pool_data_return(&abi).unwrap();
        assert_eq!(snap.block_number, 1005);
        assert_eq!(snap.registry_generation, 7);
        assert_eq!(snap.risk_sequence, 11);
        assert_eq!(snap.wrapper_sequence, 3);
        assert_eq!(snap.price_sequence, 42);
        assert_eq!(snap.sides_mask, 0x0f);
        assert!(snap.all_tokens_policy_ready());
        assert!(snap.shadow_mode);
        assert!(snap.is_directed_pair_enabled(0, 1));
        assert!(!snap.is_directed_pair_enabled(1, 0));
        assert_eq!(snap.tokens.len(), 2);
        assert_eq!(snap.tokens[0].physical_balance, 500_000_000_000);
        assert!((snap.tokens[1].price_usd.unwrap() - 2500.0).abs() < 1e-3);
        assert_eq!(snap.tokens[1].wrapper_coeff_wad, 5_000_000_000_000_000);
        assert_eq!(snap.categories[1].wrapper_target_micro_usd, 250_000_000_000);
    }
}
