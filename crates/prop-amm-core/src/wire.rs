use anyhow::{Result, bail};
use num_bigint::BigUint;
use num_traits::ToPrimitive;
use sha3::{Digest, Keccak256};

pub const LAYOUT_VERSION: u8 = 9;
pub const WIRE_VERSION: u8 = 9;
pub const MODEL_VERSION: u8 = 4;
pub const MAX_TOKENS: usize = 20;
pub const MAX_CATEGORIES: usize = 20;
pub const MIN_PRICE_MANTISSA: u64 = 2_000_000;
pub const MAX_PRICE_MANTISSA: u64 = (1u64 << 56) - 1;
pub const SPREAD_UNITS_PER_BPS: f64 = 100.0;
pub const LAMBDA_SCALE: f64 = 1_000_000.0;
pub const COVARIANCE_SCALE: f64 = 1_000_000_000.0;
pub const EXPOSURE_SCALE: f64 = 1_000_000.0;

// Page 0 storage slot constants matching PropAMMStorage.sol
pub const SLOT_NATIVE: u16 = 1;
pub const SLOT_CONTROL: u16 = 2;
pub const SLOT_DEFENSE_CONFIG: u16 = 3;
pub const SLOT_METADATA: u16 = 4;
pub const SLOT_ADMIN: u16 = 5;
pub const SLOT_TAKER_AND_FLAGS: u16 = 6;
pub const SLOT_PAIR_ENABLED: u16 = 7;
pub const SLOT_TOKEN: u16 = 9;
pub const SLOT_PRICE: u16 = 29;
pub const SLOT_CATEGORY: u16 = 34;
pub const SLOT_COVARIANCE: u16 = 41;
pub const SLOT_PAIR_SPREAD: u16 = 55;
pub const SLOT_WRAPPER: u16 = 68;
pub const SLOT_TARGET: u16 = 73;
pub const SLOT_TOKEN_CAP: u16 = 78;
pub const SLOT_CATEGORY_CAP: u16 = 80;
pub const SLOT_INVENTORY: u16 = 82;
pub const SLOT_INVENTORY_ZERO: u16 = 92;
pub const SLOT_MULTIPLIER: u16 = 93;
pub const SLOT_NEVERLAND_POOL: u16 = 103;
pub const SLOT_NEVERLAND_PROVIDER: u16 = 104;
pub const SLOT_NEVERLAND_ORACLE: u16 = 105;
pub const SLOT_NEVERLAND_COLLATERAL: u16 = 106;
pub const SLOT_EULER_EVC: u16 = 107;
pub const SLOT_NATIVE_WRAPPER: u16 = 108;
pub const SLOT_FASTLANE_AUCTION: u16 = 109;
pub const SLOT_LAST: u16 = 127;

pub const COVARIANCE_PER_WORD: usize = 15;
pub const PAIR_SPREAD_PER_WORD: usize = 15;
pub const MAX_SAFE_U64: u64 = (1u64 << 63) - 1;

/// 256-bit word helper (big-endian bytes as used by EVM calldata & storage).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Word(pub [u8; 32]);

impl Word {
    pub fn zero() -> Self {
        Self([0u8; 32])
    }

    pub fn max_u256() -> Self {
        Self([0xffu8; 32])
    }

    pub fn from_u64(v: u64) -> Self {
        let mut b = [0u8; 32];
        b[24..32].copy_from_slice(&v.to_be_bytes());
        Self(b)
    }

    pub fn from_u128(v: u128) -> Self {
        let mut b = [0u8; 32];
        b[16..32].copy_from_slice(&v.to_be_bytes());
        Self(b)
    }

    pub fn from_biguint(v: &BigUint) -> Result<Self> {
        let bytes = v.to_bytes_be();
        if bytes.len() > 32 {
            bail!("uint256 overflow");
        }
        let mut b = [0u8; 32];
        b[32 - bytes.len()..].copy_from_slice(&bytes);
        Ok(Self(b))
    }

    pub fn to_biguint(&self) -> BigUint {
        BigUint::from_bytes_be(&self.0)
    }

    /// OR a `width`-bit `value` into this word starting at LSB `bit_offset`.
    pub fn or_bits(&mut self, bit_offset: usize, width: usize, value: u128) -> Result<()> {
        if width == 0 || bit_offset + width > 256 {
            bail!("bit field out of range: offset={bit_offset} width={width}");
        }
        let mask: u128 = if width == 128 {
            u128::MAX
        } else {
            (1u128 << width) - 1
        };
        if value > mask {
            bail!("value {value} exceeds {width}-bit width");
        }
        let shifted = BigUint::from(value) << bit_offset;
        let combined = self.to_biguint() | shifted;
        *self = Self::from_biguint(&combined)?;
        Ok(())
    }

    /// Extract up to 64 bits starting at LSB `bit_offset`.
    pub fn get_u64(&self, bit_offset: usize, width: usize) -> u64 {
        debug_assert!(width <= 64 && bit_offset + width <= 256);
        let shifted = self.to_biguint() >> bit_offset;
        let mask = if width == 64 {
            BigUint::from(u64::MAX)
        } else {
            (BigUint::from(1u8) << width) - BigUint::from(1u8)
        };
        (shifted & mask).to_u64().unwrap_or(0)
    }
}

pub fn event_topic(signature: &str) -> [u8; 32] {
    let hash = Keccak256::digest(signature.as_bytes());
    let mut out = [0u8; 32];
    out.copy_from_slice(&hash);
    out
}

pub fn function_selector(signature: &str) -> [u8; 4] {
    let hash = Keccak256::digest(signature.as_bytes());
    [hash[0], hash[1], hash[2], hash[3]]
}

pub fn parse_address(hex_str: &str) -> Result<[u8; 20]> {
    let stripped = hex_str.strip_prefix("0x").or_else(|| hex_str.strip_prefix("0X")).unwrap_or(hex_str);
    let raw = hex::decode(stripped)?;
    if raw.len() != 20 {
        bail!("invalid EVM address length {}: {hex_str}", raw.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&raw);
    Ok(out)
}

pub fn format_address(addr: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(addr))
}

/// Encode a USD float price into the contract's packed `uint64` (`mantissa:56 | exponent:8`).
pub fn encode_price_usd(price_usd: f64) -> Result<u64> {
    if !price_usd.is_finite() || price_usd <= 0.0 {
        bail!("invalid USD price: {price_usd}");
    }
    let wad_f64 = (price_usd * 1e18).round();
    if !wad_f64.is_finite() || wad_f64 <= 0.0 {
        bail!("USD price out of range: {price_usd}");
    }
    // Convert safely via BigUint so high-value assets (e.g. BTC at $100k+) never overflow u64.
    let s = format!("{wad_f64:.0}");
    let mut wad = BigUint::parse_bytes(s.as_bytes(), 10).ok_or_else(|| anyhow::anyhow!("bad price digits"))?;
    let max_m = BigUint::from(MAX_PRICE_MANTISSA);
    let ten = BigUint::from(10u32);
    let mut exponent: u8 = 18;
    while wad > max_m && exponent > 0 {
        wad /= &ten;
        exponent -= 1;
    }
    let mantissa = wad.to_u64().ok_or_else(|| anyhow::anyhow!("price mantissa overflow"))?;
    if !(MIN_PRICE_MANTISSA..=MAX_PRICE_MANTISSA).contains(&mantissa) {
        bail!("encoded price mantissa {mantissa} outside [{MIN_PRICE_MANTISSA}, {MAX_PRICE_MANTISSA}]");
    }
    Ok(mantissa | (u64::from(exponent) << 56))
}

/// Decode a packed `uint64` price to WAD `BigUint` (`upper = true` adds 1 mantissa ULP as onchain).
pub fn decode_price_wad(packed: u64, upper: bool) -> Result<BigUint> {
    let mantissa = packed & MAX_PRICE_MANTISSA;
    let exponent = (packed >> 56) as u8;
    if mantissa < MIN_PRICE_MANTISSA || exponent > 18 {
        bail!("invalid packed price: mantissa={mantissa} exponent={exponent}");
    }
    let scale = BigUint::from(10u32).pow(u32::from(18 - exponent));
    Ok(BigUint::from(mantissa + u64::from(upper)) * scale)
}

pub fn decode_price_usd(packed: u64) -> Result<f64> {
    let mantissa = packed & MAX_PRICE_MANTISSA;
    let exponent = (packed >> 56) as u8;
    if mantissa < MIN_PRICE_MANTISSA || exponent > 18 {
        bail!("invalid packed price");
    }
    Ok((mantissa as f64) / 10f64.powi(i32::from(exponent)))
}

/// Exact next sequence number in the 16-bit non-zero wrap-around ring (1..=65535).
pub fn next_price_sequence(current: u16) -> u16 {
    if current == u16::MAX { 1 } else { current + 1 }
}

pub fn sequence_advances(previous: u16, next: u16) -> bool {
    if next == 0 {
        return false;
    }
    if previous == 0 {
        return true;
    }
    let distance = next.wrapping_sub(previous);
    distance != 0 && distance < 16
}

/// Pack lane-1 `pushPrices` payload matching `PropAMMRiskPublication.pushPrices`.
/// Includes `valid_until_block` so delayed/mempool-stalled price transactions can never revive an expired market.
pub fn pack_prices_payload(
    sequence: u16,
    enabled: bool,
    sides: u64,
    registry_generation: u32,
    valid_until_block: u32,
    packed_prices: &[u64],
) -> Result<Vec<u8>> {
    let count = packed_prices.len();
    if count == 0 || count > MAX_TOKENS {
        bail!("token count {count} out of range 1..={MAX_TOKENS}");
    }
    if sequence == 0 {
        bail!("price sequence must be non-zero");
    }
    if valid_until_block == 0 {
        bail!("valid_until_block must be non-zero");
    }
    if count < 32 && (sides >> (count * 2)) != 0 {
        bail!("dirty side bits above token count {count}");
    }
    let mut header = Word::zero();
    header.or_bits(0, 16, u128::from(sequence))?;
    if enabled {
        header.or_bits(16, 1, 1)?;
    }
    header.or_bits(17, 64, u128::from(sides))?;
    header.or_bits(81, 8, count as u128)?;
    header.or_bits(89, 8, u128::from(WIRE_VERSION))?;
    header.or_bits(97, 32, u128::from(registry_generation))?;
    header.or_bits(129, 32, u128::from(valid_until_block))?;

    let price_words = count.div_ceil(4);
    let mut out = Vec::with_capacity((1 + price_words) * 32);
    out.extend_from_slice(&header.0);
    for chunk in packed_prices.chunks(4) {
        let mut w = Word::zero();
        for (j, &p) in chunk.iter().enumerate() {
            decode_price_wad(p, false)?;
            w.or_bits(j * 64, 64, u128::from(p))?;
        }
        out.extend_from_slice(&w.0);
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct RiskParamsInput {
    pub token_count: usize,
    pub category_count: usize,
    pub lambda: f64,
    pub max_age_blocks: u8,
    pub widen_per_block_bps: f64,
    pub lending_sequence: u32,
    pub registry_generation: u32,
    /// Strictly increasing per-observation sequence preventing reordered risk/hedge updates.
    pub risk_sequence: u32,
    /// Per category: signed external-minus-target offset in micro anchor units.
    pub category_offsets_micro: Vec<i64>,
    /// Per category: spread in bps.
    pub category_spreads_bps: Vec<f64>,
    /// Per category: anchor token index.
    pub category_anchors: Vec<u8>,
    /// Full symmetric `category_count x category_count` covariance matrix (in raw units before 1e9 scaling).
    pub covariance_matrix: Vec<Vec<f64>>,
    /// Per token: bid spread in bps.
    pub token_bid_spreads_bps: Vec<f64>,
    /// Per token: ask spread in bps.
    pub token_ask_spreads_bps: Vec<f64>,
    /// Per token: volume rate in bps per $1,000 input.
    pub token_volume_rates_bps: Vec<f64>,
    /// Lower-triangle unordered pair spreads in bps (`right * (right - 1) / 2 + left`, `left < right`).
    pub pair_spreads_bps: Vec<f64>,
}

/// Rounds a symmetric PSD covariance matrix into int16 ticks (`1e9` scale) while preserving
/// PSD via diagonal dominance (exact ThogAMM rounding rule).
pub fn encode_psd_covariance(matrix: &[Vec<f64>]) -> Result<Vec<i16>> {
    let n = matrix.len();
    if n == 0 || n > MAX_CATEGORIES {
        bail!("invalid covariance dimension {n}");
    }
    for row in matrix {
        if row.len() != n {
            bail!("non-square covariance matrix");
        }
    }
    let mut off_err_sum = vec![0.0f64; n];
    let mut encoded = vec![vec![0i16; n]; n];

    for b in 0..n {
        for a in 0..b {
            let avg = 0.5 * (matrix[a][b] + matrix[b][a]);
            let scaled = avg * COVARIANCE_SCALE;
            if !scaled.is_finite() || scaled < f64::from(i16::MIN) || scaled > f64::from(i16::MAX) {
                bail!("off-diagonal covariance out of int16 range at ({a},{b}): {scaled}");
            }
            let rounded = scaled.round() as i16;
            let err = (f64::from(rounded) - scaled).abs();
            off_err_sum[a] += err;
            off_err_sum[b] += err;
            encoded[a][b] = rounded;
            encoded[b][a] = rounded;
        }
    }
    for a in 0..n {
        let diag_scaled = matrix[a][a] * COVARIANCE_SCALE;
        if !diag_scaled.is_finite() || diag_scaled < 0.0 {
            bail!("negative variance on diagonal {a}: {diag_scaled}");
        }
        let bumped = (diag_scaled + off_err_sum[a]).ceil();
        if bumped > f64::from(i16::MAX) {
            bail!("diagonal variance overflow int16 at {a}: {bumped}");
        }
        encoded[a][a] = bumped as i16;
    }

    let mut triangle = Vec::with_capacity(n * (n + 1) / 2);
    for b in 0..n {
        for a in 0..=b {
            let val = encoded[b][a];
            if a < b {
                let pair_var = i32::from(encoded[a][a]) + i32::from(encoded[b][b]) - 2 * i32::from(val);
                if pair_var < 0 {
                    bail!("encoded pair variance negative for ({a},{b}): {pair_var}");
                }
            }
            triangle.push(val);
        }
    }
    Ok(triangle)
}

pub fn bps_to_u16_units(bps: f64) -> Result<u16> {
    if !bps.is_finite() || bps < 0.0 {
        bail!("invalid bps {bps}");
    }
    let units = (bps * SPREAD_UNITS_PER_BPS).round();
    if units > f64::from(u16::MAX) {
        bail!("bps {bps} overflows uint16 0.01bp units");
    }
    Ok(units as u16)
}

/// Pack lane-2 `pushRiskParams` payload matching `PropAMMRiskPublication.pushRiskParams`.
pub fn pack_risk_params_payload(input: &RiskParamsInput) -> Result<Vec<u8>> {
    let tokens = input.token_count;
    let cats = input.category_count;
    if tokens == 0 || tokens > MAX_TOKENS || cats == 0 || cats > MAX_CATEGORIES {
        bail!("invalid counts tokens={tokens} cats={cats}");
    }
    if input.max_age_blocks == 0 {
        bail!("max_age_blocks must be non-zero");
    }
    let expected_pairs = tokens * (tokens - 1) / 2;
    if input.category_offsets_micro.len() != cats
        || input.category_spreads_bps.len() != cats
        || input.category_anchors.len() != cats
        || input.token_bid_spreads_bps.len() != tokens
        || input.token_ask_spreads_bps.len() != tokens
        || input.token_volume_rates_bps.len() != tokens
        || input.pair_spreads_bps.len() != expected_pairs
    {
        bail!("mismatched risk input array lengths");
    }

    let lambda_q = (input.lambda * LAMBDA_SCALE).round();
    if !lambda_q.is_finite() || lambda_q < 0.0 || lambda_q > f64::from(u32::MAX) {
        bail!("lambda out of uint32 range: {}", input.lambda);
    }
    let widen_u16 = bps_to_u16_units(input.widen_per_block_bps)?;
    let cov_triangle = encode_psd_covariance(&input.covariance_matrix)?;

    if input.risk_sequence == 0 {
        bail!("risk_sequence must be non-zero");
    }
    let mut header = Word::zero();
    header.or_bits(0, 8, u128::from(WIRE_VERSION))?;
    header.or_bits(8, 8, tokens as u128)?;
    header.or_bits(16, 8, cats as u128)?;
    header.or_bits(24, 32, lambda_q as u128)?;
    header.or_bits(56, 8, u128::from(input.max_age_blocks))?;
    header.or_bits(64, 16, u128::from(widen_u16))?;
    header.or_bits(112, 32, u128::from(input.lending_sequence))?;
    header.or_bits(144, 32, u128::from(input.registry_generation))?;
    header.or_bits(176, 32, u128::from(input.risk_sequence))?;

    let mut words = vec![header];

    // Categories: 3 x 85-bit fields per word
    let cat_words = cats.div_ceil(3);
    for w_idx in 0..cat_words {
        let mut w = Word::zero();
        for j in 0..3 {
            let c = w_idx * 3 + j;
            if c >= cats {
                break;
            }
            let offset_u64 = input.category_offsets_micro[c] as u64;
            let spread_u16 = bps_to_u16_units(input.category_spreads_bps[c])?;
            let anchor = input.category_anchors[c];
            if usize::from(anchor) >= tokens {
                bail!("category {c} anchor {anchor} >= token_count {tokens}");
            }
            let field: u128 =
                u128::from(offset_u64) | (u128::from(spread_u16) << 64) | (u128::from(anchor) << 80);
            w.or_bits(j * 85, 85, field)?;
        }
        words.push(w);
    }

    // Covariance lower triangle: 15 x int16 per word (bits 0..239; bit 255 always 0, never collides with ZERO)
    for chunk in cov_triangle.chunks(COVARIANCE_PER_WORD) {
        let mut w = Word::zero();
        for (j, &v) in chunk.iter().enumerate() {
            w.or_bits(j * 16, 16, u128::from(v as u16))?;
        }
        words.push(w);
    }

    // Token policies: 5 x 48-bit (bid:16 | ask:16 | volumeRate:16) per word
    let tok_words = tokens.div_ceil(5);
    for w_idx in 0..tok_words {
        let mut w = Word::zero();
        for j in 0..5 {
            let i = w_idx * 5 + j;
            if i >= tokens {
                break;
            }
            let bid = bps_to_u16_units(input.token_bid_spreads_bps[i])?;
            let ask = bps_to_u16_units(input.token_ask_spreads_bps[i])?;
            let vol = bps_to_u16_units(input.token_volume_rates_bps[i])?;
            let field = u128::from(bid) | (u128::from(ask) << 16) | (u128::from(vol) << 32);
            w.or_bits(j * 48, 48, field)?;
        }
        words.push(w);
    }

    // Unordered pair spreads: 15 x uint16 per word (bits 0..239; bit 255 always 0, never collides with ZERO)
    for chunk in input.pair_spreads_bps.chunks(PAIR_SPREAD_PER_WORD) {
        let mut w = Word::zero();
        for (j, &bps) in chunk.iter().enumerate() {
            let u = bps_to_u16_units(bps)?;
            w.or_bits(j * 16, 16, u128::from(u))?;
        }
        words.push(w);
    }

    let mut out = Vec::with_capacity(words.len() * 32);
    for w in words {
        out.extend_from_slice(&w.0);
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct WrapperParamsInput {
    pub token_count: usize,
    pub category_count: usize,
    pub registry_generation: u32,
    /// Strictly increasing per-observation sequence preventing reordered wrapper updates.
    pub wrapper_sequence: u32,
    pub coefficients_wad: Vec<u64>,
    pub kinds: Vec<u8>,
    pub refunds_permille: Vec<u16>,
    pub category_targets_micro_usd: Vec<u64>,
}

/// Pack lane-4 `pushWrapperParams` payload matching `PropAMMRiskPublication.pushWrapperParams`.
pub fn pack_wrapper_params_payload(input: &WrapperParamsInput) -> Result<Vec<u8>> {
    let tokens = input.token_count;
    let cats = input.category_count;
    if tokens == 0 || tokens > MAX_TOKENS || cats == 0 || cats > MAX_CATEGORIES {
        bail!("invalid wrapper counts");
    }
    if input.wrapper_sequence == 0 {
        bail!("wrapper_sequence must be non-zero");
    }
    if input.coefficients_wad.len() != tokens
        || input.kinds.len() != tokens
        || input.refunds_permille.len() != tokens
        || input.category_targets_micro_usd.len() != cats
    {
        bail!("mismatched wrapper input lengths");
    }

    let mut header = Word::zero();
    header.or_bits(0, 8, u128::from(WIRE_VERSION))?;
    header.or_bits(8, 8, tokens as u128)?;
    header.or_bits(16, 8, cats as u128)?;
    header.or_bits(32, 32, u128::from(input.registry_generation))?;
    header.or_bits(64, 32, u128::from(input.wrapper_sequence))?;

    let mut words = vec![header];
    let w_words = tokens.div_ceil(3);
    for w_idx in 0..w_words {
        let mut w = Word::zero();
        for j in 0..3 {
            let i = w_idx * 3 + j;
            if i >= tokens {
                break;
            }
            let kind = input.kinds[i];
            let refund = input.refunds_permille[i];
            let coeff = input.coefficients_wad[i];
            if kind > 2 || refund > 1000 || coeff > MAX_SAFE_U64 {
                bail!("invalid wrapper policy at token {i}");
            }
            if kind == 0 && (coeff != 0 || refund != 0) {
                bail!("disabled wrapper must have zero coeff/refund at token {i}");
            }
            if kind == 1 && (coeff >= 1_000_000_000_000_000_000u64 || refund != 0) {
                bail!("fixed wrapper must have coeff < 1e18 and zero refund at token {i}");
            }
            let f = u128::from(coeff) | (u128::from(kind) << 64) | (u128::from(refund) << 66);
            w.or_bits(j * 76, 76, f)?;
        }
        words.push(w);
    }

    for chunk in input.category_targets_micro_usd.chunks(4) {
        let mut w = Word::zero();
        for (j, &t) in chunk.iter().enumerate() {
            if t > MAX_SAFE_U64 {
                bail!("category target {t} exceeds safe 63-bit bound");
            }
            w.or_bits(j * 64, 64, u128::from(t))?;
        }
        words.push(w);
    }

    let mut out = Vec::with_capacity(words.len() * 32);
    for w in words {
        out.extend_from_slice(&w.0);
    }
    Ok(out)
}

/// ABI-encode a single `bytes` argument call such as `pushPrices(bytes)`, `pushRiskParams(bytes)`,
/// or `pushWrapperParams(bytes)`.
pub fn encode_single_bytes_call(signature: &str, payload: &[u8]) -> Vec<u8> {
    let sel = function_selector(signature);
    let padded_len = payload.len().div_ceil(32) * 32;
    let mut out = Vec::with_capacity(4 + 64 + padded_len);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(32).0);
    out.extend_from_slice(&Word::from_u64(payload.len() as u64).0);
    out.extend_from_slice(payload);
    out.resize(4 + 64 + padded_len, 0);
    out
}

/// ABI-encode `syncMultipliers(address[])` or `syncInventory(address[])`.
pub fn encode_address_array_call(signature: &str, tokens: &[[u8; 20]]) -> Vec<u8> {
    let sel = function_selector(signature);
    let mut out = Vec::with_capacity(4 + 64 + tokens.len() * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(32).0);
    out.extend_from_slice(&Word::from_u64(tokens.len() as u64).0);
    for addr in tokens {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    out
}

pub fn encode_sync_multipliers_call(tokens: &[[u8; 20]]) -> Vec<u8> {
    encode_address_array_call("syncMultipliers(address[])", tokens)
}

pub fn encode_sync_inventory_call(tokens: &[[u8; 20]]) -> Vec<u8> {
    encode_address_array_call("syncInventory(address[])", tokens)
}

/// ABI-encode `PropAMM.refillUpdaters(address[],uint256[],uint256)`.
pub fn encode_refill_updaters_call(
    recipients: &[[u8; 20]],
    amounts: &[u128],
    unwrap_wmon_amount: u128,
) -> Result<Vec<u8>> {
    if recipients.is_empty() || recipients.len() != amounts.len() {
        bail!("refillUpdaters requires non-empty equal-length recipients and amounts");
    }
    let n = recipients.len();
    let sel = function_selector("refillUpdaters(address[],uint256[],uint256)");
    let offset_recipients = 3 * 32u64;
    let offset_amounts = offset_recipients + 32 + (n as u64) * 32;
    let mut out = Vec::with_capacity(4 + (5 + 2 * n) * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_recipients).0);
    out.extend_from_slice(&Word::from_u64(offset_amounts).0);
    out.extend_from_slice(&Word::from_u128(unwrap_wmon_amount).0);
    // recipients[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for addr in recipients {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    // amounts[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for &amt in amounts {
        out.extend_from_slice(&Word::from_u128(amt).0);
    }
    Ok(out)
}

/// ABI-encode `PropAMM.maintainNativeReserve()`.
pub fn encode_maintain_native_reserve_call() -> Vec<u8> {
    function_selector("maintainNativeReserve()").to_vec()
}

/// ABI-encode `PropAMM.neverlandSupplyCollateral(uint256,bool)`.
pub fn encode_neverland_supply_collateral_call(amount: u128, use_as_collateral: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 64);
    out.extend_from_slice(&function_selector("neverlandSupplyCollateral(uint256,bool)"));
    out.extend_from_slice(&Word::from_u128(amount).0);
    out.extend_from_slice(&Word::from_u64(u64::from(use_as_collateral)).0);
    out
}

/// ABI-encode `PropAMM.neverlandWithdrawCollateral(uint256)`.
pub fn encode_neverland_withdraw_collateral_call(amount: Word) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 32);
    out.extend_from_slice(&function_selector("neverlandWithdrawCollateral(uint256)"));
    out.extend_from_slice(&amount.0);
    out
}

/// ABI-encode `PropAMM.neverlandBorrowMany(address[],uint256[])`.
pub fn encode_neverland_borrow_many_call(assets: &[[u8; 20]], amounts: &[u128]) -> Result<Vec<u8>> {
    let words: Vec<Word> = amounts.iter().copied().map(Word::from_u128).collect();
    encode_address_uint256_arrays_call("neverlandBorrowMany(address[],uint256[])", assets, &words)
}

/// ABI-encode `PropAMM.neverlandRepayMany(address[],uint256[])` (accepts `Word::max_u256()` for full unwind).
pub fn encode_neverland_repay_many_call(assets: &[[u8; 20]], amounts: &[Word]) -> Result<Vec<u8>> {
    encode_address_uint256_arrays_call("neverlandRepayMany(address[],uint256[])", assets, amounts)
}

fn encode_address_uint256_arrays_call(
    signature: &str,
    assets: &[[u8; 20]],
    amounts: &[Word],
) -> Result<Vec<u8>> {
    if assets.is_empty() || assets.len() != amounts.len() {
        bail!("{signature} requires non-empty equal-length arrays");
    }
    let n = assets.len();
    let sel = function_selector(signature);
    let offset_assets = 2 * 32u64;
    let offset_amounts = offset_assets + 32 + (n as u64) * 32;
    let mut out = Vec::with_capacity(4 + (4 + 2 * n) * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_assets).0);
    out.extend_from_slice(&Word::from_u64(offset_amounts).0);
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for addr in assets {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for amt in amounts {
        out.extend_from_slice(&amt.0);
    }
    Ok(out)
}

/// ABI-encode `PropAMM.eulerDepositCollateral(address,uint256,bool)`.
pub fn encode_euler_deposit_collateral_call(
    liability_vault: [u8; 20],
    amount: u128,
    enable_account: bool,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 96);
    out.extend_from_slice(&function_selector("eulerDepositCollateral(address,uint256,bool)"));
    let mut v = [0u8; 32];
    v[12..32].copy_from_slice(&liability_vault);
    out.extend_from_slice(&v);
    out.extend_from_slice(&Word::from_u128(amount).0);
    out.extend_from_slice(&Word::from_u64(u64::from(enable_account)).0);
    out
}

/// ABI-encode `PropAMM.eulerBorrow(address,uint256)`.
pub fn encode_euler_borrow_call(liability_vault: [u8; 20], amount: u128) -> Vec<u8> {
    encode_vault_word_call("eulerBorrow(address,uint256)", liability_vault, Word::from_u128(amount))
}

/// ABI-encode `PropAMM.eulerRepay(address,uint256)` (accepts `Word::max_u256()` for full unwind).
pub fn encode_euler_repay_call(liability_vault: [u8; 20], amount: Word) -> Vec<u8> {
    encode_vault_word_call("eulerRepay(address,uint256)", liability_vault, amount)
}

/// ABI-encode `PropAMM.eulerWithdrawCollateral(address,uint256)` (accepts `Word::max_u256()` for full unwind).
pub fn encode_euler_withdraw_collateral_call(liability_vault: [u8; 20], amount: Word) -> Vec<u8> {
    encode_vault_word_call("eulerWithdrawCollateral(address,uint256)", liability_vault, amount)
}

fn encode_vault_word_call(signature: &str, vault: [u8; 20], amount: Word) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 64);
    out.extend_from_slice(&function_selector(signature));
    let mut v = [0u8; 32];
    v[12..32].copy_from_slice(&vault);
    out.extend_from_slice(&v);
    out.extend_from_slice(&amount.0);
    out
}

/// ABI-encode `PropAMM.executeTaker(address[],bytes)`.
pub fn encode_execute_taker_call(tokens_touched: &[[u8; 20]], taker_calldata: &[u8]) -> Vec<u8> {
    let sel = function_selector("executeTaker(address[],bytes)");
    let offset_tokens = 2 * 32u64;
    let offset_data = offset_tokens + 32 + (tokens_touched.len() as u64) * 32;
    let padded_data = taker_calldata.len().div_ceil(32) * 32;
    let mut out = Vec::with_capacity(4 + (4 + tokens_touched.len()) * 32 + padded_data);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_tokens).0);
    out.extend_from_slice(&Word::from_u64(offset_data).0);
    out.extend_from_slice(&Word::from_u64(tokens_touched.len() as u64).0);
    for addr in tokens_touched {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    out.extend_from_slice(&Word::from_u64(taker_calldata.len() as u64).0);
    out.extend_from_slice(taker_calldata);
    out.resize(out.len() + padded_data - taker_calldata.len(), 0);
    out
}

/// ABI-encode `PropAMM.executeTakerWithPrices(address[],bytes,bytes,uint256)`.
pub fn encode_execute_taker_with_prices_call(
    tokens_touched: &[[u8; 20]],
    taker_calldata: &[u8],
    packed_prices: &[u8],
    taker_gas_limit: u64,
) -> Vec<u8> {
    let sel = function_selector("executeTakerWithPrices(address[],bytes,bytes,uint256)");
    let padded_taker = taker_calldata.len().div_ceil(32) * 32;
    let padded_prices = packed_prices.len().div_ceil(32) * 32;
    let offset_tokens = 4 * 32u64;
    let offset_taker = offset_tokens + 32 + (tokens_touched.len() as u64) * 32;
    let offset_prices = offset_taker + 32 + padded_taker as u64;
    let mut out = Vec::with_capacity(4 + (7 + tokens_touched.len()) * 32 + padded_taker + padded_prices);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_tokens).0);
    out.extend_from_slice(&Word::from_u64(offset_taker).0);
    out.extend_from_slice(&Word::from_u64(offset_prices).0);
    out.extend_from_slice(&Word::from_u64(taker_gas_limit).0);
    // tokensTouched[]
    out.extend_from_slice(&Word::from_u64(tokens_touched.len() as u64).0);
    for addr in tokens_touched {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    // takerCalldata
    out.extend_from_slice(&Word::from_u64(taker_calldata.len() as u64).0);
    out.extend_from_slice(taker_calldata);
    out.resize(out.len() + padded_taker - taker_calldata.len(), 0);
    // packedPrices
    out.extend_from_slice(&Word::from_u64(packed_prices.len() as u64).0);
    out.extend_from_slice(packed_prices);
    out.resize(out.len() + padded_prices - packed_prices.len(), 0);
    out
}

/// ABI-encode `PropAMMMooseTaker.executeMooseSwapCalldata(bytes,uint256,uint256)`.
pub fn encode_moose_taker_swap_calldata(
    moose_swap_direct_data: &[u8],
    extra_spread_units: u64,
    min_amount_out_floor: u128,
) -> Vec<u8> {
    let sel = function_selector("executeMooseSwapCalldata(bytes,uint256,uint256)");
    let padded = moose_swap_direct_data.len().div_ceil(32) * 32;
    let mut out = Vec::with_capacity(4 + 128 + padded);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(96).0); // offset(bytes)
    out.extend_from_slice(&Word::from_u64(extra_spread_units).0);
    out.extend_from_slice(&Word::from_u128(min_amount_out_floor).0);
    out.extend_from_slice(&Word::from_u64(moose_swap_direct_data.len() as u64).0);
    out.extend_from_slice(moose_swap_direct_data);
    out.resize(4 + 128 + padded, 0);
    out
}

/// ABI-encode `PropAMMMooseTaker.estimateIdealVolume(address,address,uint256,(uint256,uint256,uint256,uint256)[],uint16,uint256,uint256)`.
pub fn encode_moose_taker_estimate_volume_call(
    token_in: [u8; 20],
    token_out: [u8; 20],
    market_rate_wad: u128,
    lanes: &[(u128, u128, u128, u128)],
    volume_buffer_bps: u16,
    max_input_override: u128,
    extra_spread_units: u64,
) -> Vec<u8> {
    let sel = function_selector(
        "estimateIdealVolume(address,address,uint256,(uint256,uint256,uint256,uint256)[],uint16,uint256,uint256)",
    );
    let mut out = Vec::with_capacity(4 + (8 + lanes.len() * 4) * 32);
    out.extend_from_slice(&sel);
    let mut a_in = [0u8; 32];
    a_in[12..32].copy_from_slice(&token_in);
    let mut a_out = [0u8; 32];
    a_out[12..32].copy_from_slice(&token_out);
    out.extend_from_slice(&a_in);
    out.extend_from_slice(&a_out);
    out.extend_from_slice(&Word::from_u128(market_rate_wad).0);
    out.extend_from_slice(&Word::from_u64(7 * 32).0); // offset(lanes)
    out.extend_from_slice(&Word::from_u64(u64::from(volume_buffer_bps)).0);
    out.extend_from_slice(&Word::from_u128(max_input_override).0);
    out.extend_from_slice(&Word::from_u64(extra_spread_units).0);
    // lanes[]
    out.extend_from_slice(&Word::from_u64(lanes.len() as u64).0);
    for &(max_in, start_offset, slope, quad) in lanes {
        out.extend_from_slice(&Word::from_u128(max_in).0);
        out.extend_from_slice(&Word::from_u128(start_offset).0);
        out.extend_from_slice(&Word::from_u128(slope).0);
        out.extend_from_slice(&Word::from_u128(quad).0);
    }
    out
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OnchainSizingResult {
    pub ideal_amount_in: u128,
    pub buffered_amount_in: u128,
    pub min_amount_out: u128,
    pub expected_output: u128,
    pub expected_surplus_usd_wad: i128,
}

/// Decodes `PropAMMMooseTaker.SizingResult` (5 static 32-byte words).
pub fn decode_moose_taker_sizing_result(ret: &[u8]) -> Result<OnchainSizingResult> {
    if ret.len() < 5 * 32 {
        bail!("short estimateIdealVolume response ({} bytes)", ret.len());
    }
    let read_u128 = |idx: usize| -> u128 {
        let mut b = [0u8; 16];
        b.copy_from_slice(&ret[idx * 32 + 16..idx * 32 + 32]);
        u128::from_be_bytes(b)
    };
    let read_i128 = |idx: usize| -> i128 {
        let mut b = [0u8; 16];
        b.copy_from_slice(&ret[idx * 32 + 16..idx * 32 + 32]);
        i128::from_be_bytes(b)
    };
    Ok(OnchainSizingResult {
        ideal_amount_in: read_u128(0),
        buffered_amount_in: read_u128(1),
        min_amount_out: read_u128(2),
        expected_output: read_u128(3),
        expected_surplus_usd_wad: read_i128(4),
    })
}

/// ABI-encode `getPoolData(uint8,uint8)`.
pub fn encode_get_pool_data_call(start: u8, stop: u8) -> Vec<u8> {
    let sel = function_selector("getPoolData(uint8,uint8)");
    let mut out = Vec::with_capacity(4 + 64);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(u64::from(start)).0);
    out.extend_from_slice(&Word::from_u64(u64::from(stop)).0);
    out
}

/// ABI-encode `PropAMM.setShadowMode(bool)`.
pub fn encode_set_shadow_mode_call(enabled: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 32);
    out.extend_from_slice(&function_selector("setShadowMode(bool)"));
    out.extend_from_slice(&Word::from_u64(u64::from(enabled)).0);
    out
}

/// ABI-encode `PropAMM.shadowSimulateSwap(address,address,uint256)`.
pub fn encode_shadow_simulate_swap_call(token_in: [u8; 20], token_out: [u8; 20], amount_in: u128) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 96);
    out.extend_from_slice(&function_selector("shadowSimulateSwap(address,address,uint256)"));
    let mut a_in = [0u8; 32];
    a_in[12..32].copy_from_slice(&token_in);
    let mut a_out = [0u8; 32];
    a_out[12..32].copy_from_slice(&token_out);
    out.extend_from_slice(&a_in);
    out.extend_from_slice(&a_out);
    out.extend_from_slice(&Word::from_u128(amount_in).0);
    out
}

/// Decoded `PropAMMQuoteCache.ShadowSwapResult` returned by `PropAMM.shadowSimulateSwap`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShadowSwapResult {
    pub amount_out: u128,
    pub last_posted_block: u64,
    pub notional_usd_wad: u128,
    pub penalty_usd_wad: u128,
    pub wrapper_cost_usd_wad: i128,
    pub spread_units: u64,
    pub friction_units: u64,
    pub shadow_mode_active: bool,
    pub pair_enabled: bool,
    pub passes_quote_caps: bool,
    pub passes_settle_caps: bool,
}

/// Decode ABI-encoded `PropAMMQuoteCache.ShadowSwapResult` (11 static 32-byte words).
pub fn decode_shadow_simulate_swap_result(ret: &[u8]) -> Result<ShadowSwapResult> {
    if ret.len() < 11 * 32 {
        bail!("short shadowSimulateSwap response ({} bytes)", ret.len());
    }
    let read_u128 = |idx: usize| -> u128 {
        let mut b = [0u8; 16];
        b.copy_from_slice(&ret[idx * 32 + 16..idx * 32 + 32]);
        u128::from_be_bytes(b)
    };
    let read_i128 = |idx: usize| -> i128 {
        let mut b = [0u8; 16];
        b.copy_from_slice(&ret[idx * 32 + 16..idx * 32 + 32]);
        i128::from_be_bytes(b)
    };
    let read_u64 = |idx: usize| -> u64 {
        let mut b = [0u8; 8];
        b.copy_from_slice(&ret[idx * 32 + 24..idx * 32 + 32]);
        u64::from_be_bytes(b)
    };
    let read_bool = |idx: usize| -> bool { read_u64(idx) != 0 };
    Ok(ShadowSwapResult {
        amount_out: read_u128(0),
        last_posted_block: read_u64(1),
        notional_usd_wad: read_u128(2),
        penalty_usd_wad: read_u128(3),
        wrapper_cost_usd_wad: read_i128(4),
        spread_units: read_u64(5),
        friction_units: read_u64(6),
        shadow_mode_active: read_bool(7),
        pair_enabled: read_bool(8),
        passes_quote_caps: read_bool(9),
        passes_settle_caps: read_bool(10),
    })
}

/// ABI-encode a single-address view/admin call (e.g. `isValidPropAMM(address)`, `beaconOf(address)`,
/// `isApprovedUpdater(address)`).
pub fn encode_address_arg_call(signature: &str, addr: [u8; 20]) -> Vec<u8> {
    let mut out = Vec::with_capacity(4 + 32);
    out.extend_from_slice(&function_selector(signature));
    let mut w = [0u8; 32];
    w[12..32].copy_from_slice(&addr);
    out.extend_from_slice(&w);
    out
}

pub fn decode_address_return(ret: &[u8]) -> Result<[u8; 20]> {
    if ret.len() < 32 {
        bail!("short ABI address return ({} bytes)", ret.len());
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&ret[12..32]);
    Ok(out)
}

pub fn decode_bool_return(ret: &[u8]) -> Result<bool> {
    if ret.len() < 32 {
        bail!("short ABI bool return ({} bytes)", ret.len());
    }
    Ok(ret[31] != 0)
}

pub fn decode_u64_return(ret: &[u8]) -> Result<u64> {
    if ret.len() < 32 {
        bail!("short ABI uint return ({} bytes)", ret.len());
    }
    let mut b = [0u8; 8];
    b.copy_from_slice(&ret[24..32]);
    Ok(u64::from_be_bytes(b))
}

/// ABI-encode FastLane AuctionHandler `flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)`.
/// Matches Monad's live FastLane AuctionHandler (`0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58`).
pub fn encode_fastlane_flash_bid(
    bid_wei: u128,
    target_block_number: u64,
    prop_amm: [u8; 20],
    searcher_calldata: &[u8],
) -> Vec<u8> {
    let sel = function_selector("flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)");
    let padded_payload = searcher_calldata.len().div_ceil(32) * 32;
    // Head: 7 words. Tail 1 (txHashes): len(1) + 1 zero hash = 2 words. Tail 2 (searcherCallData): len + payload.
    let mut out = Vec::with_capacity(4 + 10 * 32 + padded_payload);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u128(bid_wei).0); // bidAmount
    out.extend_from_slice(&Word::from_u64(7 * 32).0); // offset(txHashes)
    out.extend_from_slice(&Word::from_u64(target_block_number).0); // targetBlockNumber
    out.extend_from_slice(&Word::from_u64(1).0); // executeOnLoss = true
    out.extend_from_slice(&Word::from_u64(0).0); // payBidOnFail = false
    let mut addr_word = [0u8; 32];
    addr_word[12..32].copy_from_slice(&prop_amm);
    out.extend_from_slice(&addr_word); // searcherToAddress
    out.extend_from_slice(&Word::from_u64(9 * 32).0); // offset(searcherCallData)
    // txHashes = [bytes32(0)]
    out.extend_from_slice(&Word::from_u64(1).0);
    out.extend_from_slice(&[0u8; 32]);
    // searcherCallData
    out.extend_from_slice(&Word::from_u64(searcher_calldata.len() as u64).0);
    out.extend_from_slice(searcher_calldata);
    out.resize(4 + 10 * 32 + padded_payload, 0);
    out
}

/// Build minimal EIP-2930 MIP-8 Page-0 access list for `pushPrices(bytes)`.
/// Under Monad MIP-8, warming ANY single key in slots `0..127` warms the entire 128-slot page,
/// so listing more than one Page 0 key only wastes 1,900 gas per extra key.
pub fn price_push_access_list_keys(_token_count: usize) -> Vec<[u8; 32]> {
    vec![Word::from_u64(u64::from(SLOT_CONTROL)).0]
}

/// Unpack DefenseConfig from storage slot 3 (`DEFENSE_CONFIG`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DefenseConfig {
    pub enabled: bool,
    pub fastlane_enabled: bool,
    pub priority_fee_enabled: bool,
    pub same_block_discount_enabled: bool,
    pub fastlane_friction_units: u16,
    pub tier1_ratio_bps: u16,
    pub tier1_friction_units: u16,
    pub tier2_ratio_bps: u16,
    pub tier2_friction_units: u16,
    pub tier3_ratio_bps: u16,
    pub tier3_friction_units: u16,
    pub same_block_divisor: u8,
    pub same_block_subtract_units: u16,
    pub zero_base_fee_friction_units: u16,
}

impl DefenseConfig {
    pub fn unpack(word: &Word) -> Self {
        Self {
            enabled: word.get_u64(0, 1) != 0,
            fastlane_enabled: word.get_u64(1, 1) != 0,
            priority_fee_enabled: word.get_u64(2, 1) != 0,
            same_block_discount_enabled: word.get_u64(3, 1) != 0,
            fastlane_friction_units: word.get_u64(4, 16) as u16,
            tier1_ratio_bps: word.get_u64(20, 16) as u16,
            tier1_friction_units: word.get_u64(36, 16) as u16,
            tier2_ratio_bps: word.get_u64(52, 16) as u16,
            tier2_friction_units: word.get_u64(68, 16) as u16,
            tier3_ratio_bps: word.get_u64(84, 16) as u16,
            tier3_friction_units: word.get_u64(100, 16) as u16,
            same_block_divisor: word.get_u64(116, 8) as u8,
            same_block_subtract_units: word.get_u64(124, 16) as u16,
            zero_base_fee_friction_units: word.get_u64(140, 16) as u16,
        }
    }

    pub fn pack(&self) -> Result<Word> {
        let mut w = Word::zero();
        w.or_bits(0, 1, u128::from(self.enabled))?;
        w.or_bits(1, 1, u128::from(self.fastlane_enabled))?;
        w.or_bits(2, 1, u128::from(self.priority_fee_enabled))?;
        w.or_bits(3, 1, u128::from(self.same_block_discount_enabled))?;
        w.or_bits(4, 16, u128::from(self.fastlane_friction_units))?;
        w.or_bits(20, 16, u128::from(self.tier1_ratio_bps))?;
        w.or_bits(36, 16, u128::from(self.tier1_friction_units))?;
        w.or_bits(52, 16, u128::from(self.tier2_ratio_bps))?;
        w.or_bits(68, 16, u128::from(self.tier2_friction_units))?;
        w.or_bits(84, 16, u128::from(self.tier3_ratio_bps))?;
        w.or_bits(100, 16, u128::from(self.tier3_friction_units))?;
        w.or_bits(116, 8, u128::from(self.same_block_divisor))?;
        w.or_bits(124, 16, u128::from(self.same_block_subtract_units))?;
        w.or_bits(140, 16, u128::from(self.zero_base_fee_friction_units))?;
        Ok(w)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn price_encode_decode_roundtrip() {
        for price in [0.005, 1.0, 2000.0, 97_500.25, 0.12345678] {
            let packed = encode_price_usd(price).unwrap();
            let decoded = decode_price_usd(packed).unwrap();
            let rel_err = (decoded - price).abs() / price;
            assert!(rel_err < 1e-6, "price={price} decoded={decoded} rel_err={rel_err}");
            let lower = decode_price_wad(packed, false).unwrap();
            let upper = decode_price_wad(packed, true).unwrap();
            assert!(upper > lower);
        }
    }

    #[test]
    fn psd_covariance_rounding_preserves_pair_variance() {
        let mat = vec![
            vec![0.0, 0.0, 0.0],
            vec![0.0, 2.5e-6, 1.8e-6],
            vec![0.0, 1.8e-6, 1.5e-6],
        ];
        let tri = encode_psd_covariance(&mat).unwrap();
        assert_eq!(tri.len(), 6);
        assert!(tri[0] >= 0 && tri[2] >= 0 && tri[5] >= 0);
        // Check pair variance (1, 2): d1 + d2 - 2*c12 >= 0
        assert!(i32::from(tri[2]) + i32::from(tri[5]) - 2 * i32::from(tri[4]) >= 0);
    }

    #[test]
    fn pack_prices_and_defense_roundtrip() {
        let p0 = encode_price_usd(1.0).unwrap();
        let p1 = encode_price_usd(2000.0).unwrap();
        let payload = pack_prices_payload(7, true, 0x0f, 3, 1005, &[p0, p1]).unwrap();
        assert_eq!(payload.len(), 64);

        let header = Word(payload[0..32].try_into().unwrap());
        assert_eq!(header.get_u64(0, 16), 7);
        assert_eq!(header.get_u64(16, 1), 1);
        assert_eq!(header.get_u64(17, 64), 0x0f);
        assert_eq!(header.get_u64(81, 8), 2);
        assert_eq!(header.get_u64(89, 8), u64::from(WIRE_VERSION));
        assert_eq!(header.get_u64(97, 32), 3);
        assert_eq!(header.get_u64(129, 32), 1005);

        let def = DefenseConfig {
            enabled: true,
            fastlane_enabled: true,
            priority_fee_enabled: true,
            same_block_discount_enabled: true,
            fastlane_friction_units: 1200,
            tier1_ratio_bps: 5000,
            tier1_friction_units: 600,
            tier2_ratio_bps: 10000,
            tier2_friction_units: 800,
            tier3_ratio_bps: 15000,
            tier3_friction_units: 1200,
            same_block_divisor: 4,
            same_block_subtract_units: 100,
            zero_base_fee_friction_units: 1200,
        };
        let packed = def.pack().unwrap();
        assert_eq!(DefenseConfig::unpack(&packed), def);
    }

    #[test]
    fn wire_v9_vectors_match_solidity_layout() {
        let p0 = encode_price_usd(1.0).unwrap();
        let p1 = encode_price_usd(2000.0).unwrap();
        let price_payload = pack_prices_payload(1, true, 0x0f, 3, 1005, &[p0, p1]).unwrap();
        assert_eq!(price_payload.len(), 64);
        assert_eq!(
            hex::encode(&price_payload),
            concat!(
                "000000000000000000000000000007da000000061204000000000000001f0001",
                "000000000000000000000000000000000d470de4df820000102386f26fc10000",
            )
        );

        let risk_payload = pack_risk_params_payload(&RiskParamsInput {
            token_count: 2,
            category_count: 2,
            lambda: 0.0005,
            max_age_blocks: 20,
            widen_per_block_bps: 0.50,
            lending_sequence: 0,
            registry_generation: 3,
            risk_sequence: 1,
            category_offsets_micro: vec![0, -10_000_000],
            category_spreads_bps: vec![0.0, 1.0],
            category_anchors: vec![0, 1],
            covariance_matrix: vec![vec![0.0, 0.0], vec![0.0, 1e-6]],
            token_bid_spreads_bps: vec![1.0, 2.0],
            token_ask_spreads_bps: vec![1.0, 2.0],
            token_volume_rates_bps: vec![0.0, 0.25],
            pair_spreads_bps: vec![5.0],
        })
        .unwrap();
        assert_eq!(risk_payload.len(), 5 * 32);
        assert_eq!(
            hex::encode(&risk_payload),
            concat!(
                "00000000000000000001000000030000000000000000003214000001f4020209",
                "0000000000000000000000200c9fffffffffeced300000000000000000000000",
                "000000000000000000000000000000000000000000000000000003e800000000",
                "0000000000000000000000000000000000000000001900c800c8000000640064",
                "00000000000000000000000000000000000000000000000000000000000001f4",
            )
        );

        let wrapper_payload = pack_wrapper_params_payload(&WrapperParamsInput {
            token_count: 2,
            category_count: 2,
            registry_generation: 3,
            wrapper_sequence: 1,
            coefficients_wad: vec![0, 500_000_000_000_000], // 5 bps fixed on token 1
            kinds: vec![0, 1],
            refunds_permille: vec![0, 0],
            category_targets_micro_usd: vec![0, 0],
        })
        .unwrap();
        assert_eq!(wrapper_payload.len(), 3 * 32);
        assert_eq!(
            hex::encode(&wrapper_payload),
            concat!(
                "0000000000000000000000000000000000000000000000010000000300020209",
                "000000000000000000000000000010001c6bf526340000000000000000000000",
                "0000000000000000000000000000000000000000000000000000000000000000",
            )
        );

        // Regression test: sparse 327.68 bps (0x8000) pair premium at index 15 (7 tokens) never sets bit 255!
        let mut pair_spreads = vec![0.0f64; 21];
        pair_spreads[15] = 327.68;
        let sparse_risk = pack_risk_params_payload(&RiskParamsInput {
            token_count: 7,
            category_count: 7,
            lambda: 0.0,
            max_age_blocks: 20,
            widen_per_block_bps: 0.5,
            lending_sequence: 0,
            registry_generation: 8,
            risk_sequence: 1,
            category_offsets_micro: vec![0; 7],
            category_spreads_bps: vec![0.0; 7],
            category_anchors: (0..7).collect(),
            covariance_matrix: vec![vec![0.0; 7]; 7],
            token_bid_spreads_bps: vec![0.0; 7],
            token_ask_spreads_bps: vec![0.0; 7],
            token_volume_rates_bps: vec![0.0; 7],
            pair_spreads_bps: pair_spreads,
        })
        .unwrap();
        // Verify no word in the payload equals ZERO (1 << 255)
        for chunk in sparse_risk.as_chunks::<32>().0 {
            assert_ne!(chunk[0] & 0x80, 0x80, "word top bit 255 must stay 0");
        }
        // Verify MIP-8 single-key access list
        assert_eq!(price_push_access_list_keys(20).len(), 1);

        // Verify gasRefiller and lending calldata ABI headers & lengths
        let refill_cd = encode_refill_updaters_call(&[[0x11; 20], [0x22; 20]], &[100, 200], 50).unwrap();
        assert_eq!(&refill_cd[0..4], &function_selector("refillUpdaters(address[],uint256[],uint256)"));
        assert_eq!(refill_cd.len(), 4 + (5 + 4) * 32);
        assert_eq!(encode_maintain_native_reserve_call(), function_selector("maintainNativeReserve()"));

        let repay_cd = encode_neverland_repay_many_call(&[[0x33; 20]], &[Word::max_u256()]).unwrap();
        assert_eq!(&repay_cd[0..4], &function_selector("neverlandRepayMany(address[],uint256[])"));
        assert_eq!(&repay_cd[repay_cd.len() - 32..], &[0xff; 32]);

        let euler_repay = encode_euler_repay_call([0x44; 20], Word::max_u256());
        assert_eq!(&euler_repay[0..4], &function_selector("eulerRepay(address,uint256)"));
        assert_eq!(&euler_repay[36..68], &[0xff; 32]);

        // Verify PropAMMMooseTaker & executeTakerWithPrices codecs
        let moose_cd = encode_moose_taker_swap_calldata(&[0x6b, 0xfe, 0xf1, 0xb7, 0xaa], 0, 12345);
        assert_eq!(
            &moose_cd[0..4],
            &function_selector("executeMooseSwapCalldata(bytes,uint256,uint256)")
        );
        let exec_wp = encode_execute_taker_with_prices_call(
            &[[0x11; 20], [0x22; 20]],
            &moose_cd,
            &price_payload,
            0,
        );
        assert_eq!(
            &exec_wp[0..4],
            &function_selector("executeTakerWithPrices(address[],bytes,bytes,uint256)")
        );
        let est_cd = encode_moose_taker_estimate_volume_call(
            [0x11; 20],
            [0x22; 20],
            123_000_000_000_000_000_000,
            &[(10_000_000_000, 0, 1_000_000_000_000, 0)],
            2500,
            5_000_000_000,
            400,
        );
        assert_eq!(
            &est_cd[0..4],
            &function_selector(
                "estimateIdealVolume(address,address,uint256,(uint256,uint256,uint256,uint256)[],uint16,uint256,uint256)"
            )
        );
        let mut fake_ret = Vec::with_capacity(5 * 32);
        fake_ret.extend_from_slice(&Word::from_u128(1000).0);
        fake_ret.extend_from_slice(&Word::from_u128(750).0);
        fake_ret.extend_from_slice(&Word::from_u128(90_000).0);
        fake_ret.extend_from_slice(&Word::from_u128(92_000).0);
        fake_ret.extend_from_slice(&Word::from_u128(5_000_000_000_000_000_000).0);
        let decoded = decode_moose_taker_sizing_result(&fake_ret).unwrap();
        assert_eq!(decoded.ideal_amount_in, 1000);
        assert_eq!(decoded.buffered_amount_in, 750);
        assert_eq!(decoded.expected_surplus_usd_wad, 5_000_000_000_000_000_000);

        // Verify shadowSimulateSwap codec roundtrip
        let shadow_cd = encode_shadow_simulate_swap_call([0x11; 20], [0x22; 20], 1_000_000_000);
        assert_eq!(
            &shadow_cd[0..4],
            &function_selector("shadowSimulateSwap(address,address,uint256)")
        );
        let mut fake_shadow = Vec::with_capacity(11 * 32);
        fake_shadow.extend_from_slice(&Word::from_u128(400_000_000_000_000_000).0);
        fake_shadow.extend_from_slice(&Word::from_u64(12345).0);
        fake_shadow.extend_from_slice(&Word::from_u128(1_000_000_000_000_000_000_000).0);
        fake_shadow.extend_from_slice(&Word::from_u128(50_000_000_000_000_000).0);
        // -25e15 in two's complement int256
        let neg_wrapper: i128 = -25_000_000_000_000_000;
        let mut neg_word = [0xffu8; 32];
        neg_word[16..32].copy_from_slice(&neg_wrapper.to_be_bytes());
        fake_shadow.extend_from_slice(&neg_word);
        fake_shadow.extend_from_slice(&Word::from_u64(500).0);
        fake_shadow.extend_from_slice(&Word::from_u64(0).0);
        fake_shadow.extend_from_slice(&Word::from_u64(1).0);
        fake_shadow.extend_from_slice(&Word::from_u64(0).0);
        fake_shadow.extend_from_slice(&Word::from_u64(1).0);
        fake_shadow.extend_from_slice(&Word::from_u64(1).0);
        let decoded_shadow = decode_shadow_simulate_swap_result(&fake_shadow).unwrap();
        assert_eq!(decoded_shadow.amount_out, 400_000_000_000_000_000);
        assert_eq!(decoded_shadow.last_posted_block, 12345);
        assert_eq!(decoded_shadow.wrapper_cost_usd_wad, -25_000_000_000_000_000);
        assert!(decoded_shadow.shadow_mode_active);
        assert!(!decoded_shadow.pair_enabled);
        assert!(decoded_shadow.passes_quote_caps);
        assert!(decoded_shadow.passes_settle_caps);
    }
}
