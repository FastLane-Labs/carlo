use anyhow::{Result, bail};
use sha3::{Digest, Keccak256};
use std::sync::LazyLock;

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
/// Slot 127 (128th slot of MIP-8 Page 0): `PropAMMProxy`'s live implementation address.
pub const SLOT_PROXY_IMPLEMENTATION: u16 = 127;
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

    #[inline]
    pub fn is_zero(&self) -> bool {
        self.0 == [0u8; 32]
    }

    /// Convert big-endian 256-bit word into 4 little-endian `u64` limbs (`limbs[0]` = bits 0..64).
    #[inline]
    fn to_limbs(self) -> [u64; 4] {
        [
            u64::from_be_bytes(self.0[24..32].try_into().unwrap()),
            u64::from_be_bytes(self.0[16..24].try_into().unwrap()),
            u64::from_be_bytes(self.0[8..16].try_into().unwrap()),
            u64::from_be_bytes(self.0[0..8].try_into().unwrap()),
        ]
    }

    #[inline]
    fn from_limbs(limbs: [u64; 4]) -> Self {
        let mut b = [0u8; 32];
        b[24..32].copy_from_slice(&limbs[0].to_be_bytes());
        b[16..24].copy_from_slice(&limbs[1].to_be_bytes());
        b[8..16].copy_from_slice(&limbs[2].to_be_bytes());
        b[0..8].copy_from_slice(&limbs[3].to_be_bytes());
        Self(b)
    }

    /// OR a `width`-bit `value` (`1..=128`) into this word starting at LSB `bit_offset`.
    /// Stack-only `[u64; 4]` arithmetic (zero heap allocations).
    #[inline]
    pub fn or_bits(&mut self, bit_offset: usize, width: usize, value: u128) -> Result<()> {
        if width == 0 || width > 128 || bit_offset + width > 256 {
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
        if value == 0 {
            return Ok(());
        }
        let mut limbs = self.to_limbs();
        let idx = bit_offset / 64;
        let shift = bit_offset % 64;
        let lo = value as u64;
        let hi = (value >> 64) as u64;
        limbs[idx] |= lo << shift;
        if shift == 0 {
            if hi != 0 && idx + 1 < 4 {
                limbs[idx + 1] |= hi;
            }
        } else {
            let carry0 = lo >> (64 - shift);
            if idx + 1 < 4 {
                limbs[idx + 1] |= carry0 | (hi << shift);
            }
            let carry1 = hi >> (64 - shift);
            if carry1 != 0 && idx + 2 < 4 {
                limbs[idx + 2] |= carry1;
            }
        }
        *self = Self::from_limbs(limbs);
        Ok(())
    }

    /// Replace a `width`-bit field (`1..=64`) starting at LSB `bit_offset` in place.
    #[inline]
    pub fn set_bits(&mut self, bit_offset: usize, width: usize, value: u64) {
        debug_assert!(width > 0 && width <= 64 && bit_offset + width <= 256);
        let mut limbs = self.to_limbs();
        let idx = bit_offset / 64;
        let shift = bit_offset % 64;
        let mask = if width == 64 { u64::MAX } else { (1u64 << width) - 1 };
        let v = value & mask;
        limbs[idx] = (limbs[idx] & !(mask << shift)) | (v << shift);
        if shift != 0 && idx + 1 < 4 {
            let hi_mask = mask >> (64 - shift);
            if hi_mask != 0 {
                limbs[idx + 1] = (limbs[idx + 1] & !hi_mask) | (v >> (64 - shift));
            }
        }
        *self = Self::from_limbs(limbs);
    }

    /// Write either the low (`hi == 0`, bits 0..128) or high (`hi == 1`, bits 128..256) `u128` half.
    #[inline]
    pub fn set_u128_half(&mut self, hi: usize, value: u128) {
        let bytes = value.to_be_bytes();
        if hi == 0 {
            self.0[16..32].copy_from_slice(&bytes);
        } else {
            self.0[0..16].copy_from_slice(&bytes);
        }
    }

    /// Extract up to 64 bits starting at LSB `bit_offset` with zero heap allocations.
    #[inline]
    pub fn get_u64(&self, bit_offset: usize, width: usize) -> u64 {
        debug_assert!(width > 0 && width <= 64 && bit_offset + width <= 256);
        let limbs = self.to_limbs();
        let idx = bit_offset / 64;
        let shift = bit_offset % 64;
        let mut raw = limbs[idx] >> shift;
        if shift != 0 && idx + 1 < 4 {
            raw |= limbs[idx + 1] << (64 - shift);
        }
        let mask = if width == 64 { u64::MAX } else { (1u64 << width) - 1 };
        raw & mask
    }

    /// Extract up to 128 bits starting at LSB `bit_offset` with zero heap allocations.
    #[inline]
    pub fn get_u128(&self, bit_offset: usize, width: usize) -> u128 {
        debug_assert!(width > 0 && width <= 128 && bit_offset + width <= 256);
        if width <= 64 {
            u128::from(self.get_u64(bit_offset, width))
        } else {
            let lo = u128::from(self.get_u64(bit_offset, 64));
            let hi = u128::from(self.get_u64(bit_offset + 64, width - 64));
            lo | (hi << 64)
        }
    }
}

/// Exact zero-allocation 256-bit `floor(a * b / denom)` saturating to `u128::MAX` on overflow.
#[inline]
pub fn mul_div_u128(a: u128, b: u128, denom: u128) -> u128 {
    mul_div_rem_u128(a, b, denom).0
}

/// Exact zero-allocation 256-bit `ceil(a * b / denom)` saturating to `u128::MAX` on overflow.
#[inline]
pub fn mul_div_ceil_u128(a: u128, b: u128, denom: u128) -> u128 {
    let (q, r) = mul_div_rem_u128(a, b, denom);
    if r > 0 { q.saturating_add(1) } else { q }
}

fn mul_div_rem_u128(a: u128, b: u128, denom: u128) -> (u128, u128) {
    if a == 0 || b == 0 || denom == 0 {
        return (0, 0);
    }
    // Exact 128x128 -> 256-bit product `(hi, lo)`.
    let a_lo = a as u64 as u128;
    let a_hi = a >> 64;
    let b_lo = b as u64 as u128;
    let b_hi = b >> 64;

    let p0 = a_lo * b_lo;
    let p1 = a_lo * b_hi;
    let p2 = a_hi * b_lo;
    let p3 = a_hi * b_hi;

    let mid1 = (p0 >> 64) + (p1 & u64::MAX as u128) + (p2 & u64::MAX as u128);
    let lo = (p0 & u64::MAX as u128) | (mid1 << 64);
    let hi = p3 + (p1 >> 64) + (p2 >> 64) + (mid1 >> 64);

    if hi == 0 {
        return (lo / denom, lo % denom);
    }
    if hi >= denom {
        return (u128::MAX, 0);
    }
    // Binary long division for 0 < hi < denom: guaranteed exact 128-bit quotient.
    let mut rem = hi;
    let mut quot = 0u128;
    for i in (0..128).rev() {
        let bit = (lo >> i) & 1;
        let overflow = (rem >> 127) != 0;
        rem = (rem << 1) | bit;
        if overflow || rem >= denom {
            rem = rem.wrapping_sub(denom);
            quot |= 1u128 << i;
        }
    }
    (quot, rem)
}

/// Precomputed Keccak-256 event topics cached once per process via `LazyLock`.
pub mod topics {
    use super::event_topic;
    use std::sync::LazyLock;

    pub static MAKER_PAGE_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerPageUpdated(uint8,bytes,uint256)"));
    pub static FASTLANE_CALL_FAILED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("FastLaneCallFailed(address,bytes4,bytes)"));
    pub static TAKER_RISK_POLICY_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("RiskPolicyUpdated(bool,uint16,uint256)"));
    pub static TAKER_EXECUTION_COMPLETED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("TakerExecutionCompleted(address,address,uint256)"));
    pub static MAKER_INVENTORY_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerInventoryUpdated(uint8,address,uint128)"));
    pub static MAKER_MULTIPLIER_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerMultiplierUpdated(address,uint256)"));
    pub static NATIVE_BALANCE_CHECKPOINT: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("NativeBalanceCheckpoint(uint256)"));
    pub static MAKER_WMON_BALANCE_CHECKPOINT: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerWmonBalanceCheckpoint(uint256)"));
    pub static SHADOW_MODE_SET: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("ShadowModeSet(bool)"));
    pub static PAUSED: LazyLock<[u8; 32]> = LazyLock::new(|| event_topic("Paused(bool)"));
    pub static TOKEN_ENABLED_SET: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("TokenEnabledSet(uint8,address,bool,uint256)"));
    pub static PAIR_ENABLED_SET: LazyLock<[u8; 32]> = LazyLock::new(|| {
        event_topic("PairEnabledSet(address,address,uint8,uint8,bool,uint256,uint256)")
    });
    pub static DEFENSE_CONFIG_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("DefenseConfigUpdated(uint256)"));
    pub static TAKER_CONTRACT_SET: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("TakerContractSet(address,address)"));
    pub static MAKER_TOKEN_RETIRED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerTokenRetired(uint8,address,uint8,uint32)"));
    pub static MAKER_LENDING_EXPOSURE_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MakerLendingExposureUpdated(uint8,uint8,uint32,int64)"));
    pub static NEVERLAND_CONFIGURED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("NeverlandConfigured(address,address,address,address)"));
    pub static NEVERLAND_BORROW_ASSET_SET: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("NeverlandBorrowAssetSet(address,bool)"));
    pub static EULER_CONFIGURED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("EulerConfigured(address)"));
    pub static EULER_VAULT_CONFIGURED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("EulerVaultConfigured(address,address,bool)"));
    pub static FASTLANE_AUCTION_SET: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("FastLaneAuctionSet(address,address)"));
    pub static ADMIN_TRANSFERRED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("AdminTransferred(address,address)"));
    pub static MAKER_TOKEN_ADDED_DETAILS: LazyLock<[u8; 32]> = LazyLock::new(|| {
        event_topic(
            "MakerTokenAddedDetails(uint8,address,bool,uint256,uint64,uint16[],int16[],int64,uint16,uint128,uint128,uint256,uint256)",
        )
    });
    pub static UPGRADED: LazyLock<[u8; 32]> = LazyLock::new(|| event_topic("Upgraded(address)"));
    /// Backed xStock `MultiplierScheduled(uint256 newMultiplier, uint256 activationTime)`.
    pub static XSTOCK_MULTIPLIER_SCHEDULED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MultiplierScheduled(uint256,uint256)"));
    /// Immediate xStock multiplier update `MultiplierUpdated(uint256 newMultiplier)`.
    pub static XSTOCK_MULTIPLIER_UPDATED: LazyLock<[u8; 32]> =
        LazyLock::new(|| event_topic("MultiplierUpdated(uint256)"));
}

static SEL_PUSH_PRICES: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("pushPrices(bytes)"));
static SEL_PUSH_RISK: LazyLock<[u8; 4]> = LazyLock::new(|| function_selector("pushRiskParams(bytes)"));
static SEL_PUSH_WRAPPERS: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("pushWrapperParams(bytes)"));
static SEL_GET_POOL_DATA: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("getPoolData(uint8,uint8)"));
static SEL_EXECUTE_TAKER: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("executeTaker(address[],bytes)"));
static SEL_EXECUTE_TAKER_WITH_PRICES: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("executeTakerWithPrices(address[],bytes,bytes,uint256)"));
static SEL_EXECUTE_MOOSE_SWAP: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("executeMooseSwapCalldata(bytes,uint256,uint256)"));
static SEL_MOOSE_SWAP_DIRECT: LazyLock<[u8; 4]> = LazyLock::new(|| {
    function_selector(
        "swapDirect((address,address,uint256,uint256,bytes32,uint64,uint64,bytes32,uint32,((address,address,(address,address,address,bytes32,bytes,(uint256,uint256,int256,int256,int256,uint256))[])[],(uint256,uint256,int256,int256,int256,uint256))[],address[]),bytes)",
    )
});
static SEL_EXECUTE_MOOSE_PLAN: LazyLock<[u8; 4]> = LazyLock::new(|| {
    function_selector(
        "executeMoosePlan((address,address,uint256,bytes32,uint64,uint64,bytes32,((address,address,(address,address,address,bytes32,bytes,(uint256,uint256,int256,int256,int256,uint256))[])[],(uint256,uint256,int256,int256,int256,uint256))[],address[]),bytes,uint256,uint32,uint256,uint256)",
    )
});
static MOOSE_DIRECT_PLAN_TYPEHASH: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic(
        "MooseDirectSwapPlan(uint256 chainId,address aggregator,address tokenIn,address tokenOut,uint256 maxInput,bytes32 quoteId,uint64 deadline,uint64 blockNumber,bytes32 blockHash,bytes32 routesHash,bytes32 xStocksHash)",
    )
});
static SEL_ESTIMATE_IDEAL_VOLUME: LazyLock<[u8; 4]> = LazyLock::new(|| {
    function_selector(
        "estimateIdealVolume(address,address,uint256,(uint256,uint256,uint256,uint256)[],uint16,uint256,uint256)",
    )
});
static SEL_FLASH_EXECUTION_BID: LazyLock<[u8; 4]> = LazyLock::new(|| {
    function_selector("flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)")
});
static SEL_SHADOW_SIMULATE_SWAP: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("shadowSimulateSwap(address,address,uint256)"));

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

/// Zero-allocation case-insensitive comparison between a 20-byte address and a `0x`-prefixed or raw hex string.
#[inline]
pub fn addr_matches_hex(addr: &[u8; 20], hex_str: &str) -> bool {
    let s = hex_str
        .strip_prefix("0x")
        .or_else(|| hex_str.strip_prefix("0X"))
        .unwrap_or(hex_str);
    let b = s.as_bytes();
    if b.len() != 40 {
        return false;
    }
    #[inline]
    fn nibble(c: u8) -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    }
    for (i, &byte) in addr.iter().enumerate() {
        let (Some(hi), Some(lo)) = (nibble(b[i * 2]), nibble(b[i * 2 + 1])) else {
            return false;
        };
        if ((hi << 4) | lo) != byte {
            return false;
        }
    }
    true
}

pub fn parse_address(hex_str: &str) -> Result<[u8; 20]> {
    let stripped = hex_str
        .strip_prefix("0x")
        .or_else(|| hex_str.strip_prefix("0X"))
        .unwrap_or(hex_str);
    if stripped.len() != 40 {
        bail!(
            "invalid EVM address length {}: {hex_str}",
            stripped.len() / 2
        );
    }
    let mut out = [0u8; 20];
    hex::decode_to_slice(stripped, &mut out)?;
    Ok(out)
}

pub fn format_address(addr: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(addr))
}

/// Encode a USD float price into the contract's packed `uint64` (`mantissa:56 | exponent:8`).
/// Uses zero-allocation `u128` arithmetic (covers up to ~3.4e20 USD without heap formatting).
#[inline]
pub fn encode_price_usd(price_usd: f64) -> Result<u64> {
    if !price_usd.is_finite() || price_usd <= 0.0 {
        bail!("invalid USD price: {price_usd}");
    }
    let wad_f64 = (price_usd * 1e18).round();
    if !wad_f64.is_finite() || wad_f64 <= 0.0 || wad_f64 >= (u128::MAX as f64) {
        bail!("USD price out of range: {price_usd}");
    }
    let mut wad = wad_f64 as u128;
    let max_m = u128::from(MAX_PRICE_MANTISSA);
    let mut exponent: u8 = 18;
    while wad > max_m && exponent > 0 {
        wad /= 10;
        exponent -= 1;
    }
    let mantissa = u64::try_from(wad).map_err(|_| anyhow::anyhow!("price mantissa overflow"))?;
    if !(MIN_PRICE_MANTISSA..=MAX_PRICE_MANTISSA).contains(&mantissa) {
        bail!("encoded price mantissa {mantissa} outside [{MIN_PRICE_MANTISSA}, {MAX_PRICE_MANTISSA}]");
    }
    Ok(mantissa | (u64::from(exponent) << 56))
}

/// Decode a packed `uint64` price to 1e18-scaled WAD `u128` (`upper = true` adds 1 mantissa ULP as onchain).
#[inline]
pub fn decode_price_wad(packed: u64, upper: bool) -> Result<u128> {
    let mantissa = packed & MAX_PRICE_MANTISSA;
    let exponent = (packed >> 56) as u8;
    if mantissa < MIN_PRICE_MANTISSA || exponent > 18 {
        bail!("invalid packed price: mantissa={mantissa} exponent={exponent}");
    }
    let scale = 10u128.pow(u32::from(18 - exponent));
    Ok(u128::from(mantissa + u64::from(upper)) * scale)
}

pub fn decode_price_usd(packed: u64) -> Result<f64> {
    let mantissa = packed & MAX_PRICE_MANTISSA;
    let exponent = (packed >> 56) as u8;
    if mantissa < MIN_PRICE_MANTISSA || exponent > 18 {
        bail!("invalid packed price");
    }
    Ok((mantissa as f64) / 10f64.powi(i32::from(exponent)))
}

/// Encode a 1e18-scaled WAD `u128` price into packed `uint64` (`mantissa:56 | exponent:8`),
/// matching `PropAMMPoolData.tryEncodePrice` (returns `None` if outside representable bounds).
#[inline]
pub fn encode_price_wad(mut wad: u128) -> Option<u64> {
    let max_m = u128::from(MAX_PRICE_MANTISSA);
    let mut exponent: u8 = 18;
    while wad > max_m && exponent > 0 {
        wad /= 10;
        exponent -= 1;
    }
    let mantissa = u64::try_from(wad).ok()?;
    if !(MIN_PRICE_MANTISSA..=MAX_PRICE_MANTISSA).contains(&mantissa) {
        return None;
    }
    Some(mantissa | (u64::from(exponent) << 56))
}

/// Proportionally rescales a packed `uint64` price by `old_mult / new_mult`, matching
/// `PropAMM._rescaleStoredPrice` (returns `0` if the rescaled price falls outside encodable bounds).
#[inline]
pub fn rescale_packed_price_for_multiplier(packed: u64, old_mult: u128, new_mult: u128) -> u64 {
    if old_mult == 0 || new_mult == 0 {
        return packed;
    }
    let Ok(old_wad) = decode_price_wad(packed, false) else {
        return 0;
    };
    if old_wad == 0 {
        return 0;
    }
    let rescaled = mul_div_u128(old_wad, old_mult, new_mult);
    encode_price_wad(rescaled).unwrap_or(0)
}

/// Exact next sequence number in the 16-bit non-zero wrap-around ring (1..=65535).
pub fn next_price_sequence(current: u16) -> u16 {
    if current == u16::MAX { 1 } else { current + 1 }
}

/// Advances `CONTROL.sequence` past the 15-step `sequence_advances` window (skipping `0`),
/// matching `PropAMMInventory.advancePriceSequenceEpoch`.
#[inline]
pub fn advance_price_sequence_epoch(previous: u16) -> u16 {
    let next = previous.wrapping_add(16);
    if next == 0 { 1 } else { next }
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

/// Decoded MIP-8 Page 0 `CONTROL` slot (slot 2) state relevant to Maker publication and shutdown
/// confirmation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MakerControlState {
    pub layout_version: u8,
    pub token_count: usize,
    pub category_count: usize,
    pub price_sequence: u16,
    pub posted_block: u32,
    pub sides_mask: u64,
    pub paused: bool,
    pub enabled: bool,
}

/// Decodes a logical `SLOT_CONTROL` (slot 2) word, verifying `layout_version == LAYOUT_VERSION`.
pub fn decode_control_word(control: Word) -> Result<MakerControlState> {
    let layout_version = control.get_u64(0, 8) as u8;
    if layout_version != LAYOUT_VERSION {
        bail!("unexpected PropAMM layout version {layout_version} (expected {LAYOUT_VERSION})");
    }
    Ok(MakerControlState {
        layout_version,
        token_count: (control.get_u64(8, 6) as usize).min(MAX_TOKENS),
        category_count: (control.get_u64(14, 6) as usize).min(MAX_CATEGORIES),
        price_sequence: control.get_u64(20, 16) as u16,
        posted_block: control.get_u64(36, 32) as u32,
        sides_mask: control.get_u64(68, 64),
        paused: control.get_u64(132, 1) != 0,
        enabled: control.get_u64(133, 1) != 0,
    })
}

/// Returns `true` when `sequence` is at or beyond `target` in the non-zero 16-bit sequence ring
/// using half-range circular ordering (so any older publication with `seq <= target` is stale
/// under `PropAMMRiskPublication.sequenceAdvances`).
///
/// `target == 0` means no prior sequence bound is required.
#[inline]
pub fn sequence_at_or_beyond(sequence: u16, target: u16) -> bool {
    if target == 0 {
        return true;
    }
    sequence != 0 && sequence.wrapping_sub(target) < (1u16 << 15)
}

/// Returns `true` if `control` proves Maker quoting is disabled (`enabled == false`) and has
/// advanced at or beyond `issued_through` so no older in-flight price publication can still land.
#[inline]
pub fn is_maker_disabled_through(control: &MakerControlState, issued_through: u16) -> bool {
    !control.enabled && sequence_at_or_beyond(control.price_sequence, issued_through)
}

/// Computes the next admissible `pushPrices` sequence number needed to disable Maker quoting past
/// `issued_through` from onchain `current`.
///
/// Always satisfies [`sequence_advances(current, ret)`]: jumps straight past `issued_through` in
/// one transaction when within the contract's 15-step window, or steps forward in maximum valid
/// increments across blocks when missed sends moved `issued_through` further ahead.
pub fn next_disable_price_sequence(current: u16, issued_through: u16) -> u16 {
    if issued_through == 0 || (current != 0 && sequence_at_or_beyond(current, issued_through)) {
        return next_price_sequence(current);
    }
    let candidate = next_price_sequence(issued_through);
    if sequence_advances(current, candidate) {
        return candidate;
    }
    // `issued_through` is more than 14 steps ahead of onchain `current`: take the largest
    // admissible single-tx step (+15 wrapping, or +14 to skip reserved sequence 0).
    let step = current.wrapping_add(15);
    if step == 0 { u16::MAX } else { step }
}

/// Packs a Lane 1 `pushPrices(bytes)` payload that disables Maker quoting (`enabled = false`,
/// `sides = 0`) without touching admin `paused` state and without requiring live offchain feeds.
///
/// Any token whose `fallback_packed_prices` slot is missing or invalid receives a valid `$1.00`
/// placeholder so the disable transaction never fails price validation while `enabled = false` and
/// `sides = 0` prevent all quoting and swaps.
pub fn pack_disable_prices_payload(
    sequence: u16,
    registry_generation: u32,
    valid_until_block: u32,
    token_count: usize,
    fallback_packed_prices: &[u64],
) -> Result<Vec<u8>> {
    if token_count == 0 || token_count > MAX_TOKENS {
        bail!("token count {token_count} out of range 1..={MAX_TOKENS}");
    }
    let placeholder = encode_price_usd(1.0)?;
    let mut prices = Vec::with_capacity(token_count);
    for i in 0..token_count {
        let p = fallback_packed_prices
            .get(i)
            .copied()
            .filter(|&v| decode_price_wad(v, false).is_ok())
            .unwrap_or(placeholder);
        prices.push(p);
    }
    pack_prices_payload(
        sequence,
        false,
        0,
        registry_generation,
        valid_until_block,
        &prices,
    )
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
/// positive semi-definiteness via diagonal dominance.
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

    // Full positive semi-definiteness check via LDL^T factorization with pivoting-free
    // zero-pivot handling (n <= 20 -> <= 1,333 flops). Catches 3+ category non-PSD matrices that
    // pass pairwise 2x2 variance checks before they ever reach onchain risk publication.
    let mut a = vec![vec![0.0f64; n]; n];
    for r in 0..n {
        for c in 0..n {
            a[r][c] = f64::from(encoded[r][c]);
        }
    }
    let psd_eps = 1e-6 * f64::from(encoded.iter().enumerate().map(|(i, row)| row[i]).max().unwrap_or(1).max(1));
    for k in 0..n {
        // Choose maximum remaining diagonal pivot for numerical stability on rank-deficient PSD matrices.
        let mut piv = k;
        let mut max_diag = a[k][k];
        for (i, row) in a.iter().enumerate().skip(k + 1) {
            if row[i] > max_diag {
                max_diag = row[i];
                piv = i;
            }
        }
        if max_diag < -psd_eps {
            bail!("encoded covariance matrix is not positive semi-definite (negative pivot {max_diag:.4})");
        }
        if max_diag <= psd_eps {
            // Remaining principal submatrix has max diagonal <= 0; for PSD, every remaining
            // diagonal must be >= -psd_eps and every remaining off-diagonal must be ~0.
            for (r, row) in a.iter().enumerate().skip(k) {
                if row[r] < -psd_eps {
                    bail!(
                        "encoded covariance matrix is not positive semi-definite (negative residual diagonal {:.4})",
                        row[r]
                    );
                }
                for &val in row.iter().skip(r + 1) {
                    if val.abs() > psd_eps {
                        bail!(
                            "encoded covariance matrix is not positive semi-definite (non-zero off-diagonal {val:.4} with zero diagonal)"
                        );
                    }
                }
            }
            break;
        }
        if piv != k {
            a.swap(k, piv);
            for row in &mut a {
                row.swap(k, piv);
            }
        }
        let diag = a[k][k];
        for i in (k + 1)..n {
            let factor = a[i][k] / diag;
            (i..n).for_each(|j| {
                let updated = a[i][j] - factor * a[k][j];
                a[i][j] = updated;
                a[j][i] = updated;
            });
        }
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

/// Small tolerance absorbing IEEE-754 representation noise (e.g. `1.10 * 100.0 = 110.00000000000001`)
/// so exact representable values never overshoot by +1 unit under conservative upward rounding.
const FP_CEIL_EPS: f64 = 1e-9;

#[inline]
fn ceil_with_fp_eps(scaled: f64) -> f64 {
    let nearest = scaled.round();
    if (scaled - nearest).abs() <= FP_CEIL_EPS {
        nearest
    } else {
        scaled.ceil()
    }
}

/// Conservative upward quantization (`ceil`) into `0.01 bps` `uint16` wire units, guaranteeing
/// protective spreads and widen rates never round downward while keeping exact `0.01 bp` values
/// unaffected by IEEE-754 representation noise.
pub fn bps_to_u16_units_ceil(bps: f64) -> Result<u16> {
    if !bps.is_finite() || bps < 0.0 {
        bail!("invalid bps {bps}");
    }
    let units = ceil_with_fp_eps(bps * SPREAD_UNITS_PER_BPS);
    if units > f64::from(u16::MAX) {
        bail!("bps {bps} overflows uint16 0.01bp units");
    }
    Ok(units as u16)
}

/// Pack lane-2 `pushRiskParams` payload matching `PropAMMRiskPublication.pushRiskParams`.
pub fn pack_risk_params_payload(input: &RiskParamsInput) -> Result<Vec<u8>> {
    pack_risk_params_payload_with_rounding(input, false)
}

/// Pack lane-2 `pushRiskParams` payload with explicit rounding policy.
///
/// When `round_up` is `true`, `lambda`, `widen_per_block_bps`, category spreads, token
/// bid/ask/volume-rate spreads, and pair spreads are quantized upward (`ceil`) so protective
/// spreads and inventory-risk curvature never round downward.
pub fn pack_risk_params_payload_with_rounding(
    input: &RiskParamsInput,
    round_up: bool,
) -> Result<Vec<u8>> {
    let bps_to_units = if round_up {
        bps_to_u16_units_ceil
    } else {
        bps_to_u16_units
    };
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

    let lambda_scaled = input.lambda * LAMBDA_SCALE;
    let lambda_q = if round_up {
        ceil_with_fp_eps(lambda_scaled)
    } else {
        lambda_scaled.round()
    };
    if !lambda_q.is_finite() || lambda_q < 0.0 || lambda_q > f64::from(u32::MAX) {
        bail!("lambda out of uint32 range: {}", input.lambda);
    }
    let widen_u16 = bps_to_units(input.widen_per_block_bps)?;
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
            let spread_u16 = bps_to_units(input.category_spreads_bps[c])?;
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
            let bid = bps_to_units(input.token_bid_spreads_bps[i])?;
            let ask = bps_to_units(input.token_ask_spreads_bps[i])?;
            let vol = bps_to_units(input.token_volume_rates_bps[i])?;
            let field = u128::from(bid) | (u128::from(ask) << 16) | (u128::from(vol) << 32);
            w.or_bits(j * 48, 48, field)?;
        }
        words.push(w);
    }

    // Unordered pair spreads: 15 x uint16 per word (bits 0..239; bit 255 always 0, never collides with ZERO)
    for chunk in input.pair_spreads_bps.chunks(PAIR_SPREAD_PER_WORD) {
        let mut w = Word::zero();
        for (j, &bps) in chunk.iter().enumerate() {
            let u = bps_to_units(bps)?;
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
    let sel = match signature {
        "pushPrices(bytes)" => *SEL_PUSH_PRICES,
        "pushRiskParams(bytes)" => *SEL_PUSH_RISK,
        "pushWrapperParams(bytes)" => *SEL_PUSH_WRAPPERS,
        _ => function_selector(signature),
    };
    let padded_len = payload.len().div_ceil(32) * 32;
    let mut out = Vec::with_capacity(4 + 64 + padded_len);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(32).0);
    out.extend_from_slice(&Word::from_u64(payload.len() as u64).0);
    out.extend_from_slice(payload);
    out.resize(4 + 64 + padded_len, 0);
    out
}

/// ABI-encode `syncInventory(address[])` (or any single `address[]` function).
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

/// ABI-encode `PropAMM.syncMultipliers(address[],uint256[])` with each token's backend-expected
/// live issuer multiplier.
pub fn encode_sync_multipliers_call(updates: &[([u8; 20], u128)]) -> Vec<u8> {
    let sel = function_selector("syncMultipliers(address[],uint256[])");
    let n = updates.len();
    let offset_tokens = 2 * 32u64;
    let offset_multipliers = offset_tokens + 32 + (n as u64) * 32;
    let mut out = Vec::with_capacity(4 + (4 + 2 * n) * 32);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_tokens).0);
    out.extend_from_slice(&Word::from_u64(offset_multipliers).0);
    // tokens[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for (addr, _) in updates {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    // expectedMultipliers[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for (_, mult) in updates {
        out.extend_from_slice(&Word::from_u128(*mult).0);
    }
    out
}

/// ABI-encode `PropAMM.syncMultipliersAndPushPrices(address[],uint256[],bytes)`.
pub fn encode_sync_multipliers_and_push_prices_call(
    updates: &[([u8; 20], u128)],
    packed_prices: &[u8],
) -> Vec<u8> {
    let sel = function_selector("syncMultipliersAndPushPrices(address[],uint256[],bytes)");
    let n = updates.len();
    let padded_prices = packed_prices.len().div_ceil(32) * 32;
    let offset_tokens = 3 * 32u64;
    let offset_multipliers = offset_tokens + 32 + (n as u64) * 32;
    let offset_prices = offset_multipliers + 32 + (n as u64) * 32;
    let mut out = Vec::with_capacity(4 + (6 + 2 * n) * 32 + padded_prices);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u64(offset_tokens).0);
    out.extend_from_slice(&Word::from_u64(offset_multipliers).0);
    out.extend_from_slice(&Word::from_u64(offset_prices).0);
    // tokens[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for (addr, _) in updates {
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(addr);
        out.extend_from_slice(&w);
    }
    // expectedMultipliers[]
    out.extend_from_slice(&Word::from_u64(n as u64).0);
    for (_, mult) in updates {
        out.extend_from_slice(&Word::from_u128(*mult).0);
    }
    // packedPrices
    out.extend_from_slice(&Word::from_u64(packed_prices.len() as u64).0);
    out.extend_from_slice(packed_prices);
    out.resize(4 + (6 + 2 * n) * 32 + padded_prices, 0);
    out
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

/// Trailing fixed footer length in `PropAMMProxy` runtime bytecode:
/// `uint16 nameLen (2)` + `bytes4 MAGIC (4)` + `address beacon (20)`.
pub const PROP_AMM_BYTECODE_NAME_FOOTER_LEN: usize = 26;

/// Maximum UTF-8 byte length of a bytecode-embedded `PropAMMProxy` name (`PropAMMBytecodeName.MAX_NAME_BYTES`).
pub const MAX_PROP_AMM_NAME_BYTES: usize = 128;

/// 4-byte sentinel tagging `PropAMMProxy`'s bytecode-embedded name footer (`bytes4(keccak256("PROP_AMM_NAME_V1"))`).
pub static PROP_AMM_BYTECODE_NAME_MAGIC: LazyLock<[u8; 4]> =
    LazyLock::new(|| function_selector("PROP_AMM_NAME_V1"));

/// Extracts the immutable UTF-8 pool name directly from a `PropAMMProxy`'s raw runtime bytecode
/// (`eth_getCode`), verifying the `PROP_AMM_NAME_V1` sentinel and byte length bounds.
///
/// Returns `None` if `runtime_code` has no valid bytecode name footer or invalid UTF-8.
pub fn decode_prop_amm_bytecode_name(runtime_code: &[u8]) -> Option<String> {
    if runtime_code.len() < PROP_AMM_BYTECODE_NAME_FOOTER_LEN {
        return None;
    }
    let footer_start = runtime_code.len() - PROP_AMM_BYTECODE_NAME_FOOTER_LEN;
    let footer = &runtime_code[footer_start..];
    if footer[2..6] != *PROP_AMM_BYTECODE_NAME_MAGIC {
        return None;
    }
    let name_len = usize::from(u16::from_be_bytes([footer[0], footer[1]]));
    if name_len > MAX_PROP_AMM_NAME_BYTES || name_len > footer_start {
        return None;
    }
    let name_bytes = &runtime_code[footer_start - name_len..footer_start];
    std::str::from_utf8(name_bytes).ok().map(str::to_owned)
}

/// Decodes a standard ABI-encoded `string` return payload (e.g. `PropAMM.name()` or
/// `PropAMMFactory.propAMMName(address)`).
pub fn decode_abi_string_return(ret: &[u8]) -> Result<String> {
    if ret.len() < 64 {
        bail!("short ABI string return ({} bytes)", ret.len());
    }
    if ret[0..24].iter().any(|&b| b != 0) {
        bail!("ABI string offset overflows u64");
    }
    let offset = u64::from_be_bytes(ret[24..32].try_into().unwrap()) as usize;
    if !offset.is_multiple_of(32) || offset.saturating_add(32) > ret.len() {
        bail!("invalid ABI string offset {offset}");
    }
    if ret[offset..offset + 24].iter().any(|&b| b != 0) {
        bail!("ABI string length overflows u64");
    }
    let len = u64::from_be_bytes(ret[offset + 24..offset + 32].try_into().unwrap()) as usize;
    let data_start = offset + 32;
    let data_end = data_start
        .checked_add(len)
        .filter(|&end| end <= ret.len())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "ABI string length {len} exceeds return buffer ({} bytes)",
                ret.len()
            )
        })?;
    String::from_utf8(ret[data_start..data_end].to_vec())
        .map_err(|e| anyhow::anyhow!("invalid UTF-8 in ABI string return: {e}"))
}

/// ABI-encode `PropAMM.executeTaker(address[],bytes)`.
pub fn encode_execute_taker_call(tokens_touched: &[[u8; 20]], taker_calldata: &[u8]) -> Vec<u8> {
    let sel = *SEL_EXECUTE_TAKER;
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
    let sel = *SEL_EXECUTE_TAKER_WITH_PRICES;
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

/// Exact 4-byte selector for `MooseAggregator.swapDirect(Trade,bytes)` (`0x6bfef1b7`).
#[inline]
pub fn moose_swap_direct_selector() -> [u8; 4] {
    *SEL_MOOSE_SWAP_DIRECT
}

/// Exact 4-byte selector for `PropAMMMooseTaker.executeMoosePlan(...)` (`0x80d48052`).
#[inline]
pub fn execute_moose_plan_selector() -> [u8; 4] {
    *SEL_EXECUTE_MOOSE_PLAN
}

/// Exact 256-bit unsigned big-endian integer parser accepting decimal or `0x`-prefixed hex strings.
pub fn parse_uint256_be(s: &str) -> Result<[u8; 32]> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        bail!("empty uint256 string");
    }
    if let Some(hex_part) = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
    {
        if hex_part.is_empty() || hex_part.len() > 64 {
            bail!("invalid uint256 hex length: {}", hex_part.len());
        }
        let mut padded = [b'0'; 64];
        padded[64 - hex_part.len()..].copy_from_slice(hex_part.as_bytes());
        let mut out = [0u8; 32];
        hex::decode_to_slice(padded, &mut out)
            .map_err(|e| anyhow::anyhow!("invalid uint256 hex: {e}"))?;
        return Ok(out);
    }
    let mut limbs = [0u64; 4]; // little-endian 64-bit limbs
    for &b in trimmed.as_bytes() {
        if !b.is_ascii_digit() {
            bail!("invalid uint256 decimal character in {trimmed:?}");
        }
        let mut carry = u128::from(b - b'0');
        for limb in &mut limbs {
            let v = u128::from(*limb) * 10 + carry;
            *limb = v as u64;
            carry = v >> 64;
        }
        if carry != 0 {
            bail!("uint256 decimal overflow: {trimmed}");
        }
    }
    let mut out = [0u8; 32];
    out[0..8].copy_from_slice(&limbs[3].to_be_bytes());
    out[8..16].copy_from_slice(&limbs[2].to_be_bytes());
    out[16..24].copy_from_slice(&limbs[1].to_be_bytes());
    out[24..32].copy_from_slice(&limbs[0].to_be_bytes());
    Ok(out)
}

/// Exact 256-bit signed two's-complement big-endian integer parser accepting signed decimal strings
/// in `[-2^255, 2^255 - 1]` (or nonnegative `0x`-prefixed hex strings `<= 2^255 - 1`).
pub fn parse_int256_be(s: &str) -> Result<[u8; 32]> {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        bail!("empty int256 string");
    }
    if let Some(neg_mag) = trimmed.strip_prefix('-') {
        let mag = parse_uint256_be(neg_mag)?;
        if mag == [0u8; 32] {
            return Ok([0u8; 32]);
        }
        if (mag[0] & 0x80) != 0 && (mag[0] != 0x80 || mag[1..].iter().any(|&b| b != 0)) {
            bail!("int256 negative overflow: {trimmed}");
        }
        let mut out = [0u8; 32];
        let mut carry = 1u16;
        for i in (0..32).rev() {
            let sum = u16::from(!mag[i]) + carry;
            out[i] = sum as u8;
            carry = sum >> 8;
        }
        return Ok(out);
    }
    let pos_mag = trimmed.strip_prefix('+').unwrap_or(trimmed);
    let mag = parse_uint256_be(pos_mag)?;
    if (mag[0] & 0x80) != 0 {
        bail!("int256 positive overflow: {trimmed}");
    }
    Ok(mag)
}

/// Converts a big-endian 256-bit unsigned ABI word to `u128` (or `None` if `> u128::MAX`).
#[inline]
pub fn uint256_be_to_u128(word: &[u8; 32]) -> Option<u128> {
    if word[..16].iter().any(|&b| b != 0) {
        return None;
    }
    let mut lo = [0u8; 16];
    lo.copy_from_slice(&word[16..32]);
    Some(u128::from_be_bytes(lo))
}

/// Exact 256-bit ABI representation of Moose's `SwapMath.Curve`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MooseAbiCurve {
    pub input_scale_be: [u8; 32],
    pub output_scale_be: [u8; 32],
    pub r0_wad_be: [u8; 32],
    pub r1_wad_be: [u8; 32],
    pub r2_wad_be: [u8; 32],
    pub max_input_be: [u8; 32],
}

/// Exact ABI representation of Moose's `AdaptiveSwapEngine.Pool`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MooseAbiPool {
    pub dex: [u8; 20],
    pub pool: [u8; 20],
    pub input_target: [u8; 20],
    pub code_hash: [u8; 32],
    pub data: Vec<u8>,
    pub curve: MooseAbiCurve,
}

/// Exact ABI representation of Moose's `AdaptiveSwapEngine.Hop`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MooseAbiHop {
    pub token_in: [u8; 20],
    pub token_out: [u8; 20],
    pub pools: Vec<MooseAbiPool>,
}

/// Exact ABI representation of Moose's `AdaptiveSwapEngine.Route`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MooseAbiRoute {
    pub hops: Vec<MooseAbiHop>,
    pub curve: MooseAbiCurve,
}

#[inline]
fn push_abi_addr(out: &mut Vec<u8>, addr: &[u8; 20]) {
    out.extend_from_slice(&[0u8; 12]);
    out.extend_from_slice(addr);
}

#[inline]
fn push_abi_curve(out: &mut Vec<u8>, c: &MooseAbiCurve) {
    out.extend_from_slice(&c.input_scale_be);
    out.extend_from_slice(&c.output_scale_be);
    out.extend_from_slice(&c.r0_wad_be);
    out.extend_from_slice(&c.r1_wad_be);
    out.extend_from_slice(&c.r2_wad_be);
    out.extend_from_slice(&c.max_input_be);
}

fn encode_moose_pool(pool: &MooseAbiPool) -> Vec<u8> {
    let padded_data = pool.data.len().div_ceil(32) * 32;
    // Head = 11 words (dex, pool, inputTarget, codeHash, offset(data)=352, curve[6 words])
    let mut out = Vec::with_capacity(12 * 32 + padded_data);
    push_abi_addr(&mut out, &pool.dex);
    push_abi_addr(&mut out, &pool.pool);
    push_abi_addr(&mut out, &pool.input_target);
    out.extend_from_slice(&pool.code_hash);
    out.extend_from_slice(&Word::from_u64(11 * 32).0);
    push_abi_curve(&mut out, &pool.curve);
    out.extend_from_slice(&Word::from_u64(pool.data.len() as u64).0);
    out.extend_from_slice(&pool.data);
    out.resize(out.len() + padded_data - pool.data.len(), 0);
    out
}

fn encode_moose_hop(hop: &MooseAbiHop) -> Vec<u8> {
    let enc_pools: Vec<Vec<u8>> = hop.pools.iter().map(encode_moose_pool).collect();
    let pools_head_bytes = enc_pools.len() * 32;
    let pools_body_bytes: usize = enc_pools.iter().map(Vec::len).sum();
    // Head = 3 words (tokenIn, tokenOut, offset(pools)=96)
    let mut out = Vec::with_capacity(4 * 32 + pools_head_bytes + pools_body_bytes);
    push_abi_addr(&mut out, &hop.token_in);
    push_abi_addr(&mut out, &hop.token_out);
    out.extend_from_slice(&Word::from_u64(3 * 32).0);
    out.extend_from_slice(&Word::from_u64(enc_pools.len() as u64).0);
    let mut rel_offset = pools_head_bytes as u64;
    for ep in &enc_pools {
        out.extend_from_slice(&Word::from_u64(rel_offset).0);
        rel_offset += ep.len() as u64;
    }
    for ep in &enc_pools {
        out.extend_from_slice(ep);
    }
    out
}

fn encode_moose_route(route: &MooseAbiRoute) -> Vec<u8> {
    let enc_hops: Vec<Vec<u8>> = route.hops.iter().map(encode_moose_hop).collect();
    let hops_head_bytes = enc_hops.len() * 32;
    let hops_body_bytes: usize = enc_hops.iter().map(Vec::len).sum();
    // Head = 7 words (offset(hops)=224, curve[6 words])
    let mut out = Vec::with_capacity(8 * 32 + hops_head_bytes + hops_body_bytes);
    out.extend_from_slice(&Word::from_u64(7 * 32).0);
    push_abi_curve(&mut out, &route.curve);
    out.extend_from_slice(&Word::from_u64(enc_hops.len() as u64).0);
    let mut rel_offset = hops_head_bytes as u64;
    for eh in &enc_hops {
        out.extend_from_slice(&Word::from_u64(rel_offset).0);
        rel_offset += eh.len() as u64;
    }
    for eh in &enc_hops {
        out.extend_from_slice(eh);
    }
    out
}

/// Encodes the canonical ABI tail of `AdaptiveSwapEngine.Route[]` (starting from the length word).
///
/// Pre-encoding this once per `materialId` off Core's thread lets both `routesHash` verification
/// (`keccak256_abi_dynamic_tail(&tail)`) and `MooseAggregator.swapDirect` assembly execute with a
/// single flat `memcpy` and zero nested route encoding on the hot path.
pub fn encode_moose_routes_abi_tail(routes: &[MooseAbiRoute]) -> Vec<u8> {
    let enc_routes: Vec<Vec<u8>> = routes.iter().map(encode_moose_route).collect();
    let head_bytes = enc_routes.len() * 32;
    let body_bytes: usize = enc_routes.iter().map(Vec::len).sum();
    let mut out = Vec::with_capacity(32 + head_bytes + body_bytes);
    out.extend_from_slice(&Word::from_u64(enc_routes.len() as u64).0);
    let mut rel_offset = head_bytes as u64;
    for er in &enc_routes {
        out.extend_from_slice(&Word::from_u64(rel_offset).0);
        rel_offset += er.len() as u64;
    }
    for er in &enc_routes {
        out.extend_from_slice(er);
    }
    out
}

/// Encodes the canonical ABI tail of `address[]` (`Trade.xStocks`, starting from the length word).
pub fn encode_moose_xstocks_abi_tail(xstocks: &[[u8; 20]]) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + xstocks.len() * 32);
    out.extend_from_slice(&Word::from_u64(xstocks.len() as u64).0);
    for addr in xstocks {
        push_abi_addr(&mut out, addr);
    }
    out
}

/// Computes `keccak256(bytes)` into a fixed 32-byte array.
#[inline]
pub fn keccak256(bytes: &[u8]) -> [u8; 32] {
    let digest = Keccak256::digest(bytes);
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Computes `keccak256(abi.encode(dynamicArray))` directly from its pre-encoded ABI tail by
/// prepending the canonical single-argument 32-byte head offset (`0x20`).
pub fn keccak256_abi_dynamic_tail(tail: &[u8]) -> [u8; 32] {
    let mut head = [0u8; 32];
    head[31] = 32;
    let mut hasher = Keccak256::new();
    hasher.update(head);
    hasher.update(tail);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Computes Moose `DirectSwapPolicy.planHash(aggregator, plan)` verbatim from canonical commitments.
#[allow(clippy::too_many_arguments)]
pub fn compute_moose_direct_plan_hash(
    chain_id: u64,
    aggregator: [u8; 20],
    token_in: [u8; 20],
    token_out: [u8; 20],
    max_input_be: &[u8; 32],
    quote_id: &[u8; 32],
    deadline: u64,
    block_number: u64,
    block_hash: &[u8; 32],
    routes_hash: &[u8; 32],
    xstocks_hash: &[u8; 32],
) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(*MOOSE_DIRECT_PLAN_TYPEHASH);
    hasher.update(Word::from_u64(chain_id).0);
    hasher.update([0u8; 12]);
    hasher.update(aggregator);
    hasher.update([0u8; 12]);
    hasher.update(token_in);
    hasher.update([0u8; 12]);
    hasher.update(token_out);
    hasher.update(max_input_be);
    hasher.update(quote_id);
    hasher.update(Word::from_u64(deadline).0);
    hasher.update(Word::from_u64(block_number).0);
    hasher.update(block_hash);
    hasher.update(routes_hash);
    hasher.update(xstocks_hash);
    let digest = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&digest);
    out
}

/// Recovers the EIP-191 signer address from a 97-byte Moose `DirectPlan` signature
/// (`uint256(maxInput) || bytes65(r, s, v)`) over `plan_hash`, enforcing OpenZeppelin low-`s`
/// malleability checks identically to `DirectSwapPolicy.authorizeTrade`.
pub fn recover_moose_direct_plan_signer(
    plan_hash: &[u8; 32],
    plan_sig_97: &[u8; 97],
) -> Result<[u8; 20]> {
    use secp256k1::ecdsa::{RecoverableSignature, RecoveryId};
    use secp256k1::{Message, SECP256K1};

    // secp256k1n / 2 (OpenZeppelin ECDSA low-s ceiling)
    const HALF_N: [u8; 32] = [
        0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
        0xFF, 0x5D, 0x57, 0x6E, 0x73, 0x57, 0xA4, 0x50, 0x1D, 0xDF, 0xE9, 0x2F, 0x46, 0x68, 0x1B,
        0x20, 0xA0,
    ];
    let compact = &plan_sig_97[32..96];
    let s_bytes = &compact[32..64];
    if s_bytes == [0u8; 32] || s_bytes > HALF_N.as_slice() {
        bail!("invalid ECDSA signature s value");
    }
    let rec_id = match plan_sig_97[96] {
        27 | 0 => RecoveryId::Zero,
        28 | 1 => RecoveryId::One,
        v => bail!("invalid ECDSA signature recovery id v={v}"),
    };
    let rec_sig = RecoverableSignature::from_compact(compact, rec_id)
        .map_err(|e| anyhow::anyhow!("invalid compact signature: {e}"))?;

    let mut eth_hasher = Keccak256::new();
    eth_hasher.update(b"\x19Ethereum Signed Message:\n32");
    eth_hasher.update(plan_hash);
    let eth_digest: [u8; 32] = eth_hasher.finalize().into();

    let msg = Message::from_digest(eth_digest);
    let pubkey = SECP256K1
        .recover_ecdsa(msg, &rec_sig)
        .map_err(|e| anyhow::anyhow!("ECDSA recovery failed: {e}"))?
        .serialize_uncompressed();
    let addr_digest = Keccak256::digest(&pubkey[1..]);
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&addr_digest[12..32]);
    Ok(addr)
}

/// Encodes canonical `MooseAggregator.swapDirect(Trade, bytes)` calldata directly from pre-encoded
/// `routes_abi_tail` and `xstocks_abi_tail` buffers with a 97-byte `DirectPlan` signature (single
/// allocation + flat copies; zero nested route encoding on the hot thread).
#[allow(clippy::too_many_arguments)]
pub fn encode_moose_swap_direct_from_preencoded(
    token_in: [u8; 20],
    token_out: [u8; 20],
    amount_in_raw: u128,
    min_amount_out_raw: u128,
    quote_id: &[u8; 32],
    deadline: u64,
    block_number: u64,
    block_hash: &[u8; 32],
    execution_gas: u32,
    routes_abi_tail: &[u8],
    xstocks_abi_tail: &[u8],
    plan_sig_97: &[u8; 97],
) -> Vec<u8> {
    const TRADE_HEAD_BYTES: usize = 11 * 32;
    const SIG_ENCODED_BYTES: usize = 5 * 32; // length word (97) + 128 padded bytes
    let trade_bytes_len = TRADE_HEAD_BYTES + routes_abi_tail.len() + xstocks_abi_tail.len();
    let mut out = Vec::with_capacity(4 + 64 + trade_bytes_len + SIG_ENCODED_BYTES);
    out.extend_from_slice(&*SEL_MOOSE_SWAP_DIRECT);
    out.extend_from_slice(&Word::from_u64(64).0); // offset(trade)
    out.extend_from_slice(&Word::from_u64((64 + trade_bytes_len) as u64).0); // offset(signature)

    // Trade head (11 words)
    push_abi_addr(&mut out, &token_in);
    push_abi_addr(&mut out, &token_out);
    out.extend_from_slice(&Word::from_u128(amount_in_raw).0);
    out.extend_from_slice(&Word::from_u128(min_amount_out_raw).0);
    out.extend_from_slice(quote_id);
    out.extend_from_slice(&Word::from_u64(deadline).0);
    out.extend_from_slice(&Word::from_u64(block_number).0);
    out.extend_from_slice(block_hash);
    out.extend_from_slice(&Word::from_u64(u64::from(execution_gas)).0);
    out.extend_from_slice(&Word::from_u64(TRADE_HEAD_BYTES as u64).0); // offset(routes)
    out.extend_from_slice(&Word::from_u64((TRADE_HEAD_BYTES + routes_abi_tail.len()) as u64).0); // offset(xStocks)

    // Trade tail (pre-encoded static bytes)
    out.extend_from_slice(routes_abi_tail);
    out.extend_from_slice(xstocks_abi_tail);

    // 97-byte PlanSignature
    out.extend_from_slice(&Word::from_u64(97).0);
    out.extend_from_slice(plan_sig_97);
    out.extend_from_slice(&[0u8; 31]);
    out
}

/// ABI-encodes `PropAMMMooseTaker.executeMoosePlan(DirectPlan,bytes,uint256,uint32,uint256,uint256)`
/// directly from pre-encoded `routes_abi_tail` and `xstocks_abi_tail` buffers.
#[allow(clippy::too_many_arguments)]
pub fn encode_moose_taker_plan_calldata_from_preencoded(
    token_in: [u8; 20],
    token_out: [u8; 20],
    max_input_be: &[u8; 32],
    quote_id: &[u8; 32],
    deadline: u64,
    block_number: u64,
    block_hash: &[u8; 32],
    routes_abi_tail: &[u8],
    xstocks_abi_tail: &[u8],
    plan_sig_97: &[u8; 97],
    amount_in_raw: u128,
    execution_gas: u32,
    extra_spread_units: u64,
    min_amount_out_floor: u128,
) -> Vec<u8> {
    const ARGS_HEAD_BYTES: usize = 6 * 32;
    const PLAN_HEAD_BYTES: usize = 9 * 32;
    const SIG_ENCODED_BYTES: usize = 5 * 32;
    let plan_bytes_len = PLAN_HEAD_BYTES + routes_abi_tail.len() + xstocks_abi_tail.len();
    let mut out = Vec::with_capacity(4 + ARGS_HEAD_BYTES + plan_bytes_len + SIG_ENCODED_BYTES);
    out.extend_from_slice(&*SEL_EXECUTE_MOOSE_PLAN);
    out.extend_from_slice(&Word::from_u64(ARGS_HEAD_BYTES as u64).0); // offset(plan)
    out.extend_from_slice(&Word::from_u64((ARGS_HEAD_BYTES + plan_bytes_len) as u64).0); // offset(planSignature)
    out.extend_from_slice(&Word::from_u128(amount_in_raw).0);
    out.extend_from_slice(&Word::from_u64(u64::from(execution_gas)).0);
    out.extend_from_slice(&Word::from_u64(extra_spread_units).0);
    out.extend_from_slice(&Word::from_u128(min_amount_out_floor).0);

    // DirectPlan head (9 words)
    push_abi_addr(&mut out, &token_in);
    push_abi_addr(&mut out, &token_out);
    out.extend_from_slice(max_input_be);
    out.extend_from_slice(quote_id);
    out.extend_from_slice(&Word::from_u64(deadline).0);
    out.extend_from_slice(&Word::from_u64(block_number).0);
    out.extend_from_slice(block_hash);
    out.extend_from_slice(&Word::from_u64(PLAN_HEAD_BYTES as u64).0); // offset(routes)
    out.extend_from_slice(&Word::from_u64((PLAN_HEAD_BYTES + routes_abi_tail.len()) as u64).0); // offset(xStocks)

    // DirectPlan tail
    out.extend_from_slice(routes_abi_tail);
    out.extend_from_slice(xstocks_abi_tail);

    // 97-byte PlanSignature
    out.extend_from_slice(&Word::from_u64(97).0);
    out.extend_from_slice(plan_sig_97);
    out.extend_from_slice(&[0u8; 31]);
    out
}

/// ABI-encode `PropAMMMooseTaker.executeMooseSwapCalldata(bytes,uint256,uint256)`.
pub fn encode_moose_taker_swap_calldata(
    moose_swap_direct_data: &[u8],
    extra_spread_units: u64,
    min_amount_out_floor: u128,
) -> Vec<u8> {
    let sel = *SEL_EXECUTE_MOOSE_SWAP;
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

/// Updates `extra_spread_units` and `min_amount_out_floor` in an already ABI-encoded
/// `PropAMMMooseTaker.executeMooseSwapCalldata(bytes,uint256,uint256)` payload while keeping the
/// signed inner Moose `swapDirect` bytes completely untouched.
pub fn patch_moose_taker_swap_calldata(
    calldata: &[u8],
    extra_spread_units: u64,
    min_amount_out_floor: u128,
) -> Vec<u8> {
    let mut out = calldata.to_vec();
    if out.len() >= 132 && out[..4] == *SEL_EXECUTE_MOOSE_SWAP {
        out[36..68].copy_from_slice(&Word::from_u64(extra_spread_units).0);
        out[68..100].copy_from_slice(&Word::from_u128(min_amount_out_floor).0);
    }
    out
}

/// Updates both `minAmountOutFloor` and the inner `MooseAggregator.swapDirect(Trade, bytes)`
/// `Trade.minAmountOut` word **in place** (zero allocations) inside calldata produced by
/// [`encode_moose_taker_swap_calldata`] wrapping [`encode_moose_swap_direct_from_preencoded`].
///
/// Returns `true` when the expected canonical ABI layout was verified and patched.
#[inline]
pub fn patch_moose_taker_swap_min_out_in_place(calldata: &mut [u8], min_amount_out: u128) -> bool {
    const INNER_START: usize = 132;
    const TRADE_MIN_OUT_START: usize = INNER_START + 164; // 4 (sel) + 64 (trade off) + 96 (word 3)
    if calldata.len() < TRADE_MIN_OUT_START + 32
        || calldata[..4] != *SEL_EXECUTE_MOOSE_SWAP
        || calldata[4..36] != Word::from_u64(96).0
        || calldata[INNER_START..INNER_START + 4] != *SEL_MOOSE_SWAP_DIRECT
        || calldata[INNER_START + 4..INNER_START + 36] != Word::from_u64(64).0
    {
        return false;
    }
    let word = Word::from_u128(min_amount_out).0;
    calldata[68..100].copy_from_slice(&word);
    calldata[TRADE_MIN_OUT_START..TRADE_MIN_OUT_START + 32].copy_from_slice(&word);
    true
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
    let sel = *SEL_ESTIMATE_IDEAL_VOLUME;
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
    let sel = *SEL_GET_POOL_DATA;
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
    out.extend_from_slice(&*SEL_SHADOW_SIMULATE_SWAP);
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

/// ABI-encode FastLane AuctionHandler `flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)`
/// using standard defaults (`executeOnLoss = true`, `payBidOnFail = false`).
pub fn encode_fastlane_flash_bid(
    bid_wei: u128,
    target_block_number: u64,
    prop_amm: [u8; 20],
    searcher_calldata: &[u8],
) -> Vec<u8> {
    encode_fastlane_flash_bid_with_flags(
        bid_wei,
        target_block_number,
        prop_amm,
        searcher_calldata,
        true,
        false,
    )
}

/// ABI-encode FastLane AuctionHandler `flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)`
/// with explicit `execute_on_loss` and `pay_bid_on_fail` flags.
pub fn encode_fastlane_flash_bid_with_flags(
    bid_wei: u128,
    target_block_number: u64,
    prop_amm: [u8; 20],
    searcher_calldata: &[u8],
    execute_on_loss: bool,
    pay_bid_on_fail: bool,
) -> Vec<u8> {
    let sel = *SEL_FLASH_EXECUTION_BID;
    let padded_payload = searcher_calldata.len().div_ceil(32) * 32;
    // Head: 7 words. Tail 1 (txHashes): len(1) + 1 zero hash = 2 words. Tail 2 (searcherCallData): len + payload.
    let mut out = Vec::with_capacity(4 + 10 * 32 + padded_payload);
    out.extend_from_slice(&sel);
    out.extend_from_slice(&Word::from_u128(bid_wei).0); // bidAmount
    out.extend_from_slice(&Word::from_u64(7 * 32).0); // offset(txHashes)
    out.extend_from_slice(&Word::from_u64(target_block_number).0); // targetBlockNumber
    out.extend_from_slice(&Word::from_u64(u64::from(execute_on_loss)).0);
    out.extend_from_slice(&Word::from_u64(u64::from(pay_bid_on_fail)).0);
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
    fn zero_alloc_word_bits_mul_div_and_addr_match_are_exact() {
        // Cross-limb or_bits / get_u64 / get_u128 / set_bits
        let mut w = Word::zero();
        w.or_bits(60, 128, (0x1234_5678_9abc_def0u128 << 64) | 0xfedc_ba98_7654_3210u128)
            .unwrap();
        assert_eq!(
            w.get_u128(60, 128),
            (0x1234_5678_9abc_def0u128 << 64) | 0xfedc_ba98_7654_3210u128
        );
        assert_eq!(w.get_u64(60, 64), 0xfedc_ba98_7654_3210u64);
        w.set_bits(60, 16, 0xaaaa);
        assert_eq!(w.get_u64(60, 16), 0xaaaa);
        assert_eq!(w.get_u64(76, 48), 0xfedc_ba98_7654_3210u64 >> 16);

        // Native reserve packing: 120-bit floor at bit 8, 120-bit target at bit 128
        let mut nr = Word::zero();
        let floor = 123_456_789_012_345_678_901u128;
        let target = 987_654_321_098_765_432_109u128;
        nr.or_bits(8, 120, floor).unwrap();
        nr.or_bits(128, 120, target).unwrap();
        assert_eq!(nr.get_u128(8, 120), floor);
        assert_eq!(nr.get_u128(128, 120), target);

        // Exact 256-bit mul_div_u128 / mul_div_ceil_u128 with >128-bit intermediate product!
        let a = 1_000_000_000_000_000_000_000_000_000u128; // 1e27
        let b = 1_750_000_000_000_000_000u128; // 1.75e18 -> product = 1.75e45 > u128::MAX!
        let wad = 1_000_000_000_000_000_000u128;
        assert_eq!(mul_div_u128(a, b, wad), 1_750_000_000_000_000_000_000_000_000u128);
        assert_eq!(mul_div_ceil_u128(a, b, wad), 1_750_000_000_000_000_000_000_000_000u128);
        assert_eq!(mul_div_u128(10, 1, 3), 3);
        assert_eq!(mul_div_ceil_u128(10, 1, 3), 4);
        assert_eq!(mul_div_u128(u128::MAX, u128::MAX, u128::MAX), u128::MAX);
        assert_eq!(mul_div_u128(u128::MAX, 2, 1), u128::MAX);

        // Zero-alloc address hex comparison (mixed-case EIP-55 vs raw bytes)
        let usdc = parse_address("0x754704Bc059F8C67012fEd69BC8A327a5aafb603").unwrap();
        assert!(addr_matches_hex(&usdc, "0x754704bc059f8c67012fed69bc8a327a5aafb603"));
        assert!(addr_matches_hex(&usdc, "754704Bc059F8C67012fEd69BC8A327a5aafb603"));
        assert!(!addr_matches_hex(&usdc, "0x754704bc059f8c67012fed69bc8a327a5aafb604"));
        assert!(!addr_matches_hex(&usdc, "0x1234"));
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

    #[test]
    fn encode_fastlane_flash_bid_with_flags_encodes_custom_booleans() {
        let target = [0x44; 20];
        let payload = [0xaa, 0xbb, 0xcc, 0xdd, 0xee];
        let default_enc = encode_fastlane_flash_bid(1234, 999, target, &payload);
        let f_f = encode_fastlane_flash_bid_with_flags(1234, 999, target, &payload, false, false);
        let t_f = encode_fastlane_flash_bid_with_flags(1234, 999, target, &payload, true, false);
        let f_t = encode_fastlane_flash_bid_with_flags(1234, 999, target, &payload, false, true);
        let t_t = encode_fastlane_flash_bid_with_flags(1234, 999, target, &payload, true, true);
        assert_eq!(default_enc, t_f);

        // ABI args: (uint256 bid [4..36], offset(bytes32[]) [36..68], uint256 targetBlock [68..100],
        // bool executeOnLoss [100..132], bool payBidOnFail [132..164], address target [164..196], ...).
        assert_eq!(f_f[131], 0);
        assert_eq!(f_f[163], 0);
        assert_eq!(t_f[131], 1);
        assert_eq!(t_f[163], 0);
        assert_eq!(f_t[131], 0);
        assert_eq!(f_t[163], 1);
        assert_eq!(t_t[131], 1);
        assert_eq!(t_t[163], 1);
    }

    #[test]
    fn encode_sync_multipliers_and_push_prices_matches_solidity_abi() {
        let tok_a = [0x11u8; 20];
        let tok_b = [0x22u8; 20];
        let m_a = 1_200_000_000_000_000_000u128;
        let m_b = 4_200_000_000_000_000_000u128;
        let cd = encode_sync_multipliers_call(&[(tok_a, m_a), (tok_b, m_b)]);
        assert_eq!(&cd[0..4], &function_selector("syncMultipliers(address[],uint256[])"));
        // Head: offset(tokens)=64, offset(expectedMultipliers)=160
        assert_eq!(cd[35], 64);
        assert_eq!(cd[67], 160);
        // tokens.length = 2
        assert_eq!(cd[99], 2);
        assert_eq!(&cd[112..132], &tok_a);
        assert_eq!(&cd[144..164], &tok_b);
        // expectedMultipliers.length = 2
        assert_eq!(cd[195], 2);
        assert_eq!(&cd[212..228], &m_a.to_be_bytes());
        assert_eq!(&cd[244..260], &m_b.to_be_bytes());
        assert_eq!(cd.len(), 4 + 8 * 32);

        let packed = [0xde, 0xad, 0xbe, 0xef, 0x99];
        let combined = encode_sync_multipliers_and_push_prices_call(&[(tok_a, m_a)], &packed);
        assert_eq!(
            &combined[0..4],
            &function_selector("syncMultipliersAndPushPrices(address[],uint256[],bytes)")
        );
        // Head offsets: tokens=96, expected=160, packedPrices=224
        assert_eq!(combined[35], 96);
        assert_eq!(combined[67], 160);
        assert_eq!(combined[99], 224);
        assert_eq!(combined[131], 1);
        assert_eq!(&combined[144..164], &tok_a);
        assert_eq!(combined[195], 1);
        assert_eq!(&combined[212..228], &m_a.to_be_bytes());
        assert_eq!(combined[259], 5);
        assert_eq!(&combined[260..265], &packed);
        assert_eq!(combined.len(), 4 + 9 * 32);
    }

    #[test]
    fn advance_price_sequence_epoch_invalidates_every_pending_sequence_and_rescales_price() {
        for prev in [0u16, 1, 100, 65519, 65520, 65521, 65522, 65534, 65535] {
            let jumped = advance_price_sequence_epoch(prev);
            assert_ne!(jumped, 0);
            for step in 1..16u16 {
                let pending = prev.wrapping_add(step);
                if pending != 0 {
                    assert!(
                        !sequence_advances(jumped, pending),
                        "pending seq {pending} (prev={prev}+{step}) must be rejected after jump to {jumped}"
                    );
                }
            }
            assert!(sequence_advances(jumped, next_price_sequence(jumped)));
        }

        // Verify exact proportional rescaling on 4:1 forward split and 1:10 reverse split.
        let p500 = encode_price_usd(500.0).unwrap();
        let p_fwd = rescale_packed_price_for_multiplier(
            p500,
            1_050_000_000_000_000_000,
            4_200_000_000_000_000_000,
        );
        assert!((decode_price_usd(p_fwd).unwrap() - 125.0).abs() < 1e-6);

        let p_rev = rescale_packed_price_for_multiplier(
            p500,
            1_050_000_000_000_000_000,
            105_000_000_000_000_000,
        );
        assert!((decode_price_usd(p_rev).unwrap() - 5000.0).abs() < 1e-6);
    }

    #[test]
    fn conservative_risk_rounding_rounds_spreads_and_lambda_upward() {
        assert_eq!(bps_to_u16_units(1.004).unwrap(), 100);
        assert_eq!(bps_to_u16_units_ceil(1.004).unwrap(), 101);
        assert_eq!(bps_to_u16_units_ceil(1.00).unwrap(), 100);
        // IEEE-754 representation noise (e.g. 1.10 * 100.0 == 110.00000000000001) must NOT overshoot
        // any exact 0.01 bp value, while any genuinely fractional surplus still rounds upward.
        for units in 0u16..=10_000 {
            let exact_bps = f64::from(units) / 100.0;
            assert_eq!(
                bps_to_u16_units_ceil(exact_bps).unwrap(),
                units,
                "exact {exact_bps} bps overshot"
            );
            assert_eq!(
                bps_to_u16_units_ceil(exact_bps + 1e-4).unwrap(),
                units + 1,
                "fractional {} bps failed to round up",
                exact_bps + 1e-4
            );
        }

        let input = RiskParamsInput {
            token_count: 2,
            category_count: 1,
            lambda: 0.0000011, // 1.1 scaled -> round=1, ceil=2
            max_age_blocks: 10,
            widen_per_block_bps: 0.011, // 1.1 -> round=1, ceil=2
            lending_sequence: 1,
            registry_generation: 1,
            risk_sequence: 1,
            category_offsets_micro: vec![0],
            category_spreads_bps: vec![1.001], // 100.1 -> round=100, ceil=101
            category_anchors: vec![0],
            covariance_matrix: vec![vec![0.000001, 0.0], vec![0.0, 0.000001]],
            token_bid_spreads_bps: vec![2.001, 0.0],
            token_ask_spreads_bps: vec![0.0, 3.001],
            token_volume_rates_bps: vec![0.0, 0.0],
            pair_spreads_bps: vec![4.001],
        };
        let rounded = pack_risk_params_payload_with_rounding(&input, false).unwrap();
        let ceiled = pack_risk_params_payload_with_rounding(&input, true).unwrap();
        assert_eq!(rounded, pack_risk_params_payload(&input).unwrap());
        assert_ne!(rounded, ceiled);

        let read_bits = |buf: &[u8], word: usize, bit_offset: usize, bits: usize| -> u128 {
            let mut w = [0u8; 32];
            w.copy_from_slice(&buf[word * 32..(word + 1) * 32]);
            let shift = bit_offset;
            let mask = (1u128 << bits) - 1;
            let low = u128::from_be_bytes(w[16..32].try_into().unwrap());
            (low >> shift) & mask
        };
        assert_eq!(read_bits(&rounded, 0, 24, 32), 1);
        assert_eq!(read_bits(&ceiled, 0, 24, 32), 2);
        assert_eq!(read_bits(&rounded, 0, 64, 16), 1);
        assert_eq!(read_bits(&ceiled, 0, 64, 16), 2);
        assert_eq!(read_bits(&rounded, 1, 64, 16), 100);
        assert_eq!(read_bits(&ceiled, 1, 64, 16), 101);
        assert_eq!(read_bits(&rounded, 3, 0, 16), 200);
        assert_eq!(read_bits(&ceiled, 3, 0, 16), 201);
        assert_eq!(read_bits(&rounded, 3, 64, 16), 300);
        assert_eq!(read_bits(&ceiled, 3, 64, 16), 301);
        assert_eq!(read_bits(&rounded, 4, 0, 16), 400);
        assert_eq!(read_bits(&ceiled, 4, 0, 16), 401);
    }

    #[test]
    fn decode_control_word_disable_sequence_wraparound_and_packing() {
        let mut ctrl_w = Word::zero();
        ctrl_w.set_bits(0, 8, u64::from(LAYOUT_VERSION));
        ctrl_w.set_bits(8, 6, 3);
        ctrl_w.set_bits(14, 6, 2);
        ctrl_w.set_bits(20, 16, 42);
        ctrl_w.set_bits(36, 32, 123_456);
        ctrl_w.set_bits(68, 64, 0x3f);
        ctrl_w.set_bits(132, 1, 1); // paused
        ctrl_w.set_bits(133, 1, 1); // enabled

        let decoded = decode_control_word(ctrl_w).unwrap();
        assert_eq!(decoded.layout_version, LAYOUT_VERSION);
        assert_eq!(decoded.token_count, 3);
        assert_eq!(decoded.category_count, 2);
        assert_eq!(decoded.price_sequence, 42);
        assert_eq!(decoded.posted_block, 123_456);
        assert_eq!(decoded.sides_mask, 0x3f);
        assert!(decoded.paused);
        assert!(decoded.enabled);
        assert!(!is_maker_disabled_through(&decoded, 0));

        // Wrong layout version rejected fail-closed.
        let mut bad_w = ctrl_w;
        bad_w.set_bits(0, 8, 8);
        assert!(decode_control_word(bad_w).is_err());

        // Circular sequence ordering & wrap-around across 65535 -> 1 (skipping reserved 0).
        assert!(sequence_at_or_beyond(0, 0));
        assert!(!sequence_at_or_beyond(0, 1));
        assert!(sequence_at_or_beyond(1, u16::MAX));
        assert!(!sequence_at_or_beyond(u16::MAX, 1));

        let mut off_ctrl = decoded;
        off_ctrl.enabled = false;
        off_ctrl.price_sequence = 1;
        assert!(is_maker_disabled_through(&off_ctrl, u16::MAX));
        assert!(!is_maker_disabled_through(&off_ctrl, 2));

        // next_disable_price_sequence ALWAYS satisfies sequence_advances(cur, next).
        for &(cur, issued) in &[
            (0u16, 0u16),
            (0, 100),
            (10, 10),
            (10, 15),
            (10, 40),
            (65521, 65535), // cur + 15 == 0 -> must clamp to u16::MAX (65535)
            (65522, 50),    // cur + 15 wraps to 1
            (u16::MAX, u16::MAX),
            (u16::MAX, 1),
        ] {
            let next = next_disable_price_sequence(cur, issued);
            assert_ne!(next, 0, "disable sequence must never be reserved 0");
            assert!(
                sequence_advances(cur, next),
                "next_disable_price_sequence({cur}, {issued}) = {next} failed sequence_advances"
            );
        }

        // pack_disable_prices_payload clears enabled=false & sides=0 and substitutes valid $1.00
        // placeholder for missing/zero slots while preserving valid fallback prices.
        let p0 = encode_price_usd(25.5).unwrap();
        let packed = pack_disable_prices_payload(43, 7, 123_472, 3, &[p0, 0]).unwrap();
        let mut hdr = [0u8; 32];
        hdr.copy_from_slice(&packed[..32]);
        let hw = Word(hdr);
        assert_eq!(hw.get_u64(0, 16), 43);
        assert_eq!(hw.get_u64(16, 1), 0, "enabled bit must be 0");
        assert_eq!(hw.get_u64(17, 64), 0, "sides mask must be 0");
        assert_eq!(hw.get_u64(81, 8), 3);
        assert_eq!(hw.get_u64(97, 32), 7);
        assert_eq!(hw.get_u64(129, 32), 123_472);
        let mut pw = [0u8; 32];
        pw.copy_from_slice(&packed[32..64]);
        let pword = Word(pw);
        assert_eq!(pword.get_u64(0, 64), p0);
        assert_eq!(pword.get_u64(64, 64), encode_price_usd(1.0).unwrap());
        assert_eq!(pword.get_u64(128, 64), encode_price_usd(1.0).unwrap());
    }

    #[test]
    fn encode_psd_covariance_rejects_non_psd_3x3_passing_pairwise_checks() {
        // Every 2x2 principal minor is (1e-5)^2 - (8e-6)^2 > 0 (passes pairwise Cauchy-Schwarz
        // and fits cleanly inside COVARIANCE_SCALE = 1e9 -> 10_000 / 8_000 ticks), yet the 3x3
        // determinant is negative (indefinite!). Must be rejected specifically by LDL^T PSD check.
        let indefinite = vec![
            vec![1e-5, 8e-6, 8e-6],
            vec![8e-6, 1e-5, -8e-6],
            vec![8e-6, -8e-6, 1e-5],
        ];
        let err = encode_psd_covariance(&indefinite)
            .expect_err("3x3 non-PSD matrix passing pairwise Cauchy-Schwarz must be rejected");
        assert!(
            err.to_string().contains("positive semi-definite"),
            "expected PSD rejection error, got: {err}"
        );

        // Extending the indefinite 3x3 matrix with an independent zero-variance 4th category
        // (e.g. a stablecoin category) must STILL be rejected instead of exiting early on max_diag == 0!
        let indefinite_with_zero_cat = vec![
            vec![1e-5, 8e-6, 8e-6, 0.0],
            vec![8e-6, 1e-5, -8e-6, 0.0],
            vec![8e-6, -8e-6, 1e-5, 0.0],
            vec![0.0, 0.0, 0.0, 0.0],
        ];
        let err4 = encode_psd_covariance(&indefinite_with_zero_cat)
            .expect_err("indefinite 3x3 + zero-variance 4th category must be rejected");
        assert!(
            err4.to_string().contains("positive semi-definite"),
            "expected PSD rejection error, got: {err4}"
        );

        // Positive semi-definite rank-deficient 3x3 matrix (eigenvalues 2e-5, 1e-5, 0) must pass.
        let psd_rank2 = vec![
            vec![1e-5, 1e-5, 0.0],
            vec![1e-5, 1e-5, 0.0],
            vec![0.0, 0.0, 1e-5],
        ];
        assert!(encode_psd_covariance(&psd_rank2).is_ok());

        // Genuine strictly positive-definite 3x3 covariance matrix must pass.
        let pd = vec![
            vec![1e-5, 5e-6, 2.5e-6],
            vec![5e-6, 1e-5, 5e-6],
            vec![2.5e-6, 5e-6, 1e-5],
        ];
        assert!(encode_psd_covariance(&pd).is_ok());
    }

    #[test]
    fn parses_exact_256bit_uint_and_signed_int_words() {
        // 67-bit unsigned decimal (exceeds f64 53-bit mantissa)
        let w = parse_uint256_be("123593537699060843312").unwrap();
        assert_eq!(uint256_be_to_u128(&w), Some(123_593_537_699_060_843_312u128));

        // 2^256 - 1
        let max_u256 =
            parse_uint256_be("115792089237316195423570985008687907853269984665640564039457584007913129639935")
                .unwrap();
        assert_eq!(max_u256, [0xffu8; 32]);
        assert_eq!(uint256_be_to_u128(&max_u256), None);
        assert!(parse_uint256_be(
            "115792089237316195423570985008687907853269984665640564039457584007913129639936"
        )
        .is_err());

        // Signed int256 values: 0, -0, -1, negative r1Wad, int256::MIN, int256::MAX
        assert_eq!(parse_int256_be("0").unwrap(), [0u8; 32]);
        assert_eq!(parse_int256_be("-0").unwrap(), [0u8; 32]);
        assert_eq!(parse_int256_be("-1").unwrap(), [0xffu8; 32]);
        let neg_r1 = parse_int256_be("-14419659196258").unwrap();
        assert_eq!(neg_r1[..16], [0xffu8; 16]);
        let neg_lo = i128::from_be_bytes(neg_r1[16..32].try_into().unwrap());
        assert_eq!(neg_lo, -14_419_659_196_258i128);

        let min_i256 =
            parse_int256_be("-57896044618658097711785492504343953926634992332820282019728792003956564819968")
                .unwrap();
        let mut expected_min = [0u8; 32];
        expected_min[0] = 0x80;
        assert_eq!(min_i256, expected_min);
        assert!(parse_int256_be(
            "-57896044618658097711785492504343953926634992332820282019728792003956564819969"
        )
        .is_err());
        assert!(parse_int256_be(
            "57896044618658097711785492504343953926634992332820282019728792003956564819968"
        )
        .is_err());
    }

    #[test]
    fn moose_direct_plan_selectors_abi_and_signer_recovery_match_solidity() {
        use secp256k1::{Message, SECP256K1, SecretKey};

        assert_eq!(hex::encode(moose_swap_direct_selector()), "6bfef1b7");
        assert_eq!(hex::encode(execute_moose_plan_selector()), "80d48052");

        let usdc = [0x75u8; 20];
        let wmon = [0x3bu8; 20];
        let agg = [0xd1u8; 20];
        let curve = MooseAbiCurve {
            input_scale_be: parse_uint256_be("1000000").unwrap(),
            output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
            r0_wad_be: parse_int256_be("123568965587029467249").unwrap(),
            r1_wad_be: parse_int256_be("-14419659196258").unwrap(),
            r2_wad_be: parse_int256_be("0").unwrap(),
            max_input_be: parse_uint256_be("5000000000").unwrap(),
        };
        let routes = vec![MooseAbiRoute {
            hops: vec![MooseAbiHop {
                token_in: usdc,
                token_out: wmon,
                pools: vec![MooseAbiPool {
                    dex: [0x11u8; 20],
                    pool: [0x22u8; 20],
                    input_target: [0x22u8; 20],
                    code_hash: [0x33u8; 32],
                    data: vec![0x01, 0x02, 0x03],
                    curve,
                }],
            }],
            curve,
        }];
        let routes_tail = encode_moose_routes_abi_tail(&routes);
        let xstocks_tail = encode_moose_xstocks_abi_tail(&[[0x44u8; 20]]);
        let routes_hash = keccak256_abi_dynamic_tail(&routes_tail);
        let xstocks_hash = keccak256_abi_dynamic_tail(&xstocks_tail);

        let max_input_be = parse_uint256_be("5000000000").unwrap();
        let quote_id = [0x55u8; 32];
        let block_hash = [0x66u8; 32];
        let plan_hash = compute_moose_direct_plan_hash(
            143,
            agg,
            usdc,
            wmon,
            &max_input_be,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            &routes_hash,
            &xstocks_hash,
        );

        // Sign EIP-191 digest with secp256k1 and verify recovery matches exact signer address.
        let mut sk_bytes = [0u8; 32];
        sk_bytes[31] = 0x51;
        sk_bytes[30] = 0x51;
        let sk = SecretKey::from_byte_array(sk_bytes).unwrap();
        let pk = secp256k1::PublicKey::from_secret_key(SECP256K1, &sk).serialize_uncompressed();
        let expected_signer: [u8; 20] = Keccak256::digest(&pk[1..])[12..32].try_into().unwrap();

        let mut eth_hasher = Keccak256::new();
        eth_hasher.update(b"\x19Ethereum Signed Message:\n32");
        eth_hasher.update(plan_hash);
        let eth_digest: [u8; 32] = eth_hasher.finalize().into();
        let (rec_id, compact) = SECP256K1
            .sign_ecdsa_recoverable(Message::from_digest(eth_digest), &sk)
            .serialize_compact();

        let mut sig97 = [0u8; 97];
        sig97[..32].copy_from_slice(&max_input_be);
        sig97[32..96].copy_from_slice(&compact);
        sig97[96] = u8::try_from(i32::from(rec_id)).unwrap() + 27;

        let recovered = recover_moose_direct_plan_signer(&plan_hash, &sig97).unwrap();
        assert_eq!(recovered, expected_signer);

        // Verify swapDirect and executeMoosePlan calldata structure & offsets.
        let swap_data = encode_moose_swap_direct_from_preencoded(
            usdc,
            wmon,
            1_000_000_000,
            120_000_000_000_000_000_000,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            1_500_000,
            &routes_tail,
            &xstocks_tail,
            &sig97,
        );
        assert_eq!(&swap_data[..4], &moose_swap_direct_selector());
        assert_eq!(&swap_data[4..36], &Word::from_u64(64).0);
        let expected_sig_offset = 64 + 11 * 32 + routes_tail.len() + xstocks_tail.len();
        assert_eq!(&swap_data[36..68], &Word::from_u64(expected_sig_offset as u64).0);
        assert_eq!(
            &swap_data[4 + expected_sig_offset..4 + expected_sig_offset + 32],
            &Word::from_u64(97).0
        );
        assert_eq!(
            &swap_data[4 + expected_sig_offset + 32..4 + expected_sig_offset + 129],
            &sig97
        );

        let plan_call = encode_moose_taker_plan_calldata_from_preencoded(
            usdc,
            wmon,
            &max_input_be,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            &routes_tail,
            &xstocks_tail,
            &sig97,
            1_000_000_000,
            1_500_000,
            50,
            120_000_000_000_000_000_000,
        );
        assert_eq!(&plan_call[..4], &execute_moose_plan_selector());
        assert_eq!(&plan_call[4..36], &Word::from_u64(6 * 32).0);
    }

    #[test]
    fn moose_direct_plan_multi_route_multi_hop_matches_solidity_abi_byte_for_byte() {
        // Exact mirror of `PropAMMMooseTakerTest::testCrossLanguageDirectPlanAbiGoldenVectors`.
        let usdc = [0x75u8; 20];
        let wmon = [0x3bu8; 20];
        let mid = [0x99u8; 20];
        let agg = [0xd1u8; 20];

        let c1 = MooseAbiCurve {
            input_scale_be: parse_uint256_be("1000000").unwrap(),
            output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
            r0_wad_be: parse_int256_be("123568965587029467249").unwrap(),
            r1_wad_be: parse_int256_be("-14419659196258").unwrap(),
            r2_wad_be: parse_int256_be("-777123").unwrap(),
            max_input_be: parse_uint256_be("5000000000").unwrap(),
        };
        let c2 = MooseAbiCurve {
            input_scale_be: parse_uint256_be("1000000").unwrap(),
            output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
            r0_wad_be: parse_int256_be("123000000000000000000").unwrap(),
            r1_wad_be: parse_int256_be("0").unwrap(),
            r2_wad_be: parse_int256_be("0").unwrap(),
            max_input_be: parse_uint256_be("2000000000").unwrap(),
        };
        let routes = vec![
            MooseAbiRoute {
                hops: vec![MooseAbiHop {
                    token_in: usdc,
                    token_out: wmon,
                    pools: vec![
                        MooseAbiPool {
                            dex: [0x11u8; 20],
                            pool: [0x22u8; 20],
                            input_target: [0x22u8; 20],
                            code_hash: [0x33u8; 32],
                            data: vec![0x01, 0x02, 0x03],
                            curve: c1,
                        },
                        MooseAbiPool {
                            dex: [0x12u8; 20],
                            pool: [0x23u8; 20],
                            input_target: [0x12u8; 20],
                            code_hash: [0x34u8; 32],
                            data: vec![],
                            curve: c2,
                        },
                    ],
                }],
                curve: c1,
            },
            MooseAbiRoute {
                hops: vec![
                    MooseAbiHop {
                        token_in: usdc,
                        token_out: mid,
                        pools: vec![MooseAbiPool {
                            dex: [0x11u8; 20],
                            pool: [0x24u8; 20],
                            input_target: [0x24u8; 20],
                            code_hash: [0x33u8; 32],
                            data: hex::decode(
                                "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf01",
                            )
                            .unwrap(),
                            curve: c2,
                        }],
                    },
                    MooseAbiHop {
                        token_in: mid,
                        token_out: wmon,
                        pools: vec![MooseAbiPool {
                            dex: [0x11u8; 20],
                            pool: [0x25u8; 20],
                            input_target: [0x25u8; 20],
                            code_hash: [0x33u8; 32],
                            data: hex::decode(
                                "0000000000000000000000000000000000000000000000000000000000000001",
                            )
                            .unwrap(),
                            curve: c2,
                        }],
                    },
                ],
                curve: c2,
            },
        ];

        let routes_tail = encode_moose_routes_abi_tail(&routes);
        let xstocks_tail = encode_moose_xstocks_abi_tail(&[[0x44u8; 20]]);
        let routes_hash = keccak256_abi_dynamic_tail(&routes_tail);
        let xstocks_hash = keccak256_abi_dynamic_tail(&xstocks_tail);
        let max_input_be = parse_uint256_be("5000000000").unwrap();
        let quote_id = [0x55u8; 32];
        let block_hash = [0x66u8; 32];
        let plan_hash = compute_moose_direct_plan_hash(
            143,
            agg,
            usdc,
            wmon,
            &max_input_be,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            &routes_hash,
            &xstocks_hash,
        );

        let signer = crate::signer::LocalSigner::from_hex(
            "0x0000000000000000000000000000000000000000000000000000000000005151",
        )
        .unwrap();
        let sig65 = signer.sign_eip191_hash(&plan_hash);
        let mut sig97 = [0u8; 97];
        sig97[..32].copy_from_slice(&max_input_be);
        sig97[32..97].copy_from_slice(&sig65);

        let swap_direct = encode_moose_swap_direct_from_preencoded(
            usdc,
            wmon,
            1_000_000_000,
            120_000_000_000_000_000_000,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            1_500_000,
            &routes_tail,
            &xstocks_tail,
            &sig97,
        );
        let exec_plan = encode_moose_taker_plan_calldata_from_preencoded(
            usdc,
            wmon,
            &max_input_be,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            &routes_tail,
            &xstocks_tail,
            &sig97,
            1_000_000_000,
            1_500_000,
            50,
            120_000_000_000_000_000_000,
        );

        // Every single digest MUST match Solc 0.8.28's `abi.encode` / `abi.encodeCall` bit-for-bit!
        assert_eq!(
            hex::encode(routes_hash),
            "18adb4a8a5cc08b2a53dd6ee49d4e0ffa6f6f830c2d8a331821bd4f51a273f01"
        );
        assert_eq!(
            hex::encode(xstocks_hash),
            "ae1676cc51f9a5039c03d4afb074895c7f9d52e2266f9b9cafe6e76ea99134ab"
        );
        assert_eq!(
            hex::encode(plan_hash),
            "b9b186bd29781bfe276aadad7ad5e8e574847ed90872c09a3034d36f725b7a64"
        );
        assert_eq!(
            hex::encode(Keccak256::digest(sig97)),
            "a028fcc7f07ba0c52625fbd4ab7758003a7e34ff0b1cb3ca43b3da6ddb4ffe02"
        );
        assert_eq!(
            hex::encode(Keccak256::digest(&swap_direct)),
            "14243be1dbfc092b84782189fa3a367809f9ec88d5dd0c5d84a0275d166546ef"
        );
        assert_eq!(
            hex::encode(Keccak256::digest(&exec_plan)),
            "fc4a8100af15254a9df0b5db664d29e22eb3c560e39de66348a1808cdfcabdae"
        );
        assert_eq!(
            recover_moose_direct_plan_signer(&plan_hash, &sig97).unwrap(),
            signer.address()
        );

        // In-place `minAmountOut` patching must match full re-encoding bit-for-bit.
        let mut patched = encode_moose_taker_swap_calldata(&swap_direct, 50, 120_000_000_000_000_000_000);
        let new_min_out = 123_456_789_012_345_678_901_234u128;
        assert!(patch_moose_taker_swap_min_out_in_place(&mut patched, new_min_out));
        let fresh_swap_direct = encode_moose_swap_direct_from_preencoded(
            usdc,
            wmon,
            1_000_000_000,
            new_min_out,
            &quote_id,
            1_750_000_020,
            100,
            &block_hash,
            1_500_000,
            &routes_tail,
            &xstocks_tail,
            &sig97,
        );
        let fresh_wrapped = encode_moose_taker_swap_calldata(&fresh_swap_direct, 50, new_min_out);
        assert_eq!(patched, fresh_wrapped);
    }

    #[test]
    fn prop_amm_bytecode_name_and_abi_string_decoders_match_solidity_layout() {
        assert_eq!(*PROP_AMM_BYTECODE_NAME_MAGIC, [0x03, 0x19, 0x2b, 0xa8]);

        let beacon = [0x42u8; 20];
        for name in [
            "X",
            "Alpha Monad PropAMM",
            "0123456789abcdef0123456789abcdef",
            "PropAMM — Mainnet #01 (MON/USDC)",
            &"A".repeat(MAX_PROP_AMM_NAME_BYTES),
        ] {
            let mut runtime = vec![0x60, 0x80, 0x60, 0x40, 0x52];
            runtime.extend_from_slice(name.as_bytes());
            runtime.extend_from_slice(&(name.len() as u16).to_be_bytes());
            runtime.extend_from_slice(&*PROP_AMM_BYTECODE_NAME_MAGIC);
            runtime.extend_from_slice(&beacon);
            assert_eq!(
                decode_prop_amm_bytecode_name(&runtime).as_deref(),
                Some(name)
            );
        }

        // Reject missing magic, truncated code, and oversized names.
        assert_eq!(decode_prop_amm_bytecode_name(&[0u8; 10]), None);
        let mut bad_magic = vec![0u8; 40];
        bad_magic[14..16].copy_from_slice(&4u16.to_be_bytes());
        assert_eq!(decode_prop_amm_bytecode_name(&bad_magic), None);

        let mut too_long = vec![0x41u8; 200];
        let mut footer = Vec::new();
        footer.extend_from_slice(&((MAX_PROP_AMM_NAME_BYTES + 1) as u16).to_be_bytes());
        footer.extend_from_slice(&*PROP_AMM_BYTECODE_NAME_MAGIC);
        footer.extend_from_slice(&beacon);
        too_long.extend_from_slice(&footer);
        assert_eq!(decode_prop_amm_bytecode_name(&too_long), None);

        // ABI string return round-trip (empty + UTF-8).
        let mut abi_empty = Vec::new();
        abi_empty.extend_from_slice(&Word::from_u64(32).0);
        abi_empty.extend_from_slice(&Word::from_u64(0).0);
        assert_eq!(decode_abi_string_return(&abi_empty).unwrap(), "");

        let sample = "Alpha Monad PropAMM";
        let mut abi = Vec::new();
        abi.extend_from_slice(&Word::from_u64(32).0);
        abi.extend_from_slice(&Word::from_u64(sample.len() as u64).0);
        abi.extend_from_slice(sample.as_bytes());
        abi.resize(64 + sample.len().div_ceil(32) * 32, 0);
        assert_eq!(decode_abi_string_return(&abi).unwrap(), sample);
    }
}
