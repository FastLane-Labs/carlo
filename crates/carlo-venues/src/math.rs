//! Exact 256-bit unsigned integer arithmetic, Q96 tick math, and ABI/topic helpers for
//! deterministic onchain venue modeling (zero external math crate dependencies).

use sha3::{Digest, Keccak256};
use std::cmp::Ordering;

pub const WAD_U128: u128 = 1_000_000_000_000_000_000;
pub const WAD_F64: f64 = 1e18;
pub const Q96_U128: u128 = 1u128 << 96;
pub const MIN_TICK: i32 = -887_272;
pub const MAX_TICK: i32 = 887_272;

/// Little-endian 256-bit unsigned integer matching EVM `uint256`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct U256(pub [u64; 4]);

impl PartialOrd for U256 {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for U256 {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        for i in (0..4).rev() {
            match self.0[i].cmp(&other.0[i]) {
                Ordering::Equal => continue,
                ord => return ord,
            }
        }
        Ordering::Equal
    }
}

impl U256 {
    pub const ZERO: Self = Self([0, 0, 0, 0]);
    pub const ONE: Self = Self([1, 0, 0, 0]);
    pub const MAX: Self = Self([u64::MAX; 4]);
    pub const Q96: Self = Self([0, 1u64 << 32, 0, 0]);

    #[inline]
    pub const fn from_u64(v: u64) -> Self {
        Self([v, 0, 0, 0])
    }

    #[inline]
    pub const fn from_u128(v: u128) -> Self {
        Self([v as u64, (v >> 64) as u64, 0, 0])
    }

    #[inline]
    pub fn from_be_bytes(bytes: &[u8; 32]) -> Self {
        let l3 = u64::from_be_bytes(bytes[0..8].try_into().unwrap());
        let l2 = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
        let l1 = u64::from_be_bytes(bytes[16..24].try_into().unwrap());
        let l0 = u64::from_be_bytes(bytes[24..32].try_into().unwrap());
        Self([l0, l1, l2, l3])
    }

    #[inline]
    pub fn from_be_slice(slice: &[u8]) -> Option<Self> {
        if slice.len() > 32 {
            return None;
        }
        let mut buf = [0u8; 32];
        buf[32 - slice.len()..].copy_from_slice(slice);
        Some(Self::from_be_bytes(&buf))
    }

    #[inline]
    pub fn to_be_bytes(self) -> [u8; 32] {
        let mut out = [0u8; 32];
        out[0..8].copy_from_slice(&self.0[3].to_be_bytes());
        out[8..16].copy_from_slice(&self.0[2].to_be_bytes());
        out[16..24].copy_from_slice(&self.0[1].to_be_bytes());
        out[24..32].copy_from_slice(&self.0[0].to_be_bytes());
        out
    }

    #[inline]
    pub const fn is_zero(self) -> bool {
        (self.0[0] | self.0[1] | self.0[2] | self.0[3]) == 0
    }

    #[inline]
    pub const fn to_u128_checked(self) -> Option<u128> {
        if self.0[2] != 0 || self.0[3] != 0 {
            None
        } else {
            Some((self.0[0] as u128) | ((self.0[1] as u128) << 64))
        }
    }

    #[inline]
    pub const fn to_u128_saturating(self) -> u128 {
        match self.to_u128_checked() {
            Some(v) => v,
            None => u128::MAX,
        }
    }

    #[inline]
    pub fn to_f64(self) -> f64 {
        const TWO_64: f64 = 18_446_744_073_709_551_616.0;
        const TWO_128: f64 = TWO_64 * TWO_64;
        const TWO_192: f64 = TWO_128 * TWO_64;
        (self.0[0] as f64)
            + (self.0[1] as f64) * TWO_64
            + (self.0[2] as f64) * TWO_128
            + (self.0[3] as f64) * TWO_192
    }

    #[inline]
    pub fn bit_len(self) -> u32 {
        for i in (0..4).rev() {
            if self.0[i] != 0 {
                return (i as u32) * 64 + (64 - self.0[i].leading_zeros());
            }
        }
        0
    }

    #[inline]
    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        let mut out = [0u64; 4];
        let mut carry = 0u128;
        for (i, limb) in out.iter_mut().enumerate() {
            let sum = (self.0[i] as u128) + (rhs.0[i] as u128) + carry;
            *limb = sum as u64;
            carry = sum >> 64;
        }
        if carry != 0 { None } else { Some(Self(out)) }
    }

    #[inline]
    pub fn saturating_add(self, rhs: Self) -> Self {
        self.checked_add(rhs).unwrap_or(Self::MAX)
    }

    #[inline]
    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        let mut out = [0u64; 4];
        let mut borrow = 0i128;
        for (i, limb) in out.iter_mut().enumerate() {
            let diff = (self.0[i] as i128) - (rhs.0[i] as i128) - borrow;
            if diff < 0 {
                *limb = (diff + (1i128 << 64)) as u64;
                borrow = 1;
            } else {
                *limb = diff as u64;
                borrow = 0;
            }
        }
        if borrow != 0 { None } else { Some(Self(out)) }
    }

    #[inline]
    pub fn saturating_sub(self, rhs: Self) -> Self {
        self.checked_sub(rhs).unwrap_or(Self::ZERO)
    }

    #[inline]
    pub fn checked_mul(self, rhs: Self) -> Option<Self> {
        let prod = mul_wide(self, rhs);
        if (prod[4] | prod[5] | prod[6] | prod[7]) != 0 {
            None
        } else {
            Some(Self([prod[0], prod[1], prod[2], prod[3]]))
        }
    }

    #[inline]
    pub fn checked_div(self, rhs: Self) -> Option<Self> {
        if rhs.is_zero() {
            return None;
        }
        let num = [self.0[0], self.0[1], self.0[2], self.0[3], 0, 0, 0, 0];
        div_rem_u512_by_u256(num, rhs).map(|(q, _)| q)
    }

    #[inline]
    pub fn shl_bits(self, bits: u32) -> Self {
        if bits >= 256 {
            return Self::ZERO;
        }
        let word_shift = (bits / 64) as usize;
        let bit_shift = bits % 64;
        let mut out = [0u64; 4];
        for (i, slot) in out.iter_mut().enumerate().skip(word_shift) {
            let src = i - word_shift;
            *slot = self.0[src] << bit_shift;
            if bit_shift > 0 && src > 0 {
                *slot |= self.0[src - 1] >> (64 - bit_shift);
            }
        }
        Self(out)
    }

    #[inline]
    pub fn shr_bits(self, bits: u32) -> Self {
        if bits >= 256 {
            return Self::ZERO;
        }
        let word_shift = (bits / 64) as usize;
        let bit_shift = bits % 64;
        let mut out = [0u64; 4];
        for (i, slot) in out.iter_mut().enumerate().take(4 - word_shift) {
            let src = i + word_shift;
            *slot = self.0[src] >> bit_shift;
            if bit_shift > 0 && src + 1 < 4 {
                *slot |= self.0[src + 1] << (64 - bit_shift);
            }
        }
        Self(out)
    }

    /// Computes `floor((self * b) / denom)` with full 512-bit intermediate precision.
    #[inline]
    pub fn mul_div(self, b: Self, denom: Self) -> Option<Self> {
        if denom.is_zero() {
            return None;
        }
        let prod = mul_wide(self, b);
        div_rem_u512_by_u256(prod, denom).map(|(q, _)| q)
    }

    /// Computes `ceil((self * b) / denom)` with full 512-bit intermediate precision.
    #[inline]
    pub fn mul_div_ceil(self, b: Self, denom: Self) -> Option<Self> {
        if denom.is_zero() {
            return None;
        }
        let prod = mul_wide(self, b);
        let (q, rem) = div_rem_u512_by_u256(prod, denom)?;
        if rem.is_zero() {
            Some(q)
        } else {
            q.checked_add(Self::ONE)
        }
    }

    /// Exact integer square root `floor(sqrt(self))`.
    pub fn isqrt(self) -> Self {
        if self <= Self::ONE {
            return self;
        }
        let bits = self.bit_len();
        let mut x = Self::ONE.shl_bits(bits.div_ceil(2));
        loop {
            let Some(q) = self.checked_div(x) else {
                return x;
            };
            let next = x.saturating_add(q).shr_bits(1);
            if next >= x {
                return x;
            }
            x = next;
        }
    }
}

/// Full 512-bit product `a * b` in little-endian 64-bit limbs.
#[inline]
pub fn mul_wide(a: U256, b: U256) -> [u64; 8] {
    let mut out = [0u64; 8];
    for i in 0..4 {
        let ai = a.0[i] as u128;
        if ai == 0 {
            continue;
        }
        let mut carry = 0u128;
        for j in 0..4 {
            let cur = (out[i + j] as u128) + ai * (b.0[j] as u128) + carry;
            out[i + j] = cur as u64;
            carry = cur >> 64;
        }
        out[i + 4] = carry as u64;
    }
    out
}

/// Checked 512-bit addition `a + b` in little-endian 64-bit limbs.
#[inline]
pub fn add_u512(a: [u64; 8], b: [u64; 8]) -> Option<[u64; 8]> {
    let mut out = [0u64; 8];
    let mut carry = 0u128;
    for i in 0..8 {
        let sum = (a[i] as u128) + (b[i] as u128) + carry;
        out[i] = sum as u64;
        carry = sum >> 64;
    }
    if carry != 0 { None } else { Some(out) }
}

/// Checked 512-bit subtraction `a - b` in little-endian 64-bit limbs.
#[inline]
pub fn sub_u512(a: [u64; 8], b: [u64; 8]) -> Option<[u64; 8]> {
    let mut out = [0u64; 8];
    let mut borrow = 0i128;
    for i in 0..8 {
        let diff = (a[i] as i128) - (b[i] as i128) - borrow;
        if diff < 0 {
            out[i] = (diff + (1i128 << 64)) as u64;
            borrow = 1;
        } else {
            out[i] = diff as u64;
            borrow = 0;
        }
    }
    if borrow != 0 { None } else { Some(out) }
}

/// Computes `ceil(num / denom)` for a 512-bit dividend and 256-bit divisor.
#[inline]
pub fn div_ceil_u512_by_u256(num: [u64; 8], denom: U256) -> Option<U256> {
    let (q, rem) = div_rem_u512_by_u256(num, denom)?;
    if rem.is_zero() {
        Some(q)
    } else {
        q.checked_add(U256::ONE)
    }
}

/// Exact integer `10^exp` as `U256` (valid for `exp <= 77`).
#[inline]
pub fn pow10_u256(exp: u8) -> Option<U256> {
    if exp > 77 {
        return None;
    }
    let mut acc = U256::ONE;
    let ten = U256::from_u64(10);
    for _ in 0..exp {
        acc = acc.checked_mul(ten)?;
    }
    Some(acc)
}

/// Divides a 512-bit unsigned integer by a non-zero 256-bit denominator using Knuth Algorithm D
/// (64-bit limb-wise division via native `u128` arithmetic).
/// Returns `None` if `denom == 0` or the quotient overflows 256 bits.
pub fn div_rem_u512_by_u256(num: [u64; 8], denom: U256) -> Option<(U256, U256)> {
    if denom.is_zero() {
        return None;
    }
    let hi = U256([num[4], num[5], num[6], num[7]]);
    if hi >= denom {
        return None; // Quotient >= 2^256
    }
    // Fast path when dividend and divisor both fit in u128.
    if (num[2] | num[3] | num[4] | num[5] | num[6] | num[7]) == 0
        && denom.0[2] == 0
        && denom.0[3] == 0
    {
        let n = (num[0] as u128) | ((num[1] as u128) << 64);
        let d = (denom.0[0] as u128) | ((denom.0[1] as u128) << 64);
        return Some((U256::from_u128(n / d), U256::from_u128(n % d)));
    }

    // Determine number of significant 64-bit limbs in `denom` (1..=4).
    let n = if denom.0[3] != 0 {
        4
    } else if denom.0[2] != 0 {
        3
    } else if denom.0[1] != 0 {
        2
    } else {
        1
    };

    // Single-limb divisor fast path (4 native u128 divisions).
    if n == 1 {
        let d = denom.0[0] as u128;
        let mut quot = [0u64; 4];
        let mut rem = num[4] as u128;
        for i in (0..4).rev() {
            let cur = (rem << 64) | (num[i] as u128);
            quot[i] = (cur / d) as u64;
            rem = cur % d;
        }
        return Some((U256(quot), U256([rem as u64, 0, 0, 0])));
    }

    // Knuth Algorithm D in base B = 2^64 for n in 2..=4.
    // Since `hi < denom`, `num[4 + n .. 8]` are all zero, so `u` has at most `4 + n + 1 <= 9` limbs.
    let shift = denom.0[n - 1].leading_zeros();
    let mut v = [0u64; 4];
    let mut u = [0u64; 9];
    let u_top = 4 + n;
    if shift == 0 {
        v[..n].copy_from_slice(&denom.0[..n]);
        u[..u_top].copy_from_slice(&num[..u_top]);
    } else {
        let rshift = 64 - shift;
        for i in (1..n).rev() {
            v[i] = (denom.0[i] << shift) | (denom.0[i - 1] >> rshift);
        }
        v[0] = denom.0[0] << shift;
        u[u_top] = num[u_top - 1] >> rshift;
        for i in (1..u_top).rev() {
            u[i] = (num[i] << shift) | (num[i - 1] >> rshift);
        }
        u[0] = num[0] << shift;
    }

    let v_hi = v[n - 1] as u128;
    let v_lo = v[n - 2] as u128;
    let mut quot = [0u64; 4];

    for j in (0..4).rev() {
        let u_hi = u[j + n] as u128;
        let u_mid = u[j + n - 1] as u128;
        let u_lo = u[j + n - 2] as u128;

        let (mut qhat, mut rhat) = if u_hi == v_hi {
            (u64::MAX as u128, u_mid + v_hi)
        } else {
            let top = (u_hi << 64) | u_mid;
            (top / v_hi, top % v_hi)
        };

        while qhat >= (1u128 << 64) || (rhat < (1u128 << 64) && qhat * v_lo > ((rhat << 64) | u_lo))
        {
            qhat -= 1;
            rhat += v_hi;
            if rhat >= (1u128 << 64) {
                break;
            }
        }

        // Multiply and subtract: u[j..=j+n] -= qhat * v[0..n].
        let mut borrow: u128 = 0;
        for i in 0..n {
            let p = qhat * (v[i] as u128) + borrow;
            let (diff, b) = u[j + i].overflowing_sub(p as u64);
            u[j + i] = diff;
            borrow = (p >> 64) + u128::from(b);
        }
        let (top_diff, negative) = u[j + n].overflowing_sub(borrow as u64);
        u[j + n] = top_diff;

        // Add back if qhat was 1 too large (occurs with probability <= 2 / 2^64).
        if negative {
            qhat -= 1;
            let mut carry: u128 = 0;
            for i in 0..n {
                let sum = (u[j + i] as u128) + (v[i] as u128) + carry;
                u[j + i] = sum as u64;
                carry = sum >> 64;
            }
            u[j + n] = u[j + n].wrapping_add(carry as u64);
        }
        quot[j] = qhat as u64;
    }

    // Unnormalize remainder `u[0..n] >> shift`.
    let mut rem = [0u64; 4];
    if shift == 0 {
        rem[..n].copy_from_slice(&u[..n]);
    } else {
        let lshift = 64 - shift;
        for i in 0..(n - 1) {
            rem[i] = (u[i] >> shift) | (u[i + 1] << lshift);
        }
        rem[n - 1] = u[n - 1] >> shift;
    }
    Some((U256(quot), U256(rem)))
}

/// Computes `10^decimals` as `f64`.
#[inline]
pub fn pow10_f64(decimals: u8) -> f64 {
    10f64.powi(i32::from(decimals))
}

/// Computes exact `keccak256(signature)` for EVM event topic0 matching.
pub fn event_topic(sig: &str) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(sig.as_bytes());
    let hash = hasher.finalize();
    let mut out = [0u8; 32];
    out.copy_from_slice(&hash);
    out
}

/// Computes exact 4-byte EVM function selector `keccak256(signature)[..4]`.
pub fn fn_selector(sig: &str) -> [u8; 4] {
    let hash = event_topic(sig);
    [hash[0], hash[1], hash[2], hash[3]]
}

/// Reads an ABI-encoded 32-byte word at `offset` as `U256`.
#[inline]
pub fn read_abi_u256(data: &[u8], offset: usize) -> Option<U256> {
    let slice = data.get(offset..offset.checked_add(32)?)?;
    let arr: &[u8; 32] = slice.try_into().ok()?;
    Some(U256::from_be_bytes(arr))
}

/// Reads an ABI-encoded signed 256-bit integer at `offset` as `i128` (clamped/checked).
#[inline]
pub fn read_abi_i128(data: &[u8], offset: usize) -> Option<i128> {
    let slice = data.get(offset..offset.checked_add(32)?)?;
    let neg = (slice[0] & 0x80) != 0;
    let pad = if neg { 0xff } else { 0x00 };
    if slice[..16].iter().any(|&b| b != pad) {
        return None;
    }
    let lo: [u8; 16] = slice[16..32].try_into().ok()?;
    Some(i128::from_be_bytes(lo))
}

/// Reads an ABI-encoded signed integer at `offset` as `i32`.
#[inline]
pub fn read_abi_i32(data: &[u8], offset: usize) -> Option<i32> {
    let v = read_abi_i128(data, offset)?;
    i32::try_from(v).ok()
}

/// Reads a canonical ABI-encoded Ethereum address word at `offset` (verifies top 12 bytes are zero).
#[inline]
pub fn read_abi_address(data: &[u8], offset: usize) -> Option<[u8; 20]> {
    let slice = data.get(offset..offset.checked_add(32)?)?;
    if slice[..12].iter().any(|&b| b != 0) {
        return None;
    }
    let mut out = [0u8; 20];
    out.copy_from_slice(&slice[12..32]);
    Some(out)
}

/// Reads a canonical ABI-encoded `bool` word at `offset` (verifies value is `0` or `1`).
#[inline]
pub fn read_abi_bool(data: &[u8], offset: usize) -> Option<bool> {
    let slice = data.get(offset..offset.checked_add(32)?)?;
    if slice[..31].iter().any(|&b| b != 0) || slice[31] > 1 {
        return None;
    }
    Some(slice[31] == 1)
}

/// Encodes a 20-byte address as a left-padded 32-byte ABI word.
#[inline]
pub fn encode_address_word(addr: [u8; 20]) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[12..32].copy_from_slice(&addr);
    word
}

/// Exact Uniswap V3/V4 `TickMath.getSqrtRatioAtTick(tick)` returning `sqrt(1.0001^tick) * 2^96`.
pub fn tick_to_sqrt_price_x96(tick: i32) -> Option<U256> {
    if !(MIN_TICK..=MAX_TICK).contains(&tick) {
        return None;
    }
    let abs_tick = tick.unsigned_abs();
    let mut ratio: U256 = if (abs_tick & 0x1) != 0 {
        U256::from_u128(0xfffcb933bd6fad37aa2d162d1a594001)
    } else {
        U256::ONE.shl_bits(128)
    };
    const FACTORS: [(u32, u128); 19] = [
        (0x2, 0xfff97272373d413259a46990580e213a),
        (0x4, 0xfff2e50f5f656932ef12357cf3c7fdcc),
        (0x8, 0xffe5caca7e10e4e61c3624eaa0941cd0),
        (0x10, 0xffcb9843d60f6159c9db58835c926644),
        (0x20, 0xff973b41fa98c081472e6896dfb254c0),
        (0x40, 0xff2ea16466c96a3843ec78b326b52861),
        (0x80, 0xfe5dee046a99a2a811c461f1969c3053),
        (0x100, 0xfcbe86c7900a88aedcffc83b479aa3a4),
        (0x200, 0xf987a7253ac413176f2b074cf7815e54),
        (0x400, 0xf3392b0822b70005940c7a398e4b70f3),
        (0x800, 0xe7159475a2c29b7443b29c7fa6e889d9),
        (0x1000, 0xd097f3bdfd2022b8845ad8f792aa5825),
        (0x2000, 0xa9f746462d870fdf8a65dc1f90e061e5),
        (0x4000, 0x70d869a156d2a1b890bb3df62baf32f7),
        (0x8000, 0x31be135f97d08fd981231505542fcfa6),
        (0x10000, 0x9aa508b5b7a84e1c677de54f3e99bc9),
        (0x20000, 0x5d6af8dedb81196699c329225ee604),
        (0x40000, 0x2216e584f5fa1ea926041bedfe98),
        (0x80000, 0x48a170391f7dc42444e8fa2),
    ];
    for (mask, factor) in FACTORS {
        if (abs_tick & mask) != 0 {
            let prod = mul_wide(ratio, U256::from_u128(factor));
            // Shift right by 128 bits: take limbs [2..6]
            ratio = U256([prod[2], prod[3], prod[4], prod[5]]);
        }
    }
    if tick > 0 {
        ratio = U256::MAX.checked_div(ratio)?;
    }
    let rem = ratio.0[0] & ((1u64 << 32) - 1);
    let shifted = ratio.shr_bits(32);
    if rem == 0 {
        Some(shifted)
    } else {
        shifted.checked_add(U256::ONE)
    }
}

/// Converts a Q96 `sqrt_price_x96` (`sqrt(raw1 / raw0) * 2^96`) to human `token1 / token0` spot price.
#[inline]
pub fn sqrt_price_x96_to_human_price(sqrt_price_x96: U256, decimals0: u8, decimals1: u8) -> f64 {
    let sp = sqrt_price_x96.to_f64() / (Q96_U128 as f64);
    sp * sp * pow10_f64(decimals0) / pow10_f64(decimals1)
}
