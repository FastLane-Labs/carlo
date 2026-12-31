//! Automatic gas limit scaling for PropAMM update transactions.
//!
//! Computes deterministic gas limits from the active `(token_count, category_count)` plus
//! `auto_gas_headroom_pct` (no manual gas-limit editing when tokens are added or retired), and
//! exposes `observe_*` hooks so custom hosts that choose to run `eth_estimateGas` calibration
//! can tighten or raise limits per `registry_generation`.

use crate::wire::{COVARIANCE_PER_WORD, MAX_TOKENS, PAIR_SPREAD_PER_WORD};

/// Under Monad MIP-8, ONE storage key in slots `0..127` warms the entire Page 0.
/// Intrinsic access-list cost is 2,400 (1 address) + 1,900 (1 key) = 4,300 gas.
pub const PAGE0_ACCESS_LIST_GAS: u64 = 2_400 + 1_900;

#[derive(Clone, Debug)]
pub struct ScaledGasLimits {
    pub registry_generation: u32,
    pub token_count: usize,
    pub category_count: usize,
    pub price_push_direct: u64,
    pub price_push_access_list: u64,
    pub price_push_fastlane: u64,
    pub price_push_fastlane_access_list: u64,
    pub risk_push: u64,
    pub wrapper_push: u64,
    pub xstock_sync_base: u64,
    pub xstock_sync_per_token: u64,
}

#[derive(Clone, Debug)]
pub struct GasScaler {
    headroom_pct: f64,
    fastlane_overhead: u64,
    observed_price_direct: Option<(u32, u64)>,
    observed_price_with_al: Option<(u32, u64)>,
    observed_risk: Option<(u32, u64)>,
    observed_wrapper: Option<(u32, u64)>,
    observed_xstock_per_token: Option<(u32, u64)>,
}

impl GasScaler {
    pub fn new(headroom_pct: f64, fastlane_overhead: u64) -> Self {
        Self {
            headroom_pct: headroom_pct.clamp(5.0, 200.0),
            fastlane_overhead,
            observed_price_direct: None,
            observed_price_with_al: None,
            observed_risk: None,
            observed_wrapper: None,
            observed_xstock_per_token: None,
        }
    }

    /// Record an `eth_estimateGas` observation for `pushPrices(bytes)` (note: Monad receipts report
    /// `gasUsed == gasLimit`, so only `eth_estimateGas` observations should be fed here, never
    /// mined receipt `gasUsed`). Tracks access-list and non-access-list observations separately so
    /// `PAGE0_ACCESS_LIST_GAS` is never double-counted when calibrating with `use_access_list = true`.
    pub fn observe_price_gas(&mut self, generation: u32, gas: u64, with_access_list: bool) {
        let slot = if with_access_list {
            &mut self.observed_price_with_al
        } else {
            &mut self.observed_price_direct
        };
        *slot = Some(match *slot {
            Some((g, prev)) if g == generation => (g, prev.max(gas)),
            _ => (generation, gas),
        });
    }

    pub fn observe_risk_gas(&mut self, generation: u32, gas: u64) {
        self.observed_risk = Some(match self.observed_risk {
            Some((g, prev)) if g == generation => (g, prev.max(gas)),
            _ => (generation, gas),
        });
    }

    pub fn observe_wrapper_gas(&mut self, generation: u32, gas: u64) {
        self.observed_wrapper = Some(match self.observed_wrapper {
            Some((g, prev)) if g == generation => (g, prev.max(gas)),
            _ => (generation, gas),
        });
    }

    pub fn observe_xstock_sync_gas(&mut self, generation: u32, count: usize, total_gas: u64) {
        if count == 0 {
            return;
        }
        let per = total_gas.saturating_sub(45_000).div_ceil(count as u64);
        self.observed_xstock_per_token = Some(match self.observed_xstock_per_token {
            Some((g, prev)) if g == generation => (g, prev.max(per)),
            _ => (generation, per),
        });
    }

    pub fn compute_xstock_sync_limit(&self, generation: u32, stale_count: usize, live_estimate: Option<u64>) -> u64 {
        if let Some(est) = live_estimate {
            // Tighten or raise directly against the live eth_estimateGas observation (Monad charges gas_limit!).
            return self.with_headroom(est.max(45_000));
        }
        let s = self.compute(generation, stale_count.max(1), 1);
        s.xstock_sync_base
            .saturating_add((stale_count as u64).saturating_mul(s.xstock_sync_per_token))
    }

    fn with_headroom(&self, base: u64) -> u64 {
        let factor = 1.0 + self.headroom_pct / 100.0;
        ((base as f64) * factor).ceil() as u64
    }

    /// Deterministic formula-based gas limits that scale automatically with `token_count`
    /// and `category_count`, merged with any RPC estimate observed for `registry_generation`.
    pub fn compute(&self, registry_generation: u32, token_count: usize, category_count: usize) -> ScaledGasLimits {
        let n = token_count.clamp(1, MAX_TOKENS) as u64;
        let c = category_count.clamp(1, MAX_TOKENS) as u64;

        // 1. pushPrices(bytes):
        //    When live `eth_estimateGas` has been observed for this registry generation, tighten OR
        //    raise directly to `obs + headroom` (Monad bills `gas_limit`, not `gas_used`!).
        //    Keep access-list and non-access-list observations distinct to avoid double-counting
        //    `PAGE0_ACCESS_LIST_GAS`.
        let price_words = n.div_ceil(4);
        let formula_price_direct = 58_000 + price_words * 7_500 + n * 1_600;
        let obs_direct = match self.observed_price_direct {
            Some((g, obs)) if g == registry_generation => Some(obs.max(45_000)),
            _ => None,
        };
        let obs_al = match self.observed_price_with_al {
            Some((g, obs)) if g == registry_generation => Some(obs.max(45_000)),
            _ => None,
        };
        let (price_push_direct, price_push_access_list) = match (obs_direct, obs_al) {
            (Some(d), Some(a)) => (self.with_headroom(d), self.with_headroom(a)),
            (Some(d), None) => {
                let direct = self.with_headroom(d);
                (direct, direct + PAGE0_ACCESS_LIST_GAS)
            }
            (None, Some(a)) => {
                let with_al = self.with_headroom(a);
                let direct = self.with_headroom(a.saturating_sub(PAGE0_ACCESS_LIST_GAS).max(45_000));
                (direct, with_al)
            }
            (None, None) => {
                let direct = self.with_headroom(formula_price_direct);
                (direct, direct + PAGE0_ACCESS_LIST_GAS)
            }
        };
        let price_push_fastlane = price_push_direct + self.fastlane_overhead;
        let price_push_fastlane_access_list = price_push_access_list + self.fastlane_overhead;

        // 2. pushRiskParams(bytes):
        //    Writes ceil(c/3) category words, ceil(c*(c+1)/30) covariance words (15/word),
        //    n token policy words, ceil(n*(n-1)/30) pair spread words (15/word), plus O(c^2) PSD check!
        let cat_words = c.div_ceil(3);
        let cov_fields = c * (c + 1) / 2;
        let cov_words = cov_fields.div_ceil(COVARIANCE_PER_WORD as u64);
        let pair_fields = n * (n.saturating_sub(1)) / 2;
        let pair_words = pair_fields.div_ceil(PAIR_SPREAD_PER_WORD as u64);
        let formula_risk = 95_000
            + (cat_words + cov_words + n + pair_words) * 8_500
            + cov_fields * 900
            + n * 3_200;
        let risk_base = match self.observed_risk {
            Some((g, obs)) if g == registry_generation => obs.max(55_000),
            _ => formula_risk,
        };
        let risk_push = self.with_headroom(risk_base);

        // 3. pushWrapperParams(bytes):
        //    Writes up to n token words + ceil(n/4) wrapper coeff words + ceil(c/4) target words.
        let wrapper_words = n.div_ceil(4);
        let target_words = c.div_ceil(4);
        let formula_wrapper = 70_000 + (n + wrapper_words + target_words) * 8_000 + n * 2_500;
        let wrapper_base = match self.observed_wrapper {
            Some((g, obs)) if g == registry_generation => obs.max(50_000),
            _ => formula_wrapper,
        };
        let wrapper_push = self.with_headroom(wrapper_base);

        // 4. syncMultipliers(address[],uint256[]): accounts for proxy beacon + proxied xStock issuer calls
        let xstock_sync_base = self.with_headroom(65_000);
        let xstock_per_base = match self.observed_xstock_per_token {
            Some((g, obs)) if g == registry_generation => obs.max(30_000),
            _ => 95_000u64,
        };
        let xstock_sync_per_token = self.with_headroom(xstock_per_base);

        ScaledGasLimits {
            registry_generation,
            token_count: n as usize,
            category_count: c as usize,
            price_push_direct,
            price_push_access_list,
            price_push_fastlane,
            price_push_fastlane_access_list,
            risk_push,
            wrapper_push,
            xstock_sync_base,
            xstock_sync_per_token,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gas_limits_scale_monotonically_with_tokens() {
        let mut scaler = GasScaler::new(25.0, 285_000);
        let g2 = scaler.compute(1, 2, 2);
        let g8 = scaler.compute(2, 8, 5);
        let g20 = scaler.compute(3, 20, 20);

        assert!(g8.price_push_direct > g2.price_push_direct);
        assert!(g20.price_push_direct > g8.price_push_direct);
        assert!(g8.risk_push > g2.risk_push);
        assert!(g20.risk_push > g8.risk_push);
        assert!(g20.wrapper_push > g8.wrapper_push);
        assert_eq!(g20.price_push_fastlane, g20.price_push_direct + 285_000);

        // Live RPC estimate tightens below conservative formula (saving gas on Monad's gas-limit billing)
        scaler.observe_price_gas(3, 80_000, false);
        let g20_tight = scaler.compute(3, 20, 20);
        assert_eq!(g20_tight.price_push_direct, 100_000); // 80k * 1.25
        assert_eq!(g20_tight.price_push_access_list, 100_000 + PAGE0_ACCESS_LIST_GAS);
        assert!(g20_tight.price_push_direct < g20.price_push_direct);

        // Access-list estimate MUST NOT double-count PAGE0_ACCESS_LIST_GAS!
        let mut al_scaler = GasScaler::new(25.0, 285_000);
        al_scaler.observe_price_gas(3, 84_300, true);
        let g20_al = al_scaler.compute(3, 20, 20);
        assert_eq!(g20_al.price_push_access_list, 105_375); // ceil(84_300 * 1.25), NO extra +4_300!
        assert_eq!(g20_al.price_push_fastlane_access_list, 105_375 + 285_000);

        // RPC estimate also raises above formula when needed, and resets on generation bump
        scaler.observe_risk_gas(3, 900_000);
        let g20_obs = scaler.compute(3, 20, 20);
        assert!(g20_obs.risk_push >= 1_125_000);
        let g20_next_gen = scaler.compute(4, 20, 20);
        assert_eq!(g20_next_gen.risk_push, g20.risk_push);
        assert_eq!(g20_next_gen.price_push_direct, g20.price_push_direct);
    }
}
