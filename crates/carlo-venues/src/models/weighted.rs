//! Balancer-style N-token weighted constant-mean pool model (`prod(B_i ^ w_i) = k`).
//!
//! Supports arbitrary token counts and normalized weights, incremental `Swap` and
//! `PoolBalanceChanged` vault log updates, `getPoolTokens(bytes32)` RPC polling, and exact
//! closed-form analytical `(r0, r1, r2)` volume-rate derivatives.

use crate::math::{U256, event_topic, fn_selector, pow10_f64, read_abi_i128, read_abi_u256};
use crate::types::{
    BlockContext, PoolCapacity, PoolCurve, PoolEventTag, PoolKey, PoolMetadata, QuoteContext,
    QuoteRequest, RpcCallSpec, TokenInfo, UpdateMode, VenueDeltaOutcome, VenueKind, VenuePool,
    VenueQuote,
};
use anyhow::{Result, bail};
use carlo_core::chain_feed::ChainLog;
use std::any::Any;
use std::sync::LazyLock;

pub const RPC_TAG_GET_POOL_TOKENS: u32 = 1;

pub static TOPIC_BALANCER_SWAP: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("Swap(bytes32,address,address,uint256,uint256)")
});
pub static TOPIC_BALANCER_BALANCE_CHANGED: LazyLock<[u8; 32]> = LazyLock::new(|| {
    event_topic("PoolBalanceChanged(bytes32,address,address[],int256[],uint256[])")
});
pub static SEL_GET_POOL_TOKENS: LazyLock<[u8; 4]> =
    LazyLock::new(|| fn_selector("getPoolTokens(bytes32)"));

/// Balancer-style N-token weighted pool.
#[derive(Clone, Debug)]
pub struct WeightedPool {
    meta: PoolMetadata,
    tokens: Vec<TokenInfo>,
    /// Positive per-token weights (need not sum to 1; ratios `w_in / w_out` are scale-invariant).
    weights: Vec<f64>,
    balances: Vec<u128>,
    /// Swap fee fraction in `[0.0, 1.0)` (e.g. `0.003` = 30 bps).
    swap_fee: f64,
    /// Balancer max-in ratio cap (standard V2 vault enforces `amount_in <= 0.30 * balance_in`).
    max_in_ratio: f64,
    base_gas: u64,
    ready: bool,
    last_block: u64,
}

impl WeightedPool {
    pub fn with_base_gas(mut self, base_gas: u64) -> Self {
        self.base_gas = base_gas;
        self
    }

    pub fn new(
        vault: [u8; 20],
        pool_id: [u8; 32],
        label: impl Into<String>,
        tokens: Vec<TokenInfo>,
        weights: Vec<f64>,
        swap_fee: f64,
        update_mode: UpdateMode,
    ) -> Result<Self> {
        if tokens.len() < 2 || tokens.len() != weights.len() {
            bail!("WeightedPool requires >= 2 tokens with matching weight count");
        }
        if weights.iter().any(|w| !w.is_finite() || *w <= 0.0) {
            bail!("WeightedPool weights must be positive and finite");
        }
        let meta = PoolMetadata::new(
            PoolKey::Singleton {
                manager: vault,
                pool_id,
            },
            VenueKind::Weighted,
            label,
            tokens.clone(),
        )
        .with_subscribed_topics(vec![*TOPIC_BALANCER_SWAP, *TOPIC_BALANCER_BALANCE_CHANGED])
        .with_update_mode(update_mode);
        let n = tokens.len();
        Ok(Self {
            meta,
            tokens,
            weights,
            balances: vec![0; n],
            swap_fee: swap_fee.clamp(0.0, 0.999_999),
            max_in_ratio: 0.30,
            base_gas: 130_000,
            ready: false,
            last_block: 0,
        })
    }

    pub fn with_balances(mut self, balances: Vec<u128>, block_number: u64) -> Result<Self> {
        self.set_balances(balances, block_number)?;
        Ok(self)
    }

    pub fn with_max_in_ratio(mut self, ratio: f64) -> Self {
        self.max_in_ratio = ratio.clamp(0.01, 1.0);
        self
    }

    pub fn set_balances(&mut self, balances: Vec<u128>, block_number: u64) -> Result<()> {
        if balances.len() != self.tokens.len() {
            bail!("WeightedPool balance count mismatch");
        }
        self.ready = balances.iter().all(|&b| b > 0);
        self.balances = balances;
        self.last_block = block_number;
        Ok(())
    }

    #[inline]
    pub fn balances(&self) -> &[u128] {
        &self.balances
    }

    fn resolve_indices(&self, token_in: [u8; 20], token_out: [u8; 20]) -> Result<(usize, usize)> {
        let i = self
            .meta
            .token_index(token_in)
            .ok_or_else(|| anyhow::anyhow!("unknown token_in for WeightedPool"))?;
        let j = self
            .meta
            .token_index(token_out)
            .ok_or_else(|| anyhow::anyhow!("unknown token_out for WeightedPool"))?;
        if i == j {
            bail!("token_in and token_out must differ");
        }
        Ok((i, j))
    }
}

impl VenuePool for WeightedPool {
    fn metadata(&self) -> &PoolMetadata {
        &self.meta
    }

    fn is_ready(&self) -> bool {
        self.ready && self.balances.iter().all(|&b| b > 0)
    }

    fn last_updated_block(&self) -> u64 {
        self.last_block
    }

    fn clone_box(&self) -> Box<dyn VenuePool> {
        Box::new(self.clone())
    }

    fn clone_uninitialized(&self) -> Option<Box<dyn VenuePool>> {
        let mut blank = self.clone();
        blank.balances.fill(0);
        blank.ready = false;
        blank.last_block = 0;
        Some(Box::new(blank))
    }

    fn supports_authoritative_rpc_recovery(&self) -> bool {
        matches!(self.meta.key, PoolKey::Singleton { .. })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn quote(&self, req: &QuoteRequest) -> Result<VenueQuote> {
        if !self.is_ready() {
            bail!("WeightedPool '{}' is not initialized", self.meta.label);
        }
        if req.amount_in_raw == 0 {
            bail!("amount_in_raw must be positive");
        }
        let (i, j) = self.resolve_indices(req.token_in, req.token_out)?;
        let b_in = self.balances[i];
        let b_out = self.balances[j];
        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let max_in_raw = ((b_in as f64) * self.max_in_ratio).floor() as u128;
        let consumed = req.amount_in_raw.min(max_in_raw);
        let partial = consumed < req.amount_in_raw;

        let b_in_h = (b_in as f64) / in_scale;
        let b_out_h = (b_out as f64) / out_scale;
        let x_h = (consumed as f64) / in_scale;
        let gamma = 1.0 - self.swap_fee;
        let alpha = self.weights[i] / self.weights[j];

        let ratio = gamma * x_h / b_in_h;
        let y_h = b_out_h * (-(-alpha * ratio.ln_1p()).exp_m1());
        let base = 1.0 / (1.0 + ratio);
        let amount_out_raw = (y_h * out_scale)
            .floor()
            .clamp(0.0, b_out.saturating_sub(1) as f64) as u128;
        let marginal = alpha * gamma * (b_out_h / b_in_h) * base.powf(alpha + 1.0);

        Ok(VenueQuote {
            amount_in_raw: req.amount_in_raw,
            consumed_in_raw: consumed,
            amount_out_raw,
            effective_rate: if x_h > 0.0 {
                ((amount_out_raw as f64) / out_scale) / x_h
            } else {
                0.0
            },
            marginal_rate: marginal,
            fee_bps: self.swap_fee * 10_000.0,
            gas_estimate: self.base_gas,
            steps_crossed: 0,
            partial_fill: partial,
        })
    }

    fn curve(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCurve> {
        if !self.is_ready() {
            bail!("WeightedPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let b_in_h = (self.balances[i] as f64) / in_scale;
        let b_out_h = (self.balances[j] as f64) / out_scale;
        let gamma = 1.0 - self.swap_fee;
        let alpha = self.weights[i] / self.weights[j];

        // Exact analytical derivatives of y(x) = B_out * (1 - (B_in / (B_in + gamma*x))^alpha):
        //   r0 = alpha * gamma * B_out / B_in
        //   r1 = -(alpha + 1) * (gamma / B_in) * r0
        //   r2 = +(alpha + 1) * (alpha + 2) * (gamma / B_in)^2 * r0
        let r0 = alpha * gamma * (b_out_h / b_in_h);
        let beta = gamma / b_in_h;
        let r1 = -(alpha + 1.0) * beta * r0;
        let r2 = (alpha + 1.0) * (alpha + 2.0) * beta * beta * r0;

        let max_in_raw = ((self.balances[i] as f64) * self.max_in_ratio).floor() as u128;
        let max_out_raw = ((self.balances[j] as f64) * self.max_in_ratio).floor() as u128;
        Ok(PoolCurve {
            r0,
            r1,
            r2,
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            input_decimals: self.tokens[i].decimals,
            output_decimals: self.tokens[j].decimals,
            gas_base: self.base_gas,
            gas_per_step: 0,
        })
    }

    fn capacity(
        &self,
        token_in: [u8; 20],
        token_out: [u8; 20],
        _ctx: &QuoteContext,
    ) -> Result<PoolCapacity> {
        if !self.is_ready() {
            bail!("WeightedPool '{}' is not initialized", self.meta.label);
        }
        let (i, j) = self.resolve_indices(token_in, token_out)?;
        let in_scale = pow10_f64(self.tokens[i].decimals);
        let out_scale = pow10_f64(self.tokens[j].decimals);
        let b_in_h = (self.balances[i] as f64) / in_scale;
        let b_out_h = (self.balances[j] as f64) / out_scale;
        let gamma = 1.0 - self.swap_fee;
        let alpha = self.weights[i] / self.weights[j];
        let max_in_raw = ((self.balances[i] as f64) * self.max_in_ratio).floor() as u128;
        let max_out_raw = ((self.balances[j] as f64) * self.max_in_ratio).floor() as u128;
        Ok(PoolCapacity {
            max_input_raw: max_in_raw,
            max_input_human: (max_in_raw as f64) / in_scale,
            max_output_raw: max_out_raw,
            max_output_human: (max_out_raw as f64) / out_scale,
            virtual_reserve_in: b_in_h / (0.5 * (alpha + 1.0)),
            virtual_reserve_out: b_out_h,
            spot_rate: alpha * gamma * (b_out_h / b_in_h),
        })
    }

    fn apply_log(&mut self, log: &ChainLog, block: &BlockContext) -> VenueDeltaOutcome {
        let PoolKey::Singleton { manager, pool_id } = self.meta.key else {
            return VenueDeltaOutcome::Ignored;
        };
        if log.address != manager || log.topics.get(1) != Some(&pool_id) {
            return VenueDeltaOutcome::Ignored;
        }
        let Some(&topic0) = log.topics.first() else {
            return VenueDeltaOutcome::Ignored;
        };
        if topic0 == *TOPIC_BALANCER_SWAP {
            // Swap(bytes32 indexed poolId, IERC20 indexed tokenIn, IERC20 indexed tokenOut,
            //      uint256 amountIn, uint256 amountOut)
            let (Some(ti_topic), Some(to_topic)) = (log.topics.get(2), log.topics.get(3)) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed Balancer Swap topics");
            };
            let mut ti = [0u8; 20];
            let mut to = [0u8; 20];
            ti.copy_from_slice(&ti_topic[12..32]);
            to.copy_from_slice(&to_topic[12..32]);
            let (Some(i), Some(j)) = (self.meta.token_index(ti), self.meta.token_index(to)) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("unknown token in Balancer Swap");
            };
            let (Some(amt_in), Some(amt_out)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("Balancer Swap amount overflow");
            };
            self.balances[i] = self.balances[i].saturating_add(amt_in);
            self.balances[j] = self.balances[j].saturating_sub(amt_out);
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::Swap),
            };
        }
        if topic0 == *TOPIC_BALANCER_BALANCE_CHANGED {
            // PoolBalanceChanged(bytes32 indexed poolId, address indexed liquidityProvider,
            //                    IERC20[] tokens, int256[] deltas, uint256[] protocolFeeAmounts)
            let (Some(tok_off), Some(delta_off), Some(fee_off)) = (
                read_abi_u256(&log.data, 0).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 32).and_then(U256::to_u128_checked),
                read_abi_u256(&log.data, 64).and_then(U256::to_u128_checked),
            ) else {
                return VenueDeltaOutcome::NeedsRpcRefresh("malformed PoolBalanceChanged offsets");
            };
            let (tok_off, delta_off, fee_off) =
                (tok_off as usize, delta_off as usize, fee_off as usize);
            let n = read_abi_u256(&log.data, tok_off)
                .and_then(U256::to_u128_checked)
                .unwrap_or(0) as usize;
            if n != self.tokens.len() {
                return VenueDeltaOutcome::NeedsRpcRefresh("PoolBalanceChanged length mismatch");
            }
            for (k, slot) in self.balances.iter_mut().enumerate().take(n) {
                let Some(delta) = read_abi_i128(&log.data, delta_off + 32 + k * 32) else {
                    return VenueDeltaOutcome::NeedsRpcRefresh("PoolBalanceChanged delta decode");
                };
                let fee = read_abi_u256(&log.data, fee_off + 32 + k * 32)
                    .and_then(U256::to_u128_checked)
                    .unwrap_or(0);
                let bal = if delta >= 0 {
                    (*slot).saturating_add(delta as u128)
                } else {
                    (*slot).saturating_sub(delta.unsigned_abs())
                };
                *slot = bal.saturating_sub(fee);
            }
            self.ready = self.balances.iter().all(|&b| b > 0);
            self.last_block = block.block_number;
            return VenueDeltaOutcome::Updated {
                event_tag: Some(PoolEventTag::LiquidityChange),
            };
        }
        VenueDeltaOutcome::Ignored
    }

    fn rpc_poll_specs(&self) -> Vec<RpcCallSpec> {
        let PoolKey::Singleton { manager, pool_id } = self.meta.key else {
            return Vec::new();
        };
        let mut calldata = Vec::with_capacity(36);
        calldata.extend_from_slice(&*SEL_GET_POOL_TOKENS);
        calldata.extend_from_slice(&pool_id);
        vec![RpcCallSpec {
            tag: RPC_TAG_GET_POOL_TOKENS,
            to: manager,
            calldata,
        }]
    }

    fn apply_rpc_responses(
        &mut self,
        responses: &[(u32, Vec<u8>)],
        block: &BlockContext,
    ) -> Result<bool> {
        let Some((_, data)) = responses
            .iter()
            .find(|(t, _)| *t == RPC_TAG_GET_POOL_TOKENS)
        else {
            return Ok(false);
        };
        // Returns (IERC20[] tokens, uint256[] balances, uint256 lastChangeBlock)
        let bal_off = read_abi_u256(data, 32)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid getPoolTokens balances offset"))?
            as usize;
        let len = read_abi_u256(data, bal_off)
            .and_then(U256::to_u128_checked)
            .ok_or_else(|| anyhow::anyhow!("invalid getPoolTokens balances len"))?
            as usize;
        if len != self.tokens.len() {
            bail!(
                "getPoolTokens returned {} balances, expected {}",
                len,
                self.tokens.len()
            );
        }
        let mut next = Vec::with_capacity(len);
        for k in 0..len {
            let b = read_abi_u256(data, bal_off + 32 + k * 32)
                .and_then(U256::to_u128_checked)
                .ok_or_else(|| anyhow::anyhow!("invalid getPoolTokens balance[{k}]"))?;
            next.push(b);
        }
        let changed = !self.ready || self.balances != next;
        self.set_balances(next, block.block_number)?;
        Ok(changed)
    }

    fn is_authoritative_rpc_refresh(&self, responses: &[(u32, Vec<u8>)]) -> bool {
        self.is_ready()
            && responses
                .iter()
                .any(|(t, _)| *t == RPC_TAG_GET_POOL_TOKENS)
    }
}
