//! Moose Spot Trading API client (`https://api.moose.trade`).
//!
//! Uses Moose strictly for:
//! 1. Verifying the expected `MooseAggregator` proxy, chain ID, quote signer, and surplus-fee
//!    policy via `GET /v1/config`.
//! 2. Streaming signed, size-independent executable `DirectPlan` books over `POST /v1/depth/stream`
//!    (`MooseExecutablePlan`), extracting depth-only liquidity curves (`maxInput`, normalized
//!    `-r1/r0`, `-r2/r0`) stripped of Moose's stale `r0Wad` spot price while filtering out the
//!    operator's own `PropAMM`.
//! 3. Pre-encoding immutable `Route[]` and `xStocks[]` ABI tails off Core's thread (verified
//!    cryptographically against `routesHash` and `quoteSigner`) so `MooseAggregator.swapDirect`
//!    calldata assembles synchronously in nanoseconds with zero `/v1/quote` HTTP round-trips.

use anyhow::{Context, Result, anyhow, bail};
use carlo_core::taker::{
    MOOSE_MAX_EXECUTION_GAS, MOOSE_MIN_EXECUTION_GAS, MOOSE_SHARED_DEPTH_EXECUTION_GAS,
    MooseCurveRaw, MooseLaneDepth, compute_moose_swap_direct_tx_gas,
    extract_depth_lane_with_offset,
};
use carlo_core::wire::{
    MooseAbiCurve, MooseAbiHop, MooseAbiPool, MooseAbiRoute, compute_moose_direct_plan_hash,
    encode_moose_routes_abi_tail, encode_moose_swap_direct_from_preencoded,
    encode_moose_taker_plan_calldata_from_preencoded, encode_moose_xstocks_abi_tail,
    format_address, keccak256_abi_dynamic_tail, parse_address, parse_int256_be, parse_uint256_be,
    recover_moose_direct_plan_signer, uint256_be_to_u128,
};
use serde::Deserialize;
use serde_json::Value;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone)]
pub struct MooseClient {
    base_url: String,
    expected_aggregator: [u8; 20],
    expected_chain_id: u64,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    header_timeout: Duration,
    fees: Arc<AtomicU32>,
    wrapped_native: Arc<Mutex<Option<[u8; 20]>>>,
    quote_signer: Arc<Mutex<Option<[u8; 20]>>>,
    direct_swap_policy: Arc<Mutex<Option<[u8; 20]>>>,
    config_verified: Arc<AtomicBool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MooseConfigResponse {
    pub chain_id: u64,
    pub spender: String,
    pub aggregator: MooseContractRef,
    #[serde(default)]
    pub direct_swap_policy: Option<MooseContractRef>,
    #[serde(default)]
    pub quote_signer: Option<String>,
    #[serde(default)]
    pub wrapped_native: Option<MooseContractRef>,
    #[serde(default)]
    pub max_transaction_gas: Option<u64>,
    #[serde(default)]
    pub surplus_fee_bps: Option<u16>,
    #[serde(default)]
    pub surplus_fee_cap_bps: Option<u16>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MooseContractRef {
    pub address: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseRoute {
    pub(crate) curve: RawMooseCurve,
    #[serde(default)]
    pub(crate) hops: Vec<RawMooseHop>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseHop {
    #[serde(default)]
    pub(crate) token_in: Value,
    #[serde(default)]
    pub(crate) token_out: Value,
    #[serde(default)]
    pub(crate) pools: Vec<RawMoosePool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMoosePool {
    pub(crate) pool: String,
    pub(crate) curve: RawMooseCurve,
    #[serde(default)]
    pub(crate) dex: Value,
    #[serde(default)]
    pub(crate) input_target: Value,
    #[serde(default)]
    pub(crate) code_hash: Value,
    #[serde(default)]
    pub(crate) data: Value,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct RawMooseCurve {
    pub(crate) input_scale: Value,
    #[serde(default)]
    pub(crate) output_scale: Option<Value>,
    pub(crate) r0_wad: Value,
    pub(crate) r1_wad: Value,
    pub(crate) r2_wad: Value,
    pub(crate) max_input: Value,
}

/// Single pool entry inside a [`MooseRouteHop`].
#[derive(Clone, Debug)]
pub struct MooseRoutePool {
    pub pool: [u8; 20],
    pub curve: MooseCurveRaw,
    pub dex: Option<[u8; 20]>,
    pub input_target: Option<[u8; 20]>,
}

/// Single hop inside a [`MooseRoute`].
#[derive(Clone, Debug)]
pub struct MooseRouteHop {
    pub token_in: Option<[u8; 20]>,
    pub token_out: Option<[u8; 20]>,
    pub pools: Vec<MooseRoutePool>,
}

#[derive(Clone, Debug)]
pub struct MooseRoute {
    pub curve: MooseCurveRaw,
    pub hops: Vec<MooseRouteHop>,
}

/// Engine gas band delivered by Moose `POST /v1/depth/stream`.
///
/// Select the first band with `max_input_raw >= amount_in_raw` as the starting `Trade.executionGas`
/// budget (clamped to `[500_000, 20_000_000]`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MooseGasBand {
    pub max_input_raw: u128,
    pub gas_limit: u64,
}

/// Source block anchor delivered by Moose `POST /v1/depth/stream` (`depth` and `anchor` events).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MooseDepthAnchor {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    /// Block timestamp in Unix milliseconds (not API response time). Direction expires at
    /// `min(head_time_unix_ms + 12_000, deadline * 1000)`.
    pub head_time_unix_ms: u64,
}

/// Pre-encoded, cryptographically verified size-independent `DirectPlan` received over Moose's
/// `POST /v1/depth/stream`.
///
/// `routes_abi_tail` and `xstocks_abi_tail` are encoded ONCE per `materialId` off Core's hot
/// thread (verified against `routesHash` and optionally against `/v1/config`'s `quoteSigner`) and
/// shared via `Arc<[u8]>` so both `anchor` refreshes and synchronous `swapDirect` assembly perform
/// zero nested route encoding on Core.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MooseExecutablePlan {
    pub token_in: [u8; 20],
    pub token_out: [u8; 20],
    /// Exact 256-bit big-endian `maxInput` matching `plan_signature[0..32]`.
    pub max_input_be: [u8; 32],
    /// Deterministic plan identifier bound into `plan_signature` (`Trade.quoteId`).
    pub quote_id: [u8; 32],
    /// Execution deadline in Unix seconds bound into `plan_signature` (`Trade.deadline`).
    pub deadline: u64,
    /// Canonical anchor block number (`Trade.blockNumber`).
    pub anchor_block_number: u64,
    /// Canonical anchor block hash (`Trade.blockHash`).
    pub anchor_block_hash: [u8; 32],
    /// 97-byte size-independent `DirectPlan` signature: `uint256(maxInput) || bytes65(eip191Sig)`.
    pub plan_signature: [u8; 97],
    /// Pre-encoded canonical ABI tail of `Trade.routes` (`Route[]`, starting at length word).
    pub routes_abi_tail: Arc<[u8]>,
    /// Pre-encoded canonical ABI tail of `Trade.xStocks` (`address[]`, starting at length word).
    pub xstocks_abi_tail: Arc<[u8]>,
    /// `keccak256(abi.encode(routes))` verified against Moose's `routesHash`.
    pub routes_hash: [u8; 32],
    /// `keccak256(abi.encode(xStocks))` used for fast EIP-191 signer verification.
    pub xstocks_hash: [u8; 32],
    /// Precomputed Moose `preEngineBuffer(routes)` covering proxy/policy/custody/`_quotedOutput`/settlement.
    pub pre_engine_buffer_gas: u64,
    /// Optional `(via_max_input, direct_maker_max_input)` threshold above which Moose's
    /// `sharedDepthFits` heuristic requires the 12,500,000 engine gas floor.
    pub shared_depth_trigger_raw: Option<(u128, u128)>,
    /// Verified (surplus fee, cap) in basis points. Zero is a valid explicit value.
    pub surplus_fees: Option<(u16, u16)>,
}

impl MooseExecutablePlan {
    /// Builds and verifies a [`MooseExecutablePlan`] from parsed executable ABI routes, `xStocks`,
    /// and wire commitments. Returns `Err` if `signature[0..32] != max_input_be`, `xStocks.len() > 34`,
    /// or `keccak256(abi.encode(routes)) != expected_routes_hash`.
    #[allow(clippy::too_many_arguments)]
    pub fn build_verified(
        token_in: [u8; 20],
        token_out: [u8; 20],
        max_input_be: [u8; 32],
        quote_id: [u8; 32],
        deadline: u64,
        anchor: MooseDepthAnchor,
        plan_signature: [u8; 97],
        expected_routes_hash: [u8; 32],
        abi_routes: &[MooseAbiRoute],
        xstocks: &[[u8; 20]],
    ) -> Result<Self> {
        if abi_routes.is_empty() {
            bail!("Moose executable depth plan requires at least 1 route");
        }
        if xstocks.len() > 34 {
            bail!("Moose executable depth plan xStocks length {} exceeds limit 34", xstocks.len());
        }
        if plan_signature[..32] != max_input_be {
            bail!("Moose depth plan signature maxInput prefix does not match maxInput");
        }
        if quote_id == [0u8; 32] {
            bail!("Moose depth plan quoteId cannot be zero");
        }
        if deadline == 0 {
            bail!("Moose depth plan deadline must be positive");
        }
        if anchor.block_hash == [0u8; 32] {
            bail!("Moose depth plan anchor blockHash cannot be zero");
        }
        let routes_tail = encode_moose_routes_abi_tail(abi_routes);
        let computed_routes_hash = keccak256_abi_dynamic_tail(&routes_tail);
        if computed_routes_hash != expected_routes_hash {
            bail!(
                "Moose depth plan routesHash mismatch: computed 0x{} != wire 0x{}",
                hex::encode(computed_routes_hash),
                hex::encode(expected_routes_hash)
            );
        }
        let xstocks_tail = encode_moose_xstocks_abi_tail(xstocks);
        let xstocks_hash = keccak256_abi_dynamic_tail(&xstocks_tail);
        let pre_engine_buffer_gas = compute_moose_pre_engine_buffer(abi_routes);
        let shared_depth_trigger_raw = compute_shared_depth_trigger(abi_routes);
        Ok(Self {
            token_in,
            token_out,
            max_input_be,
            quote_id,
            deadline,
            anchor_block_number: anchor.block_number,
            anchor_block_hash: anchor.block_hash,
            plan_signature,
            routes_abi_tail: Arc::from(routes_tail),
            xstocks_abi_tail: Arc::from(xstocks_tail),
            routes_hash: computed_routes_hash,
            xstocks_hash,
            pre_engine_buffer_gas,
            shared_depth_trigger_raw,
            surplus_fees: None,
        })
    }

    /// Updates anchor block, `quote_id`, `deadline`, and 97-byte `plan_signature` in place while
    /// preserving the shared pre-encoded `routes_abi_tail` and `xstocks_abi_tail`.
    #[inline]
    pub fn refresh_anchor(
        &mut self,
        block_number: u64,
        block_hash: [u8; 32],
        quote_id: [u8; 32],
        deadline: u64,
        plan_signature: [u8; 97],
    ) {
        self.anchor_block_number = block_number;
        self.anchor_block_hash = block_hash;
        self.quote_id = quote_id;
        self.deadline = deadline;
        self.plan_signature = plan_signature;
    }

    /// Verifies that `plan_signature[32..97]` recovers `expected_signer` over Moose's canonical
    /// `DirectSwapPolicy.planHash` for `(chain_id, aggregator)`.
    pub fn verify_signer(
        &self,
        chain_id: u64,
        aggregator: [u8; 20],
        expected_signer: [u8; 20],
    ) -> Result<()> {
        self.verify_anchor_signer(
            chain_id,
            aggregator,
            expected_signer,
            self.anchor_block_number,
            &self.anchor_block_hash,
            &self.quote_id,
            self.deadline,
            &self.plan_signature,
        )
    }

    /// Zero-allocation EIP-191 signer check for an incoming `anchor` refresh against this plan's
    /// immutable `(token_in, token_out, max_input_be, routes_hash, xstocks_hash)`.
    #[allow(clippy::too_many_arguments)]
    pub fn verify_anchor_signer(
        &self,
        chain_id: u64,
        aggregator: [u8; 20],
        expected_signer: [u8; 20],
        block_number: u64,
        block_hash: &[u8; 32],
        quote_id: &[u8; 32],
        deadline: u64,
        plan_signature: &[u8; 97],
    ) -> Result<()> {
        if plan_signature[..32] != self.max_input_be {
            bail!("Moose plan signature maxInput prefix mismatch");
        }
        let plan_hash = compute_moose_direct_plan_hash(
            chain_id,
            aggregator,
            self.token_in,
            self.token_out,
            &self.max_input_be,
            quote_id,
            deadline,
            block_number,
            block_hash,
            &self.routes_hash,
            &self.xstocks_hash,
        );
        let recovered = recover_moose_direct_plan_signer(&plan_hash, plan_signature)?;
        if recovered != expected_signer {
            bail!(
                "Moose depth plan signer {} != expected quoteSigner {}",
                format_address(&recovered),
                format_address(&expected_signer)
            );
        }
        Ok(())
    }

    /// Returns `true` when `amount_in_raw` satisfies Moose's `sharedDepthFits` heuristic
    /// requiring the 12,500,000 engine gas floor.
    #[inline]
    pub fn requires_shared_depth_gas(&self, amount_in_raw: u128) -> bool {
        self.shared_depth_trigger_raw
            .is_some_and(|(via_max, maker_direct_max)| {
                amount_in_raw > via_max && amount_in_raw - via_max >= maker_direct_max
            })
    }

    /// Encodes canonical `MooseAggregator.swapDirect(Trade, bytes)` calldata for any caller-chosen
    /// `(amount_in_raw, min_amount_out_raw, execution_gas)` using the pre-encoded tails.
    #[inline]
    pub fn encode_swap_direct(
        &self,
        amount_in_raw: u128,
        min_amount_out_raw: u128,
        execution_gas: u32,
    ) -> Vec<u8> {
        encode_moose_swap_direct_from_preencoded(
            self.token_in,
            self.token_out,
            amount_in_raw,
            min_amount_out_raw,
            &self.quote_id,
            self.deadline,
            self.anchor_block_number,
            &self.anchor_block_hash,
            execution_gas,
            &self.routes_abi_tail,
            &self.xstocks_abi_tail,
            &self.plan_signature,
        )
    }

    /// Encodes `PropAMMMooseTaker.executeMoosePlan(DirectPlan,bytes,uint256,uint32,uint256,uint256)`
    /// directly from the pre-encoded tails.
    #[inline]
    pub fn encode_taker_plan_calldata(
        &self,
        amount_in_raw: u128,
        execution_gas: u32,
        extra_spread_units: u64,
        min_amount_out_floor: u128,
    ) -> Vec<u8> {
        encode_moose_taker_plan_calldata_from_preencoded(
            self.token_in,
            self.token_out,
            &self.max_input_be,
            &self.quote_id,
            self.deadline,
            self.anchor_block_number,
            &self.anchor_block_hash,
            &self.routes_abi_tail,
            &self.xstocks_abi_tail,
            &self.plan_signature,
            amount_in_raw,
            execution_gas,
            extra_spread_units,
            min_amount_out_floor,
        )
    }

    /// Computes Moose's exact standalone `swapDirect` transaction gas for `(execution_gas, data)`.
    #[inline]
    pub fn estimate_moose_tx_gas(&self, execution_gas: u64, swap_direct_data: &[u8]) -> u64 {
        compute_moose_swap_direct_tx_gas(execution_gas, self.pre_engine_buffer_gas, swap_direct_data)
    }
}

/// Computes Moose's `preEngineBuffer(routes)` formula matching `moose-backend`:
/// `900_000 + 25_000 * linearLanes + 65_000 * quadraticLanes + 10_000 * extraMultiHopPools`.
pub fn compute_moose_pre_engine_buffer(routes: &[MooseAbiRoute]) -> u64 {
    let mut linear_lanes = 0u64;
    let mut quadratic_lanes = 0u64;
    let mut extra_pools = 0u64;
    for route in routes {
        if route.hops.len() == 1 {
            for pool in &route.hops[0].pools {
                if pool.curve.r2_wad_be != [0u8; 32] {
                    quadratic_lanes += 1;
                } else {
                    linear_lanes += 1;
                }
            }
            continue;
        }
        if route.curve.r2_wad_be != [0u8; 32] {
            quadratic_lanes += 1;
        } else {
            linear_lanes += 1;
        }
        let route_pools: u64 = route.hops.iter().map(|h| h.pools.len() as u64).sum();
        if route_pools > 1 {
            extra_pools += route_pools - 1;
        }
    }
    900_000u64
        .saturating_add(linear_lanes.saturating_mul(25_000))
        .saturating_add(quadratic_lanes.saturating_mul(65_000))
        .saturating_add(extra_pools.saturating_mul(10_000))
}

/// Mirrors `moose-backend`'s `sharedDepthFits(routes, amount)` trigger condition.
/// Returns `Some((via_max_input, direct_maker_max_input))` when the two-route structure matches.
pub fn compute_shared_depth_trigger(routes: &[MooseAbiRoute]) -> Option<(u128, u128)> {
    if routes.len() != 2 {
        return None;
    }
    let (direct, via) = if routes[1].hops.len() == 1 {
        (&routes[1], &routes[0])
    } else {
        (&routes[0], &routes[1])
    };
    if direct.hops.len() != 1 || direct.hops[0].pools.len() < 2 || via.hops.len() < 2 {
        return None;
    }
    let first = &direct.hops[0];
    let last = via.hops.last()?;
    if first.token_out != last.token_out || last.pools.is_empty() {
        return None;
    }
    let mut total = 0u128;
    let mut maker = &last.pools[0];
    let mut maker_cap = uint256_be_to_u128(&maker.curve.max_input_be).unwrap_or(u128::MAX);
    for p in &last.pools {
        let cap = uint256_be_to_u128(&p.curve.max_input_be).unwrap_or(u128::MAX);
        total = total.saturating_add(cap);
        if cap > maker_cap {
            maker = p;
            maker_cap = cap;
        }
    }
    let half_total = total >> 1;
    let mut expected_data = [0u8; 32];
    expected_data[31] = 1;
    if maker_cap <= half_total || maker.data.as_slice() != expected_data.as_slice() {
        return None;
    }
    let via_max = uint256_be_to_u128(&via.curve.max_input_be)?;
    let direct_max = uint256_be_to_u128(&direct.curve.max_input_be).unwrap_or(u128::MAX);
    let mut min_matching: Option<u128> = None;
    for p in &first.pools {
        if p.dex == maker.dex && p.pool == maker.pool && p.data == maker.data {
            let p_cap = uint256_be_to_u128(&p.curve.max_input_be).unwrap_or(u128::MAX);
            if p_cap <= direct_max {
                min_matching = Some(min_matching.map_or(p_cap, |cur| cur.min(p_cap)));
            }
        }
    }
    Some((via_max, min_matching?))
}

/// Provenance, freshness, gas-band, and signed executable plan metadata attached to
/// [`MooseDepthSnapshot`]s received over `POST /v1/depth/stream`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MooseDepthStreamMeta {
    pub material_id: [u8; 32],
    pub routes_hash: [u8; 32],
    pub anchor_block_hash: [u8; 32],
    pub anchor_head_time_unix_ms: u64,
    /// Block number at which the underlying routes/curves (`material_id`) were received on a full
    /// `depth` event (held steady across `anchor`-only refreshes).
    pub book_block: u64,
    pub max_input_raw: u128,
    pub gas_bands: Vec<MooseGasBand>,
    /// Pre-encoded, cryptographically verified executable `DirectPlan` ready for synchronous
    /// `MooseAggregator.swapDirect` execution on Core (zero `/v1/quote` HTTP round-trip).
    pub executable_plan: Option<MooseExecutablePlan>,
}

/// Immutable, shared Moose liquidity-depth & executable-plan snapshot constructed once on the
/// background depth-stream task.
///
/// Bundles depth lanes, raw routes, gas bands, `simulation_block`, and the pre-encoded
/// [`MooseExecutablePlan`] into a single coherent object so `EngineCore` caches updates with one
/// `Arc::clone` (zero nested `Vec` cloning on the hot thread).
#[derive(Clone, Debug, Default)]
pub struct MooseDepthSnapshot {
    pub lanes: Vec<MooseLaneDepth>,
    /// Raw Moose routes (with per-hop `[u8; 20]` pool addresses and per-pool curves) preserved from
    /// `/v1/depth/stream`. May contain duplicate addresses across routes and pools excluded from
    /// sizing (such as the operator's own `PropAMM`).
    pub routes: Vec<MooseRoute>,
    /// Canonical anchor block number (`0` if synthetic/unset).
    pub simulation_block: u64,
    pub est_tx_gas: u64,
    pub est_execution_gas: u64,
    /// Stream metadata & signed executable `DirectPlan` populated from `POST /v1/depth/stream`.
    pub stream: Option<MooseDepthStreamMeta>,
}

impl MooseDepthSnapshot {
    /// Zero-allocation iterator over every `[u8; 20]` pool address appearing across all raw routes
    /// and hops in this snapshot (may yield duplicates and includes pools excluded from sizing).
    #[inline]
    pub fn pool_addresses(&self) -> impl Iterator<Item = [u8; 20]> + '_ {
        self.routes
            .iter()
            .flat_map(|r| r.hops.iter())
            .flat_map(|h| h.pools.iter())
            .map(|p| p.pool)
    }

    /// Block number at which the underlying routes/curves last changed (`stream.book_block`, or
    /// `simulation_block` for synthetic snapshots).
    #[inline]
    pub fn book_block(&self) -> u64 {
        self.stream
            .as_ref()
            .map_or(self.simulation_block, |s| s.book_block)
    }

    /// Returns the streamed anchor block timestamp in Unix milliseconds (`None` if unset).
    #[inline]
    pub fn anchor_head_time_unix_ms(&self) -> Option<u64> {
        self.stream
            .as_ref()
            .map(|s| s.anchor_head_time_unix_ms)
            .filter(|&ts| ts > 0)
    }

    /// Returns the pre-encoded signed executable `DirectPlan` when available.
    #[inline]
    pub fn executable_plan(&self) -> Option<&MooseExecutablePlan> {
        self.stream
            .as_ref()
            .and_then(|s| s.executable_plan.as_ref())
    }

    /// Returns the signed execution deadline in Unix seconds when available.
    #[inline]
    pub fn deadline(&self) -> Option<u64> {
        self.executable_plan().map(|p| p.deadline).filter(|&d| d > 0)
    }

    /// Returns Moose's advertised direction-wide raw input capacity (`maxInput`) when set.
    #[inline]
    pub fn direction_max_input_raw(&self) -> Option<u128> {
        self.stream
            .as_ref()
            .map(|s| s.max_input_raw)
            .filter(|&m| m > 0)
    }

    /// Selects the raw engine gas limit for `amount_in_raw` from streamed `gasBands` (first band
    /// covering `amount_in_raw`). Returns `None` if `amount_in_raw` exceeds `max_input_raw` or
    /// exceeds every available gas band.
    #[inline]
    pub fn estimate_engine_gas_for(&self, amount_in_raw: u128) -> Option<u64> {
        let meta = self.stream.as_ref()?;
        if meta.max_input_raw > 0 && amount_in_raw > meta.max_input_raw {
            return None;
        }
        meta.gas_bands
            .iter()
            .find(|b| b.max_input_raw >= amount_in_raw)
            .map(|b| b.gas_limit)
    }

    /// Selects the final `Trade.executionGas` for `amount_in_raw` from streamed `gasBands`,
    /// applying optional percentage headroom without the shared-depth gas
    /// floor, and strict `[min_gas, max_gas]` clamping within `[500_000, 20_000_000]`.
    #[inline]
    pub fn select_execution_gas_for(
        &self,
        amount: u128,
        headroom: f64,
        min: u64,
        max: u64,
    ) -> Option<u32> {
        self.execution_gas_for(amount, headroom, min, max, false)
    }
    pub fn execution_gas_for(
        &self,
        amount_in_raw: u128,
        headroom_pct: f64,
        min_gas: u64,
        max_gas: u64,
        shared_depth: bool,
    ) -> Option<u32> {
        let base_gas = self.estimate_engine_gas_for(amount_in_raw)?;
        let scaled = if headroom_pct.is_finite() && headroom_pct > 0.0 {
            ((base_gas as f64) * (1.0 + headroom_pct / 100.0))
                .ceil()
                .clamp(0.0, MOOSE_MAX_EXECUTION_GAS as f64) as u64
        } else {
            base_gas
        };
        let with_shared_floor = if shared_depth
            && self
                .executable_plan()
                .is_some_and(|p| p.requires_shared_depth_gas(amount_in_raw))
        {
            scaled.max(MOOSE_SHARED_DEPTH_EXECUTION_GAS)
        } else {
            scaled
        };
        let lo = min_gas.clamp(MOOSE_MIN_EXECUTION_GAS, MOOSE_MAX_EXECUTION_GAS);
        let hi = max_gas.clamp(lo, MOOSE_MAX_EXECUTION_GAS);
        Some(with_shared_floor.clamp(lo, hi) as u32)
    }
}

impl MooseClient {
    pub fn new(
        base_url: String,
        expected_aggregator: [u8; 20],
        expected_chain_id: u64,
    ) -> Result<Self> {
        Self::with_timeout(
            base_url,
            expected_aggregator,
            expected_chain_id,
            Duration::from_millis(2500),
        )
    }

    /// Creates a `MooseClient` with an explicit per-request HTTP timeout.
    pub fn with_timeout(
        base_url: String,
        expected_aggregator: [u8; 20],
        expected_chain_id: u64,
        timeout: Duration,
    ) -> Result<Self> {
        let trimmed = base_url.trim().trim_end_matches('/').to_owned();
        if trimmed.is_empty() {
            bail!("taker.moose_api_url cannot be empty");
        }
        let http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .gzip(true)
            .timeout(timeout)
            .build()?;
        let header_timeout = timeout;
        let stream_http = reqwest::Client::builder()
            .tcp_nodelay(true)
            .gzip(true)
            .connect_timeout(header_timeout)
            .build()?;
        Ok(Self {
            base_url: trimmed,
            expected_aggregator,
            expected_chain_id,
            http,
            stream_http,
            header_timeout,
            fees: Arc::new(AtomicU32::new(u32::MAX)),
            wrapped_native: Arc::new(Mutex::new(None)),
            quote_signer: Arc::new(Mutex::new(None)),
            direct_swap_policy: Arc::new(Mutex::new(None)),
            config_verified: Arc::new(AtomicBool::new(false)),
        })
    }

    #[inline]
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    #[inline]
    pub fn expected_aggregator(&self) -> [u8; 20] {
        self.expected_aggregator
    }

    #[inline]
    pub fn expected_chain_id(&self) -> u64 {
        self.expected_chain_id
    }

    #[inline]
    pub(crate) fn stream_http(&self) -> &reqwest::Client {
        &self.stream_http
    }

    #[inline]
    pub(crate) fn header_timeout(&self) -> Duration {
        self.header_timeout
    }

    /// Returns the wrapped native token address (WMON) learned from `GET /v1/config`, if available.
    pub fn wrapped_native(&self) -> Option<[u8; 20]> {
        *self
            .wrapped_native
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Returns the authorized `quoteSigner` address learned from `GET /v1/config`, if available.
    pub fn quote_signer(&self) -> Option<[u8; 20]> {
        *self.quote_signer.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Returns the `DirectSwapPolicy` address learned from `GET /v1/config`, if available.
    pub fn direct_swap_policy(&self) -> Option<[u8; 20]> {
        *self
            .direct_swap_policy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
    }

    /// Returns live `(surplus_fee_bps, surplus_fee_cap_bps)` populated from `GET /v1/config`.
    pub fn surplus_fee_params(&self) -> Option<(u16, u16)> {
        let value = self.fees.load(Ordering::Acquire);
        (value != u32::MAX).then_some(((value >> 16) as u16, value as u16))
    }

    pub fn is_config_verified(&self) -> bool {
        self.config_verified.load(Ordering::Relaxed)
    }

    /// Clears `config_verified` so the next depth-stream reconnect re-fetches `GET /v1/config`
    /// (for example after a `quoteSigner` rotation).
    pub fn invalidate_config_verification(&self) {
        self.config_verified.store(false, Ordering::Relaxed);
        self.fees.store(u32::MAX, Ordering::Release);
    }

    pub fn set_surplus_fee_params(&self, fee_bps: u16, cap_bps: u16) {
        if fee_bps > 10000 || cap_bps > 10000 {
            self.invalidate_config_verification();
            return;
        }
        self.fees.store(
            u32::from(fee_bps) << 16 | u32::from(cap_bps),
            Ordering::Release,
        );
        self.config_verified.store(true, Ordering::Relaxed);
    }

    /// Sets the expected `quoteSigner` explicitly (primarily for deterministic integration tests).
    pub fn set_quote_signer(&self, signer: Option<[u8; 20]>) {
        *self.quote_signer.lock().unwrap_or_else(|p| p.into_inner()) = signer;
    }

    /// Calls `GET /v1/config` and verifies that the live Moose API matches our configured
    /// `chain_id` and `moose_aggregator_address`, caching `wrappedNative`, `quoteSigner`,
    /// `directSwapPolicy`, and `surplusFee*` parameters.
    pub async fn verify_config(&self) -> Result<MooseConfigResponse> {
        self.invalidate_config_verification();
        let url = format!("{}/v1/config", self.base_url);
        let resp = self
            .http
            .get(&url)
            .send()
            .await
            .with_context(|| format!("Moose GET {url} transport error"))?;
        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            bail!("Moose GET {url} returned HTTP {status}: {body}");
        }
        let cfg: MooseConfigResponse = resp
            .json()
            .await
            .context("failed to parse Moose /v1/config")?;
        if cfg.chain_id != self.expected_chain_id {
            bail!(
                "Moose /v1/config chainId {} != configured chain_id {}",
                cfg.chain_id,
                self.expected_chain_id
            );
        }
        let agg = parse_address(&cfg.aggregator.address)?;
        let spender = parse_address(&cfg.spender)?;
        if agg != self.expected_aggregator || spender != self.expected_aggregator {
            bail!(
                "Moose /v1/config aggregator/spender ({}, {}) != configured taker.moose_aggregator_address {}",
                cfg.aggregator.address,
                cfg.spender,
                format_address(&self.expected_aggregator)
            );
        }
        let (Some(fee), Some(cap)) = (cfg.surplus_fee_bps, cfg.surplus_fee_cap_bps) else {
            bail!("missing Moose surplus fee parameters");
        };
        if fee > 10_000 || cap > 10_000 {
            bail!("invalid Moose surplus fee basis points");
        }
        if let Some(wn) = cfg.wrapped_native.as_ref()
            && let Ok(addr) = parse_address(&wn.address)
            && addr != [0u8; 20]
        {
            *self
                .wrapped_native
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(addr);
        }
        if let Some(qs) = cfg.quote_signer.as_deref() {
            let addr = parse_address(qs).context("invalid quoteSigner in Moose /v1/config")?;
            if addr == [0u8; 20] {
                bail!("Moose /v1/config returned zero quoteSigner");
            }
            *self.quote_signer.lock().unwrap_or_else(|p| p.into_inner()) = Some(addr);
        }
        if let Some(dsp) = cfg.direct_swap_policy.as_ref()
            && let Ok(addr) = parse_address(&dsp.address)
            && addr != [0u8; 20]
        {
            *self
                .direct_swap_policy
                .lock()
                .unwrap_or_else(|p| p.into_inner()) = Some(addr);
        }
        self.set_surplus_fee_params(fee, cap);
        Ok(cfg)
    }
}

/// Strictly parses executable Moose routes from `POST /v1/depth/stream` into BOTH:
/// - `Vec<MooseRoute>` for fast depth-lane extraction and baseline fee modeling, and
/// - `Vec<MooseAbiRoute>` preserving exact 256-bit curve words, `dex`, `inputTarget`, `codeHash`,
///   and `data` for canonical ABI encoding and `routesHash` cryptographic verification.
///
/// Fails closed (`Err`) on any missing or malformed field so corrupted/partial routes can never
/// slip through or bypass `exclude_pool` filtering.
pub(crate) fn parse_executable_routes(
    raw_routes: Vec<RawMooseRoute>,
) -> Result<(Vec<MooseRoute>, Vec<MooseAbiRoute>)> {
    if raw_routes.is_empty() {
        bail!("Moose executable depth routes cannot be empty");
    }
    let mut routes = Vec::with_capacity(raw_routes.len());
    let mut abi_routes = Vec::with_capacity(raw_routes.len());
    for (r_idx, r) in raw_routes.into_iter().enumerate() {
        let (r_curve, r_abi_curve) =
            parse_executable_curve(&r.curve).with_context(|| format!("route[{r_idx}] curve"))?;
        if r.hops.is_empty() {
            bail!("route[{r_idx}] has no hops");
        }
        let mut hops = Vec::with_capacity(r.hops.len());
        let mut abi_hops = Vec::with_capacity(r.hops.len());
        for (h_idx, h) in r.hops.into_iter().enumerate() {
            let hop_token_in = parse_required_address(&h.token_in)
                .with_context(|| format!("route[{r_idx}].hops[{h_idx}].tokenIn"))?;
            let hop_token_out = parse_required_address(&h.token_out)
                .with_context(|| format!("route[{r_idx}].hops[{h_idx}].tokenOut"))?;
            if h.pools.is_empty() {
                bail!("route[{r_idx}].hops[{h_idx}] has no pools");
            }
            let mut pools = Vec::with_capacity(h.pools.len());
            let mut abi_pools = Vec::with_capacity(h.pools.len());
            for (p_idx, p) in h.pools.into_iter().enumerate() {
                let pool_addr = parse_address(&p.pool)
                    .with_context(|| format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].pool"))?;
                let dex_addr = parse_required_address(&p.dex)
                    .with_context(|| format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].dex"))?;
                let input_target = parse_required_address(&p.input_target).with_context(|| {
                    format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].inputTarget")
                })?;
                let code_hash = parse_required_hash32(&p.code_hash).with_context(|| {
                    format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].codeHash")
                })?;
                let data = parse_required_hex_bytes(&p.data).with_context(|| {
                    format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].data")
                })?;
                let (c, abi_c) = parse_executable_curve(&p.curve).with_context(|| {
                    format!("route[{r_idx}].hops[{h_idx}].pools[{p_idx}].curve")
                })?;
                pools.push(MooseRoutePool {
                    pool: pool_addr,
                    curve: c,
                    dex: Some(dex_addr),
                    input_target: Some(input_target),
                });
                abi_pools.push(MooseAbiPool {
                    dex: dex_addr,
                    pool: pool_addr,
                    input_target,
                    code_hash,
                    data,
                    curve: abi_c,
                });
            }
            hops.push(MooseRouteHop {
                token_in: Some(hop_token_in),
                token_out: Some(hop_token_out),
                pools,
            });
            abi_hops.push(MooseAbiHop {
                token_in: hop_token_in,
                token_out: hop_token_out,
                pools: abi_pools,
            });
        }
        routes.push(MooseRoute {
            curve: r_curve,
            hops,
        });
        abi_routes.push(MooseAbiRoute {
            hops: abi_hops,
            curve: r_abi_curve,
        });
    }
    Ok((routes, abi_routes))
}

/// Extracts depth-only `MooseLaneDepth` profiles from Moose routes, stripping stale absolute `r0Wad`
/// spot prices while preserving each lane's relative starting offset below the best surviving lane
/// (`(r0_best - r0_i) / r0_best`), excluding any 1-hop pool or multi-hop route touching `exclude_pool`
/// (our own PropAMM), and sorting lanes ascending by `start_offset_wad` so top-tier depth fills first.
pub fn extract_depth_lanes(
    routes: &[MooseRoute],
    token_in_decimals: u8,
    exclude_pool: [u8; 20],
) -> Vec<MooseLaneDepth> {
    let mut raw_curves = Vec::new();
    for route in routes {
        if route.hops.len() == 1 {
            // Clear all external siblings at the marginal rate for the shared capacity.
            let mut ext_pools: Vec<&MooseCurveRaw> = route.hops[0]
                .pools
                .iter()
                .filter(|p| p.pool != exclude_pool && p.curve.max_input_raw > 0)
                .map(|p| &p.curve)
                .collect();
            let cap = route.curve.max_input_raw;
            if cap == 0 || ext_pools.is_empty() {
                continue;
            }
            let sum = ext_pools
                .iter()
                .fold(0u128, |n, c| n.saturating_add(c.max_input_raw));
            if sum <= cap {
                raw_curves.extend(ext_pools.into_iter().cloned());
                continue;
            }
            let mut lo = 0.;
            let mut hi = ext_pools.iter().map(|c| raw_spot(c, 1.)).fold(0., f64::max);
            for _ in 0..64 {
                let mid = (lo + hi) * 0.5;
                if ext_pools
                    .iter()
                    .map(|c| curve_allocation(c, mid, 1.))
                    .sum::<f64>()
                    < cap as f64
                {
                    hi = mid;
                } else {
                    lo = mid;
                }
            }
            // At a flat marginal, allocate the residual among tied pools only.
            ext_pools.sort_by(|a, b| raw_spot(b, 1.).total_cmp(&raw_spot(a, 1.)));
            let mut remaining = cap;
            let start = raw_curves.len();
            for c in &ext_pools {
                let mut curve = (*c).clone();
                curve.max_input_raw = (curve_allocation(c, hi, 1.).floor() as u128).min(remaining);
                remaining -= curve.max_input_raw;
                raw_curves.push(curve);
            }
            for (curve, c) in raw_curves[start..].iter_mut().zip(ext_pools) {
                let at_low = (curve_allocation(c, lo, 1.).ceil() as u128).min(c.max_input_raw);
                let add = remaining.min(at_low.saturating_sub(curve.max_input_raw));
                curve.max_input_raw += add;
                remaining -= add;
            }
        } else if !route.hops.is_empty() {
            let touches_self = route
                .hops
                .iter()
                .any(|h| h.pools.iter().any(|p| p.pool == exclude_pool));
            if touches_self {
                continue;
            }
            raw_curves.push(route.curve.clone());
        }
    }

    let best_r0 = raw_curves
        .iter()
        .map(|c| c.r0_wad)
        .filter(|r| r.is_finite() && *r > 0.0)
        .fold(0.0f64, f64::max);
    if best_r0 <= 0.0 {
        return Vec::new();
    }

    let mut lanes: Vec<MooseLaneDepth> = raw_curves
        .iter()
        .filter_map(|c| extract_depth_lane_with_offset(c, token_in_decimals, best_r0))
        .collect();
    lanes.sort_by_key(|l| l.start_offset_wad);
    lanes
}

fn raw_spot(c: &MooseCurveRaw, scale: f64) -> f64 {
    c.r0_wad / 1e18 * c.output_scale.unwrap_or(scale) / c.input_scale
}
fn curve_allocation(c: &MooseCurveRaw, w: f64, scale: f64) -> f64 {
    let drop = c.r0_wad - w * c.input_scale / c.output_scale.unwrap_or(scale) * 1e18;
    if drop < 0.0 {
        return 0.0;
    }
    carlo_core::taker::marginal_allocation(
        (-c.r1_wad).max(0.),
        -c.r2_wad,
        drop,
        c.max_input_raw as f64 / c.input_scale,
    ) * c.input_scale
}

/// Evaluates Moose's canonical signed-curve baseline (`_quotedOutput(trade.routes, amountIn)`)
/// in human `token_out` units, strictly for computing Moose's `SurplusFee` protocol fee drag.
/// NEVER use this baseline as a market price signal!
pub fn estimate_signed_baseline_human(
    routes: &[MooseRoute],
    token_out_decimals: u8,
    amount_in_raw: u128,
) -> Option<f64> {
    if routes.is_empty() || amount_in_raw == 0 {
        return None;
    }
    let out_token_scale = 10f64.powi(i32::from(token_out_decimals));
    let mut curves: Vec<MooseCurveRaw> = Vec::new();
    for route in routes {
        if route.hops.len() == 1 && !route.hops[0].pools.is_empty() {
            for p in &route.hops[0].pools {
                let mut c = p.curve.clone();
                c.max_input_raw = c.max_input_raw.min(route.curve.max_input_raw);
                if c.max_input_raw > 0 && c.input_scale > 0.0 && c.r0_wad > 0.0 {
                    curves.push(c);
                }
            }
        } else if route.curve.max_input_raw > 0
            && route.curve.input_scale > 0.0
            && route.curve.r0_wad > 0.0
        {
            curves.push(route.curve.clone());
        }
    }
    if curves.is_empty() {
        return None;
    }

    let curve_out_human = |c: &MooseCurveRaw, x_raw: f64| -> f64 {
        if x_raw <= 0.0 {
            return 0.0;
        }
        let x = x_raw / c.input_scale;
        let y_wad = x * (c.r0_wad + 0.5 * c.r1_wad * x + (1.0 / 6.0) * c.r2_wad * x * x);
        if !y_wad.is_finite() || y_wad <= 0.0 {
            return 0.0;
        }
        let c_out_scale = c.output_scale.unwrap_or(out_token_scale);
        (y_wad / 1e18) * (c_out_scale / out_token_scale)
    };

    let total_raw = amount_in_raw as f64;
    if curves.len() == 1 {
        let cap = curves[0].max_input_raw as f64;
        return Some(curve_out_human(&curves[0], total_raw.min(cap)));
    }

    // Waterfill by raw marginal rate `m(x_raw) = (r0 + r1*x + 0.5*r2*x^2) * (out_scale / in_scale)`
    let raw_r0 = |c: &MooseCurveRaw| raw_spot(c, out_token_scale);
    let alloc_at_waterline = |c: &MooseCurveRaw, w: f64| curve_allocation(c, w, out_token_scale);
    let max_w = curves.iter().map(raw_r0).fold(0.0f64, f64::max);
    if max_w <= 0.0 {
        return None;
    }
    let mut lo = 0.0f64;
    let mut hi = max_w;
    for _ in 0..32 {
        let mid = 0.5 * (lo + hi);
        let sum: f64 = curves.iter().map(|c| alloc_at_waterline(c, mid)).sum();
        if sum < total_raw {
            hi = mid;
        } else {
            lo = mid;
        }
    }

    let mut remaining = total_raw;
    let mut total_out_human = 0.0f64;
    // Order highest starting rate first so tie-breaking at flat waterlines fills best lanes first.
    let mut order: Vec<usize> = (0..curves.len()).collect();
    order.sort_by(|&a, &b| raw_r0(&curves[b]).total_cmp(&raw_r0(&curves[a])));
    for idx in order {
        if remaining <= 0.0 {
            break;
        }
        let c = &curves[idx];
        let alloc = alloc_at_waterline(c, lo).min(remaining);
        if alloc > 0.0 {
            remaining -= alloc;
            total_out_human += curve_out_human(c, alloc);
        }
    }
    Some(total_out_human)
}

fn parse_required_address(v: &Value) -> Result<[u8; 20]> {
    let s = v.as_str().ok_or_else(|| anyhow!("expected address string"))?;
    parse_address(s)
}

fn parse_required_hash32(v: &Value) -> Result<[u8; 32]> {
    let s = v.as_str().ok_or_else(|| anyhow!("expected bytes32 hex string"))?;
    let clean = s
        .trim()
        .strip_prefix("0x")
        .or_else(|| s.trim().strip_prefix("0X"))
        .unwrap_or(s.trim());
    if clean.len() != 64 {
        bail!("invalid bytes32 hex length: {}", clean.len());
    }
    let mut out = [0u8; 32];
    hex::decode_to_slice(clean, &mut out)?;
    Ok(out)
}

fn parse_required_hex_bytes(v: &Value) -> Result<Vec<u8>> {
    let s = v.as_str().ok_or_else(|| anyhow!("expected hex bytes string"))?;
    let trimmed = s.trim();
    let clean = trimmed
        .strip_prefix("0x")
        .or_else(|| trimmed.strip_prefix("0X"))
        .ok_or_else(|| anyhow!("hex bytes must be 0x-prefixed"))?;
    if clean.is_empty() {
        return Ok(Vec::new());
    }
    Ok(hex::decode(clean)?)
}

fn value_as_numeric_str(v: &Value) -> Result<std::borrow::Cow<'_, str>> {
    match v {
        Value::String(s) => Ok(std::borrow::Cow::Borrowed(s.as_str())),
        Value::Number(n) => Ok(std::borrow::Cow::Owned(n.to_string())),
        _ => bail!("expected decimal/hex numeric string or JSON integer"),
    }
}

fn parse_uint256_value(v: &Value) -> Result<[u8; 32]> {
    let s = value_as_numeric_str(v)?;
    parse_uint256_be(&s)
}

fn parse_int256_value(v: &Value) -> Result<[u8; 32]> {
    let s = value_as_numeric_str(v)?;
    parse_int256_be(&s)
}

fn parse_executable_curve(raw: &RawMooseCurve) -> Result<(MooseCurveRaw, MooseAbiCurve)> {
    let input_scale_be = parse_uint256_value(&raw.input_scale)?;
    let output_scale_val = raw
        .output_scale
        .as_ref()
        .ok_or_else(|| anyhow!("missing outputScale in executable Moose curve"))?;
    let output_scale_be = parse_uint256_value(output_scale_val)?;
    let r0_wad_be = parse_int256_value(&raw.r0_wad)?;
    let r1_wad_be = parse_int256_value(&raw.r1_wad)?;
    let r2_wad_be = parse_int256_value(&raw.r2_wad)?;
    let max_input_be = parse_uint256_value(&raw.max_input)?;

    let curve_raw = MooseCurveRaw {
        input_scale: parse_f64_value(&raw.input_scale)?,
        output_scale: Some(parse_f64_value(output_scale_val)?).filter(|s| s.is_finite() && *s > 0.0),
        r0_wad: parse_f64_value(&raw.r0_wad)?,
        r1_wad: parse_f64_value(&raw.r1_wad)?,
        r2_wad: parse_f64_value(&raw.r2_wad)?,
        max_input_raw: uint256_be_to_u128(&max_input_be).unwrap_or(u128::MAX),
    };
    let abi_curve = MooseAbiCurve {
        input_scale_be,
        output_scale_be,
        r0_wad_be,
        r1_wad_be,
        r2_wad_be,
        max_input_be,
    };
    Ok((curve_raw, abi_curve))
}

fn parse_f64_value(v: &Value) -> Result<f64> {
    match v {
        Value::Number(n) => n.as_f64().ok_or_else(|| anyhow!("non-f64 JSON number")),
        Value::String(s) => {
            let t = s.trim();
            if let Some(hex_part) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
                let u = u128::from_str_radix(hex_part, 16)?;
                Ok(u as f64)
            } else {
                Ok(t.parse::<f64>()?)
            }
        }
        _ => bail!("expected number or numeric string"),
    }
}

pub(crate) fn parse_u128_value(v: &Value) -> Result<u128> {
    match v {
        Value::Number(n) => n
            .as_u64()
            .map(u128::from)
            .ok_or_else(|| anyhow!("expected unsigned integer")),
        Value::String(s) => {
            let t = s.trim();
            if let Some(hex_part) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
                if hex_part.is_empty() {
                    return Ok(0);
                }
                Ok(u128::from_str_radix(hex_part, 16)?)
            } else {
                Ok(t.parse::<u128>()?)
            }
        }
        Value::Null => Ok(0),
        _ => bail!("expected u128 JSON value"),
    }
}

pub(crate) fn parse_u64_value(v: &Value) -> Result<u64> {
    Ok(u64::try_from(parse_u128_value(v)?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_fee_and_explicit_zero_are_distinct() {
        let client = MooseClient::new("http://127.0.0.1".into(), [1; 20], 143).unwrap();
        assert!(client.surplus_fee_params().is_none());
        client.set_surplus_fee_params(0, 0);
        assert_eq!(client.surplus_fee_params(), Some((0, 0)));
        client.invalidate_config_verification();
        assert!(client.surplus_fee_params().is_none());
        client.set_surplus_fee_params(300, 10001);
        assert!(!client.is_config_verified());
        assert!(client.surplus_fee_params().is_none());
    }
    #[test]
    fn shared_one_hop_route_capacity_is_never_multiplied_across_sibling_pools() {
        let mut route = MooseRoute {
            curve: MooseCurveRaw {
                input_scale: 1e18,
                output_scale: Some(1e6),
                max_input_raw: 15_000_000_000_000_000_000_000,
                r0_wad: 0.05 * 1e18,
                r1_wad: 0.0,
                r2_wad: 0.0,
            },
            hops: vec![MooseRouteHop {
                token_in: None,
                token_out: None,
                pools: vec![
                    MooseRoutePool {
                        pool: [0x11; 20],
                        curve: MooseCurveRaw {
                            input_scale: 1e18,
                            output_scale: Some(1e6),
                            max_input_raw: 15_000_000_000_000_000_000_000,
                            r0_wad: 0.0501 * 1e18,
                            r1_wad: 0.0,
                            r2_wad: 0.0,
                        },
                        dex: None,
                        input_target: None,
                    },
                    MooseRoutePool {
                        pool: [0x22; 20],
                        curve: MooseCurveRaw {
                            input_scale: 1e18,
                            output_scale: Some(1e6),
                            max_input_raw: 15_000_000_000_000_000_000_000,
                            r0_wad: 0.0500 * 1e18,
                            r1_wad: 0.0,
                            r2_wad: 0.0,
                        },
                        dex: None,
                        input_target: None,
                    },
                ],
            }],
        };

        let lanes = extract_depth_lanes(std::slice::from_ref(&route), 18, [0xaa; 20]);
        let total_cap: u128 = lanes.iter().map(|l| l.max_input_raw).sum();
        assert_eq!(
            total_cap, 15_000_000_000_000_000_000_000,
            "flattened sibling pools must never exceed shared route.curve.max_input_raw"
        );
        // A slightly better spot cannot consume the whole shared capacity
        // when its marginal crosses the flat sibling before the limit.
        route.hops[0].pools[0].curve.r1_wad = -1e12;
        let split = extract_depth_lanes(std::slice::from_ref(&route), 18, [0xaa; 20]);
        assert_eq!(split.len(), 2);
        assert!(split.iter().all(|l| l.max_input_raw > 0));
        assert_eq!(
            split.iter().map(|l| l.max_input_raw).sum::<u128>(),
            route.curve.max_input_raw
        );
    }

    #[test]
    fn signed_baseline_matches_moose_surplus_fee_and_excludes_self_pool_in_depth_lanes() {
        let usdc = [0x75; 20];
        let wmon = [0x3b; 20];
        let mid = [0x44; 20];
        let self_amm = [0xaa; 20];
        let raw_routes: Vec<RawMooseRoute> = serde_json::from_str(&format!(
            r#"[
                {{
                    "curve": {{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"123593537699060843312","r1Wad":"0","r2Wad":"-2122907807","maxInput":"83517562068"}},
                    "hops": [{{
                        "tokenIn": "{usdc_s}",
                        "tokenOut": "{wmon_s}",
                        "pools": [
                            {{
                                "dex": "0x1111111111111111111111111111111111111111",
                                "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                "inputTarget": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                "codeHash": "0x{ch}",
                                "data": "0x01",
                                "curve": {{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"123568965587029467249","r1Wad":"-14419659196258","r2Wad":"0","maxInput":"3471683793"}}
                            }},
                            {{
                                "dex": "0x1111111111111111111111111111111111111111",
                                "pool": "{self_s}",
                                "inputTarget": "{self_s}",
                                "codeHash": "0x{ch}",
                                "data": "0x01",
                                "curve": {{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"123568965587029467249","r1Wad":"-1000000000000","r2Wad":"0","maxInput":"50000000000"}}
                            }}
                        ]
                    }}]
                }},
                {{
                    "curve": {{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"123557203396925382936","r1Wad":"-20296391573884","r2Wad":"0","maxInput":"1883234648"}},
                    "hops": [
                        {{
                            "tokenIn": "{usdc_s}",
                            "tokenOut": "{mid_s}",
                            "pools": [{{
                                "dex": "0x1111111111111111111111111111111111111111",
                                "pool": "0xe153201e40f50ebc9da7be3aa9c419f185c97f44",
                                "inputTarget": "0xe153201e40f50ebc9da7be3aa9c419f185c97f44",
                                "codeHash": "0x{ch}",
                                "data": "0x",
                                "curve": {{"inputScale":"1000000","outputScale":"1000000","r0Wad":"931925716226240215","r1Wad":"-11807406689","r2Wad":"0","maxInput":"20822286604"}}
                            }}]
                        }},
                        {{
                            "tokenIn": "{mid_s}",
                            "tokenOut": "{wmon_s}",
                            "pools": [{{
                                "dex": "0x1111111111111111111111111111111111111111",
                                "pool": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                "inputTarget": "0x80c74517bcc2d67ffe02d3ed886796272f647210",
                                "codeHash": "0x{ch}",
                                "data": "0x",
                                "curve": {{"inputScale":"1000000","outputScale":"1000000000000000000","r0Wad":"132582675332271763207","r1Wad":"-21569722016551","r2Wad":"0","maxInput":"6509266391"}}
                            }}]
                        }}
                    ]
                }}
            ]"#,
            usdc_s = format_address(&usdc),
            wmon_s = format_address(&wmon),
            mid_s = format_address(&mid),
            self_s = format_address(&self_amm),
            ch = hex::encode([0x33u8; 32]),
        ))
        .unwrap();

        let (routes, abi_routes) = parse_executable_routes(raw_routes).unwrap();
        assert_eq!(routes.len(), 2);
        assert_eq!(abi_routes.len(), 2);

        // Buffer: 900k + 2 linear direct pools (50k) + 1 linear multi-hop route (25k) + 1 extra pool (10k) = 985_000
        assert_eq!(compute_moose_pre_engine_buffer(&abi_routes), 985_000);

        let lanes = extract_depth_lanes(&routes, 6, self_amm);
        assert_eq!(lanes.len(), 2);
        assert_eq!(lanes[0].max_input_raw, 3_471_683_793);
        assert_eq!(lanes[0].start_offset_wad, 0);
        assert_eq!(lanes[1].max_input_raw, 1_883_234_648);
        assert!(lanes[1].start_offset_wad > 0);

        let baseline = estimate_signed_baseline_human(&routes, 18, 1_000_000_000).unwrap();
        assert!(baseline > 120_000.0 && baseline < 125_000.0, "got {baseline}");
    }

    #[test]
    fn shared_depth_trigger_matches_moose_backend_heuristic() {
        let usdc = [0x75; 20];
        let mid = [0x44; 20];
        let wmon = [0x3b; 20];
        let maker_dex = [0x11; 20];
        let maker_pool = [0x22; 20];
        let other_pool = [0x33; 20];
        let mut maker_data = vec![0u8; 32];
        maker_data[31] = 1;

        let mk_curve = |max_in: u128| MooseAbiCurve {
            input_scale_be: parse_uint256_be("1000000").unwrap(),
            output_scale_be: parse_uint256_be("1000000000000000000").unwrap(),
            r0_wad_be: parse_int256_be("1000000000000000000").unwrap(),
            r1_wad_be: [0u8; 32],
            r2_wad_be: [0u8; 32],
            max_input_be: parse_uint256_be(&max_in.to_string()).unwrap(),
        };
        let routes = vec![
            MooseAbiRoute {
                curve: mk_curve(10_000),
                hops: vec![MooseAbiHop {
                    token_in: usdc,
                    token_out: wmon,
                    pools: vec![
                        MooseAbiPool {
                            dex: maker_dex,
                            pool: maker_pool,
                            input_target: maker_pool,
                            code_hash: [0xaa; 32],
                            data: maker_data.clone(),
                            curve: mk_curve(4_000),
                        },
                        MooseAbiPool {
                            dex: [0x99; 20],
                            pool: other_pool,
                            input_target: other_pool,
                            code_hash: [0xbb; 32],
                            data: vec![],
                            curve: mk_curve(6_000),
                        },
                    ],
                }],
            },
            MooseAbiRoute {
                curve: mk_curve(3_000),
                hops: vec![
                    MooseAbiHop {
                        token_in: usdc,
                        token_out: mid,
                        pools: vec![MooseAbiPool {
                            dex: [0x88; 20],
                            pool: [0x77; 20],
                            input_target: [0x77; 20],
                            code_hash: [0xcc; 32],
                            data: vec![],
                            curve: mk_curve(3_000),
                        }],
                    },
                    MooseAbiHop {
                        token_in: mid,
                        token_out: wmon,
                        pools: vec![MooseAbiPool {
                            dex: maker_dex,
                            pool: maker_pool,
                            input_target: maker_pool,
                            code_hash: [0xaa; 32],
                            data: maker_data,
                            curve: mk_curve(8_000),
                        }],
                    },
                ],
            },
        ];

        let trigger = compute_shared_depth_trigger(&routes).expect("shared depth must trigger");
        assert_eq!(trigger, (3_000, 4_000));
    }
}
