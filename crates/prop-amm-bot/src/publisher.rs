//! Main PropAMM publisher service:
//! - Consumes valuations & offchain shorts from Monte (`ValuationStore` / `OffchainShortStore`)
//! - Evaluates configurable cadence triggers (default: 3 blocks / 6 bps / 30% of spread)
//! - Routes urgent updates via FastLane AuctionHandler or automatic PGA fallback
//! - Auto-scales gas limits as tokens are added/retired
//! - Manages EOA rotation, RPC nonce/balance polling, desync recovery, and durable WMON/MON refills
//! - Syncs xStock issuer multipliers and reads Neverland/Euler onchain debt when configured

use crate::leader::FastLaneLeaderClient;
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::rpc::{BlockHead, OnchainPropAmmState, RpcClient};
use crate::state::{OffchainShortStore, ValuationStore};
use anyhow::{Context, Result, anyhow, bail};
use prop_amm_core::cadence::{CadenceSnapshot, UpdateRoute, evaluate_cadence};
use prop_amm_core::config::{BorrowsMode, BotConfig, TokenConfig};
use prop_amm_core::gas_scaler::GasScaler;
use prop_amm_core::refill::{RefillInputs, RefillPlan, build_refill_plan, mon_to_wei};
use prop_amm_core::sender_pool::{RpcErrorAction, SenderPool};
use prop_amm_core::signer::{AccessListEntry, Eip1559Tx, LocalSigner, base_fee_cap};
use prop_amm_core::wire::{
    EXPOSURE_SCALE, RiskParamsInput, Word, WrapperParamsInput, encode_fastlane_flash_bid,
    encode_price_usd, encode_single_bytes_call, encode_sync_multipliers_call, format_address,
    function_selector, next_price_sequence, pack_prices_payload, pack_risk_params_payload,
    pack_wrapper_params_payload, parse_address, price_push_access_list_keys,
};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tracing::{error, info, warn};

pub struct PublisherService {
    cfg: BotConfig,
    rpc: RpcClient,
    leader: FastLaneLeaderClient,
    valuations: ValuationStore,
    shorts: OffchainShortStore,
    sender_pool: Arc<Mutex<SenderPool>>,
    admin_signer: Option<LocalSigner>,
    gas_scaler: Arc<Mutex<GasScaler>>,
    prop_amm: [u8; 20],
    wmon: [u8; 20],
    fastlane_auction: [u8; 20],
}

impl PublisherService {
    pub fn new(
        cfg: BotConfig,
        valuations: ValuationStore,
        shorts: OffchainShortStore,
    ) -> Result<Self> {
        cfg.validate()?;
        let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
        let wmon = parse_address(&cfg.contract.wmon_address)?;
        let fastlane_auction = parse_address(&cfg.contract.fastlane_auction_address)?;

        let updater_keys_raw = std::env::var(&cfg.senders.updater_keys_env).with_context(|| {
            format!(
                "missing env var {} (comma-separated hex private keys for updater EOAs)",
                cfg.senders.updater_keys_env
            )
        })?;
        let mut signers = Vec::new();
        for part in updater_keys_raw.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                signers.push(LocalSigner::from_hex(trimmed)?);
            }
        }
        let sender_pool = SenderPool::new(signers, cfg.senders.reuse_after_blocks)?;

        let admin_signer = match std::env::var(&cfg.senders.admin_key_env) {
            Ok(raw) if !raw.trim().is_empty() => Some(LocalSigner::from_hex(raw.trim())?),
            _ => None,
        };

        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
        let leader = FastLaneLeaderClient::new(cfg.cadence.fastlane.leader_api_url.clone())?;
        let gas_scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);

        Ok(Self {
            cfg,
            rpc,
            leader,
            valuations,
            shorts,
            sender_pool: Arc::new(Mutex::new(sender_pool)),
            admin_signer,
            gas_scaler: Arc::new(Mutex::new(gas_scaler)),
            prop_amm,
            wmon,
            fastlane_auction,
        })
    }

    pub fn valuations(&self) -> ValuationStore {
        self.valuations.clone()
    }

    pub fn shorts(&self) -> OffchainShortStore {
        self.shorts.clone()
    }

    pub async fn run(self, mut shutdown: watch::Receiver<bool>) -> Result<()> {
        // 1. Spawn Monte NATS subscriber (consumes strategy.*.status & direct valuation/short subjects).
        let _nats_handle = spawn_monte_nats_listener(
            MonteNatsConfig {
                nats_addr: self.cfg.monte.nats_addr.clone(),
                strategy_status_subjects: self.cfg.monte.strategy_status_subjects.clone(),
                valuation_subjects: self.cfg.monte.valuation_subjects.clone(),
                offchain_short_subjects: self.cfg.monte.offchain_short_subjects.clone(),
            },
            self.valuations.clone(),
            self.shorts.clone(),
        );

        // 2. Initial RPC bootstrap: head + PropAMM Page 0 state + EOA nonces/balances.
        let mut head = self.rpc.latest_block_head().await?;
        let mut onchain = self.rpc.read_prop_amm_state(self.prop_amm).await?;
        info!(
            prop_amm = %format_address(&self.prop_amm),
            block = head.block_number,
            base_fee_gwei = (head.base_fee_wei as f64) / 1e9,
            tokens = onchain.token_count,
            categories = onchain.category_count,
            generation = onchain.registry_generation,
            paused = onchain.paused,
            "PropAMM publisher initialized"
        );
        self.poll_senders_rpc(head.block_number, true).await;

        // 3. Background FastLane leader schedule poller (no validator latency/timing logic!).
        if self.cfg.cadence.fastlane.enabled {
            let leader_client = self.leader.clone();
            let poll_ms = self.cfg.cadence.fastlane.leader_poll_ms.max(50);
            let mut leader_shutdown = shutdown.clone();
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(poll_ms));
                loop {
                    tokio::select! {
                        _ = ticker.tick() => {
                            if let Err(err) = leader_client.refresh().await {
                                warn!(error = %err, "FastLane leader API refresh failed");
                            }
                        }
                        _ = leader_shutdown.changed() => break,
                    }
                }
            });
        }

        // 4. Main event loop (sub-block RPC head polling + cadence evaluation + risk/xStock/refill).
        let mut head_tick = tokio::time::interval(Duration::from_millis(self.cfg.chain.head_poll_ms.max(25)));
        let mut eval_tick = tokio::time::interval(Duration::from_millis(self.cfg.cadence.eval_interval_ms.max(20)));
        let mut sender_tick = tokio::time::interval(Duration::from_millis(self.cfg.senders.rpc_poll_interval_ms.max(100)));
        let mut risk_tick = tokio::time::interval(Duration::from_secs(self.cfg.risk.risk_push_interval_secs.max(2)));
        let mut xstock_tick = tokio::time::interval(Duration::from_secs(self.cfg.risk.xstock_sync_interval_secs.max(2)));
        let mut refill_tick = tokio::time::interval(Duration::from_secs(self.cfg.senders.refill.check_interval_secs.max(5)));

        let mut last_sent_block: Option<u64> = None;
        let mut last_sent_prices: Option<Vec<f64>> = None;
        let mut local_price_seq: u16 = onchain.price_sequence;
        let mut last_calibrated_gen: u32 = 0;
        let mut wrappers_published_gen: u32 = 0;

        loop {
            tokio::select! {
                _ = shutdown.changed() => {
                    info!("shutdown signal received; stopping PropAMM publisher");
                    break;
                }
                _ = head_tick.tick() => {
                    match self.rpc.latest_block_head().await {
                        Ok(next_head) => {
                            if next_head.block_number > head.block_number {
                                head = next_head;
                                // Refresh lightweight Page 0 metadata every few blocks so token listings / lending seq stay current.
                                if let Ok(state) = self.rpc.read_prop_amm_state(self.prop_amm).await {
                                    if state.registry_generation != onchain.registry_generation {
                                        info!(
                                            old_gen = onchain.registry_generation,
                                            new_gen = state.registry_generation,
                                            tokens = state.token_count,
                                            "PropAMM registry generation changed; auto-scaling gas limits"
                                        );
                                        last_sent_prices = None;
                                    }
                                    if state.price_sequence != 0 && prop_amm_core::wire::sequence_advances(local_price_seq, state.price_sequence) {
                                        local_price_seq = state.price_sequence;
                                    }
                                    onchain = state;
                                }
                            }
                        }
                        Err(err) => warn!(error = %err, "head poll failed"),
                    }
                }
                _ = sender_tick.tick() => {
                    self.poll_senders_rpc(head.block_number, false).await;
                }
                _ = eval_tick.tick() => {
                    if onchain.paused || onchain.token_count == 0 {
                        continue;
                    }
                    // Auto-calibrate gas limits once per registry generation via eth_estimateGas.
                    if last_calibrated_gen != onchain.registry_generation {
                        self.calibrate_gas_limits(&onchain).await;
                        last_calibrated_gen = onchain.registry_generation;
                    }

                    // Ensure wrapper params are published at least once per registry generation.
                    if (!onchain.wrapper_ready || wrappers_published_gen != onchain.registry_generation)
                        && self.publish_wrappers(&head, &onchain).await.is_ok()
                    {
                        wrappers_published_gen = onchain.registry_generation;
                    }

                    if let Some((sent_prices, new_seq)) = self
                        .maybe_publish_prices(&head, &onchain, last_sent_block, last_sent_prices.as_ref(), local_price_seq)
                        .await
                    {
                        last_sent_block = Some(head.block_number);
                        last_sent_prices = Some(sent_prices);
                        local_price_seq = new_seq;
                    }
                }
                _ = risk_tick.tick() => {
                    if onchain.token_count > 0 {
                        if let Err(err) = self.publish_risk(&head, &onchain).await {
                            warn!(error = %err, "risk parameter publication failed");
                        }
                    }
                }
                _ = xstock_tick.tick() => {
                    if let Err(err) = self.maybe_sync_xstock_multipliers(&head, &onchain).await {
                        warn!(error = %err, "xStock multiplier sync check failed");
                    }
                }
                _ = refill_tick.tick() => {
                    if self.cfg.senders.refill.enabled {
                        if let Err(err) = self.maybe_run_refill(&head, &onchain).await {
                            warn!(error = %err, "EOA refill check failed");
                        }
                    }
                }
            }
        }

        Ok(())
    }

    async fn poll_senders_rpc(&self, head_block: u64, force_all: bool) {
        let addrs = {
            let pool = self.sender_pool.lock().expect("sender pool lock");
            pool.addresses_needing_poll(head_block, force_all)
        };
        for addr in addrs {
            match self.rpc.get_account_snapshot(addr, head_block).await {
                Ok(snap) => {
                    let mut pool = self.sender_pool.lock().expect("sender pool lock");
                    pool.reconcile_rpc_snapshot(snap);
                }
                Err(err) => {
                    warn!(sender = %format_address(&addr), error = %err, "RPC account poll failed");
                }
            }
        }
    }

    async fn calibrate_gas_limits(&self, onchain: &OnchainPropAmmState) {
        let sender = {
            let pool = self.sender_pool.lock().expect("sender pool lock");
            pool.addresses().into_iter().next()
        };
        let Some(from) = sender else { return };
        let dummy_prices = vec![encode_price_usd(1.0).unwrap_or(2_000_000); onchain.token_count];
        let next_seq = next_price_sequence(onchain.price_sequence);
        if let Ok(payload) = pack_prices_payload(next_seq, true, 0, onchain.registry_generation, &dummy_prices) {
            let calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);
            if let Ok(est) = self.rpc.estimate_gas(from, self.prop_amm, &calldata, 0).await {
                let mut scaler = self.gas_scaler.lock().expect("gas scaler lock");
                scaler.observe_price_gas(onchain.registry_generation, est);
                info!(
                    generation = onchain.registry_generation,
                    tokens = onchain.token_count,
                    estimated_price_gas = est,
                    "calibrated auto-scaled price push gas limit via eth_estimateGas"
                );
            }
        }
    }

    fn resolve_token_config<'a>(&'a self, addr: &[u8; 20]) -> Option<&'a TokenConfig> {
        let hex_lower = format_address(addr);
        self.cfg
            .monte
            .tokens
            .iter()
            .find(|t| t.address.eq_ignore_ascii_case(&hex_lower))
    }

    fn collect_valuations(&self, onchain: &OnchainPropAmmState) -> (Vec<f64>, Vec<bool>, Vec<f64>, u64) {
        let max_age = Duration::from_millis(self.cfg.risk.stale_valuation_ms);
        let mut prices = Vec::with_capacity(onchain.token_count);
        let mut active = Vec::with_capacity(onchain.token_count);
        let mut eff_spreads = Vec::with_capacity(onchain.token_count);
        let mut sides_mask: u64 = 0;

        for (i, tok) in onchain.tokens.iter().enumerate() {
            let cfg_tok = self.resolve_token_config(&tok.address);
            let px_opt = cfg_tok.and_then(|ct| {
                if let Some(fixed) = ct.fixed_price_usd {
                    return Some(fixed);
                }
                if let Some(key) = ct.monte_valuation_key.as_deref() {
                    if let Some(v) = self.valuations.get_fresh(key, max_age) {
                        return Some(v);
                    }
                }
                self.valuations.get_fresh(&ct.symbol, max_age)
            });

            let (px, is_valid) = match px_opt {
                Some(v) if v.is_finite() && v > 0.0 => (v, true),
                _ => (1.0, false),
            };
            prices.push(px);
            let token_live = is_valid && tok.enabled;
            active.push(token_live);
            if is_valid {
                sides_mask |= 0b11u64 << (i * 2);
            }

            let bid_bps = cfg_tok
                .map(|c| c.bid_spread_bps)
                .unwrap_or_else(|| f64::from(tok.bid_spread_units) / 100.0);
            let ask_bps = cfg_tok
                .map(|c| c.ask_spread_bps)
                .unwrap_or_else(|| f64::from(tok.ask_spread_units) / 100.0);
            eff_spreads.push((bid_bps + ask_bps).max(1.0));
        }

        (prices, active, eff_spreads, sides_mask)
    }

    async fn maybe_publish_prices(
        &self,
        head: &BlockHead,
        onchain: &OnchainPropAmmState,
        last_sent_block: Option<u64>,
        last_sent_prices: Option<&Vec<f64>>,
        local_seq: u16,
    ) -> Option<(Vec<f64>, u16)> {
        let (prices, active, eff_spreads, sides_mask) = self.collect_valuations(onchain);
        if sides_mask == 0 {
            return None;
        }

        let target_block = head.block_number + self.cfg.cadence.fastlane.lookahead_blocks.max(1);
        let leader_stale = Duration::from_millis(self.cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000));
        let target_fastlane = self.leader.is_fastlane_enabled(target_block, leader_stale);

        let snap = CadenceSnapshot {
            current_block: head.block_number,
            last_sent_block,
            current_prices_usd: prices.clone(),
            last_sent_prices_usd: last_sent_prices.cloned(),
            effective_spreads_bps: eff_spreads,
            token_active: active,
            target_validator_fastlane: target_fastlane,
        };

        let route = evaluate_cadence(&self.cfg.cadence, &snap);
        if route == UpdateRoute::Skip {
            return None;
        }

        let mut packed_prices = Vec::with_capacity(prices.len());
        for &p in &prices {
            match encode_price_usd(p) {
                Ok(v) => packed_prices.push(v),
                Err(err) => {
                    warn!(price = p, error = %err, "failed to encode price");
                    return None;
                }
            }
        }

        let next_seq = next_price_sequence(local_seq);
        let payload = match pack_prices_payload(next_seq, true, sides_mask, onchain.registry_generation, &packed_prices)
        {
            Ok(p) => p,
            Err(err) => {
                warn!(error = %err, "failed to pack pushPrices payload");
                return None;
            }
        };
        let push_calldata = encode_single_bytes_call("pushPrices(bytes)", &payload);

        let scaled = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(onchain.registry_generation, onchain.token_count, onchain.category_count)
        };

        let (to, data, value_wei, gas_limit, tip_wei, access_list, lane_name) = match &route {
            UpdateRoute::UrgentFastLane { .. } => {
                let bid_wei = mon_to_wei(self.cfg.cadence.fastlane.bid_mon);
                let fl_data = encode_fastlane_flash_bid(bid_wei, target_block, self.prop_amm, &push_calldata);
                let tip = compute_priority_fee(
                    head.base_fee_wei,
                    self.cfg.gas.priority_fee_pct_of_base_fee,
                    self.cfg.gas.min_priority_fee_gwei,
                );
                (
                    self.fastlane_auction,
                    fl_data,
                    bid_wei,
                    scaled.price_push_fastlane,
                    tip,
                    Vec::new(),
                    "fastlane",
                )
            }
            UpdateRoute::UrgentPgaFallback { .. } => {
                let tip = compute_priority_fee(
                    head.base_fee_wei,
                    self.cfg.gas.pga_priority_fee_pct_of_base_fee,
                    self.cfg.gas.min_pga_priority_fee_gwei,
                );
                let (al, gl) = if self.cfg.gas.use_access_list {
                    (
                        vec![AccessListEntry {
                            address: self.prop_amm,
                            storage_keys: price_push_access_list_keys(onchain.token_count),
                        }],
                        scaled.price_push_access_list,
                    )
                } else {
                    (Vec::new(), scaled.price_push_direct)
                };
                (self.prop_amm, push_calldata, 0, gl, tip, al, "pga_fallback")
            }
            UpdateRoute::RegularDirect { .. } => {
                let tip = compute_priority_fee(
                    head.base_fee_wei,
                    self.cfg.gas.priority_fee_pct_of_base_fee,
                    self.cfg.gas.min_priority_fee_gwei,
                );
                let (al, gl) = if self.cfg.gas.use_access_list {
                    (
                        vec![AccessListEntry {
                            address: self.prop_amm,
                            storage_keys: price_push_access_list_keys(onchain.token_count),
                        }],
                        scaled.price_push_access_list,
                    )
                } else {
                    (Vec::new(), scaled.price_push_direct)
                };
                (self.prop_amm, push_calldata, 0, gl, tip, al, "regular")
            }
            UpdateRoute::Skip => return None,
        };

        match self
            .submit_updater_tx(head, target_block, to, data, value_wei, gas_limit, tip_wei, access_list)
            .await
        {
            Ok(tx_hash) => {
                info!(
                    lane = lane_name,
                    reason = ?route,
                    seq = next_seq,
                    block = head.block_number,
                    gas_limit,
                    tx = %format!("0x{}", hex::encode(tx_hash)),
                    "published PropAMM price update"
                );
                Some((prices, next_seq))
            }
            Err(err) => {
                warn!(lane = lane_name, error = %err, "price update submission failed");
                None
            }
        }
    }

    async fn publish_risk(&self, head: &BlockHead, onchain: &OnchainPropAmmState) -> Result<()> {
        let cats = onchain.category_count;
        let toks = onchain.token_count;
        if cats == 0 || toks == 0 {
            return Ok(());
        }

        // Gather category anchors, spreads, covariance, and external exposure offsets
        // combining onchain Neverland/Euler borrows and/or Monte offchain shorts!
        let mut category_anchors = vec![0u8; cats];
        let mut category_spreads = vec![0.0f64; cats];
        let mut category_offsets_micro = vec![0i64; cats];
        let mut cov_matrix = vec![vec![0.0f64; cats]; cats];

        // Default anchor = first listed token in each category
        let mut anchor_seen = vec![false; cats];
        for tok in &onchain.tokens {
            let c = usize::from(tok.category);
            if c < cats && !anchor_seen[c] {
                category_anchors[c] = tok.index;
                anchor_seen[c] = true;
            }
        }

        // Build map of onchain debt by token address (when borrows_mode includes Onchain)
        let mut onchain_debt_by_addr: HashMap<[u8; 20], f64> = HashMap::new();
        if matches!(self.cfg.risk.borrows_mode, BorrowsMode::Onchain | BorrowsMode::Both) {
            if self.cfg.risk.neverland_enabled && onchain.neverland_provider != [0u8; 20] {
                for tok in &onchain.tokens {
                    if let Ok(raw_debt) = self
                        .rpc
                        .read_neverland_variable_debt(onchain.neverland_provider, tok.address, self.prop_amm)
                        .await
                    {
                        let units = (raw_debt as f64) / 10f64.powi(i32::from(tok.decimals));
                        *onchain_debt_by_addr.entry(tok.address).or_default() += units;
                    }
                }
            }
            if self.cfg.risk.euler_enabled && onchain.euler_evc != [0u8; 20] {
                if let Ok(vaults) = self.rpc.read_euler_vaults(self.prop_amm).await {
                    for vault in vaults {
                        if let Ok((asset, raw_debt)) = self.rpc.read_euler_vault_debt(vault, self.prop_amm).await {
                            if let Some(tok) = onchain.tokens.iter().find(|t| t.address == asset) {
                                let units = (raw_debt as f64) / 10f64.powi(i32::from(tok.decimals));
                                *onchain_debt_by_addr.entry(asset).or_default() += units;
                            }
                        }
                    }
                }
            }
        }

        // Compute per-category external exposure in anchor units:
        //   external_offset = (offchain_positions - onchain_debt) - target_anchor_units
        let mut external_units_by_cat = vec![0.0f64; cats];
        for tok in &onchain.tokens {
            let c = usize::from(tok.category);
            if c >= cats {
                continue;
            }
            if let Some(&debt_units) = onchain_debt_by_addr.get(&tok.address) {
                external_units_by_cat[c] -= debt_units;
            }
            if matches!(self.cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both) {
                if let Some(ct) = self.resolve_token_config(&tok.address) {
                    if let Some(inst) = ct.monte_position_instrument.as_deref() {
                        if let Some(pos) = self.shorts.get(inst) {
                            external_units_by_cat[c] += pos;
                        }
                    }
                }
            }
        }

        for cat_cfg in &self.cfg.monte.categories {
            let c = usize::from(cat_cfg.category);
            if c >= cats {
                continue;
            }
            category_spreads[c] = cat_cfg.category_spread_bps;
            if let Some(tok) = onchain.tokens.iter().find(|t| {
                self.resolve_token_config(&t.address)
                    .is_some_and(|ct| ct.symbol.eq_ignore_ascii_case(&cat_cfg.anchor_symbol))
            }) {
                category_anchors[c] = tok.index;
            }
            external_units_by_cat[c] -= cat_cfg.target_anchor_units;
            for (left, &val) in cat_cfg.covariance_row.iter().enumerate() {
                if left <= c {
                    cov_matrix[c][left] = val;
                    cov_matrix[left][c] = val;
                }
            }
        }

        for c in 0..cats {
            let micro = (external_units_by_cat[c] * EXPOSURE_SCALE).round();
            category_offsets_micro[c] = micro.clamp(i64::MIN as f64, i64::MAX as f64) as i64;
        }

        let mut bid_spreads = vec![0.0f64; toks];
        let mut ask_spreads = vec![0.0f64; toks];
        let mut volume_rates = vec![0.0f64; toks];
        for (i, tok) in onchain.tokens.iter().enumerate() {
            if let Some(ct) = self.resolve_token_config(&tok.address) {
                bid_spreads[i] = ct.bid_spread_bps;
                ask_spreads[i] = ct.ask_spread_bps;
                volume_rates[i] = ct.volume_rate_bps_per_1000_usd;
            }
        }

        let mut pair_spreads = vec![0.0f64; toks * (toks.saturating_sub(1)) / 2];
        for right in 1..toks {
            for left in 0..right {
                let sym_l = self
                    .resolve_token_config(&onchain.tokens[left].address)
                    .map(|c| c.symbol.as_str())
                    .unwrap_or("");
                let sym_r = self
                    .resolve_token_config(&onchain.tokens[right].address)
                    .map(|c| c.symbol.as_str())
                    .unwrap_or("");
                let k1 = format!("{sym_l}/{sym_r}");
                let k2 = format!("{sym_r}/{sym_l}");
                let bps = self
                    .cfg
                    .monte
                    .pair_spreads_bps
                    .get(&k1)
                    .or_else(|| self.cfg.monte.pair_spreads_bps.get(&k2))
                    .copied()
                    .unwrap_or(0.0);
                pair_spreads[right * (right - 1) / 2 + left] = bps;
            }
        }

        let payload = pack_risk_params_payload(&RiskParamsInput {
            token_count: toks,
            category_count: cats,
            lambda: self.cfg.risk.lambda,
            max_age_blocks: self.cfg.risk.max_age_blocks,
            widen_per_block_bps: self.cfg.risk.widen_per_block_bps,
            lending_sequence: onchain.lending_sequence,
            registry_generation: onchain.registry_generation,
            category_offsets_micro,
            category_spreads_bps: category_spreads,
            category_anchors,
            covariance_matrix: cov_matrix,
            token_bid_spreads_bps: bid_spreads,
            token_ask_spreads_bps: ask_spreads,
            token_volume_rates_bps: volume_rates,
            pair_spreads_bps: pair_spreads,
        })?;
        let calldata = encode_single_bytes_call("pushRiskParams(bytes)", &payload);

        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(onchain.registry_generation, toks, cats).risk_push
        };
        let tip = compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            self.cfg.gas.min_priority_fee_gwei,
        );
        let tx_hash = self
            .submit_updater_tx(
                head,
                head.block_number + 1,
                self.prop_amm,
                calldata,
                0,
                gas_limit,
                tip,
                Vec::new(),
            )
            .await?;
        info!(
            tokens = toks,
            categories = cats,
            gas_limit,
            lending_seq = onchain.lending_sequence,
            tx = %format!("0x{}", hex::encode(tx_hash)),
            "published PropAMM risk params"
        );
        Ok(())
    }

    async fn publish_wrappers(&self, head: &BlockHead, onchain: &OnchainPropAmmState) -> Result<()> {
        let toks = onchain.token_count;
        let cats = onchain.category_count;
        let mut coeffs = vec![0u64; toks];
        let mut kinds = vec![0u8; toks];
        let mut refunds = vec![0u16; toks];
        for (i, tok) in onchain.tokens.iter().enumerate() {
            if let Some(ct) = self.resolve_token_config(&tok.address) {
                kinds[i] = ct.wrapper_kind;
                coeffs[i] = (ct.wrapper_coeff * 1e18).round().clamp(0.0, u64::MAX as f64) as u64;
                refunds[i] = ct.wrapper_refund_permille;
            }
        }
        let mut targets = vec![0u64; cats];
        for cat_cfg in &self.cfg.monte.categories {
            let c = usize::from(cat_cfg.category);
            if c < cats {
                targets[c] = (cat_cfg.wrapper_target_usd * 1e6).round().clamp(0.0, u64::MAX as f64) as u64;
            }
        }

        let payload = pack_wrapper_params_payload(&WrapperParamsInput {
            token_count: toks,
            category_count: cats,
            registry_generation: onchain.registry_generation,
            coefficients_wad: coeffs,
            kinds,
            refunds_permille: refunds,
            category_targets_micro_usd: targets,
        })?;
        let calldata = encode_single_bytes_call("pushWrapperParams(bytes)", &payload);
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            scaler.compute(onchain.registry_generation, toks, cats).wrapper_push
        };
        let tip = compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            self.cfg.gas.min_priority_fee_gwei,
        );
        let tx_hash = self
            .submit_updater_tx(
                head,
                head.block_number + 1,
                self.prop_amm,
                calldata,
                0,
                gas_limit,
                tip,
                Vec::new(),
            )
            .await?;
        info!(
            tokens = toks,
            gas_limit,
            tx = %format!("0x{}", hex::encode(tx_hash)),
            "published PropAMM wrapper params"
        );
        Ok(())
    }

    async fn maybe_sync_xstock_multipliers(&self, head: &BlockHead, onchain: &OnchainPropAmmState) -> Result<()> {
        let mut stale = Vec::new();
        for tok in &onchain.tokens {
            if !tok.is_rebasing {
                continue;
            }
            let issuer = self.rpc.read_xstock_issuer_multiplier(tok.address).await?;
            let stored = self.rpc.read_stored_multiplier(self.prop_amm, tok.address).await?;
            if issuer != stored && issuer != 0 {
                stale.push(tok.address);
            }
        }
        if stale.is_empty() {
            return Ok(());
        }
        let calldata = encode_sync_multipliers_call(&stale);
        let gas_limit = {
            let scaler = self.gas_scaler.lock().expect("gas scaler lock");
            let s = scaler.compute(onchain.registry_generation, onchain.token_count, onchain.category_count);
            30_000 + (stale.len() as u64) * s.xstock_sync_per_token
        };
        let tip = compute_priority_fee(
            head.base_fee_wei,
            self.cfg.gas.priority_fee_pct_of_base_fee,
            self.cfg.gas.min_priority_fee_gwei,
        );
        let tx_hash = self
            .submit_updater_tx(
                head,
                head.block_number + 1,
                self.prop_amm,
                calldata,
                0,
                gas_limit,
                tip,
                Vec::new(),
            )
            .await?;
        info!(
            count = stale.len(),
            tx = %format!("0x{}", hex::encode(tx_hash)),
            "synced rebasing xStock multipliers"
        );
        Ok(())
    }

    /// Durable admin-driven EOA refill cycle using admin MON -> excess PropAMM native -> PropAMM WMON unwrap.
    async fn maybe_run_refill(&self, head: &BlockHead, onchain: &OnchainPropAmmState) -> Result<()> {
        let Some(admin) = self.admin_signer.as_ref() else {
            return Ok(());
        };
        let state_path = PathBuf::from(&self.cfg.senders.refill.state_file);

        let mut plan = match RefillPlan::load(&state_path)? {
            Some(existing) if !existing.completed => existing,
            _ => {
                // Poll fresh balances before creating a new refill attempt.
                self.poll_senders_rpc(head.block_number, true).await;
                let statuses = {
                    let pool = self.sender_pool.lock().expect("sender pool lock");
                    pool.statuses()
                };
                let updaters: Vec<([u8; 20], u128)> = statuses.iter().map(|s| (s.address, s.balance_wei)).collect();
                let owner_native_wei = self.rpc.get_balance(admin.address()).await?;
                let contract_native_wei = self.rpc.get_balance(self.prop_amm).await?;
                let contract_wmon_wei = if self.wmon != [0u8; 20] {
                    self.rpc.read_erc20_balance(self.wmon, self.prop_amm).await.unwrap_or(0)
                } else {
                    0
                };

                let attempt_id = format!("refill-{}-{}", head.block_number, chrono::Utc::now().timestamp());
                let Some(new_plan) = build_refill_plan(
                    attempt_id,
                    &RefillInputs {
                        trigger_wei: mon_to_wei(self.cfg.senders.refill.trigger_mon),
                        target_wei: mon_to_wei(self.cfg.senders.refill.target_mon),
                        owner_gas_reserve_wei: mon_to_wei(self.cfg.senders.refill.owner_gas_reserve_mon),
                        owner_native_wei,
                        contract_native_wei,
                        contract_native_floor_wei: onchain.native_floor_wei,
                        contract_wmon_wei,
                        updaters,
                    },
                ) else {
                    return Ok(());
                };
                new_plan.save(&state_path)?;
                new_plan
            }
        };

        // Stage 1: Withdraw excess native MON from PropAMM (respecting nativeBidReserveFloor).
        if !plan.withdraw_native_done {
            let amt: u128 = plan.withdraw_native_wei.parse().unwrap_or(0);
            if amt > 0 {
                let mut data = Vec::with_capacity(36);
                data.extend_from_slice(&function_selector("withdrawEth(uint256)"));
                data.extend_from_slice(&Word::from_u128(amt).0);
                self.send_admin_tx_and_wait(admin, head, self.prop_amm, data, 0, 120_000)
                    .await?;
            }
            plan.withdraw_native_done = true;
            plan.save(&state_path)?;
        }

        // Stage 2: Withdraw WMON from PropAMM.
        if !plan.withdraw_wmon_done {
            let amt: u128 = plan.withdraw_wmon_wei.parse().unwrap_or(0);
            if amt > 0 {
                let mut data = Vec::with_capacity(68);
                data.extend_from_slice(&function_selector("withdrawToken(address,uint256)"));
                let mut w_tok = [0u8; 32];
                w_tok[12..32].copy_from_slice(&self.wmon);
                data.extend_from_slice(&w_tok);
                data.extend_from_slice(&Word::from_u128(amt).0);
                self.send_admin_tx_and_wait(admin, head, self.prop_amm, data, 0, 180_000)
                    .await?;
            }
            plan.withdraw_wmon_done = true;
            plan.save(&state_path)?;
        }

        // Stage 3: Unwrap WMON -> native MON on admin EOA.
        if !plan.unwrap_wmon_done {
            let amt: u128 = plan.unwrap_wmon_wei.parse().unwrap_or(0);
            if amt > 0 {
                let mut data = Vec::with_capacity(36);
                data.extend_from_slice(&function_selector("withdraw(uint256)"));
                data.extend_from_slice(&Word::from_u128(amt).0);
                self.send_admin_tx_and_wait(admin, head, self.wmon, data, 0, 100_000)
                    .await?;
            }
            plan.unwrap_wmon_done = true;
            plan.save(&state_path)?;
        }

        // Stage 4: Transfer native MON to each underfunded updater EOA.
        for idx in 0..plan.transfers.len() {
            if plan.transfers[idx].done {
                continue;
            }
            let to = parse_address(&plan.transfers[idx].to_hex)?;
            let amt: u128 = plan.transfers[idx].amount_wei.parse().unwrap_or(0);
            if amt > 0 {
                let tx_hash = self
                    .send_admin_tx_and_wait(admin, head, to, Vec::new(), amt, 25_000)
                    .await?;
                plan.transfers[idx].tx_hash = Some(format!("0x{}", hex::encode(tx_hash)));
            }
            plan.transfers[idx].done = true;
            plan.save(&state_path)?;
        }

        plan.completed = true;
        plan.save(&state_path)?;
        info!(attempt = %plan.attempt_id, transfers = plan.transfers.len(), "completed updater EOA refill");
        Ok(())
    }

    async fn send_admin_tx_and_wait(
        &self,
        admin: &LocalSigner,
        head: &BlockHead,
        to: [u8; 20],
        data: Vec<u8>,
        value_wei: u128,
        gas_limit: u64,
    ) -> Result<[u8; 32]> {
        let nonce = self.rpc.get_nonce(admin.address(), "latest").await?;
        let tip = compute_priority_fee(head.base_fee_wei, self.cfg.gas.priority_fee_pct_of_base_fee, 1.0);
        let fee_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks).saturating_add(tip);
        let signed = admin.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce,
            max_priority_fee_per_gas: tip,
            max_fee_per_gas: fee_cap.max(tip),
            gas_limit,
            to,
            value: value_wei,
            data,
            access_list: Vec::new(),
        })?;
        let hash = self.rpc.send_raw_transaction(&signed.raw_tx).await?;
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            if let Some(rcpt) = self.rpc.get_receipt(hash).await? {
                if !rcpt.status {
                    bail!("admin refill tx reverted: 0x{}", hex::encode(hash));
                }
                return Ok(hash);
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        bail!("admin refill tx confirmation timed out: 0x{}", hex::encode(hash))
    }

    #[allow(clippy::too_many_arguments)]
    async fn submit_updater_tx(
        &self,
        head: &BlockHead,
        target_block: u64,
        to: [u8; 20],
        data: Vec<u8>,
        value_wei: u128,
        gas_limit: u64,
        tip_wei: u128,
        access_list: Vec<AccessListEntry>,
    ) -> Result<[u8; 32]> {
        let base_cap = base_fee_cap(head.base_fee_wei, self.cfg.gas.base_fee_headroom_blocks);
        let fee_cap = base_cap.saturating_add(tip_wei).max(tip_wei);
        let required_balance = u128::from(gas_limit)
            .saturating_mul(fee_cap)
            .saturating_add(value_wei);

        let assignment = {
            let mut pool = self.sender_pool.lock().expect("sender pool lock");
            pool.acquire(required_balance)?
        };

        let final_tip = tip_wei.max(assignment.min_replacement_tip_cap);
        let final_fee_cap = fee_cap
            .max(assignment.min_replacement_fee_cap)
            .max(final_tip);

        let signed = match assignment.signer.sign_eip1559(&Eip1559Tx {
            chain_id: self.cfg.chain.chain_id,
            nonce: assignment.nonce,
            max_priority_fee_per_gas: final_tip,
            max_fee_per_gas: final_fee_cap,
            gas_limit,
            to,
            value: value_wei,
            data,
            access_list,
        }) {
            Ok(s) => s,
            Err(err) => {
                let mut pool = self.sender_pool.lock().expect("sender pool lock");
                pool.cancel_assignment(&assignment);
                return Err(err);
            }
        };

        match self.rpc.send_raw_transaction(&signed.raw_tx).await {
            Ok(tx_hash) => {
                {
                    let mut pool = self.sender_pool.lock().expect("sender pool lock");
                    pool.mark_submitted(&assignment, tx_hash, target_block, final_fee_cap, final_tip);
                }
                // Spawn lightweight receipt waiter to release/advance EOA nonce immediately on inclusion.
                let rpc = self.rpc.clone();
                let pool_ref = self.sender_pool.clone();
                let addr = assignment.address;
                let nonce = assignment.nonce;
                tokio::spawn(async move {
                    let deadline = Instant::now() + Duration::from_secs(6);
                    while Instant::now() < deadline {
                        tokio::time::sleep(Duration::from_millis(250)).await;
                        if let Ok(Some(rcpt)) = rpc.get_receipt(tx_hash).await {
                            let spent = u128::from(rcpt.gas_used).saturating_mul(rcpt.effective_gas_price);
                            let mut pool = pool_ref.lock().expect("sender pool lock");
                            pool.mark_mined(addr, nonce, spent, rcpt.block_number);
                            return;
                        }
                    }
                });
                Ok(tx_hash)
            }
            Err(err) => {
                let err_str = err.to_string();
                let action = {
                    let mut pool = self.sender_pool.lock().expect("sender pool lock");
                    pool.on_rpc_send_error(&assignment, &err_str, final_fee_cap, final_tip)
                };
                if action == RpcErrorAction::NeedsNonceResync || action == RpcErrorAction::InsufficientFunds {
                    error!(
                        sender = %format_address(&assignment.address),
                        nonce = assignment.nonce,
                        action = ?action,
                        error = %err_str,
                        "updater EOA nonce/balance desync detected; triggering immediate RPC resync"
                    );
                    if let Ok(snap) = self.rpc.get_account_snapshot(assignment.address, head.block_number).await {
                        let mut pool = self.sender_pool.lock().expect("sender pool lock");
                        pool.reconcile_rpc_snapshot(snap);
                    }
                }
                Err(anyhow!("sendRawTransaction failed ({action:?}): {err_str}"))
            }
        }
    }
}

fn compute_priority_fee(base_fee_wei: u128, pct_of_base: f64, min_gwei: f64) -> u128 {
    let pct_wei = if pct_of_base.is_finite() && pct_of_base > 0.0 {
        ((base_fee_wei as f64) * (pct_of_base / 100.0)).round() as u128
    } else {
        0
    };
    let floor_wei = if min_gwei.is_finite() && min_gwei > 0.0 {
        (min_gwei * 1e9).round() as u128
    } else {
        0
    };
    pct_wei.max(floor_wei)
}
