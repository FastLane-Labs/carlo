//! Pure stateless Maker price/risk/wrapper planning and shadow-mode snapshot helpers.
//!
//! Separated from async runtime orchestration so valuation dependency propagation,
//! compaction-safe category remapping, and anchor-unit exposure conversion can be
//! reasoned about and unit-tested deterministically with zero I/O.

use crate::rpc::BlockHead;
use crate::state::{OffchainShortStore, SIDES_BOTH, ValuationStore};
use anyhow::{Result, anyhow, bail};
use prop_amm_core::config::{BorrowsMode, BotConfig, CategoryConfig, ShadowMode, TokenConfig};
use prop_amm_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use prop_amm_core::wire::{
    DefenseConfig, EXPOSURE_SCALE, RiskParamsInput, SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word,
    WrapperParamsInput, bps_to_u16_units, encode_price_usd, format_address, parse_address,
};
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct PricePlan {
    pub packed_prices: Vec<u64>,
    pub prices_usd: Vec<f64>,
    pub token_active: Vec<bool>,
    pub effective_spreads_bps: Vec<f64>,
    pub sides_mask: u64,
}

fn resolve_explicit_valuation(
    ct: &TokenConfig,
    valuations: &ValuationStore,
    max_age: Duration,
) -> Option<f64> {
    if let Some(fixed) = ct.fixed_price_usd {
        return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
    }
    let key = ct.monte_valuation_key.as_deref()?;
    let px = valuations.get_fresh_scoped(ct.monte_strategy_id.as_deref(), key, max_age)?;
    (px.is_finite() && px > 0.0).then_some(px)
}

/// Side bits (`SIDE_BID` = bit 0, `SIDE_ASK` = bit 1) an external risk process allows for a
/// token, from its `monte_valuation_key`. Tokens without a key cannot be controlled: both open.
pub fn allowed_side_bits(ct: Option<&TokenConfig>, valuations: &ValuationStore, max_age: Duration) -> u64 {
    match ct.and_then(|c| c.monte_valuation_key.as_deref().map(|k| (c, k))) {
        Some((c, key)) => valuations.allowed_sides_scoped(c.monte_strategy_id.as_deref(), key, max_age),
        None => SIDES_BOTH,
    }
}

fn find_category_config(cfg: &BotConfig, cfg_cat: u8) -> Option<&CategoryConfig> {
    cfg.monte.categories.iter().find(|c| c.category == cfg_cat)
}

pub(super) fn token_symbol_for_addr<'a>(cfg: &'a BotConfig, addr: [u8; 20]) -> Cow<'a, str> {
    match cfg.find_token_by_address(&addr) {
        Some(tok) => Cow::Borrowed(tok.symbol.as_str()),
        None => Cow::Owned(format_address(&addr)),
    }
}

pub(super) fn default_defense_config() -> DefenseConfig {
    DefenseConfig {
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
    }
}

/// Computes which categories have compromised valuation or offchain-hedge dependencies
/// (propagated across nonzero Kelly covariance entries when `lambda > 0`).
/// Shared by both Maker `build_price_plan` and the optional Moose taker so neither trades
/// on stale hedge offsets or unpriced inventory-bearing category siblings.
pub fn compute_compromised_categories(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) -> Vec<bool> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let pos_max_age = Duration::from_millis(cfg.risk.stale_position_ms);
    let check_offchain_hedges = (snap.lambda_q > 0 || cfg.risk.lambda > 0.0)
        && matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both);
    let cats = snap.category_count;
    let mut compromised = vec![false; cats];

    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c >= cats {
            continue;
        }
        let cfg_tok = cfg.find_token_by_address(&tok.address);
        let fresh_px = cfg_tok.and_then(|ct| resolve_explicit_valuation(ct, valuations, max_age));

        if check_offchain_hedges
            && let Some(ct) = cfg_tok
            && let Some(inst) = ct.monte_position_instrument.as_deref()
            && shorts
                .get_fresh_scoped(ct.monte_strategy_id.as_deref(), inst, pos_max_age)
                .is_none()
        {
            compromised[c] = true;
        }

        if fresh_px.is_none() {
            let has_inventory = tok.physical_balance > 0 || tok.accounted_units > 0;
            let is_offset_anchor = snap
                .categories
                .get(c)
                .is_some_and(|cat| cat.anchor_token_index == tok.index && cat.external_offset_micro != 0);
            if has_inventory || is_offset_anchor {
                compromised[c] = true;
            }
        }
    }

    if snap.lambda_q > 0 && snap.covariance_ticks.len() == cats {
        let initial = compromised.clone();
        for (c, &comp) in initial.iter().enumerate() {
            if !comp {
                continue;
            }
            for (other, other_flag) in compromised.iter_mut().enumerate() {
                if snap.covariance_ticks[c].get(other).copied().unwrap_or(0) != 0 {
                    *other_flag = true;
                }
            }
        }
    }
    compromised
}

/// Builds a safe price update plan with explicit valuation & offchain-hedge dependency propagation
/// and external side controls (`monte.side_control_subjects`, applied per token after both):
/// - NEVER fabricates `$1` for an unpriced token (preserves existing valid onchain mark if present).
/// - If an unpriced token has nonzero inventory (or anchors a nonzero external offset), disables
///   trading sides for every token in that category AND every covariance-linked category when `lambda > 0`.
/// - When `lambda > 0` and offchain borrows/shorts are enabled, if any token's configured
///   `monte_position_instrument` is missing or stale, marks its category (and covariance-linked
///   categories) compromised so the pool stops quoting on a stale hedge offset!
pub fn build_price_plan(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
) -> Result<PricePlan> {
    let compromised_cats = compute_compromised_categories(cfg, snap, valuations, shorts);
    build_price_plan_with_compromised(cfg, snap, valuations, shorts, &compromised_cats)
}

/// Same as [`build_price_plan`], taking a pre-computed `compromised_cats` mask (e.g. from a
/// custom [`crate::modules::PolicyModule::compute_compromised_categories`] override) so shared
/// Maker + Taker category halts are strictly authoritative on Maker quotes as well.
pub fn build_price_plan_with_compromised(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
    compromised_cats: &[bool],
) -> Result<PricePlan> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let n = snap.token_count;
    let cats = snap.category_count;
    if n == 0 {
        bail!("no active tokens in registry");
    }

    let _ = shorts;
    let mut packed_prices = Vec::with_capacity(n);
    let mut prices_usd = Vec::with_capacity(n);
    let mut is_fresh = vec![false; n];
    let mut bid_bps_vec = Vec::with_capacity(n);
    let mut ask_bps_vec = Vec::with_capacity(n);
    let mut cat_bps_vec = Vec::with_capacity(n);
    let mut syms: Vec<Option<&str>> = Vec::with_capacity(n);

    for (i, tok) in snap.tokens.iter().enumerate() {
        let cfg_tok = cfg.find_token_by_address(&tok.address);
        let fresh_px = cfg_tok.and_then(|ct| resolve_explicit_valuation(ct, valuations, max_age));

        match fresh_px {
            Some(px) => {
                packed_prices.push(encode_price_usd(px)?);
                prices_usd.push(px);
                is_fresh[i] = true;
            }
            None => {
                // Never invent $1 for any inventory-bearing or offset-anchoring token!
                // Preserve existing valid onchain mark if available; ONLY if the token has ZERO
                // inventory, is NOT an offset anchor, and has no onchain mark yet (e.g. a newly
                // added disabled token with no feed yet), emit a safe non-zero wire placeholder
                // with its trading sides strictly OFF so active tokens can continue updating!
                if tok.packed_price != 0 {
                    if let Some(onchain_px) = tok.price_usd {
                        packed_prices.push(tok.packed_price);
                        prices_usd.push(onchain_px);
                    } else {
                        bail!(
                            "token index {i} ({}) has no fresh valuation and invalid onchain mark",
                            format_address(&tok.address)
                        );
                    }
                } else {
                    let c = usize::from(tok.category);
                    let has_inventory = tok.physical_balance > 0 || tok.accounted_units > 0;
                    let is_offset_anchor = snap
                        .categories
                        .get(c)
                        .is_some_and(|cat| cat.anchor_token_index == tok.index && cat.external_offset_micro != 0);
                    if !has_inventory && !is_offset_anchor {
                        packed_prices.push(encode_price_usd(1.0)?);
                        prices_usd.push(1.0);
                    } else {
                        bail!(
                            "token index {i} ({}) has no fresh valuation and no onchain mark",
                            format_address(&tok.address)
                        );
                    }
                }
            }
        }

        let bid_bps = cfg_tok
            .map(|c| c.bid_spread_bps)
            .unwrap_or_else(|| f64::from(tok.bid_spread_units) / 100.0);
        let ask_bps = cfg_tok
            .map(|c| c.ask_spread_bps)
            .unwrap_or_else(|| f64::from(tok.ask_spread_units) / 100.0);
        let cat_bps = cfg_tok
            .and_then(|c| find_category_config(cfg, c.category))
            .map(|cat| cat.category_spread_bps)
            .or_else(|| {
                snap.categories
                    .get(usize::from(tok.category))
                    .map(|cat| f64::from(cat.category_spread_units) / 100.0)
            })
            .unwrap_or(0.0);
        bid_bps_vec.push(bid_bps);
        ask_bps_vec.push(ask_bps);
        cat_bps_vec.push(cat_bps);
        syms.push(cfg_tok.map(|c| c.symbol.as_str()));
    }

    // Compute each token's true tightest one-way effective quote spread across enabled pairs
    // (falling back to all configured pairs if none are enabled yet), including pair spreads and
    // category spreads so `spread_move_pct` reflects the actual quoted spread!
    let pair_spread_bps = |a: usize, b: usize| -> f64 {
        if let (Some(sa), Some(sb)) = (syms[a], syms[b])
            && let Some(&v) = cfg
                .monte
                .pair_spreads_bps
                .get(&format!("{sa}/{sb}"))
                .or_else(|| cfg.monte.pair_spreads_bps.get(&format!("{sb}/{sa}")))
        {
            return v;
        }
        0.0
    };
    let mut eff_spreads = Vec::with_capacity(n);
    for i in 0..n {
        let mut min_enabled = f64::INFINITY;
        let mut min_any = f64::INFINITY;
        for j in 0..n {
            if i == j {
                continue;
            }
            let ps = pair_spread_bps(i, j);
            let cat_sum = cat_bps_vec[i] + cat_bps_vec[j];
            let s_in = bid_bps_vec[i] + ask_bps_vec[j] + cat_sum + ps;
            let s_out = bid_bps_vec[j] + ask_bps_vec[i] + cat_sum + ps;
            min_any = min_any.min(s_in).min(s_out);
            if snap.is_directed_pair_enabled(i, j) {
                min_enabled = min_enabled.min(s_in);
            }
            if snap.is_directed_pair_enabled(j, i) {
                min_enabled = min_enabled.min(s_out);
            }
        }
        let chosen = if min_enabled.is_finite() {
            min_enabled
        } else if min_any.is_finite() {
            min_any
        } else {
            bid_bps_vec[i] + ask_bps_vec[i] + 2.0 * cat_bps_vec[i]
        };
        eff_spreads.push(chosen.max(1.0));
    }

    let mut sides_mask = 0u64;
    let mut token_active = Vec::with_capacity(n);
    for (i, tok) in snap.tokens.iter().enumerate() {
        let c = usize::from(tok.category);
        let cat_ok = c < cats && !compromised_cats[c];
        let live = is_fresh[i] && cat_ok;
        if live {
            // External side controls (e.g. reduce-only) can close a side, never open one.
            let allowed = allowed_side_bits(cfg.find_token_by_address(&tok.address), valuations, max_age);
            sides_mask |= (SIDES_BOTH & allowed) << (i * 2);
        }
        token_active.push(live && tok.enabled);
    }

    Ok(PricePlan {
        packed_prices,
        prices_usd,
        token_active,
        effective_spreads_bps: eff_spreads,
        sides_mask,
    })
}

/// Maps each live onchain category index `0..snap.category_count` to its stable configured
/// `CategoryConfig.category` ID by inspecting live onchain token addresses.
/// Prevents policy misassignment after token retirement compacts category indices!
pub fn map_onchain_to_config_categories(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
) -> Result<Vec<Option<u8>>> {
    let cats = snap.category_count;
    let mut mapping: Vec<Option<u8>> = vec![None; cats];
    for tok in &snap.tokens {
        let onchain_cat = usize::from(tok.category);
        if onchain_cat >= cats {
            bail!(
                "onchain token {} has out-of-range category {onchain_cat}",
                format_address(&tok.address)
            );
        }
        if let Some(ct) = cfg.find_token_by_address(&tok.address) {
            if let Some(prev) = mapping[onchain_cat] {
                if prev != ct.category {
                    bail!(
                        "onchain category {onchain_cat} mixes config categories {prev} and {} (token {})",
                        ct.category,
                        ct.symbol
                    );
                }
            } else {
                mapping[onchain_cat] = Some(ct.category);
            }
        }
    }
    Ok(mapping)
}

/// Builds a compaction-safe, anchor-unit-exact `RiskParamsInput` from live onchain state,
/// fresh valuations, verified onchain debts, and fresh Monte offchain shorts.
pub fn build_risk_input(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    valuations: &ValuationStore,
    shorts: &OffchainShortStore,
    onchain_debt_by_addr: &HashMap<[u8; 20], f64>,
    onchain_collateral_by_addr: &HashMap<[u8; 20], f64>,
    risk_sequence: u32,
) -> Result<RiskParamsInput> {
    let toks = snap.token_count;
    let cats = snap.category_count;
    if toks == 0 || cats == 0 {
        bail!("registry has zero tokens/categories");
    }

    let val_max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let pos_max_age = Duration::from_millis(cfg.risk.stale_position_ms);

    // 1. Resolve stable onchain_cat -> config_cat mapping (survives retirement compaction!).
    let onchain_to_cfg_cat = map_onchain_to_config_categories(cfg, snap)?;
    let mut cfg_cat_to_onchain: HashMap<u8, usize> = HashMap::with_capacity(cats);
    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        if let Some(cfg_c) = maybe_cfg_c {
            cfg_cat_to_onchain.insert(*cfg_c, onchain_c);
        }
    }

    // 2. Resolve category anchors, spreads, targets, and remapped symmetric covariance matrix FIRST.
    let mut category_anchors = vec![0u8; cats];
    let mut anchor_seen = vec![false; cats];
    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c < cats && !anchor_seen[c] {
            category_anchors[c] = tok.index;
            anchor_seen[c] = true;
        }
    }

    let mut category_spreads = vec![0.0f64; cats];
    let mut external_units_by_cat = vec![0.0f64; cats];
    let mut cov_matrix = vec![vec![0.0f64; cats]; cats];

    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        let Some(cfg_c) = *maybe_cfg_c else {
            continue;
        };
        let Some(cat_cfg) = find_category_config(cfg, cfg_c) else {
            continue;
        };
        category_spreads[onchain_c] = cat_cfg.category_spread_bps;
        external_units_by_cat[onchain_c] -= cat_cfg.target_anchor_units;

        // Match anchor symbol strictly inside this onchain category!
        if !cat_cfg.anchor_symbol.trim().is_empty() {
            let anchor_tok = snap
                .tokens
                .iter()
                .find(|t| {
                    usize::from(t.category) == onchain_c
                        && cfg
                            .find_token_by_address(&t.address)
                            .is_some_and(|ct| ct.symbol.eq_ignore_ascii_case(&cat_cfg.anchor_symbol))
                })
                .ok_or_else(|| {
                    anyhow!(
                        "configured anchor '{}' for config category {} not found in onchain category {}",
                        cat_cfg.anchor_symbol,
                        cfg_c,
                        onchain_c
                    )
                })?;
            category_anchors[onchain_c] = anchor_tok.index;
        }

        // Remap covariance row on BOTH axes from config category IDs -> live onchain category indices!
        for (left_cfg_cat, &val) in cat_cfg.covariance_row.iter().enumerate() {
            if let Some(&left_onchain) = cfg_cat_to_onchain.get(&(left_cfg_cat as u8)) {
                cov_matrix[onchain_c][left_onchain] = val;
                cov_matrix[left_onchain][onchain_c] = val;
            }
        }
    }

    // 3. Cache token configs & mark USD prices once per token.
    let mut cfg_tokens: Vec<Option<&TokenConfig>> = Vec::with_capacity(toks);
    let mut token_prices_usd: Vec<Option<f64>> = Vec::with_capacity(toks);
    for tok in &snap.tokens {
        let ct = cfg.find_token_by_address(&tok.address);
        let fresh = ct.and_then(|c| resolve_explicit_valuation(c, valuations, val_max_age));
        cfg_tokens.push(ct);
        token_prices_usd.push(fresh.or(tok.price_usd));
    }

    // 4. Aggregate onchain borrows & Monte offchain shorts into CATEGORY ANCHOR UNITS:
    //    delta_anchor = delta_token * (asset_price_usd / anchor_price_usd)
    //    matching PropAMMLending.updateExposure!
    let mut seen_offchain_instruments: HashSet<(usize, &str)> = HashSet::new();
    for (i, tok) in snap.tokens.iter().enumerate() {
        let c = usize::from(tok.category);
        if c >= cats {
            continue;
        }
        let anchor_idx = usize::from(category_anchors[c]);
        let token_idx = usize::from(tok.index);

        let convert_to_anchor = |delta_token_units: f64| -> Result<f64> {
            if delta_token_units == 0.0 {
                return Ok(0.0);
            }
            if token_idx == anchor_idx {
                return Ok(delta_token_units);
            }
            let asset_px = token_prices_usd[token_idx].ok_or_else(|| {
                anyhow!(
                    "missing USD valuation for token {} needed to convert exposure to anchor units",
                    format_address(&tok.address)
                )
            })?;
            let anchor_px = token_prices_usd[anchor_idx].ok_or_else(|| {
                anyhow!("missing USD valuation for category {c} anchor token index {anchor_idx}")
            })?;
            if asset_px <= 0.0 || anchor_px <= 0.0 {
                bail!("non-positive valuation converting debt/short to anchor units in category {c}");
            }
            Ok(delta_token_units * (asset_px / anchor_px))
        };

        if let Some(&debt_units) = onchain_debt_by_addr.get(&tok.address) {
            external_units_by_cat[c] -= convert_to_anchor(debt_units)?;
        }
        if let Some(&col_units) = onchain_collateral_by_addr.get(&tok.address) {
            external_units_by_cat[c] += convert_to_anchor(col_units)?;
        }

        if matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both)
            && let Some(ct) = cfg_tokens[i]
            && let Some(inst) = ct.monte_position_instrument.as_deref()
            && seen_offchain_instruments.insert((c, inst))
        {
            let pos = shorts
                .get_fresh_scoped(ct.monte_strategy_id.as_deref(), inst, pos_max_age)
                .ok_or_else(|| {
                    anyhow!(
                        "missing or stale Monte offchain position for instrument '{inst}' (token {})",
                        ct.symbol
                    )
                })?;
            let scaled_units = pos * ct.monte_position_unit_scale;
            external_units_by_cat[c] += convert_to_anchor(scaled_units)?;
        }
    }

    let mut category_offsets_micro = vec![0i64; cats];
    for c in 0..cats {
        let micro = (external_units_by_cat[c] * EXPOSURE_SCALE).round();
        if !micro.is_finite() {
            bail!("non-finite external offset in category {c}");
        }
        category_offsets_micro[c] = micro.clamp(i64::MIN as f64, i64::MAX as f64) as i64;
    }

    let mut bid_spreads = vec![0.0f64; toks];
    let mut ask_spreads = vec![0.0f64; toks];
    let mut volume_rates = vec![0.0f64; toks];
    for (i, ct) in cfg_tokens.iter().enumerate() {
        if let Some(ct) = ct {
            bid_spreads[i] = ct.bid_spread_bps;
            ask_spreads[i] = ct.ask_spread_bps;
            volume_rates[i] = ct.volume_rate_bps_per_1000_usd;
        }
    }

    let mut pair_spreads = vec![0.0f64; toks * toks.saturating_sub(1) / 2];
    if !cfg.monte.pair_spreads_bps.is_empty() {
        for right in 1..toks {
            let sym_r = cfg_tokens[right].map(|c| c.symbol.as_str()).unwrap_or("");
            if sym_r.is_empty() {
                continue;
            }
            for (left, ct_left) in cfg_tokens.iter().enumerate().take(right) {
                let sym_l = ct_left.map(|c| c.symbol.as_str()).unwrap_or("");
                if sym_l.is_empty() {
                    continue;
                }
                let bps = cfg
                    .monte
                    .pair_spreads_bps
                    .get(&format!("{sym_l}/{sym_r}"))
                    .or_else(|| cfg.monte.pair_spreads_bps.get(&format!("{sym_r}/{sym_l}")))
                    .copied()
                    .unwrap_or(0.0);
                pair_spreads[right * (right - 1) / 2 + left] = bps;
            }
        }
    }

    Ok(RiskParamsInput {
        token_count: toks,
        category_count: cats,
        lambda: cfg.risk.lambda,
        max_age_blocks: cfg.risk.max_age_blocks,
        widen_per_block_bps: cfg.risk.widen_per_block_bps,
        lending_sequence: snap.lending_sequence,
        registry_generation: snap.registry_generation,
        risk_sequence,
        category_offsets_micro,
        category_spreads_bps: category_spreads,
        category_anchors,
        covariance_matrix: cov_matrix,
        token_bid_spreads_bps: bid_spreads,
        token_ask_spreads_bps: ask_spreads,
        token_volume_rates_bps: volume_rates,
        pair_spreads_bps: pair_spreads,
    })
}

/// Returns true if wrappers must be published because either any token lacks wrapper readiness
/// for the current registry generation OR any configured token/category wrapper setting differs
/// from the live onchain Page 0 state.
pub fn wrappers_need_publish(cfg: &BotConfig, snap: &DecodedPoolSnapshot) -> Result<bool> {
    if snap.token_count == 0 {
        return Ok(false);
    }
    if !snap.all_tokens_wrapper_ready() {
        return Ok(true);
    }
    let desired = build_wrapper_input(cfg, snap, snap.wrapper_sequence.saturating_add(1))?;
    for (i, tok) in snap.tokens.iter().enumerate() {
        if tok.wrapper_kind != desired.kinds[i]
            || tok.wrapper_refund_permille != desired.refunds_permille[i]
            || tok.wrapper_coeff_wad != desired.coefficients_wad[i]
        {
            return Ok(true);
        }
    }
    for (c, cat) in snap.categories.iter().enumerate() {
        if cat.wrapper_target_micro_usd != desired.category_targets_micro_usd[c] {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Builds a compaction-safe `WrapperParamsInput` remapping category targets via live token identity.
pub fn build_wrapper_input(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    wrapper_sequence: u32,
) -> Result<WrapperParamsInput> {
    let toks = snap.token_count;
    let cats = snap.category_count;
    let onchain_to_cfg_cat = map_onchain_to_config_categories(cfg, snap)?;

    let mut coeffs = vec![0u64; toks];
    let mut kinds = vec![0u8; toks];
    let mut refunds = vec![0u16; toks];
    for (i, tok) in snap.tokens.iter().enumerate() {
        if let Some(ct) = cfg.find_token_by_address(&tok.address) {
            kinds[i] = ct.wrapper_kind;
            coeffs[i] = (ct.wrapper_coeff * 1e18).round().clamp(0.0, u64::MAX as f64) as u64;
            refunds[i] = ct.wrapper_refund_permille;
        }
    }

    let mut targets = vec![0u64; cats];
    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        if let Some(cfg_c) = *maybe_cfg_c
            && let Some(cat_cfg) = find_category_config(cfg, cfg_c)
        {
            targets[onchain_c] = (cat_cfg.wrapper_target_usd * 1e6)
                .round()
                .clamp(0.0, u64::MAX as f64) as u64;
        }
    }

    Ok(WrapperParamsInput {
        token_count: toks,
        category_count: cats,
        registry_generation: snap.registry_generation,
        wrapper_sequence,
        coefficients_wad: coeffs,
        kinds,
        refunds_permille: refunds,
        category_targets_micro_usd: targets,
    })
}

/// Fail-closed gate for `ShadowMode::Onchain`: refuses to run against a pool whose onchain
/// `shadowMode()` flag is false so live external swaps & taker trades can never be mixed with shadow mode.
pub fn validate_shadow_mode_snapshot(
    shadow_mode: ShadowMode,
    prop_amm: [u8; 20],
    snap: &DecodedPoolSnapshot,
    rpc_urls: &[String],
) -> Result<()> {
    if shadow_mode == ShadowMode::Onchain && !snap.shadow_mode {
        let addr_hex = format_address(&prop_amm);
        let rpc = rpc_urls.first().map(|s| s.as_str()).unwrap_or("<RPC_URL>");
        bail!(
            "onchain shadow mode refused to start: PropAMM {addr_hex} has shadowMode() == false (live trading is enabled!). \
             Enable onchain shadow mode first with:\n  cast send {addr_hex} \"setShadowMode(bool)\" true --rpc-url {rpc} --private-key $ADMIN_KEY"
        );
    }
    Ok(())
}

/// Builds a synthetic virtual Page 0 snapshot from `BotConfig` so `--shadow-mode local` works
/// out-of-the-box BEFORE deploying a `PropAMM` contract (`prop_amm_address = 0x000...000`).
pub fn build_synthetic_local_snapshot(cfg: &BotConfig, head: &BlockHead) -> Result<DecodedPoolSnapshot> {
    let n = cfg.monte.tokens.len();
    let max_cat = cfg
        .monte
        .tokens
        .iter()
        .map(|t| usize::from(t.category))
        .chain(cfg.monte.categories.iter().map(|c| usize::from(c.category)))
        .max()
        .unwrap_or(0);
    let cat_count = if n == 0 { 0 } else { max_cat + 1 };

    let mut page_words = [Word::zero(); 128];
    // Give virtual tokens/categories INFINITY caps (0xffffff) so local simulation isn't artificially cap-blocked.
    for i in 0..n {
        page_words[usize::from(SLOT_TOKEN_CAP) + i / 10].or_bits((i % 10) * 24, 24, 0x00ff_ffff)?;
    }
    for c in 0..cat_count {
        page_words[usize::from(SLOT_CATEGORY_CAP) + c / 10].or_bits((c % 10) * 24, 24, 0x00ff_ffff)?;
    }

    let mut tokens = Vec::with_capacity(n);
    for (i, t) in cfg.monte.tokens.iter().enumerate() {
        let addr = parse_address(&t.address)?;
        let init_px = t.fixed_price_usd.unwrap_or(1.0);
        let packed_price = encode_price_usd(init_px).unwrap_or(2_000_000);
        let scale = 10f64.powi(i32::from(t.decimals));
        let virtual_bal = ((100_000.0 / init_px) * scale)
            .round()
            .clamp(1.0, u128::MAX as f64) as u128;
        let coeff_wad = (t.wrapper_coeff * 1e18).round().clamp(0.0, u64::MAX as f64) as u64;
        tokens.push(DecodedTokenRecord {
            index: i as u8,
            address: addr,
            decimals: t.decimals,
            category: t.category,
            is_rebasing: t.is_rebasing,
            bid_spread_units: bps_to_u16_units(t.bid_spread_bps).unwrap_or(0),
            ask_spread_units: bps_to_u16_units(t.ask_spread_bps).unwrap_or(0),
            volume_rate_units: bps_to_u16_units(t.volume_rate_bps_per_1000_usd).unwrap_or(0),
            wrapper_kind: t.wrapper_kind,
            wrapper_refund_permille: t.wrapper_refund_permille,
            wrapper_coeff_wad: coeff_wad,
            enabled: true,
            risk_ready: true,
            wrapper_ready: true,
            packed_price,
            price_usd: Some(init_px),
            accounted_units: virtual_bal,
            physical_balance: virtual_bal,
            stored_multiplier: if t.is_rebasing { 1_000_000_000_000_000_000 } else { 0 },
        });
    }

    let mut categories = Vec::with_capacity(cat_count);
    for c in 0..cat_count {
        let cfg_cat = cfg.monte.categories.iter().find(|cc| usize::from(cc.category) == c);
        let anchor_idx = cfg_cat
            .and_then(|cc| {
                cfg.monte
                    .tokens
                    .iter()
                    .position(|t| t.symbol.eq_ignore_ascii_case(&cc.anchor_symbol))
            })
            .or_else(|| tokens.iter().position(|t| usize::from(t.category) == c))
            .unwrap_or(0) as u8;
        let spread_units = cfg_cat
            .and_then(|cc| bps_to_u16_units(cc.category_spread_bps).ok())
            .unwrap_or(0);
        let wrapper_target_micro = cfg_cat
            .map(|cc| (cc.wrapper_target_usd * EXPOSURE_SCALE).round().clamp(0.0, u64::MAX as f64) as u64)
            .unwrap_or(0);
        categories.push(DecodedCategoryRecord {
            category: c as u8,
            external_offset_micro: 0,
            category_spread_units: spread_units,
            anchor_token_index: anchor_idx,
            wrapper_target_micro_usd: wrapper_target_micro,
        });
    }

    let mask_n = if n == 0 { 0 } else { (1u64 << n) - 1 };
    let sides_mask = if n == 0 { 0 } else { (1u64 << (2 * n)) - 1 };
    let mut pair_mask_0 = Word::zero();
    let mut pair_mask_1 = Word::zero();
    for i in 0..n {
        for j in 0..n {
            if i == j {
                continue;
            }
            let p = i * 19 + if j > i { j - 1 } else { j };
            if p < 250 {
                pair_mask_0.or_bits(p, 1, 1)?;
            } else {
                pair_mask_1.or_bits(p - 250, 1, 1)?;
            }
        }
    }

    Ok(DecodedPoolSnapshot {
        schema_version: prop_amm_core::wire::WIRE_VERSION as u16,
        block_number: head.block_number,
        base_fee_per_gas: head.base_fee_wei,
        parent_block_hash: head.block_hash,
        layout_version: prop_amm_core::wire::LAYOUT_VERSION,
        token_count: n,
        category_count: cat_count,
        price_sequence: 0,
        posted_block: 0,
        sides_mask,
        paused: false,
        enabled: true,
        risk_ready: true,
        wrapper_ready: true,
        max_age: cfg.risk.max_age_blocks,
        widen_per_block_units: bps_to_u16_units(cfg.risk.widen_per_block_bps).unwrap_or(50),
        lambda_q: (cfg.risk.lambda * prop_amm_core::wire::LAMBDA_SCALE).round().max(0.0) as u32,
        registry_generation: 1,
        risk_sequence: 1,
        wrapper_sequence: 1,
        lending_sequence: 0,
        admin: [0u8; 20],
        taker_contract: [0u8; 20],
        shadow_mode: true,
        token_enabled_mask: mask_n,
        token_risk_ready_mask: mask_n,
        token_wrapper_ready_mask: mask_n,
        defense: default_defense_config(),
        pair_mask_0,
        pair_mask_1,
        tokens,
        categories,
        covariance_ticks: vec![vec![0; cat_count]; cat_count],
        native_balance_wei: 0,
        neverland_pool: [0u8; 20],
        neverland_borrow_mask: 0,
        neverland_provider: [0u8; 20],
        neverland_oracle: [0u8; 20],
        neverland_collateral: [0u8; 20],
        euler_evc: [0u8; 20],
        wmon: parse_address(&cfg.contract.wmon_address)?,
        fastlane_auction: parse_address(&cfg.contract.fastlane_auction_address)?,
        page_words,
    })
}

pub(super) fn empty_placeholder_snapshot() -> DecodedPoolSnapshot {
    DecodedPoolSnapshot {
        schema_version: prop_amm_core::wire::WIRE_VERSION as u16,
        block_number: 0,
        base_fee_per_gas: 0,
        parent_block_hash: [0u8; 32],
        layout_version: prop_amm_core::wire::LAYOUT_VERSION,
        token_count: 0,
        category_count: 0,
        price_sequence: 0,
        posted_block: 0,
        sides_mask: 0,
        paused: false,
        enabled: false,
        risk_ready: false,
        wrapper_ready: false,
        max_age: 20,
        widen_per_block_units: 50,
        lambda_q: 0,
        registry_generation: 0,
        risk_sequence: 0,
        wrapper_sequence: 0,
        lending_sequence: 0,
        admin: [0u8; 20],
        taker_contract: [0u8; 20],
        shadow_mode: false,
        token_enabled_mask: 0,
        token_risk_ready_mask: 0,
        token_wrapper_ready_mask: 0,
        defense: default_defense_config(),
        pair_mask_0: Word::zero(),
        pair_mask_1: Word::zero(),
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
        page_words: [Word::zero(); 128],
    }
}
