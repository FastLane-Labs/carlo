//! Pure deterministic Maker price, risk, wrapper planning and shadow-mode snapshot builders.
//!
//! Takes `&SignalState` and explicit `now: Instant` (zero locks, zero syscalls) so live trading
//! and deterministic offline replay execute the exact same math.

use crate::signals::{SIDES_BOTH, SignalState};
use crate::world::SignalBindings;
use anyhow::{Result, anyhow, bail};
use carlo_core::chain_feed::ChainBlockHead;
use carlo_core::config::{BorrowsMode, BotConfig, CategoryConfig, ShadowMode, TokenConfig};
use carlo_core::snapshot::{DecodedCategoryRecord, DecodedPoolSnapshot, DecodedTokenRecord};
use carlo_core::wire::{
    DefenseConfig, EXPOSURE_SCALE, RiskParamsInput, SLOT_CATEGORY_CAP, SLOT_TOKEN_CAP, Word,
    WrapperParamsInput, bps_to_u16_units, encode_price_usd, format_address, parse_address,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::{Duration, Instant};

#[derive(Clone, Debug)]
pub struct PricePlan {
    pub packed_prices: Vec<u64>,
    pub prices_usd: Vec<f64>,
    pub token_active: Vec<bool>,
    pub effective_spreads_bps: Vec<f64>,
    pub sides_mask: u64,
}

pub fn resolve_explicit_valuation(
    ct: &TokenConfig,
    signals: &SignalState,
    now: Instant,
    max_age: Duration,
) -> Option<f64> {
    if let Some(fixed) = ct.fixed_price_usd {
        return (fixed.is_finite() && fixed > 0.0).then_some(fixed);
    }
    let key = ct.monte_valuation_key.as_deref()?;
    let px = signals.get_valuation_scoped(ct.monte_strategy_id.as_deref(), key, now, max_age)?;
    (px.is_finite() && px > 0.0).then_some(px)
}

/// Side bits (`SIDE_BID` = bit 0, `SIDE_ASK` = bit 1) an external risk process allows for a
/// token, from its `monte_valuation_key`. Tokens without a key default to both sides open.
pub fn allowed_side_bits(
    ct: Option<&TokenConfig>,
    signals: &SignalState,
    now: Instant,
    max_age: Duration,
) -> u64 {
    match ct.and_then(|c| c.monte_valuation_key.as_deref().map(|k| (c, k))) {
        Some((c, key)) => {
            signals.allowed_sides_scoped(c.monte_strategy_id.as_deref(), key, now, max_age)
        }
        None => SIDES_BOTH,
    }
}

fn find_category_config(cfg: &BotConfig, cfg_cat: u8) -> Option<&CategoryConfig> {
    cfg.monte.categories.iter().find(|c| c.category == cfg_cat)
}

pub fn token_symbol_for_addr<'a>(cfg: &'a BotConfig, addr: [u8; 20]) -> Cow<'a, str> {
    match cfg.find_token_by_address(&addr) {
        Some(tok) => Cow::Borrowed(tok.symbol.as_str()),
        None => Cow::Owned(format_address(&addr)),
    }
}

pub fn default_defense_config() -> DefenseConfig {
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

#[inline]
pub(crate) fn lookup_pair_spread_bps(map: &BTreeMap<String, f64>, sa: &str, sb: &str) -> f64 {
    if map.is_empty() {
        return 0.0;
    }
    let get_pair = |x: &str, y: &str| -> Option<f64> {
        let needed = x.len() + 1 + y.len();
        if needed <= 64 {
            let mut buf = [0u8; 64];
            buf[..x.len()].copy_from_slice(x.as_bytes());
            buf[x.len()] = b'/';
            buf[x.len() + 1..needed].copy_from_slice(y.as_bytes());
            // SAFETY: `x`, `"/"`, and `y` are valid UTF-8.
            let s = unsafe { std::str::from_utf8_unchecked(&buf[..needed]) };
            map.get(s).copied()
        } else {
            map.get(&format!("{x}/{y}")).copied()
        }
    };
    if let Some(v) = get_pair(sa, sb).or_else(|| get_pair(sb, sa)) {
        return v;
    }
    // Case-insensitive fallback matching the documented contract in `prop_amm.example.toml`.
    for (k, &v) in map {
        if let Some((a, b)) = k.split_once('/') {
            let (a, b) = (a.trim(), b.trim());
            if (a.eq_ignore_ascii_case(sa) && b.eq_ignore_ascii_case(sb))
                || (a.eq_ignore_ascii_case(sb) && b.eq_ignore_ascii_case(sa))
            {
                return v;
            }
        }
    }
    0.0
}

/// Computes which categories have compromised valuation or offchain-hedge dependencies
/// (propagated across nonzero Kelly covariance entries when `lambda > 0`).
pub fn compute_compromised_categories(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
) -> Vec<bool> {
    compute_compromised_categories_inner(cfg, None, snap, signals, now)
}

/// Fast slot-bound version of [`compute_compromised_categories`] using pre-resolved
/// [`SignalBindings`] (zero string allocations, zero hash lookups, binary address matching).
pub fn compute_compromised_categories_bound(
    cfg: &BotConfig,
    bindings: &SignalBindings,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
) -> Vec<bool> {
    let b = bindings.matches_store(signals).then_some(bindings);
    compute_compromised_categories_inner(cfg, b, snap, signals, now)
}

fn compute_compromised_categories_inner(
    cfg: &BotConfig,
    bindings: Option<&SignalBindings>,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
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
        let (cfg_tok, fresh_px) = if let Some(b) = bindings {
            match b.token_binding(&tok.address) {
                Some(tb) => (
                    cfg.monte.tokens.get(tb.config_index()),
                    b.resolve_token_binding(tb, signals, now, max_age),
                ),
                None => (None, None),
            }
        } else {
            let ct = cfg.find_token_by_address(&tok.address);
            let px = ct.and_then(|t| resolve_explicit_valuation(t, signals, now, max_age));
            (ct, px)
        };

        if check_offchain_hedges
            && let Some(ct) = cfg_tok
            && let Some(inst) = ct.monte_position_instrument.as_deref()
            && signals
                .get_short_scoped(ct.monte_strategy_id.as_deref(), inst, now, pos_max_age)
                .is_none()
        {
            compromised[c] = true;
        }

        let fresh_encodable = fresh_px.is_some_and(|px| encode_price_usd(px).is_ok());
        if !fresh_encodable {
            let has_inventory = tok.physical_balance > 0 || tok.accounted_units > 0;
            let is_offset_anchor = snap.categories.get(c).is_some_and(|cat| {
                cat.anchor_token_index == tok.index && cat.external_offset_micro != 0
            });
            if has_inventory || is_offset_anchor {
                compromised[c] = true;
            }
        }
    }

    if snap.lambda_q > 0 && snap.covariance_ticks.len() == cats {
        if cats <= 64 {
            let mut initial_mask = 0u64;
            for (c, &comp) in compromised.iter().enumerate() {
                if comp {
                    initial_mask |= 1u64 << c;
                }
            }
            let mut rem = initial_mask;
            while rem != 0 {
                let c = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                for (other, other_flag) in compromised.iter_mut().enumerate() {
                    if snap.covariance_ticks[c].get(other).copied().unwrap_or(0) != 0 {
                        *other_flag = true;
                    }
                }
            }
        } else {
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
    }
    compromised
}

/// Builds a safe Maker Lane-1 price plan with default compromised-category computation.
pub fn build_price_plan(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
) -> Result<PricePlan> {
    let compromised = compute_compromised_categories(cfg, snap, signals, now);
    build_price_plan_with_compromised(cfg, snap, signals, now, &compromised)
}

/// Builds a safe Maker Lane-1 price plan honoring a caller-supplied `compromised_cats` mask so
/// custom [`crate::strategy::RiskPolicy::compute_compromised_categories`] halts always govern
/// Maker quotes as well as Taker execution.
pub fn build_price_plan_with_compromised(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
    compromised_cats: &[bool],
) -> Result<PricePlan> {
    build_price_plan_inner(cfg, None, snap, signals, now, compromised_cats, None)
}

/// Computes the signal-independent effective one-way spread (bps) per active token for Maker
/// `cadence.*.spread_move_pct` evaluation. Safe to cache across signal ticks until
/// `(registry_generation, risk_sequence, pair_mask_0, pair_mask_1)` changes.
pub fn compute_effective_spreads_bps(cfg: &BotConfig, snap: &DecodedPoolSnapshot) -> Vec<f64> {
    let n = snap.token_count;
    if n == 0 {
        return Vec::new();
    }
    let mut bid_bps_arr = [0.0f64; 32];
    let mut ask_bps_arr = [0.0f64; 32];
    let mut cat_bps_arr = [0.0f64; 32];
    let mut cfg_toks_arr: [Option<&TokenConfig>; 32] = [None; 32];
    let mut bid_bps_heap = Vec::new();
    let mut ask_bps_heap = Vec::new();
    let mut cat_bps_heap = Vec::new();
    let mut cfg_toks_heap = Vec::new();
    let bid_bps_slice: &mut [f64] = if n <= 32 {
        &mut bid_bps_arr[..n]
    } else {
        bid_bps_heap.resize(n, 0.0);
        &mut bid_bps_heap
    };
    let ask_bps_slice: &mut [f64] = if n <= 32 {
        &mut ask_bps_arr[..n]
    } else {
        ask_bps_heap.resize(n, 0.0);
        &mut ask_bps_heap
    };
    let cat_bps_slice: &mut [f64] = if n <= 32 {
        &mut cat_bps_arr[..n]
    } else {
        cat_bps_heap.resize(n, 0.0);
        &mut cat_bps_heap
    };
    let cfg_toks_slice: &mut [Option<&TokenConfig>] = if n <= 32 {
        &mut cfg_toks_arr[..n]
    } else {
        cfg_toks_heap.resize(n, None);
        &mut cfg_toks_heap
    };
    for (i, tok) in snap.tokens.iter().take(n).enumerate() {
        let cfg_tok = cfg.find_token_by_address(&tok.address);
        bid_bps_slice[i] = cfg_tok
            .map(|c| c.bid_spread_bps)
            .unwrap_or_else(|| f64::from(tok.bid_spread_units) / 100.0);
        ask_bps_slice[i] = cfg_tok
            .map(|c| c.ask_spread_bps)
            .unwrap_or_else(|| f64::from(tok.ask_spread_units) / 100.0);
        cat_bps_slice[i] = cfg_tok
            .and_then(|c| find_category_config(cfg, c.category))
            .map(|cat| cat.category_spread_bps)
            .or_else(|| {
                snap.categories
                    .get(usize::from(tok.category))
                    .map(|cat| f64::from(cat.category_spread_units) / 100.0)
            })
            .unwrap_or(0.0);
        cfg_toks_slice[i] = cfg_tok;
    }
    compute_effective_spreads_from_slices(
        cfg,
        snap,
        bid_bps_slice,
        ask_bps_slice,
        cat_bps_slice,
        cfg_toks_slice,
    )
}

fn compute_effective_spreads_from_slices(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    bid_bps_vec: &[f64],
    ask_bps_vec: &[f64],
    cat_bps_vec: &[f64],
    cfg_toks: &[Option<&TokenConfig>],
) -> Vec<f64> {
    let n = bid_bps_vec.len();
    let has_pair_spreads = !cfg.monte.pair_spreads_bps.is_empty();
    let mut eff_spreads = Vec::with_capacity(n);
    for i in 0..n {
        let mut min_enabled = f64::INFINITY;
        let mut min_any = f64::INFINITY;
        let sym_i = cfg_toks[i].map(|c| c.symbol.as_str());
        for j in 0..n {
            if i == j {
                continue;
            }
            let ps = if has_pair_spreads
                && let (Some(sa), Some(sb)) = (sym_i, cfg_toks[j].map(|c| c.symbol.as_str()))
            {
                lookup_pair_spread_bps(&cfg.monte.pair_spreads_bps, sa, sb)
            } else {
                0.0
            };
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
    eff_spreads
}

/// Fast slot-bound version of [`build_price_plan_with_compromised`] using pre-resolved
/// [`SignalBindings`] (zero string allocations, zero hash lookups, zero hex parsing).
///
/// Custom plan builders that manage their own side-selection pass should call
/// [`crate::strategy::risk::apply_xstock_holds_to_plan`] after finalizing side choices and before
/// submitting the [`PricePlan`] so held rebasing xStocks never quote through imminent or unsynced
/// multiplier updates:
///
/// ```no_run
/// # use carlo_bot::planning::PricePlan;
/// # use carlo_bot::world::WorldState;
/// # use carlo_core::snapshot::DecodedPoolSnapshot;
/// # fn finalize(world: &WorldState, snap: &DecodedPoolSnapshot, mut plan: PricePlan) -> PricePlan {
/// use carlo_bot::strategy::risk::apply_xstock_holds_to_plan;
///
/// apply_xstock_holds_to_plan(world, snap, &mut plan);
/// # plan
/// # }
/// ```
pub fn build_price_plan_bound(
    cfg: &BotConfig,
    bindings: &SignalBindings,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
    compromised_cats: &[bool],
) -> Result<PricePlan> {
    let b = bindings.matches_store(signals).then_some(bindings);
    build_price_plan_inner(cfg, b, snap, signals, now, compromised_cats, None)
}

/// Same as [`build_price_plan_bound`], reusing precomputed `cached_effective_spreads` to skip the
/// signal-independent O(n²) pair-spread scan on every signal tick.
pub fn build_price_plan_bound_with_spreads(
    cfg: &BotConfig,
    bindings: &SignalBindings,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
    compromised_cats: &[bool],
    cached_effective_spreads: &[f64],
) -> Result<PricePlan> {
    let b = bindings.matches_store(signals).then_some(bindings);
    let cached = (cached_effective_spreads.len() == snap.token_count)
        .then_some(cached_effective_spreads);
    build_price_plan_inner(cfg, b, snap, signals, now, compromised_cats, cached)
}

fn build_price_plan_inner(
    cfg: &BotConfig,
    bindings: Option<&SignalBindings>,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
    compromised_cats: &[bool],
    cached_effective_spreads: Option<&[f64]>,
) -> Result<PricePlan> {
    let max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let n = snap.token_count;
    let cats = snap.category_count;
    if n == 0 {
        bail!("no active tokens in registry");
    }

    let mut packed_prices = Vec::with_capacity(n);
    let mut prices_usd = Vec::with_capacity(n);
    let mut is_fresh_arr = [false; 32];
    let mut cfg_toks_arr: [Option<&TokenConfig>; 32] = [None; 32];
    let mut is_fresh_heap = Vec::new();
    let mut cfg_toks_heap = Vec::new();
    let (is_fresh, cfg_toks): (&mut [bool], &mut [Option<&TokenConfig>]) = if n <= 32 {
        (&mut is_fresh_arr[..n], &mut cfg_toks_arr[..n])
    } else {
        is_fresh_heap.resize(n, false);
        cfg_toks_heap.resize(n, None);
        (&mut is_fresh_heap, &mut cfg_toks_heap)
    };

    let need_spreads = cached_effective_spreads.is_none();
    let mut bid_bps_arr = [0.0f64; 32];
    let mut ask_bps_arr = [0.0f64; 32];
    let mut cat_bps_arr = [0.0f64; 32];
    let mut bid_bps_heap = Vec::new();
    let mut ask_bps_heap = Vec::new();
    let mut cat_bps_heap = Vec::new();
    let (bid_bps_slice, ask_bps_slice, cat_bps_slice): (&mut [f64], &mut [f64], &mut [f64]) =
        if !need_spreads {
            (&mut [], &mut [], &mut [])
        } else if n <= 32 {
            (
                &mut bid_bps_arr[..n],
                &mut ask_bps_arr[..n],
                &mut cat_bps_arr[..n],
            )
        } else {
            bid_bps_heap.resize(n, 0.0);
            ask_bps_heap.resize(n, 0.0);
            cat_bps_heap.resize(n, 0.0);
            (&mut bid_bps_heap, &mut ask_bps_heap, &mut cat_bps_heap)
        };

    for (i, tok) in snap.tokens.iter().enumerate() {
        let (cfg_tok, fresh_px) = if let Some(b) = bindings {
            match b.token_binding(&tok.address) {
                Some(tb) => (
                    cfg.monte.tokens.get(tb.config_index()),
                    b.resolve_token_binding(tb, signals, now, max_age),
                ),
                None => (None, None),
            }
        } else {
            let ct = cfg.find_token_by_address(&tok.address);
            let px = ct.and_then(|t| resolve_explicit_valuation(t, signals, now, max_age));
            (ct, px)
        };

        let encoded_fresh = fresh_px.and_then(|px| encode_price_usd(px).ok().map(|p| (p, px)));
        match encoded_fresh {
            Some((packed, px)) => {
                packed_prices.push(packed);
                prices_usd.push(px);
                is_fresh[i] = true;
            }
            None => {
                // Missing, invalid, or out-of-range unencodable valuation: fail closed on this
                // token (`is_fresh[i] = false`, sides pulled to 0) while preserving the last valid
                // onchain mark so healthy uncorrelated tokens keep publishing and urgent side
                // pulls are never frozen.
                if tok.packed_price != 0 {
                    if let Some(onchain_px) = tok.price_usd {
                        packed_prices.push(tok.packed_price);
                        prices_usd.push(onchain_px);
                    } else {
                        bail!(
                            "token index {i} ({}) has no encodable fresh valuation and invalid onchain mark",
                            format_address(&tok.address)
                        );
                    }
                } else {
                    let c = usize::from(tok.category);
                    let has_inventory = tok.physical_balance > 0 || tok.accounted_units > 0;
                    let is_offset_anchor = snap.categories.get(c).is_some_and(|cat| {
                        cat.anchor_token_index == tok.index && cat.external_offset_micro != 0
                    });
                    if !has_inventory && !is_offset_anchor {
                        packed_prices.push(encode_price_usd(1.0)?);
                        prices_usd.push(1.0);
                    } else {
                        bail!(
                            "token index {i} ({}) has no encodable fresh valuation and no onchain mark",
                            format_address(&tok.address)
                        );
                    }
                }
            }
        }

        cfg_toks[i] = cfg_tok;
        if need_spreads {
            bid_bps_slice[i] = cfg_tok
                .map(|c| c.bid_spread_bps)
                .unwrap_or_else(|| f64::from(tok.bid_spread_units) / 100.0);
            ask_bps_slice[i] = cfg_tok
                .map(|c| c.ask_spread_bps)
                .unwrap_or_else(|| f64::from(tok.ask_spread_units) / 100.0);
            cat_bps_slice[i] = cfg_tok
                .and_then(|c| find_category_config(cfg, c.category))
                .map(|cat| cat.category_spread_bps)
                .or_else(|| {
                    snap.categories
                        .get(usize::from(tok.category))
                        .map(|cat| f64::from(cat.category_spread_units) / 100.0)
                })
                .unwrap_or(0.0);
        }
    }

    let eff_spreads = match cached_effective_spreads {
        Some(cached) => cached.to_vec(),
        None => compute_effective_spreads_from_slices(
            cfg,
            snap,
            bid_bps_slice,
            ask_bps_slice,
            cat_bps_slice,
            cfg_toks,
        ),
    };

    let mut sides_mask = 0u64;
    let mut token_active = Vec::with_capacity(n);
    let check_side_controls = !signals.side_controls_is_empty();
    for (i, tok) in snap.tokens.iter().enumerate() {
        let c = usize::from(tok.category);
        let cat_ok = c < cats && !compromised_cats.get(c).copied().unwrap_or(false);
        let live = is_fresh[i] && cat_ok;
        if live {
            let allowed = if check_side_controls {
                allowed_side_bits(cfg_toks[i], signals, now, max_age)
            } else {
                SIDES_BOTH
            };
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

/// Maps each live onchain category index `0..snap.category_count` to its configured
/// `CategoryConfig.category` ID by inspecting live token addresses (survives retirement compaction).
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

/// Collects fresh offchain short positions keyed by token index (for passing to background Lane 2
/// workers without locking `SignalState`).
pub fn snapshot_offchain_shorts(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
) -> Result<Vec<(usize, f64)>> {
    if !matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both) {
        return Ok(Vec::new());
    }
    let pos_max_age = Duration::from_millis(cfg.risk.stale_position_ms);
    let mut seen: HashSet<(usize, &str)> = HashSet::new();
    let mut out = Vec::new();
    for (i, tok) in snap.tokens.iter().enumerate() {
        let c = usize::from(tok.category);
        if let Some(ct) = cfg.find_token_by_address(&tok.address)
            && let Some(inst) = ct.monte_position_instrument.as_deref()
            && seen.insert((c, inst))
        {
            let pos = signals
                .get_short_scoped(ct.monte_strategy_id.as_deref(), inst, now, pos_max_age)
                .ok_or_else(|| {
                    anyhow!(
                        "missing or stale Monte offchain position for instrument '{inst}' (token {})",
                        ct.symbol
                    )
                })?;
            out.push((i, pos * ct.monte_position_unit_scale));
        }
    }
    Ok(out)
}

/// Builds a compaction-safe, anchor-unit-exact `RiskParamsInput` from live onchain state, token
/// USD marks, verified onchain debts/collaterals, and pre-collected offchain short exposures.
#[allow(clippy::too_many_arguments)]
pub fn build_risk_input_from_slices(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    token_prices_usd: &[Option<f64>],
    offchain_shorts: &[(usize, f64)],
    onchain_debt_by_addr: &HashMap<[u8; 20], f64>,
    onchain_collateral_by_addr: &HashMap<[u8; 20], f64>,
    risk_sequence: u32,
) -> Result<RiskParamsInput> {
    let toks = snap.token_count;
    let cats = snap.category_count;
    if toks == 0 || cats == 0 {
        bail!("registry has zero tokens/categories");
    }

    let onchain_to_cfg_cat = map_onchain_to_config_categories(cfg, snap)?;
    let mut cfg_cat_to_onchain: HashMap<u8, usize> = HashMap::with_capacity(cats);
    for (onchain_c, maybe_cfg_c) in onchain_to_cfg_cat.iter().enumerate() {
        if let Some(cfg_c) = maybe_cfg_c {
            cfg_cat_to_onchain.insert(*cfg_c, onchain_c);
        }
    }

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

        for (left_cfg_cat, &val) in cat_cfg.covariance_row.iter().enumerate() {
            if let Some(&left_onchain) = cfg_cat_to_onchain.get(&(left_cfg_cat as u8)) {
                cov_matrix[onchain_c][left_onchain] = val;
                cov_matrix[left_onchain][onchain_c] = val;
            }
        }
    }

    let cfg_tokens: Vec<Option<&TokenConfig>> = snap
        .tokens
        .iter()
        .map(|tok| cfg.find_token_by_address(&tok.address))
        .collect();
    let effective_prices: Vec<Option<f64>> = snap
        .tokens
        .iter()
        .enumerate()
        .map(|(i, tok)| token_prices_usd.get(i).copied().flatten().or(tok.price_usd))
        .collect();

    let convert_to_anchor = |token_idx: usize, c: usize, delta_units: f64| -> Result<f64> {
        if delta_units == 0.0 {
            return Ok(0.0);
        }
        let anchor_idx = usize::from(category_anchors[c]);
        if token_idx == anchor_idx {
            return Ok(delta_units);
        }
        let asset_px = effective_prices[token_idx].ok_or_else(|| {
            anyhow!(
                "missing USD valuation for token index {token_idx} needed to convert exposure to anchor units"
            )
        })?;
        let anchor_px = effective_prices[anchor_idx].ok_or_else(|| {
            anyhow!("missing USD valuation for category {c} anchor token index {anchor_idx}")
        })?;
        if asset_px <= 0.0 || anchor_px <= 0.0 {
            bail!("non-positive valuation converting debt/short to anchor units in category {c}");
        }
        Ok(delta_units * (asset_px / anchor_px))
    };

    for tok in &snap.tokens {
        let c = usize::from(tok.category);
        if c >= cats {
            continue;
        }
        let token_idx = usize::from(tok.index);
        if let Some(&debt_units) = onchain_debt_by_addr.get(&tok.address) {
            external_units_by_cat[c] -= convert_to_anchor(token_idx, c, debt_units)?;
        }
        if let Some(&col_units) = onchain_collateral_by_addr.get(&tok.address) {
            external_units_by_cat[c] += convert_to_anchor(token_idx, c, col_units)?;
        }
    }
    for &(tok_idx, scaled_units) in offchain_shorts {
        if let Some(tok) = snap.tokens.get(tok_idx) {
            let c = usize::from(tok.category);
            if c < cats {
                external_units_by_cat[c] +=
                    convert_to_anchor(usize::from(tok.index), c, scaled_units)?;
            }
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
                let bps = lookup_pair_spread_bps(&cfg.monte.pair_spreads_bps, sym_l, sym_r);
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

/// Convenience wrapper reading live marks & shorts straight from `&SignalState`.
pub fn build_risk_input(
    cfg: &BotConfig,
    snap: &DecodedPoolSnapshot,
    signals: &SignalState,
    now: Instant,
    onchain_debt_by_addr: &HashMap<[u8; 20], f64>,
    onchain_collateral_by_addr: &HashMap<[u8; 20], f64>,
    risk_sequence: u32,
) -> Result<RiskParamsInput> {
    let val_max_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let prices: Vec<Option<f64>> = snap
        .tokens
        .iter()
        .map(|tok| {
            cfg.find_token_by_address(&tok.address)
                .and_then(|ct| resolve_explicit_valuation(ct, signals, now, val_max_age))
                .or(tok.price_usd)
        })
        .collect();
    let shorts = snapshot_offchain_shorts(cfg, snap, signals, now)?;
    build_risk_input_from_slices(
        cfg,
        snap,
        &prices,
        &shorts,
        onchain_debt_by_addr,
        onchain_collateral_by_addr,
        risk_sequence,
    )
}

/// Returns true if Lane 4 (`pushWrapperParams`) must be published.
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
/// `shadowMode()` flag is false.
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

/// Builds a synthetic virtual Page 0 snapshot from `BotConfig` for `--shadow-mode local`.
pub fn build_synthetic_local_snapshot(
    cfg: &BotConfig,
    head: &ChainBlockHead,
) -> Result<DecodedPoolSnapshot> {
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
    for i in 0..n {
        page_words[usize::from(SLOT_TOKEN_CAP) + i / 10].or_bits(
            (i % 10) * 24,
            24,
            0x00ff_ffff,
        )?;
    }
    for c in 0..cat_count {
        page_words[usize::from(SLOT_CATEGORY_CAP) + c / 10].or_bits(
            (c % 10) * 24,
            24,
            0x00ff_ffff,
        )?;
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
            stored_multiplier: if t.is_rebasing {
                1_000_000_000_000_000_000
            } else {
                0
            },
        });
    }

    let mut categories = Vec::with_capacity(cat_count);
    for c in 0..cat_count {
        let cfg_cat = cfg
            .monte
            .categories
            .iter()
            .find(|cc| usize::from(cc.category) == c);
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
            .map(|cc| {
                (cc.wrapper_target_usd * EXPOSURE_SCALE)
                    .round()
                    .clamp(0.0, u64::MAX as f64) as u64
            })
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
        schema_version: carlo_core::wire::WIRE_VERSION as u16,
        block_number: head.block_number,
        base_fee_per_gas: head.base_fee_wei,
        parent_block_hash: head.block_hash,
        layout_version: carlo_core::wire::LAYOUT_VERSION,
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
        lambda_q: (cfg.risk.lambda * carlo_core::wire::LAMBDA_SCALE)
            .round()
            .max(0.0) as u32,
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
