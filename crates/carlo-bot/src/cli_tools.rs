//! Onboarding, diagnostics, shadow-swap, key-generation, and offline admin setup-plan helpers.
//!
//! Security boundary: none of these commands EVER ask for or read a cold `admin` / beacon-owner
//! private key. Commands that require admin privileges (`plan-setup`, `plan-upgrade`) output
//! copy-pasteable `cast send` commands referencing `$ADMIN_KEY` so the operator signs them offline
//! or via hardware wallet.

use crate::leader::FastLaneLeaderClient;
use crate::maker_shutdown::{
    MakerShutdownConfig, MakerShutdownController, inspect_maker_control_pair,
};
use crate::monte_nats::{MonteNatsConfig, spawn_monte_nats_listener};
use crate::moose::{MooseClient, extract_depth_lanes};
use crate::moose_stream::MooseDepthStreamEvent;
use crate::protocol::Event;
use crate::rpc::{FactoryPoolStatus, RpcClient};
use crate::runtime::{RpcTxTransport, event_channel};
use crate::signals::SignalState;
use anyhow::{Context, Result, bail};
use carlo_core::config::{BorrowsMode, BotConfig, TokenConfig};
use carlo_core::gas_scaler::GasScaler;
use carlo_core::signer::LocalSigner;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::{
    bps_to_u16_units, encode_price_usd, encode_psd_covariance, format_address, parse_address,
};
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinSet;

fn load_env_public_addresses(env_name: &str, comma_separated: bool) -> Vec<[u8; 20]> {
    let Ok(raw) = std::env::var(env_name) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let iter: Box<dyn Iterator<Item = &str>> = if comma_separated {
        Box::new(raw.split(','))
    } else {
        Box::new(std::iter::once(raw.as_str()))
    };
    for part in iter {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            continue;
        }
        if let Ok(signer) = LocalSigner::from_hex(trimmed) {
            out.push(signer.address());
        }
    }
    out
}

fn format_cap_raw(raw: u128, decimals: u8) -> String {
    if raw == u128::MAX {
        "UNLIMITED".to_owned()
    } else if raw == 0 {
        "0 [ZERO CAP!]".to_owned()
    } else {
        let human = (raw as f64) / 10f64.powi(i32::from(decimals));
        format!("{human:.2}")
    }
}

fn format_cap_usd(raw_wad: u128) -> String {
    if raw_wad == u128::MAX {
        "UNLIMITED".to_owned()
    } else if raw_wad == 0 {
        "$0 [ZERO CAP!]".to_owned()
    } else {
        format!("${:.2}", (raw_wad as f64) / 1e18)
    }
}

fn symbol_for_addr(cfg: &BotConfig, addr: [u8; 20]) -> String {
    cfg.find_token_by_address(&addr)
        .map(|t| t.symbol.clone())
        .unwrap_or_else(|| "<UNCONFIGURED>".to_owned())
}

// -----------------------------------------------------------------------------
// 1. Enriched `inspect`
// -----------------------------------------------------------------------------

pub async fn cmd_inspect(config: &Path) -> Result<()> {
    let (cfg, ignored) = BotConfig::load_with_diagnostics(config, false)?;
    crate::warn_ignored_config_keys(config, &ignored);
    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let head = rpc.latest_block_head().await?;
    let tag = head.block_tag();
    let factory_opt = cfg
        .contract
        .factory_address
        .as_deref()
        .and_then(|s| parse_address(s).ok().map(|a| (s, a)))
        .filter(|(_, a)| *a != [0u8; 20]);

    let (snap, reserve, refiller, manager, factory_status) = tokio::join!(
        rpc.read_prop_amm_state_at(prop_amm, &tag),
        rpc.read_native_reserve_config_at(prop_amm, &tag),
        rpc.read_role_at(prop_amm, "gasRefiller()", &tag),
        rpc.read_role_at(prop_amm, "lendingManager()", &tag),
        async {
            if let Some((factory_str, factory)) = factory_opt {
                Some((
                    factory_str,
                    factory,
                    rpc.read_factory_pool_status_at(factory, prop_amm, &tag).await,
                ))
            } else {
                None
            }
        },
    );
    let snap = snap?;
    let unavailable = |err: anyhow::Error| format!("unavailable ({err})");
    let reserve = reserve
        .map(|(floor, target)| {
            format!(
                "floor={:.4}, target={:.4}",
                floor as f64 / 1e18,
                target as f64 / 1e18
            )
        })
        .unwrap_or_else(unavailable);

    let scaler = GasScaler::new(cfg.gas.auto_gas_headroom_pct, cfg.cadence.fastlane.gas_overhead);
    let scaled = scaler.compute(snap.registry_generation, snap.token_count, snap.category_count);

    println!("=== Onchain PropAMM State ({}) ===", format_address(&prop_amm));
    println!(
        "Block: {}  BaseFee: {:.2} gwei  NativeBalance: {:.4} MON ({reserve})",
        snap.block_number,
        (snap.base_fee_per_gas as f64) / 1e9,
        (snap.native_balance_wei as f64) / 1e18,
    );
    println!(
        "Layout v{}  Schema v{}  Gen={}  Tokens={}/20  Categories={}  PriceSeq={}  RiskSeq={}  WrapSeq={}  LendSeq={}",
        snap.layout_version,
        snap.schema_version,
        snap.registry_generation,
        snap.token_count,
        snap.category_count,
        snap.price_sequence,
        snap.risk_sequence,
        snap.wrapper_sequence,
        snap.lending_sequence,
    );
    println!(
        "ShadowMode={}  Paused={}  Enabled={}  RiskReady={}  WrapperReady={}  AllTokensReady={}  PostedBlock={}  MaxAge={}  Widen={:.2}bp",
        if snap.shadow_mode {
            "TRUE (onchain shadow mode — external swaps & taker disabled)"
        } else {
            "false (LIVE)"
        },
        snap.paused,
        snap.enabled,
        snap.risk_ready,
        snap.wrapper_ready,
        snap.all_tokens_policy_ready(),
        snap.posted_block,
        snap.max_age,
        f64::from(snap.widen_per_block_units) / 100.0,
    );
    println!("Roles:");
    println!("  Admin:          {}", format_address(&snap.admin));
    println!(
        "  GasRefiller:    {}",
        refiller
            .map(|a| format_address(&a))
            .unwrap_or_else(unavailable)
    );
    println!(
        "  LendingManager: {}",
        manager
            .map(|a| format_address(&a))
            .unwrap_or_else(unavailable)
    );
    println!("  TakerContract:  {}", format_address(&snap.taker_contract));

    if snap.taker_contract != [0; 20] {
        match rpc
            .read_moose_taker_risk_policy_at(snap.taker_contract, &tag)
            .await
        {
            Ok((allow_rc, max_rc_bps, default_extra)) => println!(
                "  MooseTaker:     allowRiskCredit={allow_rc} maxRiskCreditBps={max_rc_bps} defaultExtraSpread={:.2}bp",
                default_extra as f64 / 100.0
            ),
            Err(err) => println!("  MooseTaker:     {}", unavailable(err)),
        }
    }

    if let Some((factory_str, factory, status_res)) = factory_status {
        match status_res {
            Ok(fs) => {
                println!(
                    "Factory ({}): isValidPropAMM={} usedUnsupported={} beacon={} currentImpl={}(v{}) latestImpl={}(v{}) supported={} latest={}",
                    format_address(&factory),
                    fs.is_valid,
                    fs.has_used_unsupported_impl,
                    format_address(&fs.beacon),
                    format_address(&fs.current_impl),
                    fs.current_impl_version,
                    format_address(&fs.latest_impl),
                    fs.latest_impl_version,
                    fs.is_current_supported,
                    fs.is_current_latest,
                );
                if fs.has_valid_forward_upgrade() {
                    println!(
                        "  [INFO] Official upgrade available (v{} -> v{}) -> run `carlo-bot plan-upgrade --config {}`",
                        fs.current_impl_version,
                        fs.latest_impl_version,
                        config.display()
                    );
                }
            }
            Err(err) => println!("Factory ({factory_str}): query failed ({err})"),
        }
    }

    println!("DefenseConfig: {:?}", snap.defense);
    println!(
        "Auto-scaled gas limits: price_direct={} price_al={} price_fastlane={} risk={} wrapper={} xstock_sync_1={}",
        scaled.price_push_direct,
        scaled.price_push_access_list,
        scaled.price_push_fastlane,
        scaled.risk_push,
        scaled.wrapper_push,
        scaled.xstock_sync_base + scaled.xstock_sync_per_token,
    );

    println!("Tokens ({}/20):", snap.tokens.len());
    for tok in &snap.tokens {
        let addr_hex = format_address(&tok.address);
        let cfg_sym = symbol_for_addr(&cfg, tok.address);
        let cap_str = format_cap_raw(snap.token_cap_raw(usize::from(tok.index)), tok.decimals);
        let drift = if !tok.is_rebasing && tok.physical_balance != tok.accounted_units {
            " [INVENTORY DRIFT: call syncInventory]"
        } else {
            ""
        };
        println!(
            "  [{}] {} ({}) dec={} cat={} rebasing={} en={} risk_ok={} wrap_ok={} mark={:?} phys={} acct={} cap={}{drift}",
            tok.index,
            addr_hex,
            cfg_sym,
            tok.decimals,
            tok.category,
            tok.is_rebasing,
            tok.enabled,
            tok.risk_ready,
            tok.wrapper_ready,
            tok.price_usd,
            tok.physical_balance,
            tok.accounted_units,
            cap_str,
        );
    }

    println!("Categories ({}):", snap.categories.len());
    for cat in &snap.categories {
        let cap_str = format_cap_usd(snap.category_cap_usd_wad(usize::from(cat.category)));
        println!(
            "  cat={} anchor_idx={} spread={:.2}bp offset_micro={} wrapper_target=${:.2} cap={}",
            cat.category,
            cat.anchor_token_index,
            f64::from(cat.category_spread_units) / 100.0,
            cat.external_offset_micro,
            (cat.wrapper_target_micro_usd as f64) / 1e6,
            cap_str,
        );
    }

    if snap.tokens.len() >= 2 {
        let mut enabled_pairs = Vec::new();
        let mut disabled_pairs = Vec::new();
        for i in 0..snap.tokens.len() {
            for j in 0..snap.tokens.len() {
                if i == j {
                    continue;
                }
                let label = format!(
                    "{}->{}",
                    symbol_for_addr(&cfg, snap.tokens[i].address),
                    symbol_for_addr(&cfg, snap.tokens[j].address)
                );
                if snap.is_directed_pair_enabled(i, j) {
                    enabled_pairs.push(label);
                } else {
                    disabled_pairs.push(label);
                }
            }
        }
        println!(
            "Directed Pairs: {} enabled [{}], {} disabled",
            enabled_pairs.len(),
            enabled_pairs.join(", "),
            disabled_pairs.len()
        );
    }

    let env_updaters = load_env_public_addresses(&cfg.senders.updater_keys_env, true);
    if !env_updaters.is_empty() {
        println!(
            "Local .env Updaters ({}, {} keys):",
            cfg.senders.updater_keys_env,
            env_updaters.len()
        );
        let mut set = JoinSet::new();
        for (idx, addr) in env_updaters.into_iter().enumerate() {
            let rpc_c = rpc.clone();
            let tag_c = tag.clone();
            set.spawn(async move {
                let (approved, balance) = tokio::join!(
                    rpc_c.read_is_approved_updater_at(prop_amm, addr, &tag_c),
                    rpc_c.get_balance_at(addr, &tag_c)
                );
                (idx, addr, approved, balance)
            });
        }
        let mut results = Vec::new();
        while let Some(joined) = set.join_next().await {
            if let Ok(item) = joined {
                results.push(item);
            }
        }
        results.sort_by_key(|(idx, _, _, _)| *idx);
        for (_, addr, approved, balance) in results {
            println!(
                "  {}  approved={}  balance={}",
                format_address(&addr),
                approved.map(|a| a.to_string()).unwrap_or_else(unavailable),
                balance
                    .map(|b| format!("{:.4} MON", b as f64 / 1e18))
                    .unwrap_or_else(unavailable)
            );
        }
    }

    Ok(())
}

// -----------------------------------------------------------------------------
// 2. Comprehensive Pre-Flight `doctor`
// -----------------------------------------------------------------------------

#[derive(Default)]
struct DoctorReport {
    passed: usize,
    warned: usize,
    failed: usize,
}

impl DoctorReport {
    fn pass(&mut self, msg: impl AsRef<str>) {
        self.passed += 1;
        println!("  [PASS] {}", msg.as_ref());
    }

    fn warn(&mut self, msg: impl AsRef<str>) {
        self.warned += 1;
        println!("  [WARN] {}", msg.as_ref());
    }

    fn fail(&mut self, msg: impl AsRef<str>) {
        self.failed += 1;
        println!("  [FAIL] {}", msg.as_ref());
    }
}

pub async fn cmd_doctor(config: &Path, listen_secs: u64, allow_template: bool) -> Result<()> {
    println!("=== PropAMM Pre-Flight Doctor ({}) ===", config.display());
    let mut rep = DoctorReport::default();

    let cfg = match BotConfig::load_with_diagnostics(config, allow_template) {
        Ok((c, ignored)) => {
            rep.pass(format!(
                "Config valid ({} tokens, {} categories, taker={}, lending={})",
                c.monte.tokens.len(),
                c.monte.categories.len(),
                c.taker.enabled,
                c.lending.enabled
            ));
            for key in &ignored {
                rep.warn(format!(
                    "Ignored unknown config key in {}: {key}",
                    config.display()
                ));
            }
            c
        }
        Err(err) => {
            rep.fail(format!("Config validation failed: {err}"));
            bail!("doctor aborted: invalid config");
        }
    };

    // 1. RPC & Chain ID
    println!("\n1. Chain & RPC");
    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let head = match tokio::try_join!(rpc.chain_id(), rpc.latest_block_head()) {
        Ok((cid, head)) => {
            if cid == cfg.chain.chain_id {
                rep.pass(format!(
                    "RPC connected (chainId={cid}, block={}, baseFee={:.2} gwei)",
                    head.block_number,
                    (head.base_fee_wei as f64) / 1e9
                ));
            } else {
                rep.fail(format!(
                    "RPC chainId {cid} != configured chain.chain_id {}",
                    cfg.chain.chain_id
                ));
            }
            Some(head)
        }
        Err(err) => {
            rep.fail(format!("RPC unreachable: {err}"));
            None
        }
    };

    // 2. Factory & Onchain Pool State
    println!("\n2. PropAMM & Factory Onchain State");
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let mut snap_opt: Option<DecodedPoolSnapshot> = None;

    if prop_amm == [0u8; 20] {
        rep.warn(
            "contract.prop_amm_address is zero (template/pre-deploy). Use `--shadow-mode local` or deploy via PropAMMFactory first.",
        );
    } else if let Some(head) = head.as_ref() {
        let tag = head.block_tag();
        let factory_opt = cfg
            .contract
            .factory_address
            .as_deref()
            .and_then(|s| parse_address(s).ok())
            .filter(|&a| a != [0u8; 20]);
        let updaters = load_env_public_addresses(&cfg.senders.updater_keys_env, true);

        let (factory_res, pool_name_res, snap_res, roles_res, updater_checks) = tokio::join!(
            async {
                if let Some(factory) = factory_opt {
                    Some(rpc.read_factory_pool_status_at(factory, prop_amm, &tag).await)
                } else {
                    None
                }
            },
            rpc.read_prop_amm_name_at(prop_amm, &tag),
            rpc.read_prop_amm_state_at(prop_amm, &tag),
            rpc.read_prop_amm_roles_at(prop_amm, &tag),
            async {
                let mut set = JoinSet::new();
                for (idx, &addr) in updaters.iter().enumerate() {
                    let rpc_c = rpc.clone();
                    let tag_c = tag.clone();
                    set.spawn(async move {
                        let (approved, balance) = tokio::join!(
                            rpc_c.read_is_approved_updater_at(prop_amm, addr, &tag_c),
                            rpc_c.get_balance_at(addr, &tag_c),
                        );
                        (idx, addr, approved, balance)
                    });
                }
                let mut out = Vec::with_capacity(updaters.len());
                while let Some(joined) = set.join_next().await {
                    if let Ok(item) = joined {
                        out.push(item);
                    }
                }
                out.sort_by_key(|(idx, _, _, _)| *idx);
                out
            },
        );

        if let Some(res) = factory_res {
            match res {
                Ok(fs) => {
                    if fs.is_valid {
                        rep.pass(format!(
                            "Factory.isValidPropAMM == true (beacon={}, impl={})",
                            format_address(&fs.beacon),
                            format_address(&fs.current_impl)
                        ));
                    } else if fs.has_used_unsupported_impl {
                        rep.fail(format!(
                            "Factory.hasUsedUnsupportedImpl == true (beacon={}) — this proxy permanently lost canonical status after an unsupported/downgraded upgrade and must be redeployed from PropAMMFactory for aggregator routing!",
                            format_address(&fs.beacon)
                        ));
                    } else {
                        rep.fail(format!(
                            "Factory.isValidPropAMM == false (supported={}, beacon={}) — aggregators will NOT route this pool!",
                            fs.is_current_supported,
                            format_address(&fs.beacon)
                        ));
                    }
                    if fs.has_valid_forward_upgrade() {
                        rep.warn(format!(
                            "Newer official implementation available ({} v{} -> {} v{}); run `carlo-bot plan-upgrade`",
                            format_address(&fs.current_impl),
                            fs.current_impl_version,
                            format_address(&fs.latest_impl),
                            fs.latest_impl_version
                        ));
                    }
                }
                Err(err) => rep.warn(format!("Factory validation check failed: {err}")),
            }
        } else {
            rep.warn("contract.factory_address not set; skipping canonical factory & upgrade check");
        }

        if let Ok(pool_name) = pool_name_res
            && !pool_name.is_empty()
        {
            rep.pass(format!("PropAMM onchain name (in bytecode): {pool_name:?}"));
        }

        match snap_res {
            Ok(snap) => {
                if snap.paused {
                    rep.fail("PropAMM is PAUSED (`paused == true`); call `setPaused(false)` when ready");
                } else {
                    rep.pass("PropAMM is unpaused");
                }
                if snap.shadow_mode {
                    rep.warn(
                        "PropAMM.shadowMode() == true (ONCHAIN SHADOW MODE active: valuation updates & shadowSimulateSwap work; real external swaps & taker trades revert until `setShadowMode(false)`)",
                    );
                } else {
                    rep.pass("PropAMM.shadowMode() == false (LIVE trading enabled)");
                }

                // Token parity, caps, balances, enablement
                let mut zero_caps = 0usize;
                let mut drift_count = 0usize;
                for ct in &cfg.monte.tokens {
                    let c_addr = parse_address(&ct.address)?;
                    if let Some(on) = snap.tokens.iter().find(|t| t.address == c_addr) {
                        if on.decimals != ct.decimals || on.category != ct.category || on.is_rebasing != ct.is_rebasing {
                            rep.fail(format!(
                                "Token {} mismatch: config(dec={}, cat={}, rebasing={}) vs onchain(dec={}, cat={}, rebasing={})",
                                ct.symbol,
                                ct.decimals,
                                ct.category,
                                ct.is_rebasing,
                                on.decimals,
                                on.category,
                                on.is_rebasing
                            ));
                        } else {
                            let tcap = snap.token_cap_raw(usize::from(on.index));
                            if tcap == 0 {
                                zero_caps += 1;
                                rep.fail(format!(
                                    "Token {} has TOKEN_CAP == 0 (all swaps buying {} will revert; run `plan-setup` for setInventoryCaps)",
                                    ct.symbol, ct.symbol
                                ));
                            }
                            if !on.enabled {
                                rep.warn(format!(
                                    "Token {} is disabled onchain (`setTokenEnabled(..., true)` needed to quote live)",
                                    ct.symbol
                                ));
                            }
                            if on.physical_balance == 0 {
                                rep.warn(format!(
                                    "Token {} has 0 balance in PropAMM (deposit inventory via `depositToken`)",
                                    ct.symbol
                                ));
                            }
                            if !on.is_rebasing && on.physical_balance != on.accounted_units {
                                drift_count += 1;
                                rep.warn(format!(
                                    "Token {} inventory drift (phys={} != acct={}); call `syncInventory` or fund via `depositToken`",
                                    ct.symbol, on.physical_balance, on.accounted_units
                                ));
                            }
                        }
                    } else {
                        rep.fail(format!(
                            "Configured token {} ({}) is NOT registered onchain yet (run `plan-setup` for addNewToken)",
                            ct.symbol, ct.address
                        ));
                    }
                }
                for cat in &snap.categories {
                    if snap.category_cap_usd_wad(usize::from(cat.category)) == 0 {
                        zero_caps += 1;
                        rep.fail(format!(
                            "Category {} has CATEGORY_CAP == 0 (swaps into category {} will revert; set via setInventoryCaps)",
                            cat.category, cat.category
                        ));
                    }
                }
                if zero_caps == 0 && snap.token_count > 0 {
                    rep.pass(format!(
                        "All {} onchain tokens & {} categories have non-zero inventory caps",
                        snap.token_count, snap.category_count
                    ));
                }
                if drift_count == 0 && snap.token_count > 0 {
                    rep.pass("Zero physical-vs-accounted inventory drift");
                }
                if snap.token_count >= 2 {
                    let mut enabled_pairs = 0usize;
                    for i in 0..snap.token_count {
                        for j in 0..snap.token_count {
                            if i != j && snap.is_directed_pair_enabled(i, j) {
                                enabled_pairs += 1;
                            }
                        }
                    }
                    if enabled_pairs == 0 {
                        rep.warn(
                            "Zero directed pairs enabled onchain (pairs default to OFF; call `setPairEnabled` before going live)",
                        );
                    } else {
                        rep.pass(format!("{enabled_pairs} directed Maker pairs enabled onchain"));
                    }
                }

                // 3. Hot Keys & Roles
                println!("\n3. Hot Keys, Approvals & Roles (.env public addresses only)");
                if updaters.is_empty() {
                    rep.warn(format!(
                        "{} not set in env/.env (OK for `--shadow-mode local`, REQUIRED for `--shadow-mode onchain` & live mode; run `carlo-bot init-keys`)",
                        cfg.senders.updater_keys_env
                    ));
                } else {
                    for (_, addr, approved, balance) in updater_checks {
                        if addr == snap.admin {
                            rep.warn(format!(
                                "Updater {} equals root admin — keep cold admin key offline and use dedicated updater EOAs!",
                                format_address(&addr)
                            ));
                        }
                        let (approved, bal) = match (approved, balance) {
                            (Ok(a), Ok(b)) => (a, b as f64 / 1e18),
                            (a, b) => {
                                rep.warn(format!(
                                    "Updater {} state unavailable (approval {:?}, balance {:?})",
                                    format_address(&addr),
                                    a.err(),
                                    b.err()
                                ));
                                continue;
                            }
                        };
                        if !approved {
                            rep.fail(format!("Updater {} is not approved", format_address(&addr)));
                        } else if bal < cfg.runtime.maintenance_low_balance_warn_mon {
                            rep.warn(format!("Updater {} has {bal:.4} MON", format_address(&addr)));
                        } else {
                            rep.pass(format!(
                                "Updater {} approved & funded ({bal:.3} MON)",
                                format_address(&addr)
                            ));
                        }
                    }
                }

                if let Ok((onchain_refiller, onchain_lending_mgr)) = roles_res {
                    if cfg.senders.refill.enabled {
                        let ref_addrs = load_env_public_addresses(&cfg.senders.gas_refiller_key_env, false);
                        if let Some(local_ref) = ref_addrs.first().copied() {
                            if local_ref == snap.admin {
                                rep.warn("gasRefiller key in .env equals root admin — use a dedicated least-privilege gasRefiller EOA");
                            }
                            if local_ref != onchain_refiller {
                                rep.fail(format!(
                                    "Local {} ({}) != onchain PropAMM.gasRefiller() ({})",
                                    cfg.senders.gas_refiller_key_env,
                                    format_address(&local_ref),
                                    format_address(&onchain_refiller)
                                ));
                            } else {
                                match rpc.get_balance_at(local_ref, &tag).await {
                                    Ok(raw) => rep.pass(format!(
                                        "gasRefiller {} matches onchain (balance={:.3} MON)",
                                        format_address(&local_ref),
                                        raw as f64 / 1e18
                                    )),
                                    Err(err) => {
                                        rep.warn(format!("gasRefiller balance unavailable: {err}"))
                                    }
                                }
                            }
                        } else {
                            rep.warn(format!(
                                "senders.refill.enabled=true but {} not set in env/.env",
                                cfg.senders.gas_refiller_key_env
                            ));
                        }
                    }
                    if cfg.lending.enabled {
                        let lend_addrs = load_env_public_addresses(&cfg.lending.lending_manager_key_env, false);
                        if let Some(local_lm) = lend_addrs.first().copied() {
                            if local_lm != onchain_lending_mgr {
                                rep.fail(format!(
                                    "Local {} ({}) != onchain PropAMM.lendingManager() ({})",
                                    cfg.lending.lending_manager_key_env,
                                    format_address(&local_lm),
                                    format_address(&onchain_lending_mgr)
                                ));
                            } else {
                                rep.pass(format!(
                                    "lendingManager {} matches onchain",
                                    format_address(&local_lm)
                                ));
                            }
                        } else {
                            rep.warn(format!(
                                "lending.enabled=true but {} not set in env/.env",
                                cfg.lending.lending_manager_key_env
                            ));
                        }
                    }
                } else if cfg.senders.refill.enabled || cfg.lending.enabled {
                    rep.warn("Unable to verify maintenance roles at the requested block");
                }

                snap_opt = Some(snap);
            }
            Err(err) => rep.fail(format!("getPoolData(0, 20) failed on {}: {err}", format_address(&prop_amm))),
        }
    }

    // 4. FastLane Leader API & Moose Taker API
    println!("\n4. FastLane & Moose APIs");
    let leader_client = if cfg.cadence.fastlane.enabled {
        Some(FastLaneLeaderClient::new(
            cfg.cadence.fastlane.leader_api_url.clone(),
        )?)
    } else {
        None
    };
    let moose_client = if cfg.taker.enabled && !cfg.taker.pairs.is_empty() {
        let agg = parse_address(&cfg.taker.moose_aggregator_address)?;
        Some(MooseClient::with_timeout(
            cfg.taker.moose_api_url.clone(),
            agg,
            cfg.chain.chain_id,
            Duration::from_millis(cfg.taker.moose_timeout_ms),
        )?)
    } else {
        None
    };
    let (leader_res, moose_verify_res) = tokio::join!(
        async {
            match leader_client.as_ref() {
                Some(l) => Some(l.refresh().await),
                None => None,
            }
        },
        async {
            match moose_client.as_ref() {
                Some(m) => Some(m.verify_config().await),
                None => None,
            }
        },
    );

    if let (Some(leader), Some(res)) = (leader_client.as_ref(), leader_res) {
        match res {
            Ok(slots) => {
                let fl_status = head.as_ref().and_then(|h| {
                    leader.is_fastlane_enabled(
                        h.block_number + 1,
                        Duration::from_millis(cfg.runtime.leader_max_age_ms),
                    )
                });
                rep.pass(format!(
                    "FastLane leader API reachable ({}, {} leader slots cached, next_block_fastlane={fl_status:?})",
                    cfg.cadence.fastlane.leader_api_url, slots
                ));
            }
            Err(err) => rep.warn(format!("FastLane leader API unreachable ({err}) — bot will fall back to PGA")),
        }
    } else {
        rep.pass("FastLane disabled by config");
    }

    if cfg.taker.enabled && cfg.taker.pairs.is_empty() {
        rep.pass(
            "Moose taker module active (default) with 0 [[taker.pairs]] configured — idling cleanly until pairs are added",
        );
    } else if let (Some(moose), Some(verify_res)) = (moose_client, moose_verify_res) {
        match verify_res {
            Ok(mcfg) => {
                let (sf, sfc) = moose
                    .surplus_fee_params()
                    .context("missing verified Moose fees")?;
                let signer_label = moose
                    .quote_signer()
                    .map(|a| format_address(&a))
                    .unwrap_or_else(|| "unspecified".to_owned());
                rep.pass(format!(
                    "Moose /v1/config verified (aggregator={}, chainId={}, quoteSigner={}, surplusFee={}bp cap={}bp)",
                    mcfg.aggregator.address, mcfg.chain_id, signer_label, sf, sfc
                ));
                let mut stream_pairs = Vec::new();
                let mut dec_by_addr = std::collections::HashMap::new();
                for pair in &cfg.taker.pairs {
                    if let (Some(ti), Some(to)) = (
                        cfg.find_token_config(&pair.token_in),
                        cfg.find_token_config(&pair.token_out),
                    ) && let (Ok(ai), Ok(ao)) =
                        (parse_address(&ti.address), parse_address(&to.address))
                    {
                        dec_by_addr.insert(ai, ti.decimals);
                        stream_pairs.push((ai, ao));
                    }
                }
                let wmon_addr = match moose.wrapped_native() {
                    Some(addr) => addr,
                    None => parse_address(&cfg.contract.wmon_address)?,
                };
                if !stream_pairs.is_empty() {
                    match moose.open_depth_stream(&stream_pairs, wmon_addr).await {
                        Ok(mut stream) => {
                            let subscribed = stream.subscribed_pairs().to_vec();
                            let expected_pairs = subscribed.len();
                            let pair_to_idx: std::collections::HashMap<([u8; 20], [u8; 20]), usize> =
                                subscribed
                                    .iter()
                                    .enumerate()
                                    .map(|(i, &p)| (p, i))
                                    .collect();
                            let mut seen = vec![false; expected_pairs];
                            let mut seen_count = 0usize;
                            let mut duplicate_or_unsolicited = false;
                            let mut depth_count = 0usize;
                            let mut verified_plan_count = 0usize;
                            let mut unavail_count = 0usize;
                            let mut total_lanes = 0usize;
                            let expected_signer = moose.quote_signer();
                            let snap_res = tokio::time::timeout(Duration::from_secs(10), async {
                                while let Some(ev) = stream.next_event().await? {
                                    match ev {
                                        MooseDepthStreamEvent::Depth { pair, book, .. } => {
                                            match pair_to_idx.get(&pair) {
                                                Some(&idx) if !seen[idx] => {
                                                    seen[idx] = true;
                                                    seen_count += 1;
                                                }
                                                _ => duplicate_or_unsolicited = true,
                                            }
                                            depth_count += 1;
                                            if let Some(signer) = expected_signer {
                                                book.executable_plan.verify_signer(
                                                    moose.expected_chain_id(),
                                                    moose.expected_aggregator(),
                                                    signer,
                                                )?;
                                                verified_plan_count += 1;
                                            }
                                            let dec = dec_by_addr.get(&pair.0).copied().context(
                                                "missing token decimals for depth stream pair",
                                            )?;
                                            total_lanes +=
                                                extract_depth_lanes(&book.routes, dec, prop_amm)
                                                    .len();
                                        }
                                        MooseDepthStreamEvent::Unavailable { pair } => {
                                            match pair_to_idx.get(&pair) {
                                                Some(&idx) if !seen[idx] => {
                                                    seen[idx] = true;
                                                    seen_count += 1;
                                                }
                                                _ => duplicate_or_unsolicited = true,
                                            }
                                            unavail_count += 1;
                                        }
                                        MooseDepthStreamEvent::Reset => {
                                            seen.fill(false);
                                            seen_count = 0;
                                            duplicate_or_unsolicited = false;
                                            depth_count = 0;
                                            verified_plan_count = 0;
                                            unavail_count = 0;
                                            total_lanes = 0;
                                        }
                                        MooseDepthStreamEvent::SnapshotReady => {
                                            return Ok::<bool, anyhow::Error>(true);
                                        }
                                        _ => {}
                                    }
                                }
                                Ok(false)
                            })
                            .await;
                            match snap_res {
                                Ok(Ok(true))
                                    if seen_count == expected_pairs
                                        && !duplicate_or_unsolicited =>
                                {
                                    rep.pass(format!(
                                        "Moose /v1/depth/stream snapshot_ready ({depth_count} executable plans [{verified_plan_count} sig-verified] / {unavail_count} unavailable, {expected_pairs}/{expected_pairs} covered, {total_lanes} total external lanes)"
                                    ))
                                }
                                Ok(Ok(true)) => rep.warn(format!(
                                    "Moose /v1/depth/stream snapshot_ready incomplete or inconsistent ({seen_count}/{expected_pairs} covered, duplicate_or_unsolicited={duplicate_or_unsolicited})"
                                )),
                                Ok(Ok(false)) => rep.warn(
                                    "Moose /v1/depth/stream closed before snapshot_ready",
                                ),
                                Ok(Err(err)) => rep.warn(format!(
                                    "Moose /v1/depth/stream read/verification error: {err}"
                                )),
                                Err(_) => rep.warn(
                                    "Moose /v1/depth/stream timed out waiting for snapshot_ready",
                                ),
                            }
                        }
                        Err(err) => rep.warn(format!(
                            "Moose /v1/depth/stream connect failed: {err}"
                        )),
                    }
                }
            }
            Err(err) => rep.fail(format!("Moose /v1/config check failed: {err}")),
        }

        if let Some(snap) = snap_opt.as_ref()
            && let Some(head) = head.as_ref()
        {
            if snap.taker_contract == [0u8; 20] {
                rep.warn(
                    "taker.enabled=true but PropAMM.takerContract == 0 (OK for shadow mode; deploy PropAMMMooseTaker & call setTakerContract before live taker trading)",
                );
            } else {
                match rpc
                    .read_moose_taker_risk_policy_at(snap.taker_contract, &head.block_tag())
                    .await
                {
                    Ok((allow_rc, max_rc_bps, default_extra)) => {
                        let encoded = (cfg.taker.extra_edge_bps * 100.).round() as u64;
                        let effective = if encoded == 0 { default_extra } else { encoded };
                        rep.pass(format!(
                            "Taker spread: effective {:.2} bp ({}), onchain default {:.2} bp",
                            effective as f64 / 100.,
                            if encoded == 0 {
                                "inherited"
                            } else {
                                "explicit"
                            },
                            default_extra as f64 / 100.
                        ));
                        if allow_rc == cfg.taker.allow_risk_credit
                            && max_rc_bps == cfg.taker.max_risk_credit_bps
                        {
                            rep.pass(format!(
                                "PropAMMMooseTaker ({}) risk credit settings match [taker]",
                                format_address(&snap.taker_contract)
                            ));
                        } else {
                            rep.warn(format!(
                                "PropAMMMooseTaker policy mismatch: onchain(allow={}, cap={}bp) vs config(allow={}, cap={}bp)",
                                allow_rc,
                                max_rc_bps,
                                cfg.taker.allow_risk_credit,
                                cfg.taker.max_risk_credit_bps
                            ));
                        }
                    }
                    Err(err) => rep.warn(format!("Could not read PropAMMMooseTaker policy: {err}")),
                }
            }
        }
    } else {
        rep.pass("Moose taker disabled by config");
    }

    // 5. Live Monte NATS Feed Check
    println!(
        "\n5. Live Monte NATS Signal Check (listening {}s on {})",
        listen_secs,
        crate::monte_nats::redact_nats_addr(&cfg.monte.nats_addr)
    );
    let (ev_tx, mut ev_rx) = event_channel(2048);
    let (sd_tx, sd_rx) = watch::channel(false);
    let handle = spawn_monte_nats_listener(
        MonteNatsConfig {
            nats_addr: cfg.monte.nats_addr.clone(),
            strategy_status_subjects: cfg.monte.strategy_status_subjects.clone(),
            valuation_subjects: cfg.monte.valuation_subjects.clone(),
            offchain_short_subjects: cfg.monte.offchain_short_subjects.clone(),
            side_control_subjects: cfg.monte.side_control_subjects.clone(),
            taker_rate_subjects: cfg.taker.rate_subjects(),
            allowed_strategy_ids: cfg.monte.allowed_strategy_ids.clone(),
            known_valuation_keys: cfg
                .monte
                .tokens
                .iter()
                .filter_map(|t| t.monte_valuation_key.clone())
                .chain(cfg.taker.mon_valuation_key.iter().cloned())
                .collect(),
            accept_valuations: true,
        },
        ev_tx,
        sd_rx,
    );
    let mut signals = SignalState::new();
    signals.configure_freshness(&cfg.runtime);
    let bindings = crate::world::SignalBindings::build(&cfg, &mut signals);
    let deadline = Instant::now() + Duration::from_secs(listen_secs);
    let mut signals = tokio::task::spawn_blocking(move || {
        while let Some(rem) = deadline.checked_duration_since(Instant::now()) {
            let Ok(ev) = ev_rx.recv_timeout(rem) else {
                break;
            };
            if let Event::SignalDelta(delta) = ev {
                signals.apply_delta(delta, Instant::now());
            }
        }
        signals
    })
    .await?;
    let _ = sd_tx.send(true);
    handle.abort();
    let now = Instant::now();
    signals.set_clock_unix_ns(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos() as u64,
    );
    let val_age = Duration::from_millis(cfg.risk.stale_valuation_ms);
    let pos_age = Duration::from_millis(cfg.risk.stale_position_ms);
    let rate_age = Duration::from_millis(cfg.taker.stale_market_rate_ms);
    let inproc_hint = if cfg.monte.monte_strategy_json.is_some() {
        " (note: monte_strategy_json is set — if using in-process Monte signals rather than NATS strategy status, run `carlo-inprocess --doctor` instead!)"
    } else {
        ""
    };

    for tok in &cfg.monte.tokens {
        if let Some(fixed) = tok.fixed_price_usd {
            rep.pass(format!("Token {} valuation: fixed_price_usd = ${fixed:.4}", tok.symbol));
        } else if let Some(key) = tok.monte_valuation_key.as_deref() {
            if let Some(px) = signals.get_valuation_scoped(tok.monte_strategy_id.as_deref(), key, now, val_age) {
                rep.pass(format!("Token {} valuation '{}': ${px:.6}", tok.symbol, key));
            } else {
                rep.warn(format!(
                    "Token {} valuation '{}' not received on NATS in {listen_secs}s{inproc_hint}",
                    tok.symbol, key
                ));
            }
        }
        if matches!(cfg.risk.borrows_mode, BorrowsMode::Offchain | BorrowsMode::Both)
            && let Some(inst) = tok.monte_position_instrument.as_deref()
        {
            if let Some(pos) = signals.get_short_scoped(tok.monte_strategy_id.as_deref(), inst, now, pos_age) {
                rep.pass(format!(
                    "Token {} offchain position '{}': {:.4}",
                    tok.symbol, inst, pos
                ));
            } else {
                rep.warn(format!(
                    "Token {} offchain position '{}' not received on NATS in {listen_secs}s (if unhedged, comment out monte_position_instrument!)",
                    tok.symbol, inst
                ));
            }
        }
    }

    if cfg.taker.enabled {
        if !cfg.taker.pairs.is_empty() {
            let source = cfg
                .taker
                .mon_valuation_key
                .as_deref()
                .filter(|k| !k.trim().is_empty())
                .map(|k| format!("valuation key '{k}'"))
                .unwrap_or_else(|| format!("WMON {}", cfg.contract.wmon_address));
            let price = bindings.native_fee_mark(&cfg, &signals, now, || {
                let wmon = parse_address(&cfg.contract.wmon_address).ok()?;
                if snap_opt
                    .as_ref()
                    .is_some_and(|s| !s.tokens.iter().any(|t| t.address == wmon))
                {
                    return None;
                }
                bindings.resolve_token_binding(
                    bindings.token_binding(&wmon)?,
                    &signals,
                    now,
                    val_age,
                )
            });
            if let Some(px) = price {
                rep.pass(format!("Taker MON fee valuation via {source}: ${px:.6}"));
            } else {
                rep.warn(format!(
                    "Taker MON fee valuation unavailable via {source}{inproc_hint}"
                ));
            }
        }
        for (idx, pair) in cfg.taker.pairs.iter().enumerate() {
            if let Some(rate) = bindings
                .pair_binding(idx)
                .and_then(|b| bindings.resolve_pair_binding(b, &signals, now, rate_age))
            {
                rep.pass(format!(
                    "Taker pair {}->{} live Monte market rate: {:.6} {}/{}",
                    pair.token_in, pair.token_out, rate, pair.token_out, pair.token_in
                ));
            } else {
                rep.warn(format!(
                    "Taker pair {}->{} market rate signal not received on NATS in {listen_secs}s{inproc_hint}",
                    pair.token_in, pair.token_out
                ));
            }
        }
    }

    println!(
        "\n=== Doctor Summary: {} passed, {} warnings, {} failures ===",
        rep.passed, rep.warned, rep.failed
    );
    if rep.failed > 0 {
        bail!("doctor found {} blocking failure(s)", rep.failed);
    }
    Ok(())
}

// -----------------------------------------------------------------------------
// 3. Ad-hoc Onchain `shadow-swap`
// -----------------------------------------------------------------------------

pub async fn cmd_shadow_swap(config: &Path, token_in: &str, token_out: &str, amount_human: f64) -> Result<()> {
    if !amount_human.is_finite() || amount_human <= 0.0 {
        bail!("--amount must be positive and finite");
    }
    let (cfg, ignored) = BotConfig::load_with_diagnostics(config, false)?;
    crate::warn_ignored_config_keys(config, &ignored);
    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let head = rpc.latest_block_head().await?;
    let tag = head.block_tag();
    let snap = rpc.read_prop_amm_state_at(prop_amm, &tag).await?;

    let resolve_tok = |spec: &str| -> Result<(usize, String)> {
        let trimmed = spec.trim();
        if let Ok(addr) = parse_address(trimmed) {
            let idx = snap
                .tokens
                .iter()
                .position(|t| t.address == addr)
                .ok_or_else(|| anyhow::anyhow!("token {trimmed} is not registered onchain"))?;
            return Ok((idx, symbol_for_addr(&cfg, addr)));
        }
        let ct = cfg
            .find_token_config(trimmed)
            .ok_or_else(|| anyhow::anyhow!("token '{trimmed}' not found in config [[monte.tokens]]"))?;
        let addr = parse_address(&ct.address)?;
        let idx = snap
            .tokens
            .iter()
            .position(|t| t.address == addr)
            .ok_or_else(|| anyhow::anyhow!("token {} ({}) is not registered onchain", ct.symbol, ct.address))?;
        Ok((idx, ct.symbol.clone()))
    };

    let (in_idx, sym_in) = resolve_tok(token_in)?;
    let (out_idx, sym_out) = resolve_tok(token_out)?;
    if in_idx == out_idx {
        bail!("token_in and token_out must differ");
    }
    let tok_in = &snap.tokens[in_idx];
    let tok_out = &snap.tokens[out_idx];
    let in_scale = 10f64.powi(i32::from(tok_in.decimals));
    let out_scale = 10f64.powi(i32::from(tok_out.decimals));
    let amount_in_raw = (amount_human * in_scale).floor().clamp(1.0, u128::MAX as f64) as u128;

    let res = rpc
        .read_shadow_simulate_swap_at(prop_amm, tok_in.address, tok_out.address, amount_in_raw, &tag)
        .await?;

    let out_human = (res.amount_out as f64) / out_scale;
    let eff_price = out_human / amount_human;
    let fair_price = match (tok_in.price_usd, tok_out.price_usd) {
        (Some(pi), Some(po)) if po > 0.0 => Some(pi / po),
        _ => None,
    };
    let eff_spread_bps = fair_price
        .filter(|&fp| fp > 0.0)
        .map(|fp| ((fp - eff_price) / fp) * 10_000.0);

    println!("=== Onchain Shadow Swap Simulation ({}) ===", format_address(&prop_amm));
    println!(
        "Block: {}  LastPostedBlock: {} (age={} blocks)  ShadowModeActive: {}  PairEnabled: {}",
        head.block_number,
        res.last_posted_block,
        head.block_number.saturating_sub(res.last_posted_block),
        res.shadow_mode_active,
        res.pair_enabled
    );
    println!("Input:            {amount_human:.6} {sym_in} (raw={amount_in_raw})");
    println!("Simulated Output: {out_human:.6} {sym_out} (raw={})", res.amount_out);
    if let Some(fp) = fair_price {
        println!(
            "Rate:             eff={eff_price:.6} {sym_out}/{sym_in}  fair={fp:.6}  all_in_spread={:.2} bps",
            eff_spread_bps.unwrap_or(0.0)
        );
    } else {
        println!("Rate:             eff={eff_price:.6} {sym_out}/{sym_in}");
    }
    println!(
        "Breakdown:        notional=${:.2}  base+age_spread={:.2} bps  defense_friction={:.2} bps  kelly_penalty=${:.4}  wrapper_cost=${:.4}",
        (res.notional_usd_wad as f64) / 1e18,
        (res.spread_units as f64) / 100.0,
        (res.friction_units as f64) / 100.0,
        (res.penalty_usd_wad as f64) / 1e18,
        (res.wrapper_cost_usd_wad as f64) / 1e18,
    );
    println!(
        "Caps Check:       passesQuoteCaps={}  passesSettleCaps={}",
        res.passes_quote_caps, res.passes_settle_caps
    );
    Ok(())
}

// -----------------------------------------------------------------------------
// 4. Least-Privilege Hot Key Generator (`init-keys`)
// -----------------------------------------------------------------------------

pub fn cmd_init_keys(
    updaters: usize,
    with_refiller: bool,
    with_lending: bool,
    out_path: &Path,
    force: bool,
) -> Result<()> {
    if updaters == 0 || updaters > 16 {
        bail!("--updaters must be between 1 and 16");
    }
    if out_path.exists() && !force {
        bail!(
            "{} already exists (refusing to overwrite existing keys; pass --force to replace)",
            out_path.display()
        );
    }

    let mut updater_keys = Vec::with_capacity(updaters);
    let mut updater_addrs = Vec::with_capacity(updaters);
    for _ in 0..updaters {
        let (k, a) = LocalSigner::generate_random()?;
        updater_keys.push(k);
        updater_addrs.push(format_address(&a));
    }

    let refiller = if with_refiller {
        Some(LocalSigner::generate_random()?)
    } else {
        None
    };
    let lending = if with_lending {
        Some(LocalSigner::generate_random()?)
    } else {
        None
    };

    let mut env_buf = String::new();
    writeln!(
        env_buf,
        "# Auto-generated by `carlo-bot init-keys` (least-privilege HOT bot keys ONLY)"
    )?;
    writeln!(
        env_buf,
        "# SECURITY: NEVER place your root PropAMM `admin` / beacon-owner key in this file!"
    )?;
    writeln!(env_buf, "PROP_AMM_UPDATER_KEYS={}", updater_keys.join(","))?;
    if let Some((ref rk, _)) = refiller {
        writeln!(env_buf, "PROP_AMM_GAS_REFILLER_KEY={rk}")?;
    }
    if let Some((ref lk, _)) = lending {
        writeln!(env_buf, "PROP_AMM_LENDING_MANAGER_KEY={lk}")?;
    }

    if let Some(parent) = out_path.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent)?;
    }
    std::fs::write(out_path, env_buf)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(out_path, std::fs::Permissions::from_mode(0o600))?;
    }

    println!("Wrote {} (chmod 0600; private keys are NOT printed to stdout).", out_path.display());
    println!("\nPublic addresses to approve & fund with MON:");
    for (i, addr) in updater_addrs.iter().enumerate() {
        println!("  Updater #{}:       {addr}", i + 1);
    }
    if let Some((_, ra)) = refiller {
        println!("  GasRefiller:      {}", format_address(&ra));
    }
    if let Some((_, la)) = lending {
        println!("  LendingManager:   {}", format_address(&la));
    }
    println!("\nNext: run `carlo-bot plan-setup --config <your-config.toml>` to print exact copy-paste `cast send` approval commands.");
    Ok(())
}

// -----------------------------------------------------------------------------
// 5. Offline Admin Setup Planner (`plan-setup`)
// -----------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct SetupPlanOptions {
    pub enable_shadow_first: bool,
    pub enable_tokens: Vec<String>,
    pub enable_pairs: Vec<String>,
    pub token_cap_usd: f64,
    pub category_cap_usd: f64,
    pub taker_address: Option<String>,
    /// Optional uppercase-symbol -> USD reference price overrides (from `--price SYMBOL=USD`).
    pub ref_prices_usd: std::collections::BTreeMap<String, f64>,
    pub allow_template: bool,
    pub offline: bool,
}

// Work with the supplied decimal values. Rounding to whole tokens first can
// exceed a requested cap by orders of magnitude for high-value tokens.
fn setup_cap_raw(usd: f64, price: f64, decimals: u8) -> Option<u128> {
    fn ratio(v: f64) -> Option<(u128, i32)> {
        if !v.is_finite() || v <= 0.0 {
            return None;
        }
        let s = v.to_string();
        let precision = s.split_once('.').map_or(0, |(_, f)| f.len());
        let digits = s.replace('.', "");
        let significant = digits.trim_end_matches('0');
        let zeros = digits.len() - significant.len();
        Some((significant.parse().ok()?, precision as i32 - zeros as i32))
    }
    let (amount, a) = ratio(usd)?;
    let (price, p) = ratio(price)?;
    let scale = i32::from(decimals) + p - a;
    let mut raw = amount / price;
    if scale < 0 {
        raw /= 10u128.checked_pow(scale.unsigned_abs())?;
    } else {
        // Append one decimal digit of the quotient at a time. The
        // remainder is smaller than the price significand, even when
        // the unreduced power of ten would overflow.
        let mut remainder = amount % price;
        for _ in 0..scale {
            remainder *= 10;
            raw = raw.checked_mul(10)?.checked_add(remainder / price)?;
            remainder %= price;
        }
    }
    (raw > 0).then_some(raw)
}
pub async fn cmd_plan_setup(config: &Path, opts: SetupPlanOptions) -> Result<()> {
    let (cfg, ignored) = BotConfig::load_with_diagnostics(config, opts.allow_template)?;
    crate::warn_ignored_config_keys(config, &ignored);
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;

    let env_updaters = load_env_public_addresses(&cfg.senders.updater_keys_env, true);
    let env_refiller = load_env_public_addresses(&cfg.senders.gas_refiller_key_env, false)
        .into_iter()
        .next();
    let env_lending = load_env_public_addresses(&cfg.lending.lending_manager_key_env, false)
        .into_iter()
        .next();

    let (snap_opt, approved_updaters, onchain_roles) = if !opts.offline && prop_amm != [0u8; 20] {
        let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
        let head = rpc
            .latest_block_head()
            .await
            .context("plan-setup RPC head read failed (fix RPC or pass --offline to emit a fresh-deploy script)")?;
        let tag = head.block_tag();
        let (snap, approved, roles) = tokio::try_join!(
            async {
                rpc.read_prop_amm_state_at(prop_amm, &tag)
                    .await
                    .with_context(|| {
                        format!(
                            "plan-setup failed reading getPoolData(0, 20) on {} (fix RPC/address or pass --offline)",
                            format_address(&prop_amm)
                        )
                    })
            },
            async {
                let mut set = JoinSet::new();
                for &addr in &env_updaters {
                    let rpc_c = rpc.clone();
                    let tag_c = tag.clone();
                    set.spawn(async move {
                        let is_app = rpc_c
                            .read_is_approved_updater_at(prop_amm, addr, &tag_c)
                            .await
                            .with_context(|| {
                                format!(
                                    "plan-setup failed reading isApprovedUpdater({}) (fix RPC or pass --offline)",
                                    format_address(&addr)
                                )
                            })?;
                        Ok::<_, anyhow::Error>((addr, is_app))
                    });
                }
                let mut approved = BTreeSet::new();
                while let Some(joined) = set.join_next().await {
                    let (addr, is_app) = joined.context("plan-setup updater task panicked")??;
                    if is_app {
                        approved.insert(addr);
                    }
                }
                Ok::<_, anyhow::Error>(approved)
            },
            async {
                rpc.read_prop_amm_roles_at(prop_amm, &tag)
                    .await
                    .context("plan-setup failed reading gasRefiller/lendingManager roles (fix RPC or pass --offline)")
            },
        )?;
        (Some(snap), approved, Some(roles))
    } else {
        (None, BTreeSet::new(), None)
    };

    let script = render_setup_plan(
        &cfg,
        snap_opt.as_ref(),
        &env_updaters,
        &approved_updaters,
        env_refiller,
        env_lending,
        onchain_roles,
        &opts,
    )?;
    print!("{script}");
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn render_setup_plan(
    cfg: &BotConfig,
    snap: Option<&DecodedPoolSnapshot>,
    env_updaters: &[[u8; 20]],
    already_approved_updaters: &BTreeSet<[u8; 20]>,
    env_refiller: Option<[u8; 20]>,
    env_lending: Option<[u8; 20]>,
    onchain_roles: Option<([u8; 20], [u8; 20])>,
    opts: &SetupPlanOptions,
) -> Result<String> {
    let mut out = String::new();
    let rpc_url = cfg.chain.rpc_urls.first().map(|s| s.as_str()).unwrap_or("https://rpc.monad.xyz");
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let prop_amm_expr = if prop_amm == [0u8; 20] {
        "$PROP_AMM".to_owned()
    } else {
        format_address(&prop_amm)
    };

    writeln!(out, "#!/usr/bin/env bash")?;
    writeln!(out, "# Generated by `carlo-bot plan-setup`")?;
    writeln!(out, "# Cold admin key stays strictly in your local shell / hardware signer ($ADMIN_KEY).")?;
    writeln!(out, "# Review every command carefully before executing!")?;
    writeln!(out, "set -euo pipefail")?;
    writeln!(out, "RPC_URL=\"{rpc_url}\"")?;
    writeln!(out, "PROP_AMM=\"{prop_amm_expr}\"")?;
    writeln!(out, "# Export ADMIN_KEY (or replace `--private-key \"$ADMIN_KEY\"` with `--ledger`)\n")?;

    // 1. Deploy from Factory if not yet deployed
    if prop_amm == [0u8; 20] {
        let factory = cfg
            .contract
            .factory_address
            .as_deref()
            .unwrap_or("<DEPLOYED_PROP_AMM_FACTORY>");
        writeln!(out, "# 1. Deploy your own isolated Page-0 PropAMMProxy + PropAMMBeacon from the singleton factory")?;
        writeln!(out, "#    (Factory has ZERO post-deploy authority over your pool or beacon; name is embedded in proxy bytecode.)")?;
        writeln!(out, "PROP_AMM_NAME=\"${{PROP_AMM_NAME:-My PropAMM}}\"")?;
        writeln!(
            out,
            "cast send {factory} \"deployPropAMM(address,string)\" \"$ADMIN_ADDRESS\" \"$PROP_AMM_NAME\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\""
        )?;
        writeln!(
            out,
            "#    (Or with custom WMON/FastLane/CREATE2 salt: `cast send {factory} \"deployPropAMMWithConfig(address,string,address,address,bytes32)\" \"$ADMIN_ADDRESS\" \"$PROP_AMM_NAME\" {} {} \"$(cast keccak 'my-prop-amm-v1')\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"`)",
            cfg.contract.wmon_address, cfg.contract.fastlane_auction_address
        )?;
        writeln!(
            out,
            "# Then paste the `propAMM` address from the PropAMMDeployed event into `contract.prop_amm_address` & `PROP_AMM=...` above.\n"
        )?;
    }

    // 2. Enable Onchain Shadow Mode first (so pool can receive live valuation updates & simulated swaps safely!)
    let already_shadow = snap.is_some_and(|s| s.shadow_mode);
    if opts.enable_shadow_first && !already_shadow {
        writeln!(out, "# 2. Enable Onchain Shadow Mode BEFORE listing/funding so zero real swaps can execute while testing")?;
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setShadowMode(bool)\" true --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n"
        )?;
    }

    // 3. Register missing tokens with exact pre-encoded uint64 prices, PSD covariance rows & pair spreads
    let existing_addrs: Vec<[u8; 20]> = snap
        .map(|s| s.tokens.iter().map(|t| t.address).collect())
        .unwrap_or_default();
    let mut sim_tokens: Vec<(String, [u8; 20], u8)> = snap
        .map(|s| {
            s.tokens
                .iter()
                .map(|t| (symbol_for_addr(cfg, t.address), t.address, t.category))
                .collect()
        })
        .unwrap_or_default();
    let mut sim_cat_count: u8 = snap.map(|s| s.category_count as u8).unwrap_or(0);

    // Pre-encode PSD covariance matrix from config so new categories carry valid int16 ticks
    let max_cat = cfg
        .monte
        .categories
        .iter()
        .map(|c| usize::from(c.category))
        .chain(cfg.monte.tokens.iter().map(|t| usize::from(t.category)))
        .max()
        .unwrap_or(0);
    let cov_dim = max_cat + 1;
    let mut full_cov = vec![vec![0.0f64; cov_dim]; cov_dim];
    for c in &cfg.monte.categories {
        let r = usize::from(c.category);
        for (col, &v) in c.covariance_row.iter().enumerate() {
            if col < cov_dim {
                full_cov[r][col] = v;
                full_cov[col][r] = v;
            }
        }
    }
    let cov_tri = encode_psd_covariance(&full_cov)?;

    let mut missing_tokens: Vec<&TokenConfig> = Vec::new();
    for tok in &cfg.monte.tokens {
        let addr = parse_address(&tok.address)?;
        if !existing_addrs.contains(&addr) {
            missing_tokens.push(tok);
        }
    }
    // Sort missing tokens by category ascending so new categories are introduced sequentially (0, 1, ...)
    missing_tokens.sort_by_key(|t| t.category);

    let resolve_ref_price = |tok: &TokenConfig, addr: [u8; 20]| -> Option<f64> {
        if let Some(&px) = opts.ref_prices_usd.get(&tok.symbol.to_ascii_uppercase())
            && px.is_finite()
            && px > 0.0
        {
            return Some(px);
        }
        if let Some(px) = tok.fixed_price_usd
            && px.is_finite()
            && px > 0.0
        {
            return Some(px);
        }
        snap.and_then(|s| {
            s.tokens
                .iter()
                .find(|t| t.address == addr)
                .and_then(|t| t.price_usd)
                .filter(|p| p.is_finite() && *p > 0.0)
        })
    };

    if !missing_tokens.is_empty() {
        writeln!(out, "# 3. Register configured tokens (pre-encoded uint64 packed prices, covariance & pair spreads)")?;
        for tok in &missing_tokens {
            let addr = parse_address(&tok.address)?;
            let Some(init_px) = resolve_ref_price(tok, addr) else {
                writeln!(
                    out,
                    "# Skipped {}. Supply --price {}=USD for registration.",
                    tok.symbol, tok.symbol
                )?;
                continue;
            };
            if tok.category > sim_cat_count {
                writeln!(
                    out,
                    "# Skipped {} pending registration of category {}.",
                    tok.symbol, sim_cat_count
                )?;
                continue;
            }
            let packed_price = encode_price_usd(init_px)?;
            let bid_u = bps_to_u16_units(tok.bid_spread_bps)?;
            let ask_u = bps_to_u16_units(tok.ask_spread_bps)?;
            let vol_u = bps_to_u16_units(tok.volume_rate_bps_per_1000_usd)?;

            let is_new_cat = tok.category == sim_cat_count;
            let (cat_spread_u, cov_row_str) = if is_new_cat {
                let c = usize::from(tok.category);
                let cs = cfg
                    .monte
                    .categories
                    .iter()
                    .find(|cc| cc.category == tok.category)
                    .map(|cc| bps_to_u16_units(cc.category_spread_bps))
                    .transpose()?
                    .unwrap_or(0);
                let row_start = c * (c + 1) / 2;
                let row_vals: Vec<String> = (0..=c)
                    .map(|j| cov_tri.get(row_start + j).copied().unwrap_or(0).to_string())
                    .collect();
                sim_cat_count = sim_cat_count.saturating_add(1);
                (cs, format!("[{}]", row_vals.join(",")))
            } else {
                (0u16, "[]".to_owned())
            };

            let mut pair_spread_vals = Vec::with_capacity(sim_tokens.len());
            for (prev_sym, _, _) in &sim_tokens {
                let bps = crate::planning::lookup_pair_spread_bps(
                    &cfg.monte.pair_spreads_bps,
                    prev_sym,
                    &tok.symbol,
                );
                pair_spread_vals.push(bps_to_u16_units(bps)?.to_string());
            }
            let ps_str = format!("[{}]", pair_spread_vals.join(","));

            let tuple = format!(
                "({},{},{},{},{},{},{},{},0,{},{})",
                format_address(&addr),
                tok.decimals,
                tok.category,
                packed_price,
                bid_u,
                ask_u,
                vol_u,
                cat_spread_u,
                cov_row_str,
                ps_str
            );
            writeln!(
                out,
                "#   Add {} (category={}, rebasing={}, reference_px=${:.2})",
                tok.symbol, tok.category, tok.is_rebasing, init_px
            )?;
            if tok.is_rebasing {
                writeln!(
                    out,
                    "cast send \"$PROP_AMM\" \"addNewTokenWithRebasing((address,uint8,uint8,uint64,uint16,uint16,uint16,uint16,int64,int16[],uint16[]),bool)\" \"{tuple}\" true --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\""
                )?;
            } else {
                writeln!(
                    out,
                    "cast send \"$PROP_AMM\" \"addNewToken((address,uint8,uint8,uint64,uint16,uint16,uint16,uint16,int64,int16[],uint16[]))\" \"{tuple}\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\""
                )?;
            }
            sim_tokens.push((tok.symbol.clone(), addr, tok.category));
        }
        writeln!(out)?;
    }

    // 4. Set non-zero Inventory Caps (caps default to 0 on token listing!)
    let mut cap_tok_addrs = Vec::new();
    let mut cap_tok_limits = Vec::new();
    let mut unpriced_cap_tokens: Vec<String> = Vec::new();
    let mut cap_cat_ids = Vec::new();
    let mut cap_cat_limits = Vec::new();

    let mut cap_headroom_warnings: Vec<String> = Vec::new();
    for tok in &cfg.monte.tokens {
        let addr = parse_address(&tok.address)?;
        if !sim_tokens.iter().any(|(_, a, _)| *a == addr) {
            continue;
        }
        let onchain_tok = snap.and_then(|s| s.tokens.iter().find(|t| t.address == addr));
        let needs_cap = onchain_tok
            .and_then(|t| snap.map(|s| s.token_cap_raw(usize::from(t.index)) == 0))
            .unwrap_or(true);
        if needs_cap {
            if let Some(ref_px) = resolve_ref_price(tok, addr) {
                let Some(raw_limit) = setup_cap_raw(opts.token_cap_usd, ref_px, tok.decimals)
                else {
                    writeln!(
                        out,
                        "# Skipped unrepresentable token cap for {}",
                        tok.symbol
                    )?;
                    continue;
                };
                if let Some(ot) = onchain_tok {
                    let bal_usd =
                        (ot.physical_balance as f64) / 10f64.powi(i32::from(tok.decimals)) * ref_px;
                    if ot.physical_balance >= raw_limit {
                        cap_headroom_warnings.push(format!(
                            "{} holds ~${:.2}, at or above the proposed ${} token cap",
                            tok.symbol, bal_usd, opts.token_cap_usd
                        ));
                    }
                }
                cap_tok_addrs.push(format_address(&addr));
                cap_tok_limits.push(raw_limit.to_string());
            } else {
                unpriced_cap_tokens.push(format!("{}={}", tok.symbol, format_address(&addr)));
            }
        }
    }
    let mut seen_cats = BTreeSet::new();
    for tok in &cfg.monte.tokens {
        if tok.category < sim_cat_count && seen_cats.insert(tok.category) {
            let needs_cat_cap = match snap {
                Some(s) => s.category_cap_usd_wad(usize::from(tok.category)) == 0,
                None => true,
            };
            if needs_cat_cap {
                let Some(wad) = setup_cap_raw(opts.category_cap_usd, 1.0, 18) else {
                    writeln!(
                        out,
                        "# Skipped unrepresentable cap for category {}",
                        tok.category
                    )?;
                    continue;
                };
                cap_cat_ids.push(tok.category.to_string());
                cap_cat_limits.push(wad.to_string());
            }
        }
    }
    if !cap_tok_addrs.is_empty() || !cap_cat_ids.is_empty() || !unpriced_cap_tokens.is_empty() {
        writeln!(
            out,
            "# 4. Set non-zero inventory caps (tokenCap≈${}, categoryCap=${}; caps default to 0 on listing!)",
            opts.token_cap_usd, opts.category_cap_usd
        )?;
        if !unpriced_cap_tokens.is_empty() {
            writeln!(
                out,
                "#    WARNING: skipped raw tokenCap for dynamically priced token(s) with no reference USD mark: {}",
                unpriced_cap_tokens.join(", ")
            )?;
            writeln!(
                out,
                "#    Re-run `plan-setup` with `--price SYMBOL=USD` (e.g. `--price WMON=0.05`) or after initial `pushPrices` so raw token caps match your target USD notional!"
            )?;
        }
        if !cap_headroom_warnings.is_empty() {
            for w in &cap_headroom_warnings {
                writeln!(out, "#    WARNING: {w}")?;
            }
        }
        if !cap_tok_addrs.is_empty() || !cap_cat_ids.is_empty() {
            writeln!(
                out,
                "cast send \"$PROP_AMM\" \"setInventoryCaps(address[],uint256[],uint8[],uint256[])\" \"[{}]\" \"[{}]\" \"[{}]\" \"[{}]\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n",
                cap_tok_addrs.join(","),
                cap_tok_limits.join(","),
                cap_cat_ids.join(","),
                cap_cat_limits.join(","),
            )?;
        } else {
            writeln!(out)?;
        }
    }

    // 5. Approve updater EOAs & least-privilege roles from .env
    let unapproved: Vec<String> = env_updaters
        .iter()
        .filter(|a| !already_approved_updaters.contains(*a))
        .map(format_address)
        .collect();
    if !unapproved.is_empty() {
        let trues = vec!["true"; unapproved.len()].join(",");
        writeln!(out, "# 5. Approve updater EOAs derived from {}", cfg.senders.updater_keys_env)?;
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setUpdaters(address[],bool[])\" \"[{}]\" \"[{trues}]\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n",
            unapproved.join(",")
        )?;
    } else if env_updaters.is_empty() {
        writeln!(out, "# 5. Generate hot updater keys first: `carlo-bot init-keys`, then re-run `plan-setup`\n")?;
    }

    if cfg.senders.refill.enabled
        && let Some(refiller) = env_refiller
        && onchain_roles.is_none_or(|(on_ref, _)| on_ref != refiller)
    {
        writeln!(out, "# 6. Set least-privilege gasRefiller role (derived from {})", cfg.senders.gas_refiller_key_env)?;
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setGasRefiller(address)\" {} --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n",
            format_address(&refiller)
        )?;
    }
    if cfg.lending.enabled
        && let Some(lm) = env_lending
        && onchain_roles.is_none_or(|(_, on_lm)| on_lm != lm)
    {
        writeln!(out, "# 6b. Set least-privilege lendingManager role (derived from {})", cfg.lending.lending_manager_key_env)?;
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setLendingManager(address)\" {} --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n",
            format_address(&lm)
        )?;
    }

    // 7. Moose Taker contract wiring
    if cfg.taker.enabled && snap.is_none_or(|s| s.taker_contract == [0u8; 20]) {
        writeln!(out, "# 7. Deploy & attach PropAMMMooseTaker (OPTIONAL — only set a taker contract YOU fully own!)")?;
        if let Some(taddr) = opts.taker_address.as_deref() {
            writeln!(
                out,
                "cast send \"$PROP_AMM\" \"setTakerContract(address)\" {taddr} --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n"
            )?;
        } else {
            writeln!(
                out,
                "# Deploy PropAMMMooseTaker with Foundry (no foundryup-monad required — <15 KB):"
            )?;
            writeln!(
                out,
                "#   cd contracts && forge create src/PropAMMMooseTaker.sol:PropAMMMooseTaker --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\" --broadcast --constructor-args \"$PROP_AMM\" {} \"$ADMIN_ADDRESS\"",
                cfg.taker.moose_aggregator_address
            )?;
            writeln!(
                out,
                "# cast send \"$PROP_AMM\" \"setTakerContract(address)\" <DEPLOYED_MOOSE_TAKER> --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"\n"
            )?;
        }
    }

    // 8. Fund inventory via depositToken (keeps Page 0 accounted inventory synced!)
    writeln!(out, "# 8. Fund PropAMM inventory using `depositToken` (updates Page 0 accounted inventory atomically)")?;
    for tok in &cfg.monte.tokens {
        let addr = parse_address(&tok.address)?;
        writeln!(
            out,
            "#   {}: approve & call `cast send \"$PROP_AMM\" \"depositToken(address,uint256)\" {} <RAW_AMOUNT> --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"`",
            tok.symbol,
            format_address(&addr)
        )?;
    }
    writeln!(out)?;

    // 9. Enable tokens & pairs (default OFF on listing!)
    let mut tokens_to_enable = Vec::new();
    let registered = |name: &str| {
        sim_tokens
            .iter()
            .find(|(sym, _, _)| sym.eq_ignore_ascii_case(name))
            .map(|(_, a, _)| *a)
    };
    for name in &opts.enable_tokens {
        let Some(addr) = registered(name) else {
            writeln!(out, "# Skipped enable for unregistered {name}")?;
            continue;
        };
        let already_en = snap
            .and_then(|s| s.tokens.iter().find(|t| t.address == addr))
            .is_some_and(|t| t.enabled);
        if !already_en {
            tokens_to_enable.push(format_address(&addr));
        }
    }
    if !tokens_to_enable.is_empty() {
        let trues = vec!["true"; tokens_to_enable.len()].join(",");
        writeln!(out, "# 9a. Enable configured tokens (safe even while shadowMode == true)")?;
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setTokensEnabled(address[],bool[])\" \"[{}]\" \"[{trues}]\" --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"",
            tokens_to_enable.join(",")
        )?;
    }

    for pair in &opts.enable_pairs {
        let (input, output) = pair
            .split_once('/')
            .context("--enable-pair expects IN/OUT")?;
        let (Some(a), Some(b)) = (registered(input), registered(output)) else {
            writeln!(out, "# Skipped {pair} pending token registration")?;
            continue;
        };
        if a == b {
            anyhow::bail!("--enable-pair requires two distinct tokens");
        }
        if snap.is_some_and(|s| {
            s.tokens
                .iter()
                .position(|t| t.address == a)
                .zip(s.tokens.iter().position(|t| t.address == b))
                .is_some_and(|(i, j)| s.is_directed_pair_enabled(i, j))
        }) {
            continue;
        }
        writeln!(
            out,
            "cast send \"$PROP_AMM\" \"setDirectedPairEnabled(address,address,bool)\" {} {} true --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\"",
            format_address(&a),
            format_address(&b)
        )?;
    }

    // 10. Validate in Onchain Shadow Mode -> Go Live!
    writeln!(out, "# 10. Verify in Onchain Shadow Mode, then flip live when satisfied:")?;
    writeln!(out, "#   a) carlo-bot doctor --config <config.toml>")?;
    writeln!(out, "#   b) carlo-bot run --config <config.toml> --shadow-mode onchain   # (or carlo-inprocess --shadow-mode onchain)")?;
    writeln!(out, "#   c) carlo-bot shadow-swap --config <config.toml> --token-in USDC --token-out WMON --amount 1000")?;
    writeln!(out, "#   d) When quotes & simulated taker fills look great, disable shadow mode & restart live:")?;
    writeln!(
        out,
        "#      cast send \"$PROP_AMM\" \"setShadowMode(bool)\" false --rpc-url \"$RPC_URL\" --private-key \"$ADMIN_KEY\""
    )?;
    Ok(out)
}

// -----------------------------------------------------------------------------
// 6. Voluntary Beacon Upgrade Planner (`plan-upgrade`)
// -----------------------------------------------------------------------------

pub async fn cmd_plan_upgrade(config: &Path, factory_override: Option<&str>) -> Result<()> {
    let (cfg, ignored) = BotConfig::load_with_diagnostics(config, false)?;
    crate::warn_ignored_config_keys(config, &ignored);
    let factory_str = factory_override
        .or(cfg.contract.factory_address.as_deref())
        .ok_or_else(|| anyhow::anyhow!("set contract.factory_address in config or pass --factory <0x...>"))?;
    let factory = parse_address(factory_str)?;
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    if factory == [0u8; 20] {
        bail!("factory address cannot be zero");
    }

    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let head = rpc.latest_block_head().await?;
    let tag = head.block_tag();
    let (fs_res, name_res) = tokio::join!(
        rpc.read_factory_pool_status_at(factory, prop_amm, &tag),
        rpc.read_prop_amm_name_at(prop_amm, &tag),
    );
    let fs: FactoryPoolStatus = fs_res?;
    let pool_name = name_res.ok().filter(|n| !n.is_empty());

    println!("=== PropAMM Beacon Upgrade Check ===");
    println!("Factory:        {}", format_address(&factory));
    println!("PropAMM Proxy:  {}", format_address(&prop_amm));
    if let Some(name) = pool_name {
        println!("PropAMM Name:   {name:?}");
    }
    println!("Beacon:         {}", format_address(&fs.beacon));
    println!("Deployed Impl:  {}", format_address(&fs.deployed_impl));
    println!(
        "Current Impl:   {} (v{}, supported={}, latest={})",
        format_address(&fs.current_impl),
        fs.current_impl_version,
        fs.is_current_supported,
        fs.is_current_latest
    );
    println!(
        "Latest Impl:    {} (v{})",
        format_address(&fs.latest_impl),
        fs.latest_impl_version
    );
    println!("Used Unsupp.:   {}", fs.has_used_unsupported_impl);
    println!("isValidPropAMM: {}", fs.is_valid);

    if fs.beacon == [0u8; 20] {
        bail!("PropAMM is not registered in factory {}", format_address(&factory));
    }
    if fs.has_used_unsupported_impl {
        println!(
            "\nWARNING: This PropAMM previously upgraded to an unsupported, deprecated, or older implementation.\n\
             PropAMMFactory permanently marks `hasUsedUnsupportedImpl == true`, so `isValidPropAMM` will remain\n\
             `false` even if you upgrade to the latest official implementation. Deploy a fresh PropAMM from\n\
             PropAMMFactory if you want canonical aggregator routing."
        );
    } else if fs.is_current_latest {
        println!("\nUp to date! Your beacon already points to the latest official implementation.");
    } else if fs.current_impl_version == 0 || fs.latest_impl_version == 0 {
        println!(
            "\nWARNING: Could not verify monotonic official versions (current=v{}, latest=v{}).\n\
             Refusing to suggest an upgrade command until both implementations have valid factory versions.",
            fs.current_impl_version, fs.latest_impl_version
        );
    } else if !fs.has_valid_forward_upgrade() {
        println!(
            "\nWARNING: Factory `latestImplementation` (v{}) is not newer than your current implementation (v{}).\n\
             DO NOT downgrade — upgrading to an older version permanently sets `hasUsedUnsupportedImpl = true`!\n\
             Wait for a newer official implementation (v > {}) before upgrading.",
            fs.latest_impl_version, fs.current_impl_version, fs.current_impl_version
        );
    } else {
        let rpc_url = cfg.chain.rpc_urls.first().map(|s| s.as_str()).unwrap_or("https://rpc.monad.xyz");
        println!(
            "\nOfficial upgrade available! Because PropAMMFactory has ZERO authority over your beacon,\n\
             upgrades are 100% voluntary and performed by your cold admin key at your leisure:\n\n\
             cast send {} \"upgradeTo(address)\" {} --rpc-url \"{}\" --private-key \"$ADMIN_KEY\"\n",
            format_address(&fs.beacon),
            format_address(&fs.latest_impl),
            rpc_url
        );
    }
    Ok(())
}

/// Verifies via block-hash-pinned RPC reads that `PropAMM` Maker quoting is disabled
/// (`enabled=false`) in BOTH `finalized` and `latest` (optionally also accepting admin
/// `paused=true` in both reads when `accept_paused` is set).
pub async fn cmd_check_maker_off(config_path: &Path, accept_paused: bool) -> Result<()> {
    let cfg = BotConfig::load(config_path)?;
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let status = inspect_maker_control_pair(&rpc, prop_amm).await?;

    println!("PropAMM: {}", format_address(&prop_amm));
    println!(
        "  finalized block={} hash=0x{} enabled={} paused={} sides=0x{:x} seq={} posted_block={}",
        status.finalized_block,
        hex::encode(status.finalized_hash),
        status.finalized.enabled,
        status.finalized.paused,
        status.finalized.sides_mask,
        status.finalized.price_sequence,
        status.finalized.posted_block,
    );
    println!(
        "  latest    block={} hash=0x{} enabled={} paused={} sides=0x{:x} seq={} posted_block={}",
        status.latest_block,
        hex::encode(status.latest_hash),
        status.latest.enabled,
        status.latest.paused,
        status.latest.sides_mask,
        status.latest.price_sequence,
        status.latest.posted_block,
    );
    if status.is_confirmed_off(accept_paused) {
        println!("OK: PropAMM maker is confirmed OFF in both finalized and latest.");
        Ok(())
    } else {
        bail!(
            "PropAMM maker is NOT confirmed off (finalized: enabled={} paused={}, latest: enabled={} paused={})",
            status.finalized.enabled,
            status.finalized.paused,
            status.latest.enabled,
            status.latest.paused,
        )
    }
}

/// Submits `pushPrices(enabled=false, sides=0)` using configured updater keys and waits until
/// BOTH `latest` and `finalized` confirm Maker quoting is disabled on chain.
pub async fn cmd_disable_maker(config_path: &Path, timeout_secs: u64) -> Result<()> {
    let cfg = BotConfig::load(config_path)?;
    let prop_amm = parse_address(&cfg.contract.prop_amm_address)?;
    let raw_keys = std::env::var(&cfg.senders.updater_keys_env).with_context(|| {
        format!(
            "missing updater keys env var '{}' required to submit pushPrices(enabled=false)",
            cfg.senders.updater_keys_env
        )
    })?;
    let mut signers = Vec::new();
    for part in raw_keys.split(',') {
        let trimmed = part.trim();
        if !trimmed.is_empty() {
            signers.push(LocalSigner::from_hex(trimmed).context("invalid updater private key")?);
        }
    }
    if signers.is_empty() {
        bail!(
            "no updater private keys configured in '{}'",
            cfg.senders.updater_keys_env
        );
    }
    let rpc = RpcClient::new(cfg.chain.rpc_urls.clone())?;
    let submit_urls = if cfg.chain.submit_rpc_urls.is_empty() {
        cfg.chain.rpc_urls.clone()
    } else {
        cfg.chain.submit_rpc_urls.clone()
    };
    let submit_rpc = RpcClient::new(submit_urls)?;
    let transport = std::sync::Arc::new(RpcTxTransport::new(submit_rpc));
    let mut sd_cfg = MakerShutdownConfig::from_bot_config(&cfg, prop_amm);
    if timeout_secs > 0 {
        sd_cfg.timeout = Some(Duration::from_secs(timeout_secs));
    }
    let ctrl = MakerShutdownController::new(rpc, transport, signers, sd_cfg);
    let confirmed = ctrl.confirm_disabled("cli", 0).await?;
    println!(
        "OK: PropAMM {} maker confirmed disabled on chain (finalized_block={}, latest_block={}, seq={}, paused={}, submitted_txs={})",
        format_address(&prop_amm),
        confirmed.finalized_block,
        confirmed.latest_block,
        confirmed.sequence,
        confirmed.paused,
        confirmed.submitted_txs,
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    #[test]
    fn plan_setup_generates_valid_preencoded_cast_commands_for_example_config() {
        let example = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let cfg = BotConfig::load_with_options(&example, true).unwrap();
        let script = render_setup_plan(
            &cfg,
            None,
            &[[0x11; 20], [0x22; 20]],
            &BTreeSet::new(),
            Some([0x33; 20]),
            None,
            None,
            &SetupPlanOptions {
                enable_tokens: vec!["USDC".into()],
                enable_pairs: vec!["USDC/WMON".into()],
                enable_shadow_first: true,
                token_cap_usd: 100_000.0,
                category_cap_usd: 100_000.0,
                taker_address: None,
                ref_prices_usd: std::collections::BTreeMap::from([("WMON".to_owned(), 0.05)]),
                allow_template: true,
                offline: true,
            },
        )
        .unwrap();

        assert!(script.contains("deployPropAMM(address,string)\" \"$ADMIN_ADDRESS\" \"$PROP_AMM_NAME\""));
        assert!(!script.contains("deployPropAMM(address,bytes32)"));
        assert!(script.contains("--constructor-args \"$PROP_AMM\" 0xD1B844a2443704BCB2f737A7434513437438B65e \"$ADMIN_ADDRESS\""));
        // At $0.05 WMON, $100k cap = 2,000,000 WMON = 2000000e18 raw units (NOT 100000e18!)
        assert!(script.contains("2000000000000000000000000"));
        assert!(script.contains("setShadowMode(bool)\" true"));
        assert!(script.contains("addNewToken("));
        assert!(script.contains("setInventoryCaps("));
        assert!(script.contains("setUpdaters("));
        assert!(!script.contains("setGasRefiller("));
        assert!(script.contains("setTokensEnabled("));
        assert_eq!(script.matches("setDirectedPairEnabled(").count(), 1);
        assert!(!script.contains("setPairsEnabled("));
        assert!(script.contains("setShadowMode(bool)\" false"));
        // Verify bit-packed uint64 price for $1.0 USDC is present (`encode_price_usd(1.0)`)
        let packed_one = encode_price_usd(1.0).unwrap().to_string();
        assert!(script.contains(&packed_one));
    }

    #[test]
    fn setup_skips_unknown_prices_and_does_not_infer_market_permissions() {
        let example =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let mut cfg = BotConfig::load_with_options(&example, true).unwrap();
        cfg.monte
            .tokens
            .iter_mut()
            .find(|t| t.symbol == "WMON")
            .unwrap()
            .fixed_price_usd = None;
        let opts = SetupPlanOptions {
            enable_tokens: vec![],
            enable_pairs: vec![],
            enable_shadow_first: true,
            token_cap_usd: 10.,
            category_cap_usd: 10.,
            taker_address: None,
            ref_prices_usd: Default::default(),
            allow_template: true,
            offline: true,
        };
        let script =
            render_setup_plan(&cfg, None, &[], &BTreeSet::new(), None, None, None, &opts).unwrap();
        assert!(script.contains("Skipped WMON"));
        assert!(script.contains("Add USDC"));
        assert!(!script.contains("Add WMON"));
        assert!(!script.contains("setTokensEnabled("));
        assert!(!script.contains("setDirectedPairEnabled("));
    }
    #[test]
    fn setup_cap_rounds_down_in_raw_units() {
        assert_eq!(setup_cap_raw(250.25, 100_000.0, 8), Some(250250));
        assert_eq!(setup_cap_raw(1.0, 3.0, 6), Some(333333));
        assert_eq!(setup_cap_raw(0.125, 1.0, 18), Some(125000000000000000));
        assert_eq!(setup_cap_raw(0.0001, 100000.0, 8), None);
        assert_eq!(setup_cap_raw(12.56, 1., 0), Some(12));
        assert_eq!(setup_cap_raw(1e100, 1e100, 18), Some(10u128.pow(18)));
        assert_eq!(setup_cap_raw(1e100, 1., 18), None);
        for invalid in [0., -1., f64::NAN, f64::INFINITY] {
            assert_eq!(setup_cap_raw(invalid, 1., 6), None);
            assert_eq!(setup_cap_raw(1., invalid, 6), None);
        }
    }

    #[test]
    fn setup_emits_representable_cap_for_small_decimal_price() {
        let price = 0.000_012_345_678_901_234_568;
        let expected = 810_000_007_290_000_059_130_000_473u128;
        assert_eq!(setup_cap_raw(10_000., price, 18), Some(expected));
        let example =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../config/prop_amm.example.toml");
        let cfg = BotConfig::load_with_options(&example, true).unwrap();
        let opts = SetupPlanOptions {
            enable_tokens: vec![],
            enable_pairs: vec![],
            enable_shadow_first: true,
            token_cap_usd: 10_000.,
            category_cap_usd: 10_000.,
            taker_address: None,
            ref_prices_usd: std::collections::BTreeMap::from([("WMON".to_owned(), price)]),
            allow_template: true,
            offline: true,
        };
        let script =
            render_setup_plan(&cfg, None, &[], &BTreeSet::new(), None, None, None, &opts).unwrap();
        assert!(
            script
                .lines()
                .any(|line| line.contains("setInventoryCaps(")
                    && line.contains(&expected.to_string()))
        );
    }
    #[test]
    fn init_keys_writes_dotenv_without_overwriting_unless_forced() {
        let dir = std::env::temp_dir().join(format!(
            "prop-amm-init-keys-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let env_file = dir.join(".env");

        cmd_init_keys(3, true, true, &env_file, false).unwrap();
        let contents = std::fs::read_to_string(&env_file).unwrap();
        assert!(contents.contains("PROP_AMM_UPDATER_KEYS=0x"));
        assert!(contents.contains("PROP_AMM_GAS_REFILLER_KEY=0x"));
        assert!(contents.contains("PROP_AMM_LENDING_MANAGER_KEY=0x"));
        // 3 comma-separated updater keys
        let updater_line = contents
            .lines()
            .find(|l| l.starts_with("PROP_AMM_UPDATER_KEYS="))
            .unwrap();
        let keys: Vec<&str> = updater_line
            .trim_start_matches("PROP_AMM_UPDATER_KEYS=")
            .split(',')
            .collect();
        assert_eq!(keys.len(), 3);
        for k in keys {
            assert!(LocalSigner::from_hex(k).is_ok());
        }

        // Refuses overwrite without --force
        assert!(cmd_init_keys(2, false, false, &env_file, false).is_err());
        // Succeeds with --force
        cmd_init_keys(2, false, false, &env_file, true).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
