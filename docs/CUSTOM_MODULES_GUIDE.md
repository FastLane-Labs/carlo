# Custom Modules & Bespoke Trading Logic Guide

This guide explains how to replace any (or all) of Carlo's built-in Rust modules — and, if desired, the onchain `takerContract` — with your own proprietary Maker and Taker trading logic **without forking this repository, without IPC/sidecar latency, and without breaking upstream upgrades**.

For the high-level module table and built-in Prometheus metric definitions, see [`MODULES.md`](./MODULES.md). For chain-feed JSON envelopes and execution-events deployment options, see [`CHAIN_FEED.md`](./CHAIN_FEED.md).

---

## Table of Contents

1. [End-to-End Architecture & Call Order](#1-end-to-end-architecture--call-order)
2. [Zero-Fork Project Setup (NATS Mode vs. In-Process Signals)](#2-zero-fork-project-setup-nats-mode-vs-in-process-signals)
3. [Replacing Module 1: `TakerModule` (+ Bespoke Onchain `takerContract`)](#3-replacing-module-1-takermodule--bespoke-onchain-takercontract)
4. [Replacing Module 2: `ExecutionPricingModule` (MEV Bids & PGA Fees)](#4-replacing-module-2-executionpricingmodule-mev-bids--pga-fees)
5. [Replacing Module 3: `SendTimingModule` (Send Scheduling & Leader Awareness)](#5-replacing-module-3-sendtimingmodule-send-scheduling--leader-awareness)
6. [Replacing Module 4: `CapitalManagementModule` (CEX Hedgers & Rebalancers)](#6-replacing-module-4-capitalmanagementmodule-cex-hedgers--rebalancers)
7. [Replacing Module 5: `TxExecutionModule` (Relays, Bundles & Multi-RPC Spray)](#7-replacing-module-5-txexecutionmodule-relays-bundles--multi-rpc-spray)
8. [Replacing Module 6: `MetricsPublisherModule` (Datadog, ClickHouse, OTLP)](#8-replacing-module-6-metricspublishermodule-datadog-clickhouse-otlp)
9. [Replacing Module 7: `ChainFeed` (Custom Execution-Events Listeners)](#9-replacing-module-7-chainfeed-custom-execution-events-listeners)
10. [Replacing Module 8: `PolicyModule` (Unified Maker + Taker Risk & Wrappers)](#10-replacing-module-8-policymodule-unified-maker--taker-risk--wrappers)
11. [Injecting Custom Valuations, Market Rates & Shorts Directly in Rust](#11-injecting-custom-valuations-market-rates--shorts-directly-in-rust)
12. [Testing & Safe Rollout Checklist](#12-testing--safe-rollout-checklist)
13. [Common Pitfalls & Invariants Checklist](#13-common-pitfalls--invariants-checklist)

---

## 1. End-to-End Architecture & Call Order

Every decision in `PublisherService` has a single authoritative owner. When you replace a module, you keep all of the publisher's safety infrastructure — atomic Page 0 snapshots, registry-generation consistency, atomic Maker/Taker price-sequence reservation, `SenderPool` EOA rotation and nonce recovery, dual shadow modes, and receipt reconciliation — for free.

```text
                       ┌─────────────────────────────────────────────┐
                       │  1. ChainFeed (RPC polling / Exec Events)   │
                       │     Block heads, Page 0 logs, TxIncluded    │
                       └──────────────────────┬──────────────────────┘
                                              │
                                              ▼
                       ┌─────────────────────────────────────────────┐
                       │  PublisherService: Unified Snapshot Gate    │
                       │  • Monotonic block & generation tracking    │
                       │  • Shadow-mode fail-closed guard            │
                       │  • Canonical PublicationTracker reconcile   │
                       └──────────┬───────────────────────┬──────────┘
                                  │                       │
                 ┌────────────────▼──────────┐  ┌─────────▼────────────────────┐
                 │  Maker Price Lane (async  │  │  2. TakerModule (async       │
                 │  single-flight worker)    │  │  single-flight worker)       │
                 │                           │  │  • refresh_liquidity()       │
                 │  a) build_price_plan()    │  │  • plan_execution()          │
                 │  b) 3. SendTimingModule   │  │    ├─ calls 3. SendTiming    │
                 │     decide_maker_send()   │  │    └─ calls 4. ExecPricing   │
                 │  c) Re-check FastLane for │  └──────────────┬───────────────┘
                 │     chosen target_block   │                 │
                 │  d) 4. ExecutionPricing   │                 ▼
                 │     price_maker_update()  │  ┌──────────────────────────────┐
                 │  e) Recompute exact gas   │  │  Publisher Final Auth Gate   │
                 │     for chosen route      │  │  • should_fire == true       │
                 │  f) Reserve price seq     │  │  • non-empty calldata/tokens │
                 └────────────┬──────────────┘  │  • valid_until >= head       │
                              │                 │  • shadow_mode == Off        │
                              │                 │  • generation & pause check  │
                              │                 │  • atomic price seq reserve  │
                              └────────┬────────┴──────────────┬───────────────┘
                                       ▼                       ▼
                       ┌─────────────────────────────────────────────┐
                       │  5. TxExecutionModule::execute()            │
                       │  • FastLane flashExecutionBid vs DirectPga  │
                       │  • SenderPool EOA acquisition & tip capping │
                       │  • EIP-1559 signing & RPC / relay broadcast │
                       └──────────────────────┬──────────────────────┘
                                              │
                                              ▼
                       ┌─────────────────────────────────────────────┐
                       │  Receipt Reconciliation & Telemetry         │
                       │  • Nonce release & lane confirmation        │
                       │  • TakerModule::on_tx_confirmed()           │
                       │  • 7. MetricsPublisherModule (sync, ~ns)    │
                       └─────────────────────────────────────────────┘

     ┌─────────────────────────────────────────────────────────────────────────┐
     │  6. CapitalManagementModule (periodic single-flight worker, LIVE only)  │
     │  • Runs Neverland/Euler lending OR your custom CEX hedger / rebalancer  │
     │  • Sets `trigger_risk_republish = true` -> latches immediate risk push  │
     └─────────────────────────────────────────────────────────────────────────┘
```

### Threading & Latency Contract

| Module Trait | Execution Model | Expected Latency Budget | Blocking / `.await` Allowed? |
| --- | --- | --- | --- |
| `ExecutionPricingModule` | Synchronous (`&self`) | Nanoseconds to microseconds | **No** — never perform I/O or lock across network calls |
| `SendTimingModule` | Synchronous (`&self`) | Nanoseconds to microseconds | **No** — compute from in-memory atomics / cached state |
| `MetricsPublisherModule` | Synchronous (`&self`) | `< 100 ns` (atomics or `try_send`) | **No** — use bounded background channel for network sinks |
| `TakerModule` | Async single-flight background task | Milliseconds (HTTP/RPC OK) | **Yes** — runs off the block-ingestion loop |
| `CapitalManagementModule` | Async periodic single-flight task | Seconds (CEX/RPC OK) | **Yes** — runs off the hot loop; live mode only |
| `TxExecutionModule` | Async per-submission task | Milliseconds (RPC/relay OK) | **Yes** — runs inside single-flight lane tasks |
| `ChainFeed` | Dedicated async producer task | Event-driven stream | **Yes** — pushes into bounded `mpsc::Sender<ChainEvent>` |
| `PolicyModule` | Sync hot path (`&self`) + Async Lane 2 / xStock | Nanoseconds to microseconds (sync methods) | **No** on sync methods (`evaluate_maker_prices`, `evaluate_taker_policy`, `should_push_*`, `on_*`); **Yes** on `build_risk_params` & `check_stale_xstock_multipliers` |

---

## 2. Zero-Fork Project Setup (NATS Mode vs. In-Process Signals)

Create a small private repository (e.g., `my-carlo-runner`) that depends on `prop-amm-bot` and `prop-amm-core`. Because all 8 traits live in the library API, you keep your proprietary strategies private and pull upstream fixes with a single `cargo update`.

### `Cargo.toml`

```toml
[package]
name = "my-prop-amm-runner"
version = "0.1.0"
edition = "2024"

[dependencies]
anyhow = "1"
tokio = { version = "1", features = ["full"] }
tracing = "0.1"
tracing-subscriber = { version = "0.3", features = ["env-filter"] }

# Pin to a commit hash or tag in production; track `main` during development.
prop-amm-bot = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
prop-amm-core = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
```

### Pattern A: Minimal Runner (Using Monte NATS Feeds)

Start with `BotModules::defaults(&cfg, effective_shadow)?` — which activates all 8 built-in defaults (`MooseTakerModule`, `DefaultExecutionPricingModule`, `DefaultSendTimingModule`, `DefaultCapitalManagementModule`, `DefaultTxExecutionModule`, `PrometheusMetricsModule`, `DefaultPolicyModule`, and RPC/`[chain.exec_events]` chain feed) — then replace **only** the module(s) you want:

```rust
use anyhow::Result;
use prop_amm_bot::modules::BotModules;
use prop_amm_bot::{load_config_for_run, load_dotenv_file, run_bot_with_modules};
use prop_amm_core::config::ShadowMode;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;

fn main() -> Result<()> {
    // SAFETY: called single-threaded before Tokio spawns worker threads.
    unsafe { load_dotenv_file(Path::new(".env")); }
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let shadow_override = Some(ShadowMode::Local); // or None to use config's [shadow].mode
            let cfg = load_config_for_run(Path::new("config/my_pool.toml"), shadow_override)?;
            let effective_shadow = shadow_override.unwrap_or(cfg.shadow.mode);

            let modules = BotModules::defaults(&cfg, effective_shadow)?
                // Override any subset of the 8 modules:
                // .with_chain_feed(Box::new(my_feed))
                // .with_taker_module(Arc::new(my_taker))
                // .with_pricing_module(Arc::new(my_pricer))
                // .with_timing_module(Arc::new(my_timing))
                // .with_capital_module(Arc::new(my_hedger))
                // .with_execution_module(Arc::new(my_relay_executor))
                // .with_metrics_module(Arc::new(my_metrics))
                // .with_policy_module(Arc::new(my_policy))
                ;

            let (tx, rx) = watch::channel(false);
            tokio::spawn(async move {
                let _ = tokio::signal::ctrl_c().await;
                let _ = tx.send(true);
            });
            run_bot_with_modules(cfg, shadow_override, modules, rx).await
        })
}
```

### Pattern B: Recommended In-Process Monte `SignalGraph` + Custom Signals + Custom `BotModules`

If you want to keep `monte-prop-amm-inprocess`'s live in-process `SignalGraph`, CLI flags (`--config`, `--monte-strategy`, `--doctor`, `--shadow-mode`), and feed-validity rules — **while** replacing any `BotModules` subsystem and/or registering your own custom Rust Monte `Signal` types — depend on `monte-prop-amm-inprocess` alongside `prop-amm-bot` and call `run_cli_with_extension`:

```rust
use anyhow::Result;
use monte_signals::SignalRegistry;
use prop_amm_bot::BotModules;
use std::sync::Arc;

fn main() -> Result<()> {
    // Start with Monte's built-in signals and optionally register your own Rust Signal types:
    let mut registry = SignalRegistry::with_builtins();
    // registry.register("MySignal", my_signals::build_my_signal);

    monte_prop_amm_inprocess::run_cli_with_extension(
        std::env::args_os(),
        registry,
        |cfg, shadow_mode| {
            Ok(BotModules::defaults(cfg, shadow_mode)?
                // Override any subset of the 8 modules here:
                // .with_pricing_module(Arc::new(my_pricer))
                // .with_timing_module(Arc::new(my_timing))
                // .with_policy_module(Arc::new(my_policy))
            )
        },
    )
}
```

See the full compile-verified example in [`crates/monte-inprocess/examples/custom_signal.rs`](../crates/monte-inprocess/examples/custom_signal.rs).

### Pattern C: Passing Custom Configuration to Your Modules

Keep `BotConfig` unmodified (so `prop-amm-bot` CLI commands like `doctor`, `inspect`, and `plan-setup` continue reading the exact same `config/my_pool.toml`), and load your strategy-specific parameters from either:
- Environment variables (e.g. `MY_RELAY_URL`, `MY_CEX_API_KEY`), or
- A small companion TOML file (e.g. `config/my_strategy.toml`) parsed into your own `#[derive(Deserialize)]` struct and passed into your module constructors.

---

## 3. Replacing Module 1: `TakerModule` (+ Bespoke Onchain `takerContract`)

By default, `BotModules::defaults(...)` installs `MooseTakerModule`, which executes fixed-input swaps through Moose (`PropAMMMooseTaker`). Replace `TakerModule` when you want to trade `PropAMM` inventory against:
- A direct DEX / CLOB router (e.g., Kuru, Uniswap v3/v4, Ambient, Balancer, or a custom multi-venue searcher contract),
- A different aggregator API, or
- A hybrid module that quotes **both** Moose and your custom venue and dispatches whichever yields higher net surplus!

### Trait Signature (`prop_amm_bot::modules::TakerModule`)

```rust
pub trait TakerModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn is_enabled(&self) -> bool;
    fn refresh_interval(&self) -> Duration;

    fn on_startup<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>>;
    fn refresh_liquidity<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()>;
    fn plan_execution<'a>(&'a self, ctx: &'a TakerPlanContext<'a>) -> BoxFuture<'a, Option<TakerExecutionPlan>>;

    fn is_backed_off(&self) -> bool;
    fn on_attempt_dispatched(&self, pair_key: ([u8; 20], [u8; 20]));
    fn on_dispatch_error(&self, pair_key: ([u8; 20], [u8; 20]));
    fn on_tx_confirmed(&self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool);
}
```

### What `PublisherService` Handles Automatically vs. What Your `TakerModule` Owns

| Concern | Owned By |
| --- | --- |
| Venue discovery, offchain depth refresh, trade sizing, and encoding `taker_calldata` for your `PropAMM.takerContract` | **Your `TakerModule`** |
| Calling `ctx.timing.decide_taker_send(...)` and `ctx.pricing.price_taker_execution(...)` | **Your `TakerModule`** |
| Computing exact Maker reservation floor (`evaluate_taker_required_out`) and building coherent post-HTTP `bundled_price_plan` (`build_price_plan`) | **Your `TakerModule`** (using `prop_amm_core` / `prop_amm_bot` helpers) |
| Final authorization guard (`decision.should_fire`, non-empty `taker_calldata` & `tokens_touched`, `outer_gas_limit > 0`, `valid_until_block >= fresh_head.block_number`) | **`PublisherService`** (cannot be bypassed!) |
| Dual shadow-mode gating (logs `[SHADOW-LOCAL]` / `[SHADOW-ONCHAIN]` and records metrics, **never broadcasts** in shadow modes) | **`PublisherService`** |
| Re-checking live `paused`, `taker_contract != 0`, and `registry_generation` right before dispatch | **`PublisherService`** |
| Atomic Maker/Taker price-sequence reservation (`executeTakerWithPrices`), refusing to downgrade `requires_bundled_prices == true` | **`PublisherService`** |
| `TxExecutionModule` dispatch, EOA rotation, `max_effective_tip_cap` enforcement, receipt tracking, and invoking `on_tx_confirmed` | **`PublisherService`** |

### Critical Invariants for Custom `TakerModule` Implementations

1. **Always include every balance-changing token in `tokens_touched`:** `PropAMM.executeTaker` / `executeTakerWithPrices` reconciles Page 0 inventory (`S.INVENTORY`) for `tokens_touched` (and any borrowed tokens). Always include `[token_in, token_out]` (and any intermediate token if your taker leaves dust inside `PropAMM`).
2. **Coordinate `SendTimingModule` -> target validator -> exact route gas -> `ExecutionPricingModule`:** If `ctx.timing.decide_taker_send(...)` returns a `target_block` different from your initial lookahead, re-check `ctx.leader.is_fastlane_enabled(target_block, ...)` and re-run `ctx.pricing.price_taker_execution(...)` with the exact gas limit for that target block's route. Never send a DirectPga transaction sized with FastLane gas overhead.
3. **Never trade on stale pre-HTTP state:** After any HTTP/RPC call inside `plan_execution`, re-read `ctx.latest_head` and `ctx.latest_snap`, verify `registry_generation` didn't change, re-check Monte freshness and `compute_compromised_categories`, and re-evaluate `evaluate_taker_required_out`.
4. **Never downgrade a price-dependent trade:** If your trade's profitability depends on a fresh Monte mark that differs from `fresh_snap.tokens[i].price_usd`, set `requires_bundled_prices = true` and populate `bundled_price_plan = Some(build_price_plan(...))` from the **exact same post-HTTP state**. Also enforce your planned floor onchain (`planned_min_amount_out_raw`) in your `takerContract` so a delayed transaction can never settle against stale onchain marks.
5. **Respect `is_backed_off()` and receipt callbacks:** Increment backoff on `on_dispatch_error` and `on_tx_confirmed(..., false)`, and reset backoff only on `on_tx_confirmed(..., true)` (never on mere broadcast in `on_attempt_dispatched`!).
6. **Honor external NATS side controls (`allowed_side_bits`):** If operators configure `monte.side_control_subjects` (e.g., reduce-only mode from an external risk process), verify both `allowed_side_bits(tok_in) & SIDE_ASK != 0` (allowed to sell `token_in`) and `allowed_side_bits(tok_out) & SIDE_BID != 0` (allowed to buy `token_out`) before firing — matching `MooseTakerModule`.

### Concrete Rust Skeleton: Bespoke Direct-Venue `TakerModule`

```rust
use anyhow::Result;
use prop_amm_bot::modules::{
    BoxFuture, DefaultExecutionPricingModule, TakerContext, TakerExecutionPlan, TakerModule,
    TakerPlanContext, TakerPricingContext, TakerTimingContext,
};
use prop_amm_bot::publisher::{build_price_plan, compute_compromised_categories};
use prop_amm_core::config::ShadowMode;
use prop_amm_core::taker::{TakerFireInputs, evaluate_taker_required_out};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct CustomDirectDexTaker {
    token_in: [u8; 20],
    token_out: [u8; 20],
    pair_label: String,
    cooldown: Duration,
    backoff: Mutex<BackoffState>,
}

#[derive(Default)]
struct BackoffState {
    consecutive_failures: u32,
    backoff_until: Option<Instant>,
    cooldowns: HashMap<([u8; 20], [u8; 20]), Instant>,
}

impl TakerModule for CustomDirectDexTaker {
    fn name(&self) -> &'static str {
        "custom-direct-dex-taker"
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn refresh_interval(&self) -> Duration {
        Duration::from_secs(10)
    }

    fn on_startup<'a>(&'a self, ctx: &'a TakerContext<'a>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // Optional: verify your custom venue API / contract state at boot.
            tracing::info!(
                module = self.name(),
                shadow = %ctx.shadow_mode,
                "custom direct-DEX taker initialized"
            );
            Ok(())
        })
    }

    fn refresh_liquidity<'a>(&'a self, _ctx: &'a TakerContext<'a>) -> BoxFuture<'a, ()> {
        Box::pin(async {
            // Optional: poll external venue orderbooks / pool reserves off the hot loop.
        })
    }

    fn plan_execution<'a>(
        &'a self,
        ctx: &'a TakerPlanContext<'a>,
    ) -> BoxFuture<'a, Option<TakerExecutionPlan>> {
        Box::pin(async move {
            // 1. Resolve token indices in the current Page 0 snapshot.
            let in_idx = ctx.snap.tokens.iter().position(|t| t.address == self.token_in)?;
            let out_idx = ctx.snap.tokens.iter().position(|t| t.address == self.token_out)?;

            // 2. Check category health & pull live Monte valuations.
            let compromised = compute_compromised_categories(ctx.cfg, ctx.snap, ctx.valuations, ctx.shorts);
            let in_cat = usize::from(ctx.snap.tokens[in_idx].category);
            let out_cat = usize::from(ctx.snap.tokens[out_idx].category);
            if compromised.get(in_cat).copied().unwrap_or(false)
                || compromised.get(out_cat).copied().unwrap_or(false)
            {
                return None;
            }
            let max_age = Duration::from_millis(ctx.cfg.risk.stale_valuation_ms);
            let live_prices: Vec<Option<f64>> = ctx
                .snap
                .tokens
                .iter()
                .map(|t| {
                    let tcfg = ctx.cfg.monte.tokens.iter().find(|c| {
                        prop_amm_core::wire::parse_address(&c.address).ok() == Some(t.address)
                    })?;
                    if let Some(fixed) = tcfg.fixed_price_usd {
                        Some(fixed)
                    } else {
                        ctx.valuations.get_fresh_scoped(
                            tcfg.monte_strategy_id.as_deref(),
                            tcfg.monte_valuation_key.as_deref()?,
                            max_age,
                        )
                    }
                })
                .collect();
            let price_in = live_prices[in_idx]?;
            let price_out = live_prices[out_idx]?;
            let mon_usd = ctx.snap.tokens.iter().enumerate().find_map(|(i, t)| {
                (t.address == ctx.wmon).then(|| live_prices[i]).flatten()
            })?;

            // 3. Size & quote against YOUR external venue (placeholder here; return None if no edge).
            let amount_in_raw: u128 = 1_000_000_000; // e.g. 1,000 USDC (6 decimals)
            let expected_out_human: f64 = return None; // <-- replace with your venue quote!
            #[allow(unreachable_code)]
            let venue_calldata: Vec<u8> = Vec::new(); // <-- ABI calldata for your PropAMM.takerContract

            // 4. Compute exact Maker-consistent reservation floor (Kelly + volume + wrapper + dust).
            let req = evaluate_taker_required_out(
                ctx.snap,
                &live_prices,
                in_idx,
                out_idx,
                amount_in_raw,
                ctx.cfg.taker.extra_edge_bps,
                ctx.cfg.taker.allow_risk_credit,
                ctx.cfg.taker.max_risk_credit_bps,
            )?;
            let expected_surplus_usd = expected_out_human * price_out - req.required_out_usd;
            if expected_surplus_usd <= 0.0 {
                return None;
            }

            // 5. Refresh head/snapshot after any async HTTP/RPC calls.
            let fresh_head = ctx.latest_head.read().expect("head lock").clone();
            let fresh_snap = ctx.latest_snap.read().expect("snap lock").clone();
            if fresh_snap.registry_generation != ctx.snap.registry_generation || fresh_snap.paused {
                return None;
            }

            // 6. Optional atomic price bundling when Monte mark moved vs onchain mark.
            let prices_match = fresh_snap.tokens[in_idx]
                .price_usd
                .is_some_and(|p| ((p - price_in).abs() / price_in) < 5e-5)
                && fresh_snap.tokens[out_idx]
                    .price_usd
                    .is_some_and(|p| ((p - price_out).abs() / price_out) < 5e-5);
            let requires_bundled_prices = !prices_match;
            let bundled_price_plan = if ctx.shadow_mode == ShadowMode::Off && ctx.can_bundle_prices {
                build_price_plan(ctx.cfg, &fresh_snap, ctx.valuations, ctx.shorts).ok()
            } else {
                None
            };
            if requires_bundled_prices && ctx.shadow_mode == ShadowMode::Off && bundled_price_plan.is_none() {
                return None;
            }

            // 7. Coordinate SendTimingModule -> target validator -> ExecutionPricingModule!
            let lookahead = ctx.cfg.cadence.fastlane.lookahead_blocks.max(1);
            let leader_stale = Duration::from_millis(
                ctx.cfg.cadence.fastlane.leader_poll_ms.saturating_mul(6).max(2000),
            );
            let min_pga_tip_wei = DefaultExecutionPricingModule::compute_priority_fee(
                fresh_head.base_fee_wei,
                ctx.cfg.gas.priority_fee_pct_of_base_fee,
                ctx.cfg.gas.min_priority_fee_gwei,
            );
            let outer_gas_for = |fl: bool| if fl { 900_000 } else { 550_000 }; // calibrate for your contract!

            let default_target = fresh_head.block_number + lookahead;
            let default_fl = ctx.cfg.cadence.fastlane.enabled
                && ctx.leader.is_fastlane_enabled(default_target, leader_stale) == Some(true);

            let (in_cooldown, is_backed_off) = {
                let g = self.backoff.lock().expect("backoff lock");
                let cd = g
                    .cooldowns
                    .get(&(self.token_in, self.token_out))
                    .is_some_and(|t| t.elapsed() < self.cooldown);
                let bo = g.backoff_until.is_some_and(|u| Instant::now() < u);
                (cd, bo)
            };

            let price_at = |target_blk: u64| {
                let fl = ctx.cfg.cadence.fastlane.enabled
                    && ctx.leader.is_fastlane_enabled(target_blk, leader_stale) == Some(true);
                let gas = outer_gas_for(fl);
                let dec = ctx.pricing.price_taker_execution(&TakerPricingContext {
                    pair_label: &self.pair_label,
                    block_number: fresh_head.block_number,
                    target_block: target_blk,
                    inputs: TakerFireInputs {
                        expected_surplus_usd,
                        outer_gas_limit: gas,
                        base_fee_wei: fresh_head.base_fee_wei,
                        mon_usd,
                        required_surplus_gas_multiplier: ctx.cfg.taker.required_surplus_gas_multiplier,
                        min_net_surplus_usd: ctx.cfg.taker.min_net_surplus_usd,
                        fastlane_available: fl,
                        fastlane_bid_pct: ctx.cfg.taker.fastlane_bid_pct,
                        pga_tip_pct: ctx.cfg.taker.pga_tip_pct,
                        max_fastlane_bid_mon: ctx.cfg.taker.max_fastlane_bid_mon,
                        max_pga_tip_mon: ctx.cfg.taker.max_pga_tip_mon,
                        min_pga_priority_fee_wei: min_pga_tip_wei,
                    },
                });
                (gas, dec)
            };

            let (mut outer_gas_limit, mut decision) = price_at(default_target);
            let timing = ctx.timing.decide_taker_send(&TakerTimingContext {
                pair_label: &self.pair_label,
                head_block: fresh_head.block_number,
                fastlane_available: default_fl,
                expected_surplus_usd,
                net_surplus_usd: decision.net_surplus_usd,
                in_cooldown,
                is_backed_off,
            });
            if !timing.allow_send {
                return None;
            }
            if timing.target_block != default_target {
                let (re_gas, re_dec) = price_at(timing.target_block);
                outer_gas_limit = re_gas;
                decision = re_dec;
            }
            if !decision.should_fire {
                return None;
            }

            Some(TakerExecutionPlan {
                pair_label: self.pair_label.clone(),
                pair_key: (self.token_in, self.token_out),
                tokens_touched: vec![self.token_in, self.token_out],
                amount_in_raw,
                planned_min_amount_out_raw: req.min_amount_out_raw,
                expected_gross_out_human: expected_out_human,
                expected_net_out_human: expected_out_human,
                protocol_fee_usd: 0.0,
                expected_surplus_usd,
                decision,
                outer_gas_limit,
                taker_gas_limit: 0,
                access_list: Vec::new(),
                send_at: None,
                bid_funded_by_contract: false,
                sender_tier: prop_amm_bot::modules::SenderTier::Any,
                taker_calldata: venue_calldata,
                used_onchain_sizing: false,
                fresh_head,
                target_block: timing.target_block,
                valid_until_block: timing.valid_until_block,
                min_pga_tip_wei,
                bundled_price_plan,
                requires_bundled_prices,
            })
        })
    }

    fn is_backed_off(&self) -> bool {
        let g = self.backoff.lock().expect("backoff lock");
        g.backoff_until.is_some_and(|u| Instant::now() < u)
    }

    fn on_attempt_dispatched(&self, pair_key: ([u8; 20], [u8; 20])) {
        let mut g = self.backoff.lock().expect("backoff lock");
        g.cooldowns.insert(pair_key, Instant::now());
    }

    fn on_dispatch_error(&self, pair_key: ([u8; 20], [u8; 20])) {
        let mut g = self.backoff.lock().expect("backoff lock");
        g.cooldowns.insert(pair_key, Instant::now());
        g.consecutive_failures = g.consecutive_failures.saturating_add(1).min(8);
        let secs = 2u64.saturating_pow(g.consecutive_failures).min(60);
        g.backoff_until = Some(Instant::now() + Duration::from_secs(secs));
    }

    fn on_tx_confirmed(&self, pair_key: ([u8; 20], [u8; 20]), succeeded: bool) {
        let mut g = self.backoff.lock().expect("backoff lock");
        if succeeded {
            g.consecutive_failures = 0;
            g.backoff_until = None;
            g.cooldowns.insert(pair_key, Instant::now());
        } else {
            g.consecutive_failures = g.consecutive_failures.saturating_add(1).min(8);
            let secs = 2u64.saturating_pow(g.consecutive_failures).min(60);
            g.backoff_until = Some(Instant::now() + Duration::from_secs(secs));
        }
    }
}
```

### Companion Solidity Blueprint: Writing Your Own Onchain `takerContract`

If you replace `MooseTakerModule` with a venue that does not use `PropAMMMooseTaker.sol`, deploy your own dedicated Solidity contract and register it via `PropAMM.setTakerContract(myTaker)`.

> **Read [`TAKER_SECURITY.md`](./TAKER_SECURITY.md) first.** Any bug in `takerContract` grants full custody of your `PropAMM`'s tokens and native MON.

```solidity
// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {ERC20} from "solmate/tokens/ERC20.sol";
import {SafeTransferLib} from "solmate/utils/SafeTransferLib.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {IPropAMMTakerHost} from "./interfaces/IPropAMMTaker.sol";

/// @notice Minimal bespoke taker template executed ONLY by your PropAMM proxy via
///         `executeTaker` or `executeTakerWithPrices`.
contract MyCustomTaker is ReentrancyGuardTransient {
    using SafeTransferLib for ERC20;

    address public immutable PROP_AMM;
    address public immutable VENUE_ROUTER;

    constructor(address propAMM_, address venueRouter_) {
        require(propAMM_ != address(0) && venueRouter_ != address(0), "zero addr");
        PROP_AMM = propAMM_;
        VENUE_ROUTER = venueRouter_;
    }

    modifier onlyPropAMM() {
        require(msg.sender == PROP_AMM, "taker: only propAMM");
        _;
    }

    function executeVenueSwap(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 minAmountOut,
        bytes calldata routerCalldata
    ) external onlyPropAMM nonReentrant returns (uint256 received) {
        // 1. Snapshot PropAMM's output balance BEFORE the trade.
        uint256 outBefore = ERC20(tokenOut).balanceOf(PROP_AMM);

        // 2. Borrow input inventory from PropAMM (reconciles Page 0 & enforces nonReentrantTakerHook).
        IPropAMMTakerHost(PROP_AMM).takerBorrowInventory(tokenIn, amountIn, address(this));

        // 3. Approve exact amount, execute swap on your whitelisted router, and IMMEDIATELY reset approval to 0.
        ERC20(tokenIn).safeApprove(VENUE_ROUTER, 0);
        ERC20(tokenIn).safeApprove(VENUE_ROUTER, amountIn);
        (bool ok, bytes memory ret) = VENUE_ROUTER.call(routerCalldata);
        if (!ok) {
            assembly { revert(add(ret, 32), mload(ret)) }
        }
        ERC20(tokenIn).safeApprove(VENUE_ROUTER, 0);

        // 4. Sweep all output & residual input strictly back to PROP_AMM.
        uint256 outHeld = ERC20(tokenOut).balanceOf(address(this));
        if (outHeld > 0) ERC20(tokenOut).safeTransfer(PROP_AMM, outHeld);
        uint256 inLeft = ERC20(tokenIn).balanceOf(address(this));
        if (inLeft > 0) ERC20(tokenIn).safeTransfer(PROP_AMM, inLeft);

        // 5. Enforce minimum output (use `max(liveReservationMinOut, plannedMinAmountOut)`!).
        uint256 outAfter = ERC20(tokenOut).balanceOf(PROP_AMM);
        received = outAfter - outBefore;
        require(received >= minAmountOut, "taker: min out");

        // 6. Reconcile tokenOut into Page 0 (defense-in-depth even if tokensTouched omitted it).
        address[] memory touched = new address[](1);
        touched[0] = tokenOut;
        IPropAMMTakerHost(PROP_AMM).takerReconcileInventory(touched);
    }
}
```

**Notes on onchain hooks:**
- `PropAMM.takerPricingContext(tokenIn, tokenOut)` is callable inside an active `executeTaker` / `executeTakerWithPrices` session (returning live Page 0 marks, Kelly risk parameters, caps, wrappers, and xStock multipliers), just as `PropAMMMooseTaker` does.
- All 6 `onlyTaker` hooks carry `nonReentrantTakerHook`, so external venue callbacks cannot re-enter `takerBorrowInventory` or `takerBorrowNative`.

---

## 4. Replacing Module 2: `ExecutionPricingModule` (MEV Bids & PGA Fees)

Replace `ExecutionPricingModule` to plug in custom MEV bid curves, volatility-scaled FastLane bids, dynamic priority gas auctions, or bespoke taker profitability/bid-fraction formulas.

### Trait Signature (`prop_amm_core::modules::ExecutionPricingModule`)

```rust
pub trait ExecutionPricingModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice;
    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote;
    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision;
}
```

### Monad-Specific Economic Rules You Must Respect

1. **Monad charges by `gas_limit`, NOT `gas_used`:** Always compute gas cost as `gas_limit * (base_fee_wei + priority_fee_wei)`.
2. **FastLane transactions still pay the transaction priority fee:** On Monad, a FastLane `flashExecutionBid` transaction pays `fastlane_bid_wei` (refunded on revert) **plus** `gas_limit * (base_fee_wei + priority_fee_wei)` (always paid). Account for both in `price_taker_execution`.
3. **Set `max_effective_tip_cap` (Maker) and `max_allowed_tip_wei` (Taker):** When `SenderPool` reuses an in-flight EOA nonce, EIP-1559 replacement rules require a >=15% priority-fee bump. Setting `max_allowed_tip_wei` causes `SenderPool::acquire_for_tx_capped` to **skip** any EOA whose bumped tip would blow your cap or turn a trade negative EV and pick a clean EOA (or abort cleanly) instead!
4. **Switching `use_fastlane` in `price_maker_update`:** If your custom pricer flips `use_fastlane` from `true` to `false` (or vice versa), `PublisherService::evaluate_maker_price_route` automatically re-selects the exact `GasScaler` limit for the route you chose (`price_push_fastlane*` vs. `price_push_direct`/`price_push_access_list`).

### Concrete Example: Move-Scaled FastLane Bid + Surplus-Curved Taker Pricing

```rust
use prop_amm_core::cadence::{TriggerReason, UpdateRoute};
use prop_amm_core::modules::{
    DefaultExecutionPricingModule, ExecutionPricingModule, MaintenancePricingContext,
    MakerExecutionPrice, MakerPricingContext, TakerPricingContext, TxFeeQuote,
};
use prop_amm_core::refill::mon_to_wei;
use prop_amm_core::taker::{TakerFireDecision, TakerPayment};

pub struct VolatilityScaledPricing {
    pub base: DefaultExecutionPricingModule,
    pub max_maker_bid_mon: f64,
    pub min_taker_bid_pct: f64,
    pub max_taker_bid_pct: f64,
}

impl ExecutionPricingModule for VolatilityScaledPricing {
    fn name(&self) -> &'static str {
        "volatility-scaled-mev-pricing"
    }

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
        let mut p = self.base.price_maker_update(ctx);
        // Scale FastLane bid linearly with the price move size (or bid aggressively on urgent quote pulls).
        if p.use_fastlane {
            let multiplier = match ctx.route {
                UpdateRoute::UrgentFastLane {
                    reason: TriggerReason::SidesChanged { .. },
                } => 3.0, // Pulling stale quotes: prioritize top-of-block inclusion
                UpdateRoute::UrgentFastLane {
                    reason: TriggerReason::PriceMoveBps { move_bps_x100, .. },
                } => ((*move_bps_x100 as f64) / 1000.0).clamp(1.0, 5.0), // 10 bps -> 1x, 50 bps -> 5x
                _ => 1.0,
            };
            let scaled_wei = ((p.fastlane_bid_wei as f64) * multiplier).round() as u128;
            p.fastlane_bid_wei = scaled_wei.min(mon_to_wei(self.max_maker_bid_mon));
        }
        p
    }

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
        self.base.price_maintenance_tx(ctx)
    }

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
        // Dynamically ramp bid fraction from min_taker_bid_pct on small arbs to max_taker_bid_pct on >$50 arbs.
        let mut inputs = ctx.inputs.clone();
        let alpha = (inputs.expected_surplus_usd / 50.0).clamp(0.0, 1.0);
        inputs.fastlane_bid_pct =
            self.min_taker_bid_pct + alpha * (self.max_taker_bid_pct - self.min_taker_bid_pct);
        let mut dec = self.base.price_taker_execution(&TakerPricingContext {
            pair_label: ctx.pair_label,
            block_number: ctx.block_number,
            target_block: ctx.target_block,
            inputs,
        });
        // Example safety floor: never fire PGA on tiny net surplus under $0.25.
        if matches!(dec.payment, TakerPayment::DirectPga { .. }) && dec.net_surplus_usd < 0.25 {
            dec.should_fire = false;
            dec.reason = "custom_pga_min_net_floor";
        }
        dec
    }
}
```

---

## 5. Replacing Module 3: `SendTimingModule` (Send Scheduling & Leader Awareness)

The repo intentionally ships **zero validator-specific timing or latency tracking** in `DefaultSendTimingModule` (just `3 blocks / 6 bps / 30% of spread`). Replace `SendTimingModule` when you want to plug in:
- Sub-slot timing (e.g., waiting `N ms` into Monad's 300ms block before releasing a regular heartbeat while firing immediately on urgent moves),
- Validator-specific lookahead offsets (`target_block = current_block + k`), or
- Custom volatility / cooldown gating for Maker or Taker sends.

### Trait Signature (`prop_amm_core::modules::SendTimingModule`)

```rust
pub trait SendTimingModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision;
    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision;
}
```

### Key Behavioral Contracts

1. **`target_block` is NOT a sleep timer!** `TxExecutionModule` broadcasts immediately when `decide_maker_send` returns a non-`Skip` route (or `decide_taker_send` returns `allow_send: true`).
   - Use `target_block` to tell `PublisherService` which future leader block you are targeting (so FastLane leader eligibility is checked for **that** block, and `SenderPool` records `target_block`).
   - To **wait** until later in a slot or until a future block, return `UpdateRoute::Skip` (Maker) or `allow_send: false` (Taker) on earlier `eval_tick`s (~50ms polling) and return send-ready on the desired tick.
2. **Automatic FastLane validation for custom `target_block`:** If you return `UpdateRoute::UrgentFastLane` with a custom `target_block`, `PublisherService` checks `leader.is_fastlane_enabled(target_block, ...)` and automatically downgrades to `UpdateRoute::UrgentPgaFallback` if that target validator does not run FastLane.
3. **Never delay urgent quote pulls:** Always inspect `TriggerReason::SidesChanged` (especially when `prev_sides & !current_sides_mask != 0`) and let it fire immediately with zero slot delay!
4. **Always set `valid_until_block >= current_block + 1`:** `PropAMM.pushPrices` reverts with `"maker: price tx expired"` if `block.number > validUntilBlock`, and FastLane bids use `valid_until_block.max(target_block)` as the auction expiry block.

### Concrete Example: Sub-Slot Delayed Heartbeats with Instant Urgent Pulls

```rust
use prop_amm_core::cadence::{TriggerReason, UpdateRoute};
use prop_amm_core::modules::{
    DefaultSendTimingModule, MakerSendDecision, MakerTimingContext, SendTimingModule,
    TakerSendDecision, TakerTimingContext,
};
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub struct SlotPhaseTiming {
    pub base: DefaultSendTimingModule,
    pub heartbeat_delay: Duration,
    last_head: Mutex<(u64, Instant)>,
}

impl SlotPhaseTiming {
    pub fn new(base: DefaultSendTimingModule, heartbeat_delay: Duration) -> Self {
        Self {
            base,
            heartbeat_delay,
            last_head: Mutex::new((0, Instant::now())),
        }
    }

    fn elapsed_since_head(&self, block: u64) -> Duration {
        let mut g = self.last_head.lock().expect("last_head lock");
        if block > g.0 {
            *g = (block, Instant::now());
        }
        g.1.elapsed()
    }
}

impl SendTimingModule for SlotPhaseTiming {
    fn name(&self) -> &'static str {
        "slot-phase-timing"
    }

    fn decide_maker_send(&self, ctx: &MakerTimingContext<'_>) -> MakerSendDecision {
        let mut dec = self.base.decide_maker_send(ctx);
        let since_head = self.elapsed_since_head(ctx.cadence.current_block);

        // Defer routine MaxBlocks heartbeats until `heartbeat_delay` into the 300ms slot so we
        // capture the freshest Monte mark before the next block closes — NEVER defer urgent moves
        // or side-mask quote pulls!
        if matches!(dec.route, UpdateRoute::RegularDirect { reason: TriggerReason::MaxBlocks { .. } })
            && since_head < self.heartbeat_delay
        {
            dec.route = UpdateRoute::Skip;
        }
        dec
    }

    fn decide_taker_send(&self, ctx: &TakerTimingContext<'_>) -> TakerSendDecision {
        self.base.decide_taker_send(ctx)
    }
}
```

---

## 6. Replacing Module 4: `CapitalManagementModule` (CEX Hedgers & Rebalancers)

By default, `DefaultCapitalManagementModule` runs automated Neverland & Euler borrow, repay, collateral top-up/withdrawal, cross-venue reallocation, and liquidation protection using the least-privilege `lendingManager` key.

Replace — or **compose** on top of — `CapitalManagementModule` when you want to:
- Hedge inventory deltas automatically on a CEX/perp venue (Hyperliquid, Binance, OKX, Deribit),
- Rebalance inventory between hot wallets / vaults, or
- Run **both** Neverland/Euler onchain lending AND an offchain CEX hedger in one cycle.

### Trait Signature (`prop_amm_bot::modules::CapitalManagementModule`)

```rust
pub trait CapitalManagementModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn is_enabled(&self) -> bool;
    /// Defaults to `false` so custom hedgers/treasury modules halt automatically when `PropAMM.paused()`.
    /// `DefaultCapitalManagementModule` overrides `true` and runs protective-only emergency repays & collateral top-ups.
    fn runs_when_paused(&self) -> bool { false }
    fn check_interval(&self) -> Duration;
    fn run_cycle<'a>(&'a self, ctx: &'a CapitalCycleContext<'a>) -> BoxFuture<'a, Result<CapitalCycleOutcome>>;
}
```

### Runtime Guarantees

- **Live-only execution:** `PublisherService` calls `run_cycle` **only** when `shadow_mode == ShadowMode::Off`, `is_enabled() == true`, `snap.token_count > 0`, and `(!snap.paused || self.runs_when_paused())`. Custom modules inherit `runs_when_paused() == false` so they halt automatically on pause.
- **Single-flight non-blocking worker:** Long CEX/lending cycles never stall block ingestion, Maker price pushes, or Taker swaps.
- **Confirmed risk refresh (`trigger_risk_republish`):** If you return `CapitalCycleOutcome { trigger_risk_republish: true, .. }`, `PublisherService` latches `pending_capital_risk_refresh` and submits `pushRiskParams`, clearing the latch only after confirmed onchain application (retrying automatically on revert or if a periodic risk tx was already in flight).
- **Propagating new offchain shorts to Maker quotes:** If your CEX hedger changes an offchain short position (and you run with `borrows_mode = "offchain"` or `"both"`), call `ctx.shorts.update(instrument, new_net_position, self.name())` AND return `trigger_risk_republish: true` so `PropAMM`'s Kelly covariance exposure updates immediately!

### Concrete Example: Composing Neverland/Euler Lending + Custom CEX Hedger

```rust
use anyhow::Result;
use prop_amm_bot::modules::{
    BoxFuture, CapitalCycleContext, CapitalCycleOutcome, CapitalManagementModule,
    DefaultCapitalManagementModule,
};
use std::time::Duration;

pub struct CompositeLendingAndCexHedger {
    pub lending: DefaultCapitalManagementModule,
    pub max_unhedged_usd: f64,
    pub interval: Duration,
}

impl CapitalManagementModule for CompositeLendingAndCexHedger {
    fn name(&self) -> &'static str {
        "composite-lending-and-cex-hedger"
    }

    fn is_enabled(&self) -> bool {
        true
    }

    fn check_interval(&self) -> Duration {
        self.interval
    }

    fn run_cycle<'a>(
        &'a self,
        ctx: &'a CapitalCycleContext<'a>,
    ) -> BoxFuture<'a, Result<CapitalCycleOutcome>> {
        Box::pin(async move {
            // 1. Run built-in Neverland/Euler health & borrow maintenance first (if configured).
            let mut outcome = if self.lending.is_enabled() {
                self.lending.run_cycle(ctx).await?
            } else {
                CapitalCycleOutcome {
                    executed_actions: 0,
                    trigger_risk_republish: false,
                    latest_head: ctx.head.clone(),
                    latest_snapshot: ctx.snap.clone(),
                }
            };

            // 2. Inspect net inventory per token/category on `outcome.latest_snapshot`, compare against
            //    `ctx.shorts`, and place CEX hedge orders if |net_delta_usd| > self.max_unhedged_usd.
            //    When a hedge fills:
            //      ctx.shorts.update("HYPERLIQUID.MONUSDCP", updated_position, self.name());
            //      outcome.executed_actions += 1;
            //      outcome.trigger_risk_republish = true;
            let _ = self.max_unhedged_usd;

            Ok(outcome)
        })
    }
}
```

---

## 7. Replacing Module 5: `TxExecutionModule` (Relays, Bundles & Multi-RPC Spray)

`DefaultTxExecutionModule` wraps `TxRouteIntent::FastLaneBid` into `AuctionHandler.flashExecutionBid(...)` or sends `TxRouteIntent::DirectPga` directly to `target_contract`, acquires a rotating updater EOA via `SenderPool::acquire_for_tx_capped`, signs EIP-1559 locally, broadcasts via `ctx.rpc.send_raw_transaction`, and reconciles nonce/balance desyncs.

Replace `TxExecutionModule` when you want:
- Parallel broadcast ("spray") across multiple RPC endpoints / validator peers simultaneously,
- Future Monad private orderflow relays or block-builder bundle endpoints, or
- Custom signing (e.g., KMS/HSM/remote enclave signer) or custom access-list policies.

### Trait Signature (`prop_amm_bot::modules::TxExecutionModule`)

```rust
pub trait TxExecutionModule: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn execute<'a>(&'a self, ctx: &'a TxExecutionContext, req: TxExecutionRequest)
        -> BoxFuture<'a, Result<TxSubmissionReceipt>>;
}
```

### Mandatory `SenderPool` Invariants (Read Carefully!)

If your custom `TxExecutionModule` acquires EOAs from `ctx.sender_pool` directly (rather than delegating to `DefaultTxExecutionModule`), you **must** preserve all four state transitions or updater nonces will drift:

1. **Acquire:** Call `pool.acquire_for_tx_capped(req.gas_limit, desired_fee_cap, req.priority_fee_wei, value_wei, req.max_effective_tip_cap)?` so replacement bumps never exceed `req.max_effective_tip_cap`.
2. **Sign failure:** If signing fails, call `pool.cancel_assignment(&assignment)` before returning `Err`.
3. **Broadcast error:** Call `let action = pool.on_rpc_send_error(&assignment, &err_str, final_fee_cap, final_tip)`.
   - If `action == RpcErrorAction::AlreadyKnown`, treat the transaction as **live** (`signed.tx_hash`) and proceed to step 4!
   - If `action == RpcErrorAction::NeedsNonceResync || action == RpcErrorAction::InsufficientFunds`, refresh via `ctx.rpc.get_account_snapshot(assignment.address, req.head_block)` and call `pool.reconcile_rpc_snapshot(snap)`.
4. **Broadcast success:** Call `pool.mark_submitted(&assignment, tx_hash, req.target_block, final_fee_cap, final_tip)` and return `TxSubmissionReceipt`.

### Concrete Example: Private Relay Router with Automatic Default Fallback

```rust
use anyhow::Result;
use prop_amm_bot::modules::{
    BoxFuture, DefaultTxExecutionModule, TxExecutionContext, TxExecutionModule,
    TxExecutionRequest, TxKind, TxSubmissionReceipt,
};

pub struct PrivateRelayOrDefaultExecutor {
    pub relay_url: Option<String>,
    pub fallback: DefaultTxExecutionModule,
}

impl TxExecutionModule for PrivateRelayOrDefaultExecutor {
    fn name(&self) -> &'static str {
        "private-relay-or-default"
    }

    fn execute<'a>(
        &'a self,
        ctx: &'a TxExecutionContext,
        req: TxExecutionRequest,
    ) -> BoxFuture<'a, Result<TxSubmissionReceipt>> {
        Box::pin(async move {
            // Example: route Taker swaps through a future Monad private relay, while sending
            // Maker updates over the standard FastLane / DirectPga RPC executor.
            if req.kind == TxKind::TakerSwap && let Some(_url) = &self.relay_url {
                // Acquire from `ctx.sender_pool`, sign EIP-1559, POST raw tx/bundle to `_url`,
                // follow the 4 SenderPool invariants above, and return `Ok(TxSubmissionReceipt { .. })`.
            }
            self.fallback.execute(ctx, req).await
        })
    }
}
```

---

## 8. Replacing Module 6: `MetricsPublisherModule` (Datadog, ClickHouse, OTLP)

`PrometheusMetricsModule` uses lock-free atomics for hot-path counters/gauges and serves `/metrics` and `/healthz` when `[metrics].enabled = true`.

Replace — or **wrap** — `MetricsPublisherModule` to stream events into Datadog/StatsD, ClickHouse, TimescaleDB, OpenTelemetry, or a Slack/PagerDuty alert pipeline.

### Golden Rule: Never Block Inside Trait Callbacks

Every method on `MetricsPublisherModule` is **synchronous** and invoked directly on the event loop or lane workers. Push telemetry to external sinks using `tokio::sync::mpsc::Sender::try_send(...)` into a bounded channel drained by a separate background task (dropping metrics if the sink is saturated rather than ever stalling trading!).

### Concrete Example: Teeing Prometheus `/metrics` + Non-Blocking Background Sink

```rust
use prop_amm_bot::modules::{MetricsPublisherModule, PrometheusMetricsModule, SenderStatusMetric};
use prop_amm_core::snapshot::DecodedPoolSnapshot;
use tokio::sync::mpsc;

#[derive(Debug)]
pub enum TelemetryEvent {
    Block { block: u64, base_fee_gwei: f64, fallback_rpc: bool },
    TakerOutcome { pair: String, succeeded: bool, gas_mon: f64 },
}

pub struct PrometheusPlusSinkMetrics {
    pub prom: PrometheusMetricsModule,
    pub sink_tx: mpsc::Sender<TelemetryEvent>,
}

impl MetricsPublisherModule for PrometheusPlusSinkMetrics {
    fn name(&self) -> &'static str {
        "prometheus-plus-async-sink"
    }

    fn on_block(&self, block: u64, base_fee_wei: u128, snap: &DecodedPoolSnapshot, fallback: bool) {
        self.prom.on_block(block, base_fee_wei, snap, fallback);
        let _ = self.sink_tx.try_send(TelemetryEvent::Block {
            block,
            base_fee_gwei: (base_fee_wei as f64) / 1e9,
            fallback_rpc: fallback,
        });
    }

    fn on_maker_price_push(&self, lane: &str, gl: u64, bid: u128, tip: u128, sides: u64, sim: bool) {
        self.prom.on_maker_price_push(lane, gl, bid, tip, sides, sim);
    }

    fn on_maker_tx_outcome(&self, lane: u8, ok: bool, gas: u64, price: u128) {
        self.prom.on_maker_tx_outcome(lane, ok, gas, price);
    }

    fn on_taker_attempt(&self, pair: &str, route: &str, exp: f64, net: f64, cost: f64, sim: bool) {
        self.prom.on_taker_attempt(pair, route, exp, net, cost, sim);
    }

    fn on_taker_outcome(&self, pair: &str, ok: bool, gas: u64, price: u128) {
        self.prom.on_taker_outcome(pair, ok, gas, price);
        let gas_mon = (u128::from(gas).saturating_mul(price) as f64) / 1e18;
        let _ = self.sink_tx.try_send(TelemetryEvent::TakerOutcome {
            pair: pair.to_owned(),
            succeeded: ok,
            gas_mon,
        });
    }

    fn on_sender_balances(&self, statuses: &[SenderStatusMetric]) {
        self.prom.on_sender_balances(statuses);
    }

    fn on_capital_cycle(&self, module: &str, actions: usize, ok: bool) {
        self.prom.on_capital_cycle(module, actions, ok);
    }

    fn on_shadow_swap_probe(&self, pair: &str, usd: f64, bps: f64, ok: bool) {
        self.prom.on_shadow_swap_probe(pair, usd, bps, ok);
    }

    fn render_snapshot(&self) -> String {
        // Keeps the built-in `/metrics` endpoint serving Prometheus format for Grafana!
        self.prom.render_snapshot()
    }
}
```

---

## 9. Replacing Module 7: `ChainFeed` (Custom Execution-Events Listeners)

Plug in any custom Monad execution-events ring (`monad-event-ring` / `monad-exec-events`), WebSocket `newHeads`/`logs` feed, or IPC listener in two ways:
- **Zero-boilerplate channel adapter:** `ChannelChainFeed::new(name, caps, 256)` + `BotModules::with_chain_feed(Box::new(feed))`.
- **Full lifecycle trait:** Implement `ChainFeed` directly to receive `ChainFeedContext` (including `ctx.prop_amm`, `ctx.tracked_senders`, and `ctx.initial_head`) automatically when `PublisherService` starts.

Safety guarantees built into `PublisherService` for every `ChainFeed`:
- **Partial feeds work automatically:** Any capability set to `false` in `ChainFeedCapabilities` is automatically covered by HTTP JSON-RPC.
- **Head freshness is tracked independently from receipt traffic:** A receipt-only feed (`provides_heads = false`) or a stalled head stream immediately fails over to HTTP JSON-RPC after `fallback_timeout_ms`.
- **Reorg / gap / structural-event protection:** Routine Lanes 1/2/4/8 and lending exposure logs update `DecodedPoolSnapshot` in **O(1)** with zero RPC. Rejected speculative proposals unwind only the affected branch via lineage history, while structural/admin mutations (token add/retire, Neverland/Euler admin changes, upgrades), uncached gaps, or `ChainEvent::ResyncRequired` suspend trading authorization and trigger a fence-tagged non-blocking background `getPoolData(0, 20)` resnapshot.

See [`CHAIN_FEED.md`](./CHAIN_FEED.md) for full `ChainEvent` payloads, NATS JSON envelopes, and code samples.

---

## 10. Replacing Module 8: `PolicyModule` (Unified Maker + Taker Risk & Wrappers)

`PolicyModule` provides one authoritative risk, pricing, and wrapper control plane shared by **both** Maker and Taker. Every method except `name()` has a production-safe default matching `DefaultPolicyModule`, so downstream crates only override the controls they want to customize:

- **Shared Maker + Taker halts & overlays:** `compute_compromised_categories` feeds directly into `evaluate_maker_prices` (used identically by live Maker pushes, shadow simulation, and bundled Taker pushes) and into Taker execution, while `evaluate_taker_policy` returns a zero-allocation `TakerPolicyOverlay` (`halt_all_taking`, `blocked_categories`, `allowed_sides_override`, `extra_edge_bps`, `valuation_overrides_usd`, `max_trade_notional_scale`).
- **Dynamic Maker Lanes 2 & 4:** Override `should_push_risk` / `build_risk_params` (with zero-RPC option if lending exposures come from execution events) and `should_push_wrappers` / `build_wrapper_params` (with lock-free atomic clean-wrapper caching in `DefaultPolicyModule`).
- **Zero-RPC xStock sync & lifecycle hooks:** Override `check_stale_xstock_multipliers`, `on_block_state`, `on_risk_confirmed`, and `on_wrappers_confirmed`.

```rust
use prop_amm_bot::modules::{
    DefaultPolicyModule, PolicyModule, TakerPolicyContext, TakerPolicyOverlay,
};

pub struct CustomPolicy {
    pub base: DefaultPolicyModule,
    pub extra_edge_bps: f64,
}

impl PolicyModule for CustomPolicy {
    fn name(&self) -> &'static str {
        "custom-policy"
    }

    fn evaluate_taker_policy(&self, ctx: &TakerPolicyContext<'_>) -> TakerPolicyOverlay {
        let mut overlay = self.base.evaluate_taker_policy(ctx);
        overlay.extra_edge_bps += self.extra_edge_bps;
        overlay
    }
}
```

See the full compile-verified example in [`crates/prop-amm-bot/examples/custom_modules.rs`](../crates/prop-amm-bot/examples/custom_modules.rs).

---

## 11. Injecting Custom Valuations, Market Rates & Shorts Directly in Rust

You are not limited to NATS for feeding signals into `PublisherService`. If you embed Monte's `SignalGraph` (like `crates/monte-inprocess`) **or** run your own proprietary valuation/alpha engine in the same Rust process, pass `accept_nats_valuations = false` to `PublisherService::new_with_modules(...)` and write directly into the shared lock-free/RwLock stores:

```rust
use prop_amm_bot::modules::BotModules;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore, scoped_key};

let valuations = ValuationStore::new();
let shorts = OffchainShortStore::new();

let modules = BotModules::defaults(&cfg, effective_shadow)?
    .with_pricing_module(my_pricer)
    .with_timing_module(my_timing);

// `accept_nats_valuations = false` prevents NATS strategy.*.status messages from colliding
// with valuations you push directly in-process!
let service = PublisherService::new_with_modules(
    cfg,
    valuations.clone(),
    shorts.clone(),
    false,
    shadow_override,
    modules,
)?;

// Optional: obtain the shared MarketRateStore if your custom engine also supplies DEX market rates!
let market_rates = service.market_rates();

// From your signal engine thread / task (zero heap alloc on steady-state updates!):
let key = scoped_key(Some("my_strategy"), "MON_FAIR_USD");
valuations.update_with_timestamp(&key, 0.0512, true, Some(now_unix_ns), "my-alpha-engine");
market_rates.update("KURU2.MONUSDC.BID", 0.0510, true, "my-dex-feed");
shorts.update("HYPERLIQUID.MONUSDCP", -120_000.0, "my-hedger");

// On feed disconnect or invalid signal, ALWAYS explicitly invalidate (never leave stale values fresh!):
valuations.invalidate(&key, "my-alpha-engine:stale");

// Optional: programmatically enforce reduce-only or pause one side of a token (obeyed by both
// Maker `pushPrices` and Moose Taker; fails closed if stale past `risk.stale_valuation_ms`):
valuations.update_side_control(&key, /* bid = */ false, /* ask = */ true, true, Some(now_unix_ns), "my-risk-guard");
// Remove the side restriction when clear:
valuations.clear_side_control(&key);

service.run(shutdown_rx).await?;
```

---

## 12. Testing & Safe Rollout Checklist

Follow this four-stage validation ladder before ever deploying custom modules against live funds:

### Stage 1: Deterministic Unit Tests (Milliseconds, No Network)

- Test `ExecutionPricingModule` and `SendTimingModule` directly with synthetic `CadenceSnapshot`, `MakerPricingContext`, `TakerTimingContext`, and `TakerPricingContext`.
- Verify edge cases: `base_fee_wei == 0`, extreme `base_fee_wei`, `fastlane_available == Some(false) / None`, `TriggerReason::SidesChanged` quote-pull urgency, `max_effective_tip_cap` / `max_allowed_tip_wei` caps, and negative-surplus rejection.

### Stage 2: In-Memory Integration Tests (Recording Executor + `ChannelChainFeed`)

Follow the exact harness pattern in [`crates/prop-amm-bot/src/publisher/tests.rs`](../crates/prop-amm-bot/src/publisher/tests.rs):
- Inject a mock `TxExecutionModule` that records every `TxExecutionRequest` into a `Mutex<Vec<TxExecutionRequest>>` without touching any network.
- Drive synthetic blocks and receipts via `ChannelChainFeed`.
- Assert exact sequence reservation, route selection (`FastLaneBid` vs `DirectPga`), gas limits, `max_effective_tip_cap`, metrics counters, and backoff behavior on simulated reverts.

### Stage 3: Dual Shadow Modes Against Real Feeds & Real Chain State

1. **Local Shadow Mode (`--shadow-mode local`):** Zero signing keys loaded, zero transactions broadcast. Verify your `SendTimingModule`, `ExecutionPricingModule`, `TakerModule`, and `MetricsPublisherModule` against live Monte signals, live FastLane leader API, and live venue quotes.
   - Try the bundled compile-verified example right now:
     ```sh
     cargo run -p prop-amm-bot --example custom_modules -- config/quickstart.toml
     ```
2. **Onchain Shadow Mode (`--shadow-mode onchain` with `PropAMM.shadowMode() == true`):** Exercises your real `TxExecutionModule`, `SenderPool`, EOA refills, and onchain `PropAMM` valuation updates while **all external swaps, live taker trades, and `CapitalManagementModule` mutations remain blocked**.

### Stage 4: Live Rollout

- Disable onchain shadow mode (`setShadowMode(false)` with cold `admin` key), start with small `TOKEN_CAP` / `CATEGORY_CAP` and low `max_fastlane_bid_mon` / `max_pga_tip_mon` ceilings, watch `/metrics` in Grafana, and verify `prop_amm_maker_tx_outcomes_total` and `prop_amm_taker_outcomes_total` before scaling caps.

---

## 13. Common Pitfalls & Invariants Checklist

| Pitfall | Consequence | Fix |
| --- | --- | --- |
| Performing HTTP/RPC `.await` or blocking locks inside `ExecutionPricingModule`, `SendTimingModule`, `MetricsPublisherModule`, or sync `PolicyModule` hooks | Stalls the main loop and misses 300ms Monad blocks | Keep all hot-path sync methods purely in-memory; push external telemetry via `try_send` |
| Setting `target_block` without `send_at` expecting `TxExecutionModule` to sleep until that block | Broadcasts immediately with a mismatched target block | Return `UpdateRoute::Skip` / `allow_send: false` on earlier ticks, or set `send_at: Some(Instant)` for pre-signed precision release guarded by `reorg_fence` |
| Deferring `TriggerReason::SidesChanged` inside a custom `SendTimingModule` | Leaves invalidated quotes exposed onchain until `maxAge` expires | Always let side-disabling transitions bypass heartbeat delays |
| Omitting `max_allowed_tip_wei` / `max_effective_tip_cap` | `SenderPool`'s >=15% replacement bump can blow your PGA cap or make a taker swap negative EV | Always compute a tight per-gas tip ceiling from your remaining surplus & cap |
| Forgetting to call `cancel_assignment` / `on_rpc_send_error` / `mark_submitted` in a custom `TxExecutionModule` | Leaked in-flight slots or wedged updater nonces | Follow the 4-step `SenderPool` lifecycle (or wrap `DefaultTxExecutionModule`) |
| Calling `on_tx_confirmed(..., true)` on broadcast instead of confirmed receipt | Reverts never trigger taker backoff, draining updater MON on repeated reverts | Only `PublisherService` calls `on_tx_confirmed` on confirmed receipts; reset backoff only there |
| Omitting `tokenOut` from `tokens_touched` (or not reconciling in custom `takerContract`) | Page 0 `S.INVENTORY` drifts from physical balances, skewing Kelly exposure & caps | Always include `[token_in, token_out]` in `tokens_touched` AND reconcile in Solidity |
| Relying on `CapitalManagementModule` in `--shadow-mode onchain` | Module never executes (by design) | `CapitalManagementModule` only runs in live mode (`ShadowMode::Off`) to prevent unintended external borrows/hedges during shadow testing |
