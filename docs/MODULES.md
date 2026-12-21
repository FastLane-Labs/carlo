# Modular Architecture & Zero-Fork Customization

Carlo is designed so operators can start running immediately with simple, battle-tested defaults and later drop in proprietary Maker and Taker strategies — custom risk/wrapper policies, MEV bidding, slot-aware send timing, non-Moose taker venues, CEX/DeFi capital hedgers, future Monad private relays, execution-events feeds, or custom Grafana/Datadog telemetry — **without forking the repository, without extra microservices, and without sacrificing latency**.

> **Looking for the step-by-step cookbook?** See **[`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md)** for full trait signatures, end-to-end architecture call order, invariants, companion Solidity `takerContract` templates, direct in-process signal injection, and copy-paste replacement recipes for the pluggable modules.

## Why Crate-Level `BotModules` (Zero Fork, Zero IPC Overhead)?

Hot-path decisions like policy/risk evaluation (`PolicyModule`), MEV bid sizing (`ExecutionPricingModule`), send-timing (`SendTimingModule`), and telemetry recording (`MetricsPublisherModule`) sit directly between Monte valuations and transaction submission. Putting them behind HTTP/gRPC/NATS sidecars would add milliseconds of serialization latency and DevOps overhead.

Instead, `prop-amm-bot` is both a ready-to-run binary **and a Rust library crate**:

1. Keep Carlo (`prop-amm-bot` / `prop-amm-core`) as a pinned git dependency in a tiny private wrapper crate (~30 lines of Rust).
2. Construct `BotModules::defaults(&cfg, shadow_mode)?` to inherit all 8 upstream defaults.
3. Replace **only** the subsystem(s) you want with `.with_*_module(...)`.
4. Call `run_bot_with_modules(cfg, shadow_mode, modules, shutdown)`.
5. Pull upstream improvements anytime via `cargo update` — zero merge conflicts.

Hot-path trait calls (`PolicyModule` price/taker/wrapper checks, `ExecutionPricingModule`, `SendTimingModule`, `MetricsPublisherModule`) are **synchronous direct calls (~nanoseconds, zero heap/async overhead)**.

---

## The 8 Pluggable Modules

| # | Module Trait | Built-in Default | Hot-Path? | What It Owns |
| --- | --- | --- | --- | --- |
| 1 | `ChainFeed` | `RpcPollingChainFeed` or `[chain.exec_events]` `NatsExecEventsFeed` | Stream | Block heads, incremental Page 0 logs, instant `TxIncluded` receipts, account snapshots, automatic HTTP RPC failover. See [CHAIN_FEED.md](CHAIN_FEED.md). |
| 2 | `TakerModule` | **`MooseTakerModule` (default: active!)** | Async | External liquidity discovery, trade sizing & calldata generation for `PropAMM.takerContract` (supports parallel multi-trade batches via `plan_executions`, `taker_gas_limit`, EIP-2930 `access_list`, contract-funded FastLane bids, coordinated `executeTakerWithPrices` bundling suppressing duplicate Maker pushes, shadow modes, EOA tiering & receipt tracking). Idles cleanly with zero API calls when `[[taker.pairs]]` is empty. |
| 3 | `ExecutionPricingModule` | `DefaultExecutionPricingModule` | **Sync (~ns)** | FastLane MEV bid amounts, PGA priority gas tips, EIP-1559 fee caps, maintenance tx fees, and taker `required_surplus_gas_multiplier` / bid-vs-tip economics. |
| 4 | `SendTimingModule` | `DefaultSendTimingModule` | **Sync (~ns)** | *When* Maker updates and Taker swaps fire, `target_block`, `valid_until_block`, optional precision `send_at` release deadlines, event-driven `next_wake_at` wakeups, `is_quiet_window` background-RPC deferral, optional `is_fastlane_enabled` overrides, and block/tx timing callbacks. Default uses the repo's bare-bones `3 blocks / 6 bps / 30% spread` + separate FastLane trigger thresholds (zero validator-specific timing logic). |
| 5 | `CapitalManagementModule` | `DefaultCapitalManagementModule` | Async (periodic) | Rebalancing, lending borrows/collateral, cross-venue reallocation, and liquidation protection (default runs Neverland & Euler automated maintenance; replace with CEX hedgers, Hyperliquid/Binance auto-rebalancers, or custom treasury managers). |
| 6 | `TxExecutionModule` | `DefaultTxExecutionModule` | Async | Wrapping into FastLane `flashExecutionBid` (EOA-funded or contract-funded) vs. direct all-pay PGA, tier-aware rotating updater EOA assignment via `SenderPool` (configurable `replacement_bump_pct` & `high_balance_senders`), pre-signing + precision `send_at` release guarded by `reorg_fence`, and concurrent `execute_batch` dispatch. |
| 7 | `MetricsPublisherModule` | `PrometheusMetricsModule` | **Sync (~ns)** | Lock-free Maker, Taker, Gas/MEV, EOA SenderPool, ChainFeed, Capital, and Shadow-Mode telemetry + built-in Prometheus `/metrics` & `/healthz` HTTP endpoint for Grafana (`[metrics]`). |
| 8 | `PolicyModule` | `DefaultPolicyModule` | **Sync + Async** | Unified **Maker + Taker** policy, risk, and wrapper controls: dynamic Maker Lane 1 pricing/sides, dynamic Lane 2 (`pushRiskParams`) triggers & covariance/lambda/spread payloads (with zero-RPC option), dynamic Lane 4 (`pushWrapperParams`) refund slopes & targets (with lock-free atomic caching in default), Taker risk overlays (`halt_all_taking`, blocked categories, side overrides, dynamic `extra_edge_bps`, valuation overlays), and zero-RPC xStock multiplier sync hooks. |

> Also includes built-in no-op implementations (`NoopTakerModule`, `NoopCapitalManagementModule`, `NoopMetricsModule`) if you want to disable any subsystem cleanly in code.

---

## Minimal Zero-Fork Example (Replace Only Execution Pricing)

Create a tiny private repo with two files — **no fork of `carlo` required**:

### `Cargo.toml`

```toml
[package]
name = "my-prop-amm-runner"
version = "0.1.0"
edition = "2024"

[dependencies]
anyhow = "1"
tokio = { version = "1", features = ["full"] }
tracing-subscriber = { version = "0.3", features = ["env-filter"] }
prop-amm-bot = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
prop-amm-core = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
```

### `src/main.rs`

```rust
use anyhow::Result;
use prop_amm_bot::modules::{
    BotModules, DefaultExecutionPricingModule, ExecutionPricingModule, MaintenancePricingContext,
    MakerExecutionPrice, MakerPricingContext, TakerPricingContext, TxFeeQuote,
};
use prop_amm_bot::{load_config_for_run, load_dotenv_file, run_bot_with_modules};
use prop_amm_core::taker::TakerFireDecision;
use std::path::Path;
use std::sync::Arc;
use tokio::sync::watch;

struct MyDynamicMevPricer {
    base: DefaultExecutionPricingModule,
}

impl ExecutionPricingModule for MyDynamicMevPricer {
    fn name(&self) -> &'static str {
        "my-dynamic-mev-pricer"
    }

    fn price_maker_update(&self, ctx: &MakerPricingContext<'_>) -> MakerExecutionPrice {
        let mut price = self.base.price_maker_update(ctx);
        // Plug your proprietary bid / priority-fee curve here (direct sync call, zero IPC!).
        if price.use_fastlane {
            price.fastlane_bid_wei = price.fastlane_bid_wei.saturating_mul(2);
        }
        price
    }

    fn price_maintenance_tx(&self, ctx: &MaintenancePricingContext) -> TxFeeQuote {
        self.base.price_maintenance_tx(ctx)
    }

    fn price_taker_execution(&self, ctx: &TakerPricingContext<'_>) -> TakerFireDecision {
        self.base.price_taker_execution(ctx)
    }
}

fn main() -> Result<()> {
    // SAFETY: called single-threaded before Tokio starts.
    unsafe { load_dotenv_file(Path::new(".env")); }
    tracing_subscriber::fmt::init();

    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async {
        let cfg = load_config_for_run(Path::new("config/my_pool.toml"), None)?;
        let modules = BotModules::defaults(&cfg, cfg.shadow.mode)?
            .with_pricing_module(Arc::new(MyDynamicMevPricer {
                base: DefaultExecutionPricingModule::new(
                    cfg.gas.clone(),
                    cfg.cadence.fastlane.bid_mon,
                ),
            }));
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move {
            let _ = tokio::signal::ctrl_c().await;
            let _ = tx.send(true);
        });
        run_bot_with_modules(cfg, None, modules, rx).await
    })
}
```

See the full step-by-step cookbook in **[`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md)** and the compile-verified example replacing all modules in [`crates/prop-amm-bot/examples/custom_modules.rs`](../crates/prop-amm-bot/examples/custom_modules.rs):

```sh
cargo run -p prop-amm-bot --example custom_modules -- config/quickstart.toml
```

---

## Custom Monte Signals and Modules In-Process

The example above uses `run_bot_with_modules`, which receives valuations over NATS. To keep the
recommended in-process `SignalGraph` and still use your own modules, or your own Rust signal
types, call the in-process runner as a library instead of running the stock binary:

```rust
use monte_signals::SignalRegistry;
use prop_amm_bot::BotModules;

fn main() -> anyhow::Result<()> {
    // Monte's built-in signals plus your own signal types.
    let mut registry = SignalRegistry::with_builtins();
    registry.register("MySignal", my_signals::build_my_signal);

    monte_prop_amm_inprocess::run_cli_with_extension(
        std::env::args_os(),
        registry,
        // Chain `.with_*_module(...)` overrides here, exactly as above.
        |cfg, shadow_mode| BotModules::defaults(cfg, shadow_mode),
    )
}
```

The resulting binary takes the same flags as `monte-prop-amm-inprocess` (`--config`,
`--monte-strategy`, `--doctor`, `--shadow-mode`), and its Monte JSON may use `"type": "MySignal"`.
This mirrors Monte's own `run_cli_with_extension` entrypoints, so one registry function can serve
your `signal_sampling`, `strategy_simulation` and PropAMM binaries. Depend on
`monte-prop-amm-inprocess` by path or git next to `prop-amm-bot`.

See the compile-verified example in [`crates/monte-inprocess/examples/custom_signal.rs`](../crates/monte-inprocess/examples/custom_signal.rs):

```sh
cargo run -p monte-prop-amm-inprocess --example custom_signal -- \
  --config config/quickstart.toml --shadow-mode local
```

---

## Built-In Prometheus / Grafana Metrics (`[metrics]`)

By default, `PrometheusMetricsModule` serves Prometheus 0.0.4 text exposition on `http://127.0.0.1:9108/metrics` and a health check on `http://127.0.0.1:9108/healthz` (zero extra dependencies, non-blocking atomic hot path).

Add a Prometheus scrape job for Grafana:

```yaml
scrape_configs:
  - job_name: "carlo"
    scrape_interval: 2s
    static_configs:
      - targets: ["127.0.0.1:9108"]
```

### Exported Metrics

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `prop_amm_block_number` | Gauge | — | Latest observed Monad block number |
| `prop_amm_base_fee_gwei` | Gauge | — | Latest block `baseFeePerGas` in gwei |
| `prop_amm_chain_fallback_rpc` | Gauge | — | `1` if external `ChainFeed` failed over to HTTP RPC polling |
| `prop_amm_token_count` | Gauge | — | Active registered tokens in Page 0 (`0..=20`) |
| `prop_amm_registry_generation` | Gauge | — | Monotonic Page 0 `registryGeneration` counter |
| `prop_amm_paused` | Gauge | — | `1` if `PropAMM.paused()` is active |
| `prop_amm_shadow_mode_onchain` | Gauge | — | `1` if `PropAMM.shadowMode()` is active onchain |
| `prop_amm_native_balance_mon` | Gauge | — | Native MON balance held by `PropAMM` |
| `prop_amm_maker_price_pushes_total` | Counter | `lane`, `simulated` | Price updates submitted (or simulated in shadow mode) |
| `prop_amm_maker_tx_outcomes_total` | Counter | `lane`, `outcome` | Confirmed Maker lane receipts (`applied` vs. `failed`) |
| `prop_amm_maker_gas_spent_mon_total` | Counter | — | Cumulative MON gas spent on Maker transactions |
| `prop_amm_maker_fastlane_bids_mon_total` | Counter | — | Cumulative FastLane bids submitted for Maker updates |
| `prop_amm_taker_attempts_total` | Counter | `pair`, `route`, `simulated` | Taker attempts submitted (or simulated in shadow mode) |
| `prop_amm_taker_outcomes_total` | Counter | `pair`, `outcome` | Confirmed Taker swap receipts (`filled` vs. `reverted`) |
| `prop_amm_taker_gas_spent_mon_total` | Counter | — | Cumulative MON gas spent on Taker transactions |
| `prop_amm_taker_expected_surplus_usd_total` | Counter | — | Cumulative expected gross surplus (USD) across Taker attempts |
| `prop_amm_taker_net_surplus_usd_total` | Counter | — | Cumulative expected net surplus after gas/bids (USD) |
| `prop_amm_sender_balance_mon` | Gauge | `address` | Latest MON balance per rotating updater EOA |
| `prop_amm_sender_in_flight` | Gauge | `address` | `1` when an updater EOA has a live unconfirmed tx |
| `prop_amm_capital_cycles_total` | Counter | `module`, `outcome` | `CapitalManagementModule` cycles (`ok` vs. `error`) |
| `prop_amm_capital_actions_total` | Counter | `module` | Capital/rebalancing/lending actions executed |
| `prop_amm_shadow_probe_spread_bps` | Gauge | `pair` | Latest effective Maker spread (bps) from shadow swap probes |
| `prop_amm_shadow_probe_caps_ok` | Gauge | `pair` | `1` if latest shadow swap probe passed quote & settle caps |

To export directly to Datadog, StatsD, ClickHouse, or OpenTelemetry instead of (or alongside) Prometheus, implement `MetricsPublisherModule` and register it with `BotModules::with_metrics_module(...)`.
