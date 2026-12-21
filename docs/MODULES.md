# Deterministic Core Architecture & Zero-Fork Customization

Carlo is designed so operators can start immediately with battle-tested defaults and later drop in bespoke Maker + Taker strategies, custom risk/wrapper policies, MEV bidding, send scheduling, non-Moose taker venues, CEX/DeFi capital hedgers, custom transaction relays, execution-events feeds, or custom telemetry — **without forking the repository, without IPC overhead, and with zero locks on the trading hot path**.

> **Looking for the step-by-step cookbook?** See **[`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md)** for full trait signatures, companion Solidity `takerContract` templates, direct in-process packet injection, and copy-paste customization recipes.

---

## Four-Layer Architecture

```text
  ┌────────────────────────── ASYNC I/O INGRESS EDGES ──────────────────────────┐
  │  ChainFeed (ExecEvents / RPC)  │  Monte NATS / Direct Ring  │  Leader / RPC │
  └───────────────────────────────┬─────────────────────────────────────────────┘
                                  │ lock-free two-lane priority queue (Event)
                                  ▼
  ┌──────────────────── SINGLE-THREADED DETERMINISTIC CORE ─────────────────────┐
  │  Pinned OS thread (--pin-cpu / --busy-poll / spin_before_timer_us)          │
  │  • Optional InlineEventProcessor: Monte MarketDataEngine + SignalGraph      │
  │    coalesces direct ring packets in L1 cache (zero alloc, zero locks!)      │
  │  • WorldState: ProposalTree DAG + SignalState + SenderPool + InFlightTracker│
  │  • Strategy::on_event(&WorldState, &Event, &mut ActionBuf)  [pure &mut self]│
  │  • Authoritative safety gates, exclusive pairs, per-tx cancel & reject hooks│
  └──────────────────┬───────────────────────────────────┬──────────────────────┘
                     │ Command::SubmitTx / SubmitBatch   │ Maintenance / Quotes
                     ▼                                   ▼
  ┌───────────────────────────┐         ┌───────────────────────────────────────┐
  │ Work-Stealing Broadcaster │         │  Async Edge Workers (Tokio)           │
  │ (N pinned OS threads)     │         │  • Gated read RPC + call_batch        │
  │ • Thread-local RLP scratch│         │  • Moose /v1/quote + depth refresh    │
  │ • Non-blocking async/sync │         │  • CapitalManager (Neverland/Euler)   │
  │ • TxTransport + Journal   │         │  • Durable gasRefiller / EffectHandler│
  └───────────────────────────┘         └───────────────────────────────────────┘
```

### Why This Design Is Both Simpler and Faster

1. **Zero locks & zero torn reads on the hot path:** `WorldState` (`ProposalTree`, `SignalState`, `SenderPool`, `PublicationTracker`, `InFlightTracker`, `FastLaneSchedule`, `Extensions`) is owned exclusively by Core's single OS thread. Strategies see one coherent multi-signal + chain snapshot with zero `Arc<Mutex/RwLock>` contention.
2. **Inline Monte `SignalGraph` (`carlo-inprocess`):** Monte's `!Send` `MarketDataEngine` + `VenueEventLoop` execute **directly on Core's OS thread** via `InlineEventProcessor`, updating `WorldState.signals` in ~1 ns with zero cross-thread hops or seqlock retries.
3. **First-class `ProposalTree` DAG:** Every speculative proposal carries CoW `Arc<DecodedPoolSnapshot>`, `Arc<BTreeMap<Address, SenderProposalOverlay>>`, and `highest_applied_price_seq`. Sibling proposals stay isolated, late sibling rejections never roll back valid descendants, and active-branch rollbacks restore pool state **and** reverted EOA nonces directly from the surviving ancestor without RPC calls.
4. **Race-free execution & receipts:** Core allocates EOAs and registers `(sender, nonce)` synchronously *before* dispatching to the parallel `TxBroadcaster` pool. An ultra-fast `TxnEnd` receipt arriving before `Event::TxBroadcast` reconciles immediately via `(sender, nonce)`, and `TxBroadcaster` aborts any `send_at`-held tx immediately when Core bumps `active_epoch`.
5. **Deterministic offline `ReplayRunner<S>`:** Runs the exact production `EngineCore<S>` and `Strategy` over recorded or synthetic `Event` streams with zero Tokio runtime and zero network I/O.

---

## Customization Points

### 1. Trading Brain (Choose Your Level of Control)

| Level | Trait / Builder | Hot-Path? | Best For |
| --- | --- | --- | --- |
| **Power User (1 Trait)** | **`Strategy`** (`&mut self`, zero `Send+Sync`) | **Sync (~ns)** | Fully bespoke HFT/arbitrage engines needing direct control over `WorldState`, multi-leg `Action::ExecuteTakerBatch`, `Action::RawTx`, `next_timer`, and `is_quiet_window`. |
| **Composable Default** | **`StandardStrategy`** (`4` pure `&mut self` sub-traits) | **Sync (~ns)** | Keeping Carlo's Maker + Moose Taker defaults while swapping only the piece(s) you want: |
| ↳ Risk & Wrappers | **`RiskPolicy`** (`DefaultRiskPolicy`) | **Sync (~ns)** | Unified Maker + Taker compromised-category halts, custom Maker pricing/sides, Lane 2 (`pushRiskParams`) & Lane 4 (`pushWrapperParams`) triggers (with fork-safe proposal caching), and Taker risk/edge overlays. |
| ↳ Execution Pricing | **`ExecutionPricer`** (`DefaultExecutionPricer`) | **Sync (~ns)** | FastLane MEV bid sizing, PGA priority tips, EIP-1559 fee caps, maintenance fees, and Taker surplus-hurdle economics. |
| ↳ Send Scheduling | **`SendScheduler`** (`DefaultSendScheduler`) | **Sync (~ns)** | Maker cadence, Taker send windows, precision `send_at` deadlines, `next_wake_at` event-driven timers, `is_quiet_window` RPC deferral, and FastLane validator overrides. |
| ↳ Taker Planning | **`TakerPlanner`** (`MooseTakerPlanner` / `NoopTakerPlanner`) | **Sync (~ns)** | Synchronous Taker opportunity planning (emitting `Action::ExecuteTaker`, `Action::ExecuteTakerBatch`, or async `Action::RequestMooseQuote`). |

### 2. Pluggable I/O & Edge Adapters (`RuntimeBuilder`)

| Adapter Trait | Built-in Default | What It Owns |
| --- | --- | --- |
| **`ChainFeed`** | `RpcPollingChainFeed` / `NatsExecEventsFeed` / `ChannelChainFeed` | Block heads, incremental Page 0 logs, `ProposalRejected`, `BlockFinalized`, instant `TxIncluded`, and `AccountUpdated` with automatic HTTP RPC failover. See [CHAIN_FEED.md](CHAIN_FEED.md). |
| **`TxTransport`** | `RpcTxTransport` (dedicated gate-free `submit_rpc`) | Raw signed transaction dispatch from work-stealing `TxBroadcaster` threads — non-blocking async (`send_raw_tx`) or zero-hop synchronous (`send_raw_tx_sync`) for raw TCP/IPC sockets. |
| **`TxJournalSink`** | `NoopJournalSink` | Optional non-blocking post-send lifecycle sink (`on_tx_dispatched`, `on_tx_result` with `sent_at`/`returned_at`), paired with `RuntimeBuilder::with_initial_in_flight(...)` for crash recovery. |
| **`CapitalManager`** | `DefaultLendingCapitalManager` / `NoopCapitalManager` | Periodic off-loop rebalancing, Neverland/Euler lending maintenance, or custom CEX hedgers. |
| **`TelemetrySink`** | `PrometheusTelemetry` / `NoopTelemetry` | Lock-free Maker, Taker, Gas/MEV, EOA, ChainFeed, Capital, and Shadow-Mode telemetry + built-in Prometheus `/metrics` & `/healthz`. |
| **`EffectHandler`** | `NoopEffectHandler` (optional) | Receives shared [`RuntimeContext`] in `init(...)` and handles arbitrary `Action::CustomEffect` payloads off the hot thread, returning `Event::Custom`. |
| **`InlineEventProcessor`** | `MonteSignalProcessor` (in `carlo-inprocess`) | Preprocesses inbound packets directly on Core's OS thread via a zero-allocation coalescing direct ring (`poll_direct`) with O(1) bitset dirty tracking and `&mut WorldState` observers. |

---

## Minimal Zero-Fork Examples

### A. Customize `StandardStrategy` (NATS Mode via `carlo-bot`)

```rust
use anyhow::Result;
use carlo_bot::runtime::RuntimeBuilder;
use carlo_bot::strategy::{DefaultExecutionPricer, ExecutionPricer, StandardStrategy};
use carlo_bot::world::WorldState;
use carlo_bot::{load_config_for_run, load_dotenv_file};
use carlo_core::cadence::UpdateRoute;
use carlo_core::execution::{MaintenanceTxKind, MakerExecutionPrice, TxFeeQuote};
use carlo_core::taker::{TakerFireDecision, TakerFireInputs};
use std::path::Path;
use tokio::sync::watch;

struct ScaledBidPricer(DefaultExecutionPricer);

impl ExecutionPricer for ScaledBidPricer {
    fn name(&self) -> &'static str { "scaled-bid-pricer" }

    fn price_maker(
        &mut self,
        world: &WorldState,
        route: &UpdateRoute,
        target_block: u64,
        valid_until_block: u64,
        gas_limit: u64,
        fastlane_available: Option<bool>,
    ) -> MakerExecutionPrice {
        let mut p = self.0.price_maker(
            world, route, target_block, valid_until_block, gas_limit, fastlane_available,
        );
        if p.use_fastlane {
            p.fastlane_bid_wei = p.fastlane_bid_wei.saturating_mul(2);
        }
        p
    }

    fn price_maintenance(
        &mut self,
        world: &WorldState,
        kind: MaintenanceTxKind,
        gas_limit: u64,
    ) -> TxFeeQuote {
        self.0.price_maintenance(world, kind, gas_limit)
    }

    fn price_taker(
        &mut self,
        world: &WorldState,
        pair_label: &str,
        target_block: u64,
        inputs: TakerFireInputs,
    ) -> TakerFireDecision {
        self.0.price_taker(world, pair_label, target_block, inputs)
    }
}

fn main() -> Result<()> {
    unsafe { load_dotenv_file(Path::new(".env")); }
    tracing_subscriber::fmt::init();
    let cfg = load_config_for_run(Path::new("config/my_pool.toml"), None)?;
    let shadow_mode = cfg.shadow.mode;
    let strategy = StandardStrategy::defaults(&cfg)
        .with_pricer(ScaledBidPricer(DefaultExecutionPricer::new()));

    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(async {
        let (tx, rx) = watch::channel(false);
        tokio::spawn(async move { let _ = tokio::signal::ctrl_c().await; let _ = tx.send(true); });
        RuntimeBuilder::with_strategy(cfg, shadow_mode, strategy).run(rx).await
    })
}
```

### B. Inline Monte `SignalGraph` + Custom Rust Signals + Custom Strategy (`carlo-inprocess`)

```rust
use carlo_bot::strategy::StandardStrategy;
use carlo_inprocess::InProcessApp;
use monte_signals::SignalRegistry;

fn main() -> anyhow::Result<()> {
    let mut registry = SignalRegistry::with_builtins();
    registry.register("MySignal", my_signals::build_my_signal);

    InProcessApp::with_strategy(registry, |cfg, _shadow| {
        Ok(StandardStrategy::defaults(cfg)) // or return your own `impl Strategy`
    })
    .with_extra_watched_signals(["my_aux_signal"])
    .with_feed_starter(|cfg, handles| {
        // Optional: spawn direct in-process CEX WebSockets pushing into `handles.direct_packets`
        // (invoked in BOTH `--doctor` and live modes!)
        Ok(())
    })
    .with_runtime_customizer(|rt| {
        // Optional: plug in custom ChainFeed, TxTransport, CapitalManager, TelemetrySink...
        Ok(rt)
    })
    .run_cli(std::env::args_os())
}
```

See the compile-verified examples:
- [`crates/carlo-bot/examples/custom_strategy.rs`](../crates/carlo-bot/examples/custom_strategy.rs) (`cargo test -p carlo-bot --example custom_strategy`)
- [`crates/carlo-inprocess/examples/custom_signal.rs`](../crates/carlo-inprocess/examples/custom_signal.rs) (`cargo test -p carlo-inprocess --example custom_signal`)

---

## Built-In Prometheus / Grafana Metrics (`[metrics]`)

By default, `PrometheusTelemetry` serves Prometheus 0.0.4 text exposition on `http://127.0.0.1:9108/metrics` and `http://127.0.0.1:9108/healthz` (zero extra dependencies, non-blocking atomic hot path).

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
| `prop_amm_capital_cycles_total` | Counter | `module`, `outcome` | `CapitalManager` cycles (`ok` vs. `error`) |
| `prop_amm_capital_actions_total` | Counter | `module` | Capital/rebalancing/lending actions executed |
| `prop_amm_shadow_probe_spread_bps` | Gauge | `pair` | Latest effective Maker spread (bps) from shadow swap probes |
| `prop_amm_shadow_probe_caps_ok` | Gauge | `pair` | `1` if latest shadow swap probe passed quote & settle caps |

To export directly to Datadog, StatsD, ClickHouse, or OpenTelemetry, implement `TelemetrySink` and register it with `RuntimeBuilder::with_telemetry(...)`.
