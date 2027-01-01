# Customizing Carlo: Engineering Cookbook

[← Back to README](../README.md) · [All Docs](./README.md) · [How It Works](./HOW_IT_WORKS.md)

This cookbook shows how to plug your own signals, risk rules, pricing, scheduling, taker venues, transaction relays, chain feeds, or custom Solidity taker contracts into Carlo — **without forking the repo**.

> **First time customizing?** Start with [`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md) (`cargo run -p carlo-inprocess --example custom_policy`) before picking from the full catalog below.

---

## Which Hook Should I Customize?

| I want to… | Start here | Difficulty |
| --- | --- | --- |
| Change the fair-price formula | [Python Monte starter](../examples/monte_custom_policy/README.md) | Beginner |
| Stop quoting under custom conditions | [`RiskPolicy` (`compute_compromised_categories`)](#riskpolicy) | Beginner |
| Change spreads, wrappers, or inventory behavior | [Risk model](./RISK_MODEL.md#tldr-for-beginners) & [`RiskPolicy`](#riskpolicy) | Intermediate |
| Change how frequently prices are pushed or schedule `send_at` | [`SendScheduler`](#sendscheduler) | Intermediate |
| Change which external trades are considered or add a venue | [`TakerPlanner`](#takerplanner) | Intermediate |
| Change FastLane bids, priority tips, or taker gas economics | [`ExecutionPricer`](#executionpricer) | Advanced |
| Connect a custom market-data source or embed Carlo in Rust | [Programmatic embedding (`carlo-inprocess`)](#5-programmatic-embedding-and-monte-signal-plans-carlo-inprocess) | Advanced |
| Replace the entire trading decision loop | [`Strategy` (single trait)](#4-option-b-implement-strategy-directly-full-control) | Advanced |
| Change transaction delivery or add crash journaling | [`TxTransport` & `TxJournalSink`](#6-swapping-async-io-adapters-runtimebuilder) | Advanced |
| Connect a Monad execution-events feed | [Chain feed guide](./CHAIN_FEED.md) | Advanced |
| Model external DEX/CLOB venues in memory | [Venues & `VenueStore` guide](./VENUES.md) | Advanced |
| Implement a different onchain taker contract | [Taker security](./TAKER_SECURITY.md) & [Solidity blueprint](#7-companion-solidity-blueprint-custom-takercontract) | Advanced |

---

## 1. Local Zero-Fork Cargo Setup

Because `carlo-inprocess` links directly against local path dependencies in a sibling `monte/` checkout, place your downstream project alongside `carlo/` and `monte/`:

```text
your-projects/
├── my-carlo-bot/
├── carlo/
└── monte/
```

```toml
[package]
name = "my-carlo-bot"
version = "0.1.0"
edition = "2024"

[dependencies]
anyhow = "1"
tokio = { version = "1", features = ["full"] }
carlo-core = { path = "../carlo/crates/carlo-core" }
carlo-bot = { path = "../carlo/crates/carlo-bot" }
# Include these two crates when running Monte inline on Core's thread:
carlo-inprocess = { path = "../carlo/crates/carlo-inprocess" }
monte-signals = { path = "../monte/crates/signals" }
```

*(If you only subscribe to an external Monte NATS publisher via `carlo-bot`, you only need `carlo-core` and `carlo-bot`.)*

**Non-sibling checkouts & git worktrees:** Because Cargo resolves relative `path` dependencies against each manifest (`carlo-inprocess/Cargo.toml` points to `../../../monte/crates/*`), if `monte/` is not located at `../monte` beside `carlo/`, either symlink `../monte` to your checkout or override each crate source in your downstream repo's `Cargo.toml` / `.cargo/config.toml` using a `file://` URL matching the path Carlo expects (note: Cargo `[patch]` requires a registry name or URL, not a bare relative path):

```toml
# Example per-crate patch in your downstream Cargo.toml when `carlo` lives at /work/carlo
# and expects `/work/monte/crates/*`, while your actual checkout lives at /alt/monte:
[patch."file:///work/monte/crates/config"]
monte-config = { path = "/alt/monte/crates/config" }
```

**Avoiding `serde_json/arbitrary_precision` when injecting packets directly:** By default, `carlo-inprocess` enables its `nats-market-data` feature, which pulls in `monte-market-data` (and transitively `apache-avro`, `bigdecimal`, and `serde_json/arbitrary_precision`). If your application feeds `DirectMarketPacket`s directly in-process and does not consume Monte NATS `md.*` subjects, disable default features:

```toml
carlo-inprocess = { path = "../carlo/crates/carlo-inprocess", default-features = false }
```

With `default-features = false`, call `.with_disable_nats_market_data(true)` on `InProcessApp`.

---

## 2. Core Guarantees You Get Automatically

Every `Event` enters Core's single OS thread over a lock-free two-lane priority queue (chain/reorg/receipt events ahead of normal bursts):

1. **Consistent single-owner `WorldState`:** Signals, `ProposalTree`, `SenderPool`, and `InFlightTracker` live on one thread with zero locks and zero torn reads.
2. **Stale-plan protection:** Off-loop async results (`ResnapshotLoaded`, `RiskPayloadReady`, `LendingExposuresLoaded`) carry their `epoch` and are discarded synchronously if the chain head changed, while executable Moose depth plans are checked against the active `ProposalTree` block hash, anchor lag, and `deadline`.
3. **Race-free receipts & rollbacks:** `(sender, nonce)` is registered before broadcast; active-branch rejections roll back pool state, publication tracking, and reverted nonces from `ProposalTree`.
4. **Fail-closed safety gates:** `ShadowMode::Local` never submits txs; `ShadowMode::Onchain` halts if `PropAMM.shadowMode()` turns off; uncached chain gaps suspend trading until a resnapshot lands.

---

## 3. Option A: Swap Pieces of `StandardStrategy`

Start from Carlo's default Maker + Moose Taker implementation and replace only the component(s) you want:

```rust
let strategy = StandardStrategy::defaults(&cfg)
    .with_risk_policy(my_risk_policy)
    .with_pricer(my_pricer)
    .with_scheduler(my_scheduler)
    .with_taker_planner(my_taker_planner);
```

All four sub-traits take `&mut self` (no `Mutex` needed) and `&WorldState`:

### `RiskPolicy`
Defined in [`crates/carlo-bot/src/strategy/risk.rs`](../crates/carlo-bot/src/strategy/risk.rs):
- `compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool>` identifies affected maker categories. To apply a restriction to taking as well, override `evaluate_taker_policy` and set the corresponding `blocked_categories` bit. The [custom strategy example](../crates/carlo-bot/examples/custom_strategy.rs) uses both hooks for category 0.
- `evaluate_maker_prices(&mut self, world: &WorldState) -> Result<PricePlan>` — Maker prices, spreads, and `sides_mask`.
- `evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay` — `halt_all_taking`, `blocked_categories`, `extra_edge_bps`, `allow_risk_credit`, side overrides, and valuation overlays.
- `should_push_risk`, `needs_rpc_lending_for_risk`, `build_risk_input_sync` — Lane 2 (`pushRiskParams`) control (return `false` from `needs_rpc_lending_for_risk` for zero-RPC synchronous builds).
- `exposure_marks(...)` supplies category valuation inputs for both synchronous and asynchronous risk builds. The reference policy prefers live marks and uses stored auxiliary marks when available.
- `should_push_wrappers`, `build_wrapper_input` — Lane 4 (`pushWrapperParams`) control (proposal-keyed caching in `DefaultRiskPolicy`).

### `ExecutionPricer`
Defined in [`crates/carlo-bot/src/strategy/pricer.rs`](../crates/carlo-bot/src/strategy/pricer.rs):
- `price_maker(...) -> MakerExecutionPrice`, `price_maintenance(...) -> TxFeeQuote`, `price_taker(...) -> TakerFireDecision`.
- `price_taker_route(...)` prices the chosen route using its transaction gas limit. A direct send uses its own gas budget even when the first choice was a bundle or an auction.
- `taker_min_out(...)` returns the settlement floor by default. To recover a contingent FastLane bid, override `ExecutionPricer::taker_min_out` and add the bid in raw output units (`bid_wei / 1e18 × raw_per_mon`, rounded up) to the floor for that payment. The result applies to both the inner trade and the wrapper. Use `auction_options(...)` and `taker_bid_funded_by_contract(...)` to control auction execution and funding.

The default `taker_sender_tier` returns `SenderTier::Any`. The `HighBalance` and `Standard` tiers prefer the configured `senders.high_balance_senders` subset and its complement, respectively. Either can use the other tier when the preferred senders are unavailable. `Specific(address)` requires that sender.

### `SendScheduler`
Defined in [`crates/carlo-bot/src/strategy/scheduler.rs`](../crates/carlo-bot/src/strategy/scheduler.rs):
- `decide_maker(...) -> MakerScheduleDecision` supports release at `send_at: Option<Instant>`.
- `decide_taker(world, pair_label, expected_surplus_usd, window: RangeInclusive<u64>)` selects the target and expiry before pricing and ranking. The inclusive window runs from the later of `head + 1` and `anchor + 1` through `anchor + MOOSE_MAX_ANCHOR_LAG_BLOCKS`. The default scheduler clamps `head + max(1, lookahead_blocks)` to that window and sets expiry to the selected block.
- `next_wake_at(&self, world)`, `is_quiet_window(&self, world)` (defers background RPC maintenance), `is_fastlane_enabled(&self, world, target_block)`.
- Sync lifecycle hooks: `on_block`, `on_proposal_rejected`, `on_tx_broadcast` (pre-send `sent_at`), `on_tx_included`.

### `TakerPlanner`
Defined in [`crates/carlo-bot/src/strategy/planner.rs`](../crates/carlo-bot/src/strategy/planner.rs):
- `plan(&mut self, world, risk, pricer, scheduler, out: &mut ActionBuf)` — Synchronously sizes and emits `Action::ExecuteTaker` or `Action::ExecuteTakerBatch` directly from cached executable Moose depth plans (`world.moose_depths`) or custom venues.
- `on_depth_updated(&mut self, world, pair, risk, pricer, scheduler, out: &mut ActionBuf)` — O(1) per-pair hook triggered on `Event::MooseDepthUpdated`.
- Lifecycle hooks: `on_attempt_dispatched`, `on_dispatch_error`, `on_tx_confirmed`, `on_action_rejected`.

An embedded subscriber can consume explicit `taker.rate_subjects` without a trading pair when the taker and NATS valuations are enabled. In Rust, `TakerConfig::rate_subjects` is optional. Use `None` for the pair-dependent default, `Some(subjects)` for explicit subscriptions or `Some(vec![])` to disable them. `with_moose_depth_pairs` activates the same depth client validation as configured pairs.

The reference planner can submit the same pair again on any eligible event, including from another sender while a previous attempt is pending. It shares available balances and capacity across candidates in a single batch. Use the planner hooks for any desired retry or duplicate policy. Maker scheduling remains independent. A maker action can specify `fallback_for_bundle` to defer an identical price publication only when that taker tag secured a price sequence in the same action batch. Optional bundles carry a complete `UnbundledTakerQuote` for late fallback, including payment, sender tier, minimum, expiry and gas limit. Required price legs cannot be dropped.

`MooseTakerPlanner::with_gas_model(RouteGasModel)` sets per-hop estimates and padding. Enable `shared_depth` for routes that need a shared execution budget.

---

## 4. Option B: Implement `Strategy` Directly (Full Control)

For fully bespoke trading loops, implement [`Strategy`](../crates/carlo-bot/src/strategy/mod.rs) directly and pass it to `RuntimeBuilder::with_strategy_factory(...)` or `InProcessApp::from_plan(...)`:

```rust
pub trait Strategy: 'static {
    fn name(&self) -> &'static str;
    fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf);
    fn next_timer(&self, _world: &WorldState) -> Option<Instant> { None }
    fn is_quiet_window(&self, _world: &WorldState) -> bool { false }
    fn is_fastlane_enabled(&self, _world: &WorldState, _target_block: u64) -> Option<bool> { None }
    // Optional hooks: on_action_rejected, on_tx_broadcast, on_tx_included, on_proposal_rejected...
}
```

**Read from `&WorldState` (zero locks):**
- `world.chain` (`ProposalTree`), `world.pool()` (`Option<&Arc<DecodedPoolSnapshot>>`), `world.signal_bindings()` (pre-resolved `ValSlot`/`RateSlot` lookups), `world.signals` (`AuxSlot`, shorts, side controls), `world.senders` (including `preview_acquire_tiered` & `SenderTier::Specific`), `world.in_flight`, `world.publications`, `world.leader` (full `LeaderBlockInfo`), and `world.extensions` (`TypeMap`).

**Emit any [`Action`](../crates/carlo-bot/src/protocol.rs) variants in one pass:**
- `PushPrices`, `PushRisk`, `PushWrappers`, `SyncXStocks`
- `ExecuteTaker` / `ExecuteTakerBatch` (supports `taker_gas_limit`, EIP-2930 `access_list`, `send_at`, `bid_funded_by_contract`, `sender_tier`, FastLane flags, and `bundled_price_plan`)
- `RawTx` (routes arbitrary contract calls through Carlo's EOA pool, broadcaster, and receipt reconciliation)
- `SubmitExclusivePair { primary, fallback }` (two pre-signed same-nonce alternatives on one EOA; at most one broadcasts)
- `CancelDispatch(CancelSelector::ByDispatchId(id) | CancelSelector::ByClientTag(tag))`
- `CustomEffect(Box<dyn Any + Send>)` (offloads async work to an `EffectHandler`)

See [`crates/carlo-bot/examples/custom_strategy.rs`](../crates/carlo-bot/examples/custom_strategy.rs) for a compile-verified example of both Option A and Option B.

### `StandardStrategy` vs. Custom `Strategy` Event Visibility

`StandardStrategy` drives the built-in Maker + Moose Taker loop and ignores events it does not consume. Implement `Strategy` directly when your strategy needs early consensus, raw storage, leader-schedule, or custom events:

| Event / Hook | `StandardStrategy` | Custom `impl Strategy` |
| --- | --- | --- |
| `Event::Chain(Block)` / `ResnapshotLoaded` | Notifies `SendScheduler` & `RiskPolicy`, evaluates Taker + Maker | Full access |
| `Event::Chain(BlockStart / BlockQc / StorageUpdated)` | Ignored | Full access |
| `Event::LeaderScheduleUpdated` | Ignored (read via `world.leader`) | Full access |
| `Event::SignalsUpdated` / `SignalDelta` / `MooseDepthUpdated` / `TimerTick` | Evaluates Taker + Maker (`MooseDepthUpdated` runs O(1) `TakerPlanner::on_depth_updated`) | Full access |
| `Event::RiskPayloadReady` / `RiskBuildFailed` | Emits `PushRisk` / clears in-flight flag | Full access |
| `Event::XStockSchedulesSeeded` / `CapitalCycleDone` | Syncs xStock multipliers via `world.xstock_multipliers` / refreshes Lane 2 risk | Full access |
| `Event::Custom(_)` | Ignored | Full access |
| `on_tx_broadcast` / `on_tx_observed` / `on_tx_included` / `on_proposal_rejected` | Forwarded to `SendScheduler` | Full access |
| `on_taker_dispatched` / `on_taker_dispatch_error` / `on_taker_confirmed` | Forwarded to `TakerPlanner` | Full access |
| `on_action_rejected` | Default no-op (forwarded to `SendScheduler` when using lifecycle hooks) | Full access |

---

## 5. Programmatic Embedding and Monte Signal Plans (`carlo-inprocess`)

Embed Carlo directly inside your own Rust/Tokio application without CLI takeover. Both `run_doctor` and `run` consume `self`, so construct separate `InProcessApp` instances if you run a readiness check before launching:

```rust
use anyhow::Result;
use carlo_bot::{DefaultRiskPolicy, StandardStrategy};
use carlo_core::config::{BotConfig, ShadowMode};
use carlo_inprocess::{InProcessApp, MontePlan};
use monte_signals::SignalRegistry;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

// Skeleton showing programmatic plan validation, optional doctor check, and host-owned run().
// Supply either Monte NATS (leave NATS enabled) or push DirectMarketPacket in `with_feed_starter`.
async fn run_embedded(cfg: BotConfig, shutdown_rx: watch::Receiver<bool>) -> Result<()> {
    let plan = MontePlan::from_file(
        &cfg,
        Path::new("mon_valuation.json"),
        SignalRegistry::with_builtins(),
    )?
    .require_aux("micro", "mon_microprice", None)
    .require_aux("mid", "mon_midpoint", None)
    .validate()?;

    let app = InProcessApp::from_plan(plan, |c, _| {
        Ok(StandardStrategy::defaults(c).with_risk_policy(DefaultRiskPolicy::new()))
    })
    .with_feed_starter(|_cfg, _handles| {
        // Optional: spawn a direct feed thread pushing into `_handles.direct_packets`
        // (runs in both run_doctor() and run()).
        Ok(())
    })
    .with_batch_observer(Arc::new(|_world, _generation, _now_ns| {
        // Optional inline hook on Core's thread after each signal micro-batch commits.
    }));

    app.run(cfg, ShadowMode::Local, shutdown_rx).await
}

fn check_readiness(cfg: BotConfig) -> Result<bool> {
    let plan = MontePlan::from_file(
        &cfg,
        Path::new("mon_valuation.json"),
        SignalRegistry::with_builtins(),
    )?
    .require_aux("micro", "mon_microprice", None)
    .require_aux("mid", "mon_midpoint", None)
    .validate()?;

    let report = InProcessApp::standard_from_plan(plan)
        .run_doctor(cfg, Duration::from_secs(2))?;
    Ok(report.is_healthy())
}
```

Key `carlo-inprocess` capabilities:
- **`@root` auto-binding (single-token only):** Set `monte_valuation_key = "@root"` (`ROOT_VALUATION_SENTINEL`) in TOML to bind automatically to an exported artifact's `valuation_id`. `MontePlan::validate()` rejects configs where multiple tokens use `@root`. For multi-token graphs, bind each token explicitly via `MontePlan::bind_valuation("token_key", "signal_id")`, plus `bind_aux` / `require_aux` for auxiliary signals:
  ```rust
  let plan = MontePlan::from_file(&cfg, path, registry)?
      .bind_valuation("mon_fair_usd", "mon_expr")
      .bind_valuation("eth_fair_usd", "eth_expr")
      .require_aux("micro", "mon_microprice", None)
      .validate()?;
  ```
- **Validated namespace:** `MontePlan::validate()` enforces destination-key uniqueness across assets, rejects unused `bind_valuation` typos, and checks `BotConfig` compatibility when launched via `from_plan`.
- **NATS disabling caveat:** `InProcessApp` automatically sets `accept_nats_valuations = false` so external NATS valuations never overwrite inline signals, **but control subjects (`short.*` / `side_control.*`) stay subscribed** unless you also call `.with_disable_control_nats(true)`.
- **Feed validity vs. signal validity:** Monte tracks per-signal validity and upstream feed health (sequence gaps, silence limits, packet age) separately. `MonteSignalProcessor` gates every slot in `world.signals` on transitive feed validity (`engine().feed_is_valid(inst)`), so `world.signals` flips invalid whenever an upstream feed is stale or gapped — **caveat:** raw `engine().signal_snapshot_by_index(...)` (and `SignalObserver` snapshots) can still report `snap.is_valid == true` during a feed stale/gap hold, so callers inspecting the engine directly must also check `engine().feed_is_valid(inst)`.
- **Dedicated signal-thread ingestion:** For zero-hop direct feeds, push `DirectMarketPacket`s via `FeedHandles::direct_packets` (from `with_feed_starter`). Core coalesces up to `runtime.max_signal_coalesce` packets per flush and only sends `Event::Wake` when Core is sleeping.
- **Monte config parity (`RuntimeConfig`, `SignalRunnerConfig`, `StrategyConfig`, `ValuationSignal`):** `MontePlan` loads all four Monte JSON schemas, applies `feed_settings` (`max_book_depth_bps`, `seeding_mode`, `trades_lead_the_book`, `caps_book_depth`, `requires_book`) and `feed_overrides` (`channel`, `subject`, `seeding_mode`, `trades_lead_the_book`, `caps_book_depth`, `stale_age_seconds`, `max_feed_silence_seconds`), binds named `SignalRunnerConfig.outputs` automatically, infers feeds including `ExternalScalar` / raw `MarketDataUpdate` subscriptions via `SignalGraph::subscribed_instruments()`, and routes `onchain_blocks = "proposed"` only to on-chain venues.
- **Hot-path optimizations:** `MonteSignalProcessor` reuses notification buffers (`*_into`), pre-resolves `FeedIndex` dependency checks, enables Monte's terminal valuation formula batching (`configure_packet_valuations`) by default when no raw `SignalObserver` is attached (overridable via `.with_packet_valuation_batching(bool)`), defers decoding of periodic >32 KiB Binance recorder images until needed (`recorder_image_preview`), and exposes an opt-in `profiling` Cargo feature forwarding Monte's per-phase/per-signal counters.
- **Custom Rust `Signal` types & graph-scoped factories:** Register constructors (`SignalRegistry::register`) or graph-scoped factories (`SignalRegistry::register_factory`) before calling `MontePlan::from_json` (see [`crates/carlo-inprocess/examples/custom_signal.rs`](../crates/carlo-inprocess/examples/custom_signal.rs)), and feed self-resting quotes via `MonteSignalProcessor::set_own_resting_orders` for `exclude_own_orders` signals.
- **Shared Monte feed health, subject validation, NATS auth, and wire types:** `carlo-inprocess` delegates live feed-health guards (`feed_guard`) directly to `monte_engine::live_feed_health` and NATS subject derivation/validation directly to `monte_market_data::live_consume::subjects::resolve_subjects`; `carlo-bot` delegates NATS URL auth/redaction/TLS refusal directly to `monte_core::nats_auth` and decodes `monte_signal_runner` (`monte_core::signal_envelope::SignalEnvelope`) and `strategy.*.status` (`monte_core::strategy_telemetry`) using Monte's canonical wire types. For out-of-process deployments, pair `carlo-bot` directly with headless `monte_signal_runner` (using the same `SignalRunnerConfig` JSON as `carlo-inprocess`).
- **Clean multi-instance lifecycle:** Multiple `InProcessApp` instances can coexist under one Tokio runtime with independent shutdown watches; normal shutdown, closed watches, and aborted futures cleanly stop Core and reader threads.
- **Onchain snapshot schema version:** `carlo-core`'s built-in `getPoolData(0, 20)` decoder expects `PropAMM` `schemaVersion == 9`; contracts with a different layout require a matching decoder update.

---

## 6. Swapping Async I/O Adapters (`RuntimeBuilder`)

Attach adapters directly on `RuntimeBuilder` or via `InProcessApp::with_runtime_customizer`:

- **`TxTransport` & `TxJournalSink`:** Implement `send_raw_tx` (async relay/multi-RPC), `supports_sync` + `send_raw_tx_sync` (fully synchronous socket), or `supports_split_send` + `begin_send_raw_tx` (immediate write + async acknowledgment), returning a typed `TxSubmitOutcome` (`NotSent`, `Rejected`, `Accepted`, `AlreadyKnown`, or `DeliveryUnknown`) so ambiguous deliveries never release a sender nonce prematurely, with optional nonblocking capacity admission via `try_reserve_submit` before `exclusive_claim` and dispatch journaling. Attach `.with_transport(...)`, `.with_journal_sink(...)` (fires `on_tx_dispatched` right at transport entry, plus opt-in stage timings via `wants_timings` + `on_tx_result_with_timings`), and `.with_initial_in_flight(...)` for crash recovery.
- **`ChainFeed`:** Plug in an in-process Monad execution-events listener via `ChannelChainFeed` or custom `impl ChainFeed` (`.with_chain_feed(...)`). See [`CHAIN_FEED.md`](./CHAIN_FEED.md).
- **`PoolStateDecoder` & `without_prop_amm_bootstrap()`:** Override the default Wire-v9 `getPoolData(0, 20)` ABI decoder via `.with_pool_state_decoder(...)`, or call `.without_prop_amm_bootstrap()` to run non-`PropAMM` / custom-contract strategies on Carlo's fork-safe `ProposalTree`, `SenderPool`, and `TxBroadcaster` without calling `getPoolData`.
- **In-memory Venue Models (`carlo-venues` / `VenueStore`):** Attach a deterministic, Copy-on-Write, reorg-proof [`VenueStore`](../crates/carlo-venues/src/store.rs) via `.with_venue_store(...)` (zero overhead when omitted). See [`VENUES.md`](./VENUES.md) for the concrete model capability matrix, two-step runtime hydration, pre-allocation feed filtering, pair queries (`curves_for_pair_into`), and rollback/recovery semantics. Includes built-in models for constant-product V2 (Uniswap/Pancake/high-fee presets), concentrated liquidity (Uniswap V3, Pancake V3, singleton V4, and V4 ERC-4626 conversion hooks), Curve StableSwap and CryptoSwap (TwoCrypto/TriCrypto), Balancer V3 (Weighted, Stable, Gyro E-CLP, and ERC-4626 boosted buffers), WOOFi sPMM, Pendle V2 PT/SY (pre-expiry AMM + post-expiry redemption), Native LST one-way mints, NadFun V2 bonding curves, LFJ POE, Metric Legacy & V2, onchain CLOBs (Kuru V2, Hanji, Crystal, and generic order books), and `PropAMM`, plus a single `VenuePool` trait for custom venues. Supports both event/storage deltas and `eth_call` RPC polling (`UpdateMode`), exact quotes, 1st/2nd-order volume-rate derivatives (`r0`, `r1`, `r2` + Moose `MooseLaneDepth` conversion), configurable context-aware quote overrides (`QuoteOverrideRule` / `QuoteModifier`), per-pool event/rate/delta hooks (`HookConfig` / `world.venue_triggers()`), and lock-free concurrent readers (`VenueSnapshotReader`).
- **`CapitalManager`:** Replace or wrap `DefaultLendingCapitalManager` via `.with_capital_manager(...)`. Return `CapitalCycleOutcome { trigger_risk_republish: true, .. }` to notify `RiskPolicy`.
- **`TelemetrySink`, `EffectHandler`, & Startup Hooks:** `.with_telemetry(...)`, `.with_effect_handler(...)`, and additive `.with_on_started_ctx(|ctx| ...)` all receive Carlo's shared `RuntimeContext` (`event_tx`, gated `rpc`, gate-free `submit_rpc`, `prop_amm`, `updater_addrs`, `active_epoch`, `quiet_window`, `shutdown`, `rt_handle`).

---

## 7. Companion Solidity Blueprint: Custom `takerContract`

If you trade on a venue outside Moose, deploy your own dedicated Solidity taker contract and register it with `PropAMM.setTakerContract(myTaker)`.

> **Read [`TAKER_SECURITY.md`](./TAKER_SECURITY.md) first.** Any vulnerability in `takerContract` exposes 100% of your `PropAMM` inventory.

```solidity
// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {ERC20} from "solmate/tokens/ERC20.sol";
import {SafeTransferLib} from "solmate/utils/SafeTransferLib.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {IPropAMMTakerHost} from "./interfaces/IPropAMMTaker.sol";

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
        uint256 outBefore = ERC20(tokenOut).balanceOf(PROP_AMM);
        IPropAMMTakerHost(PROP_AMM).takerBorrowInventory(tokenIn, amountIn, address(this));

        ERC20(tokenIn).safeApprove(VENUE_ROUTER, 0);
        ERC20(tokenIn).safeApprove(VENUE_ROUTER, amountIn);
        (bool ok, bytes memory ret) = VENUE_ROUTER.call(routerCalldata);
        if (!ok) {
            assembly { revert(add(ret, 32), mload(ret)) }
        }
        ERC20(tokenIn).safeApprove(VENUE_ROUTER, 0);

        uint256 outHeld = ERC20(tokenOut).balanceOf(address(this));
        if (outHeld > 0) ERC20(tokenOut).safeTransfer(PROP_AMM, outHeld);
        uint256 inLeft = ERC20(tokenIn).balanceOf(address(this));
        if (inLeft > 0) ERC20(tokenIn).safeTransfer(PROP_AMM, inLeft);

        received = ERC20(tokenOut).balanceOf(PROP_AMM) - outBefore;
        require(received >= minAmountOut, "taker: min out");

        address[] memory touched = new address[](1);
        touched[0] = tokenOut;
        IPropAMMTakerHost(PROP_AMM).takerReconcileInventory(touched);
    }
}
```

Inside an active `executeTaker*` session, your contract can call `PropAMM.takerPricingContext(tokenIn, tokenOut)` to read live Page 0 marks, Kelly risk parameters, caps, wrappers, and xStock multipliers.

> **Security:** The minimal snippet above is illustrative only and enforces only a caller-supplied `minAmountOut`. Production taker contracts MUST derive their onchain minimum output floor from `PropAMM.takerPricingContext(tokenIn, tokenOut)` (as [`PropAMMMooseTaker.sol`](../contracts/src/PropAMMMooseTaker.sol) does) so a compromised updater key or stale calldata cannot drain inventory below the pool's risk-adjusted reservation price.

---

## 8. Deterministic Offline Testing & Validation Ladder

1. **Deterministic Replay (offline, zero network):**
   - Core events: [`ReplayRunner`](../crates/carlo-bot/src/replay.rs) (see [`core_tests.rs`](../crates/carlo-bot/src/core_tests.rs)).
   - Raw Monte packets + strategy: [`InProcessReplayRunner`](../crates/carlo-inprocess/src/replay.rs) (see [`custom_policy.rs`](../crates/carlo-inprocess/examples/custom_policy.rs)).
2. **Transport & Broadcaster Tests:** Use an in-memory recording `TxTransport` to verify signing, `send_at` timing, cancellation, and `active_epoch` aborts.
3. **Local Shadow → Onchain Shadow → Live:** Validate offline in `--shadow-mode local`, then in `--shadow-mode onchain` with `shadow-swap`, before ever considering live execution with tight caps.
