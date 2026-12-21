# Customizing Carlo: Complete Engineering Cookbook

This cookbook explains how to build bespoke Maker and Taker strategies, custom execution pricing, send schedulers, risk/wrapper policies, transaction relays, chain feeds, capital managers, and direct in-process signal pipelines on top of Carlo's **single-threaded deterministic Core** — **without forking the repository**.

> **Compile-verified reference code:** See [`crates/carlo-bot/examples/custom_strategy.rs`](../crates/carlo-bot/examples/custom_strategy.rs) and [`crates/carlo-inprocess/examples/custom_signal.rs`](../crates/carlo-inprocess/examples/custom_signal.rs), both compiled and tested in CI.

---

## Table of Contents

1. [End-to-End Execution Model & Guarantees](#1-end-to-end-execution-model--guarantees)
2. [Zero-Fork Project Setup (`carlo-bot` vs. `carlo-inprocess`)](#2-zero-fork-project-setup-carlo-bot-vs-carlo-inprocess)
3. [Option 1: Customizing `StandardStrategy` (4 Pure Sub-Traits)](#3-option-1-customizing-standardstrategy-4-pure-sub-traits)
   - [`RiskPolicy` (Unified Maker + Taker Risk, Halts & Wrappers)](#riskpolicy-unified-maker--taker-risk-halts--wrappers)
   - [`ExecutionPricer` (MEV Bids & PGA Fees)](#executionpricer-mev-bids--pga-fees)
   - [`SendScheduler` (Cadence, `send_at`, Timers & Quiet Windows)](#sendscheduler-cadence-send_at-timers--quiet-windows)
   - [`TakerPlanner` (Custom Taker Logic & Parallel Batches)](#takerplanner-custom-taker-logic--parallel-batches)
4. [Option 2: Implementing `Strategy` Directly (Full Power-User Control)](#4-option-2-implementing-strategy-directly-full-power-user-control)
5. [Companion Solidity Blueprint: Bespoke Onchain `takerContract`](#5-companion-solidity-blueprint-bespoke-onchain-takercontract)
6. [Swapping Async & I/O Edge Adapters (`RuntimeBuilder`)](#6-swapping-async--io-edge-adapters-runtimebuilder)
   - [`TxTransport` (Custom Relays & Multi-RPC Sprayers)](#txtransport-custom-relays--multi-rpc-sprayers)
   - [`ChainFeed` (In-Process Execution Events)](#chainfeed-in-process-execution-events)
   - [`CapitalManager` (CEX Hedgers & Rebalancers)](#capitalmanager-cex-hedgers--rebalancers)
   - [`TelemetrySink` & `EffectHandler`](#telemetrysink--effecthandler)
7. [Direct In-Process Market Data & Auxiliary Signals (`carlo-inprocess`)](#7-direct-in-process-market-data--auxiliary-signals-carlo-inprocess)
8. [Deterministic Offline Testing (`ReplayRunner`) & Safe Rollout Ladder](#8-deterministic-offline-testing-replayrunner--safe-rollout-ladder)

---

## 1. End-to-End Execution Model & Guarantees

Every external input (block starts/ends, QCs, storage deltas, incremental Page 0 logs, `ProposalRejected`, `BlockFinalized`, `TxIncluded`, market-data packets, `TxBroadcast`, background quotes/resnapshots, timers, custom events) arrives over a **lock-free two-lane priority queue** (high-priority chain/reorg/tx-lifecycle events always drain ahead of normal bursts) into Core's single OS thread:

```rust
// Inside EngineCore::step(event, now, now_unix_ns) -> Vec<Command>:
// 1. Mutate single-owner WorldState atomically (ProposalTree, SignalState, SenderPool, InFlightTracker).
// 2. Call strategy.on_event(&self.world, &event, &mut self.actions_buf)  [&mut self, ZERO locks, ZERO .await].
// 3. Validate every emitted Action against fail-closed safety gates (shadow mode, chain sync, epoch,
//    atomic sequence & EOA allocation) and translate into concrete Command values.
// 4. Schedule periodic background maintenance (deferred automatically when strategy.is_quiet_window(&world)).
```

### Structural Guarantees Built Into `EngineCore`

- **Coherent multi-signal & chain state:** Because Core owns both `WorldState.signals` and `WorldState.chain` on one thread (and `carlo-inprocess` runs Monte's `SignalGraph` inline on that same thread), strategies never observe torn cross-signal updates or half-applied block state.
- **No stale-plan reorg races:** `Strategy::on_event` is purely synchronous; any off-loop async result (`Event::ResnapshotLoaded`, `Event::MooseQuoteReady`, `Event::RiskPayloadReady`) carries its originating `epoch` and is discarded synchronously if `world.chain.chain_epoch()` advanced.
- **No early-receipt races:** Core registers `(sender, nonce)` in `WorldState.in_flight` *before* dispatching to `TxBroadcaster`. If an ultra-fast `ChainEvent::TxIncluded` arrives before `Event::TxBroadcast`, Core reconciles it immediately by `(sender, nonce)` and ignores the late broadcast registration cleanly.
- **O(1) proposal rollback with EOA nonce restoration:** `ProposalTree` snapshots CoW `Arc` overlays of `{ DecodedPoolSnapshot, SenderProposalOverlay, highest_applied_price_seq }` per proposal. Rejecting an active proposal or switching to a sibling branch restores pool state, publication sequence tracking, and reverted EOA nonces in O(1) without waiting for RPC.
- **Fail-closed safety gates:** `ShadowMode::Local` never emits `Command::SubmitTx` / `SubmitBatch`; `ShadowMode::Onchain` halts immediately (`fatal_error`) if `PropAMM.shadowMode() == false`; `ChainEvent::ResyncRequired` and uncached block gaps set `is_chain_ready() == false`, suspending trading until a fence-matched `ResnapshotLoaded` arrives.

---

## 2. Zero-Fork Project Setup (`carlo-bot` vs. `carlo-inprocess`)

```toml
[package]
name = "my-carlo-bot"
version = "0.1.0"
edition = "2024"

[dependencies]
anyhow = "1"
tokio = { version = "1", features = ["full"] }
carlo-core = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
carlo-bot = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
# Include carlo-inprocess + monte crates when running Monte's SignalGraph inline on Core's thread:
carlo-inprocess = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
monte-signals = { git = "https://github.com/FastLane-Labs/monte.git", branch = "main" }
```

- Use **`carlo_bot::runtime::RuntimeBuilder`** when running with NATS valuations or injecting your own valuations via `Event::SignalDelta`.
- Use **`carlo_inprocess::InProcessApp`** (recommended) when running Monte's `MarketDataEngine` + `SignalGraph` inline on Core's pinned OS thread.

---

## 3. Option 1: Customizing `StandardStrategy` (4 Pure Sub-Traits)

Start with `StandardStrategy::defaults(&cfg)` and swap **only** the sub-trait(s) you want:

```rust
let strategy = StandardStrategy::defaults(&cfg)
    .with_risk_policy(my_risk_policy)
    .with_pricer(my_pricer)
    .with_scheduler(my_scheduler)
    .with_taker_planner(my_taker_planner);
```

All four sub-traits take `&mut self` (no internal `Mutex`/`RwLock` required) and `&WorldState`.

### `RiskPolicy` (Unified Maker + Taker Risk, Halts & Wrappers)

Defined in [`crates/carlo-bot/src/strategy/risk.rs`](../crates/carlo-bot/src/strategy/risk.rs):

- `compute_compromised_categories(&mut self, world: &WorldState) -> Vec<bool>`: Authoritative category-halt mask automatically honored by **both** Maker `evaluate_maker_prices` (closes sides to `0`) and Taker planning.
- `evaluate_maker_prices(&mut self, world: &WorldState) -> Result<PricePlan>`: Computes Maker Lane 1 prices, spreads, and `sides_mask`.
- `evaluate_taker_policy(&mut self, world: &WorldState) -> TakerPolicyOverlay`: Dynamic `halt_all_taking`, `blocked_categories`, `extra_edge_bps`, per-token side overrides, and valuation overlays.
- `should_push_risk(&mut self, world: &WorldState, periodic_due: bool) -> RiskPushDecision`: Controls Lane 2 (`pushRiskParams`) triggers (including post-capital refreshes).
- `needs_rpc_lending_for_risk(&self, world: &WorldState) -> bool` + `build_risk_input_sync(&mut self, world: &WorldState, risk_sequence: u32) -> Result<RiskParamsInput>`: Return `false` if you track lending exposures via execution events for zero-RPC synchronous Lane 2 builds.
- `should_push_wrappers(&mut self, world: &WorldState) -> Result<bool>` + `build_wrapper_input(...)`: Controls Lane 4 (`pushWrapperParams`); `DefaultRiskPolicy` caches clean state keyed by `(proposal_key, registry_generation, wrapper_sequence)` so sibling proposals always re-evaluate cleanly.

### `ExecutionPricer` (MEV Bids & PGA Fees)

Defined in [`crates/carlo-bot/src/strategy/pricer.rs`](../crates/carlo-bot/src/strategy/pricer.rs):

- `price_maker(&mut self, world, route, target_block, valid_until_block, gas_limit, fastlane_available) -> MakerExecutionPrice`
- `price_maintenance(&mut self, world, kind, gas_limit) -> TxFeeQuote`
- `price_taker(&mut self, world, pair_label, target_block, inputs) -> TakerFireDecision`

> **Monad gas rule:** Monad bills `gas_limit`, **not** `gas_used`. Always price gas cost using the exact outer `gas_limit` and respect `max_effective_tip_cap` so replacement bumps never exceed an opportunistic trade's economic surplus.

### `SendScheduler` (Cadence, `send_at`, Timers & Quiet Windows)

Defined in [`crates/carlo-bot/src/strategy/scheduler.rs`](../crates/carlo-bot/src/strategy/scheduler.rs):

- `decide_maker(&mut self, world, plan, baseline) -> MakerScheduleDecision` (supports optional `send_at: Option<Instant>` pre-sign + precision spin release)
- `decide_taker(&mut self, world, pair_label, expected_surplus_usd, net_surplus_usd, in_cooldown, is_backed_off) -> TakerScheduleDecision`
- `next_wake_at(&self, world) -> Option<Instant>`: Event-driven Core wakeup deadline (zero polling overhead)
- `is_quiet_window(&self, world) -> bool`: Defers non-critical background RPC maintenance during latency-critical windows
- `is_fastlane_enabled(&self, world, target_block) -> Option<bool>`: Optional custom leader/auction override
- Lifecycle hooks: `on_block`, `on_proposal_rejected`, `on_tx_broadcast` (with true pre-send `sent_at`), and `on_tx_included`

### `TakerPlanner` (Custom Taker Logic & Parallel Batches)

Defined in [`crates/carlo-bot/src/strategy/planner.rs`](../crates/carlo-bot/src/strategy/planner.rs):

- `plan(&mut self, world, risk, pricer, scheduler, maker_plan, out: &mut ActionBuf) -> bool`: Return `true` if a price-bundled Taker action suppressed a duplicate standalone Maker `pushPrices` in the same pass. Emit `Action::ExecuteTaker`, `Action::ExecuteTakerBatch`, or async `Action::RequestMooseQuote`.
- `on_moose_quote(&mut self, world, resp, risk, pricer, scheduler, maker_plan, out: &mut ActionBuf)`
- Lifecycle hooks: `on_dispatched`, `on_dispatch_error`, `on_confirmed`.

---

## 4. Option 2: Implementing `Strategy` Directly (Full Power-User Control)

For fully custom trading systems, implement the single `&mut self` [`Strategy`](../crates/carlo-bot/src/strategy/mod.rs) trait directly:

```rust
pub trait Strategy: 'static {
    fn name(&self) -> &'static str;
    fn on_event(&mut self, world: &WorldState, event: &Event, out: &mut ActionBuf);
    fn next_timer(&self, _world: &WorldState) -> Option<Instant> { None }
    fn is_quiet_window(&self, _world: &WorldState) -> bool { false }
    fn is_fastlane_enabled(&self, _world: &WorldState, _target_block: u64) -> Option<bool> { None }
    // Plus optional sync lifecycle hooks: on_tx_broadcast, on_tx_included, on_proposal_rejected, ...
}
```

Inside `on_event`, you have direct zero-lock read access to:
- `world.chain` (`ProposalTree`: active head, `chain_epoch()`, ancestor lookup, `is_synced()`)
- `world.pool()` (`&Arc<DecodedPoolSnapshot>`)
- `world.signals` (`SignalState`: O(1) `ValSlot`/`AuxSlot`/`RateSlot`, `generation()`, shorts, side controls)
- `world.senders` (`Option<SenderPool>`: balances, nonces, tiers, read-only `preview_acquire_tiered`, `SenderTier::Specific(addr)`, configurable `proportional_replacement_tip`)
- `world.in_flight` (`InFlightTracker`), `world.publications` (`PublicationTracker`), `world.leader` (`FastLaneSchedule`: full `LeaderBlockInfo` including `round`, `epoch`, `leader_id`, `leader_secp_pubkey`, `leader_coinbase`, `fastlane_enabled`, and monotonic `generation()`)
- `world.extensions` (`Extensions` TypeMap for custom state maintained by your `InlineEventProcessor` or setup hook)

And you can emit any combination of [`Action`](../crates/carlo-bot/src/protocol.rs) variants in one pass (with caller `client_tag` echoed on broadcast/failure events and synchronous `Strategy::on_action_rejected(client_tag, ActionRejectReason)` feedback):
- `Action::PushPrices(MakerPriceAction)` / `Action::PushRisk(RiskAction)` / `Action::PushWrappers(WrapperAction)` / `Action::SyncXStocks { .. }`
- `Action::ExecuteTaker(Box<TakerAction>)` / `Action::ExecuteTakerBatch(Vec<TakerAction>)` (supports `taker_gas_limit`, EIP-2930 `access_list`, `send_at`, `bid_funded_by_contract`, `sender_tier`, custom FastLane `execute_on_loss`/`pay_bid_on_fail` flags, and atomic `bundled_price_plan`)
- `Action::RawTx(RawTxAction)` (route arbitrary contract calls through Carlo's `SenderPool`, work-stealing `TxBroadcaster`, `TxTransport`, and receipt reconciliation!)
- `Action::SubmitExclusivePair { primary, fallback }` (pre-sign two same-nonce alternatives on ONE shared EOA gated by an atomic mutual-exclusion claim so at most one broadcasts)
- `Action::CancelDispatch(CancelSelector::ByDispatchId(id) | CancelSelector::ByClientTag(tag))` (cancel a `send_at`-held dispatch unambiguously without bumping the global chain epoch)
- `Action::CustomEffect(Box<dyn Any + Send>)` (offload custom async I/O to an `EffectHandler`)

---

## 5. Companion Solidity Blueprint: Bespoke Onchain `takerContract`

If you replace `MooseTakerPlanner` with a venue that does not use `PropAMMMooseTaker.sol`, deploy your own dedicated Solidity contract and register it via `PropAMM.setTakerContract(myTaker)`.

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

        uint256 outAfter = ERC20(tokenOut).balanceOf(PROP_AMM);
        received = outAfter - outBefore;
        require(received >= minAmountOut, "taker: min out");

        address[] memory touched = new address[](1);
        touched[0] = tokenOut;
        IPropAMMTakerHost(PROP_AMM).takerReconcileInventory(touched);
    }
}
```

`PropAMM.takerPricingContext(tokenIn, tokenOut)` is callable inside an active `executeTaker*` session to read live Page 0 marks, Kelly risk parameters, caps, wrappers, and xStock multipliers, and all 6 `onlyTaker` hooks enforce `nonReentrantTakerHook`.

---

## 6. Swapping Async & I/O Edge Adapters (`RuntimeBuilder`)

All async edges plug cleanly into [`RuntimeBuilder`](../crates/carlo-bot/src/runtime/mod.rs) (or via `InProcessApp::with_runtime_customizer`):

### `TxTransport` & `TxJournalSink` (Custom Relays, Sync Sockets & Journals)

Carlo's work-stealing `TxBroadcaster` handles `SenderPool` nonces, parallel EIP-1559 signing with thread-local RLP scratch buffers, optional per-worker CPU pinning (`broadcast_pin_cpus`), precision `send_at` spin-waiting with per-tx cancel & `active_epoch` abort, and true pre-send `sent_at` / post-return `returned_at` timestamps automatically. Implement `send_raw_tx` for non-blocking async relays (spawned off the OS signer thread onto Tokio so workers never stall on HTTP RTT), or override `supports_sync` + `send_raw_tx_sync` for synchronous raw TCP/IPC socket transports:

```rust
pub trait TxTransport: Send + Sync + 'static {
    fn name(&self) -> &'static str;
    fn send_raw_tx<'a>(&'a self, env: &'a SignedTxEnvelope) -> BoxFuture<'a, Result<()>>;
    fn supports_sync(&self, _env: &SignedTxEnvelope) -> bool { false }
    fn send_raw_tx_sync(&self, _env: &SignedTxEnvelope) -> Result<()> { ... }
}
```

Register with `.with_transport(Arc::new(my_transport))`, optionally attach a non-blocking `.with_journal_sink(Arc::new(my_journal))` (`on_tx_dispatched` fires right at transport entry before awaiting or executing the transport call, including on the very first synchronous dispatch), and restore any pending startup transactions via `.with_initial_in_flight(restored_txs)` (validated via `EngineCore::restore_in_flight`, preserving sender reservations across delayed initial account snapshots, historical replacement fee floors, and pending Maker lane sequences).

### `ChainFeed` (In-Process Execution Events)

Wrap any Rust listener with `ChannelChainFeed` or implement `ChainFeed` directly (optionally overriding `spawn_direct` for zero-hop delivery straight into Core's high-priority lane) and attach via `.with_chain_feed(Box::new(feed))`. See **[`CHAIN_FEED.md`](./CHAIN_FEED.md)** for capability flags, `ProposalTree` lineage, and NATS JSON schemas.

### `CapitalManager` (CEX Hedgers & Rebalancers)

Implement [`CapitalManager`](../crates/carlo-bot/src/runtime/workers.rs) (`.with_capital_manager(Arc::new(my_mgr))`) to replace or compose with `DefaultLendingCapitalManager` (Neverland/Euler). Return `CapitalCycleOutcome { trigger_risk_republish: true, .. }` to notify `RiskPolicy` after capital moves.

### `TelemetrySink`, `EffectHandler` & `RuntimeContext`

- `.with_telemetry(Arc::new(my_sink))`: Replace or tee `PrometheusTelemetry` (`&self`, must stay non-blocking).
- `.with_effect_handler(Arc::new(my_handler))`: Receives Carlo's shared [`RuntimeContext`] (`event_tx`, concurrency/quiet-window-gated `rpc` with `call_batch`, dedicated gate-free `submit_rpc`, `prop_amm`, `updater_addrs`, `active_epoch`, `quiet_window`, `shutdown`, `rt_handle`) in `init(...)`, handles `Action::CustomEffect` off the hot thread, and pushes results back via `EventSender`.
- `.with_on_started_ctx(|ctx| { ... })`: Additive startup hook receiving the same [`RuntimeContext`] (also exposed as `handles.runtime` in `carlo-inprocess`). Multiple hooks execute in registration order before Core enters its live loop; the first error cleanly aborts startup.

---

## 7. Direct In-Process Market Data, Validated Signal Bindings & Programmatic Hosting (`carlo-inprocess`)

`InProcessApp` runs Monte's `MarketDataEngine` + `SignalGraph` inline on Core's OS thread and supports both CLI and programmatic embedding inside an existing Rust/Tokio service:

1. **Validated `MontePlan` with `@root` auto-binding & stable aliases:** Load `RuntimeConfig`, `StrategyConfig`, or Python `save_signal()` `ValuationSignal` JSON via `MontePlan::from_json` / `MontePlan::from_file`. Setting a token's `monte_valuation_key = "@root"` (`ROOT_VALUATION_SENTINEL`) binds automatically to the exported `valuation_id` root (so changing a Python expression never requires copying generated IDs), while `.bind_aux(alias, id)` and `.require_aux(alias, id, max_age)` expose stable O(1) `AuxSlot` aliases (`world.signals.aux_slot("imbalance")`) and enforce required-input readiness in `DoctorReport` / `--doctor`.
2. **Programmatic async launch (no CLI takeover):** Construct `InProcessApp::from_plan(plan, strategy_factory)` and call `.run(cfg, shadow_mode, shutdown_rx).await` inside your own Tokio runtime (multiple independent instances can coexist under one runtime with separate `shutdown` watches), or call `.run_doctor(cfg, listen_dur)` to inspect structured `DoctorReport` feed/signal readiness (`Ready`, `NeverUpdated`, `Invalid`, `Stale`, plus `unhealthy_feeds`).
3. **Custom Rust Monte `Signal` types:** Register custom `Signal` constructors on `SignalRegistry` before calling `MontePlan::from_json` / `InProcessApp::with_strategy`.
4. **Zero-allocation direct packet ring & micro-batch coalescing (zero NATS hop):** Register one or more additive `.with_feed_starter(|cfg, handles| { ... })` hooks and optionally `.with_disable_nats_market_data(true)`. CEX WebSocket threads push `DirectMarketPacket` into `handles.direct_packets` (zero `Box<dyn Any>`, coalesced up to `runtime.max_signal_coalesce` per flush) and access `handles.runtime` in live mode.
5. **Inline `&mut WorldState` observers & pre-resolved hot-path slots:** `.with_signal_observer(...)` and `.with_batch_observer(...)` fire inline on Core's OS thread; `WorldState::signal_bindings()` pre-resolves configured `ValSlot` / `RateSlot` handles once at startup (`store_id`-guarded) for ~6 ns zero-allocation lookups in Maker pricing, `RiskPolicy`, and `MooseTakerPlanner`.

See the complete Python Monte + Rust custom policy walkthrough in [`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md) and [`crates/carlo-inprocess/examples/custom_policy.rs`](../crates/carlo-inprocess/examples/custom_policy.rs).

---

## 8. Deterministic Offline Testing (`ReplayRunner` & `InProcessReplayRunner`) & Safe Rollout Ladder

1. **Stage 1 — Deterministic unit & packet-level replay tests (milliseconds, zero Tokio, zero network):**
   - Core event replay: wrap `EngineCore::new(world, my_strategy)` in [`ReplayRunner`](../crates/carlo-bot/src/replay.rs) to replay `(Instant, u64, Event)` streams (see [`crates/carlo-bot/src/core_tests.rs`](../crates/carlo-bot/src/core_tests.rs)).
   - Packet-level Monte + Carlo replay: construct [`InProcessReplayRunner`](../crates/carlo-inprocess/src/replay.rs) from `BotConfig` + `ValidatedMontePlan` + your `Strategy` to stream raw `MarketDataPacket`s and `ChainEvent`s through the exact inline `MonteSignalProcessor` and `EngineCore` with injected clocks (`run_streaming` / `run_collect`).
2. **Stage 2 — Broadcaster & transport tests:** Test custom `TxTransport` + parallel `TxBroadcaster` signing, `send_at` release, and `bump_epoch` abort using an in-memory recording transport.
3. **Stage 3 — Dual Shadow Modes (`--shadow-mode local` → `--shadow-mode onchain`):** Validate live Monte signals, simulated Maker/Taker economics, and live onchain `shadowSimulateSwap` probes while real swaps remain blocked onchain.
4. **Stage 4 — Live Rollout (`--shadow-mode off`):** Start with tight onchain `TOKEN_CAP` / `CATEGORY_CAP` and `[runtime]` tuning (`pin_cpu`, `busy_poll`, `broadcast_workers`) while monitoring Prometheus `/metrics`.
