# Customizing Carlo: Engineering Cookbook

This cookbook shows how to plug your own signals, risk rules, pricing, scheduling, taker venues, transaction relays, chain feeds, or custom Solidity taker contracts into Carlo — **without forking the repo**.

> **Start small:** If this is your first customization, run [`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md) (`cargo run -p carlo-inprocess --example custom_policy`) before diving into the full trait catalog below.

---

## Which Hook Should I Customize?

| Goal | What to Implement | Where to Attach |
| --- | --- | --- |
| Custom pricing formula / extra signals | Monte Python `save_signal()` or Rust `Signal` | `MontePlan` + `InProcessApp` |
| Custom quote halts, spreads, or risk rules | `RiskPolicy` | `StandardStrategy::defaults(&cfg).with_risk_policy(...)` |
| Custom MEV bids or priority fees | `ExecutionPricer` | `.with_pricer(...)` |
| Custom Maker cadence, `send_at`, or timers | `SendScheduler` | `.with_scheduler(...)` |
| Custom Taker sizing or non-Moose venues | `TakerPlanner` (+ optional Solidity `takerContract`) | `.with_taker_planner(...)` |
| Full bespoke HFT / multi-leg trading loop | `Strategy` (1 synchronous trait) | `RuntimeBuilder::with_strategy(...)` or `InProcessApp::from_plan(...)` |
| Custom relay, socket, or multi-RPC broadcast | `TxTransport` (+ optional `TxJournalSink`) | `RuntimeBuilder::with_transport(...)` |
| Custom execution-events feed | `ChainFeed` / `ChannelChainFeed` | `RuntimeBuilder::with_chain_feed(...)` |
| Custom CEX hedger / lending manager | `CapitalManager` | `RuntimeBuilder::with_capital_manager(...)` |
| Custom metrics or off-thread async work | `TelemetrySink` / `EffectHandler` | `RuntimeBuilder::with_telemetry(...)` / `.with_effect_handler(...)` |

---

## 1. Zero-Fork Cargo Setup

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
# Add carlo-inprocess + monte-signals when running Monte inline on Core's thread:
carlo-inprocess = { git = "https://github.com/FastLane-Labs/carlo.git", branch = "main" }
monte-signals = { git = "https://github.com/FastLane-Labs/monte.git", branch = "main" }
```

---

## 2. Core Guarantees You Get Automatically

Every `Event` enters Core's single OS thread over a lock-free two-lane priority queue (reorgs/receipts ahead of normal bursts):

1. **Consistent single-owner `WorldState`:** Signals, `ProposalTree`, `SenderPool`, and `InFlightTracker` live on one thread with zero locks and zero torn reads.
2. **Stale-plan protection:** Off-loop async results (`ResnapshotLoaded`, `MooseQuoteReady`, `RiskPayloadReady`) carry their `epoch` and are dropped synchronously if the chain head changed.
3. **Race-free receipts & rollbacks:** `(sender, nonce)` is registered before broadcast; active-branch rejections roll back pool state, publication tracking, and reverted nonces in O(1) from `ProposalTree`.
4. **Fail-closed safety:** `ShadowMode::Local` never submits txs; `ShadowMode::Onchain` halts if `PropAMM.shadowMode()` turns off; uncached gaps suspend trading until resnapshotted.

---

## 3. Option A — Swap Pieces of `StandardStrategy`

Start with Carlo's battle-tested defaults and replace only the piece(s) you want:

```rust
let strategy = StandardStrategy::defaults(&cfg)
    .with_risk_policy(my_risk_policy)
    .with_pricer(my_pricer)
    .with_scheduler(my_scheduler)
    .with_taker_planner(my_taker_planner);
```

All four sub-traits take `&mut self` (no `Mutex` needed) and `&WorldState`:

### `RiskPolicy` ([`strategy/risk.rs`](../crates/carlo-bot/src/strategy/risk.rs))
- `compute_compromised_categories(&mut self, world) -> Vec<bool>` — Authoritative category-halt mask honored by **both** Maker quotes (closes sides to `0`) and Taker planning.
- `evaluate_maker_prices(&mut self, world) -> Result<PricePlan>` — Maker prices, spreads, and `sides_mask`.
- `evaluate_taker_policy(&mut self, world) -> TakerPolicyOverlay` — `halt_all_taking`, `blocked_categories`, `extra_edge_bps`, side overrides, and valuation overlays.
- `should_push_risk`, `needs_rpc_lending_for_risk`, `build_risk_input_sync` — Lane 2 (`pushRiskParams`) control (return `false` from `needs_rpc_lending_for_risk` for zero-RPC synchronous builds).
- `should_push_wrappers`, `build_wrapper_input` — Lane 4 (`pushWrapperParams`) control (proposal-keyed caching in `DefaultRiskPolicy`).

### `ExecutionPricer` ([`strategy/pricer.rs`](../crates/carlo-bot/src/strategy/pricer.rs))
- `price_maker(...) -> MakerExecutionPrice`, `price_maintenance(...) -> TxFeeQuote`, `price_taker(...) -> TakerFireDecision`.
- **Monad gas rule:** Monad charges `gas_limit`, **not** `gas_used`. Always price gas against exact `gas_limit` and respect `max_effective_tip_cap`.

### `SendScheduler` ([`strategy/scheduler.rs`](../crates/carlo-bot/src/strategy/scheduler.rs))
- `decide_maker(...) -> MakerScheduleDecision` (supports `send_at: Option<Instant>` precision release), `decide_taker(...) -> TakerScheduleDecision`.
- `next_wake_at(&self, world)`, `is_quiet_window(&self, world)` (defers background RPC maintenance), `is_fastlane_enabled(&self, world, target_block)`.
- Sync lifecycle callbacks: `on_block`, `on_proposal_rejected`, `on_tx_broadcast` (true pre-send `sent_at`), `on_tx_included`.

### `TakerPlanner` ([`strategy/planner.rs`](../crates/carlo-bot/src/strategy/planner.rs))
- `plan(&mut self, world, risk, pricer, scheduler, maker_plan, out) -> bool` — Emit `Action::ExecuteTaker`, `Action::ExecuteTakerBatch`, or `Action::RequestMooseQuote`. Return `true` when a price-bundled taker tx suppresses a standalone Maker push.
- `on_moose_quote(...)` and dispatch/confirm lifecycle hooks.

---

## 4. Option B — Implement `Strategy` Directly (Full Control)

For fully custom trading systems, implement [`Strategy`](../crates/carlo-bot/src/strategy/mod.rs) directly:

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
- `world.chain` (`ProposalTree`), `world.pool()` (`&Arc<DecodedPoolSnapshot>`), `world.signal_bindings()` (pre-resolved ~6 ns `ValSlot`/`RateSlot` lookups), `world.signals` (`AuxSlot`, shorts, side controls), `world.senders` (including `preview_acquire_tiered` & `SenderTier::Specific`), `world.in_flight`, `world.publications`, `world.leader` (full `LeaderBlockInfo`), and `world.extensions` (`TypeMap`).

**Emit any [`Action`](../crates/carlo-bot/src/protocol.rs) variants in one pass:**
- `PushPrices`, `PushRisk`, `PushWrappers`, `SyncXStocks`
- `ExecuteTaker` / `ExecuteTakerBatch` (supports `taker_gas_limit`, EIP-2930 `access_list`, `send_at`, `bid_funded_by_contract`, `sender_tier`, FastLane flags, and `bundled_price_plan`)
- `RawTx` (routes arbitrary contract calls through Carlo's EOA pool, broadcaster, and receipt reconciliation)
- `SubmitExclusivePair { primary, fallback }` (two pre-signed same-nonce alternatives on one EOA; at most one broadcasts)
- `CancelDispatch(CancelSelector::ByDispatchId(id) | CancelSelector::ByClientTag(tag))`
- `CustomEffect(Box<dyn Any + Send>)` (offloads async work to an `EffectHandler`)

See [`crates/carlo-bot/examples/custom_strategy.rs`](../crates/carlo-bot/examples/custom_strategy.rs) for a compile-verified example of both Option A and Option B.

---

## 5. Programmatic Embedding & Monte Signal Plans (`carlo-inprocess`)

Embed Carlo directly inside your own Rust/Tokio application without CLI takeover:

```rust
let plan = MontePlan::from_file(&cfg, Path::new("mon_valuation.json"), registry)?
    .require_aux("micro", micro_signal_id, None)
    .require_aux("mid", mid_signal_id, None)
    .validate()?;

let app = InProcessApp::from_plan(plan, |c, _| {
    Ok(StandardStrategy::defaults(c).with_risk_policy(MyRiskPolicy::new()))
})
.with_disable_nats_market_data(true) // optional: direct feeds only
.with_feed_starter(|cfg, handles| {
    // Push DirectMarketPacket straight into Core's zero-alloc ring (`handles.direct_packets`)
    // Runs in BOTH run_doctor() and live run()!
    Ok(())
})
.with_batch_observer(Arc::new(|world, gen, now_ns| {
    // Optional inline hook on Core's thread after each signal micro-batch commits
}));

// Check readiness programmatically (feeds + @root valuations + required aux signals):
// let report = app.run_doctor(cfg.clone(), Duration::from_secs(2))?;

// Run inside your own Tokio runtime with host-owned shutdown watch:
app.run(cfg, ShadowMode::Local, shutdown_rx).await?;
```

Key `carlo-inprocess` capabilities:
- **`@root` auto-binding:** Set `monte_valuation_key = "@root"` (`ROOT_VALUATION_SENTINEL`) in TOML to bind automatically to an exported artifact's `valuation_id`.
- **Validated namespace:** `MontePlan::validate()` checks destination-key uniqueness across assets, rejects unused `bind_valuation` typos, and validates `BotConfig` compatibility when launched via `from_plan`.
- **Custom Rust `Signal` types:** Register constructors on `SignalRegistry` before calling `MontePlan::from_json` (see [`crates/carlo-inprocess/examples/custom_signal.rs`](../crates/carlo-inprocess/examples/custom_signal.rs)).
- **Clean multi-instance lifecycle:** Multiple `InProcessApp` instances can run under one Tokio runtime with independent shutdown watches; normal shutdown, closed watches, and aborted futures cleanly stop Core and reader threads.

---

## 6. Swapping Async I/O Adapters (`RuntimeBuilder`)

Attach adapters directly on `RuntimeBuilder` or via `InProcessApp::with_runtime_customizer`:

- **`TxTransport` & `TxJournalSink`:** Implement `send_raw_tx` (async relay/multi-RPC) or `supports_sync` + `send_raw_tx_sync` (raw TCP/IPC socket). Attach `.with_transport(...)`, `.with_journal_sink(...)` (fires `on_tx_dispatched` right at transport entry), and `.with_initial_in_flight(...)` for crash recovery.
- **`ChainFeed`:** Plug in an in-process Monad execution-events listener via `ChannelChainFeed` or custom `impl ChainFeed` (`.with_chain_feed(...)`). See [`CHAIN_FEED.md`](./CHAIN_FEED.md).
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

---

## 8. Deterministic Offline Testing & Safe Rollout

1. **Deterministic Replay (ms, zero network):**
   - Core events: [`ReplayRunner`](../crates/carlo-bot/src/replay.rs) (see [`core_tests.rs`](../crates/carlo-bot/src/core_tests.rs)).
   - Raw Monte packets + strategy: [`InProcessReplayRunner`](../crates/carlo-inprocess/src/replay.rs) (see [`custom_policy.rs`](../crates/carlo-inprocess/examples/custom_policy.rs)).
2. **Transport & Broadcaster Tests:** Use an in-memory recording `TxTransport` to verify signing, `send_at` timing, cancellation, and `active_epoch` aborts.
3. **Local Shadow → Onchain Shadow → Live:** Validate in `--shadow-mode local`, then `--shadow-mode onchain` with `shadow-swap`, before flipping `setShadowMode(false)` with tight initial caps.
