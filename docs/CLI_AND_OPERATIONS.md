# CLI Reference & Operations Runbook

[← Back to README](../README.md) · [All Docs](./README.md) · [How It Works](./HOW_IT_WORKS.md)

This reference covers Carlo's CLI commands, local diagnostics, configuration validation, and *(for advanced operators reviewing pre-release deployment workflows)* pool setup, day-2 maintenance, and emergency stops.

> **Pre-release notice:** Carlo is currently unaudited. Do not deploy or risk real funds on mainnet. Start with offline config validation, tests, and local replay first.

---

## 1. CLI Quick Reference & Local Diagnostics

### Two Binaries, One Engine

| Binary | When to Use It |
| --- | --- |
| **`carlo-inprocess`** *(Recommended)* | Runs Monte's `MarketDataEngine` + `SignalGraph` **inline** on Carlo's core thread. Accepts Monte `runtime.json`, `signal_runner.json`, `strategy.json`, or `valuation.json` (including `feed_settings` and `feed_overrides`). |
| **`carlo-bot`** | Subscribes to valuations published over NATS by an external Monte daemon (`strategy.*.status`, `monte_signal_runner` `signal.<group>.<name>`, or `prop_amm.*`), and hosts all operator subcommands below. |

### `carlo-bot` Subcommands

| Command | Purpose | Signing Keys? | Live RPC? |
| --- | --- | --- | --- |
| `check-config` | Validates TOML/JSON bounds, PSD covariance, reports ignored unknown keys to stderr (`--strict` fails on ignored keys), and prints auto-scaled gas limits | No | No |
| `plan-setup` | Prints copy-paste cold-admin `cast send` commands (`--offline` works without RPC) | Public addrs only | Optional |
| `init-keys` | Generates hot `.env` keys (`chmod 0600`) and prints only public addresses | Writes `.env` | No |
| `doctor` | Checks RPC, Factory validity, Page 0 parity, `.env` updater balances, FastLane, Moose `/v1/config`, and **externally published** Monte NATS subjects | Public addrs only | Yes |
| `inspect` | Dumps atomic `getPoolData(0, 20)`: tokens, prices, balances, caps, wrappers, covariance, roles, beacon status, pair matrix | Optional | Yes |
| `shadow-swap` | Calls `PropAMM.shadowSimulateSwap` via `eth_call` (works in shadow or live mode) | No | Yes |
| `plan-upgrade` | Compares your `PropAMMBeacon` against `PropAMMFactory.getLatestImpl()` and prints forward-only upgrade commands | No | Yes |
| `run` | Runs the NATS-fed Maker + Taker daemon (`--shadow-mode local\|onchain\|off`) | Local: No; Onchain/Live: Yes | Local: Optional; Onchain/Live: Yes |

### Choosing the Right `doctor` Command

The two binaries run **different** readiness checks:

| Command | What It Verifies |
| --- | --- |
| **`carlo-inprocess --config ... --doctor --listen-secs 5`** | Verifies your **inline** Monte `SignalGraph`, raw `md.*` feeds (or direct feeds), `@root` / configured token valuations, taker rates, and required auxiliary signals. Use this whenever you run `carlo-inprocess`. |
| **`carlo-bot doctor --config ... --listen-secs 5`** | Verifies Monad RPC, `PropAMMFactory`, onchain Page 0 parity, `.env` updater balances, FastLane API, Moose `/v1/config`, and **externally published** Monte NATS subjects (`signal.<group>.*` from `monte_signal_runner`, `strategy.*.status`, or `prop_amm.valuation.*`). Do **not** expect external valuations here if you only run `carlo-inprocess`. |

### Migrating an existing configuration

Run `check-config --strict` after removing `cadence.eval_interval_ms`, `senders.rpc_poll_interval_ms`, `taker.cooldown_ms` and the six `runtime` keys matching `{price,lane,taker}_backoff_{base,max}_ms`.

- Both side grants and restrictions persist until changed or cleared. Set `runtime.expire_side_permissions = true` to require fresh permissions. Set `runtime.taker_side_controls = true` separately to apply controls to Taker as well as Maker.
- Omitted taker settings now give zero volume haircut, a 1× gas cost hurdle, no notional band and zero surplus shares for auction bids and PGA tips. A zero `pga_tip_pct` leaves the configured priority fee in effect, subject to the total spending cap. The quickstart explicitly selects a trade band, volume buffer, gas hurdle and spending caps. To recover a bid through the output floor, override [`ExecutionPricer::taker_min_out`](./CUSTOM_MODULES_GUIDE.md#executionpricer).
- Required price refreshes still bundle. Set `taker.bundle_fresh_prices = true` to bundle optional refreshes. Both Moose fee fields must be known to price a route. A zero fee is valid when explicitly reported.
- Zero base fee headroom blocks apply no multiplier. `taker.execution_gas_headroom_pct` pads the Moose engine estimate. The 12.5M shared-route estimate requires `RouteGasModel.shared_depth`. `gas.auto_gas_headroom_pct` pads modeled or estimated transaction gas for Maker and maintenance operations. Both accept zero.
- `senders.replacement_bump_pct` defaults to 15. At zero, the sender pool still raises the previous fee cap and priority tip by at least one wei on replacement. The refill worker can reuse both values unchanged. `senders.proportional_replacement_tip` controls whether the desired tip scales with a raised replacement fee cap. See [sender selection and scheduling](./CUSTOM_MODULES_GUIDE.md#executionpricer).
- Rust hosts should handle the `Result` from `RpcPollingChainFeed::new`. `spawn_process_shutdown_signals()` returns `(shutdown, prepare, force_cancel)`. Pass the third receiver to `RuntimeBuilder::with_shutdown_cancellation` so the initial stop can finish Maker confirmation. A repeated stop explicitly cancels the wait.
- A zero encoded taker spread inherits `defaultExtraSpreadUnits`. The planner uses the observed value at bootstrap and resnapshot and applies policy events when provided by the feed. If unavailable, the local estimate omits the unknown spread. The contract still applies it on settlement. `doctor` reports the effective spread and the MON fee valuation source.
- An explicit `taker.mon_valuation_key` selects that source exclusively. With no explicit key, the planner uses the live WMON valuation.
- `senders.refill.enabled` and `runtime.confirm_maker_disable_on_startup` default to false. Managed shutdown confirmation defaults to true. Omitting a lending debt target leaves it unmanaged during routine rebalancing. Set a zero target to request repayment.
- Local shadow mode uses a simulated head and synthetic balances of about $100,000 per token. It seeds prices from `fixed_price_usd` or a $1 placeholder. Local probe outputs are estimates. Onchain shadow probes call the deployed contract.

### Offline Validation & Local Sandbox Commands

```sh
# Validate the starter or blank-slate config offline (zero RPC, zero keys).
# Add `--strict` (recommended in CI) to fail with a nonzero exit code if any unknown keys are ignored.
cargo run -p carlo-bot -- check-config --strict --config config/quickstart.toml --allow-template
cargo run -p carlo-bot -- check-config --strict --config config/prop_amm.example.toml --allow-template

# Preview offline admin setup commands for a template config
cargo run -p carlo-bot -- plan-setup --config config/quickstart.toml --offline --allow-template

# Local shadow sandbox with sibling ../monte Docker market-data feeds (zero keys, zero onchain txs)
cd ../monte && docker compose -f docker/docker-compose.yml up -d
cd ../carlo
# Option A (Recommended — zero-hop inline signals):
cargo run --release -p carlo-inprocess -- --config config/quickstart.toml --doctor --listen-secs 5
cargo run --release -p carlo-inprocess -- --config config/quickstart.toml --shadow-mode local

# Option B (Out-of-process headless signals via `monte_signal_runner` + `carlo-bot`;
# `--allow-unauthenticated-nats` is ONLY for the zero-credential local Docker sandbox):
# (in ../monte) cargo run --release --bin monte_signal_runner -- --config ../carlo/config/monte_signals.example.json --allow-unauthenticated-nats
# (in ../carlo) cargo run --release -p carlo-bot -- run --config config/quickstart.toml --shadow-mode local
```

### Runtime Flags (`carlo-inprocess` & `carlo-bot run`)

```sh
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --monte-strategy path/to/runtime.json \
  --channel default \
  --max-feed-silence-secs 10 \
  --pin-cpu 2 \
  --busy-poll
```

- **Auto-detected Monte JSON formats:** `runtime.json` (`RuntimeConfig`), `signal_runner.json` (`SignalRunnerConfig`), `strategy.json` (`StrategyConfig`), and `valuation.json` (`monte.fitting.save_signal()`).
- **`--pin-cpu <CORE>` / `--busy-poll`:** Pins Core's single OS thread on Linux (`sched_setaffinity`) and enables spin-polling (also configurable under `[runtime]` in TOML).
- **Opt-in venue RPC batching (`[chain].venue_rpc_batch_size`):** Defaults to `1` (direct individual `eth_call`s). Set to a positive integer `> 1` to pack multi-call venue pool refreshes into JSON-RPC 2.0 batches pinned to the same EIP-1898 `blockHash` (`0` is rejected at config validation). Restore `venue_rpc_batch_size = 1` at any time to disable batching immediately if an RPC provider rejects JSON-RPC batches.
- **Embedder wrapper configs with unknown-key diagnostics:** Downstream binaries that wrap `BotConfig` alongside custom top-level sections should avoid `#[serde(flatten)]` (which buffers through Serde's `FlatMapDeserializer` and blinds `serde_ignored`). Instead, parse to `toml::Table` or `serde_json::Map`, remove your custom section(s), and pass the remaining table/map directly to `BotConfig::from_toml_table_with_diagnostics` or `BotConfig::from_json_value_with_diagnostics`.

### Three Progressive Modes (`--shadow-mode`)

| Mode | Keys Needed? | What Runs Onchain? |
| --- | --- | --- |
| **`local`** | No | Nothing — simulates Maker pushes, quotes, and Moose taker fills locally. |
| **`onchain`** | Hot updaters | Real price/risk/wrapper pushes to a deployed `PropAMM` with `shadowMode == true` (all real external swaps and taker trades revert onchain). |
| **`off`** *(default)* | Hot updaters | Full live Maker quoting and optional Moose Taker execution (requires cold `admin` to call `setShadowMode(false)`). |

---

## 2. Advanced Reference — Pool Deployment & Onboarding

> **Unaudited warning:** Do not execute these commands with mainnet funds until the contracts and bot have been audited.

The example configs use the [`PropAMMFactory` proxy on Monad mainnet](../README.md#monad-mainnet-factory) (chain ID `143`). Standard Foundry is sufficient for the pool and optional taker deployments below.

### Step 1 — Generate Least-Privilege Hot Keys

Keep your cold `admin` / beacon-owner key offline (hardware wallet or multisig). From the repository root:

```sh
cargo run --release -p carlo-bot -- init-keys --updaters 3
```

Creates `.env` (`chmod 0600`) with `PROP_AMM_UPDATER_KEYS` and `PROP_AMM_GAS_REFILLER_KEY` (add `--with-lending` for Neverland/Euler) and prints only public addresses.

### Step 2 — Configure & Deploy Your Pool (+ Optional Moose Taker)

```sh
cp config/quickstart.toml config/my_pool.toml
# Set monte.monte_strategy_json in config/my_pool.toml to your Monte configuration.
export FACTORY_ADDRESS=0x988B2AEd8E321cD04Bb34585F9edc05B054429c4
```

Set `MONAD_RPC_URL` to a Monad mainnet endpoint and `ADMIN_ADDRESS` to your pool's cold admin address. If you use a different factory, update both `FACTORY_ADDRESS` and `contract.factory_address`. Choose one deployment method below.

**Option A · Deploy a pool with Cast**

```sh
cast send "$FACTORY_ADDRESS" \
  "deployPropAMM(address,string)" "$ADMIN_ADDRESS" "My PropAMM" \
  --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"
```

**Option B · Deploy a pool and a dedicated `PropAMMMooseTaker` with Forge**

```sh
(
  cd contracts
  PROP_AMM_NAME="My PropAMM" PROP_AMM_ADMIN="$ADMIN_ADDRESS" DEPLOY_MOOSE_TAKER=true \
    forge script script/DeployPropAMM.s.sol \
    --rpc-url "$MONAD_RPC_URL" --private-key "$DEPLOYER_PRIVATE_KEY" --broadcast
)
```

Copy the `propAMM` address from the factory's `PropAMMDeployed` event into `contract.prop_amm_address` in `config/my_pool.toml`. Leave `contract.factory_address` set to the factory proxy.

> **Before attaching `takerContract`:** Read **[`TAKER_SECURITY.md`](./TAKER_SECURITY.md)**. Only attach a dedicated `PropAMMMooseTaker` (or your own audited taker contract) that you exclusively control.

### Step 3 — Generate & Run Cold-Admin Setup Commands

From the repository root, run `plan-setup` (pass `--taker-address 0xYOUR_MOOSE_TAKER` if you deployed `PropAMMMooseTaker` in Step 2; omitting it leaves `setTakerContract` commented as a placeholder):

```sh
cargo run --release -p carlo-bot -- plan-setup \
  --config config/my_pool.toml \
  --price WMON=0.05 \
  --enable-token USDC --enable-token WMON \
  --enable-pair USDC/WMON \
  --token-cap-usd 100000 \
  --category-cap-usd 100000 \
  --taker-address 0xYOUR_MOOSE_TAKER
```
Registration leaves trading permissions unchanged. Repeat `--enable-token` for each token and `--enable-pair IN/OUT` for each direction you want. The example enables only USDC to WMON. Missing reference prices skip the dependent setup steps. The planner rounds token and category limits down to raw units.

Run the printed commands from your offline/hardware admin shell, fund each updater EOA with MON (e.g., 50 MON), and deposit initial token inventory via `PropAMM.depositToken(token, amount)`.

### Step 4 — Verify & Run Onchain Shadow Mode

```sh
# 1. Verify chain/contract parity, updater balances, FastLane & Moose /v1/config
cargo run --release -p carlo-bot -- doctor --config config/my_pool.toml --listen-secs 5

# 2. Verify inline Monte signal graph & feeds (when running carlo-inprocess)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml --doctor --listen-secs 5

# 3. Start Onchain Shadow Mode (refuses to run unless PropAMM.shadowMode() == true onchain)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml --shadow-mode onchain
```

Simulate live Maker swaps and inspect full Page 0 state anytime:

```sh
cargo run --release -p carlo-bot -- shadow-swap \
  --config config/my_pool.toml --token-in USDC --token-out WMON --amount 1000

cargo run --release -p carlo-bot -- inspect --config config/my_pool.toml
```

### Step 5 — Transition Out of Shadow Mode

```sh
# 1. Disable shadow mode with your cold admin key
cast send "$PROP_AMM" "setShadowMode(bool)" false \
  --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"

# 2. Run with --shadow-mode off (default)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml
```

---

## 3. Day-2 Operational Runbooks

### Funding & Withdrawing Inventory

- **Depositing:** Prefer `PropAMM.depositToken(token, amount)` so Page 0 accounted inventory updates atomically and emits `MakerInventoryUpdated`.
- **Direct ERC-20 transfers:** If you sent tokens directly with `transfer(...)`, immediately call `PropAMM.syncInventory([token, ...])` (`admin` or `updater`) so shared-category Kelly risk and `CATEGORY_CAP` see the new balance.
- **Withdrawing:** Use `PropAMM.withdrawToken(token, amount)` for ERC-20s or `PropAMM.withdrawEth(amount)` for native MON (`onlyAdmin`; `withdrawEth` enforces `nativeBidReserveFloor`, leaving at least the configured floor in the contract).

### Adding a New Token (Zero Downtime)

1. Add the token, category, caps, and Monte valuation key to `config/my_pool.toml` and run `check-config`.
2. Run `plan-setup --config config/my_pool.toml --price NEWTOK=<USD>`.
3. Call `addNewToken(...)` (or `addNewTokenWithRebasing(...)` for xStocks) and `setInventoryCaps(...)` with your cold `admin` key. New tokens start disabled so existing pairs keep quoting uninterrupted.
4. Restart the bot; on seeing the incremented `registryGeneration`, it automatically recalibrates gas limits, pushes updated risk/wrapper lanes, and publishes fresh valuations.
5. Call `depositToken(newToken, amount)`, then enable the token and pairs (`setTokenEnabled`, `setPairEnabled`).

### Retiring a Token

1. Disable pairs and the token (`setPairEnabled(..., false)`, `setTokenEnabled(token, false)`).
2. If the token has active Neverland/Euler debt, pause borrows (`setEulerVaultBorrowPaused(vault, true)`) and repay debt to `0`.
3. Pause (`setPaused(true)`), withdraw residual balance (`withdrawToken`), call `retireToken(token)`, and unpause (`setPaused(false)`).
4. Remove the token from `config/my_pool.toml` and restart the bot.

### EOA Refills & Crash Recovery

- `gasRefiller` tops up approved updaters in one atomic `PropAMM.refillUpdaters(...)` call (waterfall: `gasRefiller` spare MON → `PropAMM` excess MON above `nativeBidReserveFloor` → exact WMON unwrap).
- **Balance cap:** `maxUpdaterRefillBalance` defaults to `250 MON`. Raise it onchain (`setMaxUpdaterRefillBalance`) before setting `senders.refill.target_mon` above `250`.
- **Idempotency file (`.runtime/refill_state.json`):** Persisted before broadcast so restarts fee-bump instead of double-paying. **Never delete this file while a refill tx is pending.**

### Voluntary Beacon Upgrades

```sh
cargo run --release -p carlo-bot -- plan-upgrade --config config/my_pool.toml
```

`plan-upgrade` refuses to suggest downgrades (which permanently taint `isValidPropAMM`).

### Dynamic Side Controls Over NATS (Reduce-Only Guard)

Set `monte.side_control_subjects = ["prop_amm.sides.*"]` to let an external risk monitor close bids or asks dynamically (works in both `carlo-bot` and `carlo-inprocess`):

```json
{
  "sides": {
    "WETH_FAIR_USD": { "bid": false, "ask": true },
    "WMON_FAIR_USD": null
  },
  "valid": true,
  "timestamp_ns": 1734520000000000000
}
```

- `bid: false` stops buying the token; `ask: false` stops selling it; `null` clears the override.
- Side controls normally apply to maker quotes. Set `runtime.taker_side_controls = true` to apply them to taking.
- Invalid controls close both sides for the affected token. The last valid grants and restrictions both persist until changed or cleared by default. Set `runtime.expire_side_permissions = true` to close both sides after `risk.stale_valuation_ms`.
- Without a source timestamp, freshness uses time since arrival. With a timestamp, the source must also be within the age budget and no more than `runtime.source_future_skew_ms` ahead of the local clock.
- `runtime.feed_gap_hold_ms = 0` gives the in-process feed guard a one-nanosecond hold.

### Confirmed Maker Shutdown (Preventing Stale Quotes During Stops & Restarts)

Managed maker sessions confirm shutdown by default (`runtime.confirm_maker_disable_on_shutdown = true`). Set `runtime.confirm_maker_disable_on_startup = true` to clear unconfirmed quotes from an earlier run. Startup recovery defaults to off. An initial stop during recovery lets confirmation finish and exits before starting the strategy. A repeated stop cancels confirmation and returns an error.

1. **Halt & Fence:** On `SIGTERM` / `SIGINT` (or `SIGUSR1` prepare), `EngineCore` irreversibly rejects new trading/publication actions (`ActionRejectReason::ShuttingDown`), cancels pending `send_at` tokens, bumps `TxBroadcaster`'s epoch, and freezes the highest issued Lane-1 `price_sequence`.
2. **Disable Past Issued Sequence:** Using configured updater keys (never requiring the cold `admin` key and never clearing an existing admin `paused` bit), `MakerShutdownController` submits direct EIP-1559 `pushPrices(enabled=false, sides=0)` transactions advancing `CONTROL.sequence` at or beyond every sequence issued by this process—permanently invalidating any older in-flight `pushPrices` or `executeTakerWithPrices` transactions.
3. **Confirm onchain state.** Both `latest` and `finalized` must show the maker disabled at or past the requested sequence and height. A zero timeout permits waiting through transient errors. A terminal error or a second stop signal ends the wait with an error. In that case, verify the pool independently before assuming quotes have stopped.

**Two-phase operator shutdown workflow:**

```sh
# 1. Irreversibly disable quoting and confirm finalization while leaving the process alive:
kill -USR1 <bot_pid>

# 2. Independently verify both `finalized` and `latest` confirm `enabled=false` (exits non-zero otherwise):
cargo run --release -p carlo-bot -- check-maker-off --config config/my_pool.toml

# 3. Terminate the runtime (re-confirms onchain disable before tearing down):
kill -TERM <bot_pid>

# Standalone CLI disable (e.g. after an unclean crash before restarting):
cargo run --release -p carlo-bot -- disable-maker --config config/my_pool.toml
```

Always stop Carlo **before** stopping local Monad RPC or execution-events services so the finalized disable confirmation can complete onchain.

---

## 4. Monitoring & Recommended Alerts

`PrometheusTelemetry` serves `http://127.0.0.1:9108/metrics` and `/healthz` by default (metric list in [`MODULES.md`](./MODULES.md#built-in-prometheus-metrics-metrics)).

| Alert | Prometheus Condition | Likely Cause |
| --- | --- | --- |
| **Chain feed on RPC backup** | `prop_amm_chain_fallback_rpc == 1` for `> 30s` | Execution-events sidecar disconnected or silent |
| **Updater EOA low MON** | `prop_amm_sender_balance_mon < trigger_mon * 0.5` | `gasRefiller` empty, pool WMON/MON low, or `maxUpdaterRefillBalance` too low |
| **Maker lane failures** | `rate(prop_amm_maker_tx_outcomes_total{outcome="failed"}[1m]) > 0` | Missing updater approval, expired block window, or tight gas headroom |
| **Taker revert spike** | `rate(prop_amm_taker_outcomes_total{outcome="reverted"}[5m]) > ...` | `taker_volume_buffer` too aggressive or fast external market movement |
| **Pool paused / shadow** | `prop_amm_paused == 1` or `prop_amm_shadow_mode_onchain == 1` | Emergency stop or unfinished shadow → live switch |
| **Capital cycle errors** | `increase(prop_amm_capital_cycles_total{outcome="error"}[5m]) > 0` | Lending RPC failure, low idle collateral, or hedger API error |

---

## 5. Emergency Incident Playbook

All emergency stops execute directly from your **cold `admin` key** (no bot server access needed):

| Situation | Admin Command | Effect |
| --- | --- | --- |
| **Halt everything immediately** | `cast send "$PROP_AMM" "setPaused(bool)" true` | Reverts all swaps, quotes, taker hooks, and updates; keeps inspection and admin withdrawals open |
| **Block swaps while keeping prices updating** | `cast send "$PROP_AMM" "setShadowMode(bool)" true` | Blocks real swaps, taker calls, and new borrows; keeps `pushPrices`, `shadowSimulateSwap`, and debt repays / collateral top-ups working |
| **Revoke `takerContract`** | `cast send "$PROP_AMM" "setTakerContract(address)" 0x0000000000000000000000000000000000000000` | Immediately disables all taker hooks and `executeTaker*` |
| **Revoke one updater EOA** | `cast send "$PROP_AMM" "setUpdater(address,bool)" 0xBAD_EOA false` | Strips price, risk, and taker-trigger permissions (or batch: `setUpdaters(address[],bool[]) "[0xA,0xB]" "[false,false]"`) |
| **Revoke `gasRefiller` or `lendingManager`** | `cast send "$PROP_AMM" "setGasRefiller(address)" 0x0...0` / `setLendingManager(0x0...0)` | Disables delegated refills or lending maintenance |
| **Cancel accidental 2-step ownership transfer** | `PropAMM.cancelAdminTransfer()` / `PropAMMBeacon.transferOwnership(address(0))` / `PropAMMFactory.cancelOwnershipTransfer()` | Aborts pending transfer before acceptance |
| **Unwind lending debt while paused/shadow** | `neverlandRepayMany`, `eulerRepay`, collateral supply/withdraw (`lendingManager` or `admin`) | Protects health factor and unwinds positions even while trading is halted |
