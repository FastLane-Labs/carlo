# CLI Reference & Operations Runbook

This guide covers everything you need to go from a local sandbox to a live `PropAMM` pool on Monad, operate it day to day, monitor it, and handle emergencies.

> New to how Carlo, Monte, and Moose work? Read [`HOW_IT_WORKS.md`](./HOW_IT_WORKS.md) first.

---

## 1. Step-by-Step Mainnet Onboarding (Existing Factory)

Assuming `PropAMMFactory` is already deployed on Monad, you can deploy and launch your own self-custodied pool with standard `cast` / `forge` (you do **not** need `foundryup-monad` unless deploying the factory itself).

### Step 1 — Generate Least-Privilege Hot Keys

Keep your cold `admin` / beacon-owner key offline (hardware wallet or multisig). Generate only hot operational keys for the bot server:

```sh
cargo run --release -p carlo-bot -- init-keys --updaters 3
```

This creates `.env` (`chmod 0600`) with `PROP_AMM_UPDATER_KEYS` and `PROP_AMM_GAS_REFILLER_KEY` (add `--with-lending` if using Neverland/Euler) and prints **only** their public addresses.

### Step 2 — Configure & Deploy Your Pool (+ Optional Moose Taker)

```sh
cp config/quickstart.toml config/my_pool.toml
# Edit config/my_pool.toml: set contract.factory_address and monte.monte_strategy_json.
```

Deploy your self-owned `PropAMM`:

```sh
# Option A: Pure cast send (no Solidity compilation needed)
cast send "$FACTORY_ADDRESS" \
  "deployPropAMM(address)" "$ADMIN_ADDRESS" \
  --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"

# Option B: Foundry script deploying PropAMM + dedicated PropAMMMooseTaker together
cd contracts
FACTORY_ADDRESS=0x... PROP_AMM_ADMIN=0xYOUR_ADMIN DEPLOY_MOOSE_TAKER=true \
  forge script script/DeployPropAMM.s.sol \
  --rpc-url "$MONAD_RPC_URL" --private-key "$DEPLOYER_PRIVATE_KEY" --broadcast
```

Paste the emitted `propAMM` address into `contract.prop_amm_address` in `config/my_pool.toml`.

### Step 3 — Generate & Run Cold-Admin Setup Commands

`plan-setup` diffs `config/my_pool.toml` and `.env` public addresses against chain state and prints exact `cast send` commands (encoded prices, PSD covariance, pair spreads, `setShadowMode(true)`, caps, updaters, `gasRefiller`, `takerContract`, and token/pair enablement):

```sh
cargo run --release -p carlo-bot -- plan-setup \
  --config config/my_pool.toml \
  --price WMON=0.05 --token-cap-usd 100000 --category-cap-usd 100000
```

Run the printed commands from your offline/hardware admin shell, fund each updater EOA with MON (e.g., 50 MON), and deposit initial token inventory via `PropAMM.depositToken(token, amount)`.

### Step 4 — Pre-Flight Check & Onchain Shadow Mode

```sh
# 1. Verify RPC, Factory validity, Page 0 parity, updater balances, FastLane, Moose & Monte feeds
cargo run --release -p carlo-bot -- doctor --config config/my_pool.toml --listen-secs 5

# 2. Run Onchain Shadow Mode (real price/risk/wrapper txs; ALL real swaps & taker trades blocked onchain!)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml --shadow-mode onchain
```

> **Fail-closed gate:** `--shadow-mode onchain` refuses to start (and exits immediately if flipped) unless `PropAMM.shadowMode() == true` onchain.

Test live quotes against your updated onchain prices anytime with zero gas:

```sh
cargo run --release -p carlo-bot -- shadow-swap \
  --config config/my_pool.toml --token-in USDC --token-out WMON --amount 1000

cargo run --release -p carlo-bot -- inspect --config config/my_pool.toml
```

### Step 5 — Go Live

Once update cadence, gas costs, `shadow-swap` quotes, and simulated Moose taker fills look right:

```sh
# 1. Unlock live trading from your cold admin key
cast send "$PROP_AMM" "setShadowMode(bool)" false \
  --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"

# 2. Launch live (--shadow-mode off is the default)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml
# (or NATS-only mode: cargo run --release -p carlo-bot -- run --config config/my_pool.toml)
```

---

## 2. CLI Quick Reference

### `carlo-bot` Subcommands

| Command | Purpose | Signing Keys? | Live RPC? |
| --- | --- | --- | --- |
| `init-keys` | Generates hot `.env` keys (`chmod 0600`) and prints only public addresses | Writes `.env` | No |
| `check-config` | Validates TOML bounds, PSD covariance, and prints auto-scaled gas limits | No | No |
| `plan-setup` | Prints copy-paste cold-admin `cast send` commands to match config (`--offline` supported) | Public addrs only | Optional |
| `doctor` | Checks RPC, Factory validity, Page 0 parity, updater balances, FastLane, Moose `/v1/config`, and Monte NATS feeds | Public addrs only | Yes |
| `inspect` | Dumps atomic `getPoolData(0, 20)`: tokens, prices, balances, caps, wrappers, covariance, roles, beacon status, pair matrix | Optional | Yes |
| `shadow-swap` | Calls `PropAMM.shadowSimulateSwap` via `eth_call` (works in shadow or live mode) | No | Yes |
| `plan-upgrade` | Checks your `PropAMMBeacon` against `PropAMMFactory.getLatestImpl()` and prints voluntary forward-only upgrade commands | No | Yes |
| `run` | Runs the live or shadow bot connected to Monte NATS | Local: No; Onchain/Live: Yes | Local: Optional; Onchain/Live: Yes |

### `carlo-inprocess` & Runtime Flags

```sh
# Check Monte feeds + required valuations & auxiliary signals
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml --doctor --listen-secs 5

# Run live with optional JSON override, channel, silence timeout, CPU pinning & busy-polling
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --monte-strategy path/to/runtime.json \
  --channel default \
  --max-feed-silence-secs 10 \
  --pin-cpu 2 \
  --busy-poll
```

- **Auto-detected Monte JSON formats:** `runtime.json` (`RuntimeConfig`), `strategy.json` (`StrategyConfig`), and `valuation.json` (`monte.fitting.save_signal()`).
- **`--pin-cpu <CORE>` / `--busy-poll`:** Pins Core's single OS thread on Linux (`sched_setaffinity`) and enables spin-polling for lowest wakeup latency (also available on `carlo-bot run` and under `[runtime]` in TOML).

---

## 3. Day-2 Operational Runbooks

### Funding & Withdrawing Inventory

- **Depositing:** Always prefer `PropAMM.depositToken(token, amount)` — it updates Page 0 accounted inventory atomically and emits `MakerInventoryUpdated`.
- **Direct ERC-20 transfers:** If you sent tokens directly with `transfer(...)`, immediately call `PropAMM.syncInventory([token, ...])` (`admin` or `updater`) so shared-category Kelly risk and `CATEGORY_CAP` see the new balance.
- **Withdrawing:** Use `PropAMM.withdrawToken(token, amount)` or `PropAMM.withdrawNative(amount)` (`onlyAdmin`).

### Adding a New Token (Zero Downtime)

1. Add the token, category, caps, and Monte valuation key to `config/my_pool.toml` and run `check-config`.
2. Run `plan-setup --config config/my_pool.toml --price NEWTOK=<USD>`.
3. Call `addNewToken(...)` (or `addNewTokenWithRebasing(...)` for xStocks) and `setInventoryCaps(...)` with your cold `admin` key. New tokens start disabled, so existing pairs keep quoting uninterrupted.
4. Restart the bot. On seeing the incremented `registryGeneration`, it automatically recalibrates gas limits, pushes updated risk/wrapper lanes, and publishes fresh valuations.
5. Call `depositToken(newToken, amount)`, then enable the token and pairs (`setTokenEnabled`, `setPairEnabled`).

### Retiring a Token

1. Disable pairs and the token (`setPairEnabled(..., false)`, `setTokenEnabled(token, false)`).
2. If the token has active Neverland/Euler debt, pause borrows (`setEulerVaultBorrowPaused(vault, true)`) and repay debt to `0`.
3. Pause (`setPaused(true)`), withdraw residual balance (`withdrawToken`), call `retireToken(token)`, and unpause (`setPaused(false)`).
4. Remove the token from `config/my_pool.toml` and restart the bot.

### EOA Refills & Crash Recovery

- `gasRefiller` tops up approved updaters in one atomic `PropAMM.refillUpdaters(...)` call (waterfall: `gasRefiller` spare MON → `PropAMM` excess MON above `nativeBidReserveFloor` → exact WMON unwrap).
- **Balance cap:** `maxUpdaterRefillBalance` defaults to `250 MON`. Raise it onchain (`setMaxUpdaterRefillBalance`) before setting `senders.refill.target_mon` above `250`.
- **Idempotency file (`.runtime/refill_state.json`):** Persisted before broadcast so restarts fee-bump instead of double-paying. **Never delete this file while a refill tx is still pending.**

### Voluntary Beacon Upgrades

Check anytime whether `PropAMMFactory` has a newer official implementation:

```sh
cargo run --release -p carlo-bot -- plan-upgrade --config config/my_pool.toml
```

`plan-upgrade` refuses to recommend downgrades (which permanently taint `isValidPropAMM`).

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
- Both Maker and `MooseTakerPlanner` honor side controls.
- **Fail-closed:** `valid: false` or age `> risk.stale_valuation_ms` shuts **both** sides off until refreshed.

---

## 4. Monitoring & Recommended Alerts

`PrometheusTelemetry` serves `http://127.0.0.1:9108/metrics` and `/healthz` by default (full metric list in [`MODULES.md`](./MODULES.md#built-in-prometheus-metrics-metrics)).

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

All emergency stops run directly from your **cold `admin` key** (no bot server access required):

| Situation | Admin Command | Effect |
| --- | --- | --- |
| **Halt everything immediately** | `cast send "$PROP_AMM" "setPaused(bool)" true` | Reverts all swaps, quotes, taker hooks, and updates; keeps inspection and admin withdrawals open |
| **Block swaps while keeping prices updating** | `cast send "$PROP_AMM" "setShadowMode(bool)" true` | Blocks real swaps, taker calls, and new borrows; keeps `pushPrices`, `shadowSimulateSwap`, and debt repays / collateral top-ups working |
| **Revoke `takerContract`** | `cast send "$PROP_AMM" "setTakerContract(address)" 0x0000000000000000000000000000000000000000` | Immediately disables all taker hooks and `executeTaker*` |
| **Revoke an updater EOA** | `cast send "$PROP_AMM" "setUpdaters(address[],bool)" "[0xBAD_EOA]" false` | Strips price, risk, and taker-trigger permissions |
| **Revoke `gasRefiller` or `lendingManager`** | `cast send "$PROP_AMM" "setGasRefiller(address)" 0x0...0` / `setLendingManager(0x0...0)` | Disables delegated refills or lending maintenance |
| **Cancel accidental 2-step ownership transfer** | `PropAMM.cancelAdminTransfer()` / `PropAMMBeacon.transferOwnership(address(0))` / `PropAMMFactory.cancelOwnershipTransfer()` | Aborts pending transfer before acceptance |
| **Unwind lending debt while paused/shadow** | `neverlandRepayMany`, `eulerRepay`, collateral supply/withdraw (`lendingManager` or `admin`) | Protects health factor and unwinds positions even while trading is halted |
