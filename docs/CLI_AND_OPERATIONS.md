# CLI Reference & Production Operations Runbook

This guide covers every CLI command in Carlo across `carlo-bot` and `carlo-inprocess`, day-2 pool management workflows (adding/retiring tokens, inventory funding, EOA refills, lending, beacon upgrades), and emergency incident procedures.

---

## 1. CLI Quick Reference

### `carlo-bot` Subcommands

| Command | Purpose | Needs Signing Keys? | Needs Live RPC? |
| --- | --- | --- | --- |
| `init-keys` | Generates least-privilege hot bot keys into `.env` (`chmod 0600`) and prints **only** public addresses | Writes `.env` | No |
| `check-config` | Validates TOML/JSON bounds, covariance PSD/encodability, and prints auto-scaled gas limits | No | No |
| `plan-setup` | Diffs config + `.env` public addresses against chain state and prints copy-paste `cast send` commands for your cold `admin` key | Reads `.env` public addrs only | Optional (`--offline`) |
| `doctor` | End-to-end pre-flight check: RPC, Factory validity, Page 0 token/cap/pair parity, `.env` updater approvals & MON balances, FastLane API, Moose `/v1/config`, live Monte NATS feeds | Reads `.env` public addrs only | Yes |
| `inspect` | Atomic `getPoolData(0, 20)` dump: tokens, prices, balances, caps, wrappers, covariance, roles, factory beacon status, pair matrix, updater balances | Optional (`.env` balances) | Yes |
| `shadow-swap` | Calls `PropAMM.shadowSimulateSwap` via `eth_call` for any pair & size (works in both shadow mode and live mode) | No | Yes |
| `plan-upgrade` | Compares your pool's `PropAMMBeacon.implementation()`, `implementationVersion`, and `hasUsedUnsupportedImpl` against `PropAMMFactory.getLatestImpl()` and prints the voluntary forward-only admin `upgradeTo` command (refusing to suggest downgrades, which permanently taint `isValidPropAMM`) | No | Yes |
| `run` | Runs the live (or `--shadow-mode local` / `--shadow-mode onchain`) Maker + Taker daemon connected to Monte NATS | Local: **No**; Onchain/Live: **Yes** | Local: Optional; Onchain/Live: **Yes** |

### Common Command Examples

```sh
# 1. Generate 3 rotating updaters + gasRefiller (add `--with-lending` for Neverland/Euler maintenance)
cargo run --release -p carlo-bot -- init-keys --updaters 3

# 2. Validate config & inspect auto-scaled gas limits
cargo run --release -p carlo-bot -- check-config --config config/my_pool.toml

# 3. Generate offline admin setup commands with reference prices for dynamic-cap sizing
cargo run --release -p carlo-bot -- plan-setup \
  --config config/my_pool.toml \
  --price WMON=0.05 --price WETH=2500 \
  --token-cap-usd 100000 --category-cap-usd 100000

# 4. Run full pre-flight diagnostics (listens 5s to live Monte NATS feeds)
cargo run --release -p carlo-bot -- doctor --config config/my_pool.toml --listen-secs 5

# 5. Inspect live onchain Page 0 state, roles, caps, pair matrix, and beacon status
cargo run --release -p carlo-bot -- inspect --config config/my_pool.toml

# 6. Simulate a live Maker swap onchain (zero gas spent, works while shadowMode == true)
cargo run --release -p carlo-bot -- shadow-swap \
  --config config/my_pool.toml --token-in USDC --token-out WMON --amount 1000

# 7. Check for voluntary official beacon upgrades
cargo run --release -p carlo-bot -- plan-upgrade --config config/my_pool.toml
```

### `carlo-inprocess` & `carlo-bot run` Flags

`carlo-inprocess` runs Monte's real `MarketDataEngine`, `SignalGraph`, and `VenueEventLoop` **inline directly on Carlo Core's single OS thread** (zero seqlock hop), while `carlo-bot run` runs the same deterministic Core fed over NATS:

```sh
# Verify all Monte feeds seed and every configured Maker + Taker signal emits valid prices
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --doctor --listen-secs 5

# Run fully local shadow sandbox (zero keys, zero onchain txs)
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --shadow-mode local

# Run onchain shadow mode (real valuation/risk/wrapper txs; trades blocked onchain)
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --shadow-mode onchain

# Run live (override Monte config JSON, NATS channel, silence timeout, or pin/busy-poll Core thread)
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --monte-strategy path/to/runtime.json \
  --channel default \
  --max-feed-silence-secs 10 \
  --pin-cpu 2 \
  --busy-poll
```

- `--pin-cpu <CORE>` (also configurable via `[runtime].pin_cpu` and available on `carlo-bot run`): pins Carlo Core's single OS thread (including Monte's inline `SignalGraph` in `carlo-inprocess`) to a specific Linux CPU core via `sched_setaffinity`.
- `--busy-poll` (also configurable via `[runtime].busy_poll` and available on `carlo-bot run`): switches Core's ingress loop (and the thin Monte NATS reader thread in `carlo-inprocess`) from kernel sleeps to spin-polling for sub-microsecond wakeup latency.
- Downstream custom binaries can call `carlo_inprocess::InProcessApp` to attach a custom `Strategy`, register auxiliary Monte signals (`.with_extra_watched_signals`), start direct in-process CEX feeds in BOTH `--doctor` and live modes (`.with_feed_starter` + `.with_disable_nats_market_data(true)`), attach inline observers (`.with_signal_observer` / `.with_batch_observer`), and customize `RuntimeBuilder` adapters (`.with_runtime_customizer`).
- All runtime queue sizes, parallel `TxBroadcaster` worker counts, precision spin windows, proposal tree capacity, receipt timeouts, and backoff curves are configurable under `[runtime]` in TOML (see `config/prop_amm.example.toml`).

Supported Monte JSON formats (auto-detected by `--monte-strategy` / `monte.monte_strategy_json`):
1. `runtime.json` (`RuntimeConfig` — auto-detects `onchain_blocks` channel and per-instrument silence limits).
2. `strategy.json` (`StrategyConfig` — feeds + signals; synthesizes missing feeds from signal params if omitted).
3. `valuation.json` (`monte.fitting.save_signal()` output — synthesizes feeds automatically).

---

## 2. Day-2 Operational Runbooks

### Funding & Withdrawing Pool Inventory

- **Always prefer `PropAMM.depositToken(token, amount)`** when funding a listed token. It pulls the ERC-20, atomically updates Page 0 accounted inventory (`S.INVENTORY`), and emits `MakerInventoryUpdated`.
- **If you sent a plain ERC-20 `transfer(...)` directly to the proxy:** immediately call `PropAMM.syncInventory([token1, token2, ...])` (callable by `admin` or any `updater`). Without reconciliation, non-endpoint tokens in a shared category still read their old Page 0 accounted balance during Kelly risk and `CATEGORY_CAP` checks.
- **Withdrawing inventory:** use `PropAMM.withdrawToken(token, amount)` or `PropAMM.withdrawNative(amount)` (`onlyAdmin`). Both reconcile Page 0 accounting automatically (including exact share math for rebasing xStocks across rebases).

### Adding a New Token to a Live Pool (Zero Downtime for Existing Pairs)

1. Add the new token and its category/caps/Monte valuation mapping to `config/my_pool.toml` and verify with `check-config`.
2. Run `plan-setup --config config/my_pool.toml --price NEWTOK=<USD>` to generate exact `cast send` commands.
3. Execute `addNewToken(...)` (or `addNewTokenWithRebasing(...)` for xStocks) and `setInventoryCaps(...)` with your cold `admin` key.
   - The newly listed token starts with `tokenEnabled = false`, `tokenRiskReady = false`, `tokenWrapperReady = false`, and all pairs `OFF`, so **existing live pairs continue quoting without interruption**.
4. Restart the bot with the updated `config/my_pool.toml`. Upon seeing the incremented `registryGeneration`, the bot automatically:
   - Re-calibrates `GasScaler` (`eth_estimateGas`) for the new token count,
   - Publishes fresh `pushRiskParams` and `pushWrapperParams` (setting the new token's readiness flags), and
   - Starts pushing fresh valuations for the new token.
5. Deposit inventory via `depositToken(newToken, amount)` and enable the token + desired directed pairs (`setTokenEnabled`, `setPairEnabled`).

### Retiring a Token Safely

1. Disable all pairs involving the token (`setPairEnabled(..., false)`) and disable the token (`setTokenEnabled(token, false)`).
2. If the token has active Neverland or Euler debt, pause borrows (`setEulerVaultBorrowPaused(vault, true)`) and repay debt to `0`.
3. Pause the pool briefly (`setPaused(true)`), withdraw residual balance (`withdrawToken`), call `retireToken(token)`, and unpause (`setPaused(false)`).
   - `retireToken` swap-removes the last active token into the retired slot, preserves surviving prices/inventory/multipliers, zeroes the vacated slot, clears stale `eulerVaultBorrowPaused`, and increments `registryGeneration`.
   - Remove the retired token from `config/my_pool.toml` and restart the bot; category compaction remaps all surviving category targets and policies automatically.

### EOA Refills, `maxUpdaterRefillBalance`, and Crash Recovery

- **How atomic refills work:** `gasRefiller` calls `PropAMM.refillUpdaters(recipients, amounts, unwrapWmonAmount)` in a single transaction, pulling funds in waterfall order:
  1. `gasRefiller` spendable MON (`balance - refiller_gas_reserve_mon`) via `msg.value`,
  2. `PropAMM` excess native MON above `nativeBidReserveFloor`,
  3. Exact WMON shortfall unwrapped inside `refillUpdaters` (clamped onchain to `min(unwrapWmonAmount, shortfall)` and strictly `<= totalAmount`).
- **Blast-radius cap (`maxUpdaterRefillBalance`):** Defaults to `250 MON` onchain. If you increase `senders.refill.target_mon` above `250`, have `admin` call `PropAMM.setMaxUpdaterRefillBalance(newCapWei)` first; otherwise delegated `gasRefiller` calls revert with `"propamm: refill balance cap"`.
- **Crash-safe idempotency (`.runtime/refill_state.json`):** Before broadcasting `refillUpdaters`, the bot durably persists `(chain_id, prop_amm, refiller, nonce, raw_tx)` to `senders.refill.state_file`. On restart it tracks and fee-bumps the same nonce rather than paying twice.
  - **Never delete `state_file` while a refill transaction is pending in the mempool.**
  - Only delete `state_file` after confirming onchain that the recorded nonce has already mined or been replaced.

### Dynamic Side Controls (Reduce-Only Risk Guard Over NATS)

Configure `monte.side_control_subjects = ["prop_amm.sides.*"]` to let an external risk monitor (e.g., drawdown guard or inventory limiter) close one or both sides of any token dynamically — without touching your cold `admin` key and accepted in **both** `carlo-bot` and `carlo-inprocess` modes:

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

- Keys match each token's `monte_valuation_key`. `bid: false` stops the pool from buying that token; `ask: false` stops it from selling that token; `null` removes the restriction.
- Both Maker `pushPrices` and `MooseTakerPlanner` obey the restriction (`SIDE_ASK` for `token_in`, `SIDE_BID` for `token_out`).
- **Fail-closed:** Any control with `valid: false` or older than `risk.stale_valuation_ms` turns **both** sides of that token off until refreshed or cleared, so your risk process must republish heartbeats within `risk.stale_valuation_ms`.

### Monitoring & Prometheus / Grafana Alerts

By default, `PrometheusTelemetry` listens on `http://127.0.0.1:9108/metrics` (and `/healthz`). Recommended alert thresholds:

| Alert | Prometheus Condition | Likely Cause |
| --- | --- | --- |
| **Chain feed fallback active** | `prop_amm_chain_fallback_rpc == 1` for `> 30s` | External execution-events sidecar disconnected or silent; running on HTTP RPC backup |
| **Updater EOA low MON** | `prop_amm_sender_balance_mon < trigger_mon * 0.5` | `gasRefiller` out of gas, `PropAMM` WMON/MON depleted, or `maxUpdaterRefillBalance` below `target_mon` |
| **Maker lane failures** | `rate(prop_amm_maker_tx_outcomes_total{outcome="failed"}[1m]) > 0` | Bad updater approval, stale sequence/expiry, or `gas_limit` headroom too tight |
| **Taker revert spike** | `rate(prop_amm_taker_outcomes_total{outcome="reverted"}[5m]) > ...` | `taker_volume_buffer` too aggressive, Moose surplus fee shift, or external venue movement |
| **Pool unexpectedly paused / shadow** | `prop_amm_paused == 1` or `prop_amm_shadow_mode_onchain == 1` | Admin emergency pause or uncompleted shadow -> live transition |
| **Capital cycle errors** | `increase(prop_amm_capital_cycles_total{outcome="error"}[5m]) > 0` | Lending RPC error, insufficient idle collateral, or CEX API failure |

---

## 3. Emergency Incident Playbook

All emergency stops execute directly from your **cold `admin` key** (no bot access needed):

| Incident | Immediate Admin Command | Effect |
| --- | --- | --- |
| **Halt all trading immediately (keep inspection & admin withdrawals open)** | `cast send "$PROP_AMM" "setPaused(bool)" true` | Reverts all swaps, quotes, taker hooks, and maintenance updates |
| **Switch back to Onchain Shadow Mode (keep valuations updating, block all swaps & borrows)** | `cast send "$PROP_AMM" "setShadowMode(bool)" true` | Reverts external swaps, aggregator quotes, taker calls, and new lending borrows; keeps `pushPrices`, `shadowSimulateSwap`, and emergency debt repays / collateral top-ups & withdrawals working |
| **Revoke compromised / buggy `takerContract`** | `cast send "$PROP_AMM" "setTakerContract(address)" 0x0000000000000000000000000000000000000000` | Immediately blocks all `onlyTaker` hooks and `executeTaker*` |
| **Revoke compromised updater EOA(s)** | `cast send "$PROP_AMM" "setUpdaters(address[],bool)" "[0xBAD_EOA]" false` | Immediately strips price/risk/taker-trigger permissions |
| **Revoke compromised `gasRefiller` or `lendingManager`** | `cast send "$PROP_AMM" "setGasRefiller(address)" 0x0...0` / `setLendingManager(0x0...0)` | Immediately disables delegated refills or lending calls |
| **Cancel accidental admin/beacon transfer** | `PropAMM.cancelAdminTransfer()` / `PropAMMBeacon.transferOwnership(address(0))` / `PropAMMFactory.cancelOwnershipTransfer()` | Clears pending 2-step ownership transfer before acceptance |
| **Emergency debt protection / unwind while paused / in shadow mode** | Call `neverlandRepayMany`, `neverlandSupplyCollateral`, `neverlandWithdrawCollateral`, `eulerRepay`, `eulerDepositCollateral`, `eulerWithdrawCollateral` via `lendingManager` or `admin` | Repays debt and tops up or withdraws lending collateral even while `paused` or `shadowMode == true` (new borrows remain strictly blocked) |
