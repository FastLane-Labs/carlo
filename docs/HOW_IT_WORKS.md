# How Carlo, Monte, and Moose Work Together

[← Back to README](../README.md) · [All Docs](./README.md)

This guide walks through one concrete **USDC / WMON** example (matching [`config/quickstart.toml`](../config/quickstart.toml)) so you can see exactly what **Monte**, **Carlo**, **PropAMM**, and **Moose** each do — and why Carlo can reject a trade that looks profitable at first glance.

---

## 1. One Pool, Two Decisions (A Worked USDC / WMON Example)

Imagine a pool holding **USDC** (assumed worth `$1.00`) and **WMON** (wrapped MON). **Inventory** is simply how much of each token the pool currently holds.

### Decision 1 — Make a Price (`PropAMM`)

When you **make a price**, another trader decides whether to trade with your pool.

1. **Monte** reads market data (for example, Coinbase, Hyperliquid, and Kuru2 order books) and estimates that `1 WMON` is worth **`$0.05`**. That estimate is your **fair value**.
2. **Carlo** pushes that fair value onchain to your **PropAMM** contract along with your pool's rules (configured spreads, size fees, and caps).
3. Your pool offers to buy WMON slightly below `$0.05` and sell WMON slightly above `$0.05`. The gap around fair value is your **spread** (measured in **basis points**, where `1 bp = 0.01%`).
4. Every fill changes your inventory: if someone buys WMON from you for USDC, the pool now holds more USDC and less WMON.

### Decision 2 — Take a Price (`Moose`)

When you **take a price**, *your* bot decides whether to spend pool inventory on an external Monad DEX.

**Moose** (`api.moose.trade` + `MooseAggregator.swapDirect`) is an adaptive onchain router. Carlo subscribes to Moose's low-latency **`POST /v1/depth/stream`** NDJSON push feed (up to 1,024 directed pairs on one gzip-compressed connection), which continuously streams **live liquidity depth, gas bands, and EIP-191 signed, size-independent `DirectPlan` payloads** (`97`-byte signatures) that execute directly on `MooseAggregator.swapDirect` with **zero per-trade `/v1/quote` HTTP round-trip**. Moose is never used as a fair-value oracle: Monte's fair value and your pool's risk rules always decide whether a trade is worth taking.

Suppose Carlo considers spending **`100 USDC`** to buy WMON externally:

- Monte estimates `1 WMON = $0.05`.
- Based on your pool's current pricing and risk rules, Carlo requires **at least `2,006 WMON`** for `100 USDC` (any excess above `2,006 WMON` is your expected gross surplus).
- Moose finds an external route through Monad DEX liquidity.
- Suppose the estimated base transaction cost (**gas**) is **`$0.50`**, the configured `required_surplus_gas_multiplier` is **`1.2`**, and `min_net_surplus_usd` is **`$0.00`**.
- Carlo's gas hurdle check requires net surplus `expected_surplus_usd - ($0.50 × 1.2)` to be **strictly greater than `$0.00`** (and strictly greater than `min_net_surplus_usd`). So this check requires **strictly more than `$0.60`** of extra value. *(All figures below are illustrative.)*

| Expected WMON after route fees | Extra WMON above `2,006` | Extra value at `$0.05` each | Carlo's next decision |
| ---: | ---: | ---: | --- |
| `2,014` | `8` | `$0.40` | **Skip** — below the `$0.60` gas hurdle. |
| `2,018` | `12` | `$0.60` | **Skip** — an exact tie still fails (`net_surplus_usd` must be `> 0`). |
| `2,020` | `14` | `$0.70` | **Continue checking** — passes the base hurdle; still checked against priority tips/bids, caps, and freshness. |

Even the third row can still be skipped if a priority tip or auction bid consumes the remaining `$0.10`, if market prices change, if the depth anchor expires, or if inventory caps block it. Evaluating cached depth plans locally never changes your pool's balances.

---

## 2. Step-by-Step: What Happens During a Moose Taker Trade

When `[[taker.pairs]]` is configured and enabled, Carlo's built-in `MooseTakerPlanner` runs this synchronous 4-step pipeline on Core's thread (zero HTTP round-trip per trade):

1. **Background executable depth stream (`POST /v1/depth/stream`):** Receives gzip-compressed `depth` and `anchor` updates, verifies `routesHash` and `quoteSigner` (from `GET /v1/config`), strips Moose's spot `r0Wad` and excludes your own `PropAMM`, and pre-encodes immutable `Route[]` / `xStocks[]` ABI tails off Core's thread.
2. **Synchronous sizing & safety validation (on Core):** On each signal, block, or depth update, verifies anchor lag, canonical `ProposalTree` blockhash non-contradiction, and plan `deadline`; estimates ideal trade size locally from external depth lanes; clamps to `min_trade_usd`, `max_trade_usd`, `maxInput`, and pool balances; applies `taker_volume_buffer` (default `25%` haircut); and subtracts Moose's modeled `SurplusFee`.
3. **Synchronous calldata assembly & gas gate (on Core):** Selects `Trade.executionGas` from streamed `gasBands` (with `execution_gas_headroom_pct` and `sharedDepth` 12.5M gas floor), assembles `MooseAggregator.swapDirect(Trade, planSig97)` from the pre-encoded ABI tails in nanoseconds, computes the exact outer gas limit and Prague calldata floor, and evaluates the strict gas hurdle (`net_surplus_usd > max(0, min_net_surplus_usd)`). Remember: **Monad bills `gas_limit`, not `gas_used`.**
4. **Atomic onchain settlement (`PropAMM.executeTaker` or `executeTakerWithPrices`):**
   - `PropAMM` calls your dedicated `PropAMMMooseTaker` contract (either `executeMooseSwapCalldata` — which patches `Trade.minAmountOut` in-place for 97-byte `DirectPlan` signatures with zero `Route[]` re-encoding — or the typed `executeMoosePlan` entrypoint).
   - `PropAMMMooseTaker` re-checks live risk rules and caps onchain, borrows `tokenIn` from `PropAMM`, executes `MooseAggregator.swapDirect` with `Trade.minAmountOut = max(plannedMinAmountOut, liveMinAmountOut)` so Moose's `SurplusFee` never pushes net output below your live reservation floor, sweeps all `tokenOut` and leftover `tokenIn` back to `PropAMM`, and reverts unless `received >= requiredOut`.
   - `PropAMM` always reconciles your pool's inventory in the same transaction so subsequent Maker quotes see the updated balances immediately. Because `MooseTakerPlanner` emits `Action::ExecuteTaker` synchronously on the first pass, enabling `taker.bundle_fresh_prices = true` bundles fresh Maker prices (`executeTakerWithPrices`) and suppresses duplicate standalone `pushPrices` transactions immediately.

> **Note on inventory risk credits:** By default, `taker.allow_risk_credit` is `false` (and `config/quickstart.toml` sets `risk.lambda = 0` and zero covariance). If you later enable Kelly inventory risk (`lambda > 0`) *and* opt into `allow_risk_credit = true`, the taker can credit risk-reducing trades toward unwinding overweight inventory. See [`RISK_MODEL.md`](./RISK_MODEL.md).

---

## 3. How the Four Components Stay Safe & Synchronized

- **Monte (Signals):** Runs either **inline** inside `carlo-inprocess` (consuming market-data packets directly on Core's thread, supporting Python `save_signal()` exports via `@root` and custom Rust `Signal` types) or as an **external NATS publisher** (`carlo-bot`).
- **Stale-data handling:** When a feed goes silent or exceeds `stale_valuation_ms`, Carlo **detects it locally right away**, stops taking on affected pairs, and schedules an urgent side-pull transaction (`pushPrices` with sides set to `0`). Previously published onchain prices remain active only until that side-pull lands or `max_age_blocks` expires.
- **Single-threaded `EngineCore`:** One dedicated OS thread owns all live state (`WorldState`: chain blocks/proposals, signals, EOA nonces, pending transactions) and runs your `Strategy` synchronously without mutexes, handing signed transactions off to a parallel `TxBroadcaster` pool.
- **Two gas routes (FastLane vs. PGA):** Carlo checks the FastLane leader schedule. On FastLane-enabled leaders, eligible urgent updates or taker swaps can submit through FastLane; otherwise Carlo uses standard priority-fee transactions (PGA).
- **Shadow modes for offline/pre-live validation:**
  - `--shadow-mode local` — Zero keys, zero onchain transactions; simulates Maker pushes, quotes, and Moose taker fills locally.
  - `--shadow-mode onchain` — Pushes real valuation updates to a deployed `PropAMM` that has `shadowMode == true` onchain, while the contract blocks all real external swaps and taker trades (lets you test quotes with `shadow-swap`).

---

## Next Step

Read **[`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md)** to see a real Maker quoting rule respond to a simulated order book — and predict what changes when you edit the valuation formula vs. the risk rule.
