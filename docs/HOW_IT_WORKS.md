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

**Moose** (`api.moose.trade` + `MooseAggregator.swapDirect`) is an adaptive onchain router. Carlo subscribes to Moose's low-latency **`POST /v1/depth/stream`** NDJSON push feed (up to 1,024 directed pairs on one gzip-compressed connection, enabled by default via `taker.use_depth_stream = true`) strictly to **discover live liquidity depth and indicative gas bands**, and calls **`POST /v1/quote`** only when executing a trade to **build signed swap calldata** — never as its fair-value oracle. Monte's fair value and your pool's risk rules always decide whether a trade is worth taking.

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

Even the third row can still be skipped if a priority tip or auction bid consumes the remaining `$0.10`, if market prices change while the quote is in flight, or if inventory caps block it. Asking Moose for a quote never changes your pool's balances.

---

## 2. Step-by-Step: What Happens During a Moose Taker Trade

When `[[taker.pairs]]` is configured and enabled, Carlo's built-in `MooseTakerPlanner` runs this 5-step pipeline:

1. **Opportunity check (sync):** Compares Monte's fair value (plus your pool's risk and spread rules) against Monte's external onchain market-rate signal for the pair.
2. **Sizing with a safety buffer:** Estimates ideal trade size from Moose liquidity depth (and optionally onchain `PropAMMMooseTaker.estimateIdealVolume`), clamps to `min_trade_usd` / `max_trade_usd` and onchain caps, and applies `taker_volume_buffer` (default `25%` haircut). The haircut gives a margin against mid-flight liquidity movement (though neither undersizing nor oversizing guarantees a fill or revert on live markets).
3. **Request signed calldata (async):** Sends **`POST /v1/quote`** to Moose to receive executable, EIP-191 signed `MooseAggregator.swapDirect` calldata.
4. **Final safety & gas gate (sync on Core):** Re-verifies that the market rate was not invalidated while the quote was in flight, recalculates strict `minAmountOut`, and evaluates the strict gas hurdle (`net_surplus_usd > max(0, min_net_surplus_usd)`). Remember: **Monad bills `gas_limit`, not `gas_used`.**
5. **Atomic onchain settlement (`PropAMM.executeTaker` or `executeTakerWithPrices`):**
   - `PropAMM` calls your dedicated `PropAMMMooseTaker` contract.
   - `PropAMMMooseTaker` re-checks live risk rules and caps onchain, borrows `tokenIn` from `PropAMM`, executes `MooseAggregator.swapDirect`, sweeps all `tokenOut` and leftover `tokenIn` back to `PropAMM`, and reverts unless `received >= max(liveMinAmountOut, plannedMinAmountOut)`.
   - `PropAMM` always reconciles your pool's inventory in the same transaction so subsequent Maker quotes see the updated balances immediately. Bundling fresh Maker prices in the same tx (`executeTakerWithPrices`) is optional (`taker.bundle_fresh_prices`).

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
