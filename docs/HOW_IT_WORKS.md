# How Carlo, Monte, and Moose Work Together

This guide gives a plain-English tour of the whole stack for algorithmic traders who are new to Carlo, Monte, or Moose. Once you see how the four moving parts fit together, the rest of the repo is easy to navigate.

---

## The Core Idea: One Pool, Two Ways to Trade

Most bots run either a **Maker** (posting passive quotes and waiting for traders to come to them) or a **Taker** (actively sending swaps to other DEXs when prices move).

Carlo runs **both on the exact same pool of capital** on Monad:

```text
                        ┌────────────────────────────────────┐
  Coinbase / Hyperliquid│  1. MONTE (Pricing & Signals)      │
  Kuru2 / Direct Feeds ─┼─► Computes fair prices (USD) and   │
                        │   auxiliary signals (e.g. skew)    │
                        └─────────────────┬──────────────────┘
                                          │ ~1 ns inline update
                                          ▼
                        ┌────────────────────────────────────┐
                        │  2. CARLO ENGINE (Decision Loop)   │
                        │  Single-threaded deterministic core│
                        │  holding chain, signals & risk     │
                        └────────┬──────────────────┬────────┘
                                 │                  │
            Maker updates        ▼                  ▼   Taker opportunities
     ┌────────────────────────────────┐   ┌────────────────────────────────┐
     │ 3. MAKER: PropAMM (Your Pool)  │   │ 4. TAKER: Moose Router         │
     │ • Holds your token inventory   │◄──┤ • Borrows from your PropAMM    │
     │ • Quotes swaps using your fair │   │ • Swaps via MooseAggregator    │
     │   prices + spreads + risk skew │   │ • Returns proceeds & updates   │
     │ • Aggregators route flow here  │   │   Maker quotes in the same tx  │
     └────────────────────────────────┘   └────────────────────────────────┘
```

**Why share one pool?**
- **Capital efficiency:** Your inventory earns spread passively as a Maker *and* grabs mispriced liquidity actively as a Taker without splitting funds across wallets.
- **Automatic rebalancing:** If Maker fills leave you holding too much WMON, your onchain Kelly risk lean automatically makes your Maker quotes cheaper to sell WMON *and* gives your Moose Taker a risk credit to unwind WMON profitably on external DEXs.
- **Zero stale-inventory lag:** When a Moose Taker swap fills, `PropAMM` reconciles your balances and updates your Maker quotes inside the **same transaction**.

---

## Part 1 — Signals (`Monte`)

A trading engine needs a trustworthy opinion of what each token is worth right now. That is **Monte's** job.

- **Inputs:** Live order books and trades from CEXs/DEXs (Coinbase, Hyperliquid, Kuru2, or your own direct WebSocket feeds).
- **Outputs:**
  - **Fair-value valuations** (e.g., `mon_fair_usd` = `$0.052`) used to price your Maker pool and value Taker swaps.
  - **Onchain market rates** (e.g., Kuru2 `MON/USDC`) used to spot when external Monad liquidity diverges from fair value.
  - **Auxiliary signals** (any finite number — e.g., book imbalance, microprice, midpoint, volatility) that your custom risk or strategy code can read in ~6 nanoseconds.
- **Two ways to connect Monte:**
  1. **`carlo-inprocess` (Recommended):** Runs Monte's `MarketDataEngine` and `SignalGraph` directly inside Carlo's core thread — zero network hops, supports custom Rust/Python signals, and auto-binds a Python-exported `valuation_id` using `@root`.
  2. **`carlo-bot`:** Subscribes to valuations published over NATS by an external Monte daemon.
- **Fail-closed by default:** If a feed goes silent, drops a sequence, or exceeds `stale_valuation_ms`, Carlo immediately turns off quoting for affected assets rather than quoting stale prices.

---

## Part 2 — Making Markets (`PropAMM`)

`PropAMM` is your own onchain smart contract on Monad (deployed from `PropAMMFactory` with your own cold `admin` key). Instead of using a passive constant-product curve (`x * y = k`), `PropAMM` prices every incoming swap from **your live fair values plus your risk policy**.

### What Happens When a Trader Swaps `$1,000` of USDC → WMON Against Your Pool?

1. **Freshness check:** Are both tokens enabled, is the pair enabled, are bid/ask sides open, and is the latest price push newer than `max_age_blocks`? If not, revert.
2. **Base spread + block-age widening:** Start from your fair values and subtract your configured spreads (`bid_spread` + `ask_spread` + `category_spread` + `pair_spread`) plus a small widening penalty for each block since your last price update.
3. **Inventory risk skew (Kelly covariance):** If taking more USDC and selling WMON *increases* your portfolio variance (considering onchain balances, target holdings, lending borrows, and offchain CEX shorts), add a positive risk penalty. If it *reduces* your risk, penalty is `$0` (never quotes worse than fair value).
4. **Size fee & wrapper fee:** Larger swaps pay a smooth quadratic size fee (`volume_rate_bps_per_1000_usd`), and secondary wrapped tokens (e.g., `aUSD` vs. `USDC`) can optionally charge/rebate a wrapper curve.
5. **Execution defenses (swaps only):** High-priority / auction-winning searchers pay extra execution friction on settlement without worsening normal displayed retail quotes.
6. **Hard physical caps:** `TOKEN_CAP` and `CATEGORY_CAP` enforce a strict ceiling on how much of any asset your pool will ever accumulate (90% on quotes, 100% on settlement).

Your bot keeps the pool current through lightweight update lanes:
- **Lane 1 (`pushPrices`):** Fast, frequent updates of fair prices and active bid/ask side bits (triggered by block age, price move bps, or spread-relative move).
- **Lane 2 (`pushRiskParams`):** Slower updates of spreads, Kelly `lambda`, covariance matrix, and external hedge offsets.
- **Lane 4 (`pushWrapperParams`):** Rare updates of secondary wrapper curves.

For every formula and tuning knob, see [`RISK_MODEL.md`](./RISK_MODEL.md).

---

## Part 3 — Taking Liquidity (`Moose`)

When an external DEX on Monad is temporarily mispriced relative to your fair value, Carlo's built-in **Moose Taker** (`MooseTakerPlanner` + `PropAMMMooseTaker.sol`) can capture the edge automatically using your pool's inventory.

### What Is Moose?

**Moose** (`api.moose.trade` + `MooseAggregator.swapDirect`) is an adaptive onchain DEX router/aggregator on Monad. Carlo uses Moose strictly for **liquidity depth and executable routing calldata** — never for price signals. Your own Monte fair values and your own `PropAMM` risk model always decide whether a trade is profitable.

### Step-by-Step Lifecycle of a Moose Taker Trade

```text
  1. Opportunity Check (sync, ~µs)
     Compare Monte's fair value (adjusted for your pool's Kelly lean,
     spreads & wrapper curve) against the external onchain market rate.
                    │
                    ▼
  2. Size the Trade (with safety buffer)
     Estimate the ideal swap size from Moose liquidity depth (or onchain
     `PropAMMMooseTaker.estimateIdealVolume`), clamp to `min_trade_usd` /
     `max_trade_usd` and onchain caps, then apply `taker_volume_buffer`
     (default 25% haircut — undersizing still profits; oversizing reverts).
                    │
                    ▼
  3. Request Executable Calldata (async worker)
     Call Moose `GET /v1/quote` to get signed `MooseAggregator.swapDirect`
     calldata for that exact size.
                    │
                    ▼
  4. Final Safety & Gas Check (sync on Core)
     Re-verify the market rate wasn't invalidated while the HTTP quote was
     in flight, recompute strict `minAmountOut`, and check:
         expected_surplus_usd >= gas_cost_usd * required_surplus_gas_multiplier
     (Remember: Monad charges `gas_limit`, NOT `gas_used`!)
                    │
                    ▼
  5. Atomic Onchain Execution (`PropAMM.executeTaker` or `executeTakerWithPrices`)
     • PropAMM calls your dedicated `PropAMMMooseTaker` contract.
     • PropAMMMooseTaker re-checks live Kelly lean, wrappers, and caps onchain.
     • Borrows `tokenIn` from PropAMM -> swaps via `MooseAggregator.swapDirect`.
     • Sweeps all `tokenOut` (and leftover `tokenIn`) back to PropAMM.
     • Reverts if `received < max(liveMinAmountOut, plannedMinAmountOut)`.
     • Reconciles Page 0 inventory (and optional bundled Maker prices) atomically!
```

> **Optional & swappable:** Moose Taker idles cleanly if `[[taker.pairs]]` is empty, disables with `taker.enabled = false`, or can be replaced with your own `TakerPlanner` and custom Solidity `takerContract` for any other venue. Always read [`TAKER_SECURITY.md`](./TAKER_SECURITY.md) before enabling `takerContract`.

---

## Part 4 — Inside the Engine (`EngineCore`)

Traditional trading bots suffer from lock contention and race conditions between market-data threads, block listeners, and transaction senders. Carlo avoids this with a simple four-part layout:

1. **Async Ingress Edges:** Chain feeds (RPC polling or Monad execution events), Monte feeds, and leader schedule pollers push typed `Event`s into a lock-free two-lane priority queue (chain/reorg/receipt events always jump ahead of normal traffic).
2. **Single-Threaded `EngineCore`:** One dedicated OS thread owns **all** live state (`WorldState`: chain `ProposalTree`, `SignalState`, `SenderPool`, in-flight txs) and your `Strategy`. Because only one thread mutates state, there are zero mutexes on the hot path, zero torn multi-signal reads, and 100% deterministic replay.
3. **Parallel `TxBroadcaster`:** Dedicated OS signer threads sign EIP-1559 transactions in parallel, optionally spin-wait to an exact `send_at` timestamp (aborting instantly if a reorg bumps `active_epoch`), and dispatch via a pluggable `TxTransport`.
4. **FastLane vs. Normal Gas (PGA):** Carlo polls the FastLane leader schedule. On FastLane-enabled leaders, eligible urgent updates or taker swaps can bid through the FastLane auction (`fastLaneCall`); on non-FastLane leaders, Carlo automatically falls back to standard priority-gas transactions (PGA).

---

## Part 5 — How to Customize & Test Safely

You do **not** need to fork Carlo or understand every crate to run your own trading logic:

| What You Want to Change | Start Here |
| --- | --- |
| **Custom fair-value formula / auxiliary signals** | Export a Monte graph in Python (or write a Rust `Signal`) and bind `@root` + aliases via `MontePlan`. See [`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md). |
| **Custom quote halts, spreads, or risk rules** | Swap just `RiskPolicy` inside `StandardStrategy::defaults(&cfg)`. |
| **Custom MEV bidding, send timing, or taker venues** | Swap `ExecutionPricer`, `SendScheduler`, or `TakerPlanner` — or implement the single `Strategy` trait directly. See [`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md). |
| **Custom chain feed or transaction relay** | Plug a `ChainFeed` or `TxTransport` into `RuntimeBuilder`. See [`CHAIN_FEED.md`](./CHAIN_FEED.md). |

### Safe 4-Step Testing Ladder

1. **Offline Packet Replay (`InProcessReplayRunner`):** Run deterministic tests in milliseconds with zero network and injected clocks.
2. **Local Shadow (`--shadow-mode local`):** Connect live Monte market data and Moose quotes with zero keys and zero onchain transactions.
3. **Onchain Shadow (`--shadow-mode onchain`):** Deploy your `PropAMM` with `shadowMode = true`, push real price updates onchain, and test swaps with `shadow-swap` while real trading stays blocked onchain.
4. **Live (`--shadow-mode off`):** Flip `setShadowMode(false)` with your cold `admin` key and start with conservative `TOKEN_CAP` / `CATEGORY_CAP` limits.

**Next step:** Try [`examples/monte_custom_policy/README.md`](../examples/monte_custom_policy/README.md) for a 5-minute coding walkthrough, or jump to [`CLI_AND_OPERATIONS.md`](./CLI_AND_OPERATIONS.md) when you are ready to deploy a pool.
