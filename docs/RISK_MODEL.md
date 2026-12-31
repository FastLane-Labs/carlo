# Risk & Quoting Model

[← Back to README](../README.md) · [All Docs](./README.md) · [How It Works](./HOW_IT_WORKS.md)

This guide explains how `PropAMM` prices swaps, manages inventory risk, enforces caps, applies execution defenses, and maintains lending positions.

> **New to how Carlo & Moose work?** Read [`HOW_IT_WORKS.md`](./HOW_IT_WORKS.md) first.
> **Looking for exact TOML defaults and ranges?** See [`config/prop_amm.example.toml`](../config/prop_amm.example.toml).

### TL;DR for Beginners

Every time a trader swaps `tokenIn` → `tokenOut` against your `PropAMM`, the contract computes the output in 6 layers:

1. **Fair value:** Start from Monte's latest USD prices pushed onchain (`pushPrices`).
2. **Base spread + age widening:** Subtract your configured spreads plus a small per-block widening penalty as the price ages.
3. **Inventory skew (Kelly risk):** Charge extra when a swap increases your net exposure (counting onchain balances, target holdings, lending borrows, and offchain CEX shorts). Never subsidize below fair value (`penalty >= 0`).
4. **Size & wrapper fees:** Charge a smooth quadratic fee on large swaps (`volume_rate_bps_per_1000_usd`), plus optional wrapper fees/rebates if you list multiple variants of the same asset (e.g., `aUSD` alongside `USDC`).
5. **Execution defenses (swaps only):** Add extra friction on high-tip / FastLane-auction searchers without worsening displayed retail quotes.
6. **Hard physical caps:** Reject any trade that would push gross pool holdings above `TOKEN_CAP` or `CATEGORY_CAP` (same cap on quotes and settlement).

---

## 1. Onchain Update Lanes & Roles

All hot quoting and swapping state lives inside `PropAMM`'s single Monad MIP-8 storage page (`slots 0..127`; see [`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md)):

| Lane / Channel | Signer Role | Onchain Entrypoints | Controls |
| --- | --- | --- | --- |
| **Lane 1: Prices & Sides** | `updater` (rotated hot EOAs) | `pushPrices(bytes)` | Fair prices (USD), active bid/ask bits, `postedBlock`, `validUntilBlock` |
| **Lane 2: Risk Policy** | `updater` | `pushRiskParams(bytes)` | `lambda`, `maxAge`, `widenPerBlock`, spreads, `volumeRate`, external offsets, anchor token, PSD covariance, pair spreads |
| **Lane 4: Wrappers** | `updater` | `pushWrapperParams(bytes)` | Per-token `wrapperKind` (`0/1/2`), `wrapperCoeff`, `wrapperRefundPermille`, per-category `wrapperTargetUsd` |
| **Admin Policy** | `admin` (cold / multisig) | `setInventoryCaps`, `setDefenseConfig`, `setTokenEnabled`, `setPairEnabled`, `setTakerContract`, `depositToken` | Hard caps, defenses, token/pair enablement, MON reserve targets, taker contract |
| **Maintenance** | `updater` / `gasRefiller` / `lendingManager` | `refillUpdaters`, Neverland/Euler calls, `syncMultipliers(tokens, expectedMultipliers)` / `syncMultipliersAndPushPrices` (`onlyUpdater`), `syncInventory` | EOA gas funding, lending health, xStock multipliers, balance sync |

---

## 2. Exact Swap Quote Waterfall

For an exact-input swap of `amountIn` of `tokenIn` (category $c_{\text{in}}$) for `tokenOut` (category $c_{\text{out}}$):

1. **Eligibility & Freshness:** Reverts if paused, not `ENABLED`/`RISK_READY`/`WRAPPER_READY`, either token/pair/side is disabled, `block.number - postedBlock > maxAge`, or either price is zero.
2. **Conservative Rounding & xStock Dust:**
   - `priceIn` uses the packed lower bound; `priceOut` adds `+1` mantissa ULP (always rounding in the AMM's favor).
   - For xStocks, `transferDust = max(2, ceil(multiplier / 1e18))` raw token units. This covers the value of one share rounded up. Ordinary tokens have zero dust.
   - The maker prices the input after subtracting input dust and deducts output dust from the advertised amount. Settlement adds the output dust back to the recipient's transfer to cover rounding on both exact-input and exact-output orders.
   - $\text{notionalUsd} = (\text{amountIn} - \text{inputDust}) \cdot \text{priceIn} / 10^{\text{decIn}}$.
3. **Linear Spread + Block-Age Widening** (`0.01 bp` units; `100` = `1 bp`, hard cap `< 100%`):
   $$\text{spread} = \text{bidSpread}_{\text{in}} + \text{askSpread}_{\text{out}} + \text{catSpread}_{c_{\text{in}}} + \text{catSpread}_{c_{\text{out}}} + (\text{block.number} - \text{postedBlock}) \cdot \text{widenPerBlock} + \text{pairSpread}(\text{in}, \text{out})$$
   $$\text{available}_1 = \text{notionalUsd} \cdot (1 - \text{spread})$$
   > **Note:** On same-category swaps ($c_{\text{in}} = c_{\text{out}}$, e.g., `aUSD -> USDC`), `catSpread` is added **twice**.
4. **Portfolio Kelly Covariance Penalty** *(only when `lambda > 0` and $c_{\text{in}} \neq c_{\text{out}}$)*:
   $$\text{available}_2 = \text{available}_1 - \text{penalty}(\text{notionalUsd})$$
   Skipped completely on same-category swaps (details in Section 4).
5. **Quadratic Volume Size Fee** *(charged on `tokenIn` only, inventory-independent)*:
   $$\text{volumeCost} = \left\lceil \frac{\text{notionalUsd}^2 \cdot \text{volumeRateUnits}}{10^{27}} \right\rceil, \qquad \text{available}_3 = \text{available}_2 - \text{volumeCost}$$
   At `1.0 bp / $1,000`, a `$1k` trade pays `1 bp` average (`2 bp` marginal) and a `$10k` trade pays `10 bp` average (`20 bp` marginal).
6. **Token Wrapper Entry Cost & Exit Refund:**
   $\text{budget} = \text{available}_3 - \text{entryCost}(\text{notionalUsd})$; `outputForBudget(budget)` solves `outputUsd`, then $\text{amountOut} = \lfloor \text{outputUsd} \cdot 10^{\text{decOut}} / \text{priceOut} \rfloor$.
7. **Onchain Execution Defenses** *(swaps only; NOT applied to `makerQuoteExactInput`)*:
   $$\text{amountOut}_{\text{final}} = \text{amountOut} \cdot (1 - \text{executionFriction}) - \text{outputDust}$$
8. **Gross Inventory Caps:** Enforced at **100%** on quotes and **100%** on settlement (Section 6).

---

## 3. Categories vs. Token Wrappers

- A **Category** is one **economic risk factor** (e.g., USD, BTC, ETH, MON).
  - All tokens in a category share one net exposure $E_c$, one `CATEGORY_CAP`, and one `externalOffset` (hedges, debts, and target holdings).
  - Swaps between two tokens in the *same* category (e.g., `aUSD <-> USDC`) create zero net directional risk, so they **skip Kelly covariance** and **net out in `CATEGORY_CAP`**.
- A **Token Wrapper** prices **token-specific friction** for a secondary token inside a shared category (e.g., `aUSD` inside the USD category anchored by `USDC`).

> **Simple default:** If each token is a distinct asset, put one token per category (`0, 1, 2, ...`) and leave `wrapper_kind = 0` everywhere. The wrapper lane becomes a no-op.

### Wrapper Curves (`wrapper_kind = 0, 1, 2`)

| `wrapper_kind` | Meaning | Entry Cost (receiving `tokenIn`) | Exit Effect (selling `tokenOut`) | Use Case |
| --- | --- | --- | --- | --- |
| **`0` (None)** | Canonical asset | `0` | `0` | `USDC`, `WETH`, `WMON`, or any 1-token category |
| **`1` (Fixed)** | Flat fee $c$ (`0 <= c < 1.0`) | $V \cdot c$ | $\text{outputUsd} = \text{budget} / (1 + c)$ (no rebate) | Secondary token with flat mint/redeem fee |
| **`2` (Sliding)** | Quadratic inventory curve with target $T = \text{wrapper\_target\_usd} > 0$ | $\frac{c}{2T} V (2I_{\text{in}} + V)$ | **Rebates** fraction $r = \text{wrapper\_refund\_permille}/1000$ up to $I_{\text{out}}$ | Secondary wrapper (`aUSD`, `WBTC`) that gets pricier to accumulate and offers a rebate to rebalance back down |

**Calibrating `wrapper_kind = 2`:** To charge marginal fee $f_{\text{bps}}$ when wrapper holdings reach weight $w = I / T$ of `wrapper_target_usd`:
$$\text{wrapper\_coeff} = \frac{f_{\text{bps}} / 10{,}000}{w}$$
*Example:* Target `T = $500k`, desired `12 bp` marginal fee at `25%` (`$125k`) → `wrapper_coeff = 0.0048`, `wrapper_refund_permille = 500` (50% exit rebate). Keep $r \le 0.5\text{--}0.8$ to prevent round-trip rebate gaming.

> **CRITICAL REVERT BOUNDARY (`maker: nonpositive wrapper value`):**
> On exit, the contract requires $\frac{I}{T} \cdot c \cdot \frac{\text{wrapper\_refund\_permille}}{1000} < 1$. If wrapper balance $I$ ever exceeds $\frac{T}{c \cdot r}$, **all quotes and swaps selling that wrapper revert**. Always set the wrapper's onchain `TOKEN_CAP` well below $\frac{T}{c \cdot r}$.

---

## 4. Portfolio Kelly Covariance Risk

When `risk.lambda > 0` and $c_{\text{in}} \neq c_{\text{out}}$, the pool adds a mean-variance penalty.

### Net Category Exposure $E_c$

$$E_c = \text{externalOffset}_c \cdot P_{\text{anchor}(c)} + \sum_{i \in c} \text{bal}_i \cdot P_i$$
$$\text{externalOffset}_c = -\text{target\_anchor\_units}_c - \text{onchain\_debt}_c + \text{onchain\_collateral}_c + \text{offchain\_position}_c$$

- Native MON on `PropAMM` automatically counts toward WMON's category exposure.
- *Sanity check:* Holding `+100 WETH` with `target_anchor_units = 0` and a `-100 ETH` perp short (`offchain_position = -100`) gives `externalOffset = -100` → $E_{\text{ETH}} = \$0$ (delta-neutral).

### Penalty & Wire Scaling

For trade notional $V$ increasing $c_{\text{in}}$ by $+V$ and reducing $c_{\text{out}}$ by $-V$:
$$\Delta \text{Var} = V^2 \left(\Sigma_{\text{in},\text{in}} + \Sigma_{\text{out},\text{out}} - 2\Sigma_{\text{in},\text{out}}\right) + 2V \sum_{c=0}^{C-1} E_c \left(\Sigma_{\text{in},c} - \Sigma_{\text{out},c}\right), \qquad \text{penalty} = \max(0,\; \lambda \cdot \Delta\text{Var})$$

- **Floored at zero:** Risk-reducing trades pay `$0` penalty (never quote through fair value).
- **PSD & short-horizon scaling:** $\Sigma_{ij}$ encodes as `int16` ticks of $10^{-9}$ (max encodable variance $3.2767 \times 10^{-5}$, i.e., $\sigma \approx 57.2\text{ bps}$ per time unit). Express $\Sigma$ over a **short window** (1s–10s returns, **not** daily variance!) and fold your hedging horizon $H$ and bankroll $W$ into $\lambda = \frac{\gamma (H / \Delta t)}{2W}$ (`uint32` scaled by $10^6$).
- **Missing inputs.** The reference maker policy closes the affected token and its category when inventory or an active offset depends on the mark. Missing hedge inputs affect their own categories. The taker policy sets its category restrictions independently.

---

## 5. How Parameters Interact (Overlapping Levers)

Tune related parameters together so you don't accidentally over-defend (zero fills) or under-defend (toxic fills):

- **Effective quote width:** `bid_spread_bps` + `ask_spread_bps` + `category_spread_bps` (2× on same-category) + `pair_spreads_bps` + block age × `widen_per_block_bps` + `volume_rate_bps_per_1000_usd` + `wrapper_coeff` + Kelly `lambda * Σ` + `DEFENSE_CONFIG`.
- **Adverse-selection defense:** Tighter `cadence.regular.*` / `cadence.fastlane.*`, higher `widen_per_block_bps`, tighter `max_age_blocks` & `stale_valuation_ms`, tighter `max_price_tx_age_blocks` (keep `<= max_age_blocks`), and `DEFENSE_CONFIG`.
- **Tail-risk / depeg protection:** Combine soft Kelly skew (`lambda`) with hard physical ceilings (`TOKEN_CAP`, `CATEGORY_CAP`), sliding wrappers (`wrapper_kind = 2`), `stale_position_ms`, and lending health ladders.
- **MON gas cost:** **Monad charges `gas_limit`, not `gas_used`.** Keep `auto_gas_headroom_pct` tight enough to avoid wasting MON without causing OOG reverts, and balance `max_blocks` against `widen_per_block_bps`.

---

## 6. Inventory Caps & Rebasing xStocks

- **Gross physical ceilings:** `TOKEN_CAP` (raw token units) and `CATEGORY_CAP` (USD WAD) count **physical holdings inside `PropAMM`** — they never subtract hedges or target holdings.
- Quoting and settlement use the same packed caps. Settlement can still fail if inventory changes after the quote.
- **Native MON + WMON:** Native MON counts toward WMON's `CATEGORY_CAP` and Kelly exposure, not WMON's ERC-20 `TOKEN_CAP`.
- **Always fund with `depositToken` (or call `syncInventory`):** Non-endpoint category members read Page 0's `INVENTORY` ledger; raw transfers without `syncInventory` are invisible to shared-category caps and Kelly math.
- **Rebasing xStocks** (`is_rebasing = true`) store immutable shares in `S.INVENTORY` and their multiplier in `S.MULTIPLIER` on MIP-8 Page 0. Swaps, quotes and `takerPricingContext` verify each traded xStock's live `getCurrentMultiplier()` against the stored value. A mismatch reverts with `"xstock: multiplier stale"`. EIP-1153 transient storage caches successful checks within the transaction. Valuing other xStocks uses Page 0 without external calls.
- **Multiplier updates** reach `carlo-bot` through execution-event storage writes (`0x106`, `0x10b`, `0x10c`) and `MultiplierScheduled` or `MultiplierUpdated` logs. The RPC path seeds the state at boot or resync and follows logs via `eth_newFilter`. Incomplete updates and active mismatches pull the affected sides. A multiplier change invalidates pre-rebase valuations.
- **Multiplier sync** requires updater access and verifies each expected multiplier against the issuer. When a multiplier changes, `syncMultipliers` clears the token's side bits and rescales its stored price by `oldMultiplier / newMultiplier`. The atomic `syncMultipliersAndPushPrices` publishes fresh prices and sides. Both paths advance the sequence by 16 on a change, skipping zero, to invalidate pending pre-rebase price updates.
- **xStock settlement** checks each maker transfer separately. A nominal transfer of `amount` moves exactly `floor(amount × 1e18 / multiplier)` shares. The displayed token balance can change by less than `amount`. The measured `sharesOf` change must match the expected direction and share count. The maker records the physical change and checks the resulting inventory against the caps.
- **Moose funding** uses the same nominal dust allowance in Rust and Solidity. The taker trims excess input shares before the exact debit when necessary and sweeps residual shares back to `PropAMM` after the swap.

---

## 7. Onchain Execution Defenses (`DEFENSE_CONFIG`, Slot 3)

New pools start with execution friction disabled and all fields zero. Existing pools retain their settings. The admin calls `PropAMM.setDefenseConfig(...)` with the complete configuration. To charge friction, set `enabled` and enable the desired checks. Set FastLane friction in 0.01 bp units. For priority fees, supply three nondecreasing ratio thresholds in bps, the friction for each tier and the zero-base-fee amount. A same-block discount requires a positive divisor and an amount to subtract after division, which can be zero.

These example values are opt-in. They affect swap settlement only. Displayed quotes exclude execution friction.

| Field | Example | Effect |
| --- | --- | --- |
| `enabled` | `true` | Master toggle |
| `fastlaneEnabled` / `fastlaneFrictionUnits` | `true` / `1200` (`12 bp`) | Charges `12 bp` when a gas-bounded `STATICCALL` probe to `FastLaneAuctionHandler.flashExecutionBid` reverts with `RelayUnapprovedReentrancy()` (confirming FastLane is active on the current call stack without cross-pool warm-address false positives) |
| `priorityFeeEnabled` + 3 tiers | `>0.5x` → `6 bp`, `>1.0x` → `8 bp`, `>1.5x` → `12 bp` | Taxes high `priorityFee / baseFee` transactions when FastLane wasn't triggered |
| `zeroBaseFeeFrictionUnits` | `1200` (`12 bp`) | Applied when `block.basefee == 0` and `tx.gasprice > 0` |
| `sameBlockDiscountEnabled` / `Divisor` / `Subtract` | `true` / `4` / `100` (`1 bp`) | When `postedBlock == block.number`, discounts friction to `max(0, friction / 4 - 1 bp)` (`12 bp → 2 bp`) |

---

## 8. Automated Lending Maintenance (`[lending]`)

Disabled by default (`lending.enabled = false`). When enabled, the least-privilege `lendingManager` EOA runs up to 5 strictly ordered phases per `check_interval_secs`, re-reading canonical onchain state between phases:

1. **Emergency liquidation defense:** Below `critical`, repays debt or posts idle collateral (bypassing `min_idle_collateral_usd`).
2. **Target debt repayments.** Repay debt above `target_borrows_usd` by at least `min_debt_delta_usd`. Omitting a target leaves routine repayment unmanaged. An explicit zero requests full repayment. Protective maintenance runs separately.
3. **Warning & pre-borrow collateral top-ups:** Tops up collateral from idle balances (or cross-venue surplus if enabled).
4. **Target borrows:** Blocked below `hard_stop`; otherwise borrows strictly within confirmed onchain headroom.
5. **Excess collateral withdrawal:** Pulls surplus collateral back to `PropAMM` for quoting when above `excess_withdraw`.

Both Neverland (`health_factor`) and Euler (`coverage`) enforce:
$$1.0 < \text{hard\_stop} \le \text{critical} \le \text{warning} \le \text{target} \le \text{excess\_withdraw}$$

Every lending tx immediately triggers a Lane 2 `pushRiskParams` refresh.

---

## 9. Critical Loss-of-Funds Checklist

| Hazard | Consequence |
| --- | --- |
| Wrong `fixed_price_usd`, `monte_valuation_key`, or `decimals` | Pool quotes at the wrong price and is drained in one block. |
| Wrong `monte_position_unit_scale` or double-counted `borrows_mode = "both"` | Kelly exposure skews or hides real directional risk. |
| Raw ERC-20 deposit without `depositToken` / `syncInventory` | Shared-category caps and Kelly math ignore the new balance. |
| Sliding wrapper $I \cdot c \cdot r / T \ge 1$ | Every swap selling that wrapper reverts until reconfigured. |
| Large `max_age_blocks` with low `widen_per_block_bps` | Bot outage leaves tight stale quotes open to arbitrageurs. |
| `admin` key on hot bot server or untrusted `takerContract` | Full inventory drain in a single transaction. |
