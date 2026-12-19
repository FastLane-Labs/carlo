# Risk & Quoting Model

This document explains the complete pricing, inventory, covariance, wrapper, cap, execution-defense, cadence, and lending-maintenance risk model of `monte-prop-amm`.

For per-field defaults, hard min/max bounds, dependencies, tuning effects, and misconfiguration warnings for every TOML key, see the annotated reference in [`config/prop_amm.example.toml`](../config/prop_amm.example.toml).

---

## 1. Architecture: Onchain State vs. Offchain Publisher

Every quote and swap executes entirely against `PropAMM`'s single Monad MIP-8 storage page (`slots 1..127`; see [`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md)). State arrives through four distinct channels:

| Channel | Signer Role | Onchain Entrypoints | What It Controls |
| --- | --- | --- | --- |
| **Lane 1: Prices & Sides** | `updater` (rotated hot EOAs) | `pushPrices(bytes)` (direct or via FastLane) | Token fair values (USD), active bid/ask side bits, `postedBlock`, `validUntilBlock` replay expiry |
| **Lane 2: Risk Policy** | `updater` | `pushRiskParams(bytes)` | `lambda`, `maxAge`, `widenPerBlock`, per-token bid/ask spreads & `volumeRate`, per-category spread, external offset, anchor token, PSD covariance matrix, pair spreads |
| **Lane 3: Wrappers** | `updater` | `pushWrapperParams(bytes)` | Per-token `wrapperKind` (`0/1/2`), `wrapperCoeff`, `wrapperRefundPermille`, per-category `wrapperTargetUsd` |
| **Admin Policy** | `admin` (cold / multisig) | `setInventoryCaps`, `setDefenseConfig`, `setTokenEnabled`, `setPairEnabled`, `setNativeBidReserveFloor` / `setNativeBidReserveTarget`, `setTakerContract`, `depositToken` | Gross token/category caps, execution defenses, token/pair enablement, MON reserve floor/target, taker contract |
| **Maintenance** | `gasRefiller` / `lendingManager` / `updater` (or permissionless) | `refillUpdaters`, `maintainNativeReserve`, Neverland/Euler calls, `syncMultipliers` (permissionless), `syncInventory` | EOA gas funding, WMON/MON reserve balance, borrow/collateral health, xStock share multipliers, balance reconciliation |

---

## 2. End-to-End Swap Quote Waterfall

For an exact-input swap of `amountIn` of `tokenIn` (category $c_{\text{in}}$) for `tokenOut` (category $c_{\text{out}}$), `PropAMMRoutingMath.quote` + `PropAMMQuoteCache` + `PropAMMInventoryCaps` apply the following ordered pipeline:

1. **Eligibility & Freshness Gates**
   Swap/quote fails if the pool is paused, not `ENABLED`/`RISK_READY`/`WRAPPER_READY`, either token lacks `tokenEnabled`/`tokenRiskReady`/`tokenWrapperReady`, the directed pair `(tokenIn, tokenOut)` is disabled, `tokenIn`'s live bid bit or `tokenOut`'s live ask bit is off, `block.number - postedBlock > maxAge`, or either price is zero.
2. **Conservative Rounding & Dust**
   - `priceIn` uses the packed lower bound; `priceOut` adds `+1` mantissa ULP (always rounding conservatively in the AMM's favor).
   - For rebasing xStocks (`is_rebasing = true`), `transferDust = max(2, ceil(multiplier / 1e18))` is subtracted from `amountIn` before pricing and from `amountOut` after defenses to prevent share-floor truncation loss. Non-rebasing tokens have `0` dust.
   - `notionalUsd = (amountIn - inputDust) * priceIn / 10^decIn`.
3. **Linear Spread + Block-Age Widening**
   All additive spread components are summed in `0.01 bp` units (`100` units = `1 bp`, hard cap `< 100%` / `1_000_000` units):
   $$\text{spread} = \text{bidSpread}_{\text{in}} + \text{askSpread}_{\text{out}} + \text{catSpread}_{c_{\text{in}}} + \text{catSpread}_{c_{\text{out}}} + (\text{block.number} - \text{postedBlock}) \cdot \text{widenPerBlock} + \text{pairSpread}(\text{in}, \text{out})$$
   $$\text{available}_1 = \text{notionalUsd} \cdot (1 - \text{spread})$$
   > **Note on same-category swaps:** When $c_{\text{in}} = c_{\text{out}}$ (e.g., `aUSD -> USDC`), `catSpread` is added **twice** (once for the input token's category and once for the output token's category).
4. **Portfolio Kelly Covariance Penalty** *(only when `lambda > 0` AND $c_{\text{in}} \neq c_{\text{out}}$)*
   $$\text{available}_2 = \text{available}_1 - \text{penalty}(\text{notionalUsd})$$
   Exact formula in Section 4. Skipped completely on same-category swaps.
5. **Quadratic Volume Size Fee** *(charged on `tokenIn` only)*
   $$\text{volumeCost} = \left\lceil \frac{\text{notionalUsd}^2 \cdot \text{volumeRateUnits}}{10^{27}} \right\rceil = \text{notionalUsd} \cdot \left(\frac{\text{volume\_rate\_bps\_per\_1000\_usd}}{10{,}000} \cdot \frac{\text{notionalUsd}}{\$1{,}000}\right)$$
   $$\text{available}_3 = \text{available}_2 - \text{volumeCost}$$
   - Average fee rate grows linearly with trade notional (at `1.0 bp / $1,000`: `$1k` pays `1 bp` avg, `$10k` pays `10 bp` avg).
   - Marginal fee rate at the trade edge is **2×** the average rate (`20 bp` at `$10k`).
   - Uses **only `tokenIn`'s `volume_rate_bps_per_1000_usd`** (never `tokenOut`'s) and is **inventory-independent**.
6. **Token Wrapper Entry Cost & Exit Refund**
   - `tokenIn` wrapper entry cost is subtracted: $\text{budget} = \text{available}_3 - \text{entryCost}(\text{notionalUsd})$.
   - `tokenOut` wrapper exit cost/refund is solved via `outputForBudget(budget)` (Section 3), yielding `outputUsd`, then `amountOut = floor(outputUsd * 10^decOut / priceOut)`.
7. **Onchain Execution Defenses (`DEFENSE_CONFIG`, slot 3)** *(swaps only; NOT applied on `makerQuoteExactInput`)*
   $$\text{amountOut}_{\text{final}} = \text{amountOut} \cdot (1 - \text{executionFriction}) - \text{outputDust}$$
8. **Gross Inventory Caps (`TOKEN_CAP` & `CATEGORY_CAP`)**
   Enforced at **90%** on quotes (`makerQuoteExactInput` / `makerLimits`) and **100%** on swap settlement (Section 6).

---

## 3. Categories vs. Token Wrappers

This is the core structural distinction inherited from ThogAMM. Understanding it prevents double-charging spreads, misconfigured caps, and unexpected reverts.

### Why Both Concepts Exist

- A **Category** represents an **economic risk factor** (a single underlying market exposure, e.g., USD, BTC, ETH, MON, SPY).
  - Net inventory across *all* tokens in a category is summed together for Kelly covariance exposure $E_c$ and for `CATEGORY_CAP`.
  - External hedges/debts/targets (`externalOffset`, `target_anchor_units`, Neverland/Euler borrows, Monte offchain shorts) are tracked **per category** in the category's `anchor_symbol` units.
  - Swaps **between two tokens in the same category** (e.g. `aUSD <-> USDC`, `WBTC <-> cbBTC`) create **zero net economic risk** in that factor, so they **skip Kelly covariance penalty** and **net out in `CATEGORY_CAP`**.
- A **Token Wrapper** represents **token-specific settlement, redemption, liquidity, or depeg friction** for a secondary token *inside* a category (e.g., `aUSD` or `USDT0` inside the USD category anchored by `USDC`, or `WBTC` inside the BTC category anchored by `cbBTC`).
  - Rather than forcing `WBTC` into its own separate category (which burns covariance/category slots, loses shared BTC inventory netting, and fails to credit traders who *reduce* `WBTC` inventory back toward `cbBTC`), a wrapper keeps `WBTC` inside the BTC category while pricing its wrapper-specific inventory concentration independently.

> **Blank-slate simplicity:** If you do not list multiple wrappers of the same asset, assign **one token per category** (`category = 0, 1, 2, ...`) and leave every token at `wrapper_kind = 0`, `wrapper_coeff = 0.0`, `wrapper_refund_permille = 0`, and `wrapper_target_usd = 0.0`. The wrapper lane becomes a complete no-op.

### Wrapper Curves (`wrapper_kind = 0, 1, 2`)

| `wrapper_kind` | Meaning | Entry Cost (receiving tokenIn) | Exit Effect (selling tokenOut) | Typical Use |
| --- | --- | --- | --- | --- |
| **`0` (None)** | Canonical warehouse asset | `0` | `0` | `USDC`, `cbBTC`, `WETH`, `WMON`, xStocks, or any 1-token category |
| **`1` (Fixed)** | Flat proportional fee $c$ (`0 <= c < 1.0`) | $V \cdot c$ | $\text{outputUsd} = \frac{\text{budget}}{1 + c}$ (charges $c$ on exit too; no refund) | Secondary token with a constant wrap/unwrap or mint/redeem fee (e.g. `0.0005` = 5 bp) |
| **`2` (Sliding)** | Inventory-proportional quadratic curve using category $T = \text{wrapper\_target\_usd} > 0$ | $\frac{c}{2T} V (2 I_{\text{in}} + V)$ | **Credits back** $\frac{r}{1000}$ of the curve (`exitSlope` $= \frac{c \cdot r}{T}$) up to $I_{\text{out}}$ | Secondary wrapper (`aUSD`, `USDT0`, `WBTC`) that becomes progressively costlier to accumulate and offers a partial rebate when traders remove it |

#### Sliding Wrapper Math & Calibration (`wrapper_kind = 2`)

Let $I$ be the pool's current USD balance of the secondary wrapper, $T =$ `wrapper_target_usd`, $c =$ `wrapper_coeff`, and $r =$ `wrapper_refund_permille / 1000`.

- **Marginal entry fee rate** at wrapper inventory $u$ is linear in $u$:
  $$\text{marginal\_entry\_rate}(u) = c \cdot \frac{u}{T}$$
- **Total entry cost** for receiving $V$ USD of the wrapper (raising inventory from $I$ to $I + V$) is the integral:
  $$\text{entryCost}(V) = \int_{I}^{I+V} \frac{c}{T} u \, du = \frac{c}{2T} V(2I + V)$$
- **Exit refund** when selling $U \le I$ USD of the wrapper out of the pool (lowering inventory from $I$ to $I - U$) credits back fraction $r$ of the integrated area:
  $$\text{exitCredit}(U) = \frac{c \cdot r}{2T} U(2I - U)$$
  The contract inverts `U - exitCredit(U) = budget` via `outputForBudget` (`sqrtDiscriminantCeil`), giving the trader more `tokenOut` (improving quote competitiveness to rebalance the wrapper down) without ever refunding more than the pool charged on entry (as long as $r \le 1.0$; in practice keep $r \le 0.5$–$0.8$ to avoid round-trip rebate gaming and leave rebalancing profit).

**How to calibrate `wrapper_coeff` from a target marginal fee:**
If you want a marginal entry fee of $f_{\text{bps}}$ when wrapper inventory reaches weight $w = I / T$ of `wrapper_target_usd`:
$$\text{wrapper\_coeff} = \frac{f_{\text{bps}} / 10{,}000}{w}$$

*Worked example (`aUSD` in USD category):*
- Category 0 (`USDC` canonical with `wrapper_kind = 0`, `aUSD` secondary with `wrapper_kind = 2`), `wrapper_target_usd = 500_000`.
- Desired friction: `12 bp` marginal fee when `aUSD` reaches `25%` of `$500k` (`$125k`):
  `wrapper_coeff = (12 / 10_000) / 0.25 = 0.0048`, `wrapper_refund_permille = 500` (`50%` rebate on exit).
- At `I = $100k` (`w = 0.20`):
  - Marginal entry fee is `0.0048 * 0.20 = 9.6 bp`. Buying `$25k` more `aUSD` (moving `$100k -> $125k`) charges the average of `9.6 bp` and `12.0 bp` = **`10.8 bp`** (`$27.00`).
  - Selling `$25k` of `aUSD` back out (moving `$100k -> $75k`) credits back `50%` of the average of `9.6 bp` and `7.2 bp` = **`+4.2 bp`** (`$10.50` better quote than fair minus spreads).

> **CRITICAL REVERT BOUNDARY (`maker: nonpositive wrapper value`):**
> On exit, the contract requires marginal exit refund $< 100\%$:
> $$\frac{I}{T} \cdot c \cdot \frac{\text{wrapper\_refund\_permille}}{1000} < 1$$
> If wrapper inventory $I$ ever exceeds $\frac{T}{c \cdot r}$ (for instance, due to an oversized direct deposit or huge `wrapper_coeff`), **every quote and swap selling that wrapper out reverts** until `wrapper_coeff`/`wrapper_refund_permille` is lowered, `wrapper_target_usd` is raised, or inventory is withdrawn. Always set the wrapper's onchain `TOKEN_CAP` well below $\frac{T}{c \cdot r}$.

---

## 4. Portfolio Kelly Covariance Risk & Exposure Netting

When `risk.lambda > 0` and a trade crosses categories ($c_{\text{in}} \neq c_{\text{out}}$), the AMM charges a mean-variance (Kelly) inventory risk penalty.

### Net Category Exposure $E_c$

For each category $c$, the contract computes net USD exposure:
$$E_c = \text{externalOffset}_c \cdot P_{\text{anchor}(c)} + \sum_{i \in c} \text{bal}_i \cdot P_i$$

- For WMON's category, native `address(this).balance` (MON) is automatically added to WMON's token balance.
- `externalOffset_c` is computed by `prop-amm-bot` (in anchor token units, wire-encoded as signed micro-units `int64`, i.e., `1e6` per token unit) and published on Lane 2 (`pushRiskParams`):
  $$\text{externalOffset}_c = -\text{target\_anchor\_units}_c - \text{onchain\_debt}_c + \text{onchain\_collateral}_c + \text{offchain\_position}_c$$
  - **`target_anchor_units`** (positive = desired long holding): subtracted so holding your target inventory produces $E_c = 0$ (zero inventory skew penalty).
  - **`onchain_debt`** (Neverland variable debt + Euler vault debt, always $\ge 0$, converted to anchor units via relative USD valuation when `borrows_mode` is `onchain` or `both`): subtracted because borrowing tokens makes your net economic position shorter.
  - **`onchain_collateral`** (posted Neverland aToken + deduplicated Euler collateral vault assets, converted to anchor units when `borrows_mode` is `onchain` or `both`): added back because supplying collateral moves tokens out of the pool's wallet while preserving economic ownership.
  - **`offchain_position`** (signed Monte strategy position $\times$ `monte_position_unit_scale` when `borrows_mode` is `offchain` or `both`): **negative** for a CEX/perp short, **positive** for an offchain long; added directly.
  - *Sanity check:* Pool holds `+100 WETH`, `target_anchor_units = 0`, perp short `-100 ETH` (`offchain_position = -100`) ⇒ `externalOffset = -100` ⇒ $E_{\text{ETH}} = (-100 + 100) \cdot P_{\text{ETH}} = \$0$ (delta-neutral).

### Penalty Formula & Zero Floor

A trade of $V = \text{notionalUsd}$ increases category $c_{\text{in}}$ exposure by $+V$ and reduces $c_{\text{out}}$ by $-V$. The change in portfolio variance $\Delta \text{Var}$ (in $\text{USD}^2$) is:
$$\Delta \text{Var} = V^2 \left(\Sigma_{\text{in},\text{in}} + \Sigma_{\text{out},\text{out}} - 2\Sigma_{\text{in},\text{out}}\right) + 2V \sum_{c=0}^{C-1} E_c \left(\Sigma_{\text{in},c} - \Sigma_{\text{out},c}\right)$$
$$\text{penalty} = \max\left(0,\; \lambda \cdot \Delta \text{Var}\right)$$

Key properties:
1. **Strictly floored at zero:** Risk-reducing trades ($\Delta \text{Var} < 0$) pay **`0` penalty** rather than receiving a negative-spread subsidy. This guarantees the AMM never quotes through fair value due to an extreme inventory skew or stale external offset; risk reduction wins flow simply because competing risk-increasing directions pay positive penalty.
2. **PSD requirement:** `pushRiskParams` enforces that $\Sigma$ is symmetric positive semi-definite onchain (`covariance` diagonal $\ge 0$ and pairwise variance $\ge 0$, full PSD check).
3. **Wire scaling & horizon choice:**
   - Each $\Sigma_{ij}$ is encoded as `int16` ticks of $10^{-9}$ (`[-32768, 32767] / 1e9`).
   - The **maximum encodable variance** is $3.2767 \times 10^{-5}$, corresponding to $\sigma \approx 57.2\text{ bps}$ per covariance time unit. **Do NOT enter daily variance** (5% daily vol is $\sigma^2 = 2.5 \times 10^{-3}$, which fails `check-config`!).
   - Because only the product $\lambda \cdot \Sigma$ enters the penalty, express $\Sigma$ over a **short time unit** (e.g., 1-second or 10-second return covariance, where crypto $\sigma^2 \in [10^{-8}, 5 \times 10^{-6}]$ encodes cleanly with high resolution) and fold your hedging horizon $H$ and bankroll $W$ into $\lambda = \frac{\gamma \cdot (H / \Delta t)}{2 W}$ (units: $\text{USD}^{-1}$, `uint32` scaled by $10^6$, range `[0, 4294.967295]`).
   - *Quick calibration check:* With $\Sigma_{\text{ETH,ETH}} = 2 \times 10^{-6}$ (`2000` ticks, $\approx 14\text{ bps}$ 1-minute vol), $E_{\text{ETH}} = +\$100{,}000$, trade $V = \$10{,}000$ selling more ETH into the pool (`ETH -> USDC`): $\Delta\text{Var} = (10^4)^2(2\times 10^{-6}) + 2(10^4)(10^5)(2\times 10^{-6}) = 200 + 4{,}000 = 4{,}200\text{ USD}^2$. At $\lambda = 0.001$, penalty is $\$4.20$ (`4.2 bps` on `$10k`). At $\lambda = 0.01$, penalty is $\$42.00$ (`42 bps`).

### Fail-Closed Valuation & Hedge Dependency Rules

The publisher enforces strict fail-closed dependency propagation so broken feeds never leak into active quotes:

- **No `$1` fallback:** An unpriced or stale token (`age > stale_valuation_ms`) keeps its last valid onchain mark (never fabricated `$1`) and has its own bid/ask bits turned off immediately via the urgent lane.
- **Category & covariance propagation:** If that unpriced token holds nonzero inventory or anchors a nonzero `externalOffset`, the bot disables sides for **every token in its category**, and if `lambda > 0`, **every category with nonzero covariance** to it.
- **Stale offchain hedge cutoff & immediate hedge updates:** When `lambda > 0` and `borrows_mode` is `offchain` or `both`, if any token's `monte_position_instrument` is missing or older than `stale_position_ms`, the bot immediately pulls quotes for that category and all covariance-linked categories (and holds `pushRiskParams`). Valid offchain position changes trigger an immediate `pushRiskParams` (1s min spacing, acknowledged only after confirmation) rather than waiting for the periodic risk timer.
- **Onchain debt/collateral RPC failure:** Fails closed (aborts `pushRiskParams` rather than zeroing debt). Neverland reserves unlisted on Neverland (`getReserveTokensAddresses == 0`) cleanly resolve to `0` debt, and Euler balances are read via `getEulerVaultBalances()` without calling `accountLiquidity()` / Euler oracles.

---

## 5. Overlapping Forces: How Multiple Parameters Produce the Same Effect

Many economic outcomes in `PropAMM` are governed by **multiple independent levers** that stack together. Tuning one knob without accounting for the others can leave you over-defended (zero volume) or under-defended (toxic fills):

| Desired Outcome / Risk | Parameters That Push In The Same Direction | Interaction & Pitfall Examples |
| --- | --- | --- |
| **Wider effective quote / lower fill rate** | `bid_spread_bps`, `ask_spread_bps`, `category_spread_bps`, `pair_spreads_bps`, `widen_per_block_bps` × block age, `volume_rate_bps_per_1000_usd`, `wrapper_coeff` (`kind=1/2`), `lambda` + `covariance_row`, `DEFENSE_CONFIG` | - On `aUSD -> USDC` (same category), `category_spread_bps` is charged **twice**. If you put 5 bp in `category_spread_bps`, same-category swaps start at 10 bp before token/pair spreads.<br>- `spread_move_pct` scales against each token's tightest effective one-way quote spread across enabled pairs (including `pair_spreads_bps`, `category_spread_bps`, and counterparty spreads), so adding wide pair spreads naturally relaxes relative-move cadence on that pair.<br>- Stacking high `volume_rate_bps_per_1000_usd` + high `lambda` + `wrapper_kind=2` adds three separate quadratic terms on large swaps. |
| **Protection against stale-quote arbitrage (adverse selection)** | Tighter `cadence.regular.*` (`max_blocks`, `price_move_bps`, `spread_move_pct`), tighter `cadence.fastlane.triggers.*` + higher `bid_mon` / `pga_priority_fee_pct_of_base_fee`, faster `head_poll_ms` & `eval_interval_ms`, higher `widen_per_block_bps`, lower `max_age_blocks`, lower `stale_valuation_ms`, tighter `max_price_tx_age_blocks`, stricter `DEFENSE_CONFIG` | - Raising `widen_per_block_bps` widens quotes during quiet 1–2 block gaps between `max_blocks` heartbeats; reducing `max_blocks` keeps quotes fresh at higher gas cost.<br>- `max_price_tx_age_blocks` prevents a mempool-stalled price tx from landing late and reopening an expired market; if set larger than `max_age_blocks`, stale updates could briefly revive a halted book.<br>- `DEFENSE_CONFIG` penalizes high-priority / FastLane searchers *on swap settlement* without worsening displayed `makerQuoteExactInput` quotes for normal retail aggregators. |
| **Inventory / depeg / blow-up protection** | Onchain `TOKEN_CAP` & `CATEGORY_CAP`, `lambda` + `covariance_row`, `wrapper_kind = 2` (`wrapper_coeff`, `wrapper_target_usd`), `stale_position_ms`, lending `critical`/`warning`/`target` ladders | - `TOKEN_CAP`/`CATEGORY_CAP` are **hard physical ceilings** that ignore external shorts/hedges; `lambda` is a **soft continuous price skew** on *net* hedged exposure.<br>- If you rely only on `lambda` with `borrows_mode = "offchain"` and set `TOKEN_CAP` to infinity, a sudden depeg or hedge lag can fill the entire pool with a collapsing token before `stale_position_ms` fires. Always pair soft Kelly skew with hard physical caps. |
| **Lower MON gas burn** | Higher `cadence.regular.max_blocks` / `price_move_bps` / `spread_move_pct`, higher `cadence.fastlane.triggers.*` or lower `bid_mon`, lower `priority_fee_pct_of_base_fee` / `pga_priority_fee_pct_of_base_fee`, lower `auto_gas_headroom_pct`, `use_access_list = true` | - **Monad bills `gas_limit`, NOT `gas_used`!** Setting `auto_gas_headroom_pct` to `100%` literally doubles gas spend on every update.<br>- Raising `max_blocks` saves gas, but interacts with `widen_per_block_bps` (older quotes become wider and lose flow to competing AMMs).<br>- Lowering priority fees or FastLane `bid_mon` saves MON per tx, but risks losing landing order during sharp moves (paying far more in adverse selection than the MON saved). |

---

## 6. Gross Inventory Caps, Funding Reconciliation & xStock Multipliers

### Gross Inventory Caps (`TOKEN_CAP` & `CATEGORY_CAP`)
Configured onchain by `admin` via `PropAMM.setInventoryCaps(tokens, tokenLimits, categories, categoryLimits)`:

- **Physical, NOT net:** Caps measure **gross physical holdings inside `PropAMM`**. They NEVER subtract `target_anchor_units`, onchain debt, or offchain shorts. (A `$600k` BTC category cap blocks receiving more BTC once physical BTC in the pool hits `$600k`, even if you are `$600k` short on Hyperliquid.)
- **90% Quote / 100% Settle:** Quotes and `makerLimits` cap at `90%` of the stored limit (`QUOTE_PERCENT = 90`), while swap settlement allows up to `100%`. This 10% buffer absorbs minor price drift or concurrent routing between quote time and execution without spurious reverts.
- **24-bit floating encoding:** Stored as `uint24` (`16-bit mantissa << 8-bit shift`; `type(uint24).max` = unlimited). `TOKEN_CAP` is in raw token base units; `CATEGORY_CAP` is in USD WAD (`1e18` per `$1`).
- **Native MON + WMON:** Native MON on `PropAMM` counts toward WMON's `CATEGORY_CAP` (and Kelly exposure), NOT WMON's ERC-20 `TOKEN_CAP`.
- **Same-category netting:** For `tokenIn.category == tokenOut.category`, `CATEGORY_CAP` checks `otherUsd + (inBal + amountIn)*pIn + (outBal - amountOut)*pOut`, so same-category swaps (e.g., `aUSD -> USDC`) still execute when the category is near cap.
- **Funding reconciliation:** The hot quote path reads physical ERC-20 balance for `tokenIn`/`tokenOut` and the Page 0 `INVENTORY` ledger for *other* tokens in the category. Always fund inventory via `PropAMM.depositToken(token, amount)` — or immediately call `PropAMM.syncInventory([token])` after any direct ERC-20 transfer — otherwise other category members' balances appear as `0` until reconciled!

### xStock Rebasing Multipliers
- xStocks (`is_rebasing = true`) are accounted on Page 0 in **immutable shares** (`sharesOf`) and converted to token amounts via stored `S.MULTIPLIER` (`slots 93..102`).
- Every swap verifies the exact share delta against the stored multiplier and **reverts with `"xstock: multiplier stale"`** if the issuer rebased before `syncMultipliers` ran — preventing arbitrageurs from exploiting a stale share-to-token ratio.
- `prop-amm-bot` polls issuer multipliers every `risk.xstock_sync_interval_secs` and submits `syncMultipliers` automatically when any changes.

---

## 7. Onchain Execution Defenses (`DEFENSE_CONFIG`, Slot 3)

Configured onchain by `admin` via `PropAMM.setDefenseConfig(DefenseConfig)` (packed into Page 0 slot 3; enabled with ThogAMM defaults on deployment):

| Field | Default | Meaning |
| --- | --- | --- |
| `enabled` | `true` | Master toggle for all execution defenses |
| `fastlaneEnabled` / `fastlaneFrictionUnits` | `true` / `1200` (`12 bp`) | Detects whether the FastLane auction contract address is already warm in the transaction (indicating an auction-winning searcher) and applies `fastlaneFrictionUnits` |
| `priorityFeeEnabled` + 3 tiers | `true`; `>0.5x` ⇒ `6 bp`, `>1.0x` ⇒ `8 bp`, `>1.5x` ⇒ `12 bp` | If FastLane wasn't triggered, compares `priorityFee / baseFee` (`(tx.gasprice - block.basefee) / block.basefee`) against `tier3`, `tier2`, `tier1` ratios (in bps: `5000`, `10000`, `15000`) |
| `zeroBaseFeeFrictionUnits` | `1200` (`12 bp`) | Applied when `block.basefee == 0` and `tx.gasprice > 0` |
| `sameBlockDiscountEnabled` / `sameBlockDivisor` / `sameBlockSubtractUnits` | `true` / `4` / `100` (`1 bp`) | When `postedBlock == block.number` (fresh price landed in this block!), discounts friction to `max(0, friction / divisor - subtract)` (e.g., `12 bp -> 2 bp`, `8 bp -> 1 bp`, `6 bp -> 0.5 bp`) |

> **Important:** Defenses apply **only during actual swap execution**, NOT during `makerQuoteExactInput` view calls, so aggregators do not see artificial quotes for normal low-tip retail transactions while high-tip / FastLane toxic backruns are automatically taxed.

---

## 8. Automated Lending Maintenance & Security Roles

### Neverland & Euler Automated Maintenance (`[lending]`)

Disabled by default (`lending.enabled = false`). When enabled, a non-blocking single-flight worker driven by the least-privilege `lendingManager` EOA runs up to 4 strictly ordered phases per `check_interval_secs`, **re-reading pinned canonical onchain state between every phase** and preflighting every action with `eth_call` + `eth_estimateGas`:

1. **Phase 1 — Emergency Liquidation Protection:** If Neverland HF $\le$ `critical_health_factor` or Euler coverage $\le$ `critical_coverage`, immediately repays debt from idle pool balances down to `warning_*`; if insufficient, deposits **all** available idle collateral (**intentionally bypassing `min_idle_collateral_usd`**) toward `target_*`.
2. **Phase 2 — Target Debt Repayments:** Repays any reserve/vault whose debt exceeds `target_borrows_usd` by at least `min_debt_delta_usd` (or full `type(uint256).max` dust-free unwind when target is `0`). Always precedes collateral moves and new borrows.
3. **Phase 3 — Warning & Pre-Borrow Collateral Top-Ups:** If below `warning_*` or a pending target borrow needs more collateral to meet `target_*` + `borrow_headroom_buffer_bps`, deposits idle collateral *above* `min_idle_collateral_usd`. If idle collateral is short and `allow_cross_venue_reallocation = true`, withdraws surplus collateral from another over-collateralized venue sharing the exact same collateral token.
4. **Phase 4 — Target Borrow Increases:** Blocked completely if HF/coverage $\le$ `hard_stop_*`. Otherwise borrows toward `target_borrows_usd` strictly bounded by **live confirmed onchain headroom** (never projected deposits!), respecting `borrow_headroom_buffer_bps`, post-borrow HF/coverage $\ge$ `warning_*`, protocol borrow caps, and pool cash.
5. **Phase 5 — Excess Collateral Withdrawal:** If `allow_excess_collateral_withdraw = true` and no borrow is pending, withdraws collateral back to `PropAMM` (for quoting) when debt is `0` with target `0`, or when HF/coverage $>$ `excess_withdraw_*` (down to `target_*`, creating hysteresis so the bot doesn't churn).

Every successful lending transaction immediately triggers a `pushRiskParams` refresh so updated onchain debt and `lendingSequence` propagate without waiting for `risk_push_interval_secs`.

### Strict Monotonic Health / Coverage Ladder

Both Neverland (`health_factor` = $\frac{\text{collateral} \cdot \text{LT}}{\text{debt}}$) and Euler (`coverage` = $\frac{\text{risk-adjusted collateral value}}{\text{liability value}}$) enforce:
$$1.0 < \text{hard\_stop} \le \text{critical} \le \text{warning} \le \text{target} \le \text{excess\_withdraw}$$

### Least-Privilege Security Roles

Never put the root `admin` key on a hot bot server. Separate operational keys strictly:

| Role | Where Key Lives | Can Do | Cannot Do |
| --- | --- | --- | --- |
| **`admin`** | Cold wallet / multisig | 2-step beacon upgrades (`PropAMMBeacon`, renounce disabled), list/retire tokens, caps, defenses, enable tokens/pairs, set taker & roles, `setMaxUpdaterRefillBalance`, withdraw funds | N/A (full custody authority) |
| **`updater`** | Hot bot (`PROP_AMM_UPDATER_KEYS`) | `pushPrices`, `pushRiskParams`, `pushWrapperParams`, `syncInventory`, `syncMultipliers`, FastLane bids | Withdraw funds, change caps/defenses/taker, borrow |
| **`gasRefiller`** | Hot bot (`PROP_AMM_GAS_REFILLER_KEY`) | `refillUpdaters` (approved updaters only, bounded by `maxUpdaterRefillBalance` [default 250 MON], `unwrapWmonAmount <= totalAmount`, and `nativeBidReserveFloor`), `maintainNativeReserve` | Send MON to arbitrary addresses, over-unwrap WMON, drain WMON beyond per-updater cap, withdraw ERC-20s |
| **`lendingManager`** | Hot bot (`PROP_AMM_LENDING_MANAGER_KEY`) | Neverland/Euler borrow, repay, collateral deposit/withdraw on whitelisted reserves/vaults (new borrows are blocked in `shadowMode`; repays, emergency collateral top-ups, and withdrawals remain enabled for liquidation protection/unwind, and posted collateral stays credited in Kelly `externalOffset`) | Withdraw tokens out of `PropAMM` to external addresses |
| **`takerContract`** | Operator-owned contract (blank by default) | Trade directly against `PropAMM` inventory (updating quotes/inventory atomically) | See [`TAKER_SECURITY.md`](./TAKER_SECURITY.md) — **full inventory custody risk if compromised or externally callable** |

---

## 9. Critical Misconfiguration Hazards (Loss-of-Funds Checklist)

| Misconfiguration | Failure Mode & Consequence |
| --- | --- |
| **Wrong `fixed_price_usd` or mis-mapped `monte_valuation_key` / `decimals`** | Pool quotes at the wrong price (or wrong power of 10) and is drained to `TOKEN_CAP` / zero balance within one block. |
| **Wrong `monte_position_unit_scale` or `borrows_mode`** | `externalOffset` is wrong (or double-counted if `borrows_mode = "both"` includes the same hedge twice), skewing Kelly quotes or masking real inventory risk. |
| **Direct ERC-20 deposit without `depositToken` / `syncInventory`** | Category cap and Kelly risk ignore the deposited balance of non-endpoint category members, allowing the pool to breach `CATEGORY_CAP` or under-price exposure. |
| **Sliding wrapper `I * wrapper_coeff * (refund/1000) / wrapper_target_usd >= 1`** | Every swap/quote selling that wrapper reverts with `"maker: nonpositive wrapper value"`, trapping inventory until reconfigured. |
| **Huge `max_age_blocks` + low/zero `widen_per_block_bps`** | If the bot crashes or RPC stalls, stale quotes remain open and tight until `max_age_blocks` expires, getting swept by arbitrageurs. |
| **Weak `lending.*` thresholds (`critical` too close to `1.0`) or `min_idle_collateral_usd` starved** | Lending positions liquidate during a sharp move before `check_interval_secs` + onchain confirmation can repay or post collateral. |
| **`auto_gas_headroom_pct` too low (reverts) or too high (gas burn)** | Too low causes OOG reverts (`pushPrices` / `pushRiskParams` fail -> stale quotes); too high overpays MON on every block because Monad bills `gas_limit`. |
| **Wildcard NATS with multiple Monte strategies publishing the same key** | Bot detects collision and invalidates the ambiguous key (halting quotes). Always set `allowed_strategy_ids` or per-token `monte_strategy_id`. |
| **Putting `admin` key in hot bot env or setting untrusted `takerContract`** | Server compromise or unguarded taker contract enables immediate drain of all pool inventory. |
