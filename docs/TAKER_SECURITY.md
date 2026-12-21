# Taker Contract Security Guide

> **CRITICAL SECURITY WARNING**
>
> **ONLY set a contract that is 100% controlled by YOU and ONLY accessible by YOU as `takerContract`.**
>
> By default, `takerContract` is `address(0)` (completely disabled). Once you call
> `PropAMM.setTakerContract(address)`, that contract is empowered to pull **ALL** ERC-20
> tokens and native MON held inside your `PropAMM` proxy.

## Why This Matters

Your `PropAMM` contract holds live market-making inventory. To let your own arbitrage,
hedging, or rebalancing strategies share that same capital pool — and update onchain
inventory and maker quotes atomically just like ThogAMM — `PropAMM` exposes privileged
`onlyTaker` callbacks:

- `takerBorrowInventory(address token, uint256 amount, address to)`
- `takerBorrowNative(uint256 amount, address payable to)`
- `takerUnwrapWmon(uint256 amount)` / `takerWrapNative(uint256 amount)`
- `takerReconcileInventory(address[] calldata tokens)`
- `takerPushPrices(bytes calldata packedPrices)`

All 6 `onlyTaker` hooks are protected by `nonReentrantTakerHook` (blocking nested hook re-entry inside an active `executeTaker` session and acquiring the global `ReentrancyGuardTransient` lock on direct calls) and revert whenever `shadowMode == true`. Still, any caller who can trigger your `takerContract` to invoke `takerBorrowInventory` or `takerBorrowNative` can **drain 100% of your PropAMM's inventory in a single transaction**.

## Mandatory Rules Before Calling `setTakerContract`

1. **Leave it blank (`address(0)`) until you have built and audited your own taker contract.**
2. **Exclusive ownership & caller authentication:** Every state-changing entrypoint on your
   taker contract MUST restrict `msg.sender` exclusively to:
   - Your own `PropAMM` proxy address (when invoked through `PropAMM.executeTaker` or
     `PropAMM.executeTakerWithPrices`), AND/OR
   - Your own strictly controlled admin / approved searcher EOAs.
3. **NEVER set any third-party contract** — never set an aggregator router, DEX router,
   multicall contract, smart wallet with untrusted modules, or shared vault as `takerContract`.
4. **No arbitrary external call forwarding to untrusted callers:** If your taker contract
   executes arbitrary swap calldata (e.g., against external DEXs), make sure only your
   authenticated addresses can supply that calldata, and enforce post-trade slippage/profit
   checks before returning.
5. **Callback safety:** If your taker contract implements DEX flash-swap or Uniswap v3/v4
   callbacks, validate that the callback caller is the expected active pool/PoolManager —
   otherwise an attacker could invoke your callback directly to trigger `takerBorrowInventory`.
6. **Emergency revocation:** Your admin key can immediately disable taker access at any time
   with `PropAMM.setTakerContract(address(0))` or pause the entire PropAMM with
   `PropAMM.setPaused(true)`.

## Recommended Execution Patterns

### Pattern A: `PropAMM.executeTaker` / `PropAMM.executeTakerWithPrices` (Recommended)

An approved updater EOA (or FastLane `fastLaneCall`) invokes `PropAMM.executeTaker(tokensTouched, takerCalldata)`
or `PropAMM.executeTakerWithPrices(tokensTouched, takerCalldata, packedPrices, takerGasLimit)`.

- `PropAMM` holds `nonReentrant`, calls `takerContract.call(takerCalldata)`, and **automatically**
  reconciles every token in `tokensTouched` plus every token touched via `takerBorrowInventory` /
  WMON wrap/unwrap into the Page 0 inventory ledger (`S.INVENTORY`), emitting `MakerInventoryUpdated`,
  `MakerWmonBalanceCheckpoint`, and `NativeBalanceCheckpoint`.
- Maker quotes and Kelly risk skew update immediately in the same transaction.

### Pattern B: Direct Taker-Initiated Execution

Your authenticated EOA calls your `takerContract` directly. Your `takerContract`:

1. Pulls input inventory via `PropAMM.takerBorrowInventory(tokenIn, amountIn, address(this))`.
2. Executes trades on external venues and transfers proceeds back to `PropAMM`.
3. Calls `PropAMM.takerReconcileInventory(touchedTokens)` so the onchain ledger and maker
   quotes immediately reflect the new balances.
4. Optionally calls `PropAMM.takerPushPrices(packedPrices)` in the same transaction.

## Built-In Reference Implementation: `PropAMMMooseTaker`

This repo includes an optional, maximally simple reference taker contract —
[`contracts/src/PropAMMMooseTaker.sol`](../contracts/src/PropAMMMooseTaker.sol) — built specifically
for Pattern A (`PropAMM.executeTaker` / `PropAMM.executeTakerWithPrices`) using Moose's adaptive
onchain router (`MooseAggregator.swapDirect`):

- **Dedicated per-pool deployment & 2-step admin:** Deploy **your own** instance via
  `contracts/script/DeployMooseTaker.s.sol` with immutable `PROP_AMM` (your proxy), immutable
  `MOOSE_AGGREGATOR` (verified against `GET https://api.moose.trade/v1/config`), and your `admin`
  (2-step `transferAdmin` / `cancelAdminTransfer` / `acceptAdmin`, `nonReentrant` on swaps and rescue).
  **Never share a `PropAMMMooseTaker` instance across different pools or users.**
- **Strict `onlyPropAMM` execution:** `executeMooseSwapCalldata` and `executeMooseSwap` revert
  unless `msg.sender == PROP_AMM`, so execution is strictly gated by your PropAMM's approved
  `updaters` (or FastLane callback originating from an approved updater).
- **Exact Maker risk & cap math onchain + automatic Page 0 reconciliation:** Reads
  `PropAMM.takerPricingContext(tokenIn, tokenOut)` to compute live Kelly covariance leans,
  volume-rate costs, wrapper entry/exit curves, and `TOKEN_CAP` / `CATEGORY_CAP` limits before
  borrowing inventory, executes verbatim EIP-191 signed `MooseAggregator.swapDirect` calldata, resets
  ERC-20 approval to `0`, sweeps all output tokens and residual input dust strictly back to
  `PROP_AMM`, enforces `received >= max(liveMinAmountOut, plannedMinAmountOut)`, and automatically
  calls `takerReconcileInventory([tokenOut])` so Page 0 inventory stays exact even if `tokensTouched`
  omitted `tokenOut`.
- **Onchain `minAmountOut` vs. offchain fire gate:** Because Monad charges gas regardless of revert,
  onchain `minAmountOut` excludes sunk inclusion gas so any economically profitable fill succeeds,
  while the Rust backend's `[taker]` loop enforces `required_surplus_gas_multiplier` and applies
  `taker_volume_buffer` before broadcasting.

If you are building your own custom `TakerPlanner` / `Strategy` and bespoke Solidity `takerContract` (for non-Moose venues or direct CLOB/AMM routing), see [`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md#5-companion-solidity-blueprint-bespoke-onchain-takercontract).
