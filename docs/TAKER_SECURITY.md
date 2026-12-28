# Taker Contract Security Guide

[← Back to README](../README.md) · [All Docs](./README.md) · [How It Works](./HOW_IT_WORKS.md)

> **CRITICAL SECURITY WARNING**
>
> **ONLY register a `takerContract` that is 100% owned and callable exclusively by YOU.**
>
> By default, `takerContract` is `address(0)` (disabled). Calling `PropAMM.setTakerContract(addr)` grants `addr` the power to pull **ALL** ERC-20 tokens and native MON from your `PropAMM` proxy.

---

## Why This Matters

To let your active taker strategies share capital with your `PropAMM` — and update inventory and Maker quotes in the exact same transaction — `PropAMM` exposes six privileged `onlyTaker` callbacks:

- `takerBorrowInventory(token, amount, to)` / `takerBorrowNative(amount, to)`
- `takerUnwrapWmon(amount)` / `takerWrapNative(amount)`
- `takerReconcileInventory(tokens)` / `takerPushPrices(packedPrices)`

All six hooks enforce `nonReentrantTakerHook` and revert whenever `shadowMode == true`. Even so, any vulnerability in your `takerContract` that lets an untrusted caller trigger `takerBorrowInventory` or `takerBorrowNative` can **drain 100% of your pool in a single transaction**.

---

## Mandatory Safety Rules

1. **Leave `takerContract = address(0)` until you deploy and verify your own taker contract.**
2. **Strict caller auth:** Every state-changing entrypoint on your taker contract must restrict `msg.sender` strictly to your own `PropAMM` proxy (for `executeTaker*`) and/or your own authenticated EOAs.
3. **Never set a third-party contract:** Never register a DEX router, aggregator, multicall, or shared vault as `takerContract`.
4. **Authenticate swap calldata & enforce output floors:** Never forward unauthenticated calldata, and always enforce a strict post-trade `minAmountOut` check before returning.
5. **Validate DEX callbacks:** If your taker uses flash-swap or Uniswap v3/v4 callbacks, verify `msg.sender` is the expected pool/PoolManager.
6. **Emergency kill switches:** Your cold `admin` key can immediately disable taker access via `PropAMM.setTakerContract(address(0))` or halt everything via `PropAMM.setPaused(true)`.

---

## Two Supported Execution Patterns

### Pattern A — `PropAMM.executeTaker` / `executeTakerWithPrices` *(Recommended)*

An approved `updater` EOA (or FastLane `fastLaneCall`) calls `PropAMM.executeTaker(tokensTouched, takerCalldata)` or `executeTakerWithPrices(tokensTouched, takerCalldata, packedPrices, takerGasLimit)`. `PropAMM` holds `nonReentrant`, invokes your `takerContract`, reconciles Page 0 inventory automatically, and updates Maker quotes atomically.

### Pattern B — Direct Taker-Initiated Execution

Your authenticated EOA calls your `takerContract` directly, which borrows via `takerBorrowInventory`, swaps on an external venue, sends proceeds back to `PropAMM`, calls `takerReconcileInventory`, and optionally pushes fresh prices via `takerPushPrices`.

---

## Built-In Reference Taker: `PropAMMMooseTaker`

[`contracts/src/PropAMMMooseTaker.sol`](../contracts/src/PropAMMMooseTaker.sol) implements Pattern A using Moose's adaptive onchain router (`MooseAggregator.swapDirect`):

- **Dedicated per-pool deployment:** Deploy **your own** instance via `contracts/script/DeployMooseTaker.s.sol` with immutable `PROP_AMM` (your proxy), immutable `MOOSE_AGGREGATOR` (verified against `GET https://api.moose.trade/v1/config`), and your 2-step `admin`. **Never share an instance across pools or users.**
- **Strict `onlyPropAMM` guard:** Swap entrypoints (`executeMooseSwapCalldata`, `executeMooseSwap`, and `executeMoosePlan`) revert unless `msg.sender == PROP_AMM` (gated by your approved `updaters`).
- **Live onchain risk math, 97-byte `DirectPlan` floor sync & atomic sweep:** Reads `PropAMM.takerPricingContext(tokenIn, tokenOut)` to enforce live Kelly leans, volume-rate fees, wrapper curves, and `TOKEN_CAP` / `CATEGORY_CAP` before borrowing; for 97-byte size-independent `DirectPlan` signatures, embeds `max(plannedMinAmountOut, liveMinAmountOut)` directly into `Trade.minAmountOut` (in-place in `executeMooseSwapCalldata`/`executeMooseSwap` or via `executeMoosePlan`) so Moose's `SurplusFee` never pushes net output below your live reservation floor; resets ERC-20 allowance to `0`, sweeps all outputs and residual input back to `PROP_AMM`, checks `received >= requiredOut`, and reconciles Page 0 inventory automatically.
- **Why onchain `minAmountOut` excludes sunk gas:** Monad charges gas even on reverts, so onchain `minAmountOut` allows any economically positive fill to land while Carlo's offchain `[taker]` engine enforces `required_surplus_gas_multiplier` and `taker_volume_buffer` before broadcasting.

Building a custom taker contract for another venue? See the Solidity blueprint in [`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md#7-companion-solidity-blueprint-custom-takercontract).
