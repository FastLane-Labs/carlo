# Smart Contract Architecture & Security Model

This document describes the Solidity contract topology, upgradeability boundaries, role-based access control, reentrancy protections, official implementation lifecycle, and aggregator integration interfaces for `monte-prop-amm`.

For exact Page 0 slot and bit encodings, see [`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md). For pricing math, categories, wrappers, Kelly covariance, and caps, see [`RISK_MODEL.md`](./RISK_MODEL.md). For taker contract custody rules, see [`TAKER_SECURITY.md`](./TAKER_SECURITY.md).

---

## 1. Contract Topology & Zero-Factory-Authority Design

```text
                    ┌────────────────────────────────────────┐
                    │  PropAMMFactory (ERC1967 UUPS Proxy)   │
                    │  • Owned by factoryOwner (2-step)      │
                    │  • Tracks official implementations     │
                    │    (Supported / Deprecated + latest)   │
                    │  • Emits PropAMMDeployed(...)          │
                    │  • Retains ZERO control after deploy!  │
                    └───────────────────┬────────────────────┘
                                        │ deployPropAMM(admin) /
                                        │ deployPropAMMWithConfig(...)
                   ┌────────────────────┴────────────────────┐
                   ▼                                         ▼
  ┌──────────────────────────────────┐     ┌──────────────────────────────────┐
  │  PropAMMBeacon (Dedicated)       │     │  BeaconProxy (User's PropAMM)    │
  │  • Inherits UpgradeableBeacon    │◄────│  • `_beacon` stored immutable in │
  │    + Ownable2Step                │     │    bytecode (OZ v5.2.0)          │
  │  • Owned directly by `admin`     │     │  • Unique deterministic `poolId` │
  │  • `renounceOwnership` disabled  │     │  • Single MIP-8 Page 0 hot state │
  └────────────────┬─────────────────┘     └─────────────────┬────────────────┘
                   │ implementation()                        │ optional `setTakerContract`
                   ▼                                         ▼
  ┌──────────────────────────────────┐     ┌──────────────────────────────────┐
  │  PropAMM Implementation          │     │  PropAMMMooseTaker (Optional)    │
  │  • ~105 KB (Monad 128 KiB limit) │     │  • Dedicated per-pool instance   │
  │  • Constructor locks impl        │     │  • Strict `onlyPropAMM` swaps    │
  │  • Stateless logic; all state    │     │  • 2-step admin (`transferAdmin` │
  │    lives on each user's proxy    │     │    / `acceptAdmin`)              │
  └──────────────────────────────────┘     └──────────────────────────────────┘
```

### Why Dedicated Per-Pool `PropAMMBeacon` Proxies?

- **Self-sovereign voluntary upgrades:** Each deployed pool owns its own `PropAMMBeacon` (owned directly by the user's `admin` key). Neither `PropAMMFactory` nor `factoryOwner` can ever upgrade, pause, or mutate an existing user's `PropAMM`.
- **Unforgeable beacon binding:** OpenZeppelin v5.2.0 `BeaconProxy` stores `_beacon` as an `immutable` in bytecode, so the proxy cannot be detached from its factory-recorded beacon.
- **2-step beacon ownership with renounce disabled:** `PropAMMBeacon` inherits `UpgradeableBeacon` + `Ownable2Step` and overrides `renounceOwnership()` to always revert (`"beacon: renounce disabled"`), preventing accidental permanent lockouts or bricked proxies from a typo in `transferOwnership`.

---

## 2. Role & Access-Control Matrix

Every operational privilege is separated so your cold `admin` / beacon-owner key never touches a hot bot server:

| Role | Contract | Transfer / Recovery | Permitted Actions | Explicitly Blocked From |
| --- | --- | --- | --- | --- |
| **`factoryOwner`** | `PropAMMFactory` | 2-step (`transferOwnership` / `cancelOwnershipTransfer` / `acceptOwnership`) | `addImplementation`, `setLatestImplementation`, `deprecateImplementation`, `setDefaultAddresses`, UUPS `_authorizeUpgrade` | Upgrading, pausing, or touching any deployed `PropAMM` or `PropAMMBeacon` |
| **`beacon owner`** | `PropAMMBeacon` | 2-step (`transferOwnership` / `acceptOwnership`; `transferOwnership(0)` cancels; `renounceOwnership` disabled) | `upgradeTo(newImplementation)` | Changing `PropAMM` admin roles or funds unless also `PropAMM.admin` |
| **`admin`** | `PropAMM` | 2-step (`transferAdmin` / `cancelAdminTransfer` / `acceptAdmin`) | Token listing/retirement (`addNewToken*`, `retireToken`, `replaceToken`), `setTokenEnabled`, `setPairEnabled`, `setInventoryCaps`, `setDefenseConfig`, `setFastLaneAuction`, `setShadowMode`, `setPaused`, `setUpdaters`, `setGasRefiller`, `setMaxUpdaterRefillBalance`, `setLendingManager`, `setTakerContract`, `configureNeverland`, `setNeverlandBorrowAssets`, `configureEuler`, `setEulerVault`, `setEulerVaultBorrowPaused`, `depositToken`, `withdrawToken`, `withdrawNative`, `setNativeBidReserveFloor`/`Target` | N/A (root pool custodian — keep cold / multisig!) |
| **`updater`** | `PropAMM` | Managed by `admin` (`setUpdaters`) | `pushPrices`, `pushRiskParams`, `pushWrapperParams`, `syncInventory`, `executeTaker`, `executeTakerWithPrices`, `fastLaneCall` (via `fastlaneAuction`) | Withdrawing tokens/MON, changing caps/defenses/taker/roles, borrowing on Neverland/Euler |
| **`gasRefiller`** | `PropAMM` | Managed by `admin` (`setGasRefiller`) | `refillUpdaters` (strictly to approved updaters, bounded by `maxUpdaterRefillBalance` [default `250 ether`], `unwrapWmonAmount <= totalAmount`, and `nativeBidReserveFloor`), `maintainNativeReserve` | Sending MON to non-updaters, over-unwrapping WMON, exceeding per-updater balance cap, withdrawing ERC-20s |
| **`lendingManager`** | `PropAMM` | Managed by `admin` (`setLendingManager`) | `neverlandSupplyCollateral`, `neverlandBorrowMany`, `neverlandRepayMany`, `neverlandWithdrawCollateral`, `eulerDepositCollateral`, `eulerBorrow`, `eulerRepay`, `eulerWithdrawCollateral` (new borrows blocked while `paused` or in `shadowMode`; repays, emergency collateral top-ups, and withdrawals remain open for liquidation protection and unwind; supplying/withdrawing collateral shifts `externalOffset` so posted collateral remains in Kelly exposure) | Whitelisting new reserves/vaults, withdrawing assets to external addresses |
| **`takerContract`** | `PropAMM` | Managed by `admin` (`setTakerContract`, defaults to `address(0)`) | `takerBorrowInventory`, `takerBorrowNative`, `takerUnwrapWmon`, `takerWrapNative`, `takerReconcileInventory`, `takerPushPrices` (all blocked in `shadowMode`) | **Full inventory custody risk if misconfigured — see [`TAKER_SECURITY.md`](./TAKER_SECURITY.md)** |
| **Permissionless** | `PropAMM` | Anyone | `syncMultipliers`, read-only quotes/views, `shadowSimulateSwap`, external swaps (when live, enabled, and not in `shadowMode`) | Any state/policy mutation or admin action |

---

## 3. Reentrancy & Settlement Safety Architecture

All contracts use OpenZeppelin's EIP-1153 transient storage guard (`ReentrancyGuardTransient`), adding zero persistent storage slots and preserving MIP-8 Page 0 (`slots 0..127`):

1. **Global state-mutation lock (`nonReentrant`):**
   - Guards all swaps (`makerSwapExactInput`, `swapWithExtraFees`, ERC-7815 `swap`), quote-cache mutations (`preheatMakerQuote`, `makerQuoteExactInputCached`), price/risk/wrapper publications (`pushPrices`, `pushRiskParams`, `pushWrapperParams`), taker entrypoints (`executeTaker`, `executeTakerWithPrices`, `fastLaneCall`), inventory/deposit/withdraw/refill functions, lending calls, and `PropAMMFactory._deploy` / `PropAMMMooseTaker` swaps & rescue.
2. **Read-only reentrancy protection (`nonReentrantView`, 100 gas `TLOAD`):**
   - Guards `makerQuoteExactInput`, `shadowQuoteExactInput`, `shadowSimulateSwap`, `price`, `getLimits`, and `isPairReady`.
   - External callbacks (such as untrusted `IFeeFundHolder` in `swapWithExtraFees` or custom token transfer hooks) cannot observe half-settled inventory or mutate the transient quote cache.
   - `takerPricingContext` allows reads only outside a reentrant call **or** inside an active `executeTaker` session when not mid-hook (`!_reentrancyGuardEntered() || (takerSessionActive && !takerHookLocked)`).
3. **Dedicated taker-hook reentrancy lock (`nonReentrantTakerHook`):**
   - Applied to all 6 `onlyTaker` hooks (`takerBorrowInventory`, `takerBorrowNative`, `takerUnwrapWmon`, `takerWrapNative`, `takerReconcileInventory`, `takerPushPrices`).
   - Blocks nested hook re-entry even inside an active `executeTaker` session, and acquires the global `ReentrancyGuardTransient` lock whenever called directly outside an `executeTaker` session.
4. **Strict Checks-Effects-Interactions (CEI) & zero lingering approvals:**
   - `_makerSettleQuoteWithExtraFee` commits `I.set(tokenIn, ...)` and `I.set(tokenOut, ...)` immediately after each transfer before calling untrusted `feeRecipient.confirmFee(...)`.
   - `fastLaneCall` clears `bidReserved = 0` strictly before `_safeTransferEth` on both success and failure paths, and requires the taker leg to succeed so a reverted taker trade never pays its FastLane bid.
   - `PropAMMLending` resets ERC-20 allowance back to `0` immediately after every Neverland `supply`/`repay` and Euler `deposit`/`repay` (including `type(uint256).max` repays), and `PropAMMMooseTaker` resets its Moose aggregator allowance to `0` immediately after every swap.
   - Internal self-call entrypoints (`pushPricesInternal`, `executeTakerChild`, and `msg.sender == address(this)` fastLane routes) explicitly assert `_reentrancyGuardEntered()`.

---

## 4. Official Implementation Registry & Aggregator Cold-Start Verification

`PropAMMFactory` maintains an append-only `implementations` array and an `implementationStatus` map (`Unknown`, `Supported`, `Deprecated`):

- **Adding a version (`addImplementation(impl)`):** Validates `impl` has code (`impl.code.length != 0`, `impl != address(this)`), is not already registered, marks it `Supported`, promotes it to `latestImplementation`, and emits `ImplementationAdded` + `LatestImplementationUpdated`.
- **Rolling back `latestImplementation` (`setLatestImplementation(impl)`):** Lets `factoryOwner` revert `latestImplementation` to an earlier `Supported` implementation before deprecating a faulty version.
- **Deprecating a version (`deprecateImplementation(impl)`):** One-way transition `Supported -> Deprecated`. Cannot deprecate the current `latestImplementation` (must switch `latestImplementation` first).
- **Cold-start discovery for Takerbot / Moose / aggregators:**
  - Maintain the offchain list of deployed `PropAMM` addresses from `PropAMMDeployed` events.
  - On cold start, call `factory.isValidPropAMM(propAMM)` (or batch `factory.isValidPropAMMs(list)` in one `eth_call`). Returns `true` iff:
    1. `propAMM` was canonically deployed by the factory (`beaconOf[propAMM] != address(0)`),
    2. Its deployment implementation was a valid historical/current official version (`isHistoricalImpl(deployedImplementationOf[propAMM])`), AND
    3. Its beacon's **current** implementation (`IBeacon(beacon).implementation()`) is currently `Supported`.
- **Live upgrade monitoring:**
  - Watch `UpgradeableBeacon.Upgraded(implementation)` on every tracked pool's `beacon`, plus `ImplementationAdded` / `ImplementationDeprecated` / `LatestImplementationUpdated` on `PropAMMFactory`.
  - If a pool upgrades to an unsupported implementation (or its current implementation is deprecated), immediately remove it from live routing until datagen verifies all quote/swap paths or the admin upgrades to a `Supported` version.

---

## 5. Onchain Shadow Mode & Swapper / Aggregator Interfaces

### Interfaces Implemented by `PropAMM`

| Interface | Key Functions | Notes |
| --- | --- | --- |
| **`IPropAMM`** | `makerQuoteExactInput`, `makerQuoteExactInputCached`, `preheatMakerQuote`, `makerSwapExactInput`, `swapWithExtraFees`, `isPairReady` | Exact ThogAMM swap/quote/extra-fee ABI parity |
| **`IERC7815`** | `price`, `swap`, `getLimits`, `getCapabilities`, `getTokens`, `getPoolIds` | Standard aggregator routing interface; unique per-proxy `PROP_AMM_POOL_ID()` |
| **`IPropAMMRegistry`** | `getPoolData(start, count)`, `addNewToken`, `addNewTokenWithRebasing`, `retireToken`, `replaceToken` | Atomic single-RPC Page 0 snapshot (`getPoolData(0, 20)`) + dynamic 20-token registry |
| **Shadow Simulation** | `setShadowMode(bool)`, `shadowMode()`, `shadowQuoteExactInput`, `shadowSimulateSwap` | Allows full valuation/risk/wrapper/multiplier updates + exact onchain quote/cap simulation while reverting all real external swaps, aggregator quotes, taker hooks, and new lending borrows |

### Monad Bytecode Limits

`PropAMM` is compiled with Solc `0.8.28` (`via_ir = true`, optimizer runs tuned for Monad's 128 KiB limit). Verify sizes anytime with:

```sh
cd contracts && ./script/check_monad_size.sh
```

| Contract | Limit | Typical Size | Notes |
| --- | ---: | ---: | --- |
| `PropAMM` | `131,072` bytes (Monad) | ~`107,212` bytes | Deployed once by factory operator with `foundryup-monad` (`--network monad`) |
| `PropAMMFactory` | `24,576` bytes (EIP-170) | ~`11,972` bytes | Deployable behind standard `ERC1967Proxy` |
| `PropAMMMooseTaker` | `24,576` bytes (EIP-170) | ~`15,381` bytes | Deployable by any user with standard `forge` / `cast` |
