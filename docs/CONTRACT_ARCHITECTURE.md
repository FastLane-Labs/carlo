# Smart Contract Architecture & Security Model

This document describes the Solidity contract topology, upgradeability boundaries, role-based access control, reentrancy protections, official implementation lifecycle, and aggregator integration interfaces for `monte-prop-amm`.

For exact Page 0 slot and bit encodings, see [`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md). For pricing math, categories, wrappers, Kelly covariance, and caps, see [`RISK_MODEL.md`](./RISK_MODEL.md). For taker contract custody rules, see [`TAKER_SECURITY.md`](./TAKER_SECURITY.md).

---

## 1. Contract Topology & Zero-Factory-Authority Design

```text
                    ┌────────────────────────────────────────┐
                    │  PropAMMFactory (ERC1967 UUPS Proxy)   │
                    │  • Owned by factoryOwner (2-step)      │
                    │  • Official impl registry + monotonic  │
                    │    versions (Supported / Deprecated)   │
                    │  • Permanent `hasUsedUnsupportedImpl`  │
                    │    attestation via `onPropAMMUpgrade`  │
                    │  • Retains ZERO control after deploy!  │
                    └───────────────────┬────────────────────┘
                                        │ deployPropAMM(admin) /
                                        │ deployPropAMMWithConfig(...)
                   ┌────────────────────┴────────────────────┐
                   ▼                                         ▼
  ┌──────────────────────────────────┐     ┌──────────────────────────────────┐
  │  PropAMMBeacon (Dedicated)       │     │  PropAMMProxy (User's PropAMM)   │
  │  • Inherits UpgradeableBeacon    │────►│  • Live `impl` in Page 0 slot 127│
  │    + Ownable2Step                │sync │    (zero beacon call on hot path)│
  │  • Owned directly by `admin`     │     │  • `_BEACON` immutable bytecode  │
  │  • `renounceOwnership` disabled  │     │  • Unique deterministic `poolId` │
  │  • Every `upgradeTo` notifies    │     │  • Single MIP-8 Page 0 hot state │
  │    Factory & syncs slot 127      │     └─────────────────┬────────────────┘
  └────────────────┬─────────────────┘                       │ optional `setTakerContract`
                   │ delegatecall via SLOAD(127)             ▼
                   ▼                       ┌──────────────────────────────────┐
  ┌──────────────────────────────────┐     │  PropAMMMooseTaker (Optional)    │
  │  PropAMM Implementation          │     │  • Dedicated per-pool instance   │
  │  • ~107 KB (Monad 128 KiB limit) │     │  • Strict `onlyPropAMM` swaps    │
  │  • Constructor locks impl        │     │  • 2-step admin (`transferAdmin` │
  │  • Stateless logic; slots 0..126 │     │    / `acceptAdmin`)              │
  │    state + slot 127 proxy impl   │     └──────────────────────────────────┘
  └──────────────────────────────────┘
```

### Why Dedicated Per-Pool `PropAMMBeacon` + Page-0 `PropAMMProxy`?

- **Self-sovereign voluntary upgrades (including broken-factory escape hatch):** Each deployed pool owns its own `PropAMMBeacon` (owned directly by the user's `admin` key). Neither `PropAMMFactory` nor `factoryOwner` can ever upgrade, pause, or mutate an existing user's `PropAMM`. Standard `upgradeTo(newImpl)` atomically notifies `PropAMMFactory`; if the factory is ever unavailable or hostile, the pool admin retains an unconditional sovereignty escape hatch (`PropAMMBeacon.emergencyUpgradeWithoutFactory(newImpl)`) that updates the beacon and proxy slot 127 without touching `FACTORY` while permanently setting `beacon.hasUsedUnsupportedImpl = true`.
- **Single-page MIP-8 proxy dispatch (zero hot-path beacon call):** `PropAMMProxy` stores its live implementation address directly in **storage slot 127** (the 128th slot, inside MIP-8 Page 0 `slots 0..127`). Every quote, swap, price push, and native transfer resolves `impl` via a single `SLOAD(127)` on the exact same storage page already loaded by `PropAMM` — eliminating the external `STATICCALL` and cold beacon account/storage read of a standard `BeaconProxy`. `ERC1967_BEACON_SLOT` is written once in the constructor solely for explorer compatibility and is never read on the hot path.
- **Unforgeable beacon binding & tamper-proof upgrade attestation:** `_BEACON` is stored as a bytecode `immutable` in `PropAMMProxy`, and only `_BEACON` can invoke `syncImplementation(address)` to update slot 127 (while official `PropAMM` storage helpers explicitly forbid writes to slot 127). Every `PropAMMBeacon.upgradeTo(newImpl)` mandatorily calls `PropAMMFactory.onPropAMMUpgrade(propAMM, prevImpl, newImpl)` before syncing slot 127, and `emergencyUpgradeWithoutFactory` permanently sets `beacon.hasUsedUnsupportedImpl = true` (OR'd by `PropAMMFactory.hasUsedUnsupportedImpl(propAMM)`) — there is no path for a canonical proxy to run an unsupported, deprecated, downgraded, or unattested implementation without permanently failing `isValidPropAMM`.
- **2-step beacon ownership with renounce disabled:** `PropAMMBeacon` inherits `UpgradeableBeacon` + `Ownable2Step` and overrides `renounceOwnership()` to always revert (`"beacon: renounce disabled"`), preventing accidental permanent lockouts or bricked proxies from a typo in `transferOwnership`.

---

## 2. Role & Access-Control Matrix

Every operational privilege is separated so your cold `admin` / beacon-owner key never touches a hot bot server:

| Role | Contract | Transfer / Recovery | Permitted Actions | Explicitly Blocked From |
| --- | --- | --- | --- | --- |
| **`factoryOwner`** | `PropAMMFactory` | 2-step (`transferOwnership` / `cancelOwnershipTransfer` / `acceptOwnership`) | `addImplementation`, `setLatestImplementation`, `deprecateImplementation`, `setDefaultAddresses`, UUPS `_authorizeUpgrade` | Upgrading, pausing, or touching any deployed `PropAMM` or `PropAMMBeacon` |
| **`beacon owner`** | `PropAMMBeacon` | 2-step (`transferOwnership` / `acceptOwnership`; `transferOwnership(0)` cancels; `renounceOwnership` disabled) | `upgradeTo(newImplementation)`, `emergencyUpgradeWithoutFactory(newImplementation)` (bypasses factory if unavailable; permanently taints beacon) | Changing `PropAMM` admin roles or funds unless also `PropAMM.admin` |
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

## 4. Official Implementation Registry, Upgrade Attestation & Aggregator Verification

`PropAMMFactory` maintains an append-only `implementations` array, a one-way `implementationStatus` map (`Unknown -> Supported -> Deprecated`), a 1-based monotonic `implementationVersion` map (`implementations[i] => i + 1`), and per-pool compliance state (`currentImplementationOf`, `highestOfficialVersionOf`, and permanent `hasUsedUnsupportedImpl(propAMM)`). This schema is designed for fresh pre-launch `PropAMMFactory` deployments (no legacy mainnet factory migration path).

- **Adding a version (`addImplementation(impl)`):** Validates `impl` has code (`impl.code.length != 0`, `impl != address(this)`), is not already registered, marks it `Supported`, assigns the next monotonic 1-based `implementationVersion`, promotes it to `latestImplementation`, and emits `ImplementationAdded` + `LatestImplementationUpdated`.
- **Rolling back `latestImplementation` (`setLatestImplementation(impl)`):** Lets `factoryOwner` revert `latestImplementation` for *new* deployments to an earlier `Supported` implementation before deprecating a faulty version.
- **Deprecating a version (`deprecateImplementation(impl)`):** One-way transition `Supported -> Deprecated`. Cannot deprecate the current `latestImplementation` (must switch `latestImplementation` first). Existing pools sitting on a newly deprecated version temporarily fail `isValidPropAMM` until their admin voluntarily upgrades forward to a `Supported` version (without setting `hasUsedUnsupportedImpl`).
- **Mandatory upgrade attestation & permanent tainting (`onPropAMMUpgrade` + beacon escape hatch):**
  - Every `PropAMMBeacon.upgradeTo(newImpl)` atomically calls `PropAMMFactory.onPropAMMUpgrade(propAMM, prevImpl, newImpl)` (reverts if called by anyone other than `beaconOf[propAMM]`) before updating proxy slot 127. Strict factory invocation avoids accidental low-gas tainting on legitimate upgrades; if the factory is ever bricked or hostile, the owner can still upgrade unconditionally via `PropAMMBeacon.emergencyUpgradeWithoutFactory(newImpl)` (which permanently sets `beacon.hasUsedUnsupportedImpl = true`).
  - For canonical `upgradeTo` calls, if `newImpl` is **not `Supported`** (unknown/custom or deprecated) **OR** has a **strictly lower `implementationVersion`** than the pool's current/highest official version (`newVer < highestOfficialVersionOf[propAMM]`), the factory permanently flags `hasUsedUnsupportedImpl(propAMM) == true` and emits `PropAMMUnsupportedUpgrade(...)` (with accurate `previousVersion` and `newVersion`; `highestOfficialVersionOf` tracks the highest official version ever used, including deprecated official versions).
  - **Irreversible once tainted:** `PropAMMFactory.hasUsedUnsupportedImpl(propAMM)` ORs the factory's taint mapping with `PropAMMBeacon.hasUsedUnsupportedImpl()`. Even if a tainted pool later upgrades back to (or forward to) a `Supported` official implementation — or if a rogue implementation directly tampers with slot 127 — `hasUsedUnsupportedImpl(propAMM)` stays `true` and `isValidPropAMM(propAMM)` returns `false` forever.
- **Cold-start discovery for Takerbot / Moose / aggregators:**
  - Maintain the offchain list of deployed `PropAMM` addresses from `PropAMMDeployed` events.
  - On cold start, call `factory.isValidPropAMM(propAMM)` (or batch `factory.isValidPropAMMs(list)` in one `eth_call`). Returns `true` iff:
    1. `propAMM` was canonically deployed by the factory (`deployedImplementationOf[propAMM] != address(0)`),
    2. `propAMM` has **never** upgraded to an unsupported, deprecated, or older implementation or bypassed factory attestation (`!hasUsedUnsupportedImpl(propAMM)`),
    3. Its deployment implementation was a valid historical/current official version (`isHistoricalImpl(deployedImplementationOf[propAMM])`), AND
    4. Its beacon's live implementation matches `currentImplementationOf[propAMM]` and is currently `Supported`.
- **Live upgrade monitoring:**
  - Watch `PropAMMFactory.PropAMMUpgraded` and `PropAMMFactory.PropAMMUnsupportedUpgrade` (plus `UpgradeableBeacon.Upgraded` on each pool's `beacon` and `ImplementationAdded` / `ImplementationDeprecated` / `LatestImplementationUpdated` on `PropAMMFactory`).
  - On `PropAMMUnsupportedUpgrade`, permanently remove the pool from the canonical routing universe. On valid `PropAMMUpgraded`, pause routing until datagen confirms quote/swap parity on the new official version.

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
| `PropAMM` | `131,072` bytes (Monad) | ~`107,289` bytes | Deployed once by factory operator with `foundryup-monad` (`--network monad`) |
| `PropAMMFactory` | `24,576` bytes (EIP-170) | ~`15,345` bytes | Deployable behind standard `ERC1967Proxy` (embeds `PropAMMBeacon` + `PropAMMProxy`) |
| `PropAMMMooseTaker` | `24,576` bytes (EIP-170) | ~`15,381` bytes | Deployable by any user with standard `forge` / `cast` |
