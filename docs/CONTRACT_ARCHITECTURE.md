# Smart Contract Architecture & Security Model

[← Back to README](../README.md) · [All Docs](./README.md)

This guide explains how Carlo's Solidity contracts are wired, who controls what, how reentrancy is blocked, and how official upgrades stay verifiable without giving the factory any power over deployed pools.

For exact storage slots see [`STORAGE_LAYOUT.md`](./STORAGE_LAYOUT.md). For pricing math see [`RISK_MODEL.md`](./RISK_MODEL.md). For taker custody rules see [`TAKER_SECURITY.md`](./TAKER_SECURITY.md).

---

## 1. Contract Topology (Zero Factory Control After Deploy)

```text
                    ┌────────────────────────────────────────┐
                    │  PropAMMFactory (ERC1967 UUPS Proxy)   │
                    │  • Official impl registry + monotonic  │
                    │    versions (Supported / Deprecated)   │
                    │  • Records permanent upgrade history   │
                    │  • ZERO authority over deployed pools  │
                    └───────────────────┬────────────────────┘
                                        │ deployPropAMM(admin, name)
                   ┌────────────────────┴────────────────────┐
                   ▼                                         ▼
  ┌──────────────────────────────────┐     ┌──────────────────────────────────┐
  │  PropAMMBeacon (Dedicated)       │     │  PropAMMProxy (Your PropAMM)     │
  │  • Owned directly by your admin  │────►│  • Live `impl` in Page 0 slot 127│
  │  • 2-step Ownable2Step           │sync │    (zero beacon call on hot path)│
  │  • renounceOwnership disabled    │     │  • Immutable `name` + `beacon`   │
  │  • Notifies Factory on upgradeTo │     │    footer in runtime bytecode    │
  └────────────────┬─────────────────┘     └─────────────────┬────────────────┘
                   │ delegatecall via SLOAD(127)             │ optional setTakerContract
                   ▼                                         ▼
  ┌──────────────────────────────────┐     ┌──────────────────────────────────┐
  │  PropAMM Implementation          │     │  PropAMMMooseTaker (Optional)    │
  │  • ~107 KB (Monad 128 KiB limit) │     │  • Dedicated per-pool instance   │
  │  • Stateless logic; Page 0 state │     │  • Strict `onlyPropAMM` swaps    │
  └──────────────────────────────────┘     └──────────────────────────────────┘
```

### Why This Design?

- **Self-sovereign pools:** Every pool gets its own `PropAMMBeacon` owned strictly by your cold `admin` key. Neither `PropAMMFactory` nor `factoryOwner` can ever upgrade, pause, or touch an existing pool.
- **Single-page MIP-8 dispatch:** `PropAMMProxy` caches its live implementation in **Page 0 slot `127`**, resolving every swap/quote with one `SLOAD(127)` on the same storage page already loaded by `PropAMM` (no external beacon `STATICCALL`).
- **Tamper-proof upgrade attestation + escape hatch:** `PropAMMBeacon.upgradeTo(newImpl)` atomically notifies `PropAMMFactory.onPropAMMUpgrade` before updating slot 127. If the factory is ever unavailable, the pool admin can still upgrade unconditionally via `emergencyUpgradeWithoutFactory(newImpl)` (which permanently marks `hasUsedUnsupportedImpl = true`).
- **No accidental lockouts:** `PropAMMBeacon` uses 2-step ownership (`Ownable2Step`) with `renounceOwnership()` disabled.

---

## 2. Role & Access-Control Matrix

Never place your root `admin` / beacon-owner key on a hot bot server:

| Role | Contract | Transfer | Permitted Actions | Blocked From |
| --- | --- | --- | --- | --- |
| **`factoryOwner`** | `PropAMMFactory` | 2-step | Add/deprecate official impls, set default addresses, UUPS factory upgrades | Touching any deployed `PropAMM` or `PropAMMBeacon` |
| **`beacon owner`** | `PropAMMBeacon` | 2-step (no renounce) | `upgradeTo`, `emergencyUpgradeWithoutFactory` | Moving pool funds or roles unless also `PropAMM.admin` |
| **`admin`** | `PropAMM` | 2-step | List/retire tokens, enable tokens/pairs, caps, defenses, shadow/pause, set roles & `takerContract`, lending config, deposit/withdraw | N/A — keep cold / multisig |
| **`updater`** | `PropAMM` | Admin-managed | `pushPrices`, `pushRiskParams`, `pushWrapperParams`, `syncMultipliers`, `syncMultipliersAndPushPrices`, `syncInventory`, `executeTaker*`, `fastLaneCall` | Withdrawing funds, changing caps/defenses/taker/roles, borrowing |
| **`gasRefiller`** | `PropAMM` | Admin-managed | `refillUpdaters` (approved updaters only, capped by `maxUpdaterRefillBalance`), `maintainNativeReserve` | Arbitrary transfers, over-unwrapping WMON, withdrawing ERC-20s |
| **`lendingManager`** | `PropAMM` | Admin-managed | Neverland & Euler borrow/repay/collateral moves (new borrows blocked while paused or in shadow mode; repays & collateral protection stay open) | Whitelisting vaults or withdrawing tokens externally |
| **`takerContract`** | `PropAMM` | Admin-managed (default `0x0`) | `takerBorrowInventory`, `takerBorrowNative`, wrap/unwrap, `takerReconcileInventory`, `takerPushPrices` (all blocked in shadow mode) | **Full custody risk if buggy — read [`TAKER_SECURITY.md`](./TAKER_SECURITY.md)** |
| **Permissionless** | `PropAMM` | Anyone | Read quotes, `shadowSimulateSwap`, live swaps | Any state/policy mutation |

---

## 3. Reentrancy & Settlement Protections

All contracts use OpenZeppelin's EIP-1153 `ReentrancyGuardTransient` (zero persistent storage slots):

1. **Global write lock (`nonReentrant`):** Guards all swaps, quote-cache updates, price/risk/wrapper pushes, taker entrypoints, deposits/withdrawals, refills, lending calls, and `PropAMMMooseTaker` swaps/rescue.
2. **Read-only reentrancy lock (`nonReentrantView`, 100 gas `TLOAD`):** Guards `makerQuoteExactInput`, `shadowQuoteExactInput`, `shadowSimulateSwap`, `price`, `getLimits`, and `isPairReady` so external callbacks cannot observe half-settled balances.
3. **Dedicated taker-hook lock (`nonReentrantTakerHook`):** Blocks nested hook re-entry across all 6 `onlyTaker` callbacks and acquires the global lock if invoked directly outside `executeTaker*`.
4. **CEI & zero lingering approvals:** Inventory updates commit before external fee callbacks; `fastLaneCall` clears `bidReserved` before transferring ETH and cancels bid payment if the taker leg reverts; lending and `PropAMMMooseTaker` always reset ERC-20 allowances back to `0`.

---

## 4. Official Implementation Registry & Aggregator Validation

`PropAMMFactory` tracks official implementations with monotonic 1-based versions (`Unknown → Supported → Deprecated`) and per-pool compliance (`currentImplementationOf`, `highestOfficialVersionOf`, and irreversible `hasUsedUnsupportedImpl`).

- **Forward-only attestation:** Upgrading to an unknown/deprecated implementation, downgrading to a lower version, or calling `emergencyUpgradeWithoutFactory` permanently sets `hasUsedUnsupportedImpl(propAMM) == true` (`isValidPropAMM` returns `false` forever).
- **Cold-start aggregator validation:** Index `PropAMMDeployed` events and call `factory.isValidPropAMM(propAMM)` (or batch `isValidPropAMMs(list)`). Returns `true` iff canonically deployed, never tainted, historical deploy impl valid, and live beacon impl matches a currently `Supported` version.
- **Live monitoring:** Watch `PropAMMUpgraded`, `PropAMMUnsupportedUpgrade`, `Upgraded`, `ImplementationAdded`, and `ImplementationDeprecated`. Permanently remove any pool emitting `PropAMMUnsupportedUpgrade`.

---

## 5. Swapper Interfaces & Bytecode Limits

| Interface | Key Entrypoints | Purpose |
| --- | --- | --- |
| **`IPropAMM`** | `name`, `PROP_AMM_POOL_ID`, `makerQuoteExactInput`, `makerQuoteExactInputCached`, `preheatMakerQuote`, `makerSwapExactInput`, `swapWithExtraFees`, `isPairReady` | Direct aggregator & searcher metadata, quoting, and swapping |
| **`IERC7815`** | `price`, `swap`, `getLimits`, `getCapabilities`, `getTokens`, `getPoolIds` | Standard ERC-7815 pool interface |
| **`IPropAMMRegistry`** | `getPoolData(0, 20)`, `addNewToken*`, `retireToken`, `replaceToken` | Atomic Page 0 snapshot & dynamic 20-token registry |
| **Shadow Mode** | `setShadowMode`, `shadowMode`, `shadowQuoteExactInput`, `shadowSimulateSwap` | Live onchain quote/cap testing while blocking all real trades |

Verify contract sizes anytime (`cd contracts && ./script/check_monad_size.sh`):

| Contract | Limit | Typical Size | Notes |
| --- | ---: | ---: | --- |
| `PropAMM` | `131,072` B (Monad) | ~`107 KB` | Deployed once by factory operator (`foundryup-monad`) |
| `PropAMMFactory` | `24,576` B (EIP-170) | ~`15 KB` | Behind `ERC1967Proxy`; embeds beacon + proxy bytecode |
| `PropAMMMooseTaker` | `24,576` B (EIP-170) | ~`15 KB` | Deployable per pool with standard `forge` / `cast` |
