# MIP-8 Single-Page Storage Layout (`Layout v9 / Wire v9 / Model v4`)

[← Back to README](../README.md) · [All Docs](./README.md) · [Contract Architecture](./CONTRACT_ARCHITECTURE.md)

Every `PropAMM` keeps **100% of its hot quoting and swapping state inside the first 128 storage slots (`slots 0..127`, one Monad MIP-8 page)** — including up to `MAX_TOKENS = 20` dynamically registered tokens, directed pair masks, execution defenses, inventory accounting, xStock multipliers, and `PropAMMProxy`'s live implementation address in slot `127`.

Use the v9 `PoolData` decoder in [`crates/carlo-core/src/snapshot.rs`](../crates/carlo-core/src/snapshot.rs) (`getPoolData(0, 20)`) when indexing pools.

---

## Zero-Encoding Sentinel

To avoid cold `0 → nonzero` `SSTORE` penalties on Monad:

- All initialized Page 0 slots except `INVENTORY` (`82..91`) store logical `0` as `ZERO = 1 << 255`. Every non-inventory word is structurally `< 2^255` (`COVARIANCE` packs 15 `int16`/word, `PAIR_SPREAD` packs 15 `uint16`/word, `WRAPPER`/`TARGET` cap fields `< 2^63`, `MULTIPLIER` caps at `uint120.max`).
- `INVENTORY` slots (`82..91`) hold two raw `uint128` values per word; slot `92` (`INVENTORY_ZERO`) carries a 10-bit bitmap marking logical-zero words.
- `getPoolData(0, 20)` returns decoded logical words for slots `2..127` plus physical `portfolioBalances` and `nativeBalance` atomically in one `eth_call`.

---

## Page 0 Slot Map (`Slots 0..127`)

| Slot(s) | Constant | Words | Bit Layout |
| --- | --- | ---: | --- |
| `0` | `__reservedSlotZero` | 1 | Reserved empty-word marker (`ZERO`) |
| `1` | `NATIVE` | 1 | `paused:1` (0), `nativeBidReserveFloor:120` (8..127), `nativeBidReserveTarget:120` (128..247), `initialized:1` (248) |
| `2` | `CONTROL` | 1 | `layoutVersion:8` (=9), `tokenCount:6`, `categoryCount:6`, `sequence:16`, `postedBlock:32`, `sides:64` (2 bits/token: bid `2*i`, ask `2*i+1`), `paused:1` (132), `enabled:1` (133), `riskReady:1` (134), `wrapperReady:1` (135), `reserved:2` (136..137), `maxAge:8` (138..145), `widenPerBlock:16` (146..161), `lambda:32` (162..193) |
| `3` | `DEFENSE_CONFIG` | 1 | `enabled:1`, `fastlaneEnabled:1`, `priorityFeeEnabled:1`, `sameBlockDiscountEnabled:1`, `fastlaneFrictionUnits:16`, `tier1..3RatioBps:16` + `FrictionUnits:16`, `sameBlockDivisor:8`, `sameBlockSubtractUnits:16`, `zeroBaseFeeFrictionUnits:16` |
| `4` | `METADATA` | 1 | `layoutVersion:8` (=9), `wireVersion:8` (=9), `modelVersion:8` (=4), `registryGeneration:32`, `maxTokens:8` (=20), `riskSequence:32`, `wrapperSequence:32` |
| `5` | `ADMIN` | 1 | `admin:160` |
| `6` | `TAKER_AND_FLAGS` | 1 | `takerContract:160`, `tokenEnabledMask:20`, `tokenRiskReadyMask:20`, `tokenWrapperReadyMask:20`, `shadowMode:1` (bit 220) |
| `7..8` | `PAIR_ENABLED` | 2 | 380 directed pair bits (default OFF). Index `p = inIdx * 19 + (outIdx > inIdx ? outIdx - 1 : outIdx)` (slot 7: `0..249`, slot 8: `250..379`) |
| `9..28` | `TOKEN` | 20 | Per token: `tokenAddress:160`, `decimals:5`, `category:5`, `isRebasing:1`, `tokenBidSpread:16`, `tokenAskSpread:16`, `volumeRate:16`, `wrapperKind:2`, `wrapperRefund:10` |
| `29..33` | `PRICE` | 5 | 20 `uint64` prices, 4/word (`mantissa:56 \| exponent:8`, `mantissa >= 2_000_000`, `exponent <= 18`) |
| `34..40` | `CATEGORY` | 7 | 20 × 85-bit entries, 3/word (`int64 externalOffset \| uint16 categorySpread \| uint5 anchorTokenIndex`) |
| `41..54` | `COVARIANCE` | 14 | 210 `int16` lower-triangle entries (`b*(b+1)/2 + a`, `a <= b`), 15/word, `1e9` scale |
| `55..67` | `PAIR_SPREAD` | 13 | 190 `uint16` unordered pair spreads (`b*(b-1)/2 + a`, `a < b`), 15/word, `0.01 bp` units |
| `68..72` | `WRAPPER` | 5 | 20 `uint64` wrapper coefficients (WAD, `< 2^63`), 4/word |
| `73..77` | `TARGET` | 5 | 20 `uint64` category USD targets (micro-USD, `< 2^63`), 4/word |
| `78..79` | `TOKEN_CAP` | 2 | 20 `uint24` token caps (`mantissa:16 \| shift:8`), 10/word |
| `80..81` | `CATEGORY_CAP` | 2 | 20 `uint24` category USD caps (`mantissa:16 \| shift:8`), 10/word |
| `82..91` | `INVENTORY` | 10 | 20 `uint128` accounted units (xStock shares or raw balances), 2/word |
| `92` | `INVENTORY_ZERO` | 1 | 10-bit zero bitmap for slots `82..91` |
| `93..102` | `MULTIPLIER` | 10 | 20 `uint128` stored xStock multipliers (capped at `uint120.max`), 2/word |
| `103..106` | `NEVERLAND_*` | 4 | `neverlandPool` + `borrowMask:20`, `dataProvider`, `oracle`, `collateralAsset` |
| `107` | `EULER_EVC` | 1 | `eulerEVC:160`, `lendingSequence:32` |
| `108` | `NATIVE_WRAPPER` | 1 | `wmon:160`, `wmonTokenIndex:8`, `hasWmon:1` |
| `109` | `FASTLANE_AUCTION` | 1 | `fastlaneAuction:160` |
| `110..126` | `__pageReserved` | 17 | Reserved Page 0 upgrade slots |
| `127` | `PROXY_IMPLEMENTATION` | 1 | Live implementation owned exclusively by `PropAMMProxy` (`SLOAD(127)`; forbidden to `_storeWord`) |

---

## Wire v9 Publication Headers

- **Lane 1 (`pushPrices`):** `sequence:16 | enabled:1 | sides:64 | count:8 | version:8 | registryGeneration:32 | validUntilBlock:32` (`validUntilBlock != 0 && block.number <= validUntilBlock`).
- **Lane 2 (`pushRiskParams`):** `version:8 | tokenCount:8 | categoryCount:8 | lambda:32 | maxAge:8 | widening:16 | reserved:32 | lendingSequence:32 | registryGeneration:32 | riskSequence:32` (`riskSequence > S.riskSequence()`).
- **Lane 4 (`pushWrapperParams`):** `version:8 | tokenCount:8 | categoryCount:8 | reserved:8 | registryGeneration:32 | wrapperSequence:32` (`wrapperSequence > S.wrapperSequence()`).

---

## Page 1+ Cold Storage (`Slots >= 128`)

Never touched by read-only quotes or external swaps:
- `pendingAdmin` (slot `128`), `approvedUpdaters` (`129..131`), Euler vault registry & borrow pause flags (`132..136`), `gasRefiller` (`137`), `lendingManager` (`138`), `maxUpdaterRefillBalance` (`139`, default `250 ether`), and `__adminGap` (`140..175`).
- `PropAMMProxy` embeds its immutable UTF-8 name (1..=128 bytes) and `beacon` address directly in the trailing runtime bytecode footer (`[runtimeCode][nameBytes][uint16 nameLen (2 B, BE)][bytes4 keccak256("PROP_AMM_NAME_V1")][address beacon (20 B)]`) with zero storage slots, readable via `PropAMM.name()`, `PropAMMFactory.propAMMName(propAMM)`, or raw `eth_getCode`, and writes `ERC1967_BEACON_SLOT` once in the constructor for explorer visibility only.

---

## Event-Driven Aggregator Discovery & Indexing

1. **Discover pools:** Watch `PropAMMFactory.PropAMMDeployed(propAMM, beacon, admin, implementation, wmon, fastlaneAuction, poolId, index, name)` (`poolId = keccak256(abi.encode(keccak256("MONTE_PROP_AMM_V1"), block.chainid, propAMM))`), or pull `PropAMM(propAMM).name()` / `factory.propAMMName(propAMM)` / `eth_getCode(propAMM)` directly from chain.
2. **Validate universe:** Call `factory.isValidPropAMM(propAMM)` / `isValidPropAMMs(list)` on cold start, and watch `PropAMMUpgraded`, `PropAMMUnsupportedUpgrade`, `Upgraded`, `ImplementationAdded`, and `ImplementationDeprecated`. Permanently exclude any pool emitting `PropAMMUnsupportedUpgrade`.
3. **Seed & track state:** Call `propAMM.getPoolData(0, 20)` at a pinned block, then apply pool events incrementally:
   - `MakerPageUpdated` (lanes `1`=prices, `2`=risk, `4`=wrappers, `8`=caps)
   - `MakerInventoryUpdated`, `MakerMultiplierUpdated`, `MakerLendingExposureUpdated`, `MakerWmonBalanceCheckpoint`, `NativeBalanceCheckpoint`
   - `MakerTokenAdded` / `MakerTokenAddedDetails`, `MakerTokenRetired` / `MakerTokenRetiredDetails`
   - `TokenEnabledSet`, `PairEnabledSet`, `DefenseConfigUpdated`, `FastLaneAuctionSet`, `TakerContractSet`, `ShadowModeSet`, `Paused`, `Upgraded`
   - `GasRefillerSet`, `LendingManagerSet`, `UpdatersRefilled`, `NativeReserveMaintained`
