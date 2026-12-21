# MIP-8 Single-Page Storage Layout (`Layout v9 / Wire v9 / Model v4`)

Every `PropAMM` instance deployed from `PropAMMFactory` keeps **100% of its hot quoting and swapping state inside the first 128 storage slots (slots `0..127`, a single Monad MIP-8 page)** — including dynamically registered token addresses, directed pair enablement flags, per-token risk/wrapper readiness masks, configurable execution defenses, inventory accounting, and xStock multipliers.

Because token addresses, rebasing flags, pair flags, and defense parameters live in storage rather than compiled bytecode, maximum active token capacity is `MAX_TOKENS = 20` (and `MAX_CATEGORIES = 20`), compared to ThogAMM Layout v8's bytecode-catalog capacity of 28.

> **SDK / Decoder Versioning Note:** Layout v9 / Wire v9 / Model v4 (`getPoolData(0, 20)`) is intentionally versioned separately from ThogAMM Layout v8 (`getPoolData(0, 28)`). Existing v8 polling/event SDKs reject v9 pools fail-fast; use the v9 `PoolData` decoder in `crates/prop-amm-core/src/snapshot.rs` alongside v8 decoders when indexing both pool families.

## Zero-Encoding Sentinel & Lossless Packing

To avoid cold `0 -> nonzero` `SSTORE` penalties on Monad:

- All initialized Page 0 slots other than `INVENTORY` (`82..91`) store logical `0` as `ZERO = 1 << 255`.
- Every non-inventory Page 0 word is structurally bounded below `1 << 255` so no valid value can ever collide with `ZERO`:
  - `COVARIANCE` (`41..54`) packs **15** `int16` entries per word (`240` bits; `14 × 15 = 210` exact!).
  - `PAIR_SPREAD` (`55..67`) packs **15** `uint16` entries per word (`240` bits; `13 × 15 = 195 >= 190`!), so even a sparse `327.68 bps` (`0x8000`) premium never sets bit 255.
  - `WRAPPER` (`68..72`) and `TARGET` (`73..77`) cap each `uint64` field at `< 2^63`.
  - `MULTIPLIER` (`93..102`) caps each `uint128` field at `uint120.max`.
- `INVENTORY` slots (`82..91`) store two raw `uint128` values per slot, so `1 << 255` is a valid balance encoding. Slot `92` (`INVENTORY_ZERO`) carries a 10-bit bitmap where bit `slot - 82 == 1` means the entire decoded word is logical zero.
- `getPoolData(0, 20)` returns already-decoded logical words for slots `2..127` plus physical `portfolioBalances` and `nativeBalance` atomically in a single `eth_call`.

## Page 0 Slot Map (Slots `0..127`)

| Slot(s) | Constant | Words | Bit Layout |
| --- | --- | ---: | --- |
| `0` | `__reservedSlotZero` | 1 | Reserved empty-word marker (`ZERO`) |
| `1` | `NATIVE` | 1 | `paused:1` (0), `nativeBidReserveFloor:120` (8..127), `nativeBidReserveTarget:120` (128..247), `initialized:1` (248) |
| `2` | `CONTROL` | 1 | `layoutVersion:8` (0..7 = 9), `tokenCount:6` (8..13), `categoryCount:6` (14..19), `sequence:16` (20..35), `postedBlock:32` (36..67), `sides:64` (68..131; 2 bits per token: bid at `2*i`, ask at `2*i+1`), `paused:1` (132), `enabled:1` (133), `riskReady:1` (134), `wrapperReady:1` (135), `maxAge:8` (138..145), `widenPerBlock:16` (146..161), `lambda:32` (162..193) |
| `3` | `DEFENSE_CONFIG` | 1 | `enabled:1` (0), `fastlaneEnabled:1` (1), `priorityFeeEnabled:1` (2), `sameBlockDiscountEnabled:1` (3), `fastlaneFrictionUnits:16` (4..19), `tier1RatioBps:16` (20..35), `tier1FrictionUnits:16` (36..51), `tier2RatioBps:16` (52..67), `tier2FrictionUnits:16` (68..83), `tier3RatioBps:16` (84..99), `tier3FrictionUnits:16` (100..115), `sameBlockDivisor:8` (116..123), `sameBlockSubtractUnits:16` (124..139), `zeroBaseFeeFrictionUnits:16` (140..155) |
| `4` | `METADATA` | 1 | `layoutVersion:8` (0..7 = 9), `wireVersion:8` (8..15 = 9), `modelVersion:8` (16..23 = 4), `registryGeneration:32` (24..55), `maxTokens:8` (56..63 = 20), `riskSequence:32` (64..95), `wrapperSequence:32` (96..127) |
| `5` | `ADMIN` | 1 | `admin:160` (0..159) |
| `6` | `TAKER_AND_FLAGS` | 1 | `takerContract:160` (0..159), `tokenEnabledMask:20` (160..179), `tokenRiskReadyMask:20` (180..199), `tokenWrapperReadyMask:20` (200..219), `shadowMode:1` (220; `1` = onchain shadow mode blocking all external swaps, aggregator quote entrypoints, and taker trades while allowing valuation updates & `shadowSimulateSwap`) |
| `7..8` | `PAIR_ENABLED` | 2 | 380 directed pair enable bits (default all `0` = OFF). Index `p = inIdx * 19 + (outIdx > inIdx ? outIdx - 1 : outIdx)`. Slot 7 holds bits `0..249` (`p = 0..249`); Slot 8 holds bits `0..129` (`p = 250..379`). |
| `9..28` | `TOKEN` | 20 | 1 word per token: `tokenAddress:160` (0..159), `decimals:5` (160..164), `category:5` (165..169), `isRebasing:1` (170), `tokenBidSpread:16` (171..186), `tokenAskSpread:16` (187..202), `volumeRate:16` (203..218), `wrapperKind:2` (219..220), `wrapperRefund:10` (221..230) |
| `29..33` | `PRICE` | 5 | 20 `uint64` prices, 4 per word (`mantissa:56 \| exponent:8`, `mantissa >= 2_000_000`, `exponent <= 18`) |
| `34..40` | `CATEGORY` | 7 | 20 × 85-bit category policies, 3 per word (`int64 externalOffset \| uint16 categorySpread \| uint5 anchorTokenIndex`) |
| `41..54` | `COVARIANCE` | 14 | 210 `int16` lower-triangle covariance entries (`b*(b+1)/2 + a`, `a <= b`), **15 per word** (`bits 0..239`), scaled by `1e9` |
| `55..67` | `PAIR_SPREAD` | 13 | 190 `uint16` unordered pair spreads (`b*(b-1)/2 + a`, `a < b`), **15 per word** (`bits 0..239`), 0.01 bp units |
| `68..72` | `WRAPPER` | 5 | 20 `uint64` wrapper coefficients (WAD, `< 2^63`), 4 per word |
| `73..77` | `TARGET` | 5 | 20 `uint64` category USD targets (micro-USD, `< 2^63`), 4 per word |
| `78..79` | `TOKEN_CAP` | 2 | 20 `uint24` token inventory caps (`mantissa:16 \| shift:8`), 10 per word |
| `80..81` | `CATEGORY_CAP` | 2 | 20 `uint24` category USD inventory caps (`mantissa:16 \| shift:8`), 10 per word |
| `82..91` | `INVENTORY` | 10 | 20 `uint128` accounted units (xStock shares or raw token amounts), 2 per word |
| `92` | `INVENTORY_ZERO` | 1 | 10-bit zero-encoding bitmap for slots `82..91` |
| `93..102` | `MULTIPLIER` | 10 | 20 `uint128` stored xStock multipliers (indexed by active token index, `0` for non-rebasing, capped at `uint120.max`), 2 per word |
| `103` | `NEVERLAND_POOL` | 1 | `neverlandPool:160` (0..159), `neverlandBorrowMask:20` (160..179) |
| `104` | `NEVERLAND_PROVIDER` | 1 | `neverlandDataProvider:160` |
| `105` | `NEVERLAND_ORACLE` | 1 | `neverlandOracle:160` |
| `106` | `NEVERLAND_COLLATERAL` | 1 | `neverlandCollateralAsset:160` |
| `107` | `EULER_EVC` | 1 | `eulerEVC:160` (0..159), `lendingSequence:32` (160..191) |
| `108` | `NATIVE_WRAPPER` | 1 | `wmon:160` (0..159), `wmonTokenIndex:8` (160..167), `hasWmon:1` (168) |
| `109` | `FASTLANE_AUCTION` | 1 | `fastlaneAuction:160` |
| `110..126` | `__pageReserved` | 17 | Reserved Page 0 slots for future upgrades |
| `127` | `PROXY_IMPLEMENTATION` | 1 | `implementation:160` — owned exclusively by `PropAMMProxy` (`SLOAD(127)` on every proxy call; `PropAMMStorage._storeWord` forbids writes to slot 127) |

## Wire v9 Publication Headers (Replay & Reordering Guards)

- **Lane 1 (`pushPrices`):** `sequence:16 | enabled:1 | sides:64 | count:8 | version:8 | registryGeneration:32 | validUntilBlock:32` (requires `validUntilBlock != 0 && block.number <= validUntilBlock`).
- **Lane 2 (`pushRiskParams`):** `version:8 | tokenCount:8 | categoryCount:8 | lambda:32 | maxAge:8 | widening:16 | reserved:32 | lendingSequence:32 | registryGeneration:32 | riskSequence:32` (requires `riskSequence > S.riskSequence()`).
- **Lane 4 (`pushWrapperParams`):** `version:8 | tokenCount:8 | categoryCount:8 | reserved:8 | registryGeneration:32 | wrapperSequence:32` (requires `wrapperSequence > S.wrapperSequence()`).

## Page 1+ Cold Storage (Slots `>= 128`)

These slots are **never** touched by read-only quotes or external swaps (`makerQuoteExactInput`, `makerSwapExactInput`, `swapWithExtraFees`, ERC-7815 `price`/`swap`/`getLimits`/`getCapabilities`/`getTokens`):

- `pendingAdmin` (2-step admin transfer, slot `128`)
- `approvedUpdaters` mapping & enumeration list (slots `129..131`)
- Dynamic Euler vault registry & per-vault borrow pause mapping (`eulerLiabilityVaults`, `eulerCollateralVaultOfLiability`, `_eulerLiabilityVaultListed`, `_eulerLiabilityVaultList`, `eulerVaultBorrowPaused`, slots `132..136`)
- Least-privilege operational roles: `gasRefiller` (slot `137`), `lendingManager` (slot `138`), and `maxUpdaterRefillBalance` (slot `139`, default `250 ether`)
- `__adminGap` (`uint256[36]`, slots `140..175`) for future cold admin state

`PropAMMProxy` stores its live implementation address directly in **Page 0 slot `127`** (the 128th slot, read via `SLOAD(127)` inside the same MIP-8 page as all hot quote/swap state with zero external beacon `STATICCALL`), keeps `_BEACON` as a bytecode `immutable`, and writes `ERC1967_BEACON_SLOT` once in the constructor strictly for explorer compatibility (never read on the hot path).

## Event-Driven Aggregator & Indexer Discovery & Beacon Upgrade Safety

External systems (such as DEX aggregators and external taker engines) can discover and reconstruct every factory-deployed Prop AMM purely via events without restarting:

1. Watch `PropAMMFactory.PropAMMDeployed(propAMM, beacon, admin, implementation, wmon, fastlaneAuction, poolId, index)`. Each proxy has a globally unique deterministic `poolId = keccak256(abi.encode(keccak256("MONTE_PROP_AMM_V1"), block.chainid, propAMM))`. Index by `(chainId, propAMM)`.
2. Snapshot `propAMM.getPoolData(0, 20)` at a pinned block (and process complete blocks so initialization logs emitted before `PropAMMDeployed` in the deploy transaction are accounted for).
3. Follow all pool events:
   - `MakerPageUpdated(lane, payload, control)` (lanes `1`=prices, `2`=risk, `4`=wrappers, `8`=caps)
   - `MakerInventoryUpdated(index, token, balance)` (emitted on swaps, `depositToken`, `withdrawToken`, `syncInventory`, lending, and taker callbacks)
   - `MakerMultiplierUpdated(token, multiplier)`
   - `MakerLendingExposureUpdated(venue, category, sequence, offset)`
   - `MakerWmonBalanceCheckpoint(balance)` and `NativeBalanceCheckpoint(balance)`
   - `MakerTokenAdded(...)` + companion lossless `MakerTokenAddedDetails(...)` (carries exact `tokenWord` including bid/ask spreads & volume rate, plus initial price, pair spreads, covariance, inventory, multiplier, `control`, and `metadata`)
   - `MakerTokenRetired(...)` + companion `MakerTokenRetiredDetails(...)` (carries post-compaction counts, `control`, `metadata`, `takerAndFlags`, `pairMask0`, `pairMask1`; surviving `price`, `inventory`, and `multiplier` fields compact deterministically from `movedFrom -> retiredIndex`)
   - `TokenEnabledSet(index, token, enabled, tokenEnabledMask)`
   - `PairEnabledSet(tokenIn, tokenOut, inIndex, outIndex, enabled, pairMask0, pairMask1)`
   - `DefenseConfigUpdated(packedConfig)` and `FastLaneAuctionSet(previousAuction, newAuction)`
   - `TakerContractSet(previousTaker, newTaker)`, `ShadowModeSet(enabled)`, `Paused(paused)`, and proxy `Upgraded(implementation)` (triggers `ChainFeed` resnapshot so Page 0 slot `127` refreshes immediately)
   - `GasRefillerSet(previousRefiller, newRefiller)`, `LendingManagerSet(previousManager, newManager)`, `UpdatersRefilled(...)`, `NativeReserveMaintained(...)`
4. **Official Implementation Registry, Upgrade Attestation & Cold-Start Universe Validation (`PropAMMFactory`):**
   - `PropAMMFactory` (UUPS `ERC1967Proxy`) maintains an append-only `implementations` array, a one-way `implementationStatus` map (`Unknown -> Supported -> Deprecated`, cannot deprecate `latestImplementation`), a 1-based monotonic `implementationVersion` map, and per-pool mappings (`beaconOf`, `deployedImplementationOf`, `currentImplementationOf`, `highestOfficialVersionOf`, and permanent `hasUsedUnsupportedImpl` — no unbounded onchain PropAMM array).
   - **Mandatory upgrade attestation & permanent tainting:** Every `PropAMMBeacon.upgradeTo(newImpl)` atomically invokes `PropAMMFactory.onPropAMMUpgrade(propAMM, prevImpl, newImpl)` before syncing `PropAMMProxy` slot 127. If `newImpl` is not currently `Supported` OR has a strictly lower `implementationVersion` than `highestOfficialVersionOf[propAMM]`, the factory permanently flags `hasUsedUnsupportedImpl(propAMM) == true` and emits `PropAMMUnsupportedUpgrade`. If `FACTORY` is ever unavailable or hostile, `PropAMMBeacon.emergencyUpgradeWithoutFactory(newImpl)` lets the pool admin upgrade unconditionally while permanently setting `beacon.hasUsedUnsupportedImpl = true` (OR'd by `PropAMMFactory.hasUsedUnsupportedImpl`). Once flagged via either path, `isValidPropAMM(propAMM)` returns `false` forever even if the pool later upgrades to a `Supported` version.
   - **Cold start:** Given an offchain list of historically deployed `PropAMM` addresses, aggregators and indexers call `factory.isValidPropAMM(propAMM)` (or batch `factory.isValidPropAMMs(list)` in one `eth_call`), which checks canonical deployment, `!hasUsedUnsupportedImpl(propAMM)`, historical validity of `deployedImplementationOf`, beacon-to-factory `currentImplementationOf` parity, and `Supported` status of the current implementation.
   - **Live upgrade monitoring:** Watch `PropAMMFactory.PropAMMUpgraded` and `PropAMMFactory.PropAMMUnsupportedUpgrade` (plus `UpgradeableBeacon.Upgraded` on each pool's `beacon` and `ImplementationAdded` / `ImplementationDeprecated` / `LatestImplementationUpdated` on `PropAMMFactory`). Permanently exclude any pool emitting `PropAMMUnsupportedUpgrade`; on valid forward `PropAMMUpgraded`, hold routing until datagen re-verifies quote/swap parity on the new official version. Similarly, if a previously supported implementation is marked `Deprecated`, exclude pools still pointing to it until their admin voluntarily upgrades forward to a `Supported` version.
