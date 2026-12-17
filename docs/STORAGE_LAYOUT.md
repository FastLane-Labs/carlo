# MIP-8 Single-Page Storage Layout (`Layout v9 / Wire v9 / Model v4`)

Every `PropAMM` instance deployed from `PropAMMFactory` keeps **100% of its hot quoting and swapping state inside the first 128 storage slots (slots `0..127`, a single Monad MIP-8 page)** — including dynamically registered token addresses, directed pair enablement flags, configurable execution defenses, inventory accounting, and xStock multipliers.

Because token addresses, rebasing flags, pair flags, and defense parameters live in storage rather than compiled bytecode, maximum active token capacity is `MAX_TOKENS = 20` (and `MAX_CATEGORIES = 20`), compared to ThogAMM's bytecode-catalog capacity of 28.

## Zero-Encoding Sentinel

To avoid cold `0 -> nonzero` `SSTORE` penalties on Monad:

- All initialized Page 0 slots other than `INVENTORY` (`81..90`) store logical `0` as `ZERO = 1 << 255`.
- `INVENTORY` slots (`81..90`) store two raw `uint128` values per slot, so `1 << 255` is a valid balance encoding. Slot `91` (`INVENTORY_ZERO`) carries a 10-bit bitmap where bit `slot - 81 == 1` means the entire decoded word is logical zero.
- `getPoolData(0, 20)` returns already-decoded logical words for slots `2..127`.

## Page 0 Slot Map (Slots `0..127`)

| Slot(s) | Constant | Words | Bit Layout |
| --- | --- | ---: | --- |
| `0` | `__reservedSlotZero` | 1 | Reserved empty-word marker (`ZERO`) |
| `1` | `NATIVE` | 1 | `paused:1` (0), `nativeBidReserveFloor:120` (8..127), `nativeBidReserveTarget:120` (128..247), `initialized:1` (248) |
| `2` | `CONTROL` | 1 | `layoutVersion:8` (0..7 = 9), `tokenCount:6` (8..13), `categoryCount:6` (14..19), `sequence:16` (20..35), `postedBlock:32` (36..67), `sides:64` (68..131; 2 bits per token: bid at `2*i`, ask at `2*i+1`), `paused:1` (132), `enabled:1` (133), `riskReady:1` (134), `wrapperReady:1` (135), `maxAge:8` (138..145), `widenPerBlock:16` (146..161), `lambda:32` (162..193) |
| `3` | `DEFENSE_CONFIG` | 1 | `enabled:1` (0), `fastlaneEnabled:1` (1), `priorityFeeEnabled:1` (2), `sameBlockDiscountEnabled:1` (3), `fastlaneFrictionUnits:16` (4..19), `tier1RatioBps:16` (20..35), `tier1FrictionUnits:16` (36..51), `tier2RatioBps:16` (52..67), `tier2FrictionUnits:16` (68..83), `tier3RatioBps:16` (84..99), `tier3FrictionUnits:16` (100..115), `sameBlockDivisor:8` (116..123), `sameBlockSubtractUnits:16` (124..139), `zeroBaseFeeFrictionUnits:16` (140..155) |
| `4` | `METADATA` | 1 | `layoutVersion:8` (0..7 = 9), `wireVersion:8` (8..15 = 9), `modelVersion:8` (16..23 = 4), `registryGeneration:32` (24..55), `maxTokens:8` (56..63 = 20) |
| `5` | `ADMIN` | 1 | `admin:160` (0..159) |
| `6` | `TAKER_AND_FLAGS` | 1 | `takerContract:160` (0..159), `tokenEnabledMask:20` (160..179) |
| `7..8` | `PAIR_ENABLED` | 2 | 380 directed pair enable bits (default all `0` = OFF). Index `p = inIdx * 19 + (outIdx > inIdx ? outIdx - 1 : outIdx)`. Slot 7 holds bits `0..249` (`p = 0..249`); Slot 8 holds bits `0..129` (`p = 250..379`). |
| `9..28` | `TOKEN` | 20 | 1 word per token: `tokenAddress:160` (0..159), `decimals:5` (160..164), `category:5` (165..169), `isRebasing:1` (170), `tokenBidSpread:16` (171..186), `tokenAskSpread:16` (187..202), `volumeRate:16` (203..218), `wrapperKind:2` (219..220), `wrapperRefund:10` (221..230) |
| `29..33` | `PRICE` | 5 | 20 `uint64` prices, 4 per word (`mantissa:56 \| exponent:8`, `mantissa >= 2_000_000`, `exponent <= 18`) |
| `34..40` | `CATEGORY` | 7 | 20 × 85-bit category policies, 3 per word (`int64 externalOffset \| uint16 categorySpread \| uint5 anchorTokenIndex`) |
| `41..54` | `COVARIANCE` | 14 | 210 `int16` lower-triangle covariance entries (`b*(b+1)/2 + a`, `a <= b`), 16 per word, scaled by `1e9` |
| `55..66` | `PAIR_SPREAD` | 12 | 190 `uint16` unordered pair spreads (`b*(b-1)/2 + a`, `a < b`), 16 per word, 0.01 bp units |
| `67..71` | `WRAPPER` | 5 | 20 `uint64` wrapper coefficients (WAD), 4 per word |
| `72..76` | `TARGET` | 5 | 20 `uint64` category USD targets (micro-USD), 4 per word |
| `77..78` | `TOKEN_CAP` | 2 | 20 `uint24` token inventory caps (`mantissa:16 \| shift:8`), 10 per word |
| `79..80` | `CATEGORY_CAP` | 2 | 20 `uint24` category USD inventory caps (`mantissa:16 \| shift:8`), 10 per word |
| `81..90` | `INVENTORY` | 10 | 20 `uint128` accounted units (xStock shares or raw token amounts), 2 per word |
| `91` | `INVENTORY_ZERO` | 1 | 10-bit zero-encoding bitmap for slots `81..90` |
| `92..101` | `MULTIPLIER` | 10 | 20 `uint128` stored xStock multipliers (indexed by active token index, `0` for non-rebasing, capped at `uint120.max`), 2 per word |
| `102` | `NEVERLAND_POOL` | 1 | `neverlandPool:160` (0..159), `neverlandBorrowMask:20` (160..179) |
| `103` | `NEVERLAND_PROVIDER` | 1 | `neverlandDataProvider:160` |
| `104` | `NEVERLAND_ORACLE` | 1 | `neverlandOracle:160` |
| `105` | `NEVERLAND_COLLATERAL` | 1 | `neverlandCollateralAsset:160` |
| `106` | `EULER_EVC` | 1 | `eulerEVC:160` (0..159), `lendingSequence:32` (160..191) |
| `107` | `NATIVE_WRAPPER` | 1 | `wmon:160` (0..159), `wmonTokenIndex:8` (160..167), `hasWmon:1` (168) |
| `108` | `FASTLANE_AUCTION` | 1 | `fastlaneAuction:160` |
| `109..127` | `__pageReserved` | 19 | Reserved Page 0 slots for future upgrades |

## Page 1+ Cold Storage (Slots `>= 128`)

These slots are **never** touched by read-only quotes or external swaps (`makerQuoteExactInput`, `makerSwapExactInput`, `swapWithExtraFees`, ERC-7815 `price`/`swap`/`getLimits`/`getCapabilities`/`getTokens`):

- `pendingAdmin` (2-step admin transfer)
- `approvedUpdaters` mapping & enumeration list (unlimited updater EOAs for rotation)
- Dynamic Euler vault registry (`eulerLiabilityVaults`, `eulerCollateralVaultOfLiability`, `eulerLiabilityVaultList`)
- `__adminGap` (`uint256[40]`) for future cold admin state

The OpenZeppelin `BeaconProxy` stores its `_beacon` address as bytecode `immutable` (zero storage reads on delegatecall) and writes the ERC-1967 beacon slot only once at proxy construction.

## Event-Driven Aggregator / Takerbot Discovery

External systems (such as Takerbot and Moose) can discover and track every factory-deployed Prop AMM purely via events without restarting:

1. Watch `PropAMMFactory.PropAMMDeployed(propAMM, beacon, admin, implementation, poolId, index)`.
2. Snapshot `propAMM.getPoolData(0, 20)` at a pinned block hash.
3. Follow all pool events:
   - `MakerPageUpdated(lane, payload, control)` (lanes `1`=prices, `2`=risk, `4`=wrappers, `8`=caps)
   - `MakerInventoryUpdated(index, token, balance)`
   - `MakerMultiplierUpdated(token, multiplier)`
   - `MakerLendingExposureUpdated(venue, category, sequence, offset)`
   - `MakerWmonBalanceCheckpoint(balance)` and `NativeBalanceCheckpoint(balance)`
   - `MakerTokenAdded(...)` and `MakerTokenRetired(...)`
   - `TokenEnabledSet(index, token, enabled, tokenEnabledMask)`
   - `PairEnabledSet(tokenIn, tokenOut, inIndex, outIndex, enabled, pairMask0, pairMask1)`
   - `DefenseConfigUpdated(packedConfig)`
   - `Paused(paused)`
   - `UpgradeableBeacon.Upgraded(implementation)` on the AMM's `beacon` address
