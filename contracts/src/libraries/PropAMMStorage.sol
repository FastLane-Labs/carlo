// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @notice Persistent state for a single PropAMM instance, packed into one
///         Monad MIP-8 page (slots 0..127).
/// @dev Slot 0 carries only the empty-word marker. Every quote and external swap
///      reads exclusively from slots 1..127 (including token addresses, pair
///      enablement masks, configurable defenses, inventory, and xStock multipliers).
///      Cold admin structures (pendingAdmin, approvedUpdaters, dynamic Euler vaults)
///      live at slots >= 128 and are never touched on the quote/swap path.
library PropAMMStorage {
    // Reserved physical encoding for logical zero on non-inventory Page 0 slots.
    uint256 internal constant ZERO = uint256(1) << 255;

    uint8 internal constant LAYOUT_VERSION = 9;
    uint8 internal constant WIRE_VERSION = 9;
    uint8 internal constant MODEL_VERSION = 4;
    uint8 internal constant MAX_TOKENS = 20;
    uint8 internal constant MAX_CATEGORIES = 20;

    // -------------------------------------------------------------------------
    // Page 0 slot indices (strictly within slots 0..127 = 1 MIP-8 page)
    // -------------------------------------------------------------------------
    uint16 internal constant NATIVE = 1;
    uint16 internal constant CONTROL = 2;
    uint16 internal constant DEFENSE_CONFIG = 3;
    uint16 internal constant METADATA = 4;
    uint16 internal constant ADMIN = 5;
    uint16 internal constant TAKER_AND_FLAGS = 6;
    uint16 internal constant PAIR_ENABLED = 7; // 2 slots (7..8), 250 bits in slot 7 + 130 bits in slot 8 = 380 directed pairs
    uint16 internal constant TOKEN = 9; // 20 slots (9..28), 1 slot per token (address + metadata + spreads + wrapper)
    uint16 internal constant PRICE = 29; // 5 slots (29..33), 20 uint64 prices, 4 per word
    uint16 internal constant CATEGORY = 34; // 7 slots (34..40), 20 85-bit category policies, 3 per word
    uint16 internal constant COVARIANCE = 41; // 14 slots (41..54), 210 int16 lower-triangle entries, 15 per word (bits 0..239)
    uint16 internal constant PAIR_SPREAD = 55; // 13 slots (55..67), 190 uint16 unordered pair spreads, 15 per word (bits 0..239)
    uint16 internal constant WRAPPER = 68; // 5 slots (68..72), 20 uint64 wrapper coefficients, 4 per word (< 2^63)
    uint16 internal constant TARGET = 73; // 5 slots (73..77), 20 uint64 category micro-USD targets, 4 per word (< 2^63)
    uint16 internal constant TOKEN_CAP = 78; // 2 slots (78..79), 20 uint24 caps, 10 per word
    uint16 internal constant CATEGORY_CAP = 80; // 2 slots (80..81), 20 uint24 USD caps, 10 per word
    uint16 internal constant INVENTORY = 82; // 10 slots (82..91), 20 uint128 accounted units, 2 per word
    uint16 internal constant INVENTORY_ZERO = 92; // 1 slot (92), 10-bit zero-encoding bitmap for slots 82..91
    uint16 internal constant MULTIPLIER = 93; // 10 slots (93..102), 20 uint128 stored xStock multipliers, 2 per word
    uint16 internal constant NEVERLAND_POOL = 103; // address:160 | borrowMask:20
    uint16 internal constant NEVERLAND_PROVIDER = 104;
    uint16 internal constant NEVERLAND_ORACLE = 105;
    uint16 internal constant NEVERLAND_COLLATERAL = 106;
    uint16 internal constant EULER_EVC = 107; // address:160 | lendingSequence:32
    uint16 internal constant NATIVE_WRAPPER = 108; // wmon:160 | wmonIndex:8 | hasWmon:1
    uint16 internal constant FASTLANE_AUCTION = 109; // fastlaneAuction:160
    /// @notice Slot 127 (the 128th storage slot, 0-indexed 0..127) is owned exclusively by
    ///         `PropAMMProxy` and holds the proxy's live implementation address so proxy dispatch
    ///         shares MIP-8 Page 0 with all hot quote/swap state.
    uint16 internal constant PROXY_IMPLEMENTATION = 127;
    uint16 internal constant LAST = 127;

    // -------------------------------------------------------------------------
    // CONTROL (slot 2) bit layout — matches ThogAMM schema
    // -------------------------------------------------------------------------
    uint8 internal constant TOKEN_COUNT_SHIFT = 8;
    uint8 internal constant CATEGORY_COUNT_SHIFT = 14;
    uint8 internal constant SEQUENCE_SHIFT = 20;
    uint8 internal constant BLOCK_SHIFT = 36;
    uint8 internal constant SIDES_SHIFT = 68;
    uint256 internal constant PAUSED = uint256(1) << 132;
    uint256 internal constant ENABLED = uint256(1) << 133;
    uint256 internal constant RISK_READY = uint256(1) << 134;
    uint256 internal constant WRAPPER_READY = uint256(1) << 135;
    uint8 internal constant MAX_AGE_SHIFT = 138;
    uint8 internal constant WIDEN_SHIFT = 146;
    uint8 internal constant LAMBDA_SHIFT = 162;

    // -------------------------------------------------------------------------
    // Other slot bit shifts
    // -------------------------------------------------------------------------
    uint8 internal constant CONFIG_DATA_SHIFT = 160;
    uint8 internal constant TOKEN_ENABLED_SHIFT = 160;
    uint8 internal constant TOKEN_RISK_READY_SHIFT = 180;
    uint8 internal constant TOKEN_WRAPPER_READY_SHIFT = 200;
    uint256 internal constant SHADOW_MODE_BIT = uint256(1) << 220;
    uint8 internal constant RISK_SEQUENCE_SHIFT = 64;
    uint8 internal constant WRAPPER_SEQUENCE_SHIFT = 96;
    uint8 internal constant BORROW_MASK_SHIFT = 160;
    uint8 internal constant WMON_INDEX_SHIFT = 160;
    uint8 internal constant HAS_WMON_SHIFT = 168;
    uint256 internal constant PAIR_BITS_PER_WORD = 250;
    uint8 internal constant COVARIANCE_PER_WORD = 15;
    uint8 internal constant PAIR_SPREAD_PER_WORD = 15;

    uint256 internal constant INITIAL_METADATA = uint256(LAYOUT_VERSION)
        | (uint256(WIRE_VERSION) << 8)
        | (uint256(MODEL_VERSION) << 16)
        | (uint256(1) << 24)
        | (uint256(MAX_TOKENS) << 56);

    // -------------------------------------------------------------------------
    // Transient multi-dimensional quote-cache version slots (EIP-1153)
    // -------------------------------------------------------------------------
    uint256 internal constant T_QUOTE_GLOBAL_VER = uint256(keccak256("montePropAMM.quoteCache.v1.globalVer"));
    uint256 internal constant T_QUOTE_CAT_VERSIONS = T_QUOTE_GLOBAL_VER + 1;
    /// @notice Per-tx transient bitmask of rebasing token indices whose live issuer multiplier
    ///         has already been verified equal to `S.MULTIPLIER` in the current transaction.
    uint256 internal constant T_XSTOCK_MULT_VERIFIED = uint256(keccak256("montePropAMM.xstockMultVerified.v1"));

    /// @notice Configurable onchain execution defense parameters stored in slot 3 (`DEFENSE_CONFIG`).
    struct DefenseConfig {
        bool enabled;
        bool fastlaneEnabled;
        bool priorityFeeEnabled;
        bool sameBlockDiscountEnabled;
        uint16 fastlaneFrictionUnits; // 0.01 bp (default 1200 = 12 bp)
        uint16 tier1RatioBps; // priorityFee / baseFee in bps (default 5000 = 0.5x => gasPrice > 1.5x baseFee)
        uint16 tier1FrictionUnits; // 0.01 bp (default 600 = 6 bp)
        uint16 tier2RatioBps; // priorityFee / baseFee in bps (default 10000 = 1.0x => gasPrice > 2.0x baseFee)
        uint16 tier2FrictionUnits; // 0.01 bp (default 800 = 8 bp)
        uint16 tier3RatioBps; // priorityFee / baseFee in bps (default 15000 = 1.5x => gasPrice > 2.5x baseFee)
        uint16 tier3FrictionUnits; // 0.01 bp (default 1200 = 12 bp)
        uint8 sameBlockDivisor; // divides raw friction on same-block price (default 4)
        uint16 sameBlockSubtractUnits; // subtracted after division, floored at 0 (default 100 = 1 bp)
        uint16 zeroBaseFeeFrictionUnits; // applied when baseFee == 0 and gasPrice > 0 (default 1200 = 12 bp)
    }

    /// @dev Compiler-visible declaration occupying slots 1..127 in PropAMM.
    struct Page {
        uint256 nativeConfig; // 1
        uint256 control; // 2
        uint256 defenseConfig; // 3
        uint256 metadata; // 4
        uint256 admin; // 5
        uint256 takerAndFlags; // 6
        uint256[2] pairEnabled; // 7..8
        uint256[20] tokens; // 9..28
        uint256[5] prices; // 29..33
        uint256[7] categories; // 34..40
        uint256[14] covariance; // 41..54
        uint256[13] pairSpreads; // 55..67
        uint256[5] wrapper; // 68..72
        uint256[5] targets; // 73..77
        uint256[2] tokenCaps; // 78..79
        uint256[2] categoryCaps; // 80..81
        uint256[10] inventory; // 82..91
        uint256 inventoryZero; // 92
        uint256[10] multipliers; // 93..102
        uint256 neverlandPoolConfig; // 103
        uint256 neverlandDataProvider; // 104
        uint256 neverlandOracle; // 105
        uint256 neverlandCollateral; // 106
        uint256 eulerEvcAndSeq; // 107
        uint256 nativeWrapperConfig; // 108
        uint256 fastlaneAuction; // 109
        uint256[17] pageReserved; // 110..126
        uint256 proxyImplementation; // 127 (owned exclusively by PropAMMProxy)
    }

    function defaultDefenseConfig() internal pure returns (DefenseConfig memory cfg) {
        cfg.enabled = true;
        cfg.fastlaneEnabled = true;
        cfg.priorityFeeEnabled = true;
        cfg.sameBlockDiscountEnabled = true;
        cfg.fastlaneFrictionUnits = 1200; // 12 bp
        cfg.tier1RatioBps = 5000; // priorityFee > 0.5 * baseFee (gasPrice > 1.5x baseFee)
        cfg.tier1FrictionUnits = 600; // 6 bp
        cfg.tier2RatioBps = 10000; // priorityFee > 1.0 * baseFee (gasPrice > 2.0x baseFee)
        cfg.tier2FrictionUnits = 800; // 8 bp
        cfg.tier3RatioBps = 15000; // priorityFee > 1.5 * baseFee (gasPrice > 2.5x baseFee)
        cfg.tier3FrictionUnits = 1200; // 12 bp
        cfg.sameBlockDivisor = 4;
        cfg.sameBlockSubtractUnits = 100; // 1 bp
        cfg.zeroBaseFeeFrictionUnits = 1200; // 12 bp
    }

    function packDefenseConfig(DefenseConfig memory cfg) internal pure returns (uint256 packed) {
        require(
            cfg.fastlaneFrictionUnits < 1_000_000
                && cfg.tier1FrictionUnits < 1_000_000
                && cfg.tier2FrictionUnits < 1_000_000
                && cfg.tier3FrictionUnits < 1_000_000
                && cfg.zeroBaseFeeFrictionUnits < 1_000_000,
            "defense: friction range"
        );
        if (cfg.priorityFeeEnabled) {
            require(
                cfg.tier1RatioBps <= cfg.tier2RatioBps && cfg.tier2RatioBps <= cfg.tier3RatioBps,
                "defense: tier ordering"
            );
        }
        if (cfg.sameBlockDiscountEnabled) {
            require(cfg.sameBlockDivisor > 0, "defense: zero divisor");
        }
        if (cfg.enabled) packed |= 1;
        if (cfg.fastlaneEnabled) packed |= 1 << 1;
        if (cfg.priorityFeeEnabled) packed |= 1 << 2;
        if (cfg.sameBlockDiscountEnabled) packed |= 1 << 3;
        packed |= uint256(cfg.fastlaneFrictionUnits) << 4;
        packed |= uint256(cfg.tier1RatioBps) << 20;
        packed |= uint256(cfg.tier1FrictionUnits) << 36;
        packed |= uint256(cfg.tier2RatioBps) << 52;
        packed |= uint256(cfg.tier2FrictionUnits) << 68;
        packed |= uint256(cfg.tier3RatioBps) << 84;
        packed |= uint256(cfg.tier3FrictionUnits) << 100;
        packed |= uint256(cfg.sameBlockDivisor) << 116;
        packed |= uint256(cfg.sameBlockSubtractUnits) << 124;
        packed |= uint256(cfg.zeroBaseFeeFrictionUnits) << 140;
    }

    function unpackDefenseConfig(uint256 packed) internal pure returns (DefenseConfig memory cfg) {
        cfg.enabled = (packed & 1) != 0;
        cfg.fastlaneEnabled = (packed & (1 << 1)) != 0;
        cfg.priorityFeeEnabled = (packed & (1 << 2)) != 0;
        cfg.sameBlockDiscountEnabled = (packed & (1 << 3)) != 0;
        cfg.fastlaneFrictionUnits = uint16(packed >> 4);
        cfg.tier1RatioBps = uint16(packed >> 20);
        cfg.tier1FrictionUnits = uint16(packed >> 36);
        cfg.tier2RatioBps = uint16(packed >> 52);
        cfg.tier2FrictionUnits = uint16(packed >> 68);
        cfg.tier3RatioBps = uint16(packed >> 84);
        cfg.tier3FrictionUnits = uint16(packed >> 100);
        cfg.sameBlockDivisor = uint8(packed >> 116);
        cfg.sameBlockSubtractUnits = uint16(packed >> 124);
        cfg.zeroBaseFeeFrictionUnits = uint16(packed >> 140);
    }

    function read(uint16 slot) internal view returns (uint256 word) {
        assembly ("memory-safe") {
            word := sload(slot)
        }
        if (slot >= INVENTORY && slot < INVENTORY_ZERO) {
            return read(INVENTORY_ZERO) & (uint256(1) << (slot - INVENTORY)) == 0 ? word : 0;
        }
        if (word == ZERO) return 0;
    }

    function readInventoryUnits(uint8 index, uint256 invZero) internal view returns (uint256) {
        uint16 offset = uint16(index >> 1);
        if (invZero & (uint256(1) << offset) != 0) return 0;
        uint256 word;
        uint16 slot = INVENTORY + offset;
        assembly ("memory-safe") {
            word := sload(slot)
        }
        return (word >> ((index & 1) * 128)) & type(uint128).max;
    }

    function _storeWord(uint16 slot, uint256 word) private {
        require(slot < PROXY_IMPLEMENTATION, "propamm: reserved proxy slot");
        require(word != ZERO, "propamm: reserved zero encoding");
        if (word == 0) word = ZERO;
        assembly ("memory-safe") {
            sstore(slot, word)
        }
    }

    function write(uint16 slot, uint256 word) internal {
        if (slot >= INVENTORY && slot < INVENTORY_ZERO) {
            _writeInventorySlot(slot, word);
            invalidateQuoteGlobal();
            return;
        }
        _storeWord(slot, word);
        if (
            slot == CONTROL || slot == DEFENSE_CONFIG || slot == TAKER_AND_FLAGS
                || (slot >= PAIR_ENABLED && slot <= MULTIPLIER + 9) || slot == NATIVE_WRAPPER
        ) {
            invalidateQuoteGlobal();
        }
    }

    function writeBatch(uint16 slot, uint256 word) internal {
        _storeWord(slot, word);
    }

    function writeMaskedBatch(uint16 slot, uint256 mask, uint256 word) internal {
        if (mask == type(uint256).max) _storeWord(slot, word);
        else _storeWord(slot, (read(slot) & ~mask) | (word & mask));
    }

    function writeMasked(uint16 slot, uint256 mask, uint256 word) internal {
        if (mask == type(uint256).max) write(slot, word);
        else write(slot, (read(slot) & ~mask) | (word & mask));
    }

    function setFieldBatch(uint16 first, uint256 index, uint8 width, uint8 perWord, uint256 value) internal {
        uint16 slot = first + uint16(index / perWord);
        uint256 shift = (index % perWord) * width;
        uint256 mask = ((uint256(1) << width) - 1) << shift;
        _storeWord(slot, (read(slot) & ~mask) | (value << shift));
    }

    function writeInventoryUnit(uint8 index, uint256 value, uint8 category) internal {
        uint16 slot = INVENTORY + uint16(index >> 1);
        uint256 shift = (index & 1) * 128;
        uint256 mask = uint256(type(uint128).max) << shift;
        uint256 next = (read(slot) & ~mask) | (value << shift);
        _writeInventorySlot(slot, next);
        invalidateQuoteCategory(category);
    }

    function _writeInventorySlot(uint16 slot, uint256 word) private {
        uint256 bit = uint256(1) << (slot - INVENTORY);
        uint256 previous = read(INVENTORY_ZERO);
        uint256 next = word == 0 ? previous | bit : previous & ~bit;
        if (next != previous) {
            uint256 storedZero = next == 0 ? ZERO : next;
            assembly ("memory-safe") {
                sstore(INVENTORY_ZERO, storedZero)
            }
        }
        if (word == 0) word = ZERO;
        assembly ("memory-safe") {
            sstore(slot, word)
        }
    }

    function readTransient(uint256 slot) internal view returns (uint256 value) {
        assembly ("memory-safe") {
            value := tload(slot)
        }
    }

    function writeTransient(uint256 slot, uint256 value) internal {
        assembly ("memory-safe") {
            tstore(slot, value)
        }
    }

    function invalidateQuoteGlobal() internal {
        uint256 globalSlot = T_QUOTE_GLOBAL_VER;
        uint256 catSlot = T_QUOTE_CAT_VERSIONS;
        uint256 multSlot = T_XSTOCK_MULT_VERIFIED;
        assembly ("memory-safe") {
            let g := tload(globalSlot)
            if g {
                tstore(globalSlot, add(g, 1))
                tstore(catSlot, 0)
            }
            if tload(multSlot) {
                tstore(multSlot, 0)
            }
        }
    }

    function invalidateQuoteCategory(uint8 category) internal {
        uint256 globalSlot = T_QUOTE_GLOBAL_VER;
        uint256 catSlot = T_QUOTE_CAT_VERSIONS;
        assembly ("memory-safe") {
            let g := tload(globalSlot)
            if g {
                let vers := tload(catSlot)
                let shift := shl(3, category)
                switch eq(and(shr(shift, vers), 0xff), 0xff)
                case 1 {
                    tstore(globalSlot, add(g, 1))
                    tstore(catSlot, 0)
                }
                default {
                    tstore(catSlot, add(vers, shl(shift, 1)))
                }
            }
        }
    }

    function ownedMask(uint16 slot) internal pure returns (uint256) {
        if (slot == 0 || slot > LAST) return 0;
        if (slot == NATIVE) return ((uint256(1) << 249) - 1) & ~uint256(254);
        if (slot == CONTROL) return ((uint256(1) << 194) - 1) & ~(uint256(3) << 136);
        if (slot == DEFENSE_CONFIG) return (uint256(1) << 156) - 1;
        if (slot == METADATA) return (uint256(1) << 128) - 1;
        if (slot == ADMIN) return type(uint160).max;
        if (slot == TAKER_AND_FLAGS) return (uint256(1) << 221) - 1;
        if (slot == PAIR_ENABLED) return (uint256(1) << 250) - 1;
        if (slot == PAIR_ENABLED + 1) return (uint256(1) << 130) - 1;
        if (slot >= TOKEN && slot < PRICE) return (uint256(1) << 231) - 1;
        if (slot >= CATEGORY && slot < COVARIANCE) {
            return (uint256(1) << (slot == COVARIANCE - 1 ? 170 : 255)) - 1;
        }
        if (slot >= COVARIANCE && slot < PAIR_SPREAD) return (uint256(1) << 240) - 1; // 15 * 16 = 240 bits (14 * 15 = 210 exact)
        if (slot >= PAIR_SPREAD && slot < WRAPPER) {
            return (uint256(1) << (slot == WRAPPER - 1 ? 160 : 240)) - 1; // 190 % 15 = 10 fields * 16 bits
        }
        if (slot >= TOKEN_CAP && slot < INVENTORY) return (uint256(1) << 240) - 1;
        if (slot == INVENTORY_ZERO) return (uint256(1) << 10) - 1;
        if (slot == NEVERLAND_POOL) return (uint256(1) << 180) - 1;
        if (slot >= NEVERLAND_PROVIDER && slot <= NEVERLAND_COLLATERAL) return type(uint160).max;
        if (slot == EULER_EVC) return (uint256(1) << 192) - 1;
        if (slot == NATIVE_WRAPPER) return (uint256(1) << 169) - 1;
        if (slot == FASTLANE_AUCTION) return type(uint160).max;
        if (slot > FASTLANE_AUCTION) return 0;
        return type(uint256).max;
    }

    function initializePage() internal {
        for (uint16 slot; slot < PROXY_IMPLEMENTATION; ++slot) {
            if (read(slot) == 0) {
                if (slot >= INVENTORY && slot < INVENTORY_ZERO) {
                    _writeInventorySlot(slot, 0);
                } else {
                    _storeWord(slot, 0);
                }
            }
        }
        write(METADATA, INITIAL_METADATA);
        write(DEFENSE_CONFIG, packDefenseConfig(defaultDefenseConfig()));
    }

    function requireInitialized() internal view {
        require(uint8(read(CONTROL)) == LAYOUT_VERSION, "propamm: not initialized");
    }

    function field(uint16 first, uint256 index, uint8 width, uint8 perWord) internal view returns (uint256) {
        return (read(first + uint16(index / perWord)) >> ((index % perWord) * width)) & ((uint256(1) << width) - 1);
    }

    function setField(uint16 first, uint256 index, uint8 width, uint8 perWord, uint256 value) internal {
        uint16 slot = first + uint16(index / perWord);
        uint256 shift = (index % perWord) * width;
        uint256 mask = ((uint256(1) << width) - 1) << shift;
        write(slot, (read(slot) & ~mask) | (value << shift));
    }

    function addressAt(uint16 slot) internal view returns (address) {
        return address(uint160(read(slot)));
    }

    function setAddress(uint16 slot, address value) internal {
        write(slot, (read(slot) & ~uint256(type(uint160).max)) | uint160(value));
    }

    function admin() internal view returns (address) {
        return addressAt(ADMIN);
    }

    function takerContract() internal view returns (address) {
        return addressAt(TAKER_AND_FLAGS);
    }

    function fastlaneAuction() internal view returns (address) {
        return addressAt(FASTLANE_AUCTION);
    }

    function wmon() internal view returns (address) {
        return addressAt(NATIVE_WRAPPER);
    }

    function wmonTokenIndex() internal view returns (uint8 index, bool has) {
        uint256 word = read(NATIVE_WRAPPER);
        has = (word >> HAS_WMON_SHIFT) & 1 != 0;
        index = uint8(word >> WMON_INDEX_SHIFT);
    }

    function setWmonTokenIndex(uint8 index, bool has) internal {
        uint256 mask = (uint256(0x1ff) << WMON_INDEX_SHIFT);
        uint256 val = has ? (uint256(index) << WMON_INDEX_SHIFT) | (uint256(1) << HAS_WMON_SHIFT) : 0;
        writeMasked(NATIVE_WRAPPER, mask, val);
    }

    function tokenEnabledMask() internal view returns (uint256) {
        return (read(TAKER_AND_FLAGS) >> TOKEN_ENABLED_SHIFT) & ((uint256(1) << MAX_TOKENS) - 1);
    }

    function isTokenEnabled(uint8 index) internal view returns (bool) {
        return (read(TAKER_AND_FLAGS) >> (TOKEN_ENABLED_SHIFT + index)) & 1 != 0;
    }

    function setTokenEnabledBit(uint8 index, bool enabled) internal returns (uint256 maskAfter) {
        uint256 word = read(TAKER_AND_FLAGS);
        uint256 bit = uint256(1) << (TOKEN_ENABLED_SHIFT + index);
        uint256 next = enabled ? (word | bit) : (word & ~bit);
        write(TAKER_AND_FLAGS, next);
        maskAfter = (next >> TOKEN_ENABLED_SHIFT) & ((uint256(1) << MAX_TOKENS) - 1);
    }

    function tokenRiskReadyMask() internal view returns (uint256) {
        return (read(TAKER_AND_FLAGS) >> TOKEN_RISK_READY_SHIFT) & ((uint256(1) << MAX_TOKENS) - 1);
    }

    function tokenWrapperReadyMask() internal view returns (uint256) {
        return (read(TAKER_AND_FLAGS) >> TOKEN_WRAPPER_READY_SHIFT) & ((uint256(1) << MAX_TOKENS) - 1);
    }

    function isTokenRiskReady(uint8 index) internal view returns (bool) {
        return (read(TAKER_AND_FLAGS) >> (TOKEN_RISK_READY_SHIFT + index)) & 1 != 0;
    }

    function isTokenWrapperReady(uint8 index) internal view returns (bool) {
        return (read(TAKER_AND_FLAGS) >> (TOKEN_WRAPPER_READY_SHIFT + index)) & 1 != 0;
    }

    function setTokenRiskReadyMask(uint256 mask) internal {
        uint256 widthMask = ((uint256(1) << MAX_TOKENS) - 1);
        writeMasked(TAKER_AND_FLAGS, widthMask << TOKEN_RISK_READY_SHIFT, (mask & widthMask) << TOKEN_RISK_READY_SHIFT);
    }

    function setTokenWrapperReadyMask(uint256 mask) internal {
        uint256 widthMask = ((uint256(1) << MAX_TOKENS) - 1);
        writeMasked(
            TAKER_AND_FLAGS, widthMask << TOKEN_WRAPPER_READY_SHIFT, (mask & widthMask) << TOKEN_WRAPPER_READY_SHIFT
        );
    }

    function clearTokenReadyBits(uint8 index) internal {
        uint256 clearMask = (uint256(1) << (TOKEN_RISK_READY_SHIFT + index))
            | (uint256(1) << (TOKEN_WRAPPER_READY_SHIFT + index));
        writeMasked(TAKER_AND_FLAGS, clearMask, 0);
    }

    function isShadowMode() internal view returns (bool) {
        return (read(TAKER_AND_FLAGS) & SHADOW_MODE_BIT) != 0;
    }

    function setShadowMode(bool enabled) internal {
        writeMasked(TAKER_AND_FLAGS, SHADOW_MODE_BIT, enabled ? SHADOW_MODE_BIT : 0);
    }

    /// @dev Directed pair index in [0, 379] for MAX_TOKENS = 20.
    function directedPairBitIndex(uint8 inIdx, uint8 outIdx) internal pure returns (uint256) {
        require(inIdx < MAX_TOKENS && outIdx < MAX_TOKENS && inIdx != outIdx, "propamm: bad pair");
        return uint256(inIdx) * (MAX_TOKENS - 1) + (outIdx > inIdx ? outIdx - 1 : outIdx);
    }

    function isDirectedPairEnabled(uint8 inIdx, uint8 outIdx) internal view returns (bool) {
        uint256 p = directedPairBitIndex(inIdx, outIdx);
        uint16 slot = PAIR_ENABLED + uint16(p / PAIR_BITS_PER_WORD);
        uint256 bitOffset = p % PAIR_BITS_PER_WORD;
        return (read(slot) >> bitOffset) & 1 != 0;
    }

    function setDirectedPairBit(uint8 inIdx, uint8 outIdx, bool enabled) internal {
        uint256 p = directedPairBitIndex(inIdx, outIdx);
        uint16 slot = PAIR_ENABLED + uint16(p / PAIR_BITS_PER_WORD);
        uint256 bit = uint256(1) << (p % PAIR_BITS_PER_WORD);
        uint256 word = read(slot);
        write(slot, enabled ? (word | bit) : (word & ~bit));
    }

    function registryGeneration() internal view returns (uint32) {
        return uint32(read(METADATA) >> 24);
    }

    function advanceRegistryGeneration() internal returns (uint32 next) {
        next = registryGeneration() + 1;
        writeMasked(METADATA, uint256(type(uint32).max) << 24, uint256(next) << 24);
    }

    function riskSequence() internal view returns (uint32) {
        return uint32(read(METADATA) >> RISK_SEQUENCE_SHIFT);
    }

    function setRiskSequence(uint32 next) internal {
        writeMasked(METADATA, uint256(type(uint32).max) << RISK_SEQUENCE_SHIFT, uint256(next) << RISK_SEQUENCE_SHIFT);
    }

    function wrapperSequence() internal view returns (uint32) {
        return uint32(read(METADATA) >> WRAPPER_SEQUENCE_SHIFT);
    }

    function setWrapperSequence(uint32 next) internal {
        writeMasked(
            METADATA, uint256(type(uint32).max) << WRAPPER_SEQUENCE_SHIFT, uint256(next) << WRAPPER_SEQUENCE_SHIFT
        );
    }

    function lendingSequence() internal view returns (uint32) {
        return uint32(read(EULER_EVC) >> CONFIG_DATA_SHIFT);
    }

    function advanceLendingSequence() internal returns (uint32 next) {
        next = lendingSequence() + 1;
        writeMasked(EULER_EVC, uint256(type(uint32).max) << CONFIG_DATA_SHIFT, uint256(next) << CONFIG_DATA_SHIFT);
    }
}
