// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {ERC20} from "solmate/tokens/ERC20.sol";
import {IPropAMMRegistry as R} from "../interfaces/IPropAMMRegistry.sol";
import {INeverlandPoolDataProvider} from "../interfaces/INeverland.sol";
import {IEthereumVaultConnector, IEVault} from "../interfaces/IEuler.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";
import {PropAMMInventory as I} from "./PropAMMInventory.sol";

/// @notice Dynamic storage-backed token/category registry living inside MIP-8 Page 0.
library PropAMMPoolData {
    uint8 internal constant MAX_TOKENS = S.MAX_TOKENS;
    uint256 internal constant MIN_PRICE_MANTISSA = 2_000_000;

    // Bit shifts inside each single-slot token record (slots 9..28)
    uint8 internal constant TOKEN_DECIMALS_SHIFT = 160;
    uint8 internal constant TOKEN_CATEGORY_SHIFT = 165;
    uint8 internal constant TOKEN_REBASING_SHIFT = 170;
    uint8 internal constant TOKEN_BID_SPREAD_SHIFT = 171;
    uint8 internal constant TOKEN_ASK_SPREAD_SHIFT = 187;
    uint8 internal constant VOLUME_RATE_SHIFT = 203;
    uint8 internal constant WRAPPER_KIND_SHIFT = 219;
    uint8 internal constant WRAPPER_REFUND_SHIFT = 221;

    struct TokenInfo {
        uint8 index;
        uint8 category;
        uint8 decimals;
        bool isRebasing;
    }

    function counts() internal view returns (uint8 tokens, uint8 categories) {
        uint256 control = S.read(S.CONTROL);
        return (uint8(control >> S.TOKEN_COUNT_SHIFT) & 63, uint8(control >> S.CATEGORY_COUNT_SHIFT) & 63);
    }

    function tokenCount() internal view returns (uint8 count) {
        (count,) = counts();
    }

    function categoryCount() internal view returns (uint8 count) {
        (, count) = counts();
    }

    function tokenWord(uint8 index) internal view returns (uint256) {
        return S.read(S.TOKEN + index);
    }

    function setTokenWord(uint8 index, uint256 word) internal {
        S.write(S.TOKEN + index, word);
    }

    function tokenAt(uint8 index) internal view returns (address) {
        return address(uint160(tokenWord(index)));
    }

    function categoryWord(uint8 category) internal view returns (uint256) {
        return S.field(S.CATEGORY, category, 85, 3);
    }

    function setExternalOffset(uint8 category, int64 offset) internal {
        uint256 policy = categoryWord(category);
        S.setField(S.CATEGORY, category, 85, 3, (policy & ~uint256(type(uint64).max)) | uint64(offset));
    }

    function infoFromWord(uint8 index, uint256 word) internal pure returns (TokenInfo memory info) {
        info.index = index;
        info.decimals = uint8(word >> TOKEN_DECIMALS_SHIFT) & 31;
        info.category = uint8(word >> TOKEN_CATEGORY_SHIFT) & 31;
        info.isRebasing = (word >> TOKEN_REBASING_SHIFT) & 1 != 0;
    }

    /// @dev Linear scan over at most MAX_TOKENS (20) warm Page-0 slots — zero out-of-page SLOADs.
    function resolve(address token) internal view returns (TokenInfo memory info, bool ok) {
        if (token == address(0)) return (info, false);
        uint8 count = tokenCount();
        for (uint8 i; i < count; ++i) {
            uint256 word = S.read(S.TOKEN + i);
            if (address(uint160(word)) == token) {
                return (infoFromWord(i, word), true);
            }
        }
        return (info, false);
    }

    function inventoryBalanceByIndex(uint8 index) internal view returns (uint256) {
        return I.amountByIndex(index, I.physicalUnitsByIndex(index));
    }

    function packedPrice(uint8 index) internal view returns (uint64) {
        return uint64(S.field(S.PRICE, index, 64, 4));
    }

    function price(uint8 index, bool upper) internal view returns (uint256) {
        return decodePrice(packedPrice(index), upper);
    }

    function decodePrice(uint64 value, bool upper) internal pure returns (uint256) {
        uint256 mantissa = uint56(value);
        uint8 exponent = uint8(value >> 56);
        if (mantissa < MIN_PRICE_MANTISSA || exponent > 18) return 0;
        return (mantissa + (upper ? 1 : 0)) * 10 ** (18 - exponent);
    }

    function validatePrice(uint64 value) internal pure {
        require(uint56(value) >= MIN_PRICE_MANTISSA && value >> 56 <= 18, "maker: bad price");
    }

    function tryEncodePrice(uint256 priceWad) internal pure returns (uint64 encoded, bool ok) {
        uint8 exponent = 18;
        while (priceWad > type(uint56).max && exponent != 0) {
            priceWad /= 10;
            --exponent;
        }
        if (priceWad > type(uint56).max || priceWad < MIN_PRICE_MANTISSA) return (0, false);
        return (uint64(priceWad) | (uint64(exponent) << 56), true);
    }

    function encodePrice(uint256 priceWad) internal pure returns (uint64) {
        (uint64 encoded, bool ok) = tryEncodePrice(priceWad);
        require(ok, "maker: price range");
        return encoded;
    }

    function pairLocation(uint8 left, uint8 right) internal pure returns (uint16 slot, uint8 offset) {
        if (left > right) (left, right) = (right, left);
        uint256 idx = uint256(right) * (right - 1) / 2 + left;
        return (S.PAIR_SPREAD + uint16(idx / S.PAIR_SPREAD_PER_WORD), uint8((idx % S.PAIR_SPREAD_PER_WORD) * 16));
    }

    function covarianceLocation(uint8 left, uint8 right) internal pure returns (uint16 slot, uint8 offset) {
        if (left > right) (left, right) = (right, left);
        uint256 idx = uint256(right) * (right + 1) / 2 + left;
        return (S.COVARIANCE + uint16(idx / S.COVARIANCE_PER_WORD), uint8((idx % S.COVARIANCE_PER_WORD) * 16));
    }

    function covariance(uint8 left, uint8 right) internal view returns (int256) {
        (uint16 slot, uint8 offset) = covarianceLocation(left, right);
        return int16(uint16(S.read(slot) >> offset));
    }

    function pairSpread(uint8 left, uint8 right) internal view returns (uint256) {
        (uint16 slot, uint8 offset) = pairLocation(left, right);
        return uint16(S.read(slot) >> offset);
    }

    function ref(uint16 slot, uint8 offset, uint8 width) internal pure returns (uint32) {
        return (uint32(slot) << 16) | (uint32(offset) << 8) | width;
    }

    function inventoryRef(uint8 category) internal pure returns (uint32) {
        return ref(S.CATEGORY + category / 3, (category % 3) * 85, 64);
    }

    function categorySpreadRef(uint8 category) internal pure returns (uint32) {
        return ref(S.CATEGORY + category / 3, (category % 3) * 85 + 64, 16);
    }

    function metadata(uint8 index) internal view returns (R.TokenMetadata memory m) {
        uint256 word = tokenWord(index);
        TokenInfo memory info = infoFromWord(index, word);
        m.token = address(uint160(word));
        m.decimals = info.decimals;
        m.category = info.category;
        m.price = ref(S.PRICE + index / 4, (index % 4) * 64, 64);
        m.tokenBidSpread = ref(S.TOKEN + index, TOKEN_BID_SPREAD_SHIFT, 16);
        m.tokenAskSpread = ref(S.TOKEN + index, TOKEN_ASK_SPREAD_SHIFT, 16);
        m.volumeRate = ref(S.TOKEN + index, VOLUME_RATE_SHIFT, 16);
        m.categorySpread = categorySpreadRef(info.category);
        m.inventory = inventoryRef(info.category);
        m.sides = ref(S.CONTROL, S.SIDES_SHIFT + index * 2, 2);
        m.postedBlock = ref(S.CONTROL, S.BLOCK_SHIFT, 32);
        m.sequence = ref(S.CONTROL, S.SEQUENCE_SHIFT, 16);
        m.inventoryCap = ref(S.TOKEN_CAP + index / 10, (index % 10) * 24, 24);
        if (index != 0) {
            (uint16 slot, uint8 offset) = pairLocation(0, index);
            m.pairStart = ref(slot, offset, 16);
        }
    }

    function categoryMetadata(uint8 category) internal view returns (R.CategoryMetadata memory m) {
        m.anchorTokenIndex = uint8(categoryWord(category) >> 80);
        m.price = metadata(m.anchorTokenIndex).price;
        m.inventory = inventoryRef(category);
        m.spread = categorySpreadRef(category);
        m.postedBlock = ref(S.CONTROL, S.BLOCK_SHIFT, 32);
        m.inventoryCap = ref(S.CATEGORY_CAP + category / 10, (category % 10) * 24, 24);
    }

    function add(R.NewToken memory n, bool isRebasing) internal returns (uint8 index) {
        S.requireInitialized();
        (uint8 count, uint8 categories) = counts();
        require(count < MAX_TOKENS, "maker: token limit");
        (, bool exists) = resolve(n.token);
        require(!exists && n.token != address(0) && n.token.code.length != 0, "maker: invalid token");
        require(n.decimals <= 18 && ERC20(n.token).decimals() == n.decimals, "maker: decimals");
        require(n.category <= categories, "maker: category");
        validatePrice(n.price);
        require(n.pairSpreads.length == count, "maker: pair row");

        if (n.category == categories) {
            require(categories < MAX_TOKENS && n.covariance.length == categories + 1, "maker: category row");
            require(n.covariance[categories] >= 0, "maker: negative variance");
            S.setField(S.CATEGORY_CAP, categories, 24, 10, 0);
            S.setField(
                S.CATEGORY,
                categories,
                85,
                3,
                uint256(uint64(n.inventory)) | (uint256(n.categorySpread) << 64) | (uint256(count) << 80)
            );
            for (uint8 left; left <= categories; ++left) {
                uint256 idx = uint256(categories) * (categories + 1) / 2 + left;
                S.setField(S.COVARIANCE, idx, 16, S.COVARIANCE_PER_WORD, uint16(n.covariance[left]));
                require(
                    covariance(left, left) + n.covariance[categories] - 2 * int256(n.covariance[left]) >= 0,
                    "maker: negative pair variance"
                );
            }
            ++categories;
        } else {
            require(n.categorySpread == 0 && n.inventory == 0 && n.covariance.length == 0, "maker: existing category");
        }

        index = count;
        S.setField(S.TOKEN_CAP, index, 24, 10, 0);
        uint256 word = uint256(uint160(n.token))
            | (uint256(n.decimals) << TOKEN_DECIMALS_SHIFT)
            | (uint256(n.category) << TOKEN_CATEGORY_SHIFT)
            | (isRebasing ? (uint256(1) << TOKEN_REBASING_SHIFT) : 0)
            | (uint256(n.tokenBidSpread) << TOKEN_BID_SPREAD_SHIFT)
            | (uint256(n.tokenAskSpread) << TOKEN_ASK_SPREAD_SHIFT)
            | (uint256(n.volumeRate) << VOLUME_RATE_SHIFT);
        setTokenWord(index, word);

        if (n.token == S.wmon() && S.wmon() != address(0)) {
            S.setWmonTokenIndex(index, true);
        }

        // Token, all pairs involving it, and per-token risk/wrapper readiness start DISABLED by default.
        // Existing tokens retain their readiness bits so live pairs suffer zero downtime on listing.
        S.setTokenEnabledBit(index, false);
        S.clearTokenReadyBits(index);

        if (isRebasing) {
            I.syncMultiplierByIndex(index, n.token);
        } else {
            S.setField(S.MULTIPLIER, index, 128, 2, 0);
        }
        uint256 initialUnits = I.physicalUnits(n.token, isRebasing);
        I.set(index, initialUnits);
        S.setField(S.PRICE, index, 64, 4, n.price);

        for (uint8 left; left < index; ++left) {
            S.setField(S.PAIR_SPREAD, uint256(index) * (index - 1) / 2 + left, 16, S.PAIR_SPREAD_PER_WORD, n.pairSpreads[left]);
        }

        uint256 control = S.read(S.CONTROL);
        uint256 countsMask = uint256(4095) << S.TOKEN_COUNT_SHIFT;
        S.write(
            S.CONTROL,
            (control & ~countsMask) | (uint256(index + 1) << S.TOKEN_COUNT_SHIFT)
                | (uint256(categories) << S.CATEGORY_COUNT_SHIFT)
        );
        S.advanceRegistryGeneration();
        _emitTokenAddedEvents(index, n, isRebasing, uint128(initialUnits));
    }

    function _emitTokenAddedEvents(uint8 index, R.NewToken memory n, bool isRebasing, uint128 initialUnits) private {
        emit R.MakerTokenAdded(
            index, n.token, metadata(index), categoryMetadata(n.category), ERC20(n.token).balanceOf(address(this))
        );
        emit R.MakerTokenAddedDetails(
            index,
            n.token,
            isRebasing,
            tokenWord(index),
            n.price,
            n.pairSpreads,
            n.covariance,
            n.inventory,
            n.categorySpread,
            initialUnits,
            uint128(I.storedMultiplierByIndex(index)),
            S.read(S.CONTROL),
            S.read(S.METADATA)
        );
    }

    function retire(
        address token,
        address[] storage eulerVaultList,
        mapping(address => bool) storage eulerVaultAllowed,
        mapping(address => address) storage eulerCollateralOf,
        mapping(address => bool) storage eulerVaultBorrowPaused
    ) internal {
        (TokenInfo memory info, bool known) = resolve(token);
        require(known, "maker: unknown token");
        uint8 index = info.index;
        S.requireInitialized();
        uint256 control = S.read(S.CONTROL);
        require(control & S.PAUSED != 0, "maker: pause before retirement");
        (uint8 count, uint8 categories) = counts();
        require(count > 0 && index < count, "maker: retirement index");
        address retired = tokenAt(index);
        require(I.physicalUnits(retired, info.isRebasing) == 0, "maker: retirement balance");

        _clearRetiredPermissions(retired, eulerVaultList, eulerVaultAllowed, eulerCollateralOf, eulerVaultBorrowPaused);

        uint8 last = count - 1;
        _updateRetirementMetadata(index, last, retired);

        uint8 nextCategories = _compactRegistry(index, last, categories);
        uint256 reset = (uint256(4095) << S.TOKEN_COUNT_SHIFT)
            | (uint256(type(uint32).max) << S.BLOCK_SHIFT)
            | (uint256(type(uint64).max) << S.SIDES_SHIFT)
            | S.ENABLED
            | S.RISK_READY
            | S.WRAPPER_READY
            | (uint256(type(uint56).max) << S.MAX_AGE_SHIFT);
        uint256 nextControl = (control & ~reset) | (uint256(last) << S.TOKEN_COUNT_SHIFT)
            | (uint256(nextCategories) << S.CATEGORY_COUNT_SHIFT);
        S.write(S.CONTROL, nextControl);
        S.setTokenRiskReadyMask(0);
        S.setTokenWrapperReadyMask(0);
        uint32 generation = S.advanceRegistryGeneration();
        emit R.MakerTokenRetired(index, retired, last, generation);
        emit R.MakerTokenRetiredDetails(
            index,
            retired,
            last,
            nextCategories,
            generation,
            nextControl,
            S.read(S.METADATA),
            S.read(S.TAKER_AND_FLAGS),
            S.read(S.PAIR_ENABLED),
            S.read(S.PAIR_ENABLED + 1)
        );
    }

    function _updateRetirementMetadata(uint8 index, uint8 last, address retired) private {
        uint256 pool = S.read(S.NEVERLAND_POOL);
        uint256 borrowMask = (pool >> S.BORROW_MASK_SHIFT) & ((uint256(1) << MAX_TOKENS) - 1);
        borrowMask &= ~(uint256(1) << index);
        if (index != last && (borrowMask & (uint256(1) << last) != 0)) {
            borrowMask |= uint256(1) << index;
        }
        borrowMask &= ~(uint256(1) << last);
        S.writeMasked(
            S.NEVERLAND_POOL, ((uint256(1) << MAX_TOKENS) - 1) << S.BORROW_MASK_SHIFT, borrowMask << S.BORROW_MASK_SHIFT
        );
        if (S.addressAt(S.NEVERLAND_COLLATERAL) == retired) {
            S.setAddress(S.NEVERLAND_COLLATERAL, address(0));
        }

        // Update WMON cached index if WMON was retired or moved from `last` into `index`.
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        if (hasW) {
            if (wIdx == index) S.setWmonTokenIndex(0, false);
            else if (wIdx == last) S.setWmonTokenIndex(index, true);
        }

        // Remap tokenEnabled bit and directed pair enablement bits.
        bool lastEnabled = index != last && S.isTokenEnabled(last);
        S.setTokenEnabledBit(index, lastEnabled);
        S.setTokenEnabledBit(last, false);
        _compactPairEnabledBits(index, last);
    }

    function _compactPairEnabledBits(uint8 index, uint8 last) private {
        for (uint8 i; i < last; ++i) {
            if (i == index) continue;
            bool inLastToI = index != last && S.isDirectedPairEnabled(last, i);
            bool inIToLast = index != last && S.isDirectedPairEnabled(i, last);
            S.setDirectedPairBit(index, i, inLastToI);
            S.setDirectedPairBit(i, index, inIToLast);
        }
        // Clear all pair bits involving `last`.
        for (uint8 i; i < MAX_TOKENS; ++i) {
            if (i == last) continue;
            S.setDirectedPairBit(last, i, false);
            S.setDirectedPairBit(i, last, false);
        }
    }

    function _compactMovedPerTokenFields(uint8 index, uint8 last) private {
        if (index != last) {
            S.setField(S.PRICE, index, 64, 4, S.field(S.PRICE, last, 64, 4));
            I.set(index, I.units(last));
            S.setField(S.MULTIPLIER, index, 128, 2, S.field(S.MULTIPLIER, last, 128, 2));
        }
        S.setField(S.PRICE, last, 64, 4, 0);
        S.setField(S.INVENTORY, last, 128, 2, 0);
        S.setField(S.MULTIPLIER, last, 128, 2, 0);
    }

    function _compactRegistry(uint8 index, uint8 last, uint8 categories) private returns (uint8 nextCategories) {
        uint256[20] memory tokens;
        uint24[20] memory tokenCaps;
        uint24[20] memory categoryCaps;
        bool[20] memory used;
        uint8[20] memory categoryIndex;

        for (uint8 i; i < last; ++i) {
            uint8 src = i == index ? last : i;
            tokens[i] = tokenWord(src);
            tokenCaps[i] = uint24(S.field(S.TOKEN_CAP, src, 24, 10));
            used[uint8(tokens[i] >> TOKEN_CATEGORY_SHIFT) & 31] = true;
        }
        for (uint8 c; c < categories; ++c) {
            if (used[c]) {
                categoryCaps[nextCategories] = uint24(S.field(S.CATEGORY_CAP, c, 24, 10));
                categoryIndex[c] = nextCategories++;
            }
        }

        // Clear all policy/cov/pair/wrapper/target slots before reinstalling compacted layout.
        // Preserve compacted surviving prices in S.PRICE so unpriced quiet/after-hours tokens
        // retain their last valid mark while CONTROL.ENABLED/SIDES/RISK_READY/WRAPPER_READY stay cleared.
        for (uint16 slot = S.CATEGORY; slot < S.TOKEN_CAP; ++slot) {
            S.writeMasked(slot, S.ownedMask(slot), 0);
        }

        bool[20] memory anchored;
        uint256 identityMask = ((uint256(1) << TOKEN_REBASING_SHIFT) - 1) | (uint256(1) << TOKEN_REBASING_SHIFT);
        uint256 catMask = uint256(31) << TOKEN_CATEGORY_SHIFT;

        for (uint8 i; i < MAX_TOKENS; ++i) {
            S.setField(S.TOKEN_CAP, i, 24, 10, tokenCaps[i]);
            S.setField(S.CATEGORY_CAP, i, 24, 10, categoryCaps[i]);
            uint256 tokenMetadata;
            if (i < last) {
                uint8 c = categoryIndex[uint8(tokens[i] >> TOKEN_CATEGORY_SHIFT) & 31];
                tokenMetadata = (tokens[i] & (identityMask & ~catMask)) | (uint256(c) << TOKEN_CATEGORY_SHIFT);
                if (!anchored[c]) {
                    anchored[c] = true;
                    S.setField(S.CATEGORY, c, 85, 3, uint256(i) << 80);
                }
            }
            setTokenWord(i, tokenMetadata);
        }

        _compactMovedPerTokenFields(index, last);
    }

    function _clearRetiredPermissions(
        address retired,
        address[] storage eulerVaultList,
        mapping(address => bool) storage eulerVaultAllowed,
        mapping(address => address) storage eulerCollateralOf,
        mapping(address => bool) storage eulerVaultBorrowPaused
    ) private {
        address provider = S.addressAt(S.NEVERLAND_PROVIDER);
        require(S.addressAt(S.NEVERLAND_POOL) == address(0) || provider != address(0), "maker: retirement provider");
        if (provider != address(0)) {
            (address deposit, address stable, address variableDebt) =
                INeverlandPoolDataProvider(provider).getReserveTokensAddresses(retired);
            if (deposit != address(0) || stable != address(0) || variableDebt != address(0)) {
                (uint256 collateral, uint256 stableDebt, uint256 debt, uint256 principal, uint256 scaled,,,,) =
                    INeverlandPoolDataProvider(provider).getUserReserveData(retired, address(this));
                require(collateral | stableDebt | debt | principal | scaled == 0, "maker: retirement Neverland position");
            }
        }
        uint256 len = eulerVaultList.length;
        for (uint256 i; i < len; ++i) {
            address liability = eulerVaultList[i];
            if (!eulerVaultAllowed[liability]) continue;
            address collateral = eulerCollateralOf[liability];
            if (IEVault(liability).asset() == retired || (collateral != address(0) && IEVault(collateral).asset() == retired)) {
                _requireEmptyVault(liability);
                if (collateral != address(0)) _requireEmptyVault(collateral);
                eulerVaultAllowed[liability] = false;
                eulerCollateralOf[liability] = address(0);
                eulerVaultBorrowPaused[liability] = false;
            }
        }
        address evc = S.addressAt(S.EULER_EVC);
        if (evc != address(0)) {
            _requireEmptyActiveVaults(IEthereumVaultConnector(evc).getControllers(address(this)), retired);
            _requireEmptyActiveVaults(IEthereumVaultConnector(evc).getCollaterals(address(this)), retired);
        }
    }

    function _requireEmptyActiveVaults(address[] memory vaults, address retired) private view {
        for (uint256 i; i < vaults.length; ++i) {
            if (IEVault(vaults[i]).asset() == retired) _requireEmptyVault(vaults[i]);
        }
    }

    function _requireEmptyVault(address vault) private view {
        require(
            IEVault(vault).balanceOf(address(this)) == 0 && IEVault(vault).debtOfExact(address(this)) == 0,
            "maker: retirement Euler position"
        );
    }

    function tokensList() internal view returns (address[] memory tokens) {
        uint8 count = tokenCount();
        tokens = new address[](count);
        for (uint8 i; i < count; ++i) tokens[i] = tokenAt(i);
    }

    function poolData(uint8 start, uint8 stop) internal view returns (R.PoolData memory data) {
        S.requireInitialized();
        (data.tokenCount, data.categoryCount) = counts();
        if (stop == MAX_TOKENS) stop = data.tokenCount;
        require(start <= stop && stop <= data.tokenCount, "maker: token range");
        data.schemaVersion = S.WIRE_VERSION;
        data.blockNumber = block.number;
        data.baseFeePerGas = block.basefee;
        data.parentBlockHash = block.number == 0 ? bytes32(0) : blockhash(block.number - 1);
        data.startTokenIndex = start;
        data.tokens = new R.TokenMetadata[](stop - start);
        data.balances = new uint256[](stop - start);
        data.categories = new R.CategoryMetadata[](data.categoryCount);
        data.nativeBalance = address(this).balance;
        data.portfolioBalances = new uint256[](data.tokenCount);
        for (uint8 i; i < data.tokenCount; ++i) {
            data.portfolioBalances[i] = inventoryBalanceByIndex(i);
            if (i >= start && i < stop) {
                data.tokens[i - start] = metadata(i);
                data.balances[i - start] = data.portfolioBalances[i];
            }
        }
        for (uint8 i; i < data.categoryCount; ++i) {
            data.categories[i] = categoryMetadata(i);
        }
        data.words = new R.StorageWord[](S.LAST - 1);
        for (uint16 slot = 2; slot <= S.LAST; ++slot) {
            data.words[slot - 2] = R.StorageWord(slot, S.read(slot));
        }
    }
}
