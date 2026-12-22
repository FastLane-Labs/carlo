// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {ERC20} from "solmate/tokens/ERC20.sol";
import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {IXStockShares, IXStockMultiplier} from "../interfaces/IXStock.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";

/// @notice Accounted token units stored in MIP-8 Page 0: immutable shares for
///         rebasing xStocks, raw ERC-20 amounts for standard tokens.
/// @dev Multipliers for rebasing tokens also live in Page 0 (slots 93..102),
///      keyed by active token index, so xStock quotes and swaps never leave Page 0.
library PropAMMInventory {
    uint8 internal constant TOKEN_CATEGORY_SHIFT = 165;
    uint8 internal constant TOKEN_REBASING_SHIFT = 170;
    // Cap stored multipliers below 2^120 so no packed pair of uint128s can equal ZERO (1 << 255).
    uint256 internal constant MAX_MULTIPLIER = type(uint120).max;

    event MakerInventoryUpdated(uint8 indexed index, address indexed token, uint128 balance);
    event MakerMultiplierUpdated(address indexed token, uint256 multiplier);

    function units(uint8 index) internal view returns (uint256) {
        return S.field(S.INVENTORY, index, 128, 2);
    }

    function isRebasingIndex(uint8 index) internal view returns (bool) {
        return (S.read(S.TOKEN + index) >> TOKEN_REBASING_SHIFT) & 1 != 0;
    }

    function tokenAddressAt(uint8 index) internal view returns (address) {
        return address(uint160(S.read(S.TOKEN + index)));
    }

    function storedMultiplierByIndex(uint8 index) internal view returns (uint256) {
        if (!isRebasingIndex(index)) return 0;
        return S.field(S.MULTIPLIER, index, 128, 2);
    }

    function multiplierByIndex(uint8 index) internal view returns (uint256 value) {
        if (!isRebasingIndex(index)) return 0;
        value = S.field(S.MULTIPLIER, index, 128, 2);
        require(value != 0, "xstock: multiplier not synced");
    }

    /// @notice Initial multiplier sync used when listing a new rebasing token via `PropAMMPoolData.add`.
    function syncMultiplierByIndex(uint8 index, address token) internal {
        require(isRebasingIndex(index), "xstock: not rebasing");
        (uint256 value,,) = IXStockMultiplier(token).getCurrentMultiplier();
        require(value != 0 && value <= MAX_MULTIPLIER, "xstock: multiplier range");
        if (S.field(S.MULTIPLIER, index, 128, 2) == value) return;
        S.setField(S.MULTIPLIER, index, 128, 2, value);
        emit MakerMultiplierUpdated(token, value);
    }

    /// @notice Jumps `CONTROL.sequence` past the 15-step `sequenceAdvances` window (skipping 0)
    ///         so stale pre-rebase in-flight `pushPrices` transactions revert with `"maker: stale prices"`.
    function advancePriceSequenceEpoch(uint16 previous) internal pure returns (uint16 next) {
        unchecked {
            next = previous + 16;
        }
        if (next == 0) next = 1;
    }

    /// @notice Verifies that the backend's `expectedMultiplier` equals the issuer's live onchain
    ///         `getCurrentMultiplier()` before updating `S.MULTIPLIER`. Reverts on mismatch so
    ///         the token stays fail-closed/disabled until both views agree.
    /// @dev Whenever `S.MULTIPLIER` actually changes, clears this token's bid/ask side bits in
    ///      `CONTROL` and (when `advanceSeq` is true) advances `CONTROL.sequence` by +16 so
    ///      already-pending pre-rebase `pushPrices` transactions cannot reopen stale quotes.
    function syncExpectedMultiplierByIndex(uint8 index, address token, uint256 expectedMultiplier, bool advanceSeq)
        internal
        returns (bool changed, uint256 oldMultiplier, uint256 newMultiplier)
    {
        require(isRebasingIndex(index), "xstock: not rebasing");
        require(expectedMultiplier != 0 && expectedMultiplier <= MAX_MULTIPLIER, "xstock: multiplier range");
        (uint256 live,,) = IXStockMultiplier(token).getCurrentMultiplier();
        require(live != 0 && live <= MAX_MULTIPLIER, "xstock: multiplier range");
        require(live == expectedMultiplier, "xstock: multiplier mismatch");
        oldMultiplier = S.field(S.MULTIPLIER, index, 128, 2);
        newMultiplier = live;
        if (oldMultiplier == live) return (false, oldMultiplier, live);
        S.setField(S.MULTIPLIER, index, 128, 2, live);
        uint256 sideMask = uint256(3) << (S.SIDES_SHIFT + uint256(index) * 2);
        uint256 control = S.read(S.CONTROL);
        uint256 nextControl = control & ~sideMask;
        if (advanceSeq) {
            uint16 jumped = advancePriceSequenceEpoch(uint16(control >> S.SEQUENCE_SHIFT));
            nextControl = (nextControl & ~(uint256(type(uint16).max) << S.SEQUENCE_SHIFT))
                | (uint256(jumped) << S.SEQUENCE_SHIFT);
        }
        if (nextControl != control) {
            S.write(S.CONTROL, nextControl);
        }
        emit MakerMultiplierUpdated(token, live);
        return (true, oldMultiplier, live);
    }

    /// @notice Verifies that a rebasing token's live issuer multiplier matches `stored`, caching
    ///         the verified token index in EIP-1153 transient storage so subsequent swaps/quotes
    ///         touching the same token in the same transaction make zero extra external calls.
    function requireLiveMultiplierCached(uint8 index, address token, uint256 stored) internal {
        if (stored == 0) return;
        uint256 bit = uint256(1) << index;
        uint256 mask = S.readTransient(S.T_XSTOCK_MULT_VERIFIED);
        if ((mask & bit) != 0) return;
        (uint256 live,,) = IXStockMultiplier(token).getCurrentMultiplier();
        require(live == stored, "xstock: multiplier stale");
        S.writeTransient(S.T_XSTOCK_MULT_VERIFIED, mask | bit);
    }

    /// @notice View-compatible live multiplier check. Reuses the per-tx transient cache if a prior
    ///         mutating call already verified `index` in this transaction, otherwise queries the issuer.
    function requireLiveMultiplierView(uint8 index, address token, uint256 stored) internal view {
        if (stored == 0) return;
        uint256 bit = uint256(1) << index;
        if ((S.readTransient(S.T_XSTOCK_MULT_VERIFIED) & bit) != 0) return;
        (uint256 live,,) = IXStockMultiplier(token).getCurrentMultiplier();
        require(live == stored, "xstock: multiplier stale");
    }

    /// @notice Non-reverting view check for `isPairReady`: returns true for non-rebasing tokens and
    ///         for rebasing tokens whose stored multiplier is non-zero and equals the issuer's live value.
    /// @dev Uses raw `staticcall` with an explicit 96-byte return-data length check (matching
    ///      `(uint256,uint256,uint256)`) so empty or malformed return payloads return `false` instead of reverting.
    function isLiveMultiplierSyncedView(uint8 index, address token, bool rebasing) internal view returns (bool) {
        if (!rebasing) return true;
        uint256 stored = S.field(S.MULTIPLIER, index, 128, 2);
        if (stored == 0) return false;
        uint256 bit = uint256(1) << index;
        if ((S.readTransient(S.T_XSTOCK_MULT_VERIFIED) & bit) != 0) return true;
        bytes4 sel = IXStockMultiplier.getCurrentMultiplier.selector;
        bool ok;
        uint256 live;
        assembly ("memory-safe") {
            let ptr := mload(0x40)
            mstore(ptr, sel)
            ok := staticcall(gas(), token, ptr, 4, ptr, 32)
            if lt(returndatasize(), 96) {
                ok := 0
            }
            if ok {
                live := mload(ptr)
            }
        }
        return ok && live == stored;
    }

    function _baseTransferDust(uint256 m) private pure returns (uint256) {
        uint256 dust = (m - 1) / 1e18 + 1;
        return dust < 2 ? 2 : dust;
    }

    /// @notice Maximum share-level rounding tolerance (in shares) around a single xStock transfer:
    ///         equivalent to `max(2, ceil(m / 1e18))` nominal wei converted to shares, with a 2-share floor.
    function shareDust(uint256 m) internal pure returns (uint256) {
        if (m == 0) return 0;
        uint256 dust = Math.mulDiv(_baseTransferDust(m), 1e18, m, Math.Rounding.Ceil);
        return dust < 2 ? 2 : dust;
    }

    /// @notice Nominal wei dust buffer covering transfer `floor` rounding PLUS the full tolerated
    ///         `-shareDust(m)` share shortfall so `transfer(amountOut + transferDust(m))` always
    ///         delivers at least `amountOut` (preserving `minAmountOut` and ERC-7815 exact-out).
    function transferDust(uint256 m) internal pure returns (uint256) {
        if (m == 0) return 0;
        return Math.mulDiv(shareDust(m) + 1, m, 1e18, Math.Rounding.Ceil);
    }

    function amountAtMultiplier(uint256 value, uint256 m) internal pure returns (uint256) {
        return m == 0 ? value : Math.mulDiv(value, m, 1e18);
    }

    function unitsAtMultiplier(uint256 value, uint256 m) internal pure returns (uint256) {
        return m == 0 ? value : Math.mulDiv(value, 1e18, m);
    }

    function physicalUnits(address token, bool rebasing) internal view returns (uint256) {
        return rebasing ? IXStockShares(token).sharesOf(address(this)) : ERC20(token).balanceOf(address(this));
    }

    function physicalUnitsByIndex(uint8 index) internal view returns (uint256) {
        uint256 word = S.read(S.TOKEN + index);
        address token = address(uint160(word));
        bool rebasing = (word >> TOKEN_REBASING_SHIFT) & 1 != 0;
        return physicalUnits(token, rebasing);
    }

    function amountByIndex(uint8 index, uint256 value) internal view returns (uint256) {
        if (value == 0) return 0;
        return amountAtMultiplier(value, multiplierByIndex(index));
    }

    function balance(uint8 index) internal view returns (uint256 value) {
        value = units(index);
        if (value == 0) return 0;
        return amountByIndex(index, value);
    }

    function transferUnitsByIndex(uint8 index, uint256 value) internal view returns (uint256) {
        if (value == 0) return 0;
        return unitsAtMultiplier(value, multiplierByIndex(index));
    }

    function set(uint8 index, uint256 value) internal {
        require(index < S.MAX_TOKENS && value <= type(uint128).max, "maker: inventory uint128");
        if (units(index) == value) return;
        uint256 word = S.read(S.TOKEN + index);
        uint8 category = uint8(word >> TOKEN_CATEGORY_SHIFT) & 31;
        S.writeInventoryUnit(index, value, category);
        emit MakerInventoryUpdated(index, address(uint160(word)), uint128(value));
    }

    function resolveIndex(address token) internal view returns (uint8 index, bool known) {
        uint8 count = uint8(S.read(S.CONTROL) >> S.TOKEN_COUNT_SHIFT) & 63;
        for (uint8 i; i < count; ++i) {
            if (address(uint160(S.read(S.TOKEN + i))) == token) {
                return (i, true);
            }
        }
        return (0, false);
    }

    function reconcile(address token) internal returns (uint256 value) {
        (uint8 index, bool known) = resolveIndex(token);
        if (!known) return 0;
        uint256 held = physicalUnitsByIndex(index);
        set(index, held);
        value = amountByIndex(index, held);
    }

    function change(address token, uint256 received, uint256 spent) internal {
        (uint8 index, bool known) = resolveIndex(token);
        if (known) {
            set(index, units(index) + transferUnitsByIndex(index, received) - transferUnitsByIndex(index, spent));
        }
    }
}
