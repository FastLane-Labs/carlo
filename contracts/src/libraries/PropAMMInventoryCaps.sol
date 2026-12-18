// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";
import {PropAMMInventory as I} from "./PropAMMInventory.sol";
import {PropAMMPoolData as P} from "./PropAMMPoolData.sol";
import {PropAMMRoutingMath as M} from "./PropAMMRoutingMath.sol";
import {IERC_LiquidityInterface} from "../interfaces/IERC7815.sol";

/// @notice Gross token and category inventory caps (90% on quote, 100% on settle).
library PropAMMInventoryCaps {
    uint8 internal constant QUOTE_PERCENT = 90;
    uint24 internal constant INFINITY = type(uint24).max;

    event MakerPageUpdated(uint8 indexed lane, bytes payload, uint256 control);

    struct Snapshot {
        uint256 inputBalance;
        uint256 inputCategoryBalance;
        uint256 outputBalance;
        uint256 outputCategoryBalance;
        uint256 otherUsd;
        uint256 inputPrice;
        uint256 outputPrice;
        uint256 inputScale;
        uint256 outputScale;
        uint256 tokenLimit;
        uint256 categoryLimit;
        bool sameCategory;
    }

    function decode(uint24 packed) internal pure returns (uint256) {
        if (packed == INFINITY) return type(uint256).max;
        return uint256(uint16(packed)) << (packed >> 16);
    }

    function encode(uint256 amount) internal pure returns (uint24) {
        if (amount == type(uint256).max) return INFINITY;
        uint256 shift = amount > type(uint16).max ? Math.log2(amount) - 15 : 0;
        return uint24(amount >> shift) | uint24(shift << 16);
    }

    function limit(uint16 first, uint8 index, bool quote) private view returns (uint256 value) {
        value = decode(uint24(S.field(first, index, 24, 10)));
        if (quote && value != 0) value = Math.mulDiv(value, QUOTE_PERCENT, 100, Math.Rounding.Ceil) - 1;
    }

    function setInventoryCaps(
        address[] calldata tokens,
        uint256[] calldata tokenLimits,
        uint8[] calldata categories,
        uint256[] calldata categoryLimits
    ) internal {
        S.requireInitialized();
        require(tokens.length == tokenLimits.length && categories.length == categoryLimits.length, "maker: cap lengths");
        for (uint256 i; i < tokens.length; ++i) {
            (P.TokenInfo memory info, bool known) = P.resolve(tokens[i]);
            require(known, "maker: unknown token");
            S.setFieldBatch(S.TOKEN_CAP, info.index, 24, 10, encode(tokenLimits[i]));
        }
        (, uint8 count) = P.counts();
        for (uint256 i; i < categories.length; ++i) {
            require(categories[i] < count, "maker: category");
            S.setFieldBatch(S.CATEGORY_CAP, categories[i], 24, 10, encode(categoryLimits[i]));
        }
        S.invalidateQuoteGlobal();
        bytes memory payload = abi.encode(tokens, tokenLimits, categories, categoryLimits);
        emit MakerPageUpdated(8, payload, S.read(S.CONTROL));
    }

    function requireSettled(Snapshot memory s, uint256 amountIn, uint256 amountOut) internal pure {
        checkQuote(s, amountIn, amountOut);
    }

    function checkQuote(Snapshot memory s, uint256 amountIn, uint256 amountOut) internal pure {
        require(
            amountOut <= s.outputBalance && s.inputBalance <= s.tokenLimit && amountIn <= s.tokenLimit - s.inputBalance,
            "maker: balance"
        );
        require(categoryAfter(s, amountIn, amountOut) <= s.categoryLimit, "maker: balance");
    }

    function categoryAfter(Snapshot memory s, uint256 amountIn, uint256 amountOut) internal pure returns (uint256 value) {
        value = s.otherUsd + Math.mulDiv(s.inputCategoryBalance + amountIn, s.inputPrice, s.inputScale);
        if (s.sameCategory) {
            value += Math.mulDiv(s.outputCategoryBalance - amountOut, s.outputPrice, s.outputScale);
        }
    }

    function limits(M.Curve memory curve, uint8 inIndex, uint256 inputBalance, uint256 outputBalance)
        internal
        view
        returns (uint256 sellLimit, uint256 buyLimit)
    {
        uint256 tokenLimit = Math.min(I.amountByIndex(inIndex, type(uint128).max), limit(S.TOKEN_CAP, inIndex, true));
        buyLimit = outputBalance > curve.outputDust ? outputBalance - curve.outputDust : 0;
        if (outputBalance != 0 && inputBalance < tokenLimit) {
            sellLimit = Math.min(curve.inputLimit, tokenLimit - inputBalance);
        }
    }
}
