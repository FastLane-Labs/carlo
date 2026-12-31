// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {IERC_LiquidityInterface} from "../interfaces/IERC7815.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";

/// @notice Inventory-aware quoting math matching ThogAMM model-3, extended with
///         storage-configurable execution defenses (`DEFENSE_CONFIG`).
library PropAMMRoutingMath {
    uint256 internal constant SPREAD_DENOMINATOR = 1_000_000; // 0.01 bp
    uint256 internal constant BPS_DENOMINATOR = 10_000;
    uint256 internal constant Q36 = 1e36;
    uint256 internal constant QUADRATIC_DENOMINATOR = 2e54;
    uint256 internal constant MAX_NOTIONAL_USD_WAD = 664_619_068_552_888_026_590_626_425_199_190_042;
    uint256 internal constant MAX_INVENTORY_USD_WAD = type(uint128).max;
    uint256 private constant CEIL_SQRT_2E54 = 1_414_213_562_373_095_048_801_688_725;

    struct Curve {
        uint256 priceInWad;
        uint256 priceOutWad;
        uint256 inputScale;
        uint256 outputScale;
        uint256 spreadUnits;
        uint256 lambdaQ;
        uint256 volumeRateUnits;
        uint256 inputLimit;
        uint256 inputDust;
        uint256 outputDust;
        int256 varianceRateQ;
        int256 gradientDifferenceWad;
        uint256 entryFixedRateWad;
        uint256 entrySlopeQ36;
        uint256 entryInventoryUsdWad;
        uint256 exitFixedRateWad;
        uint256 exitSlopeQ36;
        uint256 exitInventoryUsdWad;
    }

    struct Quote {
        uint256 notionalUsdWad;
        uint256 amountOut;
        uint256 penaltyUsdWad;
        uint256 volumeCostUsdWad;
        int256 wrapperCostUsdWad;
    }

    /// @notice Evaluate execution friction in 0.01 bp units using the AMM's stored DefenseConfig.
    function executionFriction(
        S.DefenseConfig memory cfg,
        uint256 gasPrice,
        uint256 baseFee,
        bool fastLaneActive,
        bool currentBlockPrice
    ) internal pure returns (uint256 friction) {
        if (!cfg.enabled) return 0;

        if (cfg.fastlaneEnabled && fastLaneActive) {
            friction = cfg.fastlaneFrictionUnits;
        } else if (cfg.priorityFeeEnabled && gasPrice > baseFee) {
            if (baseFee == 0) {
                friction = cfg.zeroBaseFeeFrictionUnits;
            } else {
                uint256 priorityFee = gasPrice - baseFee;
                if (cfg.tier3FrictionUnits != 0 && _exceedsRatio(priorityFee, baseFee, cfg.tier3RatioBps)) {
                    friction = cfg.tier3FrictionUnits;
                } else if (cfg.tier2FrictionUnits != 0 && _exceedsRatio(priorityFee, baseFee, cfg.tier2RatioBps)) {
                    friction = cfg.tier2FrictionUnits;
                } else if (cfg.tier1FrictionUnits != 0 && _exceedsRatio(priorityFee, baseFee, cfg.tier1RatioBps)) {
                    friction = cfg.tier1FrictionUnits;
                }
            }
        }

        if (cfg.sameBlockDiscountEnabled && currentBlockPrice && friction != 0 && cfg.sameBlockDivisor != 0) {
            uint256 reduced = friction / cfg.sameBlockDivisor;
            friction = reduced > cfg.sameBlockSubtractUnits ? reduced - cfg.sameBlockSubtractUnits : 0;
        }
    }

    /// @dev Overflow-safe check for `priorityFee > floor(baseFee * ratioBps / 10_000)`.
    function _exceedsRatio(uint256 priorityFee, uint256 baseFee, uint16 ratioBps) private pure returns (bool) {
        if (ratioBps == 0) return priorityFee > 0;
        // Exact integer threshold without overflow:
        // baseFee * ratioBps / 10_000 = (baseFee / 10_000) * ratioBps + ((baseFee % 10_000) * ratioBps) / 10_000
        uint256 q = baseFee / BPS_DENOMINATOR;
        uint256 r = baseFee % BPS_DENOMINATOR;
        if (q > type(uint256).max / ratioBps) return false;
        uint256 high = q * ratioBps;
        uint256 low = (r * ratioBps) / BPS_DENOMINATOR;
        if (high > type(uint256).max - low) return false;
        return priorityFee > high + low;
    }

    function applyExecutionFriction(uint256 value, uint256 friction) internal pure returns (uint256) {
        return Math.mulDiv(value, SPREAD_DENOMINATOR - friction, SPREAD_DENOMINATOR);
    }

    function quote(Curve memory c, uint256 amountIn, uint256 applyFriction) internal pure returns (Quote memory q) {
        if (amountIn > c.inputLimit) revert IERC_LiquidityInterface.LimitExceeded(c.inputLimit);
        if (amountIn <= c.inputDust) return q;
        q.notionalUsdWad = Math.mulDiv(amountIn - c.inputDust, c.priceInWad, c.inputScale);
        if (q.notionalUsdWad == 0) return q;
        uint256 available = Math.mulDiv(q.notionalUsdWad, SPREAD_DENOMINATOR - c.spreadUnits, SPREAD_DENOMINATOR);
        q.penaltyUsdWad = penalty(c, q.notionalUsdWad);
        q.volumeCostUsdWad = volumeCost(c, q.notionalUsdWad);
        uint256 entry = entryCost(c, q.notionalUsdWad);
        if (q.penaltyUsdWad >= available) return q;
        available -= q.penaltyUsdWad;
        if (q.volumeCostUsdWad >= available) return q;
        available -= q.volumeCostUsdWad;
        if (entry >= available) return q;
        available -= entry;
        uint256 outputUsd = outputForBudget(c, available);
        q.wrapperCostUsdWad = int256(entry) + exitCost(c, outputUsd);
        q.amountOut = Math.mulDiv(outputUsd, c.outputScale, c.priceOutWad);
        if (applyFriction != 0) q.amountOut = applyExecutionFriction(q.amountOut, applyFriction);
        q.amountOut = q.amountOut > c.outputDust ? q.amountOut - c.outputDust : 0;
    }

    function volumeCost(Curve memory c, uint256 inputUsd) internal pure returns (uint256) {
        return Math.mulDiv(inputUsd * inputUsd, c.volumeRateUnits, 1e27, Math.Rounding.Ceil);
    }

    function entryCost(Curve memory c, uint256 inputUsd) internal pure returns (uint256) {
        if (c.entryFixedRateWad != 0) return Math.mulDiv(inputUsd, c.entryFixedRateWad, 1e18, Math.Rounding.Ceil);
        if (c.entrySlopeQ36 == 0) return 0;
        return Math.mulDiv(
            c.entrySlopeQ36, inputUsd * (2 * c.entryInventoryUsdWad + inputUsd), QUADRATIC_DENOMINATOR, Math.Rounding.Ceil
        );
    }

    function exitCost(Curve memory c, uint256 outputUsd) internal pure returns (int256) {
        if (c.exitFixedRateWad != 0) return int256(Math.mulDiv(outputUsd, c.exitFixedRateWad, 1e18, Math.Rounding.Ceil));
        if (c.exitSlopeQ36 == 0) return 0;
        uint256 refundable = Math.min(outputUsd, c.exitInventoryUsdWad);
        return -int256(
            Math.mulDiv(c.exitSlopeQ36, refundable * (2 * c.exitInventoryUsdWad - refundable), QUADRATIC_DENOMINATOR)
        );
    }

    function outputForBudget(Curve memory c, uint256 budget) internal pure returns (uint256 outputUsd) {
        if (c.exitFixedRateWad != 0) return Math.mulDiv(budget, 1e18, 1e18 + c.exitFixedRateWad);
        uint256 k = c.exitSlopeQ36;
        if (k == 0) return budget;
        uint256 inventory = c.exitInventoryUsdWad;
        require(inventory <= (1e54 - 1) / k, "maker: nonpositive wrapper value");
        uint256 kInventory = k * inventory;
        uint256 fullCredit = Math.mulDiv(k, inventory * inventory, QUADRATIC_DENOMINATOR);
        if (budget >= inventory - fullCredit) return budget + fullCredit;
        uint256 b = 1e54 - kInventory;
        uint256 kBudget = k * budget;
        uint256 root = sqrtDiscriminantCeil(b, kBudget);
        outputUsd = Math.mulDiv(QUADRATIC_DENOMINATOR, budget, b + root);
        uint256 next = outputUsd + 1;
        uint256 credit = Math.mulDiv(k, next * (2 * inventory - next), QUADRATIC_DENOMINATOR);
        if (next - credit <= budget) outputUsd = next;
    }

    function sqrtDiscriminantCeil(uint256 b, uint256 kBudget) internal pure returns (uint256 x) {
        if (kBudget == 0) return b;
        x = b + Math.sqrt(kBudget, Math.Rounding.Ceil) * CEIL_SQRT_2E54;
        while (true) {
            (uint256 quotient,) = discriminantDiv(b, kBudget, x);
            uint256 next = (x + quotient) / 2;
            if (next >= x) break;
            x = next;
        }
        (uint256 finalQuotient, uint256 remainder) = discriminantDiv(b, kBudget, x);
        if (finalQuotient != x || remainder != 0) ++x;
    }

    function discriminantDiv(uint256 b, uint256 kBudget, uint256 divisor)
        private
        pure
        returns (uint256 quotient, uint256 remainder)
    {
        quotient = Math.mulDiv(b, b, divisor) + Math.mulDiv(QUADRATIC_DENOMINATOR, kBudget, divisor);
        remainder = mulmod(b, b, divisor) + mulmod(QUADRATIC_DENOMINATOR, kBudget, divisor);
        if (remainder >= divisor) {
            ++quotient;
            remainder -= divisor;
        }
    }

    function penalty(Curve memory c, uint256 notionalUsd) internal pure returns (uint256) {
        if (c.lambdaQ == 0) return 0;
        int256 v = int256(notionalUsd);
        int256 delta = v * v * c.varianceRateQ / int256(1e27) + linearRisk(c.gradientDifferenceWad, notionalUsd);
        return delta <= 0 ? 0 : uint256(delta) * c.lambdaQ / 1e6;
    }

    function penaltySlopeWad(Curve memory c, uint256 notionalUsd) internal pure returns (uint256) {
        if (c.lambdaQ == 0) return 0;
        int256 v = int256(notionalUsd);
        int256 delta = v * v * c.varianceRateQ / int256(1e27) + linearRisk(c.gradientDifferenceWad, notionalUsd);
        int256 slope = (2 * v * c.varianceRateQ / int256(1e9) + 2 * c.gradientDifferenceWad) * int256(c.lambdaQ) / 1e6;
        return (delta > 0 || (delta == 0 && slope > 0)) && slope > 0 ? uint256(slope) : 0;
    }

    function linearRisk(int256 gradient, uint256 notional) private pure returns (int256) {
        uint256 magnitude = uint256(gradient < 0 ? -gradient : gradient);
        int256 term = int256(Math.mulDiv(notional, magnitude, 5e17));
        return gradient < 0 ? -term : term;
    }

    function remainingSlopeQ36(Curve memory c, uint256 amountIn) internal pure returns (uint256) {
        uint256 effectiveInput = amountIn > c.inputDust ? amountIn - c.inputDust : 0;
        uint256 notional = Math.mulDiv(effectiveInput, c.priceInWad, c.inputScale);
        uint256 base = Math.mulDiv(SPREAD_DENOMINATOR - c.spreadUnits, Q36, SPREAD_DENOMINATOR);
        uint256 cost = penaltySlopeWad(c, notional) * 1e18 + c.entryFixedRateWad * 1e18;
        cost += c.volumeRateUnits * notional * 2e9;
        cost += Math.mulDiv(c.entrySlopeQ36, c.entryInventoryUsdWad + notional, 1e18, Math.Rounding.Ceil);
        return cost < base ? base - cost : 0;
    }

    function marginalPrice(Curve memory c, uint256 amountIn)
        internal
        pure
        returns (IERC_LiquidityInterface.Fraction memory p)
    {
        if (amountIn > c.inputLimit) revert IERC_LiquidityInterface.LimitExceeded(c.inputLimit);
        uint256 numerator = remainingSlopeQ36(c, amountIn);
        if (numerator == 0) return IERC_LiquidityInterface.Fraction(0, 1);
        Quote memory q = quote(c, amountIn, 0);
        uint256 outputUsd = Math.mulDiv(q.amountOut, c.priceOutWad, c.outputScale);
        uint256 denominator = Q36 + c.exitFixedRateWad * 1e18;
        if (c.exitSlopeQ36 != 0 && outputUsd < c.exitInventoryUsdWad) {
            uint256 refund = Math.mulDiv(c.exitSlopeQ36, c.exitInventoryUsdWad - outputUsd, 1e18);
            require(refund < Q36, "maker: nonpositive wrapper value");
            denominator -= refund;
        }
        uint256 fairRate = Math.mulDiv(c.priceInWad, Q36, c.priceOutWad);
        p.numerator = Math.mulDiv(fairRate, numerator, denominator);
        p.denominator = c.inputScale >= c.outputScale
            ? Q36 * (c.inputScale / c.outputScale)
            : Q36 / (c.outputScale / c.inputScale);
        if (p.numerator == 0) p.denominator = 1;
    }

    function prices(Curve memory c, uint256[] memory amounts)
        internal
        pure
        returns (IERC_LiquidityInterface.Fraction[] memory p)
    {
        p = new IERC_LiquidityInterface.Fraction[](amounts.length);
        for (uint256 i; i < amounts.length; ++i) p[i] = marginalPrice(c, amounts[i]);
    }

    function solveExactOutput(Curve memory c, uint256 amountOut, uint256 maxInput, uint256 applyFriction)
        internal
        pure
        returns (uint256 amountIn, uint256 penaltyUsdWad)
    {
        if (amountOut == 0) return (0, 0);
        uint256 targetUsd = Math.mulDiv(amountOut + c.outputDust, c.priceOutWad, c.outputScale, Math.Rounding.Ceil);
        uint256 high =
            Math.max(1, Math.mulDiv(targetUsd, c.inputScale, c.priceInWad, Math.Rounding.Ceil) + c.inputDust);
        high = Math.min(high, maxInput);
        uint256 low;
        Quote memory q = quote(c, high, applyFriction);
        while (q.amountOut < amountOut) {
            if (remainingSlopeQ36(c, high) == 0) {
                uint256 a = low;
                uint256 b = high;
                while (b - a > 1) {
                    uint256 mid = a + (b - a) / 2;
                    if (remainingSlopeQ36(c, mid) == 0) b = mid;
                    else a = mid;
                }
                Quote memory qa = quote(c, a, applyFriction);
                Quote memory qb = quote(c, b, applyFriction);
                high = qb.amountOut > qa.amountOut ? b : a;
                q = qb.amountOut > qa.amountOut ? qb : qa;
                if (q.amountOut < amountOut) revert IERC_LiquidityInterface.Unavailable("requested output unavailable");
                break;
            }
            if (high == maxInput) revert IERC_LiquidityInterface.Unavailable("requested output unavailable");
            low = high;
            high = high > maxInput / 2 ? maxInput : high * 2;
            q = quote(c, high, applyFriction);
        }
        while (high - low > 1) {
            uint256 mid = low + (high - low) / 2;
            Quote memory candidate = quote(c, mid, applyFriction);
            if (candidate.amountOut >= amountOut) {
                high = mid;
                q = candidate;
            } else {
                low = mid;
            }
        }
        return (high, q.penaltyUsdWad);
    }
}
