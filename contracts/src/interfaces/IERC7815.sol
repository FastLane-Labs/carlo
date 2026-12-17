// SPDX-License-Identifier: CC0-1.0
pragma solidity 0.8.28;

/// @notice ERC-7815 Swap Order Routing Interface.
/// @dev Matches ThogAMM's ERC-7815 interface for aggregator compatibility.
interface IERC_LiquidityInterface {
    struct Fraction {
        uint256 numerator;
        uint256 denominator;
    }

    struct Trade {
        uint256 calculatedAmount;
        uint256 gasUsed;
        Fraction marginalPriceAfterTrade;
    }

    enum OrderSide {
        Sell,
        Buy
    }

    enum DerivativeOrder {
        First,
        Second
    }

    enum Capability {
        Unset,
        SellOrder,
        BuyOrder,
        PriceFunction,
        FeeOnTransfer,
        ConstantPrice,
        TokenBalanceIndependent,
        ScaledPrices,
        HardLimits,
        MarginalPrice,
        Derivatives
    }

    error Unavailable(string reason);
    error LimitExceeded(uint256 limit);
    error NotImplemented(string reason);

    function price(bytes32 poolId, address sellToken, address buyToken, uint256[] memory specifiedAmounts)
        external
        returns (Fraction[] memory prices);

    function priceDerivative(
        bytes32 poolId,
        address sellToken,
        address buyToken,
        DerivativeOrder order,
        uint256[] memory specifiedAmounts
    ) external returns (Fraction[] memory prices);

    function swapToPrice(bytes32 poolId, address sellToken, address buyToken, Fraction calldata limitPrice)
        external
        returns (Trade memory trade);

    function swap(bytes32 poolId, address sellToken, address buyToken, OrderSide side, uint256 specifiedAmount)
        external
        returns (Trade memory trade);

    function getLimits(bytes32 poolId, address sellToken, address buyToken) external returns (uint256[] memory limits);

    function getCapabilities(bytes32 poolId, address sellToken, address buyToken)
        external
        returns (Capability[] memory capabilities);

    function getTokens(bytes32 poolId) external returns (address[] memory tokens);
}
