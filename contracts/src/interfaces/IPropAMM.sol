// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {IERC_LiquidityInterface} from "./IERC7815.sol";

/// @notice Aggregator-facing swap and quote interface matching ThogAMM.
/// @dev ERC-7815 is the portable simulation surface; the maker-prefixed
/// entrypoints provide slippage, recipient, deadline, and integrator-fee support.
interface IPropAMM is IERC_LiquidityInterface {
    /// @notice Absolute post-operation WMON balance for event-driven mirrors.
    event MakerWmonBalanceCheckpoint(uint256 balance);

    /// @notice Immutable UTF-8 name embedded in this PropAMM proxy's runtime bytecode (zero storage).
    function name() external view returns (string memory);

    function PROP_AMM_POOL_ID() external view returns (bytes32);

    function getPoolIds() external view returns (bytes32[] memory poolIds);

    function makerQuoteExactInput(address tokenIn, address tokenOut, uint256 amountIn)
        external
        view
        returns (uint256 amountOut, uint256 lastPostedBlock);

    /// @notice Preheats the multi-dimensional transient quote cache for (tokenIn, tokenOut).
    function preheatMakerQuote(address tokenIn, address tokenOut) external;

    /// @notice Exact-input quote identical to makerQuoteExactInput, populating the transient cache on miss.
    function makerQuoteExactInputCached(address tokenIn, address tokenOut, uint256 amountIn)
        external
        returns (uint256 amountOut, uint256 lastPostedBlock);

    function makerSwapExactInput(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 minAmountOut,
        address recipient,
        uint256 deadlineBlock
    ) external returns (uint256 amountOut);

    /// @notice Swap exact input, paying an integrator fee in tokenOut.
    function swapWithExtraFees(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 minAmountOut,
        uint256 expiry,
        uint256 extraFeePpm,
        address feeRecipient
    ) external returns (uint256 amountOut);
}
