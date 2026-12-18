// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @title IMooseAggregator
/// @notice Minimal ABI interface for Moose's public `swapDirect` endpoint on Monad mainnet.
/// @dev Matches `MooseAggregator.swapDirect(Trade, bytes)` and `DirectSwapTypes.sol` /
///      `AdaptiveSwapEngine.sol` / `SwapMath.sol` verbatim so signed calldata from
///      `POST https://api.moose.trade/v1/quote` executes unmodified.
interface IMooseAggregator {
    struct Curve {
        uint256 inputScale;
        uint256 outputScale;
        int256 r0Wad;
        int256 r1Wad;
        int256 r2Wad;
        uint256 maxInput;
    }

    struct Pool {
        address dex;
        address pool;
        address inputTarget;
        bytes32 codeHash;
        bytes data;
        Curve curve;
    }

    struct Hop {
        address tokenIn;
        address tokenOut;
        Pool[] pools;
    }

    struct Route {
        Hop[] hops;
        Curve curve;
    }

    struct Trade {
        address tokenIn;
        address tokenOut;
        uint256 amountIn;
        uint256 minAmountOut;
        bytes32 quoteId;
        uint64 deadline;
        uint64 blockNumber;
        bytes32 blockHash;
        uint32 executionGas;
        Route[] routes;
        address[] xStocks;
    }

    struct ExecutionAmounts {
        uint256[] routeInputs;
        uint256[] routeOutputs;
        uint256[] poolInputs;
        uint256[] poolOutputs;
    }

    function swapDirect(Trade calldata trade, bytes calldata signature)
        external
        payable
        returns (uint256 amountOut, uint256 protocolFee, ExecutionAmounts memory amounts);
}
