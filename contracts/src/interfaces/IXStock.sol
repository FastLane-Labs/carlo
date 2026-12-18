// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

interface IXStockShares {
    function sharesOf(address holder) external view returns (uint256);
    function transferShares(address to, uint256 shares) external returns (bool);
}

interface IXStockMultiplier {
    function getCurrentMultiplier() external view returns (uint256, uint256, uint256);
}
