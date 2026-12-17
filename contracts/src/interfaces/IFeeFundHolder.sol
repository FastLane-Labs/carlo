// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

interface IFeeFundHolder {
    function checkSetFeeToken(address token) external;
    function confirmFee(address token, uint256 amount, uint256 usdValueWad) external;
}
