// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

interface IEthereumVaultConnector {
    function enableCollateral(address account, address vault) external;
    function enableController(address account, address vault) external;
    function isControllerEnabled(address account, address vault) external view returns (bool);
    function getCollaterals(address account) external view returns (address[] memory);
    function getControllers(address account) external view returns (address[] memory);
}

interface IEVault {
    function asset() external view returns (address);
    function unitOfAccount() external view returns (address);
    function balanceOf(address account) external view returns (uint256);
    function convertToAssets(uint256 shares) external view returns (uint256);
    function deposit(uint256 amount, address receiver) external returns (uint256);
    function withdraw(uint256 amount, address receiver, address owner) external returns (uint256);
    function redeem(uint256 shares, address receiver, address owner) external returns (uint256);
    function borrow(uint256 amount, address receiver) external returns (uint256);
    function repay(uint256 amount, address receiver) external returns (uint256);
    function debtOf(address account) external view returns (uint256);
    function debtOfExact(address account) external view returns (uint256);
    function interestAccumulator() external view returns (uint256);
    function accountLiquidity(address account, bool liquidation)
        external
        view
        returns (uint256 collateralValue, uint256 liabilityValue);
}
