// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @title IPropAMMTaker
/// @notice Optional helper interface for a user-deployed taker contract that trades
///         with a PropAMM's held inventory.
///
/// ============================================================================
/// CRITICAL SECURITY WARNING — READ BEFORE SETTING A TAKER CONTRACT
/// ============================================================================
/// The configured `takerContract` on a PropAMM has UNRESTRICTED ACCESS to ALL
/// ERC-20 tokens and native MON held inside the PropAMM (via `takerBorrowInventory`,
/// `takerBorrowNative`, `takerUnwrapWmon`, `takerWrapNative`, `takerReconcileInventory`,
/// and `takerPushPrices`).
///
/// - By default `takerContract` is `address(0)` (DISABLED).
/// - ONLY set a contract that YOU deployed, YOU fully control, and that is
///   ONLY accessible by YOU (and/or strictly authenticated calls from your
///   PropAMM proxy).
/// - NEVER set an aggregator router, shared contract, third-party vault, or
///   permissionless contract as `takerContract` — anyone able to invoke it
///   could drain 100% of your PropAMM's inventory.
/// - Every entrypoint on your taker contract MUST verify `msg.sender == propAMM`
///   or `msg.sender == yourAdminOrApprovedEOA`.
/// ============================================================================
interface IPropAMMTaker {
    /// @notice Invoked by `PropAMM.executeTaker` / `PropAMM.executeTakerWithPrices`.
    /// @dev Implementations are NOT forced to use this selector — `PropAMM.executeTaker`
    ///      forwards raw `takerCalldata` directly to `takerContract`, so your taker
    ///      contract may expose any custom selector(s) it prefers.
    function onTakerExecute(address caller, bytes calldata data) external returns (bytes memory);
}

/// @notice Inventory and quote-update callbacks exposed by `PropAMM` exclusively
///         to its configured `takerContract`.
interface IPropAMMTakerHost {
    function takerBorrowInventory(address token, uint256 amount, address to) external;
    function takerBorrowNative(uint256 amount, address payable to) external;
    function takerUnwrapWmon(uint256 amount) external;
    function takerWrapNative(uint256 amount) external;
    function takerReconcileInventory(address[] calldata tokens) external;
    function takerPushPrices(bytes calldata packedPrices) external;
}
