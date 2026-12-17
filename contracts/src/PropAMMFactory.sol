// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {BeaconProxy} from "@openzeppelin/contracts/proxy/beacon/BeaconProxy.sol";
import {UpgradeableBeacon} from "@openzeppelin/contracts/proxy/beacon/UpgradeableBeacon.sol";
import {Ownable} from "@openzeppelin/contracts/access/Ownable.sol";
import {PropAMM} from "./PropAMM.sol";

/// @title PropAMMFactory
/// @notice Permissionless factory deploying isolated, self-owned PropAMM BeaconProxy instances.
/// @dev Each deployed PropAMM receives its own `UpgradeableBeacon` whose owner is set directly
///      to the caller-specified `admin` inside the beacon constructor. Once `deployPropAMM`
///      returns, this factory holds ZERO authority, ownership, or upgrade privileges over any
///      deployed PropAMM or its beacon.
///
///      Aggregators and bots (e.g., Takerbot and Moose) watch `PropAMMDeployed` events from
///      this single factory address to discover and integrate new Prop AMMs automatically
///      without restarts.
contract PropAMMFactory is Ownable {
    address public defaultImplementation;
    address public immutable defaultWmon;
    address public immutable defaultFastlaneAuction;

    address[] public allPropAMMs;
    mapping(address => address) public beaconOf;
    mapping(address => bool) public isDeployedPropAMM;

    /// @notice Emitted on every new PropAMM deployment for event-driven discovery.
    /// @dev Consumers such as Takerbot and Moose should also subscribe to `UpgradeableBeacon.Upgraded`
    ///      on `beacon` and temporarily exclude a pool from routing upon any beacon upgrade until
    ///      automated quote/swap verification confirms validity.
    event PropAMMDeployed(
        address indexed propAMM,
        address indexed beacon,
        address indexed admin,
        address implementation,
        address wmon,
        address fastlaneAuction,
        bytes32 poolId,
        uint256 index
    );

    /// @notice Emitted when the factory owner updates the default implementation for FUTURE deploys.
    /// @dev Existing deployed PropAMMs and their admin-owned beacons are completely unaffected.
    event DefaultImplementationUpdated(address indexed previousImplementation, address indexed newImplementation);

    constructor(address initialImplementation, address wmon, address fastlaneAuction, address factoryOwner)
        Ownable(factoryOwner)
    {
        require(initialImplementation.code.length > 0, "factory: invalid implementation");
        if (wmon != address(0)) require(wmon.code.length > 0, "factory: invalid wmon");
        if (fastlaneAuction != address(0)) require(fastlaneAuction.code.length > 0, "factory: invalid auction");
        defaultImplementation = initialImplementation;
        defaultWmon = wmon;
        defaultFastlaneAuction = fastlaneAuction;
    }

    /// @notice Updates the default implementation used by FUTURE `deployPropAMM` calls.
    /// @dev Has zero effect on already-deployed Prop AMMs; their admins independently control their beacons.
    function setDefaultImplementation(address newImplementation) external onlyOwner {
        require(newImplementation.code.length > 0, "factory: invalid implementation");
        address previous = defaultImplementation;
        defaultImplementation = newImplementation;
        emit DefaultImplementationUpdated(previous, newImplementation);
    }

    /// @notice Deploys a new PropAMM (dedicated UpgradeableBeacon + BeaconProxy) using factory defaults.
    /// @param admin The user-chosen admin who will own both the PropAMM and its UpgradeableBeacon.
    function deployPropAMM(address admin) external returns (address propAMM, address beacon) {
        return _deploy(admin, defaultImplementation, defaultWmon, defaultFastlaneAuction, bytes32(0));
    }

    /// @notice Deploys a new PropAMM with custom WMON, FastLane auction, or optional CREATE2 salt.
    /// @param admin The user-chosen admin who will own both the PropAMM and its UpgradeableBeacon.
    /// @param wmon Wrapped native token address (or `address(0)` if unused).
    /// @param fastlaneAuction FastLane AuctionHandler address (or `address(0)` if unused).
    /// @param salt Optional CREATE2 salt (`bytes32(0)` for standard CREATE).
    function deployPropAMMWithConfig(address admin, address wmon, address fastlaneAuction, bytes32 salt)
        external
        returns (address propAMM, address beacon)
    {
        return _deploy(admin, defaultImplementation, wmon, fastlaneAuction, salt);
    }

    function _deploy(address admin, address implementation, address wmon, address fastlaneAuction, bytes32 salt)
        private
        returns (address propAMM, address beacon)
    {
        require(admin != address(0), "factory: zero admin");

        // Scope caller-supplied CREATE2 salt with msg.sender so salts cannot be front-run.
        bytes32 scopedSalt = salt == bytes32(0) ? bytes32(0) : keccak256(abi.encode(msg.sender, salt));

        // Deploy a dedicated UpgradeableBeacon owned DIRECTLY by `admin`.
        // The factory is never the owner, even transiently.
        UpgradeableBeacon deployedBeacon = scopedSalt == bytes32(0)
            ? new UpgradeableBeacon(implementation, admin)
            : new UpgradeableBeacon{salt: scopedSalt}(implementation, admin);
        beacon = address(deployedBeacon);

        bytes memory initData = abi.encodeCall(PropAMM.initialize, (admin, wmon, fastlaneAuction));
        BeaconProxy deployedProxy = scopedSalt == bytes32(0)
            ? new BeaconProxy(beacon, initData)
            : new BeaconProxy{salt: scopedSalt}(beacon, initData);
        propAMM = address(deployedProxy);

        uint256 index = allPropAMMs.length;
        allPropAMMs.push(propAMM);
        beaconOf[propAMM] = beacon;
        isDeployedPropAMM[propAMM] = true;

        bytes32 poolId = PropAMM(payable(propAMM)).PROP_AMM_POOL_ID();
        emit PropAMMDeployed(propAMM, beacon, admin, implementation, wmon, fastlaneAuction, poolId, index);
    }

    function propAMMCount() external view returns (uint256) {
        return allPropAMMs.length;
    }

    function getPropAMMs(uint256 offset, uint256 limit) external view returns (address[] memory page) {
        uint256 total = allPropAMMs.length;
        if (offset >= total) return new address[](0);
        uint256 count = total - offset;
        if (limit < count) count = limit;
        page = new address[](count);
        for (uint256 i; i < count; ++i) {
            page[i] = allPropAMMs[offset + i];
        }
    }
}
