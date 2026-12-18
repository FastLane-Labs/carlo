// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Ownable} from "@openzeppelin/contracts/access/Ownable.sol";
import {Ownable2Step} from "@openzeppelin/contracts/access/Ownable2Step.sol";
import {BeaconProxy} from "@openzeppelin/contracts/proxy/beacon/BeaconProxy.sol";
import {IBeacon} from "@openzeppelin/contracts/proxy/beacon/IBeacon.sol";
import {UpgradeableBeacon} from "@openzeppelin/contracts/proxy/beacon/UpgradeableBeacon.sol";
import {Initializable} from "@openzeppelin/contracts/proxy/utils/Initializable.sol";
import {UUPSUpgradeable} from "@openzeppelin/contracts/proxy/utils/UUPSUpgradeable.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {PropAMM} from "./PropAMM.sol";

/// @title PropAMMBeacon
/// @notice Per-pool `UpgradeableBeacon` with safe 2-step ownership transfer (`Ownable2Step`)
///         and disabled `renounceOwnership()` so a typo can never accidentally brick or hijack
///         upgrade authority over a deployed PropAMM proxy.
contract PropAMMBeacon is UpgradeableBeacon, Ownable2Step {
    constructor(address implementation_, address initialOwner)
        UpgradeableBeacon(implementation_, initialOwner)
    {}

    function transferOwnership(address newOwner) public override(Ownable, Ownable2Step) onlyOwner {
        Ownable2Step.transferOwnership(newOwner);
    }

    function _transferOwnership(address newOwner) internal override(Ownable, Ownable2Step) {
        Ownable2Step._transferOwnership(newOwner);
    }

    /// @dev Disabled so an admin cannot accidentally brick upgradeability of their PropAMM.
    function renounceOwnership() public view override onlyOwner {
        revert("beacon: renounce disabled");
    }
}

/// @title PropAMMFactory
/// @notice UUPS-upgradeable singleton factory that deploys isolated, self-owned PropAMM
///         `BeaconProxy` instances and maintains an onchain registry of official, aggregator-
///         supported `PropAMM` implementations.
/// @dev Design guarantees:
///      1. **Zero post-deploy authority over PropAMMs:** Each deployed PropAMM receives its own
///         `UpgradeableBeacon` whose owner is set directly to the caller-specified `admin` inside
///         the beacon constructor. This factory NEVER owns any deployed PropAMM or beacon, and
///         CANNOT upgrade existing PropAMMs when new official implementations are added.
///      2. **Official implementation registry:** Tracks every official implementation in both an
///         append-only array (`implementations`) and a status mapping (`implementationStatus`:
///         `Unknown -> Supported -> Deprecated`, one-way). Adding a new implementation sets it as
///         `latestImplementation` for future deploys without touching existing pools.
///      3. **Cold-start & live aggregator validation:** Stores deployed PropAMMs in mappings ONLY
///         (`beaconOf`, `deployedImplementationOf`, plus a `propAMMCount` counter — no unbounded
///         onchain PropAMM array). Offchain consumers index `PropAMMDeployed` events and validate
///         any pool on cold start via `isValidPropAMM` / `isValidPropAMMs`, and verify live beacon
///         `Upgraded` events via `isSupportedImpl` / `isLatestImpl`.
///      4. **Immutable beacon binding:** OpenZeppelin v5 `BeaconProxy` stores its beacon address
///         as an `immutable` in bytecode (in addition to writing the ERC-1967 beacon slot for
///         explorer tooling), so no rogue implementation can detach a deployed proxy from its
///         factory-recorded beacon. After any beacon `Upgraded` event, offchain consumers should
///         still re-verify quote/swap invariants before re-enabling routing.
contract PropAMMFactory is Initializable, UUPSUpgradeable, ReentrancyGuardTransient {
    enum ImplementationStatus {
        Unknown,
        Supported,
        Deprecated
    }

    address public owner;
    address public pendingOwner;
    address public latestImplementation;
    address public defaultWmon;
    address public defaultFastlaneAuction;

    /// @notice Chronological list of all official PropAMM implementations ever registered
    ///         (both currently `Supported` and historically `Deprecated`).
    address[] public implementations;

    /// @notice O(1) lifecycle status for every implementation address.
    mapping(address => ImplementationStatus) public implementationStatus;

    /// @notice Total number of PropAMMs deployed via this factory (monotonic counter, not an array).
    uint256 public propAMMCount;

    /// @notice Maps each factory-deployed PropAMM proxy -> its dedicated admin-owned `UpgradeableBeacon`.
    mapping(address => address) public beaconOf;

    /// @notice Maps each factory-deployed PropAMM proxy -> the official implementation it was
    ///         originally deployed with (`address(0)` if not canonically deployed by this factory).
    mapping(address => address) public deployedImplementationOf;

    /// @dev Reserved storage gap for future UUPS upgrades of `PropAMMFactory`.
    uint256[40] private __gap;

    /// @notice Emitted on every new PropAMM deployment for event-driven discovery.
    /// @dev Consumers such as Takerbot and Moose should also subscribe to `UpgradeableBeacon.Upgraded`
    ///      on `beacon` and check `isSupportedImpl(newImplementation)` (plus quote/swap verification).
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

    /// @notice Emitted when a new official PropAMM implementation is added to the registry.
    /// @dev Existing deployed PropAMMs and their admin-owned beacons are completely unaffected.
    event ImplementationAdded(address indexed implementation, uint256 indexed versionIndex);

    /// @notice Emitted when `latestImplementation` (used by FUTURE deploys) changes.
    event LatestImplementationUpdated(address indexed previousImplementation, address indexed newImplementation);

    /// @notice Emitted when a previously official implementation is permanently marked deprecated.
    event ImplementationDeprecated(address indexed implementation);

    /// @notice Emitted when default WMON or FastLane AuctionHandler addresses for future deploys change.
    event DefaultAddressesUpdated(address indexed wmon, address indexed fastlaneAuction);

    event OwnershipTransferStarted(address indexed previousOwner, address indexed newOwner);
    event OwnershipTransferred(address indexed previousOwner, address indexed newOwner);

    modifier onlyOwner() {
        require(msg.sender == owner, "factory: not owner");
        _;
    }

    /// @custom:oz-upgrades-unsafe-allow constructor
    constructor() {
        _disableInitializers();
    }

    /// @notice Initializes the UUPS factory proxy once atomically at deployment.
    function initialize(address initialImplementation, address wmon, address fastlaneAuction, address factoryOwner)
        external
        initializer
    {
        require(factoryOwner != address(0), "factory: zero owner");
        require(
            initialImplementation.code.length > 0 && initialImplementation != address(this),
            "factory: invalid implementation"
        );
        if (wmon != address(0)) require(wmon.code.length > 0 && wmon != address(this), "factory: invalid wmon");
        if (fastlaneAuction != address(0)) {
            require(fastlaneAuction.code.length > 0 && fastlaneAuction != address(this), "factory: invalid auction");
        }

        owner = factoryOwner;
        defaultWmon = wmon;
        defaultFastlaneAuction = fastlaneAuction;

        implementations.push(initialImplementation);
        implementationStatus[initialImplementation] = ImplementationStatus.Supported;
        latestImplementation = initialImplementation;

        emit OwnershipTransferred(address(0), factoryOwner);
        emit ImplementationAdded(initialImplementation, 0);
        emit LatestImplementationUpdated(address(0), initialImplementation);
    }

    // -------------------------------------------------------------------------
    // Ownership & UUPS Upgrade Authorization
    // -------------------------------------------------------------------------

    /// @notice Initiates a safe 2-step ownership transfer of the factory.
    function transferOwnership(address newOwner) external onlyOwner {
        require(newOwner != address(0), "factory: zero owner");
        pendingOwner = newOwner;
        emit OwnershipTransferStarted(owner, newOwner);
    }

    /// @notice Cancels a pending 2-step ownership transfer.
    function cancelOwnershipTransfer() external onlyOwner {
        pendingOwner = address(0);
        emit OwnershipTransferStarted(owner, address(0));
    }

    /// @notice Completes a pending 2-step ownership transfer.
    function acceptOwnership() external {
        require(pendingOwner != address(0) && msg.sender == pendingOwner, "factory: not pending owner");
        address prev = owner;
        owner = msg.sender;
        pendingOwner = address(0);
        emit OwnershipTransferred(prev, msg.sender);
    }

    function _authorizeUpgrade(address newImplementation) internal view override onlyOwner {
        require(newImplementation.code.length > 0 && newImplementation != address(this), "factory: invalid factory impl");
    }

    // -------------------------------------------------------------------------
    // Official Implementation Registry Management (Owner Only)
    // -------------------------------------------------------------------------

    /// @notice Registers a new official PropAMM implementation and marks it as `latestImplementation`
    ///         for all FUTURE `deployPropAMM*` calls.
    /// @dev Existing deployed PropAMMs are unaffected; their admins independently choose if/when to upgrade.
    function addImplementation(address newImplementation) external onlyOwner {
        require(
            newImplementation.code.length > 0 && newImplementation != address(this),
            "factory: invalid implementation"
        );
        require(
            implementationStatus[newImplementation] == ImplementationStatus.Unknown,
            "factory: implementation already registered"
        );

        uint256 versionIndex = implementations.length;
        implementations.push(newImplementation);
        implementationStatus[newImplementation] = ImplementationStatus.Supported;

        address previous = latestImplementation;
        latestImplementation = newImplementation;

        emit ImplementationAdded(newImplementation, versionIndex);
        emit LatestImplementationUpdated(previous, newImplementation);
    }

    /// @notice Switches `latestImplementation` to another already-`Supported` official implementation
    ///         (e.g. rolling back default deployments to an earlier supported version before deprecating
    ///         the current latest).
    function setLatestImplementation(address implementation) external onlyOwner {
        require(
            implementationStatus[implementation] == ImplementationStatus.Supported,
            "factory: implementation not supported"
        );
        address previous = latestImplementation;
        latestImplementation = implementation;
        emit LatestImplementationUpdated(previous, implementation);
    }

    /// @notice Permanently marks a previously supported implementation as `Deprecated`.
    /// @dev One-way transition (`Supported -> Deprecated`). Cannot deprecate `latestImplementation`
    ///      until a different supported implementation is added or selected via `setLatestImplementation`.
    function deprecateImplementation(address implementation) external onlyOwner {
        require(
            implementationStatus[implementation] == ImplementationStatus.Supported,
            "factory: implementation not supported"
        );
        require(implementation != latestImplementation, "factory: cannot deprecate latest");

        implementationStatus[implementation] = ImplementationStatus.Deprecated;
        emit ImplementationDeprecated(implementation);
    }

    /// @notice Updates default WMON and FastLane AuctionHandler addresses used by FUTURE `deployPropAMM` calls.
    function setDefaultAddresses(address wmon, address fastlaneAuction) external onlyOwner {
        if (wmon != address(0)) require(wmon.code.length > 0 && wmon != address(this), "factory: invalid wmon");
        if (fastlaneAuction != address(0)) {
            require(fastlaneAuction.code.length > 0 && fastlaneAuction != address(this), "factory: invalid auction");
        }
        defaultWmon = wmon;
        defaultFastlaneAuction = fastlaneAuction;
        emit DefaultAddressesUpdated(wmon, fastlaneAuction);
    }

    // -------------------------------------------------------------------------
    // Permissionless PropAMM Deployment
    // -------------------------------------------------------------------------

    /// @notice Deploys a new PropAMM (dedicated UpgradeableBeacon + BeaconProxy) using `latestImplementation`
    ///         and factory default WMON / FastLane addresses.
    /// @param admin The user-chosen admin who will own both the PropAMM and its UpgradeableBeacon.
    function deployPropAMM(address admin) external returns (address propAMM, address beacon) {
        return _deploy(admin, latestImplementation, defaultWmon, defaultFastlaneAuction, bytes32(0));
    }

    /// @notice Deploys a new PropAMM using `latestImplementation` with custom WMON, FastLane auction,
    ///         or optional CREATE2 salt.
    /// @param admin The user-chosen admin who will own both the PropAMM and its UpgradeableBeacon.
    /// @param wmon Wrapped native token address (or `address(0)` if unused).
    /// @param fastlaneAuction FastLane AuctionHandler address (or `address(0)` if unused).
    /// @param salt Optional CREATE2 salt (`bytes32(0)` for standard CREATE).
    function deployPropAMMWithConfig(address admin, address wmon, address fastlaneAuction, bytes32 salt)
        external
        returns (address propAMM, address beacon)
    {
        return _deploy(admin, latestImplementation, wmon, fastlaneAuction, salt);
    }

    function _deploy(address admin, address implementation, address wmon, address fastlaneAuction, bytes32 salt)
        private
        nonReentrant
        returns (address propAMM, address beacon)
    {
        require(admin != address(0), "factory: zero admin");
        require(
            implementationStatus[implementation] == ImplementationStatus.Supported,
            "factory: latest not supported"
        );

        // Scope caller-supplied CREATE2 salt with msg.sender so salts cannot be front-run.
        bytes32 scopedSalt = salt == bytes32(0) ? bytes32(0) : keccak256(abi.encode(msg.sender, salt));

        // Deploy a dedicated 2-step-ownable PropAMMBeacon owned DIRECTLY by `admin`.
        // The factory is never the owner, even transiently.
        PropAMMBeacon deployedBeacon = scopedSalt == bytes32(0)
            ? new PropAMMBeacon(implementation, admin)
            : new PropAMMBeacon{salt: scopedSalt}(implementation, admin);
        beacon = address(deployedBeacon);

        bytes memory initData = abi.encodeCall(PropAMM.initialize, (admin, wmon, fastlaneAuction));
        BeaconProxy deployedProxy = scopedSalt == bytes32(0)
            ? new BeaconProxy(beacon, initData)
            : new BeaconProxy{salt: scopedSalt}(beacon, initData);
        propAMM = address(deployedProxy);

        uint256 index = propAMMCount++;
        beaconOf[propAMM] = beacon;
        deployedImplementationOf[propAMM] = implementation;

        bytes32 poolId = PropAMM(payable(propAMM)).PROP_AMM_POOL_ID();
        emit PropAMMDeployed(propAMM, beacon, admin, implementation, wmon, fastlaneAuction, poolId, index);
    }

    // -------------------------------------------------------------------------
    // Aggregator & Cold-Start Universe View Functions
    // -------------------------------------------------------------------------

    /// @notice Returns the current latest official implementation used by new deployments.
    function getLatestImpl() external view returns (address) {
        return latestImplementation;
    }

    /// @notice Returns true iff `implementationAddress` is the current latest official implementation.
    function isLatestImpl(address implementationAddress) external view returns (bool) {
        return implementationAddress != address(0) && implementationAddress == latestImplementation;
    }

    /// @notice Returns true iff `implementationAddress` is currently an official supported implementation.
    function isSupportedImpl(address implementationAddress) external view returns (bool) {
        return implementationStatus[implementationAddress] == ImplementationStatus.Supported;
    }

    /// @notice Returns true iff `implementationAddress` was historically official but is now deprecated.
    function isDeprecatedImpl(address implementationAddress) external view returns (bool) {
        return implementationStatus[implementationAddress] == ImplementationStatus.Deprecated;
    }

    /// @notice Returns true iff `implementationAddress` was ever registered as an official implementation
    ///         (either currently `Supported` or historically `Deprecated`).
    function isHistoricalImpl(address implementationAddress) external view returns (bool) {
        return implementationStatus[implementationAddress] != ImplementationStatus.Unknown;
    }

    /// @notice Returns true iff `propAMMAddress` was canonically deployed by this factory.
    function isDeployedPropAMM(address propAMMAddress) external view returns (bool) {
        return deployedImplementationOf[propAMMAddress] != address(0);
    }

    /// @notice Reads the live implementation currently pointed to by `propAMMAddress`'s beacon
    ///         (returns `address(0)` if `propAMMAddress` was not deployed by this factory or beacon fails).
    function getCurrentImpl(address propAMMAddress) public view returns (address) {
        address beacon = beaconOf[propAMMAddress];
        if (beacon == address(0)) return address(0);
        try IBeacon(beacon).implementation() returns (address impl) {
            return impl;
        } catch {
            return address(0);
        }
    }

    /// @notice Returns true iff:
    ///         1. `propAMMAddress` was canonically deployed by this factory with a valid historical
    ///            (or current) official implementation, AND
    ///         2. Its beacon's current live implementation is currently `Supported`.
    function isValidPropAMM(address propAMMAddress) public view returns (bool) {
        address initialImpl = deployedImplementationOf[propAMMAddress];
        if (initialImpl == address(0)) return false;
        if (implementationStatus[initialImpl] == ImplementationStatus.Unknown) return false;
        address currentImpl = getCurrentImpl(propAMMAddress);
        return implementationStatus[currentImpl] == ImplementationStatus.Supported;
    }

    /// @notice Batch cold-start validation for an offchain list of historically deployed PropAMMs.
    function isValidPropAMMs(address[] calldata propAMMs) external view returns (bool[] memory valid) {
        uint256 len = propAMMs.length;
        valid = new bool[](len);
        for (uint256 i; i < len; ++i) {
            valid[i] = isValidPropAMM(propAMMs[i]);
        }
    }

    /// @notice Total number of official implementations ever registered (supported + deprecated).
    function implementationCount() external view returns (uint256) {
        return implementations.length;
    }

    /// @notice Returns the complete chronological array of all official implementations ever registered.
    function getImplementations() external view returns (address[] memory) {
        return implementations;
    }

    /// @notice Returns only the currently `Supported` official implementations.
    function getSupportedImplementations() external view returns (address[] memory supported) {
        uint256 total = implementations.length;
        uint256 count;
        for (uint256 i; i < total; ++i) {
            if (implementationStatus[implementations[i]] == ImplementationStatus.Supported) {
                ++count;
            }
        }
        supported = new address[](count);
        uint256 cursor;
        for (uint256 i; i < total; ++i) {
            address impl = implementations[i];
            if (implementationStatus[impl] == ImplementationStatus.Supported) {
                supported[cursor++] = impl;
            }
        }
    }
}
