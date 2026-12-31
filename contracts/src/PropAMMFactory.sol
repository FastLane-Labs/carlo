// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Ownable} from "@openzeppelin/contracts/access/Ownable.sol";
import {Ownable2Step} from "@openzeppelin/contracts/access/Ownable2Step.sol";
import {IBeacon} from "@openzeppelin/contracts/proxy/beacon/IBeacon.sol";
import {UpgradeableBeacon} from "@openzeppelin/contracts/proxy/beacon/UpgradeableBeacon.sol";
import {Initializable} from "@openzeppelin/contracts/proxy/utils/Initializable.sol";
import {UUPSUpgradeable} from "@openzeppelin/contracts/proxy/utils/UUPSUpgradeable.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {PropAMM} from "./PropAMM.sol";
import {PropAMMBytecodeName} from "./libraries/PropAMMBytecodeName.sol";

interface IPropAMMFactoryUpgradeHook {
    function onPropAMMUpgrade(address propAMM, address previousImplementation, address newImplementation) external;
}

interface IPropAMMProxy {
    function syncImplementation(address newImplementation) external;
}

interface IPropAMMBeaconStatus {
    function hasUsedUnsupportedImpl() external view returns (bool);
}

/// @title PropAMMProxyCore
/// @notice Runtime bytecode template deployed by `PropAMMProxy` with a trailing immutable footer:
///         `[runtimeCode][nameBytes (1..=128 B)][uint16 nameLen][bytes4 MAGIC][address beacon]`.
/// @dev Stores the live implementation address in MIP-8 Page 0 slot 127 (`0..127`) and reads its
///      immutable `PropAMMBeacon` address from the last 20 bytes of its own runtime bytecode via
///      `CODECOPY` — zero storage reads for the beacon and zero selector branching on hot calls.
contract PropAMMProxyCore {
    /// @dev MIP-8 Page 0 slot 127 (the 128th storage slot, 0-indexed `0..127`).
    uint256 internal constant IMPLEMENTATION_SLOT = 127;

    /// @dev Selector for `syncImplementation(address)`, honored ONLY when `msg.sender == beacon`.
    bytes4 internal constant SYNC_IMPLEMENTATION_SELECTOR = bytes4(keccak256("syncImplementation(address)"));

    event Upgraded(address indexed implementation);

    /// @dev Dispatches all non-beacon calls (including empty-calldata native ETH/MON receives)
    ///      directly via `SLOAD(127)` -> `DELEGATECALL`. Only the immutable beacon embedded in the
    ///      final 20 bytes of runtime bytecode can invoke `syncImplementation(address)`.
    fallback() external payable {
        address beacon;
        assembly ("memory-safe") {
            let size := codesize()
            codecopy(0, sub(size, 20), 20)
            beacon := shr(96, mload(0))
        }
        if (msg.sender == beacon) {
            require(msg.value == 0, "proxy: nonzero value");
            require(msg.data.length == 36, "proxy: bad sync calldata");
            bytes4 sel;
            assembly ("memory-safe") {
                sel := calldataload(0)
            }
            require(sel == SYNC_IMPLEMENTATION_SELECTOR, "proxy: bad sync selector");
            address newImplementation = abi.decode(msg.data[4:], (address));
            require(
                newImplementation.code.length > 0 && newImplementation != address(this) && newImplementation != beacon,
                "proxy: invalid implementation"
            );
            assembly ("memory-safe") {
                sstore(IMPLEMENTATION_SLOT, newImplementation)
            }
            emit Upgraded(newImplementation);
            return;
        }
        assembly ("memory-safe") {
            let impl := and(sload(IMPLEMENTATION_SLOT), 0xffffffffffffffffffffffffffffffffffffffff)
            calldatacopy(0, 0, calldatasize())
            let result := delegatecall(gas(), impl, 0, calldatasize(), 0, 0)
            returndatacopy(0, 0, returndatasize())
            switch result
            case 0 { revert(0, returndatasize()) }
            default { return(0, returndatasize()) }
        }
    }
}

/// @title PropAMMProxy
/// @notice MIP-8 Page-0-optimized upgradable proxy deployed by `PropAMMFactory` with an immutable
///         UTF-8 name and beacon address embedded directly in its runtime bytecode (zero storage).
/// @dev Stores the live implementation address directly in storage slot 127 (the 128th slot,
///      0-indexed `0..127`, inside MIP-8 Page 0). Every quote, swap, price update, taker call, and
///      native transfer resolves the implementation with a single `SLOAD(127)` on the exact same
///      storage page already read by `PropAMM` — eliminating the external `STATICCALL` and cold
///      beacon account/storage load of a standard `BeaconProxy` on the hot path.
///      Slot 127 can ONLY be updated by the immutable per-pool `PropAMMBeacon` (via
///      `syncImplementation`), which enforces 2-step `admin` ownership and mandatory atomic
///      factory upgrade attestation before updating the proxy.
contract PropAMMProxy {
    /// @dev MIP-8 Page 0 slot 127 (the 128th storage slot, 0-indexed `0..127`).
    uint256 internal constant IMPLEMENTATION_SLOT = 127;

    /// @dev Standard EIP-1967 beacon slot, written ONCE in the constructor for block-explorer
    ///      discovery and NEVER read on the hot path.
    bytes32 internal constant ERC1967_BEACON_SLOT =
        0xa3f0ad74e5423aebfd80d3ef4346578335a9a72aeaee59ff6cb3582b35133d50;

    event Upgraded(address indexed implementation);
    event BeaconUpgraded(address indexed beacon);

    constructor(address beacon_, address implementation_, string memory name_, bytes memory data_) payable {
        require(beacon_.code.length > 0, "proxy: invalid beacon");
        require(implementation_.code.length > 0 && implementation_ != address(this), "proxy: invalid implementation");
        bytes memory nameBytes = bytes(name_);
        require(nameBytes.length > 0, "proxy: empty name");
        require(nameBytes.length <= PropAMMBytecodeName.MAX_NAME_BYTES, "proxy: name too long");
        assembly ("memory-safe") {
            sstore(IMPLEMENTATION_SLOT, implementation_)
            sstore(ERC1967_BEACON_SLOT, beacon_)
        }
        emit BeaconUpgraded(beacon_);
        emit Upgraded(implementation_);
        if (data_.length > 0) {
            (bool ok, bytes memory ret) = implementation_.delegatecall(data_);
            if (!ok) {
                assembly ("memory-safe") {
                    revert(add(ret, 32), mload(ret))
                }
            }
        }
        // Embed `[nameBytes][uint16 nameLen][bytes4 MAGIC][address beacon]` directly into deployed
        // runtime bytecode so `PropAMM.name()` / `PropAMMFactory.propAMMName()` read the name with
        // zero storage slots and `PropAMMProxyCore.fallback()` reads `beacon` via `CODECOPY`.
        bytes memory runtime = bytes.concat(
            type(PropAMMProxyCore).runtimeCode,
            nameBytes,
            abi.encodePacked(uint16(nameBytes.length), PropAMMBytecodeName.MAGIC, beacon_)
        );
        assembly ("memory-safe") {
            return(add(runtime, 32), mload(runtime))
        }
    }
}

/// @title PropAMMBeacon
/// @notice Per-pool `UpgradeableBeacon` with safe 2-step ownership transfer (`Ownable2Step`),
///         disabled `renounceOwnership()`, mandatory atomic `PropAMMFactory` upgrade attestation,
///         and direct Page 0 slot 127 synchronization on its bound `PropAMMProxy`.
contract PropAMMBeacon is UpgradeableBeacon, Ownable2Step {
    address public immutable FACTORY;
    address public propAMM;
    /// @notice Permanent one-way flag set to `true` if the owner ever uses
    ///         `emergencyUpgradeWithoutFactory` to upgrade independently of `FACTORY`.
    ///         Checked by `PropAMMFactory.hasUsedUnsupportedImpl` and `isValidPropAMM` so
    ///         even a bricked/malicious factory can never block upgrades while still
    ///         preventing any unattested upgrade from retaining canonical validity.
    bool public hasUsedUnsupportedImpl;

    event EmergencyUpgradeWithoutFactory(
        address indexed propAMM, address indexed previousImplementation, address indexed newImplementation
    );

    constructor(address implementation_, address initialOwner, address factory_)
        UpgradeableBeacon(implementation_, initialOwner)
    {
        require(factory_.code.length > 0, "beacon: invalid factory");
        FACTORY = factory_;
    }

    /// @notice One-time binding called atomically by `PropAMMFactory._deploy()` right after
    ///         deploying the paired `PropAMMProxy`.
    function bindProxy(address proxy_) external {
        require(msg.sender == FACTORY, "beacon: not factory");
        require(propAMM == address(0), "beacon: already bound");
        require(proxy_.code.length > 0 && proxy_ != address(this), "beacon: invalid proxy");
        propAMM = proxy_;
    }

    /// @notice Standard upgrade path: upgrades the bound `PropAMMProxy` to `newImplementation`,
    ///         atomically notifying `PropAMMFactory` and updating the proxy's MIP-8 Page 0 slot 127.
    /// @dev Strict factory notification (no `try/catch`) prevents accidental low-gas tainting on
    ///      legitimate upgrades. If `FACTORY` is ever unavailable or hostile, the owner can still
    ///      upgrade unconditionally via `emergencyUpgradeWithoutFactory`.
    function upgradeTo(address newImplementation) public override onlyOwner {
        address proxy = propAMM;
        require(proxy != address(0), "beacon: proxy not bound");
        require(newImplementation != proxy && newImplementation != address(this), "beacon: invalid implementation");
        address previousImplementation = implementation();
        super.upgradeTo(newImplementation);
        IPropAMMFactoryUpgradeHook(FACTORY).onPropAMMUpgrade(proxy, previousImplementation, newImplementation);
        IPropAMMProxy(proxy).syncImplementation(newImplementation);
    }

    /// @notice Sovereignty escape hatch: upgrades the bound `PropAMMProxy` directly WITHOUT calling
    ///         `FACTORY`, guaranteeing that even a bricked or maliciously upgraded factory can never
    ///         block a pool admin from upgrading their own PropAMM.
    /// @dev Permanently sets `hasUsedUnsupportedImpl = true` on this immutable beacon so
    ///      `PropAMMFactory.isValidPropAMM(propAMM)` returns `false` forever.
    function emergencyUpgradeWithoutFactory(address newImplementation) external onlyOwner {
        address proxy = propAMM;
        require(proxy != address(0), "beacon: proxy not bound");
        require(newImplementation != proxy && newImplementation != address(this), "beacon: invalid implementation");
        address previousImplementation = implementation();
        hasUsedUnsupportedImpl = true;
        super.upgradeTo(newImplementation);
        IPropAMMProxy(proxy).syncImplementation(newImplementation);
        emit EmergencyUpgradeWithoutFactory(proxy, previousImplementation, newImplementation);
    }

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
/// @notice UUPS-upgradeable singleton factory that deploys isolated, self-owned Page-0-backed
///         `PropAMMProxy` + `PropAMMBeacon` instances and maintains an onchain registry of
///         official, aggregator-supported `PropAMM` implementations with permanent upgrade
///         compliance attestation.
/// @dev Design guarantees:
///      1. **Zero post-deploy authority over PropAMMs:** Each deployed PropAMM receives its own
///         `PropAMMBeacon` whose owner is set directly to the caller-specified `admin` inside
///         the beacon constructor. This factory NEVER owns any deployed PropAMM or beacon, and
///         CANNOT block or perform upgrades on existing PropAMMs.
///      2. **Official implementation registry with monotonic versioning:** Tracks every official
///         implementation in an append-only array (`implementations`), a one-way status mapping
///         (`implementationStatus`: `Unknown -> Supported -> Deprecated`), and a 1-based monotonic
///         version index (`implementationVersion`). Adding a new implementation sets it as
///         `latestImplementation` for future deploys without touching existing pools.
///      3. **Mandatory upgrade attestation & permanent tainting:** Every upgrade of a deployed
///         PropAMM goes through its immutable `PropAMMBeacon`, which unconditionally calls
///         `onPropAMMUpgrade`. If the target implementation is not currently `Supported` OR is an
///         older version than the pool's current/highest official version, the factory permanently
///         sets `hasUsedUnsupportedImpl[propAMM] = true`. Once flagged, `isValidPropAMM(propAMM)`
///         returns `false` forever — even if the pool later upgrades to a `Supported` version.
///      4. **Single-page MIP-8 proxy dispatch:** `PropAMMProxy` stores its live implementation in
///         slot 127 (Page 0, `slots 0..127`), updated exclusively by its immutable `PropAMMBeacon`,
///         so quotes, swaps, and price pushes execute with zero external beacon calls.
contract PropAMMFactory is Initializable, UUPSUpgradeable, ReentrancyGuardTransient, IPropAMMFactoryUpgradeHook {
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

    /// @notice Maps each factory-deployed PropAMM proxy -> its dedicated admin-owned `PropAMMBeacon`.
    mapping(address => address) public beaconOf;

    /// @notice Maps each factory-deployed PropAMM proxy -> the official implementation it was
    ///         originally deployed with (`address(0)` if not canonically deployed by this factory).
    mapping(address => address) public deployedImplementationOf;

    /// @notice 1-based monotonic chronological version for every registered official implementation
    ///         (`implementations[i] => i + 1`; `0` for unregistered addresses).
    mapping(address => uint256) public implementationVersion;

    /// @notice Maps each factory-deployed PropAMM proxy -> the latest implementation reported by
    ///         its canonical `PropAMMBeacon`.
    mapping(address => address) public currentImplementationOf;

    /// @notice Highest 1-based official implementation version ever used by a factory-deployed
    ///         PropAMM proxy (including deprecated official versions; enforces monotonic forward-only upgrades).
    mapping(address => uint256) public highestOfficialVersionOf;

    /// @dev Factory-side permanent taint flag; exposed via `hasUsedUnsupportedImpl(address)` which
    ///      ORs this flag with `PropAMMBeacon.hasUsedUnsupportedImpl()`.
    ///      Note: Intended for fresh pre-launch `PropAMMFactory` deployments (no mainnet factory exists yet).
    mapping(address => bool) private _hasUsedUnsupportedImpl;

    /// @dev Reserved storage gap for future UUPS upgrades of `PropAMMFactory`.
    uint256[36] private __gap;

    /// @notice Emitted on every new PropAMM deployment for event-driven discovery.
    /// @dev Consumers such as Takerbot and Moose can subscribe to `PropAMMDeployed`,
    ///      `PropAMMUpgraded`, and `PropAMMUnsupportedUpgrade` on the factory (plus `Upgraded` on
    ///      each pool's proxy/beacon) for zero-restart universe tracking.
    event PropAMMDeployed(
        address indexed propAMM,
        address indexed beacon,
        address indexed admin,
        address implementation,
        address wmon,
        address fastlaneAuction,
        bytes32 poolId,
        uint256 index,
        string name
    );

    /// @notice Emitted when a factory-deployed PropAMM completes a valid (supported, non-downgrade) upgrade.
    event PropAMMUpgraded(
        address indexed propAMM,
        address indexed previousImplementation,
        address indexed newImplementation,
        uint256 previousVersion,
        uint256 newVersion
    );

    /// @notice Emitted when a factory-deployed PropAMM upgrades to an unsupported/deprecated
    ///         implementation or downgrades to an older official version, permanently flagging
    ///         `hasUsedUnsupportedImpl[propAMM] = true`.
    event PropAMMUnsupportedUpgrade(
        address indexed propAMM,
        address indexed previousImplementation,
        address indexed newImplementation,
        uint256 previousVersion,
        uint256 newVersion,
        bool unsupportedImpl,
        bool olderVersion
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
        implementationVersion[initialImplementation] = 1;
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
        implementationVersion[newImplementation] = versionIndex + 1;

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
    // Permissionless PropAMM Deployment & Mandatory Upgrade Attestation
    // -------------------------------------------------------------------------

    struct DeployParams {
        address admin;
        string name;
        address wmon;
        address fastlaneAuction;
        bytes32 salt;
    }

    /// @notice Deploys a new PropAMM (dedicated `PropAMMBeacon` + Page-0-backed `PropAMMProxy`)
    ///         using `latestImplementation` and factory default WMON / FastLane addresses, with `name`
    ///         embedded directly in the proxy's runtime bytecode (zero storage slots).
    /// @param admin The user-chosen admin who will own both the PropAMM and its `PropAMMBeacon`.
    /// @param name Non-empty UTF-8 display name (1..=128 bytes) embedded in the proxy bytecode.
    function deployPropAMM(address admin, string calldata name)
        external
        returns (address propAMM, address beacon)
    {
        return _deploy(
            DeployParams({
                admin: admin,
                name: name,
                wmon: defaultWmon,
                fastlaneAuction: defaultFastlaneAuction,
                salt: bytes32(0)
            })
        );
    }

    /// @notice Deploys a new PropAMM using `latestImplementation` with a bytecode-embedded `name`,
    ///         custom WMON, FastLane auction, or optional CREATE2 salt.
    /// @param admin The user-chosen admin who will own both the PropAMM and its `PropAMMBeacon`.
    /// @param name Non-empty UTF-8 display name (1..=128 bytes) embedded in the proxy bytecode.
    /// @param wmon Wrapped native token address (or `address(0)` if unused).
    /// @param fastlaneAuction FastLane AuctionHandler address (or `address(0)` if unused).
    /// @param salt Optional CREATE2 salt (`bytes32(0)` for standard CREATE).
    function deployPropAMMWithConfig(
        address admin,
        string calldata name,
        address wmon,
        address fastlaneAuction,
        bytes32 salt
    ) external returns (address propAMM, address beacon) {
        return _deploy(
            DeployParams({admin: admin, name: name, wmon: wmon, fastlaneAuction: fastlaneAuction, salt: salt})
        );
    }

    function _deploy(DeployParams memory p) private nonReentrant returns (address propAMM, address beacon) {
        require(p.admin != address(0), "factory: zero admin");
        address implementation = latestImplementation;
        require(
            implementationStatus[implementation] == ImplementationStatus.Supported,
            "factory: latest not supported"
        );

        {
            // Scope caller-supplied CREATE2 salt with msg.sender so salts cannot be front-run.
            bytes32 scopedSalt = p.salt == bytes32(0) ? bytes32(0) : keccak256(abi.encode(msg.sender, p.salt));

            // Deploy a dedicated 2-step-ownable PropAMMBeacon owned DIRECTLY by `p.admin`.
            // The factory is never the owner, even transiently.
            PropAMMBeacon deployedBeacon = scopedSalt == bytes32(0)
                ? new PropAMMBeacon(implementation, p.admin, address(this))
                : new PropAMMBeacon{salt: scopedSalt}(implementation, p.admin, address(this));
            beacon = address(deployedBeacon);

            bytes memory initData = abi.encodeCall(PropAMM.initialize, (p.admin, p.wmon, p.fastlaneAuction));
            PropAMMProxy deployedProxy = scopedSalt == bytes32(0)
                ? new PropAMMProxy(beacon, implementation, p.name, initData)
                : new PropAMMProxy{salt: scopedSalt}(beacon, implementation, p.name, initData);
            propAMM = address(deployedProxy);

            // Atomically bind beacon -> proxy before returning so every future upgrade notifies
            // this factory and updates slot 127 on the proxy in the same transaction.
            deployedBeacon.bindProxy(propAMM);
        }

        uint256 index = propAMMCount++;
        beaconOf[propAMM] = beacon;
        deployedImplementationOf[propAMM] = implementation;
        currentImplementationOf[propAMM] = implementation;
        highestOfficialVersionOf[propAMM] = implementationVersion[implementation];

        emit PropAMMDeployed(
            propAMM,
            beacon,
            p.admin,
            implementation,
            p.wmon,
            p.fastlaneAuction,
            PropAMM(payable(propAMM)).PROP_AMM_POOL_ID(),
            index,
            p.name
        );
    }

    /// @notice Mandatory upgrade hook invoked atomically by a canonical `PropAMMBeacon` on every
    ///         `upgradeTo(newImplementation)`.
    /// @dev Never reverts for an authorized canonical beacon so the pool admin keeps full upgrade
    ///      sovereignty. If `newImplementation` is not `Supported` or has a strictly lower official
    ///      version than the pool's current/highest official version, permanently sets
    ///      `hasUsedUnsupportedImpl[propAMM] = true`.
    function onPropAMMUpgrade(address propAMM, address previousImplementation, address newImplementation)
        external
        virtual
        override
    {
        require(propAMM != address(0) && msg.sender == beaconOf[propAMM], "factory: unauthorized beacon");
        require(newImplementation != address(0), "factory: zero impl");

        uint256 prevVer = implementationVersion[previousImplementation];
        uint256 maxVer = highestOfficialVersionOf[propAMM];
        if (prevVer > maxVer) maxVer = prevVer;

        uint256 newVer = implementationVersion[newImplementation];
        bool isSupported = implementationStatus[newImplementation] == ImplementationStatus.Supported;
        bool isOlder = newVer < maxVer;

        currentImplementationOf[propAMM] = newImplementation;
        if (newVer > highestOfficialVersionOf[propAMM]) {
            highestOfficialVersionOf[propAMM] = newVer;
        }

        if (!isSupported || isOlder) {
            _hasUsedUnsupportedImpl[propAMM] = true;
            emit PropAMMUnsupportedUpgrade(
                propAMM, previousImplementation, newImplementation, prevVer, newVer, !isSupported, isOlder
            );
        } else {
            emit PropAMMUpgraded(propAMM, previousImplementation, newImplementation, prevVer, newVer);
        }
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

    /// @notice Reads the immutable UTF-8 name directly from `propAMMAddress`'s runtime bytecode
    ///         (zero storage reads, works without calling into `propAMMAddress`).
    function propAMMName(address propAMMAddress) external view returns (string memory) {
        return PropAMMBytecodeName.readName(propAMMAddress);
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

    /// @notice Returns true iff `propAMMAddress` has EVER upgraded to an unsupported/deprecated/older
    ///         implementation (via factory attestation) OR bypassed the factory via
    ///         `PropAMMBeacon.emergencyUpgradeWithoutFactory`.
    function hasUsedUnsupportedImpl(address propAMMAddress) public view returns (bool) {
        if (_hasUsedUnsupportedImpl[propAMMAddress]) return true;
        address beacon = beaconOf[propAMMAddress];
        if (beacon == address(0)) return false;
        try IPropAMMBeaconStatus(beacon).hasUsedUnsupportedImpl() returns (bool flagged) {
            return flagged;
        } catch {
            return true;
        }
    }

    /// @notice Returns true iff:
    ///         1. `propAMMAddress` was canonically deployed by this factory with a valid historical
    ///            (or current) official implementation,
    ///         2. `propAMMAddress` has NEVER upgraded to an unsupported, deprecated, or older
    ///            implementation or bypassed factory attestation (`!hasUsedUnsupportedImpl(propAMMAddress)`), AND
    ///         3. Its beacon's current live implementation matches the factory's recorded current
    ///            implementation and is currently `Supported`.
    function isValidPropAMM(address propAMMAddress) public view returns (bool) {
        address initialImpl = deployedImplementationOf[propAMMAddress];
        if (initialImpl == address(0)) return false;
        if (hasUsedUnsupportedImpl(propAMMAddress)) return false;
        if (implementationStatus[initialImpl] == ImplementationStatus.Unknown) return false;
        address currentImpl = getCurrentImpl(propAMMAddress);
        if (currentImpl == address(0) || currentImpl != currentImplementationOf[propAMMAddress]) return false;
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
