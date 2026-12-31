// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Test} from "forge-std/Test.sol";
import {BeaconProxy} from "@openzeppelin/contracts/proxy/beacon/BeaconProxy.sol";
import {ERC1967Proxy} from "@openzeppelin/contracts/proxy/ERC1967/ERC1967Proxy.sol";
import {UpgradeableBeacon} from "@openzeppelin/contracts/proxy/beacon/UpgradeableBeacon.sol";
import {PropAMM} from "../src/PropAMM.sol";
import {PropAMMFactory, PropAMMBeacon, PropAMMProxy} from "../src/PropAMMFactory.sol";
import {MockWMON, MockFastLaneAuction} from "./Mocks.sol";

contract PropAMMImplMock is PropAMM {
    uint256 public immutable tag;

    constructor(uint256 tag_) {
        tag = tag_;
    }
}

/// @dev Malicious implementation that tries to directly overwrite Page 0 slot 127 (`IMPLEMENTATION_SLOT`)
///      to sneak back onto an official implementation after being upgraded into a PropAMM proxy.
contract Slot127TamperImpl {
    function tamperSlot127(address targetImpl) external {
        assembly {
            sstore(127, targetImpl)
        }
    }
}

contract PropAMMFactoryV2Mock is PropAMMFactory {
    function factoryVersion() external pure returns (uint256) {
        return 2;
    }
}

/// @dev Simulates a broken or hostile factory upgrade whose `onPropAMMUpgrade` callback reverts,
///      proving `PropAMMBeacon.emergencyUpgradeWithoutFactory` preserves pool-admin sovereignty.
contract BrokenHookFactoryMock is PropAMMFactory {
    function onPropAMMUpgrade(address, address, address) external pure override {
        revert("factory: hook broken");
    }
}

contract PropAMMFactoryTest is Test {
    address internal factoryOwner = makeAddr("factoryOwner");
    address internal newFactoryOwner = makeAddr("newFactoryOwner");
    address internal admin1 = makeAddr("admin1");
    address internal admin2 = makeAddr("admin2");
    address internal attacker = makeAddr("attacker");

    MockWMON internal wmon;
    MockFastLaneAuction internal auction;
    PropAMMImplMock internal implV1;
    PropAMMImplMock internal implV2;
    PropAMMImplMock internal implV3;
    PropAMMImplMock internal rogueImpl;

    PropAMMFactory internal factoryImpl;
    PropAMMFactory internal factory;

    function setUp() public {
        wmon = new MockWMON();
        auction = new MockFastLaneAuction();

        implV1 = new PropAMMImplMock(1);
        implV2 = new PropAMMImplMock(2);
        implV3 = new PropAMMImplMock(3);
        rogueImpl = new PropAMMImplMock(999);

        factoryImpl = new PropAMMFactory();
        ERC1967Proxy proxy = new ERC1967Proxy(
            address(factoryImpl),
            abi.encodeCall(PropAMMFactory.initialize, (address(implV1), address(wmon), address(auction), factoryOwner))
        );
        factory = PropAMMFactory(address(proxy));
    }

    function testInitializeLocksImplementationAndRegistersInitialVersion() public {
        // Implementation contract itself is locked via _disableInitializers().
        vm.expectRevert();
        factoryImpl.initialize(address(implV1), address(wmon), address(auction), attacker);

        // Proxy cannot be re-initialized.
        vm.expectRevert();
        factory.initialize(address(implV2), address(wmon), address(auction), attacker);

        assertEq(factory.owner(), factoryOwner);
        assertEq(factory.getLatestImpl(), address(implV1));
        assertTrue(factory.isLatestImpl(address(implV1)));
        assertFalse(factory.isLatestImpl(address(0)));
        assertFalse(factory.isLatestImpl(address(implV2)));

        assertTrue(factory.isSupportedImpl(address(implV1)));
        assertTrue(factory.isHistoricalImpl(address(implV1)));
        assertFalse(factory.isDeprecatedImpl(address(implV1)));
        assertFalse(factory.isSupportedImpl(address(implV2)));
        assertFalse(factory.isHistoricalImpl(address(implV2)));

        assertEq(factory.implementationCount(), 1);
        assertEq(factory.implementations(0), address(implV1));
        address[] memory allImpls = factory.getImplementations();
        assertEq(allImpls.length, 1);
        assertEq(allImpls[0], address(implV1));
        address[] memory supported = factory.getSupportedImplementations();
        assertEq(supported.length, 1);
        assertEq(supported[0], address(implV1));
    }

    function testOfficialImplementationLifecycleAndVoluntaryOwnerUpgrades() public {
        // Deploy Pool 1 with v1.
        (address pool1, address beacon1) = factory.deployPropAMM(admin1, "Pool One");
        assertEq(factory.propAMMCount(), 1);
        assertTrue(factory.isDeployedPropAMM(pool1));
        assertEq(factory.beaconOf(pool1), beacon1);
        assertEq(factory.deployedImplementationOf(pool1), address(implV1));
        assertEq(factory.getCurrentImpl(pool1), address(implV1));
        assertTrue(factory.isValidPropAMM(pool1));
        assertEq(UpgradeableBeacon(beacon1).owner(), admin1);

        // Non-owner cannot add implementations.
        vm.prank(attacker);
        vm.expectRevert("factory: not owner");
        factory.addImplementation(address(implV2));

        // Owner adds v2 -> becomes latest; v1 stays supported; Pool 1 stays untouched on v1!
        vm.prank(factoryOwner);
        factory.addImplementation(address(implV2));

        assertEq(factory.getLatestImpl(), address(implV2));
        assertTrue(factory.isLatestImpl(address(implV2)));
        assertFalse(factory.isLatestImpl(address(implV1)));
        assertTrue(factory.isSupportedImpl(address(implV1)));
        assertTrue(factory.isSupportedImpl(address(implV2)));
        assertEq(factory.implementationCount(), 2);

        // Existing Pool 1 was NOT upgraded by factory and remains valid while v1 is supported.
        assertEq(UpgradeableBeacon(beacon1).implementation(), address(implV1));
        assertTrue(factory.isValidPropAMM(pool1));

        // Duplicate registration of v1 or v2 reverts.
        vm.prank(factoryOwner);
        vm.expectRevert("factory: implementation already registered");
        factory.addImplementation(address(implV1));

        // New Pool 2 deploys automatically with latest (v2).
        (address pool2, address beacon2) = factory.deployPropAMM(admin2, "Pool Two");
        assertEq(factory.propAMMCount(), 2);
        assertEq(factory.deployedImplementationOf(pool2), address(implV2));
        assertEq(factory.getCurrentImpl(pool2), address(implV2));
        assertTrue(factory.isValidPropAMM(pool2));
        assertEq(UpgradeableBeacon(beacon2).owner(), admin2);

        // Cannot deprecate latestImplementation (v2) directly.
        vm.prank(factoryOwner);
        vm.expectRevert("factory: cannot deprecate latest");
        factory.deprecateImplementation(address(implV2));

        // Deprecate v1 (one-way): v1 remains historical, no longer supported.
        vm.prank(factoryOwner);
        factory.deprecateImplementation(address(implV1));

        assertFalse(factory.isSupportedImpl(address(implV1)));
        assertTrue(factory.isDeprecatedImpl(address(implV1)));
        assertTrue(factory.isHistoricalImpl(address(implV1)));
        assertTrue(factory.isSupportedImpl(address(implV2)));

        // Implementations array preserves full history; getSupportedImplementations excludes v1.
        assertEq(factory.getImplementations().length, 2);
        address[] memory supported = factory.getSupportedImplementations();
        assertEq(supported.length, 1);
        assertEq(supported[0], address(implV2));

        // Pool 1 is still on deprecated v1 -> isValidPropAMM becomes false until admin1 upgrades!
        assertFalse(factory.isValidPropAMM(pool1));
        assertTrue(factory.isValidPropAMM(pool2));

        // Cannot re-add or switch latest back to deprecated v1 (strict one-way deprecation).
        vm.startPrank(factoryOwner);
        vm.expectRevert("factory: implementation already registered");
        factory.addImplementation(address(implV1));
        vm.expectRevert("factory: implementation not supported");
        factory.setLatestImplementation(address(implV1));
        vm.expectRevert("factory: implementation not supported");
        factory.deprecateImplementation(address(implV1));
        vm.stopPrank();

        // Admin1 upgrades Pool 1 at their leisure from deprecated v1 -> supported v2.
        // deployedImplementationOf[pool1] is still v1 (valid historical!) and currentImpl is v2 (supported!)
        // -> isValidPropAMM(pool1) returns true!
        vm.prank(admin1);
        UpgradeableBeacon(beacon1).upgradeTo(address(implV2));
        assertEq(factory.deployedImplementationOf(pool1), address(implV1));
        assertEq(factory.getCurrentImpl(pool1), address(implV2));
        assertTrue(factory.isValidPropAMM(pool1));
        assertEq(PropAMMImplMock(payable(pool1)).tag(), 2);
    }

    function testRollbackLatestBeforeDeprecatingFaultyVersion() public {
        vm.startPrank(factoryOwner);
        factory.addImplementation(address(implV2));
        factory.addImplementation(address(implV3));
        assertEq(factory.getLatestImpl(), address(implV3));

        // Roll latest back to still-supported v2, then deprecate faulty v3.
        factory.setLatestImplementation(address(implV2));
        assertEq(factory.getLatestImpl(), address(implV2));
        assertTrue(factory.isLatestImpl(address(implV2)));
        assertFalse(factory.isLatestImpl(address(implV3)));

        factory.deprecateImplementation(address(implV3));
        vm.stopPrank();

        assertTrue(factory.isDeprecatedImpl(address(implV3)));
        assertFalse(factory.isSupportedImpl(address(implV3)));

        // Subsequent deploys use v2.
        (address pool,) = factory.deployPropAMM(admin1, "Rollback Pool");
        assertEq(factory.deployedImplementationOf(pool), address(implV2));
        assertTrue(factory.isValidPropAMM(pool));
    }

    function testColdStartValidationRejectsRogueUpgradesAndNonFactoryProxies() public {
        (address pool1, address beacon1) = factory.deployPropAMM(admin1, "Pool Rogue");
        (address pool2,) = factory.deployPropAMM(admin2, "Pool Valid");

        // Admin1 upgrades beacon1 to an unofficial custom implementation -> permanently tainted!
        vm.prank(admin1);
        UpgradeableBeacon(beacon1).upgradeTo(address(rogueImpl));
        assertEq(factory.getCurrentImpl(pool1), address(rogueImpl));
        assertEq(vm.load(pool1, bytes32(uint256(127))), bytes32(uint256(uint160(address(rogueImpl)))));
        assertFalse(factory.isSupportedImpl(address(rogueImpl)));
        assertTrue(factory.hasUsedUnsupportedImpl(pool1));
        assertFalse(factory.isValidPropAMM(pool1));

        // Someone deploys a fake BeaconProxy outside the factory pointing to a valid beacon/impl -> invalid!
        bytes memory initData = abi.encodeCall(PropAMM.initialize, (attacker, address(wmon), address(auction)));
        UpgradeableBeacon externalBeacon = new UpgradeableBeacon(address(implV1), attacker);
        BeaconProxy fakeProxy = new BeaconProxy(address(externalBeacon), initData);
        assertFalse(factory.isDeployedPropAMM(address(fakeProxy)));
        assertEq(factory.getCurrentImpl(address(fakeProxy)), address(0));
        assertFalse(factory.isValidPropAMM(address(fakeProxy)));
        assertFalse(factory.isValidPropAMM(address(0)));

        // Batch cold-start validation checks an entire offchain list in one eth_call!
        address[] memory universe = new address[](3);
        universe[0] = pool1;
        universe[1] = pool2;
        universe[2] = address(fakeProxy);
        bool[] memory valid = factory.isValidPropAMMs(universe);
        assertFalse(valid[0]);
        assertTrue(valid[1]);
        assertFalse(valid[2]);

        // Even if admin1 upgrades pool1 BACK to official v1 OR forward to newly added official v2,
        // `hasUsedUnsupportedImpl[pool1]` stays permanently true and `isValidPropAMM(pool1)` stays FALSE forever!
        vm.prank(admin1);
        UpgradeableBeacon(beacon1).upgradeTo(address(implV1));
        assertEq(factory.getCurrentImpl(pool1), address(implV1));
        assertEq(vm.load(pool1, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV1)))));
        assertTrue(factory.hasUsedUnsupportedImpl(pool1));
        assertFalse(factory.isValidPropAMM(pool1));

        vm.prank(factoryOwner);
        factory.addImplementation(address(implV2));
        vm.prank(admin1);
        UpgradeableBeacon(beacon1).upgradeTo(address(implV2));
        assertEq(factory.getCurrentImpl(pool1), address(implV2));
        assertEq(vm.load(pool1, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV2)))));
        assertTrue(factory.isSupportedImpl(address(implV2)));
        assertTrue(factory.hasUsedUnsupportedImpl(pool1));
        assertFalse(factory.isValidPropAMM(pool1));
    }

    function testPageZeroSlot127AndDowngradeOrDeprecatedOrTamperPermanentTaint() public {
        // Register v2 and v3 (v1=1, v2=2, v3=3 — all Supported initially).
        vm.startPrank(factoryOwner);
        factory.addImplementation(address(implV2));
        factory.addImplementation(address(implV3));
        vm.stopPrank();
        assertEq(factory.implementationVersion(address(implV1)), 1);
        assertEq(factory.implementationVersion(address(implV2)), 2);
        assertEq(factory.implementationVersion(address(implV3)), 3);

        // 1. Deploy pool on v2 (after setting latest=v2 temporarily) and check Page 0 slot 127 directly!
        vm.prank(factoryOwner);
        factory.setLatestImplementation(address(implV2));
        (address poolDowngrade, address beaconDowngrade) = factory.deployPropAMM(admin1, "Pool Downgrade");
        assertEq(vm.load(poolDowngrade, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV2)))));
        assertEq(factory.highestOfficialVersionOf(poolDowngrade), 2);
        assertFalse(factory.hasUsedUnsupportedImpl(poolDowngrade));
        assertTrue(factory.isValidPropAMM(poolDowngrade));

        // 2. Downgrading v2 -> v1 (even though v1 is STILL Supported!) MUST permanently flag the pool!
        vm.prank(admin1);
        PropAMMBeacon(beaconDowngrade).upgradeTo(address(implV1));
        assertEq(vm.load(poolDowngrade, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV1)))));
        assertTrue(factory.isSupportedImpl(address(implV1)));
        assertTrue(factory.hasUsedUnsupportedImpl(poolDowngrade));
        assertFalse(factory.isValidPropAMM(poolDowngrade));

        // Upgrading forward later (v1 -> v3, Supported) MUST STILL return isValidPropAMM == false forever!
        vm.prank(admin1);
        PropAMMBeacon(beaconDowngrade).upgradeTo(address(implV3));
        assertEq(vm.load(poolDowngrade, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV3)))));
        assertTrue(factory.hasUsedUnsupportedImpl(poolDowngrade));
        assertFalse(factory.isValidPropAMM(poolDowngrade));

        // 3. Deploy a clean pool on v1, deprecate v2 (latest=v3), then upgrade pool v1 -> deprecated v2 -> permanent taint!
        vm.startPrank(factoryOwner);
        factory.setLatestImplementation(address(implV1));
        vm.stopPrank();
        (address poolDepUpgrade, address beaconDepUpgrade) = factory.deployPropAMM(admin1, "Pool Dep Upgrade");
        (address poolCleanForward, address beaconCleanForward) = factory.deployPropAMM(admin2, "Pool Clean Forward");

        vm.startPrank(factoryOwner);
        factory.setLatestImplementation(address(implV3));
        factory.deprecateImplementation(address(implV1));
        factory.deprecateImplementation(address(implV2));
        vm.stopPrank();

        // Both v1 pools are temporarily invalid while sitting on deprecated v1, NOT tainted!
        assertFalse(factory.hasUsedUnsupportedImpl(poolDepUpgrade));
        assertFalse(factory.hasUsedUnsupportedImpl(poolCleanForward));
        assertFalse(factory.isValidPropAMM(poolDepUpgrade));
        assertFalse(factory.isValidPropAMM(poolCleanForward));

        // Upgrading v1 -> deprecated v2 permanently taints poolDepUpgrade (even if later upgraded to v3)!
        vm.prank(admin1);
        PropAMMBeacon(beaconDepUpgrade).upgradeTo(address(implV2));
        assertTrue(factory.hasUsedUnsupportedImpl(poolDepUpgrade));
        assertFalse(factory.isValidPropAMM(poolDepUpgrade));
        vm.prank(admin1);
        PropAMMBeacon(beaconDepUpgrade).upgradeTo(address(implV3));
        assertTrue(factory.hasUsedUnsupportedImpl(poolDepUpgrade));
        assertFalse(factory.isValidPropAMM(poolDepUpgrade));

        // Upgrading cleanly from deprecated v1 -> supported v3 restores validity (never used unsupported/older)!
        vm.prank(admin2);
        PropAMMBeacon(beaconCleanForward).upgradeTo(address(implV3));
        assertFalse(factory.hasUsedUnsupportedImpl(poolCleanForward));
        assertTrue(factory.isValidPropAMM(poolCleanForward));
        assertEq(vm.load(poolCleanForward, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV3)))));

        // 4. Direct proxy syncImplementation spoof by admin or attacker cannot overwrite slot 127!
        bytes memory syncCall = abi.encodeWithSignature("syncImplementation(address)", address(rogueImpl));
        vm.prank(admin2);
        (bool okAdmin,) = poolCleanForward.call(syncCall);
        assertFalse(okAdmin, "admin cannot call syncImplementation directly on proxy");
        vm.prank(attacker);
        (bool okAttacker,) = poolCleanForward.call(syncCall);
        assertFalse(okAttacker, "attacker cannot call syncImplementation directly on proxy");
        assertEq(vm.load(poolCleanForward, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV3)))));

        // 5. Attacker cannot spoof factory.onPropAMMUpgrade to poison a healthy pool!
        vm.prank(attacker);
        vm.expectRevert("factory: unauthorized beacon");
        factory.onPropAMMUpgrade(poolCleanForward, address(implV3), address(rogueImpl));
        assertFalse(factory.hasUsedUnsupportedImpl(poolCleanForward));
        assertTrue(factory.isValidPropAMM(poolCleanForward));

        // 6. Even if a pool upgrades to a malicious impl that directly writes `sstore(127, implV3)`
        //    to try to sneak back onto official code, the factory ALREADY flagged it permanently!
        (address poolTamper, address beaconTamper) = factory.deployPropAMM(admin1, "Pool Tamper");
        Slot127TamperImpl tamper = new Slot127TamperImpl();
        vm.prank(admin1);
        PropAMMBeacon(beaconTamper).upgradeTo(address(tamper));
        assertTrue(factory.hasUsedUnsupportedImpl(poolTamper));
        assertFalse(factory.isValidPropAMM(poolTamper));

        // Malicious impl overwrites slot 127 back to official implV3 directly!
        Slot127TamperImpl(poolTamper).tamperSlot127(address(implV3));
        assertEq(vm.load(poolTamper, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV3)))));
        assertTrue(factory.hasUsedUnsupportedImpl(poolTamper));
        assertFalse(factory.isValidPropAMM(poolTamper), "direct slot 127 tamper must never restore validity");
    }

    function testUUPSFactoryUpgradeAndTwoStepOwnershipPreserveAllRegistryState() public {
        (address pool1, address beacon1) = factory.deployPropAMM(admin1, "Pool UUPS 1");
        vm.prank(factoryOwner);
        factory.addImplementation(address(implV2));
        (address pool2,) = factory.deployPropAMM(admin2, "Pool UUPS 2");

        // Unauthorized caller cannot upgrade factory.
        PropAMMFactoryV2Mock factoryV2Impl = new PropAMMFactoryV2Mock();
        vm.prank(attacker);
        vm.expectRevert("factory: not owner");
        factory.upgradeToAndCall(address(factoryV2Impl), "");

        // 2-step ownership transfer to newFactoryOwner.
        vm.prank(factoryOwner);
        factory.transferOwnership(newFactoryOwner);
        assertEq(factory.owner(), factoryOwner);
        assertEq(factory.pendingOwner(), newFactoryOwner);

        vm.prank(attacker);
        vm.expectRevert("factory: not pending owner");
        factory.acceptOwnership();

        vm.prank(newFactoryOwner);
        factory.acceptOwnership();
        assertEq(factory.owner(), newFactoryOwner);
        assertEq(factory.pendingOwner(), address(0));

        // Previous owner can no longer upgrade or manage implementations.
        vm.prank(factoryOwner);
        vm.expectRevert("factory: not owner");
        factory.upgradeToAndCall(address(factoryV2Impl), "");

        // New owner upgrades the factory proxy via UUPS.
        vm.prank(newFactoryOwner);
        factory.upgradeToAndCall(address(factoryV2Impl), "");

        PropAMMFactoryV2Mock upgraded = PropAMMFactoryV2Mock(address(factory));
        assertEq(upgraded.factoryVersion(), 2);

        // All registry state & PropAMM mappings are intact across the UUPS upgrade!
        assertEq(upgraded.owner(), newFactoryOwner);
        assertEq(upgraded.getLatestImpl(), address(implV2));
        assertEq(upgraded.implementationCount(), 2);
        assertTrue(upgraded.isSupportedImpl(address(implV1)));
        assertTrue(upgraded.isSupportedImpl(address(implV2)));
        assertEq(upgraded.propAMMCount(), 2);
        assertEq(upgraded.beaconOf(pool1), beacon1);
        assertEq(upgraded.deployedImplementationOf(pool1), address(implV1));
        assertEq(upgraded.deployedImplementationOf(pool2), address(implV2));
        assertTrue(upgraded.isValidPropAMM(pool1));
        assertTrue(upgraded.isValidPropAMM(pool2));
    }

    function testEmergencyUpgradeWithoutFactoryPreservesAdminSovereigntyAndTaintsForever() public {
        vm.startPrank(factoryOwner);
        factory.addImplementation(address(implV2));
        factory.addImplementation(address(implV3));
        factory.setLatestImplementation(address(implV1));
        vm.stopPrank();

        (address pool, address beacon) = factory.deployPropAMM(admin1, "Pool Emergency");
        assertEq(vm.load(pool, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV1)))));
        assertTrue(factory.isValidPropAMM(pool));

        // Simulate a broken or hostile factory upgrade where `onPropAMMUpgrade` reverts.
        BrokenHookFactoryMock brokenImpl = new BrokenHookFactoryMock();
        vm.prank(factoryOwner);
        factory.upgradeToAndCall(address(brokenImpl), "");

        // Standard `upgradeTo` reverts cleanly without accidentally tainting the beacon.
        vm.prank(admin1);
        vm.expectRevert("factory: hook broken");
        PropAMMBeacon(beacon).upgradeTo(address(implV2));
        assertFalse(PropAMMBeacon(beacon).hasUsedUnsupportedImpl());
        assertEq(vm.load(pool, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV1)))));

        // Non-owner cannot use the emergency escape hatch.
        vm.prank(attacker);
        vm.expectRevert();
        PropAMMBeacon(beacon).emergencyUpgradeWithoutFactory(address(implV2));

        // Pool admin CAN always upgrade independently via `emergencyUpgradeWithoutFactory`,
        // updating both beacon and proxy Page 0 slot 127 while permanently flagging the beacon.
        vm.expectEmit(true, true, true, true, beacon);
        emit PropAMMBeacon.EmergencyUpgradeWithoutFactory(pool, address(implV1), address(implV2));
        vm.prank(admin1);
        PropAMMBeacon(beacon).emergencyUpgradeWithoutFactory(address(implV2));

        assertEq(PropAMMBeacon(beacon).implementation(), address(implV2));
        assertEq(vm.load(pool, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV2)))));
        assertTrue(PropAMMBeacon(beacon).hasUsedUnsupportedImpl());

        // Restore the normal factory implementation.
        vm.prank(factoryOwner);
        factory.upgradeToAndCall(address(factoryImpl), "");

        // Factory permanently observes the beacon's taint and rejects canonical validity.
        assertTrue(factory.hasUsedUnsupportedImpl(pool));
        assertFalse(factory.isValidPropAMM(pool));

        // Even a subsequent valid forward `upgradeTo(implV3)` can never clear the taint.
        vm.prank(admin1);
        PropAMMBeacon(beacon).upgradeTo(address(implV3));
        assertEq(vm.load(pool, bytes32(uint256(127))), bytes32(uint256(uint160(address(implV3)))));
        assertTrue(PropAMMBeacon(beacon).hasUsedUnsupportedImpl());
        assertTrue(factory.hasUsedUnsupportedImpl(pool));
        assertFalse(factory.isValidPropAMM(pool));
    }

    function testUpgradeEventsReportActualPreviousVersionAndTrackDeprecatedOfficialMax() public {
        vm.startPrank(factoryOwner);
        factory.addImplementation(address(implV2));
        factory.addImplementation(address(implV3));
        vm.stopPrank();

        // Pool starts on v3.
        (address poolA, address beaconA) = factory.deployPropAMM(admin1, "Pool A");
        assertEq(factory.highestOfficialVersionOf(poolA), 3);

        // Downgrade v3 -> v1 emits previousVersion=3, newVersion=1, isOlder=true.
        vm.expectEmit(true, true, true, true, address(factory));
        emit PropAMMFactory.PropAMMUnsupportedUpgrade(poolA, address(implV3), address(implV1), 3, 1, false, true);
        vm.prank(admin1);
        PropAMMBeacon(beaconA).upgradeTo(address(implV1));
        assertEq(factory.highestOfficialVersionOf(poolA), 3);
        assertTrue(factory.hasUsedUnsupportedImpl(poolA));

        // Subsequent upgrade v1 -> v3 MUST report actual previousVersion=1 (not maxVer=3) and stay tainted.
        vm.expectEmit(true, true, true, true, address(factory));
        emit PropAMMFactory.PropAMMUpgraded(poolA, address(implV1), address(implV3), 1, 3);
        vm.prank(admin1);
        PropAMMBeacon(beaconA).upgradeTo(address(implV3));
        assertEq(factory.highestOfficialVersionOf(poolA), 3);
        assertTrue(factory.hasUsedUnsupportedImpl(poolA));
        assertFalse(factory.isValidPropAMM(poolA));

        // Separately, upgrading v1 -> deprecated official v3 must update highestOfficialVersionOf to 3
        // while permanently flagging hasUsedUnsupportedImpl.
        vm.prank(factoryOwner);
        factory.setLatestImplementation(address(implV1));
        (address poolB, address beaconB) = factory.deployPropAMM(admin2, "Pool B");

        vm.startPrank(factoryOwner);
        factory.setLatestImplementation(address(implV2));
        factory.deprecateImplementation(address(implV3));
        vm.stopPrank();

        vm.expectEmit(true, true, true, true, address(factory));
        emit PropAMMFactory.PropAMMUnsupportedUpgrade(poolB, address(implV1), address(implV3), 1, 3, true, false);
        vm.prank(admin2);
        PropAMMBeacon(beaconB).upgradeTo(address(implV3));
        assertEq(factory.highestOfficialVersionOf(poolB), 3);
        assertTrue(factory.hasUsedUnsupportedImpl(poolB));
        assertFalse(factory.isValidPropAMM(poolB));
    }

    function testPropAMMBytecodeNameRoundTripStorageFreeAndSurvivesUpgrades() public {
        vm.startPrank(factoryOwner);
        factory.addImplementation(address(implV2));
        factory.addImplementation(address(implV3));
        factory.setLatestImplementation(address(implV1));
        vm.stopPrank();

        // 1. Validation: empty, >128-byte, invalid UTF-8, and control-character names MUST revert.
        vm.expectRevert("proxy: empty name");
        factory.deployPropAMM(admin1, "");

        bytes memory tooLong = new bytes(129);
        for (uint256 i; i < 129; ++i) {
            tooLong[i] = bytes1(uint8(0x61 + (i % 26)));
        }
        vm.expectRevert("proxy: name too long");
        factory.deployPropAMM(admin1, string(tooLong));

        bytes[10] memory badNames = [
            bytes(hex"ff"), // invalid leading byte
            hex"c0af", // overlong 2-byte ASCII '/'
            hex"eda080", // UTF-16 high surrogate U+D800
            hex"e280", // truncated 3-byte sequence
            hex"f4908080", // above U+10FFFF
            hex"80", // lone continuation byte
            hex"410a42", // embedded newline '\n'
            hex"411b5b33316d", // ANSI ESC control byte
            hex"410042", // embedded NUL byte
            hex"c29b" // C1 control character (CSI U+009B)
        ];
        for (uint256 i; i < badNames.length; ++i) {
            vm.expectRevert("proxy: invalid name");
            factory.deployPropAMM(admin1, string(badNames[i]));
        }

        // 2. Boundary lengths: 1 byte, normal ASCII, exact 32 bytes, multi-byte UTF-8 (2/3/4 B), exact 128 bytes.
        bytes memory max128 = new bytes(128);
        for (uint256 i; i < 128; ++i) {
            max128[i] = bytes1(uint8(0x41 + (i % 26)));
        }
        string[5] memory names = [
            "X",
            "Alpha Monad PropAMM",
            "0123456789abcdef0123456789abcdef",
            unicode"Café PropAMM — 東京 #01 🚀",
            string(max128)
        ];

        address firstPool;
        address firstBeacon;

        for (uint256 i; i < names.length; ++i) {
            (address pool, address beacon) = factory.deployPropAMM(admin1, names[i]);
            if (i == 0) {
                firstPool = pool;
                firstBeacon = beacon;
            }
            _assertBytecodeName(pool, beacon, names[i]);
        }

        // 3. Name survives upgrades across implementations (standard upgradeTo + emergency escape hatch).
        (address poolUp, address beaconUp) = factory.deployPropAMMWithConfig(
            admin2, "Upgrade-Persistent Pool", address(wmon), address(auction), keccak256("named-salt")
        );
        assertEq(PropAMM(payable(poolUp)).name(), "Upgrade-Persistent Pool");
        vm.prank(admin2);
        PropAMMBeacon(beaconUp).upgradeTo(address(implV2));
        assertEq(PropAMM(payable(poolUp)).name(), "Upgrade-Persistent Pool");
        assertEq(factory.propAMMName(poolUp), "Upgrade-Persistent Pool");

        vm.prank(admin2);
        PropAMMBeacon(beaconUp).emergencyUpgradeWithoutFactory(address(implV3));
        assertEq(PropAMM(payable(poolUp)).name(), "Upgrade-Persistent Pool");
        assertEq(factory.propAMMName(poolUp), "Upgrade-Persistent Pool");

        // 4. Direct call on implementation or non-factory BeaconProxy (no bytecode footer) returns "".
        assertEq(implV1.name(), "");
        assertEq(factory.propAMMName(address(implV1)), "");
        bytes memory initData = abi.encodeCall(PropAMM.initialize, (attacker, address(wmon), address(auction)));
        UpgradeableBeacon extBeacon = new UpgradeableBeacon(address(implV1), attacker);
        BeaconProxy legacyProxy = new BeaconProxy(address(extBeacon), initData);
        assertEq(PropAMM(payable(address(legacyProxy))).name(), "");
        assertEq(factory.propAMMName(address(legacyProxy)), "");

        // 5. Beacon syncImplementation still works when beacon is read from the runtime bytecode tail.
        vm.prank(admin1);
        PropAMMBeacon(firstBeacon).upgradeTo(address(implV2));
        assertEq(PropAMMImplMock(payable(firstPool)).tag(), 2);
        assertEq(PropAMM(payable(firstPool)).name(), "X");
    }

    function _assertBytecodeName(address pool, address beacon, string memory expectedName) internal {
        assertEq(PropAMM(payable(pool)).name(), expectedName, "PropAMM.name() must match deployed name");
        assertEq(factory.propAMMName(pool), expectedName, "factory.propAMMName() must match deployed name");

        // Confirm the exact UTF-8 bytes + [uint16 len][MAGIC][beacon] footer sit directly in runtime bytecode.
        bytes memory code = pool.code;
        uint256 nameLen = bytes(expectedName).length;
        assertGe(code.length, 26 + nameLen);

        bytes20 tailBeacon;
        bytes4 tailMagic;
        uint16 tailLen;
        assembly {
            let tailStart := add(add(code, 32), mload(code))
            tailBeacon := mload(sub(tailStart, 20))
            tailMagic := mload(sub(tailStart, 24))
            tailLen := shr(240, mload(sub(tailStart, 26)))
        }
        assertEq(address(tailBeacon), beacon, "last 20 bytes of proxy runtime bytecode must be beacon");
        assertEq(tailMagic, bytes4(keccak256("PROP_AMM_NAME_V1")), "magic footer must match PROP_AMM_NAME_V1");
        assertEq(uint256(tailLen), nameLen, "encoded footer length must match name byte length");

        // Zero storage reads or writes on the proxy when reading name from bytecode!
        vm.record();
        string memory readViaFactory = factory.propAMMName(pool);
        (bytes32[] memory reads, bytes32[] memory writes) = vm.accesses(pool);
        assertEq(readViaFactory, expectedName);
        assertEq(reads.length, 0, "reading bytecode name must perform zero SLOADs on proxy");
        assertEq(writes.length, 0, "reading bytecode name must perform zero SSTOREs on proxy");
    }
}
