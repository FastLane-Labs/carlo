// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {Script, console} from "forge-std/Script.sol";
import {PropAMMFactory} from "../src/PropAMMFactory.sol";

/// @notice Deploys a new self-owned PropAMM (dedicated UpgradeableBeacon + BeaconProxy)
///         from the singleton PropAMMFactory.
/// @dev Env vars:
///      - FACTORY_ADDRESS (required)
///      - PROP_AMM_ADMIN  (optional, defaults to msg.sender — owns both the PropAMM and its beacon)
contract DeployPropAMMScript is Script {
    function run() external {
        address factoryAddr = vm.envAddress("FACTORY_ADDRESS");
        address admin = vm.envOr("PROP_AMM_ADMIN", msg.sender);

        vm.startBroadcast();
        (address propAMM, address beacon) = PropAMMFactory(factoryAddr).deployPropAMM(admin);
        vm.stopBroadcast();

        console.log("Deployed PropAMM (BeaconProxy):", propAMM);
        console.log("Dedicated UpgradeableBeacon:   ", beacon);
        console.log("Admin (AMM + Beacon owner):    ", admin);
    }
}
