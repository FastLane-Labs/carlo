// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Script, console} from "forge-std/Script.sol";
import {PropAMMFactory} from "../src/PropAMMFactory.sol";
import {PropAMMMooseTaker} from "../src/PropAMMMooseTaker.sol";

/// @notice Deploys a new self-owned PropAMM (dedicated PropAMMBeacon + Page-0 PropAMMProxy)
///         from the singleton PropAMMFactory, and optionally deploys a dedicated
///         `PropAMMMooseTaker` bound to that proxy in the same broadcast.
/// @dev Env vars:
///      - FACTORY_ADDRESS    (required)
///      - PROP_AMM_NAME      (required — immutable UTF-8 name, 1..=128 bytes, embedded in proxy bytecode)
///      - PROP_AMM_ADMIN     (optional, defaults to msg.sender — owns PropAMM, Beacon, and MooseTaker)
///      - DEPLOY_MOOSE_TAKER (optional bool, default false)
///      - MOOSE_AGGREGATOR   (optional, defaults to Monad mainnet 0xD1B844a2443704BCB2f737A7434513437438B65e)
contract DeployPropAMMScript is Script {
    address internal constant MONAD_MOOSE_AGGREGATOR = 0xD1B844a2443704BCB2f737A7434513437438B65e;

    function run() external {
        address factoryAddr = vm.envAddress("FACTORY_ADDRESS");
        string memory poolName = vm.envString("PROP_AMM_NAME");
        address admin = vm.envOr("PROP_AMM_ADMIN", msg.sender);
        bool deployMooseTaker = vm.envOr("DEPLOY_MOOSE_TAKER", false);
        address moose = vm.envOr("MOOSE_AGGREGATOR", MONAD_MOOSE_AGGREGATOR);

        vm.startBroadcast();
        (address propAMM, address beacon) = PropAMMFactory(factoryAddr).deployPropAMM(admin, poolName);
        address mooseTaker;
        if (deployMooseTaker) {
            mooseTaker = address(new PropAMMMooseTaker(propAMM, moose, admin));
        }
        vm.stopBroadcast();

        console.log("Deployed PropAMM (PropAMMProxy):", propAMM);
        console.log("PropAMM Name (in bytecode):     ", poolName);
        console.log("Dedicated PropAMMBeacon:        ", beacon);
        console.log("Admin (AMM + Beacon owner):    ", admin);
        if (mooseTaker != address(0)) {
            console.log("Deployed PropAMMMooseTaker:    ", mooseTaker);
            console.log("MooseAggregator:               ", moose);
        }
    }
}
