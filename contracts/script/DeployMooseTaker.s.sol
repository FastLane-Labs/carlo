// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Script, console2} from "forge-std/Script.sol";
import {PropAMMMooseTaker} from "../src/PropAMMMooseTaker.sol";

/// @notice Deploys an optional user-owned `PropAMMMooseTaker` bound to a single `PropAMM`
///         proxy and the verified `MooseAggregator` proxy on Monad mainnet.
///
/// Environment variables:
///   PROP_AMM_ADDRESS        - Your deployed PropAMM BeaconProxy address (required)
///   PROP_AMM_ADMIN          - Your cold admin address owning PropAMMMooseTaker (required)
///   MOOSE_AGGREGATOR        - Optional override (defaults to Monad mainnet 0xd1b844a2443704bcb2f737a7434513437438b65e)
///
/// After deployment, enable it from your PropAMM admin key:
///   PropAMM(PROP_AMM_ADDRESS).setTakerContract(address(mooseTaker))
contract DeployMooseTaker is Script {
    address internal constant MONAD_MOOSE_AGGREGATOR = 0xD1B844a2443704BCB2f737A7434513437438B65e;

    function run() external returns (PropAMMMooseTaker taker) {
        address propAmm = vm.envAddress("PROP_AMM_ADDRESS");
        address admin = vm.envAddress("PROP_AMM_ADMIN");
        address moose = vm.envOr("MOOSE_AGGREGATOR", MONAD_MOOSE_AGGREGATOR);

        vm.startBroadcast();
        taker = new PropAMMMooseTaker(propAmm, moose, admin);
        vm.stopBroadcast();

        console2.log("PropAMMMooseTaker:", address(taker));
        console2.log("Bound PropAMM:    ", propAmm);
        console2.log("MooseAggregator:  ", moose);
        console2.log("Admin:            ", admin);
    }
}
