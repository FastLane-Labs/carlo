// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {Script, console} from "forge-std/Script.sol";
import {PropAMM} from "../src/PropAMM.sol";
import {PropAMMFactory} from "../src/PropAMMFactory.sol";

/// @notice Deploys the canonical PropAMM implementation and singleton PropAMMFactory on Monad.
/// @dev Env vars:
///      - FACTORY_OWNER (optional, defaults to msg.sender)
///      - WMON_ADDRESS (optional, defaults to Monad mainnet WMON)
///      - FASTLANE_AUCTION_ADDRESS (optional, defaults to Monad mainnet FastLane AuctionHandler)
contract DeployFactoryScript is Script {
    address internal constant MONAD_WMON = 0x3bd359C1119dA7Da1D913D1C4D2B7c461115433A;
    address internal constant MONAD_FASTLANE_AUCTION = 0xD32EdF6642D917DbBE7B8BF8e5d6F5df6a9FFF58;

    function run() external {
        address wmon = vm.envOr("WMON_ADDRESS", MONAD_WMON);
        address fastlane = vm.envOr("FASTLANE_AUCTION_ADDRESS", MONAD_FASTLANE_AUCTION);
        address owner = vm.envOr("FACTORY_OWNER", msg.sender);

        vm.startBroadcast();
        PropAMM implementation = new PropAMM();
        PropAMMFactory factory = new PropAMMFactory(address(implementation), wmon, fastlane, owner);
        vm.stopBroadcast();

        console.log("PropAMM implementation:", address(implementation));
        console.log("PropAMMFactory:        ", address(factory));
        console.log("Default WMON:          ", wmon);
        console.log("Default FastLane:      ", fastlane);
        console.log("Factory owner:         ", owner);
    }
}
