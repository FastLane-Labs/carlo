// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Test, Vm} from "forge-std/Test.sol";
import {ERC1967Proxy} from "@openzeppelin/contracts/proxy/ERC1967/ERC1967Proxy.sol";
import {UpgradeableBeacon} from "@openzeppelin/contracts/proxy/beacon/UpgradeableBeacon.sol";
import {PropAMM} from "../src/PropAMM.sol";
import {PropAMMFactory} from "../src/PropAMMFactory.sol";
import {IPropAMMRegistry} from "../src/interfaces/IPropAMMRegistry.sol";
import {IERC_LiquidityInterface} from "../src/interfaces/IERC7815.sol";
import {PropAMMStorage as S} from "../src/libraries/PropAMMStorage.sol";
import {PropAMMPoolData as P} from "../src/libraries/PropAMMPoolData.sol";
import {PropAMMInventory as I} from "../src/libraries/PropAMMInventory.sol";
import {PropAMMRoutingMath as M} from "../src/libraries/PropAMMRoutingMath.sol";
import {PropAMMQuoteCache} from "../src/libraries/PropAMMQuoteCache.sol";
import {
    MockERC20,
    MockWMON,
    MockXStock,
    MockFeeFundHolder,
    MockFastLaneAuction,
    MockUserTaker,
    MockNeverlandAToken,
    MockNeverlandPool,
    MockEulerEVC,
    MockEulerVault
} from "./Mocks.sol";

contract PropAMMV2Mock is PropAMM {
    function versionTag() external pure returns (uint256) {
        return 2;
    }
}

contract WarmAuctionSwapHelper {
    function warmAndSwap(
        PropAMM amm,
        address auction,
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        address recipient
    ) external returns (uint256) {
        // Warm FastLane auction address inside the same transaction so test passes under --isolate.
        require(auction.code.length > 0, "no auction code");
        MockERC20(tokenIn).transferFrom(msg.sender, address(this), amountIn);
        MockERC20(tokenIn).approve(address(amm), amountIn);
        return amm.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, recipient, block.number);
    }
}

contract MultiSwapXStockHelper {
    function runMultiSwapAndQuoteTx(PropAMM amm, address usdc, address spyx) external returns (uint256 outTotal) {
        MockERC20(usdc).approve(address(amm), type(uint256).max);
        MockXStock(spyx).approve(address(amm), type(uint256).max);

        // Preheat, quote cached, execute 3 maker swaps + 1 ERC-7815 swap + view takerPricingContext
        // all within a single transaction to verify `getCurrentMultiplier()` is called only once!
        amm.preheatMakerQuote(usdc, spyx);
        amm.makerQuoteExactInputCached(usdc, spyx, 500e6);
        uint256 bought1 = amm.makerSwapExactInput(usdc, spyx, 500e6, 1, address(this), block.number);
        uint256 sold1 = amm.makerSwapExactInput(spyx, usdc, bought1 / 2, 1, address(this), block.number);
        uint256 bought2 = amm.makerSwapExactInput(usdc, spyx, 250e6, 1, address(this), block.number);
        IERC_LiquidityInterface.Trade memory t = amm.swap(
            amm.PROP_AMM_POOL_ID(), spyx, usdc, IERC_LiquidityInterface.OrderSide.Sell, bought2 / 2
        );
        amm.takerPricingContext(usdc, spyx);
        return bought1 + sold1 + bought2 + t.calculatedAmount;
    }

    function swapPushPricesAndSwap(PropAMM amm, address usdc, address spyx, bytes calldata packedPrices) external {
        MockERC20(usdc).approve(address(amm), type(uint256).max);
        MockXStock(spyx).approve(address(amm), type(uint256).max);
        uint256 bought = amm.makerSwapExactInput(usdc, spyx, 500e6, 1, address(this), block.number);
        amm.pushPrices(packedPrices);
        amm.makerSwapExactInput(spyx, usdc, bought / 2, 1, address(this), block.number);
    }
}

contract PropAMMTest is Test {
    address internal factoryOwner = makeAddr("factoryOwner");
    address internal admin = makeAddr("admin");
    address internal updater1 = makeAddr("updater1");
    address internal updater2 = makeAddr("updater2");
    address internal trader = makeAddr("trader");
    address internal attacker = makeAddr("attacker");

    PropAMM internal impl;
    PropAMMFactory internal factory;
    PropAMM internal amm;
    UpgradeableBeacon internal beacon;

    MockWMON internal wmon;
    MockERC20 internal usdc;
    MockERC20 internal weth;
    MockXStock internal spyx;
    MockFastLaneAuction internal auction;

    uint16 internal priceSeq;
    uint32 internal riskSeq;
    uint32 internal wrapperSeq;

    function setUp() public {
        vm.roll(1000);
        vm.fee(50 gwei);
        vm.txGasPrice(50 gwei);

        wmon = new MockWMON();
        usdc = new MockERC20("USD Coin", "USDC", 6);
        weth = new MockERC20("Wrapped Ether", "WETH", 18);
        spyx = new MockXStock("SPYx", "SPYx", 1.05e18);
        auction = new MockFastLaneAuction();

        impl = new PropAMM();
        PropAMMFactory factoryImpl = new PropAMMFactory();
        ERC1967Proxy factoryProxy = new ERC1967Proxy(
            address(factoryImpl),
            abi.encodeCall(PropAMMFactory.initialize, (address(impl), address(wmon), address(auction), factoryOwner))
        );
        factory = PropAMMFactory(address(factoryProxy));

        (address proxyAddr, address beaconAddr) = factory.deployPropAMM(admin, "Test PropAMM");
        amm = PropAMM(payable(proxyAddr));
        beacon = UpgradeableBeacon(beaconAddr);

        vm.prank(admin);
        amm.setUpdater(updater1, true);
    }

    // -------------------------------------------------------------------------
    // Helpers for Wire v9 Payloads
    // -------------------------------------------------------------------------

    function _packPricesWithExpiry(
        uint16 seq,
        bool enabled,
        uint64 sides,
        uint32 validUntilBlock,
        uint64[] memory prices
    ) internal view returns (bytes memory) {
        uint8 count = uint8(prices.length);
        uint32 gen = amm.registryGeneration();
        uint256 header = uint256(seq)
            | (enabled ? (uint256(1) << 16) : 0)
            | (uint256(sides) << 17)
            | (uint256(count) << 81)
            | (uint256(S.WIRE_VERSION) << 89)
            | (uint256(gen) << 97)
            | (uint256(validUntilBlock) << 129);

        uint256 priceWords = (uint256(count) + 3) / 4;
        uint256[] memory words = new uint256[](1 + priceWords);
        words[0] = header;
        for (uint256 i; i < count; ++i) {
            words[1 + i / 4] |= uint256(prices[i]) << ((i % 4) * 64);
        }
        return _wordsToBytes(words);
    }

    function _packPrices(uint16 seq, bool enabled, uint64 sides, uint64[] memory prices)
        internal
        view
        returns (bytes memory)
    {
        return _packPricesWithExpiry(seq, enabled, sides, uint32(block.number + 5), prices);
    }

    struct RiskPackInput {
        uint32 lambda;
        uint8 maxAge;
        uint16 widenPerBlock;
        int64[] offsets;
        uint16[] catSpreads;
        uint8[] anchors;
        int16[] covTriangle;
        uint16[] bidSpreads;
        uint16[] askSpreads;
        uint16[] volumeRates;
        uint16[] pairSpreads;
    }

    function _packRiskWithSeq(RiskPackInput memory r, uint32 seq) internal view returns (bytes memory) {
        uint8 tokens = uint8(r.bidSpreads.length);
        uint8 cats = uint8(r.anchors.length);
        uint256 covWords = (r.covTriangle.length + S.COVARIANCE_PER_WORD - 1) / S.COVARIANCE_PER_WORD;
        uint256 pairWords = (r.pairSpreads.length + S.PAIR_SPREAD_PER_WORD - 1) / S.PAIR_SPREAD_PER_WORD;
        uint256 totalWords = 1 + (uint256(cats) + 2) / 3 + covWords + (uint256(tokens) + 4) / 5 + pairWords;
        uint256[] memory words = new uint256[](totalWords);

        words[0] = uint256(S.WIRE_VERSION)
            | (uint256(tokens) << 8)
            | (uint256(cats) << 16)
            | (uint256(r.lambda) << 24)
            | (uint256(r.maxAge) << 56)
            | (uint256(r.widenPerBlock) << 64)
            | (uint256(amm.makerLendingSequence()) << 112)
            | (uint256(amm.registryGeneration()) << 144)
            | (uint256(seq) << 176);

        uint256 cursor = 1;
        for (uint256 c; c < cats; ++c) {
            uint256 f =
                uint256(uint64(r.offsets[c])) | (uint256(r.catSpreads[c]) << 64) | (uint256(r.anchors[c]) << 80);
            words[cursor + c / 3] |= f << ((c % 3) * 85);
        }
        cursor += (uint256(cats) + 2) / 3;

        for (uint256 k; k < r.covTriangle.length; ++k) {
            words[cursor + k / S.COVARIANCE_PER_WORD] |=
                uint256(uint16(r.covTriangle[k])) << ((k % S.COVARIANCE_PER_WORD) * 16);
        }
        cursor += covWords;

        for (uint256 i; i < tokens; ++i) {
            uint48 policy =
                uint48(r.bidSpreads[i]) | (uint48(r.askSpreads[i]) << 16) | (uint48(r.volumeRates[i]) << 32);
            words[cursor + i / 5] |= uint256(policy) << ((i % 5) * 48);
        }
        cursor += (uint256(tokens) + 4) / 5;

        for (uint256 k; k < r.pairSpreads.length; ++k) {
            words[cursor + k / S.PAIR_SPREAD_PER_WORD] |=
                uint256(r.pairSpreads[k]) << ((k % S.PAIR_SPREAD_PER_WORD) * 16);
        }

        return _wordsToBytes(words);
    }

    function _packRisk(RiskPackInput memory r) internal returns (bytes memory) {
        return _packRiskWithSeq(r, ++riskSeq);
    }

    function _packWrappersWithSeq(
        uint64[] memory coeffs,
        uint8[] memory kinds,
        uint16[] memory refunds,
        uint64[] memory targets,
        uint32 seq
    ) internal view returns (bytes memory) {
        uint256 wWords = (coeffs.length + 2) / 3;
        uint256[] memory words = new uint256[](1 + wWords + (targets.length + 3) / 4);
        words[0] = uint256(S.WIRE_VERSION)
            | (uint256(uint8(coeffs.length)) << 8)
            | (uint256(uint8(targets.length)) << 16)
            | (uint256(amm.registryGeneration()) << 32)
            | (uint256(seq) << 64);
        for (uint256 i; i < coeffs.length; ++i) {
            words[1 + i / 3] |=
                (uint256(coeffs[i]) | (uint256(kinds[i]) << 64) | (uint256(refunds[i]) << 66)) << ((i % 3) * 76);
        }
        for (uint256 c; c < targets.length; ++c) {
            words[1 + wWords + c / 4] |= uint256(targets[c]) << ((c % 4) * 64);
        }
        return _wordsToBytes(words);
    }

    function _packWrappers(
        uint64[] memory coeffs,
        uint8[] memory kinds,
        uint16[] memory refunds,
        uint64[] memory targets
    ) internal returns (bytes memory) {
        return _packWrappersWithSeq(coeffs, kinds, refunds, targets, ++wrapperSeq);
    }

    function _wordsToBytes(uint256[] memory words) internal pure returns (bytes memory out) {
        out = new bytes(words.length * 32);
        for (uint256 i; i < words.length; ++i) {
            uint256 w = words[i];
            assembly {
                mstore(add(add(out, 32), mul(i, 32)), w)
            }
        }
    }

    function _bootstrapTwoTokenPool() internal {
        // List USDC (idx 0, cat 0, $1) and WETH (idx 1, cat 1, $2000)
        int16[] memory cov0 = new int16[](1);
        cov0[0] = 0;
        uint16[] memory ps0 = new uint16[](0);

        int16[] memory cov1 = new int16[](2);
        cov1[0] = 0;
        cov1[1] = 1000;
        uint16[] memory ps1 = new uint16[](1);
        ps1[0] = 500; // 5 bp pair spread

        vm.startPrank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(usdc),
                decimals: 6,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 100, // 1 bp
                tokenAskSpread: 100, // 1 bp
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov0,
                pairSpreads: ps0
            })
        );
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(weth),
                decimals: 18,
                category: 1,
                price: P.encodePrice(2000e18),
                tokenBidSpread: 200, // 2 bp
                tokenAskSpread: 200, // 2 bp
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov1,
                pairSpreads: ps1
            })
        );

        // Set generous inventory caps
        address[] memory toks = new address[](2);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        uint256[] memory tokCaps = new uint256[](2);
        tokCaps[0] = 10_000_000e6;
        tokCaps[1] = 10_000e18;
        uint8[] memory cats = new uint8[](2);
        cats[0] = 0;
        cats[1] = 1;
        uint256[] memory catCaps = new uint256[](2);
        catCaps[0] = 10_000_000e18;
        catCaps[1] = 20_000_000e18;
        amm.setInventoryCaps(toks, tokCaps, cats, catCaps);
        vm.stopPrank();

        // Fund AMM and trader
        usdc.mint(address(amm), 500_000e6);
        weth.mint(address(amm), 250e18);
        usdc.mint(trader, 100_000e6);
        weth.mint(trader, 50e18);

        vm.startPrank(trader);
        usdc.approve(address(amm), type(uint256).max);
        weth.approve(address(amm), type(uint256).max);
        vm.stopPrank();

        // Publish risk, wrapper, and prices from updater1
        RiskPackInput memory r;
        r.lambda = 0;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](2);
        r.catSpreads = new uint16[](2);
        r.anchors = new uint8[](2);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.covTriangle = new int16[](3);
        r.covTriangle[2] = 1000;
        r.bidSpreads = new uint16[](2);
        r.bidSpreads[0] = 100;
        r.bidSpreads[1] = 200;
        r.askSpreads = new uint16[](2);
        r.askSpreads[0] = 100;
        r.askSpreads[1] = 200;
        r.volumeRates = new uint16[](2);
        r.pairSpreads = new uint16[](1);
        r.pairSpreads[0] = 500; // 5 bp

        uint64[] memory prices = new uint64[](2);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2000e18);

        vm.startPrank(updater1);
        amm.pushRiskParams(_packRisk(r));
        amm.pushWrapperParams(_packWrappers(new uint64[](2), new uint8[](2), new uint16[](2), new uint64[](2)));
        amm.pushPrices(_packPrices(++priceSeq, true, 0x0f, prices));
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 1. Factory, Beacon Ownership & Upgradeability
    // -------------------------------------------------------------------------

    function testFactoryZeroAuthorityAndAdminUpgrade() public {
        // Beacon is owned directly by user's admin, NEVER factory or factoryOwner.
        assertEq(beacon.owner(), admin);
        assertEq(beacon.implementation(), address(impl));
        assertEq(amm.admin(), admin);
        assertTrue(factory.isDeployedPropAMM(address(amm)));
        assertEq(factory.beaconOf(address(amm)), address(beacon));
        assertEq(factory.propAMMCount(), 1);

        // Factory owner CANNOT control AMM or upgrade existing AMM's beacon.
        vm.prank(factoryOwner);
        vm.expectRevert("propamm: not admin");
        amm.setPaused(true);

        PropAMMV2Mock implV2 = new PropAMMV2Mock();
        vm.prank(factoryOwner);
        vm.expectRevert();
        beacon.upgradeTo(address(implV2));

        // Factory owner adding a new official implementation affects ONLY future deploys.
        vm.prank(factoryOwner);
        factory.addImplementation(address(implV2));
        assertEq(beacon.implementation(), address(impl)); // Existing AMM untouched!
        assertTrue(factory.isValidPropAMM(address(amm))); // v1 is still supported!

        (address secondProxy, address secondBeacon) = factory.deployPropAMMWithConfig(
            updater2, "Second PropAMM", address(wmon), address(auction), keccak256("salt-1")
        );
        assertEq(UpgradeableBeacon(secondBeacon).implementation(), address(implV2));
        assertEq(UpgradeableBeacon(secondBeacon).owner(), updater2);
        assertEq(PropAMMV2Mock(payable(secondProxy)).versionTag(), 2);

        // Original admin CAN independently upgrade their own beacon while preserving state.
        vm.prank(admin);
        beacon.upgradeTo(address(implV2));
        assertEq(PropAMMV2Mock(payable(address(amm))).versionTag(), 2);
        assertEq(amm.admin(), admin);
    }

    // -------------------------------------------------------------------------
    // 2. Token & Pair Enablement Defaults (Default: OFF)
    // -------------------------------------------------------------------------

    function testTokensAndPairsDefaultOff() public {
        _bootstrapTwoTokenPool();

        // Tokens and pairs start OFF by default.
        assertFalse(amm.isTokenEnabled(address(usdc)));
        assertFalse(amm.isTokenEnabled(address(weth)));
        assertFalse(amm.isPairEnabled(address(usdc), address(weth)));
        assertFalse(amm.isPairReady(address(usdc), address(weth)));

        vm.expectRevert("maker: token disabled");
        amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);

        // Enable tokens only -> pair still disabled!
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        vm.stopPrank();

        vm.expectRevert("maker: pair disabled");
        amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);

        // Enable ONLY USDC -> WETH direction
        vm.prank(admin);
        amm.setDirectedPairEnabled(address(usdc), address(weth), true);
        assertTrue(amm.isPairReady(address(usdc), address(weth)));
        assertFalse(amm.isPairReady(address(weth), address(usdc)));

        (uint256 out,) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        assertGt(out, 0);

        vm.expectRevert("maker: pair disabled");
        amm.makerQuoteExactInput(address(weth), address(usdc), 1e18);

        // Symmetric enable turns on both directions
        vm.prank(admin);
        amm.setPairEnabled(address(usdc), address(weth), true);
        assertTrue(amm.isPairReady(address(weth), address(usdc)));

        // Disabling one token immediately halts quoting
        vm.prank(admin);
        amm.setTokenEnabled(address(weth), false);
        vm.expectRevert("maker: token disabled");
        amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
    }

    // -------------------------------------------------------------------------
    // 3. MIP-8 Single-Page Guarantee (strictly slots 0..127 on quote & swap)
    // -------------------------------------------------------------------------

    function _addSpyxAndPublish3Tokens(uint32 lambda) internal {
        int16[] memory cov2 = new int16[](3);
        cov2[2] = 500;
        uint16[] memory ps2 = new uint16[](2);
        ps2[0] = 300;
        ps2[1] = 300;
        vm.startPrank(admin);
        amm.addNewTokenWithRebasing(
            IPropAMMRegistry.NewToken({
                token: address(spyx),
                decimals: 18,
                category: 2,
                price: P.encodePrice(500e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov2,
                pairSpreads: ps2
            }),
            true
        );
        address[] memory toks = new address[](3);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        toks[2] = address(spyx);
        uint256[] memory caps = new uint256[](3);
        caps[0] = 10_000_000e6;
        caps[1] = 10_000e18;
        caps[2] = 10_000e18;
        uint8[] memory cats = new uint8[](3);
        cats[0] = 0;
        cats[1] = 1;
        cats[2] = 2;
        uint256[] memory catCaps = new uint256[](3);
        catCaps[0] = 10_000_000e18;
        catCaps[1] = 20_000_000e18;
        catCaps[2] = 10_000_000e18;
        amm.setInventoryCaps(toks, caps, cats, catCaps);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setTokenEnabled(address(spyx), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        amm.setPairEnabled(address(usdc), address(spyx), true);
        vm.stopPrank();

        spyx.mintShares(address(amm), 1000e18);
        spyx.mintShares(trader, 100e18);
        vm.prank(trader);
        spyx.approve(address(amm), type(uint256).max);

        RiskPackInput memory r;
        r.lambda = lambda;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](3);
        r.catSpreads = new uint16[](3);
        r.anchors = new uint8[](3);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.anchors[2] = 2;
        r.covTriangle = new int16[](6);
        r.covTriangle[2] = 1000;
        r.covTriangle[5] = 500;
        r.bidSpreads = new uint16[](3);
        r.bidSpreads[0] = 100;
        r.bidSpreads[1] = 200;
        r.bidSpreads[2] = 150;
        r.askSpreads = new uint16[](3);
        r.askSpreads[0] = 100;
        r.askSpreads[1] = 200;
        r.askSpreads[2] = 150;
        r.volumeRates = new uint16[](3);
        r.pairSpreads = new uint16[](3);
        r.pairSpreads[0] = 500;
        r.pairSpreads[1] = 300;
        r.pairSpreads[2] = 300;

        vm.startPrank(updater1);
        amm.pushRiskParams(_packRisk(r));
        amm.pushWrapperParams(_packWrappers(new uint64[](3), new uint8[](3), new uint16[](3), new uint64[](3)));
        uint64[] memory prices = new uint64[](3);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2000e18);
        prices[2] = P.encodePrice(500e18);
        amm.pushPrices(_packPrices(++priceSeq, true, 0x3f, prices));
        vm.stopPrank();
    }

    function testMIP8SinglePageInvariantOnQuoteAndSwap() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(100);

        // Proxy implementation address lives directly in MIP-8 Page 0 slot 127 (the 128th slot)!
        assertEq(
            vm.load(address(amm), bytes32(uint256(S.PROXY_IMPLEMENTATION))),
            bytes32(uint256(uint160(address(impl)))),
            "proxy implementation must be stored in Page 0 slot 127"
        );

        // Record every storage access on `amm` AND `beacon` during an ERC-20 swap AND an xStock swap!
        vm.record();
        vm.prank(trader);
        uint256 outEth = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
        assertGt(outEth, 0);
        _assertOnlyPageZeroAccessed(address(amm));

        vm.record();
        vm.prank(trader);
        uint256 outSpyx = amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, 1, trader, block.number);
        assertGt(outSpyx, 0);
        _assertOnlyPageZeroAccessed(address(amm));
    }

    function _assertOnlyPageZeroAccessed(address target) internal view {
        (bytes32[] memory reads, bytes32[] memory writes) = vm.accesses(target);
        bool readImplSlot;
        for (uint256 i; i < reads.length; ++i) {
            uint256 slot = uint256(reads[i]);
            assertLe(slot, S.LAST, "MIP-8 violation: read slot >= 128 on hot path");
            if (slot == S.PROXY_IMPLEMENTATION) readImplSlot = true;
        }
        assertTrue(readImplSlot, "proxy must resolve implementation from Page 0 slot 127");
        for (uint256 i; i < writes.length; ++i) {
            uint256 slot = uint256(writes[i]);
            assertLe(slot, S.LAST, "MIP-8 violation: write slot >= 128 on hot path");
            assertLt(slot, S.PROXY_IMPLEMENTATION, "hot path must never write proxy slot 127");
        }
        // Beacon must NEVER be touched on the hot path (zero external STATICCALL)!
        (bytes32[] memory beaconReads, bytes32[] memory beaconWrites) = vm.accesses(address(beacon));
        assertEq(beaconReads.length, 0, "hot path must not read beacon storage");
        assertEq(beaconWrites.length, 0, "hot path must not write beacon storage");
    }

    // -------------------------------------------------------------------------
    // 4. Configurable Defenses (Storage Slot 3) + Block-Age Widening
    // -------------------------------------------------------------------------

    function testCachedAndUncachedTokenCapAfterTrade() public {
        _checkCapAfterTrade(false);
    }

    function testCachedAndUncachedCategoryCapAfterTrade() public {
        _checkCapAfterTrade(true);
    }

    function _checkCapAfterTrade(bool byCategory) private {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        uint256[] memory limits = new uint256[](1);
        uint256 maxRaw;
        if (byCategory) {
            // The fixture's category 0 contains only the 6-decimal, $1 input.
            limits[0] = uint256(57_000) << 63;
            maxRaw = limits[0] / 1e12;
            amm.setInventoryCaps(new address[](0), new uint256[](0), new uint8[](1), limits);
        } else {
            address[] memory tokens = new address[](1);
            tokens[0] = address(usdc);
            limits[0] = 1 << 39;
            maxRaw = limits[0];
            amm.setInventoryCaps(tokens, limits, new uint8[](0), new uint256[](0));
        }
        vm.stopPrank();
        uint256 room = maxRaw - usdc.balanceOf(address(amm));
        amm.preheatMakerQuote(address(usdc), address(weth));
        _checkRemainingRoom(room);
        vm.prank(trader);
        amm.makerSwapExactInput(address(usdc), address(weth), 1000e6, 1, trader, block.number);
        _checkRemainingRoom(room - 1000e6);
        vm.prank(trader);
        amm.makerSwapExactInput(address(usdc), address(weth), room - 1000e6, 1, trader, block.number);
        assertEq(usdc.balanceOf(address(amm)), maxRaw);
    }

    function _checkRemainingRoom(uint256 room) private {
        (uint256 quoted,) = amm.makerQuoteExactInput(address(usdc), address(weth), room);
        assertGt(quoted, 0);
        (uint256 cached,) = amm.makerQuoteExactInputCached(address(usdc), address(weth), room);
        assertEq(cached, quoted);
        vm.expectRevert("maker: balance");
        amm.makerQuoteExactInputCached(address(usdc), address(weth), room + 1);
        vm.expectRevert("maker: balance");
        amm.makerQuoteExactInput(address(usdc), address(weth), room + 1);
    }

    function testQuoteCapsMatchSettlementLimit() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        address[] memory tokens = new address[](1);
        tokens[0] = address(usdc);
        uint256[] memory caps = new uint256[](1);
        caps[0] = 1 << 39; // exactly representable
        amm.setInventoryCaps(tokens, caps, new uint8[](0), new uint256[](0));
        vm.stopPrank();
        uint256 room = caps[0] - usdc.balanceOf(address(amm));
        (uint256 quoted,) = amm.makerQuoteExactInput(address(usdc), address(weth), room);
        assertGt(quoted, 0);
        amm.preheatMakerQuote(address(usdc), address(weth));
        (uint256 cached,) = amm.makerQuoteExactInputCached(address(usdc), address(weth), room);
        assertEq(cached, quoted);
        vm.expectRevert("maker: balance");
        amm.makerQuoteExactInputCached(address(usdc), address(weth), room + 1);
        vm.expectRevert("maker: balance");
        amm.makerQuoteExactInput(address(usdc), address(weth), room + 1);
    }
    function testConfigurableDefensesAndAgeWidening() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        // Same block (age = 0), base spread = 1 + 2 + 5 = 8 bp
        uint256 upperEthPrice = P.decodePrice(P.encodePrice(2000e18), true);
        {
            (uint256 quoteAge0,) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
            uint256 expectedAge0 = (((2000e18 * (1_000_000 - 800)) / 1_000_000) * 1e18) / upperEthPrice;
            assertEq(quoteAge0, expectedAge0);
        }

        // Advance 2 blocks -> +1.00 bp age widening (50 units/block * 2 = 100 units)
        vm.roll(block.number + 2);
        (uint256 quoteAge2,) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        assertEq(quoteAge2, (((2000e18 * (1_000_000 - 900)) / 1_000_000) * 1e18) / upperEthPrice);

        S.DefenseConfig memory profile = amm.getDefenseConfig();
        assertFalse(profile.enabled || profile.fastlaneEnabled || profile.priorityFeeEnabled || profile.sameBlockDiscountEnabled);
        profile.enabled = true;
        profile.fastlaneEnabled = true;
        profile.priorityFeeEnabled = true;
        profile.tier3RatioBps = 15000;
        profile.tier3FrictionUnits = 1200;
        vm.prank(admin);
        amm.setDefenseConfig(profile);
        // Priority fee defense WITH FastLane enabled (FastLane is inactive, so priority-fee tier3 governs
        // cleanly without requiring fastlaneEnabled = false or Monad-specific cold-access heuristics):
        // gasPrice = 3 * baseFee (priorityFee = 2 * baseFee > 1.5x tier3) -> 12 bp raw penalty.
        uint256 snap = vm.snapshotState();
        {
            vm.txGasPrice(150 gwei);
            vm.prank(trader);
            uint256 outDefended = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outDefended, M.applyExecutionFriction(quoteAge2, 1200));
        }

        // Disable defenses on storage slot 3 -> exact zero friction even at 3x baseFee!
        {
            vm.revertToState(snap);
            S.DefenseConfig memory offCfg = amm.getDefenseConfig();
            offCfg.enabled = false;
            vm.prank(admin);
            amm.setDefenseConfig(offCfg);

            vm.prank(trader);
            uint256 outUndefended = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outUndefended, quoteAge2);
        }

        // Custom priority-fee defense (FastLane remains enabled, inactive):
        // 25 bp when priorityFee > 0.25 * baseFee (2500 bps)
        {
            vm.revertToState(snap);
            S.DefenseConfig memory customCfg = amm.getDefenseConfig();
            customCfg.tier1RatioBps = 2500;
            customCfg.tier1FrictionUnits = 2500; // 25 bp
            customCfg.tier2RatioBps = 10000;
            customCfg.tier2FrictionUnits = 2500;
            customCfg.tier3RatioBps = 15000;
            customCfg.tier3FrictionUnits = 2500;
            vm.prank(admin);
            amm.setDefenseConfig(customCfg);

            vm.txGasPrice(70 gwei); // priorityFee = 20 gwei > 12.5 gwei (0.25 * 50 gwei)
            vm.prank(trader);
            uint256 outCustom = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outCustom, M.applyExecutionFriction(quoteAge2, 2500));
        }

        // Warming the FastLane auction address WITHOUT an active FastLane reentrancy lock MUST NOT
        // trigger FastLane friction (eliminates cross-pool warm-address false positives).
        S.DefenseConfig memory flCfg = amm.getDefenseConfig();
        flCfg.fastlaneEnabled = true;
        flCfg.fastlaneFrictionUnits = 1800; // 18 bp
        {
            vm.revertToState(snap);
            vm.prank(admin);
            amm.setDefenseConfig(flCfg);

            WarmAuctionSwapHelper helper = new WarmAuctionSwapHelper();
            vm.txGasPrice(50 gwei);
            vm.startPrank(trader);
            usdc.approve(address(helper), 2000e6);
            uint256 outWarmOnly = helper.warmAndSwap(amm, address(auction), address(usdc), address(weth), 2000e6, trader);
            vm.stopPrank();
            assertEq(outWarmOnly, quoteAge2, "merely warming auction address must not trigger FastLane friction");
        }

        // Executing inside an active FastLane `flashExecutionBid` callback MUST trigger 18 bp friction
        // even when gasPrice == baseFee.
        {
            vm.revertToState(snap);
            vm.prank(admin);
            amm.setDefenseConfig(flCfg);

            FastLaneSwapSearcher searcher = new FastLaneSwapSearcher(address(auction));
            usdc.mint(address(searcher), 2000e6);
            vm.deal(trader, 1 ether);
            vm.txGasPrice(50 gwei);
            bytes32[] memory txHashes = new bytes32[](1);
            txHashes[0] = bytes32(0);
            bytes memory swapReq = abi.encode(amm, address(usdc), address(weth), uint256(2000e6), trader);
            vm.prank(trader);
            auction.flashExecutionBid{value: 0.01 ether}(
                0.01 ether, txHashes, block.number, true, false, address(searcher), swapReq
            );
            assertEq(
                searcher.lastAmountOut(),
                M.applyExecutionFriction(quoteAge2, 1800),
                "active FastLane flashExecutionBid must trigger FastLane friction"
            );
        }
    }

    // -------------------------------------------------------------------------
    // 5. ERC-7815, Extra Fees & Transient Quote Cache Parity
    // -------------------------------------------------------------------------

    function testERC7815ExtraFeesAndTransientCache() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        // Preheat transient cache & verify cached quote matches cold view quote
        (uint256 coldOut, uint256 coldBlock) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        amm.preheatMakerQuote(address(usdc), address(weth));
        (uint256 warmOut, uint256 warmBlock) = amm.makerQuoteExactInputCached(address(usdc), address(weth), 2000e6);
        assertEq(warmOut, coldOut);
        assertEq(warmBlock, coldBlock);

        // ERC-7815 price, limits, Sell, and Buy
        bytes32 poolId = amm.PROP_AMM_POOL_ID();
        uint256[] memory amounts = new uint256[](1);
        amounts[0] = 2000e6;
        IERC_LiquidityInterface.Fraction[] memory fracs = amm.price(poolId, address(usdc), address(weth), amounts);
        assertGt(fracs[0].numerator, 0);

        uint256[] memory lims = amm.getLimits(poolId, address(usdc), address(weth));
        assertGt(lims[0], 0);
        assertEq(lims[1], 250e18);

        vm.prank(trader);
        IERC_LiquidityInterface.Trade memory buyTrade =
            amm.swap(poolId, address(usdc), address(weth), IERC_LiquidityInterface.OrderSide.Buy, 1e18);
        assertGt(buyTrade.calculatedAmount, 2000e6);

        // swapWithExtraFees
        MockFeeFundHolder feeHolder = new MockFeeFundHolder();
        vm.prank(trader);
        uint256 netOut = amm.swapWithExtraFees(
            address(usdc), address(weth), 2000e6, 1, block.timestamp + 60, 10_000, address(feeHolder) // 1% extra fee
        );
        assertGt(netOut, 0);
        assertGt(feeHolder.confirmedAmount(address(weth)), 0);
        assertTrue(feeHolder.tokenSet(address(weth)));
    }

    // -------------------------------------------------------------------------
    // 6. Configurable Taker Contract & Inventory/Quote Updates
    // -------------------------------------------------------------------------

    function testTakerContractInventoryAndQuoteUpdate() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        // Enable Kelly risk (lambda > 0) so inventory shifts immediately move maker quotes!
        RiskPackInput memory r;
        r.lambda = 10_000;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](2);
        r.catSpreads = new uint16[](2);
        r.anchors = new uint8[](2);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.covTriangle = new int16[](3);
        r.covTriangle[2] = 10_000; // strong ETH variance
        r.bidSpreads = new uint16[](2);
        r.askSpreads = new uint16[](2);
        r.volumeRates = new uint16[](2);
        r.pairSpreads = new uint16[](1);
        r.pairSpreads[0] = 500;
        bytes memory riskPayload = _packRisk(r);
        vm.prank(updater1);
        amm.pushRiskParams(riskPayload);

        // Taker starts blank (address(0))
        assertEq(amm.takerContract(), address(0));
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);
        vm.prank(updater1);
        vm.expectRevert("propamm: taker not set");
        amm.executeTaker(touched, hex"12345678");

        // Deploy user-controlled taker contract & register it
        MockUserTaker taker = new MockUserTaker(admin, address(amm));
        vm.prank(admin);
        amm.setTakerContract(address(taker));

        // Unauthorized attacker cannot borrow inventory
        vm.prank(attacker);
        vm.expectRevert("propamm: not taker");
        amm.takerBorrowInventory(address(usdc), 100e6, attacker);

        // Quote WETH -> USDC before taker adds 100 WETH inventory
        (uint256 quoteBefore,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);

        // Execute taker via PropAMM.executeTaker: spends 200k USDC, brings in 100 WETH
        bytes memory callData = abi.encodeCall(MockUserTaker.executeMockArb, (address(usdc), 200_000e6, address(weth), 100e18));
        vm.prank(updater1);
        amm.executeTaker(touched, callData);

        assertEq(usdc.balanceOf(address(amm)), 300_000e6);
        assertEq(weth.balanceOf(address(amm)), 350e18);

        // Because AMM is now heavier long WETH with Kelly risk enabled, buying WETH (WETH -> USDC) quotes lower!
        (uint256 quoteAfter,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);
        assertLt(quoteAfter, quoteBefore);

        // Test executeTakerWithPrices (composite price update + taker trade in one tx)
        uint64[] memory newPrices = new uint64[](2);
        newPrices[0] = P.encodePrice(1e18);
        newPrices[1] = P.encodePrice(2100e18);
        bytes memory packedPrices = _packPrices(++priceSeq, true, 0x0f, newPrices);
        bytes memory callData2 = abi.encodeCall(MockUserTaker.executeMockArb, (address(weth), 10e18, address(usdc), 21_000e6));
        vm.prank(updater1);
        (bool priceOk, bool takerOk,) = amm.executeTakerWithPrices(touched, callData2, packedPrices, 500_000);
        assertTrue(priceOk);
        assertTrue(takerOk);
        assertEq(weth.balanceOf(address(amm)), 340e18);

        // Also test direct taker-initiated execution with atomic reconciliation & price push
        uint64[] memory newPrices2 = new uint64[](2);
        newPrices2[0] = P.encodePrice(1e18);
        newPrices2[1] = P.encodePrice(2150e18);
        bytes memory packedPrices2 = _packPrices(++priceSeq, true, 0x0f, newPrices2);
        vm.prank(admin);
        taker.executeDirectAndReconcile(address(weth), 5e18, address(usdc), 10_750e6, packedPrices2);
        assertEq(weth.balanceOf(address(amm)), 335e18);
    }

    // -------------------------------------------------------------------------
    // 7. FastLane Price Push & WMON Auto-Unwrap Reserve
    // -------------------------------------------------------------------------

    function testFastLaneCallAndWmonUnwrap() public {
        // List WMON so WMON auto-unwrap syncs inventory too!
        int16[] memory cov0 = new int16[](1);
        cov0[0] = 1000;
        uint16[] memory ps0 = new uint16[](0);
        vm.prank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(wmon),
                decimals: 18,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov0,
                pairSpreads: ps0
            })
        );

        // Deposit 10 WMON into AMM, 0 native MON
        vm.deal(address(this), 10 ether);
        wmon.deposit{value: 10 ether}();
        wmon.transfer(address(amm), 10 ether);
        assertEq(address(amm).balance, 0);

        uint64[] memory prices = new uint64[](1);
        prices[0] = P.encodePrice(1.05e18);
        bytes memory pushCall = abi.encodeCall(PropAMM.pushPrices, (_packPrices(++priceSeq, true, 0x03, prices)));

        // Relay via FastLane with 0.5 MON bid and 0 msg.value -> AMM auto-unwraps WMON to pay bid!
        // Note: `MockWMON.withdraw` uses Solidity's real 2,300-gas `transfer()` stipend back into
        // `PropAMMProxy` (where Page 0 & implementation are already warm inside the active call),
        // so this validates the real WMON callback path even under `--network monad --isolate`.
        (bool ok,) = auction.relay(address(amm), updater1, 0.5 ether, pushCall);
        assertTrue(ok);
        assertEq(address(auction).balance, 0.5 ether);
        assertEq(wmon.balanceOf(address(amm)), 9.5 ether);
    }

    // -------------------------------------------------------------------------
    // 8. xStock Stale Multiplier Protection
    // -------------------------------------------------------------------------

    function testXStockStaleMultiplierRevertsUntilSynced() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);
        assertEq(amm.storedMultiplier(address(spyx)), 1.05e18);
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));

        // Issuer changes multiplier -> swaps, quotes, takerPricingContext, and isPairReady fail closed!
        spyx.setMultiplier(1.2e18);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        assertFalse(amm.isPairReady(address(spyx), address(usdc)));

        vm.expectRevert("xstock: multiplier stale");
        amm.makerQuoteExactInput(address(usdc), address(spyx), 500e6);

        vm.expectRevert("xstock: multiplier stale");
        amm.takerPricingContext(address(usdc), address(spyx));

        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, 1, trader, block.number);

        bytes32 poolId = amm.PROP_AMM_POOL_ID();
        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.swap(poolId, address(usdc), address(spyx), IERC_LiquidityInterface.OrderSide.Sell, 500e6);

        // Stranger CANNOT call syncMultipliers!
        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory expectedList = new uint256[](1);
        expectedList[0] = 1.2e18;
        vm.prank(attacker);
        vm.expectRevert("propamm: not updater");
        amm.syncMultipliers(syncList, expectedList);

        // Length mismatch MUST revert!
        uint256[] memory badLen = new uint256[](2);
        badLen[0] = 1.2e18;
        badLen[1] = 1.2e18;
        vm.prank(updater1);
        vm.expectRevert("xstock: length mismatch");
        amm.syncMultipliers(syncList, badLen);

        // Backend multiplier mismatch (backend thinks 1.15, onchain is 1.20) MUST revert and keep spyx disabled!
        uint256[] memory wrongExpected = new uint256[](1);
        wrongExpected[0] = 1.15e18;
        vm.prank(updater1);
        vm.expectRevert("xstock: multiplier mismatch");
        amm.syncMultipliers(syncList, wrongExpected);
        assertEq(amm.storedMultiplier(address(spyx)), 1.05e18, "mismatch must not update stored multiplier");
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));

        // Updater calls syncMultipliers with matching backend view -> updates stored multiplier,
        // clears spyx's side bits, rescales spyx's stored price, and jumps CONTROL.sequence by +16!
        uint64[] memory preRebasePrices = new uint64[](3);
        preRebasePrices[0] = P.encodePrice(1e18);
        preRebasePrices[1] = P.encodePrice(2000e18);
        preRebasePrices[2] = P.encodePrice(500e18);
        bytes memory stalePendingPayload = _packPrices(priceSeq + 1, true, 0x3f, preRebasePrices);

        vm.prank(updater1);
        amm.syncMultipliers(syncList, expectedList);
        assertEq(amm.storedMultiplier(address(spyx)), 1.2e18);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        assertTrue(amm.isPairReady(address(usdc), address(weth)), "unrelated pair sides must remain on");

        // Stale already-prepared pre-rebase pushPrices MUST revert because sequence jumped +16!
        vm.prank(updater1);
        vm.expectRevert("maker: stale prices");
        amm.pushPrices(stalePendingPayload);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));

        // Swapping spyx right after syncMultipliers (before fresh pushPrices) MUST revert with side off!
        vm.prank(trader);
        vm.expectRevert("maker: side off");
        amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, 1, trader, block.number);

        // Unrelated pair continues trading normally without interruption.
        vm.prank(trader);
        assertGt(amm.makerSwapExactInput(address(usdc), address(weth), 500e6, 1, trader, block.number), 0);

        // Fresh pushPrices with post-rebase price and post-jump sequence re-enables spyx sides cleanly!
        priceSeq = I.advancePriceSequenceEpoch(priceSeq);
        uint64[] memory newPrices = new uint64[](3);
        newPrices[0] = P.encodePrice(1e18);
        newPrices[1] = P.encodePrice(2000e18);
        newPrices[2] = P.encodePrice(437.5e18); // $500 * 1.05 / 1.20
        bytes memory freshPayload = _packPrices(++priceSeq, true, 0x3f, newPrices);
        vm.prank(updater1);
        amm.pushPrices(freshPayload);
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));

        // Calling syncMultipliers again when multiplier is UNCHANGED must NOT clear spyx's sides!
        vm.prank(updater1);
        amm.syncMultipliers(syncList, expectedList);
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));

        // Even when S.MULTIPLIER is already current, a mismatched backend view MUST still revert!
        vm.prank(updater1);
        vm.expectRevert("xstock: multiplier mismatch");
        amm.syncMultipliers(syncList, wrongExpected);

        vm.prank(trader);
        uint256 out = amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, 1, trader, block.number);
        assertGt(out, 0);
    }

    function testXStockSyncMultipliersAndPushPricesOnlyReenablesWhenMatching() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);

        // Issuer rebases from 1.05 -> 2.10 (2-for-1 split -> $250 fair value).
        spyx.setMultiplier(2.1e18);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));

        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory wrongExpected = new uint256[](1);
        wrongExpected[0] = 1.05e18;
        uint256[] memory rightExpected = new uint256[](1);
        rightExpected[0] = 2.1e18;

        uint64[] memory postPrices = new uint64[](3);
        postPrices[0] = P.encodePrice(1e18);
        postPrices[1] = P.encodePrice(2000e18);
        postPrices[2] = P.encodePrice(250e18);
        bytes memory postPayload = _packPrices(++priceSeq, true, 0x3f, postPrices);

        // Mismatched backend multiplier reverts the ENTIRE atomic tx (neither multiplier nor CONTROL/prices change!).
        uint256 controlBefore = amm.getPoolData(0, 20).words[0].value;
        vm.prank(updater1);
        vm.expectRevert("xstock: multiplier mismatch");
        amm.syncMultipliersAndPushPrices(syncList, wrongExpected, postPayload);
        assertEq(amm.storedMultiplier(address(spyx)), 1.05e18);
        assertEq(amm.getPoolData(0, 20).words[0].value, controlBefore);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));

        // Prepare a stale pre-split payload from a second rotating EOA (seq = priceSeq + 2)
        uint64[] memory stalePreSplit = new uint64[](3);
        stalePreSplit[0] = P.encodePrice(1e18);
        stalePreSplit[1] = P.encodePrice(2000e18);
        stalePreSplit[2] = P.encodePrice(500e18);
        bytes memory staleSeqPlus2 = _packPrices(priceSeq + 2, true, 0x3f, stalePreSplit);

        // Matching backend multiplier atomically syncs S.MULTIPLIER AND re-enables spyx at post-split prices!
        vm.prank(updater1);
        amm.syncMultipliersAndPushPrices(syncList, rightExpected, postPayload);
        assertEq(amm.storedMultiplier(address(spyx)), 2.1e18);
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));

        // Stale pre-split pushPrices with seq+2 from another EOA MUST revert ("maker: stale prices")!
        vm.prank(updater1);
        vm.expectRevert("maker: stale prices");
        amm.pushPrices(staleSeqPlus2);

        vm.prank(trader);
        uint256 usdcOut = amm.makerSwapExactInput(address(spyx), address(usdc), 10e18, 1, trader, block.number);
        assertLt(usdcOut, 2_550e6, "atomic sync+push must price at ~$250 post-split");
        assertGt(usdcOut, 2_300e6, "atomic sync+push must execute normally");
    }

    function testXStockIsPairReadyNonRevertingOnMalformedMultiplierReturn() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));

        // Empty successful response from getCurrentMultiplier() must return false, NOT revert!
        vm.mockCall(address(spyx), abi.encodeWithSignature("getCurrentMultiplier()"), "");
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        assertFalse(amm.isPairReady(address(spyx), address(usdc)));

        // Short malformed 32-byte response (missing 2nd/3rd tuple words) must also return false!
        vm.mockCall(address(spyx), abi.encodeWithSignature("getCurrentMultiplier()"), abi.encode(uint256(1.05e18)));
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        vm.clearMockedCalls();
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));
    }

    function _setupTwoXStocksWithRisk() internal returns (MockXStock qqqx, uint64[] memory prices) {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(50_000); // non-zero lambda so risk scans read all tokens!

        // Add a second rebasing xStock QQQx (index 3, category 3) that is held in inventory.
        qqqx = new MockXStock("QQQx", "QQQx", 1.1e18);
        int16[] memory cov3 = new int16[](4);
        cov3[1] = 200;
        cov3[2] = 300;
        cov3[3] = 600;
        uint16[] memory ps3 = new uint16[](3);
        vm.startPrank(admin);
        amm.addNewTokenWithRebasing(
            IPropAMMRegistry.NewToken({
                token: address(qqqx),
                decimals: 18,
                category: 3,
                price: P.encodePrice(400e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov3,
                pairSpreads: ps3
            }),
            true
        );
        address[] memory toks = new address[](1);
        toks[0] = address(qqqx);
        uint256[] memory caps = new uint256[](1);
        caps[0] = 10_000e18;
        uint8[] memory cats = new uint8[](1);
        cats[0] = 3;
        uint256[] memory catCaps = new uint256[](1);
        catCaps[0] = 10_000_000e18;
        amm.setInventoryCaps(toks, caps, cats, catCaps);
        amm.setTokenEnabled(address(qqqx), true);
        amm.setPairEnabled(address(usdc), address(qqqx), true);
        vm.stopPrank();

        qqqx.mintShares(address(amm), 500e18);
        vm.prank(updater1);
        amm.syncInventory(toks);

        // Publish 4-token risk/wrapper/prices with non-zero lambda & cross-covariance.
        RiskPackInput memory r;
        r.lambda = 50_000;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](4);
        r.catSpreads = new uint16[](4);
        r.anchors = new uint8[](4);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.anchors[2] = 2;
        r.anchors[3] = 3;
        r.covTriangle = new int16[](10);
        r.covTriangle[2] = 1000; // (1,1)
        r.covTriangle[4] = 200; // (2,1)
        r.covTriangle[5] = 500; // (2,2)
        r.covTriangle[7] = 200; // (3,1)
        r.covTriangle[8] = 300; // (3,2)
        r.covTriangle[9] = 600; // (3,3)
        r.bidSpreads = new uint16[](4);
        r.askSpreads = new uint16[](4);
        r.volumeRates = new uint16[](4);
        r.pairSpreads = new uint16[](6);
        prices = new uint64[](4);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2000e18);
        prices[2] = P.encodePrice(500e18);
        prices[3] = P.encodePrice(400e18);

        bytes memory riskPayload = _packRisk(r);
        bytes memory wrapPayload = _packWrappers(new uint64[](4), new uint8[](4), new uint16[](4), new uint64[](4));
        bytes memory pricePayload = _packPrices(++priceSeq, true, 0xff, prices);
        vm.startPrank(updater1);
        amm.pushRiskParams(riskPayload);
        amm.pushWrapperParams(wrapPayload);
        amm.pushPrices(pricePayload);
        vm.stopPrank();
    }

    function testXStockNonTradedSkipsMultiplierCall() public {
        (MockXStock qqqx,) = _setupTwoXStocksWithRisk();

        // Swapping USDC -> WETH (non-xStock pair) MUST make ZERO getCurrentMultiplier() calls
        // on held non-traded xStocks (SPYx and QQQx), trusting Page 0 storage!
        bytes memory getMultCall = abi.encodeWithSignature("getCurrentMultiplier()");
        vm.expectCall(address(spyx), getMultCall, uint64(0));
        vm.expectCall(address(qqqx), getMultCall, uint64(0));
        vm.prank(trader);
        assertGt(amm.makerSwapExactInput(address(usdc), address(weth), 1_000e6, 1, trader, block.number), 0);
    }

    function testXStockTransientMultiplierCacheChecksOncePerTx() public {
        (MockXStock qqqx,) = _setupTwoXStocksWithRisk();

        // Multi-swap tx touching SPYx (preheat + cached quote + 3 maker swaps + ERC-7815 swap +
        // takerPricingContext) MUST call SPYx.getCurrentMultiplier() EXACTLY ONCE, and QQQx ZERO times!
        MultiSwapXStockHelper helper = new MultiSwapXStockHelper();
        usdc.mint(address(helper), 10_000e6);
        spyx.mintShares(address(helper), 10e18);

        bytes memory getMultCall = abi.encodeWithSignature("getCurrentMultiplier()");
        vm.expectCall(address(spyx), getMultCall, uint64(1));
        vm.expectCall(address(qqqx), getMultCall, uint64(0));
        assertGt(helper.runMultiSwapAndQuoteTx(amm, address(usdc), address(spyx)), 0);
    }

    function testXStockGlobalInvalidationClearsTransientMultiplierCache() public {
        (MockXStock qqqx, uint64[] memory prices) = _setupTwoXStocksWithRisk();

        // Global invalidation (pushPrices mid-tx) clears transient verification so the next swap re-checks.
        MultiSwapXStockHelper helper = new MultiSwapXStockHelper();
        usdc.mint(address(helper), 10_000e6);
        spyx.mintShares(address(helper), 10e18);
        vm.prank(admin);
        amm.setUpdater(address(helper), true);

        bytes memory nextPrices = _packPrices(++priceSeq, true, 0xff, prices);
        bytes memory getMultCall = abi.encodeWithSignature("getCurrentMultiplier()");
        vm.expectCall(address(spyx), getMultCall, uint64(2));
        vm.expectCall(address(qqqx), getMultCall, uint64(0));
        helper.swapPushPricesAndSwap(amm, address(usdc), address(spyx), nextPrices);
    }

    function testXStockForwardSplitCannotDrainMaker() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);

        // 4-for-1 forward split (1.05 -> 4.20): nominal balance 4x, fair price drops to $125.
        spyx.setMultiplier(4.2e18);

        // Direct swap reverts fail-closed before touching balances.
        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.makerSwapExactInput(address(spyx), address(usdc), 400e18, 1, trader, block.number);

        // Pausing + updater sync + unpausing STILL keeps spyx sides off until a fresh pushPrices!
        vm.prank(admin);
        amm.setPaused(true);
        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory expectedList = new uint256[](1);
        expectedList[0] = 4.2e18;
        vm.prank(updater1);
        amm.syncMultipliers(syncList, expectedList);
        vm.prank(admin);
        amm.setPaused(false);

        vm.prank(trader);
        vm.expectRevert("maker: side off");
        amm.makerSwapExactInput(address(spyx), address(usdc), 400e18, 1, trader, block.number);

        // Re-enable with post-split $125 price -> succeeds and pays ~$125/token, not $500!
        priceSeq = I.advancePriceSequenceEpoch(priceSeq);
        uint64[] memory postSplitPrices = new uint64[](3);
        postSplitPrices[0] = P.encodePrice(1e18);
        postSplitPrices[1] = P.encodePrice(2000e18);
        postSplitPrices[2] = P.encodePrice(125e18);
        bytes memory postSplitPayload = _packPrices(++priceSeq, true, 0x3f, postSplitPrices);
        vm.prank(updater1);
        amm.pushPrices(postSplitPayload);

        vm.prank(trader);
        uint256 usdcOut = amm.makerSwapExactInput(address(spyx), address(usdc), 10e18, 1, trader, block.number);
        assertLt(usdcOut, 1_300e6, "post-split fill must price at ~$125, never pre-split $500");
    }

    function testXStockReverseSplitCannotDrainMakerOrTaker() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);

        // 1-for-10 reverse split (1.05 -> 0.105): nominal balance 0.1x, fair price jumps to $5,000.
        spyx.setMultiplier(0.105e18);

        // Both takerPricingContext directions MUST fail closed so PropAMMMooseTaker cannot use a 10x-low floor!
        vm.expectRevert("xstock: multiplier stale");
        amm.takerPricingContext(address(spyx), address(usdc));
        vm.expectRevert("xstock: multiplier stale");
        amm.takerPricingContext(address(usdc), address(spyx));

        // Maker buy also fails closed.
        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.makerSwapExactInput(address(usdc), address(spyx), 1_000e6, 1, trader, block.number);

        // Updater sync clears spyx sides AND proportionally rescales S.PRICE[spyx] ($500 -> $5,000)
        // so both takerPricingContext AND shared-category exposure stay accurate immediately!
        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory expectedList = new uint256[](1);
        expectedList[0] = 0.105e18;
        vm.prank(updater1);
        amm.syncMultipliers(syncList, expectedList);

        vm.prank(trader);
        vm.expectRevert("maker: side off");
        amm.makerSwapExactInput(address(usdc), address(spyx), 1_000e6, 1, trader, block.number);

        // takerPricingContext immediately reflects post-reverse-split ~$5,000 valuation (NOT stale $500!)
        PropAMMQuoteCache.TakerPricingContext memory tctx = amm.takerPricingContext(address(spyx), address(usdc));
        assertApproxEqRel(tctx.curve.priceOutWad, 5000e18, 1e14, "taker priceOutWad must rescale to ~$5,000");
        assertEq(tctx.availableTokenIn, 105e18, "availableTokenIn must reflect 1000 shares * 0.105");
    }

    function testXStockSharedCategoryExposurePreservedAcrossSync() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(50_000);

        // Add a second token in SPYx's SAME category (category 2) to test shared-category settleCaps.otherUsd!
        MockERC20 wSpyx = new MockERC20("Wrapped SPYx", "wSPYx", 18);
        {
            vm.startPrank(admin);
            amm.addNewToken(
                IPropAMMRegistry.NewToken({
                    token: address(wSpyx),
                    decimals: 18,
                    category: 2,
                    tokenBidSpread: 500,
                    tokenAskSpread: 500,
                    volumeRate: 0,
                    price: P.encodePrice(500e18),
                    inventory: 0,
                    categorySpread: 0,
                    covariance: new int16[](0),
                    pairSpreads: new uint16[](3)
                })
            );
            amm.setTokenEnabled(address(wSpyx), true);
            amm.setPairEnabled(address(usdc), address(wSpyx), true);
            amm.setPairEnabled(address(wSpyx), address(usdc), true);
            address[] memory capToks = new address[](1);
            capToks[0] = address(wSpyx);
            uint256[] memory tokCaps = new uint256[](1);
            tokCaps[0] = 10_000e18;
            uint8[] memory capCats = new uint8[](1);
            capCats[0] = 2;
            uint256[] memory catCaps = new uint256[](1);
            catCaps[0] = 2_000_000e18;
            amm.setInventoryCaps(capToks, tokCaps, capCats, catCaps);
            wSpyx.mint(admin, 100e18);
            wSpyx.approve(address(amm), type(uint256).max);
            amm.depositToken(address(wSpyx), 100e18);
            vm.stopPrank();
        }

        // Publish risk, wrappers, and prices for 4 tokens (0=USDC, 1=WETH, 2=SPYx cat2, 3=wSPYx cat2).
        {
            RiskPackInput memory r;
            r.lambda = 50_000;
            r.maxAge = 20;
            r.widenPerBlock = 0;
            r.offsets = new int64[](3);
            r.catSpreads = new uint16[](3);
            r.anchors = new uint8[](3);
            r.anchors[0] = 0;
            r.anchors[1] = 1;
            r.anchors[2] = 2;
            r.covTriangle = new int16[](6);
            r.covTriangle[2] = 400;
            r.covTriangle[5] = 500;
            r.bidSpreads = new uint16[](4);
            r.askSpreads = new uint16[](4);
            r.volumeRates = new uint16[](4);
            for (uint256 i; i < 4; ++i) {
                r.bidSpreads[i] = 500;
                r.askSpreads[i] = 500;
            }
            r.pairSpreads = new uint16[](6);
            bytes memory riskPayload = _packRisk(r);
            bytes memory wrapPayload = _packWrappers(new uint64[](4), new uint8[](4), new uint16[](4), new uint64[](3));
            uint64[] memory prices = new uint64[](4);
            prices[0] = P.encodePrice(1e18);
            prices[1] = P.encodePrice(2000e18);
            prices[2] = P.encodePrice(500e18);
            prices[3] = P.encodePrice(500e18);
            bytes memory pricePayload = _packPrices(++priceSeq, true, 0xff, prices);
            vm.startPrank(updater1);
            amm.pushRiskParams(riskPayload);
            amm.pushWrapperParams(wrapPayload);
            amm.pushPrices(pricePayload);
            vm.stopPrank();
        }

        // Sync SPYx's Page 0 inventory ledger (1000 shares * 1.05 * $500 = $525,000).
        address[] memory syncInv = new address[](1);
        syncInv[0] = address(spyx);
        vm.prank(updater1);
        amm.syncInventory(syncInv);

        uint256 otherUsdBefore = amm.takerPricingContext(address(usdc), address(wSpyx)).settleCaps.otherUsd;
        assertEq(otherUsdBefore, 525_000e18, "1000 shares * 1.05 * $500 = $525,000");

        // 1-for-10 reverse split on SPYx + standalone syncMultipliers -> otherUsd MUST stay $525,000!
        spyx.setMultiplier(0.105e18);
        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory expectedList = new uint256[](1);
        expectedList[0] = 0.105e18;
        vm.prank(updater1);
        amm.syncMultipliers(syncList, expectedList);

        uint256 otherUsdAfter = amm.takerPricingContext(address(usdc), address(wSpyx)).settleCaps.otherUsd;
        assertApproxEqRel(
            otherUsdAfter, otherUsdBefore, 1e14, "shared-category exposure must NOT collapse after syncMultipliers"
        );
    }

    function testXStockTransferDustToleranceExtraAndMissingSharesKeepsExactLedger() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);
        bytes32 poolId = amm.PROP_AMM_POOL_ID();

        // Test extra (+1, +2) and missing (-1, -2) share rounding dust on BOTH makerSwapExactInput
        // AND ERC-7815 exact-output swap, verifying recipient ALWAYS receives >= promised output!
        // Disable execution defenses so makerQuoteExactInput == swap amountOut == tightest minAmountOut.
        S.DefenseConfig memory noDef = amm.getDefenseConfig();
        noDef.enabled = false;
        vm.prank(admin);
        amm.setDefenseConfig(noDef);

        int256[4] memory biases = [int256(1), int256(-1), int256(2), int256(-2)];
        for (uint256 b; b < biases.length; ++b) {
            spyx.setShareBias(biases[b]);

            // 1. Exact-input buy of SPYx: recipient nominal balance increase MUST be >= quoted minAmountOut!
            (uint256 quotedOut,) = amm.makerQuoteExactInput(address(usdc), address(spyx), 500e6);
            uint256 balBefore = spyx.balanceOf(trader);
            vm.prank(trader);
            uint256 actualOut = amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, quotedOut, trader, block.number);
            assertGe(spyx.balanceOf(trader) - balBefore, actualOut, "exact-in recipient must receive >= minAmountOut");
            _assertSpyxLedgerMatchesPhysical();

            // 2. ERC-7815 exact-output buy of 1e18 SPYx: recipient nominal balance increase MUST be >= 1e18!
            balBefore = spyx.balanceOf(trader);
            vm.prank(trader);
            amm.swap(poolId, address(usdc), address(spyx), IERC_LiquidityInterface.OrderSide.Buy, 1e18);
            assertGe(spyx.balanceOf(trader) - balBefore, 1e18, "ERC-7815 exact-out recipient must receive >= specifiedAmount");
            _assertSpyxLedgerMatchesPhysical();

            // 3. Exact-input sell of SPYx: succeeds and ledger matches physical shares!
            vm.prank(trader);
            assertGt(amm.makerSwapExactInput(address(spyx), address(usdc), 1e18, 1, trader, block.number), 0);
            _assertSpyxLedgerMatchesPhysical();
        }

        // Large unexpected discrepancy (+10 / -10 shares at 1.05x, where shareDust == 2) MUST still revert!
        spyx.setShareBias(10);
        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, 1, trader, block.number);

        spyx.setShareBias(-10);
        vm.prank(trader);
        vm.expectRevert("xstock: multiplier stale");
        amm.makerSwapExactInput(address(spyx), address(usdc), 1e18, 1, trader, block.number);

        // At reverse-split multiplier 0.105e18 (shareDust == 20 shares), ±10 shares succeeds AND
        // recipient still receives >= minAmountOut / exact-out!
        spyx.setShareBias(0);
        spyx.setMultiplier(0.105e18);
        address[] memory syncList = new address[](1);
        syncList[0] = address(spyx);
        uint256[] memory expectedList = new uint256[](1);
        expectedList[0] = 0.105e18;
        uint64[] memory revPrices = new uint64[](3);
        revPrices[0] = P.encodePrice(1e18);
        revPrices[1] = P.encodePrice(2000e18);
        revPrices[2] = P.encodePrice(5000e18);
        bytes memory revPayload = _packPrices(++priceSeq, true, 0x3f, revPrices);
        vm.prank(updater1);
        amm.syncMultipliersAndPushPrices(syncList, expectedList, revPayload);

        spyx.setShareBias(-10);
        (uint256 revQuoted,) = amm.makerQuoteExactInput(address(usdc), address(spyx), 500e6);
        uint256 revBalBefore = spyx.balanceOf(trader);
        vm.prank(trader);
        uint256 revOut = amm.makerSwapExactInput(address(usdc), address(spyx), 500e6, revQuoted, trader, block.number);
        assertGe(spyx.balanceOf(trader) - revBalBefore, revOut, "reverse-split exact-in must deliver >= minAmountOut");
        _assertSpyxLedgerMatchesPhysical();

        spyx.setShareBias(10);
        vm.prank(trader);
        assertGt(amm.makerSwapExactInput(address(spyx), address(usdc), 0.1e18, 1, trader, block.number), 0);
        _assertSpyxLedgerMatchesPhysical();
    }

    function _assertSpyxLedgerMatchesPhysical() internal view {
        IPropAMMRegistry.PoolData memory data = amm.getPoolData(0, 20);
        uint256 invWord = data.words[(S.INVENTORY + 1) - 2].value;
        uint256 accountedShares = uint128(invWord);
        assertEq(accountedShares, spyx.sharesOf(address(amm)), "Page 0 shares must match physical sharesOf");
    }

    // -------------------------------------------------------------------------
    // 9. Onchain Borrows: Neverland & Dynamic Euler
    // -------------------------------------------------------------------------

    function testNeverlandAndEulerBorrowsUpdateLendingSequenceAndExposure() public {
        _bootstrapTwoTokenPool();

        // Setup Neverland mock
        MockNeverlandPool nvPool = new MockNeverlandPool();
        MockNeverlandAToken aUsdc = new MockNeverlandAToken();
        MockNeverlandAToken aWeth = new MockNeverlandAToken();
        nvPool.registerAToken(address(usdc), address(aUsdc));
        nvPool.registerAToken(address(weth), address(aWeth));
        weth.mint(address(nvPool), 100e18);

        vm.startPrank(admin);
        amm.configureNeverland(address(nvPool), address(nvPool), address(nvPool), address(usdc));
        address[] memory borrowAssets = new address[](1);
        borrowAssets[0] = address(weth);
        bool[] memory allowed = new bool[](1);
        allowed[0] = true;
        amm.setNeverlandBorrowAssets(borrowAssets, allowed);

        amm.neverlandSupplyCollateral(50_000e6, true);
        assertEq(amm.makerLendingSequence(), 2); // collateral supply preserves net exposure atomically!
        uint256[] memory borrowAmts = new uint256[](1);
        borrowAmts[0] = 10e18;
        amm.neverlandBorrowMany(borrowAssets, borrowAmts);
        assertEq(amm.makerLendingSequence(), 3);
        assertEq(weth.balanceOf(address(amm)), 260e18);

        amm.neverlandRepayMany(borrowAssets, borrowAmts);
        assertEq(amm.makerLendingSequence(), 4);

        // Setup dynamic Euler vaults
        MockEulerEVC evc = new MockEulerEVC();
        MockEulerVault colVault = new MockEulerVault(address(usdc));
        MockEulerVault debtVault = new MockEulerVault(address(weth));
        weth.mint(address(debtVault), 50e18);

        amm.configureEuler(address(evc));
        amm.setEulerVault(address(debtVault), address(colVault), true);
        assertEq(amm.makerLendingSequence(), 5);
        amm.eulerDepositCollateral(address(debtVault), 25_000e6, true);
        assertEq(amm.makerLendingSequence(), 6);
        amm.eulerBorrow(address(debtVault), 5e18);
        assertEq(amm.makerLendingSequence(), 7);
        amm.eulerRepay(address(debtVault), 5e18);
        assertEq(amm.makerLendingSequence(), 8);
        // Full dust-free unwind via type(uint256).max uses ERC-4626 redeem(shares)!
        uint256 withdrawnEuler = amm.eulerWithdrawCollateral(address(debtVault), type(uint256).max);
        assertEq(withdrawnEuler, 25_000e6);
        assertEq(colVault.balanceOf(address(amm)), 0);
        assertEq(amm.makerLendingSequence(), 9);
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 10. Full 20-Token Capacity & Token Retirement Compaction
    // -------------------------------------------------------------------------

    function testMax20TokensAndRetirementCompaction() public {
        address[] memory listed = new address[](20);
        vm.startPrank(admin);
        for (uint8 i; i < 20; ++i) {
            MockERC20 tok = new MockERC20("T", "T", 18);
            listed[i] = address(tok);
            int16[] memory cov = new int16[](uint256(i) + 1);
            cov[i] = 100;
            uint16[] memory ps = new uint16[](i);
            uint8 idx = amm.addNewToken(
                IPropAMMRegistry.NewToken({
                    token: address(tok),
                    decimals: 18,
                    category: i,
                    price: P.encodePrice(10e18),
                    tokenBidSpread: 100,
                    tokenAskSpread: 100,
                    volumeRate: 0,
                    categorySpread: 0,
                    inventory: 0,
                    covariance: cov,
                    pairSpreads: ps
                })
            );
            assertEq(idx, i);
        }
        assertEq(amm.maxIndex(), 19);

        // 21st token must revert
        MockERC20 overflowTok = new MockERC20("OVER", "OVER", 18);
        int16[] memory cov21 = new int16[](21);
        uint16[] memory ps20 = new uint16[](20);
        vm.expectRevert("maker: token limit");
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(overflowTok),
                decimals: 18,
                category: 20,
                price: P.encodePrice(10e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov21,
                pairSpreads: ps20
            })
        );

        // Enable token 19 and pair (0, 19), then pause and retire token 5 -> token 19 moves into index 5!
        amm.setTokenEnabled(listed[0], true);
        amm.setTokenEnabled(listed[19], true);
        amm.setPairEnabled(listed[0], listed[19], true);
        amm.setPaused(true);
        amm.retireToken(listed[5]);
        vm.stopPrank();

        (uint8 movedIdx, bool exists) = amm.getTokenIndex(listed[19]);
        assertTrue(exists);
        assertEq(movedIdx, 5);
        assertTrue(amm.isTokenEnabled(listed[19]));
        assertTrue(amm.isPairEnabled(listed[0], listed[19]));
        assertTrue(amm.isPairEnabled(listed[19], listed[0]));

        IPropAMMRegistry.PoolData memory data = amm.getPoolData(0, 20);
        assertEq(data.tokenCount, 19);
        assertEq(data.words.length, 126);
    }

    // -------------------------------------------------------------------------
    // 11. Cross-Language Rust <-> Solidity Wire v9 Parity Gate
    // -------------------------------------------------------------------------

    function testRustWireV9VectorsAcceptedBySolidity() public {
        // List USDC (0) and WETH (1) so registryGeneration becomes 3 (1 init + 2 adds).
        int16[] memory cov0 = new int16[](1);
        uint16[] memory ps0 = new uint16[](0);
        int16[] memory cov1 = new int16[](2);
        cov1[1] = 1000;
        uint16[] memory ps1 = new uint16[](1);
        ps1[0] = 500;

        vm.startPrank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(usdc),
                decimals: 6,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov0,
                pairSpreads: ps0
            })
        );
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(weth),
                decimals: 18,
                category: 1,
                price: P.encodePrice(2000e18),
                tokenBidSpread: 200,
                tokenAskSpread: 200,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov1,
                pairSpreads: ps1
            })
        );
        assertEq(amm.registryGeneration(), 3);

        address[] memory toks = new address[](2);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        uint256[] memory tCaps = new uint256[](2);
        tCaps[0] = 10_000_000e6;
        tCaps[1] = 10_000e18;
        uint8[] memory cats = new uint8[](2);
        cats[0] = 0;
        cats[1] = 1;
        uint256[] memory cCaps = new uint256[](2);
        cCaps[0] = 10_000_000e18;
        cCaps[1] = 20_000_000e18;
        amm.setInventoryCaps(toks, tCaps, cats, cCaps);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        usdc.mint(address(amm), 500_000e6);
        weth.mint(address(amm), 250e18);
        usdc.mint(trader, 10_000e6);
        vm.prank(trader);
        usdc.approve(address(amm), type(uint256).max);

        // Exact hex payloads produced by `prop-amm-core::wire` Rust tests:
        bytes memory rustRisk =
            hex"00000000000000000001000000030000000000000000003214000001f4020209"
            hex"0000000000000000000000200c9fffffffffeced300000000000000000000000"
            hex"00000000000000000000000000000000000000000000000000003e8000000000"
            hex"0000000000000000000000000000000000000000001900c800c8000000640064"
            hex"00000000000000000000000000000000000000000000000000000000000001f4";
        bytes memory rustWrappers =
            hex"0000000000000000000000000000000000000000000000010000000300020209"
            hex"000000000000000000000000000010001c6bf526340000000000000000000000"
            hex"0000000000000000000000000000000000000000000000000000000000000000";
        bytes memory rustPrices =
            hex"000000000000000000000000000007da000000061204000000000000001f0001"
            hex"000000000000000000000000000000000d470de4df820000102386f26fc10000";

        vm.startPrank(updater1);
        amm.pushRiskParams(rustRisk);
        amm.pushWrapperParams(rustWrappers);
        amm.pushPrices(rustPrices);
        vm.stopPrank();

        assertTrue(amm.isPairReady(address(usdc), address(weth)));
        vm.prank(trader);
        uint256 out = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
        assertGt(out, 0.99e18);
        assertLt(out, 1.0e18);
    }

    // -------------------------------------------------------------------------
    // 12. Regression: depositToken & syncInventory Enforce Category Caps
    // -------------------------------------------------------------------------

    function testDepositTokenAndSyncInventoryEnforceCategoryCap() public {
        _bootstrapTwoTokenPool();
        MockERC20 usdt = new MockERC20("Tether USD", "USDT", 6);

        // Register USDT in category 0 (same stablecoin category as USDC)
        uint16[] memory ps2 = new uint16[](2);
        ps2[0] = 100;
        ps2[1] = 500;
        vm.startPrank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(usdt),
                decimals: 6,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](0),
                pairSpreads: ps2
            })
        );

        // Category 0 cap = $600,000; pool already has $500,000 USDC
        address[] memory toks = new address[](3);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        toks[2] = address(usdt);
        uint256[] memory tCaps = new uint256[](3);
        tCaps[0] = 10_000_000e6;
        tCaps[1] = 10_000e18;
        tCaps[2] = 10_000_000e6;
        uint8[] memory cats = new uint8[](2);
        cats[0] = 0;
        cats[1] = 1;
        uint256[] memory cCaps = new uint256[](2);
        cCaps[0] = 600_000e18;
        cCaps[1] = 20_000_000e18;
        amm.setInventoryCaps(toks, tCaps, cats, cCaps);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);

        // Deposit $150,000 USDT via supported depositToken path -> total cat 0 = $650,000 > $600,000 cap!
        usdt.mint(admin, 150_000e6);
        usdt.approve(address(amm), 150_000e6);
        amm.depositToken(address(usdt), 150_000e6);
        vm.stopPrank();

        // Publish risk/wrapper/prices for 3 tokens
        RiskPackInput memory r;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](2);
        r.catSpreads = new uint16[](2);
        r.anchors = new uint8[](2);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.covTriangle = new int16[](3);
        r.covTriangle[2] = 1000;
        r.bidSpreads = new uint16[](3);
        r.askSpreads = new uint16[](3);
        r.volumeRates = new uint16[](3);
        r.pairSpreads = new uint16[](3);
        uint64[] memory prices = new uint64[](3);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2000e18);
        prices[2] = P.encodePrice(1e18);

        bytes memory rp = _packRisk(r);
        bytes memory wp = _packWrappers(new uint64[](3), new uint8[](3), new uint16[](3), new uint64[](2));
        bytes memory pp = _packPrices(++priceSeq, true, 0x3f, prices);
        vm.startPrank(updater1);
        amm.pushRiskParams(rp);
        amm.pushWrapperParams(wp);
        amm.pushPrices(pp);
        vm.stopPrank();

        // Category 0 is at $650,000 > $600,000 cap -> accepting $10,000 more USDC MUST revert!
        vm.expectRevert();
        amm.makerQuoteExactInput(address(usdc), address(weth), 10_000e6);

        // Now verify syncInventory also reconciles direct transfers (e.g. withdraw USDT, mint directly, sync)
        vm.prank(admin);
        amm.withdrawToken(address(usdt), 150_000e6);
        (uint256 okOut,) = amm.makerQuoteExactInput(address(usdc), address(weth), 10_000e6);
        assertGt(okOut, 0);

        usdt.mint(address(amm), 150_000e6);
        address[] memory syncList = new address[](1);
        syncList[0] = address(usdt);
        vm.prank(updater1);
        amm.syncInventory(syncList);

        vm.expectRevert();
        amm.makerQuoteExactInput(address(usdc), address(weth), 10_000e6);
    }

    // -------------------------------------------------------------------------
    // 13. Regression: Replay & Reordering Guards (Prices, Risk, Wrappers)
    // -------------------------------------------------------------------------

    function testDelayedPriceAndOutOfOrderRiskAndWrapperRejected() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        // Build a price payload valid only through block.number + 3
        uint64[] memory prices = new uint64[](2);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2050e18);
        bytes memory expiringPrice = _packPricesWithExpiry(++priceSeq, true, 0x0f, uint32(block.number + 3), prices);

        // Advance 100 blocks -> market expires AND delayed tx cannot revive it!
        vm.roll(block.number + 100);
        assertFalse(amm.isPairReady(address(usdc), address(weth)));
        vm.prank(updater1);
        vm.expectRevert("maker: expired price tx");
        amm.pushPrices(expiringPrice);

        // Risk sequence monotonicity: apply seq N+2 first, then older seq N+1 MUST revert!
        RiskPackInput memory rNew;
        rNew.maxAge = 20;
        rNew.widenPerBlock = 50;
        rNew.offsets = new int64[](2);
        rNew.offsets[1] = -99_000_000;
        rNew.catSpreads = new uint16[](2);
        rNew.anchors = new uint8[](2);
        rNew.anchors[0] = 0;
        rNew.anchors[1] = 1;
        rNew.covTriangle = new int16[](3);
        rNew.covTriangle[2] = 1000;
        rNew.bidSpreads = new uint16[](2);
        rNew.askSpreads = new uint16[](2);
        rNew.volumeRates = new uint16[](2);
        rNew.pairSpreads = new uint16[](1);

        RiskPackInput memory rOld = rNew;
        rOld.offsets = new int64[](2);
        rOld.offsets[1] = -7_000_000;

        uint32 curRiskSeq = amm.riskSequence();
        bytes memory payloadOld = _packRiskWithSeq(rOld, curRiskSeq + 1);
        bytes memory payloadNew = _packRiskWithSeq(rNew, curRiskSeq + 2);
        vm.startPrank(updater1);
        amm.pushRiskParams(payloadNew);
        vm.expectRevert("maker: stale risk seq");
        amm.pushRiskParams(payloadOld);

        // Wrapper sequence monotonicity: seq M+2 first, then M+1 MUST revert!
        uint32 curWrapSeq = amm.wrapperSequence();
        bytes memory wOld =
            _packWrappersWithSeq(new uint64[](2), new uint8[](2), new uint16[](2), new uint64[](2), curWrapSeq + 1);
        bytes memory wNew =
            _packWrappersWithSeq(new uint64[](2), new uint8[](2), new uint16[](2), new uint64[](2), curWrapSeq + 2);
        amm.pushWrapperParams(wNew);
        vm.expectRevert("maker: stale wrapper seq");
        amm.pushWrapperParams(wOld);
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 14. Regression: Per-Token Readiness Gates New Token Without Halting Live Pairs
    // -------------------------------------------------------------------------

    function testNewTokenGatedByPerTokenReadinessWithoutHaltingExistingPairs() public {
        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);

        // Add 3rd token (SPYx) and immediately enable it BEFORE risk/wrappers are republished
        int16[] memory cov2 = new int16[](3);
        cov2[2] = 500;
        uint16[] memory ps2 = new uint16[](2);
        amm.addNewTokenWithRebasing(
            IPropAMMRegistry.NewToken({
                token: address(spyx),
                decimals: 18,
                category: 2,
                price: P.encodePrice(500e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: cov2,
                pairSpreads: ps2
            }),
            true
        );
        amm.setTokenEnabled(address(spyx), true);
        amm.setPairEnabled(address(usdc), address(spyx), true);
        vm.stopPrank();
        spyx.mintShares(address(amm), 1000e18);

        // Push ONLY prices for 3 tokens (no risk/wrappers yet for token 2)
        uint64[] memory prices = new uint64[](3);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2000e18);
        prices[2] = P.encodePrice(500e18);
        bytes memory pp = _packPrices(++priceSeq, true, 0x3f, prices);
        vm.prank(updater1);
        amm.pushPrices(pp);

        // Existing USDC <-> WETH pair STILL quotes with zero downtime!
        assertTrue(amm.isPairReady(address(usdc), address(weth)));
        (uint256 ethOut,) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        assertGt(ethOut, 0);

        // New USDC <-> SPYx pair MUST stay unavailable until BOTH risk & wrappers are published!
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        vm.expectRevert("maker: risk uninitialized");
        amm.makerQuoteExactInput(address(usdc), address(spyx), 500e6);

        // Publish risk ONLY -> still not ready (wrapper missing for token 2)
        RiskPackInput memory r;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](3);
        r.catSpreads = new uint16[](3);
        r.anchors = new uint8[](3);
        r.anchors[0] = 0;
        r.anchors[1] = 1;
        r.anchors[2] = 2;
        r.covTriangle = new int16[](6);
        r.covTriangle[2] = 1000;
        r.covTriangle[5] = 500;
        r.bidSpreads = new uint16[](3);
        r.askSpreads = new uint16[](3);
        r.volumeRates = new uint16[](3);
        r.pairSpreads = new uint16[](3);
        bytes memory rp = _packRisk(r);
        bytes memory wp = _packWrappers(new uint64[](3), new uint8[](3), new uint16[](3), new uint64[](3));

        vm.startPrank(updater1);
        amm.pushRiskParams(rp);
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
        amm.pushWrapperParams(wp);
        vm.stopPrank();

        // Now SPYx is ready and quotes!
        assertTrue(amm.isPairReady(address(usdc), address(spyx)));
        (uint256 spyxOut,) = amm.makerQuoteExactInput(address(usdc), address(spyx), 500e6);
        assertGt(spyxOut, 0);
    }

    // -------------------------------------------------------------------------
    // 15. Regression: Euler Deactivation Guard & Borrow Pause Unwind
    // -------------------------------------------------------------------------

    function testEulerDeactivationBlockedWhileDebtLiveAndBorrowPauseAllowsRepay() public {
        _bootstrapTwoTokenPool();
        MockEulerEVC evc = new MockEulerEVC();
        MockEulerVault colVault = new MockEulerVault(address(usdc));
        MockEulerVault debtVault = new MockEulerVault(address(weth));
        weth.mint(address(debtVault), 50e18);

        vm.startPrank(admin);
        amm.configureEuler(address(evc));
        amm.setEulerVault(address(debtVault), address(colVault), true);
        amm.eulerDepositCollateral(address(debtVault), 25_000e6, true);
        amm.eulerBorrow(address(debtVault), 5e18);

        // Cannot remove vault while debt is live!
        vm.expectRevert("lending: euler debt nonzero");
        amm.setEulerVault(address(debtVault), address(colVault), false);

        // Pause new borrows while keeping vault visible and repayable!
        amm.setEulerVaultBorrowPaused(address(debtVault), true);
        assertEq(amm.getEulerVaults().length, 1);

        vm.expectRevert("euler vault borrow paused");
        amm.eulerBorrow(address(debtVault), 1e18);

        // Repayment and collateral withdrawal still work while borrow-paused!
        amm.eulerRepay(address(debtVault), 5e18);

        // Still blocked until collateral is withdrawn too
        vm.expectRevert("lending: euler collateral nonzero");
        amm.setEulerVault(address(debtVault), address(colVault), false);

        amm.eulerWithdrawCollateral(address(debtVault), 25_000e6);
        amm.setEulerVault(address(debtVault), address(colVault), false);
        assertEq(amm.getEulerVaults().length, 0);
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 16. Regression: xStock Withdrawal Across Rebase Preserves Exact Share Ledger
    // -------------------------------------------------------------------------

    function testXStockWithdrawAcrossRebaseKeepsExactShareLedger() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);
        assertEq(spyx.sharesOf(address(amm)), 1000e18);

        // Rebase multiplier from 1.05 to 1.20 BEFORE syncMultipliers runs
        spyx.setMultiplier(1.2e18);

        // Admin withdraws 120 token units (= 100 shares at actual 1.20 multiplier -> 900 actual shares left)
        vm.prank(admin);
        amm.withdrawToken(address(spyx), 120e18);

        uint256 actualShares = spyx.sharesOf(address(amm));
        assertEq(actualShares, 900e18);

        // Verify accounted inventory in Page 0 matches exact physical shares (900e18), NOT ~885.714e18!
        IPropAMMRegistry.PoolData memory data = amm.getPoolData(0, 20);
        // Token 2 is at INVENTORY slot = S.INVENTORY + 1 (low 128 bits), word index = (S.INVENTORY + 1) - 2
        uint256 invWord = data.words[(S.INVENTORY + 1) - 2].value;
        uint256 accountedShares = uint128(invWord);
        assertEq(accountedShares, actualShares);
    }

    // -------------------------------------------------------------------------
    // 17. Regression: Sparse High-Bit Pair Premium (0x8000) & Lossless Events
    // -------------------------------------------------------------------------

    function testSparseHighBitPairSpreadNoZeroCollisionAndUniquePoolIds() public {
        // Two proxies from the same factory must have distinct poolIds!
        (address secondProxy,) = factory.deployPropAMM(updater2, "Sparse Test PropAMM");
        assertTrue(amm.PROP_AMM_POOL_ID() != PropAMM(payable(secondProxy)).PROP_AMM_POOL_ID());

        // List 7 tokens with zero premiums except pair (0, 6) = 32768 (0x8000 = 327.68 bps).
        // Under 15-fields/word packing, bit 255 is never used so ZERO sentinel collision is impossible!
        vm.startPrank(admin);
        for (uint8 i; i < 7; ++i) {
            MockERC20 tok = new MockERC20("T", "T", 18);
            int16[] memory cov = new int16[](uint256(i) + 1);
            uint16[] memory ps = new uint16[](i);
            if (i == 6) ps[0] = 0x8000; // 327.68 bps on pair (0, 6)
            amm.addNewToken(
                IPropAMMRegistry.NewToken({
                    token: address(tok),
                    decimals: 18,
                    category: i,
                    price: P.encodePrice(1e18),
                    tokenBidSpread: 0,
                    tokenAskSpread: 0,
                    volumeRate: 0,
                    categorySpread: 0,
                    inventory: 0,
                    covariance: cov,
                    pairSpreads: ps
                })
            );
        }
        vm.stopPrank();

        // Also test pushing 0x8000 on pair (0, 6) via pushRiskParams
        RiskPackInput memory r;
        r.maxAge = 20;
        r.widenPerBlock = 50;
        r.offsets = new int64[](7);
        r.catSpreads = new uint16[](7);
        r.anchors = new uint8[](7);
        for (uint8 i; i < 7; ++i) {
            r.anchors[i] = i;
        }
        r.covTriangle = new int16[](28);
        r.bidSpreads = new uint16[](7);
        r.askSpreads = new uint16[](7);
        r.volumeRates = new uint16[](7);
        r.pairSpreads = new uint16[](21);
        r.pairSpreads[15] = 0x8000; // unordered pair (0, 6)
        bytes memory rp = _packRisk(r);
        vm.prank(updater1);
        amm.pushRiskParams(rp);

        // Verify MakerTokenAddedDetails emits distinct logs for different initial prices/pair spreads
        MockERC20 tok8 = new MockERC20("T8", "T8", 18);
        uint256 snap = vm.snapshotState();
        uint16[] memory psA = new uint16[](7);
        psA[0] = 100;
        vm.recordLogs();
        vm.prank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(tok8),
                decimals: 18,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](0),
                pairSpreads: psA
            })
        );
        Vm.Log[] memory logsA = vm.getRecordedLogs();

        vm.revertToState(snap);
        uint16[] memory psB = new uint16[](7);
        psB[0] = 900;
        vm.recordLogs();
        vm.prank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(tok8),
                decimals: 18,
                category: 0,
                price: P.encodePrice(2e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](0),
                pairSpreads: psB
            })
        );
        Vm.Log[] memory logsB = vm.getRecordedLogs();

        bytes32 hashA = keccak256(abi.encode(logsA[logsA.length - 1].data));
        bytes32 hashB = keccak256(abi.encode(logsB[logsB.length - 1].data));
        assertTrue(hashA != hashB, "MakerTokenAddedDetails must distinguish different initial prices/spreads");

        // Also verify different tokenBidSpread/tokenAskSpread/volumeRate emit distinct tokenWord logs
        vm.revertToState(snap);
        vm.recordLogs();
        vm.prank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(tok8),
                decimals: 18,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 250,
                tokenAskSpread: 350,
                volumeRate: 75,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](0),
                pairSpreads: psA
            })
        );
        Vm.Log[] memory logsC = vm.getRecordedLogs();
        bytes32 hashC = keccak256(abi.encode(logsC[logsC.length - 1].data));
        assertTrue(hashA != hashC, "MakerTokenAddedDetails must distinguish tokenBidSpread/tokenAskSpread/volumeRate");
    }

    // -------------------------------------------------------------------------
    // 18. Regression: Failed FastLane Composite Taker Reverts & Pays Zero Bid
    // -------------------------------------------------------------------------

    function testFastLaneCompositeRevertsAndPaysZeroBidWhenTakerFails() public {
        _bootstrapTwoTokenPool();

        MockUserTaker taker = new MockUserTaker(admin, address(amm));
        vm.prank(admin);
        amm.setTakerContract(address(taker));

        // Fund AMM with 10 native MON so bid payment would succeed if not reverted
        vm.deal(address(amm), 10 ether);
        uint256 auctionBefore = address(auction).balance;
        uint256 ammBefore = address(amm).balance;
        uint16 seqBefore = uint16(amm.getPoolData(0, 20).words[0].value >> S.SEQUENCE_SHIFT);

        uint64[] memory newPrices = new uint64[](2);
        newPrices[0] = P.encodePrice(1e18);
        newPrices[1] = P.encodePrice(2200e18);
        bytes memory packedPrices = _packPrices(++priceSeq, true, 0x0f, newPrices);
        address[] memory touched = new address[](1);
        touched[0] = address(usdc);
        bytes memory revertingTaker = abi.encodeCall(MockUserTaker.executeRevertingArb, ());
        bytes memory compositeCall =
            abi.encodeCall(PropAMM.executeTakerWithPrices, (touched, revertingTaker, packedPrices, 500_000));

        // FastLane bid of 3 MON: taker leg fails -> entire composite MUST revert, paying 0 MON to auction!
        (bool flOk,) = auction.relay(address(amm), updater1, 3 ether, compositeCall);
        assertFalse(flOk, "FastLane composite must fail when taker leg reverts");
        assertEq(address(auction).balance, auctionBefore, "auction must receive 0 MON when taker fails");
        assertEq(address(amm).balance, ammBefore, "AMM must retain full MON balance");
        assertEq(
            uint16(amm.getPoolData(0, 20).words[0].value >> S.SEQUENCE_SHIFT),
            seqBefore,
            "price update must roll back with failed FastLane bid"
        );

        // Direct non-bid call: price update is still allowed to stand alone even if taker leg fails.
        vm.prank(updater1);
        (bool priceOk, bool takerOk,) = amm.executeTakerWithPrices(touched, revertingTaker, packedPrices, 500_000);
        assertTrue(priceOk, "direct composite may land prices if taker fails");
        assertFalse(takerOk);
        assertEq(uint16(amm.getPoolData(0, 20).words[0].value >> S.SEQUENCE_SHIFT), seqBefore + 1);
    }

    // -------------------------------------------------------------------------
    // 19. Regression: Token Retirement Preserves Surviving Token Prices
    // -------------------------------------------------------------------------

    function testRetirementPreservesSurvivingPricesAndZeroesRetiredSlot() public {
        _bootstrapTwoTokenPool();
        _addSpyxAndPublish3Tokens(0);

        // Remember USDC (index 0, $1) and SPYx (index 2, $500) packed prices before retiring WETH (index 1).
        IPropAMMRegistry.PoolData memory beforeData = amm.getPoolData(0, 20);
        uint256 priceSlotBefore = beforeData.words[S.PRICE - 2].value;
        uint64 usdcPriceBefore = uint64(priceSlotBefore);
        uint64 spyxPriceBefore = uint64(priceSlotBefore >> 128);
        assertGt(usdcPriceBefore, 0);
        assertGt(spyxPriceBefore, 0);

        // Drain WETH and retire index 1 -> SPYx (last=2) compacts into index 1!
        vm.startPrank(admin);
        amm.setPaused(true);
        amm.withdrawToken(address(weth), weth.balanceOf(address(amm)));
        amm.retireToken(address(weth));
        vm.stopPrank();

        IPropAMMRegistry.PoolData memory afterData = amm.getPoolData(0, 20);
        assertEq(afterData.tokenCount, 2);
        uint256 priceSlotAfter = afterData.words[S.PRICE - 2].value;
        assertEq(uint64(priceSlotAfter), usdcPriceBefore, "USDC price at index 0 must be preserved");
        assertEq(uint64(priceSlotAfter >> 64), spyxPriceBefore, "SPYx price must compact from index 2 into index 1");
        assertEq(uint64(priceSlotAfter >> 128), 0, "retired last slot price must be zeroed");

        // Pool must still refuse swaps until risk/wrapper/prices are republished!
        assertFalse(amm.isPairReady(address(usdc), address(spyx)));
    }

    // -------------------------------------------------------------------------
    // 20. Security: Least-Privilege gasRefiller Role (Admin Key Stays Cold)
    // -------------------------------------------------------------------------

    function testGasRefillerRoleCanOnlyRefillApprovedUpdatersAndMaintainReserve() public {
        _bootstrapTwoTokenPool();
        address refiller = makeAddr("gasRefiller");

        vm.startPrank(admin);
        amm.setUpdater(updater2, true);
        amm.setGasRefiller(refiller);
        amm.setNativeBidReserveFloor(5 ether);
        amm.setNativeBidReserveTarget(10 ether);
        vm.stopPrank();

        // Seed PropAMM with 7 MON native (2 MON excess above 5 MON floor) + 20 WMON
        vm.deal(address(amm), 7 ether);
        vm.deal(address(this), 20 ether);
        wmon.deposit{value: 20 ether}();
        wmon.transfer(address(amm), 20 ether);

        uint256 u1Before = updater1.balance;
        uint256 u2Before = updater2.balance;

        address[] memory recips = new address[](2);
        recips[0] = updater1;
        recips[1] = updater2;
        uint256[] memory amts = new uint256[](2);
        amts[0] = 4 ether;
        amts[1] = 3 ether;

        // Non-refiller cannot call refillUpdaters
        vm.prank(updater1);
        vm.expectRevert("propamm: not gas refiller");
        amm.refillUpdaters(recips, amts, 5 ether);

        // gasRefiller atomically unwraps 5 WMON + uses 2 MON excess to fund updater1 (4) + updater2 (3), keeping 5 MON floor!
        vm.prank(refiller);
        amm.refillUpdaters(recips, amts, 5 ether);
        assertEq(updater1.balance, u1Before + 4 ether);
        assertEq(updater2.balance, u2Before + 3 ether);
        assertEq(address(amm).balance, 5 ether);
        assertEq(wmon.balanceOf(address(amm)), 15 ether);

        // gasRefiller CANNOT send MON to a non-updater (including itself!)
        address[] memory badRecips = new address[](1);
        badRecips[0] = refiller;
        uint256[] memory badAmts = new uint256[](1);
        badAmts[0] = 1 ether;
        vm.prank(refiller);
        vm.expectRevert("propamm: recipient not updater");
        amm.refillUpdaters(badRecips, badAmts, 1 ether);

        // gasRefiller CANNOT dip below nativeBidReserveFloor
        address[] memory oneRecip = new address[](1);
        oneRecip[0] = updater1;
        uint256[] memory tooMuch = new uint256[](1);
        tooMuch[0] = 1 ether;
        vm.prank(refiller);
        vm.expectRevert("propamm: native floor");
        amm.refillUpdaters(oneRecip, tooMuch, 0);

        // gasRefiller CAN unwrap WMON up to nativeBidReserveTarget (10 MON) inside PropAMM
        vm.prank(refiller);
        uint256 unwrapped = amm.maintainNativeReserve();
        assertEq(unwrapped, 5 ether);
        assertEq(address(amm).balance, 10 ether);
        assertEq(wmon.balanceOf(address(amm)), 10 ether);

        // gasRefiller CANNOT call admin-only token/withdraw/taker/caps methods
        vm.startPrank(refiller);
        vm.expectRevert("propamm: not admin");
        amm.withdrawToken(address(usdc), 1);
        vm.expectRevert("propamm: not admin");
        amm.withdrawEth(1);
        vm.expectRevert("propamm: not admin");
        amm.setTakerContract(refiller);
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 21. Security: Least-Privilege lendingManager & Admin-Only setInventoryCaps
    // -------------------------------------------------------------------------

    function testLendingManagerRoleAndAdminOnlyInventoryCaps() public {
        _bootstrapTwoTokenPool();
        address lendMgr = makeAddr("lendingManager");

        // Hot updater EOA MUST NOT be able to raise inventory caps!
        address[] memory toks = new address[](1);
        toks[0] = address(usdc);
        uint256[] memory tCaps = new uint256[](1);
        tCaps[0] = type(uint256).max;
        vm.prank(updater1);
        vm.expectRevert("propamm: not admin");
        amm.setInventoryCaps(toks, tCaps, new uint8[](0), new uint256[](0));

        // Admin configures Neverland + Euler vaults and delegates execution to lendingManager
        MockNeverlandPool nvPool = new MockNeverlandPool();
        MockNeverlandAToken aUsdc = new MockNeverlandAToken();
        MockNeverlandAToken aWeth = new MockNeverlandAToken();
        nvPool.registerAToken(address(usdc), address(aUsdc));
        nvPool.registerAToken(address(weth), address(aWeth));
        weth.mint(address(nvPool), 100e18);

        MockEulerEVC evc = new MockEulerEVC();
        MockEulerVault colVault = new MockEulerVault(address(usdc));
        MockEulerVault debtVault = new MockEulerVault(address(weth));
        weth.mint(address(debtVault), 50e18);

        address[] memory borrowAssets = new address[](1);
        borrowAssets[0] = address(weth);
        bool[] memory allowed = new bool[](1);
        allowed[0] = true;

        vm.startPrank(admin);
        amm.configureNeverland(address(nvPool), address(nvPool), address(nvPool), address(usdc));
        amm.setNeverlandBorrowAssets(borrowAssets, allowed);
        amm.configureEuler(address(evc));
        amm.setEulerVault(address(debtVault), address(colVault), true);
        amm.setLendingManager(lendMgr);
        vm.stopPrank();

        // lendingManager can execute borrows/repays/collateral against whitelisted venues
        uint256[] memory borrowAmts = new uint256[](1);
        borrowAmts[0] = 5e18;
        vm.startPrank(lendMgr);
        amm.neverlandSupplyCollateral(25_000e6, true);
        amm.neverlandBorrowMany(borrowAssets, borrowAmts);
        amm.neverlandRepayMany(borrowAssets, borrowAmts);
        amm.neverlandWithdrawCollateral(25_000e6);
        amm.eulerDepositCollateral(address(debtVault), 25_000e6, true);
        amm.eulerBorrow(address(debtVault), 3e18);
        amm.eulerRepay(address(debtVault), 3e18);
        amm.eulerWithdrawCollateral(address(debtVault), 25_000e6);

        // lendingManager CANNOT change vaults, configure venues, or withdraw tokens!
        vm.expectRevert("propamm: not admin");
        amm.setEulerVault(address(debtVault), address(colVault), false);
        vm.expectRevert("propamm: not admin");
        amm.withdrawToken(address(usdc), 1);
        vm.stopPrank();
    }

    // -------------------------------------------------------------------------
    // 22. Factory CREATE2 Salt Scoped to Caller (No Salt Front-Running)
    // -------------------------------------------------------------------------

    function testFactoryCreate2SaltScopedToSender() public {
        bytes32 salt = keccak256("same-salt");
        vm.prank(updater1);
        (address p1,) =
            factory.deployPropAMMWithConfig(updater1, "Pool One", address(wmon), address(auction), salt);
        vm.prank(updater2);
        (address p2,) =
            factory.deployPropAMMWithConfig(updater2, "Pool Two", address(wmon), address(auction), salt);
        assertTrue(p1 != p2 && p1 != address(0) && p2 != address(0));
    }

    // -------------------------------------------------------------------------
    // 23. Onchain Shadow Mode (Live Price Updates + Simulated Swaps, Zero Real Trades)
    // -------------------------------------------------------------------------

    function testOnchainShadowModeAllowsValuationUpdatesAndSimulatedSwapsWhileBlockingAllTrades() public {
        _bootstrapTwoTokenPool();

        // Even BEFORE tokens/pairs are enabled, shadowSimulateSwap works and reports pairEnabled == false!
        PropAMMQuoteCache.ShadowSwapResult memory preEnable =
            amm.shadowSimulateSwap(address(usdc), address(weth), 1_000e6);
        assertGt(preEnable.amountOut, 0);
        assertFalse(preEnable.pairEnabled);

        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        // Capture baseline live quote BEFORE shadow mode
        (uint256 liveOutBefore,) = amm.makerQuoteExactInput(address(usdc), address(weth), 1_000e6);
        assertGt(liveOutBefore, 0);
        assertEq(preEnable.amountOut, liveOutBefore);

        // Register mock taker contract so we also verify taker execution is locked in shadow mode
        MockUserTaker userTaker = new MockUserTaker(admin, address(amm));
        vm.startPrank(admin);
        amm.setTakerContract(address(userTaker));
        amm.setShadowMode(true);
        vm.stopPrank();
        assertTrue(amm.shadowMode());

        // 1. ALL external swaps and aggregator quote entrypoints MUST revert cleanly in shadow mode!
        usdc.mint(trader, 5_000e6);
        vm.startPrank(trader);
        usdc.approve(address(amm), type(uint256).max);
        vm.expectRevert("propamm: shadow mode");
        amm.makerQuoteExactInput(address(usdc), address(weth), 1_000e6);
        vm.expectRevert("propamm: shadow mode");
        amm.makerSwapExactInput(address(usdc), address(weth), 1_000e6, 0, trader, block.number + 60);
        vm.expectRevert("propamm: shadow mode");
        amm.swapWithExtraFees(address(usdc), address(weth), 1_000e6, 0, block.timestamp + 60, 0, address(0));
        bytes32 poolId = amm.PROP_AMM_POOL_ID();
        vm.expectRevert(abi.encodeWithSelector(IERC_LiquidityInterface.Unavailable.selector, "shadow mode"));
        amm.swap(poolId, address(usdc), address(weth), IERC_LiquidityInterface.OrderSide.Sell, 1_000e6);
        uint256[] memory probeAmts = new uint256[](1);
        probeAmts[0] = 1_000e6;
        vm.expectRevert(abi.encodeWithSelector(IERC_LiquidityInterface.Unavailable.selector, "shadow mode"));
        amm.price(poolId, address(usdc), address(weth), probeAmts);
        vm.stopPrank();

        // 2. Taker execution & taker borrow callbacks MUST revert in shadow mode!
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);
        bytes memory arbCall = abi.encodeCall(MockUserTaker.executeMockArb, (address(usdc), 1_000e6, address(weth), 1e18));
        vm.prank(updater1);
        vm.expectRevert("propamm: shadow mode");
        amm.executeTaker(touched, arbCall);

        // 3. Valuation updates (pushPrices) MUST keep working normally onchain in shadow mode!
        uint64[] memory newPrices = new uint64[](2);
        newPrices[0] = P.encodePrice(1e18);
        newPrices[1] = P.encodePrice(2_500e18);
        bytes memory updatedPrices = _packPrices(2, true, 0x0f, newPrices);
        vm.prank(updater1);
        amm.pushPrices(updatedPrices);

        // 4. Onchain simulated swaps (`shadowQuoteExactInput` & `shadowSimulateSwap`) AND `takerPricingContext`
        //    MUST work live against the newly posted $2,500 WETH valuation!
        (uint256 shadowOut, uint256 shadowBlk) = amm.shadowQuoteExactInput(address(usdc), address(weth), 1_000e6);
        assertEq(shadowBlk, block.number);
        assertLt(shadowOut, liveOutBefore, "shadow quote must reflect updated $2,500 WETH valuation");
        assertApproxEqRel(shadowOut, 0.4e18, 0.02e18);

        PropAMMQuoteCache.ShadowSwapResult memory sim = amm.shadowSimulateSwap(address(usdc), address(weth), 1_000e6);
        assertEq(sim.amountOut, shadowOut);
        assertTrue(sim.shadowModeActive);
        assertTrue(sim.pairEnabled);
        assertTrue(sim.passesQuoteCaps);
        assertTrue(sim.passesSettleCaps);

        // `takerPricingContext` stays callable as view so PropAMMMooseTaker.estimateIdealVolume works in shadow mode!
        PropAMMQuoteCache.TakerPricingContext memory tctx = amm.takerPricingContext(address(usdc), address(weth));
        assertEq(tctx.postedBlock, block.number);

        // 5. Turning shadow mode OFF immediately restores live quoting & swapping matching shadowOut exactly!
        vm.prank(admin);
        amm.setShadowMode(false);
        assertFalse(amm.shadowMode());
        (uint256 liveOutAfter,) = amm.makerQuoteExactInput(address(usdc), address(weth), 1_000e6);
        assertEq(liveOutAfter, shadowOut, "live quote must match shadowSimulateSwap bit-for-bit");
    }

    function testMockFastLaneAuctionRevertsSubframeAndEmitsRelayBidFailedOnFalse() public {
        _bootstrapTwoTokenPool();

        // Build an expired pushPrices call that causes `fastLaneCall` to return `(false, reason)`.
        uint64[] memory prices = new uint64[](2);
        prices[0] = P.encodePrice(1e18);
        prices[1] = P.encodePrice(2_100e18);
        bytes memory expiredPayload =
            _packPricesWithExpiry(++priceSeq, true, 0x0f, uint32(block.number - 1), prices);
        bytes memory pushCall = abi.encodeCall(PropAMM.pushPrices, (expiredPayload));

        vm.deal(updater1, 5 ether);
        uint256 callerBefore = updater1.balance;
        uint256 auctionBefore = address(auction).balance;
        uint256 ammBefore = address(amm).balance;

        // Mainnet `AuctionHandler.bidWrapper` reverts its sub-frame when `fastLaneCall` returns
        // `false`, rolling back state/logs emitted inside the callback and emitting `RelayBidFailed`.
        vm.expectEmit(true, false, false, false, address(auction));
        emit MockFastLaneAuction.RelayBidFailed(address(amm), "");
        vm.prank(updater1);
        (bool ok, bytes memory reason) = auction.relay{value: 1 ether}(address(amm), updater1, 1 ether, pushCall);

        assertFalse(ok, "expired FastLane pushPrices must fail");
        assertGt(reason.length, 0, "failure reason must be surfaced");
        assertEq(updater1.balance, callerBefore, "failed FastLane relay must refund msg.value");
        assertEq(address(auction).balance, auctionBefore, "auction must retain 0 MON on failure");
        assertEq(address(amm).balance, ammBefore, "AMM balance must be unchanged on failure");

        // Prove the sub-frame itself actually reverted (not just PropAMM's inner self-call):
        // a target that mutates storage before returning `(false, ...)` MUST have its storage write
        // rolled back by `MockFastLaneAuction.relay`.
        MockStatefulFastLaneFalseTarget statefulTarget = new MockStatefulFastLaneFalseTarget();
        vm.expectEmit(true, false, false, true, address(auction));
        emit MockFastLaneAuction.RelayBidFailed(address(statefulTarget), bytes("aborted"));
        vm.prank(updater1);
        (bool ok2, bytes memory reason2) =
            auction.relay{value: 1 ether}(address(statefulTarget), updater1, 1 ether, "");
        assertFalse(ok2);
        assertEq(reason2, bytes("aborted"));
        assertEq(statefulTarget.touched(), 0, "reverting sub-frame must roll back callback storage/logs");
        assertEq(updater1.balance, callerBefore, "failed relay must refund msg.value");
    }

    // -------------------------------------------------------------------------
    // 22. FastLane Reentrancy-Probe Detection: Multi-PropAMM, Proxy, Adversarial
    // -------------------------------------------------------------------------

    function _deployBootstrappedPeerPropAMM(address auctionAddr) internal returns (PropAMM peer) {
        (address proxyAddr,) = factory.deployPropAMM(admin, "Peer PropAMM");
        peer = PropAMM(payable(proxyAddr));
        vm.startPrank(admin);
        peer.setUpdater(updater1, true);
        peer.setFastLaneAuction(auctionAddr);
        vm.stopPrank();

        PropAMM orig = amm;
        amm = peer;
        _bootstrapTwoTokenPool();
        amm = orig;

        vm.startPrank(admin);
        peer.setTokenEnabled(address(usdc), true);
        peer.setTokenEnabled(address(weth), true);
        peer.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();
    }

    function testFastLaneReentrancyDetectionMultiPropAMMAndEdgeCases() public {
        assertEq(
            MockFastLaneAuction.flashExecutionBid.selector,
            bytes4(0x0c7abd22),
            "flashExecutionBid selector must match live FastLaneAuctionHandler"
        );
        assertEq(
            MockFastLaneAuction.RelayUnapprovedReentrancy.selector,
            bytes4(0x0f3db762),
            "RelayUnapprovedReentrancy selector must match live FastLaneAuctionHandler"
        );

        _bootstrapTwoTokenPool();
        vm.startPrank(admin);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        PropAMM amm2 = _deployBootstrappedPeerPropAMM(address(auction));

        S.DefenseConfig memory flCfg = amm.getDefenseConfig();
        flCfg.enabled = true;
        flCfg.fastlaneEnabled = true;
        flCfg.fastlaneFrictionUnits = 1800; // 18 bp
        vm.startPrank(admin);
        amm.setDefenseConfig(flCfg);
        amm2.setDefenseConfig(flCfg);
        vm.stopPrank();

        // Advance 2 blocks so same-block discount does not apply (raw 18 bp when FastLane active).
        vm.roll(block.number + 2);
        vm.txGasPrice(50 gwei); // priorityFee == 0

        (uint256 quote1,) = amm.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        (uint256 quote2,) = amm2.makerQuoteExactInput(address(usdc), address(weth), 2000e6);
        assertEq(quote1, quote2);

        // 1. Multi-PropAMM in the SAME non-FastLane transaction:
        //    amm1 probes (and warms) `auction`, then amm2 executes in the same tx.
        //    NEITHER may suffer a false-positive FastLane penalty!
        uint256 snap = vm.snapshotState();
        assertEq(
            amm.shadowSimulateSwap(address(usdc), address(weth), 2000e6).frictionUnits,
            0,
            "shadowSimulateSwap outside FastLane must report 0 friction"
        );
        {
            MultiPropAMMSwapHelper multi = new MultiPropAMMSwapHelper();
            usdc.mint(address(multi), 4000e6);
            (uint256 out1, uint256 out2) = multi.swapTwoPools(amm, amm2, address(usdc), address(weth), 2000e6);
            assertEq(out1, quote1, "first PropAMM in non-FastLane tx must pay 0 FastLane friction");
            assertEq(out2, quote2, "second PropAMM in same non-FastLane tx must NOT suffer warm-address false positive");
        }

        // 2. Multi-PropAMM in the SAME active FastLane transaction (covering makerSwapExactInput,
        //    swapWithExtraFees, and ERC-7815 swap): ALL detect FastLane and apply 18 bp friction.
        {
            vm.revertToState(snap);
            FastLaneMultiSwapSearcher multiSearcher = new FastLaneMultiSwapSearcher(address(auction));
            usdc.mint(address(multiSearcher), 10_000e6);
            vm.deal(trader, 1 ether);
            bytes32[] memory txHashes = new bytes32[](1);
            txHashes[0] = bytes32(0);
            bytes memory multiPayload = abi.encode(amm, amm2, address(usdc), address(weth), uint256(2000e6));
            vm.prank(trader);
            auction.flashExecutionBid{value: 0.01 ether}(
                0.01 ether, txHashes, block.number, true, false, address(multiSearcher), multiPayload
            );
            assertEq(
                multiSearcher.outMaker1(),
                M.applyExecutionFriction(quote1, 1800),
                "first PropAMM inside FastLane must apply 18 bp"
            );
            assertEq(
                multiSearcher.outMaker2(),
                M.applyExecutionFriction(quote2, 1800),
                "second PropAMM inside FastLane must apply 18 bp"
            );
            assertEq(
                multiSearcher.outExtraFee(),
                M.applyExecutionFriction(quote1, 1800),
                "swapWithExtraFees inside FastLane must apply 18 bp"
            );
            assertEq(
                multiSearcher.outErc7815(),
                M.applyExecutionFriction(quote2, 1800),
                "ERC-7815 swap inside FastLane must apply 18 bp"
            );
            assertEq(
                multiSearcher.shadowFriction(),
                1800,
                "shadowSimulateSwap inside FastLane must report 18 bp friction"
            );
        }

        // 3. Mixed single-tx phases (outside -> inside FastLane -> outside again):
        //    No stale tx-scoped cache poisoning across phases!
        {
            vm.revertToState(snap);
            MixedPhaseSwapHelper mixed = new MixedPhaseSwapHelper();
            usdc.mint(address(mixed), 6000e6);
            vm.deal(address(mixed), 1 ether);
            (uint256 beforeFl, uint256 duringFl, uint256 afterFl) =
                mixed.runMixedPhases(amm, amm2, auction, address(usdc), address(weth), 2000e6);
            assertEq(beforeFl, quote1, "swap before flashExecutionBid must have 0 FastLane friction");
            assertEq(
                duringFl,
                M.applyExecutionFriction(quote2, 1800),
                "swap inside flashExecutionBid after earlier swap in same tx must NOT be bypassed by stale cache"
            );
            assertEq(afterFl, quote1, "swap after flashExecutionBid unlocks must return to 0 FastLane friction");
        }

        // 4. Proxy-wrapped FastLaneAuctionHandler (extra SLOAD + DELEGATECALL overhead) still fits
        //    comfortably inside FASTLANE_PROBE_GAS when active and returns false when inactive.
        {
            vm.revertToState(snap);
            ERC1967Proxy auctionProxy =
                new ERC1967Proxy(address(auction), abi.encodeCall(MockFastLaneAuction.initLock, ()));
            MockFastLaneAuction proxiedAuction = MockFastLaneAuction(payable(address(auctionProxy)));
            vm.prank(admin);
            amm.setFastLaneAuction(address(proxiedAuction));

            // Inactive via proxy -> 0 bp
            vm.prank(trader);
            uint256 outProxyIdle = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outProxyIdle, quote1, "inactive proxy-wrapped auction must not charge FastLane friction");

            // Active via proxy -> 18 bp
            vm.revertToState(snap);
            auctionProxy = new ERC1967Proxy(address(auction), abi.encodeCall(MockFastLaneAuction.initLock, ()));
            proxiedAuction = MockFastLaneAuction(payable(address(auctionProxy)));
            vm.prank(admin);
            amm.setFastLaneAuction(address(proxiedAuction));
            FastLaneSwapSearcher proxySearcher = new FastLaneSwapSearcher(address(proxiedAuction));
            usdc.mint(address(proxySearcher), 2000e6);
            vm.deal(trader, 1 ether);
            bytes32[] memory txHashes = new bytes32[](1);
            txHashes[0] = bytes32(0);
            vm.prank(trader);
            proxiedAuction.flashExecutionBid{value: 0.01 ether}(
                0.01 ether,
                txHashes,
                block.number,
                true,
                false,
                address(proxySearcher),
                abi.encode(amm, address(usdc), address(weth), uint256(2000e6), trader)
            );
            assertEq(
                proxySearcher.lastAmountOut(),
                M.applyExecutionFriction(quote1, 1800),
                "active proxy-wrapped FastLaneAuctionHandler must be detected within FASTLANE_PROBE_GAS"
            );
        }

        // 5. Adversarial & degenerate auction addresses: gas burner, return-bomb, wrong error, address(0).
        {
            vm.revertToState(snap);
            GasBurnerAuction gasBurner = new GasBurnerAuction();
            vm.prank(admin);
            amm.setFastLaneAuction(address(gasBurner));
            uint256 gasBeforeBurn = gasleft();
            vm.prank(trader);
            uint256 outBurn = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            uint256 gasUsedBurn = gasBeforeBurn - gasleft();
            assertEq(outBurn, quote1, "infinite-loop auction probe must be bounded and return false");
            assertLt(gasUsedBurn, 500_000, "gas-burner probe must remain tightly bounded by FASTLANE_PROBE_GAS");
        }

        {
            vm.revertToState(snap);
            ReturnBombAuction returnBomb = new ReturnBombAuction();
            vm.prank(admin);
            amm.setFastLaneAuction(address(returnBomb));
            vm.prank(trader);
            uint256 outBomb = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outBomb, quote1, "oversized returndata starting with error selector must be rejected");
        }

        {
            vm.revertToState(snap);
            WrongErrorAuction wrongErr = new WrongErrorAuction();
            vm.prank(admin);
            amm.setFastLaneAuction(address(wrongErr));
            vm.prank(trader);
            uint256 outWrong = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outWrong, quote1, "non-reentrancy error selector must not trigger FastLane friction");
        }

        {
            vm.revertToState(snap);
            vm.prank(admin);
            amm.setFastLaneAuction(address(0));
            vm.prank(trader);
            uint256 outZero = amm.makerSwapExactInput(address(usdc), address(weth), 2000e6, 1, trader, block.number);
            assertEq(outZero, quote1, "zero auction address must skip probe cleanly");
        }
    }
}

contract FastLaneSwapSearcher {
    address public immutable auction;
    uint256 public lastAmountOut;

    constructor(address _auction) {
        auction = _auction;
    }

    function fastLaneCall(address, uint256 bidAmount, bytes calldata searcherCallData)
        external
        payable
        returns (bool, bytes memory)
    {
        require(msg.sender == auction, "only auction");
        (PropAMM amm, address tokenIn, address tokenOut, uint256 amountIn, address recipient) =
            abi.decode(searcherCallData, (PropAMM, address, address, uint256, address));
        MockERC20(tokenIn).approve(address(amm), amountIn);
        lastAmountOut = amm.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, recipient, block.number);
        (bool paid,) = payable(auction).call{value: bidAmount}("");
        require(paid, "bid payment failed");
        return (true, "");
    }
}

contract MultiPropAMMSwapHelper {
    function swapTwoPools(PropAMM amm1, PropAMM amm2, address tokenIn, address tokenOut, uint256 amountIn)
        external
        returns (uint256 out1, uint256 out2)
    {
        MockERC20(tokenIn).approve(address(amm1), amountIn);
        MockERC20(tokenIn).approve(address(amm2), amountIn);
        out1 = amm1.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
        out2 = amm2.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
    }
}

contract FastLaneMultiSwapSearcher {
    address public immutable auction;
    uint256 public outMaker1;
    uint256 public outMaker2;
    uint256 public outExtraFee;
    uint256 public outErc7815;
    uint256 public shadowFriction;

    constructor(address _auction) {
        auction = _auction;
    }

    function fastLaneCall(address, uint256 bidAmount, bytes calldata searcherCallData)
        external
        payable
        returns (bool, bytes memory)
    {
        require(msg.sender == auction, "only auction");
        (PropAMM amm1, PropAMM amm2, address tokenIn, address tokenOut, uint256 amountIn) =
            abi.decode(searcherCallData, (PropAMM, PropAMM, address, address, uint256));
        MockERC20(tokenIn).approve(address(amm1), type(uint256).max);
        MockERC20(tokenIn).approve(address(amm2), type(uint256).max);

        shadowFriction = amm1.shadowSimulateSwap(tokenIn, tokenOut, amountIn).frictionUnits;
        outMaker1 = amm1.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
        outMaker2 = amm2.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
        outExtraFee = amm1.swapWithExtraFees(tokenIn, tokenOut, amountIn, 1, block.timestamp + 60, 0, address(0));
        IERC_LiquidityInterface.Trade memory t = amm2.swap(
            amm2.PROP_AMM_POOL_ID(), tokenIn, tokenOut, IERC_LiquidityInterface.OrderSide.Sell, amountIn
        );
        outErc7815 = t.calculatedAmount;

        (bool paid,) = payable(auction).call{value: bidAmount}("");
        require(paid, "bid payment failed");
        return (true, "");
    }
}

contract MixedPhaseSwapHelper {
    uint256 internal _duringOut;

    function runMixedPhases(
        PropAMM amm1,
        PropAMM amm2,
        MockFastLaneAuction auction,
        address tokenIn,
        address tokenOut,
        uint256 amountIn
    ) external returns (uint256 beforeFl, uint256 duringFl, uint256 afterFl) {
        MockERC20(tokenIn).approve(address(amm1), type(uint256).max);
        MockERC20(tokenIn).approve(address(amm2), type(uint256).max);

        // Phase 1: outside FastLane
        beforeFl = amm1.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);

        // Phase 2: inside FastLane flashExecutionBid in the SAME tx
        {
            bytes32[] memory txHashes = new bytes32[](1);
            txHashes[0] = bytes32(0);
            bytes memory payload = abi.encode(amm2, tokenIn, tokenOut, amountIn);
            auction.flashExecutionBid{value: 0.01 ether}(
                0.01 ether, txHashes, block.number, true, false, address(this), payload
            );
            duringFl = _duringOut;
        }

        // Phase 3: after FastLane unlocks in the SAME tx
        afterFl = amm1.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
    }

    function fastLaneCall(address, uint256 bidAmount, bytes calldata data)
        external
        payable
        returns (bool, bytes memory)
    {
        (PropAMM amm, address tokenIn, address tokenOut, uint256 amountIn) =
            abi.decode(data, (PropAMM, address, address, uint256));
        _duringOut = amm.makerSwapExactInput(tokenIn, tokenOut, amountIn, 1, address(this), block.number);
        (bool paid,) = payable(msg.sender).call{value: bidAmount}("");
        require(paid, "bid payment failed");
        return (true, "");
    }
}

contract GasBurnerAuction {
    fallback() external payable {
        while (true) {}
    }
}

contract ReturnBombAuction {
    fallback() external payable {
        // Reverts well within FASTLANE_PROBE_GAS with 64 bytes prefixed by RelayUnapprovedReentrancy()
        // (0x0f3db762) so the test proves `returndatasize() == 4` is strictly enforced.
        assembly {
            mstore(0x00, 0x0f3db76200000000000000000000000000000000000000000000000000000000)
            mstore(0x20, 0xdeadbeef)
            revert(0x00, 0x40)
        }
    }
}

contract WrongErrorAuction {
    error RelayTargetBlockNumberExceeded();

    fallback() external payable {
        revert RelayTargetBlockNumberExceeded();
    }
}

contract MockStatefulFastLaneFalseTarget {
    uint256 public touched;

    function fastLaneCall(address, uint256, bytes calldata) external payable returns (bool, bytes memory) {
        touched = 1;
        return (false, bytes("aborted"));
    }
}
