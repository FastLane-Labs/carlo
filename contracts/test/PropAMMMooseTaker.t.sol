// SPDX-License-Identifier: MIT
pragma solidity 0.8.28;

import {Test} from "forge-std/Test.sol";
import {ERC1967Proxy} from "@openzeppelin/contracts/proxy/ERC1967/ERC1967Proxy.sol";
import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {ERC20} from "solmate/tokens/ERC20.sol";
import {SafeTransferLib} from "solmate/utils/SafeTransferLib.sol";
import {PropAMM} from "../src/PropAMM.sol";
import {PropAMMFactory} from "../src/PropAMMFactory.sol";
import {PropAMMMooseTaker} from "../src/PropAMMMooseTaker.sol";
import {IPropAMMRegistry} from "../src/interfaces/IPropAMMRegistry.sol";
import {IMooseAggregator} from "../src/interfaces/IMooseAggregator.sol";
import {PropAMMStorage as S} from "../src/libraries/PropAMMStorage.sol";
import {PropAMMPoolData as P} from "../src/libraries/PropAMMPoolData.sol";
import {MockERC20, MockWMON, MockXStock, MockFastLaneAuction} from "./Mocks.sol";

/// @notice Realistic mock of `MooseAggregator.swapDirect` enforcing signature immutability,
///         fixed `trade.amountIn`, `trade.minAmountOut`, and live configurable onchain execution rate.
contract MockMooseAggregator is IMooseAggregator {
    uint256 private constant WAD = 1e18;
    error InsufficientGas();

    /// @notice Live onchain execution rate (`outputHuman / inputHuman` in WAD) and linear slope per human input.
    mapping(bytes32 => uint256) public liveRateWad;
    mapping(bytes32 => uint256) public liveSlopeWad;
    bytes32 public expectedSigHash;

    function setLiveMarket(address tokenIn, address tokenOut, uint256 rateWad, uint256 slopeWad) external {
        bytes32 k = keccak256(abi.encode(tokenIn, tokenOut));
        liveRateWad[k] = rateWad;
        liveSlopeWad[k] = slopeWad;
    }

    function setExpectedSignature(bytes calldata sig) external {
        expectedSigHash = keccak256(sig);
    }

    function swapDirect(Trade calldata trade, bytes calldata signature)
        external
        payable
        override
        returns (uint256 amountOut, uint256, ExecutionAmounts memory)
    {
        require(expectedSigHash == bytes32(0) || keccak256(signature) == expectedSigHash, "moose: invalid sig");
        require(trade.amountIn >= 20 && trade.minAmountOut > 0, "moose: invalid trade");
        require(block.timestamp <= trade.deadline, "moose: expired");
        // Mirror live MooseAggregator.sol line 253 hard gasleft() requirement!
        {
            uint256 budget = trade.executionGas;
            if (gasleft() < budget + budget / 63 + 300_000) revert InsufficientGas();
        }

        SafeTransferLib.safeTransferFrom(ERC20(trade.tokenIn), msg.sender, address(this), trade.amountIn);

        uint256 inScale = 10 ** ERC20(trade.tokenIn).decimals();
        uint256 outScale = 10 ** ERC20(trade.tokenOut).decimals();
        bytes32 k = keccak256(abi.encode(trade.tokenIn, trade.tokenOut));
        uint256 rate = liveRateWad[k];
        uint256 slope = liveSlopeWad[k];
        require(rate > 0, "moose: no route");

        uint256 uWad = Math.mulDiv(trade.amountIn, WAD, inScale);
        uint256 impact = Math.mulDiv(slope, uWad, 2 * WAD);
        require(impact < WAD, "moose: depth exhausted");
        uint256 effInWad = Math.mulDiv(uWad, WAD - impact, WAD);
        uint256 outHumanWad = Math.mulDiv(effInWad, rate, WAD);
        amountOut = Math.mulDiv(outHumanWad, outScale, WAD);

        require(amountOut >= trade.minAmountOut, "moose: minAmountOut");
        SafeTransferLib.safeTransfer(ERC20(trade.tokenOut), msg.sender, amountOut);
        ExecutionAmounts memory empty;
        return (amountOut, 0, empty);
    }
}

contract PropAMMMooseTakerTest is Test {
    address internal factoryOwner = makeAddr("factoryOwner");
    address internal admin = makeAddr("admin");
    address internal updater = makeAddr("updater");
    address internal attacker = makeAddr("attacker");

    PropAMM internal impl;
    PropAMMFactory internal factory;
    PropAMM internal amm;
    PropAMMMooseTaker internal mooseTaker;
    MockMooseAggregator internal moose;

    MockWMON internal wmon;
    MockERC20 internal usdc;
    MockERC20 internal weth;
    MockXStock internal spyx;
    MockFastLaneAuction internal auction;

    uint16 internal priceSeq;
    uint32 internal riskSeq;
    uint32 internal wrapperSeq;

    function setUp() public {
        vm.roll(2000);
        vm.warp(1_700_000_000);
        vm.fee(50 gwei);
        vm.txGasPrice(50 gwei);

        wmon = new MockWMON();
        usdc = new MockERC20("USD Coin", "USDC", 6);
        weth = new MockERC20("Wrapped Ether", "WETH", 18);
        spyx = new MockXStock("SPYx", "SPYx", 1.05e18);
        auction = new MockFastLaneAuction();
        moose = new MockMooseAggregator();

        impl = new PropAMM();
        PropAMMFactory factoryImpl = new PropAMMFactory();
        ERC1967Proxy factoryProxy = new ERC1967Proxy(
            address(factoryImpl),
            abi.encodeCall(PropAMMFactory.initialize, (address(impl), address(wmon), address(auction), factoryOwner))
        );
        factory = PropAMMFactory(address(factoryProxy));
        (address proxyAddr,) = factory.deployPropAMM(admin);
        amm = PropAMM(payable(proxyAddr));
        mooseTaker = new PropAMMMooseTaker(address(amm), address(moose), admin);

        vm.startPrank(admin);
        amm.setUpdater(updater, true);
        amm.setTakerContract(address(mooseTaker));
        vm.stopPrank();
    }

    function _bootstrapUsdcWeth(uint256 usdcBal, uint256 wethBal, uint32 lambdaQ, int16 wethVar, uint16 wethVolRate)
        internal
    {
        usdc.mint(address(amm), usdcBal);
        weth.mint(address(amm), wethBal);
        usdc.mint(address(moose), 5_000_000e6);
        weth.mint(address(moose), 5_000e18);

        int16[] memory cov0 = new int16[](1);
        uint16[] memory ps0 = new uint16[](0);
        int16[] memory cov1 = new int16[](2);
        cov1[1] = wethVar;
        uint16[] memory ps1 = new uint16[](1);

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
                volumeRate: wethVolRate,
                categorySpread: 0,
                inventory: 0,
                covariance: cov1,
                pairSpreads: ps1
            })
        );
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);

        address[] memory capToks = new address[](2);
        capToks[0] = address(usdc);
        capToks[1] = address(weth);
        uint256[] memory capVals = new uint256[](2);
        capVals[0] = type(uint256).max;
        capVals[1] = type(uint256).max;
        uint8[] memory capCats = new uint8[](2);
        capCats[0] = 0;
        capCats[1] = 1;
        uint256[] memory capCatVals = new uint256[](2);
        capCatVals[0] = type(uint256).max;
        capCatVals[1] = type(uint256).max;
        amm.setInventoryCaps(capToks, capVals, capCats, capCatVals);
        vm.stopPrank();

        _publishAll(lambdaQ, 0, wethVar, wethVolRate, 0, 0, 0);
    }

    function _publishAll(
        uint32 lambdaQ,
        int64 wethOffsetMicro,
        int16 wethVar,
        uint16 wethVolRate,
        uint8 wethWrapKind,
        uint64 wethWrapCoeff,
        uint64 cat1TargetMicroUsd
    ) internal {
        uint32 gen = amm.registryGeneration();
        uint256 riskHeader = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16)
            | (uint256(lambdaQ) << 24) | (uint256(20) << 56) | (uint256(50) << 64)
            | (uint256(amm.makerLendingSequence()) << 112) | (uint256(gen) << 144) | (uint256(++riskSeq) << 176);

        uint256 catWord = (uint256(0) << 80)
            | ((uint256(uint64(wethOffsetMicro)) | (uint256(0) << 64) | (uint256(1) << 80)) << 85);
        uint256 covWord = uint256(uint16(wethVar)) << 32;
        uint256 tokWord = (uint256(100) | (uint256(100) << 16))
            | ((uint256(200) | (uint256(200) << 16) | (uint256(wethVolRate) << 32)) << 48);
        uint256[] memory rWords = new uint256[](5);
        rWords[0] = riskHeader;
        rWords[1] = catWord;
        rWords[2] = covWord;
        rWords[3] = tokWord;
        rWords[4] = 0;

        uint256 wrapHeader = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16) | (uint256(gen) << 32)
            | (uint256(++wrapperSeq) << 64);
        uint256 wWord = (uint256(wethWrapCoeff) | (uint256(wethWrapKind) << 64)) << 76;
        uint256 tWord = uint256(cat1TargetMicroUsd) << 64;
        uint256[] memory wWords = new uint256[](3);
        wWords[0] = wrapHeader;
        wWords[1] = wWord;
        wWords[2] = tWord;

        bytes memory pricePayload = _packPrices(1e18, 2000e18);

        vm.startPrank(updater);
        amm.pushRiskParams(_wordsToBytes(rWords));
        amm.pushWrapperParams(_wordsToBytes(wWords));
        amm.pushPrices(pricePayload);
        vm.stopPrank();
    }

    function _packPrices(uint256 usdcPriceWad, uint256 wethPriceWad) internal returns (bytes memory) {
        uint32 gen = amm.registryGeneration();
        uint256 pHeader = uint256(++priceSeq) | (uint256(1) << 16) | (uint256(0x0f) << 17) | (uint256(2) << 81)
            | (uint256(S.WIRE_VERSION) << 89) | (uint256(gen) << 97) | (uint256(block.number + 10) << 129);
        uint256[] memory pWords = new uint256[](2);
        pWords[0] = pHeader;
        pWords[1] = uint256(P.encodePrice(usdcPriceWad)) | (uint256(P.encodePrice(wethPriceWad)) << 64);
        return _wordsToBytes(pWords);
    }

    function _wordsToBytes(uint256[] memory words) internal pure returns (bytes memory out) {
        out = new bytes(words.length * 32);
        for (uint256 i; i < words.length; ++i) {
            uint256 w = words[i];
            assembly ("memory-safe") {
                mstore(add(add(out, 32), mul(i, 32)), w)
            }
        }
    }

    function _dummyTrade(address tokenIn, address tokenOut, uint256 amountIn, uint256 minOut)
        internal
        view
        returns (IMooseAggregator.Trade memory t)
    {
        t.tokenIn = tokenIn;
        t.tokenOut = tokenOut;
        t.amountIn = amountIn;
        t.minAmountOut = minOut;
        t.quoteId = keccak256(abi.encode(tokenIn, tokenOut, amountIn, block.number));
        t.deadline = uint64(block.timestamp + 20);
        t.blockNumber = uint64(block.number - 1);
        t.blockHash = blockhash(block.number - 1);
        t.executionGas = 1_000_000;
        t.routes = new IMooseAggregator.Route[](0);
        t.xStocks = new address[](0);
    }

    // -------------------------------------------------------------------------
    // 1. Inventory Risk Leans (Penalty + Credit), Volume-Rate & Wrapper Parity
    // -------------------------------------------------------------------------

    function testTakerMinAmountOutMatchesMakerRiskVolumeAndWrapperFormulae() public {
        // Long $100,000 WETH (50 WETH @ $2000), lambda = 0.005 (5000), var = 1000 (1e-6), volRate = 50 (0.5 bps/$1000)
        _bootstrapUsdcWeth(200_000e6, 50e18, 5_000, 1_000, 50);

        // Direction A: Buying MORE WETH (USDC -> WETH, $10,000) INCREASES risk -> positive riskDeltaUsd > 0!
        (uint256 buyMinWeth, uint256 buyReqUsd, int256 buyRiskDelta) =
            mooseTaker.computeMinAmountOut(address(usdc), address(weth), 10_000e6, 0);
        // Exact variance delta: ((110k)^2 - (100k)^2) * 1e-6 = +2,100; * lambda(0.005) = +$10.50!
        assertApproxEqAbs(buyRiskDelta, int256(10.5e18), 0.05e18);
        // Volume cost on WETH entry: ($10,000)^2 * 50 / 1e27 = $5.00!
        // Total required USD ≈ $10,000 + $10.50 + $5.00 = $10,015.50 -> > 5.007 WETH!
        assertGt(buyReqUsd, 10_015e18);
        assertGt(buyMinWeth, 5.007e18);

        // Direction B: Selling WETH to UNWIND long exposure (WETH -> USDC, 5 WETH = $10,000) REDUCES risk -> negative credit!
        (uint256 sellMinUsdc, uint256 sellReqUsd, int256 sellRiskDelta) =
            mooseTaker.computeMinAmountOut(address(weth), address(usdc), 5e18, 0);
        // Exact variance delta: ((90k)^2 - (100k)^2) * 1e-6 = -1,900; * lambda(0.005) = -$9.50!
        assertApproxEqAbs(sellRiskDelta, -int256(9.5e18), 0.05e18);
        assertLt(sellReqUsd, 9_991e18);
        assertLt(sellMinUsdc, 9_991e6);

        // Disabling risk credit clamps negative lean to 0 (matching Maker's one-sided clamp)!
        vm.prank(admin);
        mooseTaker.setRiskPolicy(false, 500, 0);
        (uint256 clampedMinUsdc,, int256 clampedRisk) =
            mooseTaker.computeMinAmountOut(address(weth), address(usdc), 5e18, 0);
        assertEq(clampedRisk, 0);
        assertGe(clampedMinUsdc, 10_000e6);

        // Wrapper fixed fee (kind = 1, 10 bps = 1e15 WAD on WETH) increases buy minAmountOut by ~10 bps!
        _publishAll(5_000, 0, 1_000, 50, 1, 1e15, 0);
        (uint256 buyMinWethWrapped,,) = mooseTaker.computeMinAmountOut(address(usdc), address(weth), 10_000e6, 0);
        assertGt(buyMinWethWrapped, buyMinWeth + 0.0045e18);
    }

    // -------------------------------------------------------------------------
    // 2. Onchain Volume Sizing with Monte Market Rate, Moose Depth & Volume Buffer
    // -------------------------------------------------------------------------

    function testOnchainVolumeSizingUsesMarketRateAndMooseDepthWithConfigurableBuffer() public {
        // Pool holds 100,000 USDC and 10 WETH, zero lambda, zero volRate -> fair rate = 0.0005 WETH/USDC (5e14 WAD)
        _bootstrapUsdcWeth(100_000e6, 10e18, 0, 0, 0);

        // Moose liquidity depth ONLY (no stale absolute r0Wad!):
        // Lane 0: top-of-book (startOffset = 0), max $50k, linear slope 1e-6 per $1 (10 bps per $1,000)
        // Lane 1: deep 60bp-worse fee-tier pool (startOffset = 0.006e18), max $500k, flat slope
        // Lane 1 MUST NOT inflate sizing when our edge is only 50 bps (< 60 bps offset)!
        PropAMMMooseTaker.MooseLaneDepth[] memory lanes = new PropAMMMooseTaker.MooseLaneDepth[](2);
        lanes[0] = PropAMMMooseTaker.MooseLaneDepth({
            maxInput: 50_000e6,
            startOffsetWad: 0,
            slopeWadPerInput: 1e12, // 1e-6 WAD per 1 USDC
            quadWadPerInput2: 0
        });
        lanes[1] = PropAMMMooseTaker.MooseLaneDepth({
            maxInput: 500_000e6,
            startOffsetWad: 6e15, // 60 bps worse than top lane
            slopeWadPerInput: 0,
            quadWadPerInput2: 0
        });

        // Backend's Monte onchain market rate is 50 bps BETTER than fair (0.0005 * 1.005 = 5.025e14 WAD)!
        // Analytical optimum: marginal Moose rate = fair when k1 * x = 0.005 / 1.005 => x* ≈ $4,975 USDC!
        // Because Lane 1 starts 60 bps worse, it contributes ZERO depth to this 50 bps arb!
        uint256 marketRateWad = 5.025e14;
        PropAMMMooseTaker.SizingResult memory unbuffered =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), marketRateWad, lanes, 0, 0, 0);
        PropAMMMooseTaker.SizingResult memory buf25 =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), marketRateWad, lanes, 2500, 0, 0);
        PropAMMMooseTaker.SizingResult memory buf50 =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), marketRateWad, lanes, 5000, 0, 0);
        // Passing extraSpreadUnits = 4000 (40 bps) shrinks ideal volume from ~$4,975 to ~$1,000 and guarantees expOut > minOut!
        PropAMMMooseTaker.SizingResult memory withExtraEdge =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), marketRateWad, lanes, 2500, 0, 4000);

        assertApproxEqAbs(unbuffered.idealAmountIn, 4_975e6, 200e6);
        assertEq(unbuffered.bufferedAmountIn, unbuffered.idealAmountIn);
        assertApproxEqAbs(buf25.bufferedAmountIn, (unbuffered.idealAmountIn * 75) / 100, 5);
        assertApproxEqAbs(buf50.bufferedAmountIn, unbuffered.idealAmountIn / 2, 5);
        assertGt(buf25.expectedSurplusUsdWad, 0);
        assertGt(withExtraEdge.bufferedAmountIn, 0);
        assertLt(withExtraEdge.idealAmountIn, unbuffered.idealAmountIn / 3);
        (uint256 exactMinWithEdge,,) =
            mooseTaker.computeMinAmountOut(address(usdc), address(weth), withExtraEdge.bufferedAmountIn, 4000);
        assertEq(withExtraEdge.minAmountOut, exactMinWithEdge);
        assertGt(withExtraEdge.expectedOutput, withExtraEdge.minAmountOut);

        // Demonstrate WHY the volume buffer matters:
        // If actual onchain rate slips 20 bps worse before execution (0.0005 * 1.003 = 5.015e14),
        // the 2x-aggressive trade above x* reverts, while the 50%-buffered trade fills profitably!
        moose.setLiveMarket(address(usdc), address(weth), 5.015e14, 1e12);
        bytes memory sig = hex"deadbeef";
        moose.setExpectedSignature(sig);

        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        // Oversized trade ($10,000 — twice ideal) reverts on taker: min out even with wide Moose slippage!
        IMooseAggregator.Trade memory tooBig = _dummyTrade(address(usdc), address(weth), 10_000e6, 1);
        bytes memory tooBigCall =
            abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (abi.encodeCall(IMooseAggregator.swapDirect, (tooBig, sig)), 0));
        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(touched, tooBigCall);

        // Buffered trade fills cleanly and increases PropAMM WETH inventory profitably!
        IMooseAggregator.Trade memory safeTrade = _dummyTrade(address(usdc), address(weth), buf50.bufferedAmountIn, 1);
        bytes memory safeCall =
            abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (abi.encodeCall(IMooseAggregator.swapDirect, (safeTrade, sig)), 0));
        vm.prank(updater);
        bytes memory ret = amm.executeTaker(touched, safeCall);
        (uint256 spentIn, uint256 gotOut, uint256 minOut) = abi.decode(ret, (uint256, uint256, uint256));
        assertEq(spentIn, buf50.bufferedAmountIn);
        assertGe(gotOut, minOut);
    }

    // -------------------------------------------------------------------------
    // 3. End-to-End Composite executeTakerWithPrices Shifts Maker Quotes Atomically
    // -------------------------------------------------------------------------

    function testEndToEndExecuteMooseSwapWithFreshPricesUpdatesInventoryAndMakerQuotes() public {
        _bootstrapUsdcWeth(100_000e6, 50e18, 5_000, 1_000, 20);

        (uint256 makerOutBefore,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);

        // Fresh Monte prices move WETH to $2,020 while Moose still fills WETH at $2,000 (rate = 5e14 WETH/USDC)!
        bytes memory freshPrices = _packPrices(1e18, 2020e18);
        moose.setLiveMarket(address(usdc), address(weth), 5e14, 0);

        IMooseAggregator.Trade memory trade = _dummyTrade(address(usdc), address(weth), 10_000e6, 1);
        bytes memory mooseData = abi.encodeCall(IMooseAggregator.swapDirect, (trade, hex"1234"));
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0));

        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        vm.prank(updater);
        (bool priceOk, bool takerOk,) = amm.executeTakerWithPrices(touched, takerCall, freshPrices, 0);
        assertTrue(priceOk && takerOk);

        // PropAMM inventory updated atomically (USDC -10k, WETH +5) AND Page 0 reconciled!
        assertEq(usdc.balanceOf(address(amm)), 90_000e6);
        assertEq(weth.balanceOf(address(amm)), 55e18);
        // Maker quotes reflect BOTH the fresh $2,020 price AND heavier WETH inventory!
        (uint256 makerOutAfter,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);
        assertNotEq(makerOutAfter, makerOutBefore);
    }

    // -------------------------------------------------------------------------
    // 4. Cap Breach, MinOut Revert & Zero-Bid FastLane Protection
    // -------------------------------------------------------------------------

    function testRevertsOnCapBreachOrMinOutAndFastLanePaysZeroBid() public {
        _bootstrapUsdcWeth(100_000e6, 50e18, 0, 0, 0);

        // Set tight WETH token cap at 52 WETH (only 2 WETH headroom!)
        address[] memory capToks = new address[](1);
        capToks[0] = address(weth);
        uint256[] memory capVals = new uint256[](1);
        capVals[0] = 52e18;
        vm.prank(admin);
        amm.setInventoryCaps(capToks, capVals, new uint8[](0), new uint256[](0));

        // Attempt to buy 5 WETH ($10k) -> exceeds 52 WETH token cap -> MUST REVERT!
        moose.setLiveMarket(address(usdc), address(weth), 5.05e14, 0);
        IMooseAggregator.Trade memory capTrade = _dummyTrade(address(usdc), address(weth), 10_000e6, 1);
        bytes memory takerCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (capTrade, hex"ab")), 0)
        );
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        // Route via FastLane with 2 MON bid + fresh prices -> whole bid MUST fail cleanly and pay 0 MON!
        vm.deal(address(amm), 10 ether);
        bytes memory freshPrices = _packPrices(1e18, 2000e18);
        bytes memory composite =
            abi.encodeCall(PropAMM.executeTakerWithPrices, (touched, takerCall, freshPrices, 0));
        (bool ok,) = auction.relay(address(amm), updater, 2 ether, composite);
        assertFalse(ok, "cap-breaching FastLane composite must return false");
        assertEq(address(amm).balance, 10 ether, "failed taker FastLane bid must pay 0 MON");
    }

    // -------------------------------------------------------------------------
    // 5. Security Access Control & Rebasing xStock Taker Swap
    // -------------------------------------------------------------------------

    function testAccessControlAndRebasingXStockTakerSwap() public {
        _bootstrapUsdcWeth(100_000e6, 10e18, 0, 0, 0);

        // Direct caller (attacker / updater / admin) CANNOT invoke executeMooseSwapCalldata!
        IMooseAggregator.Trade memory dummy = _dummyTrade(address(usdc), address(weth), 100e6, 1);
        bytes memory mooseData = abi.encodeCall(IMooseAggregator.swapDirect, (dummy, hex"00"));
        vm.prank(attacker);
        vm.expectRevert("taker: only propAMM");
        mooseTaker.executeMooseSwapCalldata(mooseData, 0);
        vm.prank(admin);
        vm.expectRevert("taker: only propAMM");
        mooseTaker.executeMooseSwapCalldata(mooseData, 0);

        // List rebasing xStock SPYx (multiplier = 1.05e18) and execute USDC -> SPYx via Moose!
        spyx.mintShares(address(amm), 100e18);
        spyx.mintShares(address(moose), 1000e18);
        int16[] memory cov2 = new int16[](3);
        uint16[] memory ps2 = new uint16[](2);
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
        address[] memory xCapToks = new address[](1);
        xCapToks[0] = address(spyx);
        uint256[] memory xCapVals = new uint256[](1);
        xCapVals[0] = type(uint256).max;
        uint8[] memory xCapCats = new uint8[](1);
        xCapCats[0] = 2;
        uint256[] memory xCapCatVals = new uint256[](1);
        xCapCatVals[0] = type(uint256).max;
        amm.setInventoryCaps(xCapToks, xCapVals, xCapCats, xCapCatVals);
        vm.stopPrank();

        // Publish 3-token risk/wrappers/prices
        uint32 gen = amm.registryGeneration();
        uint256 rHeader = uint256(S.WIRE_VERSION) | (uint256(3) << 8) | (uint256(3) << 16) | (uint256(20) << 56)
            | (uint256(50) << 64) | (uint256(gen) << 144) | (uint256(++riskSeq) << 176);
        uint256[] memory rWords = new uint256[](5);
        rWords[0] = rHeader;
        rWords[1] = (uint256(1) << 165) | (uint256(2) << 250);
        uint256 wHeader = uint256(S.WIRE_VERSION) | (uint256(3) << 8) | (uint256(3) << 16) | (uint256(gen) << 32)
            | (uint256(++wrapperSeq) << 64);
        uint256[] memory wWords = new uint256[](3);
        wWords[0] = wHeader;
        uint256 pHeader = uint256(++priceSeq) | (uint256(1) << 16) | (uint256(0x3f) << 17) | (uint256(3) << 81)
            | (uint256(S.WIRE_VERSION) << 89) | (uint256(gen) << 97) | (uint256(block.number + 10) << 129);
        uint256[] memory pWords = new uint256[](2);
        pWords[0] = pHeader;
        pWords[1] = uint256(P.encodePrice(1e18)) | (uint256(P.encodePrice(2000e18)) << 64)
            | (uint256(P.encodePrice(500e18)) << 128);

        vm.startPrank(updater);
        amm.pushRiskParams(_wordsToBytes(rWords));
        amm.pushWrapperParams(_wordsToBytes(wWords));
        amm.pushPrices(_wordsToBytes(pWords));
        vm.stopPrank();

        // Execute 10 consecutive SPYx -> USDC taker trades (selling rebasing xStock at $505/SPYx vs $500 fair!)
        // to prove sub-share xStock dust NEVER accumulates in PropAMMMooseTaker!
        moose.setLiveMarket(address(spyx), address(usdc), 505e18, 0);
        IMooseAggregator.Trade memory xTrade = _dummyTrade(address(spyx), address(usdc), 5e18, 1);
        bytes memory xCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (xTrade, hex"aa")), 0)
        );
        address[] memory touched = new address[](2);
        touched[0] = address(spyx);
        touched[1] = address(usdc);

        uint256 usdcBefore = usdc.balanceOf(address(amm));
        for (uint256 k; k < 10; ++k) {
            vm.prank(updater);
            amm.executeTaker(touched, xCall);
        }
        assertEq(usdc.balanceOf(address(amm)), usdcBefore + 25_250e6);
        assertLe(spyx.balanceOf(address(mooseTaker)), 1, "sub-share dust must stay bounded <= 1 wei across repeated swaps");
        assertEq(spyx.sharesOf(address(mooseTaker)), 0, "zero full shares may remain in taker contract");
    }

    // -------------------------------------------------------------------------
    // 6. Real Nested-Frame Gas Budget Verification (Direct & FastLane)
    // -------------------------------------------------------------------------

    function testNestedCallDepthGasCheckPassesDirectAndFastLaneWith10MExecutionGas() public {
        _bootstrapUsdcWeth(100_000e6, 50e18, 0, 0, 0);
        vm.deal(address(amm), 10 ether);
        moose.setLiveMarket(address(usdc), address(weth), 5.05e14, 0);

        IMooseAggregator.Trade memory bigGasTrade = _dummyTrade(address(usdc), address(weth), 1_000e6, 1);
        bigGasTrade.executionGas = 10_000_000;
        bytes memory mooseData = abi.encodeCall(IMooseAggregator.swapDirect, (bigGasTrade, hex"cc"));
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0));
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        // Under-provisioned FastLane gas (~12M) MUST fail Moose's InsufficientGas() check!
        bytes memory fresh1 = _packPrices(1e18, 2000e18);
        bytes memory comp1 = abi.encodeCall(PropAMM.executeTakerWithPrices, (touched, takerCall, fresh1, 0));
        (bool okShort,) = auction.relay{gas: 11_800_000}(address(amm), updater, 1 ether, comp1);
        assertFalse(okShort, "under-provisioned FastLane call must fail Moose gasleft() check");
        assertEq(address(amm).balance, 10 ether, "failed FastLane call must pay 0 bid");

        // Properly scaled FastLane gas (10 frames of 64/63 + pre-check + pushPrices) MUST succeed!
        bytes memory fresh2 = _packPrices(1e18, 2000e18);
        bytes memory comp2 = abi.encodeCall(PropAMM.executeTakerWithPrices, (touched, takerCall, fresh2, 0));
        (bool okFull,) = auction.relay{gas: 13_600_000}(address(amm), updater, 1 ether, comp2);
        assertTrue(okFull, "properly provisioned FastLane call must clear Moose gasleft() check");
        assertEq(address(amm).balance, 9 ether);

        // Properly scaled Direct executeTakerWithPrices gas (~12.4M) MUST succeed!
        bytes memory fresh3 = _packPrices(1e18, 2000e18);
        vm.prank(updater);
        (bool pOk, bool tOk,) = amm.executeTakerWithPrices{gas: 12_400_000}(touched, takerCall, fresh3, 0);
        assertTrue(pOk && tOk, "properly provisioned direct composite must clear Moose gasleft() check");
    }
}
