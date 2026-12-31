// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Test} from "forge-std/Test.sol";
import {ERC1967Proxy} from "@openzeppelin/contracts/proxy/ERC1967/ERC1967Proxy.sol";
import {ECDSA} from "@openzeppelin/contracts/utils/cryptography/ECDSA.sol";
import {MessageHashUtils} from "@openzeppelin/contracts/utils/cryptography/MessageHashUtils.sol";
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
    using MessageHashUtils for bytes32;

    uint256 private constant WAD = 1e18;
    bytes32 private constant _PLAN_TYPEHASH = keccak256(
        "MooseDirectSwapPlan(uint256 chainId,address aggregator,address tokenIn,address tokenOut,uint256 maxInput,bytes32 quoteId,uint64 deadline,uint64 blockNumber,bytes32 blockHash,bytes32 routesHash,bytes32 xStocksHash)"
    );
    error InsufficientGas();
    error InvalidPlanSignature();
    error InvalidPlanTrade();

    /// @notice Live onchain execution rate (`outputHuman / inputHuman` in WAD) and linear slope per human input.
    mapping(bytes32 => uint256) public liveRateWad;
    mapping(bytes32 => uint256) public liveSlopeWad;
    bytes32 public expectedSigHash;
    /// @notice Optional test toggle mirroring Moose's `XStockRounding.exactDebit` strict balance check.
    bool public requireExactCallerInputBalance;
    /// @notice Optional EIP-191 signer mirroring `DirectSwapPolicy` 97-byte `DirectPlan` verification.
    address public planSigner;
    /// @notice Optional surplus fee parameters mirroring `SurplusFee.calculate` against `trade.minAmountOut`.
    uint16 public surplusFeeBps;
    uint16 public surplusFeeCapBps;
    uint256 public quotedBaselineOut;
    uint256 public lastTradeMinAmountOut;
    uint256 public lastProtocolFee;

    function setRequireExactCallerInputBalance(bool enabled) external {
        requireExactCallerInputBalance = enabled;
    }

    function setPlanSigner(address signer) external {
        planSigner = signer;
    }

    function setSurplusFeeConfig(uint16 feeBps, uint16 capBps, uint256 baselineOut) external {
        surplusFeeBps = feeBps;
        surplusFeeCapBps = capBps;
        quotedBaselineOut = baselineOut;
    }

    function setLiveMarket(address tokenIn, address tokenOut, uint256 rateWad, uint256 slopeWad) external {
        bytes32 k = keccak256(abi.encode(tokenIn, tokenOut));
        liveRateWad[k] = rateWad;
        liveSlopeWad[k] = slopeWad;
    }

    function setExpectedSignature(bytes calldata sig) external {
        expectedSigHash = keccak256(sig);
    }

    function quoteHash(Trade calldata trade) external view override returns (bytes32) {
        return keccak256(
            abi.encode(
                keccak256("MooseDirectSwapQuote(uint256 chainId,address aggregator,bytes32 tradeHash)"),
                block.chainid,
                address(this),
                keccak256(abi.encode(trade))
            )
        );
    }

    function planHash(DirectPlan calldata plan) external view returns (bytes32) {
        return keccak256(
            abi.encode(
                _PLAN_TYPEHASH,
                block.chainid,
                address(this),
                plan.tokenIn,
                plan.tokenOut,
                plan.maxInput,
                plan.quoteId,
                plan.deadline,
                plan.blockNumber,
                plan.blockHash,
                keccak256(abi.encode(plan.routes)),
                keccak256(abi.encode(plan.xStocks))
            )
        );
    }

    function _verifyPlanSig(Trade calldata trade, bytes calldata signature) private view {
        uint256 maxInput = uint256(bytes32(signature[:32]));
        if (trade.routes.length == 0 || maxInput < 20 || trade.amountIn > maxInput) revert InvalidPlanTrade();
        if (trade.blockNumber >= block.number || block.number - trade.blockNumber > 67) revert InvalidPlanTrade();
        bytes32 digest = keccak256(
            abi.encode(
                _PLAN_TYPEHASH,
                block.chainid,
                address(this),
                trade.tokenIn,
                trade.tokenOut,
                maxInput,
                trade.quoteId,
                trade.deadline,
                trade.blockNumber,
                trade.blockHash,
                keccak256(abi.encode(trade.routes)),
                keccak256(abi.encode(trade.xStocks))
            )
        );
        (address recovered, ECDSA.RecoverError err,) =
            ECDSA.tryRecover(digest.toEthSignedMessageHash(), signature[32:97]);
        if (err != ECDSA.RecoverError.NoError || recovered != planSigner) revert InvalidPlanSignature();
    }

    function swapDirect(Trade calldata trade, bytes calldata signature)
        external
        payable
        override
        returns (uint256 amountOut, uint256 protocolFee, ExecutionAmounts memory)
    {
        if (planSigner != address(0) && signature.length == 97) {
            _verifyPlanSig(trade, signature);
        } else {
            require(expectedSigHash == bytes32(0) || keccak256(signature) == expectedSigHash, "moose: invalid sig");
        }
        require(trade.amountIn >= 20 && trade.minAmountOut > 0, "moose: invalid trade");
        require(block.timestamp <= trade.deadline, "moose: expired");
        // Mirror live MooseAggregator.sol line 253 hard gasleft() requirement!
        {
            uint256 budget = trade.executionGas;
            if (gasleft() < budget + budget / 63 + 300_000) revert InsufficientGas();
        }

        if (requireExactCallerInputBalance) {
            require(ERC20(trade.tokenIn).balanceOf(msg.sender) == trade.amountIn, "moose: unrepresentable remainder");
        }
        SafeTransferLib.safeTransferFrom(ERC20(trade.tokenIn), msg.sender, address(this), trade.amountIn);

        uint256 grossOut = _calcGrossOut(trade.tokenIn, trade.tokenOut, trade.amountIn);
        protocolFee = _calcSurplusFee(grossOut, trade.minAmountOut);
        amountOut = grossOut - protocolFee;
        lastTradeMinAmountOut = trade.minAmountOut;
        lastProtocolFee = protocolFee;

        require(amountOut >= trade.minAmountOut, "moose: minAmountOut");
        SafeTransferLib.safeTransfer(ERC20(trade.tokenOut), msg.sender, amountOut);
        ExecutionAmounts memory empty;
        return (amountOut, protocolFee, empty);
    }

    function _calcGrossOut(address tokenIn, address tokenOut, uint256 amountIn) private view returns (uint256) {
        uint256 inScale = 10 ** ERC20(tokenIn).decimals();
        uint256 outScale = 10 ** ERC20(tokenOut).decimals();
        bytes32 k = keccak256(abi.encode(tokenIn, tokenOut));
        uint256 rate = liveRateWad[k];
        uint256 slope = liveSlopeWad[k];
        require(rate > 0, "moose: no route");

        uint256 uWad = Math.mulDiv(amountIn, WAD, inScale);
        uint256 impact = Math.mulDiv(slope, uWad, 2 * WAD);
        require(impact < WAD, "moose: depth exhausted");
        uint256 effInWad = Math.mulDiv(uWad, WAD - impact, WAD);
        uint256 outHumanWad = Math.mulDiv(effInWad, rate, WAD);
        return Math.mulDiv(outHumanWad, outScale, WAD);
    }

    function _calcSurplusFee(uint256 grossOut, uint256 minOut) private view returns (uint256) {
        if (surplusFeeBps == 0 || grossOut <= quotedBaselineOut || grossOut <= minOut) return 0;
        uint256 surplus = grossOut - quotedBaselineOut;
        uint256 cap = Math.mulDiv(quotedBaselineOut, surplusFeeCapBps, 10_000);
        uint256 feeable = surplus < cap ? surplus : cap;
        uint256 uncapped = Math.mulDiv(feeable, surplusFeeBps, 10_000);
        uint256 maxAllowed = grossOut - minOut;
        return uncapped < maxAllowed ? uncapped : maxAllowed;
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
        (address proxyAddr,) = factory.deployPropAMM(admin, "Moose Taker PropAMM");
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

        // Direction B: Default `allowRiskCredit == false` clamps negative risk lean to 0 (matching Maker)!
        assertFalse(mooseTaker.allowRiskCredit());
        assertEq(mooseTaker.maxRiskCreditBps(), 50);
        (uint256 clampedMinUsdc,, int256 clampedRisk) =
            mooseTaker.computeMinAmountOut(address(weth), address(usdc), 5e18, 0);
        assertEq(clampedRisk, 0);
        assertGe(clampedMinUsdc, 10_000e6);

        // Explicitly opting into risk credit lets risk-reducing unwinds lower minAmountOut!
        vm.prank(admin);
        mooseTaker.setRiskPolicy(true, 500, 0);
        (uint256 sellMinUsdc, uint256 sellReqUsd, int256 sellRiskDelta) =
            mooseTaker.computeMinAmountOut(address(weth), address(usdc), 5e18, 0);
        // Exact variance delta: ((90k)^2 - (100k)^2) * 1e-6 = -1,900; * lambda(0.005) = -$9.50!
        assertApproxEqAbs(sellRiskDelta, -int256(9.5e18), 0.05e18);
        assertLt(sellReqUsd, 9_991e18);
        assertLt(sellMinUsdc, 9_991e6);

        // Disabling a token blocks taker pricing/execution immediately!
        vm.prank(admin);
        amm.setTokenEnabled(address(weth), false);
        vm.expectRevert("taker: token disabled");
        mooseTaker.computeMinAmountOut(address(weth), address(usdc), 5e18, 0);
        vm.prank(admin);
        amm.setTokenEnabled(address(weth), true);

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
        bytes memory tooBigCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata, (abi.encodeCall(IMooseAggregator.swapDirect, (tooBig, sig)), 0, 0)
        );
        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(touched, tooBigCall);

        // Buffered trade fills cleanly and increases PropAMM WETH inventory profitably!
        IMooseAggregator.Trade memory safeTrade = _dummyTrade(address(usdc), address(weth), buf50.bufferedAmountIn, 1);
        bytes memory safeCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (safeTrade, sig)), 0, 0)
        );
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
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0, 0));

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
            (abi.encodeCall(IMooseAggregator.swapDirect, (capTrade, hex"ab")), 0, 0)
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
        mooseTaker.executeMooseSwapCalldata(mooseData, 0, 0);
        vm.prank(admin);
        vm.expectRevert("taker: only propAMM");
        mooseTaker.executeMooseSwapCalldata(mooseData, 0, 0);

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
        amm.setTokenEnabled(address(spyx), true);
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
            (abi.encodeCall(IMooseAggregator.swapDirect, (xTrade, hex"aa")), 0, 0)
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
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0, 0));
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

    // -------------------------------------------------------------------------
    // 7. Expired Bundled Prices & Planned MinAmountOutFloor Stale-Mark Guards
    // -------------------------------------------------------------------------

    function testExpiredBundledPriceAndMinAmountOutFloorBlockStaleExecution() public {
        _bootstrapUsdcWeth(100_000e6, 50e18, 0, 0, 0);
        address[] memory touched = new address[](2);
        touched[0] = address(weth);
        touched[1] = address(usdc);

        // Planned bundle moves WETH $2,000 -> $2,200; Moose only offers $2,100 (profitable vs stale $2,000, loss vs $2,200!)
        bytes memory plannedPrices = _packPrices(1e18, 2200e18);
        moose.setLiveMarket(address(weth), address(usdc), 2100e18, 0);
        IMooseAggregator.Trade memory trade = _dummyTrade(address(weth), address(usdc), 1e18, 1);
        bytes memory mooseData = abi.encodeCall(IMooseAggregator.swapDirect, (trade, hex"aa"));

        // A) If bundled prices expire (11 blocks later), executeTakerWithPrices MUST revert even with floor=0!
        uint256 snap = vm.snapshotState();
        vm.roll(block.number + 11);
        bytes memory callNoFloor = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0, 0));
        vm.prank(updater);
        vm.expectRevert(
            abi.encodeWithSelector(PropAMM.CompositeExecutionFailed.selector, bytes("maker: expired price tx"), bytes(""))
        );
        amm.executeTakerWithPrices(touched, callNoFloor, plannedPrices, 0);
        assertEq(weth.balanceOf(address(amm)), 50e18, "expired bundle must never sell WETH against stale mark");
        assertTrue(vm.revertToState(snap));

        // B) Even on direct executeTaker (no bundled prices), minAmountOutFloor = 2,200 USDC blocks stale $2,100 fill!
        bytes memory callWithFloor = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0, 2_200e6));
        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(touched, callWithFloor);
        assertEq(weth.balanceOf(address(amm)), 50e18);

        // C) If another updater pushed an EVEN HIGHER price ($2,250), a superseded (non-expired) bundle skips
        //    pushPrices cleanly, enforces max(liveMinOut=2250, floor=2200)=2250, and settles at $2,260!
        bytes memory newerPrices = _packPrices(1e18, 2250e18);
        vm.prank(updater);
        amm.pushPrices(newerPrices);
        moose.setLiveMarket(address(weth), address(usdc), 2260e18, 0);
        vm.prank(updater);
        (bool pUpdated, bool tExecuted,) = amm.executeTakerWithPrices(touched, callWithFloor, plannedPrices, 0);
        assertFalse(pUpdated, "superseded sequence should be skipped");
        assertTrue(tExecuted, "valid trade clearing both newer onchain mark and planned floor must settle");
        assertEq(usdc.balanceOf(address(amm)), 102_260e6);
    }

    // -------------------------------------------------------------------------
    // 8. Same-Category Cap Sizing & FastLane bidReserved Exclusion from WMON Cap
    // -------------------------------------------------------------------------

    function testSameCategoryCapSizing() public {
        // Same-category arb at saturated $200k cap MUST size to 0 (not revert maker: balance!)
        usdc.mint(address(amm), 100_000e6);
        weth.mint(address(amm), 100_000e18);
        weth.mint(address(moose), 100_000e18);

        vm.startPrank(admin);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(usdc),
                decimals: 6,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](1),
                pairSpreads: new uint16[](0)
            })
        );
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(weth),
                decimals: 18,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](0),
                pairSpreads: new uint16[](1)
            })
        );
        address[] memory toks = new address[](2);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        uint256[] memory tLimits = new uint256[](2);
        tLimits[0] = type(uint256).max;
        tLimits[1] = type(uint256).max;
        uint8[] memory cats = new uint8[](1);
        uint256[] memory cLimits = new uint256[](1);
        cLimits[0] = 200_000e18;
        amm.setInventoryCaps(toks, tLimits, cats, cLimits);
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        vm.stopPrank();

        uint32 gen = amm.registryGeneration();
        uint256[] memory risk = new uint256[](5);
        risk[0] = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(1) << 16) | (uint256(20) << 56)
            | (uint256(gen) << 144) | (uint256(++riskSeq) << 176);
        uint256[] memory wrappers = new uint256[](3);
        wrappers[0] = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(1) << 16) | (uint256(gen) << 32)
            | (uint256(++wrapperSeq) << 64);
        vm.startPrank(updater);
        amm.pushRiskParams(_wordsToBytes(risk));
        amm.pushWrapperParams(_wordsToBytes(wrappers));
        amm.pushPrices(_packPrices(1e18, 1e18));
        vm.stopPrank();

        PropAMMMooseTaker.MooseLaneDepth[] memory lanes = new PropAMMMooseTaker.MooseLaneDepth[](1);
        lanes[0] = PropAMMMooseTaker.MooseLaneDepth(100_000e6, 0, 0, 0);
        PropAMMMooseTaker.SizingResult memory saturated =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), 1.01e18, lanes, 2500, 10_000e6, 0);
        assertEq(saturated.bufferedAmountIn, 0, "saturated same-category cap must block net-growing arb");

        // Giving $50 headroom caps a 1% same-category arb to <= $5,000 input -> settles cleanly!
        cLimits[0] = 200_050e18;
        vm.prank(admin);
        amm.setInventoryCaps(toks, tLimits, cats, cLimits);
        PropAMMMooseTaker.SizingResult memory capped =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), 1.01e18, lanes, 2500, 10_000e6, 0);
        assertGt(capped.bufferedAmountIn, 0);
        assertLe(capped.idealAmountIn, 5_000e6);
        moose.setLiveMarket(address(usdc), address(weth), 1.01e18, 0);
        IMooseAggregator.Trade memory sameCatTrade = _dummyTrade(address(usdc), address(weth), capped.bufferedAmountIn, 1);
        bytes memory sameCatCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (sameCatTrade, hex"bb")), 0, capped.minAmountOut)
        );
        vm.prank(updater);
        amm.executeTaker(toks, sameCatCall);
    }

    function testFastLaneBidExcludedFromWmonCap() public {
        // FastLane temporarily held 3 MON bid MUST NOT trip WMON's category cap!
        (address proxy2,) = factory.deployPropAMM(admin, "FastLane WMON Cap PropAMM");
        PropAMM amm2 = PropAMM(payable(proxy2));
        PropAMMMooseTaker taker2 = new PropAMMMooseTaker(address(amm2), address(moose), admin);
        usdc.mint(address(amm2), 100_000e6);
        vm.deal(address(this), 21_000 ether);
        wmon.deposit{value: 20_500 ether}();
        wmon.transfer(address(moose), 20_500e18);
        vm.startPrank(admin);
        amm2.setUpdater(updater, true);
        amm2.setTakerContract(address(taker2));
        amm2.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(usdc),
                decimals: 6,
                category: 0,
                price: P.encodePrice(1e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](1),
                pairSpreads: new uint16[](0)
            })
        );
        amm2.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(wmon),
                decimals: 18,
                category: 1,
                price: P.encodePrice(5e16),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                covariance: new int16[](2),
                pairSpreads: new uint16[](1)
            })
        );
        address[] memory toks2 = new address[](2);
        toks2[0] = address(usdc);
        toks2[1] = address(wmon);
        {
            uint256[] memory tLimits = new uint256[](2);
            tLimits[0] = type(uint256).max;
            tLimits[1] = type(uint256).max;
            uint8[] memory cats2 = new uint8[](2);
            cats2[1] = 1;
            uint256[] memory cLimits2 = new uint256[](2);
            cLimits2[0] = type(uint256).max;
            cLimits2[1] = 1_001e18;
            amm2.setInventoryCaps(toks2, tLimits, cats2, cLimits2);
            amm2.setTokenEnabled(address(usdc), true);
            amm2.setTokenEnabled(address(wmon), true);
        }
        vm.stopPrank();

        {
            uint32 gen2 = amm2.registryGeneration();
            uint256[] memory risk2 = new uint256[](5);
            risk2[0] = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16) | (uint256(20) << 56)
                | (uint256(gen2) << 144) | (uint256(1) << 176);
            risk2[1] = uint256(1) << 165;
            uint256[] memory wrap2 = new uint256[](3);
            wrap2[0] = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16) | (uint256(gen2) << 32)
                | (uint256(1) << 64);
            uint256[] memory p2 = new uint256[](2);
            p2[0] = uint256(1) | (uint256(1) << 16) | (uint256(0x0f) << 17) | (uint256(2) << 81)
                | (uint256(S.WIRE_VERSION) << 89) | (uint256(gen2) << 97) | (uint256(block.number + 10) << 129);
            p2[1] = uint256(P.encodePrice(1e18)) | (uint256(P.encodePrice(5e16)) << 64);
            vm.startPrank(updater);
            amm2.pushRiskParams(_wordsToBytes(risk2));
            amm2.pushWrapperParams(_wordsToBytes(wrap2));
            amm2.pushPrices(_wordsToBytes(p2));
            vm.stopPrank();
        }

        moose.setLiveMarket(address(usdc), address(wmon), 20.018e18, 0);
        bytes memory wrapped;
        {
            IMooseAggregator.Trade memory wmonTrade = _dummyTrade(address(usdc), address(wmon), 1_000e6, 19_000e18);
            bytes memory wmonCall = abi.encodeCall(
                PropAMMMooseTaker.executeMooseSwapCalldata,
                (abi.encodeCall(IMooseAggregator.swapDirect, (wmonTrade, hex"cc")), 0, 0)
            );
            wrapped = abi.encodeCall(PropAMM.executeTaker, (toks2, wmonCall));
        }
        // Receiving $1,000.90 WMON under $1,001 cap with a 3 MON ($0.15) temporary bid MUST succeed!
        (bool ok,) = auction.relay{value: 3 ether}(address(amm2), updater, 3 ether, wrapped);
        assertTrue(ok, "temporary FastLane bid must be excluded from WMON category cap");
        assertEq(wmon.balanceOf(address(amm2)), 20_018e18);
        assertEq(address(amm2).balance, 0);
    }

    // -------------------------------------------------------------------------
    // 9. Rebasing xStock Exact-Debit Funding (1.75x) & 16-Lane Sizing View Gas
    // -------------------------------------------------------------------------

    function testXStockExactDebitFundingAt175MultiplierAnd16LaneSizingGas() public {
        _bootstrapUsdcWeth(200_000e6, 50e18, 0, 0, 0);

        // Part A: 16 quadratic lanes MUST fit comfortably below Monad's 30M eth_call limit!
        PropAMMMooseTaker.MooseLaneDepth[] memory manyLanes = new PropAMMMooseTaker.MooseLaneDepth[](16);
        for (uint256 i; i < 16; ++i) {
            manyLanes[i] = PropAMMMooseTaker.MooseLaneDepth(50_000e6, i * 1e13, 1e12, 1e9);
        }
        uint256 g0 = gasleft();
        PropAMMMooseTaker.SizingResult memory est16 =
            mooseTaker.estimateIdealVolume(address(usdc), address(weth), 5.025e14, manyLanes, 2500, 10_000e6, 0);
        uint256 gasUsed = g0 - gasleft();
        assertGt(est16.bufferedAmountIn, 0);
        assertLt(gasUsed, 20_000_000, "16-lane estimateIdealVolume should stay well under Monad 30M eth_call cap");

        // Part B: At 1.75x multiplier, exact share amount `floor((1e18+3)*1.75) = 1.75e18+5` leaves
        //         unrepresentable 2-wei dust if untrimmed. Pre-swap share trim MUST leave exact balance!
        spyx.setMultiplier(1.75e18);
        spyx.mintShares(address(amm), 100e18);
        int16[] memory cov2 = new int16[](3);
        uint16[] memory ps2 = new uint16[](2);
        vm.startPrank(admin);
        amm.addNewTokenWithRebasing(
            IPropAMMRegistry.NewToken({
                token: address(spyx),
                decimals: 18,
                category: 2,
                price: P.encodePrice(500e18),
                tokenBidSpread: 0,
                tokenAskSpread: 0,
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
        amm.setTokenEnabled(address(spyx), true);
        vm.stopPrank();

        uint32 gen = amm.registryGeneration();
        uint256[] memory rWords = new uint256[](5);
        rWords[0] = uint256(S.WIRE_VERSION) | (uint256(3) << 8) | (uint256(3) << 16) | (uint256(20) << 56)
            | (uint256(gen) << 144) | (uint256(++riskSeq) << 176);
        rWords[1] = (uint256(1) << 165) | (uint256(2) << 250);
        uint256[] memory wWords = new uint256[](3);
        wWords[0] = uint256(S.WIRE_VERSION) | (uint256(3) << 8) | (uint256(3) << 16) | (uint256(gen) << 32)
            | (uint256(++wrapperSeq) << 64);
        uint256[] memory pWords = new uint256[](2);
        pWords[0] = uint256(++priceSeq) | (uint256(1) << 16) | (uint256(0x3f) << 17) | (uint256(3) << 81)
            | (uint256(S.WIRE_VERSION) << 89) | (uint256(gen) << 97) | (uint256(block.number + 10) << 129);
        pWords[1] = uint256(P.encodePrice(1e18)) | (uint256(P.encodePrice(2000e18)) << 64)
            | (uint256(P.encodePrice(500e18)) << 128);
        vm.startPrank(updater);
        amm.pushRiskParams(_wordsToBytes(rWords));
        amm.pushWrapperParams(_wordsToBytes(wWords));
        amm.pushPrices(_wordsToBytes(pWords));
        vm.stopPrank();

        uint256 reprAmt = 1.75e18 + 5; // exact floor((1e18 + 3) * 1.75)
        moose.setLiveMarket(address(spyx), address(usdc), 505e18, 0);
        moose.setRequireExactCallerInputBalance(true);
        IMooseAggregator.Trade memory xTrade = _dummyTrade(address(spyx), address(usdc), reprAmt, 1);
        bytes memory xCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (xTrade, hex"dd")), 0, 0)
        );
        address[] memory touched = new address[](2);
        touched[0] = address(spyx);
        touched[1] = address(usdc);
        vm.prank(updater);
        amm.executeTaker(touched, xCall);
        assertEq(spyx.sharesOf(address(mooseTaker)), 0, "zero xStock shares may remain in taker");
    }

    function testRejectsOutOfRangeExtraSpreadUnitsInMinOutAndExecution() public {
        _bootstrapUsdcWeth(500_000e6, 200e18, 0, 0, 0);
        // An unbounded `extraSpreadUnits` previously overflowed the `int256(...)` cast inside
        // `_minAmountOut`, collapsing the required output floor toward zero.
        uint256 wrapAttack = uint256(type(int256).max) / 1000e18 * 1_000_000 + 2_000_000;
        vm.expectRevert(bytes("taker: invalid spread"));
        mooseTaker.computeMinAmountOut(address(usdc), address(weth), 1000e6, 1_000_000);

        vm.expectRevert(bytes("taker: invalid spread"));
        mooseTaker.computeMinAmountOut(address(usdc), address(weth), 1000e6, wrapAttack);

        moose.setLiveMarket(address(usdc), address(weth), 0.00055e18, 0);
        IMooseAggregator.Trade memory trade = _dummyTrade(address(usdc), address(weth), 1000e6, 1);
        bytes memory takerCall = abi.encodeCall(
            PropAMMMooseTaker.executeMooseSwapCalldata,
            (abi.encodeCall(IMooseAggregator.swapDirect, (trade, hex"ab")), wrapAttack, 0)
        );
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);
        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(touched, takerCall);
    }

    // -------------------------------------------------------------------------
    // 10. Signed 97-Byte DirectPlan Execution & Live SurplusFee Floor Sync
    // -------------------------------------------------------------------------

    function _dummyDirectPlan(address tokenIn, address tokenOut, uint256 maxInput)
        internal
        view
        returns (IMooseAggregator.DirectPlan memory p)
    {
        p.tokenIn = tokenIn;
        p.tokenOut = tokenOut;
        p.maxInput = maxInput;
        p.quoteId = keccak256(abi.encode("plan", tokenIn, tokenOut, maxInput, block.number));
        p.deadline = uint64(block.timestamp + 20);
        p.blockNumber = uint64(block.number - 1);
        p.blockHash = blockhash(block.number - 1);
        p.routes = new IMooseAggregator.Route[](1);
        p.routes[0].curve = IMooseAggregator.Curve({
            inputScale: 10 ** ERC20(tokenIn).decimals(),
            outputScale: 10 ** ERC20(tokenOut).decimals(),
            r0Wad: 5e14,
            r1Wad: -1e9,
            r2Wad: 0,
            maxInput: maxInput
        });
        p.routes[0].hops = new IMooseAggregator.Hop[](1);
        p.routes[0].hops[0].tokenIn = tokenIn;
        p.routes[0].hops[0].tokenOut = tokenOut;
        p.routes[0].hops[0].pools = new IMooseAggregator.Pool[](1);
        p.routes[0].hops[0].pools[0] = IMooseAggregator.Pool({
            dex: address(0x1111),
            pool: address(0x2222),
            inputTarget: address(0x2222),
            codeHash: keccak256("adapter"),
            data: hex"010203",
            curve: p.routes[0].curve
        });
        p.xStocks = new address[](0);
    }

    function _signDirectPlan(uint256 pk, IMooseAggregator.DirectPlan memory plan) internal view returns (bytes memory) {
        bytes32 digest = MessageHashUtils.toEthSignedMessageHash(moose.planHash(plan));
        (uint8 v, bytes32 r, bytes32 s) = vm.sign(pk, digest);
        return abi.encodePacked(plan.maxInput, r, s, v);
    }

    function testExecuteMoosePlanWithSignedDirectPlanAndSurplusFeeFloorProtection() public {
        _bootstrapUsdcWeth(200_000e6, 50e18, 0, 0, 0);
        uint256 signerPk = 0x5151;
        moose.setPlanSigner(vm.addr(signerPk));

        IMooseAggregator.DirectPlan memory plan = _dummyDirectPlan(address(usdc), address(weth), 50_000e6);
        bytes memory planSig = _signDirectPlan(signerPk, plan);
        assertEq(planSig.length, 97);

        // Live rate is 0.000501 WETH/USDC (+20 bps vs $2000 fair -> 5.01 WETH for $10k USDC).
        // Moose baseline is 4.90 WETH with 20% surplus fee (cap 5%): uncapped fee = 0.022 WETH!
        // Without setting Trade.minAmountOut = liveMinOut (5.00 WETH), netOut would be 4.988 < 5.00 -> REVERT!
        // With executeMoosePlan injecting liveMinOut = 5.00 WETH, Moose caps fee at 0.01 WETH and settles cleanly!
        moose.setLiveMarket(address(usdc), address(weth), 5.01e14, 0);
        moose.setSurplusFeeConfig(2000, 500, 4.90e18);

        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        // Reuse the SAME signed 97-byte plan at $10,000 USDC:
        {
            (uint256 expectedMin1,,) = mooseTaker.computeMinAmountOut(address(usdc), address(weth), 10_000e6, 0);
            bytes memory call1 = abi.encodeCall(
                PropAMMMooseTaker.executeMoosePlan, (plan, planSig, 10_000e6, 1_500_000, 0, 0)
            );
            vm.prank(updater);
            bytes memory ret1 = amm.executeTaker(touched, call1);
            (uint256 in1, uint256 out1, uint256 min1) = abi.decode(ret1, (uint256, uint256, uint256));
            assertEq(in1, 10_000e6);
            assertEq(min1, expectedMin1);
            assertEq(moose.lastTradeMinAmountOut(), expectedMin1, "executeMoosePlan must embed live minAmountOut into Trade");
            assertEq(moose.lastProtocolFee(), 5.01e18 - expectedMin1, "Moose SurplusFee must be capped at grossOut - liveMinOut");
            assertEq(out1, expectedMin1);
        }

        // Reuse the EXACT SAME 97-byte plan signature at a different size ($4,000 USDC) with bundled fresh prices!
        {
            moose.setSurplusFeeConfig(0, 0, 0);
            bytes memory freshPrices = _packPrices(1e18, 2000e18);
            bytes memory call2 = abi.encodeCall(
                PropAMMMooseTaker.executeMoosePlan, (plan, planSig, 4_000e6, 2_000_000, 0, 2e18)
            );
            vm.prank(updater);
            (bool pOk, bool tOk, bytes memory ret2) = amm.executeTakerWithPrices(touched, call2, freshPrices, 0);
            assertTrue(pOk && tOk);
            (uint256 in2, uint256 out2,) = abi.decode(ret2, (uint256, uint256, uint256));
            assertEq(in2, 4_000e6);
            assertEq(out2, 2.004e18);
        }

        // Guard rails: wrong sig length, maxInput mismatch, amountIn > maxInput, bad exec gas, non-PropAMM caller.
        vm.prank(attacker);
        vm.expectRevert("taker: only propAMM");
        mooseTaker.executeMoosePlan(plan, planSig, 1_000e6, 1_000_000, 0, 0);

        bytes memory shortSig = hex"1234";
        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(
            touched, abi.encodeCall(PropAMMMooseTaker.executeMoosePlan, (plan, shortSig, 1_000e6, 1_000_000, 0, 0))
        );

        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(
            touched, abi.encodeCall(PropAMMMooseTaker.executeMoosePlan, (plan, planSig, 50_001e6, 1_000_000, 0, 0))
        );

        vm.prank(updater);
        vm.expectRevert();
        amm.executeTaker(
            touched, abi.encodeCall(PropAMMMooseTaker.executeMoosePlan, (plan, planSig, 1_000e6, 499_999, 0, 0))
        );
    }

    function testExecuteMooseSwapCalldataPatchesMinAmountOutFor97ByteDirectPlan() public {
        _bootstrapUsdcWeth(200_000e6, 50e18, 0, 0, 0);
        uint256 signerPk = 0x5151;
        moose.setPlanSigner(vm.addr(signerPk));

        IMooseAggregator.DirectPlan memory plan = _dummyDirectPlan(address(usdc), address(weth), 50_000e6);
        bytes memory planSig = _signDirectPlan(signerPk, plan);

        // Offchain encoded `swapDirect` with a looser `trade.minAmountOut = 1` (e.g. before a bundled price
        // update raised fair value); onchain `executeMooseSwapCalldata` MUST detect the 97-byte plan sig
        // and patch `trade.minAmountOut` in-place to live `5e18` so Moose's SurplusFee is capped cleanly!
        moose.setLiveMarket(address(usdc), address(weth), 5.01e14, 0);
        moose.setSurplusFeeConfig(2000, 500, 4.90e18);

        IMooseAggregator.Trade memory trade = IMooseAggregator.Trade({
            tokenIn: plan.tokenIn,
            tokenOut: plan.tokenOut,
            amountIn: 10_000e6,
            minAmountOut: 1,
            quoteId: plan.quoteId,
            deadline: plan.deadline,
            blockNumber: plan.blockNumber,
            blockHash: plan.blockHash,
            executionGas: 1_500_000,
            routes: plan.routes,
            xStocks: plan.xStocks
        });
        bytes memory swapDirectData = abi.encodeCall(IMooseAggregator.swapDirect, (trade, planSig));
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (swapDirectData, 0, 0));
        address[] memory touched = new address[](2);
        touched[0] = address(usdc);
        touched[1] = address(weth);

        (uint256 expectedMin,,) = mooseTaker.computeMinAmountOut(address(usdc), address(weth), 10_000e6, 0);
        vm.prank(updater);
        bytes memory ret = amm.executeTaker(touched, takerCall);
        (uint256 spentIn, uint256 gotOut, uint256 minOut) = abi.decode(ret, (uint256, uint256, uint256));
        assertEq(spentIn, 10_000e6);
        assertEq(minOut, expectedMin);
        assertEq(gotOut, expectedMin);
        assertEq(moose.lastTradeMinAmountOut(), expectedMin, "97-byte plan calldata must patch trade.minAmountOut in-place");
        assertEq(moose.lastProtocolFee(), 5.01e18 - expectedMin);
    }

    function testCrossLanguageDirectPlanAbiGoldenVectors() public {
        vm.chainId(143);
        address usdcAddr = address(0x7575757575757575757575757575757575757575);
        address wmonAddr = address(0x3b3B3b3b3B3B3b3B3b3B3b3b3b3B3B3B3b3b3b3b);
        address midAddr = address(0x9999999999999999999999999999999999999999);
        address aggAddr = address(0xD1d1d1D1d1d1D1d1D1D1D1d1d1D1D1D1d1D1d1d1);

        IMooseAggregator.Curve memory c1 = IMooseAggregator.Curve({
            inputScale: 1_000_000,
            outputScale: 1_000_000_000_000_000_000,
            r0Wad: 123_568_965_587_029_467_249,
            r1Wad: -14_419_659_196_258,
            r2Wad: -777_123,
            maxInput: 5_000_000_000
        });
        IMooseAggregator.Curve memory c2 = IMooseAggregator.Curve({
            inputScale: 1_000_000,
            outputScale: 1_000_000_000_000_000_000,
            r0Wad: 123_000_000_000_000_000_000,
            r1Wad: 0,
            r2Wad: 0,
            maxInput: 2_000_000_000
        });

        IMooseAggregator.DirectPlan memory plan;
        plan.tokenIn = usdcAddr;
        plan.tokenOut = wmonAddr;
        plan.maxInput = 5_000_000_000;
        plan.quoteId = bytes32(uint256(0x5555555555555555555555555555555555555555555555555555555555555555));
        plan.deadline = 1_750_000_020;
        plan.blockNumber = 100;
        plan.blockHash = bytes32(uint256(0x6666666666666666666666666666666666666666666666666666666666666666));
        plan.xStocks = new address[](1);
        plan.xStocks[0] = address(0x4444444444444444444444444444444444444444);

        plan.routes = new IMooseAggregator.Route[](2);
        // Route 0: 1 hop, 2 pools (3-byte data + empty data)
        plan.routes[0].curve = c1;
        plan.routes[0].hops = new IMooseAggregator.Hop[](1);
        plan.routes[0].hops[0].tokenIn = usdcAddr;
        plan.routes[0].hops[0].tokenOut = wmonAddr;
        plan.routes[0].hops[0].pools = new IMooseAggregator.Pool[](2);
        plan.routes[0].hops[0].pools[0] = IMooseAggregator.Pool({
            dex: address(0x1111111111111111111111111111111111111111),
            pool: address(0x2222222222222222222222222222222222222222),
            inputTarget: address(0x2222222222222222222222222222222222222222),
            codeHash: bytes32(uint256(0x3333333333333333333333333333333333333333333333333333333333333333)),
            data: hex"010203",
            curve: c1
        });
        plan.routes[0].hops[0].pools[1] = IMooseAggregator.Pool({
            dex: address(0x1212121212121212121212121212121212121212),
            pool: address(0x2323232323232323232323232323232323232323),
            inputTarget: address(0x1212121212121212121212121212121212121212),
            codeHash: bytes32(uint256(0x3434343434343434343434343434343434343434343434343434343434343434)),
            data: hex"",
            curve: c2
        });

        // Route 1: 2 hops, 1 pool each (33-byte multi-word data)
        plan.routes[1].curve = c2;
        plan.routes[1].hops = new IMooseAggregator.Hop[](2);
        plan.routes[1].hops[0].tokenIn = usdcAddr;
        plan.routes[1].hops[0].tokenOut = midAddr;
        plan.routes[1].hops[0].pools = new IMooseAggregator.Pool[](1);
        plan.routes[1].hops[0].pools[0] = IMooseAggregator.Pool({
            dex: address(0x1111111111111111111111111111111111111111),
            pool: address(0x2424242424242424242424242424242424242424),
            inputTarget: address(0x2424242424242424242424242424242424242424),
            codeHash: bytes32(uint256(0x3333333333333333333333333333333333333333333333333333333333333333)),
            data: hex"a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf01",
            curve: c2
        });
        plan.routes[1].hops[1].tokenIn = midAddr;
        plan.routes[1].hops[1].tokenOut = wmonAddr;
        plan.routes[1].hops[1].pools = new IMooseAggregator.Pool[](1);
        plan.routes[1].hops[1].pools[0] = IMooseAggregator.Pool({
            dex: address(0x1111111111111111111111111111111111111111),
            pool: address(0x2525252525252525252525252525252525252525),
            inputTarget: address(0x2525252525252525252525252525252525252525),
            codeHash: bytes32(uint256(0x3333333333333333333333333333333333333333333333333333333333333333)),
            data: hex"0000000000000000000000000000000000000000000000000000000000000001",
            curve: c2
        });

        bytes32 routesHash = keccak256(abi.encode(plan.routes));
        bytes32 xStocksHash = keccak256(abi.encode(plan.xStocks));
        bytes32 planTypehash = keccak256(
            "MooseDirectSwapPlan(uint256 chainId,address aggregator,address tokenIn,address tokenOut,uint256 maxInput,bytes32 quoteId,uint64 deadline,uint64 blockNumber,bytes32 blockHash,bytes32 routesHash,bytes32 xStocksHash)"
        );
        bytes32 planHash = keccak256(
            abi.encode(
                planTypehash,
                uint256(143),
                aggAddr,
                plan.tokenIn,
                plan.tokenOut,
                plan.maxInput,
                plan.quoteId,
                plan.deadline,
                plan.blockNumber,
                plan.blockHash,
                routesHash,
                xStocksHash
            )
        );
        bytes memory sig97;
        {
            (uint8 v, bytes32 r, bytes32 s) = vm.sign(0x5151, MessageHashUtils.toEthSignedMessageHash(planHash));
            sig97 = abi.encodePacked(plan.maxInput, r, s, v);
        }
        IMooseAggregator.Trade memory trade = IMooseAggregator.Trade({
            tokenIn: plan.tokenIn,
            tokenOut: plan.tokenOut,
            amountIn: 1_000_000_000,
            minAmountOut: 120_000_000_000_000_000_000,
            quoteId: plan.quoteId,
            deadline: plan.deadline,
            blockNumber: plan.blockNumber,
            blockHash: plan.blockHash,
            executionGas: 1_500_000,
            routes: plan.routes,
            xStocks: plan.xStocks
        });
        bytes memory swapDirectCalldata = abi.encodeCall(IMooseAggregator.swapDirect, (trade, sig97));
        bytes memory executePlanCalldata = abi.encodeCall(
            PropAMMMooseTaker.executeMoosePlan,
            (plan, sig97, 1_000_000_000, 1_500_000, 50, 120_000_000_000_000_000_000)
        );

        // Pin canonical Solidity ABI digests (mirrored byte-for-byte in carlo-core::wire tests).
        assertEq(routesHash, bytes32(0x18adb4a8a5cc08b2a53dd6ee49d4e0ffa6f6f830c2d8a331821bd4f51a273f01));
        assertEq(xStocksHash, bytes32(0xae1676cc51f9a5039c03d4afb074895c7f9d52e2266f9b9cafe6e76ea99134ab));
        assertEq(planHash, bytes32(0xb9b186bd29781bfe276aadad7ad5e8e574847ed90872c09a3034d36f725b7a64));
        assertEq(keccak256(sig97), bytes32(0xa028fcc7f07ba0c52625fbd4ab7758003a7e34ff0b1cb3ca43b3da6ddb4ffe02));
        assertEq(keccak256(swapDirectCalldata), bytes32(0x14243be1dbfc092b84782189fa3a367809f9ec88d5dd0c5d84a0275d166546ef));
        assertEq(keccak256(executePlanCalldata), bytes32(0xfc4a8100af15254a9df0b5db664d29e22eb3c560e39de66348a1808cdfcabdae));
        assertEq(sig97.length, 97);
    }
}
