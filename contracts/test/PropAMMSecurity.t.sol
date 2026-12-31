// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Test} from "forge-std/Test.sol";
import {ERC1967Proxy} from "@openzeppelin/contracts/proxy/ERC1967/ERC1967Proxy.sol";
import {ERC20} from "solmate/tokens/ERC20.sol";
import {PropAMM} from "../src/PropAMM.sol";
import {PropAMMFactory, PropAMMBeacon} from "../src/PropAMMFactory.sol";
import {PropAMMMooseTaker} from "../src/PropAMMMooseTaker.sol";
import {IPropAMMRegistry} from "../src/interfaces/IPropAMMRegistry.sol";
import {IFeeFundHolder} from "../src/interfaces/IFeeFundHolder.sol";
import {IMooseAggregator} from "../src/interfaces/IMooseAggregator.sol";
import {PropAMMStorage as S} from "../src/libraries/PropAMMStorage.sol";
import {PropAMMPoolData as P} from "../src/libraries/PropAMMPoolData.sol";
import {MockMooseAggregator} from "./PropAMMMooseTaker.t.sol";
import {
    MockERC20,
    MockWMON,
    MockFastLaneAuction,
    MockNeverlandAToken,
    MockNeverlandPool,
    MockEulerEVC,
    MockEulerVault
} from "./Mocks.sol";

/// @notice Malicious IFeeFundHolder that probes state-mutating cache reentrancy AND read-only
///         reentrancy from inside `swapWithExtraFees`'s untrusted `feeRecipient` callback.
contract ReentrantFeeHolder is IFeeFundHolder {
    PropAMM public immutable AMM;
    address public immutable TOKEN_IN;
    address public immutable TOKEN_OUT;

    bool public preheatBlocked;
    bool public cachedQuoteBlocked;
    bool public viewQuoteBlocked;
    bool public priceBlocked;
    bool public limitsBlocked;
    bool public pairReadyBlocked;
    bool public takerContextBlocked;

    constructor(PropAMM amm_, address tokenIn_, address tokenOut_) {
        AMM = amm_;
        TOKEN_IN = tokenIn_;
        TOKEN_OUT = tokenOut_;
    }

    function checkSetFeeToken(address) external override {
        try AMM.preheatMakerQuote(TOKEN_IN, TOKEN_OUT) {}
        catch {
            preheatBlocked = true;
        }
        try AMM.makerQuoteExactInputCached(TOKEN_IN, TOKEN_OUT, 100e6) {}
        catch {
            cachedQuoteBlocked = true;
        }
        try AMM.makerQuoteExactInput(TOKEN_IN, TOKEN_OUT, 100e6) {}
        catch {
            viewQuoteBlocked = true;
        }
        uint256[] memory amounts = new uint256[](1);
        amounts[0] = 100e6;
        try AMM.price(AMM.PROP_AMM_POOL_ID(), TOKEN_IN, TOKEN_OUT, amounts) {}
        catch {
            priceBlocked = true;
        }
        try AMM.getLimits(AMM.PROP_AMM_POOL_ID(), TOKEN_IN, TOKEN_OUT) {}
        catch {
            limitsBlocked = true;
        }
        try AMM.isPairReady(TOKEN_IN, TOKEN_OUT) {}
        catch {
            pairReadyBlocked = true;
        }
        try AMM.takerPricingContext(TOKEN_IN, TOKEN_OUT) {}
        catch {
            takerContextBlocked = true;
        }
    }

    function confirmFee(address, uint256, uint256) external override {}
}

/// @notice Malicious ERC-20 token with transfer callback attempting cross-function reentrancy
///         when borrowed directly via `takerBorrowInventory`.
contract CallbackERC20 is ERC20 {
    address public callbackTarget;
    bytes public callbackData;
    bool public armed;
    bool public lastCallbackReverted;

    constructor(string memory n, string memory s, uint8 d) ERC20(n, s, d) {}

    function mint(address to, uint256 amount) external {
        _mint(to, amount);
    }

    function arm(address target, bytes calldata data) external {
        callbackTarget = target;
        callbackData = data;
        armed = true;
        lastCallbackReverted = false;
    }

    function transfer(address to, uint256 amount) public override returns (bool) {
        bool ok = super.transfer(to, amount);
        if (armed) {
            armed = false;
            (bool cbOk,) = callbackTarget.call(callbackData);
            lastCallbackReverted = !cbOk;
        }
        return ok;
    }
}

/// @notice Custom taker contract used to test both direct `taker*` hook reentrancy AND nested
///         hook reentrancy during an active `executeTaker` session.
contract DirectTakerHarness {
    PropAMM public immutable AMM;
    address public reenterTarget;
    bytes public reenterCalldata;
    bool public armed;
    bool public lastEthReenterReverted;

    constructor(PropAMM amm_) {
        AMM = amm_;
    }

    function directBorrowToken(address token, uint256 amount, address to) external {
        AMM.takerBorrowInventory(token, amount, to);
    }

    function directBorrowNative(uint256 amount, address payable to) external {
        AMM.takerBorrowNative(amount, to);
    }

    function armOnReceive(address target, bytes calldata data) external {
        reenterTarget = target;
        reenterCalldata = data;
        armed = true;
        lastEthReenterReverted = false;
    }

    function sessionBorrowWithCallback(address token, address otherToken, uint256 amount) external {
        AMM.takerPricingContext(token, otherToken);
        AMM.takerBorrowInventory(token, amount, address(this));
    }

    receive() external payable {
        if (armed) {
            armed = false;
            (bool ok,) = reenterTarget.call(reenterCalldata);
            lastEthReenterReverted = !ok;
        }
    }
}

contract PropAMMSecurityTest is Test {
    address internal factoryOwner = makeAddr("factoryOwner");
    address internal admin = makeAddr("admin");
    address internal newAdmin = makeAddr("newAdmin");
    address internal updater1 = makeAddr("updater1");
    address internal updater2 = makeAddr("updater2");
    address internal refiller = makeAddr("gasRefiller");
    address internal lendingMgr = makeAddr("lendingManager");
    address internal trader = makeAddr("trader");
    address internal attacker = makeAddr("attacker");

    PropAMM internal impl;
    PropAMMFactory internal factory;
    PropAMM internal amm;
    PropAMMBeacon internal beacon;

    MockWMON internal wmon;
    MockERC20 internal usdc;
    MockERC20 internal weth;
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
        auction = new MockFastLaneAuction();

        impl = new PropAMM();
        PropAMMFactory factoryImpl = new PropAMMFactory();
        ERC1967Proxy factoryProxy = new ERC1967Proxy(
            address(factoryImpl),
            abi.encodeCall(PropAMMFactory.initialize, (address(impl), address(wmon), address(auction), factoryOwner))
        );
        factory = PropAMMFactory(address(factoryProxy));

        (address proxyAddr, address beaconAddr) = factory.deployPropAMM(admin, "Security Test PropAMM");
        amm = PropAMM(payable(proxyAddr));
        beacon = PropAMMBeacon(beaconAddr);

        vm.startPrank(admin);
        amm.setUpdater(updater1, true);
        amm.setUpdater(updater2, true);
        amm.setGasRefiller(refiller);
        amm.setLendingManager(lendingMgr);
        vm.stopPrank();
    }

    function _bootstrapTwoTokenPool() internal {
        usdc.mint(address(amm), 500_000e6);
        weth.mint(address(amm), 200e18);

        vm.startPrank(admin);
        int16[] memory cov0 = new int16[](1);
        cov0[0] = 0;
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
                pairSpreads: new uint16[](0),
                covariance: cov0
            })
        );

        uint16[] memory ps = new uint16[](1);
        ps[0] = 0;
        int16[] memory cov1 = new int16[](2);
        cov1[0] = 0;
        cov1[1] = 1000;
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(weth),
                decimals: 18,
                category: 1,
                price: P.encodePrice(2000e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                pairSpreads: ps,
                covariance: cov1
            })
        );

        address[] memory toks = new address[](2);
        toks[0] = address(usdc);
        toks[1] = address(weth);
        uint256[] memory tokCaps = new uint256[](2);
        tokCaps[0] = type(uint256).max;
        tokCaps[1] = type(uint256).max;
        uint8[] memory cats = new uint8[](2);
        cats[0] = 0;
        cats[1] = 1;
        uint256[] memory catCaps = new uint256[](2);
        catCaps[0] = type(uint256).max;
        catCaps[1] = type(uint256).max;
        amm.setInventoryCaps(toks, tokCaps, cats, catCaps);

        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(weth), true);
        amm.setPairEnabled(address(usdc), address(weth), true);
        vm.stopPrank();

        _publishRisk(0);
        _publishWrappers();
        _publishPrices(1e18, 2000e18);
    }

    function _publishRisk(uint32 lambdaQ) internal {
        ++riskSeq;
        uint256 header = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16)
            | (uint256(lambdaQ) << 24) | (uint256(20) << 56) | (uint256(50) << 64)
            | (uint256(amm.makerLendingSequence()) << 112) | (uint256(amm.registryGeneration()) << 144)
            | (uint256(riskSeq) << 176);
        uint256 catWord = (uint256(0) << 80) | ((uint256(1) << 80) << 85);
        uint256 covWord = uint256(uint16(int16(1000))) << 32;
        uint256 tokPolicyWord = (uint256(100) | (uint256(100) << 16))
            | ((uint256(100) | (uint256(100) << 16)) << 48);
        uint256 pairWord = 0;
        bytes memory payload = abi.encodePacked(header, catWord, covWord, tokPolicyWord, pairWord);
        vm.prank(updater1);
        amm.pushRiskParams(payload);
    }

    function _publishWrappers() internal {
        ++wrapperSeq;
        uint256 header = uint256(S.WIRE_VERSION) | (uint256(2) << 8) | (uint256(2) << 16)
            | (uint256(amm.registryGeneration()) << 32) | (uint256(wrapperSeq) << 64);
        bytes memory payload = abi.encodePacked(header, uint256(0), uint256(0));
        vm.prank(updater1);
        amm.pushWrapperParams(payload);
    }

    function _publishPrices(uint256 p0, uint256 p1) internal {
        ++priceSeq;
        uint256 header = uint256(priceSeq) | (uint256(1) << 16) | (uint256(0x0f) << 17) | (uint256(2) << 81)
            | (uint256(S.WIRE_VERSION) << 89) | (uint256(amm.registryGeneration()) << 97)
            | (uint256(block.number + 10) << 129);
        uint256 pWord = uint256(P.encodePrice(p0)) | (uint256(P.encodePrice(p1)) << 64);
        bytes memory payload = abi.encodePacked(header, pWord);
        vm.prank(updater1);
        amm.pushPrices(payload);
    }

    // =========================================================================
    // 1. High #1: gasRefiller bounded unwrap & per-updater balance ceiling
    // =========================================================================
    function testGasRefillerCannotOverUnwrapOrExceedPerUpdaterCap() public {
        _bootstrapTwoTokenPool();

        vm.startPrank(admin);
        amm.setNativeBidReserveFloor(5 ether);
        amm.setNativeBidReserveTarget(10 ether);
        vm.stopPrank();

        // Seed PropAMM with 5 MON native + 1,000 WMON trading inventory
        vm.deal(address(amm), 5 ether);
        vm.deal(address(this), 1_000 ether);
        wmon.deposit{value: 1_000 ether}();
        wmon.transfer(address(amm), 1_000 ether);

        // 1) Zero-refill WMON drain attempt MUST revert
        address[] memory r1 = new address[](1);
        r1[0] = updater1;
        uint256[] memory aZero = new uint256[](1);
        aZero[0] = 0;
        vm.prank(refiller);
        vm.expectRevert("propamm: zero refill");
        amm.refillUpdaters(r1, aZero, 100 ether);

        // 2) Excessive unwrapWmonAmount > totalAmount MUST revert
        uint256[] memory aSmall = new uint256[](1);
        aSmall[0] = 1 ether;
        vm.prank(refiller);
        vm.expectRevert("propamm: excess unwrap");
        amm.refillUpdaters(r1, aSmall, 50 ether);

        // 3) Single grant exceeding default 250 MON cap MUST revert
        uint256[] memory aHuge = new uint256[](1);
        aHuge[0] = 300 ether;
        vm.prank(refiller);
        vm.expectRevert("propamm: refill balance cap");
        amm.refillUpdaters(r1, aHuge, 300 ether);

        // 4) Duplicate recipient [updater1, updater1] attempting to bypass cap MUST revert
        address[] memory rDup = new address[](2);
        rDup[0] = updater1;
        rDup[1] = updater1;
        uint256[] memory aDup = new uint256[](2);
        aDup[0] = 150 ether;
        aDup[1] = 150 ether;
        vm.prank(refiller);
        vm.expectRevert("propamm: refill balance cap");
        amm.refillUpdaters(rDup, aDup, 300 ether);

        // 5) Incoming native MON race: pool gets +2 MON before refill; unwrap clamps to shortfall (3 MON, not 5 MON)
        vm.deal(address(amm), 7 ether);
        uint256[] memory a5 = new uint256[](1);
        a5[0] = 5 ether;
        uint256 wmonBefore = wmon.balanceOf(address(amm));
        vm.prank(refiller);
        amm.refillUpdaters(r1, a5, 5 ether);
        assertEq(wmonBefore - wmon.balanceOf(address(amm)), 3 ether, "must clamp unwrap strictly to shortfall");
        assertEq(updater1.balance, 5 ether);
        assertEq(address(amm).balance, 5 ether);

        // 6) Setting cap to 0 disables delegated gasRefiller, while admin can still refill
        vm.prank(admin);
        amm.setMaxUpdaterRefillBalance(0);
        vm.prank(refiller);
        vm.expectRevert("propamm: refill cap unset");
        amm.refillUpdaters(r1, a5, 5 ether);

        vm.prank(admin);
        amm.refillUpdaters(r1, a5, 5 ether);
        assertEq(updater1.balance, 10 ether);
    }

    // =========================================================================
    // 2. High #2: Direct & nested taker* hook reentrancy protection
    // =========================================================================
    function testDirectTakerHookBlocksReentrancyAndNestedTakerHooks() public {
        // Deploy pool with a CallbackERC20 + USDC
        CallbackERC20 cbTok = new CallbackERC20("Callback", "CB", 18);
        cbTok.mint(address(amm), 1_000e18);
        usdc.mint(address(amm), 500_000e6);

        vm.startPrank(admin);
        int16[] memory cov0 = new int16[](1);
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
                pairSpreads: new uint16[](0),
                covariance: cov0
            })
        );
        uint16[] memory ps = new uint16[](1);
        int16[] memory cov1 = new int16[](2);
        amm.addNewToken(
            IPropAMMRegistry.NewToken({
                token: address(cbTok),
                decimals: 18,
                category: 1,
                price: P.encodePrice(10e18),
                tokenBidSpread: 100,
                tokenAskSpread: 100,
                volumeRate: 0,
                categorySpread: 0,
                inventory: 0,
                pairSpreads: ps,
                covariance: cov1
            })
        );
        amm.setTokenEnabled(address(usdc), true);
        amm.setTokenEnabled(address(cbTok), true);
        amm.setPairEnabled(address(usdc), address(cbTok), true);
        DirectTakerHarness harness = new DirectTakerHarness(amm);
        amm.setTakerContract(address(harness));
        vm.stopPrank();

        _publishRisk(0);
        _publishWrappers();
        _publishPrices(1e18, 10e18);

        // Case A: Direct takerBorrowInventory -> token callback attempts to re-enter preheatMakerQuote
        cbTok.arm(address(amm), abi.encodeCall(PropAMM.preheatMakerQuote, (address(usdc), address(cbTok))));
        harness.directBorrowToken(address(cbTok), 1e18, address(harness));
        assertTrue(cbTok.lastCallbackReverted(), "direct takerBorrowInventory must block cross-function reentrancy");

        // Case B: Direct takerBorrowInventory -> token callback attempts read-only reentrancy on makerQuoteExactInput
        cbTok.arm(address(amm), abi.encodeCall(PropAMM.makerQuoteExactInput, (address(usdc), address(cbTok), 100e6)));
        harness.directBorrowToken(address(cbTok), 1e18, address(harness));
        assertTrue(cbTok.lastCallbackReverted(), "direct takerBorrowInventory must block read-only reentrancy");

        // Case C: Direct takerBorrowNative -> ETH receive() attempts to re-enter preheatMakerQuote & takerBorrowNative
        vm.deal(address(amm), 10 ether);
        harness.armOnReceive(address(amm), abi.encodeCall(PropAMM.preheatMakerQuote, (address(usdc), address(cbTok))));
        harness.directBorrowNative(1 ether, payable(address(harness)));
        assertTrue(harness.lastEthReenterReverted(), "direct takerBorrowNative must block cross-function reentrancy");

        harness.armOnReceive(
            address(amm), abi.encodeCall(PropAMM.takerBorrowNative, (1 ether, payable(address(harness))))
        );
        harness.directBorrowNative(1 ether, payable(address(harness)));
        assertTrue(harness.lastEthReenterReverted(), "direct takerBorrowNative must block nested taker hook call");

        // Case D: Inside executeTaker session, callback attempting nested takerBorrowInventory reverts
        cbTok.arm(
            address(harness),
            abi.encodeCall(DirectTakerHarness.directBorrowToken, (address(cbTok), 1e18, address(harness)))
        );
        address[] memory touched = new address[](1);
        touched[0] = address(cbTok);
        vm.prank(updater1);
        amm.executeTaker(
            touched,
            abi.encodeCall(DirectTakerHarness.sessionBorrowWithCallback, (address(cbTok), address(usdc), 1e18))
        );
        assertTrue(cbTok.lastCallbackReverted(), "active taker session must block nested taker hook reentrancy");
    }

    // =========================================================================
    // 3. Medium #3: swapWithExtraFees blocks cache & read-only reentrancy
    // =========================================================================
    function testSwapWithExtraFeesBlocksReadOnlyAndCacheReentrancy() public {
        _bootstrapTwoTokenPool();

        ReentrantFeeHolder evilHolder = new ReentrantFeeHolder(amm, address(usdc), address(weth));
        usdc.mint(trader, 10_000e6);

        vm.startPrank(trader);
        usdc.approve(address(amm), 10_000e6);
        uint256 out = amm.swapWithExtraFees(
            address(usdc), address(weth), 5_000e6, 1, block.timestamp + 60, 1_000, address(evilHolder)
        );
        vm.stopPrank();

        assertGt(out, 0);
        assertTrue(evilHolder.preheatBlocked(), "preheatMakerQuote must revert inside swap callback");
        assertTrue(evilHolder.cachedQuoteBlocked(), "makerQuoteExactInputCached must revert inside swap callback");
        assertTrue(evilHolder.viewQuoteBlocked(), "makerQuoteExactInput must revert inside swap callback");
        assertTrue(evilHolder.priceBlocked(), "ERC-7815 price() must revert inside swap callback");
        assertTrue(evilHolder.limitsBlocked(), "ERC-7815 getLimits() must revert inside swap callback");
        assertTrue(evilHolder.pairReadyBlocked(), "isPairReady() must revert inside swap callback");
        assertTrue(evilHolder.takerContextBlocked(), "takerPricingContext() must revert inside swap callback");
    }

    // =========================================================================
    // 4. Medium #4 + Low #6: 2-step PropAMMBeacon, disabled renounce, cancel helpers
    // =========================================================================
    function testBeaconTwoStepOwnershipAndDisabledRenounceAndFactoryGuards() public {
        // Beacon owner starts as admin; single-step transferOwnership does NOT immediately transfer
        assertEq(beacon.owner(), admin);
        vm.prank(admin);
        beacon.transferOwnership(newAdmin);
        assertEq(beacon.owner(), admin, "beacon ownership must not change before acceptOwnership");
        assertEq(beacon.pendingOwner(), newAdmin);

        // Random attacker cannot accept
        vm.prank(attacker);
        vm.expectRevert();
        beacon.acceptOwnership();

        // Owner can cancel via transferOwnership(address(0))
        vm.prank(admin);
        beacon.transferOwnership(address(0));
        assertEq(beacon.pendingOwner(), address(0));

        // Renounce is permanently disabled
        vm.prank(admin);
        vm.expectRevert("beacon: renounce disabled");
        beacon.renounceOwnership();

        // Proper 2-step completion
        vm.prank(admin);
        beacon.transferOwnership(newAdmin);
        vm.prank(newAdmin);
        beacon.acceptOwnership();
        assertEq(beacon.owner(), newAdmin);

        // PropAMM cancelAdminTransfer & PropAMMFactory cancelOwnershipTransfer
        vm.prank(admin);
        amm.transferAdmin(newAdmin);
        assertEq(amm.pendingAdmin(), newAdmin);
        vm.prank(admin);
        amm.cancelAdminTransfer();
        assertEq(amm.pendingAdmin(), address(0));

        vm.prank(factoryOwner);
        factory.transferOwnership(newAdmin);
        assertEq(factory.pendingOwner(), newAdmin);
        vm.prank(factoryOwner);
        factory.cancelOwnershipTransfer();
        assertEq(factory.pendingOwner(), address(0));

        // Factory rejects self-address in addImplementation and setDefaultAddresses
        vm.startPrank(factoryOwner);
        vm.expectRevert("factory: invalid implementation");
        factory.addImplementation(address(factory));
        vm.expectRevert("factory: invalid wmon");
        factory.setDefaultAddresses(address(factory), address(auction));
        vm.expectRevert("factory: invalid auction");
        factory.setDefaultAddresses(address(wmon), address(factory));
        vm.stopPrank();
    }

    // =========================================================================
    // 5. Medium #4b + Low #3: PropAMMMooseTaker 2-step admin & auto-reconcile tokenOut
    // =========================================================================
    function testMooseTakerTwoStepAdminAndAutoReconcileTokenOut() public {
        _bootstrapTwoTokenPool();

        MockMooseAggregator moose = new MockMooseAggregator();
        PropAMMMooseTaker taker = new PropAMMMooseTaker(address(amm), address(moose), admin);

        // 2-step admin transfer + cancel
        vm.prank(admin);
        taker.transferAdmin(newAdmin);
        assertEq(taker.admin(), admin);
        assertEq(taker.pendingAdmin(), newAdmin);
        vm.prank(attacker);
        vm.expectRevert("taker: not pending admin");
        taker.acceptAdmin();
        vm.prank(admin);
        taker.cancelAdminTransfer();
        assertEq(taker.pendingAdmin(), address(0));
        vm.prank(admin);
        taker.transferAdmin(newAdmin);
        vm.prank(newAdmin);
        taker.acceptAdmin();
        assertEq(taker.admin(), newAdmin);

        // Register taker and execute Moose swap with EMPTY tokensTouched[]!
        // Page 0 accounted inventory for BOTH tokenIn (USDC) and tokenOut (WETH) MUST reconcile!
        vm.prank(admin);
        amm.setTakerContract(address(taker));

        weth.mint(address(moose), 100e18);
        moose.setLiveMarket(address(usdc), address(weth), 0.00055e18, 0); // 10% better than $2000 mark

        IMooseAggregator.Trade memory trade = IMooseAggregator.Trade({
            tokenIn: address(usdc),
            tokenOut: address(weth),
            amountIn: 2_000e6,
            minAmountOut: 1.05e18,
            quoteId: bytes32(uint256(1)),
            deadline: uint64(block.timestamp + 60),
            blockNumber: uint64(block.number),
            blockHash: bytes32(0),
            executionGas: 500_000,
            routes: new IMooseAggregator.Route[](0),
            xStocks: new address[](0)
        });
        bytes memory mooseData = abi.encodeCall(IMooseAggregator.swapDirect, (trade, hex"1234"));
        bytes memory takerCall = abi.encodeCall(PropAMMMooseTaker.executeMooseSwapCalldata, (mooseData, 0, 0));

        uint256 wethBefore = weth.balanceOf(address(amm));
        vm.prank(updater1);
        amm.executeTaker(new address[](0), takerCall);

        uint256 wethAfter = weth.balanceOf(address(amm));
        assertGt(wethAfter, wethBefore);
        // Check Page 0 INVENTORY slot directly via getPoolData: WETH accounted units (index 1) must match physical!
        IPropAMMRegistry.PoolData memory pd = amm.getPoolData(0, 20);
        uint256 invWord0;
        for (uint256 i; i < pd.words.length; ++i) {
            if (pd.words[i].slot == S.INVENTORY) {
                invWord0 = pd.words[i].value;
                break;
            }
        }
        uint256 accountedUsdc = uint128(invWord0);
        uint256 accountedWeth = uint128(invWord0 >> 128);
        assertEq(accountedUsdc, usdc.balanceOf(address(amm)), "tokenIn Page 0 inventory must match physical");
        assertEq(accountedWeth, wethAfter, "tokenOut Page 0 inventory must auto-reconcile even when tokensTouched is empty");
    }

    // =========================================================================
    // 6. Medium #6 + Low #1, #2, #5: Lending clears approvals, shadowMode gates borrows & isPairReady
    // =========================================================================
    function testLendingClearsApprovalsShadowModeBlocksBorrowsAndRetirementClearsPause() public {
        _bootstrapTwoTokenPool();

        // Setup Neverland & Euler mocks
        MockNeverlandAToken aUsdc = new MockNeverlandAToken();
        MockNeverlandAToken aWeth = new MockNeverlandAToken();
        MockNeverlandPool nvPool = new MockNeverlandPool();
        nvPool.registerAToken(address(usdc), address(aUsdc));
        nvPool.registerAToken(address(weth), address(aWeth));
        weth.mint(address(nvPool), 50e18);

        MockEulerEVC evc = new MockEulerEVC();
        MockEulerVault colVault = new MockEulerVault(address(usdc));
        MockEulerVault debtVault = new MockEulerVault(address(weth));
        weth.mint(address(debtVault), 50e18);

        vm.startPrank(admin);
        amm.configureNeverland(address(nvPool), address(nvPool), address(nvPool), address(usdc));
        address[] memory borrowAssets = new address[](1);
        borrowAssets[0] = address(weth);
        bool[] memory allowed = new bool[](1);
        allowed[0] = true;
        amm.setNeverlandBorrowAssets(borrowAssets, allowed);

        amm.configureEuler(address(evc));
        amm.setEulerVault(address(debtVault), address(colVault), true);
        vm.stopPrank();

        // Live mode: supply, borrow, repay(type(uint256).max) -> ZERO leftover ERC-20 allowance!
        vm.startPrank(lendingMgr);
        amm.neverlandSupplyCollateral(10_000e6, true);
        assertEq(usdc.allowance(address(amm), address(nvPool)), 0, "Neverland supply must clear allowance");

        uint256[] memory bAmts = new uint256[](1);
        bAmts[0] = 1e18;
        amm.neverlandBorrowMany(borrowAssets, bAmts);

        uint256[] memory maxAmts = new uint256[](1);
        maxAmts[0] = type(uint256).max;
        amm.neverlandRepayMany(borrowAssets, maxAmts);
        assertEq(weth.allowance(address(amm), address(nvPool)), 0, "Neverland repay(max) must clear allowance");

        amm.eulerDepositCollateral(address(debtVault), 10_000e6, true);
        assertEq(usdc.allowance(address(amm), address(colVault)), 0, "Euler deposit must clear allowance");

        amm.eulerBorrow(address(debtVault), 1e18);
        amm.eulerRepay(address(debtVault), type(uint256).max);
        assertEq(weth.allowance(address(amm), address(debtVault)), 0, "Euler repay(max) must clear allowance");

        // Re-borrow small debt before entering shadowMode so we can verify unwind still works in shadowMode!
        amm.neverlandBorrowMany(borrowAssets, bAmts);
        amm.eulerBorrow(address(debtVault), 1e18);
        vm.stopPrank();

        // Enable Onchain Shadow Mode
        assertTrue(amm.isPairReady(address(usdc), address(weth)), "pair should be ready before shadowMode");
        vm.prank(admin);
        amm.setShadowMode(true);
        assertFalse(amm.isPairReady(address(usdc), address(weth)), "isPairReady MUST return false in shadowMode");

        // Shadow mode blocks new borrows while STILL allowing emergency collateral top-ups,
        // debt repays (clamped to wallet balance if a concurrent swap shrunk wallet), and withdrawals!
        vm.startPrank(lendingMgr);
        vm.expectRevert("propamm: shadow mode");
        amm.neverlandBorrowMany(borrowAssets, bAmts);
        vm.expectRevert("propamm: shadow mode");
        amm.eulerBorrow(address(debtVault), 1e18);

        // Emergency collateral top-up succeeds in shadowMode!
        amm.neverlandSupplyCollateral(1_000e6, true);
        amm.eulerDepositCollateral(address(debtVault), 1_000e6, false);

        // Emergency debt repay (even with amount > wallet) clamps cleanly to available balance instead of reverting,
        // and full collateral withdrawal via type(uint256).max redeems all Euler shares cleanly!
        amm.neverlandRepayMany(borrowAssets, maxAmts);
        amm.neverlandWithdrawCollateral(11_000e6);
        amm.eulerRepay(address(debtVault), type(uint256).max);
        uint256 redeemedEuler = amm.eulerWithdrawCollateral(address(debtVault), type(uint256).max);
        assertEq(redeemedEuler, 11_000e6);
        assertEq(colVault.balanceOf(address(amm)), 0);
        vm.stopPrank();

        // Pause Euler vault, withdraw all WETH, pause pool, retire WETH -> eulerVaultBorrowPaused must clear!
        vm.startPrank(admin);
        amm.setEulerVaultBorrowPaused(address(debtVault), true);
        assertTrue(amm.eulerVaultBorrowPaused(address(debtVault)));
        amm.setPaused(true);
        amm.withdrawToken(address(weth), weth.balanceOf(address(amm)));
        amm.retireToken(address(weth));
        assertFalse(amm.eulerVaultBorrowPaused(address(debtVault)), "retiring token must clear stale borrowPaused bit");
        vm.stopPrank();
    }

    function testCollateralPreservesKellyExposureAndRepayClampsToWallet() public {
        _bootstrapTwoTokenPool();
        vm.prank(admin);
        amm.setPairEnabled(address(weth), address(usdc), true);

        // Publish lambda > 0 with non-zero WETH variance so any Kelly exposure drift changes quotes!
        _publishRisk(5_000);

        // Quote BEFORE supplying WETH collateral
        (uint256 quoteBefore,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);

        // Configure Neverland with WETH as volatile collateral & USDC as borrow asset
        MockNeverlandAToken aWeth = new MockNeverlandAToken();
        MockNeverlandAToken aUsdc = new MockNeverlandAToken();
        MockNeverlandPool nvPool = new MockNeverlandPool();
        nvPool.registerAToken(address(weth), address(aWeth));
        nvPool.registerAToken(address(usdc), address(aUsdc));
        usdc.mint(address(nvPool), 100_000e6);

        vm.startPrank(admin);
        amm.configureNeverland(address(nvPool), address(nvPool), address(nvPool), address(weth));
        address[] memory borrowAssets = new address[](1);
        borrowAssets[0] = address(usdc);
        bool[] memory allowed = new bool[](1);
        allowed[0] = true;
        amm.setNeverlandBorrowAssets(borrowAssets, allowed);
        vm.stopPrank();

        // Supply 50 WETH as collateral: wallet drops by 50 WETH, externalOffset rises by +50 WETH -> ZERO Kelly skew!
        vm.prank(lendingMgr);
        amm.neverlandSupplyCollateral(50e18, true);
        (uint256 quoteAfterSupply,) = amm.makerQuoteExactInput(address(weth), address(usdc), 5e18);
        assertEq(quoteAfterSupply, quoteBefore, "supplying volatile collateral must preserve exact Kelly quote");

        // Borrow 10,000 USDC, then simulate a swap shrinking USDC wallet to 4,000 USDC before a 10,000 USDC repay lands!
        uint256[] memory borrowAmts = new uint256[](1);
        borrowAmts[0] = 10_000e6;
        vm.prank(lendingMgr);
        amm.neverlandBorrowMany(borrowAssets, borrowAmts);

        uint256 drainTo4k = usdc.balanceOf(address(amm)) - 4_000e6;
        vm.prank(admin);
        amm.withdrawToken(address(usdc), drainTo4k);
        assertEq(usdc.balanceOf(address(amm)), 4_000e6);

        // Passing 10,000 USDC (exceeding 4,000 wallet) MUST clamp cleanly to 4,000 USDC instead of reverting!
        vm.prank(lendingMgr);
        amm.neverlandRepayMany(borrowAssets, borrowAmts);
        assertEq(usdc.balanceOf(address(amm)), 0, "clamped repay must spend available wallet balance");
        assertEq(nvPool.debt(address(amm), address(usdc)), 6_000e6, "remaining debt must reflect clamped partial repay");
    }

    function testEulerControllerViewPausedBorrowBlockAndPartialNeverlandRepayBatch() public {
        _bootstrapTwoTokenPool();

        // 1. Real Euler EVK enforces E_ControllerDisabled in accountLiquidity() when controller isn't enabled!
        MockEulerEVC evc = new MockEulerEVC();
        MockEulerVault colVault = new MockEulerVault(address(usdc));
        MockEulerVault debtVault1 = new MockEulerVault(address(weth));
        MockEulerVault debtVault2 = new MockEulerVault(address(usdc));
        debtVault1.setEvc(address(evc));
        debtVault2.setEvc(address(evc));
        weth.mint(address(debtVault1), 50e18);
        usdc.mint(address(debtVault2), 50_000e6);

        vm.startPrank(admin);
        amm.configureEuler(address(evc));
        amm.setEulerVault(address(debtVault1), address(colVault), true);
        amm.setEulerVault(address(debtVault2), address(colVault), true);
        vm.stopPrank();

        // Direct accountLiquidity reverts E_ControllerDisabled before enabling controller!
        vm.expectRevert("E_ControllerDisabled");
        debtVault1.accountLiquidity(address(amm), false);

        // Both getEulerVaultBalances() AND getEulerVaultPositionV2() MUST succeed cleanly!
        {
            (address cv1, address ca1, address da1, uint256 colA1, uint256 debtA1) =
                amm.getEulerVaultBalances(address(debtVault1));
            assertEq(cv1, address(colVault));
            assertEq(ca1, address(usdc));
            assertEq(da1, address(weth));
            assertEq(colA1, 0);
            assertEq(debtA1, 0);

            (,,,,,, uint256 colVal1, uint256 liabVal1,,,) = amm.getEulerVaultPositionV2(address(debtVault1));
            assertEq(colVal1, 0);
            assertEq(liabVal1, 0);
        }

        // 2. Configure Neverland with 2 borrowable assets (USDC + WETH)
        MockNeverlandPool nvPool = new MockNeverlandPool();
        nvPool.registerAToken(address(usdc), address(new MockNeverlandAToken()));
        nvPool.registerAToken(address(weth), address(new MockNeverlandAToken()));
        usdc.mint(address(nvPool), 50_000e6);
        weth.mint(address(nvPool), 50e18);

        address[] memory nvAssets = new address[](2);
        nvAssets[0] = address(usdc);
        nvAssets[1] = address(weth);
        bool[] memory nvAllowed = new bool[](2);
        nvAllowed[0] = true;
        nvAllowed[1] = true;

        vm.startPrank(admin);
        amm.configureNeverland(address(nvPool), address(nvPool), address(nvPool), address(usdc));
        amm.setNeverlandBorrowAssets(nvAssets, nvAllowed);
        vm.stopPrank();

        // Borrow both assets while live
        uint256[] memory nvAmts = new uint256[](2);
        nvAmts[0] = 5_000e6;
        nvAmts[1] = 2e18;
        vm.startPrank(lendingMgr);
        amm.neverlandSupplyCollateral(50_000e6, true);
        amm.neverlandBorrowMany(nvAssets, nvAmts);
        amm.eulerDepositCollateral(address(debtVault1), 10_000e6, true);
        amm.eulerBorrow(address(debtVault1), 1e18);
        vm.stopPrank();

        // 3. Pause the pool: BOTH neverlandBorrowMany & eulerBorrow MUST revert "propamm: paused",
        //    while emergency collateral top-ups & repays MUST STILL SUCCEED!
        vm.prank(admin);
        amm.setPaused(true);

        vm.startPrank(lendingMgr);
        vm.expectRevert("propamm: paused");
        amm.neverlandBorrowMany(nvAssets, nvAmts);
        vm.expectRevert("propamm: paused");
        amm.eulerBorrow(address(debtVault1), 1e18);

        // Collateral top-ups still succeed while paused
        amm.neverlandSupplyCollateral(1_000e6, true);
        amm.eulerDepositCollateral(address(debtVault1), 1_000e6, true);
        amm.eulerRepay(address(debtVault1), 0.5e18);
        vm.stopPrank();

        // 4. Empty USDC wallet while WETH wallet stays funded -> neverlandRepayMany([USDC, WETH])
        //    MUST skip empty USDC and still repay WETH instead of reverting the entire batch!
        uint256 usdcBal = usdc.balanceOf(address(amm));
        vm.prank(admin);
        amm.withdrawToken(address(usdc), usdcBal);
        assertEq(usdc.balanceOf(address(amm)), 0);
        assertGt(weth.balanceOf(address(amm)), 2e18);

        vm.prank(lendingMgr);
        amm.neverlandRepayMany(nvAssets, nvAmts);
        assertEq(nvPool.debt(address(amm), address(weth)), 0, "funded WETH asset must still repay in mixed batch");
        assertEq(nvPool.debt(address(amm), address(usdc)), 5_000e6, "empty USDC asset skipped cleanly");

        // All-empty batch MUST still revert cleanly!
        uint256 wethBal = weth.balanceOf(address(amm));
        vm.prank(admin);
        amm.withdrawToken(address(weth), wethBal);
        vm.prank(lendingMgr);
        vm.expectRevert("lending: empty wallet");
        amm.neverlandRepayMany(nvAssets, nvAmts);
    }
}
