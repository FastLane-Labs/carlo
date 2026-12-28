// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {ERC20} from "solmate/tokens/ERC20.sol";
import {SafeTransferLib} from "solmate/utils/SafeTransferLib.sol";
import {IPropAMMTakerHost} from "./interfaces/IPropAMMTaker.sol";
import {IMooseAggregator} from "./interfaces/IMooseAggregator.sol";
import {IXStockShares, IXStockMultiplier} from "./interfaces/IXStock.sol";
import {PropAMMQuoteCache as Cache} from "./libraries/PropAMMQuoteCache.sol";
import {PropAMMRoutingMath as M} from "./libraries/PropAMMRoutingMath.sol";
import {PropAMMInventoryCaps as Caps} from "./libraries/PropAMMInventoryCaps.sol";

interface IPropAMMTakerPricing {
    function takerPricingContext(address takerTokenIn, address takerTokenOut)
        external
        view
        returns (Cache.TakerPricingContext memory);
}

/// @title PropAMMMooseTaker
/// @notice Optional, maximally simple taker contract for a single user-owned `PropAMM` that
///         executes through Moose's `swapDirect` onchain adaptive router while computing ALL
///         inventory leans, Kelly risk, volume-rate costs, wrapper curves, and inventory caps
///         onchain using Maker's risk/cost functions evaluated on fixed outgoing USD notional.
///
/// ============================================================================
/// CRITICAL SECURITY NOTES
/// ============================================================================
/// - Deploy ONE dedicated `PropAMMMooseTaker` bound immutably to YOUR `PropAMM` proxy
///   and the verified `MooseAggregator` proxy (`0xd1b844a2443704bcb2f737a7434513437438b65e`
///   on Monad mainnet, verify via `GET https://api.moose.trade/v1/config`).
/// - Register it on your PropAMM with `PropAMM.setTakerContract(address(mooseTaker))`.
/// - `executeMoosePlan` / `executeMooseSwap` / `executeMooseSwapCalldata` ONLY accept calls
///   from `PROP_AMM` (which enforces `onlyUpdater` / `fastLaneCall` and atomically reconciles
///   Page 0 inventory when this contract returns).
/// - All swap proceeds and residual dust return strictly to `PROP_AMM`.
/// ============================================================================
contract PropAMMMooseTaker is ReentrancyGuardTransient {
    uint256 private constant WAD = 1e18;
    uint256 private constant BPS_DENOM = 10_000;
    uint256 private constant DIRECT_PLAN_SIG_LEN = 97;
    uint32 private constant MIN_MOOSE_EXECUTION_GAS = 500_000;
    uint32 private constant MAX_MOOSE_EXECUTION_GAS = 20_000_000;
    uint16 public constant MAX_VOLUME_BUFFER_BPS = 9_500;
    uint16 public constant MAX_RISK_CREDIT_BPS_LIMIT = 5_000;

    /// @notice Liquidity depth extracted from a single Moose route/pool curve, stripped of Moose's
    ///         stale absolute spot rate while preserving each lane's relative tier offset below
    ///         the best lane (`startOffsetWad = (r0_best - r0_i) * 1e18 / r0_best`).
    /// @dev Given a Moose `SwapMath.Curve` (`r0Wad`, `r1Wad`, `r2Wad`, `maxInput`, `inputScale`), normalize:
    ///      `startOffsetWad = max(0, r0Best - r0Wad) * 1e18 / r0Best`
    ///      `slopeWadPerInput = max(0, -r1Wad) * 1e18 / r0Wad * (tokenInScale / inputScale)`
    ///      `quadWadPerInput2 = max(0, -r2Wad) * 1e18 / r0Wad * (tokenInScale / inputScale)^2`
    ///      At human input `u`, marginal fractional discount below `marketRateWad` is
    ///      `startOffsetWad + k1 * u + 0.5 * k2 * u^2`.
    struct MooseLaneDepth {
        uint256 maxInput; // Raw tokenIn capacity of this lane
        uint256 startOffsetWad; // Relative starting discount below best lane (WAD; 0 for top lane)
        uint256 slopeWadPerInput; // Linear fractional impact per 1 human tokenIn (WAD)
        uint256 quadWadPerInput2; // Quadratic fractional curvature per (1 human tokenIn)^2 (WAD)
    }

    struct SizingResult {
        uint256 idealAmountIn;
        uint256 bufferedAmountIn;
        uint256 minAmountOut;
        uint256 expectedOutput;
        int256 expectedSurplusUsdWad;
    }

    address public immutable PROP_AMM;
    address public immutable MOOSE_AGGREGATOR;
    address public admin;
    address public pendingAdmin;

    /// @notice When true, risk-reducing unwinds lower `minAmountOut` (up to `maxRiskCreditBps`);
    ///         when false (default), negative risk deltas are clamped to 0 (matching Maker's one-sided
    ///         clamp so a stale hedge offset cannot push taker execution below fair value).
    bool public allowRiskCredit;
    /// @notice Safety floor capping how far below fair value a negative inventory risk lean may push
    ///         `minAmountOut` when `allowRiskCredit` is explicitly enabled (default 50 bps = 0.5%).
    uint16 public maxRiskCreditBps;
    /// @notice Default extra edge in 0.01 bp units added to `minAmountOut` when caller passes 0 (default 0:
    ///         on Monad gas is sunk once executing, so onchain `minAmountOut` checks trade profitability only).
    uint256 public defaultExtraSpreadUnits;

    event AdminTransferStarted(address indexed currentAdmin, address indexed pendingAdmin);
    event AdminTransferred(address indexed previousAdmin, address indexed newAdmin);
    event RiskPolicyUpdated(bool allowRiskCredit, uint16 maxRiskCreditBps, uint256 defaultExtraSpreadUnits);
    event MooseTakerSwapExecuted(
        address indexed tokenIn,
        address indexed tokenOut,
        uint256 amountIn,
        uint256 amountOut,
        uint256 minAmountOut,
        int256 riskDeltaUsdWad
    );

    modifier onlyAdmin() {
        require(msg.sender == admin, "taker: not admin");
        _;
    }

    modifier onlyPropAMM() {
        require(msg.sender == PROP_AMM, "taker: only propAMM");
        _;
    }

    constructor(address propAmm_, address mooseAggregator_, address admin_) {
        require(propAmm_.code.length > 0, "taker: invalid propAMM");
        require(mooseAggregator_.code.length > 0, "taker: invalid moose");
        require(admin_ != address(0), "taker: zero admin");
        PROP_AMM = propAmm_;
        MOOSE_AGGREGATOR = mooseAggregator_;
        admin = admin_;
        allowRiskCredit = false;
        maxRiskCreditBps = 50;
        defaultExtraSpreadUnits = 0;
    }

    /// @notice Initiates a safe 2-step admin transfer.
    function transferAdmin(address newAdmin) external onlyAdmin {
        require(newAdmin != address(0), "taker: zero admin");
        pendingAdmin = newAdmin;
        emit AdminTransferStarted(admin, newAdmin);
    }

    /// @notice Cancels a pending 2-step admin transfer.
    function cancelAdminTransfer() external onlyAdmin {
        pendingAdmin = address(0);
        emit AdminTransferStarted(admin, address(0));
    }

    /// @notice Completes a pending 2-step admin transfer.
    function acceptAdmin() external {
        require(pendingAdmin != address(0) && msg.sender == pendingAdmin, "taker: not pending admin");
        address prev = admin;
        pendingAdmin = address(0);
        admin = msg.sender;
        emit AdminTransferred(prev, msg.sender);
    }

    function setRiskPolicy(bool allowRiskCredit_, uint16 maxRiskCreditBps_, uint256 defaultExtraSpreadUnits_)
        external
        onlyAdmin
    {
        require(maxRiskCreditBps_ <= MAX_RISK_CREDIT_BPS_LIMIT, "taker: credit cap too high");
        require(defaultExtraSpreadUnits_ < M.SPREAD_DENOMINATOR, "taker: invalid spread");
        allowRiskCredit = allowRiskCredit_;
        maxRiskCreditBps = maxRiskCreditBps_;
        defaultExtraSpreadUnits = defaultExtraSpreadUnits_;
        emit RiskPolicyUpdated(allowRiskCredit_, maxRiskCreditBps_, defaultExtraSpreadUnits_);
    }

    /// @notice Sweeps any accidentally sent ERC-20 tokens strictly back to `PROP_AMM`.
    function rescueToPropAMM(address token) external onlyAdmin nonReentrant {
        uint256 bal = ERC20(token).balanceOf(address(this));
        if (bal != 0) SafeTransferLib.safeTransfer(ERC20(token), PROP_AMM, bal);
    }

    // -------------------------------------------------------------------------
    // Onchain Minimum Output & Volume Sizing (Reusing Maker Risk Formulae)
    // -------------------------------------------------------------------------

    /// @notice Computes the exact onchain `minAmountOut` required to sell `amountIn` of `tokenIn`
    ///         for `tokenOut` using `PROP_AMM`'s live inventory leans, Kelly covariance risk,
    ///         volume-rate cost, wrapper entry/exit curves, and Monte valuations.
    /// @dev Gas cost is intentionally excluded: on Monad inclusion gas is sunk once executing, so
    ///      offchain fire logic enforces `required_surplus_gas_multiplier` while onchain enforces
    ///      positive economic trade value.
    function computeMinAmountOut(address tokenIn, address tokenOut, uint256 amountIn, uint256 extraSpreadUnits)
        external
        view
        returns (uint256 minAmountOut, uint256 requiredOutUsdWad, int256 riskDeltaUsdWad)
    {
        Cache.TakerPricingContext memory ctx = IPropAMMTakerPricing(PROP_AMM).takerPricingContext(tokenIn, tokenOut);
        return _minAmountOut(ctx, amountIn, extraSpreadUnits);
    }

    /// @notice Sizes an ideal taker volume onchain using `PROP_AMM`'s live inventory risk & caps,
    ///         the backend's own `marketRateWad` (from Monte's onchain liquidity view), and ONLY the
    ///         liquidity depth (`maxInput`, relative `startOffsetWad`, normalized `r1/r0`, `r2/r0`)
    ///         from Moose calldata. Applies `volumeBufferBps` to err toward smaller fills rather than reverting.
    function estimateIdealVolume(
        address tokenIn,
        address tokenOut,
        uint256 marketRateWad,
        MooseLaneDepth[] calldata lanes,
        uint16 volumeBufferBps,
        uint256 maxInputOverride,
        uint256 extraSpreadUnits
    ) external view returns (SizingResult memory res) {
        require(marketRateWad > 0, "taker: zero rate");
        require(volumeBufferBps <= MAX_VOLUME_BUFFER_BPS, "taker: invalid buffer");
        require(extraSpreadUnits < M.SPREAD_DENOMINATOR, "taker: invalid spread");
        if (lanes.length == 0) return res;

        Cache.TakerPricingContext memory ctx = IPropAMMTakerPricing(PROP_AMM).takerPricingContext(tokenIn, tokenOut);
        uint256 hardMaxIn = _hardMaxInput(ctx, marketRateWad, lanes, maxInputOverride);
        if (hardMaxIn == 0) return res;

        (uint256 bestX, int256 bestS) = _findOptimalInput(ctx, marketRateWad, lanes, hardMaxIn, extraSpreadUnits);
        if (bestX == 0 || bestS <= 0) return res;

        res.idealAmountIn = bestX;
        res.bufferedAmountIn = Math.mulDiv(bestX, BPS_DENOM - volumeBufferBps, BPS_DENOM);
        if (res.bufferedAmountIn == 0) return res;

        (uint256 minOut, uint256 reqUsd,) = _minAmountOut(ctx, res.bufferedAmountIn, extraSpreadUnits);
        uint256 expOut = _mooseModeledOutput(ctx.curve, marketRateWad, lanes, res.bufferedAmountIn);
        if (expOut <= minOut) {
            res.bufferedAmountIn = 0;
            return res;
        }
        res.minAmountOut = minOut;
        res.expectedOutput = expOut;
        res.expectedSurplusUsdWad = int256(Math.mulDiv(expOut, ctx.curve.priceInWad, ctx.curve.inputScale)) - int256(reqUsd);
    }

    function _findOptimalInput(
        Cache.TakerPricingContext memory ctx,
        uint256 marketRateWad,
        MooseLaneDepth[] calldata lanes,
        uint256 hardMaxIn,
        uint256 extraSpreadUnits
    ) private view returns (uint256 bestX, int256 bestS) {
        // Golden-section search maximizing `surplusUsd(x) = mooseOutputUsd(x) - requiredOutUsd(x)`
        // over `[0, hardMaxIn]`. Reuses one interior evaluation per step (~4.6x lower view gas than
        // ternary search so 16 quadratic lanes remain comfortably below Monad's 30M eth_call cap).
        uint256 lo = 0;
        uint256 hi = hardMaxIn;
        uint256 m1 = lo + Math.mulDiv(hi - lo, 381_966_011, 1_000_000_000);
        uint256 m2 = hi - Math.mulDiv(hi - lo, 381_966_011, 1_000_000_000);
        int256 s1 = m1 != 0 ? _surplusUsdAt(ctx, marketRateWad, lanes, m1, extraSpreadUnits) : int256(0);
        int256 s2 = m2 != 0 ? _surplusUsdAt(ctx, marketRateWad, lanes, m2, extraSpreadUnits) : int256(0);

        for (uint256 iter; iter < 16 && hi - lo > 3; ++iter) {
            if (s1 < s2) {
                lo = m1;
                m1 = m2;
                s1 = s2;
                m2 = hi - Math.mulDiv(hi - lo, 381_966_011, 1_000_000_000);
                s2 = m2 != 0 ? _surplusUsdAt(ctx, marketRateWad, lanes, m2, extraSpreadUnits) : int256(0);
            } else {
                hi = m2;
                m2 = m1;
                s2 = s1;
                m1 = lo + Math.mulDiv(hi - lo, 381_966_011, 1_000_000_000);
                s1 = m1 != 0 ? _surplusUsdAt(ctx, marketRateWad, lanes, m1, extraSpreadUnits) : int256(0);
            }
        }
        if (m1 != 0 && s1 > bestS) {
            bestS = s1;
            bestX = m1;
        }
        if (m2 != 0 && s2 > bestS) {
            bestS = s2;
            bestX = m2;
        }
        if (hi != 0) {
            int256 sHi = _surplusUsdAt(ctx, marketRateWad, lanes, hi, extraSpreadUnits);
            if (sHi > bestS) {
                bestS = sHi;
                bestX = hi;
            }
        }
    }

    // -------------------------------------------------------------------------
    // Live Execution Entrypoints (Invoked Exclusively via PropAMM)
    // -------------------------------------------------------------------------

    struct MooseTradeHeader {
        address tokenIn;
        address tokenOut;
        uint256 amountIn;
        uint256 minOutPos;
        uint256 tradeMinOut;
        bool isPlanSig;
    }

    /// @notice Executes signed `MooseAggregator.swapDirect(trade, signature)` calldata built from
    ///         either a 97-byte size-independent `DirectPlan` (`POST /v1/depth/stream`) or a 65-byte
    ///         fixed-size quote (`POST /v1/quote`), enforcing
    ///         `max(liveOnchainMinAmountOut, minAmountOutFloor)` and `PropAMM` inventory caps.
    /// @dev When `mooseSwapDirectData` carries a 97-byte `DirectPlan` signature (where
    ///      `Trade.minAmountOut` is unsigned), patches `Trade.minAmountOut` in-place to at least
    ///      the live onchain `minAmountOut` before calling `MooseAggregator` so Moose's `SurplusFee`
    ///      can never push net output below our live reservation floor.
    /// @param minAmountOutFloor Optional offchain planned floor (0 = live onchain reservation floor
    ///        only) preventing fills under a stale onchain mark if a bundled price update did not land.
    function executeMooseSwapCalldata(
        bytes calldata mooseSwapDirectData,
        uint256 extraSpreadUnits,
        uint256 minAmountOutFloor
    ) external onlyPropAMM nonReentrant returns (uint256 amountIn, uint256 amountOut, uint256 minAmountOut) {
        MooseTradeHeader memory hdr = _readMooseTradeHeader(mooseSwapDirectData);
        return _executeVerifiedMooseCall(hdr, mooseSwapDirectData, extraSpreadUnits, minAmountOutFloor);
    }

    /// @notice Executes a signed size-independent `DirectPlan` from Moose's `POST /v1/depth/stream`
    ///         (`planSignature = abi.encodePacked(uint256(plan.maxInput), bytes65(eip191Sig))`) at
    ///         any caller-chosen `amountIn` (`20 <= amountIn <= plan.maxInput`) and `executionGas`.
    /// @dev Computes `minAmountOut = max(_minAmountOut(ctx, amountIn, extraSpreadUnits),
    ///      minAmountOutFloor)` onchain and passes it directly as `Trade.minAmountOut` into
    ///      `MooseAggregator.swapDirect` so Moose's `SurplusFee` respects our live reservation floor.
    function executeMoosePlan(
        IMooseAggregator.DirectPlan calldata plan,
        bytes calldata planSignature,
        uint256 amountIn,
        uint32 executionGas,
        uint256 extraSpreadUnits,
        uint256 minAmountOutFloor
    ) external onlyPropAMM nonReentrant returns (uint256 amountInUsed, uint256 amountOut, uint256 minAmountOut) {
        require(planSignature.length == DIRECT_PLAN_SIG_LEN, "taker: invalid plan sig");
        require(uint256(bytes32(planSignature[:32])) == plan.maxInput, "taker: maxInput mismatch");
        require(plan.tokenIn != address(0) && plan.tokenOut != address(0), "taker: use ERC20 WMON");
        require(amountIn >= 20 && amountIn <= plan.maxInput, "taker: amount range");
        require(
            executionGas >= MIN_MOOSE_EXECUTION_GAS && executionGas <= MAX_MOOSE_EXECUTION_GAS,
            "taker: invalid exec gas"
        );

        Cache.TakerPricingContext memory ctx =
            IPropAMMTakerPricing(PROP_AMM).takerPricingContext(plan.tokenIn, plan.tokenOut);
        int256 riskDeltaUsdWad;
        (minAmountOut,, riskDeltaUsdWad) = _minAmountOut(ctx, amountIn, extraSpreadUnits);
        if (minAmountOutFloor > minAmountOut) {
            minAmountOut = minAmountOutFloor;
        }

        bytes memory callData = _encodePlanSwapCalldata(plan, planSignature, amountIn, minAmountOut, executionGas);
        (amountInUsed, amountOut) =
            _runVerifiedMooseSwap(ctx, plan.tokenIn, plan.tokenOut, amountIn, minAmountOut, riskDeltaUsdWad, callData);
    }

    function _encodePlanSwapCalldata(
        IMooseAggregator.DirectPlan calldata plan,
        bytes calldata planSignature,
        uint256 amountIn,
        uint256 minAmountOut,
        uint32 executionGas
    ) private pure returns (bytes memory) {
        IMooseAggregator.Trade memory trade = IMooseAggregator.Trade({
            tokenIn: plan.tokenIn,
            tokenOut: plan.tokenOut,
            amountIn: amountIn,
            minAmountOut: minAmountOut,
            quoteId: plan.quoteId,
            deadline: plan.deadline,
            blockNumber: plan.blockNumber,
            blockHash: plan.blockHash,
            executionGas: executionGas,
            routes: plan.routes,
            xStocks: plan.xStocks
        });
        return abi.encodeCall(IMooseAggregator.swapDirect, (trade, planSignature));
    }

    /// @notice Typed wrapper for Solidity callers / tests (supports both 65-byte quote signatures
    ///         and 97-byte `DirectPlan` signatures).
    function executeMooseSwap(
        IMooseAggregator.Trade calldata trade,
        bytes calldata signature,
        uint256 extraSpreadUnits,
        uint256 minAmountOutFloor
    ) external onlyPropAMM nonReentrant returns (uint256 amountIn, uint256 amountOut, uint256 minAmountOut) {
        bytes memory callData = abi.encodeCall(IMooseAggregator.swapDirect, (trade, signature));
        // `abi.encodeCall(swapDirect, (trade, signature))` always places `trade` at offset 64,
        // so `trade.minAmountOut` resides at byte offset `4 + 64 + 96 = 164`.
        MooseTradeHeader memory hdr = MooseTradeHeader({
            tokenIn: trade.tokenIn,
            tokenOut: trade.tokenOut,
            amountIn: trade.amountIn,
            minOutPos: 4 + 64 + 96,
            tradeMinOut: trade.minAmountOut,
            isPlanSig: signature.length == DIRECT_PLAN_SIG_LEN
        });
        return _executeVerifiedMooseCall(hdr, callData, extraSpreadUnits, minAmountOutFloor);
    }

    /// @dev Reads `(trade.tokenIn, trade.tokenOut, trade.amountIn, trade.minAmountOut)` and detects
    ///      whether `signature.length == 97` directly from `swapDirect(Trade, bytes)` calldata without
    ///      allocating memory for nested `Route[]`. `MooseAggregator` verifies the complete ABI
    ///      encoding and EIP-191 signature on execution.
    function _readMooseTradeHeader(bytes calldata data) private pure returns (MooseTradeHeader memory hdr) {
        require(data.length >= 4 + 128, "taker: short calldata");
        require(bytes4(data[:4]) == IMooseAggregator.swapDirect.selector, "taker: invalid moose selector");
        (uint256 tradeOffset, uint256 sigOffset) = abi.decode(data[4:68], (uint256, uint256));
        require(tradeOffset <= data.length - 4 && data.length - 4 - tradeOffset >= 128, "taker: bad trade offset");
        uint256 base = 4 + tradeOffset;
        (hdr.tokenIn, hdr.tokenOut, hdr.amountIn, hdr.tradeMinOut) =
            abi.decode(data[base:base + 128], (address, address, uint256, uint256));
        hdr.minOutPos = base + 96;
        if (sigOffset <= data.length - 4 && data.length - 4 - sigOffset >= 32) {
            uint256 sigBase = 4 + sigOffset;
            uint256 sigLen = abi.decode(data[sigBase:sigBase + 32], (uint256));
            hdr.isPlanSig = sigLen == DIRECT_PLAN_SIG_LEN && data.length - sigBase >= 32 + DIRECT_PLAN_SIG_LEN
                && (hdr.minOutPos + 32 <= sigBase || hdr.minOutPos >= sigBase + 32 + DIRECT_PLAN_SIG_LEN);
        }
    }

    struct SwapExec {
        address tokenIn;
        address tokenOut;
        bool inRebasing;
        bool outRebasing;
        uint256 tradeAmountIn;
        uint256 borrowAmount;
        uint256 availableTokenIn;
        uint256 minAmountOut;
        bytes mooseCalldata;
    }

    function _executeVerifiedMooseCall(
        MooseTradeHeader memory hdr,
        bytes memory mooseCalldata,
        uint256 extraSpreadUnits,
        uint256 minAmountOutFloor
    ) private returns (uint256 amountIn, uint256 amountOut, uint256 minAmountOut) {
        require(hdr.tokenIn != address(0) && hdr.tokenOut != address(0), "taker: use ERC20 WMON");
        require(hdr.amountIn > 0, "taker: zero amount");

        Cache.TakerPricingContext memory ctx =
            IPropAMMTakerPricing(PROP_AMM).takerPricingContext(hdr.tokenIn, hdr.tokenOut);
        int256 riskDeltaUsdWad;
        (minAmountOut,, riskDeltaUsdWad) = _minAmountOut(ctx, hdr.amountIn, extraSpreadUnits);
        if (minAmountOutFloor > minAmountOut) {
            minAmountOut = minAmountOutFloor;
        }
        if (hdr.isPlanSig && minAmountOut > hdr.tradeMinOut) {
            uint256 pos = hdr.minOutPos;
            // `pos + 32 <= mooseCalldata.length` is guaranteed by `_readMooseTradeHeader` / `abi.encodeCall`.
            assembly ("memory-safe") {
                mstore(add(add(mooseCalldata, 32), pos), minAmountOut)
            }
        }

        (amountIn, amountOut) = _runVerifiedMooseSwap(
            ctx, hdr.tokenIn, hdr.tokenOut, hdr.amountIn, minAmountOut, riskDeltaUsdWad, mooseCalldata
        );
    }

    function _runVerifiedMooseSwap(
        Cache.TakerPricingContext memory ctx,
        address tokenIn,
        address tokenOut,
        uint256 tradeAmountIn,
        uint256 minAmountOut,
        int256 riskDeltaUsdWad,
        bytes memory mooseCalldata
    ) private returns (uint256 amountIn, uint256 amountOut) {
        SwapExec memory ex = SwapExec({
            tokenIn: tokenIn,
            tokenOut: tokenOut,
            inRebasing: ctx.curve.outputDust != 0,
            outRebasing: ctx.curve.inputDust != 0,
            tradeAmountIn: tradeAmountIn,
            borrowAmount: tradeAmountIn + ctx.curve.outputDust,
            availableTokenIn: ctx.availableTokenIn,
            minAmountOut: minAmountOut,
            mooseCalldata: mooseCalldata
        });
        uint256 netSpentIn;
        (amountOut, netSpentIn) = _runMooseSwapAndSweep(ex);
        Caps.requireSettled(ctx.settleCaps, amountOut, netSpentIn);

        amountIn = tradeAmountIn;
        emit MooseTakerSwapExecuted(tokenIn, tokenOut, amountIn, amountOut, minAmountOut, riskDeltaUsdWad);
    }

    function _runMooseSwapAndSweep(SwapExec memory ex) private returns (uint256 received, uint256 netSpentIn) {
        require(ex.borrowAmount <= ex.availableTokenIn, "taker: insufficient inventory");
        uint256 outBefore = ERC20(ex.tokenOut).balanceOf(address(this));

        IPropAMMTakerHost(PROP_AMM).takerBorrowInventory(ex.tokenIn, ex.borrowAmount, address(this));
        uint256 returnedBeforeSwap;
        if (ex.inRebasing) {
            // Moose's `XStockRounding.exactDebit` requires `balanceOf(this) - tradeAmountIn` to be
            // share-representable. Returning excess borrowed dust shares back to PROP_AMM before
            // `swapDirect` leaves `balanceOf(this) == tradeAmountIn` (zero remainder is always valid).
            uint256 curBal = ERC20(ex.tokenIn).balanceOf(address(this));
            if (curBal > ex.tradeAmountIn) {
                (uint256 m,,) = IXStockMultiplier(ex.tokenIn).getCurrentMultiplier();
                if (m != 0) {
                    uint256 targetShares = Math.mulDiv(ex.tradeAmountIn, WAD, m, Math.Rounding.Ceil);
                    uint256 curShares = IXStockShares(ex.tokenIn).sharesOf(address(this));
                    if (curShares > targetShares && Math.mulDiv(targetShares, m, WAD) == ex.tradeAmountIn) {
                        require(
                            IXStockShares(ex.tokenIn).transferShares(PROP_AMM, curShares - targetShares),
                            "taker: pre-swap share trim"
                        );
                        uint256 trimmedBal = ERC20(ex.tokenIn).balanceOf(address(this));
                        returnedBeforeSwap = curBal > trimmedBal ? curBal - trimmedBal : 0;
                    }
                }
            }
        }
        _resetAndApprove(ex.tokenIn, MOOSE_AGGREGATOR, ex.tradeAmountIn);

        {
            (bool ok, bytes memory ret) = MOOSE_AGGREGATOR.call(ex.mooseCalldata);
            if (!ok) {
                assembly ("memory-safe") {
                    revert(add(ret, 32), mload(ret))
                }
            }
        }
        _resetAndApprove(ex.tokenIn, MOOSE_AGGREGATOR, 0);

        uint256 outAfter = ERC20(ex.tokenOut).balanceOf(address(this));
        require(outAfter > outBefore, "taker: zero output");
        received = outAfter - outBefore;
        require(received >= ex.minAmountOut, "taker: min out");

        // Sweep full tokenOut and residual tokenIn balances strictly back to PROP_AMM.
        // For rebasing xStocks, use `transferShares` so ZERO shares or wei dust can remain!
        _sweepToPropAMM(ex.tokenOut, ex.outRebasing);
        uint256 inRem = ERC20(ex.tokenIn).balanceOf(address(this));
        uint256 returnedIn;
        if (inRem != 0 || ex.inRebasing) {
            _sweepToPropAMM(ex.tokenIn, ex.inRebasing);
            uint256 inPost = ERC20(ex.tokenIn).balanceOf(address(this));
            returnedIn = inRem > inPost ? inRem - inPost : 0;
        }
        // Always reconcile tokenOut on PropAMM directly so Page 0 inventory stays accurate even if
        // the caller passed an incomplete `tokensTouched` list to `PropAMM.executeTaker*`.
        address[] memory reconcileTokens = new address[](1);
        reconcileTokens[0] = ex.tokenOut;
        IPropAMMTakerHost(PROP_AMM).takerReconcileInventory(reconcileTokens);

        uint256 totalReturned = returnedBeforeSwap + returnedIn;
        netSpentIn = ex.borrowAmount > totalReturned ? ex.borrowAmount - totalReturned : 0;
    }

    function _sweepToPropAMM(address token, bool rebasing) private {
        if (rebasing) {
            uint256 shares = IXStockShares(token).sharesOf(address(this));
            if (shares != 0) {
                require(IXStockShares(token).transferShares(PROP_AMM, shares), "taker: share sweep");
            }
        } else {
            uint256 bal = ERC20(token).balanceOf(address(this));
            if (bal != 0) SafeTransferLib.safeTransfer(ERC20(token), PROP_AMM, bal);
        }
    }

    // -------------------------------------------------------------------------
    // Internal Math (Shared Between Live Execution & Onchain Volume Sizing)
    // -------------------------------------------------------------------------

    function _minAmountOut(Cache.TakerPricingContext memory ctx, uint256 amountIn, uint256 extraSpreadUnits)
        private
        view
        returns (uint256 minAmountOut, uint256 requiredOutUsdWad, int256 riskDeltaUsdWad)
    {
        require(amountIn > 0, "taker: zero amount");
        // Maker coordinates inside ctx.curve:
        //   tokenOut (entering PropAMM) -> priceInWad, inputScale, inputDust, entry wrapper, volumeRateUnits
        //   tokenIn  (exiting  PropAMM) -> priceOutWad, outputScale, outputDust, exit wrapper
        uint256 notionalInUsdWad =
            Math.mulDiv(amountIn + ctx.curve.outputDust, ctx.curve.priceOutWad, ctx.curve.outputScale, Math.Rounding.Ceil);
        require(notionalInUsdWad > 0 && notionalInUsdWad <= M.MAX_NOTIONAL_USD_WAD, "taker: notional range");

        // 1. Signed Kelly quadratic covariance risk delta (exact Maker formula!)
        if (ctx.curve.lambdaQ != 0) {
            int256 delta = _signedQuadRisk(notionalInUsdWad, ctx.curve.varianceRateQ)
                + _linearRisk(ctx.curve.gradientDifferenceWad, notionalInUsdWad);
            riskDeltaUsdWad = delta * int256(ctx.curve.lambdaQ) / 1e6;
            if (!allowRiskCredit && riskDeltaUsdWad < 0) {
                riskDeltaUsdWad = 0;
            } else if (riskDeltaUsdWad < 0) {
                uint256 maxCredit = Math.mulDiv(notionalInUsdWad, maxRiskCreditBps, BPS_DENOM);
                if (uint256(-riskDeltaUsdWad) > maxCredit) {
                    riskDeltaUsdWad = -int256(maxCredit);
                }
            }
        }

        // 2. Volume-rate, wrapper entry/exit curves (exact Maker functions!), and optional extra spread
        int256 requiredSigned = int256(notionalInUsdWad) + riskDeltaUsdWad
            + int256(M.volumeCost(ctx.curve, notionalInUsdWad))
            + int256(M.entryCost(ctx.curve, notionalInUsdWad))
            + M.exitCost(ctx.curve, notionalInUsdWad);
        {
            uint256 spreadUnits = extraSpreadUnits != 0 ? extraSpreadUnits : defaultExtraSpreadUnits;
            require(spreadUnits < M.SPREAD_DENOMINATOR, "taker: invalid spread");
            if (spreadUnits != 0) {
                requiredSigned +=
                    int256(Math.mulDiv(notionalInUsdWad, spreadUnits, M.SPREAD_DENOMINATOR, Math.Rounding.Ceil));
            }
        }
        require(requiredSigned > 0, "taker: nonpositive required usd");
        requiredOutUsdWad = uint256(requiredSigned);

        minAmountOut =
            Math.mulDiv(requiredOutUsdWad, ctx.curve.inputScale, ctx.curve.priceInWad, Math.Rounding.Ceil)
                + ctx.curve.inputDust;
    }

    function _surplusUsdAt(
        Cache.TakerPricingContext memory ctx,
        uint256 marketRateWad,
        MooseLaneDepth[] calldata lanes,
        uint256 amountIn,
        uint256 extraSpreadUnits
    ) private view returns (int256) {
        if (amountIn == 0) return 0;
        (, uint256 reqOutUsd,) = _minAmountOut(ctx, amountIn, extraSpreadUnits);
        uint256 expOut = _mooseModeledOutput(ctx.curve, marketRateWad, lanes, amountIn);
        uint256 expOutUsd = Math.mulDiv(expOut, ctx.curve.priceInWad, ctx.curve.inputScale);
        return int256(expOutUsd) - int256(reqOutUsd);
    }

    function _hardMaxInput(
        Cache.TakerPricingContext memory ctx,
        uint256 marketRateWad,
        MooseLaneDepth[] calldata lanes,
        uint256 maxInputOverride
    ) private pure returns (uint256 hardMax) {
        hardMax = ctx.availableTokenIn > ctx.curve.outputDust ? ctx.availableTokenIn - ctx.curve.outputDust : 0;
        if (hardMax == 0) return 0;

        uint256 totalLaneCap;
        for (uint256 i; i < lanes.length; ++i) {
            uint256 cap = lanes[i].maxInput;
            if (type(uint256).max - totalLaneCap < cap) {
                totalLaneCap = type(uint256).max;
                break;
            }
            totalLaneCap += cap;
        }
        hardMax = Math.min(hardMax, totalLaneCap);
        if (maxInputOverride != 0) hardMax = Math.min(hardMax, maxInputOverride);

        // Bound by PropAMM TOKEN_CAP & CATEGORY_CAP room for receiving tokenOut (overflow-safe at INFINITY caps).
        uint256 remOutTok = ctx.settleCaps.tokenLimit > ctx.settleCaps.inputBalance
            ? ctx.settleCaps.tokenLimit - ctx.settleCaps.inputBalance
            : 0;
        uint256 maxOutCap = remOutTok;
        if (ctx.settleCaps.categoryLimit < type(uint256).max) {
            uint256 curCatUsd = ctx.settleCaps.otherUsd
                + Math.mulDiv(ctx.settleCaps.inputCategoryBalance, ctx.settleCaps.inputPrice, ctx.settleCaps.inputScale);
            if (ctx.settleCaps.sameCategory) {
                curCatUsd += Math.mulDiv(
                    ctx.settleCaps.outputCategoryBalance, ctx.settleCaps.outputPrice, ctx.settleCaps.outputScale
                );
            }
            uint256 remCatUsd =
                ctx.settleCaps.categoryLimit > curCatUsd ? ctx.settleCaps.categoryLimit - curCatUsd : 0;
            if (!ctx.settleCaps.sameCategory) {
                if (remCatUsd <= M.MAX_NOTIONAL_USD_WAD) {
                    uint256 remOutCat = Math.mulDiv(remCatUsd, ctx.curve.inputScale, ctx.curve.priceInWad);
                    maxOutCap = Math.min(maxOutCap, remOutCat);
                }
            } else {
                // Profitable same-category swaps increase net category USD by `(marketRate * priceIn - priceOut)` per human tokenIn.
                uint256 outUsdPerHumanInWad = Math.mulDiv(marketRateWad, ctx.settleCaps.inputPrice, WAD);
                if (outUsdPerHumanInWad > ctx.settleCaps.outputPrice) {
                    if (remCatUsd == 0) return 0;
                    uint256 netGainPerHumanInWad = outUsdPerHumanInWad - ctx.settleCaps.outputPrice;
                    uint256 maxInSameCat = Math.mulDiv(remCatUsd, ctx.curve.outputScale, netGainPerHumanInWad);
                    hardMax = Math.min(hardMax, maxInSameCat);
                    if (hardMax == 0) return 0;
                }
            }
        }
        if (maxOutCap == 0) return 0;
        // Only tighten hardMax if its worst-case output at marketRateWad exceeds maxOutCap!
        uint256 maxOutAtHardMax = Math.mulDiv(
            Math.mulDiv(hardMax, marketRateWad, WAD), ctx.curve.inputScale, ctx.curve.outputScale
        );
        if (maxOutAtHardMax > maxOutCap) {
            uint256 maxInFromCaps = Math.mulDiv(
                Math.mulDiv(maxOutCap, ctx.curve.outputScale, ctx.curve.inputScale),
                WAD,
                marketRateWad
            );
            hardMax = Math.min(hardMax, maxInFromCaps);
        }
    }

    /// @dev Models total Moose output at `totalInput` by waterfilling across `lanes` using ONLY
    ///      their liquidity depth (`maxInput`, normalized `k1`, `k2`) anchored at `marketRateWad`.
    function _mooseModeledOutput(
        M.Curve memory curve,
        uint256 marketRateWad,
        MooseLaneDepth[] calldata lanes,
        uint256 totalInput
    ) private pure returns (uint256) {
        if (totalInput == 0) return 0;
        // Binary search fractional marginal impact delta in [0, WAD] so sum(laneInput(delta)) == totalInput
        uint256 lo = 0;
        uint256 hi = WAD;
        for (uint256 iter; iter < 16; ++iter) {
            uint256 mid = (lo + hi) / 2;
            if (_sumLaneInputs(curve.outputScale, lanes, mid) < totalInput) lo = mid;
            else hi = mid;
        }
        uint256 totalEffectiveInHumanWad = _effectiveInputAtDelta(curve.outputScale, lanes, hi, totalInput);
        uint256 outHumanWad = Math.mulDiv(totalEffectiveInHumanWad, marketRateWad, WAD);
        return Math.mulDiv(outHumanWad, curve.inputScale, WAD);
    }

    function _effectiveInputAtDelta(
        uint256 inScale,
        MooseLaneDepth[] calldata lanes,
        uint256 delta,
        uint256 totalInput
    ) private pure returns (uint256 totalEffectiveInHumanWad) {
        uint256 remaining = totalInput;
        for (uint256 i; i < lanes.length && remaining != 0; ++i) {
            uint256 rawAlloc = _laneInputAtDelta(inScale, lanes[i], delta);
            if (rawAlloc > remaining) rawAlloc = remaining;
            if (rawAlloc == 0) continue;
            remaining -= rawAlloc;
            uint256 uWad = Math.mulDiv(rawAlloc, WAD, inScale);
            // Effective rate integral: u * (1 - startOffset - 0.5*k1*u - (1/6)*k2*u^2)
            uint256 impact1 = Math.mulDiv(lanes[i].slopeWadPerInput, uWad, 2 * WAD);
            uint256 impact2 = Math.mulDiv(lanes[i].quadWadPerInput2, Math.mulDiv(uWad, uWad, WAD), 6 * WAD);
            uint256 totalImpact = lanes[i].startOffsetWad + impact1 + impact2;
            if (totalImpact < WAD) {
                totalEffectiveInHumanWad += Math.mulDiv(uWad, WAD - totalImpact, WAD);
            }
        }
    }

    function _sumLaneInputs(uint256 inScale, MooseLaneDepth[] calldata lanes, uint256 deltaWad)
        private
        pure
        returns (uint256 sum)
    {
        for (uint256 i; i < lanes.length; ++i) {
            uint256 alloc = _laneInputAtDelta(inScale, lanes[i], deltaWad);
            if (type(uint256).max - sum < alloc) return type(uint256).max;
            sum += alloc;
        }
    }

    /// @dev Solves `startOffsetWad + k1 * u + 0.5 * k2 * u^2 = deltaWad` for human input `u`
    ///      (capped at `lane.maxInput`).
    function _laneInputAtDelta(uint256 inScale, MooseLaneDepth calldata lane, uint256 deltaWad)
        private
        pure
        returns (uint256)
    {
        if (lane.maxInput == 0 || lane.startOffsetWad >= WAD) return 0;
        if (deltaWad < lane.startOffsetWad) return 0;
        uint256 effDelta = deltaWad - lane.startOffsetWad;
        uint256 k1 = lane.slopeWadPerInput;
        uint256 k2 = lane.quadWadPerInput2;
        if (k1 == 0 && k2 == 0) {
            return lane.maxInput;
        }
        if (effDelta == 0) return 0;
        uint256 uWad;
        if (k2 == 0) {
            // Linear impact: k1 * u = effDelta -> u = effDelta / k1
            uWad = Math.mulDiv(effDelta, WAD, k1);
        } else if (k1 <= 1e36 && k2 <= 1e36) {
            // Quadratic impact: 0.5*k2*u^2 + k1*u - effDelta = 0 -> u = (-k1 + sqrt(k1^2 + 2*k2*effDelta)) / k2
            uint256 disc = k1 * k1 + 2 * k2 * effDelta;
            uint256 root = Math.sqrt(disc);
            uWad = root > k1 ? Math.mulDiv(root - k1, WAD, k2) : 0;
        } else {
            // Extremely steep illiquid pool -> negligible capacity
            return 0;
        }
        uint256 raw = Math.mulDiv(uWad, inScale, WAD);
        return raw < lane.maxInput ? raw : lane.maxInput;
    }

    function _signedQuadRisk(uint256 notionalUsdWad, int256 varianceRateQ) private pure returns (int256) {
        if (varianceRateQ == 0) return 0;
        uint256 mag = uint256(varianceRateQ < 0 ? -varianceRateQ : varianceRateQ);
        // Compute (notional^2 * mag) / 1e27 without intermediate overflow.
        uint256 term = Math.mulDiv(Math.mulDiv(notionalUsdWad, notionalUsdWad, 1e18), mag, 1e9);
        return varianceRateQ < 0 ? -int256(term) : int256(term);
    }

    function _linearRisk(int256 gradient, uint256 notional) private pure returns (int256) {
        uint256 magnitude = uint256(gradient < 0 ? -gradient : gradient);
        int256 term = int256(Math.mulDiv(notional, magnitude, 5e17));
        return gradient < 0 ? -term : term;
    }

    function _resetAndApprove(address token, address spender, uint256 amount) private {
        SafeTransferLib.safeApprove(ERC20(token), spender, 0);
        if (amount != 0) SafeTransferLib.safeApprove(ERC20(token), spender, amount);
    }
}
