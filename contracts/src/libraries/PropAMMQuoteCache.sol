// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";
import {PropAMMPoolData as P} from "./PropAMMPoolData.sol";
import {PropAMMInventory as I} from "./PropAMMInventory.sol";
import {PropAMMInventoryCaps as Caps} from "./PropAMMInventoryCaps.sol";
import {PropAMMRoutingMath as M} from "./PropAMMRoutingMath.sol";
import {IERC_LiquidityInterface} from "../interfaces/IERC7815.sol";

/// @notice Two-tier EIP-1153 transient quote cache and unified MIP-8 single-page
///         context loader. Persistent state is strictly inside Page 0 (slots 1..127).
library PropAMMQuoteCache {
    uint256 private constant T_MASKS_VER = S.T_QUOTE_GLOBAL_VER + 2;
    uint256 private constant T_WMON_META = S.T_QUOTE_GLOBAL_VER + 3;
    uint256 private constant T_CAT_BASE = uint256(keccak256("montePropAMM.quoteCache.v1.cat"));
    uint256 private constant CAT_STRIDE = 5;
    uint256 private constant T_PAIR_BASE = uint256(keccak256("montePropAMM.quoteCache.v1.pair"));
    uint256 private constant PAIR_STRIDE = 21;

    error MakerAmountTooLarge(uint256 limit);

    struct LoadedContext {
        P.TokenInfo tokenIn;
        P.TokenInfo tokenOut;
        uint256 postedBlock;
        uint256 priceInWad;
        uint256 priceOutWad;
        uint256 inputBalance;
        uint256 outputBalance;
        uint256 inputUnits;
        uint256 outputUnits;
        uint256 inputMultiplier;
        uint256 outputMultiplier;
        uint256 nativeBalance;
        M.Curve curve;
        Caps.Snapshot quoteCaps;
        Caps.Snapshot settleCaps;
    }

    /// @notice Read-only pricing, risk, wrapper, and inventory-cap snapshot exported to a
    ///         configured `takerContract` so taker trades reuse the exact Maker Page 0 state
    ///         and formulae (`PropAMMRoutingMath`, `PropAMMInventoryCaps`).
    /// @dev `curve` and `settleCaps` are oriented in Maker coordinates (`makerIn = takerTokenOut`,
    ///      `makerOut = takerTokenIn`) because the PropAMM pays `takerTokenIn` and receives
    ///      `takerTokenOut`.
    struct TakerPricingContext {
        M.Curve curve;
        Caps.Snapshot settleCaps;
        uint256 postedBlock;
        uint256 availableTokenIn;
        uint256 availableTokenOut;
        uint32 registryGeneration;
    }

    /// @notice Full breakdown returned by `PropAMM.shadowSimulateSwap` for onchain shadow testing
    ///         against live updated valuations while real external & taker swaps are disabled.
    struct ShadowSwapResult {
        uint256 amountOut;
        uint256 lastPostedBlock;
        uint256 notionalUsdWad;
        uint256 penaltyUsdWad;
        int256 wrapperCostUsdWad;
        uint256 spreadUnits;
        uint256 frictionUnits;
        bool shadowModeActive;
        bool pairEnabled;
        bool passesQuoteCaps;
        bool passesSettleCaps;
    }

    struct EndpointState {
        bool havePhysical;
        uint256 inputUnits;
        uint256 outputUnits;
        uint8 entryKind;
        uint8 exitKind;
        uint256 priceOutLowerWad;
        uint256 pairMask;
        bool wmonRelevant;
    }

    struct CategoryExposure {
        int256 externalUsd;
        uint256 tokenSumUsd;
        bool overflow;
    }

    struct RiskScan {
        uint256 g;
        uint256 curCatVers;
        uint256 invZero;
        uint256 pairMask;
        uint256 inCatSum;
        uint8 categories;
        uint8 wmonIdx;
        uint8 wmonCat;
        bool hasWmon;
        bool inCatLoaded;
        bool inCatOverflow;
    }

    function preheatPair(address tokenIn, address tokenOut) internal {
        LoadedContext memory ctx;
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierCached(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierCached(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
            return;
        }
        _buildContext(tokenIn, tokenOut, false, true, ctx, ep);
    }

    function quoteExactInputView(address tokenIn, address tokenOut, uint256 amountIn)
        internal
        view
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        require(amountIn > 0, "maker: zero fill");
        LoadedContext memory ctx;
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
        } else {
            _buildContextView(tokenIn, tokenOut, false, true, ctx, ep);
        }
        return _evaluateQuote(ctx, amountIn);
    }

    function quoteExactInputCached(address tokenIn, address tokenOut, uint256 amountIn)
        internal
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        require(amountIn > 0, "maker: zero fill");
        LoadedContext memory ctx;
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierCached(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierCached(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
        } else {
            _buildContext(tokenIn, tokenOut, false, true, ctx, ep);
        }
        return _evaluateQuote(ctx, amountIn);
    }

    function routingPricesView(address tokenIn, address tokenOut, uint256[] memory amounts)
        internal
        view
        returns (IERC_LiquidityInterface.Fraction[] memory)
    {
        LoadedContext memory ctx;
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
        } else {
            _buildContextView(tokenIn, tokenOut, true, true, ctx, ep);
        }
        for (uint256 i; i < amounts.length; ++i) {
            uint256 out = M.quote(ctx.curve, amounts[i], 0).amountOut;
            Caps.checkQuote(ctx.quoteCaps, amounts[i], out == 0 ? 0 : out + ctx.curve.outputDust);
        }
        return M.prices(ctx.curve, amounts);
    }

    function routingLimitsView(address tokenIn, address tokenOut)
        internal
        view
        returns (uint256 sellLimit, uint256 buyLimit)
    {
        LoadedContext memory ctx;
        EndpointState memory ep;
        uint256 tokenLimit;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
            tokenLimit = ctx.quoteCaps.tokenLimit;
        } else {
            _buildContextView(tokenIn, tokenOut, true, false, ctx, ep);
            uint256 maxAmount = I.amountAtMultiplier(type(uint128).max, ctx.inputMultiplier);
            uint256 rawTokenCap = Caps.decode(uint24(S.field(S.TOKEN_CAP, ctx.tokenIn.index, 24, 10)));
            uint256 quoteTokenCap =
                rawTokenCap == 0 ? 0 : Math.mulDiv(rawTokenCap, Caps.QUOTE_PERCENT, 100, Math.Rounding.Ceil) - 1;
            tokenLimit = Math.min(maxAmount, quoteTokenCap);
        }
        buyLimit = ctx.outputBalance > ctx.curve.outputDust ? ctx.outputBalance - ctx.curve.outputDust : 0;
        if (ctx.outputBalance != 0 && ctx.inputBalance < tokenLimit) {
            sellLimit = Math.min(ctx.curve.inputLimit, tokenLimit - ctx.inputBalance);
        }
    }

    function loadContextView(address tokenIn, address tokenOut, bool routing)
        internal
        view
        returns (LoadedContext memory ctx)
    {
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, false, ctx, ep)) {
            I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
            return ctx;
        }
        _buildContextView(tokenIn, tokenOut, routing, false, ctx, ep);
    }

    function loadContext(address tokenIn, address tokenOut, bool routing) internal returns (LoadedContext memory ctx) {
        EndpointState memory ep;
        if (_tryLoadPair(tokenIn, tokenOut, true, ctx, ep)) {
            I.requireLiveMultiplierCached(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
            I.requireLiveMultiplierCached(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
            return ctx;
        }
        _buildContext(tokenIn, tokenOut, routing, false, ctx, ep);
    }

    /// @notice Builds an onchain taker pricing context for sending `takerTokenIn` out of PropAMM
    ///         and receiving `takerTokenOut` back into PropAMM, reusing exact Maker risk,
    ///         covariance, volume-rate, wrapper, and cap calculations.
    /// @dev Unlike external maker quotes, taker execution does not require maker pair/side flags
    ///      to be enabled (e.g. a pool may unwind an overweight asset even when maker bids are off),
    ///      but still enforces initialization, unpaused state, per-token risk/wrapper readiness,
    ///      and fresh valid prices.
    function loadTakerContextView(address takerTokenIn, address takerTokenOut, uint256 reservedBid)
        internal
        view
        returns (TakerPricingContext memory out)
    {
        LoadedContext memory ctx;
        EndpointState memory ep;
        uint256 control = S.read(S.CONTROL);
        require(uint8(control) == S.LAYOUT_VERSION, "propamm: not initialized");
        require(takerTokenIn != takerTokenOut, "taker: identical tokens");
        require((control & S.PAUSED) == 0, "taker: paused");
        uint256 heldNative = address(this).balance;
        ctx.nativeBalance = heldNative > reservedBid ? heldNative - reservedBid : 0;

        // Map taker direction (PropAMM sends takerTokenIn, receives takerTokenOut) into Maker
        // coordinates (makerIn = takerTokenOut, makerOut = takerTokenIn).
        {
            bool inOk;
            bool outOk;
            (ctx.tokenIn, inOk) = P.resolve(takerTokenOut);
            (ctx.tokenOut, outOk) = P.resolve(takerTokenIn);
            require(inOk && outOk, "taker: unknown token");
            require(
                S.isTokenEnabled(ctx.tokenIn.index) && S.isTokenEnabled(ctx.tokenOut.index), "taker: token disabled"
            );

            require(
                (control & (S.RISK_READY | S.WRAPPER_READY)) == (S.RISK_READY | S.WRAPPER_READY)
                    && S.isTokenRiskReady(ctx.tokenIn.index) && S.isTokenRiskReady(ctx.tokenOut.index)
                    && S.isTokenWrapperReady(ctx.tokenIn.index) && S.isTokenWrapperReady(ctx.tokenOut.index),
                "taker: risk uninitialized"
            );

            ctx.postedBlock = uint32(control >> S.BLOCK_SHIFT);
            uint256 maxAge = uint8(control >> S.MAX_AGE_SHIFT);
            require(
                ctx.postedBlock != 0 && ctx.postedBlock <= block.number && maxAge != 0
                    && block.number - ctx.postedBlock <= maxAge,
                "taker: stale prices"
            );

            ctx.inputUnits = I.physicalUnits(takerTokenOut, ctx.tokenIn.isRebasing);
            ctx.outputUnits = I.physicalUnits(takerTokenIn, ctx.tokenOut.isRebasing);
            ctx.inputMultiplier = I.multiplierByIndex(ctx.tokenIn.index);
            ctx.outputMultiplier = I.multiplierByIndex(ctx.tokenOut.index);
            I.requireLiveMultiplierView(ctx.tokenIn.index, takerTokenOut, ctx.inputMultiplier);
            I.requireLiveMultiplierView(ctx.tokenOut.index, takerTokenIn, ctx.outputMultiplier);
            ctx.inputBalance = I.amountAtMultiplier(ctx.inputUnits, ctx.inputMultiplier);
            ctx.outputBalance = I.amountAtMultiplier(ctx.outputUnits, ctx.outputMultiplier);
            require(
                ctx.inputUnits <= type(uint128).max && ctx.outputUnits <= type(uint128).max, "taker: inventory uint128"
            );

            // Conservative ULP orientation: lower price on incoming tokenOut, upper price on outgoing tokenIn.
            ctx.priceInWad = P.price(ctx.tokenIn.index, false);
            uint64 packedOutPrice = P.packedPrice(ctx.tokenOut.index);
            ctx.priceOutWad = P.decodePrice(packedOutPrice, true);
            ep.priceOutLowerWad = P.decodePrice(packedOutPrice, false);
            require(ctx.priceInWad != 0 && ctx.priceOutWad != 0, "taker: stale prices");

            M.Curve memory curve = ctx.curve;
            curve.priceInWad = ctx.priceInWad;
            curve.priceOutWad = ctx.priceOutWad;
            curve.inputScale = 10 ** ctx.tokenIn.decimals;
            curve.outputScale = 10 ** ctx.tokenOut.decimals;
            curve.inputDust = I.transferDust(ctx.inputMultiplier);
            curve.outputDust = I.transferDust(ctx.outputMultiplier);
            curve.lambdaQ = uint32(control >> S.LAMBDA_SHIFT);
            curve.volumeRateUnits = uint16(P.tokenWord(ctx.tokenIn.index) >> P.VOLUME_RATE_SHIFT);
            curve.inputLimit =
                Math.mulDiv(M.MAX_NOTIONAL_USD_WAD + 1, curve.inputScale, curve.priceInWad, Math.Rounding.Ceil) - 1;
        }

        uint256 otherUsd = _computeRiskAndOtherUsdCold(
            uint8(control >> S.TOKEN_COUNT_SHIFT) & 63, uint8(control >> S.CATEGORY_COUNT_SHIFT) & 63, true, ctx
        );
        _loadWrapperCurve(ctx.curve, ctx.inputBalance, ctx.tokenIn, ctx.priceInWad, P.tokenWord(ctx.tokenIn.index), true);
        _loadWrapperCurve(
            ctx.curve, ctx.outputBalance, ctx.tokenOut, ep.priceOutLowerWad, P.tokenWord(ctx.tokenOut.index), false
        );
        _finalizeCaps(otherUsd, ep.priceOutLowerWad, false, true, ctx);

        out.curve = ctx.curve;
        out.settleCaps = ctx.settleCaps;
        out.postedBlock = ctx.postedBlock;
        out.availableTokenIn = ctx.outputBalance;
        out.availableTokenOut = ctx.inputBalance;
        out.registryGeneration = S.registryGeneration();
    }

    /// @notice Read-only simulated swap evaluation used by onchain shadow mode (`shadowSimulateSwap` /
    ///         `shadowQuoteExactInput`). Uses the exact live Page 0 valuations, spreads, block-age
    ///         widening, Kelly covariance risk, wrappers, defenses, and caps, without executing any
    ///         token transfers — works both while `shadowMode == true` and during live trading.
    function shadowSimulateSwapView(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 frictionUnits
    ) internal view returns (ShadowSwapResult memory res) {
        require(amountIn > 0, "maker: zero fill");
        LoadedContext memory ctx;
        EndpointState memory ep;
        (uint256 control, uint256 inWord, uint256 outWord) =
            _loadBaseFieldsInternal(tokenIn, tokenOut, false, true, ctx, ep);
        I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
        I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);

        uint8 tokens = uint8(control >> S.TOKEN_COUNT_SHIFT) & 63;
        uint8 categories = uint8(control >> S.CATEGORY_COUNT_SHIFT) & 63;
        uint256 otherUsd = _computeRiskAndOtherUsdCold(tokens, categories, true, ctx);
        _loadWrapperCurve(ctx.curve, ctx.inputBalance, ctx.tokenIn, ctx.priceInWad, inWord, true);
        _loadWrapperCurve(ctx.curve, ctx.outputBalance, ctx.tokenOut, ep.priceOutLowerWad, outWord, false);
        _finalizeCaps(otherUsd, ep.priceOutLowerWad, true, true, ctx);

        if (amountIn > ctx.curve.inputLimit) revert MakerAmountTooLarge(ctx.curve.inputLimit);
        M.Quote memory q = M.quote(ctx.curve, amountIn, frictionUnits);
        uint256 outAmt = q.amountOut;

        res.amountOut = outAmt;
        res.lastPostedBlock = ctx.postedBlock;
        res.notionalUsdWad = q.notionalUsdWad;
        res.penaltyUsdWad = q.penaltyUsdWad;
        res.wrapperCostUsdWad = q.wrapperCostUsdWad;
        res.spreadUnits = ctx.curve.spreadUnits;
        res.frictionUnits = frictionUnits;
        res.shadowModeActive = S.isShadowMode();
        res.pairEnabled = S.isTokenEnabled(ctx.tokenIn.index) && S.isTokenEnabled(ctx.tokenOut.index)
            && S.isDirectedPairEnabled(ctx.tokenIn.index, ctx.tokenOut.index);
        if (outAmt != 0) {
            uint256 outWithDust = outAmt + ctx.curve.outputDust;
            res.passesQuoteCaps = _fitsCaps(ctx.quoteCaps, amountIn, outWithDust);
            res.passesSettleCaps = _fitsCaps(ctx.settleCaps, amountIn, outWithDust);
        }
    }

    function _fitsCaps(Caps.Snapshot memory s, uint256 amountIn, uint256 amountOut) private pure returns (bool) {
        if (amountOut > s.outputBalance || s.inputBalance > s.tokenLimit || amountIn > s.tokenLimit - s.inputBalance) {
            return false;
        }
        return Caps.categoryAfter(s, amountIn, amountOut) <= s.categoryLimit;
    }

    function _evaluateQuote(LoadedContext memory ctx, uint256 amountIn)
        private
        pure
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        if (amountIn > ctx.curve.inputLimit) revert MakerAmountTooLarge(ctx.curve.inputLimit);
        M.Quote memory res = M.quote(ctx.curve, amountIn, 0);
        require(res.amountOut > 0, "maker: zero fill");
        Caps.checkQuote(ctx.quoteCaps, amountIn, res.amountOut + ctx.curve.outputDust);
        return (res.amountOut, ctx.postedBlock);
    }

    // -------------------------------------------------------------------------
    // Tier 2: per-pair transient lookup and store
    // -------------------------------------------------------------------------

    function _tryLoadPair(
        address tokenIn,
        address tokenOut,
        bool needSettle,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view returns (bool) {
        uint256 base;
        uint256 meta0;
        {
            uint256 g = _tload(S.T_QUOTE_GLOBAL_VER);
            if (g == 0 || tokenIn == tokenOut) return false;

            (P.TokenInfo memory tIn, bool okIn) = P.resolve(tokenIn);
            (P.TokenInfo memory tOut, bool okOut) = P.resolve(tokenOut);
            if (!okIn || !okOut) return false;
            ctx.tokenIn = tIn;
            ctx.tokenOut = tOut;

            base = _pairBase(tIn.index, tOut.index);
            meta0 = _tload(base);
            if (
                (meta0 & 1) == 0 || uint64(meta0 >> 168) != uint64(g)
                    || uint64(meta0 >> 104) != uint64(block.number)
            ) {
                return false;
            }
            uint256 pairMask = _tload(base + 1);
            if ((_tload(S.T_QUOTE_CAT_VERSIONS) & pairMask) != _tload(base + 2)) {
                return false;
            }
            if ((meta0 & 4) != 0 && _tload(base + 5) != address(this).balance) {
                return false;
            }
        }

        {
            uint256 liveInUnits = I.physicalUnits(tokenIn, ctx.tokenIn.isRebasing);
            uint256 liveOutUnits = I.physicalUnits(tokenOut, ctx.tokenOut.isRebasing);
            ep.havePhysical = true;
            ep.inputUnits = liveInUnits;
            ep.outputUnits = liveOutUnits;
            uint256 packedUnits = _tload(base + 3);
            if (liveInUnits != uint128(packedUnits) || liveOutUnits != uint128(packedUnits >> 128)) {
                return false;
            }
        }

        _unpackPair(base, meta0, needSettle, ctx, ep);
        return true;
    }

    function _unpackPair(
        uint256 base,
        uint256 meta0,
        bool needSettle,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view {
        bool sameCategory = (meta0 & 2) != 0;
        uint8 inDec = uint8(meta0 >> 16);
        uint8 outDec = uint8(meta0 >> 32);

        ctx.tokenIn.category = uint8(meta0 >> 8);
        ctx.tokenIn.decimals = inDec;
        ctx.tokenOut.category = uint8(meta0 >> 24);
        ctx.tokenOut.decimals = outDec;
        ctx.postedBlock = uint32(meta0 >> 40);
        ctx.inputUnits = ep.inputUnits;
        ctx.outputUnits = ep.outputUnits;

        uint256 packedMult = _tload(base + 4);
        ctx.inputMultiplier = uint128(packedMult);
        ctx.outputMultiplier = uint128(packedMult >> 128);
        ctx.inputBalance = I.amountAtMultiplier(ep.inputUnits, ctx.inputMultiplier);
        ctx.outputBalance = I.amountAtMultiplier(ep.outputUnits, ctx.outputMultiplier);
        ctx.priceInWad = _tload(base + 6);
        ctx.priceOutWad = _tload(base + 7);

        _unpackCurve(base, meta0, inDec, outDec, ctx);
        _unpackCaps(base, sameCategory, needSettle, ctx);
    }

    function _unpackCurve(uint256 base, uint256 meta0, uint8 inDec, uint8 outDec, LoadedContext memory ctx)
        private
        view
    {
        uint256 packedSmall = _tload(base + 8);
        M.Curve memory curve = ctx.curve;
        curve.priceInWad = ctx.priceInWad;
        curve.priceOutWad = ctx.priceOutWad;
        curve.inputScale = 10 ** inDec;
        curve.outputScale = 10 ** outDec;
        curve.inputDust = I.transferDust(ctx.inputMultiplier);
        curve.outputDust = I.transferDust(ctx.outputMultiplier);
        curve.lambdaQ = uint32(meta0 >> 72);
        curve.spreadUnits = uint32(packedSmall);
        curve.volumeRateUnits = uint16(packedSmall >> 32);
        curve.varianceRateQ = int256(int32(uint32(packedSmall >> 48)));
        curve.gradientDifferenceWad = int256(_tload(base + 9));
        curve.inputLimit = _tload(base + 10);

        uint8 entryKind = uint8((meta0 >> 3) & 3);
        uint8 exitKind = uint8((meta0 >> 5) & 3);
        if (entryKind == 1) {
            curve.entryFixedRateWad = _tload(base + 11);
        } else if (entryKind >= 2) {
            curve.entrySlopeQ36 = _tload(base + 11);
            curve.entryInventoryUsdWad = _tload(base + 12);
        }
        if (exitKind == 1) {
            curve.exitFixedRateWad = _tload(base + 13);
        } else if (exitKind >= 2) {
            curve.exitSlopeQ36 = _tload(base + 13);
            curve.exitInventoryUsdWad = _tload(base + 14);
        }
    }

    function _unpackCaps(uint256 base, bool sameCategory, bool needSettle, LoadedContext memory ctx) private view {
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        uint256 inCatBal =
            hasW && ctx.tokenIn.index == wIdx ? ctx.inputBalance + address(this).balance : ctx.inputBalance;
        uint256 outCatBal = sameCategory
            ? (hasW && ctx.tokenOut.index == wIdx ? ctx.outputBalance + address(this).balance : ctx.outputBalance)
            : 0;
        uint256 otherUsd = _tload(base + 15);
        uint256 outPrice = sameCategory ? _tload(base + 20) : 0;

        if (needSettle) {
            ctx.settleCaps = Caps.Snapshot({
                inputBalance: ctx.inputBalance,
                inputCategoryBalance: inCatBal,
                outputBalance: ctx.outputBalance,
                outputCategoryBalance: outCatBal,
                otherUsd: otherUsd,
                inputPrice: ctx.priceInWad,
                outputPrice: outPrice,
                inputScale: ctx.curve.inputScale,
                outputScale: ctx.curve.outputScale,
                tokenLimit: _tload(base + 18),
                categoryLimit: _tload(base + 19),
                sameCategory: sameCategory
            });
        } else {
            ctx.quoteCaps = Caps.Snapshot({
                inputBalance: ctx.inputBalance,
                inputCategoryBalance: inCatBal,
                outputBalance: ctx.outputBalance,
                outputCategoryBalance: outCatBal,
                otherUsd: otherUsd,
                inputPrice: ctx.priceInWad,
                outputPrice: outPrice,
                inputScale: ctx.curve.inputScale,
                outputScale: ctx.curve.outputScale,
                tokenLimit: _tload(base + 16),
                categoryLimit: _tload(base + 17),
                sameCategory: sameCategory
            });
        }
    }

    function _storePair(LoadedContext memory ctx, EndpointState memory ep, uint256 g) private {
        uint256 base = _pairBase(ctx.tokenIn.index, ctx.tokenOut.index);
        bool sameCategory = ctx.tokenIn.category == ctx.tokenOut.category;
        uint256 meta0 = 1
            | (sameCategory ? uint256(2) : 0)
            | (ep.wmonRelevant ? uint256(4) : 0)
            | (uint256(ep.entryKind) << 3)
            | (uint256(ep.exitKind) << 5)
            | (uint256(ctx.tokenIn.category) << 8)
            | (uint256(ctx.tokenIn.decimals) << 16)
            | (uint256(ctx.tokenOut.category) << 24)
            | (uint256(ctx.tokenOut.decimals) << 32)
            | (ctx.postedBlock << 40)
            | (ctx.curve.lambdaQ << 72)
            | (block.number << 104)
            | (uint256(uint64(g)) << 168);

        uint256 catVers = _tload(S.T_QUOTE_CAT_VERSIONS);
        _tstore(base, meta0);
        _tstore(base + 1, ep.pairMask);
        _tstore(base + 2, catVers & ep.pairMask);
        _tstore(base + 3, ctx.inputUnits | (ctx.outputUnits << 128));
        _tstore(base + 4, ctx.inputMultiplier | (ctx.outputMultiplier << 128));
        if (ep.wmonRelevant) _tstore(base + 5, address(this).balance);
        _tstore(base + 6, ctx.priceInWad);
        _tstore(base + 7, ctx.priceOutWad);
        uint256 packedSmall = ctx.curve.spreadUnits
            | (ctx.curve.volumeRateUnits << 32)
            | (uint256(uint32(int32(ctx.curve.varianceRateQ))) << 48);
        _tstore(base + 8, packedSmall);
        _tstore(base + 9, uint256(ctx.curve.gradientDifferenceWad));
        _tstore(base + 10, ctx.curve.inputLimit);
        if (ep.entryKind == 1) {
            _tstore(base + 11, ctx.curve.entryFixedRateWad);
        } else if (ep.entryKind >= 2) {
            _tstore(base + 11, ctx.curve.entrySlopeQ36);
            _tstore(base + 12, ctx.curve.entryInventoryUsdWad);
        }
        if (ep.exitKind == 1) {
            _tstore(base + 13, ctx.curve.exitFixedRateWad);
        } else if (ep.exitKind >= 2) {
            _tstore(base + 13, ctx.curve.exitSlopeQ36);
            _tstore(base + 14, ctx.curve.exitInventoryUsdWad);
        }
        _tstore(base + 15, ctx.quoteCaps.otherUsd);
        _tstore(base + 16, ctx.quoteCaps.tokenLimit);
        _tstore(base + 17, ctx.quoteCaps.categoryLimit);
        _tstore(base + 18, ctx.settleCaps.tokenLimit);
        _tstore(base + 19, ctx.settleCaps.categoryLimit);
        if (sameCategory) _tstore(base + 20, ep.priceOutLowerWad);
    }

    // -------------------------------------------------------------------------
    // Context building
    // -------------------------------------------------------------------------

    function _buildContextView(
        address tokenIn,
        address tokenOut,
        bool routing,
        bool needCaps,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view {
        (uint256 control, uint256 inWord, uint256 outWord) = _loadBaseFields(tokenIn, tokenOut, routing, ctx, ep);
        I.requireLiveMultiplierView(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
        I.requireLiveMultiplierView(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
        uint8 tokens = uint8(control >> S.TOKEN_COUNT_SHIFT) & 63;
        uint8 categories = uint8(control >> S.CATEGORY_COUNT_SHIFT) & 63;

        uint256 g = _tload(S.T_QUOTE_GLOBAL_VER);
        uint256 otherUsd;
        if (g != 0 && _tload(T_MASKS_VER) == g) {
            otherUsd = _computeRiskAndOtherUsdCachedView(categories, g, needCaps, ctx, ep);
        } else {
            otherUsd = _computeRiskAndOtherUsdCold(tokens, categories, needCaps, ctx);
        }
        ep.entryKind = _loadWrapperCurve(ctx.curve, ctx.inputBalance, ctx.tokenIn, ctx.priceInWad, inWord, true);
        ep.exitKind = _loadWrapperCurve(ctx.curve, ctx.outputBalance, ctx.tokenOut, ep.priceOutLowerWad, outWord, false);
        if (needCaps) {
            _finalizeCaps(otherUsd, ep.priceOutLowerWad, true, false, ctx);
        }
    }

    function _buildContext(
        address tokenIn,
        address tokenOut,
        bool routing,
        bool cachePair,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private {
        (uint256 control, uint256 inWord, uint256 outWord) = _loadBaseFields(tokenIn, tokenOut, routing, ctx, ep);
        I.requireLiveMultiplierCached(ctx.tokenIn.index, tokenIn, ctx.inputMultiplier);
        I.requireLiveMultiplierCached(ctx.tokenOut.index, tokenOut, ctx.outputMultiplier);
        uint8 tokens = uint8(control >> S.TOKEN_COUNT_SHIFT) & 63;
        uint8 categories = uint8(control >> S.CATEGORY_COUNT_SHIFT) & 63;

        uint256 g = _tload(S.T_QUOTE_GLOBAL_VER);
        uint256 otherUsd;
        if (cachePair) {
            if (g == 0) {
                g = 1;
                _tstore(S.T_QUOTE_GLOBAL_VER, 1);
                _tstore(S.T_QUOTE_CAT_VERSIONS, 0);
            }
            if (_tload(T_MASKS_VER) != g) {
                _buildCategoryMasks(tokens, categories, g);
            }
            otherUsd = _computeRiskAndOtherUsdCachedWrite(categories, g, ctx, ep);
        } else if (g != 0) {
            if (_tload(T_MASKS_VER) != g) {
                _buildCategoryMasks(tokens, categories, g);
            }
            otherUsd = _computeRiskAndOtherUsdCachedWrite(categories, g, ctx, ep);
        } else {
            otherUsd = _computeRiskAndOtherUsdCold(tokens, categories, true, ctx);
        }
        ep.entryKind = _loadWrapperCurve(ctx.curve, ctx.inputBalance, ctx.tokenIn, ctx.priceInWad, inWord, true);
        ep.exitKind = _loadWrapperCurve(ctx.curve, ctx.outputBalance, ctx.tokenOut, ep.priceOutLowerWad, outWord, false);
        _finalizeCaps(otherUsd, ep.priceOutLowerWad, cachePair, true, ctx);
        if (cachePair) {
            _storePair(ctx, ep, g);
        }
    }

    function _loadBaseFields(
        address tokenIn,
        address tokenOut,
        bool routing,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view returns (uint256 control, uint256 inWord, uint256 outWord) {
        return _loadBaseFieldsInternal(tokenIn, tokenOut, routing, false, ctx, ep);
    }

    function _loadBaseFieldsInternal(
        address tokenIn,
        address tokenOut,
        bool routing,
        bool allowShadow,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view returns (uint256 control, uint256 inWord, uint256 outWord) {
        ctx.nativeBalance = address(this).balance;
        control = S.read(S.CONTROL);
        require(uint8(control) == S.LAYOUT_VERSION, "propamm: not initialized");
        if (tokenIn == tokenOut) _unavailable(routing, 7);

        bool inOk;
        bool outOk;
        (ctx.tokenIn, inOk) = P.resolve(tokenIn);
        (ctx.tokenOut, outOk) = P.resolve(tokenOut);
        if (!inOk || !outOk) _unavailable(routing, 6);

        if (!allowShadow) {
            if (S.isShadowMode()) _unavailable(routing, 10);
            // Enforce explicit admin-level token enablement and directed pair enablement (both default OFF).
            if (!S.isTokenEnabled(ctx.tokenIn.index) || !S.isTokenEnabled(ctx.tokenOut.index)) {
                _unavailable(routing, 8);
            }
            if (!S.isDirectedPairEnabled(ctx.tokenIn.index, ctx.tokenOut.index)) {
                _unavailable(routing, 9);
            }
        }

        ctx.inputUnits = ep.havePhysical ? ep.inputUnits : I.physicalUnits(tokenIn, ctx.tokenIn.isRebasing);
        ctx.outputUnits = ep.havePhysical ? ep.outputUnits : I.physicalUnits(tokenOut, ctx.tokenOut.isRebasing);
        ctx.inputMultiplier = I.multiplierByIndex(ctx.tokenIn.index);
        ctx.outputMultiplier = I.multiplierByIndex(ctx.tokenOut.index);
        ctx.inputBalance = I.amountAtMultiplier(ctx.inputUnits, ctx.inputMultiplier);
        ctx.outputBalance = I.amountAtMultiplier(ctx.outputUnits, ctx.outputMultiplier);
        require(
            ctx.inputUnits <= type(uint128).max && ctx.outputUnits <= type(uint128).max, "maker: inventory uint128"
        );

        if (control & S.PAUSED != 0 || control & S.ENABLED == 0) _unavailable(routing, 0);
        if (
            control & (S.RISK_READY | S.WRAPPER_READY) != S.RISK_READY | S.WRAPPER_READY
                || !S.isTokenRiskReady(ctx.tokenIn.index) || !S.isTokenRiskReady(ctx.tokenOut.index)
                || !S.isTokenWrapperReady(ctx.tokenIn.index) || !S.isTokenWrapperReady(ctx.tokenOut.index)
        ) _unavailable(routing, 4);
        if (control & (uint256(1) << (S.SIDES_SHIFT + 2 * ctx.tokenIn.index)) == 0) _unavailable(routing, 1);
        if (control & (uint256(1) << (S.SIDES_SHIFT + 2 * ctx.tokenOut.index + 1)) == 0) _unavailable(routing, 2);

        ctx.postedBlock = uint32(control >> S.BLOCK_SHIFT);
        uint256 maxAge = uint8(control >> S.MAX_AGE_SHIFT);
        if (
            ctx.postedBlock == 0 || ctx.postedBlock > block.number || maxAge == 0
                || block.number - ctx.postedBlock > maxAge
        ) _unavailable(routing, 3);

        ctx.priceInWad = P.price(ctx.tokenIn.index, false);
        uint64 packedOutPrice = P.packedPrice(ctx.tokenOut.index);
        ctx.priceOutWad = P.decodePrice(packedOutPrice, true);
        ep.priceOutLowerWad = P.decodePrice(packedOutPrice, false);
        if (ctx.priceInWad == 0 || ctx.priceOutWad == 0) _unavailable(routing, 3);

        M.Curve memory curve = ctx.curve;
        curve.priceInWad = ctx.priceInWad;
        curve.priceOutWad = ctx.priceOutWad;
        curve.inputScale = 10 ** ctx.tokenIn.decimals;
        curve.outputScale = 10 ** ctx.tokenOut.decimals;
        curve.inputDust = I.transferDust(ctx.inputMultiplier);
        curve.outputDust = I.transferDust(ctx.outputMultiplier);
        curve.lambdaQ = uint32(control >> S.LAMBDA_SHIFT);

        inWord = P.tokenWord(ctx.tokenIn.index);
        outWord = P.tokenWord(ctx.tokenOut.index);
        curve.volumeRateUnits = uint16(inWord >> P.VOLUME_RATE_SHIFT);
        curve.spreadUnits = uint16(inWord >> P.TOKEN_BID_SPREAD_SHIFT)
            + uint256(uint16(outWord >> P.TOKEN_ASK_SPREAD_SHIFT))
            + uint16(P.categoryWord(ctx.tokenIn.category) >> 64)
            + uint16(P.categoryWord(ctx.tokenOut.category) >> 64)
            + (block.number - ctx.postedBlock) * uint16(control >> S.WIDEN_SHIFT)
            + P.pairSpread(ctx.tokenIn.index, ctx.tokenOut.index);
        if (curve.spreadUnits >= M.SPREAD_DENOMINATOR) _unavailable(routing, 5);

        curve.inputLimit =
            Math.mulDiv(M.MAX_NOTIONAL_USD_WAD + 1, curve.inputScale, curve.priceInWad, Math.Rounding.Ceil) - 1;
    }

    function _loadWrapperCurve(
        M.Curve memory curve,
        uint256 balance,
        P.TokenInfo memory info,
        uint256 lowerPrice,
        uint256 meta,
        bool receiving
    ) private view returns (uint8 storedKind) {
        uint8 kind = uint8(meta >> P.WRAPPER_KIND_SHIFT) & 3;
        if (kind == 0) return 0;
        uint256 coefficient = S.field(S.WRAPPER, info.index, 64, 4);
        if (kind == 1) {
            if (receiving) curve.entryFixedRateWad = coefficient;
            else curve.exitFixedRateWad = coefficient;
            return 1;
        }
        uint256 target = S.field(S.TARGET, info.category, 64, 4) * 1e12;
        require(target != 0, "maker: wrapper target");
        uint256 inventory = Math.mulDiv(balance, lowerPrice, 10 ** info.decimals);
        require(inventory <= M.MAX_INVENTORY_USD_WAD, "maker: inventory arithmetic range");
        if (receiving) {
            curve.entryInventoryUsdWad = inventory;
            curve.entrySlopeQ36 = Math.mulDiv(coefficient, 1e36, target, Math.Rounding.Ceil);
        } else {
            uint16 refund = uint16(meta >> P.WRAPPER_REFUND_SHIFT) & 1023;
            curve.exitInventoryUsdWad = inventory;
            curve.exitSlopeQ36 = Math.mulDiv(coefficient * refund, 1e36, target * 1000);
            require(
                curve.exitSlopeQ36 == 0 || inventory <= (1e54 - 1) / curve.exitSlopeQ36,
                "maker: nonpositive wrapper value"
            );
        }
        return 2;
    }

    // -------------------------------------------------------------------------
    // Tier 1: per-category masks & exposure cache
    // -------------------------------------------------------------------------

    function _buildCategoryMasks(uint8 tokens, uint8 categories, uint256 g) private {
        uint32[20] memory masks;
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        uint256 wmonMeta;
        for (uint8 i; i < tokens; ++i) {
            uint256 word = P.tokenWord(i);
            uint8 cat = uint8(word >> P.TOKEN_CATEGORY_SHIFT) & 31;
            masks[cat] |= uint32(1) << i;
            if (hasW && i == wIdx) {
                wmonMeta = uint256(i) | (uint256(cat) << 8) | (uint256(1) << 16);
            }
        }
        for (uint8 c; c < categories; ++c) {
            _tstore(T_CAT_BASE + uint256(c) * CAT_STRIDE, masks[c]);
        }
        _tstore(T_WMON_META, wmonMeta);
        _tstore(T_MASKS_VER, g);
    }

    function _initRiskScan(uint8 categories, uint256 g, uint8 inCat) private view returns (RiskScan memory rs) {
        uint256 wmonMeta = _tload(T_WMON_META);
        rs.g = g;
        rs.curCatVers = _tload(S.T_QUOTE_CAT_VERSIONS);
        rs.invZero = S.read(S.INVENTORY_ZERO);
        rs.pairMask = uint256(0xff) << (uint256(inCat) << 3);
        rs.categories = categories;
        rs.wmonIdx = uint8(wmonMeta);
        rs.wmonCat = uint8(wmonMeta >> 8);
        rs.hasWmon = (wmonMeta >> 16) != 0;
    }

    function _computeRiskAndOtherUsdCachedWrite(
        uint8 categories,
        uint256 g,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private returns (uint256 otherUsd) {
        uint8 inCat = ctx.tokenIn.category;
        RiskScan memory rs = _initRiskScan(categories, g, inCat);
        if (ctx.curve.lambdaQ != 0 && inCat != ctx.tokenOut.category) {
            _scanRiskCachedWrite(rs, ctx);
        }
        ep.pairMask = rs.pairMask;
        ep.wmonRelevant = rs.hasWmon && ((rs.pairMask & (uint256(0xff) << (uint256(rs.wmonCat) << 3))) != 0);
        return _otherUsdCachedWrite(rs, ep.priceOutLowerWad, ctx);
    }

    function _scanRiskCachedWrite(RiskScan memory rs, LoadedContext memory ctx) private {
        uint8 inCat = ctx.tokenIn.category;
        uint8 outCat = ctx.tokenOut.category;
        ctx.curve.varianceRateQ =
            P.covariance(inCat, inCat) + P.covariance(outCat, outCat) - 2 * P.covariance(inCat, outCat);
        int256 gradient;
        for (uint8 c; c < rs.categories; ++c) {
            int256 covDiff = P.covariance(inCat, c) - P.covariance(outCat, c);
            if (covDiff == 0) continue;
            rs.pairMask |= uint256(0xff) << (uint256(c) << 3);
            CategoryExposure memory ce = _getOrBuildCategory(c, rs);
            if (c == inCat) {
                rs.inCatLoaded = true;
                rs.inCatSum = ce.tokenSumUsd;
                rs.inCatOverflow = ce.overflow;
            }
            gradient += _categoryExposureForRisk(c, ce, rs, ctx) * covDiff / 1e9;
        }
        ctx.curve.gradientDifferenceWad = gradient;
    }

    function _otherUsdCachedWrite(RiskScan memory rs, uint256 priceOutLowerWad, LoadedContext memory ctx)
        private
        returns (uint256)
    {
        uint8 inCat = ctx.tokenIn.category;
        uint32 otherMask = uint32(_tload(T_CAT_BASE + uint256(inCat) * CAT_STRIDE)) & ~(uint32(1) << ctx.tokenIn.index);
        if (inCat == ctx.tokenOut.category) otherMask &= ~(uint32(1) << ctx.tokenOut.index);
        if (otherMask == 0) return 0;

        if (!rs.inCatLoaded) {
            CategoryExposure memory ce = _getOrBuildCategory(inCat, rs);
            rs.inCatSum = ce.tokenSumUsd;
            rs.inCatOverflow = ce.overflow;
        }
        return _computeOtherUsdFromCategory(otherMask, rs, priceOutLowerWad, ctx);
    }

    function _computeRiskAndOtherUsdCachedView(
        uint8 categories,
        uint256 g,
        bool needOther,
        LoadedContext memory ctx,
        EndpointState memory ep
    ) private view returns (uint256 otherUsd) {
        uint8 inCat = ctx.tokenIn.category;
        RiskScan memory rs = _initRiskScan(categories, g, inCat);
        if (ctx.curve.lambdaQ != 0 && inCat != ctx.tokenOut.category) {
            _scanRiskCachedView(rs, ctx);
        }
        if (!needOther) return 0;
        return _otherUsdCachedView(rs, ep.priceOutLowerWad, ctx);
    }

    function _scanRiskCachedView(RiskScan memory rs, LoadedContext memory ctx) private view {
        uint8 inCat = ctx.tokenIn.category;
        uint8 outCat = ctx.tokenOut.category;
        ctx.curve.varianceRateQ =
            P.covariance(inCat, inCat) + P.covariance(outCat, outCat) - 2 * P.covariance(inCat, outCat);
        int256 gradient;
        for (uint8 c; c < rs.categories; ++c) {
            int256 covDiff = P.covariance(inCat, c) - P.covariance(outCat, c);
            if (covDiff == 0) continue;
            CategoryExposure memory ce = _getCategoryView(c, rs);
            if (c == inCat) {
                rs.inCatLoaded = true;
                rs.inCatSum = ce.tokenSumUsd;
                rs.inCatOverflow = ce.overflow;
            }
            gradient += _categoryExposureForRisk(c, ce, rs, ctx) * covDiff / 1e9;
        }
        ctx.curve.gradientDifferenceWad = gradient;
    }

    function _otherUsdCachedView(RiskScan memory rs, uint256 priceOutLowerWad, LoadedContext memory ctx)
        private
        view
        returns (uint256)
    {
        uint8 inCat = ctx.tokenIn.category;
        uint32 otherMask = uint32(_tload(T_CAT_BASE + uint256(inCat) * CAT_STRIDE)) & ~(uint32(1) << ctx.tokenIn.index);
        if (inCat == ctx.tokenOut.category) otherMask &= ~(uint32(1) << ctx.tokenOut.index);
        if (otherMask == 0) return 0;

        if (!rs.inCatLoaded) {
            CategoryExposure memory ce = _getCategoryView(inCat, rs);
            rs.inCatSum = ce.tokenSumUsd;
            rs.inCatOverflow = ce.overflow;
        }
        return _computeOtherUsdFromCategory(otherMask, rs, priceOutLowerWad, ctx);
    }

    function _getOrBuildCategory(uint8 c, RiskScan memory rs) private returns (CategoryExposure memory ce) {
        uint256 catBase = T_CAT_BASE + uint256(c) * CAT_STRIDE;
        uint8 catVer = uint8((rs.curCatVers >> (uint256(c) << 3)) & 0xff);
        bool isWmonCat = rs.hasWmon && c == rs.wmonCat;
        uint256 tag = _tload(catBase + 1);
        if (
            (tag & 1) != 0 && uint64(tag >> 16) == uint64(rs.g) && uint8(tag >> 8) == catVer
                && (!isWmonCat || _tload(catBase + 2) == address(this).balance)
        ) {
            ce.externalUsd = int256(_tload(catBase + 4));
            ce.tokenSumUsd = _tload(catBase + 3);
            ce.overflow = (tag & 2) != 0;
            return ce;
        }

        ce = _computeCategoryLedger(c, uint32(_tload(catBase)), rs);
        uint256 newTag = 1 | (ce.overflow ? uint256(2) : 0) | (uint256(catVer) << 8) | (uint256(uint64(rs.g)) << 16);
        _tstore(catBase + 1, newTag);
        if (isWmonCat) _tstore(catBase + 2, address(this).balance);
        _tstore(catBase + 3, ce.tokenSumUsd);
        _tstore(catBase + 4, uint256(ce.externalUsd));
    }

    function _getCategoryView(uint8 c, RiskScan memory rs) private view returns (CategoryExposure memory ce) {
        uint256 catBase = T_CAT_BASE + uint256(c) * CAT_STRIDE;
        uint8 catVer = uint8((rs.curCatVers >> (uint256(c) << 3)) & 0xff);
        bool isWmonCat = rs.hasWmon && c == rs.wmonCat;
        uint256 tag = _tload(catBase + 1);
        if (
            (tag & 1) != 0 && uint64(tag >> 16) == uint64(rs.g) && uint8(tag >> 8) == catVer
                && (!isWmonCat || _tload(catBase + 2) == address(this).balance)
        ) {
            ce.externalUsd = int256(_tload(catBase + 4));
            ce.tokenSumUsd = _tload(catBase + 3);
            ce.overflow = (tag & 2) != 0;
            return ce;
        }
        return _computeCategoryLedger(c, uint32(_tload(catBase)), rs);
    }

    function _computeCategoryLedger(uint8 c, uint32 mask, RiskScan memory rs)
        private
        view
        returns (CategoryExposure memory ce)
    {
        uint256 policy = P.categoryWord(c);
        int256 externalOffset = int64(uint64(policy));
        uint256 anchorPrice = P.price(uint8(policy >> 80), false);
        ce.externalUsd = externalOffset * int256(anchorPrice) / 1e6;

        while (mask != 0) {
            uint8 i = _ctz32(mask);
            mask &= mask - 1;
            uint256 word = P.tokenWord(i);
            uint8 dec = uint8(word >> P.TOKEN_DECIMALS_SHIFT) & 31;
            uint256 bal = I.amountByIndex(i, S.readInventoryUnits(i, rs.invZero));
            if (rs.hasWmon && i == rs.wmonIdx) bal += address(this).balance;
            uint256 val = Math.mulDiv(bal, P.price(i, false), 10 ** dec);
            if (val > M.MAX_INVENTORY_USD_WAD) ce.overflow = true;
            ce.tokenSumUsd += val;
        }
    }

    function _categoryExposureForRisk(uint8 c, CategoryExposure memory ce, RiskScan memory rs, LoadedContext memory ctx)
        private
        view
        returns (int256)
    {
        if (c == ctx.tokenIn.category || c == ctx.tokenOut.category) {
            bool inMatch =
                c != ctx.tokenIn.category || ctx.inputUnits == S.readInventoryUnits(ctx.tokenIn.index, rs.invZero);
            bool outMatch =
                c != ctx.tokenOut.category || ctx.outputUnits == S.readInventoryUnits(ctx.tokenOut.index, rs.invZero);
            if (!inMatch || !outMatch) {
                uint32 mask = uint32(_tload(T_CAT_BASE + uint256(c) * CAT_STRIDE));
                uint256 overrideSum;
                while (mask != 0) {
                    uint8 i = _ctz32(mask);
                    mask &= mask - 1;
                    uint256 val = _coldTokenUsd(i, P.tokenWord(i), rs.invZero, rs.hasWmon ? (uint256(rs.wmonIdx) | 256) : 0, ctx);
                    require(val <= M.MAX_INVENTORY_USD_WAD, "maker: inventory arithmetic range");
                    overrideSum += val;
                }
                return ce.externalUsd + int256(overrideSum);
            }
        }
        require(!ce.overflow, "maker: inventory arithmetic range");
        return ce.externalUsd + int256(ce.tokenSumUsd);
    }

    function _computeOtherUsdFromCategory(
        uint32 otherMask,
        RiskScan memory rs,
        uint256 priceOutLowerWad,
        LoadedContext memory ctx
    ) private view returns (uint256 otherUsd) {
        if (!rs.inCatOverflow) {
            uint256 inLedgerBal =
                I.amountAtMultiplier(S.readInventoryUnits(ctx.tokenIn.index, rs.invZero), ctx.inputMultiplier);
            if (rs.hasWmon && ctx.tokenIn.index == rs.wmonIdx) inLedgerBal += address(this).balance;
            uint256 inTerm = Math.mulDiv(inLedgerBal, ctx.priceInWad, ctx.curve.inputScale);
            uint256 outTerm;
            if (ctx.tokenIn.category == ctx.tokenOut.category) {
                uint256 outLedgerBal =
                    I.amountAtMultiplier(S.readInventoryUnits(ctx.tokenOut.index, rs.invZero), ctx.outputMultiplier);
                if (rs.hasWmon && ctx.tokenOut.index == rs.wmonIdx) outLedgerBal += address(this).balance;
                outTerm = Math.mulDiv(outLedgerBal, priceOutLowerWad, ctx.curve.outputScale);
            }
            return rs.inCatSum - inTerm - outTerm;
        }
        while (otherMask != 0) {
            uint8 i = _ctz32(otherMask);
            otherMask &= otherMask - 1;
            uint256 word = P.tokenWord(i);
            uint8 dec = uint8(word >> P.TOKEN_DECIMALS_SHIFT) & 31;
            uint256 bal = I.amountByIndex(i, S.readInventoryUnits(i, rs.invZero));
            if (rs.hasWmon && i == rs.wmonIdx) bal += address(this).balance;
            otherUsd += Math.mulDiv(bal, P.price(i, false), 10 ** dec);
        }
    }

    // -------------------------------------------------------------------------
    // Cold single-pass fallback
    // -------------------------------------------------------------------------

    function _computeRiskAndOtherUsdCold(uint8 tokens, uint8 categories, bool needOther, LoadedContext memory ctx)
        private
        view
        returns (uint256 otherUsd)
    {
        uint8 inCat = ctx.tokenIn.category;
        uint8 outCat = ctx.tokenOut.category;
        bool needRisk = ctx.curve.lambdaQ != 0 && inCat != outCat;
        if (!needRisk && !needOther) return 0;

        int256[20] memory covDiff;
        int256[20] memory exposureUsd;
        if (needRisk) {
            ctx.curve.varianceRateQ =
                P.covariance(inCat, inCat) + P.covariance(outCat, outCat) - 2 * P.covariance(inCat, outCat);
            for (uint8 c; c < categories; ++c) {
                covDiff[c] = P.covariance(inCat, c) - P.covariance(outCat, c);
                if (covDiff[c] == 0) continue;
                uint256 policy = P.categoryWord(c);
                int256 externalOffset = int64(uint64(policy));
                uint256 anchorPrice = P.price(uint8(policy >> 80), false);
                exposureUsd[c] = externalOffset * int256(anchorPrice) / 1e6;
            }
        }

        otherUsd = _coldScanTokens(tokens, needRisk, needOther, covDiff, exposureUsd, ctx);

        if (needRisk) {
            int256 gradient;
            for (uint8 c; c < categories; ++c) {
                gradient += exposureUsd[c] * covDiff[c] / 1e9;
            }
            ctx.curve.gradientDifferenceWad = gradient;
        }
    }

    function _coldScanTokens(
        uint8 tokens,
        bool needRisk,
        bool needOther,
        int256[20] memory covDiff,
        int256[20] memory exposureUsd,
        LoadedContext memory ctx
    ) private view returns (uint256 otherUsd) {
        uint256 invZero = S.read(S.INVENTORY_ZERO);
        uint256 wmonPacked;
        {
            (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
            wmonPacked = hasW ? (uint256(wIdx) | 256) : 0;
        }
        for (uint8 i; i < tokens; ++i) {
            uint256 word = P.tokenWord(i);
            uint8 cat = uint8(word >> P.TOKEN_CATEGORY_SHIFT) & 31;
            bool inRisk = needRisk && covDiff[cat] != 0;
            bool inOther = needOther && cat == ctx.tokenIn.category && i != ctx.tokenIn.index
                && (ctx.tokenIn.category != ctx.tokenOut.category || i != ctx.tokenOut.index);
            if (!inRisk && !inOther) continue;

            uint256 val = _coldTokenUsd(i, word, invZero, wmonPacked, ctx);
            if (inRisk) {
                require(val <= M.MAX_INVENTORY_USD_WAD, "maker: inventory arithmetic range");
                exposureUsd[cat] += int256(val);
            }
            if (inOther) {
                otherUsd += val;
            }
        }
    }

    function _coldTokenUsd(uint8 i, uint256 word, uint256 invZero, uint256 wmonPacked, LoadedContext memory ctx)
        private
        view
        returns (uint256)
    {
        uint8 dec = uint8(word >> P.TOKEN_DECIMALS_SHIFT) & 31;
        uint256 bal = i == ctx.tokenIn.index
            ? ctx.inputBalance
            : i == ctx.tokenOut.index ? ctx.outputBalance : I.amountByIndex(i, S.readInventoryUnits(i, invZero));
        if (wmonPacked != 0 && i == uint8(wmonPacked)) bal += ctx.nativeBalance;
        return Math.mulDiv(bal, P.price(i, false), 10 ** dec);
    }

    function _finalizeCaps(
        uint256 otherUsd,
        uint256 priceOutLowerWad,
        bool needQuote,
        bool needSettle,
        LoadedContext memory ctx
    ) private view {
        Caps.Snapshot memory base;
        bool sameCategory = ctx.tokenIn.category == ctx.tokenOut.category;
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        base.inputBalance = ctx.inputBalance;
        base.inputCategoryBalance =
            hasW && ctx.tokenIn.index == wIdx ? ctx.inputBalance + ctx.nativeBalance : ctx.inputBalance;
        base.outputBalance = ctx.outputBalance;
        base.outputCategoryBalance = sameCategory
            ? (hasW && ctx.tokenOut.index == wIdx ? ctx.outputBalance + ctx.nativeBalance : ctx.outputBalance)
            : 0;
        base.otherUsd = otherUsd;
        base.inputPrice = ctx.priceInWad;
        base.outputPrice = priceOutLowerWad;
        base.inputScale = ctx.curve.inputScale;
        base.outputScale = ctx.curve.outputScale;
        base.sameCategory = sameCategory;

        uint256 baseCatUsd = otherUsd + Math.mulDiv(base.inputCategoryBalance, base.inputPrice, base.inputScale);
        if (sameCategory) {
            baseCatUsd += Math.mulDiv(base.outputCategoryBalance, base.outputPrice, base.outputScale);
        }

        uint256 maxAmount = I.amountAtMultiplier(type(uint128).max, ctx.inputMultiplier);
        uint256 rawTokenCap = Caps.decode(uint24(S.field(S.TOKEN_CAP, ctx.tokenIn.index, 24, 10)));
        uint256 rawCatCap = Caps.decode(uint24(S.field(S.CATEGORY_CAP, ctx.tokenIn.category, 24, 10)));

        if (needQuote) {
            uint256 quoteTokenCap =
                rawTokenCap == 0 ? 0 : Math.mulDiv(rawTokenCap, Caps.QUOTE_PERCENT, 100, Math.Rounding.Ceil) - 1;
            uint256 quoteCatCap =
                rawCatCap == 0 ? 0 : Math.mulDiv(rawCatCap, Caps.QUOTE_PERCENT, 100, Math.Rounding.Ceil) - 1;
            ctx.quoteCaps = _copyCapsWithLimits(
                base,
                Math.min(maxAmount, Math.max(base.inputBalance, quoteTokenCap)),
                Math.max(quoteCatCap, baseCatUsd)
            );
        }

        if (needSettle) {
            ctx.settleCaps = _copyCapsWithLimits(
                base, Math.min(maxAmount, Math.max(base.inputBalance, rawTokenCap)), Math.max(rawCatCap, baseCatUsd)
            );
        }
    }

    function _copyCapsWithLimits(Caps.Snapshot memory src, uint256 tokenLimit, uint256 categoryLimit)
        private
        pure
        returns (Caps.Snapshot memory dst)
    {
        dst.inputBalance = src.inputBalance;
        dst.inputCategoryBalance = src.inputCategoryBalance;
        dst.outputBalance = src.outputBalance;
        dst.outputCategoryBalance = src.outputCategoryBalance;
        dst.otherUsd = src.otherUsd;
        dst.inputPrice = src.inputPrice;
        dst.outputPrice = src.outputPrice;
        dst.inputScale = src.inputScale;
        dst.outputScale = src.outputScale;
        dst.sameCategory = src.sameCategory;
        dst.tokenLimit = tokenLimit;
        dst.categoryLimit = categoryLimit;
    }

    function _unavailable(bool routing, uint8 reason) private pure {
        if (routing) {
            string memory message = reason == 0
                ? "maker paused"
                : reason == 1
                    ? "sell side disabled"
                    : reason == 2
                        ? "buy side disabled"
                        : reason == 3
                            ? "stale prices"
                            : reason == 4
                                ? "risk uninitialized"
                                : reason == 5
                                    ? "invalid spread"
                                    : reason == 6
                                        ? "unknown token"
                                        : reason == 7
                                            ? "identical tokens"
                                            : reason == 8
                                                ? "token disabled"
                                                : reason == 9 ? "pair disabled" : "shadow mode";
            revert IERC_LiquidityInterface.Unavailable(message);
        }
        revert(
            reason == 0
                ? "maker: paused"
                : reason <= 2
                    ? "maker: side off"
                    : reason == 3
                        ? "maker: stale"
                        : reason == 4
                            ? "maker: risk uninitialized"
                            : reason == 5
                                ? "maker: spread"
                                : reason == 6
                                    ? "maker: unknown token"
                                    : reason == 7
                                        ? "maker: identical tokens"
                                        : reason == 8
                                            ? "maker: token disabled"
                                            : reason == 9 ? "maker: pair disabled" : "propamm: shadow mode"
        );
    }

    function _pairBase(uint8 inIdx, uint8 outIdx) private pure returns (uint256) {
        unchecked {
            return T_PAIR_BASE + (uint256(inIdx) * 32 + uint256(outIdx)) * PAIR_STRIDE;
        }
    }

    function _ctz32(uint32 x) private pure returns (uint8 n) {
        unchecked {
            uint256 v = x & uint32(0 - x);
            if (v >= 0x10000) {
                v >>= 16;
                n += 16;
            }
            if (v >= 0x100) {
                v >>= 8;
                n += 8;
            }
            if (v >= 0x10) {
                v >>= 4;
                n += 4;
            }
            if (v >= 4) {
                v >>= 2;
                n += 2;
            }
            if (v >= 2) n += 1;
        }
    }

    function _tload(uint256 slot) private view returns (uint256 value) {
        assembly ("memory-safe") {
            value := tload(slot)
        }
    }

    function _tstore(uint256 slot, uint256 value) private {
        assembly ("memory-safe") {
            tstore(slot, value)
        }
    }
}
