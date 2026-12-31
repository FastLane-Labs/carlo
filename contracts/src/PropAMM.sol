// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {ReentrancyGuardTransient} from "@openzeppelin/contracts/utils/ReentrancyGuardTransient.sol";
import {Strings} from "@openzeppelin/contracts/utils/Strings.sol";
import {SafeTransferLib, ERC20} from "solmate/utils/SafeTransferLib.sol";

import {IERC_LiquidityInterface} from "./interfaces/IERC7815.sol";
import {IPropAMM} from "./interfaces/IPropAMM.sol";
import {IPropAMMRegistry} from "./interfaces/IPropAMMRegistry.sol";
import {IFeeFundHolder} from "./interfaces/IFeeFundHolder.sol";
import {INeverlandPool, INeverlandOracle} from "./interfaces/INeverland.sol";
import {IWETH} from "./interfaces/IWETH.sol";

import {PropAMMStorage as S} from "./libraries/PropAMMStorage.sol";
import {PropAMMPoolData as P} from "./libraries/PropAMMPoolData.sol";
import {PropAMMInventory as I} from "./libraries/PropAMMInventory.sol";
import {PropAMMRoutingMath as M} from "./libraries/PropAMMRoutingMath.sol";
import {PropAMMInventoryCaps as Caps} from "./libraries/PropAMMInventoryCaps.sol";
import {PropAMMQuoteCache as Cache} from "./libraries/PropAMMQuoteCache.sol";
import {PropAMMRiskPublication as Publication} from "./libraries/PropAMMRiskPublication.sol";
import {PropAMMLending as Lending} from "./libraries/PropAMMLending.sol";
import {PropAMMBytecodeName} from "./libraries/PropAMMBytecodeName.sol";

/// @title PropAMM
/// @notice Configurable, Monte-fed Proprietary AMM implementation deployed behind a
///         per-instance Page-0-backed `PropAMMProxy` + `PropAMMBeacon` via `PropAMMFactory`.
/// @dev All hot quote, swap, and proxy-dispatch state resides strictly inside slots 0..127
///      (one Monad MIP-8 page, with slot 127 reserved exclusively for `PropAMMProxy`'s live
///      implementation address). The factory retains zero authority over deployed pools; the
///      user's `admin` key owns both the AMM configuration and its dedicated `PropAMMBeacon`.
contract PropAMM is ReentrancyGuardTransient, IPropAMM, IPropAMMRegistry {
    // -------------------------------------------------------------------------
    // Constants
    // -------------------------------------------------------------------------
    uint256 internal constant MAKER_PPM_DENOMINATOR = 1_000_000;
    uint256 internal constant MAKER_FEE_TOKEN_SETUP_GAS_LIMIT = 150_000;
    uint256 internal constant MAKER_FEE_CONFIRM_GAS_LIMIT = 25_000;
    /// @dev Function selector for `FastLaneAuctionHandler.flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)`.
    bytes4 internal constant FASTLANE_FLASH_EXECUTION_BID_SELECTOR =
        bytes4(keccak256("flashExecutionBid(uint256,bytes32[],uint256,bool,bool,address,bytes)"));
    /// @dev Custom error selector for `FastLaneAuctionHandlerErrors.RelayUnapprovedReentrancy()`.
    bytes4 internal constant FASTLANE_REENTRANCY_ERROR_SELECTOR = bytes4(keccak256("RelayUnapprovedReentrancy()"));
    /// @dev Upper gas bound forwarded to the read-only `STATICCALL` reentrancy probe against
    ///      `FastLaneAuctionHandler`. Comfortably covers warm-slot reentrancy reverts (~954 gas
    ///      direct on Monad mainnet, ~1.6k behind an ERC-1967 proxy) while staying well below
    ///      Monad's 8,100-gas cold SLOAD so inactive probes terminate cleanly via OOG (or
    ///      `STATICCALL` violation if already warm).
    uint256 internal constant FASTLANE_PROBE_GAS = 3_000;
    uint256 internal constant NATIVE_CONFIG_AMOUNT_BITS = 120;
    uint256 internal constant NATIVE_CONFIG_AMOUNT_MASK = (uint256(1) << NATIVE_CONFIG_AMOUNT_BITS) - 1;
    uint256 internal constant NATIVE_CONFIG_INITIALIZED = uint256(1) << 248;
    uint256 internal constant DEFAULT_MAX_UPDATER_REFILL_BALANCE = 250 ether;

    bytes32 private constant POOL_ID_DOMAIN = keccak256("MONTE_PROP_AMM_V1");

    // -------------------------------------------------------------------------
    // Persistent Storage — MIP-8 Page 0 (slots 0..127)
    // -------------------------------------------------------------------------
    uint256 private __reservedSlotZero;
    S.Page private propAMMPage;

    // -------------------------------------------------------------------------
    // Persistent Storage — Cold Admin & Lending State (slots >= 128)
    // Never read or written by quotes or external swaps.
    // -------------------------------------------------------------------------
    address public pendingAdmin;
    mapping(address => bool) public approvedUpdaters;
    mapping(address => bool) private _approvedUpdaterListed;
    address[] private _approvedUpdaterList;

    mapping(address => bool) public eulerLiabilityVaults;
    mapping(address => address) public eulerCollateralVaultOfLiability;
    mapping(address => bool) private _eulerLiabilityVaultListed;
    address[] private _eulerLiabilityVaultList;
    mapping(address => bool) public eulerVaultBorrowPaused;

    /// @notice Least-privilege EOA allowed to refill approved updater EOAs from excess native MON / WMON
    ///         and maintain `nativeBidReserveTarget`. Cannot withdraw ERC-20s, send MON to non-updaters,
    ///         change taker/updaters, or upgrade the beacon.
    address public gasRefiller;
    /// @notice Least-privilege EOA allowed to execute borrow/repay/collateral operations strictly against
    ///         admin-configured Neverland and Euler vaults (funds never leave PropAMM <-> lending venues).
    address public lendingManager;

    /// @notice Maximum post-refill native MON balance allowed per updater EOA when refilled by
    ///         the delegated `gasRefiller` role (default 250 MON; set to 0 to disable delegated refills).
    ///         Bounds hot-server blast radius so `gasRefiller` can never drain WMON inventory.
    uint256 public maxUpdaterRefillBalance;

    uint256[36] private __adminGap;

    // -------------------------------------------------------------------------
    // Transient State (EIP-1153 — zero persistent slots)
    // -------------------------------------------------------------------------
    uint256 internal transient bidReserved;
    uint32 internal transient takerTouchedMask;
    bool internal transient takerSessionActive;
    bool internal transient takerHookLocked;

    // -------------------------------------------------------------------------
    // Errors & Events (ThogAMM parity + configurable extensions)
    // -------------------------------------------------------------------------
    error MakerAmountTooLarge(uint256 limit);
    error MakerFeeTokenSetupFailed();
    error MakerFeeConfirmationFailed();
    error TakerCallFailed(bytes reason);
    error CompositeExecutionFailed(bytes priceReason, bytes takerReason);

    // Core ThogAMM events (exact signatures preserved for aggregator/Takerbot/Moose mirrors)
    event MakerSwapExecuted(
        address indexed tokenIn,
        address indexed tokenOut,
        address indexed sender,
        address recipient,
        uint256 amountIn,
        uint256 amountOut,
        uint256 quoteAgeBlocks,
        uint256 inventoryPenaltyUsdWad
    );
    event MakerWrapperCostApplied(int256 costUsdWad);
    event MakerExtraFeePaid(address indexed tokenOut, address indexed feeRecipient, uint256 amount);
    event MakerInventoryUpdated(uint8 indexed index, address indexed token, uint128 balance);
    event MakerMultiplierUpdated(address indexed token, uint256 multiplier);
    event MakerPageUpdated(uint8 indexed lane, bytes payload, uint256 control);
    event MakerLendingExposureUpdated(uint8 indexed venue, uint8 indexed category, uint32 sequence, int64 offset);
    event NativeBalanceCheckpoint(uint256 balance);
    event Paused(bool paused);
    event NativeBidReserveFloorSet(uint256 amount);
    event NativeBidReserveTargetSet(uint256 amount);
    event OwnerDepositedToken(address indexed token, uint256 amount);
    event OwnerWithdrewToken(address indexed token, uint256 amount);
    event OwnerWithdrewEth(uint256 amount);

    // Lending events (exact ThogAMM signatures)
    event NeverlandConfigured(
        address indexed pool, address indexed dataProvider, address indexed oracle, address collateralAsset
    );
    event NeverlandBorrowAssetSet(address indexed asset, bool allowed);
    event NeverlandCollateralSupplied(address indexed asset, uint256 amount, bool useAsCollateral);
    event NeverlandCollateralUsageSet(address indexed asset, bool useAsCollateral);
    event NeverlandBorrowed(address indexed asset, uint256 amount);
    event NeverlandRepaid(address indexed asset, uint256 amount);
    event NeverlandCollateralWithdrawn(address indexed asset, uint256 amount);
    event NeverlandReserveInvariantCheckpoint(
        address indexed asset, uint256 scaledATokenBalance, uint256 scaledVariableDebt
    );
    event EulerConfigured(address indexed evc);
    event EulerVaultConfigured(address indexed liabilityVault, address indexed collateralVault, bool allowed);
    event EulerVaultBorrowPausedSet(address indexed liabilityVault, bool paused);
    event EulerAccountAccessEnabled(address indexed liabilityVault, address indexed collateralVault);
    event EulerCollateralSupplied(address indexed liabilityVault, address indexed collateralVault, uint256 amount);
    event EulerBorrowed(address indexed liabilityVault, address indexed asset, uint256 amount);
    event EulerRepaid(address indexed liabilityVault, address indexed asset, uint256 amount);
    event EulerCollateralWithdrawnV2(
        address indexed liabilityVault, address indexed collateralVault, uint256 assetsWithdrawn, uint256 sharesBurned
    );
    event EulerCollateralSharesCheckpoint(
        address indexed liabilityVault, address indexed collateralVault, uint256 collateralShares
    );
    event EulerDebtInvariantCheckpoint(address indexed liabilityVault, uint256 debtExact, uint256 interestAccumulator);

    // Configurable PropAMM events (for zero-restart event-driven tracking)
    event PropAMMInitialized(address indexed admin, address indexed wmon, address indexed fastlaneAuction);
    event AdminTransferStarted(address indexed currentAdmin, address indexed pendingAdmin);
    event AdminTransferred(address indexed previousAdmin, address indexed newAdmin);
    event GasRefillerSet(address indexed previousRefiller, address indexed newRefiller);
    event LendingManagerSet(address indexed previousManager, address indexed newManager);
    event MaxUpdaterRefillBalanceSet(uint256 previousMax, uint256 newMax);
    event UpdatersRefilled(address indexed caller, address[] recipients, uint256[] amounts, uint256 unwrappedWmon);
    event NativeReserveMaintained(address indexed caller, uint256 unwrappedWmon, uint256 nativeBalance);
    event UpdaterSet(address indexed updater, bool approved);
    event TokenEnabledSet(uint8 indexed tokenIndex, address indexed token, bool enabled, uint256 tokenEnabledMask);
    event PairEnabledSet(
        address indexed tokenIn,
        address indexed tokenOut,
        uint8 inIndex,
        uint8 outIndex,
        bool enabled,
        uint256 pairMask0,
        uint256 pairMask1
    );
    event DefenseConfigUpdated(uint256 packedConfig);
    event ShadowModeSet(bool enabled);
    event TakerContractSet(address indexed previousTaker, address indexed newTaker);
    event TakerExecutionCompleted(address indexed taker, address indexed caller, uint256 touchedMask);
    event FastLaneAuctionSet(address indexed previousAuction, address indexed newAuction);
    event FastLaneCallFailed(address indexed sender, bytes4 indexed selector, bytes reason);

    // -------------------------------------------------------------------------
    // Structs
    // -------------------------------------------------------------------------
    struct MakerQuoteContext {
        P.TokenInfo tokenIn;
        P.TokenInfo tokenOut;
        uint256 postedBlock;
        uint256 priceInWad;
        uint256 priceOutWad;
        uint256 notionalUsdWad;
        uint256 amountOut;
        uint256 penaltyUsdWad;
        int256 wrapperCostUsdWad;
        uint256 inputBalance;
        uint256 outputBalance;
        uint256 inputUnits;
        uint256 outputUnits;
        uint256 inputMultiplier;
        uint256 outputMultiplier;
        Caps.Snapshot settleCaps;
    }

    struct MakerRoutingContext {
        MakerQuoteContext quote;
        M.Curve curve;
    }

    // -------------------------------------------------------------------------
    // Modifiers
    // -------------------------------------------------------------------------
    modifier onlyAdmin() {
        require(msg.sender == S.admin(), "propamm: not admin");
        _;
    }

    modifier onlyUpdater() {
        require(_isUpdater(msg.sender), "propamm: not updater");
        _;
    }

    modifier onlyGasRefiller() {
        require(
            msg.sender == S.admin() || (gasRefiller != address(0) && msg.sender == gasRefiller),
            "propamm: not gas refiller"
        );
        _;
    }

    modifier onlyLendingManager() {
        require(
            msg.sender == S.admin() || (lendingManager != address(0) && msg.sender == lendingManager),
            "propamm: not lending manager"
        );
        _;
    }

    modifier onlyTaker() {
        address taker = S.takerContract();
        require(taker != address(0) && msg.sender == taker, "propamm: not taker");
        _;
    }

    /// @dev Prevents nested re-entry into `taker*` hooks during a taker session, AND acquires
    ///      the global `ReentrancyGuardTransient` lock whenever a custom `takerContract` invokes
    ///      a `taker*` hook directly outside `PropAMM.executeTaker*`.
    modifier nonReentrantTakerHook() {
        require(!takerHookLocked, "propamm: taker hook reentrant");
        takerHookLocked = true;
        bool ownGlobalLock = !takerSessionActive;
        if (ownGlobalLock) {
            require(!_reentrancyGuardEntered(), "propamm: reentrant");
            bytes32 slot = _reentrancyGuardStorageSlot();
            assembly ("memory-safe") {
                tstore(slot, 1)
            }
        } else {
            require(_reentrancyGuardEntered(), "propamm: taker lock");
        }
        _;
        if (ownGlobalLock) {
            bytes32 slot = _reentrancyGuardStorageSlot();
            assembly ("memory-safe") {
                tstore(slot, 0)
            }
        }
        takerHookLocked = false;
    }

    modifier onlyRelayer() {
        address auction = S.fastlaneAuction();
        require(auction != address(0) && msg.sender == auction, "InvalidPermissions");
        _;
    }

    // -------------------------------------------------------------------------
    // Construction & Initialization
    // -------------------------------------------------------------------------
    constructor() {
        // Lock the implementation contract so it cannot be initialized directly.
        S.write(S.CONTROL, 255);
    }

    /// @notice Initializes a freshly deployed PropAMMProxy. Called once atomically by PropAMMFactory.
    function initialize(address initialAdmin, address wmonAddress, address fastlaneAuctionAddress) external {
        require(S.read(S.CONTROL) == 0, "propamm: already initialized");
        require(initialAdmin != address(0), "propamm: zero admin");
        if (wmonAddress != address(0)) {
            require(wmonAddress.code.length > 0 && wmonAddress != address(this), "propamm: invalid wmon");
        }
        if (fastlaneAuctionAddress != address(0)) {
            require(
                fastlaneAuctionAddress.code.length > 0 && fastlaneAuctionAddress != address(this),
                "propamm: invalid auction"
            );
        }

        S.initializePage();
        S.write(S.CONTROL, S.LAYOUT_VERSION);
        S.write(S.NATIVE, NATIVE_CONFIG_INITIALIZED);
        S.setAddress(S.ADMIN, initialAdmin);
        S.setAddress(S.NATIVE_WRAPPER, wmonAddress);
        S.setAddress(S.FASTLANE_AUCTION, fastlaneAuctionAddress);
        maxUpdaterRefillBalance = DEFAULT_MAX_UPDATER_REFILL_BALANCE;

        emit PropAMMInitialized(initialAdmin, wmonAddress, fastlaneAuctionAddress);
        emit DefenseConfigUpdated(S.read(S.DEFENSE_CONFIG));
        emit MaxUpdaterRefillBalanceSet(0, DEFAULT_MAX_UPDATER_REFILL_BALANCE);
    }

    /// @dev Keep receive() free of storage reads and external calls: WMON.withdraw
    ///      uses Solidity's 2,300-gas transfer stipend.
    receive() external payable {
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    // -------------------------------------------------------------------------
    // Admin, Ownership & Updater EOA Management
    // -------------------------------------------------------------------------

    function admin() external view returns (address) {
        return S.admin();
    }

    function transferAdmin(address newAdmin) external onlyAdmin {
        require(newAdmin != address(0), "propamm: zero admin");
        pendingAdmin = newAdmin;
        emit AdminTransferStarted(S.admin(), newAdmin);
    }

    function cancelAdminTransfer() external onlyAdmin {
        pendingAdmin = address(0);
        emit AdminTransferStarted(S.admin(), address(0));
    }

    function acceptAdmin() external {
        require(msg.sender == pendingAdmin && pendingAdmin != address(0), "propamm: not pending admin");
        address previous = S.admin();
        pendingAdmin = address(0);
        S.setAddress(S.ADMIN, msg.sender);
        emit AdminTransferred(previous, msg.sender);
    }

    /// @notice Sets the per-updater post-refill native MON ceiling enforced on the delegated
    ///         `gasRefiller` role (set to 0 to disable delegated refills).
    function setMaxUpdaterRefillBalance(uint256 newMax) external onlyAdmin {
        S.requireInitialized();
        uint256 previous = maxUpdaterRefillBalance;
        maxUpdaterRefillBalance = newMax;
        emit MaxUpdaterRefillBalanceSet(previous, newMax);
    }

    /// @notice Configures the least-privilege `gasRefiller` EOA (keeps root `admin` key off hot bot servers).
    ///         Set to `address(0)` to disable delegated refills.
    function setGasRefiller(address newRefiller) external onlyAdmin {
        address previous = gasRefiller;
        gasRefiller = newRefiller;
        emit GasRefillerSet(previous, newRefiller);
    }

    /// @notice Configures the least-privilege `lendingManager` EOA for automated Neverland/Euler borrow &
    ///         collateral maintenance against admin-whitelisted venues. Set to `address(0)` to disable.
    function setLendingManager(address newManager) external onlyAdmin {
        address previous = lendingManager;
        lendingManager = newManager;
        emit LendingManagerSet(previous, newManager);
    }

    function setUpdater(address updater, bool approved) external onlyAdmin {
        _setUpdater(updater, approved);
    }

    function setUpdaters(address[] calldata updaters, bool[] calldata approved) external onlyAdmin {
        require(updaters.length == approved.length, "propamm: length mismatch");
        for (uint256 i; i < updaters.length; ++i) {
            _setUpdater(updaters[i], approved[i]);
        }
    }

    function _setUpdater(address updater, bool approved) private {
        require(updater != address(0), "propamm: zero updater");
        approvedUpdaters[updater] = approved;
        if (approved && !_approvedUpdaterListed[updater]) {
            _approvedUpdaterListed[updater] = true;
            _approvedUpdaterList.push(updater);
        }
        emit UpdaterSet(updater, approved);
    }

    function isApprovedUpdater(address account) external view returns (bool) {
        return _isUpdater(account);
    }

    function isApprovedEoa(address account) external view returns (bool) {
        return _isUpdater(account);
    }

    function getApprovedUpdaters() external view returns (address[] memory active) {
        uint256 len = _approvedUpdaterList.length;
        uint256 count;
        for (uint256 i; i < len; ++i) {
            if (approvedUpdaters[_approvedUpdaterList[i]]) ++count;
        }
        active = new address[](count);
        uint256 cursor;
        for (uint256 i; i < len; ++i) {
            address u = _approvedUpdaterList[i];
            if (approvedUpdaters[u]) active[cursor++] = u;
        }
    }

    function _isUpdater(address account) internal view returns (bool) {
        return account != address(0) && (approvedUpdaters[account] || account == S.admin());
    }

    // -------------------------------------------------------------------------
    // Token & Pair Enablement (Default: OFF)
    // -------------------------------------------------------------------------

    function setTokenEnabled(address token, bool enabled) external onlyAdmin {
        _setTokenEnabled(token, enabled);
    }

    function setTokensEnabled(address[] calldata tokens, bool[] calldata enabled) external onlyAdmin {
        require(tokens.length == enabled.length, "propamm: length mismatch");
        for (uint256 i; i < tokens.length; ++i) {
            _setTokenEnabled(tokens[i], enabled[i]);
        }
    }

    function _setTokenEnabled(address token, bool enabled) private {
        S.requireInitialized();
        (P.TokenInfo memory info, bool known) = P.resolve(token);
        require(known, "maker: unknown token");
        uint256 mask = S.setTokenEnabledBit(info.index, enabled);
        emit TokenEnabledSet(info.index, token, enabled, mask);
    }

    /// @notice Symmetrically enables or disables both directions (tokenA -> tokenB and tokenB -> tokenA).
    /// @dev Pairs default to OFF when tokens are listed.
    function setPairEnabled(address tokenA, address tokenB, bool enabled) external onlyAdmin {
        _setDirectedPairEnabled(tokenA, tokenB, enabled);
        _setDirectedPairEnabled(tokenB, tokenA, enabled);
    }

    /// @notice Enables or disables a single trading direction (tokenIn -> tokenOut).
    function setDirectedPairEnabled(address tokenIn, address tokenOut, bool enabled) external onlyAdmin {
        _setDirectedPairEnabled(tokenIn, tokenOut, enabled);
    }

    function setPairsEnabled(address[] calldata tokenAs, address[] calldata tokenBs, bool[] calldata enabled)
        external
        onlyAdmin
    {
        require(tokenAs.length == tokenBs.length && tokenAs.length == enabled.length, "propamm: length mismatch");
        for (uint256 i; i < tokenAs.length; ++i) {
            _setDirectedPairEnabled(tokenAs[i], tokenBs[i], enabled[i]);
            _setDirectedPairEnabled(tokenBs[i], tokenAs[i], enabled[i]);
        }
    }

    function _setDirectedPairEnabled(address tokenIn, address tokenOut, bool enabled) private {
        S.requireInitialized();
        require(tokenIn != tokenOut, "maker: identical tokens");
        (P.TokenInfo memory inInfo, bool inOk) = P.resolve(tokenIn);
        (P.TokenInfo memory outInfo, bool outOk) = P.resolve(tokenOut);
        require(inOk && outOk, "maker: unknown token");
        S.setDirectedPairBit(inInfo.index, outInfo.index, enabled);
        emit PairEnabledSet(
            tokenIn, tokenOut, inInfo.index, outInfo.index, enabled, S.read(S.PAIR_ENABLED), S.read(S.PAIR_ENABLED + 1)
        );
    }

    function isTokenEnabled(address token) external view returns (bool) {
        (P.TokenInfo memory info, bool known) = P.resolve(token);
        return known && S.isTokenEnabled(info.index);
    }

    /// @notice Enables or disables onchain Shadow Mode.
    /// @dev While `shadowMode == true`:
    ///      - Live valuation/risk/wrapper/multiplier updates (`pushPrices`, `pushRiskParams`,
    ///        `pushWrapperParams`, `syncMultipliers`) continue executing normally onchain.
    ///      - ALL external swaps, aggregator quote entrypoints, and taker executions are blocked
    ///        so no taker or aggregator can trade real inventory.
    ///      - Read-only simulated swaps (`shadowSimulateSwap`, `shadowQuoteExactInput`, and
    ///        `takerPricingContext` for `PropAMMMooseTaker.estimateIdealVolume`) work live against
    ///        the updated onchain valuations, inventory, Kelly risk, wrappers, and caps.
    function setShadowMode(bool enabled) external onlyAdmin {
        S.requireInitialized();
        S.setShadowMode(enabled);
        emit ShadowModeSet(enabled);
    }

    function shadowMode() external view returns (bool) {
        return S.isShadowMode();
    }

    function isPairEnabled(address tokenIn, address tokenOut) external view returns (bool) {
        if (tokenIn == tokenOut) return false;
        (P.TokenInfo memory inInfo, bool inOk) = P.resolve(tokenIn);
        (P.TokenInfo memory outInfo, bool outOk) = P.resolve(tokenOut);
        if (!inOk || !outOk) return false;
        return S.isDirectedPairEnabled(inInfo.index, outInfo.index);
    }

    /// @notice Returns true if `(tokenIn, tokenOut)` is currently enabled, funded, and fresh for quoting.
    function isPairReady(address tokenIn, address tokenOut) external view nonReentrantView returns (bool) {
        if (tokenIn == tokenOut) return false;
        uint256 control = S.read(S.CONTROL);
        if (uint8(control) != S.LAYOUT_VERSION) return false;
        if (S.isShadowMode()) return false;
        if ((control & S.PAUSED) != 0 || (control & S.ENABLED) == 0) return false;
        if ((control & (S.RISK_READY | S.WRAPPER_READY)) != (S.RISK_READY | S.WRAPPER_READY)) return false;

        (P.TokenInfo memory inInfo, bool inOk) = P.resolve(tokenIn);
        (P.TokenInfo memory outInfo, bool outOk) = P.resolve(tokenOut);
        if (!inOk || !outOk) return false;
        if (!S.isTokenEnabled(inInfo.index) || !S.isTokenEnabled(outInfo.index)) return false;
        if (
            !S.isTokenRiskReady(inInfo.index) || !S.isTokenRiskReady(outInfo.index)
                || !S.isTokenWrapperReady(inInfo.index) || !S.isTokenWrapperReady(outInfo.index)
        ) return false;
        if (!S.isDirectedPairEnabled(inInfo.index, outInfo.index)) return false;
        if ((control & (uint256(1) << (S.SIDES_SHIFT + 2 * inInfo.index))) == 0) return false;
        if ((control & (uint256(1) << (S.SIDES_SHIFT + 2 * outInfo.index + 1))) == 0) return false;

        uint256 postedBlock = uint32(control >> S.BLOCK_SHIFT);
        uint256 maxAge = uint8(control >> S.MAX_AGE_SHIFT);
        if (postedBlock == 0 || postedBlock > block.number || maxAge == 0 || block.number - postedBlock > maxAge) {
            return false;
        }
        if (P.price(inInfo.index, false) == 0 || P.price(outInfo.index, true) == 0) return false;
        if (
            !I.isLiveMultiplierSyncedView(inInfo.index, tokenIn, inInfo.isRebasing)
                || !I.isLiveMultiplierSyncedView(outInfo.index, tokenOut, outInfo.isRebasing)
        ) return false;
        return I.physicalUnits(tokenOut, outInfo.isRebasing) > 0;
    }

    // -------------------------------------------------------------------------
    // Configurable Defenses (Storage Slot 3)
    // -------------------------------------------------------------------------

    function setDefenseConfig(S.DefenseConfig calldata cfg) external onlyAdmin {
        S.requireInitialized();
        uint256 packed = S.packDefenseConfig(cfg);
        S.write(S.DEFENSE_CONFIG, packed);
        emit DefenseConfigUpdated(packed);
    }

    function getDefenseConfig() external view returns (S.DefenseConfig memory) {
        return S.unpackDefenseConfig(S.read(S.DEFENSE_CONFIG));
    }

    function defenseConfigRaw() external view returns (uint256) {
        return S.read(S.DEFENSE_CONFIG);
    }

    // -------------------------------------------------------------------------
    // Configurable Taker Contract & Inventory Hooks
    // -------------------------------------------------------------------------
    //
    // CRITICAL SECURITY WARNING:
    // `takerContract` starts as `address(0)` (disabled). Once set, `takerContract`
    // can move ANY ERC-20 token or native MON held in this PropAMM.
    // ONLY set a contract that YOU fully control and that is ONLY accessible by YOU.
    // NEVER set an aggregator router, public contract, or third-party vault here.
    // -------------------------------------------------------------------------

    /// @notice Configures the trusted taker contract allowed to trade using this PropAMM's inventory.
    /// @dev CRITICAL SECURITY WARNING: Only set a contract that is 100% owned/controlled by you
    ///      and enforces strict caller authentication. Set to `address(0)` to disable taker access.
    function setTakerContract(address newTaker) external onlyAdmin {
        S.requireInitialized();
        if (newTaker != address(0)) {
            require(newTaker.code.length > 0 && newTaker != address(this), "propamm: invalid taker");
        }
        address previous = S.takerContract();
        S.setAddress(S.TAKER_AND_FLAGS, newTaker);
        emit TakerContractSet(previous, newTaker);
    }

    function takerContract() external view returns (address) {
        return S.takerContract();
    }

    /// @notice Exports live Page 0 inventory risk, covariance gradient, volume-rate, wrapper curves,
    ///         Monte prices, and inventory caps for a taker swap (`takerTokenIn -> takerTokenOut`).
    function takerPricingContext(address takerTokenIn, address takerTokenOut)
        external
        view
        returns (Cache.TakerPricingContext memory)
    {
        require(!_reentrancyGuardEntered() || (takerSessionActive && !takerHookLocked), "propamm: reentrant");
        return Cache.loadTakerContextView(takerTokenIn, takerTokenOut, bidReserved);
    }

    /// @notice Executes an arbitrary call on the configured `takerContract` and atomically
    ///         reconciles every touched token's onchain inventory so maker quotes update immediately.
    function executeTaker(address[] calldata tokensTouched, bytes calldata takerCalldata)
        external
        returns (bytes memory result)
    {
        if (msg.sender == address(this)) {
            require(_reentrancyGuardEntered(), "InvalidCaller");
            return _executeTakerInternal(tokensTouched, takerCalldata);
        }
        require(_isUpdater(msg.sender), "propamm: not updater");
        return _executeTakerDirect(tokensTouched, takerCalldata);
    }

    function _executeTakerDirect(address[] calldata tokensTouched, bytes calldata takerCalldata)
        private
        nonReentrant
        returns (bytes memory)
    {
        return _executeTakerInternal(tokensTouched, takerCalldata);
    }

    /// @notice Composite entrypoint: posts fresh maker prices AND runs `takerContract` in one tx,
    ///         reconciling all touched token balances atomically.
    function executeTakerWithPrices(
        address[] calldata tokensTouched,
        bytes calldata takerCalldata,
        bytes calldata packedPrices,
        uint256 takerGasLimit
    ) external returns (bool priceUpdated, bool takerExecuted, bytes memory takerResult) {
        if (msg.sender == address(this)) {
            require(_reentrancyGuardEntered(), "InvalidCaller");
            return _executeTakerWithPricesInternal(tokensTouched, takerCalldata, packedPrices, takerGasLimit);
        }
        require(_isUpdater(msg.sender), "propamm: not updater");
        return _executeTakerWithPricesDirect(tokensTouched, takerCalldata, packedPrices, takerGasLimit);
    }

    function _executeTakerWithPricesDirect(
        address[] calldata tokensTouched,
        bytes calldata takerCalldata,
        bytes calldata packedPrices,
        uint256 takerGasLimit
    ) private nonReentrant returns (bool, bool, bytes memory) {
        return _executeTakerWithPricesInternal(tokensTouched, takerCalldata, packedPrices, takerGasLimit);
    }

    function _executeTakerWithPricesInternal(
        address[] calldata tokensTouched,
        bytes calldata takerCalldata,
        bytes calldata packedPrices,
        uint256 takerGasLimit
    ) private returns (bool priceUpdated, bool takerExecuted, bytes memory takerResult) {
        bytes memory priceReason;
        if (packedPrices.length != 0) {
            // An expired bundled price payload indicates the entire composite tx is stale;
            // abort BEFORE running the taker leg so it cannot execute against older onchain marks.
            if (Publication.pricePayloadExpired(packedPrices)) {
                revert CompositeExecutionFailed(bytes("maker: expired price tx"), "");
            }
            if (!Publication.priceUpdateShouldBeSkipped(packedPrices)) {
                try this.pushPricesInternal(packedPrices) {
                    priceUpdated = true;
                } catch (bytes memory reason) {
                    revert CompositeExecutionFailed(reason, "");
                }
            }
        }

        bytes memory takerReason;
        if (takerCalldata.length != 0) {
            uint256 gasCap = takerGasLimit == 0 ? gasleft() : Math.min(takerGasLimit, gasleft());
            try this.executeTakerChild{gas: gasCap}(tokensTouched, takerCalldata) returns (bytes memory ret) {
                takerExecuted = true;
                takerResult = ret;
            } catch (bytes memory reason) {
                takerReason = reason;
            }
        }

        // When invoked via FastLane with a nonzero bid and a taker leg, require the taker leg to succeed
        // so a failed taker trade never burns the FastLane bid just because the price update succeeded.
        bool requireTaker = bidReserved != 0 && takerCalldata.length != 0;
        if ((requireTaker || !priceUpdated) && !takerExecuted) {
            revert CompositeExecutionFailed(priceReason, takerReason);
        }
    }

    /// @dev Self-call helper for composite try/catch isolation.
    function pushPricesInternal(bytes calldata packed) external {
        require(msg.sender == address(this) && _reentrancyGuardEntered(), "InvalidCaller");
        Publication.pushPrices(packed);
    }

    /// @dev Self-call helper for gas-bounded taker child frame isolation.
    function executeTakerChild(address[] calldata tokensTouched, bytes calldata takerCalldata)
        external
        returns (bytes memory)
    {
        require(msg.sender == address(this) && _reentrancyGuardEntered(), "InvalidCaller");
        return _executeTakerInternal(tokensTouched, takerCalldata);
    }

    function _executeTakerInternal(address[] calldata tokensTouched, bytes calldata takerCalldata)
        private
        returns (bytes memory result)
    {
        S.requireInitialized();
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        address taker = S.takerContract();
        require(taker != address(0), "propamm: taker not set");

        uint32 mask;
        for (uint256 j; j < tokensTouched.length; ++j) {
            (uint8 idx, bool known) = I.resolveIndex(tokensTouched[j]);
            if (known) mask |= uint32(1) << idx;
        }
        takerTouchedMask = mask;
        takerSessionActive = true;

        (bool ok, bytes memory ret) = taker.call(takerCalldata);
        takerSessionActive = false;

        if (!ok) {
            takerTouchedMask = 0;
            revert TakerCallFailed(ret);
        }

        uint32 settledMask = takerTouchedMask;
        takerTouchedMask = 0;
        _reconcileMask(settledMask);
        emit TakerExecutionCompleted(taker, msg.sender, settledMask);
        return ret;
    }

    function _reconcileMask(uint32 mask) private {
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        bool wmonTouched;
        for (uint8 idx; mask != 0; ++idx) {
            if ((mask & 1) != 0) {
                I.set(idx, I.physicalUnitsByIndex(idx));
                if (hasW && idx == wIdx) wmonTouched = true;
            }
            mask >>= 1;
        }
        if (wmonTouched) {
            _emitMakerWmonBalanceCheckpoint();
        }
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    /// @notice Transfers ERC-20 inventory out to the configured `takerContract` (or recipient)
    ///         and immediately updates the onchain maker inventory ledger.
    function takerBorrowInventory(address token, uint256 amount, address to) external onlyTaker nonReentrantTakerHook {
        S.requireInitialized();
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        require(to != address(0), "propamm: zero recipient");
        (uint8 idx, bool known) = I.resolveIndex(token);
        if (known) {
            I.set(idx, I.physicalUnitsByIndex(idx));
            if (takerSessionActive) takerTouchedMask |= uint32(1) << idx;
        }
        SafeTransferLib.safeTransfer(ERC20(token), to, amount);
        if (known) {
            I.set(idx, I.physicalUnitsByIndex(idx));
            if (token == S.wmon() && S.wmon() != address(0)) _emitMakerWmonBalanceCheckpoint();
        }
    }

    /// @notice Transfers native MON out to the configured `takerContract` (or recipient),
    ///         preserving `bidReserved`.
    function takerBorrowNative(uint256 amount, address payable to) external onlyTaker nonReentrantTakerHook {
        S.requireInitialized();
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        require(to != address(0), "propamm: zero recipient");
        require(address(this).balance >= bidReserved + amount, "propamm: insufficient native");
        _safeTransferEth(to, amount);
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    /// @notice Unwraps WMON held by the PropAMM into native MON and updates inventory atomically.
    function takerUnwrapWmon(uint256 amount) external onlyTaker nonReentrantTakerHook {
        S.requireInitialized();
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        _unwrapWmonAndSync(amount);
    }

    /// @notice Wraps native MON held by the PropAMM into WMON and updates inventory atomically.
    function takerWrapNative(uint256 amount) external onlyTaker nonReentrantTakerHook {
        S.requireInitialized();
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        require(address(this).balance >= bidReserved + amount, "propamm: insufficient native");
        _wrapNativeAndSync(amount);
    }

    /// @notice Reconciles physical token balances into the onchain maker inventory ledger.
    ///         Call after returning trade proceeds when invoking your taker contract directly.
    function takerReconcileInventory(address[] calldata tokens) external onlyTaker nonReentrantTakerHook {
        S.requireInitialized();
        address wmonAddr = S.wmon();
        bool wmonSeen;
        for (uint256 j; j < tokens.length; ++j) {
            I.reconcile(tokens[j]);
            if (wmonAddr != address(0) && tokens[j] == wmonAddr) wmonSeen = true;
        }
        if (wmonSeen) _emitMakerWmonBalanceCheckpoint();
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    /// @notice Allows the configured `takerContract` to update maker prices atomically in the same tx.
    function takerPushPrices(bytes calldata packedPrices) external onlyTaker nonReentrantTakerHook {
        Publication.pushPrices(packedPrices);
    }

    // -------------------------------------------------------------------------
    // FastLane Auction Callback & WMON/MON Reserve Management
    // -------------------------------------------------------------------------

    function fastLaneCall(address _sender, uint256 _bidAmount, bytes calldata _searcherCallData)
        external
        payable
        onlyRelayer
        nonReentrant
        returns (bool, bytes memory)
    {
        require(_isUpdater(_sender), "InvalidPermissions");
        require(_searcherCallData.length >= 4, "InvalidTarget");

        bytes4 sel;
        assembly {
            sel := calldataload(_searcherCallData.offset)
        }
        require(
            sel == this.pushPrices.selector || sel == this.executeTaker.selector
                || sel == this.executeTakerWithPrices.selector,
            "InvalidTarget"
        );

        bidReserved = _bidAmount;
        (bool success, bytes memory returnedData) = address(this).call(_searcherCallData);

        if (!success) {
            bidReserved = 0;
            emit FastLaneCallFailed(_sender, sel, returnedData);
            if (msg.value > 0) {
                _safeTransferEth(_sender, msg.value);
            }
            emit NativeBalanceCheckpoint(address(this).balance);
            return (false, returnedData);
        }

        _ensureNativeBidFunds(_bidAmount);

        if (address(this).balance >= _bidAmount) {
            bidReserved = 0;
            _safeTransferEth(S.fastlaneAuction(), _bidAmount);
        } else {
            revert(
                string(
                    abi.encodePacked(
                        "propamm: insufficient bid funds ",
                        Strings.toString(_bidAmount),
                        " ",
                        Strings.toString(address(this).balance)
                    )
                )
            );
        }

        emit NativeBalanceCheckpoint(address(this).balance);
        return (true, returnedData);
    }

    function _ensureNativeBidFunds(uint256 amount) internal {
        if (amount == 0 || address(this).balance >= amount) return;
        address wmonAddr = S.wmon();
        if (wmonAddr == address(0)) return;

        uint256 target = nativeBidReserveTarget();
        uint256 desired = Math.max(amount, target);
        uint256 deficit = desired - address(this).balance;
        uint256 wrappedBal = ERC20(wmonAddr).balanceOf(address(this));
        if (wrappedBal == 0) return;
        if (deficit > wrappedBal) deficit = wrappedBal;
        _unwrapWmonAndSync(deficit);
    }

    function _unwrapWmonAndSync(uint256 amount) private {
        address wmonAddr = S.wmon();
        require(wmonAddr != address(0), "propamm: wmon not set");
        if (amount == 0) return;
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        if (hasW && takerSessionActive) takerTouchedMask |= uint32(1) << wIdx;
        IWETH(wmonAddr).withdraw(amount);
        if (hasW) I.set(wIdx, I.physicalUnitsByIndex(wIdx));
        _emitMakerWmonBalanceCheckpoint();
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    function _wrapNativeAndSync(uint256 amount) private {
        address wmonAddr = S.wmon();
        require(wmonAddr != address(0), "propamm: wmon not set");
        if (amount == 0) return;
        (uint8 wIdx, bool hasW) = S.wmonTokenIndex();
        if (hasW && takerSessionActive) takerTouchedMask |= uint32(1) << wIdx;
        IWETH(wmonAddr).deposit{value: amount}();
        if (hasW) I.set(wIdx, I.physicalUnitsByIndex(wIdx));
        _emitMakerWmonBalanceCheckpoint();
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    function _emitMakerWmonBalanceCheckpoint() private {
        address wmonAddr = S.wmon();
        if (wmonAddr != address(0)) {
            emit MakerWmonBalanceCheckpoint(ERC20(wmonAddr).balanceOf(address(this)));
        }
    }

    function _safeTransferEth(address to, uint256 amount) private {
        bool success;
        assembly {
            success := call(gas(), to, amount, 0, 0, 0, 0)
        }
        require(success, "ETH_TRANSFER_FAILED");
    }

    // -------------------------------------------------------------------------
    // Execution Defense Evaluation
    // -------------------------------------------------------------------------

    /// @notice Detects whether the configured `FastLaneAuctionHandler` is currently executing on
    ///         the active call stack by probing `flashExecutionBid(...)` via a gas-bounded `STATICCALL`.
    /// @dev `flashExecutionBid` is the sole non-owner entrypoint guarded by `nonReentrant`
    ///      (`require(lock == UNLOCKED, RelayUnapprovedReentrancy())` before `SSTORE`).
    ///      - When FastLane is active, both `auction` and its `lock` slot are already warm, so the
    ///        probe reverts with `RelayUnapprovedReentrancy()` (`0x0f3db762`, 4 bytes) well within
    ///        `FASTLANE_PROBE_GAS` and unused probe gas is immediately returned to the caller.
    ///      - When FastLane is inactive, the probe either OOGs on the cold `SLOAD` (bounded by
    ///        `FASTLANE_PROBE_GAS`) or hits a `STATICCALL` violation at the `SSTORE` lock write if
    ///        the slot is already warm — returning `false` with zero state mutation and eliminating
    ///        cross-pool warm-address false positives in multi-PropAMM transactions.
    function _isFastLaneActive(address auction) internal view returns (bool active) {
        if (auction == address(0)) return false;
        uint256 probeGas = FASTLANE_PROBE_GAS;
        // Guard against EIP-150 63/64ths starvation so a caller cannot suppress detection by
        // forwarding too little gas (any real swap settlement requires far more gas than this).
        require(gasleft() > probeGas + 1_000, "maker: low gas");

        bytes32 selectorWord = bytes32(FASTLANE_FLASH_EXECUTION_BID_SELECTOR);
        uint32 expectedErr = uint32(FASTLANE_REENTRANCY_ERROR_SELECTOR);
        assembly ("memory-safe") {
            let ptr := mload(0x40)
            // Canonical ABI encoding of:
            // flashExecutionBid(0, new bytes32[](0), 0, false, false, address(0), "")
            // Length = 4 + 9 * 32 = 0x124 (292 bytes).
            mstore(ptr, selectorWord)
            mstore(add(ptr, 0x04), 0) // bidAmount = 0
            mstore(add(ptr, 0x24), 0xe0) // txHashes offset
            mstore(add(ptr, 0x44), 0) // targetBlockNumber = 0
            mstore(add(ptr, 0x64), 0) // executeOnLoss = false
            mstore(add(ptr, 0x84), 0) // payBidOnFail = false
            mstore(add(ptr, 0xa4), 0) // searcherToAddress = address(0)
            mstore(add(ptr, 0xc4), 0x100) // searcherCallData offset
            mstore(add(ptr, 0xe4), 0) // txHashes.length = 0
            mstore(add(ptr, 0x104), 0) // searcherCallData.length = 0

            // Clear scratch word and cap returndata copy to 4 bytes (returnbomb-safe).
            mstore(0x00, 0)
            let ok := staticcall(probeGas, auction, ptr, 0x124, 0x00, 0x04)
            active := and(iszero(ok), and(eq(returndatasize(), 4), eq(shr(224, mload(0x00)), expectedErr)))
        }
    }

    function _makerExecutionFriction(uint256 postedBlock) internal view returns (uint256) {
        S.DefenseConfig memory cfg = S.unpackDefenseConfig(S.read(S.DEFENSE_CONFIG));
        if (!cfg.enabled) return 0;
        bool fastLaneActive = cfg.fastlaneEnabled ? _isFastLaneActive(S.fastlaneAuction()) : false;
        return M.executionFriction(cfg, tx.gasprice, block.basefee, fastLaneActive, postedBlock == block.number);
    }

    // -------------------------------------------------------------------------
    // Maker Swaps & Quotes (IPropAMM + ERC-7815)
    // -------------------------------------------------------------------------

    function makerSwapExactInput(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 minAmountOut,
        address recipient,
        uint256 deadlineBlock
    ) external override nonReentrant returns (uint256 amountOut) {
        require(block.number <= deadlineBlock, "maker: deadline");
        require(recipient != address(0), "maker: recipient");
        MakerQuoteContext memory q = _makerBuildQuote(tokenIn, tokenOut, amountIn);
        uint256 friction = _makerExecutionFriction(q.postedBlock);
        if (friction != 0) q.amountOut = M.applyExecutionFriction(q.amountOut, friction);
        require(q.amountOut > 0, "maker: zero fill");
        require(q.amountOut >= minAmountOut, "maker: min out");
        return _makerSettleQuote(tokenIn, tokenOut, amountIn, recipient, q);
    }

    function swapWithExtraFees(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        uint256 minAmountOut,
        uint256 expiry,
        uint256 extraFeePpm,
        address feeRecipient
    ) external override nonReentrant returns (uint256 amountOut) {
        require(block.timestamp <= expiry, "maker: expired");
        require(extraFeePpm <= MAKER_PPM_DENOMINATOR, "maker: extra fee");
        if (extraFeePpm != 0) {
            require(
                feeRecipient != address(0) && feeRecipient != address(this) && feeRecipient.code.length != 0,
                "maker: fee recipient"
            );
        }

        MakerQuoteContext memory q = _makerBuildQuote(tokenIn, tokenOut, amountIn);
        uint256 friction = _makerExecutionFriction(q.postedBlock);
        if (friction != 0) q.amountOut = M.applyExecutionFriction(q.amountOut, friction);
        require(q.amountOut > 0, "maker: zero fill");

        uint256 extraFeeAmount = Math.mulDiv(q.amountOut, extraFeePpm, MAKER_PPM_DENOMINATOR);
        return _makerSettleQuoteWithExtraFee(
            tokenIn, tokenOut, amountIn, msg.sender, feeRecipient, extraFeeAmount, minAmountOut, q
        );
    }

    function makerQuoteExactInput(address tokenIn, address tokenOut, uint256 amountIn)
        external
        view
        override
        nonReentrantView
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        return Cache.quoteExactInputView(tokenIn, tokenOut, amountIn);
    }

    /// @notice Onchain shadow-mode simulated exact-input quote (bypasses `shadowMode` and pair
    ///         enablement locks while enforcing live valuations, spreads, risk, wrappers, and caps).
    function shadowQuoteExactInput(address tokenIn, address tokenOut, uint256 amountIn)
        external
        view
        nonReentrantView
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        Cache.ShadowSwapResult memory res = Cache.shadowSimulateSwapView(tokenIn, tokenOut, amountIn, 0);
        require(res.amountOut > 0, "maker: zero fill");
        require(res.passesQuoteCaps, "maker: balance");
        return (res.amountOut, res.lastPostedBlock);
    }

    /// @notice Full read-only simulated swap breakdown against live onchain Page 0 valuations,
    ///         inventory, Kelly risk, wrappers, defenses, and caps (works while `shadowMode == true`).
    function shadowSimulateSwap(address tokenIn, address tokenOut, uint256 amountIn)
        external
        view
        nonReentrantView
        returns (Cache.ShadowSwapResult memory)
    {
        uint256 postedBlock = uint32(S.read(S.CONTROL) >> S.BLOCK_SHIFT);
        uint256 friction = _makerExecutionFriction(postedBlock);
        return Cache.shadowSimulateSwapView(tokenIn, tokenOut, amountIn, friction);
    }

    function preheatMakerQuote(address tokenIn, address tokenOut) external override nonReentrant {
        Cache.preheatPair(tokenIn, tokenOut);
    }

    function makerQuoteExactInputCached(address tokenIn, address tokenOut, uint256 amountIn)
        external
        override
        nonReentrant
        returns (uint256 amountOut, uint256 lastPostedBlock)
    {
        return Cache.quoteExactInputCached(tokenIn, tokenOut, amountIn);
    }

    /// @notice Immutable UTF-8 name embedded in this PropAMM proxy's runtime bytecode (zero storage).
    ///         Returns `""` when invoked on an implementation or proxy without a bytecode name footer.
    function name() external view override returns (string memory) {
        return PropAMMBytecodeName.readName(address(this));
    }

    /// @notice Globally unique deterministic pool identifier per (chainId, proxy address).
    function PROP_AMM_POOL_ID() public view override returns (bytes32) {
        return keccak256(abi.encode(POOL_ID_DOMAIN, block.chainid, address(this)));
    }

    function getPoolIds() external view override returns (bytes32[] memory poolIds) {
        poolIds = new bytes32[](1);
        poolIds[0] = PROP_AMM_POOL_ID();
    }

    function price(bytes32 poolId, address sellToken, address buyToken, uint256[] memory specifiedAmounts)
        external
        view
        override
        nonReentrantView
        returns (IERC_LiquidityInterface.Fraction[] memory)
    {
        _requirePropAMMPool(poolId);
        return Cache.routingPricesView(sellToken, buyToken, specifiedAmounts);
    }

    function priceDerivative(
        bytes32 poolId,
        address sellToken,
        address buyToken,
        IERC_LiquidityInterface.DerivativeOrder,
        uint256[] memory
    ) external view override returns (IERC_LiquidityInterface.Fraction[] memory) {
        _requirePropAMMPool(poolId);
        _requireKnownPair(sellToken, buyToken);
        revert IERC_LiquidityInterface.NotImplemented("price derivatives");
    }

    function swapToPrice(bytes32 poolId, address sellToken, address buyToken, IERC_LiquidityInterface.Fraction calldata)
        external
        view
        override
        returns (IERC_LiquidityInterface.Trade memory)
    {
        _requirePropAMMPool(poolId);
        _requireKnownPair(sellToken, buyToken);
        revert IERC_LiquidityInterface.NotImplemented("swap to price");
    }

    function swap(
        bytes32 poolId,
        address sellToken,
        address buyToken,
        IERC_LiquidityInterface.OrderSide side,
        uint256 specifiedAmount
    ) external override nonReentrant returns (IERC_LiquidityInterface.Trade memory trade) {
        _requirePropAMMPool(poolId);
        uint256 gasStart = gasleft();
        MakerRoutingContext memory context = _fromLoaded(Cache.loadContext(sellToken, buyToken, true));
        uint256 friction = _makerExecutionFriction(context.quote.postedBlock);

        uint256 amountIn;
        if (side == IERC_LiquidityInterface.OrderSide.Sell) {
            amountIn = specifiedAmount;
            trade.marginalPriceAfterTrade = M.marginalPrice(context.curve, amountIn);
            if (amountIn != 0) {
                MakerQuoteContext memory q = _makerRoutingQuoteAtInput(context, amountIn, friction);
                if (q.amountOut == 0) revert IERC_LiquidityInterface.Unavailable("zero output");
                trade.calculatedAmount = _makerSettleQuote(sellToken, buyToken, amountIn, msg.sender, q);
            }
        } else {
            uint256 buyLimit = context.quote.outputBalance;
            buyLimit = buyLimit > context.curve.outputDust ? buyLimit - context.curve.outputDust : 0;
            if (specifiedAmount > buyLimit) revert IERC_LiquidityInterface.LimitExceeded(buyLimit);
            if (specifiedAmount != 0) {
                uint256 riskPenalty;
                (amountIn, riskPenalty) =
                    M.solveExactOutput(context.curve, specifiedAmount, context.curve.inputLimit, friction);
                MakerQuoteContext memory q = _makerRoutingQuoteAtInput(context, amountIn, friction);
                q.penaltyUsdWad = riskPenalty;
                q.amountOut = specifiedAmount;
                _makerSettleQuote(sellToken, buyToken, amountIn, msg.sender, q);
                trade.calculatedAmount = amountIn;
            }
            trade.marginalPriceAfterTrade = M.marginalPrice(context.curve, amountIn);
        }
        if (friction != 0) {
            trade.marginalPriceAfterTrade.numerator =
                M.applyExecutionFriction(trade.marginalPriceAfterTrade.numerator, friction);
            if (trade.marginalPriceAfterTrade.numerator == 0) trade.marginalPriceAfterTrade.denominator = 1;
        }
        trade.gasUsed = gasStart - gasleft();
    }

    function getLimits(bytes32 poolId, address sellToken, address buyToken)
        external
        view
        override
        nonReentrantView
        returns (uint256[] memory limits)
    {
        _requirePropAMMPool(poolId);
        limits = new uint256[](2);
        (limits[0], limits[1]) = Cache.routingLimitsView(sellToken, buyToken);
    }

    function getCapabilities(bytes32 poolId, address sellToken, address buyToken)
        external
        view
        override
        returns (IERC_LiquidityInterface.Capability[] memory capabilities)
    {
        _requirePropAMMPool(poolId);
        _requireKnownPair(sellToken, buyToken);
        capabilities = new IERC_LiquidityInterface.Capability[](4);
        capabilities[0] = IERC_LiquidityInterface.Capability.SellOrder;
        capabilities[1] = IERC_LiquidityInterface.Capability.BuyOrder;
        capabilities[2] = IERC_LiquidityInterface.Capability.PriceFunction;
        capabilities[3] = IERC_LiquidityInterface.Capability.MarginalPrice;
    }

    function getTokens(bytes32 poolId) external view override returns (address[] memory) {
        _requirePropAMMPool(poolId);
        return P.tokensList();
    }

    // -------------------------------------------------------------------------
    // Internal Quote & Settlement Helpers
    // -------------------------------------------------------------------------

    function _requirePropAMMPool(bytes32 poolId) private view {
        if (poolId != PROP_AMM_POOL_ID()) revert IERC_LiquidityInterface.Unavailable("unknown pool");
    }

    function _requireKnownPair(address tokenIn, address tokenOut) private view {
        if (tokenIn == tokenOut) revert IERC_LiquidityInterface.Unavailable("identical tokens");
        (, bool inOk) = P.resolve(tokenIn);
        (, bool outOk) = P.resolve(tokenOut);
        if (!inOk || !outOk) revert IERC_LiquidityInterface.Unavailable("unknown token");
    }

    function _fromLoaded(Cache.LoadedContext memory loaded) private pure returns (MakerRoutingContext memory c) {
        c.quote.tokenIn = loaded.tokenIn;
        c.quote.tokenOut = loaded.tokenOut;
        c.quote.postedBlock = loaded.postedBlock;
        c.quote.priceInWad = loaded.priceInWad;
        c.quote.priceOutWad = loaded.priceOutWad;
        c.quote.inputBalance = loaded.inputBalance;
        c.quote.outputBalance = loaded.outputBalance;
        c.quote.inputUnits = loaded.inputUnits;
        c.quote.outputUnits = loaded.outputUnits;
        c.quote.inputMultiplier = loaded.inputMultiplier;
        c.quote.outputMultiplier = loaded.outputMultiplier;
        c.quote.settleCaps = loaded.settleCaps;
        c.curve = loaded.curve;
    }

    function _makerBuildQuote(address tokenIn, address tokenOut, uint256 amountIn)
        private
        returns (MakerQuoteContext memory q)
    {
        require(amountIn > 0, "maker: zero fill");
        MakerRoutingContext memory c = _fromLoaded(Cache.loadContext(tokenIn, tokenOut, false));
        if (amountIn > c.curve.inputLimit) revert MakerAmountTooLarge(c.curve.inputLimit);
        q = _makerRoutingQuoteAtInput(c, amountIn, 0);
        require(q.amountOut > 0, "maker: zero fill");
    }

    function _makerRoutingQuoteAtInput(MakerRoutingContext memory c, uint256 amountIn, uint256 friction)
        private
        pure
        returns (MakerQuoteContext memory q)
    {
        M.Quote memory result = M.quote(c.curve, amountIn, friction);
        q = c.quote;
        q.notionalUsdWad = result.notionalUsdWad;
        q.amountOut = result.amountOut;
        q.penaltyUsdWad = result.penaltyUsdWad;
        q.wrapperCostUsdWad = result.wrapperCostUsdWad;
    }

    function _makerSettleQuote(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        address recipient,
        MakerQuoteContext memory q
    ) private returns (uint256) {
        return _makerSettleQuoteWithExtraFee(tokenIn, tokenOut, amountIn, recipient, address(0), 0, 0, q);
    }

    function _makerSettleQuoteWithExtraFee(
        address tokenIn,
        address tokenOut,
        uint256 amountIn,
        address recipient,
        address feeRecipient,
        uint256 extraFeeAmount,
        uint256 minAmountOut,
        MakerQuoteContext memory q
    ) private returns (uint256 amountOut) {
        I.set(q.tokenIn.index, q.inputUnits);
        I.set(q.tokenOut.index, q.outputUnits);
        Caps.Snapshot memory caps = q.settleCaps;
        q.inputUnits += _makerTransfer(tokenIn, q.tokenIn.isRebasing, q.inputMultiplier, true, msg.sender, amountIn);
        I.set(q.tokenIn.index, q.inputUnits);
        amountOut = q.amountOut - extraFeeAmount;
        require(amountOut >= minAmountOut, "maker: min out");
        if (amountOut != 0) {
            q.outputUnits -= _makerTransfer(
                tokenOut, q.tokenOut.isRebasing, q.outputMultiplier, false, recipient, amountOut + I.transferDust(q.outputMultiplier)
            );
            I.set(q.tokenOut.index, q.outputUnits);
        }
        if (extraFeeAmount != 0) {
            uint256 feeUsdValueWad = Math.mulDiv(extraFeeAmount, P.price(q.tokenOut.index, false), 10 ** q.tokenOut.decimals);
            _makerCheckSetFeeToken(feeRecipient, tokenOut);
            _makerConfirmFee(feeRecipient, tokenOut, extraFeeAmount, feeUsdValueWad);
            q.outputUnits -=
                _makerTransfer(tokenOut, q.tokenOut.isRebasing, q.outputMultiplier, false, feeRecipient, extraFeeAmount);
            I.set(q.tokenOut.index, q.outputUnits);
            emit MakerExtraFeePaid(tokenOut, feeRecipient, extraFeeAmount);
        }
        uint256 inputReceived = I.amountAtMultiplier(q.inputUnits, q.inputMultiplier) - q.inputBalance;
        uint256 outputSpent = q.outputBalance - I.amountAtMultiplier(q.outputUnits, q.outputMultiplier);
        Caps.requireSettled(caps, inputReceived, outputSpent);
        emit MakerSwapExecuted(
            tokenIn, tokenOut, msg.sender, recipient, inputReceived, outputSpent, block.number - q.postedBlock, q.penaltyUsdWad
        );
        emit MakerWrapperCostApplied(q.wrapperCostUsdWad);
    }

    function _makerTransfer(address token, bool rebasing, uint256 m, bool pull, address party, uint256 amount)
        private
        returns (uint256 units)
    {
        uint256 held = m == 0 ? 0 : I.physicalUnits(token, rebasing);
        if (pull) SafeTransferLib.safeTransferFrom(ERC20(token), party, address(this), amount);
        else SafeTransferLib.safeTransfer(ERC20(token), party, amount);
        if (party == address(this)) return 0;
        uint256 expected = I.unitsAtMultiplier(amount, m);
        if (m == 0) return expected;

        uint256 next = I.physicalUnits(token, rebasing);
        if (pull) {
            require(next >= held, "xstock: transfer shortfall");
            units = next - held;
            if (expected != 0) require(units != 0, "xstock: zero shares");
        } else {
            require(held >= next, "xstock: transfer direction");
            units = held - next;
        }
        uint256 diff = units > expected ? units - expected : expected - units;
        require(diff <= I.shareDust(m), "xstock: multiplier stale");
    }

    function _makerCheckSetFeeToken(address recipient, address token) private {
        bytes memory data = abi.encodeCall(IFeeFundHolder.checkSetFeeToken, (token));
        bool success;
        uint256 gasLimit = MAKER_FEE_TOKEN_SETUP_GAS_LIMIT;
        assembly ("memory-safe") {
            success := call(gasLimit, recipient, 0, add(data, 32), mload(data), 0, 0)
        }
        if (!success) revert MakerFeeTokenSetupFailed();
    }

    function _makerConfirmFee(address recipient, address token, uint256 amount, uint256 usd) private {
        bytes memory data = abi.encodeCall(IFeeFundHolder.confirmFee, (token, amount, usd));
        bool success;
        uint256 gasLimit = MAKER_FEE_CONFIRM_GAS_LIMIT;
        assembly ("memory-safe") {
            success := call(gasLimit, recipient, 0, add(data, 32), mload(data), 0, 0)
        }
        if (!success) revert MakerFeeConfirmationFailed();
    }

    // -------------------------------------------------------------------------
    // Publication Entrypoints (Prices / Risk / Wrappers / Inventory Caps / Multipliers)
    // -------------------------------------------------------------------------

    function pushPrices(bytes calldata packed) external {
        if (msg.sender == address(this)) {
            require(_reentrancyGuardEntered(), "InvalidCaller");
            Publication.pushPrices(packed);
            return;
        }
        require(_isUpdater(msg.sender), "propamm: not updater");
        _pushPricesDirect(packed);
    }

    function _pushPricesDirect(bytes calldata packed) private nonReentrant {
        Publication.pushPrices(packed);
    }

    function pushRiskParams(bytes calldata packed) external onlyUpdater nonReentrant {
        Publication.pushRiskParams(packed);
    }

    function pushWrapperParams(bytes calldata packed) external onlyUpdater nonReentrant {
        Publication.pushWrapperParams(packed);
    }

    function setInventoryCaps(
        address[] calldata tokens,
        uint256[] calldata tokenLimits,
        uint8[] calldata categories,
        uint256[] calldata categoryLimits
    ) external onlyAdmin {
        Caps.setInventoryCaps(tokens, tokenLimits, categories, categoryLimits);
    }

    /// @notice Syncs stored xStock multipliers only when the backend's `expectedMultipliers` match
    ///         each issuer's live onchain `getCurrentMultiplier()`.
    /// @dev Restricted to updaters/admin. Reverts with `"xstock: multiplier mismatch"` if any
    ///      backend view differs from onchain, leaving the token disabled/fail-closed. Whenever a
    ///      token's stored multiplier changes, this clears its bid/ask side bits in `CONTROL`,
    ///      proportionally rescales its stored `S.PRICE` by `oldMultiplier / newMultiplier` (keeping
    ///      taker reservation pricing, shared-category caps, and Kelly covariance consistent across
    ///      the transition), and jumps `CONTROL.sequence` by +16 so already-pending pre-rebase
    ///      `pushPrices` transactions cannot reopen stale quotes.
    function syncMultipliers(address[] calldata tokens, uint256[] calldata expectedMultipliers)
        external
        onlyUpdater
        nonReentrant
    {
        S.requireInitialized();
        _syncExpectedMultipliers(tokens, expectedMultipliers, true);
    }

    /// @notice Atomically verifies backend `expectedMultipliers` against each issuer's live onchain
    ///         multiplier, updates `S.MULTIPLIER`, publishes fresh post-rebase prices/sides, and
    ///         jumps `CONTROL.sequence` by +16 when any multiplier changed so stale pre-rebase
    ///         in-flight `pushPrices` transactions cannot overwrite the new prices.
    /// @dev If ANY token's expected multiplier differs from onchain, the entire tx reverts so
    ///      neither multipliers nor sides are updated.
    function syncMultipliersAndPushPrices(
        address[] calldata tokens,
        uint256[] calldata expectedMultipliers,
        bytes calldata packedPrices
    ) external onlyUpdater nonReentrant {
        S.requireInitialized();
        bool anyChanged = _syncExpectedMultipliers(tokens, expectedMultipliers, false);
        Publication.pushPricesWithEpochJump(packedPrices, anyChanged);
    }

    function _syncExpectedMultipliers(address[] calldata tokens, uint256[] calldata expectedMultipliers, bool standalone)
        private
        returns (bool anyChanged)
    {
        require(tokens.length == expectedMultipliers.length, "xstock: length mismatch");
        for (uint256 j; j < tokens.length; ++j) {
            (P.TokenInfo memory info, bool known) = P.resolve(tokens[j]);
            require(known, "maker: unknown token");
            (bool changed, uint256 oldM, uint256 newM) =
                I.syncExpectedMultiplierByIndex(info.index, tokens[j], expectedMultipliers[j], standalone);
            if (changed) {
                anyChanged = true;
                if (standalone) {
                    _rescaleStoredPrice(info.index, oldM, newM);
                }
            }
        }
    }

    function _rescaleStoredPrice(uint8 index, uint256 oldM, uint256 newM) private {
        if (oldM == 0 || newM == 0) return;
        uint256 oldPriceWad = P.price(index, false);
        if (oldPriceWad == 0) return;
        uint256 rescaledWad = Math.mulDiv(oldPriceWad, oldM, newM);
        (uint64 encoded, bool ok) = P.tryEncodePrice(rescaledWad);
        S.setField(S.PRICE, index, 64, 4, ok ? encoded : 0);
    }

    function storedMultiplier(address token) external view returns (uint256) {
        (P.TokenInfo memory info, bool known) = P.resolve(token);
        if (!known) return 0;
        return I.storedMultiplierByIndex(info.index);
    }

    function isRebasingToken(address token) external view returns (bool) {
        (P.TokenInfo memory info, bool known) = P.resolve(token);
        return known && info.isRebasing;
    }

    // -------------------------------------------------------------------------
    // Registry Management (IPropAMMRegistry)
    // -------------------------------------------------------------------------

    function getPoolData(uint8 startTokenIndex, uint8 stopTokenIndex) external view override returns (PoolData memory) {
        return P.poolData(startTokenIndex, stopTokenIndex);
    }

    function maxIndex() external view override returns (uint8) {
        uint8 count = P.tokenCount();
        require(count > 0, "maker: no tokens");
        return count - 1;
    }

    function getTokenIndex(address token) external view override returns (uint8 index, bool exists) {
        (P.TokenInfo memory info, bool ok) = P.resolve(token);
        return (info.index, ok);
    }

    function addNewToken(NewToken calldata token) external override onlyAdmin nonReentrant returns (uint8) {
        return P.add(token, false);
    }

    function addNewTokenWithRebasing(NewToken calldata token, bool isRebasing)
        external
        override
        onlyAdmin
        nonReentrant
        returns (uint8)
    {
        return P.add(token, isRebasing);
    }

    function retireToken(address token) external override onlyAdmin nonReentrant {
        P.retire(
            token,
            _eulerLiabilityVaultList,
            eulerLiabilityVaults,
            eulerCollateralVaultOfLiability,
            eulerVaultBorrowPaused
        );
    }

    function replaceToken(address token, NewToken calldata replacement)
        external
        override
        onlyAdmin
        nonReentrant
        returns (uint8)
    {
        P.retire(
            token,
            _eulerLiabilityVaultList,
            eulerLiabilityVaults,
            eulerCollateralVaultOfLiability,
            eulerVaultBorrowPaused
        );
        return P.add(replacement, false);
    }

    function replaceTokenWithRebasing(address token, NewToken calldata replacement, bool isRebasing)
        external
        override
        onlyAdmin
        nonReentrant
        returns (uint8)
    {
        P.retire(
            token,
            _eulerLiabilityVaultList,
            eulerLiabilityVaults,
            eulerCollateralVaultOfLiability,
            eulerVaultBorrowPaused
        );
        return P.add(replacement, isRebasing);
    }

    function registryGeneration() external view returns (uint32) {
        return S.registryGeneration();
    }

    function riskSequence() external view returns (uint32) {
        return S.riskSequence();
    }

    function wrapperSequence() external view returns (uint32) {
        return S.wrapperSequence();
    }

    function tokenRiskReadyMask() external view returns (uint256) {
        return S.tokenRiskReadyMask();
    }

    function tokenWrapperReadyMask() external view returns (uint256) {
        return S.tokenWrapperReadyMask();
    }

    function makerLendingSequence() external view returns (uint32) {
        return S.lendingSequence();
    }

    // -------------------------------------------------------------------------
    // Pause, Reserve, Withdrawal & Infrastructure Configuration
    // -------------------------------------------------------------------------

    function paused() public view returns (bool) {
        return (S.read(S.CONTROL) & S.PAUSED) != 0;
    }

    function setPaused(bool value) external onlyAdmin {
        uint256 config = _configuredNativeConfig();
        _writeNativeConfig(
            (config >> 8) & NATIVE_CONFIG_AMOUNT_MASK, (config >> 128) & NATIVE_CONFIG_AMOUNT_MASK, value
        );
        uint256 control = S.read(S.CONTROL);
        S.write(S.CONTROL, value ? control | S.PAUSED : control & ~S.PAUSED);
        emit Paused(value);
    }

    function nativeBidReserveFloor() public view returns (uint256) {
        return (S.read(S.NATIVE) >> 8) & NATIVE_CONFIG_AMOUNT_MASK;
    }

    function nativeBidReserveTarget() public view returns (uint256) {
        return (S.read(S.NATIVE) >> 128) & NATIVE_CONFIG_AMOUNT_MASK;
    }

    function setNativeBidReserveFloor(uint256 amount) external onlyAdmin {
        uint256 config = _configuredNativeConfig();
        uint256 target = (config >> 128) & NATIVE_CONFIG_AMOUNT_MASK;
        require(target == 0 || amount <= target, "propamm: floor above target");
        _writeNativeConfig(amount, target, (config & 1) != 0);
        emit NativeBidReserveFloorSet(amount);
    }

    function setNativeBidReserveTarget(uint256 amount) external onlyAdmin {
        uint256 config = _configuredNativeConfig();
        uint256 floor = (config >> 8) & NATIVE_CONFIG_AMOUNT_MASK;
        require(amount == 0 || amount >= floor, "propamm: target below floor");
        _writeNativeConfig(floor, amount, (config & 1) != 0);
        emit NativeBidReserveTargetSet(amount);
    }

    function setFastLaneAuction(address newAuction) external onlyAdmin {
        S.requireInitialized();
        if (newAuction != address(0)) {
            require(newAuction.code.length > 0 && newAuction != address(this), "propamm: invalid auction");
        }
        address previous = S.fastlaneAuction();
        S.setAddress(S.FASTLANE_AUCTION, newAuction);
        emit FastLaneAuctionSet(previous, newAuction);
    }

    function fastlaneAuction() external view returns (address) {
        return S.fastlaneAuction();
    }

    function wmon() external view returns (address) {
        return S.wmon();
    }

    /// @notice Supported admin deposit path: pulls ERC-20 (or xStock) inventory and atomically updates
    ///         the Page 0 inventory ledger and emits `MakerInventoryUpdated`.
    function depositToken(address token, uint256 amount) external onlyAdmin nonReentrant {
        S.requireInitialized();
        SafeTransferLib.safeTransferFrom(ERC20(token), msg.sender, address(this), amount);
        I.reconcile(token);
        if (token == S.wmon() && S.wmon() != address(0)) _emitMakerWmonBalanceCheckpoint();
        emit OwnerDepositedToken(token, amount);
    }

    /// @notice Reconciles physical token balances (ERC-20 balanceOf / xStock sharesOf) into the Page 0
    ///         inventory ledger and emits `MakerInventoryUpdated`. Call after any direct ERC-20 transfers.
    function syncInventory(address[] calldata tokens) external onlyUpdater nonReentrant {
        S.requireInitialized();
        address wmonAddr = S.wmon();
        bool wmonSeen;
        for (uint256 j; j < tokens.length; ++j) {
            I.reconcile(tokens[j]);
            if (wmonAddr != address(0) && tokens[j] == wmonAddr) wmonSeen = true;
        }
        if (wmonSeen) _emitMakerWmonBalanceCheckpoint();
    }

    function withdrawToken(address token, uint256 amount) external onlyAdmin nonReentrant {
        SafeTransferLib.safeTransfer(ERC20(token), msg.sender, amount);
        I.reconcile(token);
        if (token == S.wmon() && S.wmon() != address(0)) _emitMakerWmonBalanceCheckpoint();
        emit OwnerWithdrewToken(token, amount);
    }

    function withdrawEth(uint256 amount) external onlyAdmin nonReentrant {
        uint256 nativeBalance = address(this).balance;
        uint256 floor = nativeBidReserveFloor();
        require(nativeBalance >= floor && amount <= nativeBalance - floor, "propamm: native floor");
        _safeTransferEth(msg.sender, amount);
        emit OwnerWithdrewEth(amount);
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    function unwrapWmon(uint256 amount) external onlyAdmin nonReentrant {
        _unwrapWmonAndSync(amount);
    }

    function wrapNative(uint256 amount) external onlyAdmin nonReentrant {
        uint256 floor = nativeBidReserveFloor();
        require(address(this).balance >= floor + amount, "propamm: native floor");
        _wrapNativeAndSync(amount);
    }

    /// @notice Atomically refills approved updater EOAs using optional `msg.value`, excess native MON
    ///         above `nativeBidReserveFloor`, and optional `unwrapWmonAmount` WMON unwrapped inside PropAMM.
    /// @dev Callable by `gasRefiller` or `admin`. Every recipient MUST be an approved updater EOA,
    ///      so a compromised `gasRefiller` key can never exfiltrate funds to an external address.
    function refillUpdaters(address[] calldata recipients, uint256[] calldata amounts, uint256 unwrapWmonAmount)
        external
        payable
        onlyGasRefiller
        nonReentrant
    {
        S.requireInitialized();
        require(recipients.length == amounts.length && recipients.length > 0, "propamm: refill args");

        uint256 totalAmount;
        for (uint256 j; j < recipients.length; ++j) {
            require(approvedUpdaters[recipients[j]], "propamm: recipient not updater");
            totalAmount += amounts[j];
        }
        require(totalAmount > 0, "propamm: zero refill");
        require(unwrapWmonAmount <= totalAmount, "propamm: excess unwrap");

        bool enforceCap = msg.sender != S.admin();
        uint256 maxBal = maxUpdaterRefillBalance;
        if (enforceCap) {
            require(maxBal != 0, "propamm: refill cap unset");
        }

        uint256 floor = nativeBidReserveFloor();
        uint256 balBefore = address(this).balance;
        uint256 needed = floor + totalAmount;
        uint256 shortfall = needed > balBefore ? needed - balBefore : 0;
        uint256 actualUnwrap = Math.min(unwrapWmonAmount, shortfall);
        if (actualUnwrap != 0) {
            _unwrapWmonAndSync(actualUnwrap);
        }

        uint256 nativeBal = address(this).balance;
        require(nativeBal >= floor && totalAmount <= nativeBal - floor, "propamm: native floor");

        for (uint256 j; j < recipients.length; ++j) {
            if (amounts[j] != 0) {
                _safeTransferEth(recipients[j], amounts[j]);
                if (enforceCap) {
                    require(recipients[j].balance <= maxBal, "propamm: refill balance cap");
                }
            }
        }
        emit UpdatersRefilled(msg.sender, recipients, amounts, actualUnwrap);
        emit NativeBalanceCheckpoint(address(this).balance);
    }

    /// @notice Unwraps WMON held by PropAMM into native MON up to `nativeBidReserveTarget` so
    ///         FastLane bid reserve stays funded. Zero funds leave PropAMM.
    function maintainNativeReserve() external onlyGasRefiller nonReentrant returns (uint256 unwrapped) {
        S.requireInitialized();
        uint256 target = nativeBidReserveTarget();
        uint256 bal = address(this).balance;
        if (target == 0 || bal >= target) return 0;
        address wmonAddr = S.wmon();
        if (wmonAddr == address(0)) return 0;
        uint256 wrapped = ERC20(wmonAddr).balanceOf(address(this));
        unwrapped = Math.min(target - bal, wrapped);
        if (unwrapped != 0) {
            _unwrapWmonAndSync(unwrapped);
            emit NativeReserveMaintained(msg.sender, unwrapped, address(this).balance);
        }
    }

    function _configuredNativeConfig() private view returns (uint256 config) {
        config = S.read(S.NATIVE);
        require((config & NATIVE_CONFIG_INITIALIZED) != 0, "propamm: not initialized");
    }

    function _writeNativeConfig(uint256 floor, uint256 target, bool isPaused) private {
        require(floor <= NATIVE_CONFIG_AMOUNT_MASK && target <= NATIVE_CONFIG_AMOUNT_MASK, "propamm: reserve overflow");
        S.writeMasked(
            S.NATIVE,
            S.ownedMask(S.NATIVE),
            NATIVE_CONFIG_INITIALIZED | (floor << 8) | (target << 128) | (isPaused ? 1 : 0)
        );
    }

    // -------------------------------------------------------------------------
    // Onchain Borrows: Neverland
    // -------------------------------------------------------------------------

    function configureNeverland(address pool, address dataProvider, address oracle, address collateralAsset)
        external
        onlyAdmin
    {
        Lending.configureNeverland(pool, dataProvider, oracle, collateralAsset);
    }

    function setNeverlandBorrowAssets(address[] calldata assets, bool[] calldata allowed) external onlyAdmin {
        Lending.setNeverlandBorrowAssets(assets, allowed);
    }

    function neverlandPool() external view returns (address) {
        return S.addressAt(S.NEVERLAND_POOL);
    }

    function neverlandDataProvider() external view returns (address) {
        return S.addressAt(S.NEVERLAND_PROVIDER);
    }

    function neverlandOracle() external view returns (address) {
        return S.addressAt(S.NEVERLAND_ORACLE);
    }

    function neverlandCollateralAsset() external view returns (address) {
        return S.addressAt(S.NEVERLAND_COLLATERAL);
    }

    function neverlandBorrowAssets(address asset) external view returns (bool) {
        return Lending.neverlandBorrowAllowed(asset);
    }

    function getNeverlandAccountData()
        external
        view
        returns (
            uint256 totalCollateralBase,
            uint256 totalDebtBase,
            uint256 availableBorrowsBase,
            uint256 currentLiquidationThreshold,
            uint256 ltv,
            uint256 healthFactor
        )
    {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        require(pool != address(0), "neverland pool not configured");
        return INeverlandPool(pool).getUserAccountData(address(this));
    }

    function getNeverlandReservePositionV2(address asset)
        external
        view
        returns (
            uint256 currentATokenBalance,
            uint256 currentVariableDebt,
            uint256 scaledATokenBalance,
            uint256 scaledVariableDebt,
            bool usageAsCollateralEnabled
        )
    {
        return Lending.neverlandReservePosition(asset);
    }

    function getNeverlandAssetPrice(address asset) external view returns (uint256) {
        address oracle = S.addressAt(S.NEVERLAND_ORACLE);
        require(oracle != address(0), "neverland oracle not configured");
        return INeverlandOracle(oracle).getAssetPrice(asset);
    }

    function neverlandSupplyCollateral(uint256 amount, bool useAsCollateral) external onlyLendingManager nonReentrant {
        Lending.supplyNeverlandCollateral(amount, useAsCollateral);
    }

    function neverlandSetCollateralUsage(bool useAsCollateral) external onlyLendingManager nonReentrant {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        address collateralAsset = S.addressAt(S.NEVERLAND_COLLATERAL);
        require(pool != address(0) && collateralAsset != address(0), "neverland not configured");
        INeverlandPool(pool).setUserUseReserveAsCollateral(collateralAsset, useAsCollateral);
        emit NeverlandCollateralUsageSet(collateralAsset, useAsCollateral);
    }

    function neverlandBorrowMany(address[] calldata assets, uint256[] calldata amounts)
        external
        onlyLendingManager
        nonReentrant
    {
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        require(assets.length == amounts.length, "neverland length mismatch");
        for (uint256 j; j < assets.length; ++j) {
            if (amounts[j] != 0) Lending.borrowNeverlandAsset(assets[j], amounts[j]);
        }
    }

    function neverlandRepayMany(address[] calldata assets, uint256[] calldata amounts)
        external
        onlyLendingManager
        nonReentrant
    {
        require(assets.length == amounts.length, "neverland length mismatch");
        bool requested;
        uint256 totalRepaid;
        for (uint256 j; j < assets.length; ++j) {
            if (amounts[j] != 0) {
                requested = true;
                totalRepaid += Lending.repayNeverlandAsset(assets[j], amounts[j]);
            }
        }
        if (requested) require(totalRepaid > 0, "lending: empty wallet");
    }

    function neverlandWithdrawCollateral(uint256 amount)
        external
        onlyLendingManager
        nonReentrant
        returns (uint256 withdrawn)
    {
        return Lending.withdrawNeverlandCollateral(amount);
    }

    // -------------------------------------------------------------------------
    // Onchain Borrows: Euler EVK (dynamic vault registry)
    // -------------------------------------------------------------------------

    function configureEuler(address evc) external onlyAdmin {
        Lending.configureEuler(evc);
    }

    function eulerEVC() external view returns (address) {
        return S.addressAt(S.EULER_EVC);
    }

    function setEulerVault(address liabilityVault, address collateralVault, bool allowed)
        external
        onlyAdmin
        nonReentrant
    {
        Lending.setEulerVault(
            liabilityVault,
            collateralVault,
            allowed,
            eulerLiabilityVaults,
            eulerCollateralVaultOfLiability,
            eulerVaultBorrowPaused,
            _eulerLiabilityVaultListed,
            _eulerLiabilityVaultList
        );
    }

    function setEulerVaultBorrowPaused(address liabilityVault, bool isPaused) external onlyAdmin {
        Lending.setEulerVaultBorrowPaused(liabilityVault, isPaused, eulerLiabilityVaults, eulerVaultBorrowPaused);
    }

    function getEulerVaults() external view returns (address[] memory active) {
        uint256 len = _eulerLiabilityVaultList.length;
        uint256 count;
        for (uint256 j; j < len; ++j) {
            if (eulerLiabilityVaults[_eulerLiabilityVaultList[j]]) ++count;
        }
        active = new address[](count);
        uint256 cursor;
        for (uint256 j; j < len; ++j) {
            address v = _eulerLiabilityVaultList[j];
            if (eulerLiabilityVaults[v]) active[cursor++] = v;
        }
    }

    /// @notice Lightweight Euler debt & collateral balance view for risk publication.
    ///         Never invokes `accountLiquidity` / Euler oracles, so unregistered controllers,
    ///         multi-vault setups, or oracle hiccups never block `pushRiskParams`.
    function getEulerVaultBalances(address liabilityVault)
        external
        view
        returns (
            address collateralVault,
            address collateralAsset,
            address debtAsset,
            uint256 collateralAssets,
            uint256 debtAssets
        )
    {
        require(eulerLiabilityVaults[liabilityVault], "euler liability vault not allowed");
        collateralVault = eulerCollateralVaultOfLiability[liabilityVault];
        require(collateralVault != address(0), "euler collateral vault not configured");
        (collateralAsset, debtAsset, collateralAssets, debtAssets) =
            Lending.eulerBalances(liabilityVault, collateralVault);
    }

    function getEulerVaultPositionV2(address liabilityVault)
        external
        view
        returns (
            address collateralVault,
            address collateralAsset,
            address debtAsset,
            address unitOfAccount,
            uint256 collateralAssets,
            uint256 debtAssets,
            uint256 collateralValue,
            uint256 liabilityValue,
            uint256 collateralShares,
            uint256 debtExact,
            uint256 debtInterestAccumulator
        )
    {
        require(eulerLiabilityVaults[liabilityVault], "euler liability vault not allowed");
        collateralVault = eulerCollateralVaultOfLiability[liabilityVault];
        require(collateralVault != address(0), "euler collateral vault not configured");
        Lending.EulerPosition memory p = Lending.eulerPosition(liabilityVault, collateralVault);
        return (
            p.collateralVault,
            p.collateralAsset,
            p.debtAsset,
            p.unitOfAccount,
            p.collateralAssets,
            p.debtAssets,
            p.collateralValue,
            p.liabilityValue,
            p.collateralShares,
            p.debtExact,
            p.debtInterestAccumulator
        );
    }

    function eulerEnableCollateralAndController(address liabilityVault) external onlyLendingManager nonReentrant {
        Lending.ensureEulerAccess(liabilityVault, eulerLiabilityVaults, eulerCollateralVaultOfLiability);
    }

    function eulerDepositCollateral(address liabilityVault, uint256 amount, bool enableAccount)
        external
        onlyLendingManager
        nonReentrant
        returns (uint256 shares)
    {
        return Lending.depositEulerCollateral(
            liabilityVault, amount, enableAccount, eulerLiabilityVaults, eulerCollateralVaultOfLiability
        );
    }

    function eulerBorrow(address liabilityVault, uint256 amount)
        external
        onlyLendingManager
        nonReentrant
        returns (uint256 debtShares)
    {
        require(!paused(), "propamm: paused");
        require(!S.isShadowMode(), "propamm: shadow mode");
        return Lending.borrowEuler(
            liabilityVault, amount, eulerLiabilityVaults, eulerCollateralVaultOfLiability, eulerVaultBorrowPaused
        );
    }

    function eulerRepay(address liabilityVault, uint256 amount)
        external
        onlyLendingManager
        nonReentrant
        returns (uint256 repaid)
    {
        return Lending.repayEuler(liabilityVault, amount, eulerLiabilityVaults, eulerCollateralVaultOfLiability);
    }

    function eulerWithdrawCollateral(address liabilityVault, uint256 amount)
        external
        onlyLendingManager
        nonReentrant
        returns (uint256 withdrawn)
    {
        return Lending.withdrawEulerCollateral(
            liabilityVault, amount, eulerLiabilityVaults, eulerCollateralVaultOfLiability
        );
    }
}
