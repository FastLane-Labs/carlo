// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {SafeTransferLib, ERC20} from "solmate/utils/SafeTransferLib.sol";
import {PropAMMStorage as S} from "./PropAMMStorage.sol";
import {PropAMMInventory as Inventory} from "./PropAMMInventory.sol";
import {PropAMMPoolData as P} from "./PropAMMPoolData.sol";
import {INeverlandPool, INeverlandPoolDataProvider, INeverlandScaledBalanceToken} from "../interfaces/INeverland.sol";
import {IEVault, IEthereumVaultConnector} from "../interfaces/IEuler.sol";

/// @notice Onchain borrow/repay integration for Neverland and Euler (dynamic vaults).
///         Mutates inventory and category external offsets atomically and advances `lendingSequence`.
library PropAMMLending {
    uint256 internal constant NEVERLAND_VARIABLE_RATE_MODE = 2;

    event MakerLendingExposureUpdated(uint8 indexed venue, uint8 indexed category, uint32 sequence, int64 offset);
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

    struct EulerPosition {
        address collateralVault;
        address collateralAsset;
        address debtAsset;
        address unitOfAccount;
        uint256 collateralAssets;
        uint256 debtAssets;
        uint256 collateralValue;
        uint256 liabilityValue;
        uint256 collateralShares;
        uint256 debtExact;
        uint256 debtInterestAccumulator;
    }

    function configureNeverland(address pool, address provider, address oracle, address collateral) internal {
        S.requireInitialized();
        _requireContract(pool, "invalid neverland pool");
        _requireContract(provider, "invalid neverland data provider");
        _requireContract(oracle, "invalid neverland oracle");
        _requireContract(collateral, "invalid collateral asset");
        S.setAddress(S.NEVERLAND_POOL, pool);
        S.setAddress(S.NEVERLAND_PROVIDER, provider);
        S.setAddress(S.NEVERLAND_ORACLE, oracle);
        S.setAddress(S.NEVERLAND_COLLATERAL, collateral);
        emit NeverlandConfigured(pool, provider, oracle, collateral);
    }

    function setNeverlandBorrowAssets(address[] calldata assets, bool[] calldata allowed) internal {
        S.requireInitialized();
        require(assets.length == allowed.length, "neverland length mismatch");
        bool changed;
        for (uint256 i; i < assets.length; ++i) {
            address asset = assets[i];
            _requireContract(asset, "invalid borrow asset");
            (P.TokenInfo memory info, bool known) = P.resolve(asset);
            require(known, "neverland: register borrow asset");
            uint256 word = S.read(S.NEVERLAND_POOL);
            uint256 bit = uint256(1) << (S.BORROW_MASK_SHIFT + info.index);
            uint256 next = allowed[i] ? word | bit : word & ~bit;
            if (next != word) {
                S.write(S.NEVERLAND_POOL, next);
                changed = true;
            }
            emit NeverlandBorrowAssetSet(asset, allowed[i]);
        }
        if (changed) S.advanceLendingSequence();
    }

    function neverlandBorrowAllowed(address asset) internal view returns (bool) {
        (P.TokenInfo memory info, bool known) = P.resolve(asset);
        if (!known) return false;
        return (S.read(S.NEVERLAND_POOL) & (uint256(1) << (S.BORROW_MASK_SHIFT + info.index))) != 0;
    }

    function supplyNeverlandCollateral(uint256 amount, bool useAsCollateral) internal {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        require(pool != address(0), "neverland pool not configured");
        address asset = S.addressAt(S.NEVERLAND_COLLATERAL);
        require(asset != address(0), "neverland collateral not configured");
        Inventory.reconcile(asset);
        _resetAndApprove(asset, pool, amount);
        INeverlandPool(pool).supply(asset, amount, address(this), 0);
        _clearApproval(asset, pool);
        Inventory.reconcile(asset);
        emit NeverlandCollateralSupplied(asset, amount, useAsCollateral);
        if (useAsCollateral) {
            INeverlandPool(pool).setUserUseReserveAsCollateral(asset, true);
            emit NeverlandCollateralUsageSet(asset, true);
        }
        (,, uint256 scaledATokenBalance, uint256 scaledVariableDebt,) = neverlandReservePosition(asset);
        emit NeverlandReserveInvariantCheckpoint(asset, scaledATokenBalance, scaledVariableDebt);
        _updateCollateralExposure(asset, amount, true, 0);
    }

    function borrowNeverlandAsset(address asset, uint256 amount) internal {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        require(pool != address(0), "neverland pool not configured");
        require(neverlandBorrowAllowed(asset), "neverland borrow asset not allowed");
        Inventory.reconcile(asset);
        INeverlandPool(pool).borrow(asset, amount, NEVERLAND_VARIABLE_RATE_MODE, 0, address(this));
        Inventory.reconcile(asset);
        emit NeverlandBorrowed(asset, amount);
        (,, uint256 scaledATokenBalance, uint256 scaledVariableDebt,) = neverlandReservePosition(asset);
        emit NeverlandReserveInvariantCheckpoint(asset, scaledATokenBalance, scaledVariableDebt);
        updateExposure(asset, amount, true, 0);
    }

    function repayNeverlandAsset(address asset, uint256 amount) internal returns (uint256 repaid) {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        require(pool != address(0), "neverland pool not configured");
        (, bool known) = P.resolve(asset);
        require(known, "maker: unregistered debt asset");
        Inventory.reconcile(asset);
        uint256 avail = ERC20(asset).balanceOf(address(this));
        if (avail == 0) return 0;
        if (amount == type(uint256).max) {
            (, uint256 owed,,,) = neverlandReservePosition(asset);
            if (avail < owed) amount = avail;
        } else if (amount > avail) {
            amount = avail;
        }
        _resetAndApprove(asset, pool, amount);
        repaid = INeverlandPool(pool).repay(asset, amount, NEVERLAND_VARIABLE_RATE_MODE, address(this));
        _clearApproval(asset, pool);
        Inventory.reconcile(asset);
        emit NeverlandRepaid(asset, repaid);
        (,, uint256 scaledATokenBalance, uint256 scaledVariableDebt,) = neverlandReservePosition(asset);
        emit NeverlandReserveInvariantCheckpoint(asset, scaledATokenBalance, scaledVariableDebt);
        updateExposure(asset, repaid, false, 0);
    }

    function withdrawNeverlandCollateral(uint256 amount) internal returns (uint256 withdrawn) {
        address pool = S.addressAt(S.NEVERLAND_POOL);
        require(pool != address(0), "neverland pool not configured");
        address collateralAsset = S.addressAt(S.NEVERLAND_COLLATERAL);
        require(collateralAsset != address(0), "neverland collateral not configured");
        Inventory.reconcile(collateralAsset);
        withdrawn = INeverlandPool(pool).withdraw(collateralAsset, amount, address(this));
        Inventory.reconcile(collateralAsset);
        emit NeverlandCollateralWithdrawn(collateralAsset, withdrawn);
        (,, uint256 scaledATokenBalance, uint256 scaledVariableDebt,) = neverlandReservePosition(collateralAsset);
        emit NeverlandReserveInvariantCheckpoint(collateralAsset, scaledATokenBalance, scaledVariableDebt);
        _updateCollateralExposure(collateralAsset, withdrawn, false, 0);
    }

    function neverlandReservePosition(address asset)
        internal
        view
        returns (
            uint256 currentATokenBalance,
            uint256 currentVariableDebt,
            uint256 scaledATokenBalance,
            uint256 scaledVariableDebt,
            bool usageAsCollateralEnabled
        )
    {
        address provider = S.addressAt(S.NEVERLAND_PROVIDER);
        require(provider != address(0), "neverland data provider not configured");
        (currentATokenBalance,, currentVariableDebt,, scaledVariableDebt,,,, usageAsCollateralEnabled) =
            INeverlandPoolDataProvider(provider).getUserReserveData(asset, address(this));
        (address aToken,,) = INeverlandPoolDataProvider(provider).getReserveTokensAddresses(asset);
        require(aToken != address(0), "neverland aToken unavailable");
        scaledATokenBalance = INeverlandScaledBalanceToken(aToken).scaledBalanceOf(address(this));
    }

    // -------------------------------------------------------------------------
    // Dynamic storage-backed Euler EVK integration
    // -------------------------------------------------------------------------

    function configureEuler(address evc) internal {
        S.requireInitialized();
        _requireContract(evc, "invalid euler evc");
        S.setAddress(S.EULER_EVC, evc);
        emit EulerConfigured(evc);
    }

    function setEulerVault(
        address liability,
        address collateral,
        bool allowed,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf,
        mapping(address => bool) storage vaultBorrowPaused,
        mapping(address => bool) storage vaultListed,
        address[] storage vaultList
    ) internal {
        S.requireInitialized();
        _requireContract(liability, "invalid euler liability");
        address prevCollateral = collateralOf[liability];
        if (!allowed) {
            // Require zero live debt and zero collateral shares before removing a vault from tracking.
            // To freeze new borrows while unwinding, use `setEulerVaultBorrowPaused(liability, true)`.
            require(IEVault(liability).debtOfExact(address(this)) == 0, "lending: euler debt nonzero");
            if (prevCollateral != address(0)) {
                require(IEVault(prevCollateral).balanceOf(address(this)) == 0, "lending: euler collateral nonzero");
            }
            vaultBorrowPaused[liability] = false;
            collateralOf[liability] = address(0);
        } else {
            _requireContract(collateral, "invalid euler collateral");
            if (prevCollateral != address(0) && prevCollateral != collateral) {
                require(
                    IEVault(liability).debtOfExact(address(this)) == 0
                        && IEVault(prevCollateral).balanceOf(address(this)) == 0,
                    "lending: euler remap active position"
                );
            }
            collateralOf[liability] = collateral;
            if (!vaultListed[liability]) {
                vaultListed[liability] = true;
                vaultList.push(liability);
            }
        }
        vaultAllowed[liability] = allowed;
        S.advanceLendingSequence();
        emit EulerVaultConfigured(liability, collateral, allowed);
    }

    function setEulerVaultBorrowPaused(
        address liability,
        bool paused,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => bool) storage vaultBorrowPaused
    ) internal {
        S.requireInitialized();
        require(vaultAllowed[liability], "euler liability vault not allowed");
        vaultBorrowPaused[liability] = paused;
        emit EulerVaultBorrowPausedSet(liability, paused);
    }

    function ensureEulerAccess(
        address liabilityVault,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf
    ) internal returns (address collateralVault) {
        address evcAddress = S.addressAt(S.EULER_EVC);
        require(evcAddress != address(0), "euler evc not configured");
        require(vaultAllowed[liabilityVault], "euler liability vault not allowed");
        collateralVault = collateralOf[liabilityVault];
        require(collateralVault != address(0), "euler collateral vault not configured");
        IEthereumVaultConnector evc = IEthereumVaultConnector(evcAddress);
        if (!_containsAddress(evc.getCollaterals(address(this)), collateralVault)) {
            evc.enableCollateral(address(this), collateralVault);
        }
        if (!_containsAddress(evc.getControllers(address(this)), liabilityVault)) {
            evc.enableController(address(this), liabilityVault);
        }
        emit EulerAccountAccessEnabled(liabilityVault, collateralVault);
    }

    function depositEulerCollateral(
        address liabilityVault,
        uint256 amount,
        bool enableAccount,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf
    ) internal returns (uint256 shares) {
        require(vaultAllowed[liabilityVault], "euler liability vault not allowed");
        address collateralVault = collateralOf[liabilityVault];
        require(collateralVault != address(0), "euler collateral vault not configured");
        address collateralAsset = IEVault(collateralVault).asset();
        if (amount == type(uint256).max) amount = ERC20(collateralAsset).balanceOf(address(this));
        Inventory.reconcile(collateralAsset);
        _resetAndApprove(collateralAsset, collateralVault, amount);
        shares = IEVault(collateralVault).deposit(amount, address(this));
        _clearApproval(collateralAsset, collateralVault);
        Inventory.reconcile(collateralAsset);
        if (enableAccount) ensureEulerAccess(liabilityVault, vaultAllowed, collateralOf);
        emit EulerCollateralSupplied(liabilityVault, collateralVault, amount);
        emit EulerCollateralSharesCheckpoint(
            liabilityVault, collateralVault, IEVault(collateralVault).balanceOf(address(this))
        );
        _updateCollateralExposure(collateralAsset, amount, true, 1);
    }

    function borrowEuler(
        address liabilityVault,
        uint256 amount,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf,
        mapping(address => bool) storage vaultBorrowPaused
    ) internal returns (uint256 debtShares) {
        require(!vaultBorrowPaused[liabilityVault], "euler vault borrow paused");
        ensureEulerAccess(liabilityVault, vaultAllowed, collateralOf);
        address debtAsset = IEVault(liabilityVault).asset();
        Inventory.reconcile(debtAsset);
        debtShares = IEVault(liabilityVault).borrow(amount, address(this));
        Inventory.reconcile(debtAsset);
        emit EulerBorrowed(liabilityVault, debtAsset, amount);
        emit EulerDebtInvariantCheckpoint(
            liabilityVault, IEVault(liabilityVault).debtOfExact(address(this)), IEVault(liabilityVault).interestAccumulator()
        );
        updateExposure(debtAsset, amount, true, 1);
    }

    function repayEuler(
        address liabilityVault,
        uint256 amount,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf
    ) internal returns (uint256 repaid) {
        require(vaultAllowed[liabilityVault] && collateralOf[liabilityVault] != address(0), "euler vault not allowed");
        address debtAsset = IEVault(liabilityVault).asset();
        Inventory.reconcile(debtAsset);
        uint256 avail = ERC20(debtAsset).balanceOf(address(this));
        require(avail > 0, "lending: empty wallet");
        if (amount == type(uint256).max) {
            uint256 owed = IEVault(liabilityVault).debtOf(address(this));
            if (avail < owed) amount = avail;
        } else if (amount > avail) {
            amount = avail;
        }
        _resetAndApprove(debtAsset, liabilityVault, amount);
        repaid = IEVault(liabilityVault).repay(amount, address(this));
        _clearApproval(debtAsset, liabilityVault);
        Inventory.reconcile(debtAsset);
        emit EulerRepaid(liabilityVault, debtAsset, repaid);
        emit EulerDebtInvariantCheckpoint(
            liabilityVault, IEVault(liabilityVault).debtOfExact(address(this)), IEVault(liabilityVault).interestAccumulator()
        );
        updateExposure(debtAsset, repaid, false, 1);
    }

    function withdrawEulerCollateral(
        address liabilityVault,
        uint256 amount,
        mapping(address => bool) storage vaultAllowed,
        mapping(address => address) storage collateralOf
    ) internal returns (uint256 withdrawn) {
        require(vaultAllowed[liabilityVault], "euler liability vault not allowed");
        address collateralVault = collateralOf[liabilityVault];
        require(collateralVault != address(0), "euler collateral vault not configured");
        address collateralAsset = IEVault(collateralVault).asset();
        Inventory.reconcile(collateralAsset);
        uint256 sharesBefore = IEVault(collateralVault).balanceOf(address(this));
        uint256 balBefore = ERC20(collateralAsset).balanceOf(address(this));
        if (amount == type(uint256).max) {
            // ERC-4626 / Euler EVK full unwind uses `redeem(shares)` rather than `withdraw(type(uint256).max)`.
            if (sharesBefore != 0) {
                IEVault(collateralVault).redeem(sharesBefore, address(this), address(this));
            }
        } else {
            IEVault(collateralVault).withdraw(amount, address(this), address(this));
        }
        uint256 sharesAfter = IEVault(collateralVault).balanceOf(address(this));
        withdrawn = ERC20(collateralAsset).balanceOf(address(this)) - balBefore;
        Inventory.reconcile(collateralAsset);
        emit EulerCollateralWithdrawnV2(liabilityVault, collateralVault, withdrawn, sharesBefore - sharesAfter);
        emit EulerCollateralSharesCheckpoint(liabilityVault, collateralVault, sharesAfter);
        _updateCollateralExposure(collateralAsset, withdrawn, false, 1);
    }

    function eulerBalances(address liabilityVault, address collateralVault)
        internal
        view
        returns (address collateralAsset, address debtAsset, uint256 collateralAssets, uint256 debtAssets)
    {
        collateralAsset = IEVault(collateralVault).asset();
        debtAsset = IEVault(liabilityVault).asset();
        uint256 shares = IEVault(collateralVault).balanceOf(address(this));
        collateralAssets = IEVault(collateralVault).convertToAssets(shares);
        debtAssets = IEVault(liabilityVault).debtOf(address(this));
    }

    function eulerPosition(address liabilityVault, address collateralVault)
        internal
        view
        returns (EulerPosition memory p)
    {
        p.collateralVault = collateralVault;
        p.collateralAsset = IEVault(collateralVault).asset();
        p.debtAsset = IEVault(liabilityVault).asset();
        p.unitOfAccount = IEVault(liabilityVault).unitOfAccount();
        p.collateralShares = IEVault(collateralVault).balanceOf(address(this));
        p.collateralAssets = IEVault(collateralVault).convertToAssets(p.collateralShares);
        p.debtAssets = IEVault(liabilityVault).debtOf(address(this));
        p.debtExact = IEVault(liabilityVault).debtOfExact(address(this));
        p.debtInterestAccumulator = IEVault(liabilityVault).interestAccumulator();
        // Real Euler EVK `accountLiquidity` reverts `E_ControllerDisabled` unless `liabilityVault`
        // is currently enabled as the account's controller on the EVC (e.g. cold-start or multi-vault).
        address evc = S.addressAt(S.EULER_EVC);
        if (evc != address(0) && IEthereumVaultConnector(evc).isControllerEnabled(address(this), liabilityVault)) {
            (p.collateralValue, p.liabilityValue) = IEVault(liabilityVault).accountLiquidity(address(this), false);
        }
    }

    /// @dev Supplying collateral reduces onchain wallet balance while preserving economic ownership
    ///      (aToken / Euler shares), so `externalOffset` shifts +amount on supply and -amount on withdraw.
    function _updateCollateralExposure(address asset, uint256 amount, bool supplied, uint8 venue) private {
        if (amount == 0) return;
        (, bool known) = P.resolve(asset);
        if (!known) return;
        updateExposure(asset, amount, !supplied, venue);
    }

    function updateExposure(address asset, uint256 amount, bool borrowed, uint8 venue) internal {
        (P.TokenInfo memory token, bool known) = P.resolve(asset);
        require(known, "maker: unregistered debt asset");
        uint256 policy = P.categoryWord(token.category);
        int256 offset = int64(uint64(policy));
        if (S.read(S.CONTROL) & S.RISK_READY != 0) {
            uint256 anchorPrice = P.price(uint8(policy >> 80), false);
            uint256 tokenPrice = P.price(token.index, false);
            require(anchorPrice != 0 && tokenPrice != 0, "maker: debt valuation");
            uint256 amountUsd = Math.mulDiv(amount, tokenPrice, 10 ** token.decimals);
            uint256 micro = Math.mulDiv(amountUsd, 1e6, anchorPrice);
            require(micro <= uint256(uint64(type(int64).max)), "maker: debt range");
            offset += borrowed ? -int256(micro) : int256(micro);
            require(offset >= type(int64).min && offset <= type(int64).max, "maker: debt offset range");
            P.setExternalOffset(token.category, int64(offset));
        }
        uint32 sequence = S.advanceLendingSequence();
        emit MakerLendingExposureUpdated(venue, token.category, sequence, int64(offset));
    }

    function _resetAndApprove(address token, address spender, uint256 amount) private {
        if (ERC20(token).allowance(address(this), spender) != 0) {
            SafeTransferLib.safeApprove(ERC20(token), spender, 0);
        }
        SafeTransferLib.safeApprove(ERC20(token), spender, amount);
    }

    function _clearApproval(address token, address spender) private {
        if (ERC20(token).allowance(address(this), spender) != 0) {
            SafeTransferLib.safeApprove(ERC20(token), spender, 0);
        }
    }

    function _requireContract(address target, string memory message) private view {
        require(target != address(0) && target != address(this) && target.code.length > 0, message);
    }

    function _containsAddress(address[] memory haystack, address needle) private pure returns (bool) {
        for (uint256 i; i < haystack.length; ++i) {
            if (haystack[i] == needle) return true;
        }
        return false;
    }
}
