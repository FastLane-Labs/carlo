// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {ERC20} from "solmate/tokens/ERC20.sol";
import {Math} from "@openzeppelin/contracts/utils/math/Math.sol";
import {IFeeFundHolder} from "../src/interfaces/IFeeFundHolder.sol";
import {IPropAMMTakerHost} from "../src/interfaces/IPropAMMTaker.sol";

contract MockERC20 is ERC20 {
    constructor(string memory n, string memory s, uint8 d) ERC20(n, s, d) {}

    function mint(address to, uint256 amount) external {
        _mint(to, amount);
    }

    function burn(address from, uint256 amount) external {
        _burn(from, amount);
    }
}

contract MockWMON is ERC20 {
    constructor() ERC20("Wrapped MON", "WMON", 18) {}

    function deposit() external payable {
        _mint(msg.sender, msg.value);
    }

    function withdraw(uint256 wad) external {
        _burn(msg.sender, wad);
        // Enforce WMON/WETH9's real 2,300-gas transfer stipend so tests catch any
        // accidental storage read/write regression in PropAMM.receive().
        payable(msg.sender).transfer(wad);
    }

    receive() external payable {
        _mint(msg.sender, msg.value);
    }
}

/// @notice Rebasing xStock token mock matching issuer share/multiplier mechanics.
contract MockXStock {
    string public name;
    string public symbol;
    uint8 public immutable decimals = 18;
    uint256 public multiplier = 1e18;
    int256 public shareBias;
    mapping(address => uint256) public sharesOf;
    mapping(address => mapping(address => uint256)) public allowance;

    constructor(string memory n, string memory s, uint256 initialMultiplier) {
        name = n;
        symbol = s;
        multiplier = initialMultiplier;
    }

    function setMultiplier(uint256 m) external {
        multiplier = m;
    }

    function setShareBias(int256 bias) external {
        shareBias = bias;
    }

    function getCurrentMultiplier() external view returns (uint256, uint256, uint256) {
        return (multiplier, 0, block.timestamp);
    }

    function balanceOf(address user) public view returns (uint256) {
        return Math.mulDiv(sharesOf[user], multiplier, 1e18);
    }

    function mintShares(address to, uint256 shares) external {
        sharesOf[to] += shares;
    }

    function approve(address spender, uint256 amount) external returns (bool) {
        allowance[msg.sender][spender] = amount;
        return true;
    }

    function transfer(address to, uint256 amount) external returns (bool) {
        return _move(msg.sender, to, amount);
    }

    function transferShares(address to, uint256 shares) external returns (bool) {
        sharesOf[msg.sender] -= shares;
        sharesOf[to] += shares;
        return true;
    }

    function transferFrom(address from, address to, uint256 amount) external returns (bool) {
        uint256 allowed = allowance[from][msg.sender];
        if (allowed != type(uint256).max) allowance[from][msg.sender] = allowed - amount;
        return _move(from, to, amount);
    }

    function _move(address from, address to, uint256 amount) private returns (bool) {
        uint256 shares = Math.mulDiv(amount, 1e18, multiplier);
        if (shareBias > 0) {
            shares += uint256(shareBias);
        } else if (shareBias < 0) {
            uint256 sub = uint256(-shareBias);
            shares = shares > sub ? shares - sub : 0;
        }
        sharesOf[from] -= shares;
        sharesOf[to] += shares;
        return true;
    }
}

contract MockFeeFundHolder is IFeeFundHolder {
    mapping(address => uint256) public confirmedAmount;
    mapping(address => uint256) public confirmedUsd;
    mapping(address => bool) public tokenSet;

    function checkSetFeeToken(address token) external override {
        if (!tokenSet[token]) {
            tokenSet[token] = true;
            // Pre-initialize non-zero sentinels like production FeeFundHolder so
            // confirmFee runs within its bounded 25,000-gas budget.
            confirmedAmount[token] = 1;
            confirmedUsd[token] = 1;
        }
    }

    function confirmFee(address token, uint256 amount, uint256 usdValueWad) external override {
        confirmedAmount[token] += amount;
        confirmedUsd[token] += usdValueWad;
    }
}

contract MockFastLaneAuction {
    /// @notice Emitted when the relayed `fastLaneCall` sub-frame reverts or returns `false`
    /// (matching FastLane `AuctionHandler.bidWrapper`'s revert-on-false behavior, which discards
    /// any logs emitted inside the callback such as `FastLaneCallFailed`).
    event RelayBidFailed(address indexed searcher, bytes reason);

    error SubframeFailed(bytes reason);
    error RelayUnapprovedReentrancy();
    error RelayTargetBlockNumberExceeded();
    error RelayBidAmountIsZero();

    bytes32 private constant UNLOCKED = bytes32(uint256(1));
    bytes32 private lock = UNLOCKED;

    modifier nonReentrant() {
        if (lock != UNLOCKED) revert RelayUnapprovedReentrancy();
        lock = bytes32(uint256(uint160(msg.sender)));
        _;
        lock = UNLOCKED;
    }

    receive() external payable {}

    /// @dev Initializer for proxy-wrapped test deployments so the proxy's `lock` slot starts UNLOCKED.
    function initLock() external {
        lock = UNLOCKED;
    }

    /// @dev Mirrors `FastLaneAuctionHandler.flashExecutionBid(...)` signature and `nonReentrant` lock.
    function flashExecutionBid(
        uint256 bidAmount,
        bytes32[] calldata,
        uint256 targetBlockNumber,
        bool,
        bool,
        address searcherToAddress,
        bytes calldata searcherCallData
    ) external payable nonReentrant {
        if (targetBlockNumber < block.number) revert RelayTargetBlockNumberExceeded();
        if (bidAmount == 0) revert RelayBidAmountIsZero();
        _executeRelay(searcherToAddress, msg.sender, bidAmount, searcherCallData);
    }

    /// @dev Executes `target.fastLaneCall` inside a reverting sub-frame when the callback returns
    /// `false` or fails to pay `bidAmount`, matching FastLane `AuctionHandler.bidWrapper`.
    function _relayInner(address target, address sender, uint256 bidAmount, bytes calldata data)
        external
        payable
        returns (bytes memory retData)
    {
        require(msg.sender == address(this), "only self");
        uint256 balBefore = address(this).balance - msg.value;
        (bool ok, bytes memory ret) = target.call{value: msg.value}(
            abi.encodeWithSignature("fastLaneCall(address,uint256,bytes)", sender, bidAmount, data)
        );
        if (!ok) {
            revert SubframeFailed(ret);
        }
        (bool success, bytes memory innerRet) = abi.decode(ret, (bool, bytes));
        if (!success) {
            revert SubframeFailed(innerRet);
        }
        if (address(this).balance < balBefore + bidAmount) {
            revert SubframeFailed(bytes("insufficient bid payment"));
        }
        return innerRet;
    }

    function relay(address target, address sender, uint256 bidAmount, bytes calldata data)
        external
        payable
        nonReentrant
        returns (bool, bytes memory)
    {
        return _executeRelay(target, sender, bidAmount, data);
    }

    function _executeRelay(address target, address sender, uint256 bidAmount, bytes calldata data)
        internal
        returns (bool, bytes memory)
    {
        try this._relayInner{value: msg.value}(target, sender, bidAmount, data) returns (bytes memory innerRet) {
            return (true, innerRet);
        } catch (bytes memory err) {
            bytes memory reason = err;
            if (err.length >= 4 && bytes4(err) == SubframeFailed.selector) {
                bytes memory payload = new bytes(err.length - 4);
                for (uint256 i = 0; i < payload.length; i++) {
                    payload[i] = err[i + 4];
                }
                reason = abi.decode(payload, (bytes));
            }
            if (msg.value > 0) {
                (bool refunded,) = payable(msg.sender).call{value: msg.value}("");
                require(refunded, "refund failed");
            }
            emit RelayBidFailed(target, reason);
            return (false, reason);
        }
    }

    /// @dev Helper that warms this contract address and then calls `target` in the same tx
    ///      WITHOUT holding the `nonReentrant` lock (verifies warming alone does not trigger detection).
    function warmAndCall(address target, bytes calldata data) external returns (bytes memory) {
        (bool ok, bytes memory ret) = target.call(data);
        if (!ok) {
            assembly {
                revert(add(ret, 32), mload(ret))
            }
        }
        return ret;
    }
}

/// @notice Minimal user-controlled taker contract used to test inventory hooks.
contract MockUserTaker {
    address public immutable owner;
    address public immutable propAMM;

    constructor(address _owner, address _propAMM) {
        owner = _owner;
        propAMM = _propAMM;
    }

    modifier onlyAuthorized() {
        require(msg.sender == owner || msg.sender == propAMM, "taker: unauthorized");
        _;
    }

    /// @notice Simulates a taker trade: pulls `tokenIn` from PropAMM, mints `tokenOut` back to PropAMM.
    function executeMockArb(address tokenIn, uint256 amountIn, address tokenOut, uint256 amountOut)
        external
        onlyAuthorized
        returns (uint256)
    {
        IPropAMMTakerHost(propAMM).takerBorrowInventory(tokenIn, amountIn, address(this));
        MockERC20(tokenIn).burn(address(this), amountIn);
        MockERC20(tokenOut).mint(propAMM, amountOut);
        return amountOut;
    }

    /// @notice Direct taker-initiated trade (caller calls taker directly, taker reconciles + updates prices).
    function executeDirectAndReconcile(
        address tokenIn,
        uint256 amountIn,
        address tokenOut,
        uint256 amountOut,
        bytes calldata packedPrices
    ) external onlyAuthorized {
        IPropAMMTakerHost(propAMM).takerBorrowInventory(tokenIn, amountIn, address(this));
        MockERC20(tokenIn).burn(address(this), amountIn);
        MockERC20(tokenOut).mint(propAMM, amountOut);
        address[] memory touched = new address[](2);
        touched[0] = tokenIn;
        touched[1] = tokenOut;
        IPropAMMTakerHost(propAMM).takerReconcileInventory(touched);
        if (packedPrices.length != 0) {
            IPropAMMTakerHost(propAMM).takerPushPrices(packedPrices);
        }
    }

    function executeRevertingArb() external view onlyAuthorized {
        revert("taker: arb unprofitable");
    }
}

contract MockNeverlandAToken {
    mapping(address => uint256) public scaledBalanceOf;

    function setScaled(address user, uint256 amount) external {
        scaledBalanceOf[user] = amount;
    }
}

contract MockNeverlandPool {
    mapping(address => mapping(address => uint256)) public collateral;
    mapping(address => mapping(address => uint256)) public debt;
    mapping(address => address) public aTokens;

    function registerAToken(address asset, address aToken) external {
        aTokens[asset] = aToken;
    }

    function supply(address asset, uint256 amount, address onBehalfOf, uint16) external {
        ERC20(asset).transferFrom(msg.sender, address(this), amount);
        collateral[onBehalfOf][asset] += amount;
        if (aTokens[asset] != address(0)) {
            MockNeverlandAToken(aTokens[asset]).setScaled(onBehalfOf, collateral[onBehalfOf][asset]);
        }
    }

    function withdraw(address asset, uint256 amount, address to) external returns (uint256) {
        collateral[msg.sender][asset] -= amount;
        if (aTokens[asset] != address(0)) {
            MockNeverlandAToken(aTokens[asset]).setScaled(msg.sender, collateral[msg.sender][asset]);
        }
        ERC20(asset).transfer(to, amount);
        return amount;
    }

    function borrow(address asset, uint256 amount, uint256, uint16, address onBehalfOf) external {
        debt[onBehalfOf][asset] += amount;
        ERC20(asset).transfer(msg.sender, amount);
    }

    function repay(address asset, uint256 amount, uint256, address onBehalfOf) external returns (uint256) {
        uint256 owed = debt[onBehalfOf][asset];
        uint256 paid = amount > owed ? owed : amount;
        ERC20(asset).transferFrom(msg.sender, address(this), paid);
        debt[onBehalfOf][asset] -= paid;
        return paid;
    }

    function setUserUseReserveAsCollateral(address, bool) external {}

    function getUserAccountData(address) external pure returns (uint256, uint256, uint256, uint256, uint256, uint256) {
        return (100_000e8, 10_000e8, 50_000e8, 8000, 7500, 5e18);
    }

    function getReserveTokensAddresses(address asset) external view returns (address, address, address) {
        return (aTokens[asset], address(0), address(0));
    }

    function getUserReserveData(address asset, address user)
        external
        view
        returns (
            uint256 col,
            uint256 stableDebt,
            uint256 varDebt,
            uint256 principalStable,
            uint256 scaledVarDebt,
            uint256 stableRate,
            uint256 liqRate,
            uint40 lastUpdate,
            bool useAsCol
        )
    {
        col = collateral[user][asset];
        stableDebt = 0;
        varDebt = debt[user][asset];
        principalStable = 0;
        scaledVarDebt = varDebt;
        stableRate = 0;
        liqRate = 0;
        lastUpdate = 0;
        useAsCol = true;
    }

    function getAssetPrice(address) external pure returns (uint256) {
        return 1e8;
    }
}

contract MockEulerEVC {
    mapping(address => address[]) internal _collaterals;
    mapping(address => address[]) internal _controllers;
    mapping(address => mapping(address => bool)) internal _controllerEnabled;

    function enableCollateral(address account, address vault) external {
        _collaterals[account].push(vault);
    }

    function enableController(address account, address vault) external {
        _controllers[account].push(vault);
        _controllerEnabled[account][vault] = true;
    }

    function isControllerEnabled(address account, address vault) external view returns (bool) {
        return _controllerEnabled[account][vault];
    }

    function getCollaterals(address account) external view returns (address[] memory) {
        return _collaterals[account];
    }

    function getControllers(address account) external view returns (address[] memory) {
        return _controllers[account];
    }
}

contract MockEulerVault {
    address public immutable asset;
    address public constant unitOfAccount = address(840);
    address public evc;
    mapping(address => uint256) public balanceOf;
    mapping(address => uint256) public debtOf;

    constructor(address _asset) {
        asset = _asset;
    }

    function setEvc(address _evc) external {
        evc = _evc;
    }

    function convertToAssets(uint256 shares) external pure returns (uint256) {
        return shares;
    }

    function deposit(uint256 amount, address receiver) external returns (uint256) {
        ERC20(asset).transferFrom(msg.sender, address(this), amount);
        balanceOf[receiver] += amount;
        return amount;
    }

    function withdraw(uint256 amount, address receiver, address owner) external returns (uint256) {
        balanceOf[owner] -= amount;
        ERC20(asset).transfer(receiver, amount);
        return amount;
    }

    function redeem(uint256 shares, address receiver, address owner) external returns (uint256) {
        balanceOf[owner] -= shares;
        ERC20(asset).transfer(receiver, shares);
        return shares;
    }

    function borrow(uint256 amount, address receiver) external returns (uint256) {
        debtOf[msg.sender] += amount;
        ERC20(asset).transfer(receiver, amount);
        return amount;
    }

    function repay(uint256 amount, address receiver) external returns (uint256) {
        uint256 owed = debtOf[receiver];
        uint256 paid = amount > owed ? owed : amount;
        ERC20(asset).transferFrom(msg.sender, address(this), paid);
        debtOf[receiver] -= paid;
        return paid;
    }

    function debtOfExact(address account) external view returns (uint256) {
        return debtOf[account];
    }

    function interestAccumulator() external pure returns (uint256) {
        return 1e27;
    }

    function accountLiquidity(address account, bool) external view returns (uint256, uint256) {
        if (evc != address(0)) {
            require(MockEulerEVC(evc).isControllerEnabled(account, address(this)), "E_ControllerDisabled");
        }
        return (balanceOf[account], debtOf[account]);
    }
}
