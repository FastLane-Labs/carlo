// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @notice Self-describing PropAMM registry interface (maximum 20 active tokens in one MIP-8 page).
interface IPropAMMRegistry {
    /// @dev Each uint32 field reference encodes slot:16 | bitOffset:8 | bitWidth:8.
    struct TokenMetadata {
        address token;
        uint8 decimals;
        uint8 category;
        uint32 price;
        uint32 priceTail;
        uint32 tokenBidSpread;
        uint32 tokenAskSpread;
        uint32 volumeRate;
        uint32 categorySpread;
        uint32 inventory;
        uint32 sides;
        uint32 postedBlock;
        uint32 sequence;
        uint32 pairStart;
        uint32 inventoryCap;
    }

    struct CategoryMetadata {
        uint8 anchorTokenIndex;
        uint32 price;
        uint32 priceTail;
        uint32 inventory;
        uint32 spread;
        uint32 postedBlock;
        uint32 inventoryCap;
    }

    struct StorageWord {
        uint16 slot;
        uint256 value;
    }

    struct PoolData {
        uint16 schemaVersion;
        uint256 blockNumber;
        uint256 baseFeePerGas;
        bytes32 parentBlockHash;
        uint8 tokenCount;
        uint8 categoryCount;
        uint8 startTokenIndex;
        TokenMetadata[] tokens;
        uint256[] balances;
        CategoryMetadata[] categories;
        StorageWord[] words;
        uint256 nativeBalance;
        uint256[] portfolioBalances;
    }

    struct NewToken {
        address token;
        uint8 decimals;
        uint8 category;
        uint64 price;
        uint16 tokenBidSpread;
        uint16 tokenAskSpread;
        uint16 volumeRate;
        uint16 categorySpread;
        int64 inventory;
        int16[] covariance;
        uint16[] pairSpreads;
    }

    event MakerTokenAdded(
        uint8 indexed tokenIndex,
        address indexed token,
        TokenMetadata metadata,
        CategoryMetadata categoryMetadata,
        uint256 balance
    );

    /// @notice Companion lossless listing delta containing every initialized Page 0 value for strict event-only indexers.
    ///         `tokenWord` is the exact packed `SLOT_TOKEN + tokenIndex` word (including `tokenBidSpread`,
    ///         `tokenAskSpread`, `volumeRate`, `decimals`, `category`, and `isRebasing`).
    event MakerTokenAddedDetails(
        uint8 indexed tokenIndex,
        address indexed token,
        bool isRebasing,
        uint256 tokenWord,
        uint64 initialPrice,
        uint16[] pairSpreads,
        int16[] covariance,
        int64 categoryInventory,
        uint16 categorySpread,
        uint128 initialUnits,
        uint128 initialMultiplier,
        uint256 control,
        uint256 metadata
    );

    event MakerTokenRetired(uint8 indexed retiredIndex, address indexed token, uint8 movedFrom, uint32 generation);

    /// @notice Companion post-compaction snapshot delta for strict event-only indexers.
    ///         Surviving tokens deterministically preserve their compacted `price`, `inventory`, and
    ///         `multiplier` fields (`slot[retiredIndex] = slot[movedFrom]`, `slot[movedFrom] = 0`).
    event MakerTokenRetiredDetails(
        uint8 indexed retiredIndex,
        address indexed token,
        uint8 newTokenCount,
        uint8 newCategoryCount,
        uint32 generation,
        uint256 control,
        uint256 metadata,
        uint256 takerAndFlags,
        uint256 pairMask0,
        uint256 pairMask1
    );

    /// @notice Return [startTokenIndex, stopTokenIndex), pinned to this block.
    /// @dev stopTokenIndex == 20 (or >= tokenCount when equal to MAX_TOKENS) returns all active tokens.
    function getPoolData(uint8 startTokenIndex, uint8 stopTokenIndex) external view returns (PoolData memory);

    function maxIndex() external view returns (uint8);
    function addNewToken(NewToken calldata token) external returns (uint8 tokenIndex);
    function addNewTokenWithRebasing(NewToken calldata token, bool isRebasing) external returns (uint8 tokenIndex);
    function retireToken(address token) external;
    function replaceToken(address token, NewToken calldata replacement) external returns (uint8);
    function replaceTokenWithRebasing(address token, NewToken calldata replacement, bool isRebasing)
        external
        returns (uint8);
    function getTokenIndex(address token) external view returns (uint8 tokenIndex, bool exists);
}
