// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

import {PropAMMStorage as S} from "./PropAMMStorage.sol";
import {PropAMMPoolData as P} from "./PropAMMPoolData.sol";
import {PropAMMInventory as I} from "./PropAMMInventory.sol";

/// @notice Atomic wire-v9 publication lanes for prices (lane 1), risk params (lane 2),
///         and wrapper params (lane 4). Matches ThogAMM wire format and semantics.
library PropAMMRiskPublication {
    event MakerPageUpdated(uint8 indexed lane, bytes payload, uint256 control);

    uint256 internal constant PRICE_COUNT_SHIFT = 81;
    uint256 internal constant PRICE_VERSION_SHIFT = 89;
    uint256 internal constant PRICE_GENERATION_SHIFT = 97;
    uint256 internal constant PRICE_VALID_UNTIL_SHIFT = 129;
    uint256 internal constant PRICE_HEADER_BITS = 161;
    uint256 private constant MAX_SAFE_U64 = (uint256(1) << 63) - 1;

    uint256 private constant PRICE_CONTROL_MASK = (uint256(type(uint16).max) << S.SEQUENCE_SHIFT)
        | (uint256(type(uint32).max) << S.BLOCK_SHIFT)
        | (uint256(type(uint64).max) << S.SIDES_SHIFT)
        | S.ENABLED;
    uint256 private constant RISK_CONTROL_MASK = (uint256(type(uint8).max) << S.MAX_AGE_SHIFT)
        | (uint256(type(uint16).max) << S.WIDEN_SHIFT)
        | (uint256(type(uint32).max) << S.LAMBDA_SHIFT);

    function word(bytes calldata payload, uint256 index) internal pure returns (uint256 value) {
        assembly ("memory-safe") {
            value := calldataload(add(payload.offset, mul(index, 32)))
        }
    }

    function sequenceAdvances(uint16 previous, uint16 next) internal pure returns (bool) {
        if (next == 0) return false;
        if (previous == 0) return true;
        uint16 distance;
        unchecked {
            distance = next - previous;
        }
        return distance != 0 && distance < 16;
    }

    /// @dev header: sequence:16, enabled:1, sides:64, count:8, version:8, registryGeneration:32, validUntilBlock:32.
    /// Prices follow in active token order, four uint64 values per word, low first.
    function pushPrices(bytes calldata payload) internal {
        pushPricesWithEpochJump(payload, false);
    }

    /// @dev Variant used by `syncMultipliersAndPushPrices`: validates `payload` against the
    ///      current sequence and, when `jumpEpoch` is true, advances the stored `CONTROL.sequence`
    ///      by +16 (skipping 0) so already-pending pre-rebase `pushPrices` txs cannot overwrite
    ///      the freshly published post-rebase prices.
    function pushPricesWithEpochJump(bytes calldata payload, bool jumpEpoch) internal {
        uint256 control = S.read(S.CONTROL);
        require(uint8(control) == S.LAYOUT_VERSION, "propamm: not initialized");
        uint256 header = word(payload, 0);
        uint8 count = uint8(control >> S.TOKEN_COUNT_SHIFT) & 63;
        require(count > 0, "maker: no tokens");
        uint256 length = (uint256(count) + 3) / 4;
        require(payload.length == (length + 1) * 32, "maker: bad prices");
        require(
            header >> PRICE_HEADER_BITS == 0 && uint8(header >> PRICE_VERSION_SHIFT) == S.WIRE_VERSION
                && uint8(header >> PRICE_COUNT_SHIFT) == count,
            "maker: price schema"
        );
        require(uint32(header >> PRICE_GENERATION_SHIFT) == S.registryGeneration(), "maker: stale registry");
        uint32 validUntilBlock = uint32(header >> PRICE_VALID_UNTIL_SHIFT);
        require(validUntilBlock != 0 && block.number <= validUntilBlock, "maker: expired price tx");
        uint16 sequence = uint16(header);
        require(sequenceAdvances(uint16(control >> S.SEQUENCE_SHIFT), sequence), "maker: stale prices");
        uint256 sides = uint64(header >> 17);
        require(sides >> (count * 2) == 0, "maker: dirty sides");
        for (uint256 i; i < length; ++i) {
            uint256 prices = word(payload, i + 1);
            for (uint8 j; j < 4; ++j) {
                uint64 value = uint64(prices >> (j * 64));
                if (i * 4 + j < count) P.validatePrice(value);
                else require(value == 0, "maker: dirty prices");
            }
            S.writeBatch(S.PRICE + uint16(i), prices);
        }
        require(block.number <= type(uint32).max, "maker: block overflow");
        uint16 storedSeq = jumpEpoch ? I.advancePriceSequenceEpoch(sequence) : sequence;
        control = (control & ~PRICE_CONTROL_MASK) | (uint256(storedSeq) << S.SEQUENCE_SHIFT)
            | (block.number << S.BLOCK_SHIFT) | (sides << S.SIDES_SHIFT);
        if (header & (uint256(1) << 16) != 0) control |= S.ENABLED;
        S.write(S.CONTROL, control);
        emit MakerPageUpdated(1, payload, control);
    }

    function pricePayloadExpired(bytes calldata packed) internal view returns (bool) {
        uint8 count = P.tokenCount();
        if (count == 0 || packed.length != (1 + (uint256(count) + 3) / 4) * 32) return false;
        uint256 header = word(packed, 0);
        if (
            header >> PRICE_HEADER_BITS != 0 || uint8(header >> PRICE_VERSION_SHIFT) != S.WIRE_VERSION
                || uint8(header >> PRICE_COUNT_SHIFT) != count
        ) return false;
        uint32 validUntil = uint32(header >> PRICE_VALID_UNTIL_SHIFT);
        return validUntil != 0 && block.number > validUntil;
    }

    function priceUpdateShouldBeSkipped(bytes calldata packed) internal view returns (bool) {
        uint8 count = P.tokenCount();
        if (count == 0 || packed.length != (1 + (uint256(count) + 3) / 4) * 32) return false;
        uint256 header = word(packed, 0);
        if (uint32(header >> PRICE_GENERATION_SHIFT) != S.registryGeneration()) return false;
        if (
            header >> PRICE_HEADER_BITS != 0 || uint8(header >> PRICE_VERSION_SHIFT) != S.WIRE_VERSION
                || uint8(header >> PRICE_COUNT_SHIFT) != count
        ) return false;
        uint32 validUntil = uint32(header >> PRICE_VALID_UNTIL_SHIFT);
        if (validUntil != 0 && block.number > validUntil) return true;
        uint16 sequence = uint16(header);
        if (sequence == 0) return false;
        uint16 current = uint16(S.read(S.CONTROL) >> S.SEQUENCE_SHIFT);
        uint16 distance;
        unchecked {
            distance = sequence - current;
        }
        return current != 0 && (distance == 0 || distance >= 1 << 15);
    }

    /// @dev header: version:8, tokenCount:8, categoryCount:8, lambda:32,
    ///      maxAge:8, widening:16, reserved:32, lendingSequence:32, registryGeneration:32, riskSequence:32.
    ///      Followed by category policies, covariance lower triangle (15/word), token bid/ask/volume policies,
    ///      and unordered pair premiums (15/word).
    function pushRiskParams(bytes calldata payload) internal {
        S.requireInitialized();
        (uint8 tokens, uint8 categories) = P.counts();
        require(tokens > 0 && categories > 0, "maker: no tokens");
        uint256 header = word(payload, 0);
        require(
            header >> 208 == 0 && uint32(header >> 80) == 0 && uint8(header) == S.WIRE_VERSION
                && uint8(header >> 8) == tokens && uint8(header >> 16) == categories,
            "maker: risk schema"
        );
        require(uint32(header >> 144) == S.registryGeneration(), "maker: stale registry");
        require(uint32(header >> 112) == S.lendingSequence(), "maker: stale debt snapshot");
        uint32 riskSeq = uint32(header >> 176);
        require(riskSeq > S.riskSequence(), "maker: stale risk seq");
        require(uint8(header >> 56) != 0, "maker: max age");

        uint256 cursor = _writeCategories(payload, tokens, categories);
        cursor = _writeCovariance(payload, categories, cursor);
        cursor = _writeTokenPolicy(payload, tokens, cursor);
        cursor = _writePairPremiums(payload, tokens, cursor);
        require(payload.length == cursor * 32, "maker: bad risk");

        S.setRiskSequence(riskSeq);
        S.setTokenRiskReadyMask((uint256(1) << tokens) - 1);
        uint256 control = S.read(S.CONTROL);
        control = (control & ~RISK_CONTROL_MASK) | S.RISK_READY
            | (uint256(uint8(header >> 56)) << S.MAX_AGE_SHIFT)
            | (uint256(uint16(header >> 64)) << S.WIDEN_SHIFT)
            | (uint256(uint32(header >> 24)) << S.LAMBDA_SHIFT);
        S.write(S.CONTROL, control);
        emit MakerPageUpdated(2, payload, control);
    }

    function _writeCategories(bytes calldata payload, uint8 tokens, uint8 categories) private returns (uint256 cursor) {
        cursor = 1;
        uint256 length = (uint256(categories) + 2) / 3;
        for (uint256 i; i < length; ++i) {
            uint256 value = word(payload, cursor++);
            require(value >> 255 == 0, "maker: dirty categories");
            for (uint8 j; j < 3; ++j) {
                uint256 f = (value >> (j * 85)) & ((uint256(1) << 85) - 1);
                uint256 category = i * 3 + j;
                if (category >= categories) {
                    require(f == 0, "maker: dirty categories");
                } else {
                    uint8 anchor = uint8(f >> 80);
                    require(
                        anchor < tokens && (uint8(P.tokenWord(anchor) >> P.TOKEN_CATEGORY_SHIFT) & 31) == category,
                        "maker: category anchor"
                    );
                }
            }
            S.writeMaskedBatch(S.CATEGORY + uint16(i), S.ownedMask(S.CATEGORY + uint16(i)), value);
        }
    }

    function _writeCovariance(bytes calldata payload, uint8 categories, uint256 cursor) private returns (uint256) {
        uint256 start = cursor;
        uint256 fields = uint256(categories) * (categories + 1) / 2;
        uint256 length = (fields + S.COVARIANCE_PER_WORD - 1) / S.COVARIANCE_PER_WORD;
        for (uint256 i; i < length; ++i) {
            uint256 value = word(payload, cursor++);
            require(value >> 240 == 0, "maker: dirty covariance");
            if (i + 1 == length) _cleanTail(value, fields, 16, S.COVARIANCE_PER_WORD);
            S.writeBatch(S.COVARIANCE + uint16(i), value);
        }
        for (uint8 a; a < categories; ++a) {
            int256 diagonal = _submittedCovariance(payload, start, a, a);
            require(diagonal >= 0, "maker: negative variance");
            for (uint8 b; b < a; ++b) {
                require(
                    diagonal + _submittedCovariance(payload, start, b, b) - 2 * _submittedCovariance(payload, start, b, a)
                        >= 0,
                    "maker: negative pair variance"
                );
            }
        }
        return cursor;
    }

    function _submittedCovariance(bytes calldata payload, uint256 start, uint8 low, uint8 high)
        private
        pure
        returns (int256)
    {
        uint256 idx = uint256(high) * (high + 1) / 2 + low;
        return int16(
            uint16(word(payload, start + idx / S.COVARIANCE_PER_WORD) >> ((idx % S.COVARIANCE_PER_WORD) * 16))
        );
    }

    function _writeTokenPolicy(bytes calldata payload, uint8 tokens, uint256 cursor) private returns (uint256) {
        unchecked {
            uint256 length = (uint256(tokens) + 4) / 5;
            uint256 mask = (uint256(type(uint48).max) << P.TOKEN_BID_SPREAD_SHIFT);
            for (uint256 i; i < length; ++i) {
                uint256 value = word(payload, cursor + i);
                require(value >> 240 == 0, "maker: dirty token policy");
                if (i + 1 == length) _cleanTail(value, tokens, 48, 5);
            }
            for (uint8 index; index < tokens; ++index) {
                uint48 policy = uint48(word(payload, cursor + index / 5) >> ((index % 5) * 48));
                uint256 previous = S.read(S.TOKEN + index);
                uint256 next = (previous & ~mask) | (uint256(policy) << P.TOKEN_BID_SPREAD_SHIFT);
                if (next != previous) S.writeBatch(S.TOKEN + index, next);
            }
            return cursor + length;
        }
    }

    function _writeTargets(bytes calldata payload, uint8 categories, uint256 cursor) private returns (uint256) {
        uint256 length = (uint256(categories) + 3) / 4;
        for (uint256 i; i < length; ++i) {
            uint256 value = word(payload, cursor++);
            if (i + 1 == length) _cleanTail(value, categories, 64, 4);
            for (uint8 j; j < 4; ++j) {
                require(uint64(value >> (j * 64)) <= MAX_SAFE_U64, "maker: target range");
            }
            S.writeBatch(S.TARGET + uint16(i), value);
        }
        return cursor;
    }

    function _writePairPremiums(bytes calldata payload, uint8 tokens, uint256 cursor) private returns (uint256) {
        uint256 fields = uint256(tokens) * (tokens - 1) / 2;
        uint256 length = (fields + S.PAIR_SPREAD_PER_WORD - 1) / S.PAIR_SPREAD_PER_WORD;
        for (uint256 i; i < length; ++i) {
            uint256 value = word(payload, cursor++);
            require(value >> 240 == 0, "maker: dirty pair spreads");
            if (i + 1 == length) _cleanTail(value, fields, 16, S.PAIR_SPREAD_PER_WORD);
            S.writeBatch(S.PAIR_SPREAD + uint16(i), value);
        }
        return cursor;
    }

    /// @dev header: version:8, tokenCount:8, categoryCount:8, reserved:8, registryGeneration:32, wrapperSequence:32.
    ///      Followed by 76-bit token wrapper policies (3 per word) and uint64 category targets (4 per word).
    function pushWrapperParams(bytes calldata payload) internal {
        S.requireInitialized();
        (uint8 tokens, uint8 categories) = P.counts();
        require(tokens > 0 && categories > 0, "maker: no tokens");
        uint256 header = word(payload, 0);
        uint256 length = (uint256(tokens) + 2) / 3;
        require(payload.length == (length + 1 + (uint256(categories) + 3) / 4) * 32, "maker: bad wrappers");
        require(
            header >> 96 == 0 && uint8(header >> 24) == 0 && uint8(header) == S.WIRE_VERSION
                && uint8(header >> 8) == tokens && uint8(header >> 16) == categories,
            "maker: wrapper schema"
        );
        require(uint32(header >> 32) == S.registryGeneration(), "maker: stale registry");
        uint32 wrapperSeq = uint32(header >> 64);
        require(wrapperSeq > S.wrapperSequence(), "maker: stale wrapper seq");

        uint256[5] memory coefficients;
        uint256 wrapperMask = ((uint256(1) << 12) - 1) << P.WRAPPER_KIND_SHIFT;
        for (uint256 i; i < length; ++i) {
            uint256 value = word(payload, i + 1);
            require(value >> 228 == 0, "maker: dirty wrappers");
            for (uint8 j; j < 3; ++j) {
                uint256 f = (value >> (j * 76)) & ((uint256(1) << 76) - 1);
                uint256 index = i * 3 + j;
                if (index >= tokens) {
                    require(f == 0, "maker: dirty wrappers");
                    continue;
                }
                uint8 kind = uint8(f >> 64) & 3;
                uint16 refund = uint16(f >> 66);
                uint64 coeff = uint64(f);
                require(kind <= 2 && refund <= 1000 && coeff <= MAX_SAFE_U64, "maker: wrapper policy");
                if (kind == 0) require(f == 0, "maker: disabled wrapper");
                if (kind == 1) require(coeff < 1e18 && refund == 0, "maker: fixed wrapper");
                coefficients[index / 4] |= uint256(coeff) << ((index % 4) * 64);

                uint256 previous = S.read(S.TOKEN + uint16(index));
                uint256 next = (previous & ~wrapperMask) | ((uint256(kind) | (uint256(refund) << 2)) << P.WRAPPER_KIND_SHIFT);
                if (next != previous) S.writeBatch(S.TOKEN + uint16(index), next);
            }
        }
        for (uint16 i; i < (uint16(tokens) + 3) / 4; ++i) {
            S.writeBatch(S.WRAPPER + i, coefficients[i]);
        }
        _writeTargets(payload, categories, length + 1);
        _validateWrapperTargets(tokens);

        S.setWrapperSequence(wrapperSeq);
        S.setTokenWrapperReadyMask((uint256(1) << tokens) - 1);
        uint256 control = S.read(S.CONTROL) | S.WRAPPER_READY;
        S.write(S.CONTROL, control);
        emit MakerPageUpdated(4, payload, control);
    }

    function _validateWrapperTargets(uint8 tokens) private view {
        for (uint8 i; i < tokens; ++i) {
            uint256 meta = P.tokenWord(i);
            if ((meta >> P.WRAPPER_KIND_SHIFT) & 3 == 2) {
                uint8 category = uint8(meta >> P.TOKEN_CATEGORY_SHIFT) & 31;
                require(S.field(S.TARGET, category, 64, 4) != 0, "maker: wrapper target");
            }
        }
    }

    function _cleanTail(uint256 value, uint256 fields, uint8 width, uint8 perWord) private pure {
        uint256 remainder = fields % perWord;
        if (remainder != 0) require(value >> (remainder * width) == 0, "maker: dirty tail");
    }
}
