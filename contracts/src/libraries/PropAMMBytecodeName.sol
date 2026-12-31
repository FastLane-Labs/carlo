// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @title PropAMMBytecodeName
/// @notice Validates and reads an immutable UTF-8 pool name embedded directly in a `PropAMMProxy`'s
///         deployed runtime bytecode (zero name storage slots; `readName` performs zero `SLOAD`s
///         and survives all future `PropAMM` upgrades).
/// @dev Deployed `PropAMMProxy` runtime bytecode footer layout:
///      `[PropAMMProxyCore.runtimeCode][nameBytes (1..=128 B)][uint16 nameLen (2 B, BE)][bytes4 MAGIC (4 B)][address beacon (20 B)]`
///      Keeping the 20-byte `beacon` address at the exact tail (`codesize() - 20`) lets
///      `PropAMMProxyCore.fallback()` load its beacon in constant time via `CODECOPY` with zero
///      selector dispatch overhead on quotes, swaps, or price updates.
library PropAMMBytecodeName {
    /// @dev 4-byte sentinel tagging the bytecode-embedded name footer.
    bytes4 internal constant MAGIC = bytes4(keccak256("PROP_AMM_NAME_V1"));

    /// @dev Trailing fixed footer length: `uint16 nameLen (2)` + `bytes4 MAGIC (4)` + `address beacon (20)`.
    uint256 internal constant FOOTER_LEN = 26;

    /// @dev Maximum allowed UTF-8 name length in bytes.
    uint256 internal constant MAX_NAME_BYTES = 128;

    /// @notice Validates once at deployment that `nameBytes` is non-empty, within `MAX_NAME_BYTES`,
    ///         valid RFC-3629 UTF-8, and free of ASCII/C1 control characters (`0x00..0x1F`, `0x7F`,
    ///         `U+0080..U+009F`).
    function validateName(bytes memory nameBytes) internal pure {
        uint256 len = nameBytes.length;
        require(len > 0, "proxy: empty name");
        require(len <= MAX_NAME_BYTES, "proxy: name too long");

        uint256 i;
        while (i < len) {
            uint8 b0 = uint8(nameBytes[i]);
            if (b0 < 0x80) {
                // Printable ASCII only (rejects NUL, LF, CR, TAB, ESC, DEL).
                require(b0 >= 0x20 && b0 != 0x7F, "proxy: invalid name");
                unchecked {
                    ++i;
                }
            } else if (b0 >= 0xC2 && b0 <= 0xDF) {
                require(i + 1 < len, "proxy: invalid name");
                uint8 b1 = uint8(nameBytes[i + 1]);
                require(b1 >= 0x80 && b1 <= 0xBF, "proxy: invalid name");
                // Reject C1 control characters U+0080..U+009F (`0xC2 0x80..0x9F`).
                require(b0 != 0xC2 || b1 >= 0xA0, "proxy: invalid name");
                unchecked {
                    i += 2;
                }
            } else if (b0 >= 0xE0 && b0 <= 0xEF) {
                require(i + 2 < len, "proxy: invalid name");
                uint8 b1 = uint8(nameBytes[i + 1]);
                uint8 b2 = uint8(nameBytes[i + 2]);
                require(b1 >= 0x80 && b1 <= 0xBF && b2 >= 0x80 && b2 <= 0xBF, "proxy: invalid name");
                if (b0 == 0xE0) require(b1 >= 0xA0, "proxy: invalid name");
                if (b0 == 0xED) require(b1 <= 0x9F, "proxy: invalid name");
                unchecked {
                    i += 3;
                }
            } else if (b0 >= 0xF0 && b0 <= 0xF4) {
                require(i + 3 < len, "proxy: invalid name");
                uint8 b1 = uint8(nameBytes[i + 1]);
                uint8 b2 = uint8(nameBytes[i + 2]);
                uint8 b3 = uint8(nameBytes[i + 3]);
                require(
                    b1 >= 0x80 && b1 <= 0xBF && b2 >= 0x80 && b2 <= 0xBF && b3 >= 0x80 && b3 <= 0xBF,
                    "proxy: invalid name"
                );
                if (b0 == 0xF0) require(b1 >= 0x90, "proxy: invalid name");
                if (b0 == 0xF4) require(b1 <= 0x8F, "proxy: invalid name");
                unchecked {
                    i += 4;
                }
            } else {
                revert("proxy: invalid name");
            }
        }
    }

    /// @notice Extracts the UTF-8 name embedded in `target`'s runtime bytecode with zero `SLOAD`s,
    ///         or returns `""` if `target` has no valid `PROP_AMM_NAME_V1` bytecode footer.
    function readName(address target) internal view returns (string memory out) {
        uint32 expectedMagic = uint32(MAGIC);
        assembly ("memory-safe") {
            let size := extcodesize(target)
            if iszero(lt(size, FOOTER_LEN)) {
                // Read `[uint16 nameLen (2 B)][bytes4 MAGIC (4 B)]` at `size - 26 .. size - 20`.
                extcodecopy(target, 0, sub(size, FOOTER_LEN), 6)
                let header := mload(0)
                let nameLen := shr(240, header)
                let magic := and(shr(208, header), 0xffffffff)
                if and(
                    eq(magic, expectedMagic),
                    and(iszero(gt(nameLen, MAX_NAME_BYTES)), iszero(gt(add(nameLen, FOOTER_LEN), size)))
                ) {
                    out := mload(0x40)
                    mstore(out, nameLen)
                    let dst := add(out, 32)
                    let paddedLen := and(add(nameLen, 31), not(31))
                    if paddedLen {
                        // Zero the final 32-byte word before copying so trailing padding bytes are clean.
                        mstore(sub(add(dst, paddedLen), 32), 0)
                    }
                    extcodecopy(target, dst, sub(size, add(FOOTER_LEN, nameLen)), nameLen)
                    mstore(0x40, add(dst, paddedLen))
                }
            }
        }
    }
}
