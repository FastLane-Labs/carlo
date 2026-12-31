// SPDX-License-Identifier: Apache-2.0
pragma solidity 0.8.28;

/// @title PropAMMBytecodeName
/// @notice Reads an immutable UTF-8 pool name embedded directly in a `PropAMMProxy`'s deployed
///         runtime bytecode (zero storage slots, zero `SLOAD`s, preserved across all upgrades).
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

    /// @notice Extracts the UTF-8 name embedded in `target`'s runtime bytecode, or returns `""`
    ///         if `target` has no valid `PROP_AMM_NAME_V1` bytecode footer.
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
