//! Minimal, audited EIP-1559 (type 0x02) transaction RLP encoder and secp256k1 signer.

use anyhow::{Result, bail};
use secp256k1::{Message, PublicKey, SECP256K1, SecretKey};
use sha3::{Digest, Keccak256};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AccessListEntry {
    pub address: [u8; 20],
    pub storage_keys: Vec<[u8; 32]>,
}

#[derive(Clone, Debug)]
pub struct Eip1559Tx {
    pub chain_id: u64,
    pub nonce: u64,
    pub max_priority_fee_per_gas: u128,
    pub max_fee_per_gas: u128,
    pub gas_limit: u64,
    pub to: [u8; 20],
    pub value: u128,
    pub data: Vec<u8>,
    pub access_list: Vec<AccessListEntry>,
}

#[derive(Clone, Debug)]
pub struct SignedTx {
    pub raw_tx: Vec<u8>,
    pub tx_hash: [u8; 32],
}

#[derive(Clone)]
pub struct LocalSigner {
    secret_key: SecretKey,
    address: [u8; 20],
}

impl std::fmt::Debug for LocalSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LocalSigner(0x{})", hex::encode(self.address))
    }
}

impl LocalSigner {
    pub fn from_hex(key_hex: &str) -> Result<Self> {
        let trimmed = key_hex.trim();
        let stripped = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        let raw = hex::decode(stripped).map_err(|_| anyhow::anyhow!("invalid private key hex"))?;
        let bytes: [u8; 32] = raw
            .try_into()
            .map_err(|_| anyhow::anyhow!("private key must be 32 bytes"))?;
        let secret_key = SecretKey::from_byte_array(bytes)
            .map_err(|_| anyhow::anyhow!("invalid secp256k1 secret key"))?;
        let pubkey = PublicKey::from_secret_key(SECP256K1, &secret_key).serialize_uncompressed();
        let digest = Keccak256::digest(&pubkey[1..]);
        let mut address = [0u8; 20];
        address.copy_from_slice(&digest[12..]);
        Ok(Self { secret_key, address })
    }

    pub fn address(&self) -> [u8; 20] {
        self.address
    }

    pub fn address_hex(&self) -> String {
        format!("0x{}", hex::encode(self.address))
    }

    /// Signs a 32-byte digest with Ethereum's EIP-191 personal message prefix
    /// (`"\x19Ethereum Signed Message:\n32" || hash`), returning 65 bytes (`r || s || v`, `v` in `27..=28`).
    pub fn sign_eip191_hash(&self, hash: &[u8; 32]) -> [u8; 65] {
        let mut hasher = Keccak256::new();
        hasher.update(b"\x19Ethereum Signed Message:\n32");
        hasher.update(hash);
        let digest: [u8; 32] = hasher.finalize().into();
        let (rec_id, compact) = SECP256K1
            .sign_ecdsa_recoverable(Message::from_digest(digest), &self.secret_key)
            .serialize_compact();
        let mut sig = [0u8; 65];
        sig[..64].copy_from_slice(&compact);
        sig[64] = u8::try_from(i32::from(rec_id)).unwrap_or(0) + 27;
        sig
    }

    /// Generates a cryptographically random secp256k1 private key using the OS CSPRNG.
    /// Returns `(0x-prefixed hex private key, 20-byte EVM address)`.
    pub fn generate_random() -> Result<(String, [u8; 20])> {
        for _ in 0..32 {
            let mut bytes = [0u8; 32];
            getrandom::fill(&mut bytes).map_err(|e| anyhow::anyhow!("OS RNG failed: {e}"))?;
            if let Ok(secret_key) = SecretKey::from_byte_array(bytes) {
                let pubkey = PublicKey::from_secret_key(SECP256K1, &secret_key).serialize_uncompressed();
                let digest = Keccak256::digest(&pubkey[1..]);
                let mut address = [0u8; 20];
                address.copy_from_slice(&digest[12..]);
                return Ok((format!("0x{}", hex::encode(bytes)), address));
            }
        }
        bail!("failed to sample valid secp256k1 private key")
    }

    pub fn sign_eip1559(&self, tx: &Eip1559Tx) -> Result<SignedTx> {
        let mut scratch = Vec::with_capacity(256 + tx.data.len());
        self.sign_eip1559_into(tx, &mut scratch)
    }

    /// Signs an EIP-1559 transaction while reusing a caller-owned `scratch` RLP buffer (eliminating
    /// intermediate unsigned RLP heap allocations on dedicated signer threads).
    pub fn sign_eip1559_into(&self, tx: &Eip1559Tx, scratch: &mut Vec<u8>) -> Result<SignedTx> {
        if tx.max_priority_fee_per_gas > tx.max_fee_per_gas {
            bail!("max_priority_fee_per_gas exceeds max_fee_per_gas");
        }
        scratch.clear();
        let needed = 256 + tx.data.len();
        if scratch.capacity() < needed {
            scratch.reserve(needed - scratch.len());
        }
        rlp_u128(scratch, u128::from(tx.chain_id));
        rlp_u128(scratch, u128::from(tx.nonce));
        rlp_u128(scratch, tx.max_priority_fee_per_gas);
        rlp_u128(scratch, tx.max_fee_per_gas);
        rlp_u128(scratch, u128::from(tx.gas_limit));
        rlp_bytes(scratch, &tx.to);
        rlp_u128(scratch, tx.value);
        rlp_bytes(scratch, &tx.data);
        rlp_access_list(scratch, &tx.access_list);

        // Unsigned sighash: keccak256(0x02 || rlp_list_prefix(fields.len()) || fields)
        let mut prefix = [0u8; 10];
        let prefix_len = write_rlp_list_prefix_buf(&mut prefix, scratch.len());
        let mut hasher = Keccak256::new();
        hasher.update([0x02]);
        hasher.update(&prefix[..prefix_len]);
        hasher.update(&*scratch);
        let sighash: [u8; 32] = hasher.finalize().into();

        let (rec_id, sig) = SECP256K1
            .sign_ecdsa_recoverable(Message::from_digest(sighash), &self.secret_key)
            .serialize_compact();
        let y_parity = (i32::from(rec_id) as u8) & 1;

        // Signed fields append (y_parity, r, s)
        rlp_u128(scratch, u128::from(y_parity));
        rlp_bytes_trimmed(scratch, &sig[..32]);
        rlp_bytes_trimmed(scratch, &sig[32..64]);

        let mut raw_tx = Vec::with_capacity(1 + 9 + scratch.len());
        raw_tx.push(0x02);
        rlp_list_prefix(&mut raw_tx, scratch.len());
        raw_tx.extend_from_slice(scratch);

        let tx_hash: [u8; 32] = Keccak256::digest(&raw_tx).into();
        Ok(SignedTx { raw_tx, tx_hash })
    }
}

fn rlp_access_list(out: &mut Vec<u8>, entries: &[AccessListEntry]) {
    if entries.is_empty() {
        out.push(0xc0);
        return;
    }
    let mut payload = Vec::with_capacity(entries.len() * 64);
    for entry in entries {
        let mut item = Vec::with_capacity(32 + entry.storage_keys.len() * 33);
        rlp_bytes(&mut item, &entry.address);
        let mut keys_payload = Vec::with_capacity(entry.storage_keys.len() * 33);
        for key in &entry.storage_keys {
            rlp_bytes(&mut keys_payload, key);
        }
        rlp_list_prefix(&mut item, keys_payload.len());
        item.extend_from_slice(&keys_payload);

        rlp_list_prefix(&mut payload, item.len());
        payload.extend_from_slice(&item);
    }
    rlp_list_prefix(out, payload.len());
    out.extend_from_slice(&payload);
}

fn rlp_u128(out: &mut Vec<u8>, value: u128) {
    if value == 0 {
        out.push(0x80);
    } else if value < 0x80 {
        out.push(value as u8);
    } else {
        let bytes = value.to_be_bytes();
        let first = bytes.iter().position(|&b| b != 0).unwrap_or(16);
        let slice = &bytes[first..];
        out.push(0x80 + slice.len() as u8);
        out.extend_from_slice(slice);
    }
}

fn rlp_bytes_trimmed(out: &mut Vec<u8>, bytes: &[u8]) {
    let first = bytes.iter().position(|&b| b != 0).unwrap_or(bytes.len());
    rlp_bytes(out, &bytes[first..]);
}

fn rlp_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    if bytes.len() == 1 && bytes[0] < 0x80 {
        out.push(bytes[0]);
    } else if bytes.len() <= 55 {
        out.push(0x80 + bytes.len() as u8);
        out.extend_from_slice(bytes);
    } else {
        let be = (bytes.len() as u64).to_be_bytes();
        let first = be.iter().position(|&b| b != 0).unwrap_or(7);
        let len_bytes = &be[first..];
        out.push(0xb7 + len_bytes.len() as u8);
        out.extend_from_slice(len_bytes);
        out.extend_from_slice(bytes);
    }
}

fn write_rlp_list_prefix_buf(buf: &mut [u8; 10], payload_len: usize) -> usize {
    if payload_len <= 55 {
        buf[0] = 0xc0 + payload_len as u8;
        1
    } else {
        let be = (payload_len as u64).to_be_bytes();
        let first = be.iter().position(|&b| b != 0).unwrap_or(7);
        let len_bytes = &be[first..];
        buf[0] = 0xf7 + len_bytes.len() as u8;
        buf[1..1 + len_bytes.len()].copy_from_slice(len_bytes);
        1 + len_bytes.len()
    }
}

fn rlp_list_prefix(out: &mut Vec<u8>, payload_len: usize) {
    let mut buf = [0u8; 10];
    let n = write_rlp_list_prefix_buf(&mut buf, payload_len);
    out.extend_from_slice(&buf[..n]);
}

/// Compound Monad's worst-case +12.5% per block baseFee increase for `blocks` blocks.
pub fn base_fee_cap(base_fee_wei: u128, headroom_blocks: u64) -> u128 {
    if base_fee_wei == 0 {
        return 0;
    }
    let mut cap = base_fee_wei;
    for _ in 0..headroom_blocks {
        cap = cap.saturating_add(cap.div_ceil(8));
        if cap == u128::MAX {
            break;
        }
    }
    cap
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn headroom_counts_only_requested_blocks() {
        assert_eq!(base_fee_cap(100, 0), 100);
        assert_eq!(base_fee_cap(100, 1), 113);
        assert_eq!(base_fee_cap(u128::MAX, 1), u128::MAX);
    }
    #[test]
    fn signs_eip1559_deterministically_with_access_list() {
        // Hardhat/Anvil default test key #0
        let signer =
            LocalSigner::from_hex("0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80")
                .unwrap();
        assert_eq!(
            signer.address_hex(),
            "0xf39fd6e51aad88f6f4ce6ab8827279cfffb92266"
        );
        let tx = Eip1559Tx {
            chain_id: 143,
            nonce: 0,
            max_priority_fee_per_gas: 5_000_000_000,
            max_fee_per_gas: 60_000_000_000,
            gas_limit: 120_000,
            to: [0x11; 20],
            value: 0,
            data: vec![0xaa, 0xbb, 0xcc, 0xdd],
            access_list: vec![AccessListEntry {
                address: [0x11; 20],
                storage_keys: vec![[0u8; 32]],
            }],
        };
        let signed1 = signer.sign_eip1559(&tx).unwrap();
        let signed2 = signer.sign_eip1559(&tx).unwrap();
        assert_eq!(signed1.raw_tx, signed2.raw_tx);
        assert_eq!(signed1.tx_hash, signed2.tx_hash);
        assert_eq!(signed1.raw_tx[0], 0x02);
    }

    #[test]
    fn sign_eip1559_into_matches_sign_eip1559_across_reused_scratch() {
        let signer =
            LocalSigner::from_hex("0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80")
                .unwrap();
        let txs = [
            Eip1559Tx {
                chain_id: 143,
                nonce: 0,
                max_priority_fee_per_gas: 1_000_000_000,
                max_fee_per_gas: 55_000_000_000,
                gas_limit: 90_000,
                to: [0x11; 20],
                value: 0,
                data: vec![0x01, 0x02, 0x03],
                access_list: vec![],
            },
            Eip1559Tx {
                chain_id: 143,
                nonce: 42,
                max_priority_fee_per_gas: 5_000_000_000,
                max_fee_per_gas: 80_000_000_000,
                gas_limit: 350_000,
                to: [0x22; 20],
                value: 1_000_000_000_000_000_000,
                data: vec![0xde; 200],
                access_list: vec![AccessListEntry {
                    address: [0x22; 20],
                    storage_keys: vec![[0x00; 32], [0x01; 32]],
                }],
            },
            Eip1559Tx {
                chain_id: 143,
                nonce: 43,
                max_priority_fee_per_gas: 0,
                max_fee_per_gas: 50_000_000_000,
                gas_limit: 21_000,
                to: [0x33; 20],
                value: 7,
                data: vec![],
                access_list: vec![],
            },
        ];

        let mut scratch = Vec::with_capacity(512);
        for tx in &txs {
            let expected = signer.sign_eip1559(tx).unwrap();
            let got = signer.sign_eip1559_into(tx, &mut scratch).unwrap();
            assert_eq!(got.raw_tx, expected.raw_tx);
            assert_eq!(got.tx_hash, expected.tx_hash);
        }
    }
}
