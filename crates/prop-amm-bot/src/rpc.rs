//! Resilient JSON-RPC client with endpoint failover and block-pinned atomic reads.
//!
//! Uses a SINGLE `eth_call` (`getPoolData(0, 20)`) pinned to an exact block tag/hash
//! so registry metadata, token addresses, prices, inventory, and multipliers are ALWAYS
//! read atomically from one consistent state (eliminating multi-call torn-read races
//! and reducing 30 sequential round trips down to 1).

use anyhow::{Context, Result, anyhow, bail};
use prop_amm_core::sender_pool::SenderAccountSnapshot;
use prop_amm_core::signer::AccessListEntry;
use prop_amm_core::snapshot::{DecodedPoolSnapshot, decode_pool_data_return};
use prop_amm_core::wire::{
    MAX_TOKENS, SLOT_NATIVE, Word, encode_get_pool_data_call, event_topic, format_address,
    function_selector,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const ZERO_MARKER_TOP_BYTE: u8 = 0x80;

#[derive(Clone, Debug)]
pub struct BlockHead {
    pub block_number: u64,
    pub block_hash: [u8; 32],
    pub base_fee_wei: u128,
}

impl BlockHead {
    pub fn block_tag(&self) -> String {
        format!("0x{:x}", self.block_number)
    }
}

#[derive(Clone, Debug)]
pub struct ReceiptLog {
    pub address: [u8; 20],
    pub topics: Vec<[u8; 32]>,
    pub data: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct TxReceipt {
    pub status: bool,
    pub block_number: u64,
    pub gas_used: u64,
    pub effective_gas_price: u128,
    pub logs: Vec<ReceiptLog>,
}

impl TxReceipt {
    /// Returns true if the receipt emitted `MakerPageUpdated(lane, ...)` from `prop_amm`.
    pub fn has_maker_page_updated(&self, prop_amm: &[u8; 20], lane: u8) -> bool {
        let topic0 = event_topic("MakerPageUpdated(uint8,bytes,uint256)");
        let mut lane_topic = [0u8; 32];
        lane_topic[31] = lane;
        self.logs.iter().any(|l| {
            l.address == *prop_amm
                && l.topics.len() >= 2
                && l.topics[0] == topic0
                && l.topics[1] == lane_topic
        })
    }

    /// Returns true if the receipt emitted `FastLaneCallFailed(...)` from `prop_amm`.
    pub fn has_fastlane_call_failed(&self, prop_amm: &[u8; 20]) -> bool {
        let topic0 = event_topic("FastLaneCallFailed(address,bytes4,bytes)");
        self.logs
            .iter()
            .any(|l| l.address == *prop_amm && !l.topics.is_empty() && l.topics[0] == topic0)
    }
}

#[derive(Clone, Debug)]
pub struct OnchainPropAmmState {
    pub snapshot: DecodedPoolSnapshot,
    pub native_floor_wei: u128,
    pub native_target_wei: u128,
}

#[derive(Clone)]
pub struct RpcClient {
    urls: Vec<String>,
    http: reqwest::Client,
    next_id: std::sync::Arc<AtomicUsize>,
}

impl RpcClient {
    pub fn new(urls: Vec<String>) -> Result<Self> {
        if urls.is_empty() {
            bail!("at least one RPC URL is required");
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()?;
        Ok(Self {
            urls,
            http,
            next_id: std::sync::Arc::new(AtomicUsize::new(1)),
        })
    }

    pub async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let body = json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        });

        let mut last_err = None;
        for url in &self.urls {
            match self.http.post(url).json(&body).send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let parsed: Value = match resp.json().await {
                        Ok(v) => v,
                        Err(e) => {
                            last_err = Some(anyhow!("{url} HTTP {status} decode error: {e}"));
                            continue;
                        }
                    };
                    if let Some(err_obj) = parsed.get("error") {
                        let code = err_obj.get("code").and_then(|v| v.as_i64());
                        let msg = err_obj
                            .get("message")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown rpc error");
                        if is_failover_rpc_error(status, code, msg) {
                            last_err = Some(anyhow!("{url} rpc {method} (HTTP {status}, code={code:?}): {msg}"));
                            continue;
                        }
                        return Err(anyhow!("rpc {method}: {msg}"));
                    }
                    if status.as_u16() == 429 || status.is_server_error() {
                        last_err = Some(anyhow!("{url} HTTP {status} for {method}"));
                        continue;
                    }
                    if let Some(res) = parsed.get("result") {
                        return Ok(res.clone());
                    }
                    last_err = Some(anyhow!("{url}: missing result field"));
                }
                Err(e) => {
                    last_err = Some(anyhow!("{url} transport error: {e}"));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| anyhow!("all RPC endpoints failed for {method}")))
    }

    pub async fn latest_block_head(&self) -> Result<BlockHead> {
        let blk = self.call("eth_getBlockByNumber", json!(["latest", false])).await?;
        let num_hex = blk
            .get("number")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("missing block number"))?;
        let hash_hex = blk.get("hash").and_then(|v| v.as_str()).unwrap_or("0x");
        let base_hex = blk
            .get("baseFeePerGas")
            .and_then(|v| v.as_str())
            .unwrap_or("0x0");
        let block_hash = parse_hex_word(hash_hex).map(|w| w.0).unwrap_or([0u8; 32]);
        Ok(BlockHead {
            block_number: parse_hex_u64(num_hex)?,
            block_hash,
            base_fee_wei: parse_hex_u128(base_hex)?,
        })
    }

    pub async fn get_balance(&self, address: [u8; 20]) -> Result<u128> {
        self.get_balance_at(address, "latest").await
    }

    pub async fn get_balance_at(&self, address: [u8; 20], block_tag: &str) -> Result<u128> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getBalance", json!([hex_addr, block_tag])).await?;
        parse_hex_u128(res.as_str().ok_or_else(|| anyhow!("bad balance result"))?)
    }

    pub async fn get_nonce(&self, address: [u8; 20], tag: &str) -> Result<u64> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getTransactionCount", json!([hex_addr, tag])).await?;
        parse_hex_u64(res.as_str().ok_or_else(|| anyhow!("bad nonce result"))?)
    }

    /// Reads canonical `latest` nonce, `pending` nonce, and native MON balance for an EOA.
    pub async fn get_account_snapshot(&self, address: [u8; 20], head_block: u64) -> Result<SenderAccountSnapshot> {
        let (latest_res, pending_res, bal_res) = tokio::join!(
            self.get_nonce(address, "latest"),
            self.get_nonce(address, "pending"),
            self.get_balance(address),
        );
        let latest_nonce = latest_res?;
        let pending_nonce = pending_res.unwrap_or(latest_nonce);
        let balance_wei = bal_res?;
        Ok(SenderAccountSnapshot {
            address,
            latest_nonce,
            pending_nonce,
            balance_wei,
            block_number: head_block,
        })
    }

    pub async fn get_storage_word_at(&self, contract: [u8; 20], slot: u16, block_tag: &str) -> Result<Word> {
        let hex_addr = format_address(&contract);
        let slot_hex = format!("0x{slot:x}");
        let res = self
            .call("eth_getStorageAt", json!([hex_addr, slot_hex, block_tag]))
            .await?;
        let raw = parse_hex_word(res.as_str().ok_or_else(|| anyhow!("bad storage result"))?)?;
        Ok(decode_logical_word(raw))
    }

    pub async fn eth_call_at(&self, to: [u8; 20], data: &[u8], block_tag: &str) -> Result<Vec<u8>> {
        let res = self
            .call(
                "eth_call",
                json!([{
                    "to": format_address(&to),
                    "data": format!("0x{}", hex::encode(data)),
                    "gasPrice": "0x1",
                }, block_tag]),
            )
            .await?;
        parse_hex_bytes(res.as_str().ok_or_else(|| anyhow!("bad eth_call result"))?)
    }

    pub async fn estimate_gas(
        &self,
        from: [u8; 20],
        to: [u8; 20],
        data: &[u8],
        value_wei: u128,
        access_list: &[AccessListEntry],
    ) -> Result<u64> {
        let mut tx_obj = json!({
            "from": format_address(&from),
            "to": format_address(&to),
            "data": format!("0x{}", hex::encode(data)),
            "value": format!("0x{value_wei:x}"),
        });
        if !access_list.is_empty() {
            let al_json: Vec<Value> = access_list
                .iter()
                .map(|e| {
                    let keys: Vec<String> = e
                        .storage_keys
                        .iter()
                        .map(|k| format!("0x{}", hex::encode(k)))
                        .collect();
                    json!({
                        "address": format_address(&e.address),
                        "storageKeys": keys,
                    })
                })
                .collect();
            tx_obj["accessList"] = Value::Array(al_json);
        }
        let res = self.call("eth_estimateGas", json!([tx_obj])).await?;
        parse_hex_u64(res.as_str().ok_or_else(|| anyhow!("bad estimateGas result"))?)
    }

    pub async fn send_raw_transaction(&self, raw_tx: &[u8]) -> Result<[u8; 32]> {
        let res = self
            .call("eth_sendRawTransaction", json!([format!("0x{}", hex::encode(raw_tx))]))
            .await?;
        let bytes = parse_hex_bytes(res.as_str().ok_or_else(|| anyhow!("bad tx hash"))?)?;
        if bytes.len() != 32 {
            bail!("unexpected tx hash length {}", bytes.len());
        }
        let mut h = [0u8; 32];
        h.copy_from_slice(&bytes);
        Ok(h)
    }

    pub async fn get_receipt(&self, tx_hash: [u8; 32]) -> Result<Option<TxReceipt>> {
        let res = self
            .call(
                "eth_getTransactionReceipt",
                json!([format!("0x{}", hex::encode(tx_hash))]),
            )
            .await?;
        if res.is_null() {
            return Ok(None);
        }
        let status = parse_hex_u64(res.get("status").and_then(|v| v.as_str()).unwrap_or("0x0"))? == 1;
        let block_number = parse_hex_u64(res.get("blockNumber").and_then(|v| v.as_str()).unwrap_or("0x0"))?;
        let gas_used = parse_hex_u64(res.get("gasUsed").and_then(|v| v.as_str()).unwrap_or("0x0"))?;
        let effective_gas_price = parse_hex_u128(
            res.get("effectiveGasPrice")
                .and_then(|v| v.as_str())
                .unwrap_or("0x0"),
        )?;
        let mut logs = Vec::new();
        if let Some(arr) = res.get("logs").and_then(|v| v.as_array()) {
            for item in arr {
                let addr_str = item.get("address").and_then(|v| v.as_str()).unwrap_or("");
                let Ok(addr) = prop_amm_core::wire::parse_address(addr_str) else {
                    continue;
                };
                let mut topics = Vec::new();
                if let Some(ts) = item.get("topics").and_then(|v| v.as_array()) {
                    for t in ts {
                        if let Some(ts_str) = t.as_str() {
                            if let Ok(w) = parse_hex_word(ts_str) {
                                topics.push(w.0);
                            }
                        }
                    }
                }
                let data = item
                    .get("data")
                    .and_then(|v| v.as_str())
                    .and_then(|s| parse_hex_bytes(s).ok())
                    .unwrap_or_default();
                logs.push(ReceiptLog {
                    address: addr,
                    topics,
                    data,
                });
            }
        }
        Ok(Some(TxReceipt {
            status,
            block_number,
            gas_used,
            effective_gas_price,
            logs,
        }))
    }

    pub async fn read_erc20_balance_at(
        &self,
        token: [u8; 20],
        holder: [u8; 20],
        block_tag: &str,
    ) -> Result<u128> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&function_selector("balanceOf(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&holder);
        data.extend_from_slice(&w);
        let ret = self.eth_call_at(token, &data, block_tag).await?;
        if ret.len() < 32 {
            bail!("short balanceOf response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads an xStock issuer's `getCurrentMultiplier()` (first return word) at `block_tag`.
    pub async fn read_xstock_issuer_multiplier_at(&self, token: [u8; 20], block_tag: &str) -> Result<u128> {
        let sel = function_selector("getCurrentMultiplier()");
        let ret = self.eth_call_at(token, &sel, block_tag).await?;
        if ret.len() < 32 {
            bail!("short getCurrentMultiplier response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads Neverland reserve token addresses `(aToken, stableDebtToken, variableDebtToken)` at `block_tag`.
    /// Unlisted assets (e.g. xStocks like SPYx) return `(0, 0, 0)` on Neverland's PoolDataProvider.
    pub async fn read_neverland_reserve_tokens_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        block_tag: &str,
    ) -> Result<([u8; 20], [u8; 20], [u8; 20])> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&function_selector("getReserveTokensAddresses(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&asset);
        data.extend_from_slice(&w);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 96 {
            bail!("short Neverland getReserveTokensAddresses response ({} bytes)", ret.len());
        }
        let mut a_tok = [0u8; 20];
        let mut s_debt = [0u8; 20];
        let mut v_debt = [0u8; 20];
        a_tok.copy_from_slice(&ret[12..32]);
        s_debt.copy_from_slice(&ret[44..64]);
        v_debt.copy_from_slice(&ret[76..96]);
        Ok((a_tok, s_debt, v_debt))
    }

    /// Reads Neverland variable debt for `(asset, prop_amm)` at `block_tag`, skipping assets that are
    /// not listed on Neverland (`getReserveTokensAddresses(asset) == (0, 0, 0)`) so unlisted tokens
    /// (such as xStocks) never revert `getUserReserveData` and halt risk publication.
    /// Actual RPC/transport errors still fail closed.
    pub async fn read_neverland_variable_debt_at(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        user: [u8; 20],
        block_tag: &str,
    ) -> Result<u128> {
        let (a_tok, s_debt, v_debt) = self
            .read_neverland_reserve_tokens_at(data_provider, asset, block_tag)
            .await?;
        if a_tok == [0u8; 20] && s_debt == [0u8; 20] && v_debt == [0u8; 20] {
            return Ok(0);
        }
        let mut data = Vec::with_capacity(68);
        data.extend_from_slice(&function_selector("getUserReserveData(address,address)"));
        let mut w1 = [0u8; 32];
        w1[12..32].copy_from_slice(&asset);
        let mut w2 = [0u8; 32];
        w2[12..32].copy_from_slice(&user);
        data.extend_from_slice(&w1);
        data.extend_from_slice(&w2);
        let ret = self.eth_call_at(data_provider, &data, block_tag).await?;
        if ret.len() < 96 {
            bail!("short Neverland getUserReserveData response ({} bytes)", ret.len());
        }
        Ok(u128_from_word(&ret[64..96]))
    }

    /// Reads active Euler liability vaults registered on `PropAMM.getEulerVaults()` at `block_tag`.
    /// Rejects truncated/malformed ABI payloads so unavailable debt is never mistaken for zero.
    pub async fn read_euler_vaults_at(&self, prop_amm: [u8; 20], block_tag: &str) -> Result<Vec<[u8; 20]>> {
        let sel = function_selector("getEulerVaults()");
        let ret = self.eth_call_at(prop_amm, &sel, block_tag).await?;
        if ret.len() < 64 {
            bail!("truncated getEulerVaults() response ({} bytes)", ret.len());
        }
        let offset = u128_from_word(&ret[0..32]) as usize;
        if offset + 32 > ret.len() {
            bail!("invalid getEulerVaults() ABI offset {offset}");
        }
        let len = u128_from_word(&ret[offset..offset + 32]) as usize;
        let needed = offset
            .checked_add(32)
            .and_then(|v| v.checked_add(len.saturating_mul(32)))
            .ok_or_else(|| anyhow!("getEulerVaults() length overflow"))?;
        if needed > ret.len() {
            bail!(
                "truncated getEulerVaults() array: declared {len} entries needing {needed} bytes, got {}",
                ret.len()
            );
        }
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let start = offset + 32 + i * 32;
            let mut addr = [0u8; 20];
            addr.copy_from_slice(&ret[start + 12..start + 32]);
            out.push(addr);
        }
        Ok(out)
    }

    /// Reads Euler liability vault `(asset, debtOf(prop_amm))` at `block_tag`.
    pub async fn read_euler_vault_debt_at(
        &self,
        vault: [u8; 20],
        account: [u8; 20],
        block_tag: &str,
    ) -> Result<([u8; 20], u128)> {
        let mut debt_call = Vec::with_capacity(36);
        debt_call.extend_from_slice(&function_selector("debtOf(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&account);
        debt_call.extend_from_slice(&w);
        let asset_sel = function_selector("asset()");
        let (asset_ret, debt_ret) = tokio::try_join!(
            self.eth_call_at(vault, &asset_sel, block_tag),
            self.eth_call_at(vault, &debt_call, block_tag),
        )?;
        if asset_ret.len() < 32 {
            bail!("short Euler vault asset() response");
        }
        if debt_ret.len() < 32 {
            bail!("short Euler vault debtOf() response");
        }
        let mut asset = [0u8; 20];
        asset.copy_from_slice(&asset_ret[12..32]);
        Ok((asset, u128_from_word(&debt_ret[0..32])))
    }

    /// Atomically reads the complete PropAMM MIP-8 Page 0 state at `block_tag` via a SINGLE
    /// `getPoolData(0, 20)` `eth_call` (plus `SLOT_NATIVE` at the exact same `block_tag`).
    pub async fn read_prop_amm_state_at(
        &self,
        prop_amm: [u8; 20],
        block_tag: &str,
    ) -> Result<OnchainPropAmmState> {
        let call_data = encode_get_pool_data_call(0, MAX_TOKENS as u8);
        let (pool_ret, native_word) = tokio::try_join!(
            self.eth_call_at(prop_amm, &call_data, block_tag),
            self.get_storage_word_at(prop_amm, SLOT_NATIVE, block_tag),
        )?;
        let snapshot = decode_pool_data_return(&pool_ret)?;

        // Unpack 120-bit native reserve floor (bits 8..127) and target (bits 128..247)
        let native_big = native_word.to_biguint();
        let mask_120 = (num_bigint::BigUint::from(1u8) << 120usize) - num_bigint::BigUint::from(1u8);
        let floor_u128 = ((&native_big >> 8usize) & &mask_120).try_into().unwrap_or(0u128);
        let target_u128 = ((&native_big >> 128usize) & &mask_120).try_into().unwrap_or(0u128);

        Ok(OnchainPropAmmState {
            snapshot,
            native_floor_wei: floor_u128,
            native_target_wei: target_u128,
        })
    }
}

/// Returns true if an HTTP/JSON-RPC error indicates rate-limiting, node overload, or a
/// transient backend failure that should fail over to the next configured RPC endpoint
/// rather than short-circuiting immediately.
pub(crate) fn is_failover_rpc_error(status: reqwest::StatusCode, code: Option<i64>, msg: &str) -> bool {
    if status.as_u16() == 429 || status.is_server_error() {
        return true;
    }
    if matches!(
        code,
        Some(-32005 | -32016 | -32097 | -32098 | -32603 | 429 | 502 | 503 | 504)
    ) {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("rate limit")
        || lower.contains("too many requests")
        || lower.contains("limit exceeded")
        || lower.contains("compute units")
        || lower.contains("quota")
        || lower.contains("throttl")
        || lower.contains("timeout")
        || lower.contains("timed out")
        || lower.contains("temporarily unavailable")
        || lower.contains("service unavailable")
        || lower.contains("overloaded")
        || lower.contains("try again")
        || lower.contains("bad gateway")
        || lower.contains("header not found")
        || lower.contains("block not found")
        || lower.contains("missing trie node")
        || lower.contains("internal error")
}

/// Decode PropAMMStorage's `ZERO = 1 << 255` sentinel to logical zero.
fn decode_logical_word(w: Word) -> Word {
    if w.0[0] == ZERO_MARKER_TOP_BYTE && w.0[1..].iter().all(|&b| b == 0) {
        Word::zero()
    } else {
        w
    }
}

fn u128_from_word(word: &[u8]) -> u128 {
    let mut b = [0u8; 16];
    b.copy_from_slice(&word[16..32]);
    u128::from_be_bytes(b)
}

fn parse_hex_u64(s: &str) -> Result<u64> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(stripped, 16).with_context(|| format!("invalid hex u64: {s}"))
}

fn parse_hex_u128(s: &str) -> Result<u128> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        return Ok(0);
    }
    u128::from_str_radix(stripped, 16).with_context(|| format!("invalid hex u128: {s}"))
}

fn parse_hex_bytes(s: &str) -> Result<Vec<u8>> {
    let stripped = s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")).unwrap_or(s);
    if stripped.is_empty() {
        return Ok(Vec::new());
    }
    let normalized = if stripped.len() % 2 == 1 {
        format!("0{stripped}")
    } else {
        stripped.to_owned()
    };
    hex::decode(normalized).with_context(|| format!("invalid hex bytes: {s}"))
}

fn parse_hex_word(s: &str) -> Result<Word> {
    let raw = parse_hex_bytes(s)?;
    if raw.len() > 32 {
        bail!("storage word longer than 32 bytes");
    }
    let mut b = [0u8; 32];
    b[32 - raw.len()..].copy_from_slice(&raw);
    Ok(Word(b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn failover_classifies_rate_limits_and_preserves_deterministic_reverts() {
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            Some(-32005),
            "request limit exceeded"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32005),
            "daily request count exceeded"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "Too many requests, please slow down"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "header not found"
        ));
        assert!(is_failover_rpc_error(
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            None,
            "backend busy"
        ));

        // Deterministic contract/mempool errors MUST NOT fail over blindly
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(3),
            "execution reverted: propamm: not updater"
        ));
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "nonce too low"
        ));
        assert!(!is_failover_rpc_error(
            reqwest::StatusCode::OK,
            Some(-32000),
            "already known"
        ));
    }
}
