//! Resilient JSON-RPC client with endpoint failover for RPC-polling operators.

use anyhow::{Context, Result, anyhow, bail};
use prop_amm_core::sender_pool::SenderAccountSnapshot;
use prop_amm_core::wire::{
    DefenseConfig, LAYOUT_VERSION, MAX_TOKENS, SLOT_CONTROL, SLOT_DEFENSE_CONFIG, SLOT_EULER_EVC,
    SLOT_METADATA, SLOT_NATIVE, SLOT_NEVERLAND_POOL, SLOT_NEVERLAND_PROVIDER, SLOT_PAIR_ENABLED,
    SLOT_TAKER_AND_FLAGS, SLOT_TOKEN, Word, format_address, function_selector,
};
use serde_json::{Value, json};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

const ZERO_MARKER_TOP_BYTE: u8 = 0x80;

#[derive(Clone, Debug)]
pub struct BlockHead {
    pub block_number: u64,
    pub base_fee_wei: u128,
}

#[derive(Clone, Debug)]
pub struct TxReceipt {
    pub status: bool,
    pub block_number: u64,
    pub gas_used: u64,
    pub effective_gas_price: u128,
}

#[derive(Clone, Debug)]
pub struct OnchainTokenRecord {
    pub index: u8,
    pub address: [u8; 20],
    pub decimals: u8,
    pub category: u8,
    pub is_rebasing: bool,
    pub bid_spread_units: u16,
    pub ask_spread_units: u16,
    pub volume_rate_units: u16,
    pub enabled: bool,
}

#[derive(Clone, Debug)]
pub struct OnchainPropAmmState {
    pub layout_version: u8,
    pub token_count: usize,
    pub category_count: usize,
    pub price_sequence: u16,
    pub posted_block: u32,
    pub paused: bool,
    pub enabled: bool,
    pub risk_ready: bool,
    pub wrapper_ready: bool,
    pub max_age: u8,
    pub widen_per_block_units: u16,
    pub registry_generation: u32,
    pub lending_sequence: u32,
    pub native_floor_wei: u128,
    pub native_target_wei: u128,
    pub taker_contract: [u8; 20],
    pub defense: DefenseConfig,
    pub pair_mask_0: Word,
    pub pair_mask_1: Word,
    pub tokens: Vec<OnchainTokenRecord>,
    pub neverland_pool: [u8; 20],
    pub neverland_provider: [u8; 20],
    pub euler_evc: [u8; 20],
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
                    let parsed: Value = match resp.json().await {
                        Ok(v) => v,
                        Err(e) => {
                            last_err = Some(anyhow!("{url} decode error: {e}"));
                            continue;
                        }
                    };
                    if let Some(err_obj) = parsed.get("error") {
                        // Execution / mempool errors come from the node itself; do not swallow them.
                        let msg = err_obj
                            .get("message")
                            .and_then(|v| v.as_str())
                            .unwrap_or("unknown rpc error");
                        return Err(anyhow!("rpc {method}: {msg}"));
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
        let base_hex = blk
            .get("baseFeePerGas")
            .and_then(|v| v.as_str())
            .unwrap_or("0x0");
        Ok(BlockHead {
            block_number: parse_hex_u64(num_hex)?,
            base_fee_wei: parse_hex_u128(base_hex)?,
        })
    }

    pub async fn get_balance(&self, address: [u8; 20]) -> Result<u128> {
        let hex_addr = format_address(&address);
        let res = self.call("eth_getBalance", json!([hex_addr, "latest"])).await?;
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

    pub async fn get_storage_word(&self, contract: [u8; 20], slot: u16) -> Result<Word> {
        let hex_addr = format_address(&contract);
        let slot_hex = format!("0x{slot:x}");
        let res = self
            .call("eth_getStorageAt", json!([hex_addr, slot_hex, "latest"]))
            .await?;
        let raw = parse_hex_word(res.as_str().ok_or_else(|| anyhow!("bad storage result"))?)?;
        Ok(decode_logical_word(raw))
    }

    pub async fn eth_call(&self, to: [u8; 20], data: &[u8]) -> Result<Vec<u8>> {
        let res = self
            .call(
                "eth_call",
                json!([{
                    "to": format_address(&to),
                    "data": format!("0x{}", hex::encode(data)),
                    "gasPrice": "0x1",
                }, "latest"]),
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
    ) -> Result<u64> {
        let res = self
            .call(
                "eth_estimateGas",
                json!([{
                    "from": format_address(&from),
                    "to": format_address(&to),
                    "data": format!("0x{}", hex::encode(data)),
                    "value": format!("0x{:x}", value_wei),
                }]),
            )
            .await?;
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
        Ok(Some(TxReceipt {
            status,
            block_number,
            gas_used,
            effective_gas_price,
        }))
    }

    pub async fn read_erc20_balance(&self, token: [u8; 20], holder: [u8; 20]) -> Result<u128> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&function_selector("balanceOf(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&holder);
        data.extend_from_slice(&w);
        let ret = self.eth_call(token, &data).await?;
        if ret.len() < 32 {
            bail!("short balanceOf response");
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads an xStock issuer's `getCurrentMultiplier()` (first return word).
    pub async fn read_xstock_issuer_multiplier(&self, token: [u8; 20]) -> Result<u128> {
        let sel = function_selector("getCurrentMultiplier()");
        let ret = self.eth_call(token, &sel).await?;
        if ret.len() < 32 {
            bail!("short getCurrentMultiplier response");
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads `PropAMM.storedMultiplier(address)`.
    pub async fn read_stored_multiplier(&self, prop_amm: [u8; 20], token: [u8; 20]) -> Result<u128> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&function_selector("storedMultiplier(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&token);
        data.extend_from_slice(&w);
        let ret = self.eth_call(prop_amm, &data).await?;
        if ret.len() < 32 {
            bail!("short storedMultiplier response");
        }
        Ok(u128_from_word(&ret[0..32]))
    }

    /// Reads Neverland variable debt for `(asset, prop_amm)` via `getUserReserveData(address,address)`.
    pub async fn read_neverland_variable_debt(
        &self,
        data_provider: [u8; 20],
        asset: [u8; 20],
        user: [u8; 20],
    ) -> Result<u128> {
        let mut data = Vec::with_capacity(68);
        data.extend_from_slice(&function_selector("getUserReserveData(address,address)"));
        let mut w1 = [0u8; 32];
        w1[12..32].copy_from_slice(&asset);
        let mut w2 = [0u8; 32];
        w2[12..32].copy_from_slice(&user);
        data.extend_from_slice(&w1);
        data.extend_from_slice(&w2);
        let ret = self.eth_call(data_provider, &data).await?;
        if ret.len() < 96 {
            bail!("short Neverland getUserReserveData response");
        }
        // Return tuple word #2 is currentVariableDebt
        Ok(u128_from_word(&ret[64..96]))
    }

    /// Reads active Euler liability vaults registered on `PropAMM.getEulerVaults()`.
    pub async fn read_euler_vaults(&self, prop_amm: [u8; 20]) -> Result<Vec<[u8; 20]>> {
        let sel = function_selector("getEulerVaults()");
        let ret = self.eth_call(prop_amm, &sel).await?;
        if ret.len() < 64 {
            return Ok(Vec::new());
        }
        let len = u128_from_word(&ret[32..64]) as usize;
        let mut out = Vec::with_capacity(len);
        for i in 0..len {
            let start = 64 + i * 32;
            if start + 32 > ret.len() {
                break;
            }
            let mut addr = [0u8; 20];
            addr.copy_from_slice(&ret[start + 12..start + 32]);
            out.push(addr);
        }
        Ok(out)
    }

    /// Reads Euler liability vault `(asset, debtOf(prop_amm))`.
    pub async fn read_euler_vault_debt(&self, vault: [u8; 20], account: [u8; 20]) -> Result<([u8; 20], u128)> {
        let asset_ret = self.eth_call(vault, &function_selector("asset()")).await?;
        if asset_ret.len() < 32 {
            bail!("short Euler vault asset() response");
        }
        let mut asset = [0u8; 20];
        asset.copy_from_slice(&asset_ret[12..32]);

        let mut debt_call = Vec::with_capacity(36);
        debt_call.extend_from_slice(&function_selector("debtOf(address)"));
        let mut w = [0u8; 32];
        w[12..32].copy_from_slice(&account);
        debt_call.extend_from_slice(&w);
        let debt_ret = self.eth_call(vault, &debt_call).await?;
        if debt_ret.len() < 32 {
            bail!("short Euler vault debtOf() response");
        }
        Ok((asset, u128_from_word(&debt_ret[0..32])))
    }

    /// Reads the complete PropAMM MIP-8 Page 0 control, defense, registry, and token metadata.
    pub async fn read_prop_amm_state(&self, prop_amm: [u8; 20]) -> Result<OnchainPropAmmState> {
        let (native, control, defense_word, metadata, taker_flags, pair0, pair1, nv_pool, nv_prov, euler_word) = tokio::try_join!(
            self.get_storage_word(prop_amm, SLOT_NATIVE),
            self.get_storage_word(prop_amm, SLOT_CONTROL),
            self.get_storage_word(prop_amm, SLOT_DEFENSE_CONFIG),
            self.get_storage_word(prop_amm, SLOT_METADATA),
            self.get_storage_word(prop_amm, SLOT_TAKER_AND_FLAGS),
            self.get_storage_word(prop_amm, SLOT_PAIR_ENABLED),
            self.get_storage_word(prop_amm, SLOT_PAIR_ENABLED + 1),
            self.get_storage_word(prop_amm, SLOT_NEVERLAND_POOL),
            self.get_storage_word(prop_amm, SLOT_NEVERLAND_PROVIDER),
            self.get_storage_word(prop_amm, SLOT_EULER_EVC),
        )?;

        let layout_version = control.get_u64(0, 8) as u8;
        if layout_version != LAYOUT_VERSION {
            bail!("unexpected PropAMM layout version {layout_version} (expected {LAYOUT_VERSION})");
        }
        let token_count = (control.get_u64(8, 6) as usize).min(MAX_TOKENS);
        let category_count = (control.get_u64(14, 6) as usize).min(MAX_TOKENS);
        let enabled_mask = taker_flags.get_u64(160, 20);

        let mut tokens = Vec::with_capacity(token_count);
        for i in 0..token_count {
            let tw = self.get_storage_word(prop_amm, SLOT_TOKEN + i as u16).await?;
            let mut addr = [0u8; 20];
            addr.copy_from_slice(&tw.0[12..32]);
            tokens.push(OnchainTokenRecord {
                index: i as u8,
                address: addr,
                decimals: tw.get_u64(160, 5) as u8,
                category: tw.get_u64(165, 5) as u8,
                is_rebasing: tw.get_u64(170, 1) != 0,
                bid_spread_units: tw.get_u64(171, 16) as u16,
                ask_spread_units: tw.get_u64(187, 16) as u16,
                volume_rate_units: tw.get_u64(203, 16) as u16,
                enabled: ((enabled_mask >> i) & 1) != 0,
            });
        }

        // Unpack 120-bit native reserve floor (bits 8..127) and target (bits 128..247)
        let native_big = native.to_biguint();
        let mask_120 = (num_bigint::BigUint::from(1u8) << 120usize) - num_bigint::BigUint::from(1u8);
        let floor_u128 = ((&native_big >> 8usize) & &mask_120)
            .try_into()
            .unwrap_or(0u128);
        let target_u128 = ((&native_big >> 128usize) & &mask_120)
            .try_into()
            .unwrap_or(0u128);

        Ok(OnchainPropAmmState {
            layout_version,
            token_count,
            category_count,
            price_sequence: control.get_u64(20, 16) as u16,
            posted_block: control.get_u64(36, 32) as u32,
            paused: control.get_u64(132, 1) != 0,
            enabled: control.get_u64(133, 1) != 0,
            risk_ready: control.get_u64(134, 1) != 0,
            wrapper_ready: control.get_u64(135, 1) != 0,
            max_age: control.get_u64(138, 8) as u8,
            widen_per_block_units: control.get_u64(146, 16) as u16,
            registry_generation: metadata.get_u64(24, 32) as u32,
            lending_sequence: euler_word.get_u64(160, 32) as u32,
            native_floor_wei: floor_u128,
            native_target_wei: target_u128,
            taker_contract: word_to_address(&taker_flags),
            defense: DefenseConfig::unpack(&defense_word),
            pair_mask_0: pair0,
            pair_mask_1: pair1,
            tokens,
            neverland_pool: word_to_address(&nv_pool),
            neverland_provider: word_to_address(&nv_prov),
            euler_evc: word_to_address(&euler_word),
        })
    }
}

fn word_to_address(w: &Word) -> [u8; 20] {
    let mut addr = [0u8; 20];
    addr.copy_from_slice(&w.0[12..32]);
    addr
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
