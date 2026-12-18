# Pluggable Chain Ingestion (`ChainFeed`): Execution Events or RPC

`prop-amm-bot` and `monte-prop-amm-inprocess` decouple chain state ingestion from trading logic behind a minimal [`ChainFeed`](../crates/prop-amm-bot/src/chain_feed.rs) interface. You can run on **hosted HTTP JSON-RPC alone** (default) or plug in **any custom Monad execution-events listener** — with automatic, zero-downtime fallback to HTTP JSON-RPC if your execution-events feed disconnects or goes silent.

---

## Three Supported Infrastructure Setups

| Setup | How It Plugs In | Per-Block RPC Traffic | Automatic RPC Fallback? |
| --- | --- | --- | --- |
| **1. Hosted / Node RPC Only (Default)** | Leave `[chain.exec_events].enabled = false` (uses `RpcPollingChainFeed`). | 1× `eth_getBlockByNumber` + 1× pinned `getPoolData(0, 20)` per block + receipt polling | Native RPC |
| **2. Out-of-Process Execution-Events Sidecar (NATS JSON)** | Set `[chain.exec_events].enabled = true` and publish tagged JSON envelopes from any Rust/Go/C++/Python sidecar (e.g. reading `monad-event-ring` / `monad-exec-events`). | **Zero** on ordinary hot blocks (`pushPrices`, swaps, inventory/multiplier checkpoints) and tx confirmations; RPC used only for cold-start, `eth_sendRawTransaction`, rare structural resyncs (`pushRiskParams`, token add/retire), and `eth_call` views | **Yes** (instant on disconnect or after `fallback_timeout_ms`) |
| **3. In-Process Rust Execution-Events Listener** | Embed `PublisherService` and call `.with_chain_feed(Box::new(feed))` using `ChannelChainFeed` or a custom `impl ChainFeed`. | **Zero** on ordinary hot blocks & tx confirmations | **Yes** (instant on `Disconnected` / channel close / `fallback_timeout_ms`) |

---

## Capability-Based Partial Feeds

Not every custom feed emits all event classes. `ChainFeedCapabilities` tells `PublisherService` what your feed supplies; **anything marked `false` is automatically served by the built-in RPC client**:

```rust
pub struct ChainFeedCapabilities {
    pub provides_heads: bool,           // Emits ChainEvent::Block headers + baseFee
    pub provides_pool_events: bool,     // Includes PropAMM logs in Block.logs (else 1x getPoolData/block via RPC)
    pub provides_tx_receipts: bool,     // Emits ChainEvent::TxIncluded for tracked EOAs (else RPC receipt watcher)
    pub provides_account_updates: bool, // Emits ChainEvent::AccountUpdated (else periodic RPC sender sweep)
}
```

### Incremental Page 0 Updates & Safety Guarantees

When `provides_pool_events == true`, `prop_amm_core::chain_feed::apply_prop_amm_log` updates `DecodedPoolSnapshot` in **O(1)** for all hot-path events (`MakerPageUpdated` Lane 1 `pushPrices`, `MakerInventoryUpdated`, `MakerMultiplierUpdated`, `NativeBalanceCheckpoint`, `MakerWmonBalanceCheckpoint`, `TokenEnabledSet`, `PairEnabledSet`, `ShadowModeSet`, `Paused`, `TakerContractSet`, `DefenseConfigUpdated`).

On **any** rare/structural mutation (`MakerPageUpdated` Lane 2/4/8, `MakerTokenAddedDetails`, `MakerTokenRetired`, `MakerLendingExposureUpdated`, Neverland/Euler admin changes), **block-number gap**, **parent-hash mismatch (reorg / abandoned proposal)**, or explicit `ChainEvent::ResyncRequired`, `PublisherService` automatically performs a single atomic pinned `getPoolData(0, 20)` resnapshot so state can never drift.

---

## Option A: Plug In an In-Process Rust Listener (`ChannelChainFeed`)

```rust
use prop_amm_bot::chain_feed::ChannelChainFeed;
use prop_amm_bot::publisher::PublisherService;
use prop_amm_bot::state::{OffchainShortStore, ValuationStore};
use prop_amm_core::chain_feed::{ChainEvent, ChainFeedCapabilities};
use prop_amm_core::config::BotConfig;

let cfg = BotConfig::load("config/my_pool.toml".as_ref())?;
let (tx, feed) = ChannelChainFeed::new(
    "my-monad-exec-events",
    ChainFeedCapabilities::full_exec_events(),
    256,
);

// Spawn your own execution-events / WebSocket / IPC listener pushing `ChainEvent` into `tx`:
tokio::spawn(async move {
    // On BlockStart/BlockEnd -> tx.send(ChainEvent::Block { head, logs, snapshot: None }).await
    // On TxnEnd (for tracked senders) -> tx.send(ChainEvent::TxIncluded(inc)).await
    // On ring overrun / gap -> tx.send(ChainEvent::ResyncRequired { reason }).await
    let _ = tx;
});

let service = PublisherService::new(cfg, ValuationStore::new(), OffchainShortStore::new())?
    .with_chain_feed(Box::new(feed));
```

For tighter integration (e.g., receiving `ctx.prop_amm` and `ctx.tracked_senders` automatically at startup), implement the 3-method `ChainFeed` trait directly.

---

## Option B: Plug In Any External Execution-Events Sidecar Over NATS

Enable `[chain.exec_events]` in your TOML config:

```toml
[chain.exec_events]
enabled = true
# Defaults to `monte.nats_addr` if omitted:
nats_addr = "127.0.0.1:4222"
subjects = ["prop_amm.chain_events.>"]
provides_pool_events = true
provides_tx_receipts = true
fallback_timeout_ms = 3000
```

Publish any of these tagged JSON envelopes (`"type"` discriminator; wei fields encoded as decimal or `0x`-hex strings to preserve exact `u128` precision):

```json
{
  "type": "block",
  "block_number": 42000,
  "block_hash": "0x...",
  "parent_hash": "0x...",
  "base_fee_wei": "50000000000",
  "logs": [
    {
      "address": "0xYOUR_PROP_AMM",
      "topics": ["0x..."],
      "data": "0x..."
    }
  ]
}
```

```json
{
  "type": "tx",
  "tx_hash": "0x...",
  "sender": "0xYOUR_UPDATER_EOA",
  "nonce": 19,
  "status": true,
  "block_number": 42000,
  "gas_used": 91234,
  "effective_gas_price": "55000000000",
  "logs": []
}
```

```json
{
  "type": "account",
  "address": "0xYOUR_UPDATER_EOA",
  "latest_nonce": 20,
  "pending_nonce": 20,
  "balance_wei": "44000000000000000000",
  "block_number": 42000
}
```

```json
{ "type": "resync", "reason": "event ring overrun" }
```

If your sidecar stops publishing for `fallback_timeout_ms` (default 3 seconds) or NATS disconnects, `prop-amm-bot` automatically fails over to `chain.rpc_urls` and returns to execution events automatically once messages resume.
