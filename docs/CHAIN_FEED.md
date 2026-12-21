# Pluggable Chain Ingestion (`ChainFeed`): Execution Events or RPC

Carlo's `carlo-bot` and `carlo-inprocess` binaries decouple chain state ingestion from trading logic behind a minimal [`ChainFeed`](../crates/carlo-bot/src/chain_feed.rs) interface feeding into Core's first-class [`ProposalTree`](../crates/carlo-core/src/proposal_tree.rs) DAG. You can run on **hosted HTTP JSON-RPC alone** (default) or plug in **any custom Monad execution-events listener** — with automatic, zero-downtime fallback to HTTP JSON-RPC if your execution-events feed disconnects or goes silent.

---

## Three Supported Infrastructure Setups

| Setup | How It Plugs In | Per-Block RPC Traffic | Automatic RPC Fallback? |
| --- | --- | --- | --- |
| **1. Hosted / Node RPC Only (Default)** | Leave `[chain.exec_events].enabled = false` (uses `RpcPollingChainFeed`). | 1× `eth_getBlockByNumber` + 1× pinned `getPoolData(0, 20)` per block + receipt polling | Native RPC |
| **2. Out-of-Process Execution-Events Sidecar (NATS JSON)** | Set `[chain.exec_events].enabled = true` and publish tagged JSON envelopes from any Rust/Go/C++/Python sidecar (e.g. reading `monad-event-ring` / `monad-exec-events`). | **Zero** on steady-state blocks (Lanes 1/2/4/8, lending exposure, swaps, inventory/multiplier checkpoints) and tx confirmations; RPC used only for cold-start, `eth_sendRawTransaction` (unless using a custom `TxTransport`), rare structural admin/upgrade resyncs (off-loop), and optional `eth_call` views | **Yes** (instant on disconnect or after `fallback_timeout_ms`) |
| **3. In-Process Rust Execution-Events Listener** | Call `RuntimeBuilder::with_chain_feed(Box::new(feed))` (or `InProcessApp::with_runtime_customizer`) using `ChannelChainFeed` or a custom `impl ChainFeed`. | **Zero** on ordinary hot blocks, tx confirmations, and steady-state idle senders (when `provides_account_updates = true`) | **Yes** (instant on `Disconnected` / channel close / `fallback_timeout_ms`) |

---

## Capability-Based Partial Feeds

Not every custom feed emits all event classes. `ChainFeedCapabilities` tells `EngineCore` what your feed supplies; **anything marked `false` is automatically served by the built-in RPC client**:

```rust
pub struct ChainFeedCapabilities {
    pub provides_heads: bool,           // Emits ChainEvent::Block headers + baseFee
    pub provides_pool_events: bool,     // Includes PropAMM logs in Block.logs (else 1x getPoolData/block via RPC)
    pub provides_tx_receipts: bool,     // Emits ChainEvent::TxIncluded for tracked EOAs (else RPC receipt watcher)
    pub provides_account_updates: bool, // Emits ChainEvent::AccountUpdated (else periodic RPC sender sweep)
}
```

### `ProposalTree` DAG, Incremental Page 0 Updates & Rollback Guarantees

When `provides_pool_events == true`, `carlo_core::chain_feed::apply_prop_amm_log` updates each proposal node's CoW `Arc<DecodedPoolSnapshot>` in **O(1)** (zero HTTP RPC calls) across **all** routine publication lanes and checkpoints:
- `MakerPageUpdated` **Lane 1** (`pushPrices`), **Lane 2** (`pushRiskParams`), **Lane 4** (`pushWrapperParams`), and **Lane 8** (`setInventoryCaps`)
- `MakerLendingExposureUpdated`, `MakerInventoryUpdated`, `MakerMultiplierUpdated`, `NativeBalanceCheckpoint`, `MakerWmonBalanceCheckpoint`
- `TokenEnabledSet`, `PairEnabledSet`, `ShadowModeSet`, `Paused`, `TakerContractSet`, `DefenseConfigUpdated`

Every proposal node in `ProposalTree` stores `{ key, parent_key, head, Arc<DecodedPoolSnapshot>, Arc<BTreeMap<Address, SenderProposalOverlay>>, highest_applied_price_seq }`:

- **Sibling isolation:** Concurrent proposals at the same height (or pre-`BlockEnd` `TxnEnd` inclusions tagged with `proposal_id`) mutate **only** their own CoW overlay — parent and sibling proposals remain untouched.
- **Exact lineage rollback (`ChainEvent::ProposalRejected`):** Walks `parent_key` + `proposal_id` to prune **only** the rejected branch and its descendants. A late rejection of a superseded sibling never rolls back an unaffected canonical descendant.
- **Zero-RPC active-branch & direct-reorg recovery:** Rolling back an active proposal (or switching directly to a sibling branch) immediately emits `Command::BumpEpoch` (aborting any `send_at`-held transactions in `TxBroadcaster`), rewinds `PublicationTracker`, and restores reverted EOA nonces/balances directly from the surviving ancestor's `SenderProposalOverlay` with **zero RPC calls** (falling back to RPC only if no ancestor overlay exists).
- **Finality pruning (`ChainEvent::BlockFinalized`):** Commits the finalized node's sender overlays into `ProposalTree`'s permanent baseline and prunes obsolete forks.
- **Fail-closed background resnapshot:** On rare structural/admin mutations (`MakerTokenAddedDetails`, `MakerTokenRetired`, Neverland/Euler admin changes, `Upgraded`), uncached block gaps, or `ChainEvent::ResyncRequired`, Core sets `is_chain_ready() == false` (suspending trading), bumps `chain_epoch`, and requests an off-loop epoch-fenced `getPoolData(0, 20)` resnapshot (discarding delayed responses from superseded epochs and coalescing the latest pending refresh).
- **Zero steady-state idle sender RPC:** When `provides_account_updates == true` and the feed is healthy, periodic idle-sender RPC polling is suppressed completely.

`ChainBlockHead` carries optional consensus timing metadata (`proposal_id`, `timestamp`, `round`, `proposer`, `proposal_epoch_ns`, `received_at`), and `ChainTxInclusion` carries optional `proposal_id` and `tx_index` for pre-`BlockEnd` transaction-end correlation.

Additional low-latency `ChainEvent` variants supported for custom execution-events listeners:
- `ChainEvent::BlockStart(ChainBlockHead)` — early consensus proposal start forwarded straight to `Strategy::on_event` before block execution finishes.
- `ChainEvent::BlockQc { block_number, block_id, round, epoch }` — consensus quorum certificate notification.
- `ChainEvent::StorageUpdated { block_number, proposal_id, address, slot, value, tx_index }` — tracked storage write delta for external contracts.
- `ChainEvent::AccountUpdated { snapshot, proposal_id }` — proposal-scoped account updates stay isolated in `ProposalTree` until their proposal becomes active.

Custom in-process feeds can also override `ChainFeed::spawn_direct(...)` to push `Event::Chain` straight into Core's lock-free high-priority `EventSender` lane with zero intermediate async bridge task.

---

## Option A: Plug In an In-Process Rust Listener (`ChannelChainFeed`)

```rust
use carlo_bot::chain_feed::ChannelChainFeed;
use carlo_bot::runtime::RuntimeBuilder;
use carlo_core::chain_feed::{ChainEvent, ChainFeedCapabilities};
use carlo_core::config::{BotConfig, ShadowMode};

let cfg = BotConfig::load("config/my_pool.toml".as_ref())?;
let (tx, feed) = ChannelChainFeed::new(
    "my-monad-exec-events",
    ChainFeedCapabilities::full_exec_events(),
    256,
);

// Spawn your execution-events / WebSocket / IPC listener pushing `ChainEvent` into `tx`:
tokio::spawn(async move {
    // BlockStart/BlockEnd -> tx.send(ChainEvent::Block { head, logs, snapshot: None }).await
    // TxnEnd (tracked EOAs) -> tx.send(ChainEvent::TxIncluded(inc)).await
    // ProposalRejected -> tx.send(ChainEvent::ProposalRejected { ... }).await
    // BlockFinalized -> tx.send(ChainEvent::BlockFinalized { ... }).await
    // Ring overrun / gap -> tx.send(ChainEvent::ResyncRequired { reason }).await
    let _ = tx;
});

RuntimeBuilder::standard(cfg, ShadowMode::Off)
    .with_chain_feed(Box::new(feed))
    .run(shutdown_rx)
    .await?;
```

For tighter integration (receiving `ctx.prop_amm` and `ctx.tracked_senders` automatically at startup), implement the 3-method `ChainFeed` trait directly.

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
provides_account_updates = false
fallback_timeout_ms = 3000
```

Publish any of these tagged JSON envelopes (`"type"` discriminator; wei fields encoded as decimal or `0x`-hex strings to preserve exact `u128` precision):

```json
{
  "type": "block",
  "block_number": 42000,
  "block_hash": "0x...",
  "parent_hash": "0x...",
  "proposal_id": "0x...",
  "base_fee_wei": "50000000000",
  "round": 77,
  "proposer": "0x...",
  "proposal_epoch_ns": 1700000000000000000,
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
  "type": "proposal_rejected",
  "block_number": 42001,
  "block_hash": "0x...",
  "proposal_id": "0x...",
  "reason": "timeout certificate"
}
```

```json
{
  "type": "block_finalized",
  "block_number": 41998,
  "block_hash": "0x...",
  "proposal_id": "0x..."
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
  "proposal_id": "0x...",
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
  "block_number": 42000,
  "proposal_id": "0x..."
}
```

Optional early-consensus & storage envelopes (`"type": "block_start"`, `"type": "block_qc"`, and `"type": "storage"`) are also decoded automatically when emitted by your sidecar.

```json
{ "type": "resync", "reason": "event ring overrun" }
```

If your sidecar stops publishing for `fallback_timeout_ms` (default 3 seconds) or NATS disconnects, Carlo automatically fails over to `chain.rpc_urls` and returns to execution events automatically once messages resume.
