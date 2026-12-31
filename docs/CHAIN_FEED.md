# Pluggable Chain Ingestion (`ChainFeed`): RPC or Execution Events

[← Back to README](../README.md) · [All Docs](./README.md) · [Customizing Carlo](./CUSTOM_MODULES_GUIDE.md) · [Venue Models (`VENUES.md`)](./VENUES.md)

Carlo works out of the box with standard HTTP JSON-RPC (`RpcPollingChainFeed`), and lets you plug in a low-latency Monad execution-events listener — either in-process in Rust or over NATS JSON — with automatic HTTP RPC failover if the feed disconnects or goes silent.

---

## Three Infrastructure Setups

| Setup | Configuration | Steady-State Per-Block RPC | Automatic RPC Failover? |
| --- | --- | --- | --- |
| **1. HTTP JSON-RPC Only (Default)** | `[chain.exec_events].enabled = false` | `eth_getBlockByNumber` + `getPoolData(0, 20)` + receipt polling | Native RPC |
| **2. External Sidecar (NATS JSON)** | `[chain.exec_events].enabled = true` | **Zero** for routine blocks, pool updates, and tx receipts (RPC used only for cold-start, broadcast, rare structural resyncs, and views) | Yes (on disconnect or `fallback_timeout_ms`) |
| **3. In-Process Rust Listener** | `RuntimeBuilder::with_chain_feed(...)` | **Zero** for hot blocks, receipts, and idle senders (`provides_account_updates = true`) | Yes (on disconnect, channel close, or timeout) |

---

## Capability-Based Partial Feeds

Declare only the event classes your feed supplies via `ChainFeedCapabilities`. Anything set to `false` is handled automatically by Carlo's RPC client:

```rust
pub struct ChainFeedCapabilities {
    pub provides_heads: bool,           // ChainEvent::Block headers + baseFee
    pub provides_pool_events: bool,     // PropAMM logs in Block.logs (else 1x getPoolData/block)
    pub provides_tx_receipts: bool,     // ChainEvent::TxIncluded for tracked EOAs (else RPC receipt poll)
    pub provides_account_updates: bool, // ChainEvent::AccountUpdated (else periodic RPC sender sweep)
}
```

### How `ProposalTree` Handles Speculative Blocks & Rollbacks

Before a proposal arrives, receipts, account snapshots and transaction inclusions share one entry keyed by proposal identity. Overflow evicts that entry as a unit in first-arrival order. A rejected proposal ID and its block hash share one retention slot in the core and venue histories.

When `provides_pool_events == true`, `apply_prop_amm_log` updates each proposal's copy-on-write `Arc<DecodedPoolSnapshot>` in O(1) across routine lanes (`MakerPageUpdated` Lanes 1/2/4/8, inventory/multiplier/lending checkpoints, enablement/pause/shadow/defense flags):

- **Branch isolation:** Competing proposals at the same height (and pre-`BlockEnd` `TxnEnd` / `AccountUpdated` events tagged with `proposal_id`) mutate only their own overlay.
- **Exact rollback (`ProposalRejected`):** Prunes only the rejected branch and its descendants; late rejection of an old sibling never rolls back a valid canonical descendant.
- **Zero-RPC recovery:** Rolling back an active proposal or switching to a sibling immediately emits `Command::BumpEpoch` (cancelling `send_at`-held txs), rewinds `PublicationTracker`, and restores reverted EOA nonces from the surviving ancestor overlay.
- **Finality (`BlockFinalized`):** Commits the finalized node's overlays to the permanent baseline and prunes old forks.
- **Fail-closed resnapshot:** Rare structural mutations (token add/retire, lending admin changes, proxy `Upgraded`), uncached gaps, or `ResyncRequired` suspend trading (`is_chain_ready() == false`) until an epoch-matched background `getPoolData(0, 20)` arrives.

Optional early-consensus events (`BlockStart`, `BlockQc`, `StorageUpdated`) and timing fields (`proposal_id`, `round`, `proposer`, `proposal_epoch_ns`, `received_at`) are forwarded straight to `Strategy::on_event`. Custom Rust feeds can also override `ChainFeed::spawn_direct` to push straight into Core's high-priority lane with zero bridge task.

---

## Option A — In-Process Rust Listener (`ChannelChainFeed`)

```rust
use anyhow::Result;
use carlo_bot::chain_feed::ChannelChainFeed;
use carlo_bot::runtime::RuntimeBuilder;
use carlo_core::chain_feed::{ChainEvent, ChainFeedCapabilities};
use carlo_core::config::{BotConfig, ShadowMode};
use tokio::sync::watch;

async fn run_with_exec_events(shutdown_rx: watch::Receiver<bool>) -> Result<()> {
    let cfg = BotConfig::load("config/my_pool.toml".as_ref())?;
    let (tx, feed) = ChannelChainFeed::new(
        "my-monad-exec-events",
        ChainFeedCapabilities::full_exec_events(),
        256,
    );

    tokio::spawn(async move {
        // Push ChainEvent::Block, TxIncluded, AccountUpdated, ProposalRejected,
        // BlockFinalized, BlockStart, BlockQc, StorageUpdated, or ResyncRequired into `tx`.
        let _ = tx;
    });

    RuntimeBuilder::standard(cfg, Some(ShadowMode::Local))
        .with_chain_feed(Box::new(feed))
        .run(shutdown_rx)
        .await
}
```

Pass `None` instead of `Some(ShadowMode::Local)` to use `cfg.shadow.mode`. Implement the 3-method `ChainFeed` trait directly if you want automatic startup context (`ctx.prop_amm`, `ctx.tracked_senders`, `ctx.tracked_xstocks`).

### Venue Log Subscriptions & Default RPC Feed Limits

Attaching a `VenueStore` via `RuntimeBuilder::with_venue_store` does **not** subscribe the default `RpcPollingChainFeed` to arbitrary venue contract logs (`RpcPollingChainFeed` only reads block heads, `PropAMM` state/receipts, and xStock multiplier logs). When running a custom `ChainFeed` alongside `VenueStore`, build an owned pre-allocation log filter from `VenueStore::all_metadata()`, `subscribed_addresses()`, and `singleton_subscriptions()` before moving the store into `RuntimeBuilder`, while retaining unrelated required streams (`PropAMM`, tracked receipts, xStocks, and storage writes). See **[`VENUES.md`](./VENUES.md)** for the full filter rules, model capability matrix, and two-step runtime hydration guide.

### Event-Driven Rebasing xStock Tracking (Zero Periodic Polling)

Whenever rebasing xStock tokens (`is_rebasing = true`) are listed on `PropAMM` or configured in TOML, Carlo populates `ctx.tracked_xstocks` and tracks multiplier changes strictly via events (seeded once at startup and explicit recovery resnapshot, with zero periodic polling):

- **Execution-events feeds:** Forward `ChainEvent::StorageUpdated` for Backed storage slots `0x106` (`lastMultiplier`), `0x10b` (`newMultiplier`), and `0x10c` (`newMultiplierActivationTime`) on `ctx.tracked_xstocks` (covering both event-emitting and silent Backed implementations) and/or include `MultiplierScheduled(uint256,uint256)` / `MultiplierUpdated(uint256)` logs in `ChainEvent::Block { logs }`.
- **RPC polling / RPC fallback:** Automatically installs an EVM log filter (`eth_newFilter` + `eth_getFilterChanges`, falling back to ranged `eth_getLogs`) for `MultiplierScheduled` / `MultiplierUpdated` across all tracked rebasing xStocks.
- **Multiplier synchronization** starts when the live multiplier differs from the stored value. The default policy excludes the affected asset while the update is incomplete or the values disagree. A scheduled future change alone leaves both sides available. A confirmed sync is reconciled against the applied snapshot and a fresh valuation is needed after a rebase.

---

## Option B — External Execution-Events Sidecar Over NATS

Enable `[chain.exec_events]` in TOML:

```toml
[chain.exec_events]
enabled = true
nats_addr = "127.0.0.1:4222" # defaults to monte.nats_addr if omitted
subjects = ["prop_amm.chain_events.>"]
provides_pool_events = true
provides_tx_receipts = true
provides_account_updates = false
fallback_timeout_ms = 3000
```

Publish tagged JSON envelopes (`"type"` discriminator; encode wei fields as decimal or `0x`-hex strings for full `u128` precision):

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
  "logs": [{ "address": "0xYOUR_PROP_AMM", "topics": ["0x..."], "data": "0x..." }]
}
```

```json
{ "type": "proposal_rejected", "block_number": 42001, "block_hash": "0x...", "proposal_id": "0x...", "reason": "timeout certificate" }
```

```json
{ "type": "block_finalized", "block_number": 41998, "block_hash": "0x...", "proposal_id": "0x..." }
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
  "tx_index": 0,
  "gas_used": 91234,
  "effective_gas_price": "55000000000",
  "logs": [],
  "to": "0x...",
  "gas_limit": 120000,
  "max_fee_per_gas": "60000000000",
  "max_priority_fee_per_gas": "5000000000",
  "value_wei": "0",
  "input": "0x..."
}
```

The `to`, `gas_limit`, `max_fee_per_gas`, `max_priority_fee_per_gas`, `value_wei`, and `input` fields are all optional and default to `None` when omitted. On `ChainTxInclusion`, `gas_limit` stays inline for gas accounting (`billed_gas()`), while the remaining five fields live behind `metadata: Option<Arc<ChainTxMetadata>>` so receipt-only feeds allocate nothing and avoid inflating unrelated `Event` variants.

Every non-rejected execution-event transaction (both tracked and third-party) triggers `Strategy::on_tx_observed` immediately in feed arrival order (explicitly speculative — correlate by `proposal_id` and `tx_index`, and discard rejected proposals in `on_proposal_rejected`). Non-tracked senders skip `ProposalTree`, `SenderPool`, and `buffered_inclusions`; `Strategy::on_tx_included` fires strictly for reconciled tracked transactions in active-branch order.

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

```json
{ "type": "resync", "reason": "event ring overrun" }
```

Optional `"type": "block_start"`, `"type": "block_qc"`, and `"type": "storage"` envelopes are also decoded automatically. If the sidecar goes silent for `fallback_timeout_ms` (default 3s) or NATS disconnects, Carlo switches to `chain.rpc_urls` and returns to execution events automatically when messages resume.
