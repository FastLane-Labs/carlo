//! Pluggable chain-state ingestion layer (`ChainFeed`) supporting BOTH:
//! 1. **Built-in HTTP JSON-RPC polling** (`RpcPollingChainFeed`, default — zero node required).
//! 2. **Arbitrary in-process Rust execution-events listeners** via the `ChainFeed` trait or
//!    `ChannelChainFeed` (plug in `monad-event-ring` / `monad-exec-events`, WebSocket `newHeads`,
//!    or any custom listener in ~10 lines of Rust).
//! 3. **Out-of-process execution-events relays over NATS** (`NatsExecEventsFeed`, configured under
//!    `[chain.exec_events]`) using a simple tagged JSON envelope so any Go/Rust/C++ sidecar works.
//!
//! Any capability not supplied by a custom `ChainFeed` (or whenever an external feed disconnects
//! or goes silent past `fallback_timeout_ms`) is fulfilled automatically by Carlo's
//! built-in HTTP JSON-RPC fallback path.

use crate::protocol::Event;
use crate::rpc::RpcClient;
use crate::runtime::EventSender;
use anyhow::{Context, Result, anyhow, bail};
use carlo_core::chain_feed::{
    ChainBlockHead, ChainEvent, ChainFeedCapabilities, ChainLog, ChainTxInclusion, ChainTxMetadata,
};
use carlo_core::sender_pool::SenderAccountSnapshot;
use carlo_core::snapshot::DecodedPoolSnapshot;
use carlo_core::wire::parse_address;
use carlo_core::xstock::xstock_multiplier_log_topics;
use serde::Deserialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tracing::{info, warn};

/// Runtime context supplied when [`crate::runtime::RuntimeBuilder`] spawns a `ChainFeed`.
#[derive(Clone, Debug)]
pub struct ChainFeedContext {
    pub chain_id: u64,
    pub prop_amm: [u8; 20],
    /// Public addresses of our rotating updater EOAs (so an execution-events feed can filter
    /// `TxnEnd` / `AccountUpdated` events to only our tracked senders).
    pub tracked_senders: Vec<[u8; 20]>,
    /// Contract addresses of actively listed/configured rebasing xStocks so execution-events
    /// feeds can subscribe to their storage slots (`0x106`/`0x10b`/`0x10c`) and RPC feeds can
    /// install an EVM log event filter (`MultiplierScheduled` / `MultiplierUpdated`).
    pub tracked_xstocks: Vec<[u8; 20]>,
    pub initial_head: ChainBlockHead,
    /// True when running `--shadow-mode local` against a zero `prop_amm_address` (synthetic sandbox).
    pub synthetic_local: bool,
    pub offline_clock: bool,
    pub block_time_ms: u64,
}

/// Pluggable chain-event source for Carlo's deterministic runtime.
///
/// Implement this trait (or wrap a channel with [`ChannelChainFeed`]) to plug any execution-events
/// listener into `carlo-bot` or `carlo-inprocess`.
///
/// When attaching a [`carlo_venues::VenueStore`] via
/// [`crate::runtime::RuntimeBuilder::with_venue_store`], feeds can inspect
/// [`carlo_venues::VenueStore::all_metadata`],
/// [`carlo_venues::VenueStore::subscribed_addresses`], and
/// [`carlo_venues::VenueStore::singleton_subscriptions`] during startup setup to build an owned
/// pre-allocation log filter (while retaining unrelated streams such as `PropAMM` events, tracked
/// receipts, and storage updates) before moving the store into the builder.
///
/// # Mid-block transaction ordering guarantee
///
/// When mid-block venue overlays (`with_venue_mid_block_tx_logs(true)`) are enabled, the feed or
/// execution-event decoder owns assembling raw interleaved records and MUST emit
/// [`ChainEvent::TxIncluded`] per `proposal_id` in non-decreasing `tx_index` order (sparse indices
/// such as `1` then `3` are supported; exact duplicates are ignored idempotently). A backward
/// `tx_index` regression invalidates that proposal's speculative mid-block preview fail-closed
/// until authoritative `ChainEvent::Block` recovery.
pub trait ChainFeed: Send + 'static {
    /// Human-readable backend name for startup telemetry.
    fn name(&self) -> &'static str;

    /// Declares which event classes this feed emits natively.
    /// Any `false` field is automatically handled via HTTP JSON-RPC.
    fn capabilities(&self) -> ChainFeedCapabilities;
    fn is_rpc_primary(&self) -> bool {
        false
    }

    /// Spawns the feed's background producer and returns an `mpsc::Receiver<ChainEvent>`.
    fn spawn(
        self: Box<Self>,
        ctx: ChainFeedContext,
        shutdown: watch::Receiver<bool>,
    ) -> mpsc::Receiver<ChainEvent>;

    /// Optional zero-hop fast path pushing [`Event::Chain`] directly into Core's priority
    /// [`EventSender`] (avoiding an intermediate Tokio channel hop).
    ///
    /// Implementations that override `spawn_direct` should update `last_block_ms` (via
    /// `Ordering::Release`) and clear `primary_disconnected` ONLY when a completed `ChainEvent::Block`
    /// arrives (not `BlockStart` alone), so a stalled stream emitting starts without completed
    /// blocks still triggers Carlo's automatic RPC fallback watchdog. The default implementation
    /// bridges [`Self::spawn`] cleanly for full compatibility.
    fn spawn_direct(
        self: Box<Self>,
        ctx: ChainFeedContext,
        event_tx: EventSender,
        last_block_ms: Arc<AtomicU64>,
        primary_disconnected: Arc<std::sync::atomic::AtomicBool>,
        shutdown: watch::Receiver<bool>,
    ) {
        let is_rpc_primary = self.is_rpc_primary();
        let mut rx = self.spawn(ctx, shutdown.clone());
        let mut sd = shutdown;
        let epoch_origin = Instant::now();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = sd.changed() => if *sd.borrow() { break; },
                    maybe_ev = rx.recv() => {
                        match maybe_ev {
                            Some(ev) => {
                                if matches!(ev, ChainEvent::Block { .. }) {
                                    let ms = epoch_origin.elapsed().as_millis() as u64;
                                    last_block_ms.store(ms.max(1), Ordering::Release);
                                    primary_disconnected.store(false, Ordering::Release);
                                } else if matches!(ev, ChainEvent::Disconnected { .. }) {
                                    primary_disconnected.store(true, Ordering::Release);
                                }
                                tokio::select! {
                                    biased;
                                    _ = sd.changed() => if *sd.borrow() { break; },
                                    sent = event_tx.send_high_async(Event::Chain {
                                        event: ev,
                                        from_fallback: false,
                                    }) => if !sent { break; },
                                }
                            }
                            None => {
                                if !is_rpc_primary {
                                    primary_disconnected.store(true, Ordering::Release);
                                    tokio::select! {
                                        biased;
                                        _ = sd.changed() => {}
                                        _ = event_tx.send_high_async(Event::Chain {
                                            event: ChainEvent::Disconnected {
                                                reason: "primary chain feed channel closed".to_owned(),
                                            },
                                            from_fallback: true,
                                        }) => {}
                                    }
                                }
                                break;
                            }
                        }
                    }
                }
            }
        });
    }
}

// -----------------------------------------------------------------------------
// 1. `ChannelChainFeed` — Zero-Boilerplate Adapter for Custom Rust Listeners
// -----------------------------------------------------------------------------

/// Ready-made `ChainFeed` backed by a `tokio::sync::mpsc` channel.
///
/// Ideal for embedding Carlo alongside any custom in-process Rust execution-events
/// listener (such as `monad-event-ring` / `monad-exec-events` or a custom WebSocket consumer):
///
/// ```ignore
/// let (tx, feed) = ChannelChainFeed::new(
///     "monad-exec-events",
///     ChainFeedCapabilities::full_exec_events(),
///     256,
/// );
/// // Spawn your listener pushing `ChainEvent::Block` / `ChainEvent::TxIncluded` into `tx`...
/// RuntimeBuilder::standard(cfg, Some(ShadowMode::Local))
///     .with_chain_feed(Box::new(feed))
///     .run(shutdown_rx)
///     .await?;
/// ```
pub struct ChannelChainFeed {
    name: &'static str,
    capabilities: ChainFeedCapabilities,
    rx: mpsc::Receiver<ChainEvent>,
}

impl ChannelChainFeed {
    pub fn new(
        name: &'static str,
        capabilities: ChainFeedCapabilities,
        capacity: usize,
    ) -> (mpsc::Sender<ChainEvent>, Self) {
        let (tx, rx) = mpsc::channel(capacity.max(16));
        (
            tx,
            Self {
                name,
                capabilities,
                rx,
            },
        )
    }
}

impl ChainFeed for ChannelChainFeed {
    fn name(&self) -> &'static str {
        self.name
    }

    fn capabilities(&self) -> ChainFeedCapabilities {
        self.capabilities
    }

    fn spawn(
        self: Box<Self>,
        _ctx: ChainFeedContext,
        _shutdown: watch::Receiver<bool>,
    ) -> mpsc::Receiver<ChainEvent> {
        self.rx
    }
}

// -----------------------------------------------------------------------------
// 2. `RpcPollingChainFeed` — Default Built-In HTTP JSON-RPC Polling Feed
// -----------------------------------------------------------------------------

/// Stateful EVM log event filter for rebasing xStock multiplier events (`eth_newFilter` +
/// `eth_getFilterChanges`), falling back automatically to ranged `eth_getLogs` if a stateless
/// RPC endpoint rejects `eth_newFilter` or drops an expired filter.
pub(crate) struct XStockRpcLogFilter {
    addresses: Vec<[u8; 20]>,
    topics0: [[u8; 32]; 2],
    filter_id: Option<String>,
    stateful_supported: bool,
}

impl XStockRpcLogFilter {
    pub(crate) fn new(addresses: Vec<[u8; 20]>) -> Self {
        Self {
            addresses,
            topics0: xstock_multiplier_log_topics(),
            filter_id: None,
            stateful_supported: true,
        }
    }

    /// Automatically adds any newly listed rebasing xStock discovered in `snap` and forces a
    /// filter reinstall so active xStocks are always monitored.
    pub(crate) fn sync_addresses_from_snapshot(&mut self, snap: &DecodedPoolSnapshot) {
        let mut added = false;
        for tok in &snap.tokens {
            if tok.is_rebasing && !self.addresses.contains(&tok.address) {
                self.addresses.push(tok.address);
                added = true;
            }
        }
        if added {
            self.filter_id = None;
        }
    }

    pub(crate) async fn poll_range(
        &mut self,
        rpc: &RpcClient,
        from_block: u64,
        to_block: u64,
    ) -> Vec<ChainLog> {
        if self.addresses.is_empty() || from_block > to_block {
            return Vec::new();
        }
        if self.stateful_supported {
            if let Some(id) = self.filter_id.as_deref() {
                match rpc.get_filter_changes(id).await {
                    Ok(logs) => return logs,
                    Err(err) => {
                        warn!(
                            error = %err,
                            from_block,
                            to_block,
                            "eth_getFilterChanges failed for xStock log filter; catching up via eth_getLogs and reinstalling"
                        );
                        self.filter_id = None;
                    }
                }
            }
            let (logs_res, filter_res) = tokio::join!(
                rpc.get_logs_range(&self.addresses, &self.topics0, from_block, to_block),
                rpc.new_log_filter(&self.addresses, &self.topics0, to_block.saturating_add(1)),
            );
            let logs = match logs_res {
                Ok(logs) => logs,
                Err(err) => {
                    warn!(
                        error = %err,
                        from_block,
                        to_block,
                        "eth_getLogs catch-up failed for xStock multiplier log filter"
                    );
                    Vec::new()
                }
            };
            match filter_res {
                Ok(id) => self.filter_id = Some(id),
                Err(err) => {
                    warn!(
                        error = %err,
                        "eth_newFilter unavailable for xStock log filter; falling back to eth_getLogs"
                    );
                    self.stateful_supported = false;
                }
            }
            return logs;
        }
        match rpc
            .get_logs_range(&self.addresses, &self.topics0, from_block, to_block)
            .await
        {
            Ok(logs) => logs,
            Err(err) => {
                warn!(
                    error = %err,
                    from_block,
                    to_block,
                    "eth_getLogs failed for xStock multiplier log filter"
                );
                Vec::new()
            }
        }
    }
}

/// Built-in HTTP JSON-RPC polling feed (default when no execution-events feed is configured).
/// Polls `eth_getBlockByNumber("latest")`, performs one atomic pinned `getPoolData(0, 20)`
/// call per new block, and listens for rebasing xStock multiplier logs via an EVM log filter.
pub struct RpcPollingChainFeed {
    rpc: RpcClient,
    head_poll_ms: u64,
    prop_amm_bootstrap: bool,
}

impl RpcPollingChainFeed {
    pub fn new(rpc: RpcClient, head_poll_ms: u64) -> Result<Self> {
        if head_poll_ms == 0 {
            bail!("active chain.head_poll_ms must be positive");
        }
        Ok(Self {
            rpc,
            head_poll_ms,
            prop_amm_bootstrap: true,
        })
    }

    /// Configures whether this poller fetches `PropAMM.getPoolData(0, 20)` on every new block
    /// (`true`, default) or emits heads-only blocks (`false`, for non-`PropAMM` deployments).
    pub fn with_prop_amm_bootstrap(mut self, enabled: bool) -> Self {
        self.prop_amm_bootstrap = enabled;
        self
    }
}

impl ChainFeed for RpcPollingChainFeed {
    fn name(&self) -> &'static str {
        "rpc-polling"
    }

    fn is_rpc_primary(&self) -> bool {
        true
    }
    fn capabilities(&self) -> ChainFeedCapabilities {
        ChainFeedCapabilities::rpc_polling()
    }

    fn spawn(
        self: Box<Self>,
        ctx: ChainFeedContext,
        mut shutdown: watch::Receiver<bool>,
    ) -> mpsc::Receiver<ChainEvent> {
        let (tx, rx) = mpsc::channel(64);
        let rpc = self.rpc;
        let poll_ms = self.head_poll_ms;
        let prop_amm_bootstrap = self.prop_amm_bootstrap;

        tokio::spawn(async move {
            let mut last_block = ctx.initial_head.block_number;
            let mut ticker = tokio::time::interval(Duration::from_millis(poll_ms));
            let mut synthetic_last = Instant::now();
            let block_time = Duration::from_millis(ctx.block_time_ms);
            let mut xstock_filter = XStockRpcLogFilter::new(ctx.tracked_xstocks.clone());

            loop {
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = ticker.tick() => {
                        if ctx.synthetic_local && ctx.offline_clock {
                            if synthetic_last.elapsed() >= block_time {
                                synthetic_last = Instant::now();
                                last_block = last_block.saturating_add(1);
                                let head = ChainBlockHead::new(
                                    last_block,
                                    [0u8; 32],
                                    None,
                                    ctx.initial_head.base_fee_wei,
                                );
                                if tx.send(ChainEvent::Block { head, logs: Vec::new(), snapshot: None }).await.is_err() {
                                    break;
                                }
                            }
                            continue;
                        }

                        match rpc.latest_block_head().await {
                            Ok(next) => {
                                if next.block_number <= last_block {
                                    continue;
                                }
                                let mut head = ChainBlockHead::new(
                                    next.block_number,
                                    next.block_hash,
                                    None,
                                    next.base_fee_wei,
                                );
                                head.timestamp = next.timestamp;
                                if ctx.synthetic_local || !prop_amm_bootstrap {
                                    last_block = next.block_number;
                                    if tx.send(ChainEvent::Block { head, logs: Vec::new(), snapshot: None }).await.is_err() {
                                        break;
                                    }
                                    continue;
                                }
                                let from_block = last_block.saturating_add(1);
                                match rpc.read_prop_amm_state_at(ctx.prop_amm, &next.block_tag()).await {
                                    Ok(snap) => {
                                        xstock_filter.sync_addresses_from_snapshot(&snap);
                                        let logs = xstock_filter
                                            .poll_range(&rpc, from_block, next.block_number)
                                            .await;
                                        last_block = next.block_number;
                                        if tx.send(ChainEvent::Block {
                                            head,
                                            logs,
                                            snapshot: Some(Box::new(snap)),
                                        }).await.is_err() {
                                            break;
                                        }
                                    }
                                    Err(err) => {
                                        warn!(
                                            block = next.block_number,
                                            error = %err,
                                            "atomic getPoolData refresh failed in RpcPollingChainFeed"
                                        );
                                    }
                                }
                            }
                            Err(err) => warn!(error = %err, "head poll failed in RpcPollingChainFeed"),
                        }
                    }
                }
            }
        });

        rx
    }
}

// -----------------------------------------------------------------------------
// 3. `NatsExecEventsFeed` — Optional Out-of-Process Execution Events Relay (JSON/NATS)
// -----------------------------------------------------------------------------

/// Lightweight Core NATS subscriber that ingests tagged JSON execution-events envelopes from ANY
/// external sidecar (Rust, Go, C++, Python) with zero extra dependencies.
pub struct NatsExecEventsFeed {
    nats_addr: String,
    subjects: Vec<String>,
    capabilities: ChainFeedCapabilities,
}

impl NatsExecEventsFeed {
    pub fn new(nats_addr: String, subjects: Vec<String>, capabilities: ChainFeedCapabilities) -> Self {
        Self {
            nats_addr,
            subjects,
            capabilities,
        }
    }
}

impl ChainFeed for NatsExecEventsFeed {
    fn name(&self) -> &'static str {
        "nats-exec-events"
    }

    fn capabilities(&self) -> ChainFeedCapabilities {
        self.capabilities
    }

    fn spawn(
        self: Box<Self>,
        _ctx: ChainFeedContext,
        mut shutdown: watch::Receiver<bool>,
    ) -> mpsc::Receiver<ChainEvent> {
        let (tx, rx) = mpsc::channel(256);
        let addr = self.nats_addr;
        let subjects = self.subjects;

        tokio::spawn(async move {
            loop {
                if *shutdown.borrow() {
                    break;
                }
                match run_nats_exec_session(&addr, &subjects, &tx, &mut shutdown).await {
                    Ok(()) => break,
                    Err(err) => {
                        let redacted = crate::monte_nats::redact_nats_addr(&addr);
                        let reason = format!("exec-events NATS error: {err}");
                        warn!(addr = %redacted, error = %err, "exec-events NATS disconnected; triggering RPC fallback and reconnecting");
                        if tx.send(ChainEvent::Disconnected { reason }).await.is_err() {
                            break;
                        }
                    }
                }
                tokio::select! {
                    _ = shutdown.changed() => break,
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        });

        rx
    }
}

/// Tagged JSON schema accepted by `NatsExecEventsFeed` (uses explicit `"type"` discriminator —
/// never `#[serde(untagged)]` — so workspace `serde_json/arbitrary_precision` stays 100% safe).
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum WireExecEvent {
    Block {
        block_number: u64,
        #[serde(default)]
        block_hash: Option<String>,
        #[serde(default)]
        parent_hash: Option<String>,
        #[serde(default)]
        proposal_id: Option<String>,
        /// Decimal or `0x`-hex wei string (prevents JSON float/u64 precision loss).
        base_fee_wei: String,
        #[serde(default)]
        round: Option<u64>,
        #[serde(default)]
        proposer: Option<String>,
        #[serde(default)]
        timestamp: Option<u64>,
        #[serde(default)]
        proposal_epoch_ns: Option<u64>,
        #[serde(default)]
        logs: Vec<WireChainLog>,
    },
    BlockStart {
        block_number: u64,
        #[serde(default)]
        block_hash: Option<String>,
        #[serde(default)]
        parent_hash: Option<String>,
        #[serde(default)]
        proposal_id: Option<String>,
        /// Decimal or `0x`-hex wei string.
        base_fee_wei: String,
        #[serde(default)]
        round: Option<u64>,
        #[serde(default)]
        proposer: Option<String>,
        #[serde(default)]
        timestamp: Option<u64>,
        #[serde(default)]
        proposal_epoch_ns: Option<u64>,
    },
    BlockQc {
        block_number: u64,
        block_id: String,
        round: u64,
        epoch: u64,
    },
    ProposalRejected {
        block_number: u64,
        #[serde(default)]
        block_hash: Option<String>,
        #[serde(default)]
        proposal_id: Option<String>,
        #[serde(default)]
        reason: String,
    },
    BlockFinalized {
        block_number: u64,
        #[serde(default)]
        block_hash: Option<String>,
        #[serde(default)]
        proposal_id: Option<String>,
    },
    Tx {
        tx_hash: String,
        sender: String,
        nonce: u64,
        status: bool,
        block_number: u64,
        #[serde(default)]
        proposal_id: Option<String>,
        #[serde(default)]
        tx_index: Option<u32>,
        gas_used: u64,
        /// Decimal or `0x`-hex wei string.
        effective_gas_price: String,
        #[serde(default)]
        logs: Vec<WireChainLog>,
        #[serde(default)]
        to: Option<String>,
        #[serde(default)]
        gas_limit: Option<u64>,
        /// Optional decimal or `0x`-hex wei string.
        #[serde(default)]
        max_fee_per_gas: Option<String>,
        /// Optional decimal or `0x`-hex wei string.
        #[serde(default)]
        max_priority_fee_per_gas: Option<String>,
        /// Optional decimal or `0x`-hex wei string.
        #[serde(default)]
        value_wei: Option<String>,
        /// Optional `0x`-hex calldata bytes.
        #[serde(default)]
        input: Option<String>,
    },
    Account {
        address: String,
        latest_nonce: u64,
        #[serde(default)]
        pending_nonce: Option<u64>,
        /// Decimal or `0x`-hex wei string.
        balance_wei: String,
        block_number: u64,
        #[serde(default)]
        proposal_id: Option<String>,
    },
    Storage {
        block_number: u64,
        #[serde(default)]
        proposal_id: Option<String>,
        #[serde(default)]
        tx_index: Option<u32>,
        address: String,
        slot: String,
        value: String,
    },
    Resync {
        #[serde(default)]
        reason: String,
    },
}

#[derive(Debug, Deserialize)]
struct WireChainLog {
    address: String,
    #[serde(default)]
    topics: Vec<String>,
    #[serde(default)]
    data: String,
}

/// Parses a single JSON execution-events envelope into a [`ChainEvent`].
pub fn parse_exec_event_json(payload: &[u8]) -> Result<ChainEvent> {
    let wire: WireExecEvent =
        serde_json::from_slice(payload).context("invalid exec-event JSON envelope")?;
    match wire {
        WireExecEvent::Block {
            block_number,
            block_hash,
            parent_hash,
            proposal_id,
            base_fee_wei,
            round,
            proposer,
            timestamp,
            proposal_epoch_ns,
            logs,
        } => {
            let block_hash = match block_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => parse_hex_32(h)?,
                _ => [0u8; 32],
            };
            let parent_hash = match parent_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let proposer = match proposer.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let base_fee_wei = parse_u128_str(&base_fee_wei)?;
            let mut decoded_logs = Vec::with_capacity(logs.len());
            for l in logs {
                decoded_logs.push(decode_wire_log(l)?);
            }
            Ok(ChainEvent::Block {
                head: ChainBlockHead {
                    block_number,
                    block_hash,
                    parent_hash,
                    proposal_id,
                    base_fee_wei,
                    round,
                    proposer,
                    timestamp,
                    proposal_epoch_ns,
                    received_at: Some(Instant::now()),
                },
                logs: decoded_logs,
                snapshot: None,
            })
        }
        WireExecEvent::BlockStart {
            block_number,
            block_hash,
            parent_hash,
            proposal_id,
            base_fee_wei,
            round,
            proposer,
            timestamp,
            proposal_epoch_ns,
        } => {
            let block_hash = match block_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => parse_hex_32(h)?,
                _ => [0u8; 32],
            };
            let parent_hash = match parent_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let proposer = match proposer.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            Ok(ChainEvent::BlockStart(ChainBlockHead {
                block_number,
                block_hash,
                parent_hash,
                proposal_id,
                base_fee_wei: parse_u128_str(&base_fee_wei)?,
                round,
                proposer,
                timestamp,
                proposal_epoch_ns,
                received_at: Some(Instant::now()),
            }))
        }
        WireExecEvent::BlockQc {
            block_number,
            block_id,
            round,
            epoch,
        } => Ok(ChainEvent::BlockQc {
            block_number,
            block_id: parse_hex_32(&block_id)?,
            round,
            epoch,
        }),
        WireExecEvent::ProposalRejected {
            block_number,
            block_hash,
            proposal_id,
            reason,
        } => {
            let block_hash = match block_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => parse_hex_32(h)?,
                _ => [0u8; 32],
            };
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            Ok(ChainEvent::ProposalRejected {
                block_number,
                block_hash,
                proposal_id,
                reason: if reason.is_empty() {
                    "proposal rejected".to_owned()
                } else {
                    reason
                },
            })
        }
        WireExecEvent::BlockFinalized {
            block_number,
            block_hash,
            proposal_id,
        } => {
            let block_hash = match block_hash.as_deref() {
                Some(h) if !h.trim().is_empty() => parse_hex_32(h)?,
                _ => [0u8; 32],
            };
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            Ok(ChainEvent::BlockFinalized {
                block_number,
                block_hash,
                proposal_id,
            })
        }
        WireExecEvent::Tx {
            tx_hash,
            sender,
            nonce,
            status,
            block_number,
            proposal_id,
            tx_index,
            gas_used,
            effective_gas_price,
            logs,
            to,
            gas_limit,
            max_fee_per_gas,
            max_priority_fee_per_gas,
            value_wei,
            input,
        } => {
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            let to = match to.as_deref() {
                Some(a) if !a.trim().is_empty() => Some(parse_address(a)?),
                _ => None,
            };
            let max_fee_per_gas = match max_fee_per_gas.as_deref() {
                Some(s) if !s.trim().is_empty() => Some(parse_u128_str(s)?),
                _ => None,
            };
            let max_priority_fee_per_gas = match max_priority_fee_per_gas.as_deref() {
                Some(s) if !s.trim().is_empty() => Some(parse_u128_str(s)?),
                _ => None,
            };
            let value_wei = match value_wei.as_deref() {
                Some(s) if !s.trim().is_empty() => Some(parse_u128_str(s)?),
                _ => None,
            };
            let input = match input.as_deref() {
                Some(s) => Some(parse_hex_bytes(s)?),
                None => None,
            };
            let mut decoded_logs = Vec::with_capacity(logs.len());
            for l in logs {
                decoded_logs.push(decode_wire_log(l)?);
            }
            let metadata = (to.is_some()
                || max_fee_per_gas.is_some()
                || max_priority_fee_per_gas.is_some()
                || value_wei.is_some()
                || input.is_some())
            .then(|| {
                Arc::new(ChainTxMetadata {
                    to,
                    max_fee_per_gas,
                    max_priority_fee_per_gas,
                    value_wei,
                    input,
                })
            });
            Ok(ChainEvent::TxIncluded(ChainTxInclusion {
                tx_hash: parse_hex_32(&tx_hash)?,
                sender: parse_address(&sender)?,
                nonce,
                status,
                block_number,
                proposal_id,
                tx_index,
                gas_used,
                effective_gas_price: parse_u128_str(&effective_gas_price)?,
                logs: decoded_logs,
                gas_limit,
                metadata,
            }))
        }
        WireExecEvent::Account {
            address,
            latest_nonce,
            pending_nonce,
            balance_wei,
            block_number,
            proposal_id,
        } => {
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            Ok(ChainEvent::AccountUpdated {
                snapshot: SenderAccountSnapshot {
                    address: parse_address(&address)?,
                    latest_nonce,
                    pending_nonce: pending_nonce.unwrap_or(latest_nonce),
                    balance_wei: parse_u128_str(&balance_wei)?,
                    block_number,
                },
                proposal_id,
            })
        }
        WireExecEvent::Storage {
            block_number,
            proposal_id,
            tx_index,
            address,
            slot,
            value,
        } => {
            let proposal_id = match proposal_id.as_deref() {
                Some(h) if !h.trim().is_empty() => Some(parse_hex_32(h)?),
                _ => None,
            };
            Ok(ChainEvent::StorageUpdated {
                block_number,
                proposal_id,
                tx_index,
                address: parse_address(&address)?,
                slot: parse_hex_32(&slot)?,
                value: parse_hex_32(&value)?,
            })
        }
        WireExecEvent::Resync { reason } => Ok(ChainEvent::ResyncRequired {
            reason: if reason.is_empty() {
                "external feed requested resync".to_owned()
            } else {
                reason
            },
        }),
    }
}

fn decode_wire_log(w: WireChainLog) -> Result<ChainLog> {
    let address = parse_address(&w.address)?;
    let mut topics = Vec::with_capacity(w.topics.len());
    for t in &w.topics {
        topics.push(parse_hex_32(t)?);
    }
    let data = parse_hex_bytes(&w.data)?;
    Ok(ChainLog {
        address,
        topics,
        data,
    })
}

fn parse_u128_str(s: &str) -> Result<u128> {
    let t = s.trim();
    if let Some(hex_s) = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")) {
        if hex_s.is_empty() {
            return Ok(0);
        }
        u128::from_str_radix(hex_s, 16).with_context(|| format!("invalid hex u128: {s}"))
    } else {
        t.parse::<u128>()
            .with_context(|| format!("invalid decimal u128: {s}"))
    }
}

fn parse_hex_bytes(s: &str) -> Result<Vec<u8>> {
    let t = s.trim();
    let stripped = t.strip_prefix("0x").or_else(|| t.strip_prefix("0X")).unwrap_or(t);
    if stripped.is_empty() {
        return Ok(Vec::new());
    }
    hex::decode(stripped).with_context(|| format!("invalid hex bytes: {s}"))
}

fn parse_hex_32(s: &str) -> Result<[u8; 32]> {
    let raw = parse_hex_bytes(s)?;
    if raw.len() != 32 {
        bail!("expected 32-byte hex hash, got {} bytes ({s})", raw.len());
    }
    let mut out = [0u8; 32];
    out.copy_from_slice(&raw);
    Ok(out)
}

async fn run_nats_exec_session(
    addr: &str,
    subjects: &[String],
    tx: &mpsc::Sender<ChainEvent>,
    shutdown: &mut watch::Receiver<bool>,
) -> Result<()> {
    let endpoint = crate::monte_nats::parse_nats_endpoint(addr)?;
    let stream = TcpStream::connect(&endpoint.host)
        .await
        .with_context(|| {
            format!(
                "failed to connect to exec-events NATS at {}",
                endpoint.redacted
            )
        })?;
    stream.set_nodelay(true)?;
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    crate::monte_nats::complete_nats_connect_handshake(
        &mut reader,
        &mut write_half,
        &endpoint,
        "prop-amm-exec-events",
    )
    .await?;
    for (idx, subj) in subjects.iter().enumerate() {
        write_half
            .write_all(format!("SUB {subj} {}\r\n", idx + 1).as_bytes())
            .await?;
    }
    write_half.flush().await?;
    info!(
        host = %endpoint.redacted,
        subjects = ?subjects,
        "connected to external execution-events NATS feed"
    );

    let mut line = String::new();

    loop {
        line.clear();
        let n = tokio::select! {
            _ = shutdown.changed() => return Ok(()),
            res = reader.read_line(&mut line) => res?,
        };
        if n == 0 {
            return Err(anyhow!("exec-events NATS server closed connection"));
        }
        if line.starts_with("PING") {
            write_half.write_all(b"PONG\r\n").await?;
            write_half.flush().await?;
            continue;
        }
        if line.starts_with("MSG ") {
            let parts: Vec<&str> = line.split_whitespace().collect();
            let byte_len: usize = parts
                .last()
                .and_then(|s| s.parse().ok())
                .ok_or_else(|| anyhow!("malformed NATS MSG header: {}", line.trim()))?;
            let mut payload = vec![0u8; byte_len];
            reader.read_exact(&mut payload).await?;
            let mut crlf = [0u8; 2];
            reader.read_exact(&mut crlf).await?;

            match parse_exec_event_json(&payload) {
                Ok(ev) => {
                    if tx.send(ev).await.is_err() {
                        return Ok(());
                    }
                }
                Err(err) => {
                    warn!(error = %err, "ignoring malformed execution-events JSON payload");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_tagged_exec_event_json_envelopes() {
        let blk_json = br#"{
            "type": "block",
            "block_number": 42000,
            "block_hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
            "parent_hash": "0x2222222222222222222222222222222222222222222222222222222222222222",
            "base_fee_wei": "50000000000",
            "round": 77,
            "proposer": "0x5555555555555555555555555555555555555555555555555555555555555555",
            "proposal_epoch_ns": 1700000000000000000,
            "logs": [{
                "address": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "topics": ["0x3333333333333333333333333333333333333333333333333333333333333333"],
                "data": "0xdeadbeef"
            }]
        }"#;
        match parse_exec_event_json(blk_json).unwrap() {
            ChainEvent::Block { head, logs, snapshot } => {
                assert_eq!(head.block_number, 42000);
                assert_eq!(head.block_hash, [0x11; 32]);
                assert_eq!(head.parent_hash, Some([0x22; 32]));
                assert_eq!(head.base_fee_wei, 50_000_000_000);
                assert_eq!(head.round, Some(77));
                assert_eq!(head.proposer, Some([0x55; 32]));
                assert_eq!(head.proposal_epoch_ns, Some(1_700_000_000_000_000_000));
                assert!(head.received_at.is_some());
                assert!(snapshot.is_none());
                assert_eq!(logs.len(), 1);
                assert_eq!(logs[0].address, [0xaa; 20]);
                assert_eq!(logs[0].data, vec![0xde, 0xad, 0xbe, 0xef]);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let tx_json = br#"{
            "type": "tx",
            "tx_hash": "0x4444444444444444444444444444444444444444444444444444444444444444",
            "sender": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
            "nonce": 19,
            "status": true,
            "block_number": 42001,
            "gas_used": 91234,
            "effective_gas_price": "0xba43b7400",
            "logs": []
        }"#;
        match parse_exec_event_json(tx_json).unwrap() {
            ChainEvent::TxIncluded(inc) => {
                assert_eq!(inc.tx_hash, [0x44; 32]);
                assert_eq!(inc.sender, [0xbb; 20]);
                assert_eq!(inc.nonce, 19);
                assert!(inc.status);
                assert_eq!(inc.effective_gas_price, 50_000_000_000);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let acct_json = br#"{
            "type": "account",
            "address": "0xcccccccccccccccccccccccccccccccccccccccc",
            "latest_nonce": 5,
            "balance_wei": "44000000000000000000",
            "block_number": 42001
        }"#;
        match parse_exec_event_json(acct_json).unwrap() {
            ChainEvent::AccountUpdated {
                snapshot: a,
                proposal_id,
            } => {
                assert_eq!(a.address, [0xcc; 20]);
                assert_eq!(a.latest_nonce, 5);
                assert_eq!(a.pending_nonce, 5);
                assert_eq!(a.balance_wei, 44_000_000_000_000_000_000);
                assert!(proposal_id.is_none());
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let resync_json = br#"{"type":"resync","reason":"ring gap"}"#;
        assert!(matches!(
            parse_exec_event_json(resync_json).unwrap(),
            ChainEvent::ResyncRequired { .. }
        ));

        let reject_json = br#"{
            "type": "proposal_rejected",
            "block_number": 42002,
            "block_hash": "0x9999999999999999999999999999999999999999999999999999999999999999",
            "proposal_id": "0x8888888888888888888888888888888888888888888888888888888888888888",
            "reason": "timeout certificate"
        }"#;
        match parse_exec_event_json(reject_json).unwrap() {
            ChainEvent::ProposalRejected {
                block_number,
                block_hash,
                proposal_id,
                reason,
            } => {
                assert_eq!(block_number, 42002);
                assert_eq!(block_hash, [0x99; 32]);
                assert_eq!(proposal_id, Some([0x88; 32]));
                assert_eq!(reason, "timeout certificate");
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let block_start_json = br#"{
            "type": "block_start",
            "block_number": 42003,
            "block_hash": "0x5555555555555555555555555555555555555555555555555555555555555555",
            "parent_hash": "0x4444444444444444444444444444444444444444444444444444444444444444",
            "proposal_id": "0x5555555555555555555555555555555555555555555555555555555555555555",
            "base_fee_wei": "50000000000",
            "timestamp": 1700001234,
            "round": 88
        }"#;
        match parse_exec_event_json(block_start_json).unwrap() {
            ChainEvent::BlockStart(head) => {
                assert_eq!(head.block_number, 42003);
                assert_eq!(head.timestamp, Some(1_700_001_234));
                assert_eq!(head.round, Some(88));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let qc_json = br#"{
            "type": "block_qc",
            "block_number": 42003,
            "block_id": "0x5555555555555555555555555555555555555555555555555555555555555555",
            "round": 88,
            "epoch": 7
        }"#;
        assert!(matches!(
            parse_exec_event_json(qc_json).unwrap(),
            ChainEvent::BlockQc {
                block_number: 42003,
                round: 88,
                epoch: 7,
                ..
            }
        ));

        let storage_json = br#"{
            "type": "storage",
            "block_number": 42003,
            "proposal_id": "0x5555555555555555555555555555555555555555555555555555555555555555",
            "address": "0xdddddddddddddddddddddddddddddddddddddddd",
            "slot": "0x0000000000000000000000000000000000000000000000000000000000000007",
            "value": "0x00000000000000000000000000000000000000000000000000000000000000ff",
            "tx_index": 3
        }"#;
        match parse_exec_event_json(storage_json).unwrap() {
            ChainEvent::StorageUpdated {
                block_number,
                proposal_id,
                address,
                slot,
                value,
                tx_index,
            } => {
                assert_eq!(block_number, 42003);
                assert_eq!(proposal_id, Some([0x55; 32]));
                assert_eq!(address, [0xdd; 20]);
                assert_eq!(slot[31], 7);
                assert_eq!(value[31], 0xff);
                assert_eq!(tx_index, Some(3));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let scoped_acct_json = br#"{
            "type": "account",
            "address": "0xcccccccccccccccccccccccccccccccccccccccc",
            "latest_nonce": 6,
            "balance_wei": "43000000000000000000",
            "block_number": 42003,
            "proposal_id": "0x5555555555555555555555555555555555555555555555555555555555555555"
        }"#;
        assert!(matches!(
            parse_exec_event_json(scoped_acct_json).unwrap(),
            ChainEvent::AccountUpdated {
                proposal_id: Some(p),
                ..
            } if p == [0x55; 32]
        ));
    }

    #[test]
    fn parses_tx_exec_event_with_optional_metadata_fields() {
        let minimal_tx = br#"{
            "type": "tx",
            "tx_hash": "0x1111111111111111111111111111111111111111111111111111111111111111",
            "sender": "0x2222222222222222222222222222222222222222",
            "nonce": 3,
            "status": true,
            "block_number": 50000,
            "gas_used": 80000,
            "effective_gas_price": "50000000000"
        }"#;
        match parse_exec_event_json(minimal_tx).unwrap() {
            ChainEvent::TxIncluded(inc) => {
                assert_eq!(inc.gas_limit, None);
                assert_eq!(inc.metadata, None);
                assert_eq!(inc.billed_gas(), 80_000);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let full_tx = br#"{
            "type": "tx",
            "tx_hash": "0x3333333333333333333333333333333333333333333333333333333333333333",
            "sender": "0x4444444444444444444444444444444444444444",
            "nonce": 9,
            "status": true,
            "block_number": 50001,
            "tx_index": 2,
            "gas_used": 91000,
            "effective_gas_price": "55000000000",
            "to": "0x5555555555555555555555555555555555555555",
            "gas_limit": 150000,
            "max_fee_per_gas": "0xdf8475800",
            "max_priority_fee_per_gas": "5000000000",
            "value_wei": "1000000000000000000",
            "input": "0xdeadbeef"
        }"#;
        match parse_exec_event_json(full_tx).unwrap() {
            ChainEvent::TxIncluded(inc) => {
                assert_eq!(inc.gas_limit, Some(150_000));
                assert_eq!(inc.billed_gas(), 150_000);
                let meta = inc.metadata.as_deref().expect("metadata must be populated");
                assert_eq!(meta.to, Some([0x55; 20]));
                assert_eq!(meta.max_fee_per_gas, Some(60_000_000_000));
                assert_eq!(meta.max_priority_fee_per_gas, Some(5_000_000_000));
                assert_eq!(meta.value_wei, Some(1_000_000_000_000_000_000));
                assert_eq!(meta.input.as_deref(), Some(&[0xde, 0xad, 0xbe, 0xef][..]));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        let empty_calldata_tx = br#"{
            "type": "tx",
            "tx_hash": "0x6666666666666666666666666666666666666666666666666666666666666666",
            "sender": "0x7777777777777777777777777777777777777777",
            "nonce": 1,
            "status": true,
            "block_number": 50002,
            "gas_used": 21000,
            "effective_gas_price": "50000000000",
            "to": "",
            "input": "0x"
        }"#;
        match parse_exec_event_json(empty_calldata_tx).unwrap() {
            ChainEvent::TxIncluded(inc) => {
                let meta = inc.metadata.as_deref().expect("input=0x sets metadata");
                assert_eq!(meta.to, None);
                assert_eq!(meta.input, Some(Vec::new()));
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
}
