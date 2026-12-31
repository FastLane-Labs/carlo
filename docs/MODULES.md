# Engine Architecture & Metrics Reference

[← Back to README](../README.md) · [All Docs](./README.md) · [Customizing Carlo](./CUSTOM_MODULES_GUIDE.md)

Carlo separates **pure trading decisions** from **async network I/O** so you can customize strategies, risk rules, execution pricing, feeds, or relays without forking the repo — and with zero locks on the hot decision path.

> **Want copy-paste recipes?** See [`CUSTOM_MODULES_GUIDE.md`](./CUSTOM_MODULES_GUIDE.md).
> **Want a beginner overview first?** See [`HOW_IT_WORKS.md`](./HOW_IT_WORKS.md).

---

## Four-Layer Architecture

```text
  ┌────────────────────────── ASYNC I/O INGRESS EDGES ──────────────────────────┐
  │  ChainFeed (ExecEvents / RPC)  │  Monte NATS / Direct Ring  │  Leader / RPC │
  └───────────────────────────────┬─────────────────────────────────────────────┘
                                  │ lock-free two-lane priority queue (Event)
                                  ▼
  ┌──────────────────── SINGLE-THREADED DETERMINISTIC CORE ─────────────────────┐
  │  One dedicated OS thread (--pin-cpu / --busy-poll / spin_before_timer_us)   │
  │  • Optional InlineEventProcessor: Monte MarketDataEngine + SignalGraph      │
  │  • WorldState: ProposalTree DAG, SignalState, SignalBindings, SenderPool    │
  │  • Strategy::on_event(&WorldState, &Event, &mut ActionBuf) [pure &mut self] │
  │  • Safety gates, exclusive pairs, per-tx cancel & synchronous reject hooks  │
  └──────────────────┬───────────────────────────────────┬──────────────────────┘
                     │ Command::SubmitTx / SubmitBatch   │ Quotes / Maintenance
                     ▼                                   ▼
  ┌───────────────────────────┐         ┌───────────────────────────────────────┐
  │ Work-Stealing Broadcaster │         │  Async Edge Workers (Tokio)           │
  │ (N pinned OS threads)     │         │  • Gated read RPC + call_batch        │
  │ • Thread-local RLP scratch│         │  • Moose /v1/depth/stream (exec)     │
  │ • Non-blocking async/sync │         │  • CapitalManager (Neverland/Euler)   │
  │ • TxTransport + Journal   │         │  • Durable gasRefiller / EffectHandler│
  └───────────────────────────┘         └───────────────────────────────────────┘
```

### Why This Design Works Well for Both Beginners and HFT Teams

1. **Zero locks & zero torn reads:** Core's single thread owns all state (`WorldState`). Strategies read one consistent chain + signal snapshot with zero `Mutex`/`RwLock` ceremony.
2. **Inline Monte (`carlo-inprocess`):** Monte's `MarketDataEngine` and `SignalGraph` run directly on Core's thread, writing into pre-resolved O(1) `ValSlot`/`RateSlot`/`AuxSlot` arrays (~6 ns reads, zero allocations).
3. **Fork-safe `ProposalTree`:** Speculative Monad proposals keep isolated copy-on-write pool snapshots and EOA nonce overlays. Rejecting an active proposal rolls back pool state and reverted nonces in O(1) without waiting for RPC.
4. **Race-free receipts & epoch fencing:** Core reserves `(sender, nonce)` *before* signing/broadcasting, so ultra-fast receipts reconcile immediately, and any `send_at`-held tx aborts cleanly when a reorg bumps `active_epoch`.
5. **Deterministic offline replay:** `ReplayRunner` (core events) and `InProcessReplayRunner` (raw Monte market-data packets) run the exact production strategy with injected clocks and zero network I/O.

---

## Extension Points at a Glance

### Trading Brain (`Strategy` or `StandardStrategy`)

| Level | Trait | Best For |
| --- | --- | --- |
| **Full Control (1 Trait)** | `Strategy` (`&mut self`) | Bespoke HFT/arb engines wanting direct control over all `Event`s and `Action`s |
| **Modular Default** | `StandardStrategy` (4 sub-traits) | Keeping Carlo's Maker + Moose Taker defaults while replacing only one piece: |
| ↳ Risk & Wrappers | `RiskPolicy` (`DefaultRiskPolicy`) | Maker quotes via `compute_compromised_categories`, independent Taker restrictions via `evaluate_taker_policy`, Lane 2 risk and Lane 4 wrapper triggers |
| ↳ Execution Pricing | `ExecutionPricer` (`DefaultExecutionPricer`) | FastLane bids, PGA priority tips, EIP-1559 caps, Taker surplus-vs-gas economics |
| ↳ Send Scheduling | `SendScheduler` (`DefaultSendScheduler`) | Maker cadence, Taker timing, `send_at` deadlines, wake timers, quiet windows |
| ↳ Taker Planning | `TakerPlanner` (`MooseTakerPlanner` / `NoopTakerPlanner`) | Custom Taker sizing, batching, or non-Moose venues |

### Pluggable I/O & Edge Adapters (`RuntimeBuilder`)

| Adapter | Default | Owns |
| --- | --- | --- |
| `ChainFeed` | `RpcPollingChainFeed` / `NatsExecEventsFeed` / `ChannelChainFeed` | Block heads, Page 0 logs, `ProposalRejected`, `BlockFinalized`, `TxIncluded`, `AccountUpdated` + RPC failover |
| `TxTransport` | `RpcTxTransport` (dedicated `submit_rpc`) | Raw signed tx delivery (async or zero-hop synchronous socket) |
| `TxJournalSink` | `NoopJournalSink` | Non-blocking pre-send dispatch + result logging for crash recovery (`with_initial_in_flight`) |
| `CapitalManager` | `DefaultLendingCapitalManager` / `NoopCapitalManager` | Periodic Neverland/Euler maintenance or custom CEX hedgers |
| `TelemetrySink` | `PrometheusTelemetry` / `NoopTelemetry` | Lock-free metrics + built-in `/metrics` and `/healthz` |
| `EffectHandler` | `NoopEffectHandler` | Off-thread async execution for `Action::CustomEffect` using shared `RuntimeContext` |
| `InlineEventProcessor` | `MonteSignalProcessor` (`carlo-inprocess`) | Inline Monte graph + zero-alloc direct packet ring (`DirectPacketSender`) |

### Compile-Verified Examples

- [`crates/carlo-inprocess/examples/custom_policy.rs`](../crates/carlo-inprocess/examples/custom_policy.rs) — Python Monte signal (`@root` + `AuxSlot` aliases) + custom `RiskPolicy` in replay and local shadow mode.
- [`crates/carlo-bot/examples/custom_strategy.rs`](../crates/carlo-bot/examples/custom_strategy.rs) — Customizing `StandardStrategy` sub-traits and implementing `Strategy` directly.
- [`crates/carlo-inprocess/examples/custom_signal.rs`](../crates/carlo-inprocess/examples/custom_signal.rs) — Registering a custom Rust Monte `Signal` type in `SignalRegistry`.

---

## Built-In Prometheus Metrics (`[metrics]`)

By default, `PrometheusTelemetry` listens on `http://127.0.0.1:9108/metrics` and `/healthz` (lock-free atomics on the hot path).

| Metric | Type | Labels | Description |
| --- | --- | --- | --- |
| `prop_amm_block_number` | Gauge | — | Latest observed Monad block number |
| `prop_amm_base_fee_gwei` | Gauge | — | Latest block `baseFeePerGas` in gwei |
| `prop_amm_chain_fallback_rpc` | Gauge | — | `1` when external `ChainFeed` is on HTTP RPC failover |
| `prop_amm_token_count` | Gauge | — | Active registered tokens in Page 0 (`0..=20`) |
| `prop_amm_registry_generation` | Gauge | — | Monotonic Page 0 `registryGeneration` counter |
| `prop_amm_paused` | Gauge | — | `1` if `PropAMM.paused()` is true |
| `prop_amm_shadow_mode_onchain` | Gauge | — | `1` if `PropAMM.shadowMode()` is true |
| `prop_amm_native_balance_mon` | Gauge | — | Native MON held by `PropAMM` |
| `prop_amm_maker_price_pushes_total` | Counter | `lane`, `simulated` | Maker price updates submitted (or simulated) |
| `prop_amm_maker_tx_outcomes_total` | Counter | `lane`, `outcome` | Confirmed Maker receipts (`applied` / `failed`) |
| `prop_amm_maker_gas_spent_mon_total` | Counter | — | Cumulative MON spent on Maker gas |
| `prop_amm_maker_fastlane_bids_mon_total` | Counter | — | Cumulative FastLane bids for Maker updates |
| `prop_amm_taker_attempts_total` | Counter | `pair`, `route`, `simulated` | Taker attempts submitted (or simulated) |
| `prop_amm_taker_outcomes_total` | Counter | `pair`, `outcome` | Confirmed Taker receipts (`filled` / `reverted`) |
| `prop_amm_taker_gas_spent_mon_total` | Counter | — | Cumulative MON spent on Taker gas |
| `prop_amm_taker_expected_surplus_usd_total` | Counter | — | Cumulative expected gross Taker surplus (USD) |
| `prop_amm_taker_net_surplus_usd_total` | Counter | — | Cumulative expected net Taker surplus after gas/bids (USD) |
| `prop_amm_sender_balance_mon` | Gauge | `address` | Latest MON balance per updater EOA |
| `prop_amm_sender_in_flight` | Gauge | `address` | `1` if updater EOA has a pending tx |
| `prop_amm_capital_cycles_total` | Counter | `module`, `outcome` | `CapitalManager` cycles (`ok` / `error`) |
| `prop_amm_capital_actions_total` | Counter | `module` | Capital/rebalancing/lending actions executed |
| `prop_amm_shadow_probe_spread_bps` | Gauge | `pair` | Latest Maker spread (bps) from shadow swap probes |
| `prop_amm_shadow_probe_caps_ok` | Gauge | `pair` | `1` if latest shadow swap probe passed caps |

Implement `TelemetrySink` and pass `.with_telemetry(...)` to export to Datadog, StatsD, ClickHouse, or OpenTelemetry.
