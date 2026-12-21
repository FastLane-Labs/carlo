# THIS IS AN UNAUDITED, UNTESTED CODEBASE THAT IS ONLY BEING MADE PUBLIC FOR THE SOLICITATION OF FEATURE REQUESTS AND INTEGRATION FEEDBACK. UNDER NO CIRCUMSTANCES SHOULD YOU DEPLOY OR RUN THIS AT THIS TIME.

---

# Carlo

**Carlo** is a modular, low-latency **Maker + Taker** execution framework and MIP-8 **Proprietary AMM** stack on **Monad**, powered by **[Monte](https://monte.trade)** valuations, auxiliary signals, onchain market-rate signals, and risk inputs.

Every Prop AMM is deployed from a single permissionless, **UUPS-upgradeable** factory (`PropAMMFactory` behind `ERC1967Proxy`) as a self-owned **Page-0-backed `PropAMMProxy`** (storing its live implementation in MIP-8 Page 0 slot 127 for zero hot-path beacon calls) paired with its own **`PropAMMBeacon`** (2-step `Ownable2Step` `UpgradeableBeacon` with `renounceOwnership()` disabled and mandatory factory upgrade attestation) owned directly by your `admin` key — the factory retains **zero authority or upgrade privileges** over any deployed Prop AMM after deployment, while permanently flagging `hasUsedUnsupportedImpl` if a pool ever upgrades to an unsupported, deprecated, or older implementation.

---

## Which Monte Integration Mode Should I Use?

This repo ships two binaries running the exact same single-threaded deterministic `EngineCore`, `ProposalTree` DAG, parallel `TxBroadcaster`, and `StandardStrategy` (Maker + Moose Taker):

| Mode | Binary | Best For | Monte Inputs Consumed | Latency / Setup |
| --- | --- | --- | --- | --- |
| **Inline SignalGraph (Recommended)** | `carlo-inprocess` | **Ultra-low-latency Maker + Taker** (runs Monte's `MarketDataEngine` + `SignalGraph` **inline directly on Core's single pinned OS thread** — zero seqlocks, zero cross-thread hops) | Accepts **any** Monte JSON: `runtime.json` (`RuntimeConfig`, auto-detects `onchain_blocks`), `strategy.json` (`StrategyConfig`), or `valuation.json` (`save_signal()` output). Consumes raw `md.*` NATS market data, direct in-process packets (`DirectPacketSender`), and `strategy.*.status` offchain positions. | Zero-hop in-L1 signal updates; supports custom Rust Monte `Signal` types and auxiliary signals with `--pin-cpu` + `--busy-poll`. |
| **NATS Subscriber** | `carlo-bot` | **Maker-only** (or operators already running a standalone Monte strategy daemon publishing valuations/rates to NATS) | Subscribes to `strategy.*.status` (`actors[*].fair_value_number` + offchain positions) and optional direct JSON subjects (`prop_amm.valuation.*`, `prop_amm.shorts.*`, `prop_amm.taker_rate.*`, `prop_amm.sides.*`). | Zero in-process market-data compute; supports `--pin-cpu` + `--busy-poll`. |

Both binaries support **Local Shadow Mode**, **Onchain Shadow Mode**, and live trading via `--shadow-mode <off|local|onchain>`.

---

## 5-Minute Local Shadow Sandbox (Zero Keys, Zero MON, Zero Deploy)

Already have a sibling `../monte` checkout? You can watch live Monte valuations, simulated Maker price-push cadence/gas, and live Moose taker depth + simulated fills **before deploying a single contract or funding any wallet**:

```sh
# 1. Start Monte's built-in zero-API-key MON market-data sandbox (NATS + Coinbase, Hyperliquid, Kuru2, etc.)
cd ../monte
docker compose -f docker/docker-compose.yml up -d

# 2. Verify live in-process Monte signals (COINBASE.MONUSD, HYPERLIQUID.MONUSDCP, KURU2.MONUSDC)
cd ../carlo
cargo run --release -p carlo-inprocess -- \
  --config config/quickstart.toml \
  --doctor --listen-secs 5

# 3. Run FULLY LOCAL Shadow Mode (ZERO onchain transactions, NO .env keys required!)
cargo run --release -p carlo-inprocess -- \
  --config config/quickstart.toml \
  --shadow-mode local
```

What you'll see in **Local Shadow Mode (`--shadow-mode local`)**:
- `[SHADOW-LOCAL] simulated Maker price push` — exact cadence triggers (`3 blocks / 6 bps / 30% spread` + FastLane leader check), auto-scaled gas limits, and estimated MON cost.
- `[SHADOW-LOCAL] simulated Maker quote` — live two-way simulated Maker quotes every 5s.
- `[SHADOW-LOCAL] simulated Moose taker fill` — real Moose `/v1/quote` liquidity-depth extraction, Moose `SurplusFee` drag, Monte DEX market rate vs fair value, and `required_surplus_gas_multiplier` fire gate — with **zero** transactions broadcast!

---

## Two Shadow Modes: Local vs. Onchain

Before exposing real inventory to aggregators and MEV searchers, validate in two progressive stages:

| Capability | `--shadow-mode local` (Fully Local) | `--shadow-mode onchain` (Onchain Valuation + Simulated Swaps) | Live (`--shadow-mode off`) |
| --- | --- | --- | --- |
| Updater / `gasRefiller` keys required? | **No** (loads zero signing keys) | **Yes** (real updater + optional `gasRefiller` EOAs) | **Yes** |
| Deployed `PropAMM` required? | **No** (synthetic pool if `0x0`, or read-only snapshot if deployed) | **Yes**, AND requires `PropAMM.shadowMode() == true` onchain | **Yes** (`shadowMode() == false`) |
| Valuation / risk / wrapper / xStock txs onchain? | **No** (virtual local cadence simulation) | **Yes — REAL onchain txs** (`pushPrices`, `pushRiskParams`, `pushWrapperParams`, `syncMultipliers`, refills) | **Yes** |
| Simulated Maker swaps (`PropAMM.shadowSimulateSwap`)? | Local quote simulation | **Yes — REAL onchain `eth_call`** against live updated Page 0 valuations, inventory, Kelly risk, wrappers & caps | Available anytime |
| Simulated Moose taker (`estimateIdealVolume` + `/v1/quote`)? | Local sizing + live Moose depth | **Yes — live onchain `estimateIdealVolume`** + live Moose quotes (logs `[SHADOW-ONCHAIN]`, **never broadcasts `executeTaker*`**) | Executes live swaps |
| Real external swaps, aggregator quotes, taker trades & lending txs? | **Impossible** | **BLOCKED ONCHAIN** (`PropAMM` reverts all external quotes/swaps & taker hooks with `"propamm: shadow mode"`) + disabled in bot | **Enabled** |

> **Fail-Closed Safety Gate:** Starting with `--shadow-mode onchain` **refuses to run** unless `PropAMM.shadowMode() == true` onchain (and exits cleanly if `shadowMode` is turned off while running), so a shadow runner can never accidentally mix with live trading.

---

## Step-by-Step Mainnet Onboarding (Existing Factory)

Assuming `PropAMMFactory` is already deployed on Monad (you do **NOT** need `foundryup-monad` to deploy your own `PropAMM` from the existing factory or deploy `PropAMMMooseTaker` — standard `cast` / `forge` works because only the factory's pre-deployed `PropAMM` implementation exceeds 24 KB!):

### 1. Generate Least-Privilege Hot Keys (Keep Cold `admin` Offline!)

```sh
cargo run --release -p carlo-bot -- init-keys --updaters 3
```

This creates `.env` with `chmod 0600` containing `PROP_AMM_UPDATER_KEYS` (3 rotating EOAs) and `PROP_AMM_GAS_REFILLER_KEY` (least-privilege refiller), printing **only their public addresses** to stdout. **Never** put your root `PropAMM` `admin` / beacon-owner key in `.env`.

### 2. Copy Starter Config & Deploy Your PropAMM (+ Optional Moose Taker)

```sh
cp config/quickstart.toml config/my_pool.toml
# Edit config/my_pool.toml: set `contract.factory_address` and point `monte.monte_strategy_json`
# to your Monte `runtime.json`, `strategy.json`, or `valuation.json` (or leave `config/monte_signals.example.json`).
```

Deploy your self-owned `PropAMM` (and optionally your dedicated `PropAMMMooseTaker` in the same script with `DEPLOY_MOOSE_TAKER=true`):

```sh
# Option A: Pure `cast send` (no Solidity compilation needed at all!)
cast send "$FACTORY_ADDRESS" \
  "deployPropAMM(address)" "$ADMIN_ADDRESS" \
  --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"
# (Optional custom WMON/FastLane or CREATE2 salt:
#  cast send "$FACTORY_ADDRESS" "deployPropAMMWithConfig(address,address,address,bytes32)" \
#    "$ADMIN_ADDRESS" "$WMON" "$FASTLANE_AUCTION" "$(cast keccak 'my-prop-amm-v1')" ...)

# Option B: Foundry script deploying PropAMM + PropAMMMooseTaker together
cd contracts
FACTORY_ADDRESS=0x... PROP_AMM_ADMIN=0xYOUR_ADMIN DEPLOY_MOOSE_TAKER=true \
  forge script script/DeployPropAMM.s.sol \
  --rpc-url "$MONAD_RPC_URL" --private-key "$DEPLOYER_PRIVATE_KEY" --broadcast
```

Paste the emitted `propAMM` address into `contract.prop_amm_address` in `config/my_pool.toml`.

### 3. Generate Offline Admin Setup Commands (`plan-setup`)

`plan-setup` diffs `config/my_pool.toml` and `.env` public addresses against live chain state and prints exact, copy-pasteable `cast send` commands (including pre-encoded bit-packed `uint64` prices, PSD covariance rows, pair spreads, `setShadowMode(true)`, non-zero `setInventoryCaps`, `setUpdaters`, `setGasRefiller`, `setTakerContract`, `setTokensEnabled`, and `setPairsEnabled`):

```sh
cargo run --release -p carlo-bot -- plan-setup --config config/my_pool.toml
```

Run the printed commands from your offline/hardware admin shell, fund your updater EOAs with MON (e.g. 50 MON each), and deposit initial token inventory via `PropAMM.depositToken(token, amount)` (which atomically updates Page 0 accounted inventory and emits `MakerInventoryUpdated`; if you ever send plain ERC-20 transfers directly, call `syncInventory([token, ...])` afterward).

### 4. Run Pre-Flight Diagnostics (`doctor`) & Onchain Shadow Mode

```sh
# Verify RPC, Factory validity, onchain token/cap/pair parity, updater approvals/balances,
# FastLane leader API, Moose /v1/config + live depth probe, and live Monte feeds:
cargo run --release -p carlo-bot -- doctor --config config/my_pool.toml

# Run Onchain Shadow Mode (REAL valuation/risk/wrapper txs + periodic onchain shadowSimulateSwap,
# while ALL external swaps & real taker trades remain blocked onchain!):
cargo run --release -p carlo-inprocess -- \
  --config config/my_pool.toml \
  --shadow-mode onchain
```

While running in Onchain Shadow Mode, test arbitrary Maker swap sizes live against your onchain updated valuations at any time:

```sh
cargo run --release -p carlo-bot -- shadow-swap \
  --config config/my_pool.toml \
  --token-in USDC --token-out WMON --amount 1000
```

Inspect full Page 0 state, decoded caps, roles, factory beacon status, pair matrix, and `.env` updater balances:

```sh
cargo run --release -p carlo-bot -- inspect --config config/my_pool.toml
```

### 5. Go Live!

Once onchain valuation cadence, gas costs, `shadow-swap` quotes, and simulated Moose taker fills match expectations:

```sh
# 1. Disable onchain shadow mode with your cold admin key (immediately unlocks live Maker quoting & Taker execution)
cast send "$PROP_AMM" "setShadowMode(bool)" false --rpc-url "$MONAD_RPC_URL" --private-key "$ADMIN_KEY"

# 2. Start live (`--shadow-mode off` is the default)
cargo run --release -p carlo-inprocess -- --config config/my_pool.toml
# (or NATS-only mode: `cargo run --release -p carlo-bot -- run --config config/my_pool.toml`)
```

### 6. Checking Voluntary Beacon Upgrades (`plan-upgrade`)

`PropAMMFactory` tracks official aggregator-supported implementations without ever touching your pool's beacon. Whenever a new official version is published, check and upgrade at your leisure:

```sh
cargo run --release -p carlo-bot -- plan-upgrade --config config/my_pool.toml
```

---

## Key Architecture & Properties

- **Upgradeable Factory, Official Implementation Registry & Self-Owned Beacon Proxies:** `PropAMMFactory` (UUPS `ERC1967Proxy`) tracks official aggregator-supported `PropAMM` implementations in an append-only array + status map (`Supported` / `Deprecated`), deploys new pools with `latestImplementation` without ever touching existing pools, and exposes cold-start / live validation views (`isValidPropAMM`, `isValidPropAMMs`, `isSupportedImpl`, `isLatestImpl`, `getLatestImpl`) alongside `PropAMMDeployed(...)` events for zero-restart discovery by aggregators and external taker engines.
- **MIP-8 Single-Page Storage (`slots 0..127`):** All hot quoting, swapping, and proxy-dispatch state — including up to **20 dynamically registered tokens**, directed pair enablement masks, configurable execution defenses, onchain `SHADOW_MODE_BIT`, inventory accounting, xStock multipliers, and `PropAMMProxy`'s live implementation address in slot `127` — resides strictly inside the first 128 storage slots (one Monad MIP-8 page). See [docs/STORAGE_LAYOUT.md](docs/STORAGE_LAYOUT.md).
- **Documented End-to-End Risk & Quoting Model:** Categories vs. token wrappers (`wrapper_kind = 0/1/2`), portfolio Kelly covariance penalties, quadratic size fees, block-age spread widening, gross inventory caps, execution defenses, and automated Neverland/Euler health ladders are detailed in [docs/RISK_MODEL.md](docs/RISK_MODEL.md), with every parameter's bounds and warnings inline in [config/prop_amm.example.toml](config/prop_amm.example.toml).
- **ThogAMM Interface & Event Parity:** Implements `IPropAMM` (`makerQuoteExactInput`, `makerQuoteExactInputCached`, `preheatMakerQuote`, `makerSwapExactInput`, `swapWithExtraFees`), ERC-7815 (`price`, `swap`, `getLimits`, `getCapabilities`, `getTokens`, `getPoolIds`), and `IPropAMMRegistry` (`getPoolData`, `addNewToken`, `retireToken`, `replaceToken`).
- **Pairs & Tokens Default to OFF; Caps Default to 0:** Newly listed tokens and pairs are disabled by default until enabled by `admin`.
- **Configurable Onchain Defenses (Storage Slot 3):** FastLane warm-account detection, 3-tier priority-fee friction, and same-block fresh-price discounts live on `DEFENSE_CONFIG` (slot 3), defaulting to ThogAMM model-3 numbers and freely configurable by `admin`.
- **Standard Crypto Tokens + Rebasing xStocks:** Supports ordinary ERC-20s and rebasing xStocks (`addNewTokenWithRebasing`), including share accounting, `transferDust`, stale-multiplier checks, and automated permissionless `syncMultipliers`.
- **Onchain Borrows (Neverland & Euler) OR Offchain Shorts (Monte):** Supports atomic onchain collateral/borrows via Neverland and dynamic Euler EVK vaults (plus optional automated maintenance via `lendingManager`), offchain shorts from Monte, or both.
- **Configurable Taker Contract & Default Moose Taker (`MooseTakerPlanner`):** Hold shared inventory that your own deployed taker contract can trade with, atomically reconciling onchain inventory and updating maker quotes. **`MooseTakerPlanner` is active by default inside `StandardStrategy`** (idles cleanly when `[[taker.pairs]]` is empty; disables via `enabled = false`, or swaps cleanly for your own planner or bespoke `Strategy`). Includes `PropAMMMooseTaker.sol` computing inventory leans, Kelly risk, volume-rate, wrapper curves, and `minAmountOut` onchain using the exact Maker formulae, sizing from Monte's onchain market rate + Moose liquidity depth + `taker_volume_buffer`, and firing via `required_surplus_gas_multiplier`. **Read [docs/TAKER_SECURITY.md](docs/TAKER_SECURITY.md) before ever setting `takerContract`.**
- **Single-Threaded Deterministic Core + Clean Customization Architecture:** Carlo separates pure synchronous trading logic from async/parallel I/O into four clean layers with **zero locks, zero `Arc<Mutex/RwLock>` contention, and zero `.await` calls on the hot decision path**:
  1. **`EngineCore<S: Strategy>` + Single-Owner `WorldState`:** Runs on one optionally CPU-pinned (`--pin-cpu`), busy-polled (`--busy-poll`) OS thread owning `ProposalTree` (first-class proposal DAG with O(1) CoW pool + EOA nonce rollback), `SignalState` (O(1) slot arrays populated inline by Monte in `carlo-inprocess`), `SenderPool`, `InFlightTracker` (indexed by `dispatch_id`, `(sender, nonce)`, and `tx_hash`), and `Extensions` TypeMap.
  2. **1 Unified `&mut self` `Strategy` Trait + Composable `StandardStrategy`:** Power users implement one synchronous `Strategy` trait directly with full read access to `&WorldState` (emitting `Action::PushPrices`, `Action::ExecuteTakerBatch`, `Action::RawTx`, etc.). Drop-in users start from `StandardStrategy::defaults(&cfg)` and swap any of four pure `&mut self` sub-traits: **`RiskPolicy`**, **`ExecutionPricer`**, **`SendScheduler`**, and **`TakerPlanner`**.
  3. **Parallel OS-Thread `TxBroadcaster` Pool + Decoupled Async Edge Workers:** Multi-leg batches sign EIP-1559 concurrently on dedicated worker threads, optionally spin-wait to precision `send_at` deadlines (guarded by Core's `AtomicU64` `active_epoch` for zero-I/O reorg abort), stamp true pre-send `sent_at`, and dispatch through a pluggable **`TxTransport`** (default: pre-warmed HTTP JSON-RPC; swap in private relays or multi-RPC sprayers). Background **`ChainFeed`**, **`CapitalManager`**, **`TelemetrySink`** (default: Prometheus `/metrics` & `/healthz`), and **`EffectHandler`** run off the hot thread.
  4. **Zero-Tokio Deterministic `ReplayRunner<S>`:** Executes the exact production `EngineCore<S>` and `Strategy` over recorded or synthetic `Event` streams for bit-for-bit reproducible offline backtesting and regression testing.
  See [docs/MODULES.md](docs/MODULES.md), [docs/CUSTOM_MODULES_GUIDE.md](docs/CUSTOM_MODULES_GUIDE.md), and [`crates/carlo-bot/examples/custom_strategy.rs`](crates/carlo-bot/examples/custom_strategy.rs).
- **Simple, Configurable Cadence + FastLane / PGA Fallback:** Default **3 blocks** (300ms each), **6 bps**, or **30% of spread** — with **zero validator-specific timing or latency tracking**. Uses separate FastLane trigger thresholds, polls the FastLane leader schedule API, and falls back to PGA automatically on non-FastLane leaders. All runtime queues, worker counts, backoffs, spin windows, and heartbeat intervals are configurable under `[runtime]` in TOML.
- **Pluggable Chain Ingestion (Execution Events OR RPC Polling):** Works out of the box on hosted HTTP JSON-RPC (`RpcPollingChainFeed`), OR plugs directly into any user-operated Monad execution-events feed — either in-process in Rust (`ChainFeed` / `ChannelChainFeed` via `RuntimeBuilder::with_chain_feed`) or out-of-process over NATS JSON (`[chain.exec_events]`) — with `ProposalTree` DAG lineage, O(1) incremental Page 0 log updates, instant `TxnEnd` nonce release + rollback, and automatic HTTP RPC failover on disconnects/reorgs. See [docs/CHAIN_FEED.md](docs/CHAIN_FEED.md).
- **Auto-Scaling Gas Limits, EOA Rotation & Least-Privilege Refills:** Automatically scales gas limits as tokens are added/retired, recovers from EOA nonce desyncs under hosted RPC polling, and executes atomic single-tx refills (`PropAMM.refillUpdaters`) via `gasRefiller`.

---

## Building & Testing (Contributors / Factory Operators)

> **Monad Foundry requirement (factory operators / contract contributors only):** `PropAMM` is ~107 KB (within Monad's 128 KiB limit, above Ethereum's 24 KiB EIP-170 limit). Install Monad's Foundry build (`foundryup-monad`) when compiling/testing `PropAMM` locally or deploying the singleton `PropAMMFactory` (`script/DeployFactory.s.sol --network monad`). Users deploying pools from an already-deployed factory do **not** need `foundryup-monad`.

```sh
# Smart contracts (Solc 0.8.28)
git clone --recursive https://github.com/FastLane-Labs/carlo.git
cd carlo/contracts
forge test -vv
forge test --network monad
./script/check_monad_size.sh

# Rust workspace (Rust 1.95.0 pinned in rust-toolchain.toml alongside sibling ../monte)
cd ..
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
```

## Documentation Map

| Guide | What It Covers |
| --- | --- |
| **[`docs/CUSTOM_MODULES_GUIDE.md`](docs/CUSTOM_MODULES_GUIDE.md)** | **Hands-on cookbook for customizing Carlo** (`Strategy`, `StandardStrategy` sub-traits, `TxTransport`, `ChainFeed`, `CapitalManager`, `TelemetrySink`, `InProcessApp`, companion Solidity `takerContract`, and deterministic `ReplayRunner` testing) |
| **[`docs/MODULES.md`](docs/MODULES.md)** | High-level 4-layer deterministic Core architecture overview and complete Prometheus / Grafana metric reference |
| **[`docs/CONTRACT_ARCHITECTURE.md`](docs/CONTRACT_ARCHITECTURE.md)** | Solidity topology (`PropAMMFactory` / `PropAMMBeacon` / `PropAMM` / `PropAMMMooseTaker`), role matrix, transient reentrancy model, official implementation lifecycle, and aggregator validation |
| **[`docs/CLI_AND_OPERATIONS.md`](docs/CLI_AND_OPERATIONS.md)** | Every CLI subcommand & flag, day-2 token/inventory/refill/lending runbooks, Grafana alerts, and emergency incident playbook |
| **[`docs/RISK_MODEL.md`](docs/RISK_MODEL.md)** | Complete swap quote waterfall, Categories vs. Wrappers, Kelly covariance math, caps, execution defenses, and Neverland/Euler health ladders |
| **[`docs/STORAGE_LAYOUT.md`](docs/STORAGE_LAYOUT.md)** | Exact MIP-8 Page 0 (`slots 0..127`) + Page 1+ cold storage layout, Wire v9 headers, and event-driven indexing specification |
| **[`docs/CHAIN_FEED.md`](docs/CHAIN_FEED.md)** | Plugging in custom Rust execution-events listeners (`ChannelChainFeed` / `ChainFeed`), NATS JSON sidecars, and HTTP RPC failover |
| **[`docs/TAKER_SECURITY.md`](docs/TAKER_SECURITY.md)** | Mandatory security rules, execution patterns, and custody boundaries for `PropAMM.takerContract` and `PropAMMMooseTaker` |
| **[`config/prop_amm.example.toml`](config/prop_amm.example.toml)** | Inline reference of every TOML key with defaults, hard bounds, dependencies, and misconfiguration warnings |

## Repository Layout

```text
├── contracts/                   # Foundry Solidity workspace (Solc 0.8.28)
│   ├── src/
│   │   ├── PropAMMFactory.sol   # UUPS singleton factory, Page-0 PropAMMProxy, PropAMMBeacon & upgrade attestation registry
│   │   ├── PropAMM.sol          # MIP-8 single-page PropAMM implementation (incl. onchain Shadow Mode)
│   │   ├── PropAMMMooseTaker.sol # Optional Moose swapDirect taker using exact Maker risk formulae onchain
│   │   ├── interfaces/          # IPropAMM, IERC7815, IPropAMMRegistry, IPropAMMTaker, IMooseAggregator, Neverland, Euler
│   │   └── libraries/           # Storage, PoolData, Inventory, RoutingMath, Caps, QuoteCache, RiskPublication, Lending
│   ├── script/                  # DeployFactory.s.sol, DeployPropAMM.s.sol, DeployMooseTaker.s.sol, check_monad_size.sh
│   └── test/                    # Foundry tests: MIP-8 page access, Factory, Shadow Mode, MooseTaker, Security regressions
├── crates/
│   ├── carlo-core/              # Wire v9 codec, ProposalTree DAG, execution primitives, auto gas scaler, cadence, EIP-1559 signer, EOA pool, refill, lending & taker math
│   ├── carlo-bot/               # Single-threaded deterministic EngineCore, WorldState, Strategy/StandardStrategy, parallel TxBroadcaster, ReplayRunner, CLI & `examples/custom_strategy.rs`
│   └── carlo-inprocess/         # Inline Monte SignalGraph running directly on Core's pinned OS thread (`InProcessApp`) + `examples/custom_signal.rs` (`../monte`, Rust 1.95+)
├── config/
│   ├── quickstart.toml          # Minimal 2-token USDC/WMON Maker + Moose Taker starter config
│   ├── monte_signals.example.json # Ready-to-run Monte SignalGraph (Coinbase, Hyperliquid, Kuru2 MON)
│   └── prop_amm.example.toml    # Full blank-slate template with complete parameter & tuning reference
└── docs/
    ├── CHAIN_FEED.md            # Plugging in custom execution-events listeners vs. HTTP RPC polling
    ├── CLI_AND_OPERATIONS.md    # Complete CLI reference, day-2 runbooks, alerts & emergency playbook
    ├── CONTRACT_ARCHITECTURE.md # Contract topology, role matrix, reentrancy model & upgrade registry
    ├── CUSTOM_MODULES_GUIDE.md  # Step-by-step cookbook for replacing all 8 modules + custom takerContract
    ├── MODULES.md               # Zero-fork 8-module architecture overview & Prometheus/Grafana metrics
    ├── RISK_MODEL.md            # Complete quoting, Category vs. Wrapper, Kelly, caps, defense & lending risk model
    ├── STORAGE_LAYOUT.md        # Exact MIP-8 Page 0 slot & bit specification (Layout v9 / Wire v9)
    └── TAKER_SECURITY.md        # Critical security guide for configurable takerContract
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
