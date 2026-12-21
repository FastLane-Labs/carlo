# THIS IS AN UNAUDITED, UNTESTED CODEBASE THAT IS ONLY BEING MADE PUBLIC FOR THE SOLICITATION OF FEATURE REQUESTS AND INTEGRATION FEEDBACK. UNDER NO CIRCUMSTANCES SHOULD YOU DEPLOY OR RUN THIS AT THIS TIME.

---

# Carlo

**Carlo** is an open-source, low-latency **Maker + Taker** trading engine and onchain **Proprietary AMM (`PropAMM`)** on **Monad**, powered by **[Monte](https://monte.trade)** pricing signals and **[Moose](https://moose.trade)** onchain routing.

### How the Pieces Fit Together

```text
  CEX / DEX Feeds ──► Monte (Fair Values & Signals)
                              │
                              ▼
                     Carlo Trading Engine
                    ┌─────────┴─────────┐
                    ▼                   ▼
        Maker (PropAMM Pool)    Taker (Moose Router)
        • Pushes fair prices    • Spots mispriced external pools
          & risk rules onchain  • Sizes & fetches signed Moose quotes
        • Earns spread when     • Swaps atomically using the SAME
          traders swap with you   pool inventory & updates quotes
```

- **Monte** reads live market data (e.g., Coinbase, Hyperliquid, Kuru2) and computes fair prices and auxiliary signals.
- **Maker (`PropAMM`)** is your own onchain liquidity pool on Monad. Carlo updates its fair prices and risk/spread rules onchain; aggregators and traders swap against your pool and pay your spread.
- **Taker (`Moose` / `PropAMMMooseTaker`)** actively arbitrages and rebalances using that **same pool inventory**. When an external DEX routed through Moose offers a profitable price after inventory risk and gas, Carlo executes the swap atomically and reconciles your pool balances in the same transaction.
- **Self-custodied & modular:** Every pool is deployed from `PropAMMFactory` with its own beacon owned strictly by your cold `admin` key (the factory never controls deployed pools). Every trading decision in Rust is swappable without forking.

> **New here?** Read **[`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md)** first for a short, plain-English walkthrough of how Monte, Maker (`PropAMM`), and Taker (`Moose`) work together.

---

## Try It in 2 Minutes (Zero Keys, Zero MON, Zero Deploy)

### Path A — Run the Zero-Dependency Custom Policy Example

No Docker, no RPC node, and no wallet needed. This runs a custom Rust risk policy against balanced and skewed order books in deterministic replay and local shadow mode:

```sh
cargo run -p carlo-inprocess --example custom_policy
```

See [`examples/monte_custom_policy/README.md`](examples/monte_custom_policy/README.md) to export your own Python Monte signal expression and plug it in with zero Rust or TOML edits.

### Path B — Watch Live Market Data in Local Shadow Mode

If you have a sibling `../monte` checkout, you can watch live Monte prices, simulated Maker price pushes, and simulated Moose taker fills against live order books before deploying anything:

```sh
# 1. Start Monte's built-in zero-API-key MON market-data sandbox
cd ../monte && docker compose -f docker/docker-compose.yml up -d

# 2. Check that live in-process Monte feeds and signals are healthy
cd ../carlo
cargo run --release -p carlo-inprocess -- --config config/quickstart.toml --doctor --listen-secs 5

# 3. Run Local Shadow Mode (zero onchain transactions, no .env keys required)
cargo run --release -p carlo-inprocess -- --config config/quickstart.toml --shadow-mode local
```

---

## Choosing a Binary & Rollout Stage

### Two Binaries, One Engine

| Binary | When to Use It |
| --- | --- |
| **`carlo-inprocess`** *(Recommended)* | Runs Monte's `MarketDataEngine` + `SignalGraph` **inline** on Carlo's core thread for lowest latency, custom Rust/Python signals, and direct WebSocket feeds. Accepts Monte `runtime.json`, `strategy.json`, or `valuation.json`. |
| **`carlo-bot`** | Runs the same engine subscribing to an external Monte NATS publisher (`strategy.*.status` or `prop_amm.*`), and provides all operator CLI tools (`init-keys`, `check-config`, `plan-setup`, `doctor`, `inspect`, `shadow-swap`, `plan-upgrade`). |

### Three Safe Rollout Stages

| Stage | Flag | Keys Needed? | What Runs Onchain? |
| --- | --- | --- | --- |
| **1. Local Shadow** | `--shadow-mode local` | No | Nothing — simulates Maker pushes, Maker quotes, and Moose taker fills locally. |
| **2. Onchain Shadow** | `--shadow-mode onchain` | Hot updaters | Real price/risk/wrapper pushes to your deployed `PropAMM` while `shadowMode == true` **blocks all real swaps and taker trades onchain**. Test quotes live with `shadow-swap`. |
| **3. Live** | `--shadow-mode off` *(default)* | Hot updaters | Full live Maker quoting and optional Moose Taker execution (requires cold `admin` to call `setShadowMode(false)`). |

---

## Learning Path & Documentation Map

Follow the guides in order based on what you want to do:

### 1. Understand the System
- **[`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md)** — Beginner-friendly overview of Monte signals, Maker (`PropAMM`), Moose Taker, spreads, inventory skew, and the execution loop.
- **[`docs/RISK_MODEL.md`](docs/RISK_MODEL.md)** — How quotes are priced: spreads, categories vs. token wrappers, Kelly inventory risk, hard caps, execution defenses, and lending health ladders.

### 2. Customize Strategies, Signals & Infrastructure
- **[`examples/monte_custom_policy/README.md`](examples/monte_custom_policy/README.md)** — Shortest hands-on tutorial: Python Monte signal → custom Rust `RiskPolicy` → offline replay & local shadow.
- **[`docs/CUSTOM_MODULES_GUIDE.md`](docs/CUSTOM_MODULES_GUIDE.md)** — Cookbook for swapping `RiskPolicy`, `ExecutionPricer`, `SendScheduler`, `TakerPlanner`, full `Strategy`, `TxTransport`, `ChainFeed`, `CapitalManager`, and bespoke Solidity `takerContract`.
- **[`docs/MODULES.md`](docs/MODULES.md)** — 4-layer deterministic Core architecture and built-in Prometheus `/metrics` reference.

### 3. Deploy & Operate a Pool
- **[`docs/CLI_AND_OPERATIONS.md`](docs/CLI_AND_OPERATIONS.md)** — Step-by-step mainnet onboarding (`init-keys`, deploy, `plan-setup`, `doctor`, shadow-to-live), CLI reference, day-2 runbooks, alerts, and emergency stops.
- **[`config/prop_amm.example.toml`](config/prop_amm.example.toml)** — Annotated reference of every TOML setting, default, range, and warning.

### 4. Deep Dives (Contracts, Security & Low-Level Specs)
- **[`docs/TAKER_SECURITY.md`](docs/TAKER_SECURITY.md)** — **Read before setting `takerContract`**: custody boundaries, caller auth rules, and how `PropAMMMooseTaker` stays safe.
- **[`docs/CONTRACT_ARCHITECTURE.md`](docs/CONTRACT_ARCHITECTURE.md)** — `PropAMMFactory`, self-owned `PropAMMBeacon` + `PropAMMProxy`, role matrix, reentrancy guards, and upgrade attestation.
- **[`docs/CHAIN_FEED.md`](docs/CHAIN_FEED.md)** — Running on hosted RPC vs. plugging in a Monad execution-events listener (`ChainFeed` / NATS JSON) with `ProposalTree` rollback.
- **[`docs/STORAGE_LAYOUT.md`](docs/STORAGE_LAYOUT.md)** — MIP-8 single-page storage layout (`slots 0..127`), Wire v9 headers, and event indexing spec.

---

## Repository Layout

```text
├── contracts/       Solidity contracts (PropAMM, PropAMMFactory, PropAMMMooseTaker) & Foundry tests
├── crates/
│   ├── carlo-core/       Wire v9 codec, ProposalTree DAG, gas scaler, signer, EOA pool, taker/risk math
│   ├── carlo-bot/        Single-threaded EngineCore, Strategy/StandardStrategy, TxBroadcaster, ReplayRunner, CLI
│   └── carlo-inprocess/  Inline Monte engine (InProcessApp, MontePlan, InProcessReplayRunner) & starter examples
├── config/          quickstart.toml, monte_signals.example.json, and full prop_amm.example.toml reference
├── examples/        Python Monte + Rust custom policy starter walkthrough
└── docs/            Guides, operations runbooks, risk math, and low-level specs
```

## Building & Testing

```sh
# Rust workspace (Rust 1.95 pinned in rust-toolchain.toml; expects sibling ../monte checkout)
cargo test --workspace
cargo test --workspace --examples
cargo clippy --workspace --all-targets -- -D warnings

# Smart contracts (Solc 0.8.28; Monad Foundry `foundryup-monad` required only for PropAMM bytecode tests / factory deploy)
cd contracts
forge test -vv
./script/check_monad_size.sh
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
