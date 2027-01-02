# Carlo

**Carlo** is an open-source, low-latency onchain execution engine and smart-contract stack for **Monad**, built to run alongside **[Monte](https://github.com/monad-xyz/monte)**.

Together, Monte and Carlo split market intelligence from onchain execution:

- **[Monte](https://github.com/monad-xyz/monte)** handles the market-data, valuation, and signal work: ingesting CEX/DEX feeds, computing fair values, onchain market rates, auxiliary signals, and offchain hedge/position inputs (authored in Python or Rust).
- **Carlo** turns Monte's signals into live execution on the Monad blockchain against a **single shared pool of tokens**, bringing together:
  - **Maker (`PropAMM`)**: your own onchain proprietary AMM contract on Monad that holds pool inventory, quotes incoming swaps from Monte's fair values plus your spreads/risk rules, and enforces inventory caps.
  - **Taker (`Moose`)**: Carlo's built-in active taker (`MooseTakerPlanner` + `PropAMMMooseTaker`) that checks external liquidity against Monte's signals and gas costs, routes swaps through Moose using that **same pool inventory**, and reconciles pool balances atomically.

Carlo is **modular and customizable without forking**. Start with the built-in defaults, then swap in your own bespoke trading strategy, risk controls, bidding and fee logic, send-timing schedule, custom market-data or chain feeds, transaction transport, capital manager, or Solidity taker contract whenever you need them.

```text
  Market Data ──► Monte (fair-value estimates & signals)
                         │
                         ▼
                 Carlo (onchain execution)
                  ┌──────┴──────┐
                  ▼             ▼
        PropAMM (Maker)    Moose (Taker routing)
        Holds pool tokens  Routes swaps against other
        & quotes incoming  DEXs using the same pool
        swaps onchain      inventory & updates balances
```

---

## Start Here (Recommended Learning Path)

Follow these steps in order if you are new to Monte and Carlo:

1. **Understand one real decision (no install needed):** Read **[`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md)** — walks through a single concrete USDC/WMON trade showing how Maker quotes work and why Carlo accepts or skips a Moose Taker opportunity.
2. **See a rule change quoting permissions:** Read **[`examples/monte_custom_policy/README.md`](examples/monte_custom_policy/README.md)** — explains a simulated balanced → imbalanced → balanced order book (`[15, 3, 15]`) and lets you predict what happens when you change the valuation formula vs. the risk threshold.
3. **Choose your next step:**
   - **Strategy author (customize signals, risk, or taking):** [`docs/CUSTOM_MODULES_GUIDE.md`](docs/CUSTOM_MODULES_GUIDE.md#which-hook-should-i-customize) · [`docs/RISK_MODEL.md`](docs/RISK_MODEL.md#tldr-for-beginners)
   - **Engine / infrastructure integrator:** [`docs/MODULES.md`](docs/MODULES.md) · [`docs/CHAIN_FEED.md`](docs/CHAIN_FEED.md)
   - **Contract / operations reference (advanced):** [`docs/CLI_AND_OPERATIONS.md`](docs/CLI_AND_OPERATIONS.md) · [`docs/CONTRACT_ARCHITECTURE.md`](docs/CONTRACT_ARCHITECTURE.md) · [`docs/TAKER_SECURITY.md`](docs/TAKER_SECURITY.md)

---

## Monad mainnet factory

The `PropAMMFactory` proxy on Monad mainnet (chain ID `143`) is `0x988B2AEd8E321cD04Bb34585F9edc05B054429c4`. View it on [Monadscan](https://monadscan.com/address/0x988B2AEd8E321cD04Bb34585F9edc05B054429c4#code) or [MonadVision](https://monadvision.com/address/0x988B2AEd8E321cD04Bb34585F9edc05B054429c4).

The example configs already set `contract.factory_address` to this proxy. After you [deploy a pool](docs/CLI_AND_OPERATIONS.md#2-advanced-reference--pool-deployment--onboarding), set `contract.prop_amm_address` to the pool proxy emitted in `PropAMMDeployed`.

## Reference Index

Every guide in [`docs/`](docs/README.md) answers one focused question:

| If you want to… | Read |
| --- | --- |
| Understand how Monte and Carlo (Maker `PropAMM` + Moose Taker) work on one worked trade | [`docs/HOW_IT_WORKS.md`](docs/HOW_IT_WORKS.md) |
| Walk through and modify a simulated quoting decision | [`examples/monte_custom_policy/README.md`](examples/monte_custom_policy/README.md) |
| Pick which Rust hook or adapter to replace | [`docs/CUSTOM_MODULES_GUIDE.md`](docs/CUSTOM_MODULES_GUIDE.md#which-hook-should-i-customize) |
| Understand spreads, inventory skew, caps, and wrappers | [`docs/RISK_MODEL.md`](docs/RISK_MODEL.md) |
| See the 4-layer engine architecture and Prometheus metrics | [`docs/MODULES.md`](docs/MODULES.md) |
| Connect an execution-events feed or HTTP RPC | [`docs/CHAIN_FEED.md`](docs/CHAIN_FEED.md) |
| Review CLI diagnostics, shadow modes, and operator runbooks *(advanced)* | [`docs/CLI_AND_OPERATIONS.md`](docs/CLI_AND_OPERATIONS.md) |
| Review every TOML setting, default, and bound | [`config/prop_amm.example.toml`](config/prop_amm.example.toml) |
| Review Solidity custody boundaries, contracts, and storage layout | [`docs/TAKER_SECURITY.md`](docs/TAKER_SECURITY.md) · [`docs/CONTRACT_ARCHITECTURE.md`](docs/CONTRACT_ARCHITECTURE.md) · [`docs/STORAGE_LAYOUT.md`](docs/STORAGE_LAYOUT.md) |

---

## Repository Layout

```text
├── contracts/       Solidity contracts (PropAMM, PropAMMFactory, PropAMMMooseTaker) & Foundry tests
├── crates/
│   ├── carlo-core/       Wire v9 codec, ProposalTree DAG, gas scaler, signer, EOA pool, taker/risk math
│   ├── carlo-venues/     Deterministic, Copy-on-Write, reorg-proof venue models, curves, overrides & triggers
│   ├── carlo-bot/        Single-threaded EngineCore, Strategy/StandardStrategy, TxBroadcaster, ReplayRunner, CLI
│   └── carlo-inprocess/  Inline Monte runner (InProcessApp, MontePlan, InProcessReplayRunner) & starter examples
├── config/          quickstart.toml, monte_signals.example.json, and prop_amm.example.toml reference
├── examples/        Python Monte + Rust custom policy starter tutorial
└── docs/            Guides, operations reference, risk math, and low-level specs
```

---

## Local Development Prerequisites

Building the Rust workspace (including `carlo-inprocess` and the starter example) requires a **sibling `monte` checkout** next to `carlo`, because `carlo-inprocess` links directly against the local Monte crates (`../monte/crates/*`):

```text
your-projects/
├── carlo/
└── monte/
```

| Requirement | Offline tests & embedded starter example | Custom Python signal export | Local shadow with live feeds |
| --- | --- | --- | --- |
| Rust toolchain (see `rust-toolchain.toml`) & Cargo | Yes | Yes | Yes |
| `carlo` checkout | Yes | Yes | Yes |
| Sibling `../monte` checkout | **Yes** | **Yes** | **Yes** |
| Python 3.10+ | No | Yes | No (for supplied graph) |
| Docker (Monte sandbox) | No | No | Yes (for local sandbox) |
| Wallet / signing keys | No | No | No |

### Offline Verification & Synthetic Replay

With `carlo/` and `monte/` checked out side by side:

```sh
# Run the full offline Rust test suite and examples (zero RPC, zero keys, zero network)
cargo test --workspace
cargo test --workspace --examples

# Run the Maker custom-policy starter (deterministic replay + synthetic local shadow)
cargo run -p carlo-inprocess --example custom_policy
```

See [`examples/monte_custom_policy/README.md`](examples/monte_custom_policy/README.md) for the expected output, what `[15, 3, 15]` means, and the threshold prediction exercise.

## Build & Lint Checks

```sh
# Rust workspace (requires sibling ../monte checkout)
cargo test --workspace
cargo test --workspace --examples
cargo clippy --workspace --all-targets -- -D warnings

# Smart contracts (Solc 0.8.28; foundryup-monad required for PropAMM bytecode tests / factory deploy)
cd contracts
forge test -vv
./script/check_monad_size.sh
```

## License

Apache-2.0 — see [LICENSE](LICENSE).
