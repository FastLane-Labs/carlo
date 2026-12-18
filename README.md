# Monte PropAMM

A clean, configurable, open-source starter stack for launching and operating your own **Proprietary AMM (Prop AMM)** on **Monad**, powered by **[Monte](https://monte.trade)** valuations and risk inputs.

Every Prop AMM is deployed from a single permissionless, **UUPS-upgradeable** factory (`PropAMMFactory` behind `ERC1967Proxy`) as a self-owned **OpenZeppelin `BeaconProxy`** with its own **`UpgradeableBeacon`** owned directly by the user's `admin` key — the factory retains **zero authority or upgrade privileges** over any deployed Prop AMM after deployment.

## Key Properties

- **Upgradeable Factory, Official Implementation Registry & Self-Owned Beacon Proxies:** `PropAMMFactory` (UUPS `ERC1967Proxy`) tracks all official aggregator-supported `PropAMM` implementations in an append-only array + status map (`Supported` / `Deprecated`), deploys new pools with `latestImplementation` without ever touching existing pools, and exposes cold-start / live validation views (`isValidPropAMM`, `isValidPropAMMs`, `isSupportedImpl`, `isLatestImpl`, `getLatestImpl`, `getImplementations`, `getSupportedImplementations`) alongside `PropAMMDeployed(...)` events so aggregators and bots (such as Takerbot and Moose) can discover and validate Prop AMMs without restarts.
- **MIP-8 Single-Page Storage (`slots 0..127`):** All hot quoting and swapping state — including up to **20 dynamically registered tokens**, token addresses, directed pair enablement flags, configurable execution defenses, inventory accounting, and xStock multipliers — resides strictly inside the first 128 storage slots (one Monad MIP-8 page). See [docs/STORAGE_LAYOUT.md](docs/STORAGE_LAYOUT.md).
- **Documented End-to-End Risk & Quoting Model:** Categories vs. token wrappers (`wrapper_kind = 0/1/2`), portfolio Kelly covariance penalties, quadratic size fees, block-age spread widening, gross inventory caps, execution defenses, and automated Neverland/Euler health ladders are fully explained in [docs/RISK_MODEL.md](docs/RISK_MODEL.md), with per-parameter tuning bounds, dependencies, and loss-of-funds warnings inline in [config/prop_amm.example.toml](config/prop_amm.example.toml).
- **ThogAMM Interface & Event Parity:** Implements `IPropAMM` (`makerQuoteExactInput`, `makerQuoteExactInputCached`, `preheatMakerQuote`, `makerSwapExactInput`, `swapWithExtraFees`), ERC-7815 (`price`, `swap`, `getLimits`, `getCapabilities`, `getTokens`, `getPoolIds`), and `IPropAMMRegistry` (`getPoolData`, `addNewToken`, `retireToken`, `replaceToken`), emitting the same event signatures as ThogAMM plus explicit events for token/pair enablement and defense config updates.
- **Pairs & Tokens Default to OFF:** Newly listed tokens and pairs are disabled by default until explicitly enabled by your `admin` key (`setTokenEnabled`, `setPairEnabled`, `setDirectedPairEnabled`).
- **Configurable Onchain Defenses (Storage Slot 3):** FastLane warm-account detection, 3-tier priority-fee friction, and same-block fresh-price discounts are all stored on `DEFENSE_CONFIG` (slot 3) and freely configurable or toggleable by `admin`.
- **Standard Crypto Tokens + Rebasing xStocks:** Supports ordinary ERC-20 tokens and rebasing xStocks (`addNewTokenWithRebasing(token, true)`), including share accounting, `transferDust`, stale-multiplier checks, and automated permissionless `syncMultipliers`.
- **Onchain Borrows (Neverland & Euler) OR Offchain Shorts (Monte):** Supports atomic onchain collateral/borrows via Neverland and dynamic Euler EVK vaults (plus optional automated borrow, collateral, cross-venue reallocation, and liquidation-protection maintenance via the least-privilege `lendingManager` role), offchain short positions fed from Monte (`strategy.*.status` or direct NATS subjects), or both simultaneously.
- **Configurable Taker Contract & Optional Moose Taker (Starts Blank):** Hold shared inventory that your own deployed taker contract can trade with, automatically reconciling onchain inventory and updating maker quotes atomically. Includes an optional, maximally simple reference Moose taker (`PropAMMMooseTaker.sol` + `[taker]` bot loop) that computes inventory leans, Kelly risk, volume-rate, wrapper curves, and `minAmountOut` onchain using the exact Maker formulae, sizes trades from Monte's onchain market rate + Moose liquidity depth + configurable `taker_volume_buffer`, and fires via a simplified `required_surplus_gas_multiplier` gate through Moose's `swapDirect` adaptive router. **Read [docs/TAKER_SECURITY.md](docs/TAKER_SECURITY.md) before ever setting `takerContract`.**
- **Blank-Slate Monte Integration:** Bring your own valuations, spreads, and risk configuration in Monte — run either:
  1. `prop-amm-bot` consuming Monte over NATS (`strategy.*.status` and/or direct JSON subjects), or
  2. `monte-prop-amm-inprocess` embedding Monte's `MarketDataEngine` + `SignalGraph` directly in-process.
- **Simple, Configurable Cadence + FastLane / PGA Fallback:** Triggers on `max_blocks` (default **3** blocks, 300ms each), `price_move_bps` (default **6 bps**), or `spread_move_pct` (default **30%** of spread) — with **zero validator-specific timing or latency tracking**. Uses a separate set of thresholds for FastLane, polls the FastLane validator schedule API, and automatically falls back to a Priority Gas Auction (PGA) when the upcoming validator does not run FastLane.
- **Auto-Scaling Gas Limits:** Automatically scales transaction gas limits (`pushPrices`, `pushRiskParams`, `pushWrapperParams`, `syncMultipliers`) as tokens are added/retired, verified via `eth_estimateGas`.
- **RPC-Polling-First EOA Rotation, Nonce Desync Recovery & Least-Privilege Refills:** Rotates across approved updater EOAs, guards against lagging-RPC nonce rollbacks, manages WMON/MON reserves, and runs atomic single-tx refills (`PropAMM.refillUpdaters`) via a dedicated least-privilege `gasRefiller` role so your root `admin` / beacon-owner key stays completely off hot bot servers.

## Repository Layout

```text
├── contracts/                   # Foundry Solidity workspace (Solc 0.8.28)
│   ├── src/
│   │   ├── PropAMMFactory.sol   # UUPS-upgradeable singleton factory & official implementation registry (zero post-deploy authority over pools)
│   │   ├── PropAMM.sol          # MIP-8 single-page PropAMM implementation
│   │   ├── PropAMMMooseTaker.sol # Optional Moose swapDirect taker using exact Maker risk formulae onchain
│   │   ├── interfaces/          # IPropAMM, IERC7815, IPropAMMRegistry, IPropAMMTaker, IMooseAggregator, Neverland, Euler
│   │   └── libraries/           # Storage, PoolData, Inventory, RoutingMath, Caps, QuoteCache, RiskPublication, Lending
│   ├── script/                  # DeployFactory.s.sol, DeployPropAMM.s.sol, DeployMooseTaker.s.sol, check_monad_size.sh
│   └── test/                    # Foundry tests including MIP-8 page access & PropAMMMooseTaker verification
├── crates/
│   ├── prop-amm-core/           # Wire v9 codec, auto gas scaler, cadence engine, EIP-1559 signer, EOA pool, refill, lending & taker sizing/fire gate
│   ├── prop-amm-bot/            # Async Tokio daemon: RPC poller, FastLane leader API, Monte NATS, Moose taker client, xStock sync, gasRefiller & lending maintenance
│   └── monte-inprocess/         # Unified workspace member: in-process Monte SignalRunner (`../monte`, Rust 1.95+)
├── config/
│   └── prop_amm.example.toml    # Blank-slate template with full parameter reference & tuning guide
└── docs/
    ├── RISK_MODEL.md            # Complete quoting, Category vs. Wrapper, Kelly, caps, defense & lending risk model
    ├── STORAGE_LAYOUT.md        # Exact MIP-8 Page 0 slot & bit specification
    └── TAKER_SECURITY.md        # Critical security guide for configurable takerContract
```

## Quick Start

### 1. Clone & Build Smart Contracts

```sh
git clone --recursive https://github.com/thogard785/monte-prop-amm.git
cd monte-prop-amm/contracts
forge test -vv
forge test --network monad
./script/check_monad_size.sh
```

(If you already cloned without `--recursive`, run `git submodule update --init --recursive`.)

### 2. Deploy Your Prop AMM from the Factory

> **Monad Foundry requirement:** `PropAMM` is ~95 KB (within Monad's 128 KiB limit, above Ethereum's 24 KiB EIP-170 limit). Install Monad's Foundry build (`foundryup-monad`) and pass `--network monad` to `forge script` / `forge test`.

Pass your Foundry broadcast signer explicitly via `--private-key "$DEPLOYER_PRIVATE_KEY"` or `--account <keystore>` (`PROP_AMM_ADMIN` sets the *beneficiary* admin/beacon owner, not the Foundry broadcast key).

Deploy the singleton factory (factory operator only):

```sh
cd contracts
forge script script/DeployFactory.s.sol \
  --network monad \
  --rpc-url "$MONAD_RPC_URL" \
  --private-key "$DEPLOYER_PRIVATE_KEY" \
  --broadcast
```

Deploy your own self-owned Prop AMM (dedicated `UpgradeableBeacon` + `BeaconProxy` owned by `PROP_AMM_ADMIN`):

```sh
cd contracts
FACTORY_ADDRESS=0x... PROP_AMM_ADMIN=0xYOUR_ADMIN \
  forge script script/DeployPropAMM.s.sol \
  --network monad \
  --rpc-url "$MONAD_RPC_URL" \
  --private-key "$DEPLOYER_PRIVATE_KEY" \
  --broadcast
```

Optional: deploy your own dedicated Moose taker contract bound immutably to your `PropAMM` proxy and Monad's `MooseAggregator` (`0xD1B844a2443704BCB2f737A7434513437438B65e`):

```sh
cd contracts
PROP_AMM_ADDRESS=0xYOUR_PROP_AMM PROP_AMM_ADMIN=0xYOUR_ADMIN \
  forge script script/DeployMooseTaker.s.sol \
  --network monad \
  --rpc-url "$MONAD_RPC_URL" \
  --private-key "$DEPLOYER_PRIVATE_KEY" \
  --broadcast
```

### 3. Onchain Setup Checklist

Using your cold `admin` key on your new `PropAMM` proxy:

1. Approve your updater EOAs: `setUpdaters([eoa1, eoa2, ...], [true, true, ...])`
2. Set your least-privilege `gasRefiller` EOA (so your root `admin` key stays out of `.env`!): `setGasRefiller(refillerEoa)` (and configure `setNativeBidReserveFloor` / `setNativeBidReserveTarget` if using FastLane bids).
3. Optional: if using automated onchain borrow/collateral maintenance (`[lending]`), configure Neverland (`configureNeverland`, `setNeverlandBorrowAssets`) and/or Euler (`configureEuler`, `setEulerVault`) and set your least-privilege `lendingManager` EOA via `setLendingManager(lendingManagerEoa)`.
4. List tokens: `addNewToken(...)` (or `addNewTokenWithRebasing(..., true)` for xStocks)
5. Set gross inventory caps (`admin`-only): `setInventoryCaps(tokens, tokenLimits, categories, categoryLimits)`
6. **Fund inventory via `depositToken(token, amount)`** (which updates the Page 0 inventory ledger and emits `MakerInventoryUpdated` atomically so category caps immediately reflect every balance). If you transfer ERC-20 tokens directly instead of using `depositToken`, call `syncInventory([token, ...])` right after transferring (or deposit before calling `addNewToken`). For native MON, send directly to the proxy.
7. Review / customize execution defenses if desired: `setDefenseConfig(...)` (defaults match ThogAMM model-3)
8. Enable tokens and pairs explicitly (all default to **OFF**; newly added tokens also stay gated by per-token risk/wrapper readiness until the bot publishes risk + wrappers for the new generation, without halting existing pairs):
   - `setTokenEnabled(token, true)`
   - `setPairEnabled(tokenA, tokenB, true)` (or `setDirectedPairEnabled(tokenIn, tokenOut, true)`)
9. Optional: only after reading [docs/TAKER_SECURITY.md](docs/TAKER_SECURITY.md), deploy your own `PropAMMMooseTaker` (via `script/DeployMooseTaker.s.sol`) or your own strictly user-controlled taker contract, register it with `setTakerContract(yourTaker)`, and enable `[taker]` + `[[taker.pairs]]` in your TOML config.

### 4. Configure & Run the Rust Publisher (Rust 1.95+ alongside `../monte`)

This repository is a unified Cargo workspace built alongside a sibling `../monte` checkout (matching Monte's `rust-toolchain.toml` = Rust `1.95+`). Both `prop-amm-bot` (NATS mode) and `monte-prop-amm-inprocess` (in-process Monte `SignalRunner` mode) compile and test together under `cargo test --workspace`.

`prop-amm-bot` automatically loads `.env` from the current working directory at startup (without overwriting already-exported shell variables).

```sh
cp config/prop_amm.example.toml config/prop_amm.toml
cp .env.example .env
# Edit config/prop_amm.toml and .env with your deployed PropAMM address, Monte keys,
# updater keys, and least-privilege gasRefiller / lendingManager keys (keep admin cold!)

cargo test --workspace
cargo run --release -p prop-amm-bot -- check-config --config config/prop_amm.toml
cargo run --release -p prop-amm-bot -- inspect --config config/prop_amm.toml
cargo run --release -p prop-amm-bot -- run --config config/prop_amm.toml
```

*(To syntax-check the unedited placeholder template, pass `--allow-template` to `check-config`.)*

### In-Process Monte `SignalRunner` Mode

```sh
cargo run --release -p monte-inprocess -- \
  --config config/prop_amm.toml \
  --monte-strategy /path/to/your/monte/strategy.json
```

## License

MIT — see [LICENSE](LICENSE).
