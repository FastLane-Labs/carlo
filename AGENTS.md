# Repository Instructions

## What Carlo Is

Carlo is a **public, lean, ultra-low-latency execution framework** and smart-contract stack (`PropAMM` maker + Moose taker) for Monad, built to run alongside `monte` and be customized downstream without forking. It provides core execution infrastructure, pluggable traits/hooks, and minimal reference defaults (`StandardStrategy`, `DefaultRiskPolicy`, `DefaultExecutionPricer`, `DefaultSendScheduler`, `MooseTakerPlanner`) intended to be overridden.

## Strict Confidentiality (Zero Strategy Leakage)

Carlo is public; downstream bots and strategies built on it are private and proprietary.

- **Never name, describe, or allude to any private/downstream bot, strategy, repository, component name, wallet, config, or incident** anywhere in Carlo — code, comments, tests, docs, commits, PRs, issues, or **PR reviews**.
- Frame every change, issue, or hook strictly as a **generic framework capability** (never cite a downstream component or strategy to justify why a change is needed).
- Scan diffs, commit messages, and review text before posting to ensure zero proprietary terms or design details leak.

## Framework vs. Downstream Customization

If a change adds a **generic integration point** or makes shared execution **faster or more correct for everyone**, put it in `carlo`. If it encodes **trading opinions, alpha, or bespoke heuristics** (pricing/lean/skew, bidding, send timing, custom risk/inventory rules, venue tactics), keep it in a downstream crate implementing Carlo's traits.

## Performance, Simplicity & Reviews

- **Respect the onchain/offchain split:** Core inventory, cap, and risk-curve invariants live in `PropAMM.sol`. The offchain backend does not need a perfect model of every corner case — do not duplicate onchain enforcement offchain.
- **Don't over-engineer replaceable defaults:** Built-in default modules are starting points meant to be swapped out. Fix universal safety/correctness bugs and onboarding friction, not bespoke optimizations or niche edge cases.
- **Protect every strategy's clock budget:** Never add allocations, locks, copies, scans, RPC calls, or bookkeeping to shared hot paths (`EngineCore`, event ingress, `WorldState`, `TxBroadcaster`, `MonteSignalProcessor`) for rare edge cases or default-module needs. Make non-universal cost opt-in via hooks or config flags, and prefer extending existing traits over adding new layers.
- **Triaging reviews and audits:** Reject or push downstream any finding that nitpicks a replaceable default module or proposes a rare-edge-case fix that taxes hot-path latency or adds structural complexity.

## Contracts, Commits & Verification

- Keep `contracts/` changes minimal and preserve ABI/routing compatibility with external integrators. Verify contract edits inside `contracts/` with `forge test -vv` and `./script/check_monad_size.sh` (Solc `0.8.28`; `foundryup-monad` for bytecode/factory tests).
- Use Conventional Commits (`type(scope): summary`). Keep `config/prop_amm.example.toml` aligned with `crates/carlo-core/src/config.rs`.
- Building the Rust workspace requires a sibling `../monte` checkout. Run sequentially before opening a PR (skip only for pure Markdown changes):
  ```sh
  cargo test --workspace
  cargo test --workspace --examples
  cargo clippy --workspace --all-targets -- -D warnings
  RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
  ```
