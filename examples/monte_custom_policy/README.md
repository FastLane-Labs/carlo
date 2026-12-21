# Monte + Carlo Custom Policy Starter

This starter demonstrates the shortest path from authoring a signal expression in Python (Monte) to running custom Rust trading logic in Carlo — without dealing with transaction signing, nonce management, chain recovery, or hand-copied generated signal IDs.

## What It Demonstrates

1. **Author & export a signal in Python** ([`export_signal.py`](./export_signal.py)): builds a `Microprice` + `Midpoint` valuation expression and writes its dependency closure with Monte's `save_signal()`, attaching stable aliases (`micro`, `mid`) in `metadata.aliases`.
2. **Auto-bind `@root` and required aliases in Rust** ([`custom_policy.rs`](../../crates/carlo-inprocess/examples/custom_policy.rs)): loads the artifact via `MontePlan::from_json(...).require_aux(...).validate()`, binding the token's valuation key to `@root` (`ROOT_VALUATION_SENTINEL`) so changing the Python expression never requires updating generated IDs in TOML or Rust.
3. **Customize one narrow policy hook**: overrides `RiskPolicy::compute_compromised_categories` using pre-resolved `AuxSlot`s (`"micro"`, `"mid"`) to hold category 1 when book tilt exceeds an illustrative threshold.
4. **Verify identically in offline packet replay & local shadow mode**: drives the exact same strategy through `InProcessReplayRunner` (deterministic injected clocks, zero network) and programmatic `InProcessApp::from_plan(...).run(...)` in `ShadowMode::Local`.

## Run It

### Option A: Zero-dependency run (embedded sample graph)

```bash
cargo run -p carlo-inprocess --example custom_policy
```

### Option B: Export a fresh graph from Python Monte and run against it

Assuming the `monte` repository sits alongside this checkout (`../monte`):

```bash
PYTHONPATH=../monte/src python3 examples/monte_custom_policy/export_signal.py \
  --out /tmp/mon_valuation.json

cargo run -p carlo-inprocess --example custom_policy -- \
  --valuation /tmp/mon_valuation.json
```

Try changing the expression weights in `export_signal.py`, re-running the export script, and re-running `cargo run`: the generated `valuation_id` changes, and Carlo rebinds `@root` and `micro`/`mid` automatically without editing Rust or TOML.
