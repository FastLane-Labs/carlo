# Starter Tutorial: Python Monte Signal + Custom Rust Policy

This is the fastest way to go from writing a pricing signal in **Monte** to running custom trading logic in **Carlo** — with zero wallet keys, zero manual signal-ID copying, and zero boilerplate for signing, nonces, or reorgs.

> New to how Monte, Carlo, and Moose fit together? Read [`docs/HOW_IT_WORKS.md`](../../docs/HOW_IT_WORKS.md) first.

## What This Example Does

1. **Defines a valuation in Python ([`export_signal.py`](./export_signal.py)):** Combines `Microprice` and `Midpoint` into a fair-value `Expression`, exports the graph via Monte's `save_signal()`, and records stable names (`micro`, `mid`) in `metadata.aliases`.
2. **Auto-binds signals in Rust ([`custom_policy.rs`](../../crates/carlo-inprocess/examples/custom_policy.rs)):** Loads the JSON with `MontePlan::from_json(...).require_aux(...).validate()`. The token's valuation key is set to `@root`, so editing the Python expression never requires copying new generated IDs into TOML or Rust.
3. **Customizes one risk hook (`BookImbalanceGuard`):** Overrides `RiskPolicy::compute_compromised_categories` using fast `AuxSlot` reads (`"micro"`, `"mid"`) to hold category 1 whenever order-book tilt exceeds an illustrative threshold.
4. **Verifies `[15, 3, 15]` quote-mask transitions twice:**
   - Balanced book → both categories open (`mask = 15`)
   - Skewed book → category 1 held (`mask = 3`)
   - Balanced book again → reopened (`mask = 15`)
   Runs identically in deterministic offline replay (`InProcessReplayRunner`) and programmatic local shadow mode (`InProcessApp::from_plan(...).run(...)`).

## Run It

### Option A — Instant Run (No Python or `../monte` Checkout Needed)

Uses an embedded sample graph:

```sh
cargo run -p carlo-inprocess --example custom_policy
```

### Option B — Export a Fresh Graph From Python Monte

With a sibling `../monte` checkout:

```sh
PYTHONPATH=../monte/src python3 examples/monte_custom_policy/export_signal.py \
  --out /tmp/mon_valuation.json

cargo run -p carlo-inprocess --example custom_policy -- \
  --valuation /tmp/mon_valuation.json
```

Try changing the expression weights or passing `--instrument COINBASE.BTCUSD` to `export_signal.py` and re-running `custom_policy`: the generated `valuation_id` and instrument change automatically without editing Rust or TOML.

**Next step:** See [`docs/CUSTOM_MODULES_GUIDE.md`](../../docs/CUSTOM_MODULES_GUIDE.md) to customize pricing, send scheduling, taker venues, relays, or chain feeds.
