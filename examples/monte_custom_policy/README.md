# Starter Tutorial: Why Did the Pool Stop Quoting?

[← Back to How It Works](../../docs/HOW_IT_WORKS.md) · [Back to README](../../README.md)

This walkthrough isolates **one Maker risk rule** so you can see exactly how Monte signals connect to custom Rust trading logic — and predict how changing a rule changes Carlo's decisions.

> **Scope note:** This example intentionally disables the Taker (`cfg.taker.enabled = false`) and uses synthetic order-book snapshots so you can observe one Maker quoting rule clearly with no Moose traffic and no wallet keys.

---

## Prerequisites

`carlo-inprocess` compiles against local path dependencies in a sibling `monte` directory:

```text
your-projects/
├── carlo/
└── monte/
```

- **Option A (embedded sample graph):** Requires Rust/Cargo + sibling `../monte` checkout (no Python, no Docker, no wallet).
- **Option B (Python export):** Also requires Python 3.10+.

> **Direct-only apps:** By default `carlo-inprocess` enables `nats-market-data` (pulling in `monte-market-data` and `serde_json/arbitrary_precision`). When feeding `DirectMarketPacket`s directly without NATS market data, pass `default-features = false` in `Cargo.toml` **and** call `.with_disable_nats_market_data(true)` on `InProcessApp` (control subjects `short.*` / `side_control.*` remain independent and are disabled separately via `.with_disable_control_nats(true)`).
>
> **Multi-token graphs:** `@root` auto-binding applies to a single token only; for multi-asset setups use `MontePlan::bind_valuation(...)` per token (see [`docs/CUSTOM_MODULES_GUIDE.md`](../../docs/CUSTOM_MODULES_GUIDE.md#5-programmatic-embedding-and-monte-signal-plans-carlo-inprocess)).

---

## 1. Run the Example

From inside `carlo/`:

```sh
cargo run -p carlo-inprocess --example custom_policy
```

**Expected output:**

```text
Offline deterministic packet replay masks: [15, 3, 15]
Local shadow mask transition -> 15
Local shadow mask transition -> 3
Local shadow mask transition -> 15
Local shadow mask transitions: [15, 3, 15]
```

> **Troubleshooting:** If Cargo reports `failed to read ../monte/crates/config/Cargo.toml`, clone the `monte` repository alongside `carlo` so `../monte` exists relative to `carlo/`.

---

## 2. What Just Happened?

[`custom_policy.rs`](../../crates/carlo-inprocess/examples/custom_policy.rs) feeds the same three simulated order-book snapshots into Carlo twice: once through deterministic offline replay (`InProcessReplayRunner`) and once through the normal event loop in local shadow mode (`InProcessApp::from_plan(...).run(...)`).

An **order book** lists offers to buy (bid) and sell (ask). In all three snapshots, the best bid is **`$0.99`** and the best ask is **`$1.01`**, so the **midpoint** stays at **`$1.000`**. Only the order-book quantities change:

| Snapshot | Units at bid / ask | Midpoint | Microprice | What `BookImbalanceGuard` does | Permission mask |
| --- | ---: | ---: | ---: | --- | ---: |
| 1. Balanced | `100 / 100` | `$1.000` | `$1.000` | Allows quoting both tokens | `15` |
| 2. Heavy buy demand | `900 / 100` | `$1.000` | `$1.008` | Pauses WMON quotes | `3` |
| 3. Balanced again | `100 / 100` | `$1.000` | `$1.000` | Resumes quoting both tokens | `15` |

- **Microprice** weights the ask more heavily when more size sits on the bid:
  `(900 × $1.01 + 100 × $0.99) ÷ 1,000 = $1.008` — that is `+0.8%` (`+80 basis points`, where `1 bp = 0.01%`) above the `$1.000` midpoint.
- **`BookImbalanceGuard`** ([`custom_policy.rs`](../../crates/carlo-inprocess/examples/custom_policy.rs)) overrides one method — `RiskPolicy::compute_compromised_categories` — comparing the `"micro"` and `"mid"` auxiliary signals. Its default threshold is **`30 bps`**, so the `+80 bps` imbalance pauses WMON quoting (while leaving all default safety checks intact).
- **What `[15, 3, 15]` means:** A **mask** packs bid/ask permissions into one integer (2 bits per token).
  - `15` (`0b1111`): both bid and ask are enabled for both USDC and WMON.
  - `3` (`0b0011`): only USDC permissions remain; because a USDC/WMON swap needs both tokens, the pair pauses.
  - `15` (`0b1111`): permissions reopen once the book balances.
  *(These numbers report quoting permissions, not trade fills or PnL.)*

---

## 3. Prediction Exercise: Which Edit Changes the Result?

Before running anything, predict what happens under two different changes:

1. **Change the Python fair-value formula** from 50% microprice / 50% midpoint to 75% / 25% (or change `--instrument COINBASE.BTCUSD`).
2. **Raise the Rust policy threshold** from `30 bps` to `90 bps`.

| Experiment | Fair-value estimate (middle row) | Permission mask transitions |
| --- | ---: | --- |
| Default 50/50 weights, `30 bps` threshold | `$1.004` | `[15, 3, 15]` |
| 75/25 weights (or `--instrument COINBASE.BTCUSD`), `30 bps` threshold | `$1.006` | `[15, 3, 15]` |
| Default 50/50 weights, **`90 bps`** threshold | `$1.004` | `[15]` *(never pauses)* |

**Why?**
- [`export_signal.py`](./export_signal.py) controls the **fair-value estimate** (`@root`). Changing weights changes the estimated fair price (`$1.004 → $1.006`), and Carlo auto-rebinds the new generated `valuation_id` without editing Rust or TOML — but the gap between `micro` (`$1.008`) and `mid` (`$1.000`) is still `80 bps`, so the `30 bps` rule still pauses WMON!
- Raising the **Rust risk rule threshold** to `90 bps` allows the `80 bps` tilt, so WMON never pauses and only `[15]` is recorded.

Try both right now:

```sh
# 1. Test a 90 bps threshold — watch [15, 3, 15] change to [15]!
cargo run -p carlo-inprocess --example custom_policy -- --max-tilt-bps 90

# 2. Export a fresh graph from Python Monte (rebinds @root and instrument automatically)
PYTHONPATH=../monte/src python3 examples/monte_custom_policy/export_signal.py \
  --instrument COINBASE.BTCUSD \
  --out /tmp/btc_valuation.json

cargo run -p carlo-inprocess --example custom_policy -- --valuation /tmp/btc_valuation.json
```

---

## Choose Your Next Step

- **Write your own risk rule, pricer, scheduler, or taker planner:** [`docs/CUSTOM_MODULES_GUIDE.md`](../../docs/CUSTOM_MODULES_GUIDE.md#which-hook-should-i-customize)
- **Learn how `PropAMM` calculates swap quotes and inventory limits:** [`docs/RISK_MODEL.md`](../../docs/RISK_MODEL.md#tldr-for-beginners)
- **Inspect the default quickstart Taker settings:** [`config/quickstart.toml`](../../config/quickstart.toml)
