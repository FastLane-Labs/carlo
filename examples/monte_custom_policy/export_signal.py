#!/usr/bin/env python3
"""Export a Monte valuation Signal graph with stable auxiliary aliases for Carlo.

Usage (from the Carlo repo root with a sibling `monte` checkout):
    PYTHONPATH=../monte/src python3 examples/monte_custom_policy/export_signal.py \
        --out /tmp/mon_valuation.json

Then run Carlo's `custom_policy` example against the exported artifact:
    cargo run -p carlo-inprocess --example custom_policy -- \
        --valuation /tmp/mon_valuation.json

Edit the expression below (for example changing the blend weights), re-run this script,
and re-run the Rust example — `@root` + `metadata.aliases` rebind automatically without
editing generated signal IDs in TOML or Rust.
"""

from __future__ import annotations

import argparse
from pathlib import Path

from monte.fitting.valuation import save_signal
from monte.signals import Microprice, Midpoint


def main() -> None:
    parser = argparse.ArgumentParser(description="Export a Monte valuation artifact for Carlo")
    parser.add_argument(
        "--instrument",
        default="COINBASE.MONUSD",
        help="Monte instrument ID (default: COINBASE.MONUSD)",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path("/tmp/mon_valuation.json"),
        help="Output JSON path (default: /tmp/mon_valuation.json)",
    )
    args = parser.parse_args()

    micro = Microprice(args.instrument)
    mid = Midpoint(args.instrument)
    # Edit this expression freely — Carlo binds to `@root` automatically!
    fair_value = 0.5 * micro + 0.5 * mid

    save_signal(
        args.out,
        fair_value,
        metadata={
            "aliases": {
                "micro": micro.id,
                "mid": mid.id,
            }
        },
    )
    print(f"Exported Monte valuation artifact -> {args.out}")
    print(f"  valuation_id (@root): {fair_value.id}")
    print(f"  alias 'micro':        {micro.id}")
    print(f"  alias 'mid':          {mid.id}")


if __name__ == "__main__":
    main()
