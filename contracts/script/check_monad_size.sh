#!/usr/bin/env bash
# Verifies PropAMM fits within Monad's 128 KiB runtime limit and PropAMMFactory
# fits within the standard 24 KiB limit.
set -euo pipefail

cd "$(dirname "$0")/.."
forge build --skip test >/dev/null
python3 - <<'PY'
import json
from pathlib import Path

checks = [
    ("out/PropAMM.sol/PropAMM.json", "PropAMM", 131072),
    ("out/PropAMMFactory.sol/PropAMMFactory.json", "PropAMMFactory", 24576),
    ("out/PropAMMMooseTaker.sol/PropAMMMooseTaker.json", "PropAMMMooseTaker", 24576),
]
for path, name, limit in checks:
    data = json.loads(Path(path).read_text())
    runtime = data["deployedBytecode"]["object"]
    assert runtime.startswith("0x"), f"invalid runtime bytecode in {path}"
    size = (len(runtime) - 2) // 2
    assert size <= limit, f"{name} exceeds limit: {size}/{limit} bytes"
    print(f"Runtime size OK: {name} {size}/{limit} bytes")
PY
