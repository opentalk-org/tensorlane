#!/usr/bin/env bash
# Check the three Rust libraries. Use scripts/gate.sh for focused development checks.
set -euo pipefail
cd "$(dirname "$0")/.."
logs="${TL_EVIDENCE:-$(mktemp -d)}"
mkdir -p "$logs"
echo "Writing verification logs to $logs"
cargo fmt --check 2>&1 | tee "$logs/fmt"
python3 scripts/size.py | tee "$logs/size"
python3 scripts/dag.py | tee "$logs/dag"
cargo clippy --all-targets --locked -- -D warnings 2>&1 | tee "$logs/clippy"
cargo test --workspace --locked 2>&1 | tee "$logs/workspace"
while read -r package; do
    echo "Testing $package"
    cargo test -p "$package" --locked --quiet 2>&1
done < <(cargo metadata --locked --no-deps --format-version=1 | python3 -c 'import json,sys; print(*(p["name"] for p in json.load(sys.stdin)["packages"]),sep="\n")') | tee "$logs/packages"
python3 scripts/proof.py | tee "$logs/proof"
python3 scripts/audit.py "$logs" | tee "$logs/audit"
