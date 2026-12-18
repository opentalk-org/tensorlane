#!/usr/bin/env bash
# Check the whole workspace, then each package independently.
set -euo pipefail
cd "$(dirname "$0")/.."
logs="${TL_EVIDENCE:-$(mktemp -d)}"
mkdir -p "$logs"
echo "Writing verification logs to $logs"

bash scripts/gate.sh tl-python 2>&1 | tee "$logs/python"
bash scripts/gate.sh 2>&1 | tee "$logs/checks"
cargo clippy --workspace --all-targets --locked -- -D warnings 2>&1 | tee "$logs/clippy"
cargo test --workspace --locked 2>&1 | tee "$logs/workspace"

cargo metadata --locked --no-deps --format-version=1 > "$logs/metadata.json"
python3 -c 'import json, sys
for package in json.load(sys.stdin)["packages"]:
    print(package["name"])' < "$logs/metadata.json" > "$logs/package-names"
while read -r package; do
    echo "Testing $package"
    cargo test -p "$package" --locked --quiet 2>&1
done < "$logs/package-names" | tee "$logs/packages"
python3 scripts/audit.py "$logs" | tee "$logs/audit"
