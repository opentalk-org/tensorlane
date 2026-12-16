#!/usr/bin/env bash
# Incremental milestone checks. Pass the affected package names.
set -euo pipefail
cargo fmt --check
python3 scripts/size.py
python3 scripts/dag.py
for crate in "$@"; do
    cargo clippy --offline --locked --all-targets -p "$crate" -- -D warnings
    cargo test --offline --locked -p "$crate" --quiet
done
