#!/usr/bin/env bash
# Shared checks, offline Rust checks and the worker suite for tl-python.
set -euo pipefail
cd "$(dirname "$0")/.."
native=crates/worker/tl-python/Cargo.toml
cargo fmt --manifest-path "$native" --check
python3 scripts/size.py
python3 scripts/docs_check.py
if [[ $# == 1 && $1 == tl-python ]]; then
    python3 scripts/dag.py tl-python
else
    cargo fmt --check
    python3 scripts/dag.py
fi
for crate in "$@"; do
    package=(-p "$crate")
    if [[ $crate == tl-python ]]; then
        package=(--manifest-path "$native")
    fi
    cargo clippy --offline --locked --all-targets "${package[@]}" -- -D warnings
    cargo test --offline --locked "${package[@]}" --quiet
    if [[ $crate == tl-python ]]; then
        uv run --project sdks/python --locked --extra worker python -m pytest -q sdks/python/tests --ignore=sdks/python/tests/test_sdk.py
    fi
done
