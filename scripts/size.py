#!/usr/bin/env python3
"""Check product source limits independently of Cargo or generated build output."""
from pathlib import Path
import sys

total = core = 0
errors = []
for root in ("crates", "sdks", "ui", "editors", "scripts"):
    for path in Path(root).rglob("*"):
        if {"target", "node_modules", ".venv", "dist", "__pycache__"}.intersection(path.parts):
            continue
        if path.suffix not in {".rs", ".c", ".py", ".js", ".css", ".html", ".scm", ".ts", ".sh", ".tsx"}:
            continue
        lines = len(path.read_text().splitlines())
        if lines > 400:
            errors.append(f"{path} has {lines} lines")
        if "tests" in path.parts or path.name.startswith("test_") or path.name.endswith(("_test.py", ".test.js")):
            continue
        total += lines
        if "tl-core" in path.parts:
            core += lines
print(f"tl-core {core}/1200, product {total}/200000")
if core > 1200 or total > 200000 or errors:
    sys.exit("\n".join(errors) or "product size exceeded")
