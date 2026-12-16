#!/usr/bin/env python3
"""Check workspace tests, per-package tests and guard reversion evidence."""
import ast
import json
import os
from pathlib import Path
import re
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
os.chdir(root)
logs = Path(sys.argv[1])
rust = (logs / "workspace").read_text()
separate = (logs / "packages").read_text()
package_data = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"])
packages = {p["name"] for p in json.loads(package_data)["packages"]}
exercised = set(re.findall(r"^Testing (\S+)$", separate, re.M))
if packages != exercised:
    sys.exit(f"Missing package checks {packages ^ exercised}")
if re.search(r"[1-9]\d* (failed|ignored)", rust + separate):
    sys.exit("Failures or skips in evidence logs")
proof = (logs / "proof").read_text()
proof_script = ast.parse(Path("scripts/proof.py").read_text())
cases = next(ast.literal_eval(n.value) for n in proof_script.body
             if isinstance(n, ast.Assign) and n.targets[0].id == "cases")
required = [f"{suite}::{case} failed on reversion and passed on restoration"
            for _, _, _, suite, case in cases]
if proof.splitlines() != [*required, f"Verified {len(cases)} guard reversions"]:
    sys.exit("Guard reversion results differ from the expected ordered suite")


def results(log):
    return sum(map(int, re.findall(r"^test result: ok\. (\d+) passed", log, re.M)))


count = results(rust)
if not count or count != results(separate):
    sys.exit("Rust workspace and individual package results incomplete")
print(f"{count} Rust tests passed in both workspace and individual runs across {len(exercised)} packages")
print(f"Verified {len(cases)} guard reversions")
