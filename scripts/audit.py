#!/usr/bin/env python3
"""Compare the workspace test run with the individual package runs."""
from pathlib import Path
import re
import sys


def passed(log):
    if re.search(r"[1-9]\d* (failed|ignored)", log):
        sys.exit("Failures or skips in test logs")
    return sum(map(int, re.findall(r"^test result: ok\. (\d+) passed", log, re.M)))


if len(sys.argv) != 2:
    sys.exit("Usage: audit.py LOG_DIRECTORY")
logs = Path(sys.argv[1])
packages = (logs / "package-names").read_text().splitlines()
separate = (logs / "packages").read_text()
if re.findall(r"^Testing (\S+)$", separate, re.M) != packages:
    sys.exit("Package runs do not match the workspace package list")
count = passed((logs / "workspace").read_text())
if not packages or not count or count != passed(separate):
    sys.exit("Rust workspace and individual package results incomplete")
print(f"{count} Rust tests passed in both workspace and individual runs across {len(packages)} packages")
