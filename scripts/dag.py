#!/usr/bin/env python3
"""Check workspace edges, pure decision modules and physical layout boundaries."""
import json
from pathlib import Path
import re
import subprocess
import sys

allowed = {
    "rs-worker": {"rs-worker-derive"},
    "rs-worker-derive": set(),
    "tl": {"tl-server", "tl-cli", "tl-node"},
    "tl-core": set(),
    "tl-api": {"tl-run", "tl-core"},
    "tl-python": set(),
    "tl-graph": {"tl-core"},
    "tl-source": {"tl-core"},
    "tl-run": {"tl-core"},
    "tl-work": {"tl-core", "tl-graph", "tl-run"},
    "tl-job": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-catalog": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-lang": {"tl-core", "tl-graph", "tl-source"},
    "tl-plan": {"tl-core", "tl-catalog", "tl-graph", "tl-run", "tl-work"},
    "tl-repo": {"tl-core", "tl-run", "tl-source"},
    "tl-storage": {"tl-core"},
    "tl-net": {"tl-core"},
    "tl-gc": {"tl-core", "tl-run"},
    "tl-store": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-catalog", "tl-storage"},
    "tl-sql": {"tl-core", "tl-graph", "tl-work", "tl-api", "tl-run"},
    "tl-exec": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-coord": {"tl-lang", "tl-repo", "tl-core", "tl-store", "tl-api", "tl-sql", "tl-graph", "tl-run", "tl-work", "tl-job", "tl-catalog", "tl-plan"},
    "tl-node": {"tl-store", "tl-work", "tl-source", "tl-repo", "tl-core", "tl-run", "tl-graph", "tl-job", "tl-net", "tl-exec", "tl-sql"},
    "tl-server": {"tl-store", "tl-net", "tl-api", "tl-coord", "tl-core", "tl-run", "tl-job", "tl-storage"},
    "tl-cli": {"tl-net", "tl-core", "tl-run", "tl-source", "tl-api", "tl-lang", "tl-sql", "tl-repo"},
}
pure_crates = {"tl-api", "tl-core", "tl-graph", "tl-source", "tl-run", "tl-work", "tl-job",
               "tl-catalog", "tl-plan", "tl-gc"}


def metadata(manifest):
    data = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version=1",
                                    "--no-deps", "--manifest-path", manifest])
    return {p["name"]: p for p in json.loads(data)["packages"]}


# The worker wheel ships independently and pins its own PyO3/Arrow versions.
if sys.argv[1:] == ["tl-python"]:
    allowed = {"tl-python": allowed["tl-python"]}
    packages = {}
else:
    packages = metadata("Cargo.toml")
packages.update(metadata("crates/tl-python/Cargo.toml"))
if packages.keys() != allowed.keys():
    raise SystemExit(f"Unexpected package set, difference {packages.keys() ^ allowed.keys()}")

physical = ("data/edges/", "data/chunks/", "data/masks/", "blobs/packs/", "blobs/objects/", "gc/tombstones/")
io = re.compile(r"std::(?:fs|net|process|time|env|thread|io)\b|\btokio::|\b(?:tl_storage|tl_net|tl_repo)::"
                r"|\b(?:SystemTime|Instant)::now\(|\basync fn\b|\.objects\.")
for crate, package in packages.items():
    direct = {d["name"] for d in package["dependencies"] if d["kind"] != "dev"}
    internal = {d for d in direct if d in packages or d.startswith(("tl-", "rs-worker"))}
    if internal != allowed[crate]:
        raise SystemExit(f"{crate} has unexpected dependency changes {internal ^ allowed[crate]}")
    if crate != "tl-python" and direct.intersection({"pyo3", "arrow-pyarrow"}):
        raise SystemExit(f"{crate} imports the Python runtime")
    if crate in pure_crates:
        limit = {"serde", "blake3"} if crate == "tl-core" else allowed[crate] | {"serde"}
        if direct - limit:
            raise SystemExit(f"{crate} has disallowed dependencies {direct - limit}")
    root = Path(package["manifest_path"]).parent / "src"
    for path in root.rglob("*.rs"):
        source = path.read_text()
        pure = crate in pure_crates or crate == "tl-lang" or path.is_relative_to(root / "logic")
        if pure and (match := io.search(source)):
            raise SystemExit(f"{path} contains {match.group()}")
        for word in physical:
            if crate not in ("tl-storage", "tl-store") and word in source:
                raise SystemExit(f"{path} contains {word}")
        if re.search(r"\b(?:todo|unimplemented)!\s*\(", source):
            raise SystemExit(f"Unfinished production code in {path}")
print(f"Verified crate boundaries for {len(packages)} {'package' if len(packages) == 1 else 'packages'}")
