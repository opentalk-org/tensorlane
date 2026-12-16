#!/usr/bin/env python3
"""Check workspace edges, pure decision modules and physical layout boundaries."""
import json
from pathlib import Path
import re
import subprocess

allowed = {
    "tl-core": set(),
    "tl-graph": {"tl-core"},
    "tl-source": {"tl-core"},
    "tl-run": {"tl-core"},
    "tl-work": {"tl-core", "tl-graph", "tl-run"},
    "tl-job": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-lang": {"tl-core", "tl-graph", "tl-source"},
    "tl-plan": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-repo": {"tl-core", "tl-run", "tl-source"},
    "tl-storage": {"tl-core"},
    "tl-net": {"tl-core", "tl-job"},
    "tl-gc": {"tl-core", "tl-run"},
    "tl-store": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-job",
                 "tl-storage", "tl-plan", "tl-gc"},
    "tl-sql": {"tl-core", "tl-graph", "tl-run", "tl-store", "tl-plan"},
    "tl-exec": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-job", "tl-store", "tl-sql"},
    "tl-coord": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-job",
                 "tl-plan", "tl-store", "tl-sql", "tl-gc", "tl-net"},
    "tl-node": {"tl-core", "tl-graph", "tl-job", "tl-exec", "tl-net"},
    "tl-server": {"tl-core", "tl-graph", "tl-run", "tl-source", "tl-job",
                  "tl-coord", "tl-repo", "tl-store", "tl-storage", "tl-net"},
    "tl-cli": {"tl-core", "tl-graph", "tl-run", "tl-source",
               "tl-lang", "tl-net", "tl-node", "tl-store", "tl-sql", "tl-coord", "tl-server"},
}
pure_crates = {"tl-core", "tl-graph", "tl-source", "tl-run", "tl-work", "tl-job", "tl-plan"}
data = subprocess.check_output(["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"])
packages = {p["name"]: p for p in json.loads(data)["packages"]}
if packages.keys() != allowed.keys():
    raise SystemExit(f"Unexpected package set, difference {packages.keys() ^ allowed.keys()}")

physical = ("data/edges/", "data/chunks/", "data/masks/", "blobs/packs/", "blobs/objects/", "gc/tombstones/")
io = re.compile(r"std::(?:fs|net|process|time|env|thread|io)\b|\btokio::|\b(?:tl_storage|tl_net|tl_repo)::"
                r"|\b(?:SystemTime|Instant)::now\(|\basync fn\b|\.objects\.")
for crate, package in packages.items():
    direct = {d["name"] for d in package["dependencies"] if d["kind"] != "dev"}
    internal = {d for d in direct if d.startswith("tl-")}
    if internal != allowed[crate]:
        raise SystemExit(f"{crate} has unexpected dependency changes {internal ^ allowed[crate]}")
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
print(f"Verified crate boundaries for {len(packages)} workspace packages")
