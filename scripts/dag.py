#!/usr/bin/env python3
"""Check workspace edges, pure decision modules and physical layout boundaries."""
import json
from pathlib import Path
import re
import subprocess

allowed = {"tl-core": set(), "tl-lang": {"tl-core"}, "tl-plan": {"tl-core"}}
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
    if crate in ("tl-core", "tl-plan"):
        limit = {"serde", "blake3"} if crate == "tl-core" else allowed[crate]
        if direct - limit:
            raise SystemExit(f"{crate} has disallowed dependencies {direct - limit}")
    root = Path(package["manifest_path"]).parent / "src"
    for path in root.rglob("*.rs"):
        source = path.read_text()
        if match := io.search(source):
            raise SystemExit(f"{path} contains {match.group()}")
        for word in physical:
            if word in source:
                raise SystemExit(f"{path} contains {word}")
        if re.search(r"\b(?:todo|unimplemented)!\s*\(", source):
            raise SystemExit(f"Unfinished production code in {path}")
print(f"Verified crate boundaries for {len(packages)} workspace packages")
