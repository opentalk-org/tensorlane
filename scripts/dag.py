#!/usr/bin/env python3
"""Check workspace edges, library exports, pure decision modules and physical layout boundaries."""
import json
from pathlib import Path
import re
import subprocess
import sys

allowed = {
    "rs-worker": {"rs-worker-derive"},
    "rs-worker-derive": set(),
    "tl": {"tl-server", "tl-cli", "tl-node", "tl-app", "tl-gateway"},
    "tl-core": set(),
    "tl-api": {"tl-run", "tl-core"},
    "tl-python": set(),
    "tl-graph": {"tl-core"},
    "tl-source": {"tl-core"},
    "tl-run": {"tl-core"},
    "tl-work": {"tl-core", "tl-graph", "tl-run"},
    "tl-job": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-catalog": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-syntax": {"tl-core", "tl-graph"},
    "tl-leaf": {"tl-core", "tl-graph", "tl-source"},
    "tl-lang": {"tl-core", "tl-graph", "tl-source", "tl-syntax", "tl-leaf"},
    "tl-lsp": {"tl-core", "tl-graph", "tl-source", "tl-syntax", "tl-leaf", "tl-lang"},
    "tl-plan": {"tl-core", "tl-catalog", "tl-graph", "tl-run", "tl-work"},
    "tl-repo": {"tl-core", "tl-run", "tl-source"},
    "tl-storage": {"tl-core"},
    "tl-net": {"tl-core"},
    "tl-gc": {"tl-core", "tl-run"},
    "tl-db": {"tl-core", "tl-run"},
    "tl-columns": {"tl-core", "tl-graph", "tl-run"},
    "tl-pack": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-storage", "tl-catalog", "tl-columns"},
    "tl-stream": {"tl-core", "tl-graph", "tl-run", "tl-work", "tl-catalog", "tl-columns", "tl-pack"},
    # The storage family, lowest first. Only these crates may depend on
    # tl-owner, which can open a fenced transaction. Others use tl-store.
    "tl-owner": {"tl-catalog", "tl-core", "tl-db", "tl-graph", "tl-pack", "tl-run", "tl-storage", "tl-work"},
    "tl-table": {"tl-catalog", "tl-columns", "tl-core", "tl-db", "tl-graph", "tl-owner", "tl-pack", "tl-run", "tl-storage", "tl-stream", "tl-work"},
    "tl-history": {"tl-catalog", "tl-columns", "tl-core", "tl-db", "tl-graph", "tl-owner", "tl-pack", "tl-run", "tl-storage", "tl-stream", "tl-table", "tl-work"},
    "tl-assign": {"tl-catalog", "tl-columns", "tl-core", "tl-db", "tl-graph", "tl-history", "tl-owner", "tl-pack", "tl-run", "tl-storage", "tl-stream", "tl-table", "tl-work"},
    "tl-collect": {"tl-catalog", "tl-core", "tl-db", "tl-graph", "tl-history", "tl-owner", "tl-pack", "tl-run", "tl-storage", "tl-table", "tl-work"},
    "tl-store": {"tl-assign", "tl-catalog", "tl-collect", "tl-core", "tl-db", "tl-graph", "tl-history", "tl-owner", "tl-pack", "tl-run", "tl-storage", "tl-table", "tl-work"},
    "tl-sql": {"tl-core", "tl-graph", "tl-work", "tl-api", "tl-run", "tl-syntax"},
    "tl-exec": {"tl-core", "tl-graph", "tl-run", "tl-work"},
    "tl-coord": {"tl-gc", "tl-lang", "tl-leaf", "tl-lsp", "tl-repo", "tl-core", "tl-store", "tl-pack", "tl-stream", "tl-api", "tl-sql", "tl-graph", "tl-run", "tl-work", "tl-job", "tl-catalog", "tl-plan"},
    "tl-node": {"tl-pack", "tl-stream", "tl-columns", "tl-work", "tl-source", "tl-repo", "tl-core", "tl-run", "tl-graph", "tl-job", "tl-net", "tl-exec", "tl-sql"},
    "tl-server": {"tl-store", "tl-pack", "tl-stream", "tl-columns", "tl-net", "tl-api", "tl-coord", "tl-core", "tl-run", "tl-job", "tl-storage", "tl-repo"},
    "tl-app": {"tl-core", "tl-api"},
    "tl-client": {"tl-core", "tl-run", "tl-api"},
    "tl-gateway": {"tl-core", "tl-api", "tl-run", "tl-net", "tl-coord", "tl-server", "tl-sql"},
    "tl-cli": {"tl-net", "tl-core", "tl-run", "tl-source", "tl-api", "tl-lang", "tl-syntax", "tl-lsp", "tl-sql", "tl-repo"},
}
frontend = {"tl-syntax", "tl-leaf", "tl-lang", "tl-lsp"}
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
    if crate in frontend - {"tl-leaf"}:
        parsers = direct & {"rustpython-parser", "rustpython-ast", "syn", "quote"}
        if parsers:
            raise SystemExit(f"{crate} imports leaf parsers {parsers}")
    if crate in pure_crates:
        limit = {"serde", "blake3"} if crate == "tl-core" else allowed[crate] | {"serde"}
        if direct - limit:
            raise SystemExit(f"{crate} has disallowed dependencies {direct - limit}")

# Check every manifest before inspecting individual source files.
violations = []
libraries = []
for crate, package in packages.items():
    root = Path(package["manifest_path"]).parent / "src"
    if (root / "lib.rs").is_file():
        libraries.append(root)
    for path in root.rglob("*.rs"):
        source = path.read_text()
        pure = crate in pure_crates or crate in frontend or path.is_relative_to(root / "logic")
        if pure and (match := io.search(source)):
            violations.append(f"{path} contains {match.group()}")
        for word in physical:
            if crate not in ("tl-storage", "tl-collect") and word in source:
                violations.append(f"{path} contains {word}")
        if re.search(r"\b(?:todo|unimplemented)!\s*\(", source):
            violations.append(f"Unfinished production code in {path}")
# Use the API indexer's pinned Rust parser so source examples stay data.
if "tl" in packages:
    libraries.append(Path("editors/zed/src"))
result = subprocess.run(["uv", "run", "--locked", "scripts/api.py", "--check-exports", *libraries])
if result.returncode:
    violations.append("Rust library export check failed")
if violations:
    raise SystemExit("\n".join(violations))
print(f"Verified crate boundaries for {len(packages)} {'package' if len(packages) == 1 else 'packages'}")
