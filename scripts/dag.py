#!/usr/bin/env python3
"""Check workspace edges, library exports, pure decision modules and physical layout boundaries."""
import json
from pathlib import Path
import re
import subprocess
import sys

allowed = {
    # base/
    "tl-core": set(),
    "tl-source": {"tl-core"},
    "tl-run": {"tl-core"},
    "tl-graph": {"tl-core"},
    "tl-api": {"tl-run", "tl-core"},
    "tl-repo": {"tl-core", "tl-run", "tl-source"},
    "tl-columns": {"tl-core", "tl-graph", "tl-run"},
    "tl-types": {"tl-core", "tl-graph", "tl-run"},
    # lang/
    "tl-syntax": {"tl-core", "tl-graph"},
    "tl-leaf": {"tl-core", "tl-graph", "tl-source"},
    "tl-lang": {"tl-core", "tl-graph", "tl-source", "tl-syntax", "tl-leaf"},
    "tl-lsp": {"tl-core", "tl-graph", "tl-source", "tl-syntax", "tl-leaf", "tl-lang"},
    # kernel/
    "tl-objects": {"tl-core", "tl-types"},
    "tl-refs": {"tl-core", "tl-types", "tl-objects"},
    "tl-storage": {"tl-core", "tl-run", "tl-types", "tl-objects"},
    # engine/
    "tl-tables": {"tl-core", "tl-run", "tl-graph", "tl-columns", "tl-types", "tl-objects", "tl-refs", "tl-storage"},
    "tl-mesh": {"tl-core", "tl-run", "tl-types", "tl-objects", "tl-refs", "tl-storage"},
    "tl-plan": {"tl-core", "tl-graph", "tl-run", "tl-types"},
    "tl-sql": {"tl-core", "tl-run", "tl-graph", "tl-api", "tl-syntax"},
    "tl-exec": {"tl-core", "tl-graph", "tl-run", "tl-types"},
    "tl-engine": {
        "tl-core", "tl-source", "tl-run", "tl-graph", "tl-api", "tl-repo", "tl-columns", "tl-types",
        "tl-lang",
        "tl-objects", "tl-refs", "tl-storage",
        "tl-tables", "tl-plan", "tl-sql", "tl-exec", "tl-mesh",
    },
    # worker/
    "tl-worker": {
        "tl-core", "tl-run", "tl-graph", "tl-columns", "tl-types",
        "tl-objects", "tl-storage",
        "tl-tables", "tl-sql", "tl-exec", "tl-mesh",
    },
    "rs-worker": {"rs-worker-derive"},
    "rs-worker-derive": set(),
    "tl-python": set(),
    # app/
    "tl-client": {"tl-core", "tl-run", "tl-api"},
    "tl-app": {"tl-core", "tl-api"},
    "tl-cli": {
        "tl-core", "tl-run", "tl-api", "tl-graph", "tl-types", "tl-columns", "tl-source", "tl-repo",
        "tl-syntax", "tl-lang", "tl-lsp",
        "tl-engine", "tl-sql",
        "tl-client", "tl-app",
    },
    "tl-gateway": {"tl-core", "tl-run", "tl-api", "tl-sql", "tl-engine"},
    "tl-server": {"tl-core", "tl-run", "tl-api", "tl-graph", "tl-types", "tl-columns", "tl-engine"},
    "tl": {
        "tl-core", "tl-run", "tl-api", "tl-graph", "tl-types", "tl-source", "tl-repo",
        "tl-leaf", "tl-lang", "tl-lsp",
        "tl-mesh", "tl-sql", "tl-engine",
        "tl-worker", "tl-cli", "tl-gateway", "tl-server",
    },
}
frontend = {"tl-syntax", "tl-leaf", "tl-lang", "tl-lsp"}
pure_crates = {"tl-api", "tl-core", "tl-graph", "tl-source", "tl-run", "tl-types", "tl-plan"}
engine_siblings = {"tl-tables", "tl-plan", "tl-sql", "tl-exec", "tl-mesh"}
layer_deps = {
    "base": {"base"},
    "lang": {"base", "lang"},
    "kernel": {"base", "kernel"},
    "engine": {"base", "lang", "kernel", "engine"},
    "worker": {"base", "kernel", "engine", "worker"},
    "app": {"base", "lang", "engine", "worker", "app"},
}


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
packages.update(metadata("crates/worker/tl-python/Cargo.toml"))
if packages.keys() != allowed.keys():
    raise SystemExit(f"Unexpected package set, difference {packages.keys() ^ allowed.keys()}")

physical = ("packs/", "manifests/", "blobs/", "commits/", "shared/", "inbox/", "git/packs/", "refs/")
physical_owners = {"tl-objects", "tl-refs", "tl-storage", "tl-tables", "tl-mesh"}
io = re.compile(r"std::(?:fs|net|process|time|env|thread|io)\b|\btokio::|\b(?:tl_objects|tl_refs|tl_storage|tl_mesh|tl_repo)::"
                r"|\b(?:SystemTime|Instant)::now\(|\basync fn\b|\.objects\.")
layers = {name: Path(pkg["manifest_path"]).parent.parent.name for name, pkg in packages.items()}
if "tl-client" in layers:  # it is in sdks/rust, beside the clients in other languages
    layers["tl-client"] = "app"
for crate, package in packages.items():
    direct = {d["name"] for d in package["dependencies"] if d["kind"] != "dev"}
    internal = {d for d in direct if d in packages or d.startswith(("tl-", "rs-worker"))}
    if internal != allowed[crate]:
        raise SystemExit(f"{crate} has unexpected dependency changes {internal ^ allowed[crate]}")
    layer = layers[crate]
    for dep in internal:
        dep_layer = layers.get(dep)
        if dep_layer and dep_layer not in layer_deps[layer]:
            raise SystemExit(f"{crate} ({layer}/) cannot import {dep} ({dep_layer}/)")
    if crate in engine_siblings and (internal & (engine_siblings | {"tl-engine"})):
        raise SystemExit(f"engine sibling {crate} cannot import other engine crates")
    if crate == "tl-engine" and (internal & {"tl-lsp", "tl-worker"}):
        raise SystemExit(f"{crate} cannot import tl-lsp or worker/")
    if crate == "tl-worker" and (internal & {"tl-plan", "tl-engine"}):
        raise SystemExit(f"{crate} forbids tl-plan and tl-engine")
    if crate == "tl-gateway" and (
        outside := {d for d in internal - {"tl-engine", "tl-sql"} if layers.get(d) != "base"}
    ):
        raise SystemExit(f"{crate} imports only tl-engine, tl-sql and base/, not {outside}")
    if crate == "tl-cli" and (
        beyond := {d for d in internal if layers.get(d) not in {"base", "lang", "engine"}} - {"tl-client", "tl-app"}
    ):
        raise SystemExit(f"tl-cli reaches stores through tl-engine or tl-client, not {beyond}")
    if crate == "tl-server" and (beyond := {d for d in internal if d != "tl-engine" and layers[d] != "base"}):
        raise SystemExit(f"tl-server is thin and imports only tl-engine and base/, not {beyond}")
    if crate in {"tl-refs", "tl-storage"} and (internal & {"tl-refs", "tl-storage"}):
        raise SystemExit(f"{crate} cannot import sibling kernel crate")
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
        code = "\n".join(line for line in source.splitlines() if not line.lstrip().startswith("//"))
        pure = crate in pure_crates or crate in frontend or path.is_relative_to(root / "logic")
        if pure and (match := io.search(source)):
            violations.append(f"{path} contains {match.group()}")
        for word in physical:
            # Git has refs of its own.
            if crate not in physical_owners and (crate, word) != ("tl-repo", "refs/") and f'"{word}' in code:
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
