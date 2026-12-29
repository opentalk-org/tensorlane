"""Compile the worker handoff cases once from the current tl-lang sources."""
from functools import cache
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]

OPS = """
from typing import Iterator

def summarize(xs: list[int]) -> int:
    return sum(xs)

def tokens(text: list[str]) -> list[list[str]]:
    return [t.split() for t in text]

def reconcile(orders: list[float], payments: Iterator[float]) -> float:
    return sum(orders) - sum(payments)

def parts(xs: Iterator[int]) -> tuple[list[int], list[int]]:
    vals = list(xs)
    return [x for x in vals if x%2], [x for x in vals if not x%2]
"""

CASES = {
    "package": 'import "@pricing/prices.tlane" as prices let x = prices.cost',
    "windows": """
        from "ops.py" import summarize
        let a = [1,2,3,4,5,6,7,8,9,10,11,12]
        let x = summarize(a, @batch=4)
        tune summarize { batch = 5 }
    """,
    "tokens": """
        from "ops.py" import tokens
        let a = ["a b", "", "c"]
        let x = tokens(a, @batch<=2)
    """,
    "cogroup": """
        from "ops.py" import reconcile
        let a = [{user_id:"A", amount:4.0}, {user_id:"A", amount:5.0}, {user_id:"B", amount:9.0}]
        let b = [{uid:"A", amount:3.0}, {uid:"C", amount:5.0}]
        let x = reconcile(a.amount, b.amount cogroup by a.user_id == b.uid)
    """,
    "ports": """
        from "ops.py" import parts
        let a = [{user:"a", amount:1},{user:"a", amount:2},{user:"a", amount:3},{user:"b", amount:4}]
        let (odd, even) = parts(a.amount group by a.user)
    """,
}

# The native wheel has no compiler dependency. Build only the libraries
# needed for this test in an isolated workspace, with the repo's dependency pins.
MANIFEST = """
[workspace]
members = ["tl-lang", "tl-leaf", "tl-syntax", "tl-core", "tl-source", "tl-graph"]
resolver = "3"
[workspace.package]
version = "0.1.0"
edition = "2024"
[workspace.dependencies]
tl-leaf = {path="tl-leaf"}
tl-syntax = {path="tl-syntax"}
tl-core = {path="tl-core"}
tl-source = {path="tl-source"}
tl-graph = {path="tl-graph"}
blake3 = "1.8"
serde = {version="1", features=["derive"]}
serde_json = "1"
toml = "0.9"
[profile.dev]
debug = 0
incremental = false
"""

RUNNER = r"""
use tl_core::{Map, Result};
use tl_graph::Schema;
use tl_lang::Frontend;
use tl_source::InMemoryVfs;

fn no_sql(_: &str, _: &Map<String, Schema>) -> Result<Schema> { panic!("unexpected SQL") }

fn main() {
    let mut frontend = Frontend::new(no_sql);
    let cases: Map<String, String> = serde_json::from_reader(std::io::stdin()).unwrap();
    for (name, pipeline) in cases {
        let mut repo = InMemoryVfs::default();
        repo.add("ops.py", include_str!("ops.py"));
        repo.add("main.tlane", pipeline);
        if name == "package" {
            let dep = "[deps.pricing]\ngit='https://github.com/example/pricing'\nrev='v1'\n";
            repo.add("tl.toml", dep);
            repo.add("tl.lock", format!("{dep}sha='0123456789abcdef0123456789abcdef01234567'"));
            repo.add("@pricing/prices.tlane",
                r#"from pkg "adjustments.rates" import adjust
                   let items = [3, 10] let cost = adjust(items)"#);
            repo.add("@pricing/uv.lock", "version=1\n[[package]]\nname='adjustments'\nversion='1'");
            repo.add("@pricing/adjustments/__init__.py", include_str!("__init__.py"));
            repo.add("@pricing/adjustments/rates.py", include_str!("rates.py"));
        }
        let graph = frontend.compile(&repo).unwrap().graph;
        println!("{}", serde_json::to_string(&(name,graph)).unwrap());
    }
}
"""


RATES = (
    "from . import FACTOR\n"
    "def adjust(value: int) -> int: return value * FACTOR\n"
)


@cache
def graphs():
    with tempfile.TemporaryDirectory(prefix="tl-worker-graphs-") as directory:
        root = Path(directory)
        (root / "Cargo.toml").write_text(MANIFEST)
        shutil.copyfile(ROOT / "Cargo.lock", root / "Cargo.lock")
        crates = ("base/tl-core", "base/tl-source", "base/tl-graph", "lang/tl-syntax", "lang/tl-leaf", "lang/tl-lang")
        for crate in (ROOT / "crates" / path for path in crates):
            name = crate.name
            dest = root / name
            dest.mkdir()
            shutil.copyfile(crate / "Cargo.toml", dest / "Cargo.toml")
            (dest / "src").symlink_to(crate / "src", target_is_directory=True)
        (root / "tl-lang/tests").symlink_to(ROOT / "crates/lang/tl-lang/tests", target_is_directory=True)
        examples = root / "tl-lang/examples"
        examples.mkdir()
        (examples / "worker.rs").write_text(RUNNER)
        (examples / "ops.py").write_text(OPS)
        (examples / "__init__.py").write_text("FACTOR = 5\n")
        (examples / "rates.py").write_text(RATES)
        env = os.environ.copy()
        env.setdefault("CARGO_TARGET_DIR", str(ROOT / "target/worker-graphs"))
        data = subprocess.check_output(
            ["cargo", "run", "--quiet", "--manifest-path", str(root / "Cargo.toml"),
             "-p", "tl-lang", "--example", "worker"],
            input=json.dumps(CASES), text=True, env=env, cwd=ROOT,
        )
        return dict(json.loads(line) for line in data.splitlines())
