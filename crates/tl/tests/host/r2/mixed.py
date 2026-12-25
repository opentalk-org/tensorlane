"""One edited source propagates through Rust, SQL and Python on both providers."""

import os
from pathlib import Path

from spread import spread


def mixed(wire, project):
    results = []
    for disk in (True, False):
        with project(wire, disk=disk) as p:
            params = p.params.copy()
            params["RUSTUP_HOME"] = os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup"))
            if "TL_RS_WORKER_RLIB" in os.environ:
                params["TL_RS_WORKER_RLIB"] = os.environ["TL_RS_WORKER_RLIB"]

            def cli(*args, **kwargs):
                return p.cli(*args, config=params, **kwargs)

            (p.checkout / "dims.rs").write_text("""
pub fn create(x:i64)->rs_worker::Tensor {
    rs_worker::Tensor::new(vec![2,x as usize],(0..x*2).map(|i|i as f64).collect()).unwrap()
}
""")
            (p.checkout / "leaf.py").write_text("""
from tensorlane import Tensor
def size(data: Tensor) -> int:
    assert data.shape[0] == 2
    return len(data.values)
""")
            (p.checkout / "flow.tlane").write_text("""
from "dims.rs" import create
from "leaf.py" import size
external raw: { key id:int, value:int }
let made = create(raw.value)
let projected = sql`SELECT source.v AS value FROM ${made} AS source(v)`
let out = size(projected.value)
""")
            p.bare("mixed check", "check", "--codegen", "--update-lock")
            raw = ("edit", "flow.tlane:raw")
            cli("mixed seed", *raw, "append", stdin=b'{"id":0,"value":1}\n{"id":1,"value":3}\n')
            for phase, changed in (("cold", 6), ("restart", 0), ("edit", 3), ("warm", 0)):
                if phase == "restart":
                    p.stop()
                if phase == "edit":
                    cli("mixed patch", *raw, "upsert", stdin=b'{"id":1,"value":4}\n')
                data, state = cli("mixed " + phase, "run", "flow.tlane:out")
                p.succeeded(state, hit=not changed)
                assert state["completed_rows"] == changed, state
                assert bool(data) == bool(changed and not disk)
                _, rows = cli("mixed rows", "sql", 'SELECT value FROM "flow.tlane:out" ORDER BY _pos')
                assert [r["value"] for r in rows] == [2, 6 if phase in ("cold","restart") else 8]
                results.append(rows)
    assert results[:4] == results[4:]
    spread(wire, project)
