"""Map, expansion, grouped stream, row view and join with worker input counts."""

from pathlib import Path
from types import SimpleNamespace
import re

import pyarrow as pa

from adapter import Project
from fixture import project
from incremental import OPS, PIPE, calls

PIPELINE = PIPE.replace('"ops.py" import plus', '"ops/bench.py" import plus, kids, running') + """
type Child {
    id: str
    p: str
    g: int
    v: int
}
type Result {
    id: str
    p: str
    s: int
}
let e = kids(t.id, t.y, t.g)
let st = running(stream(e, by = "g"))
let w = sql`SELECT _id, p, s * 2 AS z FROM ${st}`
let j = sql`SELECT w._id, w.z, t.x FROM ${w} w JOIN ${t} t ON t._id = w.p`
"""
CODE = """import sys
from typing import Iterator
from ops._types import Child, Result

def kids(key: str, y: int, g: int) -> Iterator[Child]:
    print("input kids 1", file=sys.stderr, flush=True)
    for j in range(2):
        yield Child(f"{key}-{j}", key, g, y if j else -y)

def running(rows: Iterator[Child]) -> Iterator[Result]:
    acc = {}
    seen = 0
    for row in rows:
        acc[row.g] = acc.get(row.g, 0) + row.v
        yield Result(row.id, row.p, acc[row.g])
        seen += 1
    print("input running", seen, file=sys.stderr, flush=True)
""" + OPS


class Chain(Project):
    def __init__(self, resources, name, root):
        self.name = name
        self.path = Path(root) / f"{name}.log"
        log = resources.enter_context(self.path.open("w"))
        super().__init__(resources.enter_context(project(None,None,PIPELINE,CODE,diagnostics=log)), "chain")

    def current(self, table):
        return "pipe"

    def run_lane(self, lane, target):
        def wait(timeout):
            self.offset = self.path.stat().st_size
            job = self.cli("run","pipeline.tlane:j",branch="pipe",timeout=timeout)
            return SimpleNamespace(status=job["status"],id=job["run_id"])
        return SimpleNamespace(wait=wait)

    def sql(self, query, params):
        assert "FROM fg.calls" in query
        counts = calls(self.cli,params[0])
        with self.path.open() as stream:
            stream.seek(self.offset)
            for op, rows in re.findall(r"^input (kids|running) (\d+)$",stream.read(),re.M):
                current = counts.setdefault(op,[0,0])
                current[0] += 1
                current[1] += int(rows)
        return pa.Table.from_pylist([dict(op=k,n=v[0],r=v[1]) for k,v in counts.items()])
