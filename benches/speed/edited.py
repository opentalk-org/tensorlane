"""Measure invalidation when the middle operation's code changes."""

import json
import re
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from adapter import Project
from fixture import project
from incremental import PIPE

CHAIN = PIPE.split("let t =")[0].replace('import plus', 'import first, mid, last') + """
let a = inputs extend { y = first(inputs.x) }
let b = a extend { z = mid(a.y) }
let t = b extend { v = last(b.z) }
tune first, mid, last { batch = 8192 }
"""
OPS = """def first(rows: list[int]) -> list[int]:
    return [x + 1 for x in rows]

def mid(rows: list[int]) -> list[int]:
    return [x * 2 for x in rows]

def last(rows: list[int]) -> list[int]:
    return [x - 3 for x in rows]
"""
EDIT = {"mid":"x * 2", "mid_same":"x + x", "mid_new":"x * 2 + 1"}


class Edited(Project):
    def __init__(self, resources, name):
        super().__init__(resources.enter_context(project(None, None, CHAIN, OPS)), "edited")
        self.name = name

    def run_lane(self, lane, target):
        assert target == "main"
        src = Path(lane).with_suffix(".tlane").read_text()
        change = re.search(r"(\w+) as mid,", src)[1]
        (self.cli.repo / "ops.py").write_text(OPS.replace("x * 2", EDIT[change]))

        def wait(timeout):
            job = self.cli("run", "pipeline.tlane:t", branch="edited", timeout=timeout)
            return SimpleNamespace(status=job["status"], id=job["run_id"])

        return SimpleNamespace(wait=wait)

    def sql(self, query, params):
        assert "FROM fg.calls" in query
        sql = """SELECT o.name AS op, count(*) AS n, sum(c.rows_in) AS r
                 FROM calls c LEFT JOIN ops o ON c.op_hash = o.hash AND o.name IS NOT NULL
                 WHERE c.job = $1 AND c.call_key IS NOT NULL AND c.status <> 'cached'
                 GROUP BY o.name"""
        rows = self.cli("sql", sql, "--params", json.dumps(params), branch="edited", many=True)
        for row in rows:
            row["op"] = row["op"].removeprefix("ops.py:")
        return pa.Table.from_pylist(rows)
