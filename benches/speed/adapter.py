"""Bindings for the original Fieldgraph request tests. Every action invokes the built tl."""

import json
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

PIPELINE = """from "ops.py" import f, g
type Row {
    key id: str
    x: int
}
external inputs: Row
let t = inputs extend { y = f(inputs.x) }
let chain = t extend { z = g(t.y) }
"""
ROOT = "pipeline.tlane:inputs"
TABLE = "pipeline.tlane:t"


def branch(table):
    # Independent tables in the old test use distinct branches to avoid
    # deduplication of equivalent anonymous roots across table names.
    return table.split(".")[1] if "." in table else table


class Project:
    def __init__(self, cli, case):
        self.case = case
        self.generation = 0
        self.cli = cli
        self.shas = set()

    def current(self, table):
        name = branch(table)
        return f"{name}-{self.generation}" if self.generation else name

    def edit(self, table, action, rows):
        data = "".join(json.dumps(dict(row, _id=row["id"])) + "\n" for row in rows)
        result = self.cli("edit", ROOT, action, branch=self.current(table), stdin=data)
        assert result["rows"] == data.count("\n") and result["commit"]

    def replace(self, table, rows):
        # Fresh inputs for cold runs must be one fragment. Upsert on an
        # existing branch would accumulate masks with each timed repeat.
        if self.case in ("run.cold", "run.chain", "one"):
            self.generation += 1
        self.edit(table, "upsert", rows)

    def append(self, table, rows):
        self.edit(table, "append", rows)

    def upsert(self, table, rows):
        self.edit(table, "upsert", rows)

    def delete(self, table, ids):
        self.edit(table, "delete", [{"id": key} for key in ids])

    def run_lane(self, lane, target=None):
        assert target in (None, "t.y", "main")
        name = Path(lane).stem

        def wait(timeout):
            output = "chain" if name == "chain" else "t"
            result = self.cli("run", f"pipeline.tlane:{output}", branch=self.current(name), timeout=timeout)
            if self.shas and self.case == "run.warm":
                assert result["total"] == 0
            else:
                assert result["total"] > 0
            assert result["status"] == "succeeded", result
            assert result["git_sha"] not in self.shas and result["commit"]
            self.shas.add(result["git_sha"])
            return SimpleNamespace(**result)

        return SimpleNamespace(wait=wait)

    def sql(self, query):
        if "FROM fg.jobs" in query:
            sql = query.replace("fg.jobs","jobs")
            return pa.Table.from_pylist(self.cli("sql",sql,branch="t",many=True))

        def read():
            sql = query.replace("speed.t.t", f'"{TABLE}"')
            result = self.cli("sql", sql, branch="t", many=True)
            if "WHERE" in sql:
                assert result == [{"y": 6}], result
            else:
                assert sorted(result, key=lambda row: row["x"]) == [{"x": i, "y": i + 1} for i in range(100)]
            return pa.Table.from_pylist(result)

        return SimpleNamespace(to_arrow=read)

    def gc(self):
        return self.cli("gc", branch="t")

    def get(self, ref):
        assert ref == "speed.t.t.y"
        result = self.cli("sql", f'SELECT y FROM "{TABLE}"', branch="t", many=True)
        values = [row["y"] for row in result]
        assert sorted(values) == list(range(1, 101))
        return values
