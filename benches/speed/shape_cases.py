"""Typed Tensorlane counterparts for the request, overlay and progress fixtures."""

import json
import time
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from adapter import Project

PIPELINE = """from "ops/bench.py" import one, add, kids, merged, Counting, skew, ordered, archive, members
type Row {
  key id: str
  x: int
}
type Right {
  key id: str
  other: int
}
type Item {
  id: str
  n: int
}
let inputs = Row
let right = Right
let t = { from inputs y = one(inputs.x) }
let added = { from inputs y = add(inputs.x, inputs.x) }
let expanded = kids(inputs.x)
let together = merged(stream(inputs), stream(right))
op countRows = Counting(0)
let counted = countRows(stream(inputs, resume = "state"))
let busy = { from inputs y = skew(inputs.x) }
let orderedRows = ordered(stream(busy.y))
let files = { from inputs file = archive(inputs.x) }
let items = members(files.file)
"""
OPS = '''from typing import Iterator
from pathlib import Path
from ops._types import Row, Right, Item

def one(x: int) -> int:
    return x + 1

def add(x: int, y: int) -> int:
    return x + y

def kids(x: int) -> Iterator[int]:
    yield x
    yield -x

def merged(a: Iterator[Row], b: Iterator[Right]) -> Iterator[Row]:
    for row in a:
        yield Row("a" + row.id, row.x)
    for row in b:
        yield Row(row.id, row.other)

class Counting:
    def __init__(self, n: int):
        self.n = n

    def state_dict(self) -> int:
        return self.n

    def load_state_dict(self, n: int) -> None:
        self.n = n

    def __call__(self, rows: Iterator[Row]) -> Iterator[Item]:
        for row in rows:
            self.n += 1
            yield Item(row.id, self.n)

def skew(x: int) -> int:
    import time
    until = time.perf_counter() + (0.02 if x % 50 == 0 else 0)
    while time.perf_counter() < until:
        pass
    return x

def ordered(rows: Iterator[int]) -> Iterator[int]:
    yield from rows

def archive(n: int) -> Path:
    import tarfile
    import io
    path = Path("input.tar")
    with tarfile.open(path, "w") as tar:
        for i in range(n):
            info = tarfile.TarInfo(f"m{i}")
            info.size = 1024 * 1024
            tar.addfile(info, io.BytesIO(bytes([i]) * info.size))
    return path

def members(path: Path) -> Iterator[Item]:
    import tarfile
    with path.open("rb") as h, tarfile.open(fileobj=h, mode="r|") as tar:
        for item in tar:
            yield Item(item.name, len(tar.extractfile(item).read()))
'''


class Job:
    def __init__(self, cli, branch, job):
        self.cli, self.branch, self.job = cli, branch, job
        self.id = job["run_id"]

    @property
    def status(self):
        return self.job["status"]

    def refresh(self):
        self.job = self.cli("status", self.job["run_id"], branch=self.branch)
        assert not self.job.get("error"), self.job
        return self.job

    def progress(self):
        return pa.Table.from_pylist([{"done": self.refresh()["rows"]}])

    def wait(self, seconds):
        end = time.monotonic() + seconds
        while self.status in ("queued", "running") and time.monotonic() < end:
            self.refresh()
        return self

    def cancel(self):
        self.cli("cancel", self.job["run_id"], branch=self.branch)


def definitions(case):
    if case != "follow.views5":
        return PIPELINE
    return PIPELINE + "".join(f"let v{i} = sql`SELECT _id, y + {i} AS w FROM ${{t}}`\n" for i in range(5))


class Shapes(Project):
    def __init__(self, cli, case):
        super().__init__(cli, case)
        self.overlay = {}

    def check_overlay(self):
        for name, result in self.overlay.items():
            expected = [-2*i if name == "overlay" and i%997 < 8 else 2*i for i in range(20_000)]
            assert sorted(r["y"] for r in result) == sorted(expected)

    def edit(self, table, action, rows):
        if table.endswith(".flat"):
            return super().edit("flat", action, rows)
        if table.startswith("speed.fanin") and table.split(".")[-1].startswith("b"):
            data = "".join(json.dumps(dict(id=r["id"], other=r["x"]))+"\n" for r in rows)
            self.cli("edit", "pipeline.tlane:right", action, stdin=data, branch=self.current(table))
            return
        if "f" in rows[0]:
            # Stage an equivalent archive through the real worker's blob path.
            import tarfile
            with tarfile.open(rows[0]["f"]) as tar:
                count = len(tar.getmembers())
            super().edit(table, action, [dict(id="a", x=count)])
            self.cli("run", "pipeline.tlane:files", branch=self.current(table))
            return
        super().edit(table, action, rows)

    def run_lane(self, lane, target=None, follow=False):
        name = Path(lane).stem
        output, options = "t", []
        if name.startswith("fanin"):
            output = "together"
        if name.startswith("res"):
            output = "counted"
        if name.startswith("exp"):
            name, output = "base", "expanded"
            options = ["--cache", "REFRESH pipeline.tlane:expanded"]
        if name.startswith("arc"):
            output = "items"
        if name == "base_idx":
            name = "base"
        if name == "overlay":
            output = "added"
            if target == "both":
                self.cli("run", "pipeline.tlane:added", branch="flat")
        if name == "skew":
            output, options = "orderedRows", ["--detach"]
        if follow:
            name, options = "base", ["--follow", "--detach"]
            if self.case == "follow.views5":
                options.extend(f"pipeline.tlane:v{i}" for i in range(5))
        result = self.cli("run", "pipeline.tlane:" + output, *options, branch=name, timeout=60)
        job = Job(self.cli, name, result)
        if follow:
            from _kit import wait_until
            wait_until(lambda: job.refresh()["epochs"] >= 1, deadline=20)
            assert job.status == "running", job.job
        return job

    def sql(self, query):
        if "speed.overlay" in query:
            name = "flat" if ".flat" in query else "overlay"
            query = 'SELECT y FROM "pipeline.tlane:added"'
        else:
            name = "base"
            query = query.replace("speed.base.t", '"pipeline.tlane:t"')
        rows = self.cli("sql", query, branch=name, many=True)
        if name == "base":
            assert rows == [{"y": 6}]
        else:
            assert len(rows) == 20_000
            self.overlay[name] = rows
        return SimpleNamespace(to_arrow=lambda: pa.Table.from_pylist(rows))
