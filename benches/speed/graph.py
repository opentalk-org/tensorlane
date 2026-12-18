"""Binary tree with a worker-side timestamp on the root operation."""

import re
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

from adapter import Project
from fixture import project
from incremental import PIPE

BASE = PIPE.split("let t =")[0].replace("import plus", "import step") + """
let warm = inputs extend { y = step(inputs.x, -1) }
"""
OPS = """def step(x: int, index: int) -> int:
    if index == 0:
        import sys
        import time
        print("first_call", time.time(), file=sys.stderr, flush=True)
    return x + 1
"""


class Graph(Project):
    def __init__(self, resources, name, directory):
        self.timestamps = directory / "worker.log"
        log = resources.enter_context(self.timestamps.open("w"))
        super().__init__(resources.enter_context(project(None,None,BASE,OPS,diagnostics=log)), "tree")
        self.name = name
        self.targets = []

    def define(self, path):
        # Distinguish aliases with a scalar argument. Identical parent and
        # operation pairs would otherwise coalesce under anonymous lineage.
        nodes = re.findall(r"c(\d+) \$= s\d+\(t\.(\w+)\)", path.read_text())
        assert len(nodes) == 1000
        lines = []
        for index, parent in nodes:
            arg = "inputs.x" if parent == "x" else f"{parent}.y"
            lines.append(f"let c{index} = inputs extend {{ y = step({arg}, {index}) }}")
        (self.cli.repo / "pipeline.tlane").write_text(BASE + "\n".join(lines)+"\n")
        self.targets = [f"pipeline.tlane:c{i}" for i in range(len(nodes))]

    def run_lane(self, lane, target):
        name = Path(lane).stem
        if name != "warm" and not self.targets:
            self.define(Path(lane).with_suffix(".tlane"))

        def wait(timeout):
            targets = self.targets or ["pipeline.tlane:warm"]
            job = self.cli("run", *targets, branch=name, timeout=timeout)
            if name != "warm" and not hasattr(self, "first"):
                self.first = job["run_id"]
                assert job["total"] == len(self.targets), job["total"]
            return SimpleNamespace(status=job["status"], id=job["run_id"])

        return SimpleNamespace(wait=wait)

    def sql(self, query, params):
        assert "min(started)" in query and params == [self.first]
        stamps = re.findall(r"first_call ([\d.]+)", self.timestamps.read_text())
        earliest = datetime.fromtimestamp(min(map(float, stamps)), timezone.utc)
        return pa.table({"s": [earliest]})
