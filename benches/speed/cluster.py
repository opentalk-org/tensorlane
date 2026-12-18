"""Bind the benchmark cluster to isolated tl server and node processes."""

import os
import shutil
import time
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import urlsplit

import pyarrow as pa

from adapter import Project, TABLE
from fixture import project
from incremental import ROW_PIPE
from shape_cases import Job


OPS = """import os
from pathlib import Path
import tempfile

def double(x: int) -> int:
    return x * 2

def tagged(x: int) -> str:
    name = os.environ["BENCH_NODE"]
    log = "clean.log" if x < 100000 else "lossy.log"
    with (Path(os.environ["BENCH_OUTPUT"]) / log).open("a") as out:
        print(name, x, file=out)
    return name

def held(x: int) -> int:
    gate = Path(os.environ["BENCH_OUTPUT"]) / "gate"
    (gate / f"call-{os.getpid()}-{x}").write_text(tempfile.gettempdir())
    while not (gate / "go").exists():
        os.sched_yield()
    return x
"""


class Cluster(Project):
    def __init__(self, resources, tmp, kind, store=None):
        fn = {"lost":"tagged", "join":"held", "ctrlc":"held"}.get(kind, "double")
        pipeline = ROW_PIPE.replace("plus",fn)
        if kind != "lost":
            pipeline = pipeline.replace("  g: int\n","")
        endpoint = os.environ["AWS_ENDPOINT"] if store else None
        bucket = urlsplit(store).netloc if store else None
        cli = resources.enter_context(project(endpoint, bucket, pipeline, OPS, nodes=0))
        super().__init__(cli, kind)
        self.name = "speed"
        self.path = tmp
        self.nodes = urlsplit(cli.address).netloc
        self.homes = {}
        self.procs = {"server": cli.server}
        self.close = resources.close
        if kind == "lost":
            self.start("node-a")
            self.start("node-b")

    def start(self, name):
        self.homes[name] = self.cli.repo.parent / f"node-{len(self.cli.nodes)}"
        proc = self.cli.add_node(f"http://{self.nodes}", BENCH_NODE=name, BENCH_OUTPUT=str(self.path))
        self.procs[name] = proc
        return proc

    def project(self, name=None):
        return self

    def sql_nodes(self):
        return len(self.cli("sql","SELECT id FROM nodes",branch=self.case,many=True))

    def env(self, name):
        # The old test cluster's bound. Tensorlane has no interval switch.
        return {"FG_COMMIT_INTERVAL_MS":"200"}

    def current(self, table):
        if self.case == "lost":
            return table.split(".")[-1]
        return self.case

    def run_lane(self, lane, target=None, follow=False):
        branch = self.case if self.case != "lost" else target.removesuffix("_run")
        if follow:
            raise ValueError("the historical follow workload requires continuous execution")
        result = self.cli("run", TABLE, "--detach", branch=branch)
        job = Job(self.cli, branch, result)
        return job

    def sql(self, query):
        if "fg.nodes" in query:
            sql = "SELECT n.status, w.job FROM nodes n LEFT JOIN workers w ON w.node=n.id"
            rows = self.cli("sql",sql,branch=self.case,many=True)
            data = [dict(alive=r["status"] in ("idle","busy"),
                         leases=[dict(job=r["job"])] if r["job"] else []) for r in rows]
            return pa.Table.from_pylist(data)
        branch = "lossy" if self.case == "lost" else self.case
        table = "speed.lost.lossy" if branch=="lossy" else f"speed.{branch}.t"
        sql = query.replace(table, f'"{TABLE}"')
        return pa.Table.from_pylist(self.cli("sql", sql, branch=branch, many=True))

    def append(self, table, rows):
        if shutil.disk_usage(self.cli.repo).free < 512 * (1<<20):
            raise OSError("follow soak exhausted scratch space")
        super().append(table, rows)


KINDS = {
    "test_a_lost_node_redoes_only_its_unfinished_calls": "lost",
    "test_a_joining_node_takes_its_first_lease_quickly": "join",
    "test_an_idle_cluster_is_quiet": "idle",
    "test_a_follow_job_stays_flat_for_ten_minutes": "soak",
}
