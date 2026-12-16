"""Client bindings for first-row and invalid-definition timings."""

import sys
import time
from pathlib import Path

import pyarrow as pa

from adapter import PIPELINE, TABLE, Project
from fixture import project
from shape_cases import Job


class Definitions:
    def __init__(self, cli):
        self.cli = cli

    def run_lane(self, lane):
        bad = {
            "bad_col": PIPELINE.replace("inputs.x", "inputs.xx"),
            "bad_type": PIPELINE.replace("x: int", "x: str"),
            "missing_tbl": "let t = sql`SELECT _id, x FROM nope`\n",
        }
        source = self.cli.repo / "pipeline.tlane"
        source.write_text(bad[Path(lane).stem])
        try:
            self.cli("run", TABLE, branch="main")
        finally:
            source.write_text(PIPELINE)

    def sql(self, query):
        rows = self.cli("sql", query.replace("fg.workers", "workers"), many=True, branch="main")
        return pa.Table.from_pylist(rows)


class First(Project):
    def run_lane(self, lane):
        branch = self.case
        job = self.cli("run", TABLE, "--detach", branch=branch)
        return Job(self.cli, branch, job)

    def sql(self, query):
        sql = query.replace("fg.workers WHERE alive", "workers")
        sql = sql.replace(f"{self.case}.{self.case}.t", f'"{TABLE}"')
        end = time.monotonic() + 60
        while True:
            try:
                rows = self.cli("sql", sql, branch=self.case, many=True)
                return pa.Table.from_pylist(rows)
            except RuntimeError as err:
                # The computed field is absent until its first publication.
                if time.monotonic() >= end or not any(msg in str(err) for msg in ("missing column y", "no result for node")):
                    raise
                time.sleep(0.005)


def first_project(stack, name, endpoint=None, bucket=None):
    # The fixture module sleeps on first import. Keep it inside the Git repo.
    op = """import time
time.sleep(1.0)

def f(x: int) -> int:
    return x + 1
"""
    cli = stack.enter_context(project(endpoint, bucket, PIPELINE.split("let chain")[0].replace("f, g","f"), op))
    return First(cli, name)


def cold():
    from contextlib import ExitStack

    sys.path.insert(0, sys.argv[1])
    from waits import count, first_row, rows

    with ExitStack() as stack:
        p = first_project(stack, "cold")
        p.replace("cold.cold.t", rows(100))
        assert count(p, "SELECT count(*) AS n FROM fg.workers WHERE alive") == 0
        start = time.perf_counter()
        job = p.run_lane("cold")
        secs = first_row(p, 0, start, "cold.cold.t")
        assert job.wait(60).status == "succeeded", job.job
        print(secs)


def environment(stack, name, directory):
    import shutil
    import subprocess
    wheel, = directory.glob("fglatency_pkg-*.whl")
    source = """import fglatency_pkg

def pkg_version(x: int) -> str:
    return fglatency_pkg.VERSION
"""
    pipeline = PIPELINE.split("let chain")[0].replace("f, g", "pkg_version").replace("f(inputs.x)","pkg_version(inputs.x)")
    metadata = f"""[project]
name = "w"
version = "0"
requires-python = ">=3.13"
dependencies = ["fglatency-pkg"]

[tool.uv.sources]
fglatency-pkg = {{path = "{wheel.name}"}}
"""
    def lock(repo,env):
        shutil.copy(wheel,repo)
        (repo / "pyproject.toml").write_text(metadata)
        subprocess.run(["uv", "lock", "--offline"],cwd=repo,env=env,check=True)
    cli = stack.enter_context(project(None,None,pipeline,source,prepare=lock))
    return Wheel(cli,name)


class Wheel(Project):
    def __init__(self,cli,name):
        super().__init__(cli,"wheel")
        self.name = name

    def get(self,ref):
        rows = self.cli("sql",f'SELECT y FROM "{TABLE}"',branch=self.current(ref),many=True)
        return [r["y"] for r in rows]


class Cancel(Project):
    def __init__(self,stack,tmp):
        code = """from typing import Iterator
from pathlib import Path
import time
import os

def spin(x: int) -> Iterator[int]:
    (Path(os.environ["BENCH_OUTPUT"]) / "gate" / str(os.getpid())).touch()
    end = time.perf_counter()+0.05
    while time.perf_counter() < end:
        pass
    yield x
"""
        source = PIPELINE.split("let t =")[0].replace("f, g","spin")
        source += "let t = spin(inputs.x)\ntune spin { concurrency = 8 }\n"
        cli = stack.enter_context(project(None,None,source,code,output=tmp))
        super().__init__(cli,"cancel")

    def run_lane(self, lane, target):
        job = self.cli("run",TABLE,"--detach",branch="cancel")
        return Job(self.cli,"cancel",job)

    def sql(self, query):
        from datetime import datetime, timezone
        if "fg.versions" in query:
            query = "SELECT max(created_at) AS n FROM versions WHERE status = 'succeeded'"
            rows = self.cli("sql",query,branch="cancel",many=True)
            for row in rows:
                if row["n"]:
                    row["n"] = datetime.fromtimestamp(row["n"], timezone.utc)
        else:
            query = query.replace("cancel.cancel.o",f'"{TABLE}"')
            rows = self.cli("sql",query,branch="cancel",many=True)
        return pa.Table.from_pylist(rows)
