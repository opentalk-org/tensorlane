"""Serving child for Fieldgraph's original flat_run protocol."""

import json
import os
import sys
import time
from urllib.parse import urlsplit

from adapter import Project
from fixture import project

ROW_PIPE = """from "ops.py" import plus
type Row {
  key id: str
  x: int
  g: int
}
external inputs: Row
let t = inputs extend { y = plus(inputs.x) }
"""
PIPE = ROW_PIPE + "tune plus { batch = 8192 }\n"
OPS = """def plus(rows: list[int]) -> list[int]:
    return [x + 1 for x in rows]
"""


def calls(cli, run_id):
    sql = """SELECT op, count(*) AS n, sum(rows_in) AS r FROM calls
             WHERE job = $1 AND call_key IS NOT NULL AND status <> 'cached' GROUP BY op"""
    rows = cli("sql", sql, "--params", json.dumps([run_id]), branch="pipe", many=True)
    if not rows:
        return {}
    (row,) = rows
    return {"plus": [row["n"], row["r"]]}


def serve(store, size, phase):
    from test_incremental import EDITS, rows

    endpoint = os.environ["AWS_ENDPOINT"]
    with project(endpoint, urlsplit(store).netloc, PIPE, OPS) as cli:
        inputs = Project(cli, "incremental")
        table = "inc.pipe.t"

        def run():
            job = cli("run", "pipeline.tlane:t", branch="pipe")
            assert job["status"] == "succeeded", job
            return job["run_id"]

        if phase == "setup":
            inputs.replace(table, rows(int(size)))
            run()
            return
        job = run()
        print("ready", flush=True)
        for line in sys.stdin:
            command = line.strip()
            if command == "calls":
                print(json.dumps(calls(cli, job)), flush=True)
                continue
            start = time.perf_counter()
            EDITS[command](inputs, table)
            job = run()
            print(time.perf_counter() - start, flush=True)


if __name__ == "__main__":
    serve(*sys.argv[1:])
