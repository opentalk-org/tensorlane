"""Opt-in local comparison of the same Python source and CPU-bound map.

    uv run --project sdks/python python sdks/python/tests/benchmark.py --rows 20000 --rounds 2000

The plain process writes both Arrow columns as Parquet. The CLI includes
snapshotting, worker startup, Arrow transport and durable data publication.
Both measurements include an aggregate readback.
"""
import argparse
import json
import os
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
from time import perf_counter

OPS = """from typing import Iterator

def numbers(n: int) -> Iterator[int]:
    for i in range(n):
        yield i

def score(value: int, rounds: int) -> int:
    result = 0
    for i in range(rounds):
        result += ((value + i) * 31) % 65521
    return result
"""


def plain(rows, rounds):
    import pyarrow as pa
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    ops = runpy.run_path("ops.py")
    values = list(ops["numbers"](rows))
    scores = [ops["score"](i, rounds) for i in values]
    pq.write_table(pa.table({"value": values}), "source.parquet")
    pq.write_table(pa.table({"score": scores}), "scores.parquet")
    column = pq.read_table("scores.parquet")["score"]
    return {"n": len(column), "total": pc.sum(column).as_py()}


def timed(fn):
    start = perf_counter()
    result = fn()
    return result, perf_counter() - start


def compare(directory, args):
    root = Path(directory)
    source = root / "repo"
    baseline = root / "plain"
    baseline.mkdir()
    source.mkdir()
    binary = os.environ.get("TL_BIN", Path(__file__).resolve().parents[3] / "target/debug/tl")
    env = {k: v for k, v in os.environ.items() if not k.startswith("TL_")}

    def cli(*command):
        return subprocess.check_output([binary, *command], cwd=source, text=True, env=env)

    cli("init")
    for path in (source, baseline):
        (path / "ops.py").write_text(OPS)
    (source / "pipeline.tlane").write_text(
        'from "ops.py" import numbers, score\n'
        f'let inputs = numbers({args.rows})\n'
        'let output = inputs extend {\n'
        f'    result = score(inputs.value, {args.rounds})\n'
        '}\n'
    )
    target = "pipeline.tlane:output"
    cli("check", "--codegen")
    cmd = [sys.executable, Path(__file__).resolve(), "--plain",
           "--rows", str(args.rows), "--rounds", str(args.rounds)]
    expected, ref = timed(lambda: json.loads(subprocess.check_output(cmd, cwd=baseline)))

    def execute():
        run = json.loads(cli("run", target, "--json"))
        assert run["status"] == "succeeded", run
        result = cli("sql", f'SELECT count(*) AS n, sum(result) AS total FROM "{target}"',
                     "--format", "ndjson")
        return json.loads(result)

    cold, first = timed(execute)
    plan = json.loads(cli("plan", target, "--json"))
    assert not plan["stages"] and plan["cached"] >= 2, plan
    warm, hit = timed(execute)
    if cold != expected or warm != expected:
        raise AssertionError((expected, cold, warm))
    print(json.dumps({
        "rows": args.rows, "rounds": args.rounds, "checksum": cold["total"],
        "plain_seconds": ref, "cold_seconds": first, "cached_seconds": hit,
        "plain_rows_per_s": args.rows / ref, "cold_rows_per_s": args.rows / first,
        "cached_rows_per_s": args.rows / hit,
        "relative_throughput": ref / first, "minimum_relative": args.min_relative,
    }, indent=2))
    if args.min_relative and ref / first < args.min_relative:
        raise SystemExit("Cold throughput fell below the requested fraction of the local baseline")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=20_000)
    parser.add_argument("--rounds", type=int, default=2_000)
    parser.add_argument("--min-relative", type=float)
    parser.add_argument("--plain", action="store_true", help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.rows <= 0 or options.rounds <= 0:
        parser.error("Expected positive workload dimensions")
    if options.plain:
        print(json.dumps(plain(options.rows, options.rounds)))
    else:
        with tempfile.TemporaryDirectory() as tmp:
            compare(tmp, options)
