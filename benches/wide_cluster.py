"""Wide cells on a local cluster: one hop of a 1→1 op over 3 rows of 64 MB (`fg server` +
one `fg node`, the op on a process worker). Reports the hop's wall time and what it stored:
the output table and the op's cache.

    uv run --project python python benches/wide_cluster.py [rows] [MB per row] [path to fg]
"""

import datetime
import json
import os
import pathlib
import subprocess
import sys
import tempfile
import time

from row_cost_cluster import ROOT, start

import fieldgraph as fg


def make(i: int, mb: int) -> bytes:
    return os.urandom(mb << 20)


def identity(v: bytes) -> bytes:
    return v


def size(path: pathlib.Path) -> int:
    return int(subprocess.check_output(["du", "-sb", str(path)]).split()[0]) if path.exists() else 0


def phases(p, job: str, store: pathlib.Path, server_lines: list[str]) -> None:
    """The hop's timeline in ms from its submission: worker calls, logs written (by their
    sequence stamp), each entry's kind and result, and the coordinator's log builds (end
    time and duration)."""
    j = p.sql("SELECT submitted, started, finished FROM fg.jobs WHERE id = ?", [job]).to_pylist()[0]
    t0 = j["submitted"].timestamp() * 1e6

    def ms(t) -> str:
        us = t if isinstance(t, int) else t.timestamp() * 1e6
        return f"{(us - t0) / 1000:.0f} ms"

    calls = p.sql(
        "SELECT started, finished, rows_in FROM fg.calls WHERE job = ? AND op = 'hop' ORDER BY started", [job]
    ).to_pylist()
    for c in calls:
        print("  call", ms(c["started"]), "->", ms(c["finished"]), "rows", c["rows_in"])
    seqs = sorted(int(f.stem) for f in (store / "logs").rglob("*.fglog"))
    print("  logs written at", [ms(seq) for seq in seqs if seq >= t0])
    kinds: dict[str, int] = {}
    for f in (store / "logs").rglob("*.fglog"):
        b = f.read_bytes()
        footer = json.loads(b[-16 - int.from_bytes(b[-16:-8], "little") : -16])
        for e, built in zip(footer["entries"], footer["built"], strict=True):
            k = e["kind"] + (" (stale)" if "Stale" in built else "")
            kinds[k] = kinds.get(k, 0) + 1
    print("  log entries", kinds)
    for ln in server_lines:
        if "built a commit log" in ln:
            at = datetime.datetime.fromisoformat(ln.split()[0].replace("Z", "+00:00"))
            if at.timestamp() * 1e6 >= t0:
                print("  log built by", ms(at), "in", ln.split("ms=")[-1], "ms")
    print("  job finished", ms(j["finished"]))


def main() -> None:
    rows = int(sys.argv[1]) if len(sys.argv) > 1 else 3
    mb = int(sys.argv[2]) if len(sys.argv) > 2 else 64
    fg_bin = sys.argv[3] if len(sys.argv) > 3 else str(ROOT / "target/release/fg")
    with tempfile.TemporaryDirectory() as d:
        tmp = pathlib.Path(d)
        server, node, address = start(tmp, fg_bin)
        try:
            p = fg.project("wide", cluster=address)
            t = p.table("items", [{"id": str(i), "i": i} for i in range(rows)])
            t["data"] = fg.op(make, name="make")(t.i, mb=mb)
            assert p.run(t.data).wait().status == "succeeded"
            t["out"] = fg.op(identity, name="hop")(t.data)
            start_t = time.perf_counter()
            job = p.run(t.out).wait()
            wall = time.perf_counter() - start_t
            assert job.status == "succeeded", job
            store = tmp / "store" / "local" / "wide"
            stored = p.sql("SELECT count(*) AS n FROM items WHERE out IS NOT NULL")
            assert stored.to_pylist()[0]["n"] == rows
            print(f"{rows} rows x {mb} MB: hop {wall:.2f} s")
            if os.environ.get("FG_BENCH_PHASES"):
                phases(p, job.id, store, server.lines)
            print(f"  items table {size(store / 'tables/items.lance') / 2**20:.1f} MB")
            print(f"  cache:hop   {size(store / 'cache/hop.lance') / 2**20:.2f} MB")
            print(f"  logs        {size(store / 'logs') / 2**20:.1f} MB")
        finally:
            for proc in (node, server):
                proc.p.terminate()
                proc.p.wait(timeout=30)


if __name__ == "__main__":
    main()
