"""Bytes a purge rewrites (design §8, `docs/features/tables.md` "Compaction"): an editable
table of N rows in full 65 536-row fragments loses one row near its start, and `fg gc`
(retention 0) purges it. Prints the data bytes the purge wrote against the table's, and its
wall time.

    uv run --project python python benches/purge.py [N]
"""

import os
import pathlib
import subprocess
import sys
import time

from _common import hardware, project

CHUNK = 65_536


def data_files(table: pathlib.Path) -> dict[str, int]:
    return {f.name: f.stat().st_size for f in (table / "data").glob("*.lance")}


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 2_000_000
    print(f"# purge on {hardware()}, {n} rows")
    p = project("test")
    store = pathlib.Path(p._bench_tmp.name) / "store"
    t = p.table("t", [{"id": f"r{i}", "x": i, "s": f"value {i}"} for i in range(CHUNK)])
    for start in range(CHUNK, n, CHUNK):
        t.append([{"id": f"r{i}", "x": i, "s": f"value {i}"} for i in range(start, min(n, start + CHUNK))])
    fg = pathlib.Path(sys.executable).parent / "fg"
    env = {**os.environ, "FG_PROJECT": p.name, "FG_STORE": str(store), "FG_RETENTION": "0"}
    subprocess.run([str(fg), "gc"], env=env, check=True, capture_output=True)
    table = store / "tables" / "t.lance"
    before = data_files(table)
    t.delete("r10")
    start = time.perf_counter()
    subprocess.run([str(fg), "gc"], env=env, check=True, capture_output=True)
    took = time.perf_counter() - start
    after = data_files(table)
    written = sum(size for name, size in after.items() if name not in before)
    print(
        f"purge            table {sum(after.values()) / 1e6:.1f} MB, written {written / 1e6:.2f} MB, {took:.2f} s"
    )


if __name__ == "__main__":
    main()
