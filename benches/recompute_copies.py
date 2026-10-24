"""What recomputing a column stores (design §8, version cost): N rows, an int64 column
computed by an op, then the op's code changes and the column is recomputed, then `fg gc`
(retention 0) drops the old version. Prints the bytes each step adds to the table and to
the op's cache, by kind of Lance file, the totals after it, and how long `fg gc` takes.

    uv run --project python python benches/recompute_copies.py [N]
"""

import os
import pathlib
import subprocess
import sys
import time

from _common import hardware, project

import fieldgraph as fg


def double(x: int) -> int:
    return 2 * x


def triple(x: int) -> int:
    return 3 * x


def sizes(store: pathlib.Path) -> dict[str, int]:
    """Bytes under `tables/` and `cache/` by kind: data, _indices, other."""
    out: dict[str, int] = {}
    for top in ("tables", "cache"):
        for f in (store / top).rglob("*"):
            if f.is_file():
                rel = f.relative_to(store / top).parts
                kind = rel[1] if len(rel) > 2 and rel[1] in ("data", "_indices") else "other"
                out[f"{top}/{kind}"] = out.get(f"{top}/{kind}", 0) + f.stat().st_size
    return out


def added(before: dict[str, int], after: dict[str, int]) -> str:
    return ", ".join(f"{k} {(after.get(k, 0) - before.get(k, 0)) / 1e6:+.2f}" for k in sorted(after))


def total(s: dict[str, int]) -> str:
    return ", ".join(f"{k} {v / 1e6:.2f}" for k, v in sorted(s.items()))


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    print(f"# recompute_copies on {hardware()}, {n} rows, int64 column = {8 * n / 1e6:.2f} MB raw")
    p = project("test")
    store = pathlib.Path(p._bench_tmp.name) / "store"
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(n)])
    s0 = sizes(store)
    for label, fn in (("first run", double), ("unchanged rerun", double), ("code change", triple)):
        t["y"] = fg.op(fn, name="y")(t.x)
        job = p.run(t.y).wait()
        assert job.status == "succeeded", job._error
        s1 = sizes(store)
        print(f"{label:<16} MB added: {added(s0, s1)}\n{'':<16} MB total: {total(s1)}")
        s0 = s1
    fg_bin = pathlib.Path(__file__).resolve().parents[1] / "target" / "debug" / "fg"
    env = {**os.environ, "FG_PROJECT": p.name, "FG_STORE": str(store), "FG_RETENTION": "0"}
    started = time.perf_counter()
    subprocess.run([str(fg_bin), "gc"], env=env, check=True, capture_output=True)
    took = time.perf_counter() - started
    s1 = sizes(store)
    print(f"{'fg gc':<16} MB added: {added(s0, s1)}, {took:.1f} s\n{'':<16} MB total: {total(s1)}")


if __name__ == "__main__":
    main()
