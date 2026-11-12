"""What a script pays for op keys before it submits: OPS ops over one project module of
HELPERS helper functions and classes, each op reaching all of them (as a pipeline's ops
share their helpers). Times defining the ops and building the run request, with the key
caches kept (the default) and cleared before every op (each op parses its code again).

    uv run --project python python benches/op_keys.py [OPS] [HELPERS] [RUNS]
"""

import importlib
import sys
import tempfile
import textwrap
import time

from _common import hardware, project, report

import fieldgraph as fg
from fieldgraph.cache import keys


def helpers_module(n: int) -> str:
    parts = ["import math\n\nSCALE = 2\nTABLE = {'a': 1, 'b': 2}\n"]
    for i in range(n):
        previous = f"helper{i - 1}(x)" if i else "0"
        parts.append(
            textwrap.dedent(f"""
            class Helper{i}:
                LIMIT = {i}

                def apply(self, x):
                    return math.sqrt(abs(x)) * SCALE + TABLE['a'] + Helper{i}.LIMIT


            def helper{i}(x):
                h = Helper{i}()
                return h.apply(x) + {previous}
            """)
        )
    parts.append(
        "\n\ndef make(i):\n"
        "    def step(x: float) -> float:\n"
        f"        return helper{n - 1}(x) + i\n"
        "    return step\n"
    )
    return "".join(parts)


def walls(ops: int, n: int, runs: int, clear: bool) -> list[float]:
    tmp = tempfile.mkdtemp(prefix="fg-bench-keys-")
    with open(f"{tmp}/bench_helpers.py", "w") as f:
        f.write(helpers_module(n))
    sys.path.insert(0, tmp)
    module = importlib.import_module("bench_helpers")
    p = project()
    t = p.table("t", [{"id": "0", "x": 1.0}])
    out = []
    for run in range(runs):
        start = time.perf_counter()
        for i in range(ops):
            if clear:
                keys._parsed.cache_clear()
                keys._owner_source.cache_clear()
                keys.package_version.cache_clear()
            t[f"c{i}"] = fg.op(module.make(i), name=f"step{run}_{i}")(t.x)
        p._run_request([t])
        out.append((time.perf_counter() - start) * 1e3)
    sys.path.remove(tmp)
    del sys.modules["bench_helpers"]
    return out


def main() -> None:
    ops = int(sys.argv[1]) if len(sys.argv) > 1 else 25
    n = int(sys.argv[2]) if len(sys.argv) > 2 else 100
    runs = int(sys.argv[3]) if len(sys.argv) > 3 else 5
    print(f"# op keys on {hardware()}: {ops} ops, {n} helpers each")
    for label, clear in [("parsed per op", True), ("parsed once", False)]:
        report("op_keys", f"{ops} ops x {n} helpers, {label}", "ms", walls(ops, n, runs, clear))


if __name__ == "__main__":
    main()
