"""What recording the code bundle (`fg.jobs.bundle`) adds to a test-mode job: a 10-row
all-hit rerun, with no bundle, packing every run, and packing only when a file changes
(the default). The project is the one the working directory belongs to.

    uv run --project python python benches/bundle.py [RUNS]
"""

import sys
import time

from _common import hardware, project, report

import fieldgraph as fg
from fieldgraph.workers import bundle


def double(x: int) -> int:
    return 2 * x


def rerun_walls(runs: int) -> list[float]:
    p = project()
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["d"] = fg.op(double)(t.x)
    p.run(t.d).wait()
    walls = []
    for _ in range(runs):
        start = time.perf_counter()
        p.run(t.d).wait()
        walls.append((time.perf_counter() - start) * 1e3)
    return walls


def main() -> None:
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 50
    root = bundle.project_root().resolve()
    files = bundle.sources(root)
    size = len(bundle.pack(root, files))
    print(f"# bundle on {hardware()}: {root}, {len(files)} files, {size / 1e6:.1f} MB")
    cached = bundle.Bundles.hash

    def every_run(self, client, root):
        self._stamp = None
        return cached(self, client, root)

    for label, f in [
        ("no bundle", lambda self, client, root: "0" * 64),
        ("pack every run", every_run),
        ("pack on change", cached),
    ]:
        bundle.Bundles.hash = f
        report("bundle", f"10-row all-hit rerun, {label}", "ms", rerun_walls(runs))


if __name__ == "__main__":
    main()
