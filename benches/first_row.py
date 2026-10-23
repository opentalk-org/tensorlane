"""Time for the first row to reach training (design §12 stage 2, checklist C-PERF-008):
source → 1→1 → 1→N → filter view → trainer, all listed in one run, in test mode or on a local cluster. The
trainer records when its first row arrives; the figure is that time minus the time
`p.run` was called.

    uv run --project python python benches/first_row.py [N] [test|cluster]
"""

import os
import sys
import tempfile
import time
from collections.abc import Iterable, Iterator

from _common import RUNS, hardware, project, report

import fieldgraph as fg


def source(n: int) -> Iterator[dict]:
    for i in range(n):
        yield {"id": str(i), "text": f"row {i}. part two"}


def length(text: str) -> int:
    return len(text)


def parts(text: str) -> Iterator[dict]:
    for k, s in enumerate(text.split(".")):
        yield {"id": str(k), "part": s.strip()}


def train(rows: Iterable[dict], mark: str) -> int:
    seen = 0
    for _ in rows:
        if seen == 0:
            with open(mark, "w") as f:
                f.write(repr(time.time()))
        seen += 1
    return seen


def once(n: int, mode: str) -> float:
    p = project(mode)
    mark = os.path.join(tempfile.mkdtemp(prefix="fg-first-row-"), "first")
    docs = p.table("docs", fg.op(source)(n=n))
    docs["n"] = fg.op(length)(docs.text)
    pieces = p.table("pieces", fg.op(parts, key=None)(docs.text))
    kept = p.view("kept", "SELECT _id, part FROM pieces WHERE length(part) > 0")
    model = fg.op(train)(kept, mark=mark)
    start = time.time()
    job = p.run(docs, docs.n, pieces, kept, model).wait()
    assert job.status == "succeeded", (job, job._error)
    with open(mark) as f:
        return float(f.read()) - start


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 10_000
    mode = sys.argv[2] if len(sys.argv) > 2 else "test"
    print(f"# first_row on {hardware()}")
    report("first_row", f"5 stages, {n} source rows, {mode} mode", "s", [once(n, mode) for _ in range(RUNS)])


if __name__ == "__main__":
    main()
