"""Client appends to an editable table: N rows of 2 KB in appends of 20000 rows (40 MB
each), the way `test_a_slow_first_row_holds_back_delivery_but_not_memory` loads its table.
Reports the wall time of each append; the rows are built before the clock starts.

    uv run --project python python benches/append.py [N] [test|cluster]
"""

import sys
import time

from _common import hardware, project, report

CHUNK = 20000


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 400_000
    mode = sys.argv[2] if len(sys.argv) > 2 else "cluster"
    print(f"# append on {hardware()}, {mode} mode")
    p = project(mode)
    t = p.table("t")
    walls = []
    for lo in range(0, n, CHUNK):
        rows = [{"id": f"r{i:07d}", "x": i, "payload": "p" * 2000} for i in range(lo, min(n, lo + CHUNK))]
        start = time.perf_counter()
        t.append(rows)
        walls.append(time.perf_counter() - start)
    print(f"append           total {sum(walls):.2f} s")
    report("append", f"{n} rows of 2 KB, {CHUNK} per append", "s", walls)


if __name__ == "__main__":
    main()
