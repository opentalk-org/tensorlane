"""The user functions, plain scripts and pollers of `test_latency.py`. Workers import this file, so
it imports no test framework and its module level stays cheap."""

import base64
import hashlib
import os
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from pathlib import Path


def rows(n: int, base: int = 0) -> list[dict]:
    return [{"id": f"k{base + i}", "x": base + i} for i in range(n)]


def when(cond, deadline: float = 60.0) -> float:
    """`perf_counter()` once `cond()` holds; fails after `deadline` seconds."""
    end = time.perf_counter() + deadline
    while not cond():
        assert time.perf_counter() < end, f"not met within {deadline}s"
        time.sleep(0.005)
    return time.perf_counter()


def count(p, q: str):
    """The `n` of the one row `q` selects."""
    return p.sql(q).to_pylist()[0]["n"]


def first_row(p, before: int, start: float) -> float:
    """Seconds from `start` until `p.sql` sees more than `before` computed cells of `t.y`."""
    return when(lambda: count(p, "SELECT count(y) AS n FROM t") > before) - start


def stat(pid: int) -> tuple[str, int, int] | None:
    """(state, CPU ticks, parent pid), or None for a process gone or a zombie."""
    try:
        f = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return None if f[0] in "ZX" else (f[0], int(f[11]) + int(f[12]), int(f[1]))


def owned(pid: int, root: int) -> bool:
    """`pid` is `root` or descends from it."""
    while (s := stat(pid)) and pid > 1 and pid != root:
        pid = s[2]
    return pid == root


def leased(p, job: str) -> bool:
    """Some node holds a lease of `job`."""
    for r in p.sql("SELECT leases FROM fg.nodes").to_pylist():
        if any(lease["job"] == job for lease in r["leases"] or []):
            return True
    return False


def inc(x: int) -> int:
    return x + 1


def heavy(x: int, path: str, module: str) -> int:
    """`f` of `module` in `path`, whose import takes 1 s."""
    import importlib

    if path not in sys.path:
        sys.path.insert(0, path)
    return importlib.import_module(module).f(x)


def slow_module(root: Path) -> str:
    """A new module whose import takes 1 s (the heavy import an op pays once per process)."""
    name = f"slow_{uuid.uuid4().hex[:8]}"
    (root / f"{name}.py").write_text("import time\n\ntime.sleep(1.0)\n\n\ndef f(x):\n    return x + 1\n")
    return name


def spin(x: int, gate: str):
    """A busy row: 50 ms of CPU, then one record."""
    Path(gate, str(os.getpid())).touch()
    end = time.perf_counter() + 0.05
    while time.perf_counter() < end:
        pass
    yield {"id": f"r{x}", "x": x}


def held(x: int, gate: str) -> int:
    """Notes its pid and TMPDIR in `gate`, then holds until `gate/go` exists."""
    Path(gate, f"call-{os.getpid()}-{x}").write_text(tempfile.gettempdir())
    while not Path(gate, "go").exists():
        os.sched_yield()
    return x


def pkg_version(x: int) -> str:
    import importlib

    return importlib.import_module("fglatency_pkg").VERSION


def wheel(root: Path) -> Path:
    """A hand-made wheel of `fglatency_pkg`: no network, and in no uv cache before."""
    info = "fglatency_pkg-1.0.dist-info"
    files = {
        "fglatency_pkg/__init__.py": "VERSION = '1.0'\n",
        f"{info}/METADATA": "Metadata-Version: 2.1\nName: fglatency-pkg\nVersion: 1.0\n",
        f"{info}/WHEEL": "Wheel-Version: 1.0\nGenerator: hand\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    sha = {k: base64.urlsafe_b64encode(hashlib.sha256(v.encode()).digest()) for k, v in files.items()}
    lines = [f"{k},sha256={sha[k].rstrip(b'=').decode()},{len(v.encode())}\n" for k, v in files.items()]
    files[f"{info}/RECORD"] = "".join(lines) + f"{info}/RECORD,,\n"
    with zipfile.ZipFile(path := root / "fglatency_pkg-1.0-py3-none-any.whl", "w") as z:
        for k, v in files.items():
            z.writestr(k, v)
    return path


def fresh(code: str, arg, n: int) -> float:
    """Best in-process time of 3 fresh interpreters running `code`, which prints `secs rows`;
    each must see at least `n` rows."""
    best = float("inf")
    for _ in range(3):
        out = subprocess.run(
            [sys.executable, "-c", code, str(arg)], check=False, capture_output=True, text=True
        )
        assert out.returncode == 0, out.stderr[-2000:]
        secs, got = out.stdout.split()[-2:]
        assert int(got) >= n, f"{got} rows, want {n}"
        best = min(best, float(secs))
    return best


# `python -c` scripts. BUILD: `store n versions`; OPEN/FLOOR: `store|catalog` → `secs rows`.
BUILD = """import fieldgraph as fg, sys
p, n, v = fg.project("big", store=sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
for i in range(n):
    t = p.table(f"t{i}", [{"id": 0, "x": 0}])
    for j in range(1, v // n):
        t.append([{"id": j, "x": j}])
"""
OPEN = """import time
start = time.perf_counter()
import fieldgraph as fg, sys
n = fg.project("big", store=sys.argv[1]).sql("SELECT * FROM fg.tables").to_arrow().num_rows
print(time.perf_counter() - start, n)
"""
FLOOR = """import time
start = time.perf_counter()
import pyarrow, lance, sqlite3, sys
n = len(sqlite3.connect(sys.argv[1]).execute("SELECT * FROM tables").fetchall())
print(time.perf_counter() - start, n)
"""
# `here store module_dir module` → seconds from `p.run` to the first row, no worker running before.
COLD = """import json, sys, time
sys.path.insert(0, sys.argv[1])
import fieldgraph as fg
from waits import count, first_row, heavy, rows
p = fg.project("cold", store=sys.argv[2])
t = p.table("t", rows(100))
t["y"] = fg.op(heavy)(t.x, sys.argv[3], sys.argv[4])
assert count(p, "SELECT count(*) AS n FROM fg.workers WHERE alive") == 0, "a worker is running"
start = time.perf_counter()
job = p.run(t.y)
secs = first_row(p, 0, start)
assert job.wait(60).status == "succeeded", job.status
print(json.dumps(secs))
"""
# `here where gate idfile`: submits a held job, writes its id, then waits in `wait()`.
CLIENT = """import sys
sys.path.insert(0, sys.argv[1])
import fieldgraph as fg
from waits import held, rows
p = fg.project("ctrlc", **dict([sys.argv[2].split("=", 1)]))
t = p.table("t", rows(16))
t["y"] = fg.op(held)(t.x, sys.argv[3])
job = p.run(t.y)
open(sys.argv[4], "w").write(job.id)
job.wait()
"""
