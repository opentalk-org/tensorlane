"""Shared helpers of the Python benchmarks: runs, median and p99, and the machine."""

import os
import platform
import statistics
import tempfile
import uuid

import fieldgraph as fg

RUNS = 5


def hardware() -> str:
    model = "unknown cpu"
    try:
        with open("/proc/cpuinfo") as f:
            for line in f:
                if line.startswith("model name"):
                    model = line.split(":", 1)[1].strip()
                    break
    except OSError:
        pass
    return f"{model}, {os.cpu_count()} cores, Python {platform.python_version()}"


def project():
    """A fresh test-mode project in a temporary store (the store is removed at exit)."""
    tmp = tempfile.TemporaryDirectory(prefix="fg-bench-")
    p = fg.project(f"bench{uuid.uuid4().hex[:8]}", store=os.path.join(tmp.name, "store"))
    p._bench_tmp = tmp
    return p


def report(bench: str, input_: str, unit: str, samples: list[float]) -> None:
    s = sorted(samples)
    p99 = s[min(len(s) - 1, int(len(s) * 0.99))]
    print(
        f"{bench:<16} {input_:<46} median {statistics.median(s):>10.3f} {unit}"
        f"   p99 {p99:>10.3f} {unit}   runs {len(s)}"
    )
