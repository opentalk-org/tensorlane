"""Shared helpers of the Python benchmarks: runs, median and p99, and the machine."""

import atexit
import os
import pathlib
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


def project(mode: str = "test"):
    """A fresh project in a temporary store (removed at exit): in test mode, or with
    `mode="cluster"` on a local cluster of `fg server` and one `fg node` (`scale_out.py`,
    commit interval `FG_COMMIT_INTERVAL_MS`, default 2000) that is killed at exit."""
    tmp = tempfile.TemporaryDirectory(prefix="fg-bench-")
    name = f"bench{uuid.uuid4().hex[:8]}"
    if mode == "cluster":
        from scale_out import cluster

        server, nodes, address = cluster(pathlib.Path(tmp.name), 1)
        atexit.register(lambda: [proc.p.kill() for proc in (*nodes, server)])
        p = fg.project(name, cluster=address)
    else:
        p = fg.project(name, store=os.path.join(tmp.name, "store"))
    p._bench_tmp = tmp
    return p


def report(bench: str, input_: str, unit: str, samples: list[float]) -> None:
    s = sorted(samples)
    p99 = s[min(len(s) - 1, int(len(s) * 0.99))]
    print(
        f"{bench:<16} {input_:<46} median {statistics.median(s):>10.3f} {unit}"
        f"   p99 {p99:>10.3f} {unit}   runs {len(s)}"
    )
