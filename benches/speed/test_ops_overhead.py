"""MVP 5 speed: round trips of restore, gc and compaction; snapshot and lease cost; a cold key-map
probe on a scaled map; `_id` merge-join CPU per round (`crates/fg-coordinator/tests/id_join.rs`)."""

import json
import os
import signal
import statistics
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from _kit import RTT, client, record, rtts, s3, s3_env, wait_until  # noqa: F401
from test_rtt import N, round_trips, rows, targets

import fieldgraph as fg

pytestmark = pytest.mark.speed
KEYS = 200_000  # the cold probe's map: 1B keys scaled by 1/5000
REPO = Path(__file__).parents[2]


def cluster(tmp_path, monkeypatch, store=None):
    sys.path.insert(0, str(REPO / "tests"))
    from conftest import Cluster

    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    return Cluster(tmp_path / "cluster", nodes=(), store=store)


def dead(p):
    k = f"g{uuid.uuid4().hex[:6]}"
    p.append("speed.t.t", [{"id": k, "x": 1}])
    p.delete("speed.t.t", ids=[k])


def restore(c, tmp_path) -> float:
    """A clean stop, then a fresh host (empty catalog cache) until the project answers."""
    c.procs["server"].send_signal(signal.SIGTERM)
    c.procs["server"].wait(timeout=30)
    c.extra["XDG_CACHE_HOME"] = str(tmp_path / uuid.uuid4().hex[:8])
    start = time.perf_counter()
    c.server()
    c.project().sql("SELECT 1").to_arrow()
    return time.perf_counter() - start


def compaction(p, tmp_path) -> float:
    """8 small appends; the `compact t` job they bring, start to finish."""
    q = "SELECT started, finished FROM fg.jobs WHERE name = 'compact t' AND status = 'succeeded'"
    before = len(p.sql(q).to_pylist())
    for i in range(8):
        p.append("t", [{"id": f"c{next(N)}", "x": i}])
    wait_until(lambda: len(p.sql(q).to_pylist()) > before, deadline=60)
    last = max(p.sql(q).to_pylist(), key=lambda r: r["started"])
    return (last["finished"] - last["started"]).total_seconds()


@pytest.mark.parametrize("row", ["restore", "gc", "compact"])
def test_round_trips_of_recovery(row, s3, monkeypatch, tmp_path):  # noqa: F811
    if row == "gc":
        return round_trips(row, (dead, lambda p, _: p.gc()), s3, monkeypatch, tmp_path, plain={})
    s3_env(monkeypatch, s3, tmp_path)
    client(s3).create_bucket(Bucket=(bucket := uuid.uuid4().hex[:12]))
    want, check, c = targets(f"{row}.local")[0], f"rtt {row}.local", None
    try:
        if row == "restore":
            c = cluster(tmp_path, monkeypatch, store=f"s3://{bucket}/p")
            c.project().replace("t", rows(0))
            act = lambda: restore(c, tmp_path)
        else:
            p = fg.project("speed", store=f"s3://{bucket}/p")
            p.replace("t", rows(0))
            act = lambda: compaction(p, tmp_path)
        secs = []
        for delay in (0.0, RTT / 2):
            s3.delay = delay
            secs.append(act())
        s3.delay, measured = 0.0, (secs[1] - secs[0]) / RTT
        assert measured >= -0.1, f"negative reading: {measured:.2f} RTT ({secs})"
    except Exception as e:
        record(check, 0, 1, unit="RTT", error=repr(e)[:300])
        raise
    finally:
        _ = c and c.close()
    record(check, max(want, 0.5), max(measured, 0.5), unit="RTT target / measured", rtts=measured, secs=secs)
    assert measured <= want + 0.5, f"{row}.local: {measured:.2f} RTT > {want} + 0.5"


def appends(c, interval: str, seconds: float = 6.0) -> list[float]:
    """Commit latencies of single-row appends for `seconds` on a server snapshotting every `interval`."""
    c.restart("server", "--snapshot-interval", interval)
    p, out = c.project(), []
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        start = time.perf_counter()
        p.append("t", [{"id": f"s{next(N)}", "x": 1}])
        out.append(time.perf_counter() - start)
    return out


def test_snapshot_and_lease_cost_under_5_percent(tmp_path, monkeypatch):
    """Snapshots every second vs never (the longest interval), alternated twice; lease renewal (every
    10 s, not switchable) runs in both. Uncertainty: the p50 spread of the two `off` windows."""
    c = cluster(tmp_path, monkeypatch)
    try:
        c.project().replace("t", rows(0))
        appends(c, "1s", 2.0)  # warm-up: connections, caches, a first snapshot
        off, on, off2, on2 = (appends(c, i) for i in ("100000h", "1s", "100000h", "1s"))
    finally:
        c.close()
    p50, p99 = (lambda xs: statistics.median(xs)), (lambda xs: statistics.quantiles(xs, n=100)[98])
    noise = abs(p50(off) - p50(off2)) / p50(off)
    for name, f in (("p50", p50), ("p99", p99)):
        pct = record(f"snapshot cost {name}", f(off + off2), f(on + on2), unit="s, off / on", noise=noise)
        assert pct >= 100 / 1.05, f"{name}: snapshots cost {100 / pct - 1:.1%} (noise {noise:.1%})"


OPEN = "import fieldgraph as fg, sys\np = fg.project('speed', store=sys.argv[1])\n"
PROBE = OPEN + "p.sql(\"SELECT x FROM big WHERE _id = 'k123457'\").to_arrow()"


def test_cold_key_map_probe_at_scale(s3, monkeypatch, tmp_path):  # noqa: F811
    """A fresh process (new HOME: no disk cache) probes a scaled key map: one round beyond its open."""
    s3_env(monkeypatch, s3, tmp_path)
    client(s3).create_bucket(Bucket=(bucket := uuid.uuid4().hex[:12]))

    def run(code: str) -> None:
        env = {**os.environ, "HOME": str(tmp_path / uuid.uuid4().hex[:8])}
        subprocess.run([sys.executable, "-c", code, f"s3://{bucket}/p"], env=env, check=True, timeout=60)

    run(OPEN + f"p.replace('big', [{{'id': f'k{{i}}', 'x': i}} for i in range({KEYS})])")
    measured = rtts(s3, lambda: run(PROBE)) - rtts(s3, lambda: run(OPEN))
    want = targets("sql.id.local")[0]
    pct = record("cold key-map probe", want, max(measured, 0.5), unit="RTT", rtts=measured, keys=KEYS)
    assert measured <= want + 0.5, f"{measured:.2f} RTT > {want} + 0.5 ({pct:.0f}%)"


def test_id_merge_join_cpu_per_round():
    """The round's `_id` merge-join over 1M ids from 100 simulated nodes, even and skewed, against
    the 10 s commit interval. Builds in the release snapshot (`FG_SPEED_SNAP`) when given."""
    root = os.environ.get("FG_SPEED_SNAP", str(REPO))
    env = {**os.environ, "CARGO_TARGET_DIR": str(REPO / "target-speed"), "CARGO_BUILD_JOBS": "3"}
    cmd = ["cargo", "test", "--release", "-p", "fg-coordinator", "--test", "id_join", "--", "--ignored"]
    out = subprocess.run(
        [*cmd, "--nocapture"], check=False, cwd=root, env=env, capture_output=True, text=True, timeout=110
    )
    results = [json.loads(line) for line in out.stdout.splitlines() if line.startswith("{")]
    if out.returncode or not results:
        record("id merge-join CPU per round", 0, 1, error=out.stderr[-300:])
    for r in results:
        r["pct"] = record(
            f"id merge-join CPU per round, {r['case']}", 10.0, r["secs"], unit="s, interval / CPU", **r
        )
    assert results and all(r["pct"] >= 75 for r in results), out.stderr[-500:]
