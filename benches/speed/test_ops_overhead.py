"""MVP 5 speed: round trips of restore, gc and compaction; snapshot and lease cost; a cold key-map
probe on a scaled map; id merge-join CPU per round. Unmeasurable checks record 0 with the reason."""

import os
import subprocess
import sys
import uuid

import pytest
from _kit import client, record, rtts, s3, s3_env  # noqa: F401
from test_rtt import N, round_trips, targets

pytestmark = pytest.mark.speed
KEYS = 200_000  # the cold probe's map: 1B keys scaled by 1/5000


def dead(p):
    t = p.table("t")
    t.append([{"id": (k := f"g{uuid.uuid4().hex[:6]}"), "x": 1}])
    t.delete(k)


def cluster_only(p, _):
    raise NotImplementedError(
        "restore is `fg server` on a fresh host; an embedded reopen in-process attaches to its host"
    )


def unobservable(p, _):
    raise NotImplementedError("compaction runs on its own schedule; no public call starts or awaits it")


@pytest.mark.parametrize("row", ["restore", "gc", "compact"])
def test_round_trips_of_recovery(row, s3, monkeypatch, tmp_path):  # noqa: F811
    cases = {
        "restore": (lambda p: None, cluster_only),
        "gc": (dead, lambda p, _: p.gc()),
        "compact": (
            lambda p: [p.table("t").append([{"id": f"c{next(N)}", "x": i}]) for i in range(8)],
            unobservable,
        ),
    }
    round_trips(row, cases[row], s3, monkeypatch, tmp_path, plain={})


def unmeasured(check: str, why: str) -> None:
    record(check, 0, 1, error=why)
    pytest.fail(f"{check}: not measured: {why}")


def test_snapshot_and_lease_cost_under_5_percent():
    unmeasured(
        "snapshot and lease cost",
        "snapshots and lease renewal cannot be turned off: no option or FG_ variable selects them",
    )


OPEN = "import fieldgraph as fg, sys\np = fg.project('speed', store=sys.argv[1])\n"
PROBE = OPEN + "p.sql(\"SELECT x FROM big WHERE _id = 'k123457'\").to_arrow()"


def test_cold_key_map_probe_at_scale(s3, monkeypatch, tmp_path):  # noqa: F811
    """A fresh process (new HOME: no disk cache) probes a scaled key map: one round beyond its open."""
    s3_env(monkeypatch, s3, tmp_path)
    client(s3).create_bucket(Bucket=(bucket := uuid.uuid4().hex[:12]))

    def run(code: str) -> None:
        env = {**os.environ, "HOME": str(tmp_path / uuid.uuid4().hex[:8])}
        subprocess.run([sys.executable, "-c", code, f"s3://{bucket}/p"], env=env, check=True, timeout=60)

    run(OPEN + f"p.table('big', [{{'id': f'k{{i}}', 'x': i}} for i in range({KEYS})])")
    measured = rtts(s3, lambda: run(PROBE)) - rtts(s3, lambda: run(OPEN))
    want = targets("sql.id.local")[0]
    pct = record("cold key-map probe", want, max(measured, 0.5), unit="RTT", rtts=measured, keys=KEYS)
    assert measured <= want + 0.5, f"{measured:.2f} RTT > {want} + 0.5 ({pct:.0f}%)"


def test_id_merge_join_cpu_per_round():
    unmeasured("id merge-join CPU per round", "no harness simulates 100 nodes' id ranges in one round")
