"""MVP 5 speed: round trips of restore, gc and compaction; snapshot and lease cost; a cold key-map
probe on a scaled map; id merge-join CPU per round. Unmeasurable checks record 0 with the reason."""

import os
import uuid

import pytest
from _kit import record, s3  # noqa: F401
from test_rtt import N, round_trips, rows

import fieldgraph as fg

pytestmark = pytest.mark.speed
KEYS = 200_000  # the cold probe's map: 1B keys scaled by 1/5000


def fresh_home(tmp_path) -> None:
    """A new HOME: no local catalog, disk cache or connections, as on a fresh host."""
    os.environ["HOME"] = str(tmp_path / uuid.uuid4().hex[:8])


def reopen(p):
    return fg.project("speed", store=os.environ["FG_SPEED_STORE"])


def dead(p):
    t = p.table("t")
    t.append([{"id": (k := f"g{uuid.uuid4().hex[:6]}"), "x": 1}])
    t.delete(k)


def unobservable(p, _):
    raise NotImplementedError("compaction runs on its own schedule; no public call starts or awaits it")


def big(p):
    if "big" not in {r["name"] for r in p.sql("SELECT name FROM fg.tables").to_pylist()}:
        p.table("big", rows(0, KEYS))


@pytest.mark.parametrize("row", ["restore", "gc", "compact"])
def test_round_trips_of_recovery(row, s3, monkeypatch, tmp_path):  # noqa: F811
    cases = {
        "restore": (lambda p: fresh_home(tmp_path), lambda p, _: reopen(p)),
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


def test_cold_key_map_probe_at_scale(s3, monkeypatch, tmp_path):  # noqa: F811
    """A probe from a fresh host into a scaled key map is one parallel round (the `sql.id` row)."""

    def setup(p):
        big(p)
        fresh_home(tmp_path)
        return reopen(p)

    act = lambda p, q: q.sql("SELECT x FROM big WHERE _id = 'k123457'").to_arrow()
    round_trips("sql.id", (setup, act), s3, monkeypatch, tmp_path, plain={}, check="cold key-map probe")


def test_id_merge_join_cpu_per_round():
    unmeasured("id merge-join CPU per round", "no harness simulates 100 nodes' id ranges in one round")
