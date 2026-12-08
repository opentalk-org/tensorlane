"""MVP 4 speed: round trips of `follow=True` appends, five live views, and actor calls and checkpoints."""

import dataclasses
import itertools
import sys
import uuid
from pathlib import Path

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import pytest
from _kit import client, record, rtts, s3, s3_env, wait_until  # noqa: F401
from shapes import SHAPES_PY, Acc
from test_rtt import cells, targets

import fieldgraph as fg

pytestmark = pytest.mark.speed
LIVE: dict = {}  # the follow job, views and actor of the current test's project
HERE = str(Path(__file__).resolve())
N = itertools.count(1000)


@dataclasses.dataclass
class Total:
    n: int = 0


class Saver(Acc):
    def __init__(self, resume: Total | None = None):
        self.n = resume.n if resume else 0

    def save(self) -> Total:
        return Total(self.n)


def rows(base: int, n: int = 100) -> list[dict]:
    return [{"id": f"k{i}", "x": base + i} for i in range(n)]


def write_lane(tmp: Path, name: str, tlane: str, trun: str | None = None) -> str:
    tpath = tmp / f"{name}.tlane"
    tpath.write_text(tlane)
    if trun is None:
        return str(tpath)
    rpath = tmp / f"{name}.trun"
    rpath.write_text(trun)
    return str(rpath)


def done(job) -> int:
    return sum(r["done"] for r in job.progress().to_pylist())


def following(p, tmp: Path, views: int):
    if "job" not in LIVE:  # five views: each follows `t.y` and is run with it
        vdefs = "".join(f"let v{i} $= sql`SELECT _id, y + {i} AS w FROM ${{t}}`\n" for i in range(views))
        tlane = (
            "namespace base\n"
            f'from python("{SHAPES_PY}") import (one)\n'
            "type Row {\n  id: str\n  x: int\n}\n"
            "let t $~= Row { y $= one(t.x) }\n" + vdefs
        )
        targets_list = ", ".join(["t.y", *(f"v{i}" for i in range(views))])
        trun = f"import ./follow_{views}.tlane\nrun live({targets_list})\n"
        path = write_lane(tmp, f"follow_{views}", tlane, trun)
        LIVE.update(job=p.run_lane(path, target="live", follow=True))
    return done(LIVE["job"])


def append(p, before: int) -> None:
    i = next(N)
    p.append("speed.base.t", [{"id": f"f{i}", "x": i}])  # a new x: `one` runs (an x seen before is a hit)
    wait_until(lambda: done(LIVE["job"]) > before, deadline=20)


def actor(p, tmp: Path, ckpt: bool):
    if "a" not in LIVE:
        name = f"acc{next(N)}"
        if ckpt:
            tlane = f'from python("{HERE}") import (Saver)\nactor {name} = Saver(resume = "resume")\n'
            path = write_lane(tmp, name, tlane)
        else:
            tlane = f'from python("{SHAPES_PY}") import (Acc)\nactor {name} = Acc()\n'
            path = write_lane(tmp, name, tlane)
        assert p.run_lane(path).wait(60).status == "succeeded"
        LIVE["a"] = p.actor(name)
    return LIVE["a"]


def round_trips(row: str, case, proxy, monkeypatch, tmp_path: Path) -> None:
    s3_env(monkeypatch, proxy, tmp_path)
    if "interval" in cells(f"{row}.local")[3]:
        monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "20")
    proxy.delay, bucket = 0.0, uuid.uuid4().hex[:12]
    client(proxy).create_bucket(Bucket=bucket)
    (setup, act), state, (want, doc) = case, {}, targets(f"{row}.local")
    check, store = f"rtt {row}.local", f"s3://{bucket}/p"
    monkeypatch.setenv("FG_SPEED_STORE", store)
    try:
        p = fg.project("speed", store=store)
        p.replace("speed.base.t", rows(0))
        base_lane = write_lane(
            tmp_path,
            "base",
            f'from python("{SHAPES_PY}") import (one)\n'
            "type Row {\n  id: str\n  x: int\n}\n"
            "let t $~= Row { y $= one(t.x) }\n",
        )
        assert p.run_lane(base_lane, target="t.y").wait(60).status == "succeeded"
        measured = rtts(proxy, lambda: act(p, state["s"]), setup=lambda: state.update(s=setup(p, tmp_path)))
    except Exception as e:
        record(check, 0, 1, unit="RTT", error=repr(e)[:300])
        raise
    notes = {
        "unit": "RTT target / measured (both at least 0.5)",
        "rtts": round(measured, 2),
        "plain_doc": doc,
    }
    record(check, max(want, 0.5), max(measured, 0.5), plain=0.0, **notes)
    assert measured <= want + 0.5, f"{row}.local: {measured:.2f} RTT > {want} + 0.5"


CASES = {
    "follow.append": (lambda p, tmp: following(p, tmp, 0), append),
    "follow.views5": (lambda p, tmp: following(p, tmp, 5), append),
    "actor.call": (
        lambda p, tmp: actor(p, tmp, False),
        lambda p, a: [c.result(10) for c in list(map(a.add, [1] * 64))],
    ),
    "actor.ckpt": (lambda p, tmp: actor(p, tmp, True), lambda p, a: a.save().result(10)),
}


@pytest.mark.parametrize("row", CASES)
def test_round_trips_of_live_paths(row, s3, monkeypatch, tmp_path):  # noqa: F811
    LIVE.clear()
    try:
        round_trips(row, CASES[row], s3, monkeypatch, tmp_path)
    finally:
        _ = "job" in LIVE and LIVE["job"].cancel(), "a" in LIVE and LIVE["a"].stop()
