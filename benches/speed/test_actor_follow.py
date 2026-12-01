"""MVP 4 speed: round trips of `follow=True` appends, five live views, and actor calls and checkpoints."""

import dataclasses

import pytest
from _kit import s3, wait_until  # noqa: F401
from shapes import Acc
from test_rtt import N, round_trips

import fieldgraph as fg

pytestmark = pytest.mark.speed
LIVE: dict = {}  # the follow job, views and actor of the current test's project


@dataclasses.dataclass
class Total:
    n: int = 0


class Saver(Acc):
    def __init__(self, resume: Total | None = None):
        self.n = resume.n if resume else 0

    def save(self) -> Total:
        return Total(self.n)


def done(job) -> int:
    return sum(r["done"] for r in job.progress().to_pylist())


def following(p, views: int):
    if "job" not in LIVE:  # five views: each follows `t.y` and is run with it
        targets = [p.view(f"v{i}", f"SELECT _id, y + {i} AS w FROM t") for i in range(views)]
        LIVE.update(job=p.run(p.table("t").y, *targets, follow=True))
    return done(LIVE["job"])


def append(p, before: int) -> None:
    i = next(N)
    p.table("t").append([{"id": f"f{i}", "x": i}])  # a new x: `f` runs (an x seen before is a hit)
    wait_until(lambda: done(LIVE["job"]) > before, deadline=20)


def actor(p, ckpt: bool):
    if "a" not in LIVE:
        LIVE["a"] = p.actor(f"acc{next(N)}", fg.op(Saver, resume="resume") if ckpt else fg.op(Acc))
    return LIVE["a"]


CASES = {
    "follow.append": (lambda p: following(p, 0), append),
    "follow.views5": (lambda p: following(p, 5), append),
    "actor.call": (
        lambda p: actor(p, False),
        lambda p, a: [c.result(10) for c in list(map(a.add, [1] * 64))],
    ),
    "actor.ckpt": (lambda p: actor(p, True), lambda p, a: a.save().result(10)),
}


@pytest.mark.parametrize("row", CASES)
def test_round_trips_of_live_paths(row, s3, monkeypatch, tmp_path):  # noqa: F811
    LIVE.clear()
    try:
        round_trips(row, CASES[row], s3, monkeypatch, tmp_path, plain={})
    finally:
        _ = "job" in LIVE and LIVE["job"].cancel(), "a" in LIVE and LIVE["a"].stop()
