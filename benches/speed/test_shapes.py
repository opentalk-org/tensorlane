"""MVP 3 speed: round trips of fan-in, index, expansion and resume rows; a scaled archive expansion;
ordered-merge progress under skew; reads across cell runs. Scaled checks record their scale."""

import dataclasses
import os
import tarfile
import threading
import time
from collections.abc import Iterator

import pytest
from _kit import MiB, record, s3, timed  # noqa: F401
from shapes import kids, rss, tree
from test_rtt import N, round_trips, rows

import fieldgraph as fg

pytestmark = pytest.mark.speed
ARCHIVE = 64  # MiB members of 1 MiB: 40 GB scaled by 1/640


@dataclasses.dataclass
class Seen:
    n: int = 0


def add(x: int, y: int) -> int:
    return x + y


def merged(a: Iterator[dict], b: Iterator[dict]) -> Iterator[dict]:
    yield from ({**r, "id": f"a{r['id']}"} for r in a)
    yield from b


def members(f) -> Iterator[dict]:
    with f.open("rb") as h, tarfile.open(fileobj=h, mode="r|") as tar:
        for m in tar:
            yield {"id": m.name, "n": len(tar.extractfile(m).read())}


def counted(xs: Iterator[dict], seen: Seen = Seen()) -> Iterator[dict | Seen]:  # noqa: B008
    for r in xs:
        seen = Seen(seen.n + 1)
        yield {"id": r["id"], "s": seen.n}
        yield seen


def ordered(xs: Iterator[dict]) -> Iterator[dict]:
    for r in xs:
        yield {"id": r["id"], "y": r["y"]}


def skewed(x: int) -> int:
    end = time.perf_counter() + (0.02 if x % 50 == 0 else 0)  # every 50th row costs 20 ms of CPU
    while time.perf_counter() < end:
        pass
    return x


def archive(path, n: int = ARCHIVE):
    if not path.exists():
        with tarfile.open(path, "w") as tar:
            for i in range(n):
                (src := path.with_name(f"m{i}")).write_bytes(bytes([i]) * MiB)
                tar.add(src, f"m{i}")
                src.unlink()
    return path


def fanin(p):
    a, b = p.table(f"a{(i := next(N))}", rows(i)), p.table(f"b{i}", rows(2 * i))
    return p.table(f"ab{i}", fg.op(merged)(a, b))


def resumed(p, edit=lambda src: None):
    src = p.table(f"src{(i := next(N))}", rows(i))
    out = p.table(f"r{i}", fg.op(counted, resume="seen")(src))
    RUN(p, out)
    return edit(src) or out


def expansion(p, tar):
    b = p.table(f"x{next(N)}", [{"id": "a", "f": tar}])
    return p.table(f"m{next(N)}", fg.op(members)(b.f))


def RUN(p, t) -> None:
    job = p.run(t).wait(30)
    assert job.status == "succeeded", f"{job.status}: {job.progress().to_pylist()} {list(job.logs())[-5:]}"


CASES = {
    "run.fanin": (fanin, RUN),
    "sql.index": (
        lambda p: p.table("t", index=["x"]),
        lambda p, _: p.sql("SELECT y FROM t WHERE x = 5").to_arrow(),
    ),
    "expand.cold": (lambda p: p.table(f"e{next(N)}", fg.op(kids)(p.table("t").x)), RUN),
    "resume.rerun": (resumed, RUN),
    "resume.append": (lambda p: resumed(p, lambda s: s.append([{"id": "new", "x": 1}])), RUN),
    "resume.edit": (lambda p: resumed(p, lambda s: s.delete("k5")), RUN),
}


@pytest.mark.parametrize("row", [*CASES, "expand.archive"])
def test_round_trips_of_shapes(row, s3, monkeypatch, tmp_path):  # noqa: F811
    case = CASES.get(row) or (lambda p: expansion(p, archive(tmp_path / "a.tar")), RUN)
    round_trips(row, case, s3, monkeypatch, tmp_path, plain={})


def local(monkeypatch, tmp_path):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    return fg.project("speed", store=str(tmp_path / "store"))


def peak_during(fn) -> tuple[float, int]:
    """`fn`'s seconds, and the peak RSS growth of this process and its workers while it ran."""
    me, done = os.getpid(), threading.Event()
    base, peak = rss(tree(me)), [0]

    def sample():
        while not done.wait(0.01):
            peak[0] = max(peak[0], rss(tree(me)) - base)

    threading.Thread(target=sample, daemon=True).start()
    start = time.perf_counter()
    fn()
    done.set()
    return time.perf_counter() - start, peak[0]


def test_archive_expansion_stays_flat(monkeypatch, tmp_path):
    p, tar = local(monkeypatch, tmp_path), archive(tmp_path / "a.tar")
    plain = timed(lambda: list(members(tar)), repeat=2)
    RUN(p, expansion(p, archive(tmp_path / "warm.tar", 2)))  # the worker is up before the baseline
    target = expansion(p, tar)  # stores the archive before the timed run
    took, grew = peak_during(lambda: RUN(p, target))
    scale, disk = "64 MiB of 40 GB", "not measured"
    pct = record("archive expansion", plain, took, unit="s", scale=scale, rss_growth=grew, temp_disk=disk)
    assert grew < ARCHIVE * MiB / 4, f"RSS grew {grew / MiB:.0f} MiB over a {ARCHIVE} MiB archive"
    assert pct >= 75


def test_ordered_merge_under_skew(monkeypatch, tmp_path):
    """Skewed map rows feed an ordered stream; its progress moves at least once per commit interval."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    p, end = local(monkeypatch, tmp_path), time.perf_counter() + 60
    t = p.table("t", rows(0, 4000))
    t["y"] = fg.op(skewed)(t.x)
    job = p.run(p.table("o", fg.op(ordered)(t)))
    last, at, gaps = -1, time.perf_counter(), []
    while job.wait(0.02).status in ("queued", "running") and time.perf_counter() < end:
        if (done := sum(r["done"] for r in job.progress().to_pylist())) != last:
            last, gaps, at = done, [*gaps, time.perf_counter() - at], time.perf_counter()
    worst = max(gaps[1:], default=time.perf_counter() - (end - 60))  # no gap: the whole run
    pct = record("ordered merge progress gap", 0.2, worst, unit="s", rows=4000, status=job.status)
    assert job.status == "succeeded" and pct >= 75


def test_cell_run_overlay_read_cost(monkeypatch, tmp_path):
    """8 rounds of edits leave 8 cell runs; reading the newest per offset vs one single-file table."""
    p, n = local(monkeypatch, tmp_path), 20000
    t, flat = p.table("t", rows(0, n)), p.table("flat", rows(0, n))
    t["y"], flat["y"] = fg.op(add)(t.x, t.x), fg.op(add)(flat.x, flat.x)
    p.run(t.y, flat.y).wait()
    for r in range(8):
        for i in range(r, n, 997):
            t.update(f"k{i}", x=-i)
        p.run(t.y).wait()
    one = timed(lambda: p.sql("SELECT y FROM flat").to_arrow(), repeat=5)
    eight = timed(lambda: p.sql("SELECT y FROM t").to_arrow(), repeat=5)
    assert record("cell-run overlay read (8 runs)", one, eight, unit="s", rows=n) >= 75
