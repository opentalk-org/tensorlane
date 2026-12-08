"""MVP 3 speed: round trips of fan-in, index, expansion and resume rows; a scaled archive expansion;
ordered-merge progress under skew; reads across cell runs. Scaled checks record their scale."""

import dataclasses
import itertools
import os
import sys
import tarfile
import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import pytest
from _kit import MiB, client, record, rtts, s3, s3_env, timed  # noqa: F401
from shapes import SHAPES_PY, rss, tree
from test_rtt import cells, targets

import fieldgraph as fg

pytestmark = pytest.mark.speed
ARCHIVE = 64  # MiB members of 1 MiB: 40 GB scaled by 1/640
HERE = str(Path(__file__).resolve())
N = itertools.count(1000)


@dataclasses.dataclass
class Seen:
    n: int = 0
    last: str = ""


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
        seen = Seen(seen.n + 1, r["id"])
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


def archive(path: Path, n: int = ARCHIVE) -> Path:
    if not path.exists():
        with tarfile.open(path, "w") as tar:
            for i in range(n):
                (src := path.with_name(f"m{i}")).write_bytes(bytes([i]) * MiB)
                tar.add(src, f"m{i}")
                src.unlink()
    return path


def RUN(p, spec: tuple[str, str | None]) -> None:
    path, target = spec
    job = p.run_lane(path, target=target).wait(60)
    assert job.status == "succeeded", f"{job.status}: {job.progress().to_pylist()} {list(job.logs())[-5:]}"


def fanin(p, tmp: Path) -> tuple[str, str]:
    i = next(N)
    ns = f"fanin{i}"
    p.replace(f"speed.{ns}.a{i}", rows(i))
    p.replace(f"speed.{ns}.b{i}", rows(2 * i))
    tlane = (
        f'from python("{HERE}") import (merged)\n'
        "type Row {\n  id: str\n  x: int\n}\n"
        f"let a{i} $~= Row\n"
        f"let b{i} $~= Row\n"
        f"let ab{i} $= {{ from merged(stream(a{i}), stream(b{i})) }}\n"
    )
    return write_lane(tmp, ns, tlane), f"ab{i}"


def indexed_base(p, tmp: Path) -> None:
    trun = 'import ./base.tlane\nstorage t(index = ["x"])\nrun main(t.y)\n'
    rpath = tmp / "base_idx.trun"
    rpath.write_text(trun)
    RUN(p, (str(rpath), "main"))


def expand_cold(p, tmp: Path) -> tuple[str, str]:
    i = next(N)
    tlane = (
        "namespace base\n"
        f'from python("{SHAPES_PY}") import (one, kids)\n'
        "type Row {\n  id: str\n  x: int\n}\n"
        "let t $~= Row { y $= one(t.x) }\n"
        f"let e{i} $= {{ from[key = none] kids(t.x) }}\n"
    )
    return write_lane(tmp, f"exp{i}", tlane), f"e{i}"


def resumed(p, tmp: Path, edit=lambda p, tbl: None) -> tuple[str, str]:
    i = next(N)
    ns = f"res{i}"
    p.replace(f"speed.{ns}.src{i}", rows(i))
    tlane = (
        f'from python("{HERE}") import (counted)\n'
        "type Row {\n  id: str\n  x: int\n}\n"
        "type Seen {\n  n: int\n  last: str\n}\n"
        f"let src{i} $~= Row\n"
        f'let r{i} $= {{ from counted(stream(src{i}), resume = "seen") }}\n'
    )
    spec = (write_lane(tmp, ns, tlane), f"r{i}")
    RUN(p, spec)
    edit(p, f"speed.{ns}.src{i}")
    return spec


def expansion(p, tar: Path, tmp: Path) -> tuple[str, str]:
    i = next(N)
    ns = f"arc{i}"
    p.replace(f"speed.{ns}.x{i}", [{"id": "a", "f": tar}])
    tlane = (
        f'from python("{HERE}") import (members)\n'
        "type BlobRow {\n  id: str\n  f: path\n}\n"
        f"let x{i} $~= BlobRow\n"
        f"let m{i} $= {{ from members(x{i}.f) }}\n"
    )
    return write_lane(tmp, ns, tlane), f"m{i}"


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
        RUN(p, (base_lane, "t.y"))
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
    "run.fanin": (fanin, RUN),
    "sql.index": (
        indexed_base,
        lambda p, _: p.sql("SELECT y FROM speed.base.t WHERE x = 5").to_arrow(),
    ),
    "expand.cold": (expand_cold, RUN),
    "resume.rerun": (resumed, RUN),
    "resume.append": (
        lambda p, tmp: resumed(p, tmp, lambda proj, tbl: proj.append(tbl, [{"id": "new", "x": 1}])),
        RUN,
    ),
    "resume.edit": (
        lambda p, tmp: resumed(p, tmp, lambda proj, tbl: proj.delete(tbl, ids=["k5"])),
        RUN,
    ),
}


@pytest.mark.parametrize("row", [*CASES, "expand.archive"])
def test_round_trips_of_shapes(row, s3, monkeypatch, tmp_path):  # noqa: F811
    case = CASES.get(row) or (lambda p, tmp: expansion(p, archive(tmp / "a.tar"), tmp), RUN)
    round_trips(row, case, s3, monkeypatch, tmp_path)


def local(monkeypatch, tmp_path: Path):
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
    RUN(p, expansion(p, archive(tmp_path / "warm.tar", 2), tmp_path))  # the worker is up before the baseline
    target = expansion(p, tar, tmp_path)  # stores the archive before the timed run
    took, grew = peak_during(lambda: RUN(p, target))
    scale, disk = "64 MiB of 40 GB", "not measured"
    pct = record("archive expansion", plain, took, unit="s", scale=scale, rss_growth=grew, temp_disk=disk)
    assert grew < ARCHIVE * MiB / 4, f"RSS grew {grew / MiB:.0f} MiB over a {ARCHIVE} MiB archive"
    assert pct >= 75


def test_ordered_merge_under_skew(monkeypatch, tmp_path):
    """Skewed map rows feed an ordered stream; its progress moves at least once per commit interval."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    p, end = local(monkeypatch, tmp_path), time.perf_counter() + 60
    p.replace("speed.skew.t", rows(0, 4000))
    lane = write_lane(
        tmp_path,
        "skew",
        f'from python("{HERE}") import (skewed, ordered)\n'
        "type Row {\n  id: str\n  x: int\n}\n"
        "let t $~= Row { y $= skewed(t.x) }\n"
        "let o $= { from ordered(stream(t)) }\n",
    )
    job = p.run_lane(lane)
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
    p.replace("speed.overlay.t", rows(0, n))
    p.replace("speed.overlay.flat", rows(0, n))
    lane = write_lane(
        tmp_path,
        "overlay",
        f'from python("{HERE}") import (add)\n'
        "type Row {\n  id: str\n  x: int\n}\n"
        "let t $~= Row { y $= add(t.x, t.x) }\n"
        "let flat $~= Row { y $= add(flat.x, flat.x) }\n",
    )
    trun = "import ./overlay.tlane\nrun both(t.y, flat.y)\n"
    rpath = tmp_path / "overlay.trun"
    rpath.write_text(trun)
    assert p.run_lane(str(rpath), target="both").wait(60).status == "succeeded"
    for r in range(8):
        p.upsert("speed.overlay.t", [{"id": f"k{i}", "x": -i} for i in range(r, n, 997)])
        assert p.run_lane(lane, target="t.y").wait(60).status == "succeeded"
    one = timed(lambda: p.sql("SELECT y FROM speed.overlay.flat").to_arrow(), repeat=5)
    eight = timed(lambda: p.sql("SELECT y FROM speed.overlay.t").to_arrow(), repeat=5)
    assert record("cell-run overlay read (8 runs)", one, eight, unit="s", rows=n) >= 75
