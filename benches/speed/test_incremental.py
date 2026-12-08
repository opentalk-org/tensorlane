"""MVP 3 speed: what an incremental rerun costs (docs/tests.md "Speed: what a user waits for").
"Flat": the big figure ≤ 1.2× the 10k figure, plus 1 RTT where the test states it. The 1M-row
reruns run in a fresh process (`python test_incremental.py <store> <n> setup|serve`) over the S3
fake of tests/conftest.py, so the bytes the store sent, its writes and the peak RSS of that process
and its workers belong to the rerun alone; the parent only counts and samples."""

import itertools
import json
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from collections.abc import Iterator
from pathlib import Path

import pytest

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

from _kit import RTT, record, wait_until
from shapes import rss, tree

import fieldgraph as fg

pytestmark = pytest.mark.speed
REPO = Path(__file__).parents[2]
SMALL, REPEAT = 10_000, 3
BIG = int(os.environ.get("FG_INCREMENTAL_ROWS", "1000000"))
CHAIN = int(os.environ.get("FG_INCREMENTAL_CHAIN_ROWS", "200000"))  # expansion runs ~15k parents/s
EDITED, LOST = 100_000, 100_000
BUCKET = 100  # rows of t per `by=` group of the chain's stream
BATCH_MAX = 8192
FRESH = itertools.count(time.time_ns() // 1000)  # values no earlier run computed: never a cache hit
GONE = itertools.count(2)
CALLS = "SELECT op, count(*) AS n, sum(rows_in) AS r FROM fg.calls WHERE job = $1 AND status <> 'cached' "
SELF_PY = str(Path(__file__).resolve())


def write_lane(directory: Path, name: str, tlane: str, trun: str) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    (directory / f"{name}.tlane").write_text(tlane)
    trun_path = directory / f"{name}.trun"
    trun_path.write_text(trun)
    return trun_path


def plus(xs: list[int]) -> list[int]:
    return [x + 1 for x in xs]


def kids(key: str, y: int, g: int) -> Iterator[dict]:
    for j in range(2):
        yield {"id": f"{key}-{j}", "p": key, "g": g, "v": y if j else -y}


def running(rows: Iterator[dict]) -> Iterator[dict]:
    acc: dict = {}
    for r in rows:
        acc[r["g"]] = acc.get(r["g"], 0) + r["v"]
        yield {"id": r["id"], "p": r["p"], "s": acc[r["g"]]}


def first(xs: list[int]) -> list[int]:
    return [x + 1 for x in xs]


def mid(xs: list[int]) -> list[int]:
    return [x * 2 for x in xs]


def mid_same(xs: list[int]) -> list[int]:
    return [x + x for x in xs]  # mid's output from other code


def mid_new(xs: list[int]) -> list[int]:
    return [x * 2 + 1 for x in xs]


def last(xs: list[int]) -> list[int]:
    return [x - 3 for x in xs]


def tagged(x: int, log: str) -> str:
    host = os.environ.get("FG_HOST", "?")
    with open(log, "a") as f:
        f.write(f"{host} {x}\n")
    return host


def rows(n: int, base: int = 0) -> Iterator[dict]:
    return ({"id": f"k{i}", "x": base + i, "g": i // BUCKET} for i in range(n))


def ok(job, timeout: float = 100):
    job = job.wait(timeout)
    assert job.status == "succeeded", f"{job.status}: {job.progress().to_pylist()} {list(job.logs())[-5:]}"
    return job


def calls(p, job: str) -> dict:
    """Worker calls of `job` per op (cache-hit records left out): `{op: [calls, rows_in]}`."""
    return {r["op"]: [r["n"], r["r"]] for r in p.sql(CALLS + "GROUP BY op", [job]).to_pylist()}


def kill(pid: int) -> None:
    for each in reversed(tree(pid)):
        try:
            os.kill(each, signal.SIGKILL)
        except ProcessLookupError:
            pass


class Peak:
    """The peak RSS of `pid` and its descendants, sampled every 10 ms until `stop()`."""

    def __init__(self, pid: int):
        self.pid, self.peak, self.done = pid, rss(tree(pid)), threading.Event()
        self.thread = threading.Thread(target=self.sample, daemon=True)
        self.thread.start()

    def sample(self) -> None:
        while not self.done.wait(0.01):
            self.peak = max(self.peak, rss(tree(self.pid)))

    def stop(self) -> int:
        self.done.set()
        self.thread.join()
        return max(self.peak, rss(tree(self.pid)))


def local(tmp_path: Path, monkeypatch, name: str = "speed"):
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_NO_REGISTRY", "1")
    return fg.project(name, store=str(tmp_path / name))


def cluster(tmp_path: Path, monkeypatch, nodes=("node-a", "node-b")):
    """tests/conftest.py's Cluster; the release `fg` when the suite runs the release build."""
    sys.path.insert(0, str(REPO / "tests"))
    import conftest

    release = REPO / "target-speed/release/fg"
    if os.environ.get("FG_SPEED_BUILD") == "release" and release.exists() and "FG_BIN" not in os.environ:
        monkeypatch.setattr(conftest, "FG", str(release))
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    return conftest.Cluster(tmp_path / "cluster", nodes=nodes)


# ── edit and rerun over 10k and 1M rows, in a serving process ─────────────────────────────────

EDITS = {
    "update": lambda p, tbl: p.upsert(tbl, [{"id": "k1", "x": -next(FRESH), "g": 0}]),
    "delete": lambda p, tbl: p.delete(tbl, ids=[f"k{next(GONE)}"]),
    "append": lambda p, tbl: p.append(tbl, [{"id": f"n{next(FRESH)}", "x": -next(FRESH), "g": -1}]),
    "none": lambda p, tbl: None,
}

SERVE_TLANE = f"""
from python("{SELF_PY}") import (plus)

type Row {{
  id: str
  x: int
  g: int
}}

let t $~= Row {{
  y $= plus(t.x)
}}
"""

SERVE_TRUN = f"""
import ./pipe.tlane

tune plus(batch = Batch(max_items = {BATCH_MAX}))

run main(t.y)
"""


def serve(store: str, n: int, phase: str) -> None:
    """`setup` stores `t` (n rows) and computes `t.y`; `serve` reopens the stored recipe, reruns it
    untimed, says `ready`, then per stdin line applies that edit and reruns (printing seconds), or
    answers `calls` with the last job's calls."""
    p = fg.project("inc", store=store)
    trun = write_lane(Path(os.environ["HOME"]) / "lane", "pipe", SERVE_TLANE, SERVE_TRUN)
    tbl = "inc.pipe.t"
    if phase == "setup":
        p.replace(tbl, rows(n))
        ok(p.run_lane(str(trun), target="main"))
        return
    job = ok(p.run_lane(str(trun), target="main"))
    print("ready", flush=True)
    for line in sys.stdin:
        if line.strip() == "calls":
            print(json.dumps(calls(p, job.id)), flush=True)
            continue
        start = time.perf_counter()
        EDITS[line.strip()](p, tbl)
        job = ok(p.run_lane(str(trun), target="main"))
        print(json.dumps(time.perf_counter() - start), flush=True)


@pytest.fixture(scope="module")
def s3(tmp_path_factory):
    """The counting S3 fake; `env` is the serving processes' environment."""
    sys.path.insert(0, str(REPO / "tests"))
    from conftest import S3

    server, home = S3(), tmp_path_factory.mktemp("incremental")
    keys = {"AWS_ENDPOINT": server.url, "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1"}
    keys |= {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test", "FG_NO_REGISTRY": "1"}
    server.env = {**os.environ, **keys, "HOME": str(home), "XDG_CACHE_HOME": str(home / "cache")}
    yield server
    server.server.shutdown()


def send(proc: subprocess.Popen, line: str):
    proc.stdin.write(line + "\n")
    proc.stdin.flush()
    out = proc.stdout.readline()
    assert out, f"the serving process exited on {line!r}"
    return json.loads(out)


def flat_run(s3, edit: str, n: int) -> dict:
    """`edit` + rerun over a fresh store of `n` rows, REPEAT times in one serving process: the
    best seconds, the most bytes the store sent, store writes and peak RSS, and each run's calls."""
    store = s3.bucket(uuid.uuid4().hex[:12]) + "/inc"
    cmd = [sys.executable, __file__, store, str(n)]
    subprocess.run([*cmd, "setup"], env=s3.env, check=True, timeout=100)
    pipes = {"stdin": subprocess.PIPE, "stdout": subprocess.PIPE, "text": True, "env": s3.env}
    proc = subprocess.Popen([*cmd, "serve"], **pipes)
    runs = []
    try:
        assert proc.stdout.readline() == "ready\n", f"the serving process over {n} rows exited"
        for _ in range(REPEAT):
            sent, writes = s3.sent, sum(s3.requests.get(m, 0) for m in ("PUT", "POST", "DELETE"))
            peak = Peak(proc.pid)
            secs = send(proc, edit)
            run = {"secs": secs, "rss": peak.stop(), "read": s3.sent - sent}
            run["writes"] = sum(s3.requests.get(m, 0) for m in ("PUT", "POST", "DELETE")) - writes
            runs.append(run | {"calls": send(proc, "calls")})
        proc.stdin.close()
        proc.wait(30)
    finally:
        kill(proc.pid)
    out = {"secs": min(r["secs"] for r in runs), "calls": [r["calls"] for r in runs]}
    for k in ("rss", "read", "writes"):
        out[k] = max(r[k] for r in runs)
    return out


def flat(s3, edit: str, want: dict, slack: float = 0.0) -> dict:
    """Runs `edit` at 10k and BIG rows; holds calls to `want`, wall time, bytes read and peak RSS
    to flat (wall time + `slack` seconds); returns the BIG figures."""
    small, big = flat_run(s3, edit, SMALL), flat_run(s3, edit, BIG)
    for size, got in ((SMALL, small), (BIG, big)):
        assert got["calls"] == [want] * REPEAT, f"{edit} over {size} rows: calls {got['calls']}, want {want}"
    sizes = {"small": SMALL, "big": BIG, "slack_s": slack}
    record(f"incremental {edit}: wall 10k / {BIG}", small["secs"], big["secs"], unit="s", **sizes)
    record(f"incremental {edit}: bytes read 10k / {BIG}", small["read"], big["read"], unit="B", **sizes)
    record(f"incremental {edit}: peak RSS 10k / {BIG}", small["rss"], big["rss"], unit="B", **sizes)
    assert big["secs"] <= 1.2 * small["secs"] + slack, f"{edit}: {big['secs']:.3f} s vs {small['secs']:.3f} s"
    assert big["read"] <= 1.2 * small["read"], f"{edit}: read {big['read']} B vs {small['read']} B"
    assert big["rss"] <= 1.2 * small["rss"], f"{edit}: peak RSS {big['rss']} B vs {small['rss']} B"
    return big


def test_one_changed_row_over_1m_is_flat(s3):
    flat(s3, "update", {"plus": [1, 1]})


def test_one_deleted_row_over_1m_is_flat(s3):
    flat(s3, "delete", {})


def test_one_appended_row_over_1m_is_flat(s3):
    flat(s3, "append", {"plus": [1, 1]})


def test_unchanged_rerun_over_1m_is_flat(s3):
    big = flat(s3, "none", {}, slack=RTT)
    assert big["writes"] == 0, f"an unchanged rerun wrote to the store {big['writes']} times"


# ── in this process ───────────────────────────────────────────────────────────────────────────


CHAIN_TLANE = f"""
from python("{SELF_PY}") import (plus, kids, running)

type Row {{
  id: str
  x: int
  g: int
}}

let t $~= Row {{
  y $= plus(t.x)
}}

let e $= {{
  from[key = "id"] kids(t.id, t.y, t.g)
}}

let st $= {{
  from[key = "id"] running(stream(e, by = "g"))
}}

let w $= sql`SELECT _id, p, s * 2 AS z FROM ${{st}}`
let j $= sql`SELECT w._id, w.z, t.x FROM ${{w}} w JOIN ${{t}} t ON t._id = w.p`
"""

CHAIN_TRUN = f"""
import ./chain.tlane

tune plus(batch = Batch(max_items = {BATCH_MAX}))

run main(t.y, e, st, w, j)
"""


def chain(p, n: int, lane_dir: Path) -> tuple[str, Path]:
    """row op → 1→N expansion → `by=` stream → row view → join with `t`, run once."""
    trun = write_lane(lane_dir, "chain", CHAIN_TLANE, CHAIN_TRUN)
    tbl = f"{p.name}.chain.t"
    p.replace(tbl, rows(n))
    ok(p.run_lane(str(trun), target="main"))
    return tbl, trun


def test_one_changed_row_through_a_chain_is_flat(tmp_path, monkeypatch):
    """Only the changed row's descendants are called: its own row, its parent call, and one
    stream call over its `by=` group (≤ 2 × BUCKET children); SQL stages have no op."""
    secs = {}
    for n in (SMALL, CHAIN):
        p = local(tmp_path, monkeypatch, f"chain{n}")
        tbl, trun = chain(p, n, tmp_path / f"lane-chain{n}")
        best = float("inf")
        for i in range(REPEAT):
            idx = n // 2 + i
            start = time.perf_counter()
            p.upsert(tbl, [{"id": f"k{idx}", "x": -next(FRESH), "g": idx // BUCKET}])
            job = ok(p.run_lane(str(trun), target="main"))
            best = min(best, time.perf_counter() - start)
            got = {op: c for op, c in calls(p, job.id).items() if op is not None}
            assert set(got) == {"plus", "kids", "running"}, f"{n} rows: calls {got}"
            assert got["plus"] == got["kids"] == [1, 1], f"{n} rows: calls {got}"
            assert got["running"][0] == 1 and got["running"][1] <= 2 * BUCKET, f"{n} rows: calls {got}"
        secs[n] = best
    record(f"chain one changed row: wall 10k / {CHAIN}", secs[SMALL], secs[CHAIN], unit="s", scale=CHAIN)
    assert secs[CHAIN] <= 1.2 * secs[SMALL], f"{secs[CHAIN]:.3f} s at {CHAIN} rows vs {secs[SMALL]:.3f} s"


def test_an_edited_op_reruns_only_itself_and_what_it_changed(tmp_path, monkeypatch):
    p = local(tmp_path, monkeypatch)
    tbl = f"{p.name}.edited.t"
    p.replace(tbl, rows(EDITED))
    trun_src = f"""
import ./edited.tlane

tune [first, mid, last](batch = Batch(max_items = {BATCH_MAX}))

run main(t)
"""

    def edit(fn_name: str) -> dict:
        tlane_src = f"""
from python("{SELF_PY}") import (
  first,
  {fn_name} as mid,
  last,
)

type Row {{
  id: str
  x: int
  g: int
}}

let t $~= Row {{
  a $= first(t.x)
  b $= mid(t.a)
  c $= last(t.b)
}}
"""
        trun = write_lane(tmp_path / "lane-edited", "edited", tlane_src, trun_src)
        return calls(p, ok(p.run_lane(str(trun), target="main")).id)

    edit("mid")
    same = edit("mid_same")
    assert set(same) == {"mid"} and same["mid"][1] == EDITED, f"output unchanged: only mid reruns: {same}"
    new = edit("mid_new")
    assert set(new) == {"mid", "last"}, f"output changed: mid and its reader rerun, not first: {new}"
    assert new["mid"][1] == new["last"][1] == EDITED, f"every row of mid and last reruns: {new}"
    rerun = same["mid"][1] + new["mid"][1] + new["last"][1]
    record("edited op: rows rerun, wanted / measured", 3 * EDITED, rerun, unit="rows", rows=EDITED)


def test_a_lost_node_redoes_only_its_unfinished_calls(tmp_path, monkeypatch):
    """Each call logs its host; the lost node's in-flight calls are those it started whose value
    it never committed (the committed value names the host that computed it)."""
    c = cluster(tmp_path, monkeypatch)
    try:
        p, logs = c.project(), (tmp_path / "clean.log", tmp_path / "lossy.log")
        tlane_src = f"""
from python("{SELF_PY}") import (tagged)

type Row {{
  id: str
  x: int
  g: int
}}

let clean $~= Row {{
  y $= tagged(clean.x, "{logs[0]}")
}}

let lossy $~= Row {{
  y $= tagged(lossy.x, "{logs[1]}")
}}
"""
        trun_src = """
import ./lost.tlane

run clean_run(clean.y)
run lossy_run(lossy.y)
"""
        trun = write_lane(tmp_path / "lane-lost", "lost", tlane_src, trun_src)
        clean_tbl, lossy_tbl = f"{p.name}.lost.clean", f"{p.name}.lost.lossy"
        p.replace(clean_tbl, rows(LOST))
        p.replace(lossy_tbl, rows(LOST, LOST))
        start = time.perf_counter()
        ok(p.run_lane(str(trun), target="clean_run"))
        took, start = time.perf_counter() - start, time.perf_counter()
        job = p.run_lane(str(trun), target="lossy_run")
        wait_until(lambda: logs[1].exists() and logs[1].stat().st_size > 4 * LOST, deadline=60)  # ~30%
        kill(c.procs["node-b"].pid)
        c.procs["node-b"].wait(10)
        ok(job)
        lost_took = time.perf_counter() - start
        hosts = Counter(line.split()[0] for line in logs[1].read_text().splitlines())
        assert set(hosts) <= {"node-a", "node-b"} and hosts["node-b"], f"calls by host: {hosts}"
        q = f"SELECT count(*) AS n FROM {lossy_tbl} WHERE y = 'node-b'"
        in_flight = hosts["node-b"] - p.sql(q).to_pylist()[0]["n"]
        total = sum(hosts.values())
        assert total <= LOST + in_flight, f"{total} calls for {LOST} rows, {in_flight} lost in flight"
        record("lost node: wall without / with the loss", took, lost_took, unit="s", rows=LOST, bound=1.5)
        assert lost_took <= 1.5 * took, f"{lost_took:.1f} s with the loss vs {took:.1f} s without"
    finally:
        c.close()


if __name__ == "__main__":
    serve(sys.argv[1], int(sys.argv[2]), sys.argv[3])
