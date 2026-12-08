"""MVP 4 soak (docs/tests.md, "Speed: what a user waits for"): what a long-lived or idle deployment
holds and costs over time, read from /proc of every fieldgraph process (the pytest client, `fg server`,
each `fg node` and its workers). The 10-minute follow job and the 2000 jobs also carry `soak` and run
only with FG_SOAK=1: they take minutes each, past release.sh's 115 s slot (module docstring of
`_kit.py` for the suite's command; the long ones: `FG_SOAK=1 timeout 1500 uv run --project python
--no-sync pytest -p no:cacheprovider benches/speed/test_soak.py -k "ten_minutes or recycled"`).
pytest-timeout is not installed, so each long test holds its own deadline."""

import os
import shutil
import socket
import statistics
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

if str(Path(__file__).resolve().parent) not in sys.path:
    sys.path.insert(0, str(Path(__file__).resolve().parent))

import pytest
from _kit import record, wait_until

import fieldgraph as fg

pytestmark = pytest.mark.speed
soak = pytest.mark.skipif(not os.environ.get("FG_SOAK"), reason="soak: minutes long, run with FG_SOAK=1")
TESTS = Path(__file__).parents[2] / "tests"
HERE = str(Path(__file__).resolve())
TICK, PAGE = os.sysconf("SC_CLK_TCK"), os.sysconf("SC_PAGE_SIZE")
SECONDS = float(os.environ.get("FG_SOAK_SECONDS", "600"))  # the follow soak; minute windows need ≥ 180
RATE, EVERY, IDLE = 10, 5.0, 60.0  # appends/s, seconds between samples, idle window
JOBS = int(os.environ.get("FG_SOAK_JOBS", "2000"))
RUNS, ROWS = 100, 10_000


def double(x: int) -> int:
    return 2 * x


def write_lane(tmp: Path, name: str, tlane: str, trun: str | None = None) -> str:
    tpath = tmp / f"{name}.tlane"
    tpath.write_text(tlane)
    if trun is None:
        return str(tpath)
    rpath = tmp / f"{name}.trun"
    rpath.write_text(trun)
    return str(rpath)


def _children(root: int) -> set[int]:
    parent = {}
    for d in Path("/proc").iterdir():
        try:
            st = (d / "stat").read_text()
            fields = st[st.rindex(")") + 2 :].split()
            if d.name.isdigit() and fields[0] != "Z":
                parent[int(d.name)] = int(fields[1])
        except (OSError, ValueError):
            continue
    out, frontier = set(), {root}
    while frontier:
        frontier = {pid for pid, pp in parent.items() if pp in frontier} - out
        out |= frontier
    return out


def _descriptors() -> list[str]:
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            t = os.readlink(f"/proc/self/fd/{fd}")
            if not t.startswith("/proc"):
                out.append("socket:" if t.startswith("socket:") else t)
        except OSError:
            continue
    return sorted(out)


def _leaks(before: dict, after: dict) -> dict:
    out = {}
    for k, had in before.items():
        extra = list(after[k])
        for item in had:
            if item in extra:
                extra.remove(item)
        if extra:
            out[k] = extra[:10]
    return out


class _Hyg:
    children = staticmethod(_children)
    descriptors = staticmethod(_descriptors)
    leaks = staticmethod(_leaks)


def hygiene():
    """`tests/` helpers: `Cluster`, `S3`, and local process tree and descriptor lists."""
    if str(TESTS) not in sys.path:
        sys.path.insert(0, str(TESTS))
    import conftest

    return conftest, _Hyg


def home(tmp: Path, mp) -> None:
    """A HOME, XDG cache and test-mode commit interval of this test's own (as `tests/conftest.p`)."""
    env = {"HOME": tmp / "home", "XDG_CACHE_HOME": tmp / "cache", "FG_NO_REGISTRY": "1"}
    [mp.setenv(k, str(v)) for k, v in env.items()]
    env["HOME"].mkdir(parents=True, exist_ok=True)
    mp.setenv("FG_COMMIT_INTERVAL_MS", "200")


def cluster(tmp_path, monkeypatch, store=None, env=None, flags=()):
    home(tmp_path, monkeypatch)
    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    base = hygiene()[0].Cluster

    class Flagged(base):  # `fg server FLAGS` from the start: a restart would wait out the store lease
        def server(self, *more: str) -> None:
            base.server(self, *flags, *more)

    return Flagged(tmp_path / "cluster", nodes=(), store=store, env=env)


def join(c, via: str | None = None) -> list[int]:
    """Starts node-a and node-b (dialing `via`, a relay, when given); their pids."""
    c.nodes = via or c.nodes
    nodes = [c.start(n).pid for n in ("node-a", "node-b")]
    wait_until(lambda: c.sql_nodes() >= 2, deadline=30)
    return nodes


def stat(pid: int) -> dict | None:
    """RSS bytes, open fds, threads and own CPU seconds of `pid`; None once it has gone."""
    try:
        rss = int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * PAGE
        fds = len(os.listdir(f"/proc/{pid}/fd"))
        text = Path(f"/proc/{pid}/stat").read_text()
        f = text[text.rindex(")") + 2 :].split()
        return {"rss": rss, "fds": fds, "threads": int(f[17]), "cpu": (int(f[11]) + int(f[12])) / TICK}
    except (OSError, ValueError):
        return None


def du(root: Path) -> int:
    total = 0
    for f in root.rglob("*"):
        try:
            total += f.lstat().st_size if f.is_file() else 0
        except OSError:
            continue
    return total


def mean(xs: list[float]) -> float:
    return sum(xs) / len(xs) if xs else 0.0


# ── a follow job ten minutes long ───────────────────────────────────────────────


def sample(c, kids, temp: list[Path]) -> dict[str, float]:
    """RSS, fds and threads summed per role (pids of workers come and go: they are summed), and
    the bytes under the temp dirs."""
    roles = {"client": {os.getpid()}, "server": {c.procs["server"].pid}}
    for n in ("node-a", "node-b"):
        roles[n] = {c.procs[n].pid}
    roles["workers"] = set().union(*(kids(c.procs[n].pid) for n in ("node-a", "node-b")))
    out = {}
    for role, pids in roles.items():
        stats = [s for s in map(stat, pids) if s]
        for k in ("rss", "fds", "threads"):
            out[f"{role} {k}"] = float(sum(s[k] for s in stats))
    out["temp bytes"] = float(sum(du(d) for d in temp))
    return out


def flatness(samples: list[tuple[float, dict]], total: float) -> dict[str, dict]:
    """Per series: the second-minute and last-minute means, and the least-squares slope per minute."""
    second = [s for t, s in samples if 60 <= t < 120]
    last = [s for t, s in samples if t >= total - 60]
    xs = [t / 60 for t, _ in samples]
    out = {}
    for k in samples[0][1]:
        ys = [s[k] for _, s in samples]
        slope = statistics.linear_regression(xs, ys).slope if len(set(ys)) > 1 else 0.0
        out[k] = {"second": mean([s[k] for s in second]), "last": mean([s[k] for s in last]), "slope": slope}
    return out


@soak
@pytest.mark.soak
def test_a_follow_job_stays_flat_for_ten_minutes(tmp_path, monkeypatch):
    assert SECONDS >= 180, "the second minute and the last minute must not overlap"
    kids = hygiene()[1].children
    tmp = Path(tempfile.mkdtemp(prefix="fgs"))  # short: worker sockets land in it, under SUN_LEN
    monkeypatch.setenv("TMPDIR", str(tmp))
    c, job, samples = cluster(tmp_path, monkeypatch, env={"TMPDIR": str(tmp)}), None, []
    try:
        join(c)
        temp = [tmp, *(c.homes[n] / ".cache/fieldgraph/node/tmp" for n in ("node-a", "node-b"))]
        p = c.project()
        tbl = f"{p.name}.soak.t"
        p.replace(tbl, [{"id": "r0", "x": 0}])
        lane = write_lane(
            tmp_path,
            "soak",
            f'from python("{HERE}") import (double)\n'
            "type Row {\n  id: str\n  x: int\n}\n"
            "let t $~= Row { y $= double(t.x) }\n",
        )
        job = p.run_lane(lane, target="t.y", follow=True)
        start, n, due = time.monotonic(), 1, 0.0
        while (now := time.monotonic() - start) < SECONDS:
            if now >= due:
                samples.append((now, sample(c, kids, temp)))
                due += EVERY
            p.append(tbl, [{"id": f"r{n}", "x": n}])
            n += 1
            time.sleep(max(0.0, start + n / RATE - time.monotonic()))  # the feed's pace
        done = f"SELECT count(*) AS n FROM {tbl} WHERE y IS NOT NULL AND _id = 'r{n - 1}'"
        wait_until(lambda: p.sql(done).to_pylist()[0]["n"], deadline=60)
        assert job.status == "running", job.status
    finally:
        _ = job and job.cancel()
        c.close()
        shutil.rmtree(tmp, ignore_errors=True)
    series = flatness(samples, SECONDS)
    grew = {k: v for k, v in series.items() if v["last"] > 1.1 * v["second"]}
    ratios = [v["last"] / v["second"] if v["second"] else 1e9 * (v["last"] > 0) for v in series.values()]
    unit = "bound / worst last ÷ second-minute mean"
    record("soak follow flat", 1.1, max(ratios), unit=unit, appends=n, **series)
    assert not grew, f"grew over {SECONDS:.0f} s of {RATE} appends/s: {grew}"


# ── an idle cluster ─────────────────────────────────────────────────────────────


class Counter:
    """Forwards 127.0.0.1:`port` to `target` (`host:port`), counting the reads in each direction:
    an idle message is one small write, so one read."""

    def __init__(self, target: str):
        self.reads, (host, port) = 0, target.rsplit(":", 1)
        self.server = socket.create_server(("127.0.0.1", 0))
        self.addr = f"127.0.0.1:{self.server.getsockname()[1]}"

        def pipe(a, b):
            try:
                while data := a.recv(1 << 16):
                    self.reads += 1
                    b.sendall(data)
            except OSError:
                pass
            b.close()

        def accept():
            while True:
                conn, _ = self.server.accept()
                up = socket.create_connection((host, int(port)))
                threading.Thread(target=pipe, args=(conn, up), daemon=True).start()
                threading.Thread(target=pipe, args=(up, conn), daemon=True).start()

        threading.Thread(target=accept, daemon=True).start()


def quiet(log: list, secs: float):
    """A condition: no request reached the store for `secs`."""
    seen = [len(log), time.monotonic()]

    def check() -> bool:
        if len(log) != seen[0]:
            seen[:] = [len(log), time.monotonic()]
        return time.monotonic() - seen[1] >= secs

    return check


def test_an_idle_cluster_is_quiet(tmp_path, monkeypatch):
    """Production intervals (10 s commits, so 5 s beats: `fg/src/main.rs`); snapshots every 1 s so
    the warm job's catalog lands before the window, and an idle catalog that changes shows at once."""
    conftest, hyg = hygiene()
    s3 = conftest.S3()
    aws = {"AWS_ENDPOINT": s3.url, "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1"}
    aws |= {"AWS_ACCESS_KEY_ID": "test", "AWS_SECRET_ACCESS_KEY": "test"}
    [monkeypatch.setenv(k, v) for k, v in aws.items()]
    store = s3.bucket(f"idle{uuid.uuid4().hex[:8]}") + "/p"
    env = {"FG_COMMIT_INTERVAL_MS": "10000"}
    c = cluster(tmp_path, monkeypatch, store, env, flags=("--snapshot-interval", "1s"))
    try:
        relay = Counter(c.nodes)
        nodes = join(c, relay.addr)
        p = c.project()
        p.replace(f"{p.name}.idle.t", [{"id": f"k{i}", "x": i} for i in range(100)])
        lane = write_lane(
            tmp_path,
            "idle",
            f'from python("{HERE}") import (double)\n'
            "type Row {\n  id: str\n  x: int\n}\n"
            "let t $~= Row { y $= double(t.x) }\n",
        )
        assert p.run_lane(lane, target="t.y").wait(120).status == "succeeded"
        roots = [c.procs["server"].pid, *nodes]
        workers = set().union(*map(hyg.children, nodes))
        assert workers, "the job left warm workers on the nodes"
        wait_until(quiet(s3.log, 3.0), deadline=60)
        first: dict[int, float] = {}
        last: dict[int, float] = {}
        requests, reads, start = len(s3.log), relay.reads, time.monotonic()
        while time.monotonic() - start < IDLE:
            for pid in {*roots, *set().union(*map(hyg.children, roots))}:
                if s := stat(pid):
                    first.setdefault(pid, s["cpu"])
                    last[pid] = s["cpu"]
            time.sleep(1.0)  # the sampling interval of a fixed window
        secs = time.monotonic() - start
        made, messages = s3.log[requests:], relay.reads - reads
    finally:
        c.close()
        s3.server.shutdown()
    lock = [r for r in made if r[1].endswith("_coordinator.lock") and r[0] == "P"]
    made = [r for r in made if r not in lock]  # the store lock's renewal (core-model §5.6) is the one write
    assert len(lock) <= secs / 10 + 1, f"{len(lock)} lock renewals in {secs:.0f} s (one per 10 s)"
    cpu = sum(last[pid] - first[pid] for pid in last)
    per_node = messages / len(nodes) / secs
    unit = "CPU s: bound / measured"
    record("idle cluster cpu", 0.02 * secs, max(cpu, 1e-3), unit=unit, workers=len(workers))
    record("idle cluster messages", 1.0, max(per_node, 1e-3), unit="per node per s: bound / measured")
    record("idle cluster store requests", 0, len(made), requests=[r[:2] for r in made[:20]])
    assert cpu <= 0.02 * secs, f"idle CPU {cpu:.2f} s over {secs:.0f} s (> 2% of one core)"
    assert not made, f"{len(made)} store requests while idle: {[r[:2] for r in made[:20]]}"
    assert per_node <= 1.0, f"{per_node:.2f} coordinator messages per node per second"


# ── workers recycled many times ─────────────────────────────────────────────────


def hold(hyg, tmp: Path, cache: Path) -> dict:
    """What a leak shows in: this process's children, descriptors, memfds and temp dirs."""
    fds = hyg.descriptors()
    calls = sorted(str(d.relative_to(cache)) for d in cache.glob("fieldgraph/**/tmp/*"))
    return {
        "processes": sorted(hyg.children(os.getpid())),
        "descriptors": fds,
        "memfds": [d for d in fds if d.startswith("/memfd:")] + sorted(os.listdir("/dev/shm")),
        "temp dirs": sorted(os.listdir(tmp)) + calls,
    }


@soak
@pytest.mark.soak
def test_workers_recycled_many_times_leak_nothing(tmp_path, monkeypatch):
    """Each job lists its op in a worker definition of its own, so it starts a new process; the
    process cap stops the oldest idle ones, and the rest exit after the node's 60 s idle time."""
    hyg = hygiene()[1]
    tmp = Path(tempfile.mkdtemp(prefix="fgs"))
    home(tmp_path, monkeypatch)
    monkeypatch.setenv("TMPDIR", str(tmp))
    monkeypatch.setattr(tempfile, "tempdir", str(tmp))
    p, cache = fg.project("soak", store=str(tmp_path / "store")), tmp_path / "cache"
    others = set(hyg.children(os.getpid()))  # a moto server of another test

    def job(i: int) -> None:
        ns = f"soak{i}"
        p.replace(f"soak.{ns}.t{i}", [{"id": "a", "x": i}])
        tlane = (
            f'from python("{HERE}") import (double as d{i})\n'
            "type Row {\n  id: str\n  x: int\n}\n"
            f"let t{i} $~= Row {{ y $= d{i}(t{i}.x) }}\n"
        )
        trun = f"import ./{ns}.tlane\nworker w{i}(ops = [d{i}], ram = 256MB)\nrun main(t{i}.y)\n"
        path = write_lane(tmp_path, ns, tlane, trun)
        assert p.run_lane(path, target="main").wait(60).status == "succeeded", i

    def back(to: dict, found: dict):
        def check() -> bool:
            found.clear()
            found.update(hyg.leaks(to, hold(hyg, tmp, cache)))
            return not found

        return check

    try:
        job(0)  # the process's singletons start on first use: the baseline holds them
        wait_until(lambda: hyg.children(os.getpid()) <= others, deadline=120)
        before, started, found, start = hold(hyg, tmp, cache), set(), {}, time.monotonic()
        for i in range(1, JOBS + 1):
            job(i)
            started |= hyg.children(os.getpid()) - others
            assert time.monotonic() - start < 3600, f"{i} jobs in an hour"
        secs = time.monotonic() - start
        try:
            wait_until(back(before, found), deadline=120)
        except AssertionError:
            pass  # `found` says what stayed
    finally:
        p._conn.close()
        shutil.rmtree(tmp, ignore_errors=True)
    left = sum(map(len, found.values()))
    record("recycled workers leak", 0, left, jobs=JOBS, secs=secs, workers=len(started))
    assert len(started) >= JOBS, f"{len(started)} worker processes for {JOBS} jobs"
    assert not found, f"after {JOBS} jobs: {found}"


# ── 100 incremental runs ────────────────────────────────────────────────────────


def rows(k: int) -> list[dict]:
    return [{"id": f"r{k}_{j}", "x": j} for j in range(ROWS)]


def catalog_bytes(store: Path) -> int:
    """The SQLite catalog's main file bytes (avoids opening WAL/shm with a second libsqlite3)."""
    return (store / "_catalog/catalog.sqlite").stat().st_size


def objects(store: Path) -> int:
    return sum(1 for f in store.rglob("*") if f.is_file() and "_catalog" not in f.relative_to(store).parts)


@pytest.fixture(scope="module")
def runs(tmp_path_factory) -> list[dict]:
    """A computed 10k-row table, then 100 runs that each append 10k rows and compute them."""
    tmp = tmp_path_factory.mktemp("runs")
    store, out = tmp / "store", []
    with pytest.MonkeyPatch.context() as mp:
        home(tmp, mp)
        p = fg.project("runs", store=str(store))
        try:
            p.replace("runs.inc.t", rows(0))
            lane = write_lane(
                tmp,
                "inc",
                f'from python("{HERE}") import (double)\n'
                "type Row {\n  id: str\n  x: int\n}\n"
                "let t $~= Row { y $= double(t.x) }\n",
            )
            assert p.run_lane(lane, target="t.y").wait(300).status == "succeeded"
            for k in range(1, RUNS + 1):
                batch = rows(k)
                start = time.perf_counter()
                p.append("runs.inc.t", batch)
                assert p.run_lane(lane, target="t.y").wait(300).status == "succeeded", k
                secs = time.perf_counter() - start
                out.append({"secs": secs, "rows": (k + 1) * ROWS, "catalog": catalog_bytes(store)})
                out[-1]["objects"] = objects(store)
        finally:
            p._conn.close()
    return out


def test_throughput_does_not_decay_over_100_runs(runs):
    rate = lambda rs: ROWS * len(rs) / sum(r["secs"] for r in rs)
    first, last = rate(runs[:10]), rate(runs[-10:])
    pct = record("rows/s, last 10 of 100 runs", last, first, unit="rows/s, last / first 10")
    assert pct >= 90, f"last 10 runs {last:.0f} rows/s < 90% of the first 10 ({first:.0f})"


def test_catalog_and_store_grow_linearly(runs):
    at10, at100 = runs[9], runs[-1]
    for k in ("catalog", "objects"):
        early, late = at10[k] / at10["rows"], at100[k] / at100["rows"]
        record(f"{k} per row, 100 vs 10 runs", 1.2 * early, late, unit="per row: 1.2× at 10 / at 100")
        assert late <= 1.2 * early, f"{k} per committed row {late:.4g} > 1.2 × {early:.4g} after 10 runs"
