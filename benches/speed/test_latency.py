"""What a user waits for (docs/tests.md "Speed: what a user waits for"), each figure against its floor
measured in the same run, or against the bound the doc gives (1 s, 100 ms, RTTs × link, interval +
RTT), recorded as the floor. Run one test per command (`-k`): `release.sh` allows 115 s in all."""

import contextlib
import json
import os
import signal
import socket
import sqlite3
import subprocess
import sys
import time
import uuid
from pathlib import Path

import pytest
from _kit import RTT, client, record, s3, s3_env, timed, wait_until  # noqa: F401
from test_rtt import targets
from waits import (
    BUILD,
    CLIENT,
    COLD,
    FLOOR,
    OPEN,
    count,
    first_row,
    fresh,
    heavy,
    leased,
    owned,
    rows,
    slow_module,
    stat,
    wheel,
    when,
)

import fieldgraph as fg

pytestmark = pytest.mark.speed
HERE, REPO = Path(__file__).parent, Path(__file__).parents[2]
# The doc's store is 10k tables and 100k versions: over 15 min through the public API on a loaded box
# (10k edits took over 100 s). The default is 500 tables × 2 versions, 50× the 10-table store.
# FG_SPEED_BIG_STORE="10000,100000" runs the full size.
TABLES, VERSIONS = map(int, os.environ.get("FG_SPEED_BIG_STORE", "500,1000").split(","))


@pytest.fixture
def home(tmp_path, monkeypatch) -> Path:
    """User defaults (no commit-interval override), a private HOME and cache."""
    for k, v in {"HOME": tmp_path, "XDG_CACHE_HOME": tmp_path / "cache", "FG_NO_REGISTRY": 1}.items():
        monkeypatch.setenv(k, str(v))
    monkeypatch.delenv("FG_COMMIT_INTERVAL_MS", raising=False)
    return tmp_path


@contextlib.contextmanager
def checked(check: str):
    """Records a failed measurement as 0 % before raising."""
    try:
        yield
    except Exception as e:
        record(check, 0, 1, error=repr(e)[:300])
        raise


def cluster(tmp_path, monkeypatch, nodes=()):
    sys.path.insert(0, str(REPO / "tests"))
    from conftest import Cluster

    monkeypatch.setenv("FG_CA", str(tmp_path / "cluster/server/.fieldgraph/server/ca.pem"))
    return Cluster(tmp_path / "cluster", nodes=nodes)


def s3_project(s3, monkeypatch, tmp_path, name: str):  # noqa: F811
    """A project on a new bucket behind the proxy, at the user's default commit interval."""
    s3_env(monkeypatch, s3, tmp_path)
    monkeypatch.delenv("FG_COMMIT_INTERVAL_MS")
    client(s3).create_bucket(Bucket=(bucket := uuid.uuid4().hex[:12]))
    return fg.project(name, store=f"s3://{bucket}/p")


@pytest.fixture(scope="session")
def stores(tmp_path_factory) -> dict:
    """Stores of 10 and of TABLES tables (VERSIONS versions), built once through the public API."""
    root, out = tmp_path_factory.mktemp("stores"), {}
    env = {**os.environ, "HOME": str(root), "XDG_CACHE_HOME": str(root / "cache"), "FG_NO_REGISTRY": "1"}
    for n, v in ((10, 10 * VERSIONS // TABLES), (TABLES, VERSIONS)):
        cmd = [sys.executable, "-c", BUILD, str(out.setdefault(n, root / f"s{n}")), str(n), str(v)]
        subprocess.run(cmd, check=True, timeout=100, env=env)
    return out | {"home": root}


def test_import_and_open_a_big_store(stores, home, monkeypatch):
    """Floor: a fresh interpreter's `import pyarrow, lance` + one read of a sqlite catalog of the
    same tables; flat: the big store's open ≤ 1.2 × the 10-table store's (local: 0 RTT)."""
    check, db = "latency import and open a big store", sqlite3.connect(home / "plain.db")
    for k, v in {"HOME": stores["home"], "XDG_CACHE_HOME": stores["home"] / "cache"}.items():
        monkeypatch.setenv(k, str(v))  # the builder's machine: its own caches
    with checked(check):
        db.execute("CREATE TABLE tables (name TEXT, kind TEXT, columns TEXT)")
        db.execute("CREATE TABLE versions (name TEXT, version INT, committed REAL)")
        db.executemany("INSERT INTO tables VALUES (?, 'editable', '[]')", [(f"t{i}",) for i in range(TABLES)])
        versions = [(f"t{i % TABLES}", i) for i in range(VERSIONS)]
        db.executemany("INSERT INTO versions VALUES (?, ?, 0)", versions)
        db.commit()
        floor = fresh(FLOOR, home / "plain.db", TABLES)
        small, big = fresh(OPEN, stores[10], 10), fresh(OPEN, stores[TABLES], TABLES)
    notes = {"tables": TABLES, "versions": VERSIONS, "small": small}
    pct = record(check, floor, big, unit="s, floor / measured", **notes)
    flat = record(f"{check}, flat", 1.2 * small, big, unit="s, 1.2 × 10 tables / big", **notes)
    assert pct >= 75, f"{big:.3f} s > floor {floor:.3f} s / 0.75"
    assert flat >= 100, f"{TABLES} tables {big:.3f} s > 1.2 × {small:.3f} s at 10 tables"


def test_first_row_cold(home, tmp_path):
    """A fresh client process (no worker running): `p.run` to the first row `p.sql` sees, against a
    fresh `python -c` that imports the 1 s module and calls it once."""
    check, name = "latency first row cold", slow_module(tmp_path)
    with checked(check):
        call = f"import sys; sys.path.insert(0, {str(tmp_path)!r}); import {name}; {name}.f(1)"
        floor = timed(lambda: subprocess.run([sys.executable, "-c", call], check=True), repeat=2)
        cmd = [sys.executable, "-c", COLD, str(HERE), str(home / "store"), str(tmp_path), name]
        out = subprocess.run(cmd, check=False, capture_output=True, text=True, timeout=90)
        assert out.returncode == 0, out.stderr[-2000:]
        secs = json.loads(out.stdout.split()[-1])
    pct = record(check, floor, secs, unit="s, floor / measured", floor_is="python -c import + one call")
    assert pct >= 75, f"first row after {secs:.3f} s > {floor:.3f} s / 0.75"


def test_first_row_warm(s3, monkeypatch, tmp_path):  # noqa: F811
    """Floor: the warm plain call + a one-row Lance write, plus the RTTs of `run.first.local` and of
    the `sql.small.local` read that sees the row, × the link RTT (no commit interval: flag D4)."""
    import lance
    import pyarrow as pa

    p, name = s3_project(s3, monkeypatch, tmp_path, "warm"), slow_module(tmp_path)
    waits_py = json.dumps(str(HERE / "waits.py"))
    lane = tmp_path / "warm.tlane"
    lane.write_text(
        f"from python({waits_py}) import (heavy)\n"
        "type Row { id: str\n x: int }\n"
        f"let t $~= Row {{\n    y $= heavy(t.x, {json.dumps(str(tmp_path))}, {json.dumps(name)})\n}}\n"
    )
    p.replace("warm.warm.t", rows(100))
    assert p.run_lane(str(lane)).wait(60).status == "succeeded"  # warms the workers and their import
    heavy(0, str(tmp_path), name)
    one = pa.table({"id": ["k0"], "y": [1]})
    write = timed(lambda: lance.write_dataset(one, str(tmp_path / "plain" / uuid.uuid4().hex)))
    plain, results, base = timed(lambda: heavy(1, str(tmp_path), name)) + write, {}, 100
    rtt = targets("run.first.local")[0] + targets("sql.small.local")[0]
    try:
        for link, delay in (("0 ms", 0.0), ("150 ms", RTT / 2)):
            with checked(check := f"latency first row warm {link}"):
                best = float("inf")
                for _ in range(2):
                    s3.delay, before = 0.0, base
                    p.append("warm.warm.t", rows(100, base))
                    s3.delay, base, start = delay, base + 100, time.perf_counter()
                    job = p.run_lane(str(lane))
                    best = min(best, first_row(p, before, start, "warm.warm.t"))
                    assert job.wait(60).status == "succeeded"
            floor = plain + rtt * 2 * delay
            results[link] = record(check, floor, best, unit="s, floor / measured", rtts=rtt, plain=plain)
    finally:
        s3.delay = 0.0
    assert min(results.values()) >= 75, results


def test_one_row_job_end_to_end(s3, monkeypatch, tmp_path):  # noqa: F811
    """Warm workers, a new one-row table: `p.run_lane` to `wait()` ≤ the RTTs of `run.cold.local` and
    `job.wait.local` × the link RTT + 50 ms."""
    p, n = s3_project(s3, monkeypatch, tmp_path, "one"), iter(range(10**6))
    waits_py = json.dumps(str(HERE / "waits.py"))
    lane = tmp_path / "w.tlane"
    lane.write_text(
        f"from python({waits_py}) import (inc)\n"
        "type Row { id: str\n x: int }\n"
        "let t $~= Row {\n    y $= inc(t.x)\n}\n"
    )
    state, results = {}, {}
    p.replace("one.w.t", rows(1))
    assert p.run_lane(str(lane)).wait(60).status == "succeeded"  # warm workers
    rtt = targets("run.cold.local")[0] + targets("job.wait.local")[0]

    def setup():  # the table is made at 0 ms, outside the timing
        s3.delay = 0.0
        p.replace("one.w.t", rows(1, next(n) + 1000))
        s3.delay = state["delay"]

    def run():
        assert p.run_lane(str(lane)).wait(60).status == "succeeded"

    try:
        for link, delay in (("0 ms", 0.0), ("150 ms", RTT / 2)):
            with checked(check := f"latency one-row job end to end {link}"):
                state["delay"] = delay
                secs = timed(run, 3, setup)
            bound = rtt * 2 * delay + 0.05
            results[link] = record(check, bound, secs, unit="s, RTTs × RTT + 50 ms / measured", rtts=rtt)
    finally:
        s3.delay = 0.0
    assert min(results.values()) >= 100, results


def test_cancel_stops_every_worker_quickly(home, tmp_path, monkeypatch):
    """8 workers spinning on CPU; after `cancel()` returns, within 1 s each is gone or idle (not
    running, no new CPU ticks) and the job is `cancelled`; no version of `o` is newer than the
    return. The commit interval is long, so finished rows wait uncommitted at the cancel."""
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "3600000")
    check, gate, last, pids = "latency cancel stops every worker", tmp_path / "gate", {}, []
    gate.mkdir()
    p = fg.project("cancel", store=str(home / "store"))
    waits_py = json.dumps(str(HERE / "waits.py"))
    lane = tmp_path / "cancel.tlane"
    lane.write_text(
        f"from python({waits_py}) import (spin)\n"
        "type Row { id: str\n x: int }\n"
        "let t $~= Row\n"
        f"let o $= {{\n    from spin(t.x, {json.dumps(str(gate))})\n}}\n"
    )
    trun = tmp_path / "cancel.trun"
    trun.write_text(
        "import ./cancel.tlane\nworker w(ops = [spin], count = 8, cpu = 0.5, ram = 1GB)\nrun main(o)\n"
    )
    p.replace("cancel.cancel.t", rows(20_000))
    job = p.run_lane(str(trun), target="main")

    def idle() -> bool:
        now = {pid: stat(pid) for pid in pids}
        done = all(s is None or (s[0] != "R" and last.get(pid) == s) for pid, s in now.items())
        return last.update(now) or done

    with checked(check):
        wait_until(lambda: sum(1 for _ in gate.iterdir()) >= 8, deadline=60)
        pids += [int(f.name) for f in gate.iterdir()]
        job.cancel()
        returned, start = time.time(), time.perf_counter()
        n = count(p, "SELECT count(*) AS n FROM cancel.cancel.o")
        stopped = when(idle, deadline=30) - start
        status, ended = job.wait(30).status, time.perf_counter() - start
    secs = max(stopped, ended)
    pct = record(check, 1.0, secs, unit="s, 1 s bound / measured", stopped=stopped, ended=ended)
    newest = count(p, "SELECT max(committed) AS n FROM fg.versions WHERE table_name = 'cancel.cancel.o'")
    assert status == "cancelled", status
    assert pct >= 100, f"workers stopped after {stopped:.3f} s, the job ended after {ended:.3f} s"
    assert newest is None or newest.timestamp() <= returned, "a version committed after cancel returned"
    assert count(p, "SELECT count(*) AS n FROM cancel.cancel.o") == n, "rows committed after cancel returned"


@pytest.mark.parametrize("mode", ["embed", "cluster"])
def test_ctrl_c_in_the_client_leaves_a_clean_job(mode, home, tmp_path, monkeypatch):
    """SIGINT to a client in `wait()`: it exits within 1 s. Embed: the job ends `cancelled` and its
    workers go; cluster: it runs on to `succeeded`. Either way every call's TMPDIR goes, no worker
    is left outside the node, and no lease of the job remains."""
    check, gate, idfile = f"latency ctrl-c in the client, {mode}", tmp_path / "gate", tmp_path / "id"
    gate.mkdir()
    c, calls = None, []
    try:
        with checked(check):
            c = cluster(tmp_path, monkeypatch, nodes=("node-a",)) if mode == "cluster" else None
            where = f"cluster={c.clients}" if c else f"store={home / 'store'}"
            proc = subprocess.Popen([sys.executable, "-c", CLIENT, str(HERE), where, str(gate), str(idfile)])
            wait_until(lambda: idfile.exists() and any(gate.iterdir()), deadline=60)
            start = time.perf_counter()
            proc.send_signal(signal.SIGINT)
            proc.wait(timeout=30)
            secs = time.perf_counter() - start
        pct = record(check, 1.0, secs, unit="s, 1 s bound / client exit", returncode=proc.returncode)
        calls = [(int(f.name.split("-")[1]), Path(f.read_text())) for f in gate.glob("call-*")]
        if c:  # the job outlives its client: release its calls
            (gate / "go").touch()
            p, want, node = c.project("ctrlc"), "succeeded", c.procs["node-a"].pid
        else:  # the client hosted the job
            p, want, node = fg.project("ctrlc", store=str(home / "store")), "cancelled", -1
        job = p.job(idfile.read_text())
        assert job.wait(60).status == want, job.status
        wait_until(lambda: all(stat(pid) is None or owned(pid, node) for pid, _ in calls), 10)
        wait_until(lambda: not any(tmp.exists() for _, tmp in calls), 10)
        wait_until(lambda: not leased(p, job.id), 10)
        assert pct >= 100, f"the client took {secs:.3f} s to exit"
    finally:
        (gate / "go").touch()
        _ = [os.kill(pid, signal.SIGKILL) for pid, _ in calls if not c and stat(pid)]
        _ = c and c.close()


def test_definition_errors_fail_before_any_worker(home, tmp_path):
    """Each error raises within 100 ms on every one of 3 tries, and no worker starts."""
    p, results = fg.project("defs", store=str(home / "store")), {}
    waits_py = json.dumps(str(HERE / "waits.py"))
    bad_col = tmp_path / "bad_col.tlane"
    bad_col.write_text(
        f"from python({waits_py}) import (inc)\n"
        "type Row { id: str\n x: int }\n"
        "let t $~= Row {\n    y $= inc(t.xx)\n}\n"
    )
    bad_type = tmp_path / "bad_type.tlane"
    bad_type.write_text(
        f"from python({waits_py}) import (inc)\n"
        "type Row { id: str\n x: str }\n"
        "let s $~= Row {\n    y $= inc(s.x)\n}\n"
    )
    missing_tbl = tmp_path / "missing_tbl.tlane"
    missing_tbl.write_text("let v $= sql`SELECT _id, x FROM nope`\n")
    cases = {  # case: (define and run, a name the error must give)
        "misspelled column": (lambda: p.run_lane(str(bad_col)), "xx"),
        "type conflict": (lambda: p.run_lane(str(bad_type)), None),
        "missing table": (lambda: p.run_lane(str(missing_tbl)), "nope"),
    }
    for case, (define, named) in cases.items():
        with checked(check := f"latency definition error, {case}"):
            secs = []
            for _ in range(3):
                start = time.perf_counter()
                with pytest.raises(Exception, match=named):
                    define()
                secs.append(time.perf_counter() - start)
        results[case] = record(check, 0.1, max(secs), unit="s, 100 ms bound / slowest of 3")
    assert count(p, "SELECT count(*) AS n FROM fg.workers") == 0, "a definition error started a worker"
    assert min(results.values()) >= 100, results


def test_first_run_of_a_new_environment(home, tmp_path, monkeypatch):
    """Env setup = the first run's wall − the same one-row job's once the env exists (a new op on a
    new worker), against `uv venv` + `uv pip install` of the package from an empty cache; a second
    project with the same lock sets up in ≤ 1 s. Offline: the package is a hand-made wheel."""
    check, whl, env = "latency first run of a new environment", wheel(tmp_path), tmp_path / "env"
    env.mkdir()
    py = f">={sys.version_info.major}.{sys.version_info.minor}"
    deps = f'dependencies = ["fglatency-pkg @ {whl.as_uri()}"]'
    project = f'[project]\nname = "w"\nversion = "0"\nrequires-python = "{py}"\n{deps}\n'
    (env / "pyproject.toml").write_text(project)

    def uv(cache: str, *args: str) -> None:  # each step with its own empty cache
        env_ = {**os.environ, "UV_CACHE_DIR": str(tmp_path / cache)}
        subprocess.run(["uv", *args], check=True, capture_output=True, env=env_, timeout=60)

    pkg_op = tmp_path / "pkg_op.py"
    pkg_op.write_text(
        f"# /// script\n# requires-python = {json.dumps(py)}\n# {deps}\n# ///\n"
        "import importlib\n\n\ndef pkg_version(x: int) -> str:\n"
        '    return importlib.import_module("fglatency_pkg").VERSION\n'
    )

    def first_run(p, op: str) -> float:
        stem = f"{p.name}_{op}"
        lane = tmp_path / f"{stem}.tlane"
        lane.write_text(
            f'from python("./pkg_op.py") import (pkg_version as {op})\n'
            "type Row { id: str\n x: int }\n"
            f"let t $~= Row {{\n    {op} $= {op}(t.x)\n}}\n"
        )
        trun = tmp_path / f"{stem}.trun"
        trun.write_text(f"import ./{stem}.tlane\nworker w{op}(ops = [{op}])\nrun main(t.{op})\n")
        p.replace(f"{p.name}.{stem}.t", rows(1))
        start = time.perf_counter()
        assert p.run_lane(str(trun), target="main").wait(120).status == "succeeded"
        assert p.get(f"{p.name}.{stem}.t.{op}") == ["1.0"]
        return time.perf_counter() - start

    uv("cache-lock", "lock", "--project", str(env))
    with checked(check):
        start = time.perf_counter()
        uv("cache-floor", "venv", "--python", sys.executable, str(tmp_path / "venv"))
        uv("cache-floor", "pip", "install", "--python", str(tmp_path / "venv/bin/python"), str(whl))
        floor = time.perf_counter() - start
        monkeypatch.setenv("UV_CACHE_DIR", str(tmp_path / "cache-fg"))  # fieldgraph's, empty too
        a = fg.project("a", store=str(home / "a"))
        first, built = first_run(a, "v1"), first_run(a, "v2")
        second = first_run(fg.project("b", store=str(home / "b")), "v1") - built
    notes = {"first": first, "built": built, "floor_is": "uv venv + uv pip install, empty cache"}
    pct = record(check, floor, first - built, unit="s, floor / env setup", **notes)
    reuse = record(f"{check}, same lock", 1.0, second, unit="s, 1 s bound / second project's setup")
    assert pct >= 75, f"env setup {first - built:.2f} s > {floor:.2f} s / 0.75"
    assert reuse >= 100, f"the second project took {second:.2f} s to reuse the env"


def test_a_joining_node_takes_its_first_lease_quickly(home, tmp_path, monkeypatch):
    """A job waits with no node; a node starts: one poll loop stamps the first `fg.nodes` read that
    shows it alive and the first that shows it holding the job's lease. Bound: the cluster's commit
    interval + one loopback RTT (a TCP handshake to the node port)."""
    check, gate, seen = "latency joining node's first lease", tmp_path / "gate", {}
    gate.mkdir()
    c = cluster(tmp_path, monkeypatch)
    try:
        with checked(check):
            host, port = c.nodes.rsplit(":", 1)
            rtt = timed(lambda: socket.create_connection((host, int(port))).close(), repeat=5)
            interval = int(c.env("server")["FG_COMMIT_INTERVAL_MS"]) / 1000
            p = c.project()
            waits_py = json.dumps(str(HERE / "waits.py"))
            lane = tmp_path / "join.tlane"
            lane.write_text(
                f"from python({waits_py}) import (held)\n"
                "type Row { id: str\n x: int }\n"
                f"let t $~= Row {{\n    y $= held(t.x, {json.dumps(str(gate))})\n}}\n"
            )
            p.replace(f"{p.name}.join.t", rows(4))
            job = p.run_lane(str(lane))

            def poll(key: str) -> bool:
                for r in p.sql("SELECT alive, leases FROM fg.nodes").to_pylist():
                    _ = r["alive"] and seen.setdefault("alive", time.perf_counter())
                    if any(lease["job"] == job.id for lease in r["leases"] or []):
                        seen.setdefault("lease", time.perf_counter())
                return key in seen

            c.start("node-a")
            when(lambda: poll("alive"), deadline=30)
            when(lambda: poll("lease"), deadline=30)
            secs = seen["lease"] - seen["alive"]
        bound = interval + rtt
        pct = record(check, bound, secs, unit="s, interval + RTT / measured", interval=interval, rtt=rtt)
        (gate / "go").touch()
        assert job.wait(60).status == "succeeded"
        assert pct >= 100, f"first lease {secs:.3f} s after connecting > {bound:.3f} s"
    finally:
        (gate / "go").touch()
        c.close()
