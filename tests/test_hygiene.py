"""Hygiene across suites (docs/tests.md, "Behaviour categories"). Loaded with `-p test_hygiene` and
`FG_HYGIENE=<report>`, this module is also a pytest plugin: after every test of a suite it records
leaked processes, descriptors, temp entries and writes outside the test's HOME, and it records every
exception a public fieldgraph call raises. The tests run other suites under it."""

import functools
import inspect
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path

import pytest
from conftest import run_script

import fieldgraph as fg
from fieldgraph import _native

REPORT = os.environ.get("FG_HYGIENE")
TESTS = Path(__file__).parent
LEAK_SUITES = ["test_cache.py", "test_tables.py", "test_conformance.py", "test_stores.py"]
ERROR_SUITES = [
    "test_tables.py",
    "test_sql.py",
    "test_robustness.py",
    "test_project.py",
    "test_properties.py::test_every_public_name_is_exercised_and_validated",
]
INTERNALS = re.compile(
    r"panicked|\.rs:\d|RUST_BACKTRACE|::unwrap|Traceback|\b(Some|Ok|Err)\(|__fg_|0x[0-9a-f]{8}|"
    r"Invalid argument error|Arrow error|Lance error|Internal error|object_store|tokio|sqlx"
)
ALLOWED = (
    TypeError,
    ValueError,
    AttributeError,
    KeyError,
    LookupError,
    TimeoutError,
    fg.RecipeConflict,
    fg.VersionGone,
    fg.PermissionDenied,
    getattr(_native, "FieldgraphError", ValueError),
)


def children(root: int) -> set[int]:
    """Live descendants of `root` (from /proc)."""
    parent = {}
    for d in Path("/proc").iterdir():
        try:
            stat = (d / "stat").read_text()
            fields = stat[stat.rindex(")") + 2 :].split()
            if d.name.isdigit() and fields[0] != "Z":
                parent[int(d.name)] = int(fields[1])
        except (OSError, ValueError):
            continue
    out, frontier = set(), {root}
    while frontier:
        frontier = {pid for pid, pp in parent.items() if pp in frontier} - out
        out |= frontier
    return out


# Process-wide singletons that dependencies create once and never free, so not leaks (contracts §8
# #36): tokio's signal registry, one unix socketpair (child-process reaping registers SIGCHLD), and
# Lance's CPU pool, threads named `lance-cpu`. Each is allowed once per process, exactly as named.
# Pylance links its own tokio, whose runtime (`PYLANCE`: epoll, eventfd, its signal pair) it starts
# on first use and never frees: allowed in the first test of a process that loads `lance` and opens it.
SIGNAL_PAIR = ["socket:unix-pair", "socket:unix-pair"]
PYLANCE = {"anon_inode:[eventfd]", "anon_inode:[eventpoll]", "socket:unix-pair"}
LANCE_CPU = "lance-cpu"
SEEN: set[str] = set()


def unix_pairs() -> set[str]:
    """Inodes of unnamed connected unix stream sockets: the ends of socketpairs."""
    out = set()
    for line in Path("/proc/net/unix").read_text().splitlines()[1:]:
        f = line.split()
        if len(f) == 7 and f[4] == "0001" and f[5] == "03":
            out.add(f[6])
    return out


def descriptors() -> list[str]:
    out = []
    for fd in os.listdir("/proc/self/fd"):
        try:
            out.append(os.readlink(f"/proc/self/fd/{fd}"))
        except OSError:
            continue
    out = [t for t in out if not t.startswith("/proc")]  # this check's own reads
    pairs = unix_pairs()
    named = []
    for t in out:
        if t.startswith("socket:"):
            t = "socket:unix-pair" if t[len("socket:[") : -1] in pairs else "socket:"
        named.append(re.sub(r"\[\d+\]", "", t) if t.startswith("pipe:") else t)
    return sorted(named)


def threads() -> list[str]:
    out = []
    for task in os.listdir("/proc/self/task"):
        try:
            out.append(Path(f"/proc/self/task/{task}/comm").read_text().strip())
        except OSError:
            continue
    return sorted(out)


def first_use(found: dict) -> dict:
    """`found` less the process singletons the first time each shows; a second showing is a leak."""
    out = dict(found)
    if "pylance" not in SEEN and "lance" in sys.modules and PYLANCE & set(found.get("descriptors", [])):
        SEEN.add("pylance")
        out["descriptors"] = [d for d in found["descriptors"] if d not in PYLANCE]
    elif "pair" not in SEEN and found.get("descriptors", []).count(SIGNAL_PAIR[0]) == 2:
        SEEN.add("pair")
        out["descriptors"] = [d for d in found["descriptors"] if d != SIGNAL_PAIR[0]]
    lance = [t for t in found.get("threads", []) if t == LANCE_CPU]
    if "lance" not in SEEN and lance and len(lance) <= (os.cpu_count() or 1):
        SEEN.add("lance")
        out["threads"] = [t for t in found["threads"] if t != LANCE_CPU]
    return {k: v for k, v in out.items() if v}


def state() -> dict:
    return {
        "processes": sorted(children(os.getpid())),
        "descriptors": descriptors(),
        "shm": sorted(os.listdir("/dev/shm")),
        "tmp": sorted(os.listdir(tempfile.gettempdir())),
        "outside home": sorted(str(f) for f in Path(os.environ["HOME"]).rglob("*")),
        "working dir": sorted(os.listdir(os.getcwd())),  # a relative store path lands here
        "repo root": sorted(os.listdir(TESTS.parent)),  # the working dir of a plain pytest run
    }


def leaks(before: dict, after: dict) -> dict:
    out = {}
    for k, had in before.items():
        extra = list(after[k])
        for item in had:
            if item in extra:
                extra.remove(item)
        if extra:
            out[k] = extra[:10]
    return out


if REPORT and not os.environ.get("FG_HYGIENE_ERRORS"):
    if worker := os.environ.get("PYTEST_XDIST_WORKER"):  # its own: no other worker's entries
        os.environ["TMPDIR"] = tempfile.tempdir = os.path.join(tempfile.gettempdir(), worker)
        os.makedirs(tempfile.tempdir, exist_ok=True)

    @pytest.hookimpl(hookwrapper=True)
    def pytest_runtest_protocol(item, nextitem):
        before = state()
        yield
        end, found = time.monotonic() + 3, leaks(before, state())
        while found and time.monotonic() < end:  # processes and files may take a moment to go
            time.sleep(0.05)
            found = leaks(before, state())
        record({"kind": "leak", "test": item.nodeid, "leaks": first_use(found)})


def record(row: dict) -> None:
    with open(REPORT, "a") as f:
        f.write(json.dumps(row, default=str) + "\n")


DEPTH = threading.local()


def flat(values, depth: int = 0) -> list:
    """Strings, ids and keys inside the arguments (rows, lists, mappings), two levels down."""
    out = []
    for v in values:
        if isinstance(v, (str, int)):
            out.append(v)
        elif isinstance(v, dict) and depth < 2:
            out += [*v, *flat(v.values(), depth + 1)]
        elif isinstance(v, (list, tuple)) and depth < 2:
            out += flat(v, depth + 1)
    return out


def recorded(owner, attr: str, entry: str):
    fn = getattr(owner, attr)
    params = set(inspect.signature(fn).parameters) - {"self"}

    @functools.wraps(fn)
    def wrapper(*args, **kwargs):
        DEPTH.n = getattr(DEPTH, "n", 0) + 1
        try:
            return fn(*args, **kwargs)
        except BaseException as e:
            if DEPTH.n == 1 and isinstance(e, Exception):
                given = (
                    (*args, *kwargs.values(), *vars(args[0]).values())
                    if args and hasattr(args[0], "__dict__")
                    else (*args, *kwargs.values())
                )
                names = {*kwargs, *params} | {getattr(a, "name", None) for a in given}
                words = " ".join(map(str, flat(given)))
                names |= set(re.findall(r"\w+", words))
                kind, allowed = type(e).__name__, isinstance(e, ALLOWED)
                row = {"kind": "error", "entry": entry, "type": kind, "message": str(e), "allowed": allowed}
                record({**row, "names": sorted(n for n in names if n)})
            raise
        finally:
            DEPTH.n -= 1

    setattr(owner, attr, wrapper)


NAMES = {
    fg: "project op graph secret",
    fg.Project: "table view worker run diagram job drop rename gc sql get actor",
    fg.Table: "append update delete rename of __setitem__ __delitem__",
    fg.Job: "wait cancel logs progress pin",
    fg.Result: "to_arrow to_pandas to_pylist __iter__",
    fg.Batch: "__init__",
}
ENTRIES = {owner: names.split() for owner, names in NAMES.items()}
if os.environ.get("FG_HYGIENE_ERRORS"):
    for owner, attrs in ENTRIES.items():
        for attr in filter(lambda a, o=owner: hasattr(o, a), attrs):
            recorded(owner, attr, f"{getattr(owner, '__name__', 'fg')}.{attr}")


def suites(mode: str, report: Path, errors: bool) -> tuple[list[dict], bool]:
    """Runs the suites under this plugin with empty HOME and TMPDIR: the report rows, and if it finished."""
    tmp = Path(tempfile.mkdtemp(prefix="fgh"))  # short: socket paths under it stay below SUN_LEN
    home, temp = tmp / "home", tmp / "tmp"
    home.mkdir()
    temp.mkdir()
    env = {**os.environ, "HOME": str(home), "TMPDIR": str(temp), "FG_HYGIENE": str(report)}
    env |= {"FG_HYGIENE_ERRORS": "1"} if errors else {}
    names = ERROR_SUITES if errors else LEAK_SUITES
    env["PYTHONPATH"] = os.pathsep.join([str(TESTS), env.get("PYTHONPATH", "")])
    workers = "2" if os.environ.get("PYTEST_XDIST_WORKER") else "4"
    cmd = [sys.executable, "-m", "pytest", "-q", "-n", workers, "-p", "test_hygiene", "--modes", mode]
    cmd += ["--basetemp", str(tmp / "base"), "-p", "no:cacheprovider", *(str(TESTS / s) for s in names)]
    proc = subprocess.Popen(
        cmd, cwd=tmp, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True
    )
    try:
        proc.wait(timeout=300 if errors else 95)  # errors: FG_PT_SECONDS=600; a partial report shows leaks
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    lines = report.read_text().splitlines() if report.exists() else []
    return [json.loads(line) for line in lines], proc.returncode != -signal.SIGKILL


def test_nothing_leaks_after_any_test(p, mode, tmp_path):
    rows, finished = suites(mode, tmp_path / "report.jsonl", errors=False)
    assert finished and len(rows) > 20, "the suites ran to the end under the leak check"
    found = [f"{r['test']}: {r['leaks']}" for r in rows if r["leaks"]]
    assert not found, f"{len(found)} of {len(rows)} tests leak:\n" + "\n".join(found[:20])


USER_SCRIPT = """
import gc, json, os, tempfile, time
import fieldgraph as fg
from test_hygiene import children, descriptors, first_use, leaks, threads

def double(x: int) -> int:
    return 2 * x

def state():
    tmp = sorted(os.listdir(tempfile.gettempdir()))
    return {"descriptors": descriptors(), "threads": threads(), "processes": sorted(children(os.getpid())), "tmp": tmp}

def round(n):
    before = state()
    p = fg.project(f"u{n}", store=os.path.join(STORE, str(n)))
    t = p.table("t", [{"id": i, "x": i} for i in range(3)])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait(60).status == "succeeded"
    del p, t
    end, found = time.monotonic() + 10, leaks(before, state())
    while found and time.monotonic() < end:
        time.sleep(0.05)
        found = leaks(before, state())
    return found

gc.disable()
first = round(1)
print(json.dumps({"first": first, "first less singletons": first_use(first), "second": round(2)}))
"""


def test_a_user_script_leaves_nothing_once_it_drops_its_project(tmp_path):
    """What a script sees without the `p` fixture's teardown: `del p` with the cycle collector off
    stops the store's host, its workers and the native runtime's threads and descriptors. Nothing
    grows on a second round; the first leaves only the process singletons (`first_use`)."""
    tmp = Path(tempfile.mkdtemp(prefix="fgu"))  # short: socket paths under it stay below SUN_LEN
    try:
        env = {"TMPDIR": str(tmp), "HOME": str(tmp_path), "FG_COMMIT_INTERVAL_MS": "200"}
        env["PYTHONPATH"] = os.pathsep.join([str(TESTS), os.environ.get("PYTHONPATH", "")])
        script = USER_SCRIPT.replace("STORE", repr(str(tmp_path / "store")))
        got = json.loads(run_script(script, tmp_path, env, timeout=110).strip().splitlines()[-1])
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    assert got["second"] == {}, "nothing grows on a second open, run and drop"
    assert got["first less singletons"] == {}, got["first"]
    # The first round leaves at most the named process singletons, each counted.
    assert got["first"].get("descriptors", SIGNAL_PAIR) == SIGNAL_PAIR, got["first"]
    assert set(got["first"].get("threads", [])) <= {LANCE_CPU}, got["first"]


def test_error_text_is_actionable_everywhere(p, mode, tmp_path):
    """Checks every error the suites raise; a partial report checks nothing past its deadline, so fails."""
    rows, finished = suites(mode, tmp_path / "report.jsonl", errors=True)
    assert finished, "the error suites ran to the end within the deadline"
    errors = [r for r in rows if r["kind"] == "error"]
    assert errors, "the suites raised errors through public calls"
    bad = []
    for r in errors:
        words = set(re.findall(r"\w+", r["message"]))
        why = [
            "type not in errors.md" if not r["allowed"] else "",
            "internals"
            if INTERNALS.search(" ".join(w for w in r["message"].split() if w.strip('":,') not in r["names"]))
            else "",
            "names nothing it was given" if not words & set(r["names"]) else "",
        ]
        if any(why):
            bad.append(f"{r['entry']} {r['type']} ({', '.join(w for w in why if w)}): {r['message'][:300]}")
    assert not bad, f"{len(bad)} of {len(errors)} errors:\n" + "\n".join(sorted(set(bad))[:30])


# ── soak ────────────────────────────────────────────────────────────────────────

SOAK_SECONDS = 300


def rss_and_files(pids: set[int]) -> tuple[int, int]:
    rss = files = 0
    for pid in pids:
        try:
            rss += int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
            files += len(os.listdir(f"/proc/{pid}/fd"))
        except OSError:
            continue
    return rss, files


@pytest.mark.soak
def test_long_follow_run_stays_flat(p, request, record_property):
    from conftest import wait_until
    from programs import Projects, affine

    projects = Projects(request)
    q, _ = projects.new()
    t = q.table("t", [{"id": f"r{i}", "x": i % 10} for i in range(10)])
    t["y"] = fg.op(affine)(t.x, 2, 1, "")
    job = q.run(t.y, follow=True)
    roots = {os.getpid(), *(c.pid for c in projects.cluster.spawned)} if projects.cluster else {os.getpid()}
    samples, start, n = [], time.monotonic(), 10
    try:
        while time.monotonic() - start < SOAK_SECONDS:
            t.append([{"id": f"r{n}", "x": n % 10}])
            if n % 5 == 0:
                t.update(f"r{n - 7}", x=(n + 3) % 10)
            sent = time.monotonic()
            done = f"SELECT count(*) AS n FROM t WHERE _id = 'r{n}' AND y IS NOT NULL"
            wait_until(lambda done=done: q.sql(done).to_pylist()[0]["n"], deadline=30)
            pids = set().union(*(children(r) | {r} for r in roots))
            samples.append((time.monotonic() - start, time.monotonic() - sent, *rss_and_files(pids)))
            n += 1
    finally:
        job.cancel()
    first = [s for s in samples if 30 <= s[0] < 90]
    last = [s for s in samples if s[0] >= SOAK_SECONDS - 60]

    def mean(rows, i):
        return sum(r[i] for r in rows) / len(rows)

    summary = {k: (mean(first, i), mean(last, i)) for i, k in ((1, "lag_s"), (2, "rss"), (3, "files"))}
    record_property("soak", json.dumps({"rows": n, **summary}))
    assert job.status in ("running", "cancelled") and len(samples) > 100, (job.status, len(samples))
    assert summary["rss"][1] <= 1.25 * summary["rss"][0] + 50e6, summary
    assert summary["files"][1] <= summary["files"][0] + 20, summary
    assert summary["lag_s"][1] <= 2 * summary["lag_s"][0] + 1, summary
