"""Worker definitions, environments and placement (docs/contract/workers.md)."""

import os
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest
from conftest import wait_until
from env_ops import cpus, gathered, interpreter, pid, six_version

import fieldgraph as fg


def version(x: int) -> list[int]:
    return list(sys.version_info[:3])


def slow(x: int) -> str:
    import socket
    import time

    time.sleep(0.05)
    return socket.gethostname() + ":" + os.environ.get("FG_HOST", "")


def numbers(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def pid_kids(x: int):
    yield {"pid": os.getpid()}


def pid_again(x: int) -> int:
    return os.getpid() + 0


def processes(p) -> set[int]:
    return {int(r["process"]) for r in p.sql("SELECT DISTINCT process FROM fg.workers").to_pylist()}


def test_consecutive_jobs_share_their_workers(p, tmp_path):
    t = p.table("t", numbers(4))
    (tmp_path / "gate").mkdir()  # the first job's calls wait for each other: every slot starts a worker
    t["a"] = fg.op(gathered)(t.x, str(tmp_path / "gate"), min(4, cpus(p)))
    assert p.run(t.a).wait(30).status == "succeeded"
    first = processes(p)
    o = p.table("o", fg.op(pid_kids)(t.x))
    assert p.run(o).wait(30).status == "succeeded"
    t["b"] = fg.op(pid_again)(t.x)
    assert p.run(t.b).wait(30).status == "succeeded"
    assert {r["pid"] for r in p.sql("SELECT pid FROM o").to_pylist()} <= first, "an expand job reuses them"
    assert set(p.get(t.b)) <= first and processes(p) == first, "another op's job starts no worker"


class PidActor:
    def pid(self) -> int:
        return os.getpid()


def gated_pid(x: int, gate: str) -> int:
    Path(gate, str(os.getpid())).touch()
    while not Path(gate, "go").exists():  # held open until its job is cancelled
        os.sched_yield()
    return os.getpid()


def test_only_a_driver_that_succeeds_gives_its_workers_back_and_never_an_actor(p, tmp_path):
    t = p.table("t", numbers(4))
    o = p.table("o", fg.op(pid_kids)(t.x))
    assert p.run(o).wait(30).status == "succeeded"
    kids = processes(p)
    t["a"] = fg.op(pid)(t.x)
    assert p.run(t.a).wait(30).status == "succeeded"
    serving = p.sql("SELECT process FROM fg.workers WHERE array_has(ops, 'pid')").to_pylist()
    assert kids <= {int(r["process"]) for r in serving}, "a 1→N job's worker serves the next job"
    with p.actor("pids", fg.op(PidActor)) as a:
        held = a.pid().result(30)
    gate = tmp_path / "gate"
    gate.mkdir()
    t["c"] = fg.op(gated_pid)(t.x, str(gate))
    job = p.run(t.c)
    cancelled = {int(f) for f in wait_until(lambda: os.listdir(gate))}
    job.cancel()
    assert job.wait(30).status == "cancelled"
    t["b"] = fg.op(pid_again)(t.x)
    assert p.run(t.b).wait(30).status == "succeeded"
    assert held not in set(p.get(t.b)), "an actor's worker is never pooled"
    assert not cancelled & set(p.get(t.b)), "a cancelled job's workers are not given back"


def env_dir(root: Path, extra: str = "") -> Path:
    """A uv project with a lock: what a worker `env=` names."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "pyproject.toml").write_text(
        textwrap.dedent(f"""\
        [project]
        name = "w"
        version = "0"
        requires-python = ">={sys.version_info.major}.{sys.version_info.minor}"
        dependencies = [{extra}]
        """)
    )
    subprocess.run(["uv", "lock", "--project", str(root)], check=True, capture_output=True)
    return root


def envs_built(root: Path) -> list[Path]:
    """The env directories nodes built under the test's `root`: a cluster node's HOME and the
    embed nodes' cache root (`XDG_CACHE_HOME`) are both in it."""
    return [e for e in root.rglob("envs/*") if (e / "bin" / "python").exists()]


@pytest.mark.cluster_only
def test_count_and_hosts_place_processes(p):
    t = p.table("t", numbers(60))
    t["h"] = fg.op(slow)(t.x)
    p.worker("w", ops=["slow"], count=3, hosts="node-b*")
    assert p.run(t.h).wait(60).status == "succeeded"
    rows = p.sql("SELECT host, alive FROM fg.workers WHERE name = 'w'").to_pylist()
    assert len(rows) == 3 and all(r["host"].startswith("node-b") for r in rows)
    assert {h.split(":")[1] for h in p.get(t.h)} <= {r["host"] for r in rows}


def test_narrowest_assignment_wins_and_conflicting_envs_fail(p, tmp_path):
    t = p.table("t", numbers(4))
    op = fg.op(interpreter)

    @fg.graph
    def wiring(x):
        return op(x)

    t["i"] = wiring(t.x)
    p.worker("broad", ops=[wiring], env=None)
    p.worker("narrow", ops=[op], env=str(env_dir(tmp_path / "e1")))
    assert p.run(t.i).wait(120).status == "succeeded"
    assert all("/envs/" in i for i in p.get(t.i)), "the op listing beats the graph listing"
    p.worker("rival", ops=[op], env=str(env_dir(tmp_path / "e2", '"six"')))
    assert errors(p, p.run(t.i, refresh=[op]).wait(120)), "equal listings with different envs fail"


def errors(p, job) -> str:
    """The job's failure messages, which must name the env."""
    assert job.status == "failed"
    rows = p.sql(f"SELECT message FROM fg.errors WHERE job = '{job.id}'").to_pylist()
    text = " ".join(r["message"] for r in rows)
    assert "env" in text, text
    return text


def test_env_dir_builds_once_per_machine(p, tmp_path):
    env = str(env_dir(tmp_path / "env"))
    t = p.table("t", numbers(10))
    t["a"] = fg.op(interpreter)(t.x)
    t["b"] = fg.op(pid)(t.x)
    p.worker("w", ops=["interpreter", "pid"], env=env)
    assert p.run(t.a, t.b).wait(120).status == "succeeded"
    [python] = set(p.get(t.a))
    assert "/envs/" in python, "the op runs inside the env"
    node = Path(python).parents[3]  # <node dir>/envs/<env>/bin/python: an embed node's is a temp dir
    built = envs_built(node)
    assert len(built) == 1
    stamp = built[0].stat().st_mtime_ns
    t["c"] = fg.op(interpreter, name="again")(t.x)
    p.worker("w2", ops=["again"], env=env)
    assert p.run(t.c).wait(60).status == "succeeded"
    assert set(p.get(t.c)) == {python} and envs_built(node)[0].stat().st_mtime_ns == stamp


def test_an_env_worker_keys_its_ops_with_its_lock(p, tmp_path):
    t = p.table("t", numbers(2))
    t["v"] = fg.op(six_version)(t.x)
    assert p.run(t.v).wait(60).status == "succeeded"
    p.worker("w", ops=["six_version"], env=str(env_dir(tmp_path / "env", '"six==1.16.0"')))
    assert p.run(t.v).wait(120).status == "succeeded"
    assert p.get(t.v) == ["1.16.0"] * 2, "the env's six version is a new key, so the cells recompute"
    keys = p.sql("SELECT DISTINCT op_key FROM fg.ops WHERE name = 'six_version'").to_pylist()
    assert len(keys) == 2


def test_env_that_does_not_build_fails_the_job_with_the_reason(p, tmp_path):
    env = env_dir(tmp_path / "bad")
    (env / "uv.lock").write_text("not a lock\n")
    t = p.table("t", numbers(2))
    t["a"] = fg.op(pid)(t.x)
    p.worker("w", ops=["pid"], env=str(env))
    text = errors(p, p.run(t.a).wait(120))
    assert str(env) in text and "uv" in text


def test_workers_run_the_client_python_version(p):
    t = p.table("t", numbers(2))
    t["v"] = fg.op(version)(t.x)
    assert p.run(t.v).wait(30).status == "succeeded"
    assert p.get(t.v) == [list(sys.version_info[:3])] * 2


@pytest.mark.cluster_only
def test_saturated_local_worker_overflows_to_a_remote_one(p):
    # `count` is the total across matching hosts (workers.md); each process needs a whole node's
    # CPU, so the second cannot fit beside the first and runs on the other node.
    cpu = min(r["cpu"] for r in p.sql("SELECT cpu FROM fg.nodes").to_pylist())
    rows = numbers(200)
    t = p.table("t", rows[:100])
    t.append(rows[100:])  # two fragments: leases split by fragment
    t["h"] = fg.op(slow)(t.x)
    p.worker("w", ops=["slow"], count=2, cpu=cpu, hosts="*")
    assert p.run(t.h).wait(120).status == "succeeded"
    rows = p.sql("SELECT host FROM fg.workers WHERE name = 'w'").to_pylist()
    assert sorted(r["host"] for r in rows) == ["node-a", "node-b"], "one process on each node"
    assert {h.split(":")[1] for h in p.get(t.h)} == {"node-a", "node-b"}, "rows ran on both"


def test_bundle_changes_reach_warm_workers(p, tmp_path, store):
    src = tmp_path / "proj"
    src.mkdir()
    script = textwrap.dedent(f"""\
        import fieldgraph as fg, sys
        from helper import value
        p = fg.project({p.name!r}, store={str(store)!r})
        t = p.table("t", [{{"id": "a", "x": 1}}])
        t[sys.argv[1]] = fg.op(value)(t.x)
        assert p.run(t[sys.argv[1]]).wait(60).status == "succeeded"
        print(p.get(t[sys.argv[1]]))
        """)
    (src / "s.py").write_text(script)
    run = lambda col: (
        subprocess.run(
            [sys.executable, "s.py", col],
            cwd=src,
            capture_output=True,
            text=True,
            check=True,
        ).stdout
    )
    (src / "helper.py").write_text("def value(x):\n    return 'old'\n")
    assert run("a") == "['old']\n"
    (src / "helper.py").write_text("def value(x):\n    return 'new'\n")
    assert run("b") == "['new']\n", "a warm worker reloads edited modules"
    a = subprocess.Popen([sys.executable, "s.py", "c"], cwd=src, stdout=subprocess.PIPE, text=True)
    (src / "helper.py").write_text("def value(x):\n    return 'third'\n")
    b = subprocess.Popen([sys.executable, "s.py", "d"], cwd=src, stdout=subprocess.PIPE, text=True)
    assert {a.communicate()[0], b.communicate()[0]} <= {"['new']\n", "['third']\n"}
    assert b.returncode == 0 and "third" in run("e"), "concurrent jobs keep their own code"


def test_fully_cached_op_builds_no_env(p, tmp_path):
    t = p.table("t", numbers(5))
    t["a"] = fg.op(pid)(t.x)
    assert p.run(t.a).wait(30).status == "succeeded"
    p.worker("w", ops=["pid"], env=str(env_dir(tmp_path / "env")))
    assert p.run(t.a).wait(30).status == "succeeded"
    assert envs_built(tmp_path) == [], "every row hits: no env, no process"


@pytest.mark.cluster_only
def test_waiting_worker_says_why(p):
    t = p.table("t", numbers(2))
    t["a"] = fg.op(pid)(t.x)
    p.worker("huge", ops=["pid"], memory="100000GB")
    job = p.run(t.a)

    def reason():
        rows = p.sql("SELECT status, reason FROM fg.workers WHERE name = 'huge'").to_pylist()
        return rows and rows[0]["status"] == "waiting" and rows[0]["reason"]

    assert wait_until(reason, 30).startswith("memory: needs")
    job.cancel()


def siblings(x: int) -> int:
    """The fieldgraph workers of this worker's parent, this one included."""
    found = 0
    for d in (p for p in Path("/proc").iterdir() if p.name.isdigit()):
        try:
            stat, argv = (d / "stat").read_text(), (d / "cmdline").read_bytes()
        except (OSError, ValueError):
            continue
        found += int(stat.rsplit(") ", 1)[1].split()[1]) == os.getppid() and b"fieldgraph.worker" in argv
    return found


def test_one_jobs_stages_keep_the_process_under_its_worker_cap(p):
    # Each implicit op sized `cpu` has a slot per CPU; started at once, they held 157 workers.
    t = p.table("t", numbers(3))
    for c in "abcd":
        t[c] = fg.op(siblings, name=f"siblings_{c}")(t.x)
    assert p.run(*(t[c] for c in "abcd")).wait(60).status == "succeeded"
    seen = max(max(p.get(t[c])) for c in "abcd")
    assert seen <= min(128, 2 * os.cpu_count()), f"{seen} live workers"
