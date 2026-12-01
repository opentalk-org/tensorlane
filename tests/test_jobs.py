import json
import logging
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import fieldgraph as fg
import pyarrow as pa
import pytest
from conftest import run_script, start_script, wait_until, within


def double(x: int) -> int:
    return x * 2


def triple(x: int) -> int:
    return x * 3


def gated(x: int, gate: str, pids: str) -> int:
    """Rows with x >= 5 record their worker's pid and wait until `gate` exists."""
    if x >= 5:
        with open(pids, "a") as f:
            f.write(f"{os.getpid()}\n")
        print(f"waiting {x}", flush=True)
        while not os.path.exists(gate):
            time.sleep(0.01)
        print(f"released {x}", flush=True)
    return x


def chatty(x: int) -> int:
    print(f"out {x}")
    print(f"err {x}", file=sys.stderr)
    logging.getLogger("fgtest").warning(f"log {x}")
    os.write(1, f"fd {x}\n".encode())
    return x


def quiet(x: int) -> int:
    print(f"other {x}")
    return x


def alive(pid: int) -> bool:
    stat = Path(f"/proc/{pid}/stat")
    return stat.exists() and stat.read_text().split()[2] != "Z"


def gated_table(p, tmp_path, n: int = 10):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(n)])
    gate, pids = tmp_path / "gate", tmp_path / "pids"
    t["y"] = fg.op(gated)(t.x, str(gate), str(pids))
    return t, gate, pids


def done_rows(p) -> int:
    return p.sql("SELECT count(y) AS n FROM t").to_pylist()[0]["n"]


def test_wait_status_and_attach(p, tmp_path):
    t, gate, _ = gated_table(p, tmp_path)
    job = p.run(t.y)
    assert job.wait(0.1) is job and job.status in ("queued", "running")
    attached = p.job(job.id)
    assert attached.id == job.id
    gate.touch()
    assert attached.wait(10).status == "succeeded"
    with pytest.raises(KeyError):
        p.job("job-unknown")


@pytest.mark.mvp(5)
def test_cancel_stops_work_and_keeps_committed_rows(p, tmp_path):
    t, _, pids = gated_table(p, tmp_path)
    job = p.run(t.y)
    wait_until(lambda: done_rows(p) >= 5 and pids.exists())
    job.cancel()
    assert job.wait(10).status == "cancelled"
    assert done_rows(p) >= 5
    wait_until(lambda: not any(alive(int(pid)) for pid in pids.read_text().split()))


COUNTS = ("rows_in", "done", "cached", "pending", "failed")
FIELDS = [("op", pa.string()), *[(c, pa.int64()) for c in COUNTS], ("throughput", pa.float64())]
PROGRESS = [*FIELDS, ("workers", pa.int64())]


@pytest.mark.mvp(5)
def test_progress_snapshot_counts_add_up(p, reopen, tmp_path):
    t, gate, _ = gated_table(p, tmp_path, n=20)
    job = p.run(t.y)
    wait_until(lambda: done_rows(p) >= 5)
    snapshot = job.progress()
    first = snapshot.to_pylist()
    gate.touch()
    assert job.wait(10).status == "succeeded"
    assert snapshot.to_pylist() == first
    final = job.progress().to_arrow()
    assert [(f.name, f.type) for f in final.schema] == PROGRESS
    for row in first + final.to_pylist():
        assert row["pending"] == max(0, row["rows_in"] - row["done"] - row["cached"] - row["failed"])
    [row] = final.to_pylist()
    assert row["op"] == "gated" and row["done"] == 20
    script = reopen + f"import json\nprint(json.dumps(p.job({job.id!r}).progress().to_pylist()))\n"
    [other] = json.loads(run_script(script, tmp_path / "attach"))
    assert {k: other[k] for k in COUNTS} == {k: row[k] for k in COUNTS}


@pytest.mark.mvp(3)
def test_logs_capture_stdout_stderr_and_logging_per_op(p, tmp_path):
    t, gate, _ = gated_table(p, tmp_path)
    quiet_op = fg.op(quiet)
    t["c"] = fg.op(chatty)(t.x)
    t["q"] = quiet_op(t.x)
    job = p.run(t.c, t.q).wait(10)
    assert job.status == "succeeded"
    chatty_lines = "\n".join(job.logs(op="chatty"))
    assert all(s in chatty_lines for s in ("out 7", "err 7", "log 7", "fd 7")) and "other" not in chatty_lines
    assert any("other 7" in line for line in job.logs(op=quiet_op))
    following = p.run(t.y).logs(follow=True)
    assert "waiting" in within(next, following)
    gate.touch()
    assert any("released" in line for line in within(list, following))


def git(repo: Path, *args: str) -> str:
    cmd = ["git", "-C", str(repo), "-c", "user.name=t", "-c", "user.email=t@example.com", *args]
    return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout.strip()


DOWNSTREAM = """
def triple(d: int) -> int:
    return d * 3

src = p.table("src")
src["e"] = fg.op(triple)(src.d)
print(p.run(src.e, name="labelled").wait(30).id)
"""


def test_jobs_record_code_inputs_and_targets(p, reopen, tmp_path):
    src = p.table("src", [{"id": "a", "x": 1}])
    src["d"] = fg.op(double)(src.x)
    assert p.run(src.d).wait(10).status == "succeeded"
    repo = tmp_path / "repo"
    git(tmp_path, "init", "-q", "repo")
    (repo / ".gitignore").write_text("script.py\n")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "init")
    script = reopen + textwrap.dedent(DOWNSTREAM)
    clean = run_script(script, repo).strip()
    (repo / "notes.txt").write_text("untracked\n")
    dirty = run_script(script, repo).strip()
    query = "SELECT * FROM fg.jobs WHERE id = ?"
    [first], [second] = (p.sql(query, [j]).to_pylist() for j in (clean, dirty))
    assert first["git_commit"] == second["git_commit"] == git(repo, "rev-parse", "HEAD")
    assert first["git_dirty_hash"] is None and second["git_dirty_hash"] is not None
    assert first["name"] == "labelled" and first["targets"]
    assert p.get(first["bundle"]).is_file()
    assert any(i["table"] == "src" for i in first["inputs"])


def test_planning_error_raises_before_any_job(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    with pytest.raises(ValueError, match="clash"):
        t["a"] = fg.op(double, name="clash")(t.x)
        t["b"] = fg.op(triple, name="clash")(t.x)
        p.run(t)
    assert p.sql("SELECT count(*) AS n FROM fg.jobs").to_pylist() == [{"n": 0}]


def test_recipe_conflict_between_running_jobs(p, tmp_path):
    t, gate, _ = gated_table(p, tmp_path)
    running = p.run(t.y)
    t["y"] = fg.op(triple)(t.x)
    with pytest.raises(fg.RecipeConflict):
        p.run(t.y)
    gate.touch()
    assert running.wait(10).status == "succeeded"


KILLED_CLIENT = """
import os
import time

def gated(x: int, gate: str, started: str) -> int:
    open(started, "a").close()
    while not os.path.exists(gate):
        time.sleep(0.01)
    return x

t = p.table("t", [{{"id": str(i), "x": i}} for i in range(10)])
t["y"] = fg.op(gated)(t.x, {gate!r}, {started!r})
job = p.run(t.y)
print(job.id, flush=True)
job.wait()
"""


@pytest.mark.embed_only
def test_jobs_of_a_killed_local_client_end_failed(store, tmp_path):
    reopen = f"import fieldgraph as fg\n\np = fg.project('killed', store={str(store)!r})\n"
    started = tmp_path / "started"
    gate = tmp_path / "gate"
    client = start_script(reopen + KILLED_CLIENT.format(gate=str(gate), started=str(started)), tmp_path / "c")
    try:
        job_id = within(client.stdout.readline).strip()
        wait_until(started.exists)
    finally:  # never leak the client, even when the test fails before the kill
        client.send_signal(signal.SIGKILL)
        client.wait(10)
        gate.touch()
    script = reopen + f"print(p.job({job_id!r}).wait(10).status)\n"
    assert run_script(script, tmp_path / "reopen").split() == ["failed"]
