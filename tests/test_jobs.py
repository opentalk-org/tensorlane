import os
import signal
import subprocess
import textwrap
import time
from pathlib import Path

import pytest
from conftest import run_script, start_script, wait_until, within

import fieldgraph as fg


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


def packs(store) -> int:
    return len(list(Path(store).rglob("*.pack")))


@pytest.mark.embed_only
def test_bundle_is_uploaded_once_and_resent_when_missing(p, store, tmp_path):
    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait(30).status == "succeeded"
    uploaded = packs(store)
    t["z"] = fg.op(double)(t.x)
    assert p.run(t.z).wait(30).status == "succeeded"
    assert packs(store) == uploaded, "an unchanged project uploads no bundle"
    q = fg.project("elsewhere", store=str(tmp_path / "elsewhere"))  # a store that never got it: BundleMissing
    u = q.table("u", [{"id": "a", "x": 2}])
    u["y"] = fg.op(double)(u.x)
    assert q.run(u.y).wait(30).status == "succeeded"
    assert q.get(u.y) == [4] and packs(tmp_path / "elsewhere") == 1, "uploaded once more"


def test_oversized_project_directory_fails_naming_it(p, reopen, tmp_path):
    project = tmp_path / "big"
    project.mkdir()
    padding = "#" * (65 << 20)  # over the 64 MiB bundle limit
    (project / "bigmod.py").write_text(f"def f(x: int) -> int:\n    return x\n\n{padding}\n")
    script = reopen + textwrap.dedent("""\
        import sys
        sys.path.insert(0, ".")
        import bigmod
        t = p.table("t", [{"id": "a", "x": 1}])
        t["y"] = fg.op(bigmod.f)(t.x)
        try:
            p.run(t.y)
        except ValueError as e:
            print("refused:", e)
        """)
    out = run_script(script, project)
    assert out.startswith("refused:") and str(project) in out, out
    assert p.sql("SELECT count(*) AS n FROM fg.jobs").to_pylist() == [{"n": 0}], "nothing was submitted"
