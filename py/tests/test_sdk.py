"""Client tests use the same local tl executable as interactive sessions."""

import os
from pathlib import Path
import shutil
import subprocess

import pytest

import tensorlane as tl


@pytest.fixture
def repo(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[2]
    binary = os.environ.get("TL_BIN") or root / "target/debug/tl"
    if not Path(binary).exists() and not shutil.which(str(binary)):
        subprocess.run(["cargo", "build", "--bin", "tl"], check=True, cwd=root)
    monkeypatch.setenv("TL_BIN", str(binary))
    monkeypatch.delenv("TL_STORE", raising=False)
    monkeypatch.delenv("TL_BRANCH", raising=False)
    path = tmp_path / "example"
    subprocess.run(["git", "init", "-q", path], check=True)
    subprocess.run([binary, "init"], cwd=path, check=True)
    return path


def test_run_rejects_removed_follow_option_before_launch(tmp_path):
    client = tl.Client(tmp_path, table="flow.tlane:records")
    with pytest.raises(TypeError, match="follow"):
        client.run(follow=True)


def test_sql_stream_with_positional_and_named_parameters(repo):
    client = tl.open(repo, store=".tensorlane", branch="main")
    assert client.sql("select $1 + 1 as n", [4]) == [{"n": 5}]
    unsafe = "don't break'; drop table test; --"
    assert list(client.iter_sql("select :key as value", {"key": unsafe})) == [{"value": unsafe}]
    assert client.sql("select 1 as n where false") == []


def test_query_failure_is_observable_and_client_recovers(repo, monkeypatch):
    monkeypatch.chdir(repo)
    with pytest.raises(tl.TensorlaneError) as err:
        tl.sql("drop table t")
    assert err.value.status != 0
    assert "SELECT" in str(err.value)
    assert tl.sql("select 40+2 as answer") == [{"answer": 42}]


def test_edits_require_bound_repo_relative_table(repo):
    client = tl.open(f"{repo}:pipeline.tlane:records")
    assert client.table == "pipeline.tlane:records"
    assert client.repo == repo
    with pytest.raises(ValueError):
        tl.open(f"{repo}:../pipeline.tlane:records")
    with pytest.raises(ValueError):
        tl.open(repo).append([{"id": 1}])


def pipeline(repo, language, python=None):
    if python is not None:
        (repo / "leaf.py").write_text(python)
    (repo / "flow.tlane").write_text(language)
    subprocess.run([os.environ["TL_BIN"], "check", "--codegen", "--update-lock"], cwd=repo, check=True)


def test_editable_table_roundtrip_and_reject_derived_edits(repo):
    pipeline(repo, """
type Entry {
  key id: str
  text: str
}
external records: Entry
let fixed = [1, 2]
""")
    address = f"{repo}:flow.tlane:records"
    client = tl.open(address)
    client.append([{"id": "a", "text": "first"}, {"id": "b", "text": "second"}])
    query = 'select id, text from "flow.tlane:records" order by id'
    assert client.sql(query) == [{"id": "a", "text": "first"}, {"id": "b", "text": "second"}]
    tl.upsert(address, {"id": "b", "text": "updated"})
    tl.delete(address, {"id": "a"})
    assert client.sql(query) == [{"id": "b", "text": "updated"}]
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        tl.append(address, {"id": "b", "text": "again"})
    with pytest.raises(tl.TensorlaneError, match="editable"):
        tl.open(f"{repo}:flow.tlane:fixed").append({"value": 2})


def test_detached_source_map_cache_and_git_identity(repo):
    pipeline(repo, """
from "leaf.py" import numbers, double
let samples = numbers(3)
let result = samples extend {
  score = double(samples.value)
}
""", """
from typing import Iterator

def numbers(n: int) -> Iterator[int]:
    yield from range(n)

def double(n: int) -> int:
    return n * 2
""")
    client = tl.open(f"{repo}:flow.tlane:result")
    plan = client.plan()
    assert plan["plan_hash"]
    queued = client.run(plan=plan["plan_hash"], message="SDK run", detach=True)
    assert queued["status"] == "queued"
    completed = client.wait(queued["run_id"], timeout="20s")
    assert completed["status"] == "succeeded"
    assert completed["run_message"] == "SDK run"
    assert client.status(queued["run_id"], workers=True)["status"] == "succeeded"
    assert client.sql('select score from "flow.tlane:result" order by score') == [
        {"score": 0}, {"score": 2}, {"score": 4}]
    again = client.run()
    assert again["git_sha"] != completed["git_sha"]
    assert client.plan(cache="REFRESH flow.tlane:result")["stages"]


def test_timeout_and_cancel_propagate_structured_wait_results(repo):
    pipeline(repo, """
from "leaf.py" import delay
let nums = [1, 2]
let blocked = nums extend {
  delayed = delay(nums.value)
}
""", """
import time
def delay(x: int) -> int:
    time.sleep(20)
    return x
""")
    client = tl.open(f"{repo}:flow.tlane:blocked")
    run_id = client.run(detach=True)["run_id"]
    with pytest.raises(tl.TensorlaneError) as timeout:
        client.wait(run_id, timeout="5ms")
    assert timeout.value.status == 2
    assert timeout.value.result["timed_out"] is True
    assert client.cancel(run_id)["cancelled"]
    with pytest.raises(tl.TensorlaneError) as cancelled:
        client.wait(run_id, timeout="5s")
    assert cancelled.value.status == 1
    assert cancelled.value.result["status"] == "cancelled"


@pytest.mark.parametrize("deterministic", [False, True])
def test_actor_state_recorded_calls_and_deterministic_cache(repo, deterministic):
    import json

    prefix = "deterministic " if deterministic else ""
    pipeline(repo, f"""
from "leaf.py" import Counter
{prefix}actor counter = Counter(base=3)
let data = [1,2,3]
let totals = counter(data.value)
tune totals {{ concurrency = 1 }}
""", """
class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    client = tl.open(f"{repo}:flow.tlane:totals")
    job = client.run()
    assert job["status"] == "succeeded"
    scores = client.sql('select value from "flow.tlane:totals" order by _pos')
    assert scores == [{"value": 4}, {"value": 6}, {"value": 9}]
    store = repo / ".tensorlane"
    manifest = json.loads((store / "commits" / (job["commit"] + ".json")).read_text())
    entries = [v for node in manifest["nodes"].values() for k, v in node["checkpoints"].items()
               if k.startswith("actor:")]
    assert sorted(e["position"] for e in entries) == [0, 1, 2]
    assert all((store / "blobs/objects" / e["state"]).is_file() for e in entries)
    plan = client.plan()
    assert ("NonDeterministicActor" in json.dumps(plan)) == (not deterministic)
    assert any("Actor" in stage["work"] for stage in plan["stages"]) == (not deterministic)


def test_changed_deterministic_actor_replays_prefix_instead_of_skipping_cached_rows(repo):
    pipeline(repo, """
from "leaf.py" import Sum
type Entry {
  key id: str
  amount: int
}
deterministic actor total = Sum(base=0)
external entries: Entry
let sums = total(entries.amount)
""", """
class Sum:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, amount: int) -> int:
        self.counter += amount
        return self.counter
""")
    table = tl.open(f"{repo}:flow.tlane:entries")
    sums = tl.open(f"{repo}:flow.tlane:sums")
    table.append({"id": "a", "amount": 4})
    sums.run()
    table.append({"id": "b", "amount": 9})
    sums.run()
    assert sums.sql('select value from "flow.tlane:sums" order by _pos') == [
        {"value": 4}, {"value": 13}]


def test_plan_is_read_only_and_resolves_sdk_options(repo):
    client = tl.open(f"{repo}:pipeline.tlane:samples", branch="experiment")
    preview = client.plan()
    assert preview["branch"] == "experiment"
    assert preview["seed"] is None
    assert preview["plan_hash"] == client.plan("pipeline.tlane", "samples")["plan_hash"]
    refreshed = client.plan(cache="REFRESH pipeline.tlane:samples WHERE _pos = 1")
    assert refreshed["plan_hash"] != preview["plan_hash"]
    assert refreshed["nodes"][0]["reasons"] == ["RefreshSlice"]
    with pytest.raises(tl.TensorlaneError, match="VersionGone"):
        client.plan(from_="missing")
    assert client.plan() == preview
    assert not subprocess.check_output(["git", "for-each-ref"], cwd=repo)
