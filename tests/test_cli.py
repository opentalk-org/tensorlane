"""The basic `fg` CLI (docs/contract/cli.md): sql formats, wait, locations, secrets, workers, stores,
tokens and `fg node --check`."""

import csv
import io
import json
import os
import subprocess

import pytest
from conftest import FG, wait_until

import fieldgraph as fg


def run(*args: str, env: dict | None = None, stdin: str | None = None) -> subprocess.CompletedProcess:
    return subprocess.run(
        [FG, *args],
        env={**os.environ, **(env or {})},
        input=stdin,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def at(p, request) -> list[str]:
    """The location flags that reach `p`."""
    if "cluster" in request.fixturenames:
        return ["--project", p.name, "--cluster", request.getfixturevalue("cluster").clients]
    return ["--project", p.name, "--store", str(request.getfixturevalue("store"))]


def double(x: int) -> int:
    return 2 * x


def fails(x: int) -> int:
    raise ValueError("no")


def test_fg_sql_formats_table_csv_json(p, request):
    p.table("t", [{"id": "a", "x": 1, "s": None}, {"id": "b", "x": 2, "s": "z"}])
    q = "SELECT x, s FROM t ORDER BY x"
    want = p.sql(q).to_pylist()
    as_json = run("sql", q, *at(p, request), env={"FG_SQL_FORMAT": "json"})
    assert as_json.returncode == 0, as_json.stderr
    lines = [json.loads(line) for line in as_json.stdout.splitlines()]
    assert lines == want and "s" in lines[0]  # null keys stay
    as_csv = run("sql", q, *at(p, request), env={"FG_SQL_FORMAT": "csv"})
    got = list(csv.DictReader(io.StringIO(as_csv.stdout)))
    assert [(r["x"], r["s"]) for r in got] == [("1", ""), ("2", "z")]
    table = run("sql", q, *at(p, request))
    assert table.returncode == 0 and "x" in table.stdout.splitlines()[0] and "z" in table.stdout
    bad = run("sql", q, *at(p, request), env={"FG_SQL_FORMAT": "yaml"})
    assert bad.returncode != 0 and "FG_SQL_FORMAT" in bad.stderr


def test_fg_wait_prints_json_and_exits_by_outcome(p, request):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["y"] = fg.op(double)(t.x)
    ok = p.run(t.y)
    out = run("wait", ok.id, *at(p, request), "--timeout", "60")
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == {"job": ok.id, "status": "succeeded", "error": None}
    t["z"] = fg.op(fails)(t.x)
    bad = p.run(t.z)
    out = run("wait", bad.id, *at(p, request), "--timeout", "60")
    assert out.returncode in (1, 3) and json.loads(out.stdout)["status"] in ("failed", "partial")
    slow = p.table("u", [{"id": "a", "x": 1}])
    slow["y"] = fg.op(double)(slow.x)
    job = p.run(slow.y)
    out = run("wait", job.id, *at(p, request), "--timeout", "0")
    assert out.returncode in (0, 2)
    assert json.loads(out.stdout)["status"] in ("succeeded", "running", "queued")


def test_location_flags_and_env_defaults(p, request, store):
    no_project = run("sql", "SELECT 1")
    assert no_project.returncode != 0 and "--project" in no_project.stderr
    p.table("t", [{"id": "a", "x": 1}])
    by_env = run(
        "sql",
        "SELECT count(*) AS n FROM t",
        *at(p, request)[2:],
        env={"FG_PROJECT": p.name, "FG_SQL_FORMAT": "json"},
    )
    assert json.loads(by_env.stdout) == {"n": 1}
    if "cluster" not in request.fixturenames:
        wrong = {"FG_STORE": str(store.parent / "elsewhere"), "FG_SQL_FORMAT": "json"}
        beats = run(
            "sql", "SELECT count(*) AS n FROM t", "--project", p.name, "--store", str(store), env=wrong
        )
        assert json.loads(beats.stdout) == {"n": 1}
    both = run("wait", "j", "--project", p.name, "--store", str(store), "--cluster", "127.0.0.1:1")
    assert both.returncode != 0 and "cannot be used with" in both.stderr


def test_fg_secret_set_reads_stdin_and_rm_removes(p, request):
    value = "s3cr3t-value-123"
    out = run("secret", "set", "api", *at(p, request), stdin=value + "\n")
    assert out.returncode == 0, out.stderr
    assert value not in out.stdout + out.stderr
    assert run("secret", "rm", "api", *at(p, request)).returncode == 0
    gone = run("secret", "rm", "api", *at(p, request))
    assert gone.returncode != 0 and "api" in gone.stderr


@pytest.mark.cluster_only
def test_fg_worker_start_and_stop(p, cluster):
    secret = cluster.token("--node")["secret"]  # the cluster now needs tokens: commands present the owner's
    env = cluster.env("hand", FG_TOKEN=secret)
    proc = subprocess.Popen([FG, "worker", "start", "hand", "--connect", cluster.nodes], env=env)
    cluster.procs["hand"] = proc
    wait_until(
        lambda: p.sql("SELECT name FROM fg.workers WHERE name = 'hand' AND alive").to_pylist(), deadline=30
    )
    t = p.table("t", [{"id": str(i), "x": i} for i in range(400)])
    t["y"] = fg.op(double)(t.x)
    p.worker("hand", ops=["double"])
    job = p.run(t.y)
    owner = {"FG_TOKEN": cluster.owner["secret"]}
    held = run("worker", "stop", "hand", "--cluster", cluster.clients, "--project", p.name, env=owner)
    assert held.returncode != 0 and "held" in held.stderr
    job.wait(60)
    stop = run("worker", "stop", "hand", "--cluster", cluster.clients, "--project", p.name, env=owner)
    assert stop.returncode == 0, stop.stderr
    proc.wait(timeout=30)


def test_fg_store_set_ls_unset(p, request):
    target = "s3://bucket/prefix"
    out = run(
        "store",
        "set",
        target,
        "--endpoint",
        "http://127.0.0.1:9",
        "--access-key",
        "AK",
        "--secret-key-stdin",
        "--allow-http",
        *at(p, request),
        stdin="SK-secret\n",
    )
    assert out.returncode == 0, out.stderr
    listed = run("store", "ls", *at(p, request))
    entries = json.loads(listed.stdout)
    assert [e["target"] for e in entries] == [target]
    assert "SK-secret" not in listed.stdout
    assert run("store", "unset", target, *at(p, request)).returncode == 0
    assert json.loads(run("store", "ls", *at(p, request)).stdout) == []


@pytest.mark.parametrize(
    "flags, ok",
    [
        ([], True),
        (["--node"], True),
        (["--owner"], True),
        (["--org", "acme"], True),
        (["--node", "--owner"], False),
        (["--hosts", "gpu-*"], False),  # hosts only on node tokens
        (["--owner", "--org", "acme"], False),
        (["--node", "--policy", "/no/such/policy.toml"], False),
    ],
)
def test_fg_token_create_and_revoke_validate_grants(p, request, flags, ok):
    env = None
    if "cluster" in request.fixturenames:  # once a cluster has tokens, the owner's manages them
        cluster = request.getfixturevalue("cluster")
        cluster.token()  # makes the owner token first
        env = {"FG_TOKEN": cluster.owner["secret"]}
    out = run("token", "create", *flags, *at(p, request), "--json", env=env)
    assert (out.returncode == 0) == ok, out.stderr
    if ok:
        token = json.loads(out.stdout)
        assert run("token", "revoke", token["id"], *at(p, request), env=env).returncode == 0
        assert run("token", "revoke", token["id"], *at(p, request), env=env).returncode != 0


def test_fg_node_check_exits_1_when_dependencies_are_missing(tmp_path):
    empty = tmp_path / "bin"
    empty.mkdir()
    out = run("node", "--check", env={"PATH": str(empty)})
    assert out.returncode == 1
    assert any(line.startswith("missing: ") for line in out.stdout.splitlines())
    assert "uv" in out.stdout
