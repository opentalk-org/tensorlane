"""Organizations, tokens, node policies and secrets on a cluster (MVP 2)."""

import json
import os
import socket
import ssl
import subprocess

import fieldgraph as fg
import pytest
from conftest import FG, wait_until

pytestmark = pytest.mark.cluster_only


def token(cluster, *flags: str) -> str:
    out = subprocess.run([FG, "token", "create", *flags, "--cluster", cluster.clients, "--json"],
                         env=cluster.env("owner"), capture_output=True, text=True, timeout=30)  # fmt: skip
    assert out.returncode == 0, out.stderr
    return json.loads(out.stdout)["secret"]


def as_(monkeypatch, cluster, secret: str, name: str) -> "fg.Project":
    monkeypatch.setenv("FG_TOKEN", secret)
    return fg.project(name, cluster=cluster.clients)


def env_var(x: int) -> str:
    return os.environ.get("ALLOWED", "") + "|" + os.environ.get("FORBIDDEN", "")


def creds(x: int) -> str:
    return " ".join(sorted(k for k in os.environ if k.startswith(("AWS_", "FG_STORE", "FG_TOKEN"))))


def sealed(x: int) -> str:
    value = fg.secret("api").value
    print("printed:", value)
    return value[::-1]


def test_org_tokens_keep_organizations_apart(cluster, monkeypatch):
    a = as_(monkeypatch, cluster, token(cluster, "--org", "acme"), "data")
    t = a.table("t", [{"id": "1", "x": 1}])
    t["y"] = fg.op(env_var)(t.x)
    job = a.run(t.y).wait(60)
    blob = a.sql("SELECT bundle FROM fg.jobs").to_pylist()[0]["bundle"]
    b = as_(monkeypatch, cluster, token(cluster, "--org", "other"), "data")
    for attempt in (
        lambda: b.sql("SELECT * FROM acme.data.t"),
        lambda: b.job(job.id).wait(1),
        lambda: b.get(blob),
    ):
        with pytest.raises(fg.PermissionDenied):
            attempt()
    assert b.sql("SELECT id FROM fg.jobs").to_pylist() == []


def test_fleet_tables_scope_by_token(cluster, monkeypatch):
    for org in ("acme", "other"):
        as_(monkeypatch, cluster, token(cluster, "--org", org), f"p{org}").table("t", [{"id": "1"}])
    owner = as_(monkeypatch, cluster, token(cluster, "--owner"), "o")
    assert {r["org"] for r in owner.sql("SELECT org FROM fg.projects").to_pylist()} >= {"acme", "other"}
    assert len(owner.sql("SELECT id FROM fg.nodes").to_pylist()) == 2
    acme = as_(monkeypatch, cluster, token(cluster, "--org", "acme"), "pacme")
    assert {r["org"] for r in acme.sql("SELECT org FROM fg.projects").to_pylist()} == {"acme"}


def test_sql_reads_other_projects_of_the_same_org(cluster, monkeypatch):
    secret = token(cluster, "--org", "acme")
    as_(monkeypatch, cluster, secret, "first").table("t", [{"id": "1", "x": 7}])
    second = as_(monkeypatch, cluster, secret, "second")
    assert second.sql("SELECT x FROM first.t").to_pylist() == [{"x": 7}]
    assert second.sql("SELECT x FROM acme.first.t").to_pylist() == [{"x": 7}]


def test_table_write_token_owns_the_table(cluster, monkeypatch):
    acme = token(cluster, "--org", "acme")
    t = as_(monkeypatch, cluster, acme, "shared").table("t", [{"id": "1", "x": 1}])
    t.append([{"id": "2", "x": 2}])
    again = as_(monkeypatch, cluster, token(cluster, "--org", "acme"), "shared")
    again.table("t").append([{"id": "3", "x": 3}])  # the owning org's other token
    other = as_(monkeypatch, cluster, token(cluster, "--org", "other"), "shared")
    with pytest.raises(fg.PermissionDenied):
        other.sql("SELECT * FROM acme.shared.t")
    assert again.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 3}]


def test_node_policy_decides_hosts_variables_and_op_versions(cluster, monkeypatch, tmp_path):
    policy = tmp_path / "policy.toml"
    policy.write_text('ops = ["env_var"]\nvariables = ["ALLOWED"]\n')
    cluster.signal("node-b", 9)
    node_token = token(cluster, "--node", "--policy", str(policy))
    env = cluster.env("node-b", FG_STORE=cluster.store, FG_TOKEN=node_token, ALLOWED="yes", FORBIDDEN="no")
    cluster.procs["node-b"] = subprocess.Popen([FG, "node", "--connect", cluster.nodes, "--policy", str(policy)],
                                               env=env)  # fmt: skip
    p = fg.project("pol", cluster=cluster.clients)
    wait_until(lambda: p.sql("SELECT id FROM fg.nodes WHERE alive AND id = 'node-b'").to_pylist(), deadline=30)
    t = p.table("t", [{"id": "1", "x": 1}])
    t["v"] = fg.op(env_var)(t.x)
    t["c"] = fg.op(creds)(t.x)
    p.worker("b", ops=["env_var", "creds"], hosts="node-b")
    job = p.run(t.v, t.c).wait(60)
    assert p.get(t.v) == ["yes|"]
    assert job.status == "failed"
    assert "policy" in p.sql(f"SELECT error FROM fg.jobs WHERE id = '{job.id}'").to_pylist()[0]["error"]


def test_data_port_answers_an_unauthenticated_peer_with_an_error_only(cluster):
    p = fg.project("d", cluster=cluster.clients)
    data = p.sql("SELECT data FROM fg.nodes WHERE data IS NOT NULL").to_pylist()
    host, port = data[0]["data"].rsplit(":", 1)
    context = ssl.create_default_context(cafile=os.environ["FG_CA"])
    context.check_hostname = False
    with socket.create_connection((host, int(port)), timeout=10) as raw:
        try:
            with context.wrap_socket(raw) as tls:
                tls.sendall(b"\x00" * 64)
                tls.settimeout(10)
                answer = tls.recv(4096)
        except (ssl.SSLError, ConnectionError):
            answer = b""
    assert b"row" not in answer  # no data, and no hang (the timeout above)


def test_revoked_token_cannot_connect(cluster, monkeypatch):
    out = subprocess.run([FG, "token", "create", "--org", "acme", "--cluster", cluster.clients, "--json"],
                         env=cluster.env("owner"), capture_output=True, text=True)  # fmt: skip
    made = json.loads(out.stdout)
    p = as_(monkeypatch, cluster, made["secret"], "r")
    p.table("t", [{"id": "1"}])
    revoke = subprocess.run([FG, "token", "revoke", made["id"], "--cluster", cluster.clients],
                            env=cluster.env("owner"), capture_output=True)  # fmt: skip
    assert revoke.returncode == 0
    with pytest.raises(fg.PermissionDenied):
        as_(monkeypatch, cluster, made["secret"], "r")
    owner = as_(monkeypatch, cluster, token(cluster, "--owner"), "r")
    assert owner.sql("SELECT count(*) AS n FROM acme.r.t").to_pylist() == [{"n": 1}]


def test_workers_get_no_node_cloud_credentials(p, cluster):
    t = p.table("t", [{"id": "1", "x": 1}])
    t["c"] = fg.op(creds)(t.x)
    assert p.run(t.c).wait(60).status == "succeeded"
    assert p.get(t.c) == [""]


def test_secrets_resolve_on_workers_and_stay_sealed(p, cluster):
    def secret_set(value: str) -> None:
        out = subprocess.run([FG, "secret", "set", "api", "--project", p.name, "--cluster", cluster.clients],
                             input=value, env=cluster.env("owner"), capture_output=True, text=True)  # fmt: skip
        assert out.returncode == 0, out.stderr

    secret_set("hunter2-value")
    t = p.table("t", [{"id": "1", "x": 1}])
    t["s"] = fg.op(sealed)(t.x)
    job = p.run(t.s).wait(60)
    assert job.status == "succeeded" and p.get(t.s) == ["eulav-2retnuh"]
    logs = "\n".join(r["line"] for r in p.sql("SELECT line FROM fg.logs").to_pylist())
    assert "printed: hunter2-value" in logs
    for f in cluster.root.rglob("*"):
        if f.is_file() and "logs" not in f.parts:
            assert b"hunter2-value" not in f.read_bytes(), f
    keys = p.sql("SELECT op_key FROM fg.ops WHERE name = 'sealed'").to_pylist()
    secret_set("rotated-value")
    assert p.sql("SELECT op_key FROM fg.ops WHERE name = 'sealed'").to_pylist() == keys


def test_unset_secret_fails_naming_it(p):
    t = p.table("t", [{"id": "1", "x": 1}])
    t["s"] = fg.op(sealed)(t.x)
    job = p.run(t.s).wait(60)
    assert job.status in ("failed", "partial")
    errors = p.sql("SELECT message FROM fg.errors").to_pylist() + p.sql("SELECT error FROM fg.jobs").to_pylist()
    assert any("api" in str(e) for e in errors)
