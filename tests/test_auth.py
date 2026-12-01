"""Organizations, tokens, node policies and secrets on a cluster (MVP 2)."""

import json
import os
import secrets
import socket
import ssl
import subprocess
from pathlib import Path

import pytest
from conftest import FG, wait_until

import fieldgraph as fg

pytestmark = pytest.mark.cluster_only


def token(cluster, *flags: str) -> str:
    return cluster.token(*flags)["secret"]  # the cluster's first token is its owner's


def as_(monkeypatch, cluster, secret: str, name: str) -> "fg.Project":
    monkeypatch.setenv("FG_TOKEN", secret)
    return fg.project(name, cluster=cluster.clients)


def env_var(x: int) -> str:
    return os.environ.get("ALLOWED", "") + "|" + os.environ.get("FORBIDDEN", "")


def creds(x: int) -> str:
    return " ".join(sorted(k for k in os.environ if k.startswith(("AWS_", "FG_STORE", "FG_TOKEN"))))


def sealed(x: int, value: str) -> str:
    print("printed:", value[::-1])  # the op's own output, never the secret
    return value[::-1]


def listening(pid: int) -> list[int]:
    """The TCP ports process `pid` listens on."""
    inodes = {os.readlink(f"/proc/{pid}/fd/{fd}") for fd in os.listdir(f"/proc/{pid}/fd")}
    ports = []
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        for line in Path(table).read_text().splitlines()[1:]:
            f = line.split()
            if f[3] == "0A" and f"socket:[{f[9]}]" in inodes:
                ports.append(int(f[1].rsplit(":", 1)[1], 16))
    return ports


def test_org_tokens_keep_organizations_apart(cluster, monkeypatch):
    a = as_(monkeypatch, cluster, token(cluster, "--org", "acme"), "data")
    t = a.table("t", [{"id": "1", "x": 1}])
    t["y"] = fg.op(env_var)(t.x)
    job = a.run(t.y).wait(60)
    blob = a.sql("SELECT bundle FROM fg.jobs").to_pylist()[0]["bundle"]
    b = as_(monkeypatch, cluster, token(cluster, "--org", "other"), "data")
    with pytest.raises(fg.PermissionDenied):
        b.sql("SELECT * FROM acme.data.t").to_pylist()
    # b's "data" is its organization's own project: a's job and blobs do not exist in it.
    for attempt in (lambda: b.job(job.id).wait(1), lambda: b.get(blob)):
        with pytest.raises(KeyError, match="not found"):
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
        other.sql("SELECT * FROM acme.shared.t").to_pylist()
    assert again.sql("SELECT count(*) AS n FROM t").to_pylist() == [{"n": 3}]


def test_node_policy_decides_hosts_variables_and_op_versions(cluster, monkeypatch, tmp_path, capsys):
    policy = tmp_path / "policy.toml"
    policy.write_text(json.dumps({"ops": ["env_var"], "env": ["ALLOWED"]}))
    cluster.signal("node-b", 9)
    node_token = token(cluster, "--node", "--policy", str(policy))
    env = cluster.env("node-b", FG_STORE=cluster.store, FG_TOKEN=node_token, ALLOWED="yes", FORBIDDEN="no")
    cluster.procs["node-b"] = subprocess.Popen(
        [FG, "node", "--connect", cluster.nodes, "--policy", str(policy)], env=env
    )
    p = as_(monkeypatch, cluster, cluster.owner["secret"], "pol")  # the cluster now has tokens
    wait_until(
        lambda: p.sql("SELECT id FROM fg.nodes WHERE alive AND id = 'node-b'").to_pylist(), deadline=30
    )
    t = p.table("t", [{"id": "1", "x": 1}])
    t["v"] = fg.op(env_var)(t.x)
    t["c"] = fg.op(creds)(t.x)
    p.worker("b", ops=["env_var", "creds"], hosts="node-b")
    job = p.run(t.v, t.c).wait(60)
    assert p.get(t.v) == ["yes|"]
    assert job.status == "failed"
    assert "policy" in capsys.readouterr().err  # Job.wait prints why the job failed


def test_data_port_answers_an_unauthenticated_peer_with_an_error_only(cluster):
    host, port = "127.0.0.1", listening(cluster.procs["node-a"].pid)[0]  # a node's only listener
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
    # The name in a node's data port certificate is no token: it joins nothing without the cert.
    with context.wrap_socket(socket.create_connection((host, int(port)), timeout=10)) as tls:
        [[(_, name)]] = [f for f in tls.getpeercert()["subject"] if f[0][0] == "commonName"]
    cluster.token()  # the cluster now needs tokens
    env = cluster.env("node-z", FG_STORE=cluster.store, FG_TOKEN=name)
    argv = [FG, "node", "--connect", cluster.nodes]
    joined = subprocess.run(argv, env=env, capture_output=True, text=True, timeout=30, check=False)
    assert joined.returncode != 0 and "permission denied" in joined.stderr, joined.stderr


def test_revoked_token_cannot_connect(cluster, monkeypatch):
    made = cluster.token("--org", "acme")
    p = as_(monkeypatch, cluster, made["secret"], "r")
    p.table("t", [{"id": "1"}])
    revoke = subprocess.run(
        [FG, "token", "revoke", made["id"], "--cluster", cluster.clients],
        env=cluster.env("owner"),
        capture_output=True,
        check=False,
    )
    assert revoke.returncode == 0
    with pytest.raises(fg.PermissionDenied):
        as_(monkeypatch, cluster, made["secret"], "r")
    owner = as_(monkeypatch, cluster, token(cluster, "--owner"), "r")
    assert owner.sql("SELECT count(*) AS n FROM acme.r.t").to_pylist() == [{"n": 1}]


def test_only_an_owner_mints_tokens_join_uris_and_updates(cluster):
    client = cluster.token("--org", "acme")  # the first call also makes the owner's token
    env = {
        **cluster.env("client"),
        "FG_TOKEN": client["secret"],
        "FG_CLUSTER": cluster.clients,
        "FG_PROJECT": "r",
    }
    for args in (["token", "create", "--org", "acme"], ["cluster", "token"], ["update", "latest"]):
        out = subprocess.run([FG, *args], env=env, capture_output=True, text=True, timeout=30, check=False)
        assert out.returncode != 0 and "may not" in out.stderr, (args, out.stderr)
    owner = {**cluster.env("owner"), "FG_CLUSTER": cluster.clients, "FG_PROJECT": "r"}
    out = subprocess.run(
        [FG, "cluster", "token"], env=owner, capture_output=True, text=True, timeout=30, check=False
    )
    assert out.returncode == 0 and out.stdout.startswith("fg-join:"), out.stderr


def test_workers_get_no_node_cloud_credentials(p, cluster):
    t = p.table("t", [{"id": "1", "x": 1}])
    t["c"] = fg.op(creds)(t.x)
    assert p.run(t.c).wait(60).status == "succeeded"
    assert p.get(t.c) == [""]


@pytest.fixture
def set_secret(p, cluster):
    """Sets secret `api` of `p` to a new value made at run time (so no source file holds it); returns it."""

    def set_() -> str:
        value = f"hunter2-{secrets.token_hex(8)}"
        out = subprocess.run(
            [FG, "secret", "set", "api", "--project", p.name, "--cluster", cluster.clients],
            input=value,
            env=cluster.env("owner"),
            capture_output=True,
            text=True,
            check=False,
        )
        assert out.returncode == 0, out.stderr
        return value

    return set_


def test_secrets_resolve_on_workers_and_stay_sealed(p, cluster, set_secret):
    value = set_secret()
    t = p.table("t", [{"id": "1", "x": 1}])
    t["s"] = fg.op(sealed)(t.x, fg.secret("api"))
    job = p.run(t.s).wait(60)
    assert job.status == "succeeded" and p.get(t.s) == [value[::-1]]
    logs = "\n".join(r["line"] for r in p.sql("SELECT line FROM fg.logs").to_pylist())
    assert f"printed: {value[::-1]}" in logs
    for f in cluster.root.rglob("*"):  # stores, catalogs, caches and logs
        if f.is_file():
            assert value.encode() not in f.read_bytes(), f
    keys = p.sql("SELECT op_key FROM fg.ops WHERE name = 'sealed'").to_pylist()
    set_secret()
    assert p.sql("SELECT op_key FROM fg.ops WHERE name = 'sealed'").to_pylist() == keys


def test_unset_secret_fails_naming_it(p):
    t = p.table("t", [{"id": "1", "x": 1}])
    t["s"] = fg.op(sealed)(t.x, fg.secret("api"))
    with pytest.raises(ValueError, match='secret "api" is not set'):  # the run's preflight
        p.run(t.s)
