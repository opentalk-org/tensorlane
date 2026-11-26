"""Shared clusters (design §6): tokens and the project boundary, mutual TLS bound to node
tokens, host policies, per-project secrets and processes, client-owned stores, and hosted
training. Each test starts its own `fg server` and `fg node` processes on this machine."""

import contextlib
import json
import os
import pathlib
import socket
import ssl
import struct
import subprocess
import sys
import textwrap
import uuid

import pytest

import fieldgraph as fg
from conftest import FG, Cluster, Proc, rows, wait_for


@pytest.fixture
def cluster(tmp_path):
    c = Cluster(tmp_path / "cluster")
    yield c
    c.close()


def token(cluster, *args):
    """`fg token create ...` on the coordinator's machine; the printed token."""
    out = subprocess.run(
        [str(FG), "token", "create", *args], env=cluster.base, capture_output=True, text=True
    )
    assert out.returncode == 0, out.stderr
    return out.stdout.strip()


def client(cluster, monkeypatch, name, tok, **kw):
    monkeypatch.setenv("FG_CA", cluster.ca)
    if tok is None:
        monkeypatch.delenv("FG_TOKEN", raising=False)
    else:
        monkeypatch.setenv("FG_TOKEN", tok)
    return fg.project(name, cluster=cluster.address, **kw)


def write(path: pathlib.Path, source: str) -> pathlib.Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(source))
    return path


def fresh_module(monkeypatch, directory: pathlib.Path, name: str):
    """Import `name` from `directory` (dropping an earlier import of it)."""
    monkeypatch.syspath_prepend(str(directory))
    sys.modules.pop(name, None)
    import importlib

    importlib.invalidate_caches()
    return importlib.import_module(name)


OPS = """
    import os
    from pathlib import Path

    def where(x: int) -> str:
        return os.environ.get("FG_HOST_ID", "") + ":" + str(os.getpid())

    def blob(x: int) -> Path:
        p = Path(os.environ.get("TMPDIR", "/tmp")) / f"fg-auth-{os.getpid()}-{x}.txt"
        p.write_text(f"payload {x}")
        return p

    def secret_of(x: int, value: str) -> str:
        return value

    def gated(x: int, gate: str) -> int:
        import fcntl

        with open(gate) as f:
            fcntl.flock(f, fcntl.LOCK_SH)
        return x
"""


@contextlib.contextmanager
def gated_job(p, m, gate: pathlib.Path):
    """A job of `p` whose op waits while the block runs."""
    import fcntl

    gate.write_text("")
    t = p.table("gated", [{"id": str(i), "x": i} for i in range(4)])
    t["y"] = fg.op(m.gated)(t.x, gate=str(gate))
    with open(gate) as held:
        fcntl.flock(held, fcntl.LOCK_EX)
        job = p.run(t.y)
        yield job
    assert job.wait(120).status == "succeeded", job._error


def leased(p, job):
    """The hosts holding a lease of `job`, as `p` sees them in fg.nodes."""
    nodes = rows(p, "SELECT host, leases FROM fg.nodes")
    return {n["host"] for n in nodes for lease in n["leases"] if lease["job"] == job.id}


def test_fleet_tables_show_every_project_and_node_of_a_cluster_without_tokens(cluster, monkeypatch, tmp_path):
    cluster.node("h1", ["cpu"])
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
    a, b = client(cluster, monkeypatch, "aa", None), client(cluster, monkeypatch, "bb", None)
    b.table("nums", [{"id": "a", "x": 1}])
    for p in (a, b):
        got = {r["name"]: r for r in rows(p, "SELECT name, store, created, opened FROM fg.projects")}
        assert set(got) == {"aa", "bb"}
        assert got["bb"]["store"].endswith("/bb") and got["bb"]["created"] and got["bb"]["opened"]
        assert {r["_id"] for r in rows(p, "SELECT _id FROM fg.projects")} == {"local.aa", "local.bb"}
    with gated_job(a, m, tmp_path / "gate") as job:
        assert wait_for(lambda: leased(b, job), what="a lease of the job") == {"h1"}
        [node] = rows(b, "SELECT id, host, labels, cpu, memory, budget, alive, leases FROM fg.nodes")
        assert node["host"] == "h1" and node["labels"] == ["cpu"] and node["alive"]
        assert node["cpu"] >= 1 and node["budget"] == "1024.0 GB" and node["memory"].endswith(" GB")
        assert {(lease["project"], lease["job"]) for lease in node["leases"]} >= {("aa", job.id)}
        assert node["id"].startswith("node-h1-")
    wait_for(lambda: not leased(b, job), what="a finished job holding no lease")


def test_fleet_tables_show_an_org_token_its_org_and_the_nodes_serving_it(cluster, monkeypatch, tmp_path):
    # An operator node runs process workers only within a policy; this one accepts no op.
    none = write(tmp_path / "none.json", json.dumps({"ops": {}}))
    cluster.node(
        "shared",
        [],
        ["--policy", str(none)],
        FG_TOKEN=token(cluster, "--node", "--hosts", "cpu", "--policy", str(none)),
    )
    cluster.node("qonly", [], FG_TOKEN=token(cluster, "--node", "--org", "qq", "--hosts", "q"))
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
    p = client(cluster, monkeypatch, "pp", token(cluster, "--org", "pp"))
    q = client(cluster, monkeypatch, "qq", token(cluster, "--org", "qq"))
    owner_tok = token(cluster, "--owner")
    p.table("nums", [{"id": "a", "x": 1}])
    with gated_job(q, m, tmp_path / "gate") as job:
        assert wait_for(lambda: leased(q, job), what="a lease of the job") <= {"shared", "qonly"}
        assert rows(p, "SELECT name, org FROM fg.projects") == [{"name": "pp", "org": "pp"}]
        assert {r["name"] for r in rows(q, "SELECT name FROM fg.projects")} == {"qq"}
        assert {r["host"] for r in rows(p, "SELECT host FROM fg.nodes")} == {"shared"}
        assert {r["host"] for r in rows(q, "SELECT host FROM fg.nodes")} == {"shared", "qonly"}
        assert not leased(p, job), "pp sees no lease of qq's job"
        assert not rows(p, "SELECT job FROM fg.edges WHERE job = ?", [job.id])
        # The owner names the organization; each open of qq, which two nodes serve, takes a
        # data connection to one of them.
        with pytest.raises(Exception, match='"<org>.qq"'):
            client(cluster, monkeypatch, "qq", owner_tok)
        for _ in range(4):
            owner = client(cluster, monkeypatch, "qq.qq", owner_tok)
            assert {r["name"] for r in rows(owner, "SELECT name FROM fg.projects")} == {"pp", "qq"}
            assert {r["host"] for r in rows(owner, "SELECT host FROM fg.nodes")} == {"shared", "qonly"}
            assert leased(owner, job) and leased(owner, job) <= {"shared", "qonly"}, "it sees qq's leases"
    with pytest.raises(Exception, match="--owner takes no other option"):
        token(cluster, "--owner", "--org", "pp")


def test_org_tokens_keep_organizations_apart(cluster, monkeypatch, tmp_path):
    node_tok = token(cluster, "--node", "--org", "pp", "--hosts", "cpu")
    cluster.node("h1", ["ignored"], FG_TOKEN=node_tok)
    cluster.node("h2", [], FG_TOKEN=token(cluster, "--node", "--org", "qq", "--hosts", "cpu"))
    tp, tq = token(cluster, "--org", "pp"), token(cluster, "--org", "qq")
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
    blob = fg.op(m.blob)

    p = client(cluster, monkeypatch, "pp", tp)
    t = p.table("files", [{"id": "a", "x": 1}])
    t["f"] = blob(t.x)
    job = p.run(t.f).wait(120)
    assert job.status == "succeeded"
    h = rows(p, "SELECT f FROM files")[0]["f"]
    assert pathlib.Path(p.get(h)).read_text() == "payload 1"

    # Q's token: P's organization, its projects, tables, jobs and blobs are out of reach.
    # A project named "pp" under Q's token is Q's own.
    q = client(cluster, monkeypatch, "qq", tq)
    with pytest.raises(fg.PermissionDenied):
        client(cluster, monkeypatch, "pp.pp", tq).sql("SELECT 1 AS one").to_pylist()
    with pytest.raises(Exception, match="files"):
        client(cluster, monkeypatch, "pp", tq).sql("SELECT * FROM files").to_pylist()
    with pytest.raises(Exception, match="files"):
        q.sql("SELECT * FROM files").to_pylist()
    qt = q.table("nums", [{"id": "b", "x": 2}])
    qt["w"] = fg.op(m.where)(qt.x)
    qjob = q.run(qt.w).wait(120)
    assert {r["id"] for r in rows(q, "SELECT id FROM fg.jobs")} == {qjob.id}
    assert {(r["org"], r["name"]) for r in rows(q, "SELECT org, name FROM fg.projects")} == {
        ("qq", "qq"),
        ("qq", "pp"),
    }, "every project of its organization, none of another's"
    with pytest.raises(fg.PermissionDenied) as foreign:
        q.get(h)
    with pytest.raises(fg.PermissionDenied) as nowhere:
        q.get("0" * 64)
    # The same answer for P's blob as for one that exists nowhere.
    assert str(foreign.value).replace(h, "<h>") == str(nowhere.value).replace("0" * 64, "<h>")
    with pytest.raises(fg.PermissionDenied):
        q.job(job.id)

    # Without a token, a cluster that has tokens refuses even its own machine.
    with pytest.raises(fg.PermissionDenied):
        client(cluster, monkeypatch, "pp", None).sql("SELECT 1 AS one").to_pylist()
    with pytest.raises(fg.PermissionDenied):
        client(cluster, monkeypatch, "pp", node_tok).sql("SELECT 1 AS one").to_pylist()


def test_a_node_token_serves_one_project_with_its_labels(cluster, monkeypatch, tmp_path):
    n = cluster.node("box", ["from-env"], FG_TOKEN=token(cluster, "--node", "--org", "pp", "--hosts", "gpu"))
    assert n.line("fg node ").endswith("labels gpu")
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
    where = fg.op(m.where)

    p = client(cluster, monkeypatch, "pp", token(cluster, "--org", "pp"))
    t = p.table("nums", [{"id": "a", "x": 1}])
    t["w"] = where(t.x)
    p.worker("g", ops=[where], hosts="gpu")
    assert p.run(t.w).wait(120).status == "succeeded"
    assert rows(p, "SELECT w FROM nums")[0]["w"].startswith("box:")

    # Uploads run on a node runtime too, and none serves project qq.
    q = client(cluster, monkeypatch, "qq", token(cluster, "--org", "qq"))
    with pytest.raises(Exception, match="no node runtime serving project"):
        q.table("nums", [{"id": "a", "x": 1}])


def test_a_node_runs_each_project_of_its_organization_in_its_own_processes(cluster, monkeypatch, tmp_path):
    cluster.node("shared", ["cpu"], FG_TOKEN=token(cluster, "--node", "--org", "aa", "--hosts", "cpu"))
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
    tp = tq = token(cluster, "--org", "aa")

    # P's secret, set over stdin under P's token.
    env = {
        **cluster.base,
        "FG_CLUSTER": cluster.address,
        "FG_TOKEN": tp,
        "FG_PROJECT": "pp",
        "FG_CA": cluster.ca,
    }
    subprocess.run([str(FG), "secret", "set", "NAME"], input="s3cr3t\n", env=env, check=True, text=True)

    out = {}
    for name, tok in (("pp", tp), ("qq", tq)):
        p = client(cluster, monkeypatch, name, tok)
        t = p.table("nums", [{"id": "a", "x": 1}])
        t["w"] = fg.op(m.where)(t.x)
        t["s"] = fg.op(m.secret_of)(t.x, value=fg.secret("NAME"))
        job = p.run(t.w, t.s).wait(120)
        out[name] = (rows(p, "SELECT w, s FROM nums")[0], job)
        out[name + "_workers"] = {r["process"] for r in rows(p, "SELECT process FROM fg.workers")}
    assert out["pp"][0]["s"] == "s3cr3t"
    assert out["pp"][0]["w"].split(":")[1] != out["qq"][0]["w"].split(":")[1], (
        "a process served both projects"
    )
    assert not out["pp_workers"] & out["qq_workers"]
    caches = {d.name for d in (cluster.tmp).glob("node-shared-*/cache/*")}
    assert {"aa.pp", "aa.qq"} <= caches, caches
    # Q cannot resolve P's secret.
    q = client(cluster, monkeypatch, "qq", tq)
    assert out["qq"][0]["s"] is None
    assert any("NAME" in r["message"] for r in rows(q, "SELECT message FROM fg.errors"))


def test_node_certificates_are_bound_to_their_token(cluster, monkeypatch, tmp_path):
    ta, tb = (token(cluster, "--node", "--org", "x", "--hosts", h) for h in "ab")
    a = cluster.node("a", [], FG_TOKEN=ta)
    peers = a.line("fg node ").split("peers to ")[1].split(",")[0]
    a.kill()
    stolen = next(pathlib.Path(cluster.tmp).glob("node-a-*"))
    assert (stolen / "identity.json").exists()

    # Node B presents A's certificate with its own token: refused.
    b = Proc(
        [str(FG), "node", "--connect", cluster.address],
        {**cluster.base, "FG_TOKEN": tb, "FG_HOST_ID": "b", "FG_NODE_DIR": str(stolen)},
    )
    wait_for(lambda: b.p.poll() is not None, 60, "the node with a foreign certificate to exit")
    assert any("not issued to this token" in ln for ln in b.lines), b.lines

    assert peers


def raw_hello(addr: str, ca: str, role: str, tok: str | None) -> tuple[bytes, list[dict]]:
    """Dial a data port over TLS without a client certificate and send one `Hello`: the raw
    bytes that come back until the connection closes, and their frame headers."""
    host, port = addr.removeprefix("fg://").rsplit(":", 1)
    ctx = ssl.create_default_context(cafile=ca)
    ctx.check_hostname = False
    hello = {"type": "Hello", "process": "1", "role": role, "project": "pp", "worker": None, "ops": [],
             "language": "python", "resources": {"cpu": 0, "gpu": 0, "memory_bytes": 0},
             "transports": ["tcp"], "host": "x", "labels": [], "listen": None, "token": tok}  # fmt: skip
    header = json.dumps(hello).encode()
    got = b""
    with socket.create_connection((host, int(port)), timeout=20) as raw:
        with ctx.wrap_socket(raw, server_hostname=host) as tls:
            tls.sendall(struct.pack("<IBI", 1 + 4 + len(header), 0, len(header)) + header)
            with contextlib.suppress(ssl.SSLError, ConnectionResetError):
                while chunk := tls.recv(65536):
                    got += chunk
    frames, rest = [], got
    while len(rest) >= 9:
        (n,) = struct.unpack("<I", rest[:4])
        (hl,) = struct.unpack("<I", rest[5:9])
        frames.append(json.loads(rest[9 : 9 + hl]))
        rest = rest[4 + n :]
    return got, frames


def test_a_data_port_answers_an_unauthenticated_peer_with_an_error_alone(cluster):
    node_tok = token(cluster, "--node", "--org", "pp", "--hosts", "cpu")
    node = cluster.node("h1", [], FG_TOKEN=node_tok)
    data_port = node.line("fg node ").split("peers to ")[1].split(",")[0]
    # No client certificate, and no ticket, a forged one, or another credential as the ticket.
    for role, tok in [
        ("client", None),
        ("client", "forged"),
        ("client", node_tok),
        ("node", node_tok),
        ("worker", node_tok),
        ("node", None),
    ]:
        got, frames = raw_hello(data_port, cluster.ca, role, tok)
        assert node_tok.encode() not in got, (role, tok)
        assert [f["type"] for f in frames] == ["Error"], (role, tok, frames)
        assert frames[0]["kind"] == "PermissionDenied", frames


STAMP = """
    import os
    from pathlib import Path

    def stamp(f: Path) -> Path:
        out = Path(os.environ.get("TMPDIR", "/tmp")) / f"fg-stamp-{os.getpid()}-{f.name}"
        out.write_text(f.read_text() + f" by {os.getpid()}")
        return out
"""


def test_a_worker_started_by_hand_connects_over_tcp_with_a_node_token(cluster, monkeypatch, tmp_path):
    node_tok = token(cluster, "--node", "--org", "pp", "--hosts", "cpu")
    node = cluster.node("h1", [], FG_TOKEN=node_tok)
    data_port = node.line("fg node ").split("peers to ")[1].split(",")[0]
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "stampops.py", STAMP).parent, "stampops")
    stamp = fg.op(m.stamp)
    p = client(cluster, monkeypatch, "pp", token(cluster, "--org", "pp"))
    p.worker("w", ops=[stamp])
    env = {
        "FG_PROJECT": "pp",
        "FG_CLUSTER": cluster.address,
        "FG_CA": cluster.ca,
        "PYTHONPATH": os.pathsep.join(sys.path),
    }
    argv = [str(FG), "worker", "start", "--connect", data_port, "w"]

    # A project token is no worker's credential: the coordinator issues no certificate.
    refused = cluster._start(argv, {**env, "FG_TOKEN": token(cluster, "--org", "pp")})
    wait_for(lambda: refused.p.poll() is not None, 60, "the worker with a project token to exit")
    assert refused.p.returncode != 0 and any("cannot connect as a worker" in ln for ln in refused.lines)

    hand = cluster._start(argv, {**env, "FG_TOKEN": node_tok})
    wait_for(
        lambda: rows(p, f"SELECT transport FROM fg.workers WHERE process = '{hand.p.pid}' AND alive"),
        what="the hand-started worker to connect",
    )
    assert (
        rows(p, f"SELECT transport FROM fg.workers WHERE process = '{hand.p.pid}'")[0]["transport"] == "tcp"
    )
    files = tmp_path / "in"
    files.mkdir()
    for i in range(400):
        (files / f"{i}.txt").write_text(f"row {i}")
    t = p.table("docs", [{"id": str(i), "f": files / f"{i}.txt"} for i in range(400)])
    t["s"] = stamp(t.f)
    assert p.run(t.s).wait(180).status == "succeeded"
    by = {}
    for r in rows(p, "SELECT id, s FROM docs"):
        text = pathlib.Path(p.get(r["s"])).read_text()
        assert text.startswith(f"row {r['id']} by ")
        by.setdefault(int(text.rsplit(" ", 1)[1]), 0)
    assert hand.p.pid in by, "the hand-started worker read and wrote blobs over TCP"


LIB = """
    import os
    import pathlib
    import sys

    def train(x: int) -> str:
        # Where this copy of the library lives, looked up at run time (a module constant
        # like __file__ would be part of the op key).
        here = pathlib.Path(sys.modules[__name__].__file__).parent.name
        return here + ":" + os.environ.get("FG_HOST_ID", "")

    def decode(x: int) -> str:
        return os.environ.get("FG_HOST_ID", "")

    def fetch(x: int) -> int:
        return x * 10

    def env_of(x: int) -> str:
        return ",".join(os.environ.get(k, "-") for k in ("LISTED_VAR", "UNLISTED_VAR"))
"""


def policy_cluster(cluster, tmp_path, monkeypatch, train_source=LIB):
    """Node `trainer` accepts only `train` at the client's current op key and runs its own
    copy of the library (`hostlib`); node `cpu` takes anything. The client's copy of the
    library is in its project directory, so it travels by reference."""
    client_dir = tmp_path / "client"
    write(client_dir / "pyproject.toml", "[project]\nname = 'client'\nversion = '0'\n")
    write(client_dir / "hosted_lib.py", train_source)
    write(tmp_path / "hostlib" / "hosted_lib.py", LIB)
    monkeypatch.chdir(client_dir)
    original = fresh_module(monkeypatch, tmp_path / "hostlib", "hosted_lib")
    key = fg.op(original.train, name="train")._op_key
    lib = fresh_module(monkeypatch, client_dir, "hosted_lib")
    policy = write(tmp_path / "policy.json", json.dumps({"ops": {"train": [key]}, "envs": [None]}))
    return lib, policy


def start_policy_nodes(cluster, tmp_path, policy):
    trainer = cluster._start(
        [str(FG), "node", "--connect", cluster.address, "--policy", str(policy)],
        {
            "FG_HOST_ID": "trainer",
            "FG_HOST_LABELS": "trainer",
            "FG_NODE_DIR": str(tmp_path / f"node-trainer-{uuid.uuid4().hex[:6]}"),
            "PYTHONPATH": str(tmp_path / "hostlib"),
        },
    )
    trainer.line("fg node ")
    cluster.node("cpu", ["cpu"])


def test_host_policies_decide_where_steps_run(cluster, monkeypatch, tmp_path):
    lib, policy = policy_cluster(cluster, tmp_path, monkeypatch)
    start_policy_nodes(cluster, tmp_path, policy)
    p = client(cluster, monkeypatch, "pp", None)
    train, decode = fg.op(lib.train, name="train"), fg.op(lib.decode)
    fetch = fg.op(lib.fetch)
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(100)])

    # The policy host rejects decode: placing it there fails at plan time.
    t["d"] = decode(t.x)
    p.worker("bad", ops=[decode], hosts="trainer")
    with pytest.raises(Exception, match="no host accepts"):
        p.run(t.d)

    # Unplaced, decode goes to the host that accepts it; train runs on the policy host
    # with the host's own copy of the library; fetch (store=False) is read by train from
    # the other host.
    p = client(cluster, monkeypatch, "pp", None)
    train, decode = fg.op(lib.train, name="train"), fg.op(lib.decode)
    t = p.table("rows", [{"id": str(i), "x": i} for i in range(100)])
    t["d"] = decode(t.x)
    t["tr"] = train(fetch(t.x))
    p.worker("trainers", ops=[train], hosts="trainer")
    assert p.run(t.d, t.tr).wait(180).status == "succeeded"
    got = rows(p, "SELECT d, tr FROM rows")
    assert {r["d"] for r in got} == {"cpu"}
    assert {r["tr"] for r in got} == {"hostlib:trainer"}, "train ran the client's code, not the host's"
    served = rows(p, "SELECT host, ops FROM fg.workers")
    assert {r["host"] for r in served if "fetch" in r["ops"]} == {"cpu"}, served


def test_a_policy_host_gives_its_workers_only_the_variables_it_lists(cluster, monkeypatch, tmp_path):
    lib, _ = policy_cluster(cluster, tmp_path, monkeypatch)
    policy = write(
        tmp_path / "vars.json",
        json.dumps({"ops": {"env_of": []}, "envs": [None], "variables": ["LISTED_VAR"]}),
    )
    node = cluster._start(
        [str(FG), "node", "--connect", cluster.address, "--policy", str(policy)],
        {
            "FG_HOST_ID": "trainer",
            "FG_HOST_LABELS": "trainer",
            "FG_NODE_DIR": str(tmp_path / f"node-trainer-{uuid.uuid4().hex[:6]}"),
            "PYTHONPATH": str(tmp_path / "hostlib"),
            "LISTED_VAR": "listed",
            "UNLISTED_VAR": "unlisted",
        },
    )
    node.line("fg node ")
    p = client(cluster, monkeypatch, "pv", None)
    env_of = fg.op(lib.env_of)
    t = p.table("rows", [{"id": "a", "x": 1}])
    t["e"] = env_of(t.x)
    p.worker("w", ops=[env_of], hosts="trainer")
    assert p.run(t.e).wait(120).status == "succeeded"
    assert rows(p, "SELECT e FROM rows")[0]["e"] == "listed,-"


def test_a_policy_host_says_why_it_refuses_an_op_shipped_by_value(cluster, monkeypatch, tmp_path):
    lib, policy = policy_cluster(cluster, tmp_path, monkeypatch)
    start_policy_nodes(cluster, tmp_path, policy)
    # The client's copy of the library outside its project: the op travels by value.
    outside = fresh_module(
        monkeypatch, write(tmp_path / "outside" / "hosted_lib.py", LIB).parent, "hosted_lib"
    )
    p = client(cluster, monkeypatch, "pp", None)
    train = fg.op(outside.train, name="train")
    t = p.table("rows", [{"id": "a", "x": 1}])
    t["tr"] = train(t.x)
    p.worker("trainers", ops=[train], hosts="trainer")
    p.run(t.tr).wait(120)
    [err] = rows(p, "SELECT DISTINCT message FROM fg.errors WHERE op = 'train'")
    assert "runs code from its own env only" in err["message"], err["message"]


def test_a_policy_host_rejects_other_versions_of_an_accepted_op(cluster, monkeypatch, tmp_path):
    changed = LIB.replace('+ ":" +', '+ "|" +')
    lib, policy = policy_cluster(cluster, tmp_path, monkeypatch, train_source=changed)
    start_policy_nodes(cluster, tmp_path, policy)
    p = client(cluster, monkeypatch, "pp", None)
    train = fg.op(lib.train, name="train")
    t = p.table("rows", [{"id": "a", "x": 1}])
    t["tr"] = train(t.x)
    p.worker("trainers", ops=[train], hosts="trainer")
    with pytest.raises(Exception, match="not a version the host policy accepts"):
        p.run(t.tr)

    # A store=False step that only the policy host could run, and it rejects: plan error.
    fetch = fg.op(lib.fetch)
    t["f"] = fg.op(lib.decode)(fetch(t.x))
    p.worker("fetchers", ops=[fetch], hosts="trainer")
    with pytest.raises(Exception, match="no host accepts"):
        p.run(t.f)


def test_hosted_training_for_a_client(cluster, monkeypatch, tmp_path):
    """The owner's GPU host accepts only the owner's library ops; a client with its own
    token calls the library's trainer from its own code and gets the checkpoint back."""
    trainer_src = """
        import pathlib
        from dataclasses import dataclass
        from typing import Iterable, Iterator

        @dataclass
        class Metric:
            step: int
            loss: float

        def train_tts(examples: Iterable[dict], steps: int):
            n = 0
            for row in examples:
                n += 1
                yield Metric(n, 1.0 / n)
                if n == steps:
                    break
            out = pathlib.Path("/tmp") / f"fg-ckpt-{steps}.bin"
            out.write_bytes(b"weights:" + str(n).encode())
            return {"steps": n, "weights": out}
    """
    client_dir = tmp_path / "client"
    write(client_dir / "pyproject.toml", "[project]\nname = 'client'\nversion = '0'\n")
    write(client_dir / "tts_lib.py", trainer_src)
    write(tmp_path / "hostlib" / "tts_lib.py", trainer_src)
    monkeypatch.chdir(client_dir)
    lib = fresh_module(monkeypatch, client_dir, "tts_lib")
    key = fg.op(lib.train_tts, name="train_tts")._op_key
    policy = write(tmp_path / "policy.json", json.dumps({"ops": {"train_tts": [key]}, "envs": [None]}))
    owner_node = token(cluster, "--node", "--hosts", "gpu", "--policy", str(policy))
    cluster._start(
        [str(FG), "node", "--connect", cluster.address, "--policy", str(policy)],
        {
            "FG_TOKEN": owner_node,
            "FG_HOST_ID": "owner-gpu",
            "FG_NODE_DIR": str(tmp_path / "node-owner-gpu"),
            "PYTHONPATH": str(tmp_path / "hostlib"),
        },
    ).line("fg node ")
    none = write(tmp_path / "none.json", json.dumps({"ops": {}}))
    cluster.node(
        "owner-cpu",
        ["cpu"],
        ["--policy", str(none)],
        FG_TOKEN=token(cluster, "--node", "--hosts", "cpu", "--policy", str(none)),
    )

    p = client(cluster, monkeypatch, "client-a", token(cluster, "--org", "client-a"))
    train_tts = fg.op(lib.train_tts, name="train_tts", stream=["examples"])
    data = p.table("tts_train", [{"id": str(i), "text": f"t{i}"} for i in range(20)])
    run = train_tts(data, steps=5)
    p.table("metrics", run.of(lib.Metric))
    p.worker("tts", ops=[train_tts], hosts="gpu")
    job = p.run(run).wait(180)
    assert job.status == "succeeded", (job._error, rows(p, "SELECT message, traceback FROM fg.errors"))
    result = p.get(run.result)
    assert result["steps"] == 5 and pathlib.Path(result["weights"]).read_bytes() == b"weights:5"
    assert [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY step")] == [1, 2, 3, 4, 5]
    workers = rows(p, "SELECT host, process FROM fg.workers")
    assert workers and {w["host"] for w in workers} <= {"owner-gpu", "owner-cpu"}
    assert str(os.getpid()) not in {w["process"] for w in workers}


@pytest.fixture
def s3(monkeypatch):
    """A moto S3 + STS server; the coordinator's own AWS settings point at it."""
    moto_server = pytest.importorskip("moto.server")
    import boto3

    server = moto_server.ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    endpoint = f"http://{host}:{port}"
    boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id="owner",
        aws_secret_access_key="owner",
        region_name="us-east-1",
    ).create_bucket(Bucket="client-bucket")
    yield endpoint
    server.stop()


def test_a_client_owned_store_holds_the_projects_of_its_organization(tmp_path, monkeypatch, s3):
    import boto3

    owner = {
        "AWS_ACCESS_KEY_ID": "owner",
        "AWS_SECRET_ACCESS_KEY": "owner",
        "AWS_ENDPOINT_URL": s3,
        "AWS_REGION": "us-east-1",
        "FG_STORE_SESSION_SECONDS": "900",
    }
    for k, v in owner.items():
        monkeypatch.setenv(k, v)
    cluster = Cluster(tmp_path / "cluster")
    try:
        node_env = {k: "" for k in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY")}
        cluster.node("n", ["cpu"], **node_env)
        subprocess.run(
            [str(FG), "store", "set", "local", "--role", "arn:aws:iam::123456789012:role/fieldgraph"],
            env=cluster.base,
            check=True,
        )
        m = fresh_module(monkeypatch, write(tmp_path / "lib" / "authops.py", OPS).parent, "authops")
        out = {}
        # The first client names the bucket; every project of the organization is in it.
        for name, store in (("pp", "s3://client-bucket/c"), ("qq", None)):
            p = client(cluster, monkeypatch, name, None, **({"store": store} if store else {}))
            t = p.table("nums", [{"id": str(i), "x": i} for i in range(10)])
            t["f"] = fg.op(m.secret_of)(t.x, value="v")
            assert p.run(t.f).wait(120).status == "succeeded"
            out[name] = rows(p, "SELECT _id, x, f FROM nums ORDER BY _pos")
        assert out["pp"] == out["qq"]
        keys = [
            o["Key"]
            for o in boto3.client(
                "s3",
                endpoint_url=s3,
                aws_access_key_id="x",
                aws_secret_access_key="x",
                region_name="us-east-1",
            ).list_objects_v2(Bucket="client-bucket", Prefix="c/")["Contents"]
        ]
        for name in ("pp", "qq"):
            assert any(k.startswith(f"c/{name}/tables/nums.lance/") for k in keys), keys
            assert f"c/{name}/_fieldgraph.json" in keys
        # The coordinator keeps the bucket's catalog in its own catalog (`FG_CATALOG`) or
        # its state directory, not in a cache that outlives the cluster.
        url = cluster.base.get("FG_CATALOG")
        state = cluster.tmp / "state" / "projects" / "local.pp" / "local.pp.sqlite"
        assert sorted(cluster.tmp.rglob("local.pp.sqlite")) == ([] if url else [state])
        if url:
            store = subprocess.run(
                ["psql", url, "-At", "-c", "SELECT store FROM projects WHERE name = 'local.pp'"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.split()
            assert store == ["s3://client-bucket/c/pp"]
        # Naming a different bucket for the organization later is refused.
        with pytest.raises(fg.PermissionDenied):
            client(cluster, monkeypatch, "rr", None, store="s3://elsewhere/c")
        # Removing one project of the bucket leaves the other.
        cli = {**cluster.base, "FG_CLUSTER": cluster.address, "FG_CA": cluster.ca}
        subprocess.run([str(FG), "project", "rm", "pp"], env=cli, check=True, capture_output=True)
        left = [
            o["Key"]
            for o in boto3.client(
                "s3",
                endpoint_url=s3,
                aws_access_key_id="x",
                aws_secret_access_key="x",
                region_name="us-east-1",
            ).list_objects_v2(Bucket="client-bucket", Prefix="c/")["Contents"]
        ]
        assert not any(k.startswith("c/pp/") for k in left), left
        assert sorted(k for k in left if k.startswith("c/qq/")) == sorted(
            k for k in keys if k.startswith("c/qq/")
        )
        assert not state.exists()
        unset = subprocess.run(
            [str(FG), "store", "unset", "local"], env=cluster.base, capture_output=True, text=True
        )
        assert unset.returncode != 0 and "local.qq" in unset.stderr, unset.stderr
    finally:
        cluster.close()


ENVIRON = """
    import os

    def environ(x: int) -> str:
        return ",".join(sorted(k for k in os.environ if k.startswith(("AWS_", "AZURE_", "GOOGLE_", "PLAIN_"))))
"""


def test_an_organization_s_workers_get_none_of_the_node_s_cloud_credentials(cluster, monkeypatch, tmp_path):
    keys = {
        "AWS_ACCESS_KEY_ID": "node-key",
        "AWS_SECRET_ACCESS_KEY": "node-secret",
        "AWS_SESSION_TOKEN": "node-session",
        "AZURE_STORAGE_ACCOUNT_KEY": "node-azure",
        "GOOGLE_APPLICATION_CREDENTIALS": "/node/gcp.json",
        "PLAIN_SETTING": "kept",
    }
    cluster.node("h1", ["cpu"], FG_TOKEN=token(cluster, "--node", "--org", "aa", "--hosts", "cpu"), **keys)
    m = fresh_module(monkeypatch, write(tmp_path / "lib" / "envops.py", ENVIRON).parent, "envops")
    p = client(cluster, monkeypatch, "pp", token(cluster, "--org", "aa"))
    t = p.table("nums", [{"id": "a", "x": 1}])
    t["e"] = fg.op(m.environ)(t.x)
    assert p.run(t.e).wait(120).status == "succeeded"
    assert rows(p, "SELECT e FROM nums") == [{"e": "PLAIN_SETTING"}]


def test_an_operator_node_runs_no_process_workers_without_a_policy(cluster):
    argv = [str(FG), "node", "--connect", cluster.address, "--memory", "1TB"]
    env = {"FG_HOST_ID": "op", "FG_NODE_DIR": str(cluster.tmp / "node-op")}
    refused = cluster._start(argv, {**env, "FG_TOKEN": token(cluster, "--node", "--hosts", "cpu")})
    wait_for(lambda: refused.p.poll() is not None, 60, "the operator node to exit")
    assert refused.p.returncode != 0
    assert any("--runtime docker or k3s, or with --policy" in ln for ln in refused.lines), refused.lines


def test_sql_reads_tables_of_the_other_projects_of_its_organization(cluster, monkeypatch, tmp_path):
    cluster.node("a", ["cpu"], FG_TOKEN=token(cluster, "--node", "--org", "aa", "--hosts", "cpu"))
    cluster.node("b", ["cpu"], FG_TOKEN=token(cluster, "--node", "--org", "bb", "--hosts", "cpu"))
    ta = token(cluster, "--org", "aa")
    raw = client(cluster, monkeypatch, "raw", ta)
    clips = raw.table("clips", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    speech = client(cluster, monkeypatch, "speech", ta)
    assert rows(speech, "SELECT _id, x FROM raw.clips ORDER BY x") == [
        {"_id": "a", "x": 1},
        {"_id": "b", "x": 2},
    ]
    # A view reads it at the version its job started with, which fg.jobs records.
    big = speech.view("big", "SELECT _id, x FROM raw.clips WHERE x > 1")
    job = speech.run(big).wait(120)
    assert job.status == "succeeded", job._error
    assert rows(speech, "SELECT _id, x FROM big") == [{"_id": "b", "x": 2}]
    [inputs] = [r["inputs"] for r in rows(speech, "SELECT inputs FROM fg.jobs WHERE id = ?", [job.id])]
    assert [(i["table"], i["version"] > 0) for i in inputs] == [("raw.clips", True)], inputs
    clips.append([{"id": "c", "x": 3}])
    assert rows(speech, "SELECT count(*) AS n FROM raw.clips") == [{"n": 3}]
    assert rows(speech, "SELECT _id FROM big") == [{"_id": "b"}], "the view keeps what its job read"
    with pytest.raises(Exception, match='no project "nothere" in organization "aa"'):
        rows(speech, "SELECT * FROM nothere.clips")
    # Another organization's `raw` is its own project, which nobody opened.
    other = client(cluster, monkeypatch, "speech", token(cluster, "--org", "bb"))
    with pytest.raises(Exception, match='no project "raw" in organization "bb"'):
        rows(other, "SELECT * FROM raw.clips")


def test_fg_share_lets_another_organization_read_one_table(cluster, monkeypatch, tmp_path):
    # Reading across organizations takes a node runtime that serves both: an operator node,
    # whose process workers need a policy (this one accepts no op; SQL needs none).
    none = write(tmp_path / "none.json", json.dumps({"ops": {}}))
    op_tok = token(cluster, "--node", "--hosts", "cpu", "--policy", str(none))
    cluster.node("op", [], ["--policy", str(none)], FG_TOKEN=op_tok)
    ta, tb = token(cluster, "--org", "acme"), token(cluster, "--org", "lab")

    def share(*args, tok=ta):
        env = {**cluster.base, "FG_CLUSTER": cluster.address, "FG_CA": cluster.ca, "FG_TOKEN": tok}
        return subprocess.run([str(FG), "share", *args], env=env, capture_output=True, text=True)

    speech = client(cluster, monkeypatch, "speech", ta)
    tables = speech.table("clips", [{"id": "a", "x": 1}]), speech.table("private", [{"id": "p", "x": 9}])
    assert speech.run(*tables).wait(120).status == "succeeded"
    reader = client(cluster, monkeypatch, "work", tb)
    with pytest.raises(Exception, match="not shared with organization"):
        rows(reader, "SELECT * FROM acme.speech.clips")
    with pytest.raises(Exception, match="not shared with organization"):
        rows(reader, "SELECT * FROM acme.nothere.clips")

    assert share("speech.clips", "--to", "lab").returncode == 0
    assert rows(reader, "SELECT _id, x FROM acme.speech.clips") == [{"_id": "a", "x": 1}]
    with pytest.raises(Exception, match="not shared with organization"):
        rows(reader, "SELECT * FROM acme.speech.private")
    assert rows(speech, "SELECT name, project, org, shared FROM fg.tables ORDER BY name") == [
        {"name": "clips", "project": "speech", "org": "acme", "shared": ["lab"]},
        {"name": "private", "project": "speech", "org": "acme", "shared": []},
    ]
    # A fork: a view of the reader's project, at the version its job read.
    fork = reader.view("clips", "SELECT _id, x FROM acme.speech.clips")
    job = reader.run(fork).wait(120)
    assert job.status == "succeeded", job._error
    assert rows(reader, "SELECT _id, x FROM clips") == [{"_id": "a", "x": 1}]

    # The reader cannot share the owner's table: its `speech` is its own project.
    refused = share("speech.clips", "--to", "public", tok=tb)
    assert refused.returncode != 0 and "no table" in refused.stderr, refused.stderr
    assert share("speech.clips", "--to", "lab", "--revoke").returncode == 0
    with pytest.raises(Exception, match="not shared with organization"):
        rows(reader, "SELECT * FROM acme.speech.clips")
    assert rows(reader, "SELECT _id, x FROM clips") == [{"_id": "a", "x": 1}], "the fork keeps its rows"


def test_tokens_secrets_and_stores_can_be_removed(cluster, monkeypatch):
    tok = token(cluster, "--org", "aa")
    env = {
        **cluster.base,
        "FG_CLUSTER": cluster.address,
        "FG_TOKEN": tok,
        "FG_PROJECT": "pp",
        "FG_CA": cluster.ca,
    }

    def fg_(*args, **kw):
        return subprocess.run([str(FG), *args], env=env, capture_output=True, text=True, **kw)

    assert fg_("secret", "set", "NAME", input="v\n").returncode == 0
    assert fg_("secret", "rm", "NAME").returncode == 0
    gone = fg_("secret", "rm", "NAME")
    assert gone.returncode != 0 and "NAME" in gone.stderr, gone.stderr

    client(cluster, monkeypatch, "pp", tok)
    tid = tok.removeprefix("fgt_").split("_")[0]
    last = fg_("token", "revoke", tid)
    assert last.returncode != 0 and "last" in last.stderr, last.stderr
    token(cluster, "--owner")
    assert fg_("token", "revoke", tid).returncode == 0
    with pytest.raises(fg.PermissionDenied):
        client(cluster, monkeypatch, "pp", tok)
    assert fg_("token", "revoke", tid).returncode != 0

    assert fg_("store", "set", "aa", "--role", "arn:aws:iam::1:role/r").returncode == 0
    assert fg_("store", "unset", "aa").returncode == 0
    assert "no client-owned store" in fg_("store", "unset", "aa").stderr


def test_project_rm_removes_a_project_of_the_cluster(cluster, monkeypatch):
    cluster.node("n", ["cpu"])
    p = client(cluster, monkeypatch, "gone", None)
    p.table("t", [{"id": "a", "x": 1}])
    store = pathlib.Path(
        rows(p, "SELECT store FROM fg.projects WHERE name = 'gone'")[0]["store"].removeprefix("file://")
    )
    assert store.exists()
    env = {**cluster.base, "FG_CLUSTER": cluster.address, "FG_CA": cluster.ca}
    subprocess.run([str(FG), "project", "rm", "gone"], env=env, check=True, capture_output=True)
    assert not store.exists()
    q = client(cluster, monkeypatch, "other", None)
    assert rows(q, "SELECT name FROM fg.projects WHERE name = 'gone'") == []
    again = client(cluster, monkeypatch, "gone", None)
    assert rows(again, "SELECT name FROM fg.tables") == []
    typo = subprocess.run([str(FG), "project", "rm", "never"], env=env, capture_output=True, text=True)
    assert typo.returncode != 0 and "no project" in typo.stderr, typo.stderr
    assert rows(q, "SELECT name FROM fg.projects WHERE name = 'never'") == []


def test_class_op_init_secrets_are_granted_to_workers(cluster, monkeypatch, tmp_path):
    """Secrets passed via `fg.op(Cls, init={'k': fg.secret('NAME')})` are sealed onto the lease."""
    monkeypatch.delenv("INIT_ONLY_SECRET", raising=False)
    cluster.node("n", ["cpu"])
    env = {
        **cluster.base,
        "FG_CLUSTER": cluster.address,
        "FG_CA": cluster.ca,
        "FG_PROJECT": "initsec",
    }
    subprocess.run(
        [str(FG), "secret", "set", "INIT_ONLY_SECRET"],
        input="s3cr3t-from-init\n",
        text=True,
        env=env,
        check=True,
    )
    src = """
class Tagged:
    def __init__(self, key: str):
        self.key = key
    def __call__(self, x: int) -> str:
        return f"{self.key}:{x}"
"""
    mod = fresh_module(monkeypatch, write(tmp_path / "lib" / "initsec_ops.py", src).parent, "initsec_ops")
    p = client(cluster, monkeypatch, "initsec", None)
    t = p.table("t", [{"id": "a", "x": 7}])
    t["out"] = fg.op(mod.Tagged, init={"key": fg.secret("INIT_ONLY_SECRET")})(t.x)
    j = p.run(t.out).wait(60)
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT out FROM t") == [{"out": "s3cr3t-from-init:7"}]


def test_live_multi_endpoint_stores_and_org_byo_buckets(tmp_path, monkeypatch):
    """`fg store set/ls/unset` updates live without coordinator restart across distinct S3 endpoints and orgs."""
    moto_server = pytest.importorskip("moto.server")
    import boto3

    s1 = moto_server.ThreadedMotoServer(port=0)
    s2 = moto_server.ThreadedMotoServer(port=0)
    s1.start()
    s2.start()
    try:
        ep1 = f"http://{s1.get_host_and_port()[0]}:{s1.get_host_and_port()[1]}"
        ep2 = f"http://{s2.get_host_and_port()[0]}:{s2.get_host_and_port()[1]}"
        c1 = boto3.client(
            "s3",
            endpoint_url=ep1,
            aws_access_key_id="k1",
            aws_secret_access_key="s1",
            region_name="us-east-1",
        )
        c2 = boto3.client(
            "s3",
            endpoint_url=ep2,
            aws_access_key_id="k2",
            aws_secret_access_key="s2",
            region_name="us-west-2",
        )
        c1.create_bucket(Bucket="bucket-one")
        c2.create_bucket(
            Bucket="bucket-two",
            CreateBucketConfiguration={"LocationConstraint": "us-west-2"},
        )
        c2.create_bucket(
            Bucket="acme-bucket",
            CreateBucketConfiguration={"LocationConstraint": "us-west-2"},
        )

        cluster = Cluster(tmp_path / "cluster")
        try:
            owner_tok = token(cluster, "--owner")
            acme_tok = token(cluster, "--org", "acme")
            # Operator node with NO AWS credentials in its environment at all.
            pol = write(tmp_path / "pol.json", '{"ops": {}}\n')
            node_tok = token(cluster, "--node", "--hosts", "cpu", "--policy", str(pol))
            cluster.node(
                "n",
                ["cpu"],
                ["--policy", str(pol)],
                FG_TOKEN=node_tok,
                AWS_ACCESS_KEY_ID="",
                AWS_SECRET_ACCESS_KEY="",
                AWS_ENDPOINT_URL="",
                AWS_REGION="",
            )

            def fg_cli(tok, *args, stdin_text=None):
                env = {
                    **cluster.base,
                    "FG_CLUSTER": cluster.address,
                    "FG_CA": cluster.ca,
                    "FG_TOKEN": tok,
                }
                return subprocess.run(
                    [str(FG), *args],
                    input=stdin_text,
                    env=env,
                    capture_output=True,
                    text=True,
                )

            # Register TWO distinct S3 endpoints live (no coordinator restart) for org `local`.
            r = fg_cli(
                owner_tok,
                "store",
                "set",
                "s3://bucket-one",
                "--org",
                "local",
                "--endpoint",
                ep1,
                "--region",
                "us-east-1",
                "--access-key",
                "k1",
                stdin_text="s1\n",
            )
            assert r.returncode == 0, r.stderr
            r = fg_cli(
                owner_tok,
                "store",
                "set",
                "s3://bucket-two",
                "--org",
                "local",
                "--endpoint",
                ep2,
                "--region",
                "us-west-2",
                "--access-key",
                "k2",
                stdin_text="s2\n",
            )
            assert r.returncode == 0, r.stderr

            # Client org `acme` registers its own BYO default bucket live with its own org token.
            r = fg_cli(
                acme_tok,
                "store",
                "set",
                "s3://acme-bucket",
                "--default",
                "--endpoint",
                ep2,
                "--region",
                "us-west-2",
                "--access-key",
                "k2",
                stdin_text="s2\n",
            )
            assert r.returncode == 0, r.stderr

            # Org isolation: `acme` cannot touch or list `local`'s stores.
            denied = fg_cli(
                acme_tok,
                "store",
                "set",
                "s3://hijack",
                "--org",
                "local",
                "--endpoint",
                ep2,
                "--access-key",
                "k2",
                stdin_text="s2\n",
            )
            assert denied.returncode != 0, denied.stdout
            listed = json.loads(fg_cli(acme_tok, "store", "ls").stdout)
            assert [e["uri"] for e in listed] == ["s3://acme-bucket"]
            assert all("secret" not in json.dumps(e).lower() for e in listed)
            owner_listed = json.loads(fg_cli(owner_tok, "store", "ls").stdout)
            assert any(e["org"] == "local" and e["default"] and e["auth"] == "server" for e in owner_listed), owner_listed

            # One project uses tables across BOTH distinct S3 endpoints simultaneously.
            p = client(cluster, monkeypatch, "local.multi", owner_tok)
            p.table("a", [{"id": "1", "x": 10}], store="s3://bucket-one/multi")
            p.table("b", [{"id": "1", "y": 20}], store="s3://bucket-two/multi")
            v = p.view("joined", "SELECT a._id, a.x + b.y AS total FROM a JOIN b ON a._id = b._id")
            j = p.run(v).wait(60)
            assert j.status == "succeeded", j._error
            assert rows(p, "SELECT _id, total FROM joined") == [{"_id": "1", "total": 30}]
            assert c1.list_objects_v2(Bucket="bucket-one").get("Contents"), "expected data in bucket-one"
            assert c2.list_objects_v2(Bucket="bucket-two").get("Contents"), "expected data in bucket-two"

            # Client org `acme` opens a project and automatically lands in its BYO bucket.
            pa = client(cluster, monkeypatch, "app", acme_tok)
            pa.table("items", [{"id": "x", "v": 42}])
            assert rows(pa, "SELECT v FROM items") == [{"v": 42}]
            acme_objs = [o["Key"] for o in c2.list_objects_v2(Bucket="acme-bucket").get("Contents", [])]
            assert any(k.startswith("app/") for k in acme_objs), acme_objs

            # `store unset` removes a non-default store live.
            assert fg_cli(owner_tok, "store", "unset", "s3://bucket-two", "--org", "local").returncode == 0
        finally:
            cluster.close()
    finally:
        s1.stop()
        s2.stop()
