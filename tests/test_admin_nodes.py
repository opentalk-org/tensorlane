"""Nodes of a cluster: joining, ssh nodes, removal and `fg update` (MVP 5)."""

import base64
import getpass
import hashlib
import json
import os
import shutil
import socket
import subprocess
import zipfile
from pathlib import Path

import pytest
from conftest import FG, wait_until
from test_admin import fg_cmd, stage

import fieldgraph as fg

pytestmark = pytest.mark.mvp(5)


@pytest.mark.cluster_only
def test_joined_and_ssh_nodes_serve_jobs(p, cluster, sshd, tmp_path):
    out = fg_cmd(p, "cluster", "token")
    assert out.returncode == 0 and out.stdout.startswith("fg-join:"), out.stderr
    uri = out.stdout.strip()
    joined = cluster.spawn("node-joined", [FG, "node", "join", uri], cluster.env("node-joined"))
    try:
        wait_until(lambda: cluster.sql_nodes() == 3, 60)
        t = p.table("t", [{"id": str(i), "x": i} for i in range(30)])
        t["y"] = fg.op(stage)(t.x, str(tmp_path / "log"))
        assert p.run(t.y).wait(60).status == "succeeded"
    finally:
        joined.terminate()
    bad = uri[:-4] + ("AAAA" if not uri.endswith("AAAA") else "BBBB")  # another CA pin
    wrong = subprocess.run(
        [FG, "node", "join", bad], env=cluster.env("node-bad"), capture_output=True, timeout=30, check=False
    )
    assert wrong.returncode != 0, "a wrong pin is refused"
    url, home = sshd
    before = {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()}
    path = f"{home / 'bin'}:{os.environ['PATH']}"
    env = {**os.environ, "HOME": str(home), "PATH": path, "FG_PROJECT": p.name, "FG_CLUSTER": p._cluster}
    added = subprocess.run(
        [FG, "cluster", "add", url], env=env, capture_output=True, text=True, timeout=110, check=False
    )
    assert added.returncode == 0, added.stderr
    ssh_nodes = lambda: {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()} - before
    wait_until(lambda: len(ssh_nodes()) == 1, 60)
    [node] = ssh_nodes()
    t2 = p.table("t2", [{"id": str(i), "x": i} for i in range(30)])
    t2["y"] = fg.op(stage)(t2.x, str(tmp_path / "log2"))
    assert p.run(t2.y).wait(60).status == "succeeded"
    assert subprocess.run([FG, "cluster", "rm", node], env=env, timeout=30, check=False).returncode == 0
    wait_until(lambda: not ssh_nodes(), 60)  # it drains, and its tunnel ends with it


@pytest.fixture
def sshd(tmp_path):
    """A rootless sshd on a free port whose sessions get a HOME of their own, and a client HOME
    whose ssh config holds the client key and a fresh known_hosts: `(ssh:// URL, client HOME)`."""
    d = tmp_path / "sshd"
    d.mkdir(mode=0o700)
    for key in ("host_key", "client_key"):
        cmd = ["ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", str(d / key)]
        subprocess.run(cmd, check=True, timeout=30)
    remote, client = d / "remote", d / "client"
    remote.mkdir()
    (client / ".ssh").mkdir(parents=True)
    (d / "authorized_keys").write_text(f'environment="HOME={remote}" ' + (d / "client_key.pub").read_text())
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    (d / "cfg").write_text(
        f"Port {port}\nListenAddress 127.0.0.1\nHostKey {d / 'host_key'}\n"
        f"AuthorizedKeysFile {d / 'authorized_keys'}\nPidFile {d / 'pid'}\nUsePAM no\nStrictModes no\n"
        "PasswordAuthentication no\nKbdInteractiveAuthentication no\nPermitUserEnvironment yes\n"
    )
    (client / ".ssh" / "config").write_text(
        f"Host 127.0.0.1\n  IdentityFile {d / 'client_key'}\n  UserKnownHostsFile {d / 'known_hosts'}\n"
        "  StrictHostKeyChecking accept-new\n  BatchMode yes\n"
    )
    proc = subprocess.Popen(
        [shutil.which("sshd"), "-f", str(d / "cfg"), "-D", "-e"], stderr=subprocess.DEVNULL
    )
    try:
        wait_until(lambda: socket.socket().connect_ex(("127.0.0.1", port)) == 0, 10)
        # ssh reads the passwd home's config, not $HOME's: an `ssh` first on PATH names this one.
        (client / "bin").mkdir()
        wrapper = client / "bin" / "ssh"
        wrapper.write_text(f'#!/bin/sh\nexec {shutil.which("ssh")} -F {client / ".ssh" / "config"} "$@"\n')
        wrapper.chmod(0o755)
        yield f"ssh://{getpass.getuser()}@127.0.0.1:{port}", client
    finally:
        proc.kill()
        proc.wait(timeout=10)


@pytest.mark.cluster_only
def test_a_removed_node_cannot_join_again(cluster, monkeypatch):
    owner = cluster.token("--owner")  # the cluster now admits only tokens
    env = {**cluster.env("owner"), "FG_CLUSTER": cluster.clients, "FG_PROJECT": "r"}
    fg_ = lambda *a: subprocess.run(
        [FG, *a], env=env, capture_output=True, text=True, timeout=30, check=False
    )
    uri = fg_("cluster", "token").stdout.strip()
    assert uri.startswith("fg-join:tok-"), "a join URI of a cluster with tokens carries a node token"
    monkeypatch.setenv("FG_TOKEN", owner["secret"])
    p = fg.project("r", cluster=cluster.clients)
    joined = cluster.spawn("node-joined", [FG, "node", "join", uri], cluster.env("node-joined"))
    alive = lambda: {r["id"] for r in p.sql("SELECT id FROM fg.nodes WHERE alive").to_pylist()}
    wait_until(lambda: "node-joined" in alive(), 60)
    assert fg_("cluster", "rm", "node-joined").returncode == 0
    assert joined.wait(60) == 0, "a removed node drains and leaves"
    again = subprocess.run(
        [FG, "node", "join", uri],
        env=cluster.env("node-joined"),
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert again.returncode != 0 and "revoked" in again.stderr, again.stderr
    wait_until(lambda: "node-joined" not in alive(), 30)


@pytest.mark.cluster_only
def test_fg_update_moves_the_cluster_version(p, cluster, tmp_path):
    wheel, now, nxt = next_release(tmp_path)

    def versions() -> list[str]:
        """The alive nodes' versions; none while the server restarts on the update."""
        try:
            q = "SELECT version FROM fg.nodes WHERE alive"
            return sorted(r["version"] for r in cluster.project(p.name).sql(q).to_pylist())
        except fg._native.FieldgraphError:
            return []

    assert versions() == [now, now]
    out = fg_cmd(p, "update", str(wheel))
    assert out.returncode == 0, out.stderr
    assert json.loads(out.stdout) == {"version": nxt, "coordinator": now}, "installed; it restarts next"
    wait_until(lambda: versions() == [nxt, nxt], 100)
    again = fg_cmd(p, "update", str(wheel))
    assert json.loads(again.stdout) == {"version": nxt, "coordinator": nxt}, "the coordinator restarted on it"
    t = cluster.project(p.name).table("t", [{"id": str(i), "x": i} for i in range(10)])
    t["y"] = fg.op(stage)(t.x, str(tmp_path / "log"))
    assert cluster.project(p.name).run(t.y).wait(60).status == "succeeded", "the updated cluster runs jobs"


def next_release(tmp_path: Path) -> tuple[Path, str, str]:
    """A wheel of the next patch version of `fieldgraph`: this build's `fg` with its version
    bumped (same length, so the binary stays valid) as the wheel's script."""
    now = subprocess.run([FG, "--version"], capture_output=True, text=True, check=True).stdout.split()[1]
    major, minor, patch = now.split(".")
    nxt = f"{major}.{minor}.{int(patch) + 1}"
    assert len(nxt) == len(now)
    name = f"fieldgraph-{nxt}"
    files = {
        f"{name}.data/scripts/fg": Path(FG).read_bytes().replace(now.encode(), nxt.encode()),
        f"{name}.dist-info/METADATA": f"Metadata-Version: 2.1\nName: fieldgraph\nVersion: {nxt}\n".encode(),
        f"{name}.dist-info/WHEEL": b"Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    digest = lambda b: base64.urlsafe_b64encode(hashlib.sha256(b).digest()).rstrip(b"=").decode()
    record = [f"{k},sha256={digest(v)},{len(v)}" for k, v in files.items()] + [f"{name}.dist-info/RECORD,,"]
    wheel = tmp_path / f"{name}-py3-none-any.whl"
    with zipfile.ZipFile(wheel, "w") as z:
        for k, v in files.items():
            info = zipfile.ZipInfo(k)
            info.external_attr = 0o755 << 16
            z.writestr(info, v)
        z.writestr(f"{name}.dist-info/RECORD", "\n".join(record) + "\n")
    return wheel, now, nxt
