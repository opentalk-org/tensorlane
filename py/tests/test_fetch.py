"""The receiver imports an immutable Git revision, never the active checkout."""
import json
import os
import selectors
import subprocess

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke


def test_fetch_pins_source_without_copying_payloads(repo, tmp_path, monkeypatch):
    pipeline(repo, "let samples = [11, 12, 13]")
    run = invoke(repo, "run", "flow.tlane:samples")
    kill_isolated_host(repo)
    state = tmp_path / "hosted"
    state.mkdir(mode=0o700)
    (state / "stores").mkdir()
    (repo / ".tensorlane").rename(state / "stores/demo")
    subprocess.run(["git", "clone", "--no-local", "--mirror", repo, state / "repositories/demo"], check=True)
    (repo / "flow.tlane").write_text("dirty")
    config = tmp_path / "server.toml"
    config.write_text(f"root='{state}'\nlisten='127.0.0.1:0'\n[project.demo]\norg='test'\ndurability='local'\n")
    binary = os.environ["TL_BIN"]
    client = tmp_path / "consumer"
    subprocess.run(["git", "init", "-q", client], check=True)
    monkeypatch.setenv("HOME", str(client))
    subprocess.run([binary, "init"], cwd=client, check=True)
    server = subprocess.Popen([binary, "server"], cwd=tmp_path, stderr=subprocess.PIPE)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(server.stderr, selectors.EVENT_READ)
            assert selector.select(10)
        listener = server.stderr.readline().decode().strip()
        assert listener.startswith("listening on 127.0.0.1:")
        url = "http://" + listener.split()[-1]
        subprocess.run([binary, "auth", "login", url, "--token-file", state / "bootstrap.token"],
                       cwd=client, timeout=10, check=True)
        origin = invoke(client, "fetch", "default:demo")
        assert origin["commit"] == run["commit"]
        assert origin["git"] == run["git_sha"]
        assert origin["branch"] == "main"
        assert invoke(client, "branch") == []
        store = client / ".tensorlane"
        (mirror,) = (store / "origins").iterdir()
        source = subprocess.check_output(["git", "show", origin["git"] + ":flow.tlane"], cwd=mirror)
        assert source == b"let samples = [11, 12, 13]"
        assert not any(p.is_file() for p in (store / "objects").rglob("*") if not p.name.startswith("."))
        kill_isolated_host(client)
        denied = subprocess.run([binary, "fetch", "default:demo", "missing", "--json"],
                                cwd=client, timeout=10, capture_output=True)
        assert denied.returncode != 0 and json.loads(denied.stdout)["error"]
        assert invoke(client, "fetch", "default:demo") == origin
    finally:
        server.terminate()
        server.wait(timeout=10)
