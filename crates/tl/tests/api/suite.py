"""The stored API cases against a local owner and a hosted server.

Every case must give the same answer from both. An SDK runs the same file.
"""
import http.client
import json
import os
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).parent
sys.path.insert(0, str(HERE.parent / "host"))
sys.path.insert(0, str(HERE))
import actors
import repeats
import coverage
import sdk
import source
import tokens
import watch
import window

ARROW = "application/vnd.apache.arrow.stream"


class Local(http.client.HTTPConnection):
    def __init__(self, path):
        super().__init__("tl")
        self.path = str(path)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX)
        # A socket path is short; reach a long one through its folder.
        folder = os.open(os.path.dirname(self.path), os.O_PATH)
        try:
            self.sock.connect(f"/proc/self/fd/{folder}/{os.path.basename(self.path)}")
        finally:
            os.close(folder)


def ask(connection, project, case, token=None, method="POST"):
    headers = {"Accept": ARROW} if case.get("arrow") else {}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    body = json.dumps(case["body"]) if "body" in case else ""
    connection.request(method, f"/v1/{project}/{case['operation']}", body, headers)
    answer = connection.getresponse()
    return answer.status, answer.getheader("content-type"), answer.read()


def check(case, answer):
    status, mime, body = answer
    assert status == case["status"], (case["name"], status, body[:400])
    if case.get("arrow") and status == 200:
        assert mime == ARROW and body.startswith(b"\xff\xff\xff\xff"), (case["name"], mime)
        return
    assert mime == "application/x-ndjson", mime
    lines = [json.loads(line) for line in body.splitlines()]
    kind = lambda line: line if isinstance(line, str) else next(iter(line))
    if "failed" in case:
        (line,) = lines
        assert line["Failed"]["code"] == case["failed"], (case["name"], line)
    if "about" in case:
        fault = lines[-1]["Failed"]
        assert {name: fault.get(name) for name in case["about"]} == case["about"], (case["name"], fault)
    if "first" in case:
        assert kind(lines[0]) == case["first"], (case["name"], lines[0])
    if "last" in case:
        assert lines[-1] == case["last"], (case["name"], lines[-1])
    if "columns" in case:
        assert [column["name"] for column in lines[0]["Columns"]] == case["columns"], case["name"]
    if "rows" in case:
        rows = [row for line in lines if "Rows" in line for row in line["Rows"]]
        assert rows == case["rows"], (case["name"], rows)
    assert len(body) > case.get("bytes_over", 0), case["name"]


def every(connect, project, token=None):
    cases = json.loads((HERE / "cases.json").read_text())
    connection = connect()
    connection.connect()
    first = connection.sock
    wrong = []
    for case in cases:
        try:
            check(case, ask(connection, project, case, token))
        except AssertionError as error:
            wrong.append(str(error)[:600])
    assert not wrong, "\n".join(wrong)
    # One connection served every case, failures included.
    assert connection.sock is first
    return len(cases)


def local(root, tl):
    project = root / "demo"
    project.mkdir()
    env = dict(HOME=str(root), PATH=os.environ["PATH"], GIT_CEILING_DIRECTORIES=str(root))
    env |= {name: os.environ[name] for name in ("TL_WORKER_PYTHON",) if name in os.environ}
    key = root / "key"
    key.touch(mode=0o600)
    key.write_bytes(os.urandom(32))
    env["TL_KEK_FILE"] = str(key)
    run = lambda *args: subprocess.run(args, cwd=project, env=env, check=True, capture_output=True, timeout=60)
    run("git", "init", "-q")
    run(tl, "init")
    run(tl, "branch")
    connect = lambda: Local(project / ".tensorlane/api.sock")
    count = every(connect, "demo")
    publish = source.publisher(project, lambda *args: run(tl, *args))
    named = source.exercise(connect(), "demo", publish)
    repeats.exercise(connect, "demo")
    repeats.runs(connect, "demo", named)
    watch.exercise(connect, "demo", publish)
    actors.exercise(connect, "demo", publish)
    with window.opened(tl, project, env, "--scan", ".") as page:
        shown = f"http://{page().host}:{page().port}"
        address = f"unix:{project}/.tensorlane/api.sock"
        sdk.every(project, lambda *args: run(tl, *args), publish, address=address, project="demo", window=shown)

    def restart():
        # Only this owner keeps its socket in this directory.
        for folder in Path("/proc").glob("[0-9]*"):
            try:
                command = (folder / "cmdline").read_bytes().split(b"\0")
                inside = Path(os.readlink(folder / "cwd")).is_relative_to(root)
            except OSError:
                continue
            if inside and command[0].endswith(b"tl"):
                os.kill(int(folder.name), signal.SIGKILL)
        run(tl, "branch")

    (project / "edits.tlane").write_text("external samples: { key id: int, text: str }\n")
    run(tl, "check", "--update-lock", "--codegen")
    repeats.edits(connect, "demo", restart)
    tokens.exercise(connect, "demo")
    tokens.tables(connect, "demo", "exp/sent", "calc.tlane:result", "calc.tlane:seed")
    window.exercise(tl, root, project, env, connect)
    return count


def hosted(root, tl):
    from hosted import joined

    with joined(root, tl) as (client, state, url, _node, _homes):
        bootstrap = json.loads((state / "bootstrap.token").read_text())
        context = ssl.create_default_context(cadata=bytes(bootstrap["ca"]))
        context.set_alpn_protocols(["http/1.1"])
        address = url.removeprefix("http://")
        connect = lambda: http.client.HTTPSConnection(address, context=context, timeout=30)
        token = bootstrap["token"]
        count = every(connect, "demo", token)
        tokens.exercise(connect, "demo", token)
        repeats.exercise(connect, "demo", token)

        health = {"operation": "Health", "body": {"watch": False}}
        for project, bearer in [("demo", None), ("demo", "wrong"), ("other", token)]:
            status, _, body = ask(connect(), project, health, bearer)
            assert status == 403 and token.encode() not in body, (project, status, body)
        weaker = json.loads(client("auth", "--name", "default", "token", "create", "client", "--preset", "client"))["token"]
        assert ask(connect(), "demo", health, weaker)[0] == 200
        delete = {"operation": "ChangeBranch", "body": {"branch": "main", "change": "Delete"}}
        assert ask(connect(), "demo", delete, weaker)[0] == 403
        return count


if __name__ == "__main__":
    binary = str(Path(sys.argv[1]).resolve())
    coverage.check(binary)
    for place in (local, hosted):
        started = time.monotonic()
        with tempfile.TemporaryDirectory() as directory:
            count = place(Path(directory), binary)
        print(f"{place.__name__}: {count} cases, {time.monotonic() - started:.1f} s")
