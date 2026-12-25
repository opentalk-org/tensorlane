"""Authenticated loopback SQL requires a joined node, including after worker loss."""
import json
import os
import selectors
import subprocess
import sys
import tempfile
import time
from contextlib import contextmanager
from pathlib import Path


def native(client, fixture, branch):
    (fixture.checkout / "native.rs").write_text("pub fn twice(x:i64)->i64 {x * 2}\n")
    (fixture.checkout / "native.tlane").write_text(
        'from "native.rs" import twice\nlet source = [3, 5, 3]\nlet numbers = twice(source.value)\n'
        'tune numbers { profile = "preview" }\n'
    )
    client("check", "--update-lock", "--codegen")
    command = *branch, "run", "native.tlane:numbers", "--json"
    status = json.loads(client(*command))
    fixture.succeeded(status)
    assert status["leases"] == 3, status  # literal, build, map
    writes = fixture.wire.cut("joined standalone Rust")
    assert [r["method"] for r in writes] == ["PUT", "HEAD"] * 2
    sql = 'SELECT value FROM "native.tlane:numbers" ORDER BY _pos'
    rows = json.loads(client(*branch, "sql", sql, "--json"))
    assert [r["value"] for r in rows] == [6, 10, 6]
    read, = fixture.wire.cut("joined Rust result")
    assert read["status"] == 206 and read["query"]
    fixture.succeeded(json.loads(client(*command)), hit=True)
    assert not fixture.wire.cut("joined cached Rust")


def check_secrets(client, fixture, state, url):
    source = fixture.checkout
    (source / "authorized.py").write_text(
        "import os\n"
        "def size(key: str) -> int:\n"
        "    assert 'TL_KEK_FILE' not in os.environ\n"
        "    return len(key)\n"
    )
    (source / "authorized.tlane").write_text(
        'from "authorized.py" import size\nlet answer = size(secret("API"))\n'
    )
    client("check", "--update-lock", "--codegen")
    store = "--store", "default:demo"
    run = "--branch", "exp/secrets", "run", "authorized.tlane:answer", "--json"
    assert b"missing declared secret" in client(*store, *run, fail=True)
    token = client("auth", "--name", "default", "token", "create", "client", "--preset", "client")
    client("auth", "--name", "reader", "login", url, "--token-file", "-", stdin=token)
    for data in (b"secret-test-only", b"rotated-value"):
        assert not client(*store, "secret", "set", "API", stdin=data)
        client("--store", "reader:demo", *run, fail=True)
        assert not fixture.wire.cut("unprivileged secret use denied before leasing")
        status = json.loads(client(*store, *run))
        fixture.succeeded(status)
        sql = 'SELECT value FROM "authorized.tlane:answer"'
        rows = client(*store, "--branch", "exp/secrets", "sql", sql, "--json")
        assert json.loads(rows) == [{"value": len(data)}]
        assert fixture.wire.cut("joined runtime secret")
        for path in state.rglob("*"):
            if path.is_file() and not path.is_symlink():
                assert data not in path.read_bytes()


def retry_archived(client, fixture, branch):
    source = fixture.checkout / "attempt.py"
    source.write_text(
        'def guarded(x: int, key: str) -> int:\n'
        '    if len(key) < 3:\n        raise ValueError("unavailable")\n'
        '    return x + len(key)\n'
    )
    (fixture.checkout / "attempt.tlane").write_text(
        'from "attempt.py" import guarded\nlet seeds = [5, 9]\n'
        'let result = guarded(seeds.value, secret("API"))\n'
    )
    client("check", "--update-lock", "--codegen")
    client(*branch, "secret", "set", "API", stdin=b"ab")
    attempted = json.loads(client(*branch, "run", "attempt.tlane:result", "--json", fail=True))
    assert attempted.get("status") == "failed", attempted
    assert fixture.wire.cut("joined failed attempt")
    retry = "retry", attempted["run_id"], "--only-errors", "--json"
    client("--store", "restricted:demo", *branch[2:], *retry, fail=True)
    assert not fixture.wire.cut("joined retry denies unprivileged secret use")
    client(*branch, "secret", "set", "API", stdin=b"abcd")
    original = source.read_text()
    try:
        source.write_text('raise RuntimeError("checkout reused")\n')
        done = json.loads(client(*branch, *retry))
    finally:
        source.write_text(original)
    fixture.succeeded(done)
    assert done["retry_of"] == attempted["run_id"] and done["leases"] == 1
    assert [r["method"] for r in fixture.wire.cut("joined archived retry")] == ["GET","PUT","HEAD"]
    query = 'SELECT value FROM "attempt.tlane:result" ORDER BY _pos'
    assert json.loads(client(*branch, "sql", query, "--json")) == [{"value": 9}, {"value": 13}]
    assert fixture.wire.cut("joined retry result")


def cancel_active(client, fixture, branch):
    (fixture.checkout / "pause.py").write_text(
        "import time\ndef slow() -> int:\n    time.sleep(120)\n    return 17\n"
    )
    (fixture.checkout / "pause.tlane").write_text(
        'from "pause.py" import slow\nlet answer = slow()\n'
        'let rejected = [1,2]\ntune rejected { profile = "ineligible" }\n'
    )
    client("check", "--update-lock", "--codegen")
    assert b"no execution node joined" in client(*branch, "run", "pause.tlane:rejected", fail=True)
    launched = json.loads(client(*branch, "run", "pause.tlane:answer", "--detach", "--json"))
    ident = launched["run_id"]
    deadline = time.monotonic() + 10
    while True:
        status = json.loads(client(*branch, "status", ident, "--workers", "--json"))
        if status["workers"]:
            break
        assert time.monotonic() < deadline and status["status"] in ("queued","running"), status
        time.sleep(0.05)
    started = time.monotonic()
    assert json.loads(client(*branch, "cancel", ident, "--json"))["cancelled"]
    done = json.loads(client(*branch, "wait", ident, "--json", fail=True))
    assert done["status"] == "cancelled" and time.monotonic() - started < 2, done
    assert not fixture.wire.cut("joined cancellation before output")


def multiple_blocks(client, branch, project):
    (project.checkout / "blocks.py").write_text(
        "from collections.abc import Iterator\n"
        "def generate() -> Iterator[int]:\n    yield from range(2051)\n"
    )
    (project.checkout / "blocks.tlane").write_text(
        'from "blocks.py" import generate\nfrom "leaf.py" import twice\n'
        'let source = generate()\nlet doubled = twice(source.value)\n'
        'let kept = sql`SELECT value FROM ${doubled} WHERE value IN (2, 4094, 4100)`\n'
    )
    project.bare("check multiple blocks", "check", "--update-lock", "--codegen")
    for name in ("source", "doubled"):
        command = *branch, "run", "blocks.tlane:" + name, "--json"
        project.succeeded(json.loads(client(*command)))
        requests = project.wire.cut("joined multiple blocks " + name)
        # Both blocks share one granted object, verified once, and are read through one window.
        assert [r["method"] for r in requests if r["method"] != "GET"] == ["PUT", "HEAD"]
        assert sum(r["method"] == "GET" for r in requests) == (0 if name == "source" else 1)
        project.succeeded(json.loads(client(*command)), hit=True)
        assert not project.wire.cut("joined cached multiple blocks")
    sql = 'SELECT _pos, value FROM "blocks.tlane:doubled" WHERE _pos >= 2047 ORDER BY _pos'
    rows = json.loads(client(*branch, "sql", sql, "--json"))
    assert rows == [{"_pos": i, "value": i * 2} for i in range(2047, 2051)]
    reads = project.wire.cut("joined cross-block read")  # adjacent blocks: one window
    assert len(reads) == 1 and all(r["query"] and r["status"] == 206 for r in reads)
    filtered = *branch, "run", "blocks.tlane:kept", "--json"
    project.succeeded(json.loads(client(*filtered)))
    assert project.wire.cut("joined filter across parent blocks")
    sql = 'SELECT _pos, value FROM "blocks.tlane:kept" ORDER BY _pos'
    assert json.loads(client(*branch, "sql", sql, "--json")) == [
        {"_pos": i, "value": i * 2} for i in (1, 2047, 2050)
    ]
    assert project.wire.cut("joined filter membership")
    project.succeeded(json.loads(client(*filtered)), hit=True)
    assert not project.wire.cut("joined cached filter")


def exercise_files(client, branch, project):
    root = project.checkout
    (root / "records.jsonl").write_text('{"id": 3, "amount": 7}\n{"id": 2, "amount": 9}\n')
    subprocess.run(
        [os.environ["TL_WORKER_PYTHON"], "-I", "-B", "-c",
         "import pyarrow as pa, pyarrow.parquet as pq;"
         "pq.write_table(pa.table({'id':[6,5],'amount':[12,14]}),'records.parquet');"
         "pq.write_table(pa.table({'raw':[b'x'*52,b'abc',b'']}),'inline.parquet')"],
        check=True, cwd=root, timeout=10,
    )
    (root / "read_inline.py").write_text(
        "from pathlib import Path\ndef length(path: Path) -> int:\n    return len(path.read_bytes())\n"
    )
    (root / "files.tlane").write_text(
        'type Item { key id: int, amount: int }\n'
        'let lines: Item = jsonl("records.jsonl")\n'
        'let table_file: Item = parquet("records.parquet")\n'
        'from "read_inline.py" import length\n'
        'type Payload { raw: blob }\n'
        'let objects: Payload = parquet("inline.parquet")\n'
        'let lengths = length(objects.raw)\n'
    )
    project.bare("check repository files", "check", "--update-lock", "--codegen")
    for name, ids in [("lines", [(2,9), (3,7)]), ("table_file", [(5,14), (6,12)])]:
        target = "files.tlane:" + name
        command = *branch, "run", target, "--json"
        project.succeeded(json.loads(client(*command)))
        writes = project.wire.cut("joined " + name)
        assert [r["method"] for r in writes] == ["PUT", "HEAD"]
        assert writes[0]["query"] and writes[0]["none"] == "*"
        query = f'SELECT id, amount FROM "{target}" ORDER BY id'
        rows = json.loads(client(*branch, "sql", query, "--json"))
        assert [(r["id"], r["amount"]) for r in rows] == ids
        reads = project.wire.cut("joined projected file columns")  # adjacent columns: one window
        assert len(reads) == 1 and all(r["query"] and r["status"] == 206 for r in reads)
        project.succeeded(json.loads(client(*command)), hit=True)
        assert not project.wire.cut("joined cached file")
    command = *branch, "run", "files.tlane:lengths", "--json"
    project.succeeded(json.loads(client(*command)))
    writes = project.wire.cut("joined inline blob and worker")
    assert [r["method"] for r in writes] == ["PUT", "HEAD"] * 2
    query = 'SELECT value FROM "files.tlane:lengths" ORDER BY _pos'
    rows = json.loads(client(*branch, "sql", query, "--json"))
    assert [r["value"] for r in rows] == [52, 3, 0]
    assert len(project.wire.cut("joined inline result")) == 1
    project.succeeded(json.loads(client(*command)), hit=True)
    assert not project.wire.cut("joined cached inline result")


@contextmanager
def worker(client, tl, home):
    token = client("auth", "--name", "default", "token", "create", "node", "--preset", "worker")
    node = subprocess.Popen([tl, "node", "--join-token-file", "-"], **home, stdin=subprocess.PIPE)
    try:
        node.stdin.write(token)
        node.stdin.close()
        yield node
    finally:
        node.kill()
        node.wait(timeout=10)


@contextmanager
def joined(root, tl, fixture=None, name="demo", removes=False):
    homes = {}
    for role in ("server", "node", "client"):
        path = root / role
        path.mkdir(exist_ok=True)
        env = dict(HOME=str(path), PATH=os.environ["PATH"], TMPDIR=str(path), GIT_CEILING_DIRECTORIES=str(root))
        homes[role] = {"cwd": path, "env": env}

    def client(*args, fail=False, stdin=None, cwd=None):
        session = homes["client"] if cwd is None else dict(homes["client"], cwd=cwd)
        result = subprocess.run([tl, *args], **session, capture_output=True, timeout=30, input=stdin)
        assert bool(result.returncode) == fail, result.stdout + result.stderr
        return result.stdout + result.stderr if fail else result.stdout

    state = root / "state"
    if fixture:
        # Only the client sees the checkout. Only the server sees bucket credentials.
        homes["client"]["cwd"] = fixture.checkout
        # The client also owns its local disk stores, whose runs execute Python
        # in that owner (docs/cli.md: set the worker environment before the host).
        for role in ("client", "node"):
            homes[role]["env"]["TL_WORKER_PYTHON"] = os.environ["TL_WORKER_PYTHON"]
        homes["node"]["env"]["RUSTUP_HOME"] = os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup"))
        if "TL_RS_WORKER_RLIB" in os.environ:
            homes["node"]["env"]["TL_RS_WORKER_RLIB"] = os.environ["TL_RS_WORKER_RLIB"]
        homes["server"]["env"].update(fixture.params)
    kek = root / "server/test.key"
    kek.touch(mode=0o600)
    kek.write_bytes(kek.read_bytes() or os.urandom(32))
    homes["server"]["env"]["TL_KEK_FILE"] = str(kek)
    homes["node"]["env"].update(TL_NODE_LABELS="cpu,test,first", TL_REGION="test")
    relay = "relay_listen='127.0.0.1:0'\n" if os.environ.get("TL_PEER_RELAY") == "dedicated" else ""
    (root / "server/server.toml").write_text(
        f"root='{state}'\nlisten='127.0.0.1:0'\n{relay}[project.{name}]\norg='test'\ndurability='local'\n"
        "[worker.preview]\nlabels=['cpu','test']\nregion='test'\nhosts=['127.0.0.1']\ncpu=1\n"
        "[worker.source]\nlabels=['second']\n[worker.consumer]\nlabels=['first']\n"
        "[worker.ineligible]\nlabels=['gpu']\n"
    )
    server = subprocess.Popen([tl, "server", "--config", "server.toml"], **homes["server"], stderr=subprocess.PIPE)
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(server.stderr, selectors.EVENT_READ)
            assert selector.select(10)
        ready = server.stderr.readline().decode().strip()
        assert ready.startswith("listening on 127.0.0.1:"), ready
        url = "http://" + ready.split()[-1]
        client("auth", "login", url, "--token-file", state / "bootstrap.token")
        store = ("--store", f"default:{name}")
        args = *store, "sql", "SELECT $1 AS n", "--params", "[19]", "--json"
        client("--store", "default:other", "branch", fail=True)
        restricted = root / "client.token"
        restricted.touch(mode=0o600)
        restricted.write_bytes(client("auth", "--name", "default", "token", "create", "client", "--preset", "client"))
        client("auth", "--name", "restricted", "login", url, "--token-file", restricted)
        assert b"does not allow branches" in client("--store", f"restricted:{name}", "branch", "-d", "main", fail=True)
        assert b"no available joined SQL node" in client(*args, fail=True)
        with worker(client, tl, homes["node"]) as node:
            deadline = time.monotonic() + 10
            while True:
                result = subprocess.run([tl, *args], **homes["client"], capture_output=True, timeout=10)
                if result.returncode == 0:
                    break
                assert node.poll() is None and time.monotonic() < deadline, result.stderr
                assert b"no available joined SQL node" in result.stdout + result.stderr, result.stderr
                time.sleep(0.05)
            assert json.loads(result.stdout) == [{"n": 19}]
            yield client, state, url, node, homes
        if removes:
            assert b"error" in client(*store, "branch", fail=True), "the project is gone"
            return
        assert b"node" in client(*args, fail=True)
        if fixture:
            assert b"no execution node joined" in client(*store, "--branch", "exp/hosted", "run", "flow.tlane:out", fail=True)
            assert not fixture.wire.cut("no node, no payloads")
    finally:
        server.terminate()
        server.wait(timeout=10)


def exercise(root, tl, fixture=None):
    store = "--store", "default:demo"
    with joined(root, tl, fixture) as (client, state, url, node, homes):
        if fixture:
            branch = *store, "--branch", "exp/hosted"
            run = *branch, "run", "flow.tlane:input", "--json"
            def scale(n):
                subprocess.run([tl, "node", "--scale", f"ops={n}"], **homes["node"], check=True, timeout=10)
            scale(0)
            assert b"no execution node joined" in client(*run, fail=True)
            assert not fixture.wire.cut("zero compute capacity")
            scale(1)
            initial = json.loads(client(*run))
            fixture.succeeded(initial)
            writes = fixture.wire.cut("joined Python source")
            assert [(w["method"],w["status"]) for w in writes] == [("PUT",200),("HEAD",200)]
            assert writes[0]["query"]
            qualified = "default:demo:flow.tlane:input.value"
            pin, = json.loads(client("pin", qualified, "--ref", "exp/hosted", "--json"))
            assert pin["Pin"]["commit"] == initial["commit"]
            assert json.loads(client(*store, "pin", "ls", "--json")) == [pin]
            client("pin", "rm", "restricted:demo:flow.tlane:input.value", fail=True)
            assert json.loads(client("pin", "rm", qualified, "--json")) == [pin]
            assert not fixture.wire.cut("qualified hosted pin")
            query = 'SELECT value FROM "flow.tlane:input" ORDER BY value'
            rows = json.loads(client(*branch, "sql", query, "--json"))
            assert [v["value"] for v in rows] == [-4, 3, 7, 12]
            (read,) = fixture.wire.cut("joined SQL reads one signed range")
            assert read["method"] == "GET" and read["status"] == 206 and read["query"]
            assert read["match"] and read["range"]
            cached = json.loads(client(*run))
            fixture.succeeded(cached, hit=True)
            assert not fixture.wire.cut("joined cached source")
            jobs = "SELECT id, commit_id FROM jobs WHERE status='complete'"
            done = json.loads(client(*branch, "sql", jobs, "--json"))
            assert {(r["id"], r["commit_id"]) for r in done} >= {
                (r["run_id"], r["commit"]) for r in (initial, cached)
            }, done
            assert json.loads(client(*branch, "sql", "SELECT count(*) AS n FROM refs", "--json"))[0]["n"] > 0
            assert not fixture.wire.cut("joined catalog")
            from transfer import fetched
            fetched(client, fixture, cached, rows, url, state / "bootstrap.token")
            mapped = *branch, "run", "flow.tlane:doubled", "--json"
            fixture.succeeded(json.loads(client(*mapped)))
            requests = fixture.wire.cut("joined Python map")
            assert [(r["method"],r["status"]) for r in requests] == [("GET",206),("PUT",200),("HEAD",200)]
            assert requests[0]["query"] and requests[1]["query"]
            query = 'SELECT _pos, _id, value FROM "flow.tlane:doubled" ORDER BY _pos'
            result = json.loads(client(*branch, "sql", query, "--json"))
            assert [v["value"] for v in result] == [6,14,-8,24]
            assert [v["_pos"] for v in result] == list(range(4))
            assert len({v["_id"] for v in result}) == 4
            read, = fixture.wire.cut("joined map result")
            assert read["method"] == "GET" and read["status"] == 206
            fixture.succeeded(json.loads(client(*mapped)),hit=True)
            assert not fixture.wire.cut("joined cached map")
            from tokens import exercise as tokens
            tokens(client, fixture, url)
            cancel_active(client, fixture, branch)
            exercise_files(client, branch, fixture)
            from r2.paths import exercise as paths
            paths(client, branch, fixture)
            multiple_blocks(client, branch, fixture)
            from r2.pilot import exercise as pilot
            pilot(client, fixture, (*store, "--branch", "exp/pilot"), scale)

        client(*store, "sql", "SELECT * FROM missing", fail=True)
        assert json.loads(client(*store, "sql", "SELECT 1 WHERE FALSE", "--json")) == []
        assert json.loads(client(*store, "sql", "SELECT repeat('x', 1100000) AS s", "--json")) == [{"s": "x" * 1100000}]
        if fixture:
            check_secrets(client, fixture, state, url)
            retry_archived(client, fixture, (*store, "--branch", "exp/retry"))
            native(client, fixture, branch)
            from r2.actor import exercise as actor
            actor(client, fixture, tl, homes["client"])
            from nodes import independent
            independent(client, tl, homes["node"], fixture, branch)
            subprocess.run([tl, "node", "--drain"], **homes["node"],check=True,timeout=10)
            assert node.wait(timeout=10) == 0
    if fixture:
        # A replacement owner reopens the SQLite and Git volume without
        # reconstructing payloads. The previous node exited before restart.
        with joined(root, tl, fixture) as (client, *_):
            recovered = json.loads(client(*branch, "run", "native.tlane:numbers", "--json"))
            fixture.succeeded(recovered, hit=True)
            assert not fixture.wire.cut("joined owner recovery")
            rows = json.loads(client(*branch, "sql", 'SELECT value FROM "native.tlane:numbers" ORDER BY _pos', "--json"))
            assert [r["value"] for r in rows] == [6, 10, 6]
            read, = fixture.wire.cut("joined recovered read")
            assert read["status"] == 206 and read["query"]


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        exercise(Path(directory), str(Path(sys.argv[1]).resolve()))
