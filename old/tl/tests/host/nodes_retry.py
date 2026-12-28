"""A joined node keeps the good rows of a failed call, and a retry calls only the others."""
import json
import socket
from concurrent.futures import ThreadPoolExecutor


def recover_rows(client, project, branch):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(3)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.bind(("127.0.0.1", 0))
            (project.checkout / "recover.py").write_text(f"""
import socket

def probe(n: int, ys: list[int], tail: int) -> int:
    assert ys == [1,3,7] and tail == 7
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(bytes([n]), {witness.getsockname()!r})
    if n == 4:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as block:
            block.bind({gate.getsockname()!r})
    return 10 + n
""")
            (project.checkout / "recover.tlane").write_text("""
from "recover.py" import probe
let data = [1, 2, 3, 4, 5]
let side = [1, 3, 7]
let result = probe(data.value, broadcast(side.value), latest(side.value))
""")
            client("check", "--update-lock", "--codegen")
            project.succeeded(json.loads(client(*branch, "run", "recover.tlane:data", "--json")))
            project.succeeded(json.loads(client(*branch, "run", "recover.tlane:side", "--json")))
            assert project.wire.cut("joined recovery input")
            run = *branch, "run", "recover.tlane:result", "--json"
            first = json.loads(client(*run, fail=True))
            assert first["failed_rows"] == 1 and first["completed_rows"] == 4, first
            assert [witness.recv(1)[0] for _ in range(5)] == [1, 2, 3, 4, 5]
            assert project.wire.cut("joined private map checkpoint")
        done = json.loads(client(*branch, "retry", first["run_id"], "--only-errors", "--json"))
        project.succeeded(done)
        assert witness.recv(1) == bytes([4])
        assert project.wire.cut("joined sparse replay")
        query = 'SELECT value FROM "recover.tlane:result" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", query, "--json")) == [{"value": i} for i in range(11, 16)]
        assert project.wire.cut("joined replay rows")
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("joined cached replay")


def recover_edits(client, project, branch):
    """The same for an edit over three blocks and for a REFRESH of a finished table."""
    block = 2048
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(3)
        (project.checkout / "patched.py").write_text(f"""
import socket

def probe(n: int) -> int:
    if n >= 100000 or n == 5:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
            out.bind(("127.0.0.1", 0))
            out.sendto(str(n).encode(), {witness.getsockname()!r})
            out.settimeout(3)
            if out.recv(8) == b"raise":
                raise ValueError(f"bad {{n}}")
    return 10 + n
""")
        (project.checkout / "patched.tlane").write_text("""
from "patched.py" import probe
external data: { key id: int, n: int }
let result = probe(data.n)
""")
        client("check", "--update-lock", "--codegen")
        rows = {i: i for i in range(3 * block)}

        def edit(action, changed):
            rows.update(changed)
            text = "\n".join(json.dumps({"id": i, "n": n}) for i, n in changed.items())
            client(*branch, "edit", "patched.tlane:data", action, "--json", stdin=text.encode())

        def call(*args, calls, bad=None):
            with ThreadPoolExecutor(1) as pool:
                pending = pool.submit(client, *branch, *args, "--json", fail=bad is not None)
                seen = []
                for _ in calls:
                    value, peer = witness.recvfrom(16)
                    seen.append(int(value))
                    witness.sendto(b"raise" if seen[-1] == bad else b"ok", peer)
                result = json.loads(pending.result())
            assert sorted(seen) == sorted(calls), (seen, calls)
            witness.setblocking(False)
            try:
                assert not witness.recv(16)
            except BlockingIOError:
                witness.settimeout(3)
            return result

        run = "run", "patched.tlane:result"
        edit("append", rows)
        project.succeeded(call(*run, calls=[5]))
        changed = {b * block + i: 100000 + b * block + i for b in range(3) for i in (6, 7)}
        bad = 100000 + block + 7
        edit("upsert", changed)
        first = call(*run, calls=changed.values(), bad=bad)
        assert (first["status"], first["failed_rows"]) == ("partial", 1), first
        again = call("retry", "--only-errors", calls=[bad], bad=bad)
        assert again["status"] == "partial", again
        project.succeeded(call("retry", "--only-errors", calls=[bad]))
        refresh = call(*run, "--cache", "REFRESH patched.tlane:result WHERE _pos < 8", calls=[5, 100006, 100007], bad=5)
        assert (refresh["status"], refresh["failed_rows"]) == ("partial", 1), refresh
        project.succeeded(call("retry", "--only-errors", calls=[5]))
        query = 'SELECT value FROM "patched.tlane:result" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", query, "--json")) == [{"value": 10 + n} for n in rows.values()]
        assert project.wire.cut("joined edits and their retries")
        project.succeeded(call(*run, calls=[]), hit=True)
        assert not project.wire.cut("joined cached edit")


def keep_groups(client, project, branch):
    """A joined node reads an earlier result and its input, and calls only what changed."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        (project.checkout / "scopes.py").write_text(f"""
import socket

def pair(xs: list[int]) -> tuple[list[int], int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as out:
        out.sendto(repr(xs).encode(), {witness.getsockname()!r})
    return [x + 1 for x in xs], len(xs)
""")
        (project.checkout / "scopes.tlane").write_text("""
from "scopes.py" import pair
external raw: { key id: int, x: int }
let data = sql`SELECT x * 3 AS x, x % 3 AS g FROM ${raw} ORDER BY id`
let (each, size) = pair(data.x group by data.g)
let (window, count) = pair(data.x, @batch=4)
""")
        client("check", "--update-lock", "--codegen")
        rows = {}

        def check(changed, calls):
            rows.update(changed)
            text = "\n".join(json.dumps({"id": i, "x": x}) for i, x in changed.items())
            client(*branch, "edit", "scopes.tlane:raw", "upsert", "--json", stdin=text.encode())
            project.succeeded(json.loads(client(*branch, "run", "scopes.tlane", "--json")))
            seen = []
            witness.settimeout(0.3)
            try:
                while True:
                    seen.append(json.loads(witness.recv(256)))
            except TimeoutError:
                assert sorted(seen) == sorted(calls), seen
            xs = [x * 3 for x in rows.values()]
            groups = {}
            for x in xs:
                groups.setdefault(x // 3 % 3, []).append(x + 1)
            want = {"each": list(groups.values()), "size": [len(g) for g in groups.values()],
                    "window": [[x + 1 for x in xs[i:i + 4]] for i in range(0, len(xs), 4)],
                    "count": [len(xs[i:i + 4]) for i in range(0, len(xs), 4)]}
            for name, values in want.items():
                query = f'SELECT value FROM "scopes.tlane:{name}" ORDER BY _pos'
                got = [r["value"] for r in json.loads(client(*branch, "sql", query, "--json"))]
                assert got == values, (name, got, values)

        check({i: i for i in range(10)},
              [[0, 9, 18, 27], [3, 12, 21], [6, 15, 24], [0, 3, 6, 9], [12, 15, 18, 21], [24, 27]])
        check({4: 40}, [[3, 120, 21], [120, 15, 18, 21]])
        check({10: 10}, [[3, 120, 21, 30], [24, 27, 30]])
        assert project.wire.cut("joined kept groups")


def keep_answers(client, project, branch):
    """After a REFRESH a joined node never takes a whole result from before it."""
    (project.checkout / "answers.py").write_text("""
import uuid

def ask(x: int) -> str:
    return f"{x}:{uuid.uuid4()}"
""")

    def run(where, *args):
        (project.checkout / "answers.tlane").write_text(f"""
from "answers.py" import ask
external raw: {{ key id: int, x: int }}
let data = sql`SELECT x FROM ${{raw}} WHERE {where} ORDER BY id`
let out = ask(data.x)
""")
        client("check", "--update-lock", "--codegen")
        if not args:
            rows = "\n".join(json.dumps({"id": i, "x": i}) for i in range(3))
            client(*branch, "edit", "answers.tlane:raw", "upsert", "--json", stdin=rows.encode())
            client(*branch, "run", "answers.tlane:data", "--json")
        client(*branch, "run", "answers.tlane:out", *args, "--json")
        query = 'SELECT value FROM "answers.tlane:out"'
        return {r["value"] for r in json.loads(client(*branch, "sql", query, "--json"))}

    first = run("x >= 0")
    assert run("x > -1") == first
    assert not first & run("x > -1", "--cache", "REFRESH answers.tlane:out")
    assert not first & run("x > -2")
    assert project.wire.cut("joined kept answers")
