"""Loss of an acknowledgement, late installation and transient proxy damage."""

from contextlib import closing
import sqlite3
import threading

from werkzeug.wrappers import Response

from wire import check, count


class Hold:
    """Pause one genuine HTTP upload before installation or after installation."""

    def __init__(self, app, installed):
        self.app = app
        self.installed = installed
        self.held = threading.Event()
        self.resume = threading.Event()
        self.finished = threading.Event()
        self.path = None

    def wait(self):
        self.held.set()
        if not self.resume.wait(15):
            raise TimeoutError("PUT not released")

    def __call__(self, env, done):
        if env["REQUEST_METHOD"] != "PUT" or self.path:
            return self.app(env, done)
        self.path = env["PATH_INFO"]
        if not self.installed:
            self.wait()

        def intercept(status, headers, *args):
            if self.installed:
                self.wait()
            result = done(status, headers, *args)
            self.finished.set()
            return result

        return self.app(env, intercept)


def journal(p):
    path = (p.store / "catalog/catalog.sqlite").as_uri()
    with closing(sqlite3.connect(path + "?mode=ro", uri=True)) as db:
        return {
            table: dict(db.execute(f"SELECT id, body FROM {table}"))
            for table in ("uploads", "retired", "packs")
        }


def interrupted(wire, p, target, installed):
    initial = p.seed()
    hold = Hold(wire.app, installed)
    wire.app = hold
    try:
        data, started = p.cli("detached", *target, "--detach")
        rid = started["run_id"]
        assert hold.held.wait(5)
        data += wire.cut("pending")
        count(data, get=1, put=1)
        check([r for r in data if r["method"] == "GET"], p.bucket, p.objects)
        put, = [r for r in data if r["method"] == "PUT"]
        assert put["none"] == "*" and put["path"] == hold.path
        key = hold.path.split("/", 2)[2]
        before = journal(p)
        assert set(before["uploads"]) == {key}
        assert set(before["packs"]) == set(p.objects)
        assert p.bare("busy", "status", rid)["status"] == "running"
        assert p.branch() == initial
        p.stop()
        if installed:
            hold.resume.set()
            assert hold.finished.wait(3)
        events, failed = p.cli("recover", "status", rid)
        assert failed["status"] == "failed" and failed["commit"]
        head, = events
        assert head["path"] == hold.path and head["method"] == "HEAD"
        assert head["status"] == (200 if installed else 404)
        assert p.branch() == initial
    finally:
        hold.resume.set()
        wire.app = hold.app
    assert hold.finished.wait(3)
    # This request goes directly to the emulator, independently of Tensorlane.
    present = wire.client.head_object(Bucket=p.bucket, Key=key)
    observed, = wire.cut("Boto3 after server release")
    assert observed["status"] == 200 and observed["etag"] == present["ETag"] == put["etag"]
    assert put["status"] == 200
    after = journal(p)
    assert after["packs"] == before["packs"]
    events, value = p.cli("linked retry", "retry", rid)
    assert value["retry_of"] == rid
    p.succeeded(value)
    count(events, get=1, put=1)
    check(events, p.bucket, p.objects)
    assert key not in p.objects
    p.stop()
    p.hit("post-retry hit")
    p.stop()
    p.read()
    p.stop()
    final = journal(p)
    assert set(final["packs"]) == set(p.objects)
    assert after["uploads"] == final["uploads"]
    assert after["retired"] == final["retired"]
    if installed:
        assert set(final["retired"]) == {key} and not final["uploads"]
    else:
        expected = {"uncertain/" + key: before["uploads"][key]}
        assert final["uploads"] == expected, "late visible object untracked"


INPUT = ("sql", 'SELECT value FROM "flow.tlane:input" ORDER BY _pos')


def altered(app, mode):
    def damage(env, done):
        original = Response.from_app(app, env, buffered=True)
        assert env["REQUEST_METHOD"] == "GET" and original.status_code == 206
        if mode == "ignore range":
            original.status_code = 200
            del original.headers["Content-Range"]
        elif mode == "missing range":
            del original.headers["Content-Range"]
        elif mode == "wrong range":
            total = original.headers["Content-Range"].split("/")[-1]
            original.headers["Content-Range"] = f"bytes 1-3/{total}"
        elif mode == "wrong tag":
            original.headers["ETag"] = '"different-generation"'
        elif mode == "conflicting errors":
            xml = "<Error><Code>NoSuchKey</Code></Error><Error><Code>NoSuchBucket</Code></Error>"
            original = Response(xml, status=404, content_type="application/xml")
        else:
            status = {"NoSuchBucket": 404, "AccessDenied": 403, "SlowDown": 503}[mode]
            xml = f"<Error><Code>{mode}</Code><Message>Test fault</Message></Error>"
            original = Response(xml, status=status, content_type="application/xml")
        return original(env, done)

    return damage


def damaged(wire, p, mode, values):
    initial = p.seed()
    p.stop()
    original = wire.app
    try:
        wire.app = altered(original, mode)
        events, rows = p.cli(mode, *INPUT, success=False)
        count(events, get=1)
        assert not isinstance(rows, list)
        assert p.branch() == initial
    finally:
        wire.app = original
    p.stop()
    data, rows = p.cli("restored", *INPUT)
    count(data, get=1)
    check(data, p.bucket, p.objects)
    assert events[0]["match"] == data[0]["match"]
    assert events[0]["path"] == data[0]["path"]
    assert [r["value"] for r in rows] == values
    assert p.branch() == initial
    p.stop()
    value = p.bare("seed hit", "run", "flow.tlane:input")
    p.succeeded(value, hit=True)


def faults(wire, project, target, values):
    for installed in (True, False):
        with project(wire) as p:
            interrupted(wire, p, target, installed)
    for mode in ("ignore range", "missing range", "wrong range", "wrong tag",
                 "conflicting errors", "NoSuchBucket", "AccessDenied", "SlowDown"):
        with project(wire) as p:
            damaged(wire, p, mode, values)


def concurrent_recovery(wire, project, seed):
    """Four orphan reservations can be checked in one round trip."""
    with project(wire, new=False) as p:
        paths = set()
        for _ in range(4):
            events, _ = p.cli("orphaned reservation", *seed, success=False)
            put, = events
            assert put["method"] == "PUT" and put["status"] == 404
            paths.add(put["path"])
        assert len(paths) == 4
        p.stop()
        barrier = threading.Barrier(4, timeout=5)
        backend = wire.app

        def hold(env, done):
            if env["REQUEST_METHOD"] == "HEAD":
                try:
                    barrier.wait()
                except threading.BrokenBarrierError:
                    pass
            return backend(env, done)

        wire.app = hold
        try:
            events, rows = p.cli("parallel orphan checks", "branch")
            assert not rows
            assert len(events) == 4 and {r["path"] for r in events} == paths
            assert all(r["method"] == "HEAD" and r["status"] == 404 for r in events)
            assert not barrier.broken, "orphan checks did not overlap"
        finally:
            wire.app = backend
        p.stop()
        assert not p.bare("reopen after reconciliation", "branch")


def multipart(wire, project, target):
    """Hold the first part until the second arrives at the object store."""
    from urllib.parse import parse_qs

    overlap = threading.Event()
    app = wire.app

    def pause(env, done):
        part = parse_qs(env["QUERY_STRING"]).get("partNumber")
        if part == ["1"] and not overlap.wait(5):
            return Response("serial upload", status=503)(env, done)
        if part == ["2"]:
            overlap.set()
        return app(env, done)

    with project(wire) as p:
        (p.checkout / "leaf.py").write_text("""
import random
from collections.abc import Iterator

def generate() -> Iterator[bytes]:
    rng = random.Random(12)
    for i in range(1200):
        yield rng.randbytes(32768)

def size(x: bytes) -> int:
    return len(x)
""")
        (p.checkout / "flow.tlane").write_text(
            'from "leaf.py" import generate, size\nlet input = generate()\nlet sizes = size(input.value)\n'
        )
        p.bare("check", "check", "--update-lock", "--codegen")
        wire.app = pause
        try:
            events, run = p.cli("concurrent multipart", *target)
        finally:
            wire.app = app
        p.succeeded(run)
        assert [e["method"] for e in events] == ["POST", "PUT", "PUT", "PUT", "POST"]
        assert all(e["status"] == 200 for e in events)
        assert events[-1]["none"] == "*"
        assert overlap.is_set()
        p.stop()
        p.succeeded(p.bare("multipart hit", *target), hit=True)
        reads, run = p.cli("multipart read", "run", "flow.tlane:sizes")
        p.succeeded(run)
        count(reads, get=3, put=1)
        query = 'SELECT sum(value) AS bytes FROM "flow.tlane:sizes"'
        data, rows = p.cli("check sizes", "sql", query)
        count(data, get=1)
        assert rows == [{"bytes": 1200 * 32768}]
        multipart_restart(wire, p, target)


def multipart_restart(wire, p, target):
    """Stop only this project's host after all parts but before completion."""
    app = wire.app
    held = threading.Event()
    resume = threading.Event()

    def hold(env, done):
        if env["REQUEST_METHOD"] == "POST" and "uploadId=" in env["QUERY_STRING"]:
            held.set()
            assert resume.wait(10)
            return Response("connection interrupted", status=503)(env, done)
        return app(env, done)

    leaf = p.checkout / "leaf.py"
    leaf.write_text(leaf.read_text().replace("Random(12)", "Random(18)"))
    p.bare("change multipart source", "check", "--update-lock", "--codegen")
    wire.app = hold
    try:
        events, started = p.cli("start multipart", *target, "--detach")
        assert held.wait(10)
        events += wire.cut("multipart completion pending")
        key, = journal(p)["uploads"]
        assert events[-1]["path"].endswith("/" + key)
        assert events[-1]["params"][0][0] == "uploadId"
        p.stop()
    finally:
        wire.app = app
        resume.set()
    recovery, result = p.cli("abort abandoned upload", "status", started["run_id"])
    assert result["status"] == "failed"
    assert [(r["method"], r["status"]) for r in recovery] == [("HEAD", 404), ("DELETE", 204)]
    assert recovery[1]["params"] == events[-1]["params"]
    assert key not in journal(p)["packs"]
    assert not wire.client.list_multipart_uploads(Bucket=p.bucket).get("Uploads")
    wire.cut("Boto3 after multipart recovery")
    p.stop()
    p.bare("no repeated abort", "branch")
