"""Every call of the SDK against a real project: the cases of
sdks/js/tests/calls.js, for the blocking client and the asyncio one.
`python calls.py asyncio '{"address":…,"token":…,"ca":…,"branch":…}'`"""

import asyncio
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
import inspect
import io
import json
import math
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory
import threading
import time
import traceback
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).parents[2]))
from tensorlane import sdk  # noqa: E402
from edges import followed_edits, hard_pages, refusals, revoked_runs  # noqa: E402
from window import spanning  # noqa: E402
CLIPS, RESULT = "sdk.tlane:clips", "sdk.tlane:result"


def same(got, expected, what):
    assert got == expected, f"{what}: got {got!r}, expected {expected!r}"


def fails(call, kind, what):
    try:
        call()
    except kind as error:
        return error
    raise AssertionError(f"{what}: expected {kind.__name__}")


def clip(id, text, **more):
    return {"id": id, "text": text, "size": 1, "sound": None, **more}


def rows(db, **_):
    found = db.sql("SELECT 9007199254740993 AS big, CAST('NaN' AS DOUBLE) AS nan, make_array(9007199254740993) AS list, arrow_cast(make_array(9007199254740993), 'FixedSizeList(1, Int64)') AS tensor, :word AS word", {"word": "é"})
    (row,) = found.all()
    same((row["big"], math.isnan(row["nan"]), row["list"], row["tensor"], row["word"]), (9007199254740993, True, [9007199254740993], [9007199254740993], "é"), "values")
    same([column["type"] for column in found.columns], ["Int64", "Float64", {"List": "Int64"}, {"List": "Int64"}, "Utf8"], "types")
    same(db.sql("SELECT ? AS n", [2]).first(), {"n": 2}, "a list of parameters")
    same(sum(row["value"] for row in db.sql("SELECT value FROM generate_series(1, 100000) t(value)")), 5000050000, "many rows")
    fails(lambda: db.sql("SELECT * FROM nothing").all(), sdk.SchemaError, "an unknown table")
    same(db.sql("SELECT 1 AS n UNION ALL SELECT 2 ORDER BY n").arrow().to_pylist(), [{"n": 1}, {"n": 2}], "an Arrow table")


def runs(db, **_):
    plan = db.plan(RESULT)
    run = db.run(RESULT, plan=plan, message="from the SDK")
    same([info["state"] for info in run.watch()][-1], "succeeded", "the last state")
    done = run.wait(timeout=1)
    same((done["run_message"], len(done["commit"])), ("from the SDK", 64), "a finished run")
    same(db.sql(f'SELECT value FROM "{RESULT}" ORDER BY value').all(), [{"value": 62}, {"value": 64}], "its rows")
    same((db.runs.latest().id, db.runs.get(run.id).info["state"]), (run.id, "succeeded"), "finding a run")
    same(len([row for row in run.logs().all() if "doubling" in row["line"]]), 2, "what it printed")
    same(run.errors(), {}, "errors")
    same(run.cancel(), False, "stopping a finished run")
    same(db.runs.failed()["entries"], [], "failed runs")
    fails(lambda: db.run("sdk.tlane:absent"), sdk.TensorlaneError, "an unknown target")
    same(type(db.plan_fingerprint()["fixed"]), bool, "whether a plan is current")
    tried = db.run(RESULT, try_rows=1)
    same((tried.branch.startswith("try/"), tried.wait()["completed_rows"] <= 1), (True, True), "a try on its own branch")
    fails(lambda: db.run("sdk.tlane", try_rows=1), sdk.TensorlaneError, "a try without a table")
    copy = db.run(RESULT, commit=done["commit"], from_=done["commit"], branch="exp/sdk-copy")
    same((copy.branch, copy.wait()["state"]), ("exp/sdk-copy", "succeeded"), "the code and data of a version on another branch")
    db.branch("exp/sdk-copy").delete()
    db.branch(tried.branch).delete()
    same("run" in db.permissions(), True, "what this token may do")
    again = db.run(RESULT, continuous=True, debounce_ms=50)
    same(again.status()["state"], "running", "the state of a continuous run")
    same(again.cancel(), True, "stopping a continuous run")


def edits(db, **_):
    @dataclass
    class Clip:
        id: int
        text: str
        size: int = 1
        sound: bytes | None = None

    clips = db.table(CLIPS)
    same(clips.append([clip(1, "a"), Clip(2, "b"), clip(9007199254740993, "big")])["rows"], 3, "appended")
    clips.upsert(clip(2, "B"))
    clips.delete({"id": 1})
    same(db.sql(f'SELECT id, text FROM "{CLIPS}" ORDER BY id').all(), [{"id": 2, "text": "B"}, {"id": 9007199254740993, "text": "big"}], "edited rows")
    clips.append(clip(id, "x") for id in (3, 4, 5))
    pages, after = [], None
    while True:
        page = clips.rows("id < :most", {"most": 100}, sort="-id", columns=["id"], limit=2, after=after)
        pages.append([row["id"] for row in page.rows])
        if (after := page.next) is None:
            break
    same(pages, [[5, 4], [3, 2], []], "sorted pages")
    first = clips.rows(limit=3)
    same(len(clips.rows(limit=3, after=first.next).rows), 2, "pages in stored order")
    fails(lambda: clips.append(clip(3, "again")), sdk.TensorlaneError, "a duplicate key")


def files(db, local, **_):
    data, clips = bytes(i * 7 % 256 for i in range(2_500_000)), db.table(CLIPS)
    file = db.files.put(data)
    clips.append([clip(50, "stored", sound=file), clip(51, "inline", sound=b"\1\2\3")])
    stored, inline = [row["sound"] for row in db.sql(f'SELECT sound FROM "{CLIPS}" WHERE id >= 50 AND id < 60 ORDER BY id')]
    same(db.files.read(inline), b"\1\2\3", "bytes sent in the row")
    same(stored.length, len(data), "the size of a stored file")
    absent = sdk.FileRef.of("00000000" + str(stored)[8:])
    fails(lambda: clips.append(clip(52, "absent", sound=absent)), sdk.NotFound, "a file that nobody stored")
    same(db.files.read(stored) == data, True, "an uploaded file")
    same(db.files.read(str(stored), (5, 8)), data[5:8], "a range, by its text")
    with TemporaryDirectory() as folder:
        Path(folder, "nested").mkdir()
        Path(folder, "nested", "weights").write_bytes(data)
        kept = tarfile.open(fileobj=io.BytesIO(db.files.read(db.files.put(Path(folder)))))
        same(kept.extractfile("./nested/weights").read() == data, True, "a folder")
    if local:
        fails(lambda: db.files.url(stored), sdk.TensorlaneError, "a link at a socket")
    else:
        same("/File/" in db.files.url(stored), True, "a link")


def watching(db, **_):
    clips = db.table(CLIPS)
    same(next(clips.watch())["rows_added"], 3, "the first change of the table")
    before = db.log(limit=1)[0]["commit"]
    one, two = clips.watch(before), clips.watch(before)
    commit = clips.append(clip(70, "seen"))["commit"]
    same([next(one)["commit_id"], next(two)["commit_id"]], [commit, commit], "both see the change")
    one.close()
    later = clips.append(clip(71, "later"))["commit"]
    same(next(two)["commit_id"], later, "the other goes on")
    two.close()
    resumed = clips.watch(before)
    same([next(resumed)["commit_id"], next(resumed)["commit_id"]], [commit, later], "resuming catches up")
    resumed.close()


def actors(db, **_):
    echo = db.actor("sdk.tlane:echo")
    same([echo.call("add", 1), echo.call("add", 2)], [1, 3], "calls keep their order")
    same(list(echo.stream("count", 3)), [0, 1, 2], "yielded values")
    same(fails(lambda: echo.call("fail"), sdk.ActorError, "a method that raises").type, "ValueError", "what it raised")
    same(echo.call("add", 1), 4, "the session goes on")
    same(list(echo.stream("twice", iter([4, 5, 6]), 1)), [9, 11, 13], "streamed both ways")
    same(sum(echo.stream("twice", iter(range(1000)))), 999000, "much input")

    def broken():
        yield 1
        raise LookupError("no more")
    same(str(fails(lambda: list(echo.stream("twice", broken())), LookupError, "input that fails")), "no more", "why it failed")
    echo.close()
    other = db.actor("sdk.tlane:echo")
    fails(lambda: other.call("absent"), sdk.NotFound, "a method that does not exist")
    fails(lambda: other.call("add", b"1"), TypeError, "a value JSON would change")
    same(other.call("add", 1), 1, "a first call that was refused leaves the actor usable")
    other.close()


def versions(db, **_):
    head, before = [entry["commit"] for entry in db.log(limit=2)]
    count = f'SELECT count(*) AS n FROM "{CLIPS}"'
    same(db.log(at=before, limit=1)[0]["commit"], before, "history from a commit")
    same(db.sql(count, at=before).first()["n"] > 0, True, "an older version")
    same(isinstance(db.diff(before, head), list), True, "a diff")
    same(isinstance(db.changes(before, head), dict), True, "changes")
    block = db.inspect(count, commit=head, block=0)
    same((type(block.first()["n"]), block.snapshot["commit"]), (int, head), "one block of a version")
    planned = db.plan_files()
    path = planned["plans"][0]["file"]
    same((db.code.read(path, at=planned["source"]), db.plan_files(commit=head).get("fingerprint")), (db.code.read(path), None), "the code it planned")
    if planned["hosted"]:
        fails(lambda: db.changes(head, planned["source"]), sdk.TensorlaneError, "a checkout that a hosted project does not have")
    else:
        same(isinstance(db.changes(head, planned["source"])["files"], list), True, "changes of the planned code")
    same(db.at in [branch["name"] for branch in db.branches()], True, "branches")
    same(isinstance(db.branches(compare=db.at), list), True, "compared branches")
    run = db.run(RESULT)
    run.wait()
    db.tag("sdk-tag", run)
    same([tag["name"] for tag in db.tags()["entries"]], ["sdk-tag"], "tags")
    same(db.sql(f'SELECT count(*) AS n FROM "{RESULT}"', at="sdk-tag").first()["n"], 2, "a query at a tag")
    same([db.log(at="sdk-tag", limit=1)[0]["commit"], db.schema(at="sdk-tag")["commit"]], [run.commit] * 2, "history and schema at a tag")
    db.untag("sdk-tag")
    same(db.tags()["entries"], [], "no tags")
    pin = db.pin(RESULT, at=head)
    same([one["id"] for one in db.pins()], [pin["id"]], "pins")
    db.unpin(pin["id"])
    same(db.pins(), [], "no pins")
    same(db.branch(db.at).reset(before), before, "moving a branch back")
    commit = db.run(RESULT, branch="exp/ahead", from_=db.at).wait()["commit"]
    same(db.branch(db.at).fast_forward("exp/ahead"), commit, "and forward")
    db.branch("exp/ahead").delete()
    trace = db.table(RESULT).trace(0, "value")
    same("sdk.tlane:seed" in [row["table"] for row in trace["lineage"]], True, "what made a value")


def code(db, **_):
    same("sdk.tlane" in db.code.files(), True, "files")
    same("def double" in db.code.read("sdk_calls.py"), True, "source")
    same(db.code.check(), [], "no diagnostics")
    same("external clips" in db.code.read("sdk.tlane", at=db.at), True, "source of a branch")
    same(isinstance(db.code.format("sdk.tlane"), list), True, "formatting")
    same("count: int | None" in db.code.types("python"), True, "row types")


def project(db, server, **_):
    schema = db.schema()
    same((CLIPS in [table["target"] for table in schema["tables"]], len(schema["actors"]) > 0), (True, True), "schema")
    for call in (db.health, db.resources, db.telemetry, db.services, db.doctor):
        assert call() is not None
    for call in (db.storage.usage, db.storage.evicted, db.storage.policy):
        same(isinstance(call(), dict), True, "storage")
    db.storage.set_policy(db.storage.policy())
    preview = db.storage.collect(dry_run=True, policy={"mode": "ttl", "ttl": 86400})
    same((preview["dry_run"], isinstance(db.storage.candidates(), list)), (True, True), "what a cleanup would do")
    fails(lambda: db.storage.collect(stamp=preview["stamp"] - 1), sdk.TensorlaneError, "a cleanup of a store that changed")
    fails(lambda: db.service("absent").scale(2), sdk.NotFound, "an unknown service")
    same((db.apps.list(), db.apps.views(), db.apps.list(at=sdk.CHECKOUT)), ([], [], []), "apps and views")
    fails(lambda: db.apps.start("page"), sdk.TensorlaneError, "an app without a window")
    if server:
        listed = server.projects()[0]
        same(len(server.project(listed["name"], branch=db.at).schema()["tables"]) > 0, True, "a listed project")
        gone = db.delete()
        same((gone["project"], len(gone["token"]) > 0), (listed["name"], True), "what a removal deletes")
        fails(lambda: db.delete(confirm="other", preview=gone), sdk.TensorlaneError, "a removal under another name")
    else:
        fails(db.delete, sdk.TensorlaneError, "removal without a window")
    db.secrets.set("SDK_WORD", "hidden")
    same(("SDK_WORD" in db.secrets.list(), db.secrets.get("SDK_WORD")), (True, "hidden"), "a secret")
    db.secrets.remove("SDK_WORD")
    same("SDK_WORD" in db.secrets.list(), False, "a removed secret")


def tokens(db, connect, **_):
    made = db.tokens.create("sdk reader", allow={"read": [RESULT]}, expires="1h", limits={"requests_per_s": 3})
    reader = connect(made["secret"])
    same(len(reader.table(RESULT).rows().rows), 2, "what it may read")
    fails(lambda: reader.sql(f'SELECT * FROM "{CLIPS}"').all(), sdk.PermissionDenied, "another table")
    fails(lambda: reader.run(RESULT), sdk.PermissionDenied, "a run")
    limited = fails(lambda: [reader.permissions() for _ in range(9)], sdk.RateLimited, "too many requests")
    same(0 < limited.retry_after_ms <= 1000, True, "when to retry")
    same(made["token"]["id"] in [token["id"] for token in db.tokens.list()], True, "tokens")
    db.tokens.revoke(made["token"]["id"])
    fails(reader.schema, sdk.PermissionDenied, "a revoked token")


def limited_files(db, connect, **_):
    """A limited token uses the files it uploaded or read, however it learned the address of another."""
    data, clips = b"limited" * 1000, db.table(CLIPS)
    hidden = db.files.put(b"hidden" * 1000)
    clips.append(clip(80, "hidden", sound=hidden))
    lists = {"read": [CLIPS], "edit": [CLIPS]}
    names = [db.tokens.create(name, allow=allow)["secret"] for name, allow in
             (("sdk studio", lists), ("sdk other", lists), ("sdk blind", {"read": [RESULT], "edit": [CLIPS]}))]
    studio, other, blind = map(connect, names)
    file = studio.files.put(data)
    same(studio.files.read(file), data, "what it uploaded")
    studio.table(CLIPS).append(clip(81, "limited", sound=file))
    for reader in (other, blind):
        fails(lambda: reader.files.read(file), sdk.PermissionDenied, "a bare address")
        fails(lambda: reader.table(CLIPS).append(clip(82, "taken", sound=file)), sdk.PermissionDenied, "a bare address in a row")
    find = f'SELECT sound FROM "{CLIPS}" WHERE id = 81'
    same(other.files.read(other.sql(find).first()["sound"]), data, "a file it read from a row")
    other.table(CLIPS).append(clip(82, "again", sound=file))
    other.sql(f'SELECT sound FROM "{CLIPS}" WHERE id = 80').arrow()
    same(len(other.files.read(hidden)), 6000, "a file in an Arrow answer")
    address, own = f"X'{hidden}'", blind.files.put(b"own" * 1000)
    blind_rows = f'SELECT value FROM "{RESULT}" LIMIT 1'
    for forged in (f"SELECT arrow_cast({address}, 'FixedSizeBinary(52)') AS f", f"SELECT \"arrow_cast\"({address}, 'FixedSizeBinary(52)') AS f",
                   f"SELECT arrow_try_cast({address}, 'FixedSizeBinary(52)') AS f", f"SELECT CAST({address} AS BINARY(52)) AS f",
                   f"SELECT CAST({address} AS FixedSizeBinary(52)) AS f", f"SELECT {address} AS f",
                   f"SELECT CASE WHEN true THEN {address} END AS f FROM ({blind_rows})"):
        try:
            blind.sql(forged).all()
        except sdk.TensorlaneError:
            pass
        fails(lambda: blind.files.read(hidden), sdk.PermissionDenied, forged)
    same(len(blind.files.read(own)), 3000, "its own upload")
    # The same in a query that also reads real files, whose columns an address could join.
    absent = db.files.put(b"absent" * 1000)
    address, part = f"X'{absent}'", "sound['descriptor']"
    rows = f'FROM "{CLIPS}" WHERE id = 81'
    for forged in (f"SELECT sound {rows} UNION ALL SELECT {address}",
                   f"SELECT {part} AS f {rows} UNION ALL SELECT {address}",
                   f"SELECT CASE WHEN id = 0 THEN {part} ELSE {address} END AS f {rows}",
                   f"SELECT coalesce(nullif({part}, {part}), {address}) AS f {rows}",
                   f"SELECT lag({part}, 1, {address}) OVER () AS f {rows}",
                   f"SELECT lead({part}, 1, {address}) OVER (ORDER BY id) AS f {rows}",
                   f"SELECT nvl(nullif({part}, {part}), {address}) AS f {rows}",
                   f"SELECT greatest({part}, {address}) AS f, least({part}, {address}) AS g {rows}",
                   f"SELECT array_append([{part}], {address}) AS f {rows}",
                   f"SELECT [{part}, {address}] AS f {rows}",
                   f"SELECT named_struct('inline', NULL, 'descriptor', {address}) AS f {rows}",
                   f"SELECT f FROM (VALUES ({address})) AS v(f) UNION ALL SELECT {part} {rows}"):
        try:
            studio.sql(forged).all()
        except sdk.TensorlaneError:
            pass
        fails(lambda: studio.files.read(absent), sdk.PermissionDenied, forged)
class Waiting:
    """The asyncio client as the cases use it: each await is waited for."""

    def __init__(self, inner, loop):
        self.__dict__.update(inner=inner, loop=loop)

    def of(self, value):
        if inspect.iscoroutine(value):
            return self.of(self.loop.run_until_complete(value))
        if isinstance(value, AsyncIterator):
            return self.each(value)
        return Waiting(value, self.loop) if type(value).__name__ == "Async" else value

    def each(self, values):
        end = object()
        try:
            while (value := self.loop.run_until_complete(anext(values, end))) is not end:
                yield value
        finally:
            self.loop.run_until_complete(values.aclose())

    def __iter__(self):
        return self.each(aiter(self.inner))

    def __getattr__(self, name):
        value = getattr(self.inner, name)
        if not callable(value) or type(value).__name__ == "Async":
            return self.of(value)

        async def values(given):
            for value in given:
                yield value

        def call(*given, **options):
            given = [getattr(one, "inner", values(one) if isinstance(one, Iterator) and name == "stream" else one) for one in given]
            return self.of(value(*given, **options))
        return call


async def concurrent(db):
    """What only asyncio can do: many calls at once, and stopping one."""
    echo = db.actor("sdk.tlane:echo")
    same(await asyncio.gather(*(echo.call("add", 1) for _ in range(5))), [1, 2, 3, 4, 5], "calls made together keep their order")
    await echo.close()
    many = await asyncio.gather(*(db.permissions() for _ in range(20)))
    same(["read" in allowed for allowed in many], [True] * 20, "requests at once")
    before = threading.active_count()
    waiting = [asyncio.ensure_future(anext(db.table(CLIPS).watch((await db.log(limit=1))[0]["commit"]))) for _ in range(8)]
    await asyncio.sleep(0.3)
    for one in waiting:
        one.cancel()
    same({type(one) for one in await asyncio.gather(*waiting, return_exceptions=True)}, {asyncio.CancelledError}, "stopped watchers")
    for _ in range(50):
        if threading.active_count() <= before:
            break
        await asyncio.sleep(0.05)
    same(threading.active_count() <= before, True, "a stopped watcher leaves no thread")


def exercise(kind, address, window=None, **options):
    failed, loop = 0, asyncio.new_event_loop()
    local, parts = address.startswith("unix:"), urlsplit(address)
    there = {key: value for key, value in options.items() if key in ("token", "ca")}
    blocking = kind == "blocking"
    connect, server = (sdk.connect, sdk.server) if blocking else (sdk.connect_async, sdk.server_async)

    def use(value):
        return value if blocking else Waiting(value, loop)

    def opened(token=options.get("token")):
        return use(connect(address, **options | {"token": token}))

    context = {"db": opened(), "connect": opened, "local": local,
               "server": None if local else use(server(f"{parts.scheme}://{parts.netloc}", **there)),
               "window": window and use(server(window)), "several": lambda given: use(server(window, tokens=given))}
    for case in (rows, runs, edits, files, watching, actors, versions, code, project, tokens, limited_files, hard_pages, refusals, followed_edits, revoked_runs, spanning):
        try:
            case(**context)
            print(f"ok {case.__name__}")
        except Exception:
            failed += 1
            print(f"FAILED {case.__name__}\n{traceback.format_exc()}")
    if not blocking:
        loop.run_until_complete(asyncio.wait_for(concurrent(connect(address, **options)), 60))
        print("ok concurrent")
    return failed


if __name__ == "__main__":
    started = time.monotonic()
    failed = exercise(sys.argv[1], **json.loads(sys.argv[2]))
    print(f"{failed} failed in {time.monotonic() - started:.1f} s")
    sys.exit(bool(failed))
