"""What ends an asyncio call or stream, against a server that holds its answers open."""

import asyncio
import concurrent.futures
import fcntl
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import resource
import socket
import sys
import threading

import pytest
import tensorlane as tl
from tensorlane.sdk.aio import Input
from tensorlane.sdk.wire import Abort, Place, readable

ACTOR = [{"Actor": {"methods": {"add": {"params": [["n", 0, 0], ["by", 0, 0]]}, "count": {"params": [["n", 0, 0]]}}}}, {"Continue": "c1"}]
TIMEOUT_S = 10


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        lines = self.rfile.read(int(self.headers["Content-Length"])).splitlines()
        operation = self.path.rpartition("/")[2]
        call = json.loads(lines[1])["Call"] if operation == "Continue" else {}
        self.server.seen.append((operation, call))
        if operation == "OpenActor":
            return self.reply(ACTOR)
        if operation == "Continue" and call["method"] != "count":
            first = [{"Feed": "f"}] if "input" in call else []
            return self.reply([*first, {"Returned": call["kwargs"]}, {"Continue": "c2"}])
        if operation == "Feed":
            return self.reply([{"Fed": False}, "Done"])
        # One record, and then nothing until the client hangs up.
        record = {"Sql": {"Rows": [{"n": 1}]}, "Continue": {"Feed": "f"} if "input" in call else {"Yield": 1}}.get(
            operation, {"Event": {"position": "c", "reply": {"Delta": {}}}})
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"".join(json.dumps(line).encode() + b"\n" for line in ({"Columns": []}, record) if operation == "Sql" or line is record))
        self.close_connection = True
        self.rfile.read(1)
        self.server.left.release()

    def reply(self, lines):
        body = "".join(json.dumps(line) + "\n" for line in lines).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass


@pytest.fixture
def host():
    made = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    made.daemon_threads = True
    made.seen, made.left = [], threading.Semaphore(0)
    made.url = f"http://127.0.0.1:{made.server_address[1]}/demo"
    threading.Thread(target=made.serve_forever, daemon=True).start()
    yield made
    made.shutdown()
    made.server_close()


def run(scenario):
    async def bounded():
        async with asyncio.timeout(TIMEOUT_S):
            await scenario()
    asyncio.run(bounded())


def test_arguments_may_have_the_names_that_the_client_uses(host):
    async def scenario():
        actor = tl.connect_async(host.url, branch="dev").actor("a.tlane:echo")
        named = {"call": 2, "abort": 3, "method": 4, "loop": 5, "_turn": 6, "turn": 7, "streams": 8, "self": 9}
        assert await actor.call("add", 1, **named) == named
        assert await asyncio.to_thread(actor._inner.call, "add", 1, **named) == named
        assert [value async for value in actor.stream("add", 1, **named)] == []
        assert host.seen[-1][1]["kwargs"] == named
        with pytest.raises(TypeError):
            await actor.call()
        with pytest.raises(TypeError):
            await anext(actor.stream())
        assert await actor.call("add", 1) == {}
    run(scenario)


def test_a_call_without_a_thread_gives_back_its_turn(host, monkeypatch):
    def refuse(_):
        raise RuntimeError("can't start new thread")

    async def scenario():
        actor = tl.connect_async(host.url, branch="dev").actor("a.tlane:echo")
        for begin in (lambda: actor.call("add", 1), lambda: anext(actor.stream("add", 1))):
            with monkeypatch.context() as patch, pytest.raises(RuntimeError):
                patch.setattr(threading.Thread, "start", refuse)
                await begin()
        assert await actor.call("add", 1) == {}
    run(scenario)


def test_leaving_a_stream_early_lets_the_next_call_go_on(host):
    async def scenario():
        actor = tl.connect_async(host.url, branch="dev").actor("a.tlane:echo")
        async for value in actor.stream("count", 3):
            assert value == 1
            break
        assert await actor.call("add", 1, by=2) == {"by": 2}
        assert await asyncio.to_thread(host.left.acquire, timeout=TIMEOUT_S)
    run(scenario)


def test_a_cancelled_stream_lets_the_next_call_go_on(host):
    async def scenario():
        actor = tl.connect_async(host.url, branch="dev").actor("a.tlane:echo")
        values = actor.stream("count", 3)
        assert await anext(values) == 1
        waiting = asyncio.ensure_future(anext(values))
        await asyncio.sleep(0.05)
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert await actor.call("add", 1) == {}
    run(scenario)


@pytest.mark.parametrize("read", [lambda db: db.sql("SELECT 1"), lambda db: db.table("a.tlane:x").watch()])
def test_leaving_rows_or_changes_early_hangs_up(host, read):
    async def scenario():
        async for _ in read(tl.connect_async(host.url, branch="dev")):
            break
        assert await asyncio.to_thread(host.left.acquire, timeout=TIMEOUT_S)
    run(scenario)


def test_an_input_that_is_no_longer_wanted_ends_with_its_threads(host):
    class Numbers:  # iterable, but no iterator
        async def __aiter__(self):
            for value in range(10_000):
                yield value

    async def scenario():
        actor = tl.connect_async(host.url, branch="dev").actor("a.tlane:echo")
        before = threading.active_count()
        assert await actor.call("add", Numbers(), 1) == {"by": 1}
        assert host.seen[1][1]["input"] == "n"
        while threading.active_count() > before + 1:  # the connections of the server
            await asyncio.sleep(0.05)
    run(scenario)


class Silent:
    """Input whose next value never comes."""

    def __init__(self):
        self.asked, self.ended = asyncio.Event(), False

    async def values(self):
        try:
            self.asked.set()
            await asyncio.Event().wait()
            yield 1
        finally:
            await asyncio.sleep(0)
            self.ended = True


@pytest.mark.parametrize("begin", [
    lambda db, input: db.actor("a.tlane:echo").call("count", input),
    lambda db, input: anext(db.actor("a.tlane:echo").stream("count", input)),
    lambda db, input: db.files.put(data=input),
])
def test_cancelling_ends_an_input_that_waits_and_its_threads(host, begin):
    def working():
        return [thread for thread in threading.enumerate() if any(name in thread.name for name in ("(read)", "(_feed)", "(work)"))]

    async def scenario():
        silent = Silent()
        waiting = asyncio.ensure_future(begin(tl.connect_async(host.url, branch="dev"), silent.values()))
        await silent.asked.wait()
        assert working()
        waiting.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiting
        assert silent.ended
        while working():
            await asyncio.sleep(0.05)
        # Input that was cut off is not sent as if it were complete.
        assert not [operation for operation, _ in host.seen if operation in ("Feed", "BlobPut")]
    run(scenario)


@pytest.mark.parametrize("last", [[], [2]])
def test_an_input_that_swallows_its_cancellation_is_not_complete(last):
    asked = asyncio.Event()

    async def values():
        try:
            asked.set()
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            for value in last:
                yield value

    async def scenario():
        input = Input(values(), asyncio.get_running_loop())
        reading = asyncio.ensure_future(asyncio.to_thread(list, input))
        await asked.wait()
        await input.close()
        with pytest.raises((asyncio.CancelledError, concurrent.futures.CancelledError)):
            await reading
    run(scenario)


def test_threads_never_share_a_turn(host):
    actor = tl.connect(host.url, branch="dev").actor("a.tlane:echo")
    first, turns, start = actor._last, [], threading.Barrier(8)

    def take():
        start.wait()
        turns.extend([actor._turn() for _ in range(2000)])

    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    try:
        threads = [threading.Thread(target=take) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    finally:
        sys.setswitchinterval(interval)
    assert len({before for before, _ in turns}) == len(turns) == 16_000
    assert {before for before, _ in turns} == {first, *(done for _, done in turns)} - {actor._last}


def test_an_argument_is_given_once(host):
    actor = tl.connect(host.url, branch="dev").actor("a.tlane:echo")
    with pytest.raises(TypeError, match="two values for 'by'"):
        actor.call("add", iter([1]), 2, by=3)
    assert actor.call("add", 1) == {}


def test_an_ended_request_leaves_its_connection_to_the_next(host):
    db = tl.connect(host.url, branch="dev")
    abort = Abort()
    db.wire.all("OpenActor", b"{}", abort=abort)
    abort.stop()
    place = db.wire.where()
    (kept,) = place.idle
    assert place.connection() is kept


def test_a_request_is_stopped_before_its_connection_is_free(monkeypatch):
    here, there = socket.socketpair()
    entered, go, left = threading.Event(), threading.Event(), []
    shutdown = socket.socket.shutdown

    def slow(sock, how):
        entered.set()
        assert go.wait(TIMEOUT_S)
        shutdown(sock, how)

    monkeypatch.setattr(socket.socket, "shutdown", slow)
    abort = Abort()
    abort.watch(here)
    stopping = threading.Thread(target=abort.stop)
    leaving = threading.Thread(target=lambda: left.append(abort.leave()))
    stopping.start()
    assert entered.wait(TIMEOUT_S)
    leaving.start()
    leaving.join(0.1)
    assert leaving.is_alive() and not left  # a stop that began holds the connection
    go.set()
    stopping.join()
    leaving.join()
    assert left == [False]  # so it does not go back
    here.close()
    there.close()


def test_stopping_a_request_as_it_ends_never_breaks_the_next(host):
    db = tl.connect(host.url, branch="dev")
    for _ in range(200):
        abort = Abort()
        stopping = threading.Thread(target=abort.stop)
        stopping.start()
        try:
            db.wire.all("OpenActor", b"{}", abort=abort)
        except tl.ConnectionLost:
            pass
        db.wire.all("OpenActor", b"{}")  # is not sent again, so it needs a whole connection
        stopping.join()


def test_a_connection_beyond_1024_files_is_reused():
    here, there = socket.socketpair()
    if resource.getrlimit(resource.RLIMIT_NOFILE)[0] <= 1100:
        pytest.skip("this process may not open so many files")
    with here, there, socket.socket(fileno=fcntl.fcntl(here, fcntl.F_DUPFD_CLOEXEC, 1100)) as high:
        assert high.fileno() >= 1100 and not readable(high)
        there.sendall(b"x")
        assert readable(high)


def test_threads_may_race_for_an_idle_connection(host):
    class Racing(list):
        def __bool__(self):
            return True  # another thread takes the last one after this look

    place = Place(host.url.removesuffix("/demo"), "demo")
    place.idle = Racing()
    place.connection().close()


def test_an_empty_option_is_not_the_environment(host, monkeypatch):
    monkeypatch.setenv("TL_TOKEN", "secret")
    monkeypatch.setenv("TL_BRANCH", "other")
    db = tl.connect(host.url, token="", branch="")
    assert (db.wire.where().token, db.at) == ("", "main")
    assert tl.server(host.url, token="")._tokens == [""]


def test_a_failed_run_without_a_reason_is_an_execution_error(host, monkeypatch):
    db = tl.connect(host.url, branch="dev")
    failed = {"branch": "dev", "progress": {"run": "r1", "state": "Failed"}}
    monkeypatch.setattr(db, "one", lambda *_, **__: failed)
    with pytest.raises(tl.ExecutionError, match="run r1 failed"):
        db.runs.of(failed).wait()
