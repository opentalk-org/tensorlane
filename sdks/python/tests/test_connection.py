"""How the client uses its connection, against a server that only records what it is asked."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import socketserver
import threading

import pytest
import tensorlane as tl
from tensorlane.sdk.data import put
from tensorlane.sdk.wire import Place

SCHEMA = {"Schema": {"branch": "main", "commit": "c1", "tables": []}}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"]))
        operation, token = self.path.rpartition("/")[2], self.headers["Authorization"]
        self.server.seen.append((self.connection.fileno(), operation, token, body))
        if token != "Bearer right":
            return self.reply(403, [{"Failed": {"code": "PermissionDenied", "message": "unknown token"}}])
        if operation == "BlobPut":
            return self.reply(200, [{"Blob": {"descriptor": [0] * 52, "hash": "h"}}, "Done"])
        if operation == "Edit":
            return self.reply(200, [{"Edited": {"commit_id": "c2", "rows": 1}}, "Done"])
        if operation == "Remove" or operation == "Secrets" and len(self.server.seen) == 1:  # hangs up
            self.close_connection = True
            return
        if operation in ("search", "impact"):  # refused under way, and cut short
            return self.reply(200, [{"Failed": {"code": "NotFound", "message": "no index"}}] if operation == "search" else [{"projects": []}])
        if operation == "dependencies":
            return self.reply(200, [{"projects": [], "edges": []}, "Done"])
        if operation == "Telemetry":  # ends without its final record
            return self.reply(200, [{"Telemetry": {}}])
        self.reply(200, [SCHEMA, "Done"])

    def reply(self, status, lines):
        body = "".join(json.dumps(line) + "\n" for line in lines).encode()
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("tl-upload", "inline")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *_):
        pass

    def address_string(self):
        return "client"


class UnixServer(socketserver.ThreadingMixIn, socketserver.UnixStreamServer):
    daemon_threads = True


@pytest.fixture(params=["tcp", "unix"])
def server(request, tmp_path, monkeypatch):
    for name in ("TL_URL", "TL_TOKEN", "TL_PROJECT", "TL_BRANCH"):
        monkeypatch.delenv(name, raising=False)
    made = (ThreadingHTTPServer(("127.0.0.1", 0), Handler) if request.param == "tcp"
            else UnixServer(str(tmp_path / "api.sock"), Handler))
    made.seen = []
    made.url = f"http://127.0.0.1:{made.server_address[1]}" if request.param == "tcp" else f"unix:{tmp_path}/api.sock"
    threading.Thread(target=made.serve_forever, daemon=True).start()
    yield made
    made.shutdown()
    made.server_close()


def test_calls_share_one_connection_and_send_the_token(server):
    db = tl.connect(server.url, project="demo", token="right", branch="dev")
    for _ in range(5):
        assert db.schema() == SCHEMA["Schema"]
    connections, operations, tokens, bodies = zip(*server.seen)
    assert len(set(connections)) == 1 and set(tokens) == {"Bearer right"}
    assert set(operations) == {"Schema"} and all(json.loads(body)["branch"] == "dev" for body in bodies)


def test_a_refused_token_is_a_permission_error(server):
    with pytest.raises(tl.PermissionDenied) as refused:
        tl.connect(server.url, project="demo", token="wrong").schema()
    assert isinstance(refused.value, PermissionError) and isinstance(refused.value, tl.TensorlaneError)


def test_the_environment_of_an_app_is_enough(server, monkeypatch):
    for name, value in {"URL": server.url, "TOKEN": "right", "PROJECT": "demo", "BRANCH": "exp/x"}.items():
        monkeypatch.setenv(f"TL_{name}", value)
    tl.connect().schema()
    assert json.loads(server.seen[0][3])["branch"] == "exp/x"


def test_an_answer_without_its_end_is_an_error(server):
    with pytest.raises(tl.ConnectionLost, match="cut short") as cut:
        tl.connect(server.url, project="demo", token="right").telemetry()
    assert not cut.value.may_have_happened


def test_uploads_take_every_kind_of_source(server, tmp_path):
    (tmp_path / "sample").write_bytes(b"chunk-a-chunk-b")
    db = tl.connect(server.url, project="demo", token="right")
    with open(tmp_path / "sample", "rb") as stream:
        for source in (b"chunk-a-chunk-b", tmp_path / "sample", stream, iter([b"chunk-a-", b"chunk-b"])):
            db.files.put(source)
    assert [body.partition(b"\n")[2] for _, _, _, body in server.seen] == [b"chunk-a-chunk-b"] * 4


def test_an_edit_carries_its_action_delay_and_files(server):
    db = tl.connect(server.url, project="demo", token="right", branch="main")
    takes, file = db.table("demo.tlane:takes"), db.files.put(b"sound")
    assert takes.append({"id": "t1", "audio": file}, coalesce_ms=250) == {"commit": "c2", "rows": 1}
    takes.upsert([{"id": "t1", "score": 5}])
    takes.delete({"id": "t1"})
    edits = [body.split(b"\n") for _, operation, _, body in server.seen if operation == "Edit"]
    assert [json.loads(request)["action"] for request, *_ in edits] == ["Append", "Upsert", "Delete"]
    assert json.loads(edits[0][0])["coalesce_ms"] == 250
    assert json.loads(edits[0][1])["audio"] == {"file": str(file)}


def test_a_change_is_sent_again_only_where_it_happens_once(server):
    db = tl.connect(server.url, project="demo", token="right")
    db.secrets.set("WORD", "hidden")
    assert [operation for _, operation, *_ in server.seen] == ["Secrets", "Secrets"]
    with pytest.raises(tl.ConnectionLost) as lost:
        db.delete(confirm="demo", preview="seen")
    assert lost.value.may_have_happened and [operation for _, operation, *_ in server.seen][2:] == ["Remove"]


def test_a_server_is_read_to_the_end_of_its_answer(server):
    if server.url.startswith("unix:"):
        pytest.skip("a window has a web address")
    window = tl.server(server.url, token="right")
    for _ in range(2):
        assert window.dependencies() == {"projects": [], "edges": []}
    assert len({connection for connection, *_ in server.seen}) == 1
    with pytest.raises(tl.NotFound, match="no index"):
        window.search("x")
    with pytest.raises(tl.ConnectionLost, match="cut short"):
        window.impact("demo")


@pytest.mark.parametrize("host", ["example.com", "localhost.example.com", "localhost@example.com", "127.0.0.1.example.com:80"])
def test_a_token_never_crosses_a_network_in_plain_text(host, monkeypatch):
    def refuse(*_, **__):
        raise AssertionError("nothing may be sent")

    monkeypatch.setattr("tensorlane.sdk.wire.Place.connection", refuse)
    window = tl.server(f"http://{host}", token="t")
    asks = [tl.connect(f"http://{host}/demo", token="t").schema, window.projects, window.project("demo").schema, window.screen.tabs]
    monkeypatch.setenv("TL_TOKEN", "secret")
    asks.append(tl.connect(f"http://{host}/demo").schema)
    for ask in asks:
        with pytest.raises(tl.DefinitionError, match="plain http"):
            ask()


def test_a_token_may_go_over_tls_and_to_this_computer():
    for address in ("https://example.com", "http://localhost:1", "http://127.0.0.1:1", "http://[::1]:1", "unix:/absent.sock"):
        assert Place(address, "demo", "t").token == "t"
    for token in (None, ""):
        assert Place("http://example.com", "demo", token).url == "http://example.com"


def test_an_upload_to_storage_does_not_wait_for_ever(monkeypatch):
    waits = []

    def opened(_, timeout=None):
        waits.append(timeout)
        raise TimeoutError

    monkeypatch.setattr("urllib.request.urlopen", opened)
    with pytest.raises(tl.ConnectionLost):
        put(({"url": "https://storage.test/x", "headers": {}}, b"rows"))
    assert waits[0] > 0


@pytest.mark.parametrize("lengths", [[10], [3, 7], [-1, 10], [True, 8], [9.0], ["9"], [None], [3, 5], []])
def test_grants_that_do_not_fit_the_rows_are_an_error(monkeypatch, lengths):
    db, asked = tl.connect("http://127.0.0.1:1/demo", token="t", branch="dev"), []

    def answer(operation, *_, **__):
        asked.append(operation)
        return [{"Grants": [{"len": length, "url": "https://storage.test/x", "headers": {}} for length in lengths]}, {"Continue": "s"}]

    db.wire.direct = True
    monkeypatch.setattr(db.wire, "all", answer)
    monkeypatch.setattr("tensorlane.sdk.data.put", lambda _: pytest.fail("nothing may be uploaded"))
    with pytest.raises(tl.ExecutionError, match="the rows"):
        db.table("a.tlane:x").append({"a": 1})  # 9 bytes with its line end
    assert asked == ["Edit"]


@pytest.mark.parametrize("bad", ["", 0, False, "0s", "-1d", "1.5d", "30x"])
def test_tokens_create_rejects_falsy_or_non_positive_expires(bad):
    db = tl.connect("http://127.0.0.1:1/demo", token="t", branch="dev")
    with pytest.raises(ValueError):
        db.tokens.create("x", expires=bad)
