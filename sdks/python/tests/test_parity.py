"""What the client sends and how it reads the answer, as sdks/js/tests/parity.js checks it, against a server
that only records requests."""

import asyncio
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading

import pytest
import tensorlane as tl

COMMIT, ORIGIN = "a" * 64, 17293822569102704641
RUN = {"branch": "dev", "progress": {"run": "r1", "state": {"Succeeded": COMMIT}}}
TRANSFERRED = [{"Transferred": {"origin": ORIGIN, "commit": COMMIT, "git": "", "objects_copied": 2}}]


def tags(body):
    after = body["after"]
    entries = [] if after and after[1] == "z" else [{"name": "z" if after else "a", "commit": COMMIT}]
    return [{"Tags": {"version": "v1", "entries": entries}}]


def collection(body):
    candidates = [] if body["Gc"]["brief"] else [{"Change": {"Candidate": {"port": "x"}}}]
    return [{"Change": {"Collection": {"stamp": 5}}}, *candidates]


ANSWERS = {
    "Maintenance": collection,
    # As the server sends it: without what is empty.
    "share": [{"Share": {"share_id": "s1", "source_commit": COMMIT, "target": {"path": "a.tlane", "name": "x"}, "share_commit": COMMIT, "created_ms": 1}}], "revoke_share": [{"Revoked": False}],
    "fetch": TRANSFERRED, "pull": TRANSFERRED, "push": TRANSFERRED,
    "migrate_refs": [{"Migrated": {"from": "object", "to": "postgres", "refs_copied": 1, "commits_mirrored": 0}}],
    "Observe": [{"Run": RUN}], "Run": [{"Run": RUN}], "Retry": [{"Run": RUN}], "CancelRun": [{"Cancelled": True}],
    "Plan": [{"Plan": {"plan_hash": "h"}}], "Tags": tags, "ChangeTag": [], "Program": [{"Program": {"port": None}}],
    "SnapshotTables": [{"SnapshotTables": {"run_id": "r1", "names": ["a.tlane:x"], "next": None}}],
    "BlobSign": [{"SignedMedia": {"ticket": "t", "length": 4}}],
    "OpenActor": [{"Actor": {"methods": {"add": {"params": [["n", 0, 0], ["by", 0, 0]]}}}}, {"Continue": "c1"}],
    "Continue": [{"Returned": 3}, {"Continue": "c2"}],
}


PROJECT = {"Bearer a": "one", "Bearer b": "two"}


def spanning(operation, body, token):
    """What two tokens of a hosted server see: each its own project, and both the one they share."""
    names = [{"name": "shared"}, {"name": PROJECT[token]}]
    if operation == "projects":
        return [{"projects": names}]
    if operation == "search":
        return [{"results": names, "failed": [], "matches": 2, "projects": 2, "pending": 0}]
    if operation == "dependencies":
        return [{"projects": names, "edges": [{"from": "shared", "alias": "up", "to": "two" if token == "Bearer b" else None}]}]
    if body["project"] == "shared":
        known = {"error": "may not see its code"} if token == "Bearer b" else {"plans": []}
        return [{"upstream": "shared", "projects": [{"project": "down", **known}]}]
    if body["project"] != PROJECT[token]:
        return [{"Failed": {"code": "NotFound", "message": "no such project"}}]
    return [{"upstream": body["project"], "projects": [{"project": "shared", "plans": []}]}]


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        data = self.rfile.read(int(self.headers["Content-Length"]))
        if self.path.startswith("/screen/"):
            self.server.seen.append((self.path, self.headers["Content-Type"], data, self.headers["Authorization"]))
            return self.reply(*self.server.window)
        operation, first = self.path.rpartition("/")[2], data.partition(b"\n")[0]
        body = json.loads(first) if first else None
        self.server.seen.append((operation, body, self.headers["Idempotency-Key"]))
        if operation in ("projects", "search", "dependencies", "impact"):
            answer = spanning(operation, body, self.headers["Authorization"])
        elif operation == "Editor":
            answer = [{"Editor": [
                {"result": self.server.pipelines if one["method"] == "tensorlane/files"
                 else {"items": [{"message": "wrong"}] if one["path"] == "p600.tlane" else []}}
                for one in body["requests"][:self.server.answered]]}]
        else:
            answer = ANSWERS[operation]
        lines = answer(body) if callable(answer) else answer
        lines = lines if lines and "Continue" in lines[-1] else [*lines, "Done"]
        self.reply(200, "".join(json.dumps(line) + "\n" for line in lines))

    def do_GET(self):  # a file that ends too early
        self.reply(206, "")

    def reply(self, status, text, headers=()):
        self.send_response(status)
        for name, value in (("Content-Length", str(len(text))), ("tl-upload", "inline"), *headers):
            self.send_header(name, value)
        self.end_headers()
        self.wfile.write(text.encode())

    def log_message(self, *_):
        pass


@pytest.fixture
def host(monkeypatch):
    for name in ("TL_URL", "TL_TOKEN", "TL_PROJECT", "TL_BRANCH"):
        monkeypatch.delenv(name, raising=False)
    made = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    made.daemon_threads = True
    made.seen, made.url = [], f"http://127.0.0.1:{made.server_address[1]}"
    threading.Thread(target=made.serve_forever, daemon=True).start()
    yield made
    made.shutdown()
    made.server_close()


def sent(host):
    return [(operation, body) for operation, body, _ in host.seen]


def test_a_check_asks_for_at_most_512_files_at_once_and_never_leaves_one_out(host):
    db = tl.connect(f"{host.url}/demo", branch="dev")
    host.pipelines, host.answered = [f"p{i}.tlane" for i in range(700)], None
    assert db.code.check() == [{"path": "p600.tlane", "diagnostics": [{"message": "wrong"}]}]
    assert [len(body["requests"]) for _, body in sent(host)] == [1, 512, 188]
    host.answered = 187
    with pytest.raises(tl.SchemaError, match="answered 187 of 512"):
        db.code.check()


def test_the_checkout_is_no_branch_also_as_the_source_of_a_plan(host):
    db = tl.connect(f"{host.url}/demo", branch="dev")
    host.pipelines, host.answered = [], None
    for at in ("Checkout", {"checkout": True}, "exp/x", COMMIT):
        db.code.files(at=at)
    assert [(body["branch"], body["at"]) for _, body in sent(host)] == [
        ("dev", "Checkout"), ("dev", "Checkout"), ("exp/x", "Head"), ("dev", {"Commit": COMMIT})]


def test_what_spans_projects_asks_every_token(host):
    both = tl.server(host.url, tokens=["a", "b"])
    found = both.search("x")
    assert ([one["name"] for one in found["results"]], found["matches"], found["projects"]) == (["shared", "one", "two"], 3, 3)
    known = both.dependencies()
    assert [one["name"] for one in known["projects"]] == ["shared", "one", "two"]
    assert known["edges"] == [{"from": "shared", "alias": "up", "to": "two"}]
    assert both.impact("two") == {"upstream": "two", "projects": [{"project": "shared", "plans": []}]}
    with pytest.raises(tl.NotFound):
        both.impact("absent")


def test_what_several_tokens_see_is_counted_once(host):
    twice = tl.server(host.url, tokens=["a", "a"]).search("x")
    assert (twice["matches"], twice["projects"]) == (2, 2)


@pytest.mark.parametrize("tokens", [["a", "b"], ["b", "a"]])
def test_a_token_that_fails_on_a_project_never_hides_the_answer_of_another(host, tokens):
    assert tl.server(host.url, tokens=tokens).impact("shared")["projects"] == [{"project": "down", "plans": []}]


def test_editor_requests_may_be_any_iterable(host):
    host.pipelines, host.answered = [], None
    asked = ({"path": f"p{i}.tlane", "method": "textDocument/diagnostic", "params": {}} for i in range(3))
    assert len(tl.connect(f"{host.url}/demo").code.editor(asked)) == 3


def test_a_dry_run_keeps_its_candidates_beside_what_it_found(host):
    storage = tl.connect(f"{host.url}/demo", branch="dev").storage
    assert storage.collect(dry_run=True, candidates=True) == {"stamp": 5, "candidates": [{"port": "x"}]}
    assert storage.collect(dry_run=True) == {"stamp": 5}
    assert storage.candidates() == [{"port": "x"}]
    assert [body["Gc"]["brief"] for _, body in sent(host)] == [False, True, False]


def test_shares_carry_every_field_and_a_key(host):
    db = tl.connect(f"{host.url}/demo", branch="dev")
    shared = db.share("a.tlane:x")
    assert (shared["share_id"], shared["columns"], shared["filter_sql"]) == ("s1", [], None)
    db.share("a.tlane:x", at="v1", columns=["id"], filter="id > 1")
    assert db.revoke_share("s1") is False
    assert sent(host) == [
        ("share", {"at": "dev", "table": "a.tlane:x", "columns": [], "filter": None}),
        ("share", {"at": "v1", "table": "a.tlane:x", "columns": ["id"], "filter": "id > 1"}),
        ("revoke_share", {"share_id": "s1"}),
    ]
    assert all(len(key) == 32 for *_, key in host.seen)


def test_transfers_and_the_move_of_refs(host):
    db = tl.connect(f"{host.url}/demo")
    for call in (db.fetch, db.pull, db.push):
        assert call("team", "r2://b/p", "main", slice="SELECT 1")["origin"] == ORIGIN
    db.pull("team", "r2://b/p", "main")
    assert db.migrate_refs("postgres")["refs_copied"] == 1
    body = {"remote": "team", "url": "r2://b/p", "branch": "main", "slice": "SELECT 1"}
    assert sent(host) == [("fetch", body), ("pull", body), ("push", body), ("pull", body | {"slice": None}), ("migrate_refs", {"to": "postgres"})]
    assert all(key for *_, key in host.seen)


def test_asyncio_has_the_same_calls(host):
    async def calls():
        db = tl.connect_async(f"{host.url}/demo").on("exp/x")
        assert (await db.share("a.tlane:x"))["share_id"] == "s1"
        assert await db.revoke_share("s1") is False
        for call in (db.fetch, db.pull, db.push):
            assert (await call("team", "r2://b/p", "main"))["origin"] == ORIGIN
        assert (await db.migrate_refs("object"))["from"] == "object"
        assert (await db.runs.of(RUN).status())["state"] == "succeeded"
        assert await (await db.runs.wait()).cancel() is True
        assert await db.actor("a.tlane:echo").call("add", 1, by=2) == 3

    asyncio.run(calls())
    assert host.seen[0][1]["at"] == "exp/x"
    assert [operation for operation, _ in sent(host)][:6] == ["share", "revoke_share", "fetch", "pull", "push", "migrate_refs"]


def test_runs_are_waited_for_cancelled_and_retried_by_id(host):
    db = tl.connect(f"{host.url}/demo", branch="dev")
    assert db.runs.wait(timeout=0.005).info["state"] == "succeeded"
    assert db.runs.cancel("r1") is True
    assert db.runs.retry().id == "r1"
    db.runs.of(RUN | {"branch": "other"}).retry(only_errors=True, workers=2)
    assert sent(host) == [
        ("Observe", {"branch": "dev", "run": None, "mode": {"Wait": {"timeout_ms": 5}}}),
        ("CancelRun", "r1"),
        ("Retry", {"branch": "dev", "run": None, "workers": None, "only_errors": False, "filter": None}),
        ("Retry", {"branch": "other", "run": "r1", "workers": 2, "only_errors": True, "filter": None}),
    ]


def test_the_server_chooses_the_branch_of_a_preset_that_nobody_named(host):
    target = {"File": {"path": "odd:name.tlane", "names": ["x"]}}
    db = tl.connect(f"{host.url}/demo")
    db.plan("nightly")
    db.on("exp/x").run(target, commit=COMMIT)
    plan, run = host.seen[0][1], host.seen[1][1]["plan"]
    assert (plan["branch"], run["branch"]) == (None, "exp/x")
    assert (run["selection"]["target"], run["source"]) == (target, {"Recorded": COMMIT})


def test_tags_are_found_on_later_pages_and_versions_list_their_tables(host):
    db = tl.connect(f"{host.url}/demo", branch="dev")
    db.untag("z")
    assert host.seen[1][1] == {"after": ["v1", "a"]}
    assert host.seen[-1][1] == {"name": "z", "commit": COMMIT, "change": {"Remove": {"version": "v1"}}}
    with pytest.raises(tl.NotFound):
        db.untag("absent")
    with pytest.raises(tl.DefinitionError):
        db.tag("t", db.runs.of({"branch": "dev", "progress": {"run": "r1", "state": "Running"}}))
    assert db.snapshot_tables(COMMIT, after="a")["names"] == ["a.tlane:x"]
    assert host.seen[-1][1] == {"branch": "dev", "commit": COMMIT, "after": "a"}


def test_actors_take_named_arguments_and_the_version_of_the_client(host):
    echo = tl.connect(f"{host.url}/demo", commit=COMMIT).actor("a.tlane:echo")
    assert echo.call("add", 1, by=2) == 3
    assert host.seen[0][1]["source"] == {"Recorded": COMMIT}
    with pytest.raises(tl.DefinitionError):
        echo.call("add", 1, 2, iter([3]))
    assert echo.call("add", 1) == 3


def test_an_app_without_a_page_and_a_short_file_are_errors(host):
    db = tl.connect(f"{host.url}/demo")
    with pytest.raises(tl.ExecutionError, match="the app has no page"):
        db.apps.start("a")
    with pytest.raises(tl.ConnectionLost, match="cut short"):
        db.files.read(tl.FileRef(bytes(52)))


def test_a_window_is_asked_without_a_token_and_says_why_it_refused(host, monkeypatch):
    monkeypatch.setenv("TL_TOKEN", "secret")
    screen = tl.anonymous(host.url).screen
    host.window = 200, '{"ok": true}'
    assert screen.window("page", "<p>") == {"ok": True}
    assert host.seen == [("/screen/page", "text/html; charset=utf-8", b"<p>", None)]
    host.window = 429, '{"error": "slow down"}', [("Retry-After", "2")]
    with pytest.raises(tl.RateLimited, match="slow down") as limited:
        screen.tabs()
    assert limited.value.retry_after_ms == 2000
    host.window = 404, ""
    with pytest.raises(tl.NotFound, match="only `tl ui` has open tabs"):
        screen.tabs()
    with pytest.raises(tl.ConnectionLost) as lost:
        tl.anonymous("http://127.0.0.1:1").screen.tabs()
    assert not lost.value.may_have_happened


def test_a_folder_opens_with_the_token_that_tl_says(host, tmp_path, monkeypatch):
    said = json.dumps({"url": "unix:/absent.sock", "project": "demo", "token": "saved", "branch": "main"})
    program = tmp_path / "tl"
    program.write_text(f"#!/bin/sh\necho '{said}'\n")
    program.chmod(0o755)
    monkeypatch.setenv("TL_BIN", str(program))
    db = tl.connect(tmp_path)
    assert db.wire.where().token == "saved"
    assert tl.connect(tmp_path, token="mine").wire.where().token == "mine"
    with pytest.raises(tl.DefinitionError, match="no links"):
        db.files.url(tl.FileRef(bytes(52)))
