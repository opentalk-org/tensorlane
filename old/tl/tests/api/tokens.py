"""What a token allows, over HTTP, the same locally and on a server."""
import http.client
import json
import threading
import time

PAGE = "https://page.example"


class Client:
    def __init__(self, connect, project, token=None, origin=None):
        self.connect, self.project = connect, project
        self.headers = {"Authorization": f"Bearer {token}"} if token else {}
        if origin:
            self.headers["Origin"] = origin

    def send(self, operation, body=None, method="POST"):
        connection = self.connect()
        text = "" if body is None else json.dumps(body)
        connection.request(method, f"/v1/{self.project}/{operation}", text, self.headers)
        return connection.getresponse()

    def call(self, operation, body=None):
        answer = self.send(operation, body)
        return answer.status, [json.loads(line) for line in answer.read().splitlines()]

    def create(self, name, preset=None, **access):
        status, lines = self.call("Tokens", {"Create": {"name": name, "preset": preset, "access": access}})
        assert status == 200, lines
        assert lines[0]["Token"]["secret"] not in json.dumps(lines[0]["Token"]["token"])
        return lines[0]["Token"]["token"], lines[0]["Token"]["secret"]

    def names(self):
        return [token["name"] for token in self.call("Tokens", "List")[1][0]["Tokens"]]


def sql(statement, branch="main"):
    query = {"statement": statement, "parameters": {"positional": [], "named": {}}}
    return {"branch": branch, "query": query, "pin": None}


def limits(admin, using):
    """More requests at once than allowed are told when to come back. A
    larger answer than allowed fails and is never a short one."""
    few = using(admin.create("few", "viewer", limits={"requests_per_s": 1})[1])
    assert few.call("Branches")[0] == 200
    status, (failed,) = few.call("Branches")
    wait = failed["Failed"].get("retry_after_ms", 0)
    assert status == 429 and failed["Failed"]["code"] == "RateLimited" and 0 < wait <= 1000, failed
    time.sleep(wait / 1000)
    assert few.call("Branches")[0] == 200
    rows = "SELECT value FROM generate_series(1, {}) t(value)"
    for limit, most, more in (("rows", 100, 101), ("bytes", 100, 200)):
        small = using(admin.create(limit, "viewer", limits={limit: most if limit == "rows" else 8 * most})[1])
        for arrow in (False, True):
            if arrow:
                small.headers["Accept"] = "application/vnd.apache.arrow.stream"
            answer = small.send("Sql", sql(rows.format(most)))
            assert answer.status == 200 and answer.read(), limit
            answer = small.send("Sql", sql(rows.format(more)))
            try:
                text = answer.read()
            except http.client.IncompleteRead:
                assert arrow
                continue
            last = json.loads(text.splitlines()[-1])
            assert limit in last["Failed"]["message"], (limit, arrow, last)


def exercise(connect, project, token=None):
    admin = Client(connect, project, token)
    using = lambda secret, **options: Client(connect, project, secret, **options)

    # A token may do what it lists. Only an unlimited one manages others.
    _, secret = admin.create("viewer", "viewer")
    viewer = using(secret)
    assert viewer.call("Sql", sql("SELECT 1 AS n"))[0] == 200
    delete = {"branch": "main", "change": "Delete"}
    status, (failed,) = viewer.call("ChangeBranch", delete)
    assert status == 403 and "branches" in failed["Failed"]["message"], failed
    _, strong = admin.create("strong", "admin")
    _, brief = admin.create("brief", "admin", expires_at_s=int(time.time()) + 60)
    more = {"Create": {"name": "more", "preset": "viewer"}}
    for request in ("List", more, {"Revoke": {"token": "strong"}}):
        for limited in (secret, brief):
            assert using(limited).call("Tokens", request)[0] == 403, request
    assert using(strong).call("Tokens", more)[0] == 200
    assert set(using(strong).names()) >= {"viewer", "strong", "brief", "more"}
    assert using(strong).call("Tokens", {"Revoke": {"token": "none"}})[0] == 404

    # A token that allows nothing is no token of the account.
    _, empty = admin.create("empty")
    assert using(empty).call("Sql", sql("SELECT 1 AS n"))[0] == 403
    limits(admin, using)

    # Revoking a token ends its open stream.
    ended = []
    stream = viewer.send("Health", {"watch": True})
    assert stream.status == 200 and b"Health" in stream.readline()
    reader = threading.Thread(target=lambda: ended.extend(stream.read().splitlines()))
    reader.start()
    time.sleep(0.2)
    assert reader.is_alive()
    assert admin.call("Tokens", {"Revoke": {"token": "viewer"}})[0] == 200
    reader.join(5)
    assert not reader.is_alive() and json.loads(ended[-1])["Failed"]["code"] == "PermissionDenied", ended
    for old in (secret, "tl_unknown"):
        status, (failed,) = using(old).call("Resources")
        assert status == 403 and old not in json.dumps(failed), failed

    # A web page needs its own origin on the list, and a browser asks first.
    _, page = admin.create("page", "viewer", origins=[PAGE])
    answer = using(page, origin=PAGE).send("Resources")
    assert answer.status == 200 and answer.getheader("Access-Control-Allow-Origin") == PAGE
    assert using(page, origin=PAGE + ".evil").send("Resources").status == 403
    assert using(page).send("Resources").status == 200
    asked = using(None, origin=PAGE).send("Resources", method="OPTIONS")
    assert asked.status == 204 and "authorization" in asked.getheader("Access-Control-Allow-Headers")

    # Setting a secret, reading it and using it are three permissions.
    assert admin.call("Secrets", {"Set": {"name": "KEY", "value": "hidden-value"}}) == (200, ["Done"])
    _, keeper = admin.create("keeper", allow={"secrets": None})
    _, holder = admin.create("holder", allow={"read-secret": ["KEY"]})
    get = {"Get": {"name": "KEY"}}
    assert using(keeper).call("Secrets", "List")[1][0] == {"Secrets": ["KEY"]}
    assert using(keeper).call("Secrets", get)[0] == 403
    assert using(holder).call("Secrets", get)[1][0] == {"Secret": "hidden-value"}
    assert using(holder).call("Secrets", {"Get": {"name": "OTHER"}})[0] == 403
    assert using(holder).call("Secrets", "List")[0] == 403
    assert admin.call("Secrets", {"Remove": {"name": "KEY"}}) == (200, ["Done"])

    # Whole seconds, so the shortest life is between one and two of them.
    soon = int(time.time()) + 2
    _, short = admin.create("short", "viewer", expires_at_s=soon)
    time.sleep(max(0, soon - time.time()) + 0.1)
    assert using(short).call("Resources")[0] == 403


def tables(connect, project, branch, table, hidden, token=None):
    """A token for `table` learns nothing about `hidden`, which is in the same file."""
    admin = Client(connect, project, token)
    _, secret = admin.create("narrow", allow={"read": [table]})
    narrow = Client(connect, project, secret)
    assert narrow.call("Sql", sql(f'SELECT * FROM "{table}"', branch))[0] == 200
    for statement in (
        f'SELECT * FROM "{hidden}"',
        f'WITH a AS (SELECT * FROM "{hidden}") SELECT * FROM a',
        f'SELECT * FROM "{table}" UNION ALL SELECT * FROM "{hidden}"',
        "SELECT * FROM logs",
        f'SELECT * FROM (SELECT 1 AS x) a, "{hidden}"',
        f'SELECT * FROM "{table}" a JOIN "{table}" b ON true, "{hidden}"',
        f'SELECT * FROM ("{table}" a JOIN "{table}" b ON true), "{hidden}"',
        f'SELECT * FROM "{table}" JOIN "{hidden}" ON 1 = 1',
        f'SELECT * FROM "{table}" WHERE 1 IN (SELECT 1 FROM "{hidden}")',
        f'WITH "{hidden}" AS (SELECT * FROM "{hidden}") SELECT * FROM "{hidden}"',
        f'WITH leak AS (SELECT * FROM "{hidden}"), "{hidden}" AS (SELECT 1) SELECT * FROM leak',
        f'SELECT * FROM (WITH "{hidden}" AS (SELECT * FROM "{hidden}") SELECT * FROM "{hidden}") t',
        f"SELECT $$'$$, * FROM \"{hidden}\" -- '",
        f'SELECT * FROM generate_series(1, (SELECT count(*) FROM "{hidden}"))',
        f'SELECT * FROM "{table}" FOR VERSION AS OF \'{branch}\', "{hidden}"',
    ):
        status, lines = narrow.call("Sql", sql(statement, branch))
        assert status == 403, (statement, lines)
    # Nothing here reads a file or changes anything, whoever asks.
    for statement in (
        "SELECT * FROM read_csv('/etc/passwd')",
        f'DELETE FROM "{table}"',
        f'DROP TABLE "{table}"',
        f'INSERT INTO "{table}" VALUES (5)',
        f'UPDATE "{table}" SET value = 1',
        "PRAGMA table_list",
        f'SELECT * FROM "{table}"; DROP TABLE x',
    ):
        for client in (narrow, admin):
            assert client.call("Sql", sql(statement, branch))[0] == 400, statement
    status, lines = narrow.call("Schema", {"branch": branch, "commit": None})
    assert status == 200 and table in json.dumps(lines) and hidden not in json.dumps(lines), lines
    assert narrow.call("Subscribe", {"branch": branch, "table": hidden, "since": None})[0] in (200, 403)
    for operation, body in (("Doctor", {"branch": branch}), ("Run", None)):
        assert narrow.call(operation, body)[0] in (400, 403)
