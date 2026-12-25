"""A change sent again with its idempotency key happens once."""
import json
import threading
import time
import uuid



class Keyed:
    def __init__(self, connect, project, token=None):
        self.connect, self.project, self.token = connect, project, token

    def begin(self, operation, body, key=None, rows=()):
        connection = self.connect()
        headers = {"Authorization": f"Bearer {self.token}"} if self.token else {}
        if key:
            headers["Idempotency-Key"] = key
        data = "".join(json.dumps(part) + "\n" for part in (body, *rows))
        connection.request("POST", f"/v1/{self.project}/{operation}", data, headers)
        return connection

    def send(self, operation, body, key=None, rows=()):
        answer = self.begin(operation, body, key, rows).getresponse()
        return answer.status, [json.loads(line) for line in answer.read().splitlines()]


def late(api, operation, body, key):
    """A refusal waits for the request: hanging up on its body would hide the reason."""
    connection, data = api.connect(), json.dumps(body).encode()
    connection.putrequest("POST", f"/v1/{api.project}/{operation}")
    if api.token:
        connection.putheader("Authorization", f"Bearer {api.token}")
    connection.putheader("Idempotency-Key", key)
    connection.putheader("Content-Length", str(len(data)))
    connection.endheaders()
    # Read rather than select: a TLS socket also wakes for its own messages.
    connection.sock.settimeout(0.3)
    try:
        early = connection.sock.recv(1)
    except TimeoutError:
        early = None
    assert early is None, "answered before the request was sent"
    connection.sock.settimeout(30)
    connection.send(data)
    return connection.getresponse().status


def new():
    return uuid.uuid4().hex


def exercise(connect, project, token=None):
    """Changes without rows, the same on both kinds of owner."""
    api = Keyed(connect, project, token)

    # A repeat of a deletion succeeds as the deletion did.
    key, secret = new(), {"Set": {"name": "REPEATED", "value": "one"}}
    assert api.send("Secrets", secret, key) == (200, ["Done"])
    remove, gone = {"Remove": {"name": "REPEATED"}}, new()
    assert api.send("Secrets", remove, gone) == (200, ["Done"])
    assert api.send("Secrets", secret, key) == (200, ["Done"])
    assert api.send("Secrets", "List")[1][0] == {"Secrets": []}, "the repeat set the secret again"

    # A key names one request. Only changes take one, and only a long one.
    status, (failed,) = api.send("Secrets", remove, key)
    assert status == 400 and "different request" in failed["Failed"]["message"], failed
    status, (failed,) = api.send("Resources", None, new())
    assert status == 400 and "only a change" in failed["Failed"]["message"], failed
    assert api.send("Secrets", remove, "short")[0] == 400
    assert late(api, "Secrets", remove, "short") == 400

    # A failed change left nothing, so its repeat runs.
    key, access = new(), {"allow": {"read": None}}
    bad = {"Revoke": {"token": "repeated"}}
    assert api.send("Tokens", bad, key)[0] == 404
    create = {"Create": {"name": "repeated", "access": access}}
    made = new()
    first = api.send("Tokens", create, made)[1][0]["Token"]
    second = api.send("Tokens", create, made)[1][0]["Token"]
    # The lost secret is stored nowhere, so the repeat replaces the token.
    assert first["secret"] != second["secret"]
    names = [entry["name"] for entry in api.send("Tokens", "List")[1][0]["Tokens"]]
    assert names.count("repeated") == 1, names
    assert Keyed(connect, project, first["secret"]).send("Resources", None)[0] == 403
    limited = Keyed(connect, project, second["secret"])
    assert limited.send("Resources", None)[0] == 200
    # Another caller's key is another key, and it still needs permission.
    assert limited.send("Secrets", secret, gone)[0] == 403
    status, revoked = api.send("Tokens", bad, key)
    assert status == 200 and api.send("Tokens", bad, key) == (status, revoked)


def runs(connect, project, named, token=None):
    """Follows `source.exercise`, whose code and branch it runs again."""
    api = Keyed(connect, project, token)
    target = {"File": {"path": "calc.tlane", "names": ["result"]}}
    ident = lambda lines: lines[0]["Run"]["progress"]["run"]
    head = lambda branch: next(
        entry["Branch"] for entry in api.send("Branches", None)[1][:-1] if entry["Branch"]["name"] == branch
    )

    def request(branch):
        return {"plan": {"source": named, "selection": {"target": target}, "branch": branch}, "message": "again"}

    # Two at once: one run, and the second waits for its name.
    key, answers = new(), []
    work = lambda: answers.append(api.send("Run", request("exp/repeat"), key))
    threads = [threading.Thread(target=work) for _ in range(3)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert [status for status, _ in answers] == [200] * 3, answers
    assert len({ident(lines) for _, lines in answers}) == 1, answers
    wait = {"branch": "exp/repeat", "run": ident(answers[0][1]), "mode": {"Wait": {"timeout_ms": 60_000}}}
    state = api.send("Observe", wait)[1][-2]["Run"]["progress"]["state"]
    assert "Succeeded" in state, state
    before = head("exp/repeat")
    _, repeated = api.send("Run", request("exp/repeat"), key)
    assert repeated[0]["Run"]["progress"]["state"] == state and head("exp/repeat") == before, repeated

    # The same with nothing to compute, which publishes in another way.
    cached = new()
    first, second = (api.send("Run", request("exp/repeat"), cached)[1] for _ in range(2))
    assert ident(first) == ident(second) != ident(repeated), (first, second)

    # The caller went away before the answer. Its repeat finds the change.
    lost = new()
    api.begin("Run", request("exp/lost"), lost).close()
    _, found = api.send("Run", request("exp/lost"), lost)
    listed = api.send("Log", {"branch": "exp/lost", "start": None, "limit": 10})[1]
    deadline = time.monotonic() + 30
    while len(listed) == 1 and time.monotonic() < deadline:
        time.sleep(0.1)
        listed = api.send("Log", {"branch": "exp/lost", "start": None, "limit": 10})[1]
    assert len(listed) == 2, (found, listed)
    return cached, ident(first), request("exp/repeat")


def edits(connect, project, restart):
    """Local edits, written alone and gathered with others, across a restart."""
    api = Keyed(connect, project)
    edit = {
        "source": "Current", "path": "edits.tlane", "name": "samples", "action": "Append",
        "branch": "exp/edits", "local_branch": None, "user_branch": None, "locked": False, "data_only": False,
    }
    query = {"statement": 'SELECT id FROM "edits.tlane:samples" ORDER BY id', "parameters": {"positional": [], "named": {}}}
    ids = lambda: [row["id"] for row in api.send("Sql", {"branch": "exp/edits", "query": query})[1][1]["Rows"]]
    key = new()
    first = api.send("Edit", edit, key, [{"id": 1, "text": "a"}, {"id": 2, "text": "b"}])
    assert first[0] == 200 and first[1][0]["Edited"]["rows"] == 2, first
    assert api.send("Edit", edit, key, [{"id": 1, "text": "a"}, {"id": 2, "text": "b"}]) == first
    assert ids() == [1, 2]

    # Several callers share one commit, and each keeps its own answer.
    gathered, keys, answers = edit | {"coalesce_ms": 300, "data_only": True}, [new(), new()], {}
    work = lambda n: answers.__setitem__(n, api.send("Edit", gathered, keys[n], [{"id": 10 + n, "text": "c"}]))
    threads = [threading.Thread(target=work, args=(n,)) for n in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert all(answer[0] == 200 and answer[1][0]["Edited"]["rows"] == 1 for answer in answers.values()), answers
    restart()
    for n in range(2):
        assert api.send("Edit", gathered, keys[n], [{"id": 10 + n, "text": "c"}]) == answers[n]
    assert api.send("Edit", edit, key, [{"id": 1, "text": "a"}, {"id": 2, "text": "b"}]) == first
    assert ids() == [1, 2, 10, 11]
